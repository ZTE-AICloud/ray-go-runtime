#!/usr/bin/env python3
"""Render the report tables straight from the aggregated CSVs.

Nothing here may be typed by hand into the report: every number comes out of
agg-aggregate.csv, and a component that has no data prints as n/a instead of 0.
"""

import argparse
import csv
import os
import sys

FAMILY_ORDER = ["startup", "steady", "load", "post_load"]


def phase_family(phase):
    if phase.startswith(("startup_", "steady_")):
        return phase.split("_", 1)[0]
    return phase


def order_phases(phases):
    """Order phase names by family, then by name, so window sizes sort inside."""
    return sorted(phases, key=lambda p: (FAMILY_ORDER.index(phase_family(p)), p))


CATEGORY_ORDER = [
    "raylet",
    "ray_start",
    "log_monitor",
    "runtime_env_agent",
    "dashboard_agent",
    "worker",
    "other",
]
JUDGED_NOTE = {
    "raylet": "control, same C++ binary in both arms",
    "ray_start": "control, Python in both arms",
    "worker": "out of scope, shown for completeness",
    "other": "unclassified, shown for completeness",
}


def _rows(path):
    with open(path, newline="") as handle:
        return list(csv.DictReader(handle))


def load(agg_path):
    table = {}
    for row in _rows(agg_path):
        key = (row["category"], row["phase"])
        table.setdefault(key, {})[(row["arm"], row["repeat"])] = row
    return table


def _medians(table, category, phase, arm, field="median"):
    values = []
    for (a, _rep), row in table.get((category, phase), {}).items():
        if a != arm:
            continue
        if row[field].strip():
            values.append(float(row[field]))
    return values


def _mean(values):
    return sum(values) / len(values) if values else None


def _fmt(value, scale=1.0, suffix=""):
    if value is None:
        return "n/a"
    return "%.0f%s" % (value / scale, suffix)


def render_uss(table):
    out = []
    out.append("| component | phase | A r1 | A r2 | B r1 | B r2 | B vs A |")
    out.append("|---|---|---|---|---|---|---|")
    for category in CATEGORY_ORDER:
        phases = [
            p for p in order_phases({key[1] for key in table}) if (category, p) in table
        ]
        for phase in phases:
            cells = []
            for arm in ("a", "b"):
                for rep in ("1", "2"):
                    row = table.get((category, phase), {}).get((arm, rep))
                    cells.append(
                        "n/a"
                        if row is None or not row["median"].strip()
                        else "%.0f" % float(row["median"])
                    )
            a = _mean(_medians(table, category, phase, "a"))
            b = _mean(_medians(table, category, phase, "b"))
            if a in (None, 0) or b is None:
                delta = "n/a"
            else:
                delta = "%+.1f%%" % ((b - a) / a * 100)
            out.append(
                "| %s | %s | %s | %s | %s | %s | %s |"
                % (category, phase, cells[0], cells[1], cells[2], cells[3], delta)
            )
    return "\n".join(out)


def render_aux(table):
    out = []
    out.append("| component | phase | A p95 | B p95 | A PSS | B PSS | A RSS | B RSS |")
    out.append("|---|---|---|---|---|---|---|---|")
    for category in CATEGORY_ORDER:
        phases = [
            p for p in order_phases({key[1] for key in table}) if (category, p) in table
        ]
        for phase in phases:
            cells = []
            for field in ("p95", "pss_median", "rss_median"):
                for arm in ("a", "b"):
                    cells.append(
                        _fmt(_mean(_medians(table, category, phase, arm, field)))
                    )
            out.append(
                "| %s | %s | %s | %s | %s | %s | %s | %s |"
                % (
                    category,
                    phase,
                    cells[0],
                    cells[1],
                    cells[2],
                    cells[3],
                    cells[4],
                    cells[5],
                )
            )
    return "\n".join(out)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--aggregate", required=True)
    parser.add_argument("--out-prefix", required=True)
    args = parser.parse_args()
    if not os.path.exists(args.aggregate):
        sys.stderr.write("missing %s\n" % args.aggregate)
        return 2
    table = load(args.aggregate)
    with open(args.out_prefix + "-uss.md", "w") as handle:
        handle.write(render_uss(table) + "\n")
    with open(args.out_prefix + "-aux.md", "w") as handle:
        handle.write(render_aux(table) + "\n")
    notes = ["- `%s`: %s" % (c, JUDGED_NOTE[c]) for c in JUDGED_NOTE]
    with open(args.out_prefix + "-notes.md", "w") as handle:
        handle.write("\n".join(notes) + "\n")
    print(open(args.out_prefix + "-uss.md").read())
    return 0


if __name__ == "__main__":
    sys.exit(main())
