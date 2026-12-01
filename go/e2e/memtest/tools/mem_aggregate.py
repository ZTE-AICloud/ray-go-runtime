#!/usr/bin/env python3
"""Aggregate raw sampler CSVs into per-component medians and pass/fail checks."""

import argparse
import csv
import glob
import os
import sys

# raylet is the environment control (same C++ binary in both arms) and ray_start
# is the Python supervisor that stays Python in both arms; both are reported so a
# surprise in either invalidates the round instead of hiding inside "other".
# Worker processes are out of scope and are reported but not judged.
COMPONENTS = [
    "raylet",
    "ray_start",
    "log_monitor",
    "runtime_env_agent",
    "dashboard_agent",
]
EXCLUDED = {"sampler", "__cgroup__"}
NOISE_THRESHOLD = 0.05
REPEAT_THRESHOLD = 0.10
EXPECTED_REPEATS = 2


def _to_float(value):
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def percentile(values, p):
    """Linear-interpolated percentile; p in [0, 100]."""
    if not values:
        raise ValueError("percentile of empty list")
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    rank = (p / 100.0) * (len(ordered) - 1)
    low = int(rank)
    high = min(low + 1, len(ordered) - 1)
    frac = rank - low
    return float(ordered[low]) + (float(ordered[high]) - float(ordered[low])) * frac


def aggregate(rows, metric="uss_kb"):
    """Group by (category, phase) and return count/median/p95/null count."""
    buckets = {}
    for row in rows:
        category = row.get("category")
        if category in EXCLUDED or category is None:
            continue
        key = (category, row.get("phase"))
        value = _to_float(row.get(metric))
        entry = buckets.setdefault(key, {"values": [], "nulls": 0})
        if value is None:
            entry["nulls"] += 1
        else:
            entry["values"].append(value)
    out = {}
    for key, entry in buckets.items():
        values = entry["values"]
        out[key] = {
            "n": len(values),
            "nulls": entry["nulls"],
            "median": percentile(values, 50) if values else None,
            "p95": percentile(values, 95) if values else None,
        }
    return out


def repeat_delta(agg1, agg2):
    """Relative difference of medians between two repeats, per key."""
    out = {}
    for key, first in agg1.items():
        second = agg2.get(key)
        if second is None or first["median"] is None or second["median"] is None:
            continue
        if first["median"] == 0:
            continue
        out[key] = abs(second["median"] - first["median"]) / first["median"]
    return out


def phase_family(phase):
    """Map a phase name to its family: startup, steady, load, or post_load."""
    if phase.startswith(("startup_", "steady_")):
        return phase.split("_", 1)[0]
    return phase


def control_name(phase):
    if phase_family(phase) == "steady":
        return "raylet_control"
    return "raylet_control:%s" % phase


def delta_name(category, phase):
    if phase_family(phase) == "steady":
        return "component_delta:%s" % category
    return "component_delta:%s:%s" % (category, phase)


def verdict(agg_a, agg_b, delta_a, delta_b):
    """Evaluate the spec's pass/fail rules and return one dict per check."""
    checks = []

    def _median(agg, category, phase):
        entry = agg.get((category, phase))
        return None if entry is None else entry["median"]

    # Rule: repeat reproducibility, for the judged components only. The worker
    # and "other" buckets are transient by nature (task processes, container
    # runtime exec shims) and are reported, not judged.
    for deltas, label in ((delta_a, "a"), (delta_b, "b")):
        for key, value in deltas.items():
            if key[0] not in COMPONENTS:
                continue
            checks.append(
                {
                    "check": "repeat:%s:%s:%s" % (label, key[0], key[1]),
                    "passed": value <= REPEAT_THRESHOLD,
                    "detail": "relative diff %.3f" % value,
                }
            )

    # Every phase either arm has any data for. Deriving this from raylet alone
    # would drop a whole phase whenever the control happens to be missing.
    phases = sorted({key[1] for key in agg_a} | {key[1] for key in agg_b})

    # Rule: raylet is the environment control.
    for phase in phases:
        a = _median(agg_a, "raylet", phase)
        b = _median(agg_b, "raylet", phase)
        name = control_name(phase)
        if a is None or b is None or a == 0:
            checks.append(
                {"check": name, "passed": False, "detail": "missing raylet data"}
            )
            continue
        rel = abs(b - a) / a
        checks.append(
            {
                "check": name,
                "passed": rel <= NOISE_THRESHOLD,
                "detail": "a=%.0f b=%.0f rel=%.3f" % (a, b, rel),
            }
        )

    # Rule: per-component delta, with a no-difference band.
    for phase in phases:
        for category in COMPONENTS:
            if category == "raylet":
                continue
            a = _median(agg_a, category, phase)
            b = _median(agg_b, category, phase)
            name = delta_name(category, phase)
            if a is None and b is None:
                # Absent on both sides: a finding about the workload, not a
                # failed measurement, and certainly not a saving.
                checks.append(
                    {
                        "check": name,
                        "passed": True,
                        "verdict": "absent",
                        "detail": "absent in both arms",
                    }
                )
                continue
            if a is None or b is None:
                checks.append(
                    {
                        "check": name,
                        "passed": False,
                        "verdict": "not_comparable",
                        "detail": "absent in one arm only: a=%s b=%s"
                        % (
                            "None" if a is None else "%.0f" % a,
                            "None" if b is None else "%.0f" % b,
                        ),
                    }
                )
                continue
            if a == 0:
                checks.append(
                    {
                        "check": name,
                        "passed": False,
                        "verdict": "not_comparable",
                        "detail": "zero median in arm a",
                    }
                )
                continue
            rel = (b - a) / a
            state = (
                "no_difference"
                if abs(rel) < NOISE_THRESHOLD
                else ("saving" if rel < 0 else "regression")
            )
            checks.append(
                {
                    "check": name,
                    "passed": True,
                    "verdict": state,
                    "detail": "a=%.0f b=%.0f rel=%+.3f" % (a, b, rel),
                }
            )

    return checks


def load_raw(raw_dir):
    """Load every *.csv under raw_dir except the cgroup sidecar files."""
    rows = []
    for path in sorted(glob.glob(os.path.join(raw_dir, "*.csv"))):
        if path.endswith(".cgroup.csv"):
            continue
        with open(path, newline="") as handle:
            for row in csv.DictReader(handle):
                rows.append(row)
    return rows


def _repeat_gate(arm, repeats):
    """A single-repeat arm must not pass the reproducibility rule vacuously."""
    if len(repeats) == EXPECTED_REPEATS:
        return None
    return {
        "check": "repeat_missing:%s" % arm,
        "passed": False,
        "detail": "expected %d repeats, found %d (%s)"
        % (EXPECTED_REPEATS, len(repeats), ",".join(str(r) for r in repeats) or "none"),
    }


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-dir", required=True)
    parser.add_argument("--out-prefix", required=True)
    args = parser.parse_args(argv)

    rows = load_raw(args.raw_dir)
    if not rows:
        sys.stderr.write("no raw rows found in %s\n" % args.raw_dir)
        return 2
    grouped = {}
    for row in rows:
        grouped.setdefault(row["arm"], []).append(row)

    aggregates = {}
    extra_checks = []
    for arm, arm_rows in grouped.items():
        by_repeat = {}
        for row in arm_rows:
            by_repeat.setdefault(row["repeat"], []).append(row)
        # USS is the headline metric; PSS and RSS are carried alongside so the
        # report never has to re-read the raw layer for its auxiliary columns.
        per_repeat = {rep: aggregate(rs) for rep, rs in by_repeat.items()}
        pss = {rep: aggregate(rs, metric="pss_kb") for rep, rs in by_repeat.items()}
        rss = {rep: aggregate(rs, metric="rss_kb") for rep, rs in by_repeat.items()}
        for rep, entries in per_repeat.items():
            for key, entry in entries.items():
                entry["pss_median"] = pss[rep].get(key, {}).get("median")
                entry["rss_median"] = rss[rep].get(key, {}).get("median")
        repeats = sorted(per_repeat)
        aggregates[arm] = per_repeat
        if len(repeats) == EXPECTED_REPEATS:
            deltas = repeat_delta(per_repeat[repeats[0]], per_repeat[repeats[1]])
        else:
            deltas = {}
        missing = _repeat_gate(arm, repeats)
        if missing is not None:
            extra_checks.append(missing)
        aggregates[arm + "_delta"] = deltas

    with open(args.out_prefix + "-aggregate.csv", "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "arm",
                "repeat",
                "category",
                "phase",
                "n",
                "nulls",
                "median",
                "p95",
                "pss_median",
                "rss_median",
            ]
        )
        for arm in sorted(grouped):
            for rep in sorted(aggregates[arm]):
                for (category, phase), entry in sorted(aggregates[arm][rep].items()):
                    writer.writerow(
                        [
                            arm,
                            rep,
                            category,
                            phase,
                            entry["n"],
                            entry["nulls"],
                            entry["median"],
                            entry["p95"],
                            entry.get("pss_median"),
                            entry.get("rss_median"),
                        ]
                    )

    arms = sorted(grouped)
    if len(arms) != 2:
        sys.stderr.write("expected exactly 2 arms, found %d\n" % len(arms))
        return 2
    checks = verdict(
        aggregates[arms[0]][min(aggregates[arms[0]])],
        aggregates[arms[1]][min(aggregates[arms[1]])],
        aggregates.get(arms[0] + "_delta", {}),
        aggregates.get(arms[1] + "_delta", {}),
    )
    checks.extend(extra_checks)
    failures = [c for c in checks if not c["passed"]]
    with open(args.out_prefix + "-checks.csv", "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["check", "passed", "verdict", "detail"])
        for check in checks:
            writer.writerow(
                [
                    check["check"],
                    check["passed"],
                    check.get("verdict", ""),
                    check["detail"],
                ]
            )
    for failure in failures:
        sys.stderr.write("FAILED %s: %s\n" % (failure["check"], failure["detail"]))
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
