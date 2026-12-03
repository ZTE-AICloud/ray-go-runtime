#!/usr/bin/env python3
"""Per-run totals and spread for one build's head (or worker) profile.

The timeline summary reports medians across rounds, which is what a report
quotes, but a median hides whether an arm is stable. This prints, for each
component and each arm, the individual run values of one metric over one window,
plus the per-window sums that answer "how much does the whole node hold".

Sums are of USS: RSS repeats shared pages once per mapper and PSS splits them, so
neither sums to the container's anonymous memory. USS does.
"""

import argparse
import collections
import glob
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import mem_timeline  # noqa: E402


def load_runs(stress_dir):
    runs = []
    for csv_path in sorted(glob.glob(os.path.join(stress_dir, "*-timeline.csv"))):
        tag = os.path.basename(csv_path).replace("-timeline.csv", "")
        window_path = os.path.join(stress_dir, "window-%s.txt" % tag)
        if not os.path.exists(window_path):
            continue
        data = mem_timeline.load_run(csv_path, window_path)
        data["tag"] = tag
        runs.append(data)
    if not runs:
        raise SystemExit("no timeline data in %s" % stress_dir)
    return runs


def _median(values):
    values = sorted(v for v in values if v is not None)
    if not values:
        return None
    mid = len(values) // 2
    return values[mid] if len(values) % 2 else (values[mid - 1] + values[mid]) / 2.0


def per_run_values(runs, component, metric="uss_kb"):
    """Return [(tag, {window: value})] for one component and metric."""
    out = []
    for run in runs:
        points = sorted(run["series"].get((component, metric), {}).items())
        stats = mem_timeline.window_stats(points, run["t_load"], run["t_load_end"])
        out.append((run["tag"], stats))
    return out


def totals(runs, metric="uss_kb", components=None):
    """Per run: sum over categories, per window. Missing components are skipped."""
    rows = []
    for run in runs:
        cats = {cat for (cat, field) in run["series"] if field == metric}
        if components:
            cats &= set(components)
        sums = {}
        for window in ("idle", "load", "post"):
            total = 0.0
            for cat in cats:
                points = sorted(run["series"][(cat, metric)].items())
                value = mem_timeline.window_stats(
                    points, run["t_load"], run["t_load_end"]
                )[window]
                total += value or 0.0
            sums[window] = total
        rows.append((run["tag"], run["arm"], sums))
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", required=True)
    parser.add_argument("--components", default=",".join(mem_timeline.COMPONENTS))
    parser.add_argument("--metric", default="uss_kb")
    args = parser.parse_args(argv)

    runs = load_runs(args.dir)
    components = [c.strip() for c in args.components.split(",") if c.strip()]

    print("## Per-run values (kB, %s)\n" % args.metric)
    print("| component | arm | run | idle | load | post |")
    print("|---|---|---|---|---|---|")
    for comp in components:
        for tag, stats in per_run_values(runs, comp, args.metric):
            arm = tag.split("-")[-2] if tag.startswith("head-") else tag.split("-")[0]
            print(
                "| %s | %s | %s | %.0f | %.0f | %.0f |"
                % (
                    comp,
                    arm,
                    tag,
                    stats["idle"] or 0,
                    stats["load"] or 0,
                    stats["post"] or 0,
                )
            )

    # The container counter is an independent check on the sum of process USS:
    # on cgroup v1 memory.usage_in_bytes tracks anonymous memory, which is what
    # summing USS approximates.
    print("\n## Container anonymous memory (MiB)\n")
    print("| run | arm | idle | load | post |")
    print("|---|---|---|---|---|")
    cg_by_arm = collections.defaultdict(list)
    for run in runs:
        stats = mem_timeline.window_stats(
            sorted(run["cgroup"].items()), run["t_load"], run["t_load_end"]
        )
        cg_by_arm[run["arm"]].append(stats)
        print(
            "| %s | %s | %.0f | %.0f | %.0f |"
            % (
                run["tag"],
                run["arm"],
                stats["idle"] or 0,
                stats["load"] or 0,
                stats["post"] or 0,
            )
        )
    print("\n## Median of the per-run container memory (MiB)\n")
    print("| arm | idle | load | post |")
    print("|---|---|---|---|")
    for arm in sorted(cg_by_arm):
        print(
            "| %s | %.0f | %.0f | %.0f |"
            % (
                arm,
                _median([s["idle"] for s in cg_by_arm[arm]]) or 0,
                _median([s["load"] for s in cg_by_arm[arm]]) or 0,
                _median([s["post"] for s in cg_by_arm[arm]]) or 0,
            )
        )

    for title, selected in (
        ("selected components", components),
        ("all processes", None),
    ):
        print("\n## Per-run sums, %s (kB, %s)\n" % (title, args.metric))
        print("| run | arm | idle | load | post |")
        print("|---|---|---|---|---|")
        by_arm = collections.defaultdict(list)
        for tag, arm, sums in totals(runs, args.metric, selected):
            by_arm[arm].append(sums)
            print(
                "| %s | %s | %.0f | %.0f | %.0f |"
                % (tag, arm, sums["idle"], sums["load"], sums["post"])
            )

        print("\n## Median of the per-run sums, %s (kB)\n" % title)
        print("| arm | idle | load | post |")
        print("|---|---|---|---|")
        for arm in sorted(by_arm):
            print(
                "| %s | %.0f | %.0f | %.0f |"
                % (
                    arm,
                    _median([s["idle"] for s in by_arm[arm]]) or 0,
                    _median([s["load"] for s in by_arm[arm]]) or 0,
                    _median([s["post"] for s in by_arm[arm]]) or 0,
                )
            )
    return 0


if __name__ == "__main__":
    sys.exit(main())
