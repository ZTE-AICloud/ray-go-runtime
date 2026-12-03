#!/usr/bin/env python3
"""Compare two builds' node-component memory and load throughput.

Each build is collected into its own directory by collect_stress.sh, using the
same tags (a-1, a-2, b-1, ...). This module deliberately reuses mem_timeline's
loader and window statistics: the per-build figures and this comparison have to
agree, and using one implementation is the only way to guarantee it.

Throughput comes from the load-<tag>.txt files the collection script already
writes. It is the same fixed workload in both builds, so calls per second is
comparable; it is end-to-end throughput, not a component-level cost.
"""

import argparse
import glob
import os
import re
import statistics
import sys

import mem_timeline as mt

LOAD_RE = re.compile(r"calls_total=(\d+).*duration_s=([0-9.]+)")

TABLE_HEAD = "| object | metric | {base} idle | {new} idle | idle delta | {base} load | {new} load | load delta |"
TABLE_RULE = "|---|---|---|---|---|---|---|---|"


def _shape_summary(stress_dir):
    """Derive the load-shape phrase for a title from the recorded window."""
    for path in sorted(glob.glob(os.path.join(stress_dir, "window-*.txt"))):
        values = dict(
            token.partition("=")[::2]
            for token in open(path).read().split()
            if "=" in token
        )
        if values:
            return "%s drivers x %s CPU x %s s" % (
                values.get("load_tasks", "?"),
                values.get("calc_cpus", "?"),
                values.get("load_seconds", "?"),
            )
    return "fixed load"


def load_dir(path):
    """Load every run under one build's directory, keyed by its tag."""
    runs = []
    for csv_path in sorted(glob.glob(os.path.join(path, "*-timeline.csv"))):
        tag = os.path.basename(csv_path)[: -len("-timeline.csv")]
        window_path = os.path.join(path, "window-%s.txt" % tag)
        if not os.path.exists(window_path):
            # Without its window file a run cannot be aligned in time, so it is
            # skipped rather than guessed at.
            continue
        data = mt.load_run(csv_path, window_path)
        data["tag"] = tag
        data["arm"] = tag.split("-")[0]
        data["repeat"] = tag.split("-")[1]
        runs.append(data)
    if not runs:
        raise SystemExit("no timeline data in %s" % path)
    return runs


def load_throughput(path):
    """Map tag -> (calls_total, calls per second) from the load logs."""
    out = {}
    for load_path in sorted(glob.glob(os.path.join(path, "load-*.txt"))):
        tag = os.path.basename(load_path)[len("load-") : -len(".txt")]
        with open(load_path) as handle:
            match = LOAD_RE.search(handle.read())
        if match:
            calls = int(match.group(1))
            seconds = float(match.group(2))
            out[tag] = (calls, calls / seconds)
    return out


def window_median(runs, category, field, window):
    """Median across runs of each run's own median for that window."""
    values = []
    for run in runs:
        points = sorted(run["series"].get((category, field), {}).items())
        stats = mt.window_stats(points, run["t_load"], run["t_load_end"])
        if stats[window] is not None:
            values.append(stats[window])
    return statistics.median(values) if values else None


def total_median(runs, categories, field, window):
    """Median across runs of the summed components (a total, not a sum of medians)."""
    totals = []
    for run in runs:
        parts = []
        for category in categories:
            points = sorted(run["series"].get((category, field), {}).items())
            value = mt.window_stats(points, run["t_load"], run["t_load_end"])[window]
            if value is not None:
                parts.append(value)
        if parts:
            totals.append(sum(parts))
    return statistics.median(totals) if totals else None


def worker_peak(run):
    """Peak number of worker processes during the load window."""
    inside = [
        n for t, n in run["workers"].items() if run["t_load"] <= t < run["t_load_end"]
    ]
    return max(inside) if inside else 0


def mib(value):
    return "n/a" if value is None else "%.1f" % (value / 1024.0)


def delta_cell(new_value, base_value):
    if new_value is None or base_value is None or not base_value:
        return "n/a"
    diff = (new_value - base_value) / 1024.0
    return "%+.1f MiB (%+.1f%%)" % (diff, (new_value - base_value) / base_value * 100.0)


def _row(name, label, base_idle, new_idle, base_load, new_load):
    return "| %s | %s | %s | %s | %s | %s | %s | %s |" % (
        name,
        label,
        mib(base_idle),
        mib(new_idle),
        delta_cell(new_idle, base_idle),
        mib(base_load),
        mib(new_load),
        delta_cell(new_load, base_load),
    )


def build_table(base_runs, base_label, new_runs, new_label, category, field, label):
    """Header plus one row: the shape every row in the report has to follow."""
    head = TABLE_HEAD.format(base=base_label, new=new_label)
    row = _row(
        category,
        label,
        window_median(base_runs, category, field, "idle"),
        window_median(new_runs, category, field, "idle"),
        window_median(base_runs, category, field, "load"),
        window_median(new_runs, category, field, "load"),
    )
    return "\n".join([head, TABLE_RULE, row])


def rows_for_arm(base_runs, base_label, new_runs, new_label):
    """Full table for one arm: the control row, the components, then totals."""
    lines = [TABLE_HEAD.format(base=base_label, new=new_label), TABLE_RULE]
    for category in ["raylet"] + list(mt.COMPONENTS):
        for field, label in mt.METRICS:
            lines.append(
                _row(
                    category,
                    label,
                    window_median(base_runs, category, field, "idle"),
                    window_median(new_runs, category, field, "idle"),
                    window_median(base_runs, category, field, "load"),
                    window_median(new_runs, category, field, "load"),
                )
            )
    for field, label in mt.METRICS:
        # Totals are a median of per-run sums, not a sum of medians: with an
        # even run count an odd sample could otherwise be counted twice. There
        # is no idle total in the report, so those cells are em dashes.
        base_total = total_median(base_runs, list(mt.COMPONENTS), field, "load")
        new_total = total_median(new_runs, list(mt.COMPONENTS), field, "load")
        lines.append(
            "| **three components total** | **%s** | n/a | n/a | n/a | %s | %s | %s |"
            % (
                label,
                mib(base_total),
                mib(new_total),
                delta_cell(new_total, base_total),
            )
        )
    return "\n".join(lines)


def _plot(base_all, new_all, base_label, new_label, out_path):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(2, 3, figsize=(14, 7), sharex=True)
    for row, arm in enumerate(("a", "b")):
        base_runs = [r for r in base_all if r["arm"] == arm]
        new_runs = [r for r in new_all if r["arm"] == arm]
        for col, (field, label) in enumerate(mt.METRICS):
            ax = axes[row][col]
            width = 0.36
            for offset, runs, color, name in (
                (-width / 2, base_runs, "#1f77b4", base_label),
                (width / 2, new_runs, "#c0392b", new_label),
            ):
                values = [
                    window_median(runs, comp, field, "load") or 0.0
                    for comp in mt.COMPONENTS
                ]
                ax.bar(
                    [i + offset for i in range(len(mt.COMPONENTS))],
                    [v / 1024.0 for v in values],
                    width=width,
                    color=color,
                    label=name if (row == 0 and col == 0) else None,
                )
            ax.set_xticks(range(len(mt.COMPONENTS)))
            ax.set_xticklabels(mt.COMPONENTS, rotation=20, ha="right", fontsize=8)
            ax.set_title(
                "%s arm %s load-steady (MiB)" % (arm.upper(), label), fontsize=11
            )
            ax.grid(axis="y", alpha=0.3, linewidth=0.5)
            if col == 0:
                ax.set_ylabel("MiB")
    axes[0][0].legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", required=True)
    parser.add_argument("--base-label", default="base")
    parser.add_argument("--new", required=True)
    parser.add_argument("--new-label", default="new")
    parser.add_argument("--out-dir", required=True)
    args = parser.parse_args(argv)
    os.makedirs(args.out_dir, exist_ok=True)

    base_all = load_dir(args.base)
    new_all = load_dir(args.new)
    base_tp = load_throughput(args.base)
    new_tp = load_throughput(args.new)

    lines = [
        "# %s vs %s (node component memory and end-to-end throughput)"
        % (args.base_label, args.new_label),
        "",
    ]
    for arm, arm_name in (
        ("a", "arm A (all RAY_ENABLE_GO_* off, Python build)"),
        ("b", "arm B (all five Go switches on)"),
    ):
        base_runs = [r for r in base_all if r["arm"] == arm]
        new_runs = [r for r in new_all if r["arm"] == arm]
        if not base_runs or not new_runs:
            lines.append(
                "## %s: missing data (%s %d rounds / %s %d rounds)"
                % (
                    arm_name,
                    args.base_label,
                    len(base_runs),
                    args.new_label,
                    len(new_runs),
                )
            )
            lines.append("")
            continue
        lines.append("## %s" % arm_name)
        lines.append("")
        lines.append(
            "worker process peak: %s %s; %s %s"
            % (
                args.base_label,
                sorted({worker_peak(r) for r in base_runs}),
                args.new_label,
                sorted({worker_peak(r) for r in new_runs}),
            )
        )
        lines.append("")
        lines.append(rows_for_arm(base_runs, args.base_label, new_runs, args.new_label))
        lines.append("")

    lines.append("## End-to-end throughput (fixed load: %s)" % _shape_summary(args.new))
    lines.append("")
    lines.append("| build | round | calls_total | calls/s |")
    lines.append("|---|---|---|---|")
    for label, table in ((args.base_label, base_tp), (args.new_label, new_tp)):
        for tag in sorted(table):
            calls, rate = table[tag]
            lines.append("| %s | %s | %d | %.2f |" % (label, tag, calls, rate))
    text = "\n".join(lines) + "\n"
    with open(os.path.join(args.out_dir, "compare.md"), "w") as handle:
        handle.write(text)
    _plot(
        base_all,
        new_all,
        args.base_label,
        args.new_label,
        os.path.join(args.out_dir, "fig-compare.png"),
    )
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
