#!/usr/bin/env python3
"""Plot the continuous USS/PSS/RSS profile of the three components under load.

Reads the time-series CSVs produced by collect_stress.sh and writes:

  fig-components.png  3x3 grid, rows = USS/PSS/RSS, columns = component
  fig-container.png   container anonymous memory over the same window
  fig-load-summary.png  median during load, per component and metric
  timeline-summary.md  the numbers the report quotes, so they are never retyped

The load window is shaded from the moment the driver started, which the
collection script records in window-<tag>.txt.
"""

import argparse
import collections
import csv
import glob
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib import font_manager  # noqa: E402

# The default DejaVu Sans has no CJK coverage, which turns every Chinese label
# into a box. Pick the first installed CJK family and fall back to English-free
# text only if none exists (the labels are cosmetic, the data is not).
for _candidate in (
    "Noto Sans CJK SC",
    "Source Han Sans CN",
    "Source Han Sans SC",
    "WenQuanYi Micro Hei",
    "Noto Serif CJK SC",
    "Microsoft YaHei",
):
    if any(f.name == _candidate for f in font_manager.fontManager.ttflist):
        matplotlib.rcParams["font.family"] = [_candidate, "DejaVu Sans"]
        matplotlib.rcParams["axes.unicode_minus"] = False
        break

# The worker profile and the head profile measure different process sets, so the
# component list is an argument; this is the default that matches the worker
# report. A component that produced no rows at all is an error rather than an
# empty panel: it means the name is wrong or the process never ran.
COMPONENTS = ["log_monitor", "runtime_env_agent", "dashboard_agent"]
METRICS = [("uss_kb", "USS"), ("pss_kb", "PSS"), ("rss_kb", "RSS")]
ARM_STYLE = {"a": ("#c0392b", "Python build (A)"), "b": ("#1f77b4", "Go build (B)")}
LINESTYLES = ["-", "--"]
WARMUP_S = 60
TAIL_S = 30


def read_window(path):
    out = {}
    with open(path) as handle:
        for token in handle.read().split():
            key, _, value = token.partition("=")
            out[key] = value
    return out


def load_run(csv_path, window_path):
    rows = list(csv.DictReader(open(csv_path)))
    if not rows:
        raise SystemExit("empty %s" % csv_path)
    window = read_window(window_path)
    load_start_s = int(window["load_start_epoch_s"])
    load_len_s = int(window["load_seconds"])
    t0_ms = min(int(r["epoch_ms"]) for r in rows)
    # Every series is expressed relative to that run's own load start. The
    # sampler launches a few seconds after the collection script's fixed
    # schedule in each run, so plotting raw seconds-since-start would smear the
    # idle and load phases of the four runs over each other.
    offset_s = load_start_s - t0_ms / 1000.0
    # One value per timestamp per category: components have a single PID, but
    # summing keeps the series correct if a transient second instance appears.
    series = collections.defaultdict(lambda: collections.defaultdict(float))
    for row in rows:
        t = (int(row["epoch_ms"]) - t0_ms) / 1000.0 - offset_s
        for field, _label in METRICS:
            if row[field].strip():
                series[(row["category"], field)][t] += float(row[field])
    cg_rows = list(
        csv.DictReader(open(csv_path.replace("-timeline.csv", "-timeline.cgroup.csv")))
    )
    cg = {}
    for row in cg_rows:
        # The cgroup counters are in bytes, unlike the per-process *_kb columns.
        if row["mem_current_bytes"].strip():
            cg[(int(row["epoch_ms"]) - t0_ms) / 1000.0 - offset_s] = (
                int(row["mem_current_bytes"]) / 1048576.0
            )
    workers = collections.Counter()
    for row in rows:
        if row["category"] == "worker":
            workers[(int(row["epoch_ms"]) - t0_ms) / 1000.0 - offset_s] += 1
    return {
        # The arm and repeat come from the rows, not the filename: a head run is
        # tagged "head-a-1", whose second dash-separated field is the arm, not
        # the repeat.
        "arm": rows[0].get("arm") or "",
        "repeat": rows[0].get("repeat") or "",
        "series": series,
        "cgroup": cg,
        "workers": workers,
        "t_load": 0.0,
        "t_load_end": float(load_len_s),
        "t_end": max((int(r["epoch_ms"]) - t0_ms) for r in rows) / 1000.0 - offset_s,
    }


def window_stats(points, t_load, t_load_end):
    """Median over idle / load / post windows, plus the load-window drift rate."""
    idle = [v for t, v in points if t_load - 40 <= t < t_load]
    load = [v for t, v in points if t_load + WARMUP_S <= t < t_load_end - TAIL_S]
    post = [v for t, v in points if t >= t_load_end + 5]
    steady = sorted(
        (t, v) for t, v in points if t_load + WARMUP_S <= t < t_load_end - TAIL_S
    )
    drift = None
    if len(steady) > 10:
        n = len(steady)
        mx = sum(t for t, _ in steady) / n
        my = sum(v for _, v in steady) / n
        denom = sum((t - mx) ** 2 for t, _ in steady)
        if denom:
            slope = sum((t - mx) * (v - my) for t, v in steady) / denom
            drift = slope * 60.0

    def med(values):
        if not values:
            return None
        values = sorted(values)
        mid = len(values) // 2
        return values[mid] if len(values) % 2 else (values[mid - 1] + values[mid]) / 2

    return {
        "idle": med(idle),
        "load": med(load),
        "post": med(post),
        "peak": max(load) if load else None,
        "drift_per_min": drift,
        "n_load": len(load),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--stress-dir", required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument(
        "--components",
        default=",".join(COMPONENTS),
        help="comma-separated component categories to plot",
    )
    parser.add_argument(
        "--out-prefix",
        default="",
        help="filename prefix, so two profiles can share a directory",
    )
    args = parser.parse_args()
    components = [c.strip() for c in args.components.split(",") if c.strip()]
    if not components:
        sys.stderr.write("no components selected\n")
        return 2
    prefix = args.out_prefix
    os.makedirs(args.out_dir, exist_ok=True)

    runs = []
    for csv_path in sorted(glob.glob(os.path.join(args.stress_dir, "*-timeline.csv"))):
        tag = os.path.basename(csv_path).replace("-timeline.csv", "")
        window_path = os.path.join(args.stress_dir, "window-%s.txt" % tag)
        if not os.path.exists(window_path):
            continue
        data = load_run(csv_path, window_path)
        if not data["arm"] or not data["repeat"]:
            data["arm"] = tag.split("-")[0]
            data["repeat"] = tag.split("-")[1]
        data["tag"] = tag
        runs.append(data)
    if not runs:
        sys.stderr.write("no timeline data in %s\n" % args.stress_dir)
        return 2

    t_load = min(r["t_load"] for r in runs)
    t_load_end = min(r["t_load_end"] for r in runs)

    # Reject a component that appears in none of the runs: a blank panel would
    # otherwise be explained away as "it was idle" rather than as a bad name.
    for comp in components:
        if not any(run["series"].get((comp, METRICS[0][0])) for run in runs):
            sys.stderr.write("component %s has no rows in any run\n" % comp)
            return 2

    # Figure 1: components x metrics
    fig, axes = plt.subplots(
        len(METRICS),
        len(components),
        figsize=(3.9 * len(components), 3.4 * len(METRICS)),
        sharex=True,
        squeeze=False,
    )
    per_arm = collections.defaultdict(dict)
    for run in runs:
        per_arm[run["arm"]].setdefault(run["repeat"], run)
    for col, comp in enumerate(components):
        for row, (field, label) in enumerate(METRICS):
            ax = axes[row][col]
            for arm in ("a", "b"):
                color, name = ARM_STYLE[arm]
                for idx, rep in enumerate(sorted(per_arm.get(arm, {}))):
                    run = per_arm[arm][rep]
                    points = sorted(run["series"].get((comp, field), {}).items())
                    if not points:
                        continue
                    ax.plot(
                        [t for t, _ in points],
                        [v for _, v in points],
                        color=color,
                        linestyle=LINESTYLES[idx % 2],
                        linewidth=1.1,
                        alpha=0.85,
                        label=name if idx == 0 else None,
                    )
            ax.axvspan(t_load, t_load_end, color="#888888", alpha=0.12)
            ax.grid(alpha=0.3, linewidth=0.5)
            if row == 0:
                ax.set_title(comp, fontsize=12, fontweight="bold")
            if col == 0:
                ax.set_ylabel("%s (kB)" % label, fontsize=11)
            if row == len(METRICS) - 1:
                ax.set_xlabel(
                    "seconds from load start (0 = load start; before -40 s is idle)",
                    fontsize=10,
                )
    axes[0][0].legend(loc="upper left", fontsize=9)
    fig.suptitle(
        "USS / PSS / RSS per component under sustained load (gray band = load window)",
        fontsize=14,
        fontweight="bold",
    )
    fig.tight_layout(rect=(0, 0, 1, 0.97))
    fig.savefig(os.path.join(args.out_dir, prefix + "fig-components.png"), dpi=130)
    plt.close(fig)

    # Figure 2: container anonymous memory
    fig2, ax2 = plt.subplots(figsize=(11, 4.5))
    for arm in ("a", "b"):
        color, name = ARM_STYLE[arm]
        for idx, rep in enumerate(sorted(per_arm.get(arm, {}))):
            run = per_arm[arm][rep]
            points = sorted(run["cgroup"].items())
            if not points:
                continue
            ax2.plot(
                [t for t, _ in points],
                [v for _, v in points],
                color=color,
                linestyle=LINESTYLES[idx % 2],
                linewidth=1.2,
                alpha=0.85,
                label=name if idx == 0 else None,
            )
    ax2.axvspan(t_load, t_load_end, color="#888888", alpha=0.12, label="load window")
    ax2.set_xlabel("seconds from load start")
    ax2.set_ylabel("container anonymous memory (MiB)")
    ax2.set_title(
        "Container anonymous memory (cgroup memory.usage_in_bytes)", fontweight="bold"
    )
    ax2.grid(alpha=0.3, linewidth=0.5)
    ax2.legend(fontsize=9)
    fig2.tight_layout()
    fig2.savefig(os.path.join(args.out_dir, prefix + "fig-container.png"), dpi=130)
    plt.close(fig2)

    # Figure 3: median during load, per metric
    fig3, axes3 = plt.subplots(1, len(METRICS), figsize=(14, 4.2))
    for idx, (field, label) in enumerate(METRICS):
        ax = axes3[idx]
        width = 0.36
        for offset, arm in ((-width / 2, "a"), (width / 2, "b")):
            color, name = ARM_STYLE[arm]
            values = []
            for comp in components:
                stats = [
                    window_stats(
                        sorted(r["series"].get((comp, field), {}).items()),
                        r["t_load"],
                        r["t_load_end"],
                    )["load"]
                    for r in per_arm.get(arm, {}).values()
                ]
                stats = [s for s in stats if s is not None]
                values.append(sum(stats) / len(stats) if stats else 0.0)
            ax.bar(
                [i + offset for i in range(len(components))],
                values,
                width=width,
                color=color,
                label=name,
            )
        ax.set_xticks(range(len(components)))
        ax.set_xticklabels(components, rotation=20, ha="right", fontsize=9)
        ax.set_title("%s load-window median (kB)" % label, fontweight="bold")
        ax.grid(axis="y", alpha=0.3, linewidth=0.5)
        if idx == 0:
            ax.legend(fontsize=9)
    fig3.tight_layout()
    fig3.savefig(os.path.join(args.out_dir, prefix + "fig-load-summary.png"), dpi=130)
    plt.close(fig3)

    # Summary table, generated so the report never retypes a number. The
    # load-minus-idle columns answer the "how much does load move this component"
    # question directly; the last column answers "how far apart are the arms".
    lines = [
        "| component | metric | A idle | A load | A post | A load-idle | A max | A drift kB/min "
        "| B idle | B load | B post | B load-idle | B max | B drift kB/min | load Δ (A→B) |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for comp in components:
        for field, label in METRICS:
            cells = {}
            for arm in ("a", "b"):
                stats = [
                    window_stats(
                        sorted(r["series"].get((comp, field), {}).items()),
                        r["t_load"],
                        r["t_load_end"],
                    )
                    for r in per_arm.get(arm, {}).values()
                ]
                cells[arm] = {
                    k: (
                        sum(s[k] for s in stats if s[k] is not None)
                        / max(1, len([s for s in stats if s[k] is not None]))
                    )
                    for k in ("idle", "load", "post", "peak", "drift_per_min")
                }
            a_load = cells["a"]["load"]
            b_load = cells["b"]["load"]
            delta = (
                "n/a"
                if not a_load or b_load is None
                else "%+.1f%%" % ((b_load - a_load) / a_load * 100)
            )

            def fmt(value, suffix=""):
                return "n/a" if value is None else "%.0f%s" % (value, suffix)

            def step(cell):
                if cell["idle"] is None or cell["load"] is None or not cell["idle"]:
                    return "n/a"
                return "%+.0f" % (cell["load"] - cell["idle"])

            lines.append(
                "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |"
                % (
                    comp,
                    label,
                    fmt(cells["a"]["idle"]),
                    fmt(cells["a"]["load"]),
                    fmt(cells["a"]["post"]),
                    step(cells["a"]),
                    fmt(cells["a"]["peak"]),
                    fmt(cells["a"]["drift_per_min"]),
                    fmt(cells["b"]["idle"]),
                    fmt(cells["b"]["load"]),
                    fmt(cells["b"]["post"]),
                    step(cells["b"]),
                    fmt(cells["b"]["peak"]),
                    fmt(cells["b"]["drift_per_min"]),
                    delta,
                )
            )
    workers = []
    for arm in ("a", "b"):
        peaks = []
        for run in per_arm.get(arm, {}).values():
            inside = [
                n
                for t, n in run["workers"].items()
                if run["t_load"] <= t < run["t_load_end"]
            ]
            peaks.append(max(inside) if inside else 0)
        workers.append(
            "%s peak ray:: worker processes %d"
            % (arm.upper(), max(peaks) if peaks else 0)
        )
    table = "\n".join(lines) + "\n\nLoad intensity: " + ", ".join(workers) + "\n"
    with open(
        os.path.join(args.out_dir, prefix + "timeline-summary.md"), "w"
    ) as handle:
        handle.write(table)
    print(table)
    return 0


if __name__ == "__main__":
    sys.exit(main())
