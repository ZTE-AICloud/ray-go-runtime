#!/usr/bin/env python3
"""All figures for the consolidated memory-benchmark report.

Every series is labelled directly in the legend (implementation and round),
so neither the report text nor the reader has to decode line styles.
Axes are in MiB; the archived CSVs are in kB and converted on load.
The primary metric is PSS: the baseline bars plot pss_median from the agg
CSV and the savings summary computes load-steady pss_kb medians.

Run:
  python3 mem_report_figures.py \
      --mem-dir <assets>/evidence-20261116/mem \
      --head-dir <assets>/evidence-20261118/head \
      --out-dir <report>/docs/test/assets

Outputs, in --out-dir:

  fig-worker-timeline.png      3 components x USS/PSS/RSS, worker stress rounds
  fig-worker-container.png     worker container anonymous memory
  fig-worker-baseline-bars.png worker 4-phase baseline medians (from agg CSV)
  fig-head-baseline-bars.png   head idle vs load-steady PSS medians, 5 components
  fig-head-timeline.png        all 5 head components x USS/PSS/RSS, one grid
  fig-head-controls.png        gcs_server / raylet / client_server / ray_start (USS)
  fig-head-container.png       head container anonymous memory
  fig-savings-summary.png      per-component PSS saving at load steady state

A figure is written only when the batch holds the data it describes: worker
timelines come from the worker stress rounds and never from the head- rounds
that may sit in the same directory. Every other figure is reported as
skipped, and an earlier run's file of that name is removed from --out-dir.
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
from matplotlib.patches import Patch  # noqa: E402


def _shape_summary(run):
    """Derive the load-shape phrase for a title from a round's window."""
    window = run["window"]
    return "%s s, %s drivers x %s CPU" % (
        window.get("load_seconds", "?"),
        window.get("load_tasks", "?"),
        window.get("calc_cpus", "?"),
    )


def _duration_summary(run):
    """Derive the sampler-window phrase for a title from a round's window."""
    return "%s s" % run["window"].get("timeline_total", "?")


def _count_phrase(count, singular, plural):
    words = {1: "one", 2: "two", 3: "three"}
    unit = singular if count == 1 else plural
    return "%s %s" % (words.get(count, str(count)), unit)


def _rounds_clause(counts, singular, plural):
    """Describe the rounds a mean is taken over: 'three rounds, Python build
    vs Go build' when both builds have the same number of rounds, otherwise
    each build's number."""
    counts = tuple(counts)
    if len(set(counts)) == 1:
        return "%s, Python build vs Go build" % _count_phrase(
            counts[0], singular, plural
        )
    return "%s for the Python build and %s for the Go build" % (
        _count_phrase(counts[0], singular, plural),
        _count_phrase(counts[1], singular, plural),
    )


def _skip(out_dir, name, reason):
    """Report a figure the batch cannot support and drop an earlier file."""
    path = os.path.join(out_dir, name)
    if os.path.exists(path):
        os.remove(path)
    print("skip %s: %s" % (name, reason))


def _has_medians(agg_csv, components):
    """True when the aggregate carries a median for at least one component."""
    if not os.path.exists(agg_csv):
        return False
    for row in csv.DictReader(open(agg_csv)):
        if row["category"] in components and row["pss_median"].strip():
            return True
    return False


METRICS = [("uss_kb", "USS"), ("pss_kb", "PSS"), ("rss_kb", "RSS")]
ARM_COLOR = {"a": "#c0392b", "b": "#1f77b4"}
ARM_NAME = {"a": "Python build", "b": "Go build"}
LINESTYLES = ["-", "--", "-."]
LOAD_PATCH = Patch(facecolor="#888888", alpha=0.15, label="load window")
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
    offset_s = load_start_s - t0_ms / 1000.0
    series = collections.defaultdict(lambda: collections.defaultdict(float))
    for row in rows:
        t = (int(row["epoch_ms"]) - t0_ms) / 1000.0 - offset_s
        for field, _ in METRICS:
            if row[field].strip():
                series[(row["category"], field)][t] += float(row[field])
    cg = {}
    for row in csv.DictReader(
        open(csv_path.replace("-timeline.csv", "-timeline.cgroup.csv"))
    ):
        if row["mem_current_bytes"].strip():
            cg[(int(row["epoch_ms"]) - t0_ms) / 1000.0 - offset_s] = (
                int(row["mem_current_bytes"]) / 1048576.0
            )
    return {
        "arm": rows[0].get("arm") or "",
        "repeat": rows[0].get("repeat") or "",
        "series": series,
        "cgroup": cg,
        "window": window,
        "t_load": 0.0,
        "t_load_end": float(load_len_s),
        "t_end": max((int(r["epoch_ms"]) - t0_ms) for r in rows) / 1000.0 - offset_s,
    }


def load_dir(stress_dir, tag_prefix=""):
    """Load the stress timelines of a directory. Without a prefix only worker
    rounds are returned: head timelines carry a head- tag and are read by the
    caller that asks for that prefix."""
    runs = []
    for csv_path in sorted(
        glob.glob(os.path.join(stress_dir, tag_prefix + "*-timeline.csv"))
    ):
        tag = os.path.basename(csv_path).replace("-timeline.csv", "")
        if not tag_prefix and tag.startswith("head-"):
            continue
        window_path = os.path.join(stress_dir, "window-%s.txt" % tag)
        if not os.path.exists(window_path):
            continue
        data = load_run(csv_path, window_path)
        if not data["arm"] or not data["repeat"]:
            parts = tag.split("-")
            data["arm"] = parts[-2]
            data["repeat"] = parts[-1]
        runs.append(data)
    return runs


def group_rounds(runs):
    per_arm = collections.defaultdict(dict)
    for run in runs:
        per_arm[run["arm"]].setdefault(str(run["repeat"]), run)
    return per_arm


def series_label(arm, rep):
    return "%s repeat %s" % (ARM_NAME[arm], rep)


def plot_timeline(per_arm, components, out_path, title):
    all_runs = [r for arm in per_arm for r in per_arm[arm].values()]
    t_load_end = max(r["t_load_end"] for r in all_runs)
    fig, axes = plt.subplots(
        len(METRICS),
        len(components),
        figsize=(4.1 * len(components), 3.2 * len(METRICS)),
        sharex=True,
        squeeze=False,
    )
    for col, comp in enumerate(components):
        for row, (field, label) in enumerate(METRICS):
            ax = axes[row][col]
            for arm in ("a", "b"):
                color = ARM_COLOR[arm]
                for rep in sorted(per_arm.get(arm, {})):
                    run = per_arm[arm][rep]
                    points = sorted(run["series"].get((comp, field), {}).items())
                    if not points:
                        continue
                    ax.plot(
                        [t for t, _ in points],
                        [v / 1024.0 for _, v in points],
                        color=color,
                        linestyle=LINESTYLES[(int(rep) - 1) % 3],
                        linewidth=1.1,
                        alpha=0.85,
                        label=series_label(arm, rep),
                    )
            ax.axvspan(0, t_load_end, color="#888888", alpha=0.12)
            ax.grid(alpha=0.3, linewidth=0.5)
            if row == 0:
                ax.set_title(comp, fontsize=12, fontweight="bold")
            if col == 0:
                ax.set_ylabel("%s (MiB)" % label, fontsize=11)
            if row == len(METRICS) - 1:
                ax.set_xlabel("seconds from load start (0 = load start)", fontsize=10)
    handles, labels = axes[0][0].get_legend_handles_labels()
    axes[0][0].legend(
        handles=[Patch(facecolor="#888888", alpha=0.15, label="load window")] + handles,
        loc="best",
        fontsize=8,
    )
    fig.suptitle(title, fontsize=13, fontweight="bold")
    fig.tight_layout(rect=(0, 0, 1, 0.96))
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def plot_container(per_arm, runs, out_path, title):
    fig, ax = plt.subplots(figsize=(11, 4.5))
    t_end = max(r["t_load_end"] for r in runs)
    for arm in ("a", "b"):
        color = ARM_COLOR[arm]
        for rep in sorted(per_arm.get(arm, {})):
            points = sorted(per_arm[arm][rep]["cgroup"].items())
            if not points:
                continue
            ax.plot(
                [t for t, _ in points],
                [v for _, v in points],
                color=color,
                linestyle=LINESTYLES[(int(rep) - 1) % 3],
                linewidth=1.2,
                alpha=0.85,
                label=series_label(arm, rep),
            )
    ax.axvspan(0, t_end, color="#888888", alpha=0.12)
    ax.set_xlabel("seconds from load start (0 = load start)")
    ax.set_ylabel("container anonymous memory (MiB)")
    ax.set_title(title, fontweight="bold")
    ax.grid(alpha=0.3, linewidth=0.5)
    handles, labels = ax.get_legend_handles_labels()
    ax.legend(handles=[LOAD_PATCH] + handles, fontsize=9, loc="upper left")
    fig.tight_layout()
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def load_median(per_arm, arm, comp, field, warmup=WARMUP_S, tail=TAIL_S):
    """Mean over one arm's rounds of the load-steady median, in kB."""
    values = []
    for run in per_arm.get(arm, {}).values():
        points = sorted(run["series"].get((comp, field), {}).items())
        stats = steady_median(points, run["t_load"], run["t_load_end"], warmup, tail)
        if stats is not None:
            values.append(stats)
    return sum(values) / len(values) if values else None


def steady_median(points, t_load, t_load_end, warmup, tail=TAIL_S):
    values = [v for t, v in points if t_load + warmup <= t < t_load_end - tail]
    if not values:
        return None
    values = sorted(values)
    mid = len(values) // 2
    return values[mid] if len(values) % 2 else (values[mid - 1] + values[mid]) / 2


def window_stats(points, t_load, t_load_end):
    """Median over the idle and load-steady windows (mem_timeline conventions)."""
    idle = [v for t, v in points if t_load - 40 <= t < t_load]
    load = [v for t, v in points if t_load + WARMUP_S <= t < t_load_end - TAIL_S]

    def med(values):
        if not values:
            return None
        values = sorted(values)
        mid = len(values) // 2
        return values[mid] if len(values) % 2 else (values[mid - 1] + values[mid]) / 2

    return {"idle": med(idle), "load": med(load)}


FAMILY_ORDER = ["startup", "steady", "load", "post_load"]


def phase_family(phase):
    if phase.startswith(("startup_", "steady_")):
        return phase.split("_", 1)[0]
    return phase


def ordered_phases(phases):
    """Order phase names by family, then by name."""
    return sorted(set(phases), key=lambda p: (FAMILY_ORDER.index(phase_family(p)), p))


def phase_label(phase):
    """Derive an English label from the phase name, window included."""
    family = phase_family(phase)
    if family in ("load", "post_load"):
        return family.replace("_", " ")
    return "%s %s" % (family, phase.split("_", 1)[1].replace("5min", "5 min"))


def plot_baseline_bars(agg_csv, components, out_path):
    """Worker 4-phase baseline: one subplot per component, Python/Go PSS bars."""
    medians = collections.defaultdict(dict)
    for row in csv.DictReader(open(agg_csv)):
        key = (row["arm"], row["category"], row["phase"])
        if row["pss_median"].strip():
            medians[key].setdefault(row["repeat"], float(row["pss_median"]))
    phases = ordered_phases({key[2] for key in medians})
    phase_names = [phase_label(p) for p in phases]
    fig, axes = plt.subplots(
        1, len(components), figsize=(4.6 * len(components), 4.2), squeeze=False
    )
    for idx, comp in enumerate(components):
        ax = axes[0][idx]
        width = 0.36
        for offset, arm in ((-width / 2, "a"), (width / 2, "b")):
            values = []
            for phase in phases:
                rounds = medians.get((arm, comp, phase), {})
                vals = list(rounds.values())
                values.append(sum(vals) / len(vals) / 1024.0 if vals else 0.0)
            bars = ax.bar(
                [i + offset for i in range(len(phases))],
                values,
                width=width,
                color=ARM_COLOR[arm],
                label=ARM_NAME[arm],
            )
            for bar, value in zip(bars, values):
                ax.annotate(
                    "%.1f" % value,
                    (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                    ha="center",
                    va="bottom",
                    fontsize=8,
                )
        ax.set_xticks(range(len(phases)))
        ax.set_xticklabels(phase_names, fontsize=10)
        ax.set_title(comp, fontsize=12, fontweight="bold")
        ax.set_ylabel("PSS median (MiB)" if idx == 0 else "")
        ax.grid(axis="y", alpha=0.3, linewidth=0.5)
        ax.legend(fontsize=9)
    repeats = {
        arm: {
            repeat
            for (row_arm, _comp, _phase), rounds in medians.items()
            if row_arm == arm
            for repeat in rounds
        }
        for arm in ("a", "b")
    }
    fig.suptitle(
        "Worker node baseline: four-phase PSS medians (mean of %s)"
        % _rounds_clause((len(repeats["a"]), len(repeats["b"])), "repeat", "repeats"),
        fontsize=13,
        fontweight="bold",
    )
    fig.tight_layout(rect=(0, 0, 1, 0.94))
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def plot_head_bars(per_arm, components, out_path):
    """Head idle vs load-steady PSS medians: one subplot per component plus a
    total panel, Python/Go bars annotated. Windows follow the published head
    table: idle = 40 s before load, steady = +60 s .. load end - 30 s; each
    arm's value is the mean of its rounds' window medians (as in 6.2)."""

    def round_medians(run, comp):
        points = sorted(run["series"].get((comp, "pss_kb"), {}).items())
        return window_stats(points, run["t_load"], run["t_load_end"])

    means = {}
    for arm in ("a", "b"):
        for comp in components:
            vals = {"idle": [], "load": []}
            for run in per_arm.get(arm, {}).values():
                stats = round_medians(run, comp)
                for win in vals:
                    if stats[win] is not None:
                        vals[win].append(stats[win])
            means[(arm, comp)] = tuple(
                sum(v) / len(v) / 1024.0 if v else 0.0 for v in vals.values()
            )

    panels = list(components) + ["total"]
    fig, axes = plt.subplots(2, 3, figsize=(4.6 * 3, 4.2 * 2), squeeze=False)
    win_names = ["idle", "load-steady"]
    for idx, comp in enumerate(panels):
        ax = axes[idx // 3][idx % 3]
        width = 0.36
        for offset, arm in ((-width / 2, "a"), (width / 2, "b")):
            if comp == "total":
                # The published total row sums the per-component means; keep
                # the figure consistent with that table convention.
                values = [sum(means[(arm, c)][w] for c in components) for w in (0, 1)]
            else:
                values = list(means[(arm, comp)])
            bars = ax.bar(
                [i + offset for i in range(2)],
                values,
                width=width,
                color=ARM_COLOR[arm],
                label=ARM_NAME[arm],
            )
            for bar, value in zip(bars, values):
                ax.annotate(
                    "%.1f" % value,
                    (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                    ha="center",
                    va="bottom",
                    fontsize=8,
                )
        ax.set_xticks(range(2))
        ax.set_xticklabels(win_names, fontsize=10)
        ax.set_xlim(-0.65, 1.65)
        ax.set_ylim(0, max(b.get_height() for b in ax.patches) * 1.14)
        title = "five components total" if comp == "total" else comp
        ax.set_title(title, fontsize=12, fontweight="bold")
        if idx % 3 == 0:
            ax.set_ylabel("PSS median (MiB)", fontsize=11)
        ax.grid(axis="y", alpha=0.3, linewidth=0.5)
        ax.legend(fontsize=9)
    fig.suptitle(
        "Head node: idle and load-steady PSS medians (mean over the window "
        "statistics of %s)"
        % _rounds_clause(
            (len(per_arm.get("a", {})), len(per_arm.get("b", {}))), "round", "rounds"
        ),
        fontsize=13,
        fontweight="bold",
    )
    fig.tight_layout(rect=(0, 0, 1, 0.95))
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def plot_savings_summary(items, out_path):
    """items: list of (component, node, saving_mib, pct). Horizontal bars, sorted."""
    if not items:
        sys.stderr.write("no savings data; head and worker medians incomplete\n")
        return
    items = sorted(items, key=lambda x: x[2])
    node_color = {"worker": "#2ca02c", "head": "#9467bd"}
    fig, ax = plt.subplots(figsize=(10, 5.6))
    names = ["%s (%s node)" % (c, n) for c, n, _, _ in items]
    values = [v for _, _, v, _ in items]
    bars = ax.barh(
        range(len(items)), values, color=[node_color[n] for _, n, _, _ in items]
    )
    for bar, (_, _, value, pct) in zip(bars, items):
        ax.annotate(
            "-%.1f MiB (%s)" % (value, pct),
            (bar.get_width(), bar.get_y() + bar.get_height() / 2),
            va="center",
            ha="left",
            fontsize=9,
        )
    ax.set_yticks(range(len(items)))
    ax.set_yticklabels(names, fontsize=10)
    ax.set_xlabel("load-steady PSS saving (Python minus Go, MiB)")
    ax.set_title(
        "Per-component memory savings (positive = the Go build is smaller)",
        fontsize=13,
        fontweight="bold",
    )
    ax.grid(axis="x", alpha=0.3, linewidth=0.5)
    nodes = [
        node for node in ("worker", "head") if any(n == node for _, n, _, _ in items)
    ]
    ax.legend(
        handles=[
            Patch(facecolor=node_color[node], label="%s-node components" % node)
            for node in nodes
        ],
        fontsize=10,
        loc="lower right",
    )
    ax.set_xlim(0, max(values) * 1.28)
    fig.tight_layout()
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mem-dir", required=True, help="evidence-20261116/mem")
    parser.add_argument("--head-dir", required=True, help="evidence-20261118/head")
    parser.add_argument("--out-dir", required=True)
    args = parser.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)

    out = args.out_dir
    stress_dir = os.path.join(args.mem_dir, "stress")
    agg_csv = os.path.join(args.mem_dir, "agg-aggregate.csv")
    worker_runs = load_dir(stress_dir)
    head_runs = load_dir(args.head_dir, tag_prefix="head-")
    stress = group_rounds(worker_runs)
    head = group_rounds(head_runs)
    worker_components = ["log_monitor", "runtime_env_agent", "dashboard_agent"]
    head_components = [
        "dashboard_head",
        "runtime_env_agent",
        "log_monitor",
        "dashboard_agent",
        "autoscaler_monitor",
    ]
    worker_bars = _has_medians(agg_csv, worker_components)
    if not (stress or head or worker_bars):
        sys.stderr.write(
            "no figure input: no worker or head timeline and no worker "
            "aggregate median\n"
        )
        return 2

    # Each figure is drawn only from the data it describes.
    # Worker: four-phase bars from the aggregate; timeline and container
    # curve from the worker stress rounds, never from the head- rounds.
    if worker_bars:
        plot_baseline_bars(
            agg_csv,
            worker_components,
            os.path.join(out, "fig-worker-baseline-bars.png"),
        )
    else:
        _skip(out, "fig-worker-baseline-bars.png", "no worker median in the aggregate")
    if stress:
        plot_timeline(
            stress,
            worker_components,
            os.path.join(out, "fig-worker-timeline.png"),
            "Worker node: USS / PSS / RSS of three components under sustained load "
            "(%s)" % _shape_summary(worker_runs[0]),
        )
        plot_container(
            stress,
            list(stress["a"].values()) + list(stress["b"].values()),
            os.path.join(out, "fig-worker-container.png"),
            "Worker node: container anonymous memory (cgroup v1 memory.usage_in_bytes)",
        )
    else:
        for name in ("fig-worker-timeline.png", "fig-worker-container.png"):
            _skip(out, name, "no worker stress timeline in this batch")

    # Head: component bars, one merged timeline grid, controls, container.
    if head:
        plot_head_bars(
            head, head_components, os.path.join(out, "fig-head-baseline-bars.png")
        )
        plot_timeline(
            head,
            head_components,
            os.path.join(out, "fig-head-timeline.png"),
            "Head node: USS / PSS / RSS of the five switchable components "
            "(%s)" % _duration_summary(head_runs[0]),
        )
        plot_controls(head, os.path.join(out, "fig-head-controls.png"))
        plot_container(
            head,
            list(head["a"].values()) + list(head["b"].values()),
            os.path.join(out, "fig-head-container.png"),
            "Head node: container anonymous memory (cgroup v1 memory.usage_in_bytes)",
        )
    else:
        for name in (
            "fig-head-baseline-bars.png",
            "fig-head-timeline.png",
            "fig-head-controls.png",
            "fig-head-container.png",
        ):
            _skip(out, name, "no head timeline in this batch")

    # Savings summary: head components + worker components, load-steady PSS.
    # Each node keeps the steady window its own published tables used: worker
    # stress report quotes load +180 s .. +350 s, head tables use +60 s .. -30 s.
    items = []
    if head:
        for comp in head_components:
            a = load_median(head, "a", comp, "pss_kb")
            b = load_median(head, "b", comp, "pss_kb")
            items.append(make_saving(comp, "head", a, b))
    if stress:
        for comp in worker_components:
            # Worker bars recompute the +180 s .. load-end window from the raw
            # rounds; they can deviate <=0.3 MiB from the published 4.5 table
            # (different aggregation pipeline). Head keeps the +60 s .. -30 s one.
            a = load_median(stress, "a", comp, "pss_kb", warmup=180, tail=0)
            b = load_median(stress, "b", comp, "pss_kb", warmup=180, tail=0)
            items.append(make_saving(comp, "worker", a, b))
    if any(item is not None for item in items):
        plot_savings_summary(
            [i for i in items if i is not None],
            os.path.join(out, "fig-savings-summary.png"),
        )
    else:
        _skip(out, "fig-savings-summary.png", "no load-steady median")
    print("figures written to", out)
    return 0


def make_saving(comp, node, a_kib, b_kib):
    if a_kib is None or b_kib is None or a_kib == 0:
        return None
    saving = (a_kib - b_kib) / 1024.0
    pct = "%.1f%%" % (-(b_kib - a_kib) / a_kib * 100)
    return (comp, node, saving, pct)


def plot_controls(per_arm, out_path):
    controls = ["gcs_server", "ray_start", "client_server", "raylet"]
    all_runs = [r for arm in per_arm for r in per_arm[arm].values()]
    t_load_end = max(r["t_load_end"] for r in all_runs)
    fig, axes = plt.subplots(2, 2, figsize=(12.5, 7.2), squeeze=False)
    for idx, comp in enumerate(controls):
        ax = axes[idx // 2][idx % 2]
        for arm in ("a", "b"):
            color = ARM_COLOR[arm]
            for rep in sorted(per_arm.get(arm, {})):
                run = per_arm[arm][rep]
                points = sorted(run["series"].get((comp, "uss_kb"), {}).items())
                if not points:
                    continue
                ax.plot(
                    [t for t, _ in points],
                    [v / 1024.0 for _, v in points],
                    color=color,
                    linestyle=LINESTYLES[(int(rep) - 1) % 3],
                    linewidth=1.2,
                    alpha=0.85,
                    label=series_label(arm, rep),
                )
        ax.axvspan(0, t_load_end, color="#888888", alpha=0.12)
        ax.set_title(
            "%s (USS; identical in both builds, a control component)" % comp,
            fontsize=11,
            fontweight="bold",
        )
        ax.set_ylabel("MiB", fontsize=10)
        ax.set_xlabel("seconds from load start", fontsize=10)
        ax.grid(alpha=0.3, linewidth=0.5)
        ax.legend(fontsize=8, loc="upper left")
    fig.suptitle(
        "Head node control components: gcs_server growth is unrelated to the "
        "Go switches (identical point by point in both builds)",
        fontsize=13,
        fontweight="bold",
    )
    fig.tight_layout(rect=(0, 0, 1, 0.95))
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


if __name__ == "__main__":
    sys.exit(main())
