"""Figure contract tests: a figure must describe the data it was drawn from.

Built after the 2026-11-23 real-cluster campaign. That batch's stress
directory held head timelines only, and the figure tool read every
``*-timeline.csv`` as a worker stress round: the worker timeline, the worker
container curve and the worker rows of the savings summary were drawn from
head rounds under worker titles, the bar titles stated a fixed round count
the batch did not have, and a batch without any timeline failed outright.
"""

import csv
import os
import sys

import matplotlib.axes
import matplotlib.figure

TESTS = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(TESTS), "tools"))

WORKER_COMPONENTS = ["log_monitor", "runtime_env_agent", "dashboard_agent"]
PHASES = ["startup_30s", "steady_300s", "load", "post_load"]
HEAD_FIGURES = [
    "fig-head-baseline-bars.png",
    "fig-head-timeline.png",
    "fig-head-controls.png",
    "fig-head-container.png",
]
WORKER_STRESS_FIGURES = ["fig-worker-timeline.png", "fig-worker-container.png"]
WORKER_BARS = "fig-worker-baseline-bars.png"
SAVINGS = "fig-savings-summary.png"

# Idle levels in kB per component. The Go build is lighter for the switchable
# components; the control components keep the same level in both builds.
LEVELS = {
    "dashboard_head": 300000,
    "runtime_env_agent": 48000,
    "log_monitor": 44000,
    "dashboard_agent": 74000,
    "autoscaler_monitor": 50000,
    "gcs_server": 50000,
    "raylet": 26000,
    "ray_start": 64000,
    "client_server": 45000,
}
GO_FACTOR = {
    "dashboard_head": 0.4,
    "runtime_env_agent": 0.5,
    "log_monitor": 0.3,
    "dashboard_agent": 0.3,
    "autoscaler_monitor": 0.7,
}

WORKER_WINDOW = (
    "load_start_epoch_s=%d idle_lead_s=60 load_seconds=360 "
    "load_tasks=10 calc_cpus=1 timeline_total=480"
)
HEAD_WINDOW = (
    "load_start_epoch_s=%d idle_lead_s=60 load_seconds=360 "
    "load_tasks=8 calc_cpus=0.25 timeline_total=480"
)


def _level(arm, comp):
    factor = GO_FACTOR.get(comp, 1.0) if arm == "b" else 1.0
    return LEVELS[comp] * factor


def _write_timeline(timeline_dir, tag, arm, repeat, window):
    """One 480 s timeline at 1 Hz: 60 s idle, 360 s load, 60 s recovery."""
    os.makedirs(timeline_dir, exist_ok=True)
    load_start = 1_000_000
    with open(
        os.path.join(timeline_dir, tag + "-timeline.csv"), "w", newline=""
    ) as proc, open(
        os.path.join(timeline_dir, tag + "-timeline.cgroup.csv"), "w", newline=""
    ) as cg:
        pw = csv.writer(proc)
        pw.writerow(
            ["epoch_ms", "arm", "repeat", "category", "uss_kb", "pss_kb", "rss_kb"]
        )
        cw = csv.writer(cg)
        cw.writerow(["epoch_ms", "mem_current_bytes"])
        for i in range(480):
            epoch_ms = (load_start + i - 60) * 1000
            total = 0
            for comp in sorted(LEVELS):
                value = _level(arm, comp)
                pw.writerow(
                    [epoch_ms, arm, repeat, comp, value, value * 1.1, value * 1.5]
                )
                total += value
            cw.writerow([epoch_ms, int(total * 1024)])
    with open(os.path.join(timeline_dir, "window-%s.txt" % tag), "w") as fh:
        fh.write((window % load_start) + "\n")


def _write_agg(mem, repeats):
    """Worker four-phase medians in the column layout mem_aggregate writes."""
    os.makedirs(mem, exist_ok=True)
    with open(os.path.join(mem, "agg-aggregate.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["arm", "category", "phase", "repeat", "pss_median"])
        for arm in ("a", "b"):
            for comp in WORKER_COMPONENTS:
                for phase in PHASES:
                    for repeat in repeats:
                        w.writerow([arm, comp, phase, repeat, _level(arm, comp) * 1.1])


def _run(mem_dir, head_dir, out_dir, monkeypatch):
    """Run the tool's main() and collect every suptitle and legend label.

    Rendering is skipped: savefig only creates the output file, because these
    tests assert which figures a batch produces and what their titles say.
    """
    titles, legend_labels = [], []

    def suptitle(self, text, **kwargs):
        titles.append(text)

    def legend(self, *args, **kwargs):
        legend_labels.extend(h.get_label() for h in kwargs.get("handles", []))

    def savefig(self, path, **kwargs):
        with open(path, "wb"):
            pass

    monkeypatch.setattr(matplotlib.figure.Figure, "suptitle", suptitle)
    monkeypatch.setattr(matplotlib.axes.Axes, "legend", legend)
    monkeypatch.setattr(matplotlib.figure.Figure, "savefig", savefig)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "mem_report_figures.py",
            "--mem-dir",
            mem_dir,
            "--head-dir",
            head_dir,
            "--out-dir",
            out_dir,
        ],
    )
    import mem_report_figures

    code = mem_report_figures.main()
    return code, titles, [l for l in legend_labels if l.endswith("-node components")]


def _exists(out_dir, name):
    return os.path.exists(os.path.join(out_dir, name))


def _head_only_batch(tmp_path, repeats=("1", "2")):
    """The suite's head-plus-worker layout: head timelines in stress/, worker
    four-phase medians in the aggregate, no worker stress timeline."""
    mem = os.path.join(str(tmp_path), "mem")
    stress = os.path.join(mem, "stress")
    _write_timeline(stress, "head-a-1", "a", "1", HEAD_WINDOW)
    _write_timeline(stress, "head-b-1", "b", "1", HEAD_WINDOW)
    _write_agg(mem, repeats)
    return mem, stress, os.path.join(str(tmp_path), "figures")


def test_worker_stress_figures_are_not_drawn_from_head_timelines(tmp_path, monkeypatch):
    mem, head_dir, out = _head_only_batch(tmp_path)
    code, _titles, _ = _run(mem, head_dir, out, monkeypatch)
    assert code == 0
    for name in HEAD_FIGURES + [WORKER_BARS]:
        assert _exists(out, name), name
    for name in WORKER_STRESS_FIGURES:
        assert not _exists(out, name), name


def test_skipped_figure_removes_the_stale_file_of_an_earlier_run(tmp_path, monkeypatch):
    mem, head_dir, out = _head_only_batch(tmp_path)
    os.makedirs(out)
    stale = os.path.join(out, WORKER_STRESS_FIGURES[0])
    with open(stale, "w"):
        pass
    code, _titles, _ = _run(mem, head_dir, out, monkeypatch)
    assert code == 0
    assert not os.path.exists(stale)


def test_worker_baseline_batch_without_timelines_renders_the_worker_bars(
    tmp_path, monkeypatch
):
    mem = os.path.join(str(tmp_path), "mem")
    _write_agg(mem, ("1", "2"))
    head_dir = os.path.join(str(tmp_path), "absent")
    out = os.path.join(str(tmp_path), "figures")
    code, _titles, _ = _run(mem, head_dir, out, monkeypatch)
    assert code == 0
    assert _exists(out, WORKER_BARS)
    for name in HEAD_FIGURES + WORKER_STRESS_FIGURES + [SAVINGS]:
        assert not _exists(out, name), name


def test_batch_without_any_figure_input_fails(tmp_path, monkeypatch):
    mem = os.path.join(str(tmp_path), "mem")
    os.makedirs(mem)
    code, _titles, _ = _run(
        mem, os.path.join(str(tmp_path), "absent"), str(tmp_path / "f"), monkeypatch
    )
    assert code == 2


def test_titles_state_the_round_count_of_the_batch(tmp_path, monkeypatch):
    mem, head_dir, out = _head_only_batch(tmp_path, repeats=("1",))
    code, titles, _ = _run(mem, head_dir, out, monkeypatch)
    assert code == 0
    head_title = [t for t in titles if t.startswith("Head node:")][0]
    worker_title = [t for t in titles if t.startswith("Worker node baseline:")][0]
    assert "statistics of three rounds" not in head_title
    assert "statistics of one round," in head_title
    assert "mean of two repeats" not in worker_title
    assert "mean of one repeat," in worker_title


def test_title_states_each_builds_round_count_when_they_differ(tmp_path, monkeypatch):
    mem = os.path.join(str(tmp_path), "mem")
    stress = os.path.join(mem, "stress")
    for tag, arm, rep in (("head-a-1", "a", "1"), ("head-a-2", "a", "2")):
        _write_timeline(stress, tag, arm, rep, HEAD_WINDOW)
    _write_timeline(stress, "head-b-1", "b", "1", HEAD_WINDOW)
    _write_agg(mem, ("1", "2"))
    out = os.path.join(str(tmp_path), "figures")
    code, titles, _ = _run(mem, stress, out, monkeypatch)
    assert code == 0
    head_title = [t for t in titles if t.startswith("Head node:")][0]
    assert (
        "statistics of two rounds for the Python build and one round for the Go build"
        in head_title
    )
    worker_title = [t for t in titles if t.startswith("Worker node baseline:")][0]
    assert "mean of two repeats, Python build vs Go build" in worker_title


def test_worker_timeline_title_uses_the_worker_load_window(tmp_path, monkeypatch):
    mem = os.path.join(str(tmp_path), "mem")
    stress = os.path.join(mem, "stress")
    head_dir = os.path.join(str(tmp_path), "head")
    for tag, arm in (("a-1", "a"), ("b-1", "b")):
        _write_timeline(stress, tag, arm, "1", WORKER_WINDOW)
    for tag, arm in (("head-a-1", "a"), ("head-b-1", "b")):
        _write_timeline(head_dir, tag, arm, "1", HEAD_WINDOW)
    _write_agg(mem, ("1", "2"))
    out = os.path.join(str(tmp_path), "figures")
    code, titles, _ = _run(mem, head_dir, out, monkeypatch)
    assert code == 0
    for name in HEAD_FIGURES + WORKER_STRESS_FIGURES + [WORKER_BARS, SAVINGS]:
        assert _exists(out, name), name
    worker_title = [t for t in titles if t.startswith("Worker node:")][0]
    assert "360 s, 10 drivers x 1 CPU" in worker_title


def test_savings_summary_legend_lists_only_the_nodes_it_plots(tmp_path, monkeypatch):
    mem, head_dir, out = _head_only_batch(tmp_path)
    code, _titles, labels = _run(mem, head_dir, out, monkeypatch)
    assert code == 0
    assert _exists(out, SAVINGS)
    assert labels == ["head-node components"]
