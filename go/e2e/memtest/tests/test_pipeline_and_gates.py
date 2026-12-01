"""Pipeline contract tests: the phases must compose on real-shaped evidence.

Built after review findings C1 (phases wired to filenames no phase produces),
C2 (dry-run overwrites evidence), C3 (provenance records the archive call),
I4 (leak slope gate unimplemented), I5 (flags silently ignored), and I10 (no
test ran two phases in sequence).
"""

import csv
import os
import subprocess
import sys

TESTS = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(TESTS)
MEMTEST = os.path.join(ROOT, "memtest")
STUBBIN = os.path.join(TESTS, "bin")
sys.path.insert(0, os.path.join(ROOT, "tools"))

CATEGORIES = {
    "raylet": 20000,
    "ray_start": 5000,
    "log_monitor": 40000,
    "runtime_env_agent": 30000,
    "dashboard_agent": 60000,
    "worker": 1000,
    "other": 500,
}
# Arm b (Go) is uniformly lighter; raylet differs by 1% so the control passes.
ARM_B_FACTOR = {c: (0.4 if c != "raylet" else 0.99) for c in CATEGORIES}


def run_memtest(args, real_kubectl=False):
    env = dict(os.environ)
    env["PATH"] = ("" if real_kubectl else STUBBIN + os.path.sep) + env["PATH"].replace(
        STUBBIN + os.pathsep, ""
    )
    if not real_kubectl:
        env["PATH"] = STUBBIN + os.pathsep + env["PATH"]
    return subprocess.run([MEMTEST] + args, capture_output=True, text=True, env=env)


def _write_raw_tree(evidence_mem):
    raw = os.path.join(evidence_mem, "raw")
    os.makedirs(raw, exist_ok=True)
    stamp = 1_000_000
    for arm in ("a", "b"):
        for repeat in ("1", "2"):
            for phase, count in (
                ("startup_30s", 5),
                ("steady_5min", 5),
                ("load", 60),
                ("post_load", 5),
            ):
                name = "%s-%s-%s.csv" % (
                    arm,
                    repeat,
                    phase if phase != "steady_5min" else "idle-steady",
                )
                proc_path = os.path.join(raw, name)
                cg_path = proc_path[: -len(".csv")] + ".cgroup.csv"
                pss_sum = 0
                with open(proc_path, "w", newline="") as pf, open(
                    cg_path, "w", newline=""
                ) as cf:
                    pw = csv.DictWriter(
                        pf,
                        fieldnames=[
                            "ts_iso",
                            "epoch_ms",
                            "arm",
                            "repeat",
                            "scenario",
                            "phase",
                            "pod",
                            "node",
                            "pid",
                            "category",
                            "comm",
                            "exe",
                            "cmdline",
                            "rss_kb",
                            "pss_kb",
                            "uss_kb",
                            "private_dirty_kb",
                            "private_clean_kb",
                            "shared_clean_kb",
                            "swap_kb",
                            "vmhwm_kb",
                            "ppid",
                        ],
                    )
                    cw = csv.DictWriter(
                        cf,
                        fieldnames=[
                            "ts_iso",
                            "epoch_ms",
                            "arm",
                            "repeat",
                            "scenario",
                            "phase",
                            "pod",
                            "node",
                            "mem_current_bytes",
                            "mem_peak_bytes",
                        ],
                    )
                    pw.writeheader()
                    cw.writeheader()
                    for i in range(count):
                        pss_sum = 0
                        for cat, base in CATEGORIES.items():
                            value = base * (ARM_B_FACTOR[cat] if arm == "b" else 1.0)
                            pss_sum += value
                            pw.writerow(
                                {
                                    "ts_iso": "t",
                                    "epoch_ms": stamp,
                                    "arm": arm,
                                    "repeat": repeat,
                                    "scenario": "load" if phase == "load" else "idle",
                                    "phase": phase,
                                    "pod": "p",
                                    "node": "n",
                                    "pid": 1,
                                    "category": cat,
                                    "comm": "c",
                                    "exe": "e",
                                    "cmdline": "x",
                                    "rss_kb": value * 1.2,
                                    "pss_kb": value,
                                    "uss_kb": value * 0.9,
                                    "private_dirty_kb": value,
                                    "private_clean_kb": 0,
                                    "shared_clean_kb": value * 0.3,
                                    "swap_kb": 0,
                                    "vmhwm_kb": value,
                                    "ppid": 0,
                                }
                            )
                        cw.writerow(
                            {
                                "ts_iso": "t",
                                "epoch_ms": stamp,
                                "arm": arm,
                                "repeat": repeat,
                                "scenario": "load" if phase == "load" else "idle",
                                "phase": phase,
                                "pod": "p",
                                "node": "n",
                                "mem_current_bytes": int(pss_sum * 1024),
                                "mem_peak_bytes": int(pss_sum * 1024),
                            }
                        )
                        stamp += 1000


def test_pipeline_aggregate_gates_table_compose(tmp_path):
    outdir = str(tmp_path)
    evidence = os.path.join(outdir, "evidence-b1", "mem")
    _write_raw_tree(evidence)
    common = ["--batch", "b1", "--outdir", outdir]
    r = run_memtest(["aggregate"] + common)
    assert r.returncode == 0, r.stdout + r.stderr
    assert os.path.exists(os.path.join(evidence, "agg-aggregate.csv"))
    r = run_memtest(["gates"] + common)
    assert "gates passed" in r.stdout, r.stdout + r.stderr
    assert r.returncode == 0, r.stdout
    r = run_memtest(["report-table"] + common)
    assert r.returncode == 0, r.stdout + r.stderr
    assert (
        os.path.exists(os.path.join(evidence, "table-savings.md"))
        or os.path.exists(os.path.join(evidence, "table-uss.md"))
        or any(f.startswith("table") for f in os.listdir(evidence))
    )


def test_dry_run_leaves_outdir_untouched(tmp_path):
    outdir = os.path.join(str(tmp_path), "fresh")
    r = run_memtest(
        [
            "collect-worker",
            "--dry-run",
            "--batch",
            "d1",
            "--kubeconfig",
            "/nonexistent",
            "--namespace",
            "test",
            "--cr-py",
            "/tmp/py.yaml",
            "--cr-go",
            "/tmp/go.yaml",
            "--outdir",
            outdir,
            "--impl",
            "py",
            "--repeat",
            "1",
        ]
    )
    assert r.returncode == 0
    assert not os.path.exists(outdir)


def test_flag_not_consumed_by_phase_is_rejected():
    r = run_memtest(
        [
            "collect-worker",
            "--dry-run",
            "--batch",
            "d1",
            "--kubeconfig",
            "/x",
            "--namespace",
            "n",
            "--cr-py",
            "/p",
            "--cr-go",
            "/g",
            "--outdir",
            "/tmp/o",
            "--impl",
            "py",
            "--repeat",
            "1",
            "--load-duration",
            "600",
        ]
    )
    assert r.returncode == 2
    assert "--load-duration" in r.stderr


def test_archive_reads_run_provenance_and_commit(tmp_path):
    outdir = str(tmp_path)
    raw = os.path.join(outdir, "evidence-b1", "mem", "raw")
    stress = os.path.join(outdir, "evidence-b1", "mem", "stress")
    os.makedirs(raw)
    os.makedirs(stress)
    with open(os.path.join(raw, "params-a-1.txt"), "w") as fh:
        fh.write("impl=py\nload_seconds=20\nnum_tasks=3\n")
    with open(os.path.join(stress, "image-a-1.txt"), "w") as fh:
        fh.write("sha256:abc123\n")
    r = run_memtest(["archive", "--batch", "b1", "--outdir", outdir])
    assert r.returncode == 0
    text = open(os.path.join(outdir, "provenance-b1.txt")).read()
    assert "load_seconds=20" in text and "num_tasks=3" in text
    assert "image_a_1=sha256:abc123" in text
    assert "commit=" in text


def test_gates_fails_when_head_claimed_but_missing(tmp_path):
    outdir = str(tmp_path)
    stress = os.path.join(outdir, "evidence-b1", "mem", "stress")
    os.makedirs(stress)
    with open(os.path.join(stress, "collected.txt"), "w") as fh:
        fh.write("target=head tag=head-a-1\n")
    _write_raw_tree(os.path.join(outdir, "evidence-b1", "mem"))
    r = run_memtest(["aggregate", "--batch", "b1", "--outdir", outdir])
    assert r.returncode == 0, r.stdout + r.stderr
    r = run_memtest(["gates", "--batch", "b1", "--outdir", outdir])
    assert r.returncode == 1
    assert "head" in r.stdout


class TestDriftGate:
    def _timeline(self, path, slope_kb_per_min):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["epoch_ms", "category", "pss_kb"])
            base = 30000
            for i in range(120):
                w.writerow(
                    [1000 * i, "log_monitor", base + slope_kb_per_min * i / 60.0]
                )

    def test_leaking_component_fails_gate(self, tmp_path):
        import mem_gates

        evidence = str(tmp_path)
        os.makedirs(os.path.join(evidence, "raw"))
        self._timeline(os.path.join(evidence, "stress", "a-1-timeline.csv"), 10.0)
        _name, ok, detail = mem_gates.check_drift(os.path.join(evidence, "stress"), 0.5)
        assert not ok
        assert "log_monitor" in detail

    def test_flat_component_passes_gate(self, tmp_path):
        import mem_gates

        evidence = str(tmp_path)
        os.makedirs(os.path.join(evidence, "raw"))
        self._timeline(os.path.join(evidence, "stress", "a-1-timeline.csv"), 0.0)
        _name, ok, detail = mem_gates.check_drift(os.path.join(evidence, "stress"), 0.5)
        assert ok

    def test_two_flat_runs_sharing_epoch_stamps_stay_isolated(self, tmp_path):
        # Regression: runs share epoch stamps; merging them turned the arm
        # level difference itself into a slope and failed the gate.
        import csv as _csv

        import mem_gates

        evidence = str(tmp_path)
        os.makedirs(os.path.join(evidence, "raw"))
        stress = os.path.join(evidence, "stress")
        self._timeline(os.path.join(stress, "a-1-timeline.csv"), 0.0)
        with open(os.path.join(stress, "b-1-timeline.csv"), "w", newline="") as fh:
            w = _csv.writer(fh)
            w.writerow(["epoch_ms", "category", "pss_kb"])
            for i in range(120):
                w.writerow([1000 * i, "log_monitor", 12000])
        _name, ok, detail = mem_gates.check_drift(stress, 0.5)
        assert ok, detail
