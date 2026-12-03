"""Tests for the report renderer and the memtest report phase."""

import csv
import json
import os
import subprocess

import mem_report_render as rr

TESTS = os.path.dirname(os.path.abspath(__file__))
MEMTEST = os.path.join(os.path.dirname(TESTS), "memtest")


def _results(tmp_path):
    cases = [
        {
            "case_id": "driver_app",
            "group": "core_execution",
            "verdict": "PASS",
            "duration_s": 3.0,
            "exit_code": 0,
            "log_path": "a.log",
            "summary": "ok",
        },
        {
            "case_id": "zero_copy",
            "group": "core_execution",
            "verdict": "FAIL",
            "duration_s": 5.0,
            "exit_code": 1,
            "log_path": "b.log",
            "summary": "crash",
        },
        {
            "case_id": "gpu",
            "group": "security_resilience",
            "verdict": "NOT-RUN",
            "summary": "no gpu",
        },
        {
            "case_id": "auth",
            "group": "security_resilience",
            "verdict": "PASS(受限)",
            "summary": "partial",
        },
    ]
    path = tmp_path / "results.json"
    path.write_text(json.dumps({"source": "run_fleet.sh", "cases": cases}))
    return str(path)


def _aggregate(tmp_path):
    path = tmp_path / "agg-aggregate.csv"
    with open(path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(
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
        w.writerow(
            ["a", "1", "log_monitor", "steady_300s", 60, 0, 51200, 52000, 52224, 69632]
        )
        w.writerow(
            ["b", "1", "log_monitor", "steady_300s", 60, 0, 10240, 11000, 10752, 20480]
        )
        w.writerow(["a", "1", "dashboard_agent", "steady_300s", 60, 0, "", "", "", ""])
    return str(path)


def _run(args):
    return rr.main(args)


def test_functional_both_languages(tmp_path):
    res = _results(tmp_path)
    for lang, marker in (("en", "Functional Validation Report"), ("zh", "功能测试报告")):
        out = tmp_path / ("f-%s.md" % lang)
        assert (
            _run(
                [
                    "--kind",
                    "functional",
                    "--lang",
                    lang,
                    "--results",
                    res,
                    "--output",
                    str(out),
                ]
            )
            == 0
        )
        text = out.read_text(encoding="utf-8")
        assert marker in text
        assert "driver_app" in text
        assert "50.0%" in text  # 2 of 4 pass incl. limited
        assert "66.7%" in text  # 2 of 3 executed
        assert "{{CASE_ROWS}}" not in text


def test_unfilled_placeholder_is_explicit_not_invented(tmp_path):
    out = tmp_path / "f.md"
    _run(
        [
            "--kind",
            "functional",
            "--lang",
            "en",
            "--results",
            _results(tmp_path),
            "--output",
            str(out),
        ]
    )
    assert "To be completed" in out.read_text()


def test_memory_missing_values_are_na_not_zero(tmp_path):
    out = tmp_path / "m.md"
    assert (
        _run(
            [
                "--kind",
                "memory",
                "--lang",
                "zh",
                "--aggregate",
                _aggregate(tmp_path),
                "--output",
                str(out),
            ]
        )
        == 0
    )
    text = out.read_text(encoding="utf-8")
    assert "-79.4%" in text
    row = [l for l in text.splitlines() if l.startswith("| dashboard_agent | PSS")][0]
    assert "n/a" in row and " 0.0 " not in row


def test_memory_failed_check_surfaces(tmp_path):
    checks = tmp_path / "agg-checks.csv"
    checks.write_text("check,passed,verdict,detail\nrepeat_missing:a,False,,only one\n")
    out = tmp_path / "m.md"
    _run(
        [
            "--kind",
            "memory",
            "--lang",
            "en",
            "--aggregate",
            _aggregate(tmp_path),
            "--checks",
            str(checks),
            "--output",
            str(out),
        ]
    )
    assert "failed checks present: repeat_missing:a" in out.read_text()


def test_missing_input_exits_2(tmp_path):
    assert (
        _run(
            [
                "--kind",
                "functional",
                "--results",
                str(tmp_path / "none.json"),
                "--output",
                str(tmp_path / "o.md"),
            ]
        )
        == 2
    )
    assert _run(["--kind", "memory", "--output", str(tmp_path / "o.md")]) == 2


def test_memtest_report_dry_run_and_validation(tmp_path):
    r = subprocess.run(
        [
            MEMTEST,
            "report",
            "--batch",
            "b",
            "--outdir",
            str(tmp_path),
            "--kind",
            "functional",
            "--results",
            "x.json",
            "--dry-run",
        ],
        capture_output=True,
        text=True,
    )
    assert r.returncode == 0 and "PLAN:" in r.stdout
    r = subprocess.run(
        [MEMTEST, "report", "--batch", "b", "--outdir", str(tmp_path)],
        capture_output=True,
        text=True,
    )
    assert r.returncode == 2 and "--kind" in r.stderr


def test_memory_embeds_existing_figures_and_marks_missing(tmp_path):
    figs = tmp_path / "figs"
    figs.mkdir()
    (figs / "fig-head-baseline-bars.png").write_bytes(b"PNG")
    out = tmp_path / "m-figs.md"
    assert (
        _run(
            [
                "--kind",
                "memory",
                "--lang",
                "zh",
                "--aggregate",
                _aggregate(tmp_path),
                "--figures-dir",
                str(figs),
                "--output",
                str(out),
            ]
        )
        == 0
    )
    text = out.read_text(encoding="utf-8")
    assert "![head 节点五组件空闲与负载稳态 PSS 对比柱状图](figs/fig-head-baseline-bars.png)" in text
    assert "待附图表（可执行 ./memtest figures 生成）：`fig-worker-timeline.png`" in text
