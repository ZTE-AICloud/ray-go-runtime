#!/usr/bin/env python3
"""Assemble a functional or memory campaign report from structured evidence.

Functional reports consume the JSON written by run_fleet.sh and
test_go_system_components.py. Memory reports consume the aggregate and check
CSVs produced by mem_aggregate.py. Both render into the English or Chinese
templates; placeholders that no evidence can fill stay visible as an explicit
"to be completed" marker, never as an invented value.
"""

import argparse
import csv
import json
import os
import re
import sys

TEMPLATES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "templates")
PLACEHOLDER = re.compile(r"\{\{([A-Z0-9_]+)\}\}")
VERDICTS = ("PASS", "PASS(limited)", "FAIL", "NOT-RUN")

FIGURE_SPECS = {
    "WORKER_BAR_FIGURE": (
        "fig-worker-baseline-bars.png",
        "Worker four-phase PSS bar comparison (Python build vs Go build)",
        "worker 节点四相位 PSS 对比柱状图（Python 实现 vs Go 实现）",
    ),
    "WORKER_TIMELINE_FIGURE": (
        "fig-worker-timeline.png",
        "Worker 480 s sustained-load USS/PSS/RSS timeline",
        "worker 节点 480 s 持续压力 USS/PSS/RSS 时序折线图",
    ),
    "HEAD_BAR_FIGURE": (
        "fig-head-baseline-bars.png",
        "Head five-component PSS bar comparison (idle and load steady-state)",
        "head 节点五组件空闲与负载稳态 PSS 对比柱状图",
    ),
    "SAVINGS_SUMMARY_FIGURE": (
        "fig-savings-summary.png",
        "Per-component steady-state PSS savings summary bar chart",
        "各切换组件负载稳态 PSS 节省汇总柱状图",
    ),
    "HEAD_TIMELINE_FIGURE": (
        "fig-head-timeline.png",
        "Head switched-component USS/PSS/RSS timeline",
        "head 节点可切换组件 USS/PSS/RSS 时序折线图",
    ),
    "HEAD_CONTROLS_FIGURE": (
        "fig-head-controls.png",
        "Head control-component USS timeline",
        "head 节点对照组件 USS 时序折线图",
    ),
    "HEAD_CONTAINER_FIGURE": (
        "fig-head-container.png",
        "Head container anonymous memory timeline",
        "head 节点容器匿名内存时序折线图",
    ),
    "FUNCTIONAL_SUMMARY_FIGURE": (
        "fig-functional-summary.png",
        "Functional pass/fail/not-run distribution by capability group",
        "各能力面功能验证结果分布柱状图",
    ),
}


def figure_values(figures_dir, output_path, lang, keys):
    out = {}
    out_dir = os.path.dirname(os.path.abspath(output_path))
    for key in keys:
        fname, en_cap, zh_cap = FIGURE_SPECS[key]
        cap = zh_cap if lang == "zh" else en_cap
        if figures_dir and os.path.isfile(os.path.join(figures_dir, fname)):
            rel = os.path.relpath(os.path.join(figures_dir, fname), out_dir)
            out[key] = f"![{cap}]({rel})\n\n{cap}"
        else:
            note = (
                f"待附图表（可执行 ./memtest figures 生成）：`{fname}`（{cap}）"
                if lang == "zh"
                else f"Figure pending (run ./memtest figures): `{fname}` ({cap})"
            )
            out[key] = note
    return out


TEXT = {
    "en": {
        "todo": "To be completed (not derivable from collected evidence)",
        "na": "n/a",
        "limited": "PASS(limited)",
        "baseline": (
            "No prior-round data was supplied for these cases. A failed case "
            "without a baseline is a persistent capability gap, not a regression "
            "(inference, to be confirmed by dedicated diagnosis)."
        ),
        "no_defects": "No defect rows were supplied.",
        "rates": "{0:.1f}% ({1}/{2})",
        "template": {
            "functional": "functional-test-report.md",
            "memory": "memory-campaign-report.md",
        },
        "components": "Switched components",
        "headline": (
            "Steady-state PSS change from Python build to Go build, per "
            "component. Gate status: {gate}."
        ),
        "gate_pass": "all recorded checks passed",
        "gate_fail": "failed checks present: {names}",
        "gate_none": "no check file supplied",
    },
    "zh": {
        "todo": "待补充（无法由已采集证据推出）",
        "na": "n/a",
        "limited": "PASS(受限)",
        "baseline": ("本轮未提供前序轮次同验证项数据。无基线的失败项定性为持续存在的" "能力缺口，不作回归定性（推断，待专项定位确认）。"),
        "no_defects": "未提供缺陷记录。",
        "rates": "{0:.1f}%（{1}/{2}）",
        "template": {
            "functional": "functional-test-report.zh.md",
            "memory": "memory-campaign-report.zh.md",
        },
        "components": "被切换组件",
        "headline": "各组件稳态 PSS 由 Python 实现到 Go 实现的变化。门禁状态：{gate}。",
        "gate_pass": "全部已记录检查项通过",
        "gate_fail": "存在未通过检查项：{names}",
        "gate_none": "未提供检查结果文件",
    },
}


def _norm_verdict(value):
    value = (value or "").strip()
    if value in ("PASS(受限)", "PASS(limited)"):
        return "PASS(limited)"
    return value if value in VERDICTS else "NOT-RUN"


def load_functional(paths):
    """Merge case records from one or more results.json files."""
    cases, sources = [], []
    for path in paths:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
        sources.append(os.path.basename(path))
        for case in data.get("cases", []):
            case = dict(case)
            case["verdict"] = _norm_verdict(case.get("verdict"))
            case.setdefault("group", "ungrouped")
            case["source"] = data.get("source", os.path.basename(path))
            cases.append(case)
    return cases, sources


def functional_values(cases, sources, lang):
    t = TEXT[lang]
    counts = {v: 0 for v in VERDICTS}
    groups = {}
    for case in cases:
        counts[case["verdict"]] += 1
        groups.setdefault(case["group"], {v: 0 for v in VERDICTS})[case["verdict"]] += 1
    total = len(cases)
    executed = total - counts["NOT-RUN"]
    passed = counts["PASS"] + counts["PASS(limited)"]

    def rate(num, den):
        return t["rates"].format(100.0 * num / den, num, den) if den else t["na"]

    def shown(verdict):
        return t["limited"] if verdict == "PASS(limited)" else verdict

    case_rows, detail = [], []
    for case in cases:
        summary = (case.get("summary") or "").replace("|", "\\|").replace("\n", " ")
        case_rows.append(
            "| %s | %s | %s | %s |"
            % (
                case.get("case_id", t["na"]),
                case["group"],
                shown(case["verdict"]),
                summary,
            )
        )
        detail.append(
            "- `%s` (%s): %s, duration %ss, exit %s, log `%s`"
            % (
                case.get("case_id", t["na"]),
                case["group"],
                shown(case["verdict"]),
                case.get("duration_s", t["na"]),
                case.get("exit_code", t["na"]),
                case.get("log_path", t["na"]),
            )
        )
    stat_rows = [
        "| %s | %d | %d | %d | %d | %d |"
        % (g, sum(c.values()), c["PASS"], c["PASS(limited)"], c["FAIL"], c["NOT-RUN"])
        for g, c in sorted(groups.items())
    ]
    group_table = ["| group | cases |", "|---|---|"] + [
        "| %s | %d |" % (g, sum(c.values())) for g, c in sorted(groups.items())
    ]
    return {
        "CASE_ROWS": "\n".join(case_rows),
        "CASE_DETAILS": "\n".join(detail) or t["na"],
        "GROUP_STATS_ROWS": "\n".join(stat_rows),
        "CASE_GROUP_TABLE": "\n".join(group_table),
        "TOTAL": str(total),
        "PASS_N": str(counts["PASS"]),
        "LIMITED_N": str(counts["PASS(limited)"]),
        "FAIL_N": str(counts["FAIL"]),
        "NOTRUN_N": str(counts["NOT-RUN"]),
        "RATE_ALL": rate(passed, total),
        "RATE_EXECUTED": rate(passed, executed),
        "BASELINE_STATEMENT": t["baseline"],
        "DEFECT_ROWS": t["no_defects"],
        "COLLECTION_METHODS": ", ".join(sources) or t["na"],
    }


def _num(text):
    text = (text or "").strip()
    return float(text) if text and text.lower() != "none" else None


def load_aggregate(path):
    """Return {(category, phase): {arm: {metric: mean-over-repeats-in-kB}}}."""
    acc = {}
    with open(path, newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            slot = acc.setdefault((row["category"], row["phase"]), {}).setdefault(
                row["arm"], {"uss": [], "pss": [], "rss": []}
            )
            for metric, column in (
                ("uss", "median"),
                ("pss", "pss_median"),
                ("rss", "rss_median"),
            ):
                value = _num(row.get(column))
                if value is not None:
                    slot[metric].append(value)
    table = {}
    for key, arms in acc.items():
        table[key] = {
            arm: {m: (sum(v) / len(v) if v else None) for m, v in metrics.items()}
            for arm, metrics in arms.items()
        }
    return table


def load_checks(path):
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _mib(kb):
    return None if kb is None else kb / 1024.0


def memory_values(table, checks, lang, steady_prefix="steady"):
    t = TEXT[lang]
    decline, full = [], []
    for (category, phase), arms in sorted(table.items()):
        py, go = arms.get("a", {}), arms.get("b", {})
        for metric in ("pss", "uss", "rss"):
            a, b = _mib(py.get(metric)), _mib(go.get(metric))
            full.append(
                "| %s | %s | %s | %s | %s |"
                % (
                    category,
                    phase,
                    metric.upper(),
                    t["na"] if a is None else "%.1f" % a,
                    t["na"] if b is None else "%.1f" % b,
                )
            )
            if phase.startswith(steady_prefix):
                if a in (None, 0) or b is None:
                    saving = pct = t["na"]
                else:
                    saving, pct = "%.1f" % (a - b), "%+.1f%%" % ((b - a) / a * 100)
                decline.append(
                    "| %s | %s | %s | %s | %s | %s |"
                    % (
                        category,
                        metric.upper(),
                        t["na"] if a is None else "%.1f" % a,
                        t["na"] if b is None else "%.1f" % b,
                        saving,
                        pct,
                    )
                )
    if checks is None:
        gate = t["gate_none"]
    else:
        failed = [
            c["check"] for c in checks if c.get("passed", "").strip().lower() != "true"
        ]
        gate = (
            t["gate_fail"].format(names=", ".join(failed)) if failed else t["gate_pass"]
        )
    gate_rows = (
        ["| check | passed | detail |", "|---|---|---|"]
        + [
            "| %s | %s | %s |" % (c["check"], c["passed"], c.get("detail", ""))
            for c in checks
        ]
        if checks
        else [t["gate_none"]]
    )
    return {
        "WORKER_DECLINE_ROWS": "\n".join(decline) or t["na"],
        "WORKER_FULL_ROWS": "\n".join(full) or t["na"],
        "WORKER_GATES": "\n".join(gate_rows),
        "SUMMARY_NUMBERS": t["headline"].format(gate=gate),
    }


def render(template_text, values, lang):
    todo = TEXT[lang]["todo"]
    return PLACEHOLDER.sub(lambda m: values.get(m.group(1), todo), template_text)


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", choices=["functional", "memory"], required=True)
    parser.add_argument("--lang", choices=["en", "zh"], default="en")
    parser.add_argument(
        "--results",
        action="append",
        default=[],
        help="functional results.json (repeatable)",
    )
    parser.add_argument("--aggregate", help="memory agg-aggregate.csv")
    parser.add_argument("--checks", help="memory agg-checks.csv")
    parser.add_argument("--subject", default="Ray Go Runtime")
    parser.add_argument("--commit", default=None)
    parser.add_argument("--batch", default=None)
    parser.add_argument(
        "--figures-dir", default=None, help="directory containing fig-*.png"
    )
    parser.add_argument("--template-dir", default=TEMPLATES)
    parser.add_argument("--output", required=True)
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    t = TEXT[args.lang]
    values = {"SUBJECT": args.subject}
    if args.commit:
        values["COMMIT"] = args.commit
    if args.batch:
        values["BATCH"] = args.batch
    if args.kind == "functional":
        if not args.results:
            sys.stderr.write("--results is required for --kind functional\n")
            return 2
        for path in args.results:
            if not os.path.exists(path):
                sys.stderr.write("missing %s\n" % path)
                return 2
        cases, sources = load_functional(args.results)
        values.update(functional_values(cases, sources, args.lang))
        values.update(
            figure_values(
                args.figures_dir, args.output, args.lang, ["FUNCTIONAL_SUMMARY_FIGURE"]
            )
        )
    else:
        if not args.aggregate or not os.path.exists(args.aggregate):
            sys.stderr.write("--aggregate must name an existing agg-aggregate.csv\n")
            return 2
        checks = (
            load_checks(args.checks)
            if args.checks and os.path.exists(args.checks)
            else None
        )
        values.update(memory_values(load_aggregate(args.aggregate), checks, args.lang))
        values.update(
            figure_values(
                args.figures_dir,
                args.output,
                args.lang,
                [k for k in FIGURE_SPECS if k != "FUNCTIONAL_SUMMARY_FIGURE"],
            )
        )
    path = os.path.join(args.template_dir, t["template"][args.kind])
    with open(path, encoding="utf-8") as handle:
        text = render(handle.read(), values, args.lang)
    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    with open(args.output, "w", encoding="utf-8") as handle:
        handle.write(text)
    print("wrote %s" % args.output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
