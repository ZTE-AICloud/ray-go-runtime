#!/usr/bin/env python3
"""Check the per-run gates of a head profile and print the table the report cites.

Every gate here rejects a run rather than explaining it after the fact:

  image     every run must have resolved the same image digest
  node      the head must be on the pinned bench host, not merely "not the worker"
  proof     the run must be the arm it claims to be, dashboard head included
  load      the load must have run for its full window and made real calls
  peak      the container's cgroup peak must stay clear of the 2Gi limit, or the
            numbers describe a container under pressure rather than the software
  rows      the sampler must have produced a full series
"""

import argparse
import csv
import os
import sys

MAX_PEAK_FRACTION = 0.90
# Fallback limit used when the caller does not supply the real container
# limit; it is an assumption, not a discovered fact about the cluster.
DEFAULT_CONTAINER_LIMIT_BYTES = 2 * 1024**3
# The gate counts samples, not rows: arm B runs about half as many processes as
# arm A, so a row threshold tuned to one arm rejects the other for being smaller
# rather than for being short.
MIN_SAMPLES = 470
MIN_CALLS = 30000
MIN_LOAD_S = 355.0


def _read(path):
    try:
        with open(path) as handle:
            return handle.read()
    except OSError:
        return ""


def image_digest(path):
    text = _read(path).strip()
    return text.rsplit("sha256:", 1)[-1][:12] if "sha256:" in text else text


def proof_ok(path):
    return "OK: node runs the" in _read(path)


def load_stats(path):
    """Return (calls_total, duration_s) parsed from the load generator's line."""
    calls = duration = None
    for token in _read(path).split():
        if token.startswith("calls_total="):
            calls = int(token.split("=", 1)[1])
        elif token.startswith("duration_s="):
            duration = float(token.split("=", 1)[1])
    return calls, duration


def timeline_stats(path):
    """Return (samples, nodes, peak_bytes) for one run's timeline pair."""
    rows = list(csv.DictReader(open(path)))
    samples = len({r["epoch_ms"] for r in rows})
    nodes = {r["node"] for r in rows if r.get("node")}
    cg_path = path.replace("-timeline.csv", "-timeline.cgroup.csv")
    peaks = []
    for row in csv.DictReader(open(cg_path)):
        if row.get("mem_peak_bytes", "").strip():
            peaks.append(int(row["mem_peak_bytes"]))
    return samples, nodes, max(peaks) if peaks else 0


def run_gates(
    runs,
    head_node="",
    container_limit=DEFAULT_CONTAINER_LIMIT_BYTES,
    min_samples=MIN_SAMPLES,
    min_calls=MIN_CALLS,
    min_load_s=MIN_LOAD_S,
):
    """Return (table_lines, failures); runs is a list of dicts built by load_runs.

    head_node pins the expected head node name; empty skips the node-pin check.
    container_limit is the head container memory limit used for the peak ratio.
    """
    failures = []
    digests = {run["image"] for run in runs}
    if len(digests) != 1:
        failures.append("image differs across runs: %s" % sorted(digests))

    lines = [
        "| run | image | head node | proof | calls | load s | peak MiB | peak % | samples |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for run in runs:
        cells = [
            run["tag"],
            run["image"][:12],
            run["node"],
            "ok" if run["proof"] else "FAIL",
            "n/a" if run["calls"] is None else str(run["calls"]),
            "n/a" if run["duration"] is None else "%.1f" % run["duration"],
            "%.0f" % (run["peak"] / 1048576.0),
            "%.0f%%" % (run["peak"] * 100.0 / container_limit),
            str(run["samples"]),
        ]
        lines.append("| " + " | ".join(cells) + " |")

        if head_node and run["node"] != head_node:
            failures.append(
                "%s: head on %s, expected %s" % (run["tag"], run["node"], head_node)
            )
        if not run["proof"]:
            failures.append("%s: arm proof failed" % run["tag"])
        if run["calls"] is None or run["calls"] < min_calls:
            failures.append(
                "%s: calls_total=%s below %d" % (run["tag"], run["calls"], min_calls)
            )
        if run["duration"] is None or run["duration"] < min_load_s:
            failures.append(
                "%s: load window %ss below %.0fs"
                % (run["tag"], run["duration"], min_load_s)
            )
        if run["peak"] >= container_limit * MAX_PEAK_FRACTION:
            failures.append(
                "%s: container peak %.0f MiB is within %d%% of the limit"
                % (run["tag"], run["peak"] / 1048576.0, int(MAX_PEAK_FRACTION * 100))
            )
        if run["samples"] < min_samples:
            failures.append("%s: only %d samples" % (run["tag"], run["samples"]))
    return lines, failures


def load_runs(evidence_dir, tags):
    runs = []
    for tag in tags:
        csv_path = os.path.join(evidence_dir, "%s-timeline.csv" % tag)
        if not os.path.exists(csv_path):
            raise SystemExit("missing %s" % csv_path)
        samples, nodes, peak = timeline_stats(csv_path)
        calls, duration = load_stats(os.path.join(evidence_dir, "load-%s.txt" % tag))
        if len(nodes) != 1:
            raise SystemExit(
                "%s: expected one node in the series, found %s" % (tag, nodes)
            )
        runs.append(
            {
                "tag": tag,
                "image": image_digest(os.path.join(evidence_dir, "image-%s.txt" % tag)),
                "node": sorted(nodes)[0],
                "proof": proof_ok(os.path.join(evidence_dir, "proof-%s.txt" % tag)),
                "calls": calls,
                "duration": duration,
                "peak": peak,
                "samples": samples,
            }
        )
    return runs


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", required=True, help="evidence directory")
    parser.add_argument("--tags", required=True, help="comma-separated run tags")
    parser.add_argument(
        "--head-node",
        default="",
        help="expected head node name; empty skips the node-pin check",
    )
    parser.add_argument(
        "--container-limit-bytes",
        type=int,
        default=DEFAULT_CONTAINER_LIMIT_BYTES,
        help="head container memory limit used for the peak ratio",
    )
    parser.add_argument("--min-samples", type=int, default=MIN_SAMPLES)
    parser.add_argument("--min-calls", type=int, default=MIN_CALLS)
    parser.add_argument("--min-load-s", type=float, default=MIN_LOAD_S)
    args = parser.parse_args(argv)
    print(
        "container_limit=%.1fGiB source=%s"
        % (
            args.container_limit_bytes / 1073741824.0,
            "given"
            if args.container_limit_bytes != DEFAULT_CONTAINER_LIMIT_BYTES
            else "default assumption",
        )
    )

    tags = [t.strip() for t in args.tags.split(",") if t.strip()]
    runs = load_runs(args.dir, tags)
    lines, failures = run_gates(
        runs,
        head_node=args.head_node,
        container_limit=args.container_limit_bytes,
        min_samples=args.min_samples,
        min_calls=args.min_calls,
        min_load_s=args.min_load_s,
    )
    print("\n".join(lines))
    if failures:
        print("\nFAILURES:")
        for item in failures:
            print("  - %s" % item)
        return 1
    print("\nall gates passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
