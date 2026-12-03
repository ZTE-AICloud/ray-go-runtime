#!/usr/bin/env python3
"""Pre-measurement probe: which Ray components exist on this node and are readable.

Run inside the worker pod before any sampling. It prints one line per live
process with its classification, so a classification mistake shows up here
rather than as a wrong number in the report.
"""

import collections
import os
import sys

from mem_sampler import (
    classify,
    list_pids,
    read_cgroup,
    read_cmdline,
    read_smaps_rollup,
    uss_kb,
)

REQUIRED_ON_WORKER = ["raylet", "log_monitor", "dashboard_agent", "runtime_env_agent"]
COMPONENT_ORDER = [
    "raylet",
    "log_monitor",
    "runtime_env_agent",
    "dashboard_agent",
    "dashboard_head",
    "autoscaler_monitor",
    "gcs_server",
    "worker",
    "sampler",
    "other",
]

PROC_ROOT = "/proc"
CGROUP_ROOT = "/sys/fs/cgroup"


def _read_first_line(path):
    try:
        with open(path) as handle:
            return handle.read().strip()
    except OSError:
        return ""


def _readlink(path):
    try:
        return os.readlink(path)
    except OSError:
        return ""


def main():
    present = collections.Counter()
    readable = {}
    uss_of = {}
    details = []
    for pid in sorted(list_pids(PROC_ROOT)):
        argv = read_cmdline(pid, PROC_ROOT)
        if argv is None:
            continue
        comm = _read_first_line(os.path.join(PROC_ROOT, str(pid), "comm"))
        exe = _readlink(os.path.join(PROC_ROOT, str(pid), "exe"))
        category = classify(argv, comm, exe)
        present[category] += 1
        smaps = read_smaps_rollup(pid, PROC_ROOT)
        value = uss_kb(smaps)
        readable.setdefault(category, smaps is not None)
        readable[category] = readable[category] and smaps is not None
        if category not in uss_of or uss_of[category] is None:
            uss_of[category] = value
        details.append((pid, category, comm, value, " ".join(argv)[:100]))

    print(
        "%-20s %-8s %-14s %-6s %s"
        % ("component", "present", "uss_readable", "count", "first_uss_kb")
    )
    for category in COMPONENT_ORDER:
        if category not in present:
            continue
        print(
            "%-20s %-8s %-14s %-6d %s"
            % (
                category,
                "yes",
                readable.get(category),
                present[category],
                "n/a" if uss_of.get(category) is None else uss_of[category],
            )
        )

    print("\nprocesses:")
    for pid, category, comm, value, cmdline in details:
        print(
            "  pid=%-7d %-18s comm=%-16s uss=%-9s %s"
            % (pid, category, comm or "-", "n/a" if value is None else value, cmdline)
        )

    cgroup = read_cgroup(CGROUP_ROOT)
    blockers = []
    warnings = []
    for category in REQUIRED_ON_WORKER:
        if present.get(category, 0) == 0:
            blockers.append("missing component: %s" % category)
        elif not readable.get(category):
            blockers.append("smaps_rollup unreadable: %s" % category)
        elif not uss_of.get(category):
            warnings.append("uss is zero for %s; confirm this is genuine" % category)
    if cgroup is None:
        blockers.append("cgroup v2 memory.current unreadable under %s" % CGROUP_ROOT)
    if present.get("other", 0):
        warnings.append(
            "%d unclassified process(es); listed above and carried "
            "into the raw CSV as category=other" % present["other"]
        )
    if present.get("gcs_server", 0):
        warnings.append(
            "gcs_server present: this looks like a head node, "
            "measurements must come from a worker node"
        )

    print(
        "\ncgroup: %s"
        % (
            "unavailable"
            if cgroup is None
            else "current=%d peak=%s"
            % (cgroup["mem_current_bytes"], cgroup.get("mem_peak_bytes"))
        )
    )
    if warnings:
        print("\nWARNINGS:")
        for item in warnings:
            print("  - %s" % item)
    if blockers:
        print("\nBLOCKING:")
        for item in blockers:
            print("  - %s" % item)
        return 1
    print("\nOK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
