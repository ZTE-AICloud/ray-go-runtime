#!/usr/bin/env python3
"""Point-in-time forensics for the raylet process and the node it runs on.

Runs inside the measured container (stdlib only). Motivated by the X2 anomaly
report: the sampler stores summary counters only, which cannot attribute a
+157..229 MiB anonymous-dirty footprint to a memory region. Each snapshot
captures exactly the evidence needed to name the region and its trigger:

  - every raylet /proc/<pid>/status  (VmRSS, VmHWM, Threads)
  - /proc/<pid>/smaps_rollup and the FULL smaps (per-VMA attribution)
  - top regions by Private_Dirty with their backing path
  - allocator-related environment (MALLOC_*/ARENA/THP/GLIBC/LD_*)
  - open fd count, and the sha256 of the raylet image (via /proc/<pid>/exe)
  - node memory pressure: /proc/pressure/memory, reclaim/THP vmstat counters,
    transparent_hugepage mode, /proc/meminfo
  - pod cgroup (v1) memory.stat anon/file breakdown

Usage (one exec, self-timed):
  python3 mem_raylet_probe.py --out /tmp/probe.txt --snapshots 2,365,470
Snapshots are seconds from probe start; the caller launches it right before the
sampler and pulls --out after the sampler finishes.
"""

import argparse
import hashlib
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
try:
    # The sampler is injected alongside this probe; its classify() is the same
    # process taxonomy the timeline uses, so categories like client_server or
    # gcs_server (python3 comms, invisible to comm matching) resolve here.
    from mem_sampler import classify, list_pids, read_cmdline  # noqa: E402
except ImportError:  # standalone fallback: comm matching only
    classify = None
    list_pids = None
    read_cmdline = None

ENV_FILTER = ("MALLOC", "ARENA", "THP", "GLIBC", "LD_PRELOAD", "LD_LIBRARY")
VSTAT_FILTER = (
    "pgscan",
    "pgsteal",
    "kswapd",
    "allocstall",
    "compact_",
    "thp_",
    "slabs_scanned",
)
CGROUP_KEYS = ("anon", "file", "swap", "pgfault", "unevictable")


def find_raylets(proc_root="/proc"):
    pids = []
    for name in os.listdir(proc_root):
        if not name.isdigit():
            continue
        try:
            with open(os.path.join(proc_root, name, "comm")) as fh:
                if fh.read().strip() == "raylet":
                    pids.append(name)
        except OSError:
            continue
    return sorted(pids, key=int)


def find_category(category, proc_root="/proc"):
    """Pids whose sampler classify() matches `category`; comm fallback for raylet."""
    if classify is None:
        return find_raylets(proc_root) if category == "raylet" else []
    found = []
    for pid in list_pids(proc_root):
        argv = read_cmdline(pid, proc_root)
        if not argv:
            continue
        try:
            with open(os.path.join(proc_root, str(pid), "comm")) as fh:
                comm = fh.read().strip()
        except OSError:
            comm = ""
        try:
            exe = os.readlink(os.path.join(proc_root, str(pid), "exe"))
        except OSError:
            exe = ""
        if classify(argv, comm, exe) == category:
            found.append(str(pid))
    return sorted(found, key=int)


def read(path):
    try:
        with open(path) as fh:
            return fh.read()
    except OSError as exc:
        return "<unreadable: %s>" % exc


def sha256_exe(pid, proc_root="/proc"):
    digest = hashlib.sha256()
    try:
        with open(os.path.join(proc_root, str(pid), "exe"), "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                digest.update(chunk)
    except OSError as exc:
        return "<unreadable: %s>" % exc
    return digest.hexdigest()


def top_regions(text, keep=12):
    """Parse smaps text into (vma header, size, private_dirty, private_clean)."""
    rows = []
    header = None
    acc = {}
    kw_prefixes = (
        "Size:",
        "Rss:",
        "Pss:",
        "Private_",
        "Shared_",
        "Swap:",
        "KernelPageSize",
        "MMUPageSize",
        "Anonymous",
        "VmFlags",
        "THPeligible",
        "ProtectionKey",
        "Referenced",
        "Shmem",
        "FilePmd",
        "LazyFree",
    )
    for line in text.splitlines():
        # smaps key lines start at column 0, so headers are recognized by the
        # keyword list, not by indentation.
        if line and not line.startswith(kw_prefixes) and line[0] not in " \t":
            if header is not None and acc:
                rows.append((header, acc))
            header = line
            acc = {}
        elif ":" in line:
            key, _, value = line.partition(":")
            key = key.strip()
            if key in ("Size", "Private_Dirty", "Private_Clean", "Rss", "Anonymous"):
                try:
                    acc[key] = int(value.split()[0])
                except (ValueError, IndexError):
                    pass
    if header is not None and acc:
        rows.append((header, acc))
    ranked = sorted(rows, key=lambda x: x[1].get("Private_Dirty", 0), reverse=True)
    out = []
    for head, acc in ranked[:keep]:
        path = head.split(None, 5)
        path = path[5] if len(path) > 5 else "[anon]"
        out.append(
            "  pd=%9d pc=%8d rss=%9d anon=%9d kB  %s  (%s)"
            % (
                acc.get("Private_Dirty", 0),
                acc.get("Private_Clean", 0),
                acc.get("Rss", 0),
                acc.get("Anonymous", 0),
                path,
                head.split()[0],
            )
        )
    return "\n".join(out) or "  <no regions>"


def filtered_lines(text, *needles):
    hits = [ln for ln in text.splitlines() if any(n in ln for n in needles)]
    return "\n".join(hits) or "  <no matching lines>"


def snapshot(categories, proc_root="/proc"):
    out = []
    for category in categories:
        pids = find_category(category, proc_root)
        out.append("### %s pids: %s" % (category, pids or "NONE"))
        for pid in pids:
            base = os.path.join(proc_root, pid)
            out.append("--- [%s] status ---" % pid)
            out.append(read(os.path.join(base, "status")))
            out.append("--- [%s] smaps_rollup ---" % pid)
            out.append(read(os.path.join(base, "smaps_rollup")))
            smaps = read(os.path.join(base, "smaps"))
            out.append("--- [%s] top regions by Private_Dirty ---" % pid)
            out.append(top_regions(smaps))
            out.append("--- [%s] full smaps ---" % pid)
            out.append(smaps)
            out.append("--- [%s] threads ---" % pid)
            try:
                tasks = os.listdir(os.path.join(base, "task"))
                names = {}
                for tid in tasks:
                    try:
                        with open(os.path.join(base, "task", tid, "comm")) as fh:
                            name = fh.read().strip()
                        names[name] = names.get(name, 0) + 1
                    except OSError:
                        names["<gone>"] = names.get("<gone>", 0) + 1
                out.append("thread_count=%d" % len(tasks))
                out.append(" ".join("%s=%d" % kv for kv in sorted(names.items())))
            except OSError as exc:
                out.append("<unreadable: %s>" % exc)
            out.append("--- [%s] allocator env ---" % pid)
            env = read(os.path.join(base, "environ")).split("\0")
            out.extend(
                "%s=%s" % (kv, v)
                for kv in env
                for v in [kv.partition("=")[2]]
                if any(f in kv for f in ENV_FILTER)
                or any(f in kv.split("=")[0] for f in ENV_FILTER)
            )
            try:
                out.append(
                    "--- [%s] fd count: %d ---"
                    % (pid, len(os.listdir(os.path.join(base, "fd"))))
                )
            except OSError as exc:
                out.append("--- [%s] fd count: <unreadable: %s> ---" % (pid, exc))
            out.append("--- [%s] image sha256 ---" % pid)
            out.append(sha256_exe(pid, proc_root))
    out.append("### /proc/pressure/memory ---")
    out.append(read(os.path.join(proc_root, "pressure", "memory")))
    out.append("### vmstat (reclaim/THP/compact) ---")
    out.append(filtered_lines(read(os.path.join(proc_root, "vmstat")), *VSTAT_FILTER))
    out.append("### THP mode ---")
    out.append(read("/sys/kernel/mm/transparent_hugepage/enabled"))
    out.append("### meminfo ---")
    out.append(
        filtered_lines(
            read(os.path.join(proc_root, "meminfo")),
            "MemAvailable",
            "MemFree",
            "Committed_AS",
            "SwapTotal",
        )
    )
    out.append("### cgroup memory.stat (anon/file/swap/pgfault) ---")
    cg = read("/sys/fs/cgroup/memory/memory.stat")
    out.append(
        filtered_lines(cg, *CGROUP_KEYS)
        if cg.strip()
        else read("/sys/fs/cgroup/memory.stat")
    )
    return "\n".join(out) + "\n"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    parser.add_argument(
        "--snapshots",
        default="2,365,470",
        help="comma-separated seconds-from-start for each snapshot",
    )
    parser.add_argument(
        "--categories",
        default="raylet",
        help="comma-separated sampler categories to capture",
    )
    args = parser.parse_args()

    marks = sorted({int(x) for x in args.snapshots.split(",") if x.strip()})
    handle = open(args.out, "w")
    t0 = time.time()
    for mark in marks:
        wait = t0 + mark - time.time()
        if wait > 0:
            time.sleep(wait)
        handle.write(
            "==== snapshot t=+%ds (%s) ====\n" % (mark, time.strftime("%H:%M:%S"))
        )
        handle.write(
            snapshot([c.strip() for c in args.categories.split(",") if c.strip()])
        )
        handle.flush()
    handle.close()
    print("probe wrote %d snapshots to %s" % (len(marks), args.out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
