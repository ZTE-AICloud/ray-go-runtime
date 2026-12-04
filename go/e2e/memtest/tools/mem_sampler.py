#!/usr/bin/env python3
"""Ray worker-node component memory sampler.

Reads /proc only; pure standard library so it can run inside the image.
"""

import argparse
import csv
import os
import re
import sys
import time


def _read_text(path):
    try:
        with open(path, "r") as f:
            return f.read()
    except OSError:
        return None


def read_status(pid, proc_root="/proc"):
    """Return VmRSS/VmHWM in kB, or None when the process is gone/unreadable."""
    text = _read_text(os.path.join(proc_root, str(pid), "status"))
    if text is None:
        return None
    out = {}
    for line in text.splitlines():
        key, _, value = line.partition(":")
        key = key.strip()
        parts = value.split()
        if not parts:
            continue
        try:
            number = int(parts[0])
        except ValueError:
            continue
        if key == "VmRSS":
            out["vmrss_kb"] = number
        elif key == "VmHWM":
            out["vmhwm_kb"] = number
    return out


_SMAPS_FIELDS = {
    "Pss": "pss_kb",
    "Private_Clean": "private_clean_kb",
    "Private_Dirty": "private_dirty_kb",
    "Private_Hugetlb": "private_hugetlb_kb",
    "Shared_Clean": "shared_clean_kb",
    "Swap": "swap_kb",
}


def read_smaps_rollup(pid, proc_root="/proc"):
    """Return smaps_rollup fields in kB, or None when unreadable (e.g. EACCES)."""
    text = _read_text(os.path.join(proc_root, str(pid), "smaps_rollup"))
    if text is None:
        return None
    out = {}
    for line in text.splitlines():
        key, sep, value = line.partition(":")
        if not sep:
            continue
        name = _SMAPS_FIELDS.get(key.strip())
        if name is None:
            continue
        parts = value.split()
        try:
            out[name] = int(parts[0])
        except (IndexError, ValueError):
            continue
    return out


def uss_kb(smaps):
    """Unique set size in kB: private clean + private dirty + private hugetlb."""
    if smaps is None:
        return None
    return (
        smaps.get("private_clean_kb", 0)
        + smaps.get("private_dirty_kb", 0)
        + smaps.get("private_hugetlb_kb", 0)
    )


V2_STAT_FIELDS = {
    "anon": "mem_anon_bytes",
    "file": "mem_file_bytes",
    "kernel": "mem_kernel_bytes",
    "slab": "mem_slab_bytes",
}

V1_STAT_FIELDS = {
    "total_rss": "mem_anon_bytes",
    "total_cache": "mem_file_bytes",
    "total_kmem": "mem_kernel_bytes",
    "total_slab": "mem_slab_bytes",
}


def _parse_stat(path, mapping):
    text = _read_text(path)
    out = {}
    if text is None:
        return out
    for line in text.splitlines():
        key, _, value = line.partition(" ")
        name = mapping.get(key.strip())
        if name is None:
            continue
        try:
            out[name] = int(value.strip())
        except ValueError:
            continue
    return out


def _read_int(path):
    text = _read_text(path)
    if text is None:
        return None
    try:
        return int(text.strip())
    except ValueError:
        return None


def read_cgroup(cgroup_root="/sys/fs/cgroup"):
    """Return memory counters for the container cgroup, or None when unavailable.

    Handles both hierarchies: unified v2 (memory.current at the root) and the
    legacy v1 memory controller (memory/memory.usage_in_bytes), which is what the
    target cluster uses.
    """
    current = _read_int(os.path.join(cgroup_root, "memory.current"))
    if current is not None:
        out = {"mem_current_bytes": current}
        peak = _read_int(os.path.join(cgroup_root, "memory.peak"))
        if peak is not None:
            out["mem_peak_bytes"] = peak
        out.update(
            _parse_stat(os.path.join(cgroup_root, "memory.stat"), V2_STAT_FIELDS)
        )
        return out

    v1 = os.path.join(cgroup_root, "memory")
    current = _read_int(os.path.join(v1, "memory.usage_in_bytes"))
    if current is None:
        return None
    out = {"mem_current_bytes": current}
    peak = _read_int(os.path.join(v1, "memory.max_usage_in_bytes"))
    if peak is not None:
        out["mem_peak_bytes"] = peak
    out.update(_parse_stat(os.path.join(v1, "memory.stat"), V1_STAT_FIELDS))
    kernel = _read_int(os.path.join(v1, "memory.kmem.usage_in_bytes"))
    if kernel is not None:
        out.setdefault("mem_kernel_bytes", kernel)
    # CPU accounting alongside memory so one sampler covers both dimensions:
    # v1 exposes cpuacct.usage in nanoseconds; v2 cpu.stat has usage_usec.
    usage_ns = _read_int(os.path.join(cgroup_root, "cpu", "cpuacct.usage"))
    if usage_ns is None:
        stat = (
            _parse_stat(
                os.path.join(cgroup_root, "cpu.stat"), {"usage_usec": "usage_usec"}
            )
            or {}
        )
        if "usage_usec" in stat:
            usage_ns = stat["usage_usec"] * 1000
    if usage_ns is not None:
        out["cpu_usage_ns"] = usage_ns
    return out


def _read_stat_fields(pid, proc_root="/proc"):
    """Return fields after ') ' from /proc/<pid>/stat, or None if unreadable."""
    text = _read_text(os.path.join(proc_root, str(pid), "stat"))
    if text is None:
        return None
    parts = text.rsplit(")", 1)
    if len(parts) != 2:
        return None
    return parts[1].split()


def read_ppid(pid, proc_root="/proc"):
    """Return the parent PID, or None when the process is gone/unparseable.

    /proc/<pid>/stat starts with "pid (comm) state ppid ..."; comm may itself
    contain spaces and parentheses, so everything before the last ')' is
    discarded.
    """
    fields = _read_stat_fields(pid, proc_root)
    if fields is None or len(fields) < 2:
        return None
    try:
        return int(fields[1])
    except ValueError:
        return None


def read_cpu_ticks(pid, proc_root="/proc"):
    """Return user+kernel CPU time (utime + stime) in clock ticks, or None."""
    fields = _read_stat_fields(pid, proc_root)
    if fields is None or len(fields) < 13:
        return None
    try:
        return int(fields[11]) + int(fields[12])
    except ValueError:
        return None


def list_pids(proc_root="/proc"):
    """Return numeric PIDs under proc_root."""
    try:
        names = os.listdir(proc_root)
    except OSError:
        return []
    return [int(n) for n in names if n.isdigit()]


def read_cmdline(pid, proc_root="/proc"):
    """Return the process argv, or None when the process is gone."""
    try:
        with open(os.path.join(proc_root, str(pid), "cmdline"), "rb") as f:
            raw = f.read()
    except OSError:
        return None
    if not raw:
        return []
    return [p.decode("utf-8", "replace") for p in raw.rstrip(b"\x00").split(b"\x00")]


def _basename(path):
    return path.rsplit("/", 1)[-1] if path else ""


RAYGO_SUBCOMMANDS = {
    "log-monitor": "log_monitor",
    "runtime-env-agent": "runtime_env_agent",
    "dashboard-agent": "dashboard_agent",
    "dashboard": "dashboard_head",
    "monitor": "autoscaler_monitor",
    "defaultworker": "worker",
}

# Process titles written by ray._raylet.setproctitle() in the Python agents.
# Both call it right after startup, so argv no longer carries the script path by
# the time the sampler runs. Matched exactly: a worker task named "DashboardAgent"
# would also be titled ray::DashboardAgent once the kernel truncates comm.
PY_TITLE_DASHBOARD_AGENT = "ray::DashboardAgent"
PY_TITLE_RUNTIME_ENV_AGENT = "ray::RuntimeEnvAgent"

# Script paths, matched only against the invocation head (see classify).
PY_SCRIPT_RULES = [
    ("log_monitor.py", "log_monitor"),
    ("runtime_env/agent/main.py", "runtime_env_agent"),
    ("runtime_env_agent.py", "runtime_env_agent"),
    ("dashboard/agent.py", "dashboard_agent"),
    ("ray.util.client.server", "client_server"),
    ("ray/dashboard/", "dashboard_head"),
    ("default_worker.py", "worker"),
]

# The Python dashboard spawns one process per head module and rewrites its own
# title ("ray-dashboard-MetricsHead-0"), leaving an argv that names no dashboard
# path. The comm is truncated by the kernel but keeps this prefix, which is the
# only stable marker those nine processes share.
DASHBOARD_MODULE_COMM_PREFIX = "ray-dashboard-"

# Multiprocessing helpers carry no component name at all. They are attributed by
# walking to their nearest classified ancestor, and only these two entry points
# qualify, so a user task that happens to fork is never absorbed.
HELPER_MARKERS = ("multiprocessing.forkserver", "multiprocessing.resource_tracker")

# Our own harness scripts are named mem_*.py; they must never be counted as a
# measured component.
SAMPLER_SCRIPT_PREFIX = "mem_"
SAMPLER_SCRIPT_SUFFIX = ".py"


def classify(argv, comm, exe):
    """Map a process to its Ray component category.

    Only the first few argv entries are ever matched. The raylet is launched with
    its children's full command lines as flag values (--go_worker_command,
    --dashboard_agent_command, --runtime_env_agent_command, ...), so matching the
    joined argv would classify the raylet as whichever child it names first and
    silently remove the control group from the comparison.
    """
    base_exe = _basename(exe)
    first = argv[0] if argv else ""
    base0 = _basename(first)

    # Rewritten proctitles must be recognised before the generic ray:: rule,
    # which would otherwise file both agents under "worker" and hide the whole
    # Python arm from the component table.
    if first == PY_TITLE_DASHBOARD_AGENT:
        return "dashboard_agent"
    if first == PY_TITLE_RUNTIME_ENV_AGENT:
        return "runtime_env_agent"

    if base0 == "raygo":
        sub = argv[1] if len(argv) > 1 else ""
        return RAYGO_SUBCOMMANDS.get(sub, "other")

    if base0 == "raylet" or comm == "raylet" or base_exe == "raylet":
        return "raylet"
    if base0 == "gcs_server" or comm == "gcs_server" or base_exe == "gcs_server":
        return "gcs_server"
    if comm.startswith(DASHBOARD_MODULE_COMM_PREFIX):
        return "dashboard_head"

    if first.startswith("ray::"):
        return "worker"

    head_argv = argv[:4]
    head = " ".join(head_argv)

    # `ray start --block` supervises the node's components and stays Python in
    # both arms; it is reported as its own constant row.
    if len(argv) > 2 and _basename(argv[1]) == "ray" and argv[2] == "start":
        return "ray_start"

    for marker, category in PY_SCRIPT_RULES:
        if marker in head:
            return category
    if "autoscaler" in head:
        return "autoscaler_monitor"
    for entry in head_argv:
        name = _basename(entry)
        if name.startswith(SAMPLER_SCRIPT_PREFIX) and name.endswith(
            SAMPLER_SCRIPT_SUFFIX
        ):
            return "sampler"

    return "other"


PROCESS_COLUMNS = [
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
    "cpu_ticks",
    "cpu_pct",
]

CGROUP_COLUMNS = [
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
    "mem_anon_bytes",
    "mem_file_bytes",
    "mem_kernel_bytes",
    "mem_slab_bytes",
    "cpu_usage_ns",
]


class Context(object):
    def __init__(
        self,
        arm,
        repeat,
        scenario,
        phase,
        pod,
        node,
        proc_root="/proc",
        cgroup_root="/sys/fs/cgroup",
        interval=1.0,
        duration=60.0,
        out_path="out.csv",
    ):
        self.arm = arm
        self.repeat = repeat
        self.scenario = scenario
        self.phase = phase
        self.pod = pod
        self.node = node
        self.proc_root = proc_root
        self.cgroup_root = cgroup_root
        self.interval = interval
        self.duration = duration
        self.out_path = out_path


def _read_link(path):
    try:
        return os.readlink(path)
    except OSError:
        return ""


def process_row(ctx, pid, now=None):
    """Build one process row, or None when the process already exited."""
    argv = read_cmdline(pid, ctx.proc_root)
    if argv is None:
        return None
    status = read_status(pid, ctx.proc_root)
    if status is None:
        return None
    smaps = read_smaps_rollup(pid, ctx.proc_root)
    comm = (_read_text(os.path.join(ctx.proc_root, str(pid), "comm")) or "").strip()
    exe = _read_link(os.path.join(ctx.proc_root, str(pid), "exe"))
    if now is None:
        now = time.time()
    return {
        "ts_iso": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(now)),
        "epoch_ms": int(now * 1000),
        "arm": ctx.arm,
        "repeat": ctx.repeat,
        "scenario": ctx.scenario,
        "phase": ctx.phase,
        "pod": ctx.pod,
        "node": ctx.node,
        "pid": pid,
        "category": classify(argv, comm, exe),
        "comm": comm,
        "exe": exe,
        # Kept so a process that lands in "other" can still be identified after
        # the run: short-lived children are gone by the time anyone reviews.
        "cmdline": " ".join(argv)[:400],
        "rss_kb": status.get("vmrss_kb"),
        "pss_kb": (smaps or {}).get("pss_kb"),
        "uss_kb": uss_kb(smaps),
        "private_dirty_kb": (smaps or {}).get("private_dirty_kb"),
        "private_clean_kb": (smaps or {}).get("private_clean_kb"),
        "shared_clean_kb": (smaps or {}).get("shared_clean_kb"),
        "swap_kb": (smaps or {}).get("swap_kb"),
        "vmhwm_kb": status.get("vmhwm_kb"),
        "ppid": read_ppid(pid, ctx.proc_root),
        "cpu_ticks": read_cpu_ticks(pid, ctx.proc_root),
        "cpu_pct": None,
    }


def cgroup_row(ctx, now=None):
    if now is None:
        now = time.time()
    row = {
        "ts_iso": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(now)),
        "epoch_ms": int(now * 1000),
        "arm": ctx.arm,
        "repeat": ctx.repeat,
        "scenario": ctx.scenario,
        "phase": ctx.phase,
        "pod": ctx.pod,
        "node": ctx.node,
        "category": "__cgroup__",
    }
    row.update(read_cgroup(ctx.cgroup_root) or {})
    return row


def resolve_helpers(rows):
    """Attribute multiprocessing helpers to their nearest classified ancestor.

    The Python dashboard's forkserver and resource tracker carry no dashboard
    marker in their command line, so they would sit in "other" and understate
    the head's Python dashboard by their own footprint. Walking the parent chain
    is the only general way to place them.
    """
    by_pid = {row["pid"]: row for row in rows if row["category"] != "__cgroup__"}
    for row in by_pid.values():
        if row["category"] != "other":
            continue
        if not any(marker in row["cmdline"] for marker in HELPER_MARKERS):
            continue
        seen = {row["pid"]}
        parent = row.get("ppid")
        while parent and parent in by_pid and parent not in seen:
            seen.add(parent)
            ancestor = by_pid[parent]
            if ancestor["category"] != "other":
                row["category"] = ancestor["category"]
                break
            parent = ancestor.get("ppid")


def sample_once(ctx):
    """Collect one sample of all processes plus the container cgroup.

    One timestamp is stamped on every row of the sample: the cgroup row is
    correlated with the process rows by epoch_ms, so per-row clocks would make
    the sum-of-PSS sanity check compare rows from different moments.
    """
    now = time.time()
    rows = []
    for pid in list_pids(ctx.proc_root):
        row = process_row(ctx, pid, now)
        if row is not None:
            rows.append(row)
    resolve_helpers(rows)
    rows.append(cgroup_row(ctx, now))
    return rows


def _open_writers(out_path):
    proc_file = open(out_path, "w", newline="")
    proc_writer = csv.DictWriter(
        proc_file, fieldnames=PROCESS_COLUMNS, extrasaction="ignore"
    )
    proc_writer.writeheader()
    cg_path = out_path.replace(".csv", ".cgroup.csv")
    cg_file = open(cg_path, "w", newline="")
    cg_writer = csv.DictWriter(
        cg_file, fieldnames=CGROUP_COLUMNS, extrasaction="ignore"
    )
    cg_writer.writeheader()
    return proc_file, proc_writer, cg_file, cg_writer


def compute_cpu_pct(rows, prev_cpu, clk_tck=None):
    """Populate cpu_pct in-place using delta cpu_ticks over elapsed wall time."""
    if clk_tck is None:
        clk_tck = os.sysconf("SC_CLK_TCK")
    for row in rows:
        if row.get("category") == "__cgroup__":
            continue
        pid = row.get("pid")
        ticks = row.get("cpu_ticks")
        epoch_ms = row.get("epoch_ms")
        if pid is None or ticks is None or epoch_ms is None:
            continue
        prev = prev_cpu.get(pid)
        prev_cpu[pid] = (epoch_ms, ticks)
        if prev is None:
            continue
        prev_ms, prev_ticks = prev
        dt_s = (epoch_ms - prev_ms) / 1000.0
        if dt_s > 0 and clk_tck > 0:
            delta_ticks = max(0, ticks - prev_ticks)
            row["cpu_pct"] = round(100.0 * delta_ticks / (dt_s * clk_tck), 2)


def run(ctx):
    """Sample at a fixed cadence for ctx.duration seconds. Returns exit code."""
    if ctx.interval <= 0 or ctx.duration < 0:
        sys.stderr.write("invalid interval/duration\n")
        return 2
    proc_file, proc_writer, cg_file, cg_writer = _open_writers(ctx.out_path)
    seen_pids = set()
    prev_cpu = {}
    try:
        start = time.monotonic()
        count = 0
        while True:
            rows = sample_once(ctx)
            compute_cpu_pct(rows, prev_cpu)
            current = set()
            for row in rows:
                if row["category"] == "__cgroup__":
                    cg_writer.writerow(row)
                else:
                    proc_writer.writerow(row)
                    current.add(row["pid"])
            for pid in sorted(seen_pids - current):
                sys.stderr.write("pid %d disappeared\n" % pid)
            for pid in sorted(current - seen_pids):
                if seen_pids:
                    sys.stderr.write("pid %d appeared\n" % pid)
            seen_pids = current
            proc_file.flush()
            cg_file.flush()
            count += 1
            if count * ctx.interval >= ctx.duration:
                break
            next_at = start + count * ctx.interval
            sleep_for = next_at - time.monotonic()
            if sleep_for > 0:
                time.sleep(sleep_for)
        return 0 if count > 0 else 2
    finally:
        proc_file.close()
        cg_file.close()


# Phase vocabulary: the analysis keys on the phase family (startup / steady /
# load / post_load), so the window length encoded in the name is free.
PHASE_RE = re.compile(r"^(startup|steady)_([0-9]+s|5min)$|^(load|post_load)$")


def valid_phase(value):
    if PHASE_RE.match(value):
        return value
    raise argparse.ArgumentTypeError(
        "phase must be load, post_load, startup_<N>s, or steady_<N>s"
    )


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    parser.add_argument("--arm", required=True, choices=["a", "b"])
    parser.add_argument("--repeat", type=int, required=True)
    parser.add_argument("--scenario", required=True, choices=["idle", "load", "soak"])
    parser.add_argument("--phase", required=True, type=valid_phase)
    parser.add_argument("--pod", default="")
    parser.add_argument("--node", default="")
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--duration", type=float, default=60.0)
    parser.add_argument("--proc-root", default="/proc")
    parser.add_argument("--cgroup-root", default="/sys/fs/cgroup")
    args = parser.parse_args(argv)
    ctx = Context(
        arm=args.arm,
        repeat=args.repeat,
        scenario=args.scenario,
        phase=args.phase,
        pod=args.pod,
        node=args.node,
        proc_root=args.proc_root,
        cgroup_root=args.cgroup_root,
        interval=args.interval,
        duration=args.duration,
        out_path=args.out,
    )
    return run(ctx)


if __name__ == "__main__":
    sys.exit(main())
