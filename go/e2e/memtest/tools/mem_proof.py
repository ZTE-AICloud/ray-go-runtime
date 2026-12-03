#!/usr/bin/env python3
"""Prove which implementation an arm is actually running.

Deliberately not a shell grep of `ps`: a `sh -c 'ps | grep "raygo log-monitor"'`
matches its own command line, so the grep passes whether or not the process
exists. This walks /proc with the same classify() the sampler uses, so a passing
proof and a correct component row cannot disagree.

--scope selects what the node is expected to run. Both scopes require the three
components every Ray container hosts; a head additionally requires the dashboard
head, and checks the autoscaler monitor when it is present. The monitor is
optional on purpose: ``ray start`` launches it unless --no-monitor is passed, and
a deployment that passes it should not fail the arm proof over a component it
deliberately disabled.

Exit 0 when the node matches --arm, 1 when it does not, 2 on a read failure.
"""

import argparse
import os
import sys

from mem_sampler import classify, list_pids, read_cmdline

WORKER_COMPONENTS = ["log_monitor", "runtime_env_agent", "dashboard_agent"]
HEAD_REQUIRED_EXTRA = ["dashboard_head"]
HEAD_OPTIONAL = ["autoscaler_monitor"]


def _basename(path):
    return path.rsplit("/", 1)[-1] if path else ""


def expected(scope):
    """Return (required, optional) component lists for a scope."""
    required = list(WORKER_COMPONENTS)
    optional = []
    if scope == "head":
        required += HEAD_REQUIRED_EXTRA
        optional += HEAD_OPTIONAL
    return required, optional


def scan(proc_root="/proc"):
    """Map category -> [(pid, invoked, subcommand, comm)] for every live process."""
    found = {}
    for pid in sorted(list_pids(proc_root)):
        argv = read_cmdline(pid, proc_root)
        if argv is None or not argv:
            continue
        comm = ""
        try:
            with open(os.path.join(proc_root, str(pid), "comm")) as handle:
                comm = handle.read().strip()
        except OSError:
            pass
        try:
            exe = os.readlink(os.path.join(proc_root, str(pid), "exe"))
        except OSError:
            exe = ""
        category = classify(argv, comm, exe)
        if category == "sampler":
            continue
        invoked = _basename(argv[0])
        sub = argv[1] if invoked == "raygo" and len(argv) > 1 else ""
        found.setdefault(category, []).append((pid, invoked, sub, comm))
    return found


def evaluate(found, arm, scope):
    """Return a list of failure strings; empty means the node matches the arm."""
    required, optional = expected(scope)
    failures = []
    for component in required:
        entries = found.get(component, [])
        if not entries:
            failures.append("%s: not running" % component)
            continue
        failures.extend(_implementation_failures(component, entries, arm))
    for component in optional:
        entries = found.get(component, [])
        if entries:
            failures.extend(_implementation_failures(component, entries, arm))

    allowed = set(required) | set(optional)
    strays = [
        (pid, invoked)
        for category, entries in found.items()
        if category not in allowed
        for (pid, invoked, _sub, _comm) in entries
        if invoked == "raygo"
    ]
    if arm == "a" and strays:
        failures.append("raygo processes present on the Python arm: %s" % strays)
    if arm in ISOLATION_OFF and strays:
        failures.append("unexpected raygo processes under %s: %s" % (arm, strays))
    return failures


# Single-switch isolation variants: the Go arm with exactly one worker switch
# off, so that one component runs the Python implementation while the rest of
# the node (and the whole head) stays on the Go implementation.
ISOLATION_OFF = {"b-noda": "dashboard_agent", "b-nore": "runtime_env_agent"}


def expect_raygo(arm, component):
    """Whether `component` must run the raygo binary under this arm spec."""
    if arm in ISOLATION_OFF:
        return component != ISOLATION_OFF[arm]
    return arm == "b"


def _implementation_failures(component, entries, arm):
    by_raygo = [e for e in entries if e[1] == "raygo"]
    if arm in ISOLATION_OFF:
        if expect_raygo(arm, component):
            if len(by_raygo) != len(entries):
                return [
                    "%s: expected every instance on the raygo binary, found %d/%d"
                    % (component, len(by_raygo), len(entries))
                ]
        elif by_raygo:
            return [
                "%s: %d instance(s) run the raygo binary, but this arm "
                "switches it to the Python implementation" % (component, len(by_raygo))
            ]
        return []
    if arm == "b" and len(by_raygo) != len(entries):
        return [
            "%s: expected every instance on the raygo binary, found %d/%d"
            % (component, len(by_raygo), len(entries))
        ]
    if arm == "a" and by_raygo:
        return [
            "%s: %d instance(s) run the raygo binary, this is not the "
            "Python arm" % (component, len(by_raygo))
        ]
    return []


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--arm", required=True, choices=["a", "b", "b-noda", "b-nore"])
    parser.add_argument("--scope", default="worker", choices=["worker", "head"])
    parser.add_argument("--proc-root", default="/proc")
    args = parser.parse_args(argv)

    found = scan(args.proc_root)
    for category, entries in sorted(found.items()):
        for pid, invoked, sub, comm in entries:
            print(
                "pid=%-7d category=%-18s invoked=%-14s subcommand=%-18s comm=%s"
                % (pid, category, invoked, sub or "-", comm)
            )

    print()
    failures = evaluate(found, args.arm, args.scope)
    if failures:
        print("MISMATCH for arm %s (%s scope):" % (args.arm, args.scope))
        for item in failures:
            print("  - %s" % item)
        return 1
    required, _optional = expected(args.scope)
    impl = (
        "Go"
        if args.arm == "b"
        else (
            "isolation(%s=0)" % ISOLATION_OFF[args.arm]
            if args.arm in ISOLATION_OFF
            else "Python"
        )
    )
    print("OK: node runs the %s implementation of %s" % (impl, ", ".join(required)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
