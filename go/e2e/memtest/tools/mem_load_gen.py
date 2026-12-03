#!/usr/bin/env python3
"""Fixed-shape Python load for the memory comparison.

Runs only plain Python remote functions, so both measurement arms execute
identical work and the workload itself never differs between them.

Three details matter for the measurement:

* ``run_task`` requests ``num_cpus=0``. It only blocks on ``ray.get``; if it held
  a CPU lease it would consume the whole worker node and the nested ``calc``
  tasks would never be scheduled.
* Each task keeps exactly one ``calc`` in flight. Firing a batch would create one
  worker process per concurrent task, and too many Python workers would blow
  past the container memory limit.
* The run is time-boxed rather than counted out, so the load phase is guaranteed
  to span the sampler window with identical wall-clock duration in both arms.
* Every task is hard-pinned to the node under measurement. The driver process
  lives on the head pod, which holds only 2Gi here, so a stray driver worker
  there would trip Ray's memory monitor on the *head* and start killing
  workers -- perturbing exactly the processes being measured.

``--calc-cpus`` controls how many ``calc`` tasks the node will lease
concurrently: 1.0 gives one task per CPU (the benchmark shape), while a smaller
value lets many tasks share the CPUs and therefore forces many worker processes
to exist at once, which is the stress shape used for the time-series profile.
"""

import argparse
import sys
import time

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy


@ray.remote
def calc(value, iterations):
    total = 0
    for i in range(iterations):
        total += (value * i) % 7
    return total


@ray.remote(num_cpus=0)
def run_task(index, deadline, iterations, calc_cpus, strategy, runtime_env):
    remote_calc = calc.options(num_cpus=calc_cpus, scheduling_strategy=strategy)
    calls = 0
    total = 0
    while time.time() < deadline:
        # A bounded wait so a vanished target node cannot hang the run past the
        # deadline; the collection script waits on this process.
        budget = max(1.0, deadline - time.time() + 30.0)
        try:
            target = remote_calc
            if runtime_env:
                # A constant env_vars dict: every task still carries and
                # resolves a runtime_env (worker compatibility check + cached
                # URI), without the worker-pool thrashing that per-task unique
                # env_vars causes -- that pathological shape measured 363
                # calls per round instead of ~70k (workers rebuilt per unique
                # env), so it was retired after one gated attempt.
                target = calc.options(
                    num_cpus=calc_cpus,
                    scheduling_strategy=strategy,
                    runtime_env={"env_vars": {"mem_bench": "1"}},
                )
            total += ray.get(target.remote(index, iterations), timeout=budget)
        except ray.exceptions.GetTimeoutError:
            break
        calls += 1
    return calls, total


def resolve_target_node(node_ip):
    """Pick the node the stress load must run on.

    The head pod holds only 2Gi on this shared cluster, so every witness of the
    load has to live on the measured worker node: a driver that leaked onto the
    head would trip Ray's memory monitor there and start killing workers, which
    churns exactly the processes this benchmark is trying to measure.
    """
    nodes = [n for n in ray.nodes() if n.get("Alive")]
    if node_ip:
        matched = [n for n in nodes if n.get("NodeManagerAddress") == node_ip]
        if len(matched) == 1:
            return matched[0]["NodeID"]
        raise SystemExit("node ip %s matched %d live nodes" % (node_ip, len(matched)))
    workers = [
        n for n in nodes if not n.get("Resources", {}).get("node:__internal_head__")
    ]
    if len(workers) != 1:
        raise SystemExit("expected exactly one non-head node, found %d" % len(workers))
    return workers[0]["NodeID"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--address", default="auto")
    parser.add_argument("--node-ip", default="")
    parser.add_argument("--tasks", type=int, default=10)
    parser.add_argument("--seconds", type=float, default=75.0)
    parser.add_argument("--iterations", type=int, default=50000)
    parser.add_argument("--calc-cpus", type=float, default=1.0)
    parser.add_argument(
        "--runtime-env",
        action="store_true",
        help="attach a unique env_vars runtime_env to every task",
    )
    args = parser.parse_args()

    ray.init(address=args.address)
    node_id = resolve_target_node(args.node_ip)
    strategy = NodeAffinitySchedulingStrategy(node_id=node_id, soft=False)

    started = time.time()
    deadline = started + args.seconds
    futures = [
        run_task.options(scheduling_strategy=strategy).remote(
            i, deadline, args.iterations, args.calc_cpus, strategy, args.runtime_env
        )
        for i in range(args.tasks)
    ]
    try:
        results = ray.get(futures, timeout=args.seconds + 120)
    except ray.exceptions.GetTimeoutError:
        sys.stderr.write(
            "load driver did not finish within %.0fs\n" % (args.seconds + 120)
        )
        results = [(0, 0)] * args.tasks
    duration = time.time() - started
    nodes = len([n for n in ray.nodes() if n.get("Alive")])
    calls = sum(r[0] for r in results)
    checksum = sum(r[1] for r in results)
    print(
        "tasks=%d calc_cpus=%s iterations=%d node=%s calls_total=%d checksum=%d duration_s=%.2f nodes=%d"
        % (
            args.tasks,
            args.calc_cpus,
            args.iterations,
            node_id[:8],
            calls,
            checksum,
            duration,
            nodes,
        )
    )
    ray.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
