# Memory Measurement Protocol

This document defines what the memtest suite measures, how the samples are
taken, and which gates a campaign must pass before its numbers may be quoted.
The suite lives in `go/e2e/memtest/`; the entry point is `./memtest`.

## Metrics

Three metrics are recorded for every process, in kilobytes:

| Metric | Definition | Role |
|---|---|---|
| PSS | proportional set size: shared pages divided by their share count, summed with private pages | primary metric; cross-implementation comparisons quote PSS |
| USS | unique set size: private pages only | secondary; the strictest measure of what one process costs |
| RSS | resident set size: all resident pages, shared counted whole per process | tertiary; explains divergence between the other two |

The three diverge predictably: a component replaced by many processes that
share pages (the Python dashboard) shows a larger PSS-to-USS gap than a single
process with the same RSS, and a single-process replacement can hold RSS while
dropping USS and PSS. When two implementations differ in process count, quote
the per-metric delta and state the metric; do not mix them in one sentence.

USS is read from smaps rollup where available and approximated as
`private_clean + private_dirty + swapped` where it is not. Ray's own
`ray_component_uss_bytes` reporter uses a different formula; cross-checks
against it (case M9) state which formula produced each number.

## Arm vocabulary

The analysis tools and CSV schema use `arm a` for the Python build and
`arm b` for the Go build, because the validated campaign data carries that
vocabulary. The `memtest` entry accepts `--impl py` and `--impl go` and
translates. Isolation variants of the Go build prove against a suffixed arm
(`b-noda`, `b-nore`) via `--proof-arm`.

## Worker phases

The worker benchmark divides a container's life into four sampling phases.
The timeline is anchored on the worker container's PID 1 age, not on any wall
clock, because the sampling workstation and the cluster nodes may disagree on
the time.

| Phase | Scenario | When | Default window |
|---|---|---|---|
| startup | idle | container age reaches startup window minus 5 s | 30 s |
| steady | idle | container age reaches steady window | 300 s |
| load | load | during the load generator run | 60 s capture |
| post_load | load | a fixed delay after the load ends | 30 s delay, 60 s capture |

Each phase produces a window median and a 95th percentile per component and
metric.

## Head windows

The head benchmark is one continuous sampler run across an arc of idle lead,
load, and recovery, from which three analysis windows are cut:

| Window | Boundary |
|---|---|
| idle | the 40 s before the load start mark |
| load-steady | load start plus 60 s to load end minus 30 s |
| post | from 5 s after load end to the end of the series |

The window boundaries are analysis-side constants; they are fixed in the
figure tooling and are not configurable flags. The collection-side shape
(idle lead, load duration, total timeline) is configurable and is recorded in
provenance. The post window is arc-bound: at the default shape it covers
60 s (timeline total minus idle lead minus load duration), and the collection
script rejects a shape whose arc leaves less than 30 s of recovery.

## Gates

A campaign must pass five gates before its comparisons are quotable. The
`gates` phase runs them; exit code 1 names the failures.

| Gate | Definition | Threshold |
|---|---|---|
| G1 validity | precheck passed and the implementation proof passed for every run | all runs |
| G2 repeatability | two repeats of the same implementation agree on steady-window PSS | relative difference at most 10% |
| G3 control consistency | components that are not switched agree across implementations | relative difference at most 5% |
| G4 leak slope | PSS slope over the tail of worker-scope timeline series; head timelines are observation scope (their post-load growth is documented head behavior, case M7) | at most 0.5 kB/min |
| G5 cgroup consistency | the container-level cgroup series matches the sampled pod | wrong-cgroup detector, no numeric threshold |

Components that fail G3 are demoted from control to observation and the
comparison quotes them with that caveat rather than dropping them silently.

## Load shape

The worker benchmark drives the head pod's load generator against the worker
node: 10 tasks by default, 75 s and 50000 iterations each. The head benchmark
drives 8 concurrent drivers leasing 0.25 CPU each for 360 s inside a 480 s
sampler window, a shape chosen so the measured container holds sixteen
processes with margin under its memory limit rather than being reaped by the
OOM killer mid-run. Every load run must prove itself: the generator's own
call count and wall time are checked (at least 30000 calls, at least the load
duration minus 5 s), because a head profile samples a pod that holds no task
processes and cannot be gated by process counts.

## Parameter table

Defaults are the validated protocol shape. Every run echoes its effective
values and the `archive` phase writes them to `provenance-<batch>.txt`.

| Flag | Meaning | Default |
|---|---|---|
| --num-heads | expected head pods, checked by precheck | 1 |
| --num-workers | expected worker pods, checked by precheck | 1 |
| --num-tasks | worker load generator task count | 10 |
| --load-seconds | worker load generator seconds per task | 75 |
| --load-iterations | worker load generator iterations per task | 50000 |
| --startup-window | worker startup phase window, seconds | 30 |
| --steady-window | worker steady phase wait, seconds | 300 |
| --post-delay | delay before the worker post-load sample, seconds | 30 |
| --sample-interval | sampler interval, seconds | 1 |
| --sample-duration | sampler capture per worker phase, seconds | 60 |
| --idle-lead | head idle lead before the load, seconds | 60 |
| --load-duration | head load duration, seconds | 360 |
| --timeline-total | head sampler window, seconds | 480 |
| --load-tasks | head concurrent load drivers | 8 |
| --calc-cpus | CPUs leased per calc worker | 0.25 |
| --settle-age | container age before head sampling, seconds | 120 |
| --profiles | chained load profiles in one window | 1 |

## Limitations

Conclusions are per node class: worker numbers describe the worker container
and head numbers the head container of the pinned topology, and they do not
transfer to other node counts without a new campaign. The observation window
is 480 s; absence of growth inside it is not absence of growth at hour or day
scale. The load shape covers CPU-bound Python tasks only; RPC-dense and
runtime-env-heavy shapes are designed but not run (see CATALOG pending cases).
The head post window and the three window boundaries are analysis constants,
not flags. Shared cluster nodes can disturb single rounds; the repeatability
gate exists to catch that, and rounds that fail it are re-run, not explained
away.

## Gate thresholds and the shape

The gate thresholds derive from the effective shape so an overridden campaign
cannot fail a gate tuned to the default shape: the head gate's minimum samples
and load seconds come from `--timeline-total` and `--load-duration`, the
worker gate's minimum load samples from `--sample-duration`. The head peak
ratio needs the real container limit; pass `--container-limit-bytes` to the
gates phase, because the fallback 2 GiB is an assumption and the gate output
says which source it used.

## Provenance

Collection phases write a parameter file next to their evidence
(`params-<tag>.txt`) and a `collected.txt` marker naming the sampled target.
The archive phase folds those files into `provenance-<batch>.txt` together
with the suite commit and every recorded image digest. A gates run fails when
head rounds were collected but their timeline evidence is missing;
`--require-head` fails it when no head evidence exists at all.
