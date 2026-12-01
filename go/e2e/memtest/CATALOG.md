# Test Case Catalog

The catalog covers what the Go runtime is tested with, in four layers: unit
tests (F-U), cluster smoke tests (F-S), the memory protocol cases (M), and
designed-but-pending cases (P). Every M case names the `memtest` command that
executes it and the evidence it produces. PROTOCOL.md defines the measurement
terms; this document maps cases to assets.

## F-U: unit layer

The unit inventory below is generated from the tree: each row lists the
packages that carry test files and the capability they pin. Run everything
locally with `bazel test //go/...`; hosted CI runs the pure-Go subset derived
by `go/scripts/list_pure_go_packages.sh` (packages that need the C++ core or
bazel-generated protobuf sources are excluded there and covered only by the
local union).

| Coverage area | Packages (test files) |
|---|---|
| Runtime core API and task execution | pkg/runtime/api (31), pkg/runtime/submitter, pkg/runtime/metric |
| Object store and objects | pkg/runtime/object (11), internal/runtime/objectstore, internal/runtime/localstore |
| Actors | internal/runtime/actor, e2e actor drivers |
| Serialization | internal/runtime/serializer (6) |
| Local mode | internal/runtime/local_mode (6) |
| Function registry and plugins | pkg/runtime/function (4), pkg/runtime/plugin (3), cmd/plugin |
| CGO bridge and native core | internal/runtime/cgo (12), internal/runtime/native (3), internal/runtime/base, internal/runtime/resource |
| Dashboard head | internal/dashboard/head (14) plus one test per head module: data, event, flow, insight, job, log, metrics, node, reporter, serve, state, train, usage_stats |
| Dashboard agent | internal/dashboard/agent (9), agent/job (8), dashboard/auth (6), dashboard/event, dashboard/log (5), dashboard/healthz, dashboard/jobutil |
| Dashboard reporter | internal/dashboard/reporter (32) |
| Log monitor | internal/logmonitor (12), logmonitor parity and replay runners under testdata |
| Runtime env | internal/runtime_env (32), runtime_env/agent (3) |
| Autoscaler v1 | internal/autoscaler (5), autoscaler/local, autoscaler/readonly, autoscaler/fake_multi_node |
| Autoscaler v2 | internal/autoscaler/v2 (5), instance_manager (5), instance_manager/subscribers (5), reconciler, scheduler, cloud_providers, constant |
| GCS clients | internal/gcs/native (8), gcs/grpc, gcs/integration, pkg/gcs (4) |
| raygo subcommand self-checks | cmd/raygo: dashboard, dashboard_agent, log_monitor, runtime_env_agent, setup_worker, default_worker, autoscaler/monitor (one test each) |
| Cross-cutting | internal/common (8), pkg/log family (9 across four packages), pkg/ids, pkg/errors, pkg/options, pkg/pathutil, internal/event, internal/errors, internal/proctitle, internal/worker, internal/usage |

## F-S: smoke layer

The smoke set is the minimum a cluster must pass after any change, before
anything longer runs. It is minutes-scale and fails closed.

| Smoke case | Asset | Pass criteria |
|---|---|---|
| Core task chain | go/e2e/driver_app | driver completes every step, exit 0 |
| Actor lifecycle | go/e2e/actor_integration_driver | all lifecycle assertions pass |
| Python calls Go | go/e2e/test_python_call_go.py | all tests pass |
| Go calls Python | go/e2e/test_go_call_python.py | all tests pass |
| System components | go/e2e/test_go_system_components.py | all tests pass |
| Subcommand self-checks | raygo dashboard, dashboard_agent, log_monitor, runtime_env_agent, setup_worker, default_worker, autoscaler monitor | each starts and reports healthy |

Drive the drivers through `go/e2e/run_fleet.sh` (see its README for the
driver table); the Python tests run under pytest against a running cluster.

## M: memory protocol cases

Each case lists prerequisites, the executing command, the evidence pattern,
and the verdict basis. `$E` below is the evidence root
(`<outdir>/evidence-<batch>`). Windows and thresholds are defined in
PROTOCOL.md.

| Case | Verifies | Command | Evidence |
|---|---|---|---|
| M0 | the five gates over a finished campaign, including the G4 drift check over the timeline tail | `./memtest gates --batch B --outdir O [--head-node N] [--container-limit-bytes L]` | gate output, exit code |
| M1 | worker three components, three metrics, four phases | `./memtest collect-worker --batch B --impl py\|go --repeat R ...` per arm and repeat | `$E/mem/raw/<arm>-<r>-*.csv` |
| M2 | worker timeline under sustained load | `./memtest collect-head --batch B --target worker ...` | `$E/mem/stress/<arm>-<r>-timeline.csv` |
| M3 | worker container anonymous reconciliation | fold `$E/mem/raw/*.cgroup.csv` against the per-process sums | `$E/mem/raw/<arm>-<r>-*.cgroup.csv` |
| M4 | head five components, three windows | `./memtest collect-head --batch B --target head ...` | `$E/mem/stress/head-<arm>-<r>-timeline.csv` |
| M5 | control components agree across implementations | compare M1/M4 evidence across arms | gate G3 output |
| M6 | head container peak against its limit | cgroup peak from M4 evidence, limit from `--container-limit-bytes` (default 2 GiB assumption, source printed) | `image-*.txt`, cgroup series |
| M7 | head dominant-component growth observation | M4 evidence, multiple `--profiles` when growth convergence is the question | `$E/mem/stress/head-*.csv`, `window-*.txt` |
| M8 | page-class transfer forensics | `./memtest collect-head --probe ...` on a suspect round | `$E/mem/stress/probe-*.txt` |
| M9 | cross-check against Ray's own reporter | run the cluster's `ray metrics` reporter during M1 and reconcile | reporter scrape output |

M1 runs both implementations and both repeats (four collections) before M0
can gate anything; M4 runs at least one repeat per implementation. Isolation
variants (one Go switch disabled) collect like M1 with the variant manifest
as `--cr-go` and `--proof-arm b-noda` or `b-nore`.

## P: pending cases

Designed, not yet run. Each carries its motivation and its blocking
prerequisite.

| Case | Question | Prerequisite |
|---|---|---|
| P1 | runtime-env-shaped load: does the runtime env agent hold its gains when runtime envs are actually installed | a load generator that submits runtime-env jobs |
| P2 | head CPU dimension: what does component replacement cost or save in CPU | CPU sampling in the sampler (`cpu_ticks` / `cpu_pct` now in `mem_sampler.py`) |
| P3 | hour-scale stability: does anything grow past the 480 s window | a longer `--timeline-total` and a cluster reservation to match |
| P4 | Go heap breakdown per component | `RAY_GO_PPROF_ADDR` in `raygo` (exposes `/debug/pprof/heap`) |
| P5 | does the head dominant component converge across repeated load profiles | `--profiles 3` on M4, already supported by the entry |
| P6 | re-measure after the remaining components switch their GCS access to the pure Go client | the component change itself |

## Reports

Both report kinds are assembled by `./memtest report --kind functional|memory --lang en|zh --batch B --outdir O`. Functional reports consume the `results.json` written by `go/e2e/run_fleet.sh` (and `--json-report` of `test_go_system_components.py`); memory reports consume `agg-aggregate.csv` and `agg-checks.csv`. Templates live in `templates/` in English and Chinese.

## Relation to the functional reports

The F layers index assets that exist in this repository. The M layer is
executed by this suite. A campaign that quotes M numbers without a green M0
gate is not quotable; that rule is the point of the catalog.
