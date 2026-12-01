# memtest: the Go runtime memory benchmark suite

This suite measures what replacing Ray's per-node Python components with Go
implementations does to node memory: per-process PSS, USS, and RSS across
worker phases and head windows, container-level reconciliation, validity
gates, figures, and provenance. PROTOCOL.md defines the measurement; this
file gets you running.

For functional coverage of the Go runtime (unit tests and the cluster smoke
set), see CATALOG.md layers F-U and F-S and `go/e2e/run_fleet.sh`; this suite
is the memory dimension.

## Requirements

A Ray cluster managed by KubeRay, reachable through a kubeconfig you trust.
The pods need a Python 3 with psutil; the default `--pod-python` is
`/opt/python/bin/python3`, which matches the reference images, and any other
layout is a flag away. The benchmark manifests must pin the head and worker
to different nodes (the collect scripts refuse a shared node) and label their
pods with the benchmark label, `memtest-arm=<a|b>` by default. The analysis
tools run on any workstation with Python 3 and, for figures, matplotlib.

## Quick start

Four commands run the smallest honest campaign slice: one Python-build
worker collection, its aggregate, then the gates.

```bash
cd go/e2e/memtest
./memtest precheck --batch b1 --kubeconfig "$KUBECONFIG" --namespace ray \
  --cr-py cr-py.yaml --cr-go cr-go.yaml --outdir ./evidence --num-workers 1
./memtest collect-worker --batch b1 --impl py --repeat 1 \
  --kubeconfig "$KUBECONFIG" --namespace ray \
  --cr-py cr-py.yaml --cr-go cr-go.yaml --outdir ./evidence
./memtest aggregate --batch b1 --outdir ./evidence
./memtest gates --batch b1 --outdir ./evidence
```

Every phase accepts `--dry-run`, which prints the exact command sequence and
touches nothing; it is the first thing to try on a new machine. A full
campaign repeats `collect-worker` for `--impl py` and `--impl go` with two
`--repeat` values each, adds `collect-head` per implementation for the head
and timeline profiles, then runs `aggregate`, `gates`, `figures`,
`report-table`, and `archive`. Case M1 through M9 in CATALOG.md state the
minimum rounds per case.

## Phases

| Phase | What it does |
|---|---|
| precheck | verifies cluster reachability, pod topology against `--num-heads`/`--num-workers`, and raylet presence |
| collect-worker | deploys one benchmark cluster and samples the worker container through its four phases |
| collect-head | samples a continuous timeline under sustained load, head or worker target |
| aggregate | folds raw samples into summaries, totals, and timeline data |
| gates | runs the five validity gates from PROTOCOL.md |
| compare | compares this batch against an earlier batch (`--against`) |
| figures | renders the standard figure set |
| report-table | renders the report tables from the aggregate |
| report | assembles a functional (`--results run_fleet results.json ...`) or memory report from evidence, `--kind functional\|memory --lang en\|zh`; unfillable sections stay marked as to-be-completed |
| archive | writes `provenance-<batch>.txt` with every effective parameter |

Exit codes: 0 pass, 1 gate or collection failure, 2 usage or environment
error. A missing required flag is named on stderr with exit 2; nothing has a
hidden default that points at a cluster.

## Layout

```
memtest                  entry point (this README's commands)
collect_worker.sh        worker-phase collection
collect_head.sh          timeline and head collection
tools/                   sampler, aggregation, gates, figures, and friends
tests/                   unit tests for the tools plus CLI contract tests
tests/bin/kubectl        deterministic stub the CLI tests run against
templates/               result-document skeletons for campaigns
PROTOCOL.md              metrics, windows, gates, parameters, limitations
CATALOG.md               the four-layer test case catalog
```

The analysis tools and CSV schema use `arm a` and `arm b` for the Python and
Go builds; the entry translates `--impl py` and `--impl go`. Evidence for a
batch lands in `<outdir>/evidence-<batch>/`; the collection scripts replace
any previous benchmark cluster of the configured names before creating their
own, so exactly one benchmark cluster exists at a time.
