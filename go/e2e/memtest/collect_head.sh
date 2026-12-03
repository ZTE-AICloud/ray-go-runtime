#!/bin/bash
# Continuous time-series profile of the measured components under sustained
# load. See PROTOCOL.md for the measurement protocol this implements.
#
# --target selects which container is sampled: the head (default) or the
# worker. The load is always driven from the head pod and always pinned to the
# worker node, so the workload is identical in both cases; only the pod holding
# the sampler moves. Head runs are tagged with a "head-" prefix so the two
# profiles can share one evidence directory.
#
# One sampler run spans the whole arc -- idle lead, load, recovery -- so the
# chart is a single continuous series instead of disjoint windows. The load
# starts on a wall-clock offset from the sampler, and the moment it starts is
# recorded so the plot can shade the load window.
#
# Usage: collect_head.sh --impl py|go --repeat N [options]
#   --impl py|go          which build to measure (mapped to legacy arm a|b)
#   --repeat N            repeat index within the implementation
#   --target worker|head  which container is sampled          (default: head)
#   --cr-py PATH          RayCluster manifest for the Python build   (required)
#   --cr-go PATH          RayCluster manifest for the Go build       (required)
#   --proof-arm ARM       proof arm override for isolation variants  (default: derived)
#   --kubeconfig PATH     kubeconfig for the target cluster          (required)
#   --kubectl-server URL  kubectl --server override, e.g. a tunnel   (optional)
#   --namespace NS        namespace to deploy into                   (required)
#   --cluster-name-py N   RayCluster object name, Python build       (default: memtest-py)
#   --cluster-name-go N   RayCluster object name, Go build           (default: memtest-go)
#   --pod-label L         benchmark pod label key                    (default: memtest-arm)
#   --pod-python PATH     python3 path inside the pods               (default: /opt/python/bin/python3)
#   --outdir DIR          evidence output directory                  (required)
#   --timeline-total S    sampler window, seconds                    (default: 480)
#   --idle-lead S         idle lead before the load starts, seconds  (default: 60)
#   --load-duration S     load duration, seconds                     (default: 360)
#   --load-tasks N        concurrent load drivers                    (default: 8)
#   --calc-cpus C         CPUs leased per calc worker                (default: 0.25)
#   --min-calls N         minimum accepted calls_total               (default: 30000)
#   --profiles N          chained load profiles in one sampler window (default: 1)
#   --settle-age S        container age before sampling, seconds     (default: 120)
#   --sample-interval S   sampler interval, seconds                  (default: 1.0)
#   --probe               also run the raylet forensics probe
#   --probe-snapshots L   probe snapshot marks, comma-separated      (default: 2,365,470)
#   --probe-categories L  probe sampler categories                   (default: raylet)
#   --loadgen-extra A     extra argument appended to the load generator (repeatable)
#   --dry-run             print the command sequence, touch nothing
set -u

usage_exit() { grep '^#   ' "$0" | sed 's/^# //'; exit 2; }
DRY_RUN=0
PROBE=0
LOADGEN_EXTRA=()
while [ $# -gt 0 ]; do
  case "$1" in
    --impl) IMPL="$2"; shift 2 ;;
    --repeat) REPEAT="$2"; shift 2 ;;
    --target) TARGET="$2"; shift 2 ;;
    --cr-py) CR_PY="$2"; shift 2 ;;
    --cr-go) CR_GO="$2"; shift 2 ;;
    --proof-arm) PROOF_ARM="$2"; shift 2 ;;
    --kubeconfig) KUBECONFIG_SET="$2"; shift 2 ;;
    --kubectl-server) KC_SERVER="$2"; shift 2 ;;
    --namespace) NS="$2"; shift 2 ;;
    --cluster-name-py) CN_PY="$2"; shift 2 ;;
    --cluster-name-go) CN_GO="$2"; shift 2 ;;
    --pod-label) POD_LABEL="$2"; shift 2 ;;
    --pod-python) POD_PYTHON="$2"; shift 2 ;;
    --outdir) OUT="$2"; shift 2 ;;
    --timeline-total) TIMELINE_TOTAL="$2"; shift 2 ;;
    --idle-lead) IDLE_LEAD="$2"; shift 2 ;;
    --load-duration) LOAD_SECONDS="$2"; shift 2 ;;
    --load-tasks) LOAD_TASKS="$2"; shift 2 ;;
    --calc-cpus) CALC_CPUS="$2"; shift 2 ;;
    --min-calls) MIN_CALLS="$2"; shift 2 ;;
    --profiles) PROFILES="$2"; shift 2 ;;
    --settle-age) SETTLE_AGE="$2"; shift 2 ;;
    --sample-interval) SAMPLE_INTERVAL="$2"; shift 2 ;;
    --probe) PROBE=1; shift ;;
    --probe-snapshots) PROBE_SNAPSHOTS="$2"; shift 2 ;;
    --probe-categories) PROBE_CATEGORIES="$2"; shift 2 ;;
    --loadgen-extra) LOADGEN_EXTRA+=("$2"); shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    *) echo "unknown flag: $1" >&2; usage_exit ;;
  esac
done
: "${CN_PY:=memtest-py}" "${CN_GO:=memtest-go}" "${POD_LABEL:=memtest-arm}"
: "${POD_PYTHON:=/opt/python/bin/python3}"
: "${TIMELINE_TOTAL:=480}" "${IDLE_LEAD:=60}" "${LOAD_SECONDS:=360}"
: "${LOAD_TASKS:=8}" "${CALC_CPUS:=0.25}" "${MIN_CALLS:=30000}"
: "${PROFILES:=1}" "${SETTLE_AGE:=120}" "${SAMPLE_INTERVAL:=1}"
: "${PROBE_SNAPSHOTS:=2,365,470}" "${PROBE_CATEGORIES:=raylet}"
for req in "IMPL:--impl" "REPEAT:--repeat" "CR_PY:--cr-py" "CR_GO:--cr-go" \
           "KUBECONFIG_SET:--kubeconfig" "NS:--namespace" "OUT:--outdir"; do
  var="${req%%:*}"; flag="${req##*:}"
  eval "val=\${$var:-}"
  [ -n "$val" ] || { echo "missing required flag: $flag" >&2; exit 2; }
done
case "$IMPL" in
  py) ARM=a; CR="$CR_PY" ;;
  go) ARM=b; CR="$CR_GO" ;;
  *) echo "--impl must be py or go" >&2; exit 2 ;;
esac
case "${TARGET:-head}" in
  worker) TAG_PREFIX="" ;;
  head)   TAG_PREFIX="head-" ;;
  *) echo "--target must be worker or head" >&2; exit 2 ;;
esac
TARGET="${TARGET:-head}"
PROOF_ARM="${PROOF_ARM:-$ARM}"
TAG="${TAG_PREFIX}${ARM}-${REPEAT}"

SCRIPTS="$(cd "$(dirname "$0")" && pwd)/tools"
export KUBECONFIG="$KUBECONFIG_SET"
KC="kubectl"
[ -n "${KC_SERVER:-}" ] && KC="$KC --server=$KC_SERVER --insecure-skip-tls-verify"

run() {
  if [ "$DRY_RUN" -eq 1 ]; then echo "PLAN: $*"; return 0; fi
  "$@"
}
# write <file>: stdin to file (echoed like tee) in a real run; discarded under
# --dry-run so a dry-run never creates or overwrites evidence.
write() {
  if [ "$DRY_RUN" -eq 1 ]; then cat > /dev/null; return 0; fi
  tee "$1"
}
log() { echo "[$(date +%H:%M:%S)] $*"; }
die() { echo "FATAL: $*" >&2; exit 1; }
[ "$DRY_RUN" -eq 0 ] && mkdir -p "$OUT"

# The arc must fit the sampler window with at least 30 s of recovery after the
# load, or the post window is empty and the analysis windows are wrong.
if [ $((IDLE_LEAD + LOAD_SECONDS + 30)) -gt "$TIMELINE_TOTAL" ]; then
  echo "arc does not fit: idle_lead + load_duration + 30s recovery exceeds --timeline-total" >&2
  exit 2
fi

# Per-run provenance and the collection marker the gates phase cross-checks.
{
  echo "impl=$IMPL arm=$ARM repeat=$REPEAT target=$TARGET"
  echo "timeline_total=$TIMELINE_TOTAL idle_lead=$IDLE_LEAD load_duration=$LOAD_SECONDS"
  echo "load_tasks=$LOAD_TASKS calc_cpus=$CALC_CPUS profiles=$PROFILES"
  echo "settle_age=$SETTLE_AGE sample_interval=$SAMPLE_INTERVAL probe=$PROBE"
  echo "cluster_name_py=$CN_PY cluster_name_go=$CN_GO namespace=$NS"
} | write "$OUT/params-${TAG}.txt"
echo "target=$TARGET tag=$TAG" | write "$OUT/collected.txt"

log "== ${TAG}: clearing bench clusters =="
run $KC delete raycluster -n "$NS" "$CN_PY" "$CN_GO" --ignore-not-found --timeout=180s
# The CR disappears well before its pods do. Waiting only on the CR let a run
# latch onto a pod that was still Terminating, so the head was gone by the time
# the load was meant to start ("pods ... not found"). Wait for the pods.
if [ "$DRY_RUN" -eq 0 ]; then
  LEFTOVER=1
  for _ in $(seq 1 90); do
    LEFTOVER=$($KC get pods -n "$NS" -o name 2>/dev/null | grep -cE "/(${CN_PY}|${CN_GO})-")
    [ "$LEFTOVER" = "0" ] && break
    sleep 5
  done
  [ "$LEFTOVER" = "0" ] || die "old bench pods still present after 450s"
fi

log "== creating cluster from $CR =="
run $KC apply -f "$CR" -n "$NS" || die "apply failed"

if [ "$DRY_RUN" -eq 0 ]; then
  WPOD=""; STARTED=""
  for _ in $(seq 1 450); do
    WPOD=$($KC get pod -l "ray.io/node-type=worker,$POD_LABEL=$ARM" -n "$NS" \
           -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    if [ -n "$WPOD" ]; then
      S=$($KC get pod "$WPOD" -n "$NS" \
          -o jsonpath='{.status.containerStatuses[?(@.name=="ray-worker")].state.running.startedAt}' 2>/dev/null)
      [ -n "$S" ] && { STARTED=1; break; }
    fi
    sleep 2
  done
  [ -n "$STARTED" ] || die "worker container did not start"

  HPOD=$($KC get pod -l "ray.io/node-type=head,$POD_LABEL=$ARM" -n "$NS" \
         -o jsonpath='{.items[0].metadata.name}')
  [ -n "$HPOD" ] || die "no head pod for arm $ARM"
  # The head container is waited on separately: the worker only starts once the
  # head has, but a head that is slow to come up would otherwise be sampled
  # while its components are still appearing.
  HPOD_STARTED=""
  for _ in $(seq 1 450); do
    S=$($KC get pod "$HPOD" -n "$NS" \
        -o jsonpath='{.status.containerStatuses[?(@.name=="ray-head")].state.running.startedAt}' 2>/dev/null)
    [ -n "$S" ] && { HPOD_STARTED=1; break; }
    sleep 2
  done
  [ -n "$HPOD_STARTED" ] || die "head container did not start"

  case "$TARGET" in
    worker) TPOD="$WPOD"; TCON="ray-worker" ;;
    head)   TPOD="$HPOD"; TCON="ray-head" ;;
  esac
  WNODE=$($KC get pod "$WPOD" -n "$NS" -o jsonpath='{.spec.nodeName}')
  HNODE=$($KC get pod "$HPOD" -n "$NS" -o jsonpath='{.spec.nodeName}')
  WIP=$($KC get pod "$WPOD" -n "$NS" -o jsonpath='{.status.podIP}')
  log "worker pod=$WPOD node=$WNODE ip=$WIP"
  log "head   pod=$HPOD node=$HNODE"
  [ "$WNODE" = "$HNODE" ] && die "head and worker share a node"
  TNODE="$WNODE"
  [ "$TARGET" = "head" ] && TNODE="$HNODE"
  log "sampled $TARGET pod=$TPOD container=$TCON"

  # The registry tag is not proof of what ran: record the image the kubelet
  # actually resolved, so a CR that silently kept the old annotation cannot
  # pass.
  $KC get pod "$TPOD" -n "$NS" \
    -o jsonpath="{.status.containerStatuses[?(@.name==\"$TCON\")].imageID}{\"\\n\"}" \
    | write "$OUT/image-${TAG}.txt"
  log "image=$(cut -c1-40 "$OUT/image-${TAG}.txt")"
else
  WPOD="<worker-pod>"; HPOD="<head-pod>"; TPOD="<head-pod>"; TCON="ray-head"
  WNODE="<worker-node>"; HNODE="<head-node>"; WIP="<worker-ip>"; TNODE="<head-node>"
  log "worker pod=$WPOD node=$WNODE ip=$WIP"
  log "head   pod=$HPOD node=$HNODE"
  log "sampled $TARGET pod=$TPOD container=$TCON (dry-run)"
fi

E() { run $KC exec -n "$NS" "$TPOD" -c "$TCON" -- "$@"; }
age() { E sh -c 'ps -o etimes= -p 1' | tr -d ' \r\n'; }

run $KC exec -i -n "$NS" "$TPOD" -c "$TCON" -- sh -c 'cat > /tmp/mem_sampler.py' < "$SCRIPTS/mem_sampler.py" || die "inject sampler"
run $KC exec -i -n "$NS" "$TPOD" -c "$TCON" -- sh -c 'cat > /tmp/mem_proof.py' < "$SCRIPTS/mem_proof.py" || die "inject proof"
run $KC exec -i -n "$NS" "$HPOD" -c ray-head -- sh -c 'cat > /tmp/mem_load_gen.py' < "$SCRIPTS/mem_load_gen.py" || die "inject load gen"
if [ "$PROBE" -eq 1 ]; then
  run $KC exec -i -n "$NS" "$TPOD" -c "$TCON" -- sh -c 'cat > /tmp/mem_raylet_probe.py' < "$SCRIPTS/mem_raylet_probe.py" || die "inject probe"
fi

# Log targets switch to /dev/null under --dry-run so background writers keep
# their pid semantics without touching the evidence tree.
SAMPLER_LOG="$OUT/sampler-${TAG}.log"
PROBE_LOG="$OUT/probe-${TAG}.log"
LOAD_LOG="$OUT/load-${TAG}.txt"
RAYLET_LOG="$OUT/raylet-log-tail-${TAG}.txt"
[ "$DRY_RUN" -eq 1 ] && SAMPLER_LOG=/dev/null && PROBE_LOG=/dev/null \
  && LOAD_LOG=/dev/null && RAYLET_LOG=/dev/null

log "== arm proof =="
# The proof asserts which implementation the node runs, not that the node is up
# within one second of the container starting: a build may need tens of seconds
# for its components to appear, and a single-shot check failed on a node that
# was simply still starting. Poll until it passes, and record how long that
# took -- a build that is slow to settle is a finding, not a fatal error.
if [ "$DRY_RUN" -eq 0 ]; then
  PROOF_T0=$(date +%s)
  PROOF_OK=0
  for _ in $(seq 1 60); do
    E "$POD_PYTHON" /tmp/mem_proof.py --arm "$PROOF_ARM" --scope "$TARGET" 2>&1 | write "$OUT/proof-${TAG}.txt"
    if [ "${PIPESTATUS[0]}" -eq 0 ]; then
      PROOF_OK=1
      break
    fi
    sleep 5
  done
  [ "$PROOF_OK" = "1" ] || { cat "$OUT/proof-${TAG}.txt"; die "arm $ARM is not what it claims"; }
  echo "proof_ok_after_s=$(( $(date +%s) - PROOF_T0 ))" >> "$OUT/proof-${TAG}.txt"
  tail -2 "$OUT/proof-${TAG}.txt"
else
  E "$POD_PYTHON" /tmp/mem_proof.py --arm "$PROOF_ARM" --scope "$TARGET" > /dev/null
fi

# Let startup activity settle before the baseline, so the "idle" prefix of the
# series is really idle rather than the tail of process initialisation.
if [ "$DRY_RUN" -eq 0 ]; then
  for _ in $(seq 1 450); do
    NOW=$(age)
    [ -n "$NOW" ] && [ "$NOW" -ge "$SETTLE_AGE" ] && break
    sleep 2
  done
  log "starting sampler at container age ${NOW}s for ${TIMELINE_TOTAL}s"
else
  log "starting sampler (dry-run) for ${TIMELINE_TOTAL}s"
fi

run $KC exec -n "$NS" "$TPOD" -c "$TCON" -- "$POD_PYTHON" /tmp/mem_sampler.py \
  --out "/tmp/${TAG}-timeline.csv" --arm "$ARM" --repeat "$REPEAT" \
  --scenario load --phase load --pod "$TPOD" --node "$TNODE" \
  --interval "$SAMPLE_INTERVAL" --duration "$TIMELINE_TOTAL" > "$SAMPLER_LOG" 2>&1 &
SAMP=$!
if [ "$PROBE" -eq 1 ]; then
  # Forensics run inside the pod on their own clock (snapshots relative to
  # now, i.e. sampler start); the output is pulled below, after wait $SAMP.
  ( E "$POD_PYTHON" /tmp/mem_raylet_probe.py --out "/tmp/probe-${TAG}.txt" \
      --snapshots "$PROBE_SNAPSHOTS" \
      --categories "$PROBE_CATEGORIES" > "$PROBE_LOG" 2>&1 ) &
  PROBE_BG=$!
fi

[ "$DRY_RUN" -eq 0 ] && sleep "$IDLE_LEAD"
MARK=$(E date +%s | tr -d ' \r\n')
echo "load_start_epoch_s=$MARK idle_lead_s=$IDLE_LEAD load_seconds=$LOAD_SECONDS load_tasks=$LOAD_TASKS calc_cpus=$CALC_CPUS timeline_total=$TIMELINE_TOTAL" | write "$OUT/window-${TAG}.txt"
log "== starting stress load: tasks=$LOAD_TASKS calc_cpus=$CALC_CPUS seconds=$LOAD_SECONDS =="

# PROFILES>1 chains consecutive load profiles inside one sampler window; the
# accumulated-growth question (does a component plateau across profiles?)
# needs more load events than one profile provides. Profile 1's window marker
# is the sampler anchor, exactly as in the single-profile rounds.
LOAD_RC=0
for P in $(seq 1 "$PROFILES"); do
  log "starting load profile $P/$PROFILES"
  run $KC exec -n "$NS" "$HPOD" -c ray-head -- "$POD_PYTHON" /tmp/mem_load_gen.py \
    --node-ip "$WIP" --tasks "$LOAD_TASKS" --calc-cpus "$CALC_CPUS" --seconds "$LOAD_SECONDS" \
    "${LOADGEN_EXTRA[@]+"${LOADGEN_EXTRA[@]}"}" \
    >> "$LOAD_LOG" 2>&1 &
  LOAD=$!
  if [ "$DRY_RUN" -eq 0 ]; then
    wait $LOAD || LOAD_RC=$?
    [ "$LOAD_RC" -eq 0 ] && log "profile $P finished rc=0: $(grep -o 'calls_total=[0-9]*' "$LOAD_LOG" | tail -1)"
    [ "$LOAD_RC" -eq 0 ] || break
  fi
done
log "load finished rc=$LOAD_RC: $(grep -o 'calls_total=[0-9]* .*duration_s=[0-9.]* nodes=[0-9]*' "$LOAD_LOG" 2>/dev/null | head -1)"
# The load must be proven to have run: a head profile samples a pod that holds
# no task processes, so the worker-side process count that gates a worker run
# is not available here. The load's own call count and wall time are the
# equivalent evidence, and they are checked for both targets.
if [ "$DRY_RUN" -eq 0 ]; then
  CALLS=$(sed -n 's/.*calls_total=\([0-9]*\).*/\1/p' "$LOAD_LOG" | head -1)
  LDUR=$(sed -n 's/.*duration_s=\([0-9.]*\).*/\1/p' "$LOAD_LOG" | head -1)
  [ "$LOAD_RC" -eq 0 ] || die "load generator failed rc=$LOAD_RC"
  [ -n "$CALLS" ] && [ "$CALLS" -ge "$MIN_CALLS" ] || die "load too weak: calls_total=${CALLS:-none} (need >=$MIN_CALLS)"
  awk -v d="${LDUR:-0}" -v m=$((LOAD_SECONDS - 5)) 'BEGIN{exit !(d >= m)}' \
    || die "load window too short: duration_s=${LDUR:-none}"
fi

if [ "$DRY_RUN" -eq 0 ]; then
  wait $SAMP; SAMP_RC=$?
  [ "$SAMP_RC" -eq 0 ] || die "sampler failed rc=$SAMP_RC (see sampler-${TAG}.log)"
fi

run $KC exec -n "$NS" "$TPOD" -c "$TCON" -- cat "/tmp/${TAG}-timeline.csv" | write "$OUT/${TAG}-timeline.csv"
run $KC exec -n "$NS" "$TPOD" -c "$TCON" -- cat "/tmp/${TAG}-timeline.cgroup.csv" | write "$OUT/${TAG}-timeline.cgroup.csv"
[ "$DRY_RUN" -eq 0 ] && wc -l "$OUT/${TAG}-timeline.csv" "$OUT/${TAG}-timeline.cgroup.csv"
# Raylet logs are the only crash forensics for long-window deaths (a container
# restart wipes the session dir), so tail them into the evidence set every
# round.
# shellcheck disable=SC2016  # $f must expand inside the pod, not here
run $KC exec -n "$NS" "$TPOD" -c "$TCON" -- sh -c \
  'for f in /tmp/ray/session_*/logs/raylet*.err /tmp/ray/session_*/logs/raylet*.out; do
     [ -f "$f" ] || continue; echo "===== $f"; tail -n 40 "$f";
   done' > "$RAYLET_LOG" 2>&1 || true
[ "$DRY_RUN" -eq 0 ] && wc -c "$RAYLET_LOG"
if [ "$PROBE" -eq 1 ]; then
  [ "$DRY_RUN" -eq 0 ] && wait "$PROBE_BG"
  run $KC exec -n "$NS" "$TPOD" -c "$TCON" -- cat "/tmp/probe-${TAG}.txt" | write "$OUT/probe-${TAG}.txt"
  if [ "$DRY_RUN" -eq 0 ]; then
    [ -s "$OUT/probe-${TAG}.txt" ] || die "probe output missing (see probe-${TAG}.log)"
    wc -c "$OUT/probe-${TAG}.txt"
  fi
fi

log "== removing cluster =="
run $KC delete raycluster -n "$NS" "$CN_PY" "$CN_GO" --ignore-not-found --timeout=180s
log "== done: ${TAG} =="
