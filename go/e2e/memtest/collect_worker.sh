#!/bin/bash
# Collect one implementation/repeat of the worker-node memory benchmark.
# See PROTOCOL.md for the measurement protocol this implements.
#
# The timeline is anchored on the worker container's PID 1, not on any wall
# clock: the pod clock is the only clock consistent with the process ages the
# sampler records. Sampling phases therefore wait until PID 1 reports the
# target age.
#
# Everything is driven from outside the pod with kubectl exec, so the sampler
# procedure is identical for both implementations.
#
# Usage: collect_worker.sh --impl py|go --repeat N [options]
#   --impl py|go          which build to measure (mapped to legacy arm a|b)
#   --repeat N            repeat index within the implementation
#   --cr-py PATH          RayCluster manifest for the Python build   (required)
#   --cr-go PATH          RayCluster manifest for the Go build       (required)
#   --kubeconfig PATH     kubeconfig for the target cluster          (required)
#   --kubectl-server URL  kubectl --server override, e.g. a tunnel   (optional)
#   --namespace NS        namespace to deploy into                   (required)
#   --cluster-name-py N   RayCluster object name, Python build       (default: memtest-py)
#   --cluster-name-go N   RayCluster object name, Go build           (default: memtest-go)
#   --crd-group G         RayCluster CRD group                       (default: ray.io)
#   --pod-label L         benchmark pod label key                    (default: memtest-arm)
#   --pod-python PATH     python3 path inside the pods               (default: /opt/python/bin/python3)
#   --outdir DIR          evidence output directory                  (required)
#   --startup-window S    startup phase window, seconds              (default: 30)
#   --steady-window S     steady-state phase window, seconds         (default: 300)
#   --post-delay S        delay before the post-load sample, seconds (default: 30)
#   --sample-interval S   sampler interval, seconds                  (default: 1.0)
#   --sample-duration S   sampler capture per phase, seconds         (default: 60)
#   --num-tasks N         load generator task count                  (default: 10)
#   --load-seconds S      load generator seconds per task            (default: 75)
#   --load-iterations N   load generator iterations per task         (default: 50000)
#   --dry-run             print the command sequence, touch nothing
set -u

usage_exit() { grep '^#   ' "$0" | sed 's/^# //'; exit 2; }
DRY_RUN=0
while [ $# -gt 0 ]; do
  case "$1" in
    --impl) IMPL="$2"; shift 2 ;;
    --repeat) REPEAT="$2"; shift 2 ;;
    --cr-py) CR_PY="$2"; shift 2 ;;
    --cr-go) CR_GO="$2"; shift 2 ;;
    --kubeconfig) KUBECONFIG_SET="$2"; shift 2 ;;
    --kubectl-server) KC_SERVER="$2"; shift 2 ;;
    --namespace) NS="$2"; shift 2 ;;
    --cluster-name-py) CN_PY="$2"; shift 2 ;;
    --cluster-name-go) CN_GO="$2"; shift 2 ;;
    --crd-group) CRD_GROUP="$2"; shift 2 ;;
    --pod-label) POD_LABEL="$2"; shift 2 ;;
    --pod-python) POD_PYTHON="$2"; shift 2 ;;
    --outdir) OUT="$2"; shift 2 ;;
    --startup-window) STARTUP_WINDOW="$2"; shift 2 ;;
    --steady-window) STEADY_WINDOW="$2"; shift 2 ;;
    --post-delay) POST_DELAY="$2"; shift 2 ;;
    --sample-interval) SAMPLE_INTERVAL="$2"; shift 2 ;;
    --sample-duration) SAMPLE_DURATION="$2"; shift 2 ;;
    --num-tasks) NUM_TASKS="$2"; shift 2 ;;
    --load-seconds) LOAD_SECONDS="$2"; shift 2 ;;
    --load-iterations) LOAD_ITERATIONS="$2"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    *) echo "unknown flag: $1" >&2; usage_exit ;;
  esac
done
: "${CRD_GROUP:=ray.io}" "${POD_LABEL:=memtest-arm}" "${CN_PY:=memtest-py}" "${CN_GO:=memtest-go}"
: "${POD_PYTHON:=/opt/python/bin/python3}"
: "${SAMPLE_INTERVAL:=1}" "${SAMPLE_DURATION:=60}"
: "${NUM_TASKS:=10}" "${LOAD_SECONDS:=75}" "${LOAD_ITERATIONS:=50000}"
: "${STARTUP_WINDOW:=30}" "${STEADY_WINDOW:=300}" "${POST_DELAY:=30}"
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
PREFIX="${ARM}-${REPEAT}"

# Per-run provenance: what this collection actually ran with. The archive
# phase concatenates these files into the batch provenance.
{
  echo "impl=$IMPL arm=$ARM repeat=$REPEAT target=worker"
  echo "num_tasks=$NUM_TASKS load_seconds=$LOAD_SECONDS load_iterations=$LOAD_ITERATIONS"
  echo "startup_window=$STARTUP_WINDOW steady_window=$STEADY_WINDOW post_delay=$POST_DELAY"
  echo "sample_interval=$SAMPLE_INTERVAL sample_duration=$SAMPLE_DURATION"
  echo "crd_group=$CRD_GROUP pod_label=$POD_LABEL pod_python=$POD_PYTHON"
  echo "cluster_name_py=$CN_PY cluster_name_go=$CN_GO namespace=$NS"
} | write "$OUT/params-${PREFIX}.txt"

log "== impl=$IMPL (arm $ARM) repeat=$REPEAT: removing any previous bench cluster =="
# Both clusters are removed, not just this one. Exactly one benchmark cluster
# may be alive at a time: the other would otherwise hold its node memory
# requests, which changes the node the pods land on and can make the new
# worker pod unschedulable outright.
run $KC delete raycluster -n "$NS" "$CN_PY" "$CN_GO" --ignore-not-found --timeout=180s
if [ "$DRY_RUN" -eq 0 ]; then
  for _ in $(seq 1 60); do
    LEFT=$($KC get "rayclusters.$CRD_GROUP" -n "$NS" -o name 2>/dev/null | grep -cE "/(${CN_PY}|${CN_GO})$")
    [ "$LEFT" = "0" ] && break
    sleep 5
  done
  LEFT=$($KC get "rayclusters.$CRD_GROUP" -n "$NS" -o name 2>/dev/null | grep -cE "/(${CN_PY}|${CN_GO})$")
  [ "$LEFT" = "0" ] || die "previous bench cluster did not go away"
  run $KC wait --for=delete pod -l "$POD_LABEL" -n "$NS" --timeout=300s
fi

log "== creating cluster =="
run $KC apply -f "$CR" -n "$NS" || die "apply failed"

# Exec works as soon as the container is running, which is well before the pod
# is Ready; that is what lets the initialisation sample land near t+30s.
log "== waiting for the worker container to start =="
WPOD=""
CONTAINER_STARTED=""
if [ "$DRY_RUN" -eq 0 ]; then
  for _ in $(seq 1 450); do
    WPOD=$($KC get pod -l "ray.io/node-type=worker,$POD_LABEL=$ARM" -n "$NS" \
           -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    if [ -n "$WPOD" ]; then
      STATE=$($KC get pod "$WPOD" -n "$NS" \
              -o jsonpath='{.status.containerStatuses[?(@.name=="ray-worker")].state.running.startedAt}' 2>/dev/null)
      if [ -n "$STATE" ]; then
        CONTAINER_STARTED=1
        break
      fi
    fi
    sleep 2
  done
  [ -n "$WPOD" ] || die "worker pod never appeared"
  if [ -z "$CONTAINER_STARTED" ]; then
    $KC describe pod -n "$NS" "$WPOD" 2>&1 | sed -n '/Events:/,$p' | tail -10 >&2
    die "worker container did not start within 15 minutes"
  fi
  WNODE=$($KC get pod "$WPOD" -n "$NS" -o jsonpath='{.spec.nodeName}')
  HPOD=$($KC get pod -l "ray.io/node-type=head,$POD_LABEL=$ARM" -n "$NS" \
         -o jsonpath='{.items[0].metadata.name}')
  [ -n "$HPOD" ] || die "head pod never appeared"
  HNODE=$($KC get pod "$HPOD" -n "$NS" -o jsonpath='{.spec.nodeName}')
  log "worker pod=$WPOD node=$WNODE"
  log "head   pod=$HPOD node=$HNODE"
  [ "$WNODE" = "$HNODE" ] && die "head and worker share a node ($WNODE); anti-affinity did not hold"
else
  WPOD="<worker-pod>"; HPOD="<head-pod>"; WNODE="<worker-node>"; HNODE="<head-node>"
  log "worker pod=$WPOD node=$WNODE"
  log "head   pod=$HPOD node=$HNODE"
fi

E() { run $KC exec -n "$NS" "$WPOD" -c ray-worker -- "$@"; }

# A container restart resets PID 1's age, which would silently re-anchor the
# whole timeline and mix samples from two different container lifetimes.
restarts() {
  $KC get pod "$WPOD" -n "$NS" \
    -o jsonpath='{.status.containerStatuses[?(@.name=="ray-worker")].restartCount}' \
    | tr -d ' \r\n'
}
if [ "$DRY_RUN" -eq 0 ]; then
  RESTARTS0=$(restarts)
  [ -n "$RESTARTS0" ] || die "cannot read the worker container restart count"
  [ "$RESTARTS0" = "0" ] || die "worker container restarted $RESTARTS0 time(s) before sampling began"
fi
assert_no_restart() {
  [ "$DRY_RUN" -eq 1 ] && return 0
  local now
  now=$(restarts)
  [ "$now" = "${RESTARTS0:-0}" ] \
    || die "worker container restarted (${RESTARTS0:-0} -> $now); the sampling timeline is invalid"
}

log "== injecting scripts =="
run $KC exec -i -n "$NS" "$WPOD" -c ray-worker -- sh -c 'cat > /tmp/mem_sampler.py' < "$SCRIPTS/mem_sampler.py" || die "inject sampler"
run $KC exec -i -n "$NS" "$WPOD" -c ray-worker -- sh -c 'cat > /tmp/mem_precheck.py' < "$SCRIPTS/mem_precheck.py" || die "inject precheck"
run $KC exec -i -n "$NS" "$WPOD" -c ray-worker -- sh -c 'cat > /tmp/mem_proof.py' < "$SCRIPTS/mem_proof.py" || die "inject proof"
run $KC exec -i -n "$NS" "$HPOD" -c ray-head -- sh -c 'cat > /tmp/mem_load_gen.py' < "$SCRIPTS/mem_load_gen.py" || die "inject load gen"

# Age of the container's PID 1 in seconds: the single clock used for the whole
# run. echo prints a newline that must be stripped before arithmetic.
age() { E sh -c 'ps -o etimes= -p 1' | tr -d ' \r\n'; }

wait_until_age() {
  local target="$1" now tries=0
  while :; do
    assert_no_restart
    now=$(age)
    [ -n "$now" ] || die "cannot read PID 1 age"
    [ "$now" -ge "$target" ] && break
    tries=$((tries + 1))
    [ "$tries" -gt 450 ] && die "timed out waiting for container age ${target}s (stuck at ${now}s)"
    sleep 2
  done
  echo "$now"
}

sample() {  # sample <phase> <scenario> <outfile>
  local phase="$1" scenario="$2" file="$3" started ended
  assert_no_restart
  started=$(age)
  E "$POD_PYTHON" /tmp/mem_sampler.py \
     --out "/tmp/$file" --arm "$ARM" --repeat "$REPEAT" \
     --scenario "$scenario" --phase "$phase" \
     --pod "$WPOD" --node "$WNODE" --interval "$SAMPLE_INTERVAL" --duration "$SAMPLE_DURATION" \
    || die "sampler failed for $phase"
  ended=$(age)
  echo "phase=$phase scenario=$scenario started_at_container_age_s=$started ended_at_container_age_s=$ended" \
    | write "$OUT/${file%.csv}.timing.txt"
  run $KC cp -n "$NS" "$WPOD:/tmp/$file" "$OUT/$file" -c ray-worker 2>/dev/null \
    || run $KC exec -n "$NS" "$WPOD" -c ray-worker -- cat "/tmp/$file" | write "$OUT/$file"
  run $KC cp -n "$NS" "$WPOD:/tmp/${file%.csv}.cgroup.csv" "$OUT/${file%.csv}.cgroup.csv" -c ray-worker 2>/dev/null \
    || run $KC exec -n "$NS" "$WPOD" -c ray-worker -- cat "/tmp/${file%.csv}.cgroup.csv" | write "$OUT/${file%.csv}.cgroup.csv"
}

log "== waiting for raylet (up to 120s) =="
if [ "$DRY_RUN" -eq 0 ]; then
  for _ in $(seq 1 60); do
    if E sh -c 'ps -e -o comm=' 2>/dev/null | grep -qx raylet; then
      log "raylet present"
      break
    fi
    sleep 2
  done
else
  log "raylet present (dry-run)"
fi

log "== precheck =="
E sh -c "cd /tmp && $POD_PYTHON mem_precheck.py" 2>&1 | write "$OUT/precheck-${PREFIX}.txt"
PRECHECK=${PIPESTATUS[0]}
[ "$PRECHECK" -eq 0 ] || die "precheck failed (see precheck-${PREFIX}.txt)"

log "== proving the pod actually runs the expected implementation =="
# mem_proof.py walks /proc through the sampler's own classify(), so a shell
# pattern that matches its own command line cannot fake a pass here.
E "$POD_PYTHON" /tmp/mem_proof.py --arm "$ARM" \
  | write "$OUT/proof-${PREFIX}.txt"
[ "${PIPESTATUS[0]}" -eq 0 ] || die "arm $ARM is not running what it claims"

# Load generator arguments are forwarded only when they differ from the tool's
# own defaults, so the default run keeps the exact validated invocation.
LOAD_ARGS=()
[ "$NUM_TASKS" != "10" ] && LOAD_ARGS+=(--tasks "$NUM_TASKS")
[ "$LOAD_SECONDS" != "75" ] && LOAD_ARGS+=(--seconds "$LOAD_SECONDS")
[ "$LOAD_ITERATIONS" != "50000" ] && LOAD_ARGS+=(--iterations "$LOAD_ITERATIONS")

log "== phase startup_${STARTUP_WINDOW}s =="
[ "$DRY_RUN" -eq 0 ] && wait_until_age $((STARTUP_WINDOW - 5)) >/dev/null
sample "startup_${STARTUP_WINDOW}s" idle "${PREFIX}-idle-startup.csv"

log "== waiting for container age ${STEADY_WINDOW}s =="
[ "$DRY_RUN" -eq 0 ] && wait_until_age "$STEADY_WINDOW" >/dev/null
log "== phase steady =="
sample "steady_${STEADY_WINDOW}s" idle "${PREFIX}-idle-steady.csv"

log "== phase load (sampling while the load runs) =="
LOAD_SUMMARY="$OUT/${PREFIX}-load-summary.txt"
[ "$DRY_RUN" -eq 1 ] && LOAD_SUMMARY=/dev/null
run $KC exec -n "$NS" "$HPOD" -c ray-head -- "$POD_PYTHON" /tmp/mem_load_gen.py "${LOAD_ARGS[@]+"${LOAD_ARGS[@]}"}" \
  > "$LOAD_SUMMARY" 2>&1 &
LOAD_PID=$!
[ "$DRY_RUN" -eq 0 ] && sleep 5
sample load load "${PREFIX}-load.csv"
if [ "$DRY_RUN" -eq 0 ]; then
  wait $LOAD_PID
  cat "$OUT/${PREFIX}-load-summary.txt"
  DUR=$(grep -o 'duration_s=[0-9.]*' "$OUT/${PREFIX}-load-summary.txt" | cut -d= -f2)
  [ -n "$DUR" ] || die "load summary has no duration_s; the load did not run"
  awk -v d="$DUR" -v m="$SAMPLE_DURATION" 'BEGIN { exit !(d >= m) }' \
    || die "load ran for ${DUR}s, under the ${SAMPLE_DURATION}s the load phase needs"
fi

log "== phase post_load =="
[ "$DRY_RUN" -eq 0 ] && sleep "$POST_DELAY"
sample post_load load "${PREFIX}-post.csv"

log "== done: $PREFIX =="
ls -l "$OUT/${PREFIX}"* 2>/dev/null || log "nothing listed under $OUT (dry-run writes no evidence)"
