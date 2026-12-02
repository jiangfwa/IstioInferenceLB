#!/usr/bin/env bash
# T14 demo: queue-depth HPA on asr-worker.
#
# Drives synthetic load through the gateway and prints, every 5s, the value the
# HPA is reading (external metric asr_queue_depth) and the asr-worker replica
# count, so the scale-up / scale-down is visible in one transcript.
#
# Why the slow fixture is scaled away for the demo:
#   asr-worker-slow (SPEEDUP=1) sits in the same InferencePool and receives ~25%
#   of the traffic. With 20-30s of synthetic audio each of its requests takes
#   20-30s, so it would soak up the whole client concurrency and its queue (not
#   the fast fleet's) would be the only thing that grows. The ScaledObject
#   deliberately ignores tier="slow" anyway; this just keeps the load profile
#   clean. The deployment is restored by the trap below.
#
# usage: scripts/demo-hpa.sh [duration-seconds] [rps] [concurrency]
#   prerequisites: manifests/90-prometheus.yaml + manifests/91-scaledobject.yaml
#   applied, and `kubectl -n asrlab port-forward svc/asr-gateway-istio 18080:80`
#   running in another shell.
set -euo pipefail

DURATION="${1:-90}"
RPS="${2:-60}"
CONCURRENCY="${3:-60}"
ADDR="${ADDR:-localhost:18080}"
MIN_MS="${MIN_MS:-20000}"
MAX_MS="${MAX_MS:-30000}"
CLIENT="${CLIENT:-/tmp/uclient-darwin}"
NS=asrlab
DEPLOY=asr-worker
HPA=keda-hpa-asr-worker-queue

say() { printf '\033[1;36m==>\033[0m %s\n' "$*"; }

# KEDA configures the external metric with an averageValue target, so the current
# value lives in .external.current.averageValue; fall back to .value for a
# value-style target.
hpa_value() {
  local v
  v=$(kubectl -n "$NS" get hpa "$HPA" \
    -o jsonpath='{.status.currentMetrics[0].external.current.averageValue}' 2>/dev/null || true)
  [[ -z "$v" ]] && v=$(kubectl -n "$NS" get hpa "$HPA" \
    -o jsonpath='{.status.currentMetrics[0].external.current.value}' 2>/dev/null || true)
  echo "${v:-?}"
}

# What `kubectl get hpa` shows in TARGETS + REPLICAS.
hpa_line() {
  kubectl -n "$NS" get hpa "$HPA" --no-headers 2>/dev/null | awk '{printf "%s replicas=%s", $3, $(NF-1)}'
}

replicas() {
  local d
  d=$(kubectl -n "$NS" get deploy "$DEPLOY" -o jsonpath='{.status.replicas}/{.status.readyReplicas}')
  echo "$d"
}

cleanup() {
  say "restoring asr-worker-slow to 1 replica"
  kubectl -n "$NS" scale deploy asr-worker-slow --replicas=1 >/dev/null 2>&1 || true
  say "restoring asr-worker to its floor (3)"
  kubectl -n "$NS" scale deploy "$DEPLOY" --replicas=3 >/dev/null 2>&1 || true
}
trap cleanup EXIT

[[ -x "$CLIENT" ]] || { echo "load client not found: $CLIENT" >&2; exit 1; }
kubectl -n "$NS" get hpa "$HPA" >/dev/null || { echo "HPA $HPA not found (apply 91-scaledobject.yaml)" >&2; exit 1; }

say "before: value=$(hpa_value) pods=$(replicas) hpa=$(hpa_line)"

say "scaling asr-worker-slow to 0 (fixture, see header) and waiting for the pool to settle"
kubectl -n "$NS" scale deploy asr-worker-slow --replicas=0 >/dev/null
kubectl -n "$NS" rollout status deploy/asr-worker-slow --timeout=60s >/dev/null || true
sleep 5

say "load: rps=$RPS concurrency=$CONCURRENCY audio=${MIN_MS}-${MAX_MS}ms duration=${DURATION}s addr=$ADDR"
"$CLIENT" -addr "$ADDR" -rps "$RPS" -concurrency "$CONCURRENCY" \
  -duration "${DURATION}s" -min-ms "$MIN_MS" -max-ms "$MAX_MS" >/tmp/hpa-demo-client.log 2>&1 &
LOAD_PID=$!

START=$(date +%s)
PEAK=0
while kill -0 "$LOAD_PID" 2>/dev/null; do
  sleep 5
  v=$(hpa_value); r=$(replicas); ready=${r##*/}; line=$(hpa_line)
  [[ -n "$ready" && "$ready" -gt "$PEAK" ]] 2>/dev/null && PEAK=$ready
  printf 't=%3ds  metric=%-6s %-22s pods=%s\n' "$(( $(date +%s) - START ))" "$v" "$line" "$r"
done
wait "$LOAD_PID" || true

say "load finished; sampling the scale-down (cooldownPeriod=60s, stabilization=30s)"
for _ in $(seq 1 24); do
  sleep 5
  printf 't=%3ds  metric=%-6s %-22s pods=%s\n' "$(( $(date +%s) - START ))" "$(hpa_value)" "$(hpa_line)" "$(replicas)"
  [[ "$(replicas)" == "3/3" ]] && break
done

say "peak ready replicas: $PEAK"
grep -E 'latency|errors|SUCCESS|error' /tmp/hpa-demo-client.log | head -4 || true
say "client log: /tmp/hpa-demo-client.log"
