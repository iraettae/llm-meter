#!/usr/bin/env bash
# The load matrix: four scenarios, each with the breaker on and off. Raw output lands in
# loadtest/results/, one file per run, and those files are committed: a README that quotes
# numbers nobody can find the source of is a README quoting rumours.
#
# Scenarios (the same four the runbook and the chaos script cover):
#   normal          healthy provider, non-stream (k6) + streams (sse_load)
#   slow-provider   every provider response takes +2s; the latency-tail story
#   upstream-429    the provider rate-limits everything; the error-mix story
#   stream-cut      clients hang up mid-stream (sse_load --cut-after); the money story
#
# Breaker on vs off matters for the failure scenarios: with the breaker on, most requests are
# refused locally (fast 503s, provider spared); with it off, every request rides the provider
# timeout. The comparison is the honest way to show the trade-off: fast-fail lowers latency
# AND availability at once.
#
# Everything here is measured against the fake provider in this repository, not production.

set -euo pipefail
cd "$(dirname "$0")/.."

RESULTS=loadtest/results
GATEWAY=http://localhost:8000
DURATION="${DURATION:-30s}"
SSE_DURATION="${SSE_DURATION:-20}"
RATE="${RATE:-40}"

say() { printf '\n=== %s ===\n' "$*"; }

wait_healthy() {
  for _ in $(seq 1 60); do
    if curl -sf "$GATEWAY/healthz" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "gateway did not come back healthy" >&2
  exit 1
}

set_breaker() { # on|off
  local enabled=true
  [ "$1" = "off" ] && enabled=false
  say "restarting api with breaker=$1"
  LLM_METER_BREAKER_ENABLED=$enabled docker compose up -d api >/dev/null 2>&1
  wait_healthy
}

chaos() { uv run python scripts/chaos.py "$1" >/dev/null; }

fresh_tenant() {
  docker compose exec -T api python -m llm_meter.cli create-tenant \
    --name "load-$(date +%s)-$1" --budget-usd 200 --rps 1000 --tokens-per-minute 100000000 \
    | grep -oE 'lm_[A-Za-z0-9_]+'
}

run_scenario() { # name breaker_state
  local name=$1 breaker=$2
  local key
  key=$(fresh_tenant "$name-$breaker")

  case "$name" in
    normal)       chaos reset ;;
    slow-provider) chaos slow-provider ;;
    upstream-429) chaos upstream-429 ;;
    stream-cut)   chaos reset ;;
  esac

  say "scenario=$name breaker=$breaker (non-stream, k6)"
  k6 run --quiet \
    -e GATEWAY=$GATEWAY -e API_KEY="$key" -e DURATION="$DURATION" -e RATE="$RATE" \
    loadtest/k6-nonstream.js 2>&1 | tee "$RESULTS/$name-breaker-$breaker-k6.txt"

  say "scenario=$name breaker=$breaker (SSE, sse_load)"
  local cut=0
  [ "$name" = "stream-cut" ] && cut=2
  uv run python scripts/sse_load.py \
    --gateway $GATEWAY --api-key "$key" --duration "$SSE_DURATION" \
    --concurrency 8 --cut-after "$cut" 2>&1 | tee "$RESULTS/$name-breaker-$breaker-sse.txt"

  chaos reset
}

mkdir -p "$RESULTS"

for breaker in on off; do
  set_breaker $breaker
  for scenario in normal slow-provider upstream-429 stream-cut; do
    run_scenario $scenario $breaker
  done
done

set_breaker on
say "all scenarios done; letting the worker settle, then the money report"
sleep 5
uv run python scripts/reconcile_report.py | tee "$RESULTS/reconcile-report.txt"
say "raw output in $RESULTS/"
