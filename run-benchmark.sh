#!/usr/bin/env bash
# ==============================================================================
# Script: run-benchmark.sh
# Purpose: Sequentially run Write -> Read -> Mixed CassandraDB benchmarks via
#          the Go orchestration service and print results + per-node CPU/RAM.
#
# Usage:
#   ./run-benchmark.sh [ORCHESTRATOR_URL]
#   ./run-benchmark.sh http://172.31.33.37:8080
#
# Optional env overrides:
#   WRITE_OPS=200000 DURATION=60s THREADS=64 CONSISTENCY_LEVEL=QUORUM \
#   REPLICATION_FACTOR=3 KEYSPACE=bench_ks COOLDOWN_SEC=10 SKIP_WRITE=0 \
#   ./run-benchmark.sh http://172.31.33.37:8080
# ==============================================================================

set -euo pipefail

ORCH_URL="${1:-${ORCH_URL:-http://localhost:8080}}"
ORCH_URL="${ORCH_URL%/}"

WRITE_OPS="${WRITE_OPS:-200000}"
DURATION="${DURATION:-60s}"
THREADS="${THREADS:-64}"
CONSISTENCY_LEVEL="${CONSISTENCY_LEVEL:-QUORUM}"
REPLICATION_FACTOR="${REPLICATION_FACTOR:-3}"
KEYSPACE="${KEYSPACE:-bench_ks}"
MIXED_RATIO="${MIXED_RATIO:-ratio(write=1,read=3)}"
METRICS_POLL_MS="${METRICS_POLL_MS:-1000}"
COOLDOWN_SEC="${COOLDOWN_SEC:-10}"
SKIP_WRITE="${SKIP_WRITE:-0}"

for cmd in curl jq; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "[ERROR] Required command '$cmd' is not installed. Install with: sudo apt-get install -y $cmd" >&2
    exit 1
  fi
done

echo "=============================================="
echo " CassandraDB Benchmark Suite"
echo " Orchestrator : $ORCH_URL"
echo " Config       : threads=$THREADS cl=$CONSISTENCY_LEVEL rf=$REPLICATION_FACTOR ks=$KEYSPACE"
echo "=============================================="

# 1. Pre-flight health check
echo "[Pre-flight] Checking orchestrator health..."
HEALTH=$(curl -sf "$ORCH_URL/api/v1/health?target=cassandra") || {
  echo "[ERROR] Cannot reach $ORCH_URL/api/v1/health?target=cassandra" >&2
  exit 1
}
STATUS=$(echo "$HEALTH" | jq -r '.status')
ACTIVE=$(echo "$HEALTH" | jq -r '.active_benchmarks')
if [[ "$STATUS" != "ok" ]]; then
  echo "[ERROR] Orchestrator is not healthy:" >&2
  echo "$HEALTH" | jq >&2
  exit 1
fi
if [[ "$ACTIVE" != "0" ]]; then
  echo "[ERROR] Another benchmark is currently running (active_benchmarks=$ACTIVE). Wait for it to finish first." >&2
  exit 1
fi

# 2. Pre-flight node_exporter metrics check
echo "[Pre-flight] Checking Cassandra node CPU/RAM metrics..."
NODE_CHECK=$(curl -sf "$ORCH_URL/api/v1/nodes/metrics")
SCRAPE_ERRORS=$(echo "$NODE_CHECK" | jq '[.nodes[] | select(.scrape_error != null)] | length')
if [[ "$SCRAPE_ERRORS" != "0" ]]; then
  echo "[WARNING] $SCRAPE_ERRORS Cassandra node(s) failed node_exporter scrape:" >&2
  echo "$NODE_CHECK" | jq '.nodes[] | select(.scrape_error != null) | {node_host, scrape_error}' >&2
  echo "[WARNING] Continuing anyway, but CPU/RAM for unreachable nodes will be missing." >&2
else
  echo "[Pre-flight] All Cassandra nodes reporting CPU & RAM cleanly."
fi

run_phase() {
  local label="$1"
  local payload="$2"
  local resp id status

  echo ""
  echo "=============================================="
  echo " Phase: $label"
  echo "=============================================="

  resp=$(curl -sS -w "\n%{http_code}" -X POST "$ORCH_URL/api/v1/benchmarks" \
    -H "Content-Type: application/json" \
    -d "$payload")

  local http_code body
  http_code=$(echo "$resp" | tail -n1)
  body=$(echo "$resp" | sed '$d')

  if [[ "$http_code" -lt 200 || "$http_code" -ge 300 ]]; then
    echo "[ERROR] Failed to start phase '$label' (HTTP $http_code): $body" >&2
    exit 1
  fi

  id=$(echo "$body" | jq -r '.id')
  echo " Run ID: $id"

  while true; do
    status=$(curl -sf "$ORCH_URL/api/v1/benchmarks/$id" | jq -r '.run.status')
    echo "  [$(date +%H:%M:%S)] status = $status"
    if [[ "$status" == "completed" || "$status" == "failed" || "$status" == "cancelled" ]]; then
      break
    fi
    sleep 5
  done

  local detail
  detail=$(curl -sf "$ORCH_URL/api/v1/benchmarks/$id")

  echo ""
  echo " Results ($label):"
  echo "$detail" | jq '{
    run: {
      id: .run.id,
      name: .run.name,
      status: .run.status,
      duration_s: .run.duration_seconds,
      error: .run.error_message
    },
    stress: {
      op_rate: .stress_result.op_rate,
      latency_mean_ms: .stress_result.latency_mean_ms,
      latency_p95_ms: .stress_result.latency_p95_ms,
      latency_p99_ms: .stress_result.latency_p99_ms,
      latency_p999_ms: .stress_result.latency_p999_ms,
      latency_max_ms: .stress_result.latency_max_ms,
      total_ops: .stress_result.total_operations,
      total_errors: .stress_result.total_errors
    },
    nodes: [.node_summaries[] | {
      node: .node_host,
      avg_cpu_pct: .avg_cpu_percent,
      max_cpu_pct: .max_cpu_percent,
      avg_ram_pct: .avg_ram_percent,
      max_ram_pct: .max_ram_percent,
      max_ram_used_gb: (((.max_ram_used_bytes // 0) / 1073741824) * 100 | round / 100)
    }]
  }'

  if [[ "$status" != "completed" ]]; then
    echo "" >&2
    echo " Last 20 lines of cassandra-stress output:" >&2
    echo "$detail" | jq -r '.stress_result.raw_output // "(no output)"' | tail -n 20 >&2
    echo "[ERROR] Phase '$label' ended with status '$status'. Stopping suite." >&2
    exit 1
  fi
}

# Phase 1: Write (explicitly populate keys 1..WRITE_OPS so Read/Mixed hit existing keys)
if [[ "$SKIP_WRITE" != "1" ]]; then
  WRITE_PAYLOAD=$(jq -nc \
    --arg name "write-${WRITE_OPS}-${CONSISTENCY_LEVEL}" \
    --arg desc "Write phase: ${WRITE_OPS} ops, ${THREADS} threads, ${CONSISTENCY_LEVEL}, RF=${REPLICATION_FACTOR}" \
    --argjson ops "$WRITE_OPS" \
    --argjson threads "$THREADS" \
    --arg cl "$CONSISTENCY_LEVEL" \
    --argjson rf "$REPLICATION_FACTOR" \
    --arg ks "$KEYSPACE" \
    --argjson poll "$METRICS_POLL_MS" \
    --arg pop "seq=1..${WRITE_OPS}" \
    '{name:$name, description:$desc, operation:"write", operations:$ops, threads:$threads, consistency_level:$cl, replication_factor:$rf, keyspace:$ks, metrics_poll_interval_ms:$poll, extra_args:["-pop", $pop]}')

  run_phase "1/3 Write (${WRITE_OPS} ops)" "$WRITE_PAYLOAD"

  echo "Cooling down ${COOLDOWN_SEC}s before Read phase..."
  sleep "$COOLDOWN_SEC"
else
  echo "[Info] SKIP_WRITE=1 set — skipping Write phase (assuming keys 1..${WRITE_OPS} exist in ${KEYSPACE})."
fi

# Phase 2: Read (constrain population to keys 1..WRITE_OPS written in Phase 1)
READ_PAYLOAD=$(jq -nc \
  --arg name "read-${DURATION}-${CONSISTENCY_LEVEL}" \
  --arg desc "Read phase: ${DURATION}, ${THREADS} threads, ${CONSISTENCY_LEVEL}" \
  --arg dur "$DURATION" \
  --argjson threads "$THREADS" \
  --arg cl "$CONSISTENCY_LEVEL" \
  --argjson rf "$REPLICATION_FACTOR" \
  --arg ks "$KEYSPACE" \
  --argjson poll "$METRICS_POLL_MS" \
  --arg pop "dist=uniform(1..${WRITE_OPS})" \
  '{name:$name, description:$desc, operation:"read", duration:$dur, threads:$threads, consistency_level:$cl, replication_factor:$rf, keyspace:$ks, metrics_poll_interval_ms:$poll, extra_args:["-pop", $pop]}')

run_phase "2/3 Read (${DURATION})" "$READ_PAYLOAD"

echo "Cooling down ${COOLDOWN_SEC}s before Mixed phase..."
sleep "$COOLDOWN_SEC"

# Phase 3: Mixed (constrain population to keys 1..WRITE_OPS)
MIXED_PAYLOAD=$(jq -nc \
  --arg name "mixed-${DURATION}-${CONSISTENCY_LEVEL}" \
  --arg desc "Mixed phase: ${MIXED_RATIO}, ${DURATION}, ${THREADS} threads, ${CONSISTENCY_LEVEL}" \
  --arg ratio "$MIXED_RATIO" \
  --arg dur "$DURATION" \
  --argjson threads "$THREADS" \
  --arg cl "$CONSISTENCY_LEVEL" \
  --argjson rf "$REPLICATION_FACTOR" \
  --arg ks "$KEYSPACE" \
  --argjson poll "$METRICS_POLL_MS" \
  --arg pop "dist=uniform(1..${WRITE_OPS})" \
  '{name:$name, description:$desc, operation:"mixed", mixed_ratio:$ratio, duration:$dur, threads:$threads, consistency_level:$cl, replication_factor:$rf, keyspace:$ks, metrics_poll_interval_ms:$poll, extra_args:["-pop", $pop]}')

run_phase "3/3 Mixed (${DURATION}, ${MIXED_RATIO})" "$MIXED_PAYLOAD"

echo ""
echo "=============================================="
echo " All 3 benchmark phases completed & saved to PostgreSQL!"
echo "=============================================="
