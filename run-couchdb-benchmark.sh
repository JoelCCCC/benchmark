#!/usr/bin/env bash
# ==============================================================================
# Script: run-couchdb-benchmark.sh
# Purpose: Sequentially run Write -> Read -> Mixed CouchDB benchmarks (via k6)
#          through the Go orchestration service and print results + per-node CPU/RAM.
#
# Usage:
#   ./run-couchdb-benchmark.sh [ORCHESTRATOR_URL]
#   ./run-couchdb-benchmark.sh http://172.31.33.37:8080
#
# Optional env overrides:
#   WRITE_OPS=50000 DURATION=60s THREADS=32 REPLICATION_FACTOR=3 \
#   DATABASE=bench_db DOC_SIZE_BYTES=512 MIXED_RATIO="ratio(write=1,read=3)" \
#   COOLDOWN_SEC=10 SKIP_WRITE=0 \
#   ./run-couchdb-benchmark.sh http://172.31.33.37:8080
# ==============================================================================

set -euo pipefail

ORCH_URL="${1:-${ORCH_URL:-http://localhost:8080}}"
ORCH_URL="${ORCH_URL%/}"

WRITE_OPS="${WRITE_OPS:-50000}"
DURATION="${DURATION:-60s}"
THREADS="${THREADS:-32}"
REPLICATION_FACTOR="${REPLICATION_FACTOR:-3}"
DATABASE="${DATABASE:-bench_db}"
DOC_SIZE_BYTES="${DOC_SIZE_BYTES:-512}"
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
echo " CouchDB Benchmark Suite (Grafana k6)"
echo " Orchestrator : $ORCH_URL"
echo " Config       : vus=$THREADS rf=$REPLICATION_FACTOR db=$DATABASE doc_size=${DOC_SIZE_BYTES}B"
echo "=============================================="

# 1. Pre-flight health check (scoped to postgres + couchdb_stress_runner)
echo "[Pre-flight] Checking orchestrator & CouchDB k6 runner health..."
HEALTH=$(curl -sf "$ORCH_URL/api/v1/health?target=couchdb") || {
  echo "[ERROR] Orchestrator or couchdb-stress-runner is not healthy at $ORCH_URL/api/v1/health?target=couchdb" >&2
  curl -s "$ORCH_URL/api/v1/health?target=couchdb" | jq >&2 || true
  exit 1
}
STATUS=$(echo "$HEALTH" | jq -r '.status')
ACTIVE=$(echo "$HEALTH" | jq -r '.active_benchmarks')
if [[ "$STATUS" != "ok" ]]; then
  echo "[ERROR] Orchestrator/CouchDB runner is not healthy:" >&2
  echo "$HEALTH" | jq >&2
  exit 1
fi
if [[ "$ACTIVE" != "0" ]]; then
  echo "[ERROR] Another benchmark is currently running (active_benchmarks=$ACTIVE). Wait for it to finish first." >&2
  exit 1
fi

# 2. Pre-flight node_exporter metrics check for CouchDB nodes
echo "[Pre-flight] Checking CouchDB node CPU/RAM metrics..."
NODE_CHECK=$(curl -sf "$ORCH_URL/api/v1/nodes/metrics?target=couchdb") || {
  echo "[ERROR] Could not query CouchDB node metrics. Did you set DEFAULT_COUCHDB_NODES in go_lang_orchestration/.env?" >&2
  exit 1
}
SCRAPE_ERRORS=$(echo "$NODE_CHECK" | jq '[.nodes[] | select(.scrape_error != null)] | length')
if [[ "$SCRAPE_ERRORS" != "0" ]]; then
  echo "[WARNING] $SCRAPE_ERRORS CouchDB node(s) failed node_exporter scrape:" >&2
  echo "$NODE_CHECK" | jq '.nodes[] | select(.scrape_error != null) | {node_host, scrape_error}' >&2
  echo "[WARNING] Continuing anyway, but CPU/RAM for unreachable nodes will be missing." >&2
else
  echo "[Pre-flight] All CouchDB nodes reporting CPU & RAM cleanly."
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
      target_db: .run.target_db,
      name: .run.name,
      status: .run.status,
      duration_s: .run.duration_seconds,
      error: .run.error_message
    },
    stress: {
      op_rate: .stress_result.op_rate,
      latency_mean_ms: .stress_result.latency_mean_ms,
      latency_median_ms: .stress_result.latency_median_ms,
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
    echo " Last 25 lines of k6 output:" >&2
    echo "$detail" | jq -r '.stress_result.raw_output // "(no output)"' | tail -n 25 >&2
    echo "[ERROR] Phase '$label' ended with status '$status'. Stopping suite." >&2
    exit 1
  fi
}

# Phase 1: Write (recreates DATABASE with n=REPLICATION_FACTOR and writes doc_1..doc_WRITE_OPS)
if [[ "$SKIP_WRITE" != "1" ]]; then
  WRITE_PAYLOAD=$(jq -nc \
    --arg name "couchdb-write-${WRITE_OPS}-rf${REPLICATION_FACTOR}" \
    --arg desc "CouchDB Write phase: ${WRITE_OPS} docs, ${THREADS} VUs, n=${REPLICATION_FACTOR}, ${DOC_SIZE_BYTES}B" \
    --argjson ops "$WRITE_OPS" \
    --argjson threads "$THREADS" \
    --argjson rf "$REPLICATION_FACTOR" \
    --arg db "$DATABASE" \
    --argjson doc_size "$DOC_SIZE_BYTES" \
    --argjson poll "$METRICS_POLL_MS" \
    '{name:$name, description:$desc, target_db:"couchdb", operation:"write", operations:$ops, threads:$threads, replication_factor:$rf, database:$db, doc_size_bytes:$doc_size, recreate_db:true, metrics_poll_interval_ms:$poll}')

  run_phase "1/3 CouchDB Write (${WRITE_OPS} docs)" "$WRITE_PAYLOAD"

  echo "Cooling down ${COOLDOWN_SEC}s before Read phase..."
  sleep "$COOLDOWN_SEC"
else
  echo "[Info] SKIP_WRITE=1 set — skipping Write phase (assuming doc_1..doc_${WRITE_OPS} exist in ${DATABASE})."
fi

# Phase 2: Read (uniform random reads across doc_1..doc_WRITE_OPS)
READ_PAYLOAD=$(jq -nc \
  --arg name "couchdb-read-${DURATION}-rf${REPLICATION_FACTOR}" \
  --arg desc "CouchDB Read phase: ${DURATION}, ${THREADS} VUs, key population 1..${WRITE_OPS}" \
  --arg dur "$DURATION" \
  --argjson threads "$THREADS" \
  --argjson rf "$REPLICATION_FACTOR" \
  --arg db "$DATABASE" \
  --argjson pop "$WRITE_OPS" \
  --argjson poll "$METRICS_POLL_MS" \
  '{name:$name, description:$desc, target_db:"couchdb", operation:"read", duration:$dur, threads:$threads, replication_factor:$rf, database:$db, key_population:$pop, metrics_poll_interval_ms:$poll}')

run_phase "2/3 CouchDB Read (${DURATION})" "$READ_PAYLOAD"

echo "Cooling down ${COOLDOWN_SEC}s before Mixed phase..."
sleep "$COOLDOWN_SEC"

# Phase 3: Mixed (uniform random reads of doc_1..doc_WRITE_OPS + unique inserts)
MIXED_PAYLOAD=$(jq -nc \
  --arg name "couchdb-mixed-${DURATION}-rf${REPLICATION_FACTOR}" \
  --arg desc "CouchDB Mixed phase: ${MIXED_RATIO}, ${DURATION}, ${THREADS} VUs" \
  --arg ratio "$MIXED_RATIO" \
  --arg dur "$DURATION" \
  --argjson threads "$THREADS" \
  --argjson rf "$REPLICATION_FACTOR" \
  --arg db "$DATABASE" \
  --argjson doc_size "$DOC_SIZE_BYTES" \
  --argjson pop "$WRITE_OPS" \
  --argjson poll "$METRICS_POLL_MS" \
  '{name:$name, description:$desc, target_db:"couchdb", operation:"mixed", mixed_ratio:$ratio, duration:$dur, threads:$threads, replication_factor:$rf, database:$db, doc_size_bytes:$doc_size, key_population:$pop, metrics_poll_interval_ms:$poll}')

run_phase "3/3 CouchDB Mixed (${DURATION}, ${MIXED_RATIO})" "$MIXED_PAYLOAD"

echo ""
echo "=============================================="
echo " All 3 CouchDB benchmark phases completed & saved to PostgreSQL!"
echo "=============================================="
