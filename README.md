# NoSQL Benchmark Orchestration Platform (CassandraDB & CouchDB)

A distributed benchmarking architecture split by EC2 instance to load-test a **3-node Apache Cassandra ring** (using `cassandra-stress`) and a **3-node Apache CouchDB cluster** (using **Grafana k6**), capture real-time CPU & RAM consumption from every database node via Prometheus `node_exporter`, monitor them continuously with Prometheus, and persist all benchmark results into PostgreSQL with a built-in comparison dashboard.

## System Architecture

```text
                           ┌──────────────────────────────────────────────┐
  REST API / Web UI ─────► │  EC2 #1: go_lang_orchestration (:8080)       │
  (http://<EC2_1>:8080)    │  • Controls Cassandra & CouchDB lifecycles   │
                           │  • Triggers cassandra-stress (:8081) &       │
                           │    couchdb-stress / k6 (:8082) via HTTP      │
                           │  • Scrapes CPU/RAM every 1s (parallel)       │
                           │  • Persists results atomically to Postgres   │
                           └───────┬────────────────┬──────────────┬──────┘
                                   │                │              │
         HTTP :8081 / :8082        │     SQL :5432  │              │ HTTP :9100 (/metrics)
         (X-API-Key)               │     (pgxpool)  │              │ (Prometheus node_exporter)
                                   ▼                ▼              ▼
    ┌──────────────────────────────────┐   ┌─────────────┐   ┌───────────────────────────────┐
    │ Load Generators                  │   │   EC2 #2:   │   │ Existing 3-Node Clusters      │
    │ • cassandra_stress (:8081, EC2#3)│   │  postgresdb │   │ CassandraDB (:9042, :9100)    │
    │   Go HTTP Runner + cassandra-    │   │  • PG 16    │   │   • Node 1, Node 2, Node 3    │
    │   stress CLI                     │   │  • Auto-    │   │ CouchDB     (:5984, :9100)    │
    │ • couchdb_stress   (:8082)       │   │    migrated │   │   • Node 1, Node 2, Node 3    │
    │   Go HTTP Runner + Grafana k6    │   │    schema   │   └────────▲─────────────▲────────┘
    │   (runs on EC2 #1 or EC2 #3)     │   └─────────────┘            │             │
    └──────────────┬───────────────────┘                              │             │ HTTP :9090 -> :9100
                   └──────── CQL :9042 / HTTP :5984 (load) ───────────┘             │
                                                             ┌──────────────────────┴───────┐
                                      Prometheus UI (:9090)► │  EC2 #4: prometheus          │
                                                             │  • Continuous TSDB (5s)      │
                                                             │  • PromQL & Web UI           │
                                                             └──────────────────────────────┘
```

## Project Structure

```text
.
├── go_lang_orchestration/        # EC2 #1: Go Orchestration Service (:8080) + optional local k6 runner (:8082)
│   ├── docker-compose.yml        # Runs go-orchestrator + companion couchdb-stress-runner
│   ├── Dockerfile
│   ├── .env.example
│   ├── cmd/orchestrator/main.go
│   └── internal/
│       ├── api/                  # REST API + built-in Cassandra vs CouchDB Web Dashboard
│       ├── config/               # Env configuration (Cassandra + CouchDB)
│       ├── metrics/              # Parallel Prometheus node_exporter CPU/RAM collector
│       ├── models/               # Shared domain models (target_db: cassandra | couchdb)
│       ├── orchestrator/         # End-to-end benchmark lifecycle controller
│       ├── storage/              # PostgreSQL repository + auto schema migration on boot
│       └── stressclient/         # Shared HTTP client for cassandra_stress & couchdb_stress
├── postgresdb/                   # EC2 #2: PostgreSQL Persistent Storage (:5432)
│   ├── docker-compose.yml
│   ├── .env.example
│   └── init/001_schema.sql
├── cassandra_stress/             # EC2 #3: Cassandra Load Generator (:8081)
│   ├── docker-compose.yml
│   ├── Dockerfile                # Multi-stage: Go HTTP runner + cassandra:4.1 tools
│   ├── profiles/default.yaml
│   └── ...
├── couchdb_stress/               # CouchDB Load Generator (:8082) — runs on EC2 #1 or EC2 #3
│   ├── docker-compose.yml        # Standalone deployment if running on EC2 #3 / separate EC2
│   ├── Dockerfile                # Multi-stage: Go HTTP runner + Grafana k6 binary
│   ├── scripts/benchmark.js      # k6 CouchDB REST workload (write, read, mixed, bulk_write)
│   ├── cmd/runner/main.go
│   └── internal/
│       ├── parser/               # Parses k6 --summary-export JSON (mean/med/p95/p99/p99.9/max)
│       └── runner/               # Job manager, CouchDB DB auto-prep, & k6 executor
├── prometheus/                   # EC2 #4: Dedicated Prometheus Server (:9090)
│   ├── docker-compose.yml
│   ├── prometheus.yml            # Scrapes Cassandra (:9100) & CouchDB (:9100) nodes
│   └── .env.example
├── run-benchmark.sh              # Sequential Write -> Read -> Mixed suite for CassandraDB
├── run-couchdb-benchmark.sh      # Sequential Write -> Read -> Mixed suite for CouchDB
└── README.md
```

---

## AWS EC2 Security Group Matrix

| Target EC2 Instance | Inbound Port | Source Security Group / IP | Purpose |
| :--- | :--- | :--- | :--- |
| **EC2 #1 (`go_lang_orchestration`)** | `8080/tcp` | Your IP / VPN / Bastion | Benchmark REST API & Web Dashboard |
| **EC2 #2 (`postgresdb`)** | `5432/tcp` | EC2 #1 Security Group | Persist runs & metrics |
| **EC2 #3 (`cassandra_stress`)** | `8081/tcp` | EC2 #1 Security Group | Trigger & poll `cassandra-stress` |
| **EC2 #3 or Dedicated (`couchdb_stress`)** | `8082/tcp` | EC2 #1 Security Group | Trigger & poll k6 runner (only needed if running `couchdb_stress` remotely instead of on EC2 #1) |
| **EC2 #4 (`prometheus`)** | `9090/tcp` | Your IP / VPN / Bastion | Prometheus Web UI & PromQL |
| **CassandraDB Ring (3 EC2 Nodes)** | `9042/tcp` | EC2 #3 Security Group | CQL stress traffic |
| **CassandraDB Ring (3 EC2 Nodes)** | `9100/tcp` | EC2 #1 & EC2 #4 Security Groups | Scrape `node_exporter` CPU & RAM |
| **CouchDB Cluster (3 EC2 Nodes)** | `5984/tcp` | EC2 #1 (or EC2 #3 if remote k6) Security Group | CouchDB HTTP/REST load traffic |
| **CouchDB Cluster (3 EC2 Nodes)** | `9100/tcp` | EC2 #1 & EC2 #4 Security Groups | Scrape `node_exporter` CPU & RAM |

---

## Prerequisite: Enable CPU/RAM Metrics on All 3 CassandraDB & 3 CouchDB EC2 Nodes

On **each of your 3 CassandraDB nodes** and **each of your 3 CouchDB nodes**, run Prometheus `node_exporter` (lightweight, read-only, ~15 MB RAM):

```bash
docker run -d \
  --name node-exporter \
  --restart unless-stopped \
  --net="host" \
  --pid="host" \
  -v "/:/host:ro,rslave" \
  prom/node-exporter:latest \
  --path.rootfs=/host
```

Verify from EC2 #1:
```bash
curl -s http://<COUCHDB_NODE_1_PRIVATE_IP>:9100/metrics | grep -E "node_memory_MemTotal_bytes|node_cpu_seconds_total" | head -n 5
```

---

## Quick Start: Upgrading EC2 #1 (`go_lang_orchestration`) to Add CouchDB

On your existing **EC2 #1 (`go_lang_orchestration`)** instance:

1. Pull the latest changes:
   ```bash
   git pull origin main
   ```

2. Add your 3 CouchDB node private IPs and CouchDB credentials to `go_lang_orchestration/.env`:
   ```bash
   # Add these lines to go_lang_orchestration/.env:
   COUCHDB_STRESS_RUNNER_URL=http://couchdb-stress-runner:8082
   DEFAULT_COUCHDB_NODES=<COUCHDB_IP_1>,<COUCHDB_IP_2>,<COUCHDB_IP_3>
   COUCHDB_PORT=5984
   COUCHDB_USERNAME=admin
   COUCHDB_PASSWORD=<YOUR_COUCHDB_PASSWORD>
   ```
   *(If you prefer to run `couchdb_stress/` on EC2 #3 instead of EC2 #1, deploy `couchdb_stress/` there on `:8082` and set `COUCHDB_STRESS_RUNNER_URL=http://<EC2_3_PRIVATE_IP>:8082`.)*

3. Rebuild and restart on EC2 #1 (PostgreSQL automatically runs an idempotent in-place migration to add `target_db`, preserving all existing Cassandra runs):
   ```bash
   cd go_lang_orchestration
   docker compose up -d --build
   ```

4. Verify health and live CPU/RAM scraping across the 3 CouchDB nodes:
   ```bash
   curl "http://localhost:8080/api/v1/health?target=couchdb"
   curl "http://localhost:8080/api/v1/nodes/metrics?target=couchdb"
   ```

5. Run the full CouchDB Write -> Read -> Mixed benchmark suite:
   ```bash
   cd ..
   ./run-couchdb-benchmark.sh http://localhost:8080
   ```
   Or open the web dashboard at `http://<EC2_1_IP>:8080` to trigger benchmarks and compare CassandraDB vs. CouchDB side-by-side!

---

## Optional: Deploying `couchdb_stress` on a Separate EC2 (EC2 #3)

If you want load generation isolated on EC2 #3 (identical to `cassandra_stress/`):

```bash
cd couchdb_stress
cp .env.example .env
# Set STRESS_RUNNER_API_KEY to match go_lang_orchestration/.env
docker compose up -d --build
curl http://localhost:8082/health
```

Then on EC2 #1, set `COUCHDB_STRESS_RUNNER_URL=http://<EC2_3_PRIVATE_IP>:8082` in `go_lang_orchestration/.env` and run:
```bash
cd go_lang_orchestration
docker compose up -d --build go-orchestrator
```

---

## REST API Usage (EC2 #1 — `:8080`)

### 1. Start a CassandraDB Benchmark (unchanged — `target_db` defaults to `"cassandra"`)

```bash
curl -X POST http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks \
  -H "Content-Type: application/json" \
  -d '{
    "name": "3-node-write-baseline",
    "target_db": "cassandra",
    "description": "100k writes at QUORUM with RF=3",
    "operation": "write",
    "operations": 100000,
    "threads": 32,
    "consistency_level": "QUORUM",
    "replication_factor": 3,
    "keyspace": "bench_ks",
    "metrics_poll_interval_ms": 1000
  }'
```

### 2. Start a CouchDB Write Benchmark (k6)

```bash
curl -X POST http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks \
  -H "Content-Type: application/json" \
  -d '{
    "name": "couchdb-write-50k",
    "target_db": "couchdb",
    "description": "50k document writes across 3 CouchDB nodes (n=3)",
    "operation": "write",
    "operations": 50000,
    "threads": 32,
    "replication_factor": 3,
    "database": "bench_db",
    "doc_size_bytes": 512,
    "recreate_db": true,
    "metrics_poll_interval_ms": 1000
  }'
```

### 3. Start a CouchDB Read / Mixed / Bulk Write Benchmark (k6)

```bash
# Mixed 1:3 write/read for 60s against existing keys 1..50000
curl -X POST http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks \
  -H "Content-Type: application/json" \
  -d '{
    "name": "couchdb-mixed-60s",
    "target_db": "couchdb",
    "operation": "mixed",
    "mixed_ratio": "ratio(write=1,read=3)",
    "duration": "60s",
    "threads": 32,
    "database": "bench_db",
    "key_population": 50000
  }'

# Bulk Write (_bulk_docs, 50 docs per HTTP request x 1000 batches = 50,000 docs)
curl -X POST http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks \
  -H "Content-Type: application/json" \
  -d '{
    "name": "couchdb-bulk-50k",
    "target_db": "couchdb",
    "operation": "bulk_write",
    "operations": 1000,
    "batch_size": 50,
    "threads": 16,
    "replication_factor": 3,
    "database": "bench_db"
  }'
```

### 4. Inspect Results & Per-Node CPU/RAM Summary

```bash
# Get run status, parsed stress metrics (op/s, mean, median, p95, p99, p99.9, errors), and per-node CPU/RAM summary
curl http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks/<RUN_ID>

# Get raw 1-second time-series CPU & RAM samples (optionally filter by ?node=<IP>)
curl "http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks/<RUN_ID>/metrics"

# List runs (filter by ?target_db=cassandra or ?target_db=couchdb)
curl "http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks?target_db=couchdb&limit=20&offset=0"

# Live CPU/RAM probe (?target=cassandra | couchdb | all)
curl "http://<ORCHESTRATOR_IP>:8080/api/v1/nodes/metrics?target=couchdb"

# Cancel a running benchmark
curl -X POST http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks/<RUN_ID>/cancel
```

---

## Useful PromQL Queries (EC2 #4 — `:9090`)

Replace `job="cassandra-nodes"` with `job="couchdb-nodes"` (or `job=~"cassandra-nodes|couchdb-nodes"` to overlay both clusters):

**CPU Usage % per Node:**
```promql
100 - (avg by (cluster, node_name, node_host) (rate(node_cpu_seconds_total{job=~"cassandra-nodes|couchdb-nodes",mode="idle"}[30s])) * 100)
```

**RAM Usage % per Node:**
```promql
(1 - (node_memory_MemAvailable_bytes{job=~"cassandra-nodes|couchdb-nodes"} / node_memory_MemTotal_bytes{job=~"cassandra-nodes|couchdb-nodes"})) * 100
```

**RAM Used (GiB) per Node:**
```promql
(node_memory_MemTotal_bytes{job=~"cassandra-nodes|couchdb-nodes"} - node_memory_MemAvailable_bytes{job=~"cassandra-nodes|couchdb-nodes"}) / 1024 / 1024 / 1024
```
