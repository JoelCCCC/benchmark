# CassandraDB Benchmark Orchestration Platform

A distributed benchmarking architecture split by EC2 instance to load-test a 3-node Apache Cassandra ring, capture real-time CPU & RAM consumption from every Cassandra node, monitor them continuously with Prometheus, and persist benchmark results into PostgreSQL.

## System Architecture

```text
                           ┌─────────────────────────────────────────┐
  REST API (curl / UI) ──► │  EC2 #1: go_lang_orchestration (:8080)  │
                           │  • Controls test lifecycle              │
                           │  • Triggers cassandra-stress via HTTP   │
                           │  • Scrapes CPU/RAM every 1s (parallel)  │
                           │  • Persists results after test finishes │
                           └──────┬───────────────┬───────────┬──────┘
                                  │               │           │
                 HTTP :8081       │    SQL :5432  │           │ HTTP :9100 (/metrics)
                 (X-API-Key)      │    (pgxpool)  │           │ (Prometheus node_exporter)
                                  ▼               ▼           ▼
          ┌─────────────────────────────┐  ┌─────────────┐  ┌─────────────────────────────┐
          │  EC2 #3: cassandra_stress   │  │   EC2 #2:   │  │  Existing 3-Node Ring       │
          │  • Go HTTP Stress Runner    │  │  postgresdb │  │  CassandraDB EC2 Nodes      │
          │  • cassandra-stress CLI     │  │  • PG 16    │  │  • Node 1 (:9042, :9100)    │
          │  • Custom YAML profiles     │  │  • Schema   │  │  • Node 2 (:9042, :9100)    │
          └──────────────┬──────────────┘  └─────────────┘  │  • Node 3 (:9042, :9100)    │
                         │                                  └───────▲─────────────▲───────┘
                         └──────────── CQL :9042 (load) ────────────┘             │
                                                                                  │ HTTP :9090 -> :9100
                                                             ┌────────────────────┴───────┐
                                      Prometheus UI (:9090)► │  EC2 #4: prometheus        │
                                                             │  • Continuous TSDB (5s)    │
                                                             │  • PromQL & Web UI         │
                                                             └────────────────────────────┘
```

## Project Structure (Separated by EC2 Instance)

```text
.
├── go_lang_orchestration/        # EC2 #1: Go Orchestration Service (:8080)
│   ├── docker-compose.yml
│   ├── Dockerfile
│   ├── .env.example
│   ├── cmd/orchestrator/main.go
│   └── internal/
│       ├── api/                  # REST API handlers (+ optional /api/v1/prometheus/targets)
│       ├── config/               # Env configuration
│       ├── metrics/              # Parallel Prometheus node_exporter CPU/RAM collector
│       ├── models/               # Shared domain models
│       ├── orchestrator/         # End-to-end benchmark lifecycle controller
│       ├── storage/              # PostgreSQL repository (atomic post-test persistence)
│       └── stressclient/         # HTTP client for EC2 #3 stress runner
├── postgresdb/                   # EC2 #2: PostgreSQL Persistent Storage (:5432)
│   ├── docker-compose.yml
│   ├── .env.example
│   └── init/001_schema.sql       # Auto-applied tables & v_node_resource_summary view
├── cassandra_stress/             # EC2 #3: Load Generator (:8081)
│   ├── docker-compose.yml
│   ├── Dockerfile                # Multi-stage: Go HTTP runner + cassandra:4.1 tools
│   ├── .env.example
│   ├── profiles/default.yaml     # Sample cassandra-stress user profile
│   ├── cmd/runner/main.go
│   └── internal/
│       ├── parser/               # Parses cassandra-stress stdout into structured metrics
│       └── runner/               # Job manager & safe CLI builder
├── prometheus/                   # EC2 #4: Dedicated Prometheus Server (:9090)
│   ├── docker-compose.yml
│   ├── prometheus.yml            # Scrapes all 3 Cassandra nodes (:9100)
│   └── .env.example
└── README.md
```

> **Note:** Your 3 CassandraDB ring EC2 nodes are assumed to already exist and are intentionally not provisioned here. (If you prefer to save an EC2 instance, `prometheus/` can also be deployed alongside `go_lang_orchestration/` on EC2 #1 as a separate Compose stack.)

---

## AWS EC2 Security Group Matrix

| Target EC2 Instance | Inbound Port | Source Security Group / IP | Purpose |
| :--- | :--- | :--- | :--- |
| **EC2 #1 (`go_lang_orchestration`)** | `8080/tcp` | Your IP / VPN / Bastion | Benchmark REST API |
| **EC2 #2 (`postgresdb`)** | `5432/tcp` | EC2 #1 Security Group | Persist runs & metrics |
| **EC2 #3 (`cassandra_stress`)** | `8081/tcp` | EC2 #1 Security Group | Trigger & poll `cassandra-stress` |
| **EC2 #4 (`prometheus`)** | `9090/tcp` | Your IP / VPN / Bastion | Prometheus Web UI & PromQL |
| **CassandraDB Ring (3 EC2 Nodes)** | `9042/tcp` | EC2 #3 Security Group | CQL stress traffic |
| **CassandraDB Ring (3 EC2 Nodes)** | `9100/tcp` | EC2 #1 & EC2 #4 Security Groups | Scrape `node_exporter` CPU & RAM |

---

## Setup & Deployment Guide

### Prerequisite: Enable CPU/RAM Metrics on the 3 Existing CassandraDB EC2 Nodes

On **each of your 3 CassandraDB EC2 instances**, run Prometheus `node_exporter` (lightweight, read-only, ~15 MB RAM):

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

Verify from EC2 #1 or EC2 #4:
```bash
curl -s http://<CASSANDRA_NODE_1_PRIVATE_IP>:9100/metrics | grep -E "node_memory_MemTotal_bytes|node_cpu_seconds_total" | head -n 5
```

---

### Step 1: Deploy `postgresdb` (EC2 #2)

Copy `postgresdb/` to EC2 #2:

```bash
cd postgresdb
cp .env.example .env
# Edit .env and set a strong POSTGRES_PASSWORD
docker compose up -d
```

PostgreSQL automatically applies `init/001_schema.sql` on first boot, creating:
- `benchmark_runs`
- `stress_results`
- `node_resource_metrics`
- `v_node_resource_summary` (aggregated avg/max/min CPU% and RAM% per node per run)

---

### Step 2: Deploy `cassandra_stress` (EC2 #3)

Copy `cassandra_stress/` to EC2 #3:

```bash
cd cassandra_stress
cp .env.example .env
# Edit .env and set STRESS_RUNNER_API_KEY
docker compose up -d --build
```

Verify health:
```bash
curl http://localhost:8081/health
```

---

### Step 3: Deploy `go_lang_orchestration` (EC2 #1)

Copy `go_lang_orchestration/` to EC2 #1:

```bash
cd go_lang_orchestration
cp .env.example .env
# Edit .env with the private IPs of EC2 #2 (Postgres), EC2 #3 (Stress Runner),
# and your 3 Cassandra nodes, plus the matching STRESS_RUNNER_API_KEY
docker compose up -d --build
```

Verify connectivity to PostgreSQL, `cassandra_stress`, and live CPU/RAM scraping across the 3 Cassandra nodes:
```bash
curl http://localhost:8080/api/v1/health
curl http://localhost:8080/api/v1/nodes/metrics
```

---

### Step 4: Deploy `prometheus` (EC2 #4)

Copy `prometheus/` to EC2 #4:

```bash
cd prometheus
cp .env.example .env
# Edit prometheus.yml with the private IPs of your 3 Cassandra nodes
docker compose up -d
```

Open `http://<PROMETHEUS_EC2_IP>:9090` and check **Status → Targets** to confirm all 3 Cassandra nodes are `UP`.

---

## REST API Usage (EC2 #1 — `:8080`)

### 1. Start a Write Benchmark

```bash
curl -X POST http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks \
  -H "Content-Type: application/json" \
  -d '{
    "name": "3-node-write-baseline",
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

### 2. Start a Mixed Read/Write Benchmark (Duration-Based)

```bash
curl -X POST http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks \
  -H "Content-Type: application/json" \
  -d '{
    "name": "3-node-mixed-60s",
    "operation": "mixed",
    "mixed_ratio": "ratio(write=1,read=3)",
    "duration": "60s",
    "threads": 64,
    "consistency_level": "LOCAL_QUORUM",
    "replication_factor": 3
  }'
```

### 3. Start a Custom User Profile Benchmark

Drop any custom YAML file into `cassandra_stress/profiles/` on EC2 #3, then run:

```bash
curl -X POST http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks \
  -H "Content-Type: application/json" \
  -d '{
    "name": "custom-events-profile",
    "operation": "user",
    "profile": "default.yaml",
    "profile_ops": "ops(insert=1,read_by_id=2)",
    "duration": "60s",
    "threads": 32,
    "consistency_level": "LOCAL_QUORUM"
  }'
```

### 4. Inspect Results & Per-Node CPU/RAM Summary

```bash
# Get run status, cassandra-stress metrics (op/s, p95, p99, p99.9, errors), and per-node CPU/RAM summary
curl http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks/<RUN_ID>

# Get raw 1-second time-series CPU & RAM samples (optionally filter by ?node=10.0.1.41)
curl "http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks/<RUN_ID>/metrics"

# List recent benchmark runs
curl "http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks?limit=20&offset=0"

# Cancel a running benchmark
curl -X POST http://<ORCHESTRATOR_IP>:8080/api/v1/benchmarks/<RUN_ID>/cancel
```

---

## Useful PromQL Queries (EC2 #4 — `:9090`)

**CPU Usage % per Cassandra Node:**
```promql
100 - (avg by (node_name, node_host) (rate(node_cpu_seconds_total{job="cassandra-nodes",mode="idle"}[30s])) * 100)
```

**RAM Usage % per Cassandra Node:**
```promql
(1 - (node_memory_MemAvailable_bytes{job="cassandra-nodes"} / node_memory_MemTotal_bytes{job="cassandra-nodes"})) * 100
```

**RAM Used (GiB) per Cassandra Node:**
```promql
(node_memory_MemTotal_bytes{job="cassandra-nodes"} - node_memory_MemAvailable_bytes{job="cassandra-nodes"}) / 1024 / 1024 / 1024
```

**1-Minute Load Average per Cassandra Node:**
```promql
node_load1{job="cassandra-nodes"}
```
