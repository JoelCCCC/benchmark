# CassandraDB Benchmark Orchestration Platform

A distributed benchmarking architecture split by EC2 instance to load-test a 3-node Apache Cassandra ring, capture real-time CPU & RAM consumption from every Cassandra node, and persist all results into PostgreSQL.

## System Architecture (6 EC2 Instances)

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
          │  EC2 #3: cassandra_stress   │  │   EC2 #2:   │  │   EC2 #4, #5, #6 (Existing) │
          │  • Go HTTP Stress Runner    │  │  postgresdb │  │   3-Node CassandraDB Ring   │
          │  • cassandra-stress CLI     │  │  • PG 16    │  │   • Node 1 (:9042, :9100)   │
          │  • Custom YAML profiles     │  │  • Schema   │  │   • Node 2 (:9042, :9100)   │
          └──────────────┬──────────────┘  └─────────────┘  │   • Node 3 (:9042, :9100)   │
                         │                                  └──────────────▲──────────────┘
                         └────────────── CQL :9042 (load traffic) ─────────┘
```

## Project Structure (Separated by EC2 Instance)

```text
.
├── go_lang_orchestration/        # Deploy to EC2 #1 (Orchestrator / Service Layer)
│   ├── docker-compose.yml
│   ├── Dockerfile
│   ├── .env.example
│   ├── cmd/orchestrator/main.go
│   └── internal/
│       ├── api/                  # REST API handlers
│       ├── config/               # Env configuration
│       ├── metrics/              # Parallel Prometheus node_exporter CPU/RAM collector
│       ├── models/               # Shared domain models
│       ├── orchestrator/         # End-to-end benchmark lifecycle controller
│       ├── storage/              # PostgreSQL repository (atomic post-test persistence)
│       └── stressclient/         # HTTP client for EC2 #3 stress runner
├── postgresdb/                   # Deploy to EC2 #2 (Persistent Storage)
│   ├── docker-compose.yml
│   ├── .env.example
│   └── init/001_schema.sql       # Auto-applied tables & v_node_resource_summary view
├── cassandra_stress/             # Deploy to EC2 #3 (Load Generator)
│   ├── docker-compose.yml
│   ├── Dockerfile                # Multi-stage: Go HTTP runner + cassandra:4.1 tools
│   ├── .env.example
│   ├── profiles/default.yaml     # Sample cassandra-stress user profile
│   ├── cmd/runner/main.go
│   └── internal/
│       ├── parser/               # Parses cassandra-stress stdout into structured metrics
│       └── runner/               # Job manager & safe CLI builder
└── README.md
```

> **Note:** Your 3 CassandraDB ring nodes (EC2 #4, #5, #6) are assumed to already exist and are intentionally not provisioned here.

---

## AWS EC2 Security Group Matrix

| Target EC2 Instance | Inbound Port | Source Security Group / IP | Purpose |
| :--- | :--- | :--- | :--- |
| **EC2 #1 (`go_lang_orchestration`)** | `8080/tcp` | Your IP / VPN / Bastion | Benchmark REST API |
| **EC2 #2 (`postgresdb`)** | `5432/tcp` | EC2 #1 Security Group | Persist runs & metrics |
| **EC2 #3 (`cassandra_stress`)** | `8081/tcp` | EC2 #1 Security Group | Trigger & poll `cassandra-stress` |
| **EC2 #4, #5, #6 (Cassandra Nodes)** | `9042/tcp` | EC2 #3 Security Group | CQL stress traffic |
| **EC2 #4, #5, #6 (Cassandra Nodes)** | `9100/tcp` | EC2 #1 Security Group | Scrape `node_exporter` CPU & RAM |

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

Verify from EC2 #1:
```bash
curl -s http://<CASSANDRA_NODE_1_PRIVATE_IP>:9100/metrics | grep -E "node_memory_MemTotal_bytes|node_cpu_seconds_total" | head -n 5
```

---

### Step 1: Deploy EC2 #2 (`postgresdb`)

Copy the `postgresdb/` directory to EC2 #2:

```bash
cd postgresdb
cp .env.example .env
# Edit .env and set a strong POSTGRES_PASSWORD
docker compose up -d
```

PostgreSQL will automatically apply `init/001_schema.sql` on first boot, creating:
- `benchmark_runs`
- `stress_results`
- `node_resource_metrics`
- `v_node_resource_summary` (aggregated avg/max/min CPU% and RAM% per node per run)

---

### Step 2: Deploy EC2 #3 (`cassandra_stress`)

Copy the `cassandra_stress/` directory to EC2 #3:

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

### Step 3: Deploy EC2 #1 (`go_lang_orchestration`)

Copy the `go_lang_orchestration/` directory to EC2 #1:

```bash
cd go_lang_orchestration
cp .env.example .env
# Edit .env with the private IPs of EC2 #2 (Postgres), EC2 #3 (Stress Runner),
# and EC2 #4/#5/#6 (the 3 Cassandra nodes), plus the matching STRESS_RUNNER_API_KEY
docker compose up -d --build
```

Verify connectivity to both PostgreSQL and the Cassandra-Stress EC2:
```bash
curl http://localhost:8080/api/v1/health
```

Verify live CPU & RAM scraping from all 3 Cassandra nodes before running a test:
```bash
curl http://localhost:8080/api/v1/nodes/metrics
```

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
