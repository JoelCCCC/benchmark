-- Multi-Database Benchmark Persistence Schema (CassandraDB & CouchDB)
-- Automatically executed on first PostgreSQL initialization.

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- 1. Master table for every benchmark test execution orchestrated by Go
CREATE TABLE IF NOT EXISTS benchmark_runs (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name                    TEXT NOT NULL,
    description             TEXT NOT NULL DEFAULT '',
    target_db               TEXT NOT NULL DEFAULT 'cassandra' CHECK (target_db IN ('cassandra', 'couchdb')),
    status                  TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed', 'cancelled')),
    operation               TEXT NOT NULL,
    cassandra_nodes         TEXT[] NOT NULL,
    stress_config           JSONB NOT NULL DEFAULT '{}'::jsonb,
    stress_command          TEXT NOT NULL DEFAULT '',
    metrics_poll_interval_ms INT NOT NULL DEFAULT 1000,
    started_at              TIMESTAMPTZ,
    finished_at             TIMESTAMPTZ,
    duration_seconds        DOUBLE PRECISION,
    error_message           TEXT,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_benchmark_runs_created_at ON benchmark_runs (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_benchmark_runs_status ON benchmark_runs (status);
CREATE INDEX IF NOT EXISTS idx_benchmark_runs_target_db ON benchmark_runs (target_db);

-- 2. Parsed cassandra-stress results (1-to-1 with a completed benchmark run)
CREATE TABLE IF NOT EXISTS stress_results (
    run_id                       UUID PRIMARY KEY REFERENCES benchmark_runs(id) ON DELETE CASCADE,
    op_rate                      DOUBLE PRECISION,
    partition_rate               DOUBLE PRECISION,
    row_rate                     DOUBLE PRECISION,
    latency_mean_ms              DOUBLE PRECISION,
    latency_median_ms            DOUBLE PRECISION,
    latency_p95_ms               DOUBLE PRECISION,
    latency_p99_ms               DOUBLE PRECISION,
    latency_p999_ms              DOUBLE PRECISION,
    latency_max_ms               DOUBLE PRECISION,
    total_operations             BIGINT,
    total_partitions             BIGINT,
    total_errors                 BIGINT,
    total_gc_count               BIGINT,
    total_gc_memory_mb           DOUBLE PRECISION,
    total_gc_time_seconds        DOUBLE PRECISION,
    avg_gc_time_ms               DOUBLE PRECISION,
    stddev_gc_time_ms            DOUBLE PRECISION,
    total_operation_time_seconds DOUBLE PRECISION,
    raw_output                   TEXT NOT NULL DEFAULT '',
    created_at                   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Time-series CPU and RAM samples collected from Cassandra nodes via Prometheus node_exporter
CREATE TABLE IF NOT EXISTS node_resource_metrics (
    id                  BIGSERIAL PRIMARY KEY,
    run_id              UUID NOT NULL REFERENCES benchmark_runs(id) ON DELETE CASCADE,
    node_host           TEXT NOT NULL,
    recorded_at         TIMESTAMPTZ NOT NULL,
    cpu_usage_percent   DOUBLE PRECISION NOT NULL,
    ram_total_bytes     BIGINT NOT NULL,
    ram_used_bytes      BIGINT NOT NULL,
    ram_available_bytes BIGINT NOT NULL,
    ram_usage_percent   DOUBLE PRECISION NOT NULL,
    load_1m             DOUBLE PRECISION,
    scrape_error        TEXT
);

CREATE INDEX IF NOT EXISTS idx_node_metrics_run_node_time
    ON node_resource_metrics (run_id, node_host, recorded_at ASC);

-- 4. Aggregated view of CPU & RAM usage per Cassandra node per benchmark run
CREATE OR REPLACE VIEW v_node_resource_summary AS
SELECT
    run_id,
    node_host,
    COUNT(*) FILTER (WHERE scrape_error IS NULL)                        AS sample_count,
    COUNT(*) FILTER (WHERE scrape_error IS NOT NULL)                    AS error_count,
    ROUND(AVG(cpu_usage_percent) FILTER (WHERE scrape_error IS NULL)::numeric, 2) AS avg_cpu_percent,
    ROUND(MAX(cpu_usage_percent) FILTER (WHERE scrape_error IS NULL)::numeric, 2) AS max_cpu_percent,
    ROUND(MIN(cpu_usage_percent) FILTER (WHERE scrape_error IS NULL)::numeric, 2) AS min_cpu_percent,
    ROUND(AVG(ram_usage_percent) FILTER (WHERE scrape_error IS NULL)::numeric, 2) AS avg_ram_percent,
    ROUND(MAX(ram_usage_percent) FILTER (WHERE scrape_error IS NULL)::numeric, 2) AS max_ram_percent,
    MAX(ram_total_bytes) FILTER (WHERE scrape_error IS NULL)            AS ram_total_bytes,
    ROUND(AVG(ram_used_bytes) FILTER (WHERE scrape_error IS NULL)::numeric, 0)    AS avg_ram_used_bytes,
    MAX(ram_used_bytes) FILTER (WHERE scrape_error IS NULL)             AS max_ram_used_bytes,
    ROUND(AVG(load_1m) FILTER (WHERE scrape_error IS NULL)::numeric, 2) AS avg_load_1m
FROM node_resource_metrics
GROUP BY run_id, node_host;
