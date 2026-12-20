package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/cassandra-benchmark/orchestrator/internal/models"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNotFound is returned when a benchmark run does not exist.
var ErrNotFound = errors.New("benchmark run not found")

// Repository defines the persistence contract backed by PostgreSQL.
type Repository interface {
	Ping(ctx context.Context) error
	CreateRun(ctx context.Context, run models.BenchmarkRun) error
	MarkRunStarted(ctx context.Context, runID, stressCommand string, startedAt time.Time) error
	SaveRunCompletion(
		ctx context.Context,
		runID string,
		status models.RunStatus,
		finishedAt time.Time,
		durationSeconds float64,
		errorMessage *string,
		stressResult *models.StressResult,
		metrics []models.NodeMetricSample,
	) error
	GetRunDetail(ctx context.Context, runID string) (models.BenchmarkDetail, error)
	ListRuns(ctx context.Context, limit, offset int, targetDB string) ([]models.BenchmarkRun, error)
	GetRunMetrics(ctx context.Context, runID, nodeHost string) ([]models.NodeMetricSample, error)
}

// PostgresRepo implements Repository using pgxpool.
type PostgresRepo struct {
	pool *pgxpool.Pool
}

// NewPostgresRepo establishes a PostgreSQL connection pool and verifies connectivity.
func NewPostgresRepo(ctx context.Context, databaseURL string) (*PostgresRepo, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	cfg.MaxConns = 20
	cfg.MinConns = 2
	cfg.MaxConnLifetime = 30 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &PostgresRepo{pool: pool}, nil
}

// EnsureSchema applies idempotent schema migrations so existing PostgreSQL instances upgrade cleanly in-place.
func (r *PostgresRepo) EnsureSchema(ctx context.Context) error {
	const migrationSQL = `
		ALTER TABLE benchmark_runs
			ADD COLUMN IF NOT EXISTS target_db TEXT NOT NULL DEFAULT 'cassandra';
		CREATE INDEX IF NOT EXISTS idx_benchmark_runs_target_db ON benchmark_runs (target_db);
	`
	if _, err := r.pool.Exec(ctx, migrationSQL); err != nil {
		return fmt.Errorf("apply schema migration: %w", err)
	}
	return nil
}

// Close releases all pooled database connections.
func (r *PostgresRepo) Close() {
	r.pool.Close()
}

// Ping checks PostgreSQL health.
func (r *PostgresRepo) Ping(ctx context.Context) error {
	return r.pool.Ping(ctx)
}

// CreateRun inserts a new pending benchmark run into PostgreSQL.
func (r *PostgresRepo) CreateRun(ctx context.Context, run models.BenchmarkRun) error {
	targetDB := string(run.TargetDB)
	if targetDB == "" {
		targetDB = string(models.TargetDBCassandra)
	}
	nodes := run.TargetNodes
	if len(nodes) == 0 {
		nodes = run.CassandraNodes
	}

	const q = `
		INSERT INTO benchmark_runs (
			id, name, description, target_db, status, operation, cassandra_nodes,
			stress_config, stress_command, metrics_poll_interval_ms, created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
	`
	_, err := r.pool.Exec(ctx, q,
		run.ID,
		run.Name,
		run.Description,
		targetDB,
		string(run.Status),
		run.Operation,
		nodes,
		run.StressConfig,
		run.StressCommand,
		run.MetricsPollIntervalMS,
		run.CreatedAt,
	)
	return err
}

// MarkRunStarted updates a run to 'running' with the actual stress command and timestamp.
func (r *PostgresRepo) MarkRunStarted(ctx context.Context, runID, stressCommand string, startedAt time.Time) error {
	const q = `
		UPDATE benchmark_runs
		SET status = 'running', stress_command = $2, started_at = $3
		WHERE id = $1
	`
	_, err := r.pool.Exec(ctx, q, runID, stressCommand, startedAt)
	return err
}

// SaveRunCompletion atomically persists the final run status, parsed stress results, and all node CPU/RAM samples.
func (r *PostgresRepo) SaveRunCompletion(
	ctx context.Context,
	runID string,
	status models.RunStatus,
	finishedAt time.Time,
	durationSeconds float64,
	errorMessage *string,
	stressResult *models.StressResult,
	metrics []models.NodeMetricSample,
) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	const updateRunSQL = `
		UPDATE benchmark_runs
		SET status = $2, finished_at = $3, duration_seconds = $4, error_message = $5
		WHERE id = $1
	`
	if _, err := tx.Exec(ctx, updateRunSQL, runID, string(status), finishedAt, durationSeconds, errorMessage); err != nil {
		return fmt.Errorf("update benchmark_runs: %w", err)
	}

	if stressResult != nil {
		const insertResultSQL = `
			INSERT INTO stress_results (
				run_id, op_rate, partition_rate, row_rate,
				latency_mean_ms, latency_median_ms, latency_p95_ms, latency_p99_ms, latency_p999_ms, latency_max_ms,
				total_operations, total_partitions, total_errors,
				total_gc_count, total_gc_memory_mb, total_gc_time_seconds, avg_gc_time_ms, stddev_gc_time_ms,
				total_operation_time_seconds, raw_output
			) VALUES (
				$1, $2, $3, $4,
				$5, $6, $7, $8, $9, $10,
				$11, $12, $13,
				$14, $15, $16, $17, $18,
				$19, $20
			)
			ON CONFLICT (run_id) DO UPDATE SET
				op_rate = EXCLUDED.op_rate,
				partition_rate = EXCLUDED.partition_rate,
				row_rate = EXCLUDED.row_rate,
				latency_mean_ms = EXCLUDED.latency_mean_ms,
				latency_median_ms = EXCLUDED.latency_median_ms,
				latency_p95_ms = EXCLUDED.latency_p95_ms,
				latency_p99_ms = EXCLUDED.latency_p99_ms,
				latency_p999_ms = EXCLUDED.latency_p999_ms,
				latency_max_ms = EXCLUDED.latency_max_ms,
				total_operations = EXCLUDED.total_operations,
				total_partitions = EXCLUDED.total_partitions,
				total_errors = EXCLUDED.total_errors,
				total_gc_count = EXCLUDED.total_gc_count,
				total_gc_memory_mb = EXCLUDED.total_gc_memory_mb,
				total_gc_time_seconds = EXCLUDED.total_gc_time_seconds,
				avg_gc_time_ms = EXCLUDED.avg_gc_time_ms,
				stddev_gc_time_ms = EXCLUDED.stddev_gc_time_ms,
				total_operation_time_seconds = EXCLUDED.total_operation_time_seconds,
				raw_output = EXCLUDED.raw_output
		`
		if _, err := tx.Exec(ctx, insertResultSQL,
			runID,
			stressResult.OpRate,
			stressResult.PartitionRate,
			stressResult.RowRate,
			stressResult.LatencyMeanMS,
			stressResult.LatencyMedianMS,
			stressResult.LatencyP95MS,
			stressResult.LatencyP99MS,
			stressResult.LatencyP999MS,
			stressResult.LatencyMaxMS,
			stressResult.TotalOperations,
			stressResult.TotalPartitions,
			stressResult.TotalErrors,
			stressResult.TotalGCCount,
			stressResult.TotalGCMemoryMB,
			stressResult.TotalGCTimeSeconds,
			stressResult.AvgGCTimeMS,
			stressResult.StdDevGCTimeMS,
			stressResult.TotalOperationTimeSeconds,
			stressResult.RawOutput,
		); err != nil {
			return fmt.Errorf("insert stress_results: %w", err)
		}
	}

	if len(metrics) > 0 {
		rows := make([][]any, len(metrics))
		for i, m := range metrics {
			rows[i] = []any{
				runID,
				m.NodeHost,
				m.RecordedAt,
				m.CPUUsagePercent,
				m.RAMTotalBytes,
				m.RAMUsedBytes,
				m.RAMAvailableBytes,
				m.RAMUsagePercent,
				m.Load1m,
				m.ScrapeError,
			}
		}
		_, err = tx.CopyFrom(
			ctx,
			pgx.Identifier{"node_resource_metrics"},
			[]string{
				"run_id",
				"node_host",
				"recorded_at",
				"cpu_usage_percent",
				"ram_total_bytes",
				"ram_used_bytes",
				"ram_available_bytes",
				"ram_usage_percent",
				"load_1m",
				"scrape_error",
			},
			pgx.CopyFromRows(rows),
		)
		if err != nil {
			return fmt.Errorf("bulk copy node_resource_metrics: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

// GetRunDetail retrieves a benchmark run, its parsed stress results, and per-node CPU/RAM summary.
func (r *PostgresRepo) GetRunDetail(ctx context.Context, runID string) (models.BenchmarkDetail, error) {
	var detail models.BenchmarkDetail

	const runSQL = `
		SELECT id, name, description, COALESCE(target_db, 'cassandra'), status, operation, cassandra_nodes,
		       stress_config, stress_command, metrics_poll_interval_ms,
		       started_at, finished_at, duration_seconds, error_message, created_at
		FROM benchmark_runs
		WHERE id = $1
	`
	var targetDBStr, statusStr string
	err := r.pool.QueryRow(ctx, runSQL, runID).Scan(
		&detail.Run.ID,
		&detail.Run.Name,
		&detail.Run.Description,
		&targetDBStr,
		&statusStr,
		&detail.Run.Operation,
		&detail.Run.CassandraNodes,
		&detail.Run.StressConfig,
		&detail.Run.StressCommand,
		&detail.Run.MetricsPollIntervalMS,
		&detail.Run.StartedAt,
		&detail.Run.FinishedAt,
		&detail.Run.DurationSeconds,
		&detail.Run.ErrorMessage,
		&detail.Run.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.BenchmarkDetail{}, ErrNotFound
	}
	if err != nil {
		return models.BenchmarkDetail{}, err
	}
	detail.Run.TargetDB = models.TargetDB(targetDBStr)
	detail.Run.Status = models.RunStatus(statusStr)
	detail.Run.TargetNodes = append([]string(nil), detail.Run.CassandraNodes...)

	const resSQL = `
		SELECT run_id, op_rate, partition_rate, row_rate,
		       latency_mean_ms, latency_median_ms, latency_p95_ms, latency_p99_ms, latency_p999_ms, latency_max_ms,
		       total_operations, total_partitions, total_errors,
		       total_gc_count, total_gc_memory_mb, total_gc_time_seconds, avg_gc_time_ms, stddev_gc_time_ms,
		       total_operation_time_seconds, raw_output, created_at
		FROM stress_results
		WHERE run_id = $1
	`
	var sr models.StressResult
	err = r.pool.QueryRow(ctx, resSQL, runID).Scan(
		&sr.RunID, &sr.OpRate, &sr.PartitionRate, &sr.RowRate,
		&sr.LatencyMeanMS, &sr.LatencyMedianMS, &sr.LatencyP95MS, &sr.LatencyP99MS, &sr.LatencyP999MS, &sr.LatencyMaxMS,
		&sr.TotalOperations, &sr.TotalPartitions, &sr.TotalErrors,
		&sr.TotalGCCount, &sr.TotalGCMemoryMB, &sr.TotalGCTimeSeconds, &sr.AvgGCTimeMS, &sr.StdDevGCTimeMS,
		&sr.TotalOperationTimeSeconds, &sr.RawOutput, &sr.CreatedAt,
	)
	if err == nil {
		detail.StressResult = &sr
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return models.BenchmarkDetail{}, err
	}

	const summarySQL = `
		SELECT run_id, node_host, sample_count, error_count,
		       avg_cpu_percent, max_cpu_percent, min_cpu_percent,
		       avg_ram_percent, max_ram_percent,
		       ram_total_bytes, avg_ram_used_bytes, max_ram_used_bytes, avg_load_1m
		FROM v_node_resource_summary
		WHERE run_id = $1
		ORDER BY node_host ASC
	`
	rows, err := r.pool.Query(ctx, summarySQL, runID)
	if err != nil {
		return models.BenchmarkDetail{}, err
	}
	defer rows.Close()

	detail.NodeSummaries = make([]models.NodeResourceSummary, 0)
	for rows.Next() {
		var s models.NodeResourceSummary
		if err := rows.Scan(
			&s.RunID, &s.NodeHost, &s.SampleCount, &s.ErrorCount,
			&s.AvgCPUPercent, &s.MaxCPUPercent, &s.MinCPUPercent,
			&s.AvgRAMPercent, &s.MaxRAMPercent,
			&s.RAMTotalBytes, &s.AvgRAMUsedBytes, &s.MaxRAMUsedBytes, &s.AvgLoad1m,
		); err != nil {
			return models.BenchmarkDetail{}, err
		}
		detail.NodeSummaries = append(detail.NodeSummaries, s)
	}
	if err := rows.Err(); err != nil {
		return models.BenchmarkDetail{}, err
	}

	return detail, nil
}

// ListRuns returns recent benchmark runs ordered newest-first, optionally filtered by targetDB.
func (r *PostgresRepo) ListRuns(ctx context.Context, limit, offset int, targetDB string) ([]models.BenchmarkRun, error) {
	if limit <= 0 || limit > 200 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	targetDB = strings.ToLower(strings.TrimSpace(targetDB))

	var (
		rows pgx.Rows
		err  error
	)
	if targetDB != "" && targetDB != "all" {
		const q = `
			SELECT id, name, description, COALESCE(target_db, 'cassandra'), status, operation, cassandra_nodes,
			       stress_config, stress_command, metrics_poll_interval_ms,
			       started_at, finished_at, duration_seconds, error_message, created_at
			FROM benchmark_runs
			WHERE target_db = $3
			ORDER BY created_at DESC
			LIMIT $1 OFFSET $2
		`
		rows, err = r.pool.Query(ctx, q, limit, offset, targetDB)
	} else {
		const q = `
			SELECT id, name, description, COALESCE(target_db, 'cassandra'), status, operation, cassandra_nodes,
			       stress_config, stress_command, metrics_poll_interval_ms,
			       started_at, finished_at, duration_seconds, error_message, created_at
			FROM benchmark_runs
			ORDER BY created_at DESC
			LIMIT $1 OFFSET $2
		`
		rows, err = r.pool.Query(ctx, q, limit, offset)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	runs := make([]models.BenchmarkRun, 0)
	for rows.Next() {
		var run models.BenchmarkRun
		var targetDBStr, statusStr string
		if err := rows.Scan(
			&run.ID, &run.Name, &run.Description, &targetDBStr, &statusStr, &run.Operation, &run.CassandraNodes,
			&run.StressConfig, &run.StressCommand, &run.MetricsPollIntervalMS,
			&run.StartedAt, &run.FinishedAt, &run.DurationSeconds, &run.ErrorMessage, &run.CreatedAt,
		); err != nil {
			return nil, err
		}
		run.TargetDB = models.TargetDB(targetDBStr)
		run.Status = models.RunStatus(statusStr)
		run.TargetNodes = append([]string(nil), run.CassandraNodes...)
		runs = append(runs, run)
	}
	return runs, rows.Err()
}

// GetRunMetrics returns raw time-series CPU & RAM samples for a benchmark run (optionally filtered by nodeHost).
func (r *PostgresRepo) GetRunMetrics(ctx context.Context, runID, nodeHost string) ([]models.NodeMetricSample, error) {
	var (
		rows pgx.Rows
		err  error
	)
	if nodeHost != "" {
		const q = `
			SELECT id, run_id, node_host, recorded_at, cpu_usage_percent,
			       ram_total_bytes, ram_used_bytes, ram_available_bytes, ram_usage_percent,
			       load_1m, scrape_error
			FROM node_resource_metrics
			WHERE run_id = $1 AND node_host = $2
			ORDER BY recorded_at ASC
		`
		rows, err = r.pool.Query(ctx, q, runID, nodeHost)
	} else {
		const q = `
			SELECT id, run_id, node_host, recorded_at, cpu_usage_percent,
			       ram_total_bytes, ram_used_bytes, ram_available_bytes, ram_usage_percent,
			       load_1m, scrape_error
			FROM node_resource_metrics
			WHERE run_id = $1
			ORDER BY recorded_at ASC, node_host ASC
		`
		rows, err = r.pool.Query(ctx, q, runID)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	samples := make([]models.NodeMetricSample, 0)
	for rows.Next() {
		var m models.NodeMetricSample
		if err := rows.Scan(
			&m.ID, &m.RunID, &m.NodeHost, &m.RecordedAt, &m.CPUUsagePercent,
			&m.RAMTotalBytes, &m.RAMUsedBytes, &m.RAMAvailableBytes, &m.RAMUsagePercent,
			&m.Load1m, &m.ScrapeError,
		); err != nil {
			return nil, err
		}
		samples = append(samples, m)
	}
	return samples, rows.Err()
}
