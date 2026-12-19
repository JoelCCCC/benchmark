package models

import (
	"encoding/json"
	"time"
)

// RunStatus represents the lifecycle state of a benchmark run.
type RunStatus string

const (
	RunStatusPending   RunStatus = "pending"
	RunStatusRunning   RunStatus = "running"
	RunStatusCompleted RunStatus = "completed"
	RunStatusFailed    RunStatus = "failed"
	RunStatusCancelled RunStatus = "cancelled"
)

// BenchmarkRequest is the HTTP payload to trigger a new Cassandra benchmark run.
type BenchmarkRequest struct {
	Name                  string   `json:"name"`
	Description           string   `json:"description,omitempty"`
	Operation             string   `json:"operation"`                    // write, read, mixed, user, counter_write, counter_read
	CassandraNodes        []string `json:"cassandra_nodes,omitempty"`    // Defaults to DEFAULT_CASSANDRA_NODES
	CQLPort               int      `json:"cql_port,omitempty"`           // Default 9042
	Operations            int64    `json:"operations,omitempty"`         // n=<count>
	Duration              string   `json:"duration,omitempty"`           // e.g. "60s", "5m"
	Threads               int      `json:"threads,omitempty"`            // Default 16
	FixedRate             string   `json:"fixed_rate,omitempty"`         // e.g. "10000/s"
	ConsistencyLevel      string   `json:"consistency_level,omitempty"`  // e.g. LOCAL_ONE, QUORUM, LOCAL_QUORUM
	ReplicationFactor     int      `json:"replication_factor,omitempty"` // e.g. 3
	Keyspace              string   `json:"keyspace,omitempty"`
	MixedRatio            string   `json:"mixed_ratio,omitempty"`        // e.g. "ratio(write=1,read=1)"
	Profile               string   `json:"profile,omitempty"`            // YAML profile filename on stress EC2
	ProfileOps            string   `json:"profile_ops,omitempty"`        // e.g. "ops(insert=1,read_by_id=1)"
	Username              string   `json:"username,omitempty"`
	Password              string   `json:"password,omitempty"`
	ExtraArgs             []string `json:"extra_args,omitempty"`
	MetricsPollIntervalMS int      `json:"metrics_poll_interval_ms,omitempty"`
}

// BenchmarkRun mirrors a row in the benchmark_runs table.
type BenchmarkRun struct {
	ID                    string          `json:"id"`
	Name                  string          `json:"name"`
	Description           string          `json:"description"`
	Status                RunStatus       `json:"status"`
	Operation             string          `json:"operation"`
	CassandraNodes        []string        `json:"cassandra_nodes"`
	StressConfig          json.RawMessage `json:"stress_config"`
	StressCommand         string          `json:"stress_command"`
	MetricsPollIntervalMS int             `json:"metrics_poll_interval_ms"`
	StartedAt             *time.Time      `json:"started_at,omitempty"`
	FinishedAt            *time.Time      `json:"finished_at,omitempty"`
	DurationSeconds       *float64        `json:"duration_seconds,omitempty"`
	ErrorMessage          *string         `json:"error_message,omitempty"`
	CreatedAt             time.Time       `json:"created_at"`
}

// StressResult mirrors a row in the stress_results table.
type StressResult struct {
	RunID                     string    `json:"run_id"`
	OpRate                    float64   `json:"op_rate"`
	PartitionRate             float64   `json:"partition_rate"`
	RowRate                   float64   `json:"row_rate"`
	LatencyMeanMS             float64   `json:"latency_mean_ms"`
	LatencyMedianMS           float64   `json:"latency_median_ms"`
	LatencyP95MS              float64   `json:"latency_p95_ms"`
	LatencyP99MS              float64   `json:"latency_p99_ms"`
	LatencyP999MS             float64   `json:"latency_p999_ms"`
	LatencyMaxMS              float64   `json:"latency_max_ms"`
	TotalOperations           int64     `json:"total_operations"`
	TotalPartitions           int64     `json:"total_partitions"`
	TotalErrors               int64     `json:"total_errors"`
	TotalGCCount              int64     `json:"total_gc_count"`
	TotalGCMemoryMB           float64   `json:"total_gc_memory_mb"`
	TotalGCTimeSeconds        float64   `json:"total_gc_time_seconds"`
	AvgGCTimeMS               float64   `json:"avg_gc_time_ms"`
	StdDevGCTimeMS            float64   `json:"stddev_gc_time_ms"`
	TotalOperationTimeSeconds float64   `json:"total_operation_time_seconds"`
	RawOutput                 string    `json:"raw_output,omitempty"`
	CreatedAt                 time.Time `json:"created_at,omitempty"`
}

// NodeMetricSample represents a single CPU & RAM sample from one Cassandra node.
type NodeMetricSample struct {
	ID                int64     `json:"id,omitempty"`
	RunID             string    `json:"run_id,omitempty"`
	NodeHost          string    `json:"node_host"`
	RecordedAt        time.Time `json:"recorded_at"`
	CPUUsagePercent   float64   `json:"cpu_usage_percent"`
	RAMTotalBytes     int64     `json:"ram_total_bytes"`
	RAMUsedBytes      int64     `json:"ram_used_bytes"`
	RAMAvailableBytes int64     `json:"ram_available_bytes"`
	RAMUsagePercent   float64   `json:"ram_usage_percent"`
	Load1m            *float64  `json:"load_1m,omitempty"`
	ScrapeError       *string   `json:"scrape_error,omitempty"`
}

// NodeResourceSummary represents aggregated CPU & RAM consumption for one Cassandra node during a run.
type NodeResourceSummary struct {
	RunID           string   `json:"run_id"`
	NodeHost        string   `json:"node_host"`
	SampleCount     int64    `json:"sample_count"`
	ErrorCount      int64    `json:"error_count"`
	AvgCPUPercent   *float64 `json:"avg_cpu_percent"`
	MaxCPUPercent   *float64 `json:"max_cpu_percent"`
	MinCPUPercent   *float64 `json:"min_cpu_percent"`
	AvgRAMPercent   *float64 `json:"avg_ram_percent"`
	MaxRAMPercent   *float64 `json:"max_ram_percent"`
	RAMTotalBytes   *int64   `json:"ram_total_bytes"`
	AvgRAMUsedBytes *float64 `json:"avg_ram_used_bytes"`
	MaxRAMUsedBytes *int64   `json:"max_ram_used_bytes"`
	AvgLoad1m       *float64 `json:"avg_load_1m"`
}

// BenchmarkDetail combines a run, its parsed stress results, and per-node CPU/RAM summaries.
type BenchmarkDetail struct {
	Run           BenchmarkRun          `json:"run"`
	StressResult  *StressResult         `json:"stress_result,omitempty"`
	NodeSummaries []NodeResourceSummary `json:"node_summaries"`
}
