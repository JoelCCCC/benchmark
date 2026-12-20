package stressclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// RunRequest matches the payload accepted by both cassandra_stress and couchdb_stress EC2 runner APIs.
// Engine-specific fields use omitempty so each runner's strict JSON decoder only sees its own fields.
type RunRequest struct {
	RunID             string   `json:"run_id,omitempty"`
	Operation         string   `json:"operation"`
	Nodes             []string `json:"nodes"`
	Port              int      `json:"port,omitempty"`
	Operations        int64    `json:"operations,omitempty"`
	Duration          string   `json:"duration,omitempty"`
	Threads           int      `json:"threads,omitempty"`
	FixedRate         string   `json:"fixed_rate,omitempty"`
	ConsistencyLevel  string   `json:"consistency_level,omitempty"`
	ReplicationFactor int      `json:"replication_factor,omitempty"`
	Keyspace          string   `json:"keyspace,omitempty"`
	Database          string   `json:"database,omitempty"`
	Shards            int      `json:"shards,omitempty"`
	DocSizeBytes      int      `json:"doc_size_bytes,omitempty"`
	BatchSize         int      `json:"batch_size,omitempty"`
	KeyPopulation     int64    `json:"key_population,omitempty"`
	RecreateDB        *bool    `json:"recreate_db,omitempty"`
	MixedRatio        string   `json:"mixed_ratio,omitempty"`
	Profile           string   `json:"profile,omitempty"`
	ProfileOps        string   `json:"profile_ops,omitempty"`
	Script            string   `json:"script,omitempty"`
	Username          string   `json:"username,omitempty"`
	Password          string   `json:"password,omitempty"`
	ExtraArgs         []string `json:"extra_args,omitempty"`
}

// StressMetrics matches the parsed metrics returned by cassandra_stress runner.
type StressMetrics struct {
	OpRate                    float64 `json:"op_rate"`
	PartitionRate             float64 `json:"partition_rate"`
	RowRate                   float64 `json:"row_rate"`
	LatencyMeanMS             float64 `json:"latency_mean_ms"`
	LatencyMedianMS           float64 `json:"latency_median_ms"`
	LatencyP95MS              float64 `json:"latency_p95_ms"`
	LatencyP99MS              float64 `json:"latency_p99_ms"`
	LatencyP999MS             float64 `json:"latency_p999_ms"`
	LatencyMaxMS              float64 `json:"latency_max_ms"`
	TotalOperations           int64   `json:"total_operations"`
	TotalPartitions           int64   `json:"total_partitions"`
	TotalErrors               int64   `json:"total_errors"`
	TotalGCCount              int64   `json:"total_gc_count"`
	TotalGCMemoryMB           float64 `json:"total_gc_memory_mb"`
	TotalGCTimeSeconds        float64 `json:"total_gc_time_seconds"`
	AvgGCTimeMS               float64 `json:"avg_gc_time_ms"`
	StdDevGCTimeMS            float64 `json:"stddev_gc_time_ms"`
	TotalOperationTimeSeconds float64 `json:"total_operation_time_seconds"`
}

// JobResponse represents a stress job returned by the cassandra_stress EC2 service.
type JobResponse struct {
	ID              string         `json:"id"`
	RunID           string         `json:"run_id,omitempty"`
	Status          string         `json:"status"`
	Command         string         `json:"command"`
	StartedAt       time.Time      `json:"started_at"`
	FinishedAt      *time.Time     `json:"finished_at,omitempty"`
	DurationSeconds float64        `json:"duration_seconds"`
	ExitCode        int            `json:"exit_code"`
	Metrics         *StressMetrics `json:"metrics,omitempty"`
	RawOutput       string         `json:"raw_output,omitempty"`
	Error           string         `json:"error,omitempty"`
}

// Client is an HTTP client for communicating with the remote cassandra_stress EC2 runner.
type Client struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client
}

// New creates a new stress runner HTTP client.
func New(baseURL, apiKey string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	return &Client{
		baseURL:    strings.TrimRight(baseURL, "/"),
		apiKey:     apiKey,
		httpClient: &http.Client{Timeout: timeout},
	}
}

// Health checks connectivity to the remote cassandra_stress EC2 service.
func (c *Client) Health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/health", nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("stress runner health returned HTTP %d", resp.StatusCode)
	}
	return nil
}

// StartJob triggers a new cassandra-stress job on the stress EC2 instance.
func (c *Client) StartJob(ctx context.Context, payload RunRequest) (JobResponse, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return JobResponse{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/v1/stress/jobs", bytes.NewReader(body))
	if err != nil {
		return JobResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return JobResponse{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		msg := readErrorBody(resp.Body)
		return JobResponse{}, fmt.Errorf("stress runner start failed (HTTP %d): %s", resp.StatusCode, msg)
	}

	var job JobResponse
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		return JobResponse{}, fmt.Errorf("decode start job response: %w", err)
	}
	return job, nil
}

// GetJob polls the status and results of a running or completed stress job.
func (c *Client) GetJob(ctx context.Context, jobID string) (JobResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/api/v1/stress/jobs/%s", c.baseURL, jobID), nil)
	if err != nil {
		return JobResponse{}, err
	}
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return JobResponse{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		msg := readErrorBody(resp.Body)
		return JobResponse{}, fmt.Errorf("stress runner get job failed (HTTP %d): %s", resp.StatusCode, msg)
	}

	var job JobResponse
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		return JobResponse{}, fmt.Errorf("decode get job response: %w", err)
	}
	return job, nil
}

// CancelJob requests cancellation of a running stress job on the stress EC2 instance.
func (c *Client) CancelJob(ctx context.Context, jobID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("%s/api/v1/stress/jobs/%s/cancel", c.baseURL, jobID), nil)
	if err != nil {
		return err
	}
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		msg := readErrorBody(resp.Body)
		return fmt.Errorf("stress runner cancel failed (HTTP %d): %s", resp.StatusCode, msg)
	}
	return nil
}

func readErrorBody(r io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(r, 4096))
	return strings.TrimSpace(string(b))
}
