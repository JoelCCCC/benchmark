package orchestrator

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/cassandra-benchmark/orchestrator/internal/metrics"
	"github.com/cassandra-benchmark/orchestrator/internal/models"
	"github.com/cassandra-benchmark/orchestrator/internal/storage"
	"github.com/cassandra-benchmark/orchestrator/internal/stressclient"
)

// StressClient abstracts calls to the remote cassandra_stress EC2 instance.
type StressClient interface {
	Health(ctx context.Context) error
	StartJob(ctx context.Context, payload stressclient.RunRequest) (stressclient.JobResponse, error)
	GetJob(ctx context.Context, jobID string) (stressclient.JobResponse, error)
	CancelJob(ctx context.Context, jobID string) error
}

// MetricsCollector abstracts CPU/RAM scraping from Cassandra nodes.
type MetricsCollector interface {
	NewSession(runID string, nodes []string) *metrics.Session
	LiveSnapshot(ctx context.Context, nodes []string, sampleWindow time.Duration) []models.NodeMetricSample
}

type activeRun struct {
	cancel      context.CancelFunc
	stressJobID string
}

// Service orchestrates benchmark runs across cassandra_stress EC2, Cassandra node_exporters, and PostgreSQL.
type Service struct {
	repo                  storage.Repository
	stress                StressClient
	collector             MetricsCollector
	defaultCassandraNodes []string
	nodeExporterPort      int
	defaultPollIntervalMS int
	stressPollInterval    time.Duration

	mu     sync.RWMutex
	active map[string]*activeRun
}

// New creates a new Orchestrator Service.
func New(
	repo storage.Repository,
	stress StressClient,
	collector MetricsCollector,
	defaultCassandraNodes []string,
	nodeExporterPort int,
	defaultPollIntervalMS int,
	stressPollInterval time.Duration,
) *Service {
	if nodeExporterPort <= 0 {
		nodeExporterPort = 9100
	}
	if defaultPollIntervalMS < 250 {
		defaultPollIntervalMS = 1000
	}
	if stressPollInterval < 500*time.Millisecond {
		stressPollInterval = 2 * time.Second
	}
	return &Service{
		repo:                  repo,
		stress:                stress,
		collector:             collector,
		defaultCassandraNodes: append([]string(nil), defaultCassandraNodes...),
		nodeExporterPort:      nodeExporterPort,
		defaultPollIntervalMS: defaultPollIntervalMS,
		stressPollInterval:    stressPollInterval,
		active:                make(map[string]*activeRun),
	}
}

// StartBenchmark validates the request, persists a pending run, and launches async execution.
func (s *Service) StartBenchmark(ctx context.Context, req models.BenchmarkRequest) (models.BenchmarkRun, error) {
	if strings.TrimSpace(req.Name) == "" {
		return models.BenchmarkRun{}, errors.New("name is required")
	}
	op := strings.ToLower(strings.TrimSpace(req.Operation))
	switch op {
	case "write", "read", "mixed", "user", "counter_write", "counter_read":
	default:
		return models.BenchmarkRun{}, fmt.Errorf("invalid operation %q (allowed: write, read, mixed, user, counter_write, counter_read)", req.Operation)
	}
	req.Operation = op

	nodes := req.CassandraNodes
	if len(nodes) == 0 {
		nodes = append([]string(nil), s.defaultCassandraNodes...)
	}
	if len(nodes) == 0 {
		return models.BenchmarkRun{}, errors.New("cassandra_nodes is required (or set DEFAULT_CASSANDRA_NODES)")
	}
	req.CassandraNodes = nodes

	pollMS := req.MetricsPollIntervalMS
	if pollMS <= 0 {
		pollMS = s.defaultPollIntervalMS
	}
	if pollMS < 250 {
		pollMS = 250
	}
	req.MetricsPollIntervalMS = pollMS

	// Scrub password before storing config JSONB in PostgreSQL
	storedReq := req
	if storedReq.Password != "" {
		storedReq.Password = "***"
	}
	cfgJSON, err := json.Marshal(storedReq)
	if err != nil {
		return models.BenchmarkRun{}, fmt.Errorf("marshal stress config: %w", err)
	}

	run := models.BenchmarkRun{
		ID:                    newUUIDv4(),
		Name:                  strings.TrimSpace(req.Name),
		Description:           strings.TrimSpace(req.Description),
		Status:                models.RunStatusPending,
		Operation:             req.Operation,
		CassandraNodes:        nodes,
		StressConfig:          cfgJSON,
		MetricsPollIntervalMS: pollMS,
		CreatedAt:             time.Now().UTC(),
	}

	if err := s.repo.CreateRun(ctx, run); err != nil {
		return models.BenchmarkRun{}, fmt.Errorf("persist pending run: %w", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	s.active[run.ID] = &activeRun{cancel: cancel}
	s.mu.Unlock()

	go s.executeRun(runCtx, run, req)

	return run, nil
}

func (s *Service) executeRun(ctx context.Context, run models.BenchmarkRun, req models.BenchmarkRequest) {
	defer func() {
		s.mu.Lock()
		delete(s.active, run.ID)
		s.mu.Unlock()
	}()

	startedAt := time.Now().UTC()

	// 1. Prime CPU counters across all Cassandra nodes BEFORE stress begins
	sess := s.collector.NewSession(run.ID, run.CassandraNodes)
	primeCtx, primeCancel := context.WithTimeout(ctx, 5*time.Second)
	sess.Prime(primeCtx)
	primeCancel()

	// 2. Call the cassandra_stress EC2 instance to start the benchmark
	stressReq := stressclient.RunRequest{
		RunID:             run.ID,
		Operation:         req.Operation,
		Nodes:             req.CassandraNodes,
		Port:              req.CQLPort,
		Operations:        req.Operations,
		Duration:          req.Duration,
		Threads:           req.Threads,
		FixedRate:         req.FixedRate,
		ConsistencyLevel:  req.ConsistencyLevel,
		ReplicationFactor: req.ReplicationFactor,
		Keyspace:          req.Keyspace,
		MixedRatio:        req.MixedRatio,
		Profile:           req.Profile,
		ProfileOps:        req.ProfileOps,
		Username:          req.Username,
		Password:          req.Password,
		ExtraArgs:         req.ExtraArgs,
	}

	job, err := s.stress.StartJob(ctx, stressReq)
	if err != nil {
		log.Printf("run=%s failed to start stress job: %v", run.ID, err)
		errStr := "failed to start cassandra-stress job: " + err.Error()
		finishedAt := time.Now().UTC()
		_ = s.repo.SaveRunCompletion(
			context.Background(),
			run.ID,
			models.RunStatusFailed,
			finishedAt,
			finishedAt.Sub(startedAt).Seconds(),
			&errStr,
			nil,
			nil,
		)
		return
	}

	s.mu.Lock()
	if ar, ok := s.active[run.ID]; ok {
		ar.stressJobID = job.ID
	}
	s.mu.Unlock()

	if err := s.repo.MarkRunStarted(context.Background(), run.ID, job.Command, startedAt); err != nil {
		log.Printf("run=%s warning: failed to mark run started: %v", run.ID, err)
	}

	// 3. Collect CPU & RAM metrics from all Cassandra nodes concurrently while cassandra-stress runs
	metricsCtx, stopMetrics := context.WithCancel(context.Background())
	var (
		metricsMu      sync.Mutex
		collected      []models.NodeMetricSample
		metricsWG      sync.WaitGroup
		pollInterval   = time.Duration(run.MetricsPollIntervalMS) * time.Millisecond
	)

	metricsWG.Add(1)
	go func() {
		defer metricsWG.Done()
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()

		for {
			select {
			case <-metricsCtx.Done():
				return
			case <-ticker.C:
				scrapeCtx, cancel := context.WithTimeout(metricsCtx, pollInterval)
				samples := sess.Poll(scrapeCtx)
				cancel()
				// Ignore an aborted in-flight tick caused by stopping metrics collection at run end.
				if metricsCtx.Err() != nil {
					return
				}
				if len(samples) > 0 {
					metricsMu.Lock()
					collected = append(collected, samples...)
					metricsMu.Unlock()
				}
			}
		}
	}()

	// 4. Poll the stress runner until the test finishes (or is cancelled)
	finalJob, finalStatus, errMsg := s.waitForStressJob(ctx, job.ID)

	// 5. Stop background metrics collection and capture one final sample
	stopMetrics()
	metricsWG.Wait()

	finalScrapeCtx, finalCancel := context.WithTimeout(context.Background(), 3*time.Second)
	finalSamples := sess.Poll(finalScrapeCtx)
	finalCancel()
	collected = append(collected, finalSamples...)

	// 6. Persist everything to PostgreSQL after the test completes
	finishedAt := time.Now().UTC()
	durationSec := finishedAt.Sub(startedAt).Seconds()
	if finalJob.DurationSeconds > 0 {
		durationSec = finalJob.DurationSeconds
	}

	var stressResult *models.StressResult
	if finalJob.Metrics != nil || finalJob.RawOutput != "" {
		sr := &models.StressResult{
			RunID:     run.ID,
			RawOutput: finalJob.RawOutput,
		}
		if finalJob.Metrics != nil {
			sr.OpRate = finalJob.Metrics.OpRate
			sr.PartitionRate = finalJob.Metrics.PartitionRate
			sr.RowRate = finalJob.Metrics.RowRate
			sr.LatencyMeanMS = finalJob.Metrics.LatencyMeanMS
			sr.LatencyMedianMS = finalJob.Metrics.LatencyMedianMS
			sr.LatencyP95MS = finalJob.Metrics.LatencyP95MS
			sr.LatencyP99MS = finalJob.Metrics.LatencyP99MS
			sr.LatencyP999MS = finalJob.Metrics.LatencyP999MS
			sr.LatencyMaxMS = finalJob.Metrics.LatencyMaxMS
			sr.TotalOperations = finalJob.Metrics.TotalOperations
			sr.TotalPartitions = finalJob.Metrics.TotalPartitions
			sr.TotalErrors = finalJob.Metrics.TotalErrors
			sr.TotalGCCount = finalJob.Metrics.TotalGCCount
			sr.TotalGCMemoryMB = finalJob.Metrics.TotalGCMemoryMB
			sr.TotalGCTimeSeconds = finalJob.Metrics.TotalGCTimeSeconds
			sr.AvgGCTimeMS = finalJob.Metrics.AvgGCTimeMS
			sr.StdDevGCTimeMS = finalJob.Metrics.StdDevGCTimeMS
			sr.TotalOperationTimeSeconds = finalJob.Metrics.TotalOperationTimeSeconds
		}
		stressResult = sr
	}

	persistCtx, persistCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer persistCancel()

	if err := s.repo.SaveRunCompletion(
		persistCtx,
		run.ID,
		finalStatus,
		finishedAt,
		durationSec,
		errMsg,
		stressResult,
		collected,
	); err != nil {
		log.Printf("run=%s ERROR persisting results to postgres: %v", run.ID, err)
		return
	}

	log.Printf("run=%s finished status=%s duration=%.2fs metric_samples=%d", run.ID, finalStatus, durationSec, len(collected))
}

func (s *Service) waitForStressJob(ctx context.Context, jobID string) (stressclient.JobResponse, models.RunStatus, *string) {
	ticker := time.NewTicker(s.stressPollInterval)
	defer ticker.Stop()

	consecutiveErrs := 0
	const maxConsecutiveErrs = 10

	for {
		select {
		case <-ctx.Done():
			cancelCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = s.stress.CancelJob(cancelCtx, jobID)
			job, _ := s.stress.GetJob(cancelCtx, jobID)
			cancel()
			msg := "benchmark run cancelled by user"
			return job, models.RunStatusCancelled, &msg

		case <-ticker.C:
			pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			job, err := s.stress.GetJob(pollCtx, jobID)
			cancel()
			if err != nil {
				consecutiveErrs++
				log.Printf("warning: polling stress job=%s failed (%d/%d): %v", jobID, consecutiveErrs, maxConsecutiveErrs, err)
				if consecutiveErrs >= maxConsecutiveErrs {
					msg := fmt.Sprintf("lost contact with cassandra-stress runner after %d attempts: %v", consecutiveErrs, err)
					return stressclient.JobResponse{}, models.RunStatusFailed, &msg
				}
				continue
			}
			consecutiveErrs = 0

			switch job.Status {
			case "running":
				continue
			case "completed":
				return job, models.RunStatusCompleted, nil
			case "cancelled":
				msg := job.Error
				if msg == "" {
					msg = "stress job cancelled"
				}
				return job, models.RunStatusCancelled, &msg
			default:
				msg := job.Error
				if msg == "" {
					msg = fmt.Sprintf("stress job ended with status %q (exit_code=%d)", job.Status, job.ExitCode)
				}
				return job, models.RunStatusFailed, &msg
			}
		}
	}
}

// CancelBenchmark cancels an in-progress benchmark run.
func (s *Service) CancelBenchmark(runID string) error {
	s.mu.RLock()
	ar, ok := s.active[runID]
	s.mu.RUnlock()
	if !ok {
		return errors.New("benchmark run is not currently active")
	}
	ar.cancel()
	return nil
}

// ActiveRunCount returns how many benchmarks are currently running.
func (s *Service) ActiveRunCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.active)
}

// DefaultCassandraNodes returns the configured Cassandra cluster node hosts.
func (s *Service) DefaultCassandraNodes() []string {
	return append([]string(nil), s.defaultCassandraNodes...)
}

// NodeExporterTarget formats a Cassandra node host into a host:port target for Prometheus scraping.
func NodeExporterTarget(node string, defaultPort int) string {
	node = strings.TrimSpace(node)
	node = strings.TrimPrefix(node, "http://")
	node = strings.TrimPrefix(node, "https://")
	node = strings.TrimSuffix(node, "/metrics")
	node = strings.TrimRight(node, "/")
	if strings.Contains(node, ":") {
		return node
	}
	if defaultPort <= 0 {
		defaultPort = 9100
	}
	return fmt.Sprintf("%s:%d", node, defaultPort)
}

// NodeExporterPort returns the configured Prometheus node_exporter port.
func (s *Service) NodeExporterPort() int {
	return s.nodeExporterPort
}

// PrometheusTargetGroup matches the JSON format expected by Prometheus http_sd_configs.
type PrometheusTargetGroup struct {
	Targets []string          `json:"targets"`
	Labels  map[string]string `json:"labels,omitempty"`
}

// PrometheusTargets returns the configured Cassandra nodes as Prometheus HTTP SD target groups.
func (s *Service) PrometheusTargets() []PrometheusTargetGroup {
	groups := make([]PrometheusTargetGroup, 0, len(s.defaultCassandraNodes))
	for i, node := range s.defaultCassandraNodes {
		target := NodeExporterTarget(node, s.nodeExporterPort)
		groups = append(groups, PrometheusTargetGroup{
			Targets: []string{target},
			Labels: map[string]string{
				"cluster":   "cassandra-ring",
				"node_name": fmt.Sprintf("cassandra-node-%d", i+1),
				"node_host": node,
			},
		})
	}
	return groups
}

// GetRunDetail fetches a benchmark run, stress metrics, and per-node CPU/RAM summary from Postgres.
func (s *Service) GetRunDetail(ctx context.Context, runID string) (models.BenchmarkDetail, error) {
	return s.repo.GetRunDetail(ctx, runID)
}

// ListRuns lists recent benchmark runs.
func (s *Service) ListRuns(ctx context.Context, limit, offset int) ([]models.BenchmarkRun, error) {
	return s.repo.ListRuns(ctx, limit, offset)
}

// GetRunMetrics fetches raw time-series CPU & RAM metrics for a run.
func (s *Service) GetRunMetrics(ctx context.Context, runID, nodeHost string) ([]models.NodeMetricSample, error) {
	return s.repo.GetRunMetrics(ctx, runID, nodeHost)
}

// LiveNodeMetrics probes the configured (or requested) Cassandra nodes right now via node_exporter.
func (s *Service) LiveNodeMetrics(ctx context.Context, nodes []string) []models.NodeMetricSample {
	if len(nodes) == 0 {
		nodes = s.defaultCassandraNodes
	}
	if len(nodes) == 0 {
		return nil
	}
	return s.collector.LiveSnapshot(ctx, nodes, 500*time.Millisecond)
}

// Health checks PostgreSQL and the remote cassandra_stress EC2 instance.
func (s *Service) Health(ctx context.Context) map[string]any {
	pgStatus := "ok"
	if err := s.repo.Ping(ctx); err != nil {
		pgStatus = "error: " + err.Error()
	}

	stressStatus := "ok"
	if err := s.stress.Health(ctx); err != nil {
		stressStatus = "error: " + err.Error()
	}

	overall := "ok"
	if pgStatus != "ok" || stressStatus != "ok" {
		overall = "degraded"
	}

	return map[string]any{
		"status":                  overall,
		"postgres":                pgStatus,
		"cassandra_stress_runner": stressStatus,
		"active_benchmarks":       s.ActiveRunCount(),
		"default_cassandra_nodes": s.defaultCassandraNodes,
	}
}

func newUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
