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

// StressClient abstracts calls to a remote stress runner (cassandra_stress or couchdb_stress).
type StressClient interface {
	Health(ctx context.Context) error
	StartJob(ctx context.Context, payload stressclient.RunRequest) (stressclient.JobResponse, error)
	GetJob(ctx context.Context, jobID string) (stressclient.JobResponse, error)
	CancelJob(ctx context.Context, jobID string) error
}

// MetricsCollector abstracts CPU/RAM scraping from database cluster nodes via node_exporter.
type MetricsCollector interface {
	NewSession(runID string, nodes []string) *metrics.Session
	LiveSnapshot(ctx context.Context, nodes []string, sampleWindow time.Duration) []models.NodeMetricSample
}

// CouchDBConfig holds optional CouchDB benchmark settings for the orchestrator.
type CouchDBConfig struct {
	StressClient     StressClient
	MetricsCollector MetricsCollector
	DefaultNodes     []string
	DefaultPort      int
	NodeExporterPort int
	DefaultUsername  string
	DefaultPassword  string
}

type activeRun struct {
	cancel      context.CancelFunc
	stressJobID string
	targetDB    models.TargetDB
}

// Service orchestrates benchmark runs across CassandraDB and CouchDB clusters, node_exporters, and PostgreSQL.
type Service struct {
	repo                  storage.Repository
	cassandraStress         StressClient
	couchdbStress           StressClient
	collector               MetricsCollector
	couchdbCollector        MetricsCollector
	defaultCassandraNodes   []string
	defaultCouchDBNodes     []string
	defaultCouchDBPort      int
	defaultCouchDBUser      string
	defaultCouchDBPass      string
	nodeExporterPort        int
	couchdbNodeExporterPort int
	defaultPollIntervalMS   int
	stressPollInterval    time.Duration

	mu     sync.RWMutex
	active map[string]*activeRun
}

// New creates a new Orchestrator Service configured for CassandraDB (and optionally CouchDB via ConfigureCouchDB).
func New(
	repo storage.Repository,
	cassandraStress StressClient,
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
		repo:                    repo,
		cassandraStress:         cassandraStress,
		collector:               collector,
		couchdbCollector:        collector,
		defaultCassandraNodes:   append([]string(nil), defaultCassandraNodes...),
		defaultCouchDBPort:      5984,
		nodeExporterPort:        nodeExporterPort,
		couchdbNodeExporterPort: nodeExporterPort,
		defaultPollIntervalMS:   defaultPollIntervalMS,
		stressPollInterval:      stressPollInterval,
		active:                  make(map[string]*activeRun),
	}
}

// ConfigureCouchDB enables CouchDB benchmarking on this orchestrator service.
func (s *Service) ConfigureCouchDB(cfg CouchDBConfig) {
	s.couchdbStress = cfg.StressClient
	if cfg.MetricsCollector != nil {
		s.couchdbCollector = cfg.MetricsCollector
	}
	s.defaultCouchDBNodes = append([]string(nil), cfg.DefaultNodes...)
	if cfg.DefaultPort > 0 {
		s.defaultCouchDBPort = cfg.DefaultPort
	} else {
		s.defaultCouchDBPort = 5984
	}
	if cfg.NodeExporterPort > 0 {
		s.couchdbNodeExporterPort = cfg.NodeExporterPort
	} else {
		s.couchdbNodeExporterPort = s.nodeExporterPort
	}
	s.defaultCouchDBUser = cfg.DefaultUsername
	s.defaultCouchDBPass = cfg.DefaultPassword
}

// StartBenchmark validates the request, persists a pending run, and launches async execution.
func (s *Service) StartBenchmark(ctx context.Context, req models.BenchmarkRequest) (models.BenchmarkRun, error) {
	if strings.TrimSpace(req.Name) == "" {
		return models.BenchmarkRun{}, errors.New("name is required")
	}

	targetDB, err := normalizeTargetDB(req.TargetDB)
	if err != nil {
		return models.BenchmarkRun{}, err
	}
	req.TargetDB = string(targetDB)

	op := strings.ToLower(strings.TrimSpace(req.Operation))
	var (
		client StressClient
		nodes  []string
	)

	switch targetDB {
	case models.TargetDBCassandra:
		switch op {
		case "write", "read", "mixed", "user", "counter_write", "counter_read":
		default:
			return models.BenchmarkRun{}, fmt.Errorf("invalid cassandra operation %q (allowed: write, read, mixed, user, counter_write, counter_read)", req.Operation)
		}
		if s.cassandraStress == nil {
			return models.BenchmarkRun{}, errors.New("cassandra stress runner is not configured (set STRESS_RUNNER_URL)")
		}
		client = s.cassandraStress
		nodes = firstNonEmpty(req.Nodes, req.CassandraNodes, s.defaultCassandraNodes)
		if len(nodes) == 0 {
			return models.BenchmarkRun{}, errors.New("cassandra_nodes is required (or set DEFAULT_CASSANDRA_NODES)")
		}
		req.CassandraNodes = nodes
		req.Nodes = nodes

	case models.TargetDBCouchDB:
		switch op {
		case "write", "read", "mixed", "bulk_write", "custom":
		default:
			return models.BenchmarkRun{}, fmt.Errorf("invalid couchdb operation %q (allowed: write, read, mixed, bulk_write, custom)", req.Operation)
		}
		if s.couchdbStress == nil {
			return models.BenchmarkRun{}, errors.New("couchdb stress runner is not configured (set COUCHDB_STRESS_RUNNER_URL)")
		}
		client = s.couchdbStress
		nodes = firstNonEmpty(req.Nodes, req.CouchDBNodes, s.defaultCouchDBNodes)
		if len(nodes) == 0 {
			return models.BenchmarkRun{}, errors.New("couchdb_nodes is required (or set DEFAULT_COUCHDB_NODES)")
		}
		req.CouchDBNodes = nodes
		req.Nodes = nodes

		// Apply default CouchDB port and credentials when not overridden in the request
		if req.Port <= 0 && req.CouchDBPort <= 0 {
			req.CouchDBPort = s.defaultCouchDBPort
		}
		if strings.TrimSpace(req.Username) == "" && s.defaultCouchDBUser != "" {
			req.Username = s.defaultCouchDBUser
			if req.Password == "" {
				req.Password = s.defaultCouchDBPass
			}
		}
		if strings.TrimSpace(req.Database) == "" {
			req.Database = "bench_db"
		}
	}

	req.Operation = op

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
		TargetDB:              targetDB,
		Status:                models.RunStatusPending,
		Operation:             req.Operation,
		TargetNodes:           append([]string(nil), nodes...),
		CassandraNodes:        append([]string(nil), nodes...),
		StressConfig:          cfgJSON,
		MetricsPollIntervalMS: pollMS,
		CreatedAt:             time.Now().UTC(),
	}

	if err := s.repo.CreateRun(ctx, run); err != nil {
		return models.BenchmarkRun{}, fmt.Errorf("persist pending run: %w", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	s.active[run.ID] = &activeRun{cancel: cancel, targetDB: targetDB}
	s.mu.Unlock()

	go s.executeRun(runCtx, run, req, client)

	return run, nil
}

func (s *Service) executeRun(ctx context.Context, run models.BenchmarkRun, req models.BenchmarkRequest, client StressClient) {
	defer func() {
		s.mu.Lock()
		delete(s.active, run.ID)
		s.mu.Unlock()
	}()

	startedAt := time.Now().UTC()

	// 1. Prime CPU counters across all target database nodes BEFORE stress begins
	activeCollector := s.collector
	if run.TargetDB == models.TargetDBCouchDB && s.couchdbCollector != nil {
		activeCollector = s.couchdbCollector
	}
	sess := activeCollector.NewSession(run.ID, run.TargetNodes)
	primeCtx, primeCancel := context.WithTimeout(ctx, 5*time.Second)
	sess.Prime(primeCtx)
	primeCancel()

	// 2. Build engine-specific stress request (keeping JSON clean for each runner's DisallowUnknownFields)
	var stressReq stressclient.RunRequest
	if run.TargetDB == models.TargetDBCouchDB {
		port := req.Port
		if port <= 0 {
			port = req.CouchDBPort
		}
		stressReq = stressclient.RunRequest{
			RunID:             run.ID,
			Operation:         req.Operation,
			Nodes:             run.TargetNodes,
			Port:              port,
			Operations:        req.Operations,
			Duration:          req.Duration,
			Threads:           req.Threads,
			FixedRate:         req.FixedRate,
			ReplicationFactor: req.ReplicationFactor,
			Database:          req.Database,
			Shards:            req.Shards,
			DocSizeBytes:      req.DocSizeBytes,
			BatchSize:         req.BatchSize,
			KeyPopulation:     req.KeyPopulation,
			RecreateDB:        req.RecreateDB,
			MixedRatio:        req.MixedRatio,
			Script:            req.Script,
			Username:          req.Username,
			Password:          req.Password,
			ExtraArgs:         req.ExtraArgs,
		}
	} else {
		port := req.Port
		if port <= 0 {
			port = req.CQLPort
		}
		stressReq = stressclient.RunRequest{
			RunID:             run.ID,
			Operation:         req.Operation,
			Nodes:             run.TargetNodes,
			Port:              port,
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
	}

	job, err := client.StartJob(ctx, stressReq)
	if err != nil {
		log.Printf("run=%s target=%s failed to start stress job: %v", run.ID, run.TargetDB, err)
		errStr := fmt.Sprintf("failed to start %s stress job: %v", run.TargetDB, err)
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

	// 3. Collect CPU & RAM metrics from all target nodes concurrently while the stress runner executes
	metricsCtx, stopMetrics := context.WithCancel(context.Background())
	var (
		metricsMu    sync.Mutex
		collected    []models.NodeMetricSample
		metricsWG    sync.WaitGroup
		pollInterval = time.Duration(run.MetricsPollIntervalMS) * time.Millisecond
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
	finalJob, finalStatus, errMsg := s.waitForStressJob(ctx, client, run.TargetDB, job.ID)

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
		log.Printf("run=%s target=%s ERROR persisting results to postgres: %v", run.ID, run.TargetDB, err)
		return
	}

	log.Printf("run=%s target=%s finished status=%s duration=%.2fs metric_samples=%d", run.ID, run.TargetDB, finalStatus, durationSec, len(collected))
}

func (s *Service) waitForStressJob(ctx context.Context, client StressClient, targetDB models.TargetDB, jobID string) (stressclient.JobResponse, models.RunStatus, *string) {
	ticker := time.NewTicker(s.stressPollInterval)
	defer ticker.Stop()

	consecutiveErrs := 0
	const maxConsecutiveErrs = 10

	for {
		select {
		case <-ctx.Done():
			cancelCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = client.CancelJob(cancelCtx, jobID)
			job, _ := client.GetJob(cancelCtx, jobID)
			cancel()
			msg := "benchmark run cancelled by user"
			return job, models.RunStatusCancelled, &msg

		case <-ticker.C:
			pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			job, err := client.GetJob(pollCtx, jobID)
			cancel()
			if err != nil {
				consecutiveErrs++
				log.Printf("warning: polling %s stress job=%s failed (%d/%d): %v", targetDB, jobID, consecutiveErrs, maxConsecutiveErrs, err)
				if consecutiveErrs >= maxConsecutiveErrs {
					msg := fmt.Sprintf("lost contact with %s stress runner after %d attempts: %v", targetDB, consecutiveErrs, err)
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

// DefaultCouchDBNodes returns the configured CouchDB cluster node hosts.
func (s *Service) DefaultCouchDBNodes() []string {
	return append([]string(nil), s.defaultCouchDBNodes...)
}

// NodeExporterTarget formats a database node host into a host:port target for Prometheus scraping.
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

// PrometheusTargets returns configured Cassandra and/or CouchDB nodes as Prometheus HTTP SD target groups.
// Optional targetFilter accepts "", "all", "cassandra", or "couchdb".
func (s *Service) PrometheusTargets(targetFilter string) []PrometheusTargetGroup {
	filter := strings.ToLower(strings.TrimSpace(targetFilter))
	groups := make([]PrometheusTargetGroup, 0, len(s.defaultCassandraNodes)+len(s.defaultCouchDBNodes))

	if filter == "" || filter == "all" || filter == "cassandra" {
		for i, node := range s.defaultCassandraNodes {
			target := NodeExporterTarget(node, s.nodeExporterPort)
			groups = append(groups, PrometheusTargetGroup{
				Targets: []string{target},
				Labels: map[string]string{
					"cluster":   "cassandra-ring",
					"db_type":   "cassandra",
					"node_name": fmt.Sprintf("cassandra-node-%d", i+1),
					"node_host": node,
				},
			})
		}
	}

	if filter == "" || filter == "all" || filter == "couchdb" {
		couchPort := s.couchdbNodeExporterPort
		if couchPort <= 0 {
			couchPort = s.nodeExporterPort
		}
		for i, node := range s.defaultCouchDBNodes {
			target := NodeExporterTarget(node, couchPort)
			groups = append(groups, PrometheusTargetGroup{
				Targets: []string{target},
				Labels: map[string]string{
					"cluster":   "couchdb-cluster",
					"db_type":   "couchdb",
					"node_name": fmt.Sprintf("couchdb-node-%d", i+1),
					"node_host": node,
				},
			})
		}
	}

	return groups
}

// GetRunDetail fetches a benchmark run, stress metrics, and per-node CPU/RAM summary from Postgres.
func (s *Service) GetRunDetail(ctx context.Context, runID string) (models.BenchmarkDetail, error) {
	return s.repo.GetRunDetail(ctx, runID)
}

// ListRuns lists recent benchmark runs, optionally filtered by targetDB ("cassandra", "couchdb", or "").
func (s *Service) ListRuns(ctx context.Context, limit, offset int, targetDB string) ([]models.BenchmarkRun, error) {
	return s.repo.ListRuns(ctx, limit, offset, targetDB)
}

// GetRunMetrics fetches raw time-series CPU & RAM metrics for a run.
func (s *Service) GetRunMetrics(ctx context.Context, runID, nodeHost string) ([]models.NodeMetricSample, error) {
	return s.repo.GetRunMetrics(ctx, runID, nodeHost)
}

// LiveNodeMetrics probes the requested (or default for target) database nodes right now via node_exporter.
// target accepts "", "cassandra", "couchdb", or "all".
func (s *Service) LiveNodeMetrics(ctx context.Context, target string, nodes []string) []models.NodeMetricSample {
	t := strings.ToLower(strings.TrimSpace(target))
	couchCollector := s.couchdbCollector
	if couchCollector == nil {
		couchCollector = s.collector
	}

	if len(nodes) > 0 {
		if t == "couchdb" {
			return couchCollector.LiveSnapshot(ctx, nodes, 500*time.Millisecond)
		}
		return s.collector.LiveSnapshot(ctx, nodes, 500*time.Millisecond)
	}

	switch t {
	case "couchdb":
		if len(s.defaultCouchDBNodes) == 0 {
			return nil
		}
		return couchCollector.LiveSnapshot(ctx, s.defaultCouchDBNodes, 500*time.Millisecond)
	case "all":
		var (
			wg          sync.WaitGroup
			cassSamples []models.NodeMetricSample
			couchSamples []models.NodeMetricSample
		)
		if len(s.defaultCassandraNodes) > 0 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cassSamples = s.collector.LiveSnapshot(ctx, s.defaultCassandraNodes, 500*time.Millisecond)
			}()
		}
		if len(s.defaultCouchDBNodes) > 0 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				couchSamples = couchCollector.LiveSnapshot(ctx, s.defaultCouchDBNodes, 500*time.Millisecond)
			}()
		}
		wg.Wait()
		return append(cassSamples, couchSamples...)
	default:
		if len(s.defaultCassandraNodes) == 0 {
			return nil
		}
		return s.collector.LiveSnapshot(ctx, s.defaultCassandraNodes, 500*time.Millisecond)
	}
}

// Health checks PostgreSQL and the configured stress runners (cassandra_stress and couchdb_stress).
// Optional target ("cassandra" or "couchdb") scopes the overall status to PostgreSQL + that runner.
func (s *Service) Health(ctx context.Context, target string) map[string]any {
	pgStatus := "ok"
	if err := s.repo.Ping(ctx); err != nil {
		pgStatus = "error: " + err.Error()
	}

	cassandraStatus := "not_configured"
	if s.cassandraStress != nil {
		cassandraStatus = "ok"
		if err := s.cassandraStress.Health(ctx); err != nil {
			cassandraStatus = "error: " + err.Error()
		}
	}

	couchdbStatus := "not_configured"
	if s.couchdbStress != nil {
		couchdbStatus = "ok"
		if err := s.couchdbStress.Health(ctx); err != nil {
			couchdbStatus = "error: " + err.Error()
		}
	}

	overall := "ok"
	if pgStatus != "ok" {
		overall = "degraded"
	} else {
		switch strings.ToLower(strings.TrimSpace(target)) {
		case "cassandra":
			if cassandraStatus != "ok" {
				overall = "degraded"
			}
		case "couchdb":
			if couchdbStatus != "ok" {
				overall = "degraded"
			}
		default:
			// Healthy as long as at least one configured runner is ok (or none fail when only one is active)
			anyOK := cassandraStatus == "ok" || couchdbStatus == "ok"
			if !anyOK {
				overall = "degraded"
			}
		}
	}

	return map[string]any{
		"status":                  overall,
		"postgres":                pgStatus,
		"cassandra_stress_runner": cassandraStatus,
		"couchdb_stress_runner":   couchdbStatus,
		"active_benchmarks":       s.ActiveRunCount(),
		"default_cassandra_nodes": s.defaultCassandraNodes,
		"default_couchdb_nodes":   s.defaultCouchDBNodes,
	}
}

func normalizeTargetDB(raw string) (models.TargetDB, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "cassandra", "cassandradb":
		return models.TargetDBCassandra, nil
	case "couchdb", "couch":
		return models.TargetDBCouchDB, nil
	default:
		return "", fmt.Errorf("invalid target_db %q (allowed: cassandra, couchdb)", raw)
	}
}

func firstNonEmpty(lists ...[]string) []string {
	for _, list := range lists {
		if len(list) == 0 {
			continue
		}
		out := make([]string, 0, len(list))
		for _, item := range list {
			item = strings.TrimSpace(item)
			if item != "" {
				out = append(out, item)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return nil
}

func newUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
