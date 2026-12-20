package orchestrator

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cassandra-benchmark/orchestrator/internal/metrics"
	"github.com/cassandra-benchmark/orchestrator/internal/models"
	"github.com/cassandra-benchmark/orchestrator/internal/storage"
	"github.com/cassandra-benchmark/orchestrator/internal/stressclient"
)

type fakeRepo struct {
	mu      sync.Mutex
	runs    map[string]models.BenchmarkRun
	results map[string]*models.StressResult
	metrics map[string][]models.NodeMetricSample
	doneCh  chan struct{}
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{
		runs:    make(map[string]models.BenchmarkRun),
		results: make(map[string]*models.StressResult),
		metrics: make(map[string][]models.NodeMetricSample),
		doneCh:  make(chan struct{}),
	}
}

func (f *fakeRepo) Ping(context.Context) error { return nil }

func (f *fakeRepo) CreateRun(_ context.Context, run models.BenchmarkRun) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs[run.ID] = run
	return nil
}

func (f *fakeRepo) MarkRunStarted(_ context.Context, runID, stressCommand string, startedAt time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r := f.runs[runID]
	r.Status = models.RunStatusRunning
	r.StressCommand = stressCommand
	r.StartedAt = &startedAt
	f.runs[runID] = r
	return nil
}

func (f *fakeRepo) SaveRunCompletion(
	_ context.Context,
	runID string,
	status models.RunStatus,
	finishedAt time.Time,
	durationSeconds float64,
	errorMessage *string,
	stressResult *models.StressResult,
	samples []models.NodeMetricSample,
) error {
	f.mu.Lock()
	r := f.runs[runID]
	r.Status = status
	r.FinishedAt = &finishedAt
	r.DurationSeconds = &durationSeconds
	r.ErrorMessage = errorMessage
	f.runs[runID] = r
	f.results[runID] = stressResult
	f.metrics[runID] = append([]models.NodeMetricSample(nil), samples...)
	f.mu.Unlock()
	close(f.doneCh)
	return nil
}

func (f *fakeRepo) GetRunDetail(_ context.Context, runID string) (models.BenchmarkDetail, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.runs[runID]
	if !ok {
		return models.BenchmarkDetail{}, storage.ErrNotFound
	}
	return models.BenchmarkDetail{Run: r, StressResult: f.results[runID]}, nil
}

func (f *fakeRepo) ListRuns(_ context.Context, _, _ int, _ string) ([]models.BenchmarkRun, error) {
	return nil, nil
}

func (f *fakeRepo) GetRunMetrics(_ context.Context, runID, _ string) ([]models.NodeMetricSample, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.metrics[runID], nil
}

type fakeStressClient struct {
	polls     atomic.Int32
	lastReq   stressclient.RunRequest
	healthErr error
	mu        sync.Mutex
}

func (f *fakeStressClient) Health(context.Context) error { return f.healthErr }

func (f *fakeStressClient) StartJob(_ context.Context, req stressclient.RunRequest) (stressclient.JobResponse, error) {
	f.mu.Lock()
	f.lastReq = req
	f.mu.Unlock()
	return stressclient.JobResponse{
		ID:        "job-123",
		RunID:     req.RunID,
		Status:    "running",
		Command:   "stress-cmd " + req.Operation,
		StartedAt: time.Now().UTC(),
	}, nil
}

func (f *fakeStressClient) GetJob(_ context.Context, jobID string) (stressclient.JobResponse, error) {
	if f.polls.Add(1) < 2 {
		return stressclient.JobResponse{ID: jobID, Status: "running"}, nil
	}
	now := time.Now().UTC()
	return stressclient.JobResponse{
		ID:              jobID,
		Status:          "completed",
		FinishedAt:      &now,
		DurationSeconds: 1.2,
		Metrics: &stressclient.StressMetrics{
			OpRate:          15000,
			LatencyMeanMS:   2.1,
			LatencyP99MS:    9.8,
			TotalOperations: 18000,
		},
		RawOutput: "Results:\nOp rate : 15,000 op/s",
	}, nil
}

func (f *fakeStressClient) CancelJob(context.Context, string) error { return nil }

func TestOrchestratorEndToEndFlow(t *testing.T) {
	// Spin up 3 fake Cassandra node_exporter servers
	var servers []*httptest.Server
	var nodes []string
	for i := 0; i < 3; i++ {
		var counter atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := counter.Add(1)
			fmt.Fprintf(w, "node_cpu_seconds_total{cpu=\"0\",mode=\"idle\"} %d.0\n", n*2)
			fmt.Fprintf(w, "node_cpu_seconds_total{cpu=\"0\",mode=\"user\"} %d.0\n", n*8)
			fmt.Fprintln(w, "node_memory_MemTotal_bytes 8589934592")
			fmt.Fprintln(w, "node_memory_MemAvailable_bytes 2147483648")
			fmt.Fprintln(w, "node_load1 1.50")
		}))
		defer srv.Close()
		servers = append(servers, srv)
		nodes = append(nodes, srv.URL)
	}

	repo := newFakeRepo()
	stress := &fakeStressClient{}
	collector := metrics.NewCollector(9100, 2*time.Second)

	svc := New(repo, stress, collector, nodes, 9100, 250, 500*time.Millisecond)

	run, err := svc.StartBenchmark(context.Background(), models.BenchmarkRequest{
		Name:      "3-node write test",
		Operation: "write",
		Duration:  "2s",
		Threads:   16,
	})
	if err != nil {
		t.Fatalf("StartBenchmark failed: %v", err)
	}
	if run.TargetDB != models.TargetDBCassandra {
		t.Fatalf("expected TargetDB=cassandra, got %q", run.TargetDB)
	}

	select {
	case <-repo.doneCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for benchmark run completion")
	}

	detail, err := repo.GetRunDetail(context.Background(), run.ID)
	if err != nil {
		t.Fatalf("GetRunDetail: %v", err)
	}
	if detail.Run.Status != models.RunStatusCompleted {
		t.Fatalf("expected status completed, got %s", detail.Run.Status)
	}
	if detail.StressResult == nil || detail.StressResult.OpRate != 15000 {
		t.Fatalf("unexpected stress result: %+v", detail.StressResult)
	}

	samples, _ := repo.GetRunMetrics(context.Background(), run.ID, "")
	if len(samples) < 3 {
		t.Fatalf("expected at least 3 node metric samples (one per Cassandra node), got %d", len(samples))
	}

	seenNodes := make(map[string]bool)
	for _, s := range samples {
		seenNodes[s.NodeHost] = true
		if s.ScrapeError != nil {
			t.Errorf("unexpected scrape error on %s: %s", s.NodeHost, *s.ScrapeError)
		}
		if s.RAMUsagePercent != 75.0 {
			t.Errorf("node %s RAMUsagePercent = %.2f, want 75.00", s.NodeHost, s.RAMUsagePercent)
		}
	}
	if len(seenNodes) != 3 {
		t.Errorf("expected metrics from all 3 Cassandra nodes, got %d", len(seenNodes))
	}
}

func TestOrchestratorCouchDBFlowAndScrubbing(t *testing.T) {
	var nodes []string
	for i := 0; i < 3; i++ {
		var counter atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := counter.Add(1)
			fmt.Fprintf(w, "node_cpu_seconds_total{cpu=\"0\",mode=\"idle\"} %d.0\n", n*5)
			fmt.Fprintf(w, "node_cpu_seconds_total{cpu=\"0\",mode=\"user\"} %d.0\n", n*5)
			fmt.Fprintln(w, "node_memory_MemTotal_bytes 4294967296")
			fmt.Fprintln(w, "node_memory_MemAvailable_bytes 2147483648")
			fmt.Fprintln(w, "node_load1 0.80")
		}))
		defer srv.Close()
		nodes = append(nodes, srv.URL)
	}

	repo := newFakeRepo()
	cassStress := &fakeStressClient{}
	couchStress := &fakeStressClient{}
	collector := metrics.NewCollector(9100, 2*time.Second)

	svc := New(repo, cassStress, collector, []string{"10.0.1.41"}, 9100, 250, 500*time.Millisecond)
	svc.ConfigureCouchDB(CouchDBConfig{
		StressClient:    couchStress,
		DefaultNodes:    nodes,
		DefaultPort:     5984,
		DefaultUsername: "admin",
		DefaultPassword: "top-secret-password",
	})

	run, err := svc.StartBenchmark(context.Background(), models.BenchmarkRequest{
		Name:       "3-node couchdb write",
		TargetDB:   "couchdb",
		Operation:  "write",
		Operations: 10000,
		Threads:    32,
	})
	if err != nil {
		t.Fatalf("StartBenchmark couchdb failed: %v", err)
	}
	if run.TargetDB != models.TargetDBCouchDB {
		t.Fatalf("expected TargetDB=couchdb, got %q", run.TargetDB)
	}
	if strings.Contains(string(run.StressConfig), "top-secret-password") {
		t.Fatalf("couchdb password leaked into stored stress_config: %s", string(run.StressConfig))
	}

	select {
	case <-repo.doneCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for couchdb benchmark run completion")
	}

	couchStress.mu.Lock()
	sentReq := couchStress.lastReq
	couchStress.mu.Unlock()
	if sentReq.Username != "admin" || sentReq.Password != "top-secret-password" {
		t.Errorf("expected default CouchDB credentials forwarded to runner, got user=%q", sentReq.Username)
	}
	if sentReq.Database != "bench_db" || sentReq.Port != 5984 {
		t.Errorf("expected database=bench_db port=5984, got db=%q port=%d", sentReq.Database, sentReq.Port)
	}
	if sentReq.ConsistencyLevel != "" || sentReq.Keyspace != "" {
		t.Errorf("cassandra-only fields must not be sent to couchdb runner: %+v", sentReq)
	}

	samples, _ := repo.GetRunMetrics(context.Background(), run.ID, "")
	if len(samples) < 3 {
		t.Fatalf("expected at least 3 CouchDB node metric samples, got %d", len(samples))
	}
	seenNodes := make(map[string]bool)
	for _, s := range samples {
		seenNodes[s.NodeHost] = true
		if s.ScrapeError != nil {
			t.Errorf("unexpected scrape error on %s: %s", s.NodeHost, *s.ScrapeError)
		}
		if s.RAMUsagePercent != 50.0 {
			t.Errorf("node %s RAMUsagePercent = %.2f, want 50.00", s.NodeHost, s.RAMUsagePercent)
		}
	}
	if len(seenNodes) != 3 {
		t.Errorf("expected metrics from all 3 CouchDB nodes, got %d", len(seenNodes))
	}
}

func TestPrometheusTargetsMultiDB(t *testing.T) {
	svc := New(newFakeRepo(), &fakeStressClient{}, metrics.NewCollector(9100, time.Second),
		[]string{"10.0.1.41", "10.0.1.42", "10.0.1.43:9200"}, 9100, 1000, time.Second)
	svc.ConfigureCouchDB(CouchDBConfig{
		StressClient:     &fakeStressClient{},
		DefaultNodes:     []string{"10.0.1.51", "10.0.1.52", "10.0.1.53"},
		NodeExporterPort: 9201,
	})

	allGroups := svc.PrometheusTargets("")
	if len(allGroups) != 6 {
		t.Fatalf("expected 6 target groups (3 cassandra + 3 couchdb), got %d", len(allGroups))
	}

	cassGroups := svc.PrometheusTargets("cassandra")
	if len(cassGroups) != 3 {
		t.Fatalf("expected 3 cassandra groups, got %d", len(cassGroups))
	}
	wantCass := []string{"10.0.1.41:9100", "10.0.1.42:9100", "10.0.1.43:9200"}
	for i, want := range wantCass {
		if len(cassGroups[i].Targets) != 1 || cassGroups[i].Targets[0] != want {
			t.Errorf("cassandra group %d target = %v, want [%s]", i, cassGroups[i].Targets, want)
		}
		if cassGroups[i].Labels["node_name"] != fmt.Sprintf("cassandra-node-%d", i+1) {
			t.Errorf("cassandra group %d node_name = %q", i, cassGroups[i].Labels["node_name"])
		}
	}

	couchGroups := svc.PrometheusTargets("couchdb")
	if len(couchGroups) != 3 {
		t.Fatalf("expected 3 couchdb groups, got %d", len(couchGroups))
	}
	if couchGroups[0].Targets[0] != "10.0.1.51:9201" {
		t.Errorf("expected couchdb node exporter target 10.0.1.51:9201, got %v", couchGroups[0].Targets)
	}
	if couchGroups[0].Labels["cluster"] != "couchdb-cluster" || couchGroups[0].Labels["node_name"] != "couchdb-node-1" {
		t.Errorf("unexpected couchdb labels: %+v", couchGroups[0].Labels)
	}
}

func TestHealthScopedByTarget(t *testing.T) {
	cass := &fakeStressClient{healthErr: fmt.Errorf("cassandra runner offline")}
	couch := &fakeStressClient{}

	svc := New(newFakeRepo(), cass, metrics.NewCollector(9100, time.Second), nil, 9100, 1000, time.Second)
	svc.ConfigureCouchDB(CouchDBConfig{StressClient: couch, DefaultNodes: []string{"10.0.1.51"}})

	hCouch := svc.Health(context.Background(), "couchdb")
	if hCouch["status"] != "ok" {
		t.Errorf("expected health?target=couchdb to be ok when couchdb runner is up, got %+v", hCouch)
	}

	hCass := svc.Health(context.Background(), "cassandra")
	if hCass["status"] != "degraded" {
		t.Errorf("expected health?target=cassandra to be degraded when cassandra runner is down, got %+v", hCass)
	}
}
