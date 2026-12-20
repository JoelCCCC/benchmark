package runner

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cassandra-benchmark/couchdb-stress-runner/internal/parser"
)

// JobStatus represents the lifecycle state of a k6 CouchDB benchmark job.
type JobStatus string

const (
	StatusRunning   JobStatus = "running"
	StatusCompleted JobStatus = "completed"
	StatusFailed    JobStatus = "failed"
	StatusCancelled JobStatus = "cancelled"
)

// RunRequest defines parameters for launching a Grafana k6 CouchDB benchmark job.
// JSON field names intentionally mirror the orchestrator's stressclient.RunRequest contract.
type RunRequest struct {
	RunID             string   `json:"run_id,omitempty"`
	Operation         string   `json:"operation"`                    // write, read, mixed, bulk_write, custom
	Nodes             []string `json:"nodes"`                        // CouchDB node IPs/hostnames or full URLs
	Port              int      `json:"port,omitempty"`               // CouchDB HTTP port (default 5984)
	Operations        int64    `json:"operations,omitempty"`         // Total iterations (shared-iterations)
	Duration          string   `json:"duration,omitempty"`           // e.g. "60s" (constant-vus)
	Threads           int      `json:"threads,omitempty"`            // k6 VUs (default 16)
	FixedRate         string   `json:"fixed_rate,omitempty"`         // e.g. "1000/s" (constant-arrival-rate)
	ReplicationFactor int      `json:"replication_factor,omitempty"` // CouchDB n= parameter (default 3)
	Database          string   `json:"database,omitempty"`           // CouchDB database name (default "bench_db")
	Shards            int      `json:"shards,omitempty"`             // Optional CouchDB q= parameter
	DocSizeBytes      int      `json:"doc_size_bytes,omitempty"`     // Document payload size in bytes (default 512)
	BatchSize         int      `json:"batch_size,omitempty"`         // Docs per _bulk_docs call (default 50)
	KeyPopulation     int64    `json:"key_population,omitempty"`     // Key range 1..N for read/mixed (default 100000)
	RecreateDB        *bool    `json:"recreate_db,omitempty"`        // Drop & recreate DB before write/bulk_write
	MixedRatio        string   `json:"mixed_ratio,omitempty"`        // e.g. "ratio(write=1,read=3)"
	Script            string   `json:"script,omitempty"`             // Optional custom k6 script filename in scripts dir
	Username          string   `json:"username,omitempty"`
	Password          string   `json:"password,omitempty"`
	ExtraArgs         []string `json:"extra_args,omitempty"`
}

// Job holds the state and output of a single k6 CouchDB stress execution.
type Job struct {
	ID              string                `json:"id"`
	RunID           string                `json:"run_id,omitempty"`
	Status          JobStatus             `json:"status"`
	Command         string                `json:"command"`
	StartedAt       time.Time             `json:"started_at"`
	FinishedAt      *time.Time            `json:"finished_at,omitempty"`
	DurationSeconds float64               `json:"duration_seconds"`
	ExitCode        int                   `json:"exit_code"`
	Metrics         *parser.StressMetrics `json:"metrics,omitempty"`
	RawOutput       string                `json:"raw_output,omitempty"`
	Error           string                `json:"error,omitempty"`

	cancel context.CancelFunc
}

// Manager coordinates k6 CouchDB benchmark job lifecycles.
type Manager struct {
	k6Bin             string
	scriptsDir        string
	maxConcurrentJobs int
	httpClient        *http.Client

	mu         sync.RWMutex
	jobs       map[string]*Job
	activeJobs int
}

// NewManager creates a new CouchDB k6 stress runner manager.
func NewManager(k6Bin, scriptsDir string, maxConcurrentJobs int) *Manager {
	if maxConcurrentJobs <= 0 {
		maxConcurrentJobs = 1
	}
	return &Manager{
		k6Bin:             k6Bin,
		scriptsDir:        scriptsDir,
		maxConcurrentJobs: maxConcurrentJobs,
		httpClient:        &http.Client{Timeout: 15 * time.Second},
		jobs:              make(map[string]*Job),
	}
}

var allowedOperations = map[string]bool{
	"write":      true,
	"read":       true,
	"mixed":      true,
	"bulk_write": true,
	"custom":     true,
}

var (
	reWriteWeight = regexp.MustCompile(`(?i)write\s*=\s*(\d+)`)
	reReadWeight  = regexp.MustCompile(`(?i)read\s*=\s*(\d+)`)
	reRateDigits  = regexp.MustCompile(`(\d+)`)
	reSafeDBName  = regexp.MustCompile(`^[a-z][a-z0-9_$()+/-]*$`)
)

// ExecutionPlan holds the validated k6 invocation arguments, environment variables, and target info.
type ExecutionPlan struct {
	Operation   string
	NodeURLs    []string
	Database    string
	RF          int
	Shards      int
	RecreateDB  bool
	Username    string
	Password    string
	ScriptPath  string
	Args        []string
	Env         []string
	DisplayCmd  string
	SummaryFile string
}

// BuildPlan validates the RunRequest and produces the k6 command, env vars, and DB setup settings.
func (m *Manager) BuildPlan(req RunRequest, jobID string) (ExecutionPlan, error) {
	op := strings.ToLower(strings.TrimSpace(req.Operation))
	if !allowedOperations[op] {
		return ExecutionPlan{}, fmt.Errorf("unsupported operation %q (allowed: write, read, mixed, bulk_write, custom)", req.Operation)
	}
	if len(req.Nodes) == 0 {
		return ExecutionPlan{}, errors.New("at least one couchdb node is required")
	}

	port := req.Port
	if port <= 0 {
		port = 5984
	}
	nodeURLs := normalizeNodeURLs(req.Nodes, port)
	if len(nodeURLs) == 0 {
		return ExecutionPlan{}, errors.New("at least one non-empty couchdb node is required")
	}

	dbName := strings.TrimSpace(req.Database)
	if dbName == "" {
		dbName = "bench_db"
	}
	if !reSafeDBName.MatchString(dbName) {
		return ExecutionPlan{}, fmt.Errorf("invalid couchdb database name %q (must start with lowercase letter and match [a-z][a-z0-9_$()+/-]*)", dbName)
	}

	scriptName := "benchmark.js"
	if op == "custom" {
		if strings.TrimSpace(req.Script) == "" {
			return ExecutionPlan{}, errors.New("script filename is required for 'custom' operation")
		}
		scriptName = strings.TrimSpace(req.Script)
	} else if strings.TrimSpace(req.Script) != "" {
		scriptName = strings.TrimSpace(req.Script)
	}
	if strings.Contains(scriptName, "..") || strings.ContainsAny(scriptName, `/\`) {
		return ExecutionPlan{}, errors.New("script must be a plain filename inside the scripts directory")
	}
	scriptPath := filepath.Join(m.scriptsDir, scriptName)

	threads := req.Threads
	if threads <= 0 {
		threads = 16
	}
	dur := strings.TrimSpace(req.Duration)
	if dur == "" {
		dur = "30s"
	}
	docSize := req.DocSizeBytes
	if docSize <= 0 {
		docSize = 512
	}
	batchSize := req.BatchSize
	if batchSize <= 0 {
		batchSize = 50
	}
	keyPop := req.KeyPopulation
	if keyPop <= 0 {
		if req.Operations > 0 {
			if op == "bulk_write" {
				keyPop = req.Operations * int64(batchSize)
			} else {
				keyPop = req.Operations
			}
		} else {
			keyPop = 100000
		}
	}
	rf := req.ReplicationFactor
	if rf <= 0 {
		rf = 3
	}

	recreateDB := false
	if req.RecreateDB != nil {
		recreateDB = *req.RecreateDB
	} else if op == "write" || op == "bulk_write" {
		recreateDB = true
	}

	writeWeight, readWeight := parseMixedRatio(req.MixedRatio)
	fixedRate := parseFixedRate(req.FixedRate)

	summaryFile := filepath.Join(os.TempDir(), fmt.Sprintf("k6-summary-%s.json", jobID))

	args := []string{
		"run",
		"--no-color",
		"--summary-trend-stats=avg,min,med,max,p(90),p(95),p(99),p(99.9)",
		fmt.Sprintf("--summary-export=%s", summaryFile),
	}
	for _, extra := range req.ExtraArgs {
		extra = strings.TrimSpace(extra)
		if extra != "" {
			args = append(args, extra)
		}
	}
	args = append(args, scriptPath)

	runTag := jobID
	if runTag == "" {
		runTag = strconv.FormatInt(time.Now().Unix(), 10)
	}

	// Pass all CouchDB parameters and credentials via environment variables so passwords never appear in CLI args.
	env := []string{
		"COUCHDB_OPERATION=" + op,
		"COUCHDB_NODES=" + strings.Join(nodeURLs, ","),
		"COUCHDB_DATABASE=" + dbName,
		"COUCHDB_USERNAME=" + req.Username,
		"COUCHDB_PASSWORD=" + req.Password,
		fmt.Sprintf("COUCHDB_THREADS=%d", threads),
		fmt.Sprintf("COUCHDB_OPERATIONS=%d", req.Operations),
		"COUCHDB_DURATION=" + dur,
		fmt.Sprintf("COUCHDB_FIXED_RATE=%d", fixedRate),
		fmt.Sprintf("COUCHDB_DOC_SIZE_BYTES=%d", docSize),
		fmt.Sprintf("COUCHDB_BATCH_SIZE=%d", batchSize),
		fmt.Sprintf("COUCHDB_KEY_POPULATION=%d", keyPop),
		fmt.Sprintf("COUCHDB_MIXED_WRITE_WEIGHT=%d", writeWeight),
		fmt.Sprintf("COUCHDB_MIXED_READ_WEIGHT=%d", readWeight),
		"COUCHDB_RUN_TAG=" + runTag,
	}

	workloadDesc := fmt.Sprintf("duration=%s", dur)
	if fixedRate > 0 {
		workloadDesc = fmt.Sprintf("rate=%d/s, duration=%s", fixedRate, dur)
	} else if req.Operations > 0 {
		workloadDesc = fmt.Sprintf("ops=%d", req.Operations)
	}
	displayCmd := fmt.Sprintf("%s %s [op=%s db=%s nodes=%s vus=%d %s rf=%d]",
		m.k6Bin,
		strings.Join(args, " "),
		op,
		dbName,
		strings.Join(nodeURLs, ","),
		threads,
		workloadDesc,
		rf,
	)

	return ExecutionPlan{
		Operation:   op,
		NodeURLs:    nodeURLs,
		Database:    dbName,
		RF:          rf,
		Shards:      req.Shards,
		RecreateDB:  recreateDB,
		Username:    req.Username,
		Password:    req.Password,
		ScriptPath:  scriptPath,
		Args:        args,
		Env:         env,
		DisplayCmd:  displayCmd,
		SummaryFile: summaryFile,
	}, nil
}

// StartJob validates the request and starts an asynchronous k6 CouchDB benchmark job.
func (m *Manager) StartJob(req RunRequest) (Job, error) {
	jobID := generateID()
	plan, err := m.BuildPlan(req, jobID)
	if err != nil {
		return Job{}, err
	}

	m.mu.Lock()
	if m.activeJobs >= m.maxConcurrentJobs {
		m.mu.Unlock()
		return Job{}, fmt.Errorf("stress runner is busy (%d/%d concurrent jobs active)", m.activeJobs, m.maxConcurrentJobs)
	}

	ctx, cancel := context.WithCancel(context.Background())
	job := &Job{
		ID:        jobID,
		RunID:     req.RunID,
		Status:    StatusRunning,
		Command:   plan.DisplayCmd,
		StartedAt: time.Now().UTC(),
		cancel:    cancel,
	}
	m.jobs[jobID] = job
	m.activeJobs++
	snapshot := cloneJob(job)
	m.mu.Unlock()

	go m.execute(ctx, job, plan)

	return snapshot, nil
}

func (m *Manager) execute(ctx context.Context, job *Job, plan ExecutionPlan) {
	defer os.Remove(plan.SummaryFile)

	// Prepare or verify CouchDB database before launching k6 so auth/connectivity errors fail fast.
	if plan.Operation != "custom" {
		if err := m.prepareDatabase(ctx, plan); err != nil {
			m.finishWithError(job, err, -1, "")
			return
		}
	}

	cmd := exec.CommandContext(ctx, m.k6Bin, plan.Args...)
	cmd.Env = append(os.Environ(), plan.Env...)

	var combined bytes.Buffer
	cmd.Stdout = &combined
	cmd.Stderr = &combined

	err := cmd.Run()
	finished := time.Now().UTC()
	durationSec := finished.Sub(job.StartedAt).Seconds()
	rawOut := combined.String()

	var parsed parser.StressMetrics
	if summaryBytes, readErr := os.ReadFile(plan.SummaryFile); readErr == nil && len(summaryBytes) > 0 {
		if p, parseErr := parser.ParseSummaryJSON(summaryBytes, durationSec); parseErr == nil {
			parsed = p
		} else {
			parsed = parser.ParseStdout(rawOut, durationSec)
		}
	} else {
		parsed = parser.ParseStdout(rawOut, durationSec)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.activeJobs--
	job.FinishedAt = &finished
	job.DurationSeconds = durationSec
	job.RawOutput = rawOut
	job.Metrics = &parsed

	if errors.Is(ctx.Err(), context.Canceled) {
		job.Status = StatusCancelled
		job.ExitCode = -1
		job.Error = "job cancelled"
		return
	}

	if err != nil {
		job.Status = StatusFailed
		job.Error = err.Error()
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			job.ExitCode = exitErr.ExitCode()
		} else {
			job.ExitCode = -1
		}
		return
	}

	job.Status = StatusCompleted
	job.ExitCode = 0
}

func (m *Manager) finishWithError(job *Job, err error, exitCode int, rawOut string) {
	finished := time.Now().UTC()
	m.mu.Lock()
	defer m.mu.Unlock()

	m.activeJobs--
	job.FinishedAt = &finished
	job.DurationSeconds = finished.Sub(job.StartedAt).Seconds()
	job.RawOutput = rawOut
	job.ExitCode = exitCode
	if errors.Is(err, context.Canceled) {
		job.Status = StatusCancelled
		job.Error = "job cancelled"
		return
	}
	job.Status = StatusFailed
	job.Error = err.Error()
}

// prepareDatabase ensures the CouchDB database is ready (and credentials are valid) before k6 runs.
func (m *Manager) prepareDatabase(ctx context.Context, plan ExecutionPlan) error {
	baseURL := plan.NodeURLs[0]
	dbPath := fmt.Sprintf("%s/%s", baseURL, url.PathEscape(plan.Database))

	doReq := func(method, targetURL string) (int, string, error) {
		req, err := http.NewRequestWithContext(ctx, method, targetURL, nil)
		if err != nil {
			return 0, "", err
		}
		if plan.Username != "" {
			req.SetBasicAuth(plan.Username, plan.Password)
		}
		resp, err := m.httpClient.Do(req)
		if err != nil {
			return 0, "", err
		}
		defer resp.Body.Close()
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return resp.StatusCode, strings.TrimSpace(string(bodyBytes)), nil
	}

	if plan.Operation == "read" || plan.Operation == "mixed" {
		status, body, err := doReq(http.MethodHead, dbPath)
		if err != nil {
			return fmt.Errorf("connect to couchdb %s: %w", baseURL, err)
		}
		switch status {
		case http.StatusOK:
			return nil
		case http.StatusUnauthorized, http.StatusForbidden:
			return fmt.Errorf("couchdb authentication failed on %s (HTTP %d): check COUCHDB_USERNAME/COUCHDB_PASSWORD", baseURL, status)
		case http.StatusNotFound:
			return fmt.Errorf("couchdb database %q does not exist on %s (HTTP 404); run write phase first", plan.Database, baseURL)
		default:
			return fmt.Errorf("couchdb check failed on %s (HTTP %d): %s", baseURL, status, body)
		}
	}

	// Write or bulk_write: optionally drop existing database so sequential keys doc_1..doc_N start clean
	if plan.RecreateDB {
		status, body, err := doReq(http.MethodDelete, dbPath)
		if err != nil {
			return fmt.Errorf("connect to couchdb %s: %w", baseURL, err)
		}
		if status == http.StatusUnauthorized || status == http.StatusForbidden {
			return fmt.Errorf("couchdb authentication failed on %s (HTTP %d): check COUCHDB_USERNAME/COUCHDB_PASSWORD", baseURL, status)
		}
		if status != http.StatusOK && status != http.StatusAccepted && status != http.StatusNotFound {
			return fmt.Errorf("failed to reset couchdb database %q (HTTP %d): %s", plan.Database, status, body)
		}
	}

	params := url.Values{}
	if plan.RF > 0 {
		params.Set("n", strconv.Itoa(plan.RF))
	}
	if plan.Shards > 0 {
		params.Set("q", strconv.Itoa(plan.Shards))
	}
	createURL := dbPath
	if encoded := params.Encode(); encoded != "" {
		createURL += "?" + encoded
	}

	status, body, err := doReq(http.MethodPut, createURL)
	if err != nil {
		return fmt.Errorf("create couchdb database %q on %s: %w", plan.Database, baseURL, err)
	}
	switch status {
	case http.StatusCreated, http.StatusAccepted, http.StatusPreconditionFailed:
		// 201 Created, 202 Accepted, or 412 Already Exists are all valid
		return nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return fmt.Errorf("couchdb authentication failed on %s (HTTP %d): check COUCHDB_USERNAME/COUCHDB_PASSWORD", baseURL, status)
	default:
		return fmt.Errorf("failed to create couchdb database %q on %s (HTTP %d): %s", plan.Database, baseURL, status, body)
	}
}

// GetJob returns a copy of a job by ID.
func (m *Manager) GetJob(id string) (Job, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	job, ok := m.jobs[id]
	if !ok {
		return Job{}, false
	}
	return cloneJob(job), true
}

// CancelJob cancels a running job by ID.
func (m *Manager) CancelJob(id string) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.jobs[id]
	if !ok {
		return Job{}, fmt.Errorf("job %q not found", id)
	}
	if job.Status == StatusRunning && job.cancel != nil {
		job.cancel()
	}
	return cloneJob(job), nil
}

// ActiveCount returns the number of currently running jobs.
func (m *Manager) ActiveCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.activeJobs
}

// K6Bin returns the configured k6 binary path.
func (m *Manager) K6Bin() string {
	return m.k6Bin
}

func normalizeNodeURLs(nodes []string, defaultPort int) []string {
	out := make([]string, 0, len(nodes))
	for _, n := range nodes {
		n = strings.TrimSpace(n)
		if n == "" {
			continue
		}
		n = strings.TrimRight(n, "/")
		if strings.HasPrefix(n, "http://") || strings.HasPrefix(n, "https://") {
			out = append(out, n)
			continue
		}
		if strings.Contains(n, ":") {
			out = append(out, "http://"+n)
			continue
		}
		out = append(out, fmt.Sprintf("http://%s:%d", n, defaultPort))
	}
	return out
}

func parseMixedRatio(raw string) (int, int) {
	w, r := 1, 3
	if m := reWriteWeight.FindStringSubmatch(raw); len(m) == 2 {
		if v, err := strconv.Atoi(m[1]); err == nil {
			w = v
		}
	}
	if m := reReadWeight.FindStringSubmatch(raw); len(m) == 2 {
		if v, err := strconv.Atoi(m[1]); err == nil {
			r = v
		}
	}
	if w+r <= 0 {
		return 1, 3
	}
	return w, r
}

func parseFixedRate(raw string) int {
	m := reRateDigits.FindStringSubmatch(strings.TrimSpace(raw))
	if len(m) < 2 {
		return 0
	}
	v, _ := strconv.Atoi(m[1])
	return v
}

func cloneJob(j *Job) Job {
	cp := *j
	cp.cancel = nil
	if j.FinishedAt != nil {
		t := *j.FinishedAt
		cp.FinishedAt = &t
	}
	if j.Metrics != nil {
		m := *j.Metrics
		cp.Metrics = &m
	}
	return cp
}

func generateID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
