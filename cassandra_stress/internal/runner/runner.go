package runner

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/cassandra-benchmark/stress-runner/internal/parser"
)

// JobStatus represents the lifecycle state of a cassandra-stress job.
type JobStatus string

const (
	StatusRunning   JobStatus = "running"
	StatusCompleted JobStatus = "completed"
	StatusFailed    JobStatus = "failed"
	StatusCancelled JobStatus = "cancelled"
)

// RunRequest defines parameters for launching cassandra-stress.
type RunRequest struct {
	RunID             string   `json:"run_id,omitempty"`
	Operation         string   `json:"operation"`                    // write, read, mixed, user, counter_write, counter_read
	Nodes             []string `json:"nodes"`                        // Cassandra node IPs/hostnames
	Port              int      `json:"port,omitempty"`               // Native CQL port (default 9042)
	Operations        int64    `json:"operations,omitempty"`         // n=<count>
	Duration          string   `json:"duration,omitempty"`           // duration=60s (used if Operations <= 0)
	Threads           int      `json:"threads,omitempty"`            // -rate threads=<N>
	FixedRate         string   `json:"fixed_rate,omitempty"`         // e.g. "10000/s"
	ConsistencyLevel  string   `json:"consistency_level,omitempty"`  // e.g. LOCAL_ONE, QUORUM, LOCAL_QUORUM
	ReplicationFactor int      `json:"replication_factor,omitempty"` // -schema replication(factor=<N>)
	Keyspace          string   `json:"keyspace,omitempty"`           // keyspace=<name>
	MixedRatio        string   `json:"mixed_ratio,omitempty"`        // e.g. "ratio(write=1,read=1)"
	Profile           string   `json:"profile,omitempty"`            // YAML filename in profiles dir (for user op)
	ProfileOps        string   `json:"profile_ops,omitempty"`        // e.g. "ops(insert=1,read=1)"
	Username          string   `json:"username,omitempty"`
	Password          string   `json:"password,omitempty"`
	ExtraArgs         []string `json:"extra_args,omitempty"`
}

// Job holds the state and output of a single cassandra-stress execution.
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

// Manager coordinates cassandra-stress process lifecycles.
type Manager struct {
	stressBin         string
	profilesDir       string
	maxConcurrentJobs int

	mu         sync.RWMutex
	jobs       map[string]*Job
	activeJobs int
}

// NewManager creates a new stress runner manager.
func NewManager(stressBin, profilesDir string, maxConcurrentJobs int) *Manager {
	if maxConcurrentJobs <= 0 {
		maxConcurrentJobs = 1
	}
	return &Manager{
		stressBin:         stressBin,
		profilesDir:       profilesDir,
		maxConcurrentJobs: maxConcurrentJobs,
		jobs:              make(map[string]*Job),
	}
}

var allowedOperations = map[string]bool{
	"write":         true,
	"read":          true,
	"mixed":         true,
	"user":          true,
	"counter_write": true,
	"counter_read":  true,
}

// BuildArgs validates the RunRequest and builds the argument slice for cassandra-stress.
func (m *Manager) BuildArgs(req RunRequest) ([]string, error) {
	op := strings.ToLower(strings.TrimSpace(req.Operation))
	if !allowedOperations[op] {
		return nil, fmt.Errorf("unsupported operation %q (allowed: write, read, mixed, user, counter_write, counter_read)", req.Operation)
	}
	if len(req.Nodes) == 0 {
		return nil, errors.New("at least one cassandra node is required")
	}

	var cleanNodes []string
	for _, n := range req.Nodes {
		n = strings.TrimSpace(n)
		if n != "" {
			cleanNodes = append(cleanNodes, n)
		}
	}
	if len(cleanNodes) == 0 {
		return nil, errors.New("at least one non-empty cassandra node is required")
	}

	args := []string{op}

	// Operation-specific sub-options must immediately follow the command
	switch op {
	case "user":
		if strings.TrimSpace(req.Profile) == "" {
			return nil, errors.New("profile filename is required for 'user' operation")
		}
		if strings.Contains(req.Profile, "..") || strings.ContainsAny(req.Profile, `/\`) {
			return nil, errors.New("profile must be a plain filename inside the profiles directory")
		}
		profilePath := filepath.Join(m.profilesDir, req.Profile)
		args = append(args, fmt.Sprintf("profile=%s", profilePath))
		if ops := strings.TrimSpace(req.ProfileOps); ops != "" {
			args = append(args, ops)
		} else {
			args = append(args, "ops(insert=1)")
		}
	case "mixed":
		if ratio := strings.TrimSpace(req.MixedRatio); ratio != "" {
			args = append(args, ratio)
		} else {
			args = append(args, "ratio(write=1,read=1)")
		}
	}

	// Workload size: n=<operations> or duration=<duration>
	if req.Operations > 0 {
		args = append(args, fmt.Sprintf("n=%d", req.Operations))
	} else {
		dur := strings.TrimSpace(req.Duration)
		if dur == "" {
			dur = "30s"
		}
		args = append(args, fmt.Sprintf("duration=%s", dur))
	}

	if cl := strings.TrimSpace(req.ConsistencyLevel); cl != "" {
		args = append(args, fmt.Sprintf("cl=%s", strings.ToUpper(cl)))
	}

	// Nodes and port
	args = append(args, "-node", strings.Join(cleanNodes, ","))

	port := req.Port
	if port <= 0 {
		port = 9042
	}
	args = append(args, "-port", fmt.Sprintf("native=%d", port))

	// Rate / concurrency
	threads := req.Threads
	if threads <= 0 {
		threads = 16
	}
	rateSpec := []string{fmt.Sprintf("threads=%d", threads)}
	if fixed := strings.TrimSpace(req.FixedRate); fixed != "" {
		rateSpec = append(rateSpec, fmt.Sprintf("fixed=%s", fixed))
	}
	args = append(args, "-rate")
	args = append(args, rateSpec...)

	// Schema options (only applicable to built-in operations, not user profiles)
	if op != "user" && (req.ReplicationFactor > 0 || strings.TrimSpace(req.Keyspace) != "") {
		args = append(args, "-schema")
		if req.ReplicationFactor > 0 {
			args = append(args, fmt.Sprintf("replication(factor=%d)", req.ReplicationFactor))
		}
		if ks := strings.TrimSpace(req.Keyspace); ks != "" {
			args = append(args, fmt.Sprintf("keyspace=%s", ks))
		}
	}

	// Native CQL3 mode & optional auth
	modeArgs := []string{"-mode", "native", "cql3"}
	if strings.TrimSpace(req.Username) != "" {
		modeArgs = append(modeArgs, fmt.Sprintf("user=%s", req.Username))
		modeArgs = append(modeArgs, fmt.Sprintf("password=%s", req.Password))
	}
	args = append(args, modeArgs...)

	// Append any extra CLI arguments
	for _, extra := range req.ExtraArgs {
		extra = strings.TrimSpace(extra)
		if extra != "" {
			args = append(args, extra)
		}
	}

	return args, nil
}

// StartJob starts an asynchronous cassandra-stress execution and returns a snapshot of the Job.
func (m *Manager) StartJob(req RunRequest) (Job, error) {
	args, err := m.BuildArgs(req)
	if err != nil {
		return Job{}, err
	}

	m.mu.Lock()
	if m.activeJobs >= m.maxConcurrentJobs {
		m.mu.Unlock()
		return Job{}, fmt.Errorf("stress runner is busy (%d/%d concurrent jobs active)", m.activeJobs, m.maxConcurrentJobs)
	}

	jobID := generateID()
	ctx, cancel := context.WithCancel(context.Background())

	// Redact password when recording the display command
	displayCmd := formatDisplayCommand(m.stressBin, args)

	job := &Job{
		ID:        jobID,
		RunID:     req.RunID,
		Status:    StatusRunning,
		Command:   displayCmd,
		StartedAt: time.Now().UTC(),
		cancel:    cancel,
	}
	m.jobs[jobID] = job
	m.activeJobs++
	snapshot := cloneJob(job)
	m.mu.Unlock()

	go m.execute(ctx, job, args)

	return snapshot, nil
}

func (m *Manager) execute(ctx context.Context, job *Job, args []string) {
	cmd := exec.CommandContext(ctx, m.stressBin, args...)
	var combined bytes.Buffer
	cmd.Stdout = &combined
	cmd.Stderr = &combined

	err := cmd.Run()
	finished := time.Now().UTC()
	rawOut := combined.String()
	parsed := parser.ParseOutput(rawOut)

	m.mu.Lock()
	defer m.mu.Unlock()

	m.activeJobs--
	job.FinishedAt = &finished
	job.DurationSeconds = finished.Sub(job.StartedAt).Seconds()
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

// StressBin returns the configured binary path.
func (m *Manager) StressBin() string {
	return m.stressBin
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

func formatDisplayCommand(bin string, args []string) string {
	sanitized := make([]string, len(args))
	for i, a := range args {
		if strings.HasPrefix(a, "password=") {
			sanitized[i] = "password=***"
		} else {
			sanitized[i] = a
		}
	}
	return bin + " " + strings.Join(sanitized, " ")
}

func generateID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
