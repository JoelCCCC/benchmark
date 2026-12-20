package runner

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestBuildPlanWriteAndMixed(t *testing.T) {
	mgr := NewManager("/usr/local/bin/k6", "/scripts", 1)

	plan, err := mgr.BuildPlan(RunRequest{
		Operation:         "write",
		Nodes:             []string{"10.0.1.51", "10.0.1.52:5984", "http://10.0.1.53:5984/"},
		Operations:        50000,
		Threads:           32,
		ReplicationFactor: 3,
		Database:          "bench_db",
		Username:          "admin",
		Password:          "supersecret",
	}, "job123")
	if err != nil {
		t.Fatalf("BuildPlan failed: %v", err)
	}

	if len(plan.NodeURLs) != 3 || plan.NodeURLs[0] != "http://10.0.1.51:5984" || plan.NodeURLs[2] != "http://10.0.1.53:5984" {
		t.Fatalf("unexpected NodeURLs: %v", plan.NodeURLs)
	}
	if !plan.RecreateDB {
		t.Errorf("expected RecreateDB=true by default for write")
	}
	if strings.Contains(plan.DisplayCmd, "supersecret") {
		t.Errorf("password leaked into DisplayCmd: %s", plan.DisplayCmd)
	}
	if !strings.Contains(strings.Join(plan.Args, " "), "--summary-trend-stats=avg,min,med,max,p(90),p(95),p(99),p(99.9)") {
		t.Errorf("missing summary trend stats flag in args: %v", plan.Args)
	}

	mixedPlan, err := mgr.BuildPlan(RunRequest{
		Operation:  "mixed",
		Nodes:      []string{"10.0.1.51"},
		Duration:   "60s",
		MixedRatio: "ratio(write=2,read=5)",
	}, "job456")
	if err != nil {
		t.Fatalf("BuildPlan mixed failed: %v", err)
	}
	if mixedPlan.RecreateDB {
		t.Errorf("expected RecreateDB=false for mixed")
	}
	envStr := strings.Join(mixedPlan.Env, "\n")
	if !strings.Contains(envStr, "COUCHDB_MIXED_WRITE_WEIGHT=2") || !strings.Contains(envStr, "COUCHDB_MIXED_READ_WEIGHT=5") {
		t.Errorf("mixed ratio weights not parsed into env:\n%s", envStr)
	}
}

func TestBuildPlanValidationErrors(t *testing.T) {
	mgr := NewManager("/usr/local/bin/k6", "/scripts", 1)

	if _, err := mgr.BuildPlan(RunRequest{Operation: "drop", Nodes: []string{"10.0.1.51"}}, "j1"); err == nil {
		t.Error("expected error for invalid operation")
	}
	if _, err := mgr.BuildPlan(RunRequest{Operation: "write", Nodes: []string{"10.0.1.51"}, Database: "Invalid-Upper"}, "j2"); err == nil {
		t.Error("expected error for invalid CouchDB database name")
	}
	if _, err := mgr.BuildPlan(RunRequest{Operation: "custom", Nodes: []string{"10.0.1.51"}, Script: "../evil.js"}, "j3"); err == nil {
		t.Error("expected error for path traversal in script name")
	}
}

func TestPrepareDatabaseWriteAndRead(t *testing.T) {
	var deleted, created, checked atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "admin" || pass != "secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.Method {
		case http.MethodDelete:
			deleted.Add(1)
			w.WriteHeader(http.StatusOK)
		case http.MethodPut:
			if r.URL.Query().Get("n") != "3" {
				t.Errorf("expected n=3 query param, got %q", r.URL.RawQuery)
			}
			created.Add(1)
			w.WriteHeader(http.StatusCreated)
		case http.MethodHead:
			checked.Add(1)
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	mgr := NewManager("/usr/local/bin/k6", "/scripts", 1)

	writePlan, err := mgr.BuildPlan(RunRequest{
		Operation:         "write",
		Nodes:             []string{srv.URL},
		Database:          "bench_db",
		ReplicationFactor: 3,
		Username:          "admin",
		Password:          "secret",
	}, "j1")
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	if err := mgr.prepareDatabase(context.Background(), writePlan); err != nil {
		t.Fatalf("prepareDatabase write: %v", err)
	}
	if deleted.Load() != 1 || created.Load() != 1 {
		t.Errorf("expected 1 DELETE and 1 PUT, got delete=%d put=%d", deleted.Load(), created.Load())
	}

	readPlan, err := mgr.BuildPlan(RunRequest{
		Operation: "read",
		Nodes:     []string{srv.URL},
		Database:  "bench_db",
		Username:  "admin",
		Password:  "secret",
	}, "j2")
	if err != nil {
		t.Fatalf("BuildPlan read: %v", err)
	}
	if err := mgr.prepareDatabase(context.Background(), readPlan); err != nil {
		t.Fatalf("prepareDatabase read: %v", err)
	}
	if checked.Load() != 1 {
		t.Errorf("expected 1 HEAD check, got %d", checked.Load())
	}

	// Wrong password should fail fast
	badPlan := readPlan
	badPlan.Password = "wrong"
	if err := mgr.prepareDatabase(context.Background(), badPlan); err == nil || !strings.Contains(err.Error(), "authentication failed") {
		t.Errorf("expected auth error, got: %v", err)
	}
}
