package runner

import (
	"strings"
	"testing"
)

func TestBuildArgsWrite(t *testing.T) {
	mgr := NewManager("/opt/cassandra/tools/bin/cassandra-stress", "/profiles", 1)

	args, err := mgr.BuildArgs(RunRequest{
		Operation:         "write",
		Nodes:             []string{"10.0.1.41", "10.0.1.42", "10.0.1.43"},
		Operations:        100000,
		Threads:           32,
		ConsistencyLevel:  "quorum",
		ReplicationFactor: 3,
		Keyspace:          "bench_ks",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	joined := strings.Join(args, " ")
	expectedParts := []string{
		"write",
		"n=100000",
		"cl=QUORUM",
		"-node 10.0.1.41,10.0.1.42,10.0.1.43",
		"-port native=9042",
		"-rate threads=32",
		"-schema replication(factor=3) keyspace=bench_ks",
		"-mode native cql3",
	}
	for _, p := range expectedParts {
		if !strings.Contains(joined, p) {
			t.Errorf("expected %q in args %q", p, joined)
		}
	}
}

func TestBuildArgsRejectsPathTraversal(t *testing.T) {
	mgr := NewManager("/opt/cassandra/tools/bin/cassandra-stress", "/profiles", 1)

	_, err := mgr.BuildArgs(RunRequest{
		Operation: "user",
		Nodes:     []string{"10.0.1.41"},
		Profile:   "../../etc/passwd",
	})
	if err == nil {
		t.Fatal("expected error for path traversal profile, got nil")
	}
}

func TestFormatDisplayCommandRedactsPassword(t *testing.T) {
	cmd := formatDisplayCommand("cassandra-stress", []string{"write", "-mode", "native", "cql3", "user=admin", "password=supersecret"})
	if strings.Contains(cmd, "supersecret") {
		t.Fatalf("password was not redacted: %s", cmd)
	}
	if !strings.Contains(cmd, "password=***") {
		t.Fatalf("expected redacted placeholder in %s", cmd)
	}
}
