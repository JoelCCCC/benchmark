package metrics

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const sampleNodeExporterT1 = `
# HELP node_cpu_seconds_total Seconds the CPUs spent in each mode.
# TYPE node_cpu_seconds_total counter
node_cpu_seconds_total{cpu="0",mode="idle"} 100.0
node_cpu_seconds_total{cpu="0",mode="user"} 50.0
node_cpu_seconds_total{cpu="0",mode="system"} 10.0
node_cpu_seconds_total{cpu="1",mode="idle"} 100.0
node_cpu_seconds_total{cpu="1",mode="user"} 40.0
node_cpu_seconds_total{cpu="1",mode="system"} 20.0
node_memory_MemTotal_bytes 17179869184
node_memory_MemAvailable_bytes 8589934592
node_load1 1.45
`

const sampleNodeExporterT2 = `
node_cpu_seconds_total{cpu="0",mode="idle"} 101.0
node_cpu_seconds_total{cpu="0",mode="user"} 53.0
node_cpu_seconds_total{cpu="0",mode="system"} 10.0
node_cpu_seconds_total{cpu="1",mode="idle"} 101.0
node_cpu_seconds_total{cpu="1",mode="user"} 42.0
node_cpu_seconds_total{cpu="1",mode="system"} 21.0
node_memory_MemTotal_bytes 17179869184
node_memory_MemAvailable_bytes 4294967296
node_load1 2.35
`

func TestParseAndComputeSample(t *testing.T) {
	t1, err := ParseNodeExporterMetrics(strings.NewReader(sampleNodeExporterT1), time.Now().UTC())
	if err != nil {
		t.Fatalf("parse t1: %v", err)
	}
	t2, err := ParseNodeExporterMetrics(strings.NewReader(sampleNodeExporterT2), time.Now().UTC().Add(time.Second))
	if err != nil {
		t.Fatalf("parse t2: %v", err)
	}

	// Delta total = (3 user + 1 idle) + (2 user + 1 system + 1 idle) = 8.0s
	// Delta idle  = 2.0s -> busy = 6.0s -> 75.0% CPU
	// RAM: 16 GiB total, 4 GiB available -> 12 GiB used -> 75.0% RAM
	sample := ComputeSample("run-1", "10.0.1.41", &t1, t2)

	if math.Abs(sample.CPUUsagePercent-75.0) > 0.01 {
		t.Errorf("CPUUsagePercent = %.2f, want 75.00", sample.CPUUsagePercent)
	}
	if math.Abs(sample.RAMUsagePercent-75.0) > 0.01 {
		t.Errorf("RAMUsagePercent = %.2f, want 75.00", sample.RAMUsagePercent)
	}
	if sample.RAMUsedBytes != 12884901888 {
		t.Errorf("RAMUsedBytes = %d, want 12884901888", sample.RAMUsedBytes)
	}
	if sample.Load1m == nil || math.Abs(*sample.Load1m-2.35) > 0.01 {
		t.Errorf("Load1m = %v, want 2.35", sample.Load1m)
	}
}

func TestSessionScrapeHTTP(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			fmt.Fprint(w, sampleNodeExporterT1)
		} else {
			fmt.Fprint(w, sampleNodeExporterT2)
		}
	}))
	defer srv.Close()

	c := NewCollector(9100, 2*time.Second)
	sess := c.NewSession("run-http", []string{srv.URL})
	sess.Prime(context.Background())

	samples := sess.Poll(context.Background())
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(samples))
	}
	if samples[0].ScrapeError != nil {
		t.Fatalf("unexpected scrape error: %s", *samples[0].ScrapeError)
	}
	if math.Abs(samples[0].CPUUsagePercent-75.0) > 0.01 {
		t.Errorf("CPUUsagePercent = %.2f, want 75.00", samples[0].CPUUsagePercent)
	}
}
