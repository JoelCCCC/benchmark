package metrics

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cassandra-benchmark/orchestrator/internal/models"
)

// RawNodeSnapshot holds raw parsed Prometheus node_exporter counters from a single scrape.
type RawNodeSnapshot struct {
	Timestamp         time.Time
	CPUTotalSeconds   float64
	CPUIdleSeconds    float64
	HasCPU            bool
	MemTotalBytes     int64
	MemAvailableBytes int64
	HasMemAvailable   bool
	MemFreeBytes      int64
	MemBuffersBytes   int64
	MemCachedBytes    int64
	Load1m            float64
	HasLoad1m         bool
}

// Collector scrapes CPU & RAM usage from Prometheus node_exporter endpoints on Cassandra EC2 nodes.
type Collector struct {
	httpClient       *http.Client
	nodeExporterPort int
}

// NewCollector creates a node_exporter metrics collector.
func NewCollector(nodeExporterPort int, timeout time.Duration) *Collector {
	if nodeExporterPort <= 0 {
		nodeExporterPort = 9100
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &Collector{
		httpClient:       &http.Client{Timeout: timeout},
		nodeExporterPort: nodeExporterPort,
	}
}

// EndpointURL constructs the node_exporter /metrics URL for a node host (supports host, host:port, or full URL).
func (c *Collector) EndpointURL(node string) string {
	node = strings.TrimSpace(node)
	if strings.HasPrefix(node, "http://") || strings.HasPrefix(node, "https://") {
		if strings.HasSuffix(node, "/metrics") {
			return node
		}
		return strings.TrimRight(node, "/") + "/metrics"
	}
	if strings.Contains(node, ":") {
		return fmt.Sprintf("http://%s/metrics", node)
	}
	return fmt.Sprintf("http://%s:%d/metrics", node, c.nodeExporterPort)
}

// ScrapeRaw fetches and parses a single raw snapshot from a Cassandra node's node_exporter.
func (c *Collector) ScrapeRaw(ctx context.Context, node string) (RawNodeSnapshot, error) {
	url := c.EndpointURL(node)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return RawNodeSnapshot{}, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return RawNodeSnapshot{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return RawNodeSnapshot{}, fmt.Errorf("node_exporter returned HTTP %d", resp.StatusCode)
	}

	snap, err := ParseNodeExporterMetrics(resp.Body, time.Now().UTC())
	if err != nil {
		return RawNodeSnapshot{}, err
	}
	return snap, nil
}

// ParseNodeExporterMetrics parses Prometheus text exposition format into a RawNodeSnapshot.
func ParseNodeExporterMetrics(r io.Reader, ts time.Time) (RawNodeSnapshot, error) {
	snap := RawNodeSnapshot{Timestamp: ts}
	scanner := bufio.NewScanner(r)
	// Increase max line buffer for long metric label sets
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, 512*1024)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		// Split metric+labels from value (and optional timestamp)
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		metricPart := fields[0]
		val, err := strconv.ParseFloat(fields[1], 64)
		if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}

		switch {
		case strings.HasPrefix(metricPart, "node_cpu_seconds_total{"):
			snap.HasCPU = true
			snap.CPUTotalSeconds += val
			if hasLabel(metricPart, "mode", "idle") {
				snap.CPUIdleSeconds += val
			}
		case metricPart == "node_memory_MemTotal_bytes":
			snap.MemTotalBytes = int64(val)
		case metricPart == "node_memory_MemAvailable_bytes":
			snap.MemAvailableBytes = int64(val)
			snap.HasMemAvailable = true
		case metricPart == "node_memory_MemFree_bytes":
			snap.MemFreeBytes = int64(val)
		case metricPart == "node_memory_Buffers_bytes":
			snap.MemBuffersBytes = int64(val)
		case metricPart == "node_memory_Cached_bytes":
			snap.MemCachedBytes = int64(val)
		case metricPart == "node_load1":
			snap.Load1m = val
			snap.HasLoad1m = true
		}
	}

	if err := scanner.Err(); err != nil {
		return RawNodeSnapshot{}, err
	}
	return snap, nil
}

// ComputeSample converts two consecutive RawNodeSnapshots (prev -> curr) into a NodeMetricSample.
// If prev is nil, CPUUsagePercent defaults to 0 while RAM and Load1m are still populated.
func ComputeSample(runID, node string, prev *RawNodeSnapshot, curr RawNodeSnapshot) models.NodeMetricSample {
	var cpuPct float64
	if prev != nil && prev.HasCPU && curr.HasCPU {
		deltaTotal := curr.CPUTotalSeconds - prev.CPUTotalSeconds
		deltaIdle := curr.CPUIdleSeconds - prev.CPUIdleSeconds
		if deltaTotal > 0 {
			busy := deltaTotal - deltaIdle
			cpuPct = (busy / deltaTotal) * 100.0
			if cpuPct < 0 {
				cpuPct = 0
			} else if cpuPct > 100 {
				cpuPct = 100
			}
			cpuPct = math.Round(cpuPct*100) / 100
		}
	}

	memAvail := curr.MemAvailableBytes
	if !curr.HasMemAvailable {
		memAvail = curr.MemFreeBytes + curr.MemBuffersBytes + curr.MemCachedBytes
	}
	memUsed := curr.MemTotalBytes - memAvail
	if memUsed < 0 {
		memUsed = 0
	}

	var ramPct float64
	if curr.MemTotalBytes > 0 {
		ramPct = (float64(memUsed) / float64(curr.MemTotalBytes)) * 100.0
		ramPct = math.Round(ramPct*100) / 100
	}

	sample := models.NodeMetricSample{
		RunID:             runID,
		NodeHost:          node,
		RecordedAt:        curr.Timestamp,
		CPUUsagePercent:   cpuPct,
		RAMTotalBytes:     curr.MemTotalBytes,
		RAMUsedBytes:      memUsed,
		RAMAvailableBytes: memAvail,
		RAMUsagePercent:   ramPct,
	}
	if curr.HasLoad1m {
		load := math.Round(curr.Load1m*100) / 100
		sample.Load1m = &load
	}
	return sample
}

// Session tracks previous CPU counters per Cassandra node during a benchmark run so each poll yields accurate delta CPU%.
type Session struct {
	collector *Collector
	runID     string
	nodes     []string

	mu   sync.Mutex
	prev map[string]RawNodeSnapshot
}

// NewSession starts a new multi-node scraping session.
func (c *Collector) NewSession(runID string, nodes []string) *Session {
	return &Session{
		collector: c,
		runID:     runID,
		nodes:     append([]string(nil), nodes...),
		prev:      make(map[string]RawNodeSnapshot, len(nodes)),
	}
}

// Prime takes an initial baseline scrape across all nodes in parallel (no samples emitted yet).
func (s *Session) Prime(ctx context.Context) {
	var wg sync.WaitGroup
	for _, node := range s.nodes {
		node := node
		wg.Add(1)
		go func() {
			defer wg.Done()
			snap, err := s.collector.ScrapeRaw(ctx, node)
			if err != nil {
				return
			}
			s.mu.Lock()
			s.prev[node] = snap
			s.mu.Unlock()
		}()
	}
	wg.Wait()
}

// Poll scrapes all nodes in parallel and returns one NodeMetricSample per node.
func (s *Session) Poll(ctx context.Context) []models.NodeMetricSample {
	results := make([]models.NodeMetricSample, len(s.nodes))
	var wg sync.WaitGroup

	for i, node := range s.nodes {
		i, node := i, node
		wg.Add(1)
		go func() {
			defer wg.Done()
			snap, err := s.collector.ScrapeRaw(ctx, node)
			if err != nil {
				errMsg := err.Error()
				results[i] = models.NodeMetricSample{
					RunID:       s.runID,
					NodeHost:    node,
					RecordedAt:  time.Now().UTC(),
					ScrapeError: &errMsg,
				}
				return
			}

			s.mu.Lock()
			prevSnap, hasPrev := s.prev[node]
			s.prev[node] = snap
			s.mu.Unlock()

			var prevPtr *RawNodeSnapshot
			if hasPrev {
				prevPtr = &prevSnap
			}
			results[i] = ComputeSample(s.runID, node, prevPtr, snap)
		}()
	}

	wg.Wait()
	return results
}

// LiveSnapshot takes two quick scrapes separated by sampleWindow to return real-time CPU & RAM for all nodes.
func (c *Collector) LiveSnapshot(ctx context.Context, nodes []string, sampleWindow time.Duration) []models.NodeMetricSample {
	if sampleWindow <= 0 {
		sampleWindow = 500 * time.Millisecond
	}
	sess := c.NewSession("", nodes)
	sess.Prime(ctx)

	select {
	case <-ctx.Done():
		return nil
	case <-time.After(sampleWindow):
	}
	return sess.Poll(ctx)
}

func hasLabel(metricPart, key, expected string) bool {
	target := fmt.Sprintf(`%s="%s"`, key, expected)
	return strings.Contains(metricPart, target)
}
