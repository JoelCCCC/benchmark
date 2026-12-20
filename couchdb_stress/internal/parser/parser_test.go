package parser

import (
	"math"
	"testing"
)

func almostEq(a, b float64) bool {
	return math.Abs(a-b) < 1e-4
}

func TestParseSummaryJSONFlat(t *testing.T) {
	raw := []byte(`{
		"metrics": {
			"couchdb_ops": { "count": 50000, "rate": 1250.5 },
			"couchdb_docs": { "count": 50000, "rate": 1250.5 },
			"couchdb_errors": { "count": 3, "rate": 0.075 },
			"couchdb_op_duration": {
				"avg": 14.25,
				"min": 1.1,
				"med": 11.4,
				"max": 182.9,
				"p(90)": 22.0,
				"p(95)": 31.6,
				"p(99)": 62.4,
				"p(99.9)": 140.2
			}
		}
	}`)

	m, err := ParseSummaryJSON(raw, 40.0)
	if err != nil {
		t.Fatalf("ParseSummaryJSON error: %v", err)
	}
	if !almostEq(m.OpRate, 1250.5) {
		t.Errorf("OpRate = %v, want 1250.5", m.OpRate)
	}
	if m.TotalOperations != 50000 {
		t.Errorf("TotalOperations = %d, want 50000", m.TotalOperations)
	}
	if m.TotalErrors != 3 {
		t.Errorf("TotalErrors = %d, want 3", m.TotalErrors)
	}
	if !almostEq(m.LatencyMeanMS, 14.25) || !almostEq(m.LatencyMedianMS, 11.4) {
		t.Errorf("mean/med = %v/%v, want 14.25/11.4", m.LatencyMeanMS, m.LatencyMedianMS)
	}
	if !almostEq(m.LatencyP95MS, 31.6) || !almostEq(m.LatencyP99MS, 62.4) || !almostEq(m.LatencyP999MS, 140.2) || !almostEq(m.LatencyMaxMS, 182.9) {
		t.Errorf("percentiles mismatch: %+v", m)
	}
}

func TestParseSummaryJSONNestedValuesAndFallbackHTTP(t *testing.T) {
	raw := []byte(`{
		"metrics": {
			"http_reqs": { "values": { "count": 1200, "rate": 200.0 } },
			"http_req_failed": { "values": { "passes": 2, "fails": 1198, "value": 0.0016 } },
			"http_req_duration": { "values": { "avg": 5.5, "med": 4.2, "p(95)": 12.1, "p(99)": 25.0, "p(99.9)": 45.0, "max": 70.0 } }
		}
	}`)

	m, err := ParseSummaryJSON(raw, 6.0)
	if err != nil {
		t.Fatalf("ParseSummaryJSON error: %v", err)
	}
	if m.TotalOperations != 1200 || !almostEq(m.OpRate, 200.0) {
		t.Errorf("ops mismatch: %+v", m)
	}
	if m.TotalErrors != 2 {
		t.Errorf("TotalErrors = %d, want 2", m.TotalErrors)
	}
	if !almostEq(m.LatencyP99MS, 25.0) {
		t.Errorf("LatencyP99MS = %v, want 25.0", m.LatencyP99MS)
	}
}

func TestParseStdoutFallback(t *testing.T) {
	stdout := `
     couchdb_docs.................: 25000  833.33/s
     couchdb_errors...............: 4      0.13/s
     couchdb_op_duration..........: avg=12.5ms min=1.2ms med=9.8ms max=1.5s p(90)=20ms p(95)=28.4ms p(99)=55.1ms p(99.9)=120.0ms
     couchdb_ops..................: 500    16.66/s
`
	m := ParseStdout(stdout, 30.0)
	if m.TotalOperations != 500 || !almostEq(m.OpRate, 16.66) {
		t.Errorf("ops mismatch: %+v", m)
	}
	if m.TotalPartitions != 25000 || !almostEq(m.RowRate, 833.33) {
		t.Errorf("docs mismatch: %+v", m)
	}
	if m.TotalErrors != 4 {
		t.Errorf("TotalErrors = %d, want 4", m.TotalErrors)
	}
	if !almostEq(m.LatencyMeanMS, 12.5) || !almostEq(m.LatencyMaxMS, 1500.0) || !almostEq(m.LatencyP999MS, 120.0) {
		t.Errorf("latency mismatch: %+v", m)
	}
}
