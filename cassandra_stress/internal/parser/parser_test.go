package parser

import (
	"math"
	"testing"
)

const sampleStressOutput = `
Sleeping 2s...
Warming up WRITE with 50000 iterations...
Running WRITE with 32 threads for 100000 iteration
type      total ops,    op/s,    pk/s,   row/s,    mean,     med,     .95,     .99,    .999,     max,   time,   stderr, errors,  gc: #,  max ms,  sum ms,  sdv ms,      mb
total,       100000,   12500,   12500,   12500,     2.5,     1.8,     6.2,    14.3,    45.1,   120.4,    8.0,  0.00000,      0,      5,      25,     500,      12,    1264

Results:
Op rate                   :   12,345 op/s  [WRITE: 12,345 op/s]
Partition rate            :   12,345 pk/s  [WRITE: 12,345 pk/s]
Row rate                  :   12,345 row/s [WRITE: 12,345 row/s]
Latency mean              :    2.5 ms [WRITE: 2.5 ms]
Latency median            :    1.8 ms [WRITE: 1.8 ms]
Latency 95th percentile   :    6.2 ms [WRITE: 6.2 ms]
Latency 99th percentile   :   14.3 ms [WRITE: 14.3 ms]
Latency 99.9th percentile :   45.1 ms [WRITE: 45.1 ms]
Latency max               :  120.4 ms [WRITE: 120.4 ms]
Total partitions          :    100,000 [WRITE: 100,000]
Total errors              :          3 [WRITE: 3]
Total GC count            : 5
Total GC memory           : 1.250 GiB
Total GC time             :    0.5 s
Avg GC time               :  100.0 ms
StdDev GC time            :   12.3 ms
Total operation time      : 00:01:25

END
`

func TestParseOutput(t *testing.T) {
	got := ParseOutput(sampleStressOutput)

	assertFloat(t, "OpRate", got.OpRate, 12345)
	assertFloat(t, "PartitionRate", got.PartitionRate, 12345)
	assertFloat(t, "RowRate", got.RowRate, 12345)
	assertFloat(t, "LatencyMeanMS", got.LatencyMeanMS, 2.5)
	assertFloat(t, "LatencyMedianMS", got.LatencyMedianMS, 1.8)
	assertFloat(t, "LatencyP95MS", got.LatencyP95MS, 6.2)
	assertFloat(t, "LatencyP99MS", got.LatencyP99MS, 14.3)
	assertFloat(t, "LatencyP999MS", got.LatencyP999MS, 45.1)
	assertFloat(t, "LatencyMaxMS", got.LatencyMaxMS, 120.4)

	if got.TotalOperations != 100000 {
		t.Errorf("TotalOperations = %d, want 100000", got.TotalOperations)
	}
	if got.TotalPartitions != 100000 {
		t.Errorf("TotalPartitions = %d, want 100000", got.TotalPartitions)
	}
	if got.TotalErrors != 3 {
		t.Errorf("TotalErrors = %d, want 3", got.TotalErrors)
	}
	if got.TotalGCCount != 5 {
		t.Errorf("TotalGCCount = %d, want 5", got.TotalGCCount)
	}
	assertFloat(t, "TotalGCMemoryMB", got.TotalGCMemoryMB, 1280.0)
	assertFloat(t, "TotalGCTimeSeconds", got.TotalGCTimeSeconds, 0.5)
	assertFloat(t, "AvgGCTimeMS", got.AvgGCTimeMS, 100.0)
	assertFloat(t, "StdDevGCTimeMS", got.StdDevGCTimeMS, 12.3)
	assertFloat(t, "TotalOperationTimeSeconds", got.TotalOperationTimeSeconds, 85.0)
}

func assertFloat(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 0.001 {
		t.Errorf("%s = %v, want %v", name, got, want)
	}
}
