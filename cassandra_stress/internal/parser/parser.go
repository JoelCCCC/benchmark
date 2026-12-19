package parser

import (
	"regexp"
	"strconv"
	"strings"
)

// StressMetrics holds structured metrics parsed from cassandra-stress stdout.
type StressMetrics struct {
	OpRate                    float64 `json:"op_rate"`
	PartitionRate             float64 `json:"partition_rate"`
	RowRate                   float64 `json:"row_rate"`
	LatencyMeanMS             float64 `json:"latency_mean_ms"`
	LatencyMedianMS           float64 `json:"latency_median_ms"`
	LatencyP95MS              float64 `json:"latency_p95_ms"`
	LatencyP99MS              float64 `json:"latency_p99_ms"`
	LatencyP999MS             float64 `json:"latency_p999_ms"`
	LatencyMaxMS              float64 `json:"latency_max_ms"`
	TotalOperations           int64   `json:"total_operations"`
	TotalPartitions           int64   `json:"total_partitions"`
	TotalErrors               int64   `json:"total_errors"`
	TotalGCCount              int64   `json:"total_gc_count"`
	TotalGCMemoryMB           float64 `json:"total_gc_memory_mb"`
	TotalGCTimeSeconds        float64 `json:"total_gc_time_seconds"`
	AvgGCTimeMS               float64 `json:"avg_gc_time_ms"`
	StdDevGCTimeMS            float64 `json:"stddev_gc_time_ms"`
	TotalOperationTimeSeconds float64 `json:"total_operation_time_seconds"`
}

var (
	reOpRate          = regexp.MustCompile(`(?i)Op rate\s*:\s*([\d,\.]+)`)
	rePartitionRate   = regexp.MustCompile(`(?i)Partition rate\s*:\s*([\d,\.]+)`)
	reRowRate         = regexp.MustCompile(`(?i)Row rate\s*:\s*([\d,\.]+)`)
	reLatencyMean     = regexp.MustCompile(`(?i)Latency mean\s*:\s*([\d,\.]+)`)
	reLatencyMedian   = regexp.MustCompile(`(?i)Latency median\s*:\s*([\d,\.]+)`)
	reLatencyP95      = regexp.MustCompile(`(?i)Latency 95th percentile\s*:\s*([\d,\.]+)`)
	reLatencyP99      = regexp.MustCompile(`(?i)Latency 99th percentile\s*:\s*([\d,\.]+)`)
	reLatencyP999     = regexp.MustCompile(`(?i)Latency 99\.9th percentile\s*:\s*([\d,\.]+)`)
	reLatencyMax      = regexp.MustCompile(`(?i)Latency max\s*:\s*([\d,\.]+)`)
	reTotalOperations = regexp.MustCompile(`(?i)Total operations\s*:\s*([\d,]+)`)
	reTotalPartitions = regexp.MustCompile(`(?i)Total partitions\s*:\s*([\d,]+)`)
	reTotalErrors     = regexp.MustCompile(`(?i)Total errors\s*:\s*([\d,]+)`)
	reTotalGCCount    = regexp.MustCompile(`(?i)Total GC count\s*:\s*([\d,]+)`)
	reTotalGCMemory   = regexp.MustCompile(`(?i)Total GC memory\s*:\s*([\d,\.]+)\s*([A-Za-z]+)?`)
	reTotalGCTime     = regexp.MustCompile(`(?i)Total GC time\s*:\s*([\d,\.]+)`)
	reAvgGCTime       = regexp.MustCompile(`(?i)Avg GC time\s*:\s*([\d,\.]+)`)
	reStdDevGCTime    = regexp.MustCompile(`(?i)StdDev GC time\s*:\s*([\d,\.]+)`)
	reTotalOpTime     = regexp.MustCompile(`(?i)Total operation time\s*:\s*(\d{2}):(\d{2}):(\d{2})`)
)

// ParseOutput extracts structured benchmark metrics from the raw stdout of cassandra-stress.
func ParseOutput(output string) StressMetrics {
	// Focus on the section starting at "Results:" if present so periodic tick lines don't interfere.
	section := output
	if idx := strings.LastIndex(output, "Results:"); idx != -1 {
		section = output[idx:]
	}

	m := StressMetrics{
		OpRate:             extractFloat(reOpRate, section),
		PartitionRate:      extractFloat(rePartitionRate, section),
		RowRate:            extractFloat(reRowRate, section),
		LatencyMeanMS:      extractFloat(reLatencyMean, section),
		LatencyMedianMS:    extractFloat(reLatencyMedian, section),
		LatencyP95MS:       extractFloat(reLatencyP95, section),
		LatencyP99MS:       extractFloat(reLatencyP99, section),
		LatencyP999MS:      extractFloat(reLatencyP999, section),
		LatencyMaxMS:       extractFloat(reLatencyMax, section),
		TotalOperations:    extractInt64(reTotalOperations, section),
		TotalPartitions:    extractInt64(reTotalPartitions, section),
		TotalErrors:        extractInt64(reTotalErrors, section),
		TotalGCCount:       extractInt64(reTotalGCCount, section),
		TotalGCTimeSeconds: extractFloat(reTotalGCTime, section),
		AvgGCTimeMS:        extractFloat(reAvgGCTime, section),
		StdDevGCTimeMS:     extractFloat(reStdDevGCTime, section),
	}

	if m.TotalOperations == 0 && m.TotalPartitions > 0 {
		m.TotalOperations = m.TotalPartitions
	}

	if match := reTotalGCMemory.FindStringSubmatch(section); len(match) >= 2 {
		val := parseFloat(match[1])
		unit := ""
		if len(match) >= 3 {
			unit = strings.ToLower(strings.TrimSpace(match[2]))
		}
		m.TotalGCMemoryMB = convertMemoryToMB(val, unit)
	}

	if match := reTotalOpTime.FindStringSubmatch(section); len(match) == 4 {
		hours, _ := strconv.Atoi(match[1])
		mins, _ := strconv.Atoi(match[2])
		secs, _ := strconv.Atoi(match[3])
		m.TotalOperationTimeSeconds = float64(hours*3600 + mins*60 + secs)
	}

	return m
}

func extractFloat(re *regexp.Regexp, s string) float64 {
	match := re.FindStringSubmatch(s)
	if len(match) < 2 {
		return 0
	}
	return parseFloat(match[1])
}

func extractInt64(re *regexp.Regexp, s string) int64 {
	match := re.FindStringSubmatch(s)
	if len(match) < 2 {
		return 0
	}
	cleaned := strings.ReplaceAll(match[1], ",", "")
	v, err := strconv.ParseInt(cleaned, 10, 64)
	if err != nil {
		return 0
	}
	return v
}

func parseFloat(raw string) float64 {
	cleaned := strings.ReplaceAll(raw, ",", "")
	v, err := strconv.ParseFloat(cleaned, 64)
	if err != nil {
		return 0
	}
	return v
}

func convertMemoryToMB(val float64, unit string) float64 {
	switch unit {
	case "gib", "gb":
		return val * 1024.0
	case "mib", "mb", "":
		return val
	case "kib", "kb":
		return val / 1024.0
	case "b", "bytes":
		return val / (1024.0 * 1024.0)
	default:
		return val
	}
}
