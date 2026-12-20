package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime settings for the Go orchestration service.
type Config struct {
	Port                         string
	DatabaseURL                  string
	StressRunnerURL              string
	StressRunnerAPIKey           string
	DefaultCassandraNodes        []string
	CouchDBStressRunnerURL       string
	CouchDBStressRunnerAPIKey    string
	DefaultCouchDBNodes          []string
	DefaultCouchDBPort           int
	DefaultCouchDBUsername       string
	DefaultCouchDBPassword       string
	NodeExporterPort             int
	CouchDBNodeExporterPort      int
	DefaultMetricsPollIntervalMS int
	StressPollInterval           time.Duration
	HTTPClientTimeout            time.Duration
}

// Load reads configuration from environment variables with sensible defaults.
func Load() (Config, error) {
	sharedKey := strings.TrimSpace(os.Getenv("STRESS_RUNNER_API_KEY"))
	couchKey := strings.TrimSpace(os.Getenv("COUCHDB_STRESS_RUNNER_API_KEY"))
	if couchKey == "" {
		couchKey = sharedKey
	}

	cfg := Config{
		Port:                         envOrDefault("PORT", "8080"),
		DatabaseURL:                  strings.TrimSpace(os.Getenv("DATABASE_URL")),
		StressRunnerURL:              strings.TrimRight(envOrDefault("STRESS_RUNNER_URL", "http://localhost:8081"), "/"),
		StressRunnerAPIKey:           sharedKey,
		DefaultCassandraNodes:        parseCSV(os.Getenv("DEFAULT_CASSANDRA_NODES")),
		CouchDBStressRunnerURL:       strings.TrimRight(strings.TrimSpace(os.Getenv("COUCHDB_STRESS_RUNNER_URL")), "/"),
		CouchDBStressRunnerAPIKey:    couchKey,
		DefaultCouchDBNodes:          parseCSV(os.Getenv("DEFAULT_COUCHDB_NODES")),
		DefaultCouchDBPort:           envIntOrDefault("COUCHDB_PORT", 5984),
		DefaultCouchDBUsername:       strings.TrimSpace(os.Getenv("COUCHDB_USERNAME")),
		DefaultCouchDBPassword:       os.Getenv("COUCHDB_PASSWORD"),
		NodeExporterPort:             envIntOrDefault("NODE_EXPORTER_PORT", 9100),
		CouchDBNodeExporterPort:      envIntOrDefault("COUCHDB_NODE_EXPORTER_PORT", envIntOrDefault("NODE_EXPORTER_PORT", 9100)),
		DefaultMetricsPollIntervalMS: envIntOrDefault("DEFAULT_METRICS_POLL_INTERVAL_MS", 1000),
		StressPollInterval:           time.Duration(envIntOrDefault("STRESS_POLL_INTERVAL_MS", 2000)) * time.Millisecond,
		HTTPClientTimeout:            time.Duration(envIntOrDefault("HTTP_CLIENT_TIMEOUT_SEC", 15)) * time.Second,
	}

	if cfg.DatabaseURL == "" {
		return Config{}, fmt.Errorf("DATABASE_URL environment variable is required")
	}
	if cfg.DefaultMetricsPollIntervalMS < 250 {
		cfg.DefaultMetricsPollIntervalMS = 250
	}
	if cfg.StressPollInterval < 500*time.Millisecond {
		cfg.StressPollInterval = 500 * time.Millisecond
	}

	return cfg, nil
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envIntOrDefault(key string, fallback int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func parseCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
