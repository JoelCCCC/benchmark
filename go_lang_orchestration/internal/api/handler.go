package api

import (
	_ "embed"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/cassandra-benchmark/orchestrator/internal/models"
	"github.com/cassandra-benchmark/orchestrator/internal/orchestrator"
	"github.com/cassandra-benchmark/orchestrator/internal/storage"
)

//go:embed dashboard.html
var dashboardHTML []byte

// Handler exposes the Go orchestration REST API.
type Handler struct {
	svc *orchestrator.Service
}

// NewHandler wires HTTP routes to the orchestrator service.
func NewHandler(svc *orchestrator.Service) http.Handler {
	h := &Handler{svc: svc}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /{$}", h.handleDashboard)
	mux.HandleFunc("GET /api/v1/health", h.handleHealth)
	mux.HandleFunc("GET /api/v1/nodes/metrics", h.handleLiveNodeMetrics)
	mux.HandleFunc("GET /api/v1/prometheus/targets", h.handlePrometheusTargets)
	mux.HandleFunc("POST /api/v1/benchmarks", h.handleStartBenchmark)
	mux.HandleFunc("GET /api/v1/benchmarks", h.handleListBenchmarks)
	mux.HandleFunc("GET /api/v1/benchmarks/{id}", h.handleGetBenchmark)
	mux.HandleFunc("GET /api/v1/benchmarks/{id}/metrics", h.handleGetBenchmarkMetrics)
	mux.HandleFunc("POST /api/v1/benchmarks/{id}/cancel", h.handleCancelBenchmark)

	return loggingMiddleware(mux)
}

func (h *Handler) handleDashboard(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(dashboardHTML)
}

func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	target := strings.TrimSpace(r.URL.Query().Get("target"))
	status := h.svc.Health(r.Context(), target)
	code := http.StatusOK
	if status["status"] != "ok" {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, status)
}

func (h *Handler) handleLiveNodeMetrics(w http.ResponseWriter, r *http.Request) {
	target := strings.TrimSpace(r.URL.Query().Get("target"))
	if target == "" {
		target = strings.TrimSpace(r.URL.Query().Get("target_db"))
	}
	var nodes []string
	if raw := strings.TrimSpace(r.URL.Query().Get("nodes")); raw != "" {
		for _, p := range strings.Split(raw, ",") {
			if p = strings.TrimSpace(p); p != "" {
				nodes = append(nodes, p)
			}
		}
	}
	samples := h.svc.LiveNodeMetrics(r.Context(), target, nodes)
	if len(samples) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "no target nodes configured; pass ?nodes=ip1,ip2,ip3, ?target=cassandra|couchdb|all, or set DEFAULT_CASSANDRA_NODES / DEFAULT_COUCHDB_NODES",
		})
		return
	}
	if target == "" {
		target = "cassandra"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"target":     target,
		"sampled_at": time.Now().UTC(),
		"nodes":      samples,
	})
}

func (h *Handler) handlePrometheusTargets(w http.ResponseWriter, r *http.Request) {
	target := strings.TrimSpace(r.URL.Query().Get("target"))
	writeJSON(w, http.StatusOK, h.svc.PrometheusTargets(target))
}

func (h *Handler) handleStartBenchmark(w http.ResponseWriter, r *http.Request) {
	var req models.BenchmarkRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body: " + err.Error()})
		return
	}

	run, err := h.svc.StartBenchmark(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, run)
}

func (h *Handler) handleListBenchmarks(w http.ResponseWriter, r *http.Request) {
	limit := parseIntQuery(r, "limit", 20)
	offset := parseIntQuery(r, "offset", 0)
	targetDB := strings.TrimSpace(r.URL.Query().Get("target_db"))
	if targetDB == "" {
		targetDB = strings.TrimSpace(r.URL.Query().Get("target"))
	}

	runs, err := h.svc.ListRuns(r.Context(), limit, offset, targetDB)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"runs":      runs,
		"count":     len(runs),
		"limit":     limit,
		"offset":    offset,
		"target_db": targetDB,
	})
}

func (h *Handler) handleGetBenchmark(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	detail, err := h.svc.GetRunDetail(r.Context(), id)
	if errors.Is(err, storage.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "benchmark run not found"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (h *Handler) handleGetBenchmarkMetrics(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	nodeFilter := strings.TrimSpace(r.URL.Query().Get("node"))

	samples, err := h.svc.GetRunMetrics(r.Context(), id, nodeFilter)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"run_id":  id,
		"count":   len(samples),
		"metrics": samples,
	})
}

func (h *Handler) handleCancelBenchmark(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := h.svc.CancelBenchmark(id); err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{
		"id":      id,
		"message": "cancellation requested",
	})
}

func parseIntQuery(r *http.Request, key string, fallback int) int {
	if raw := strings.TrimSpace(r.URL.Query().Get(key)); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			return n
		}
	}
	return fallback
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s (%s)", r.Method, r.URL.Path, time.Since(start).Round(time.Millisecond))
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
