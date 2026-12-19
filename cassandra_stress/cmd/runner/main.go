package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/cassandra-benchmark/stress-runner/internal/runner"
)

func main() {
	port := envOrDefault("PORT", "8081")
	stressBin := envOrDefault("STRESS_BIN", "/opt/cassandra/tools/bin/cassandra-stress")
	profilesDir := envOrDefault("PROFILES_DIR", "/profiles")
	apiKey := strings.TrimSpace(os.Getenv("API_KEY"))
	maxConcurrent := envIntOrDefault("MAX_CONCURRENT_JOBS", 1)

	mgr := runner.NewManager(stressBin, profilesDir, maxConcurrent)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":      "ok",
			"service":     "cassandra-stress-runner",
			"stress_bin":  mgr.StressBin(),
			"active_jobs": mgr.ActiveCount(),
		})
	})

	mux.HandleFunc("POST /api/v1/stress/jobs", requireAPIKey(apiKey, func(w http.ResponseWriter, r *http.Request) {
		var req runner.RunRequest
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body: " + err.Error()})
			return
		}

		job, err := mgr.StartJob(req)
		if err != nil {
			status := http.StatusBadRequest
			if strings.Contains(err.Error(), "busy") {
				status = http.StatusConflict
			}
			writeJSON(w, status, map[string]string{"error": err.Error()})
			return
		}

		log.Printf("started stress job=%s run_id=%s cmd=%q", job.ID, job.RunID, job.Command)
		writeJSON(w, http.StatusAccepted, job)
	}))

	mux.HandleFunc("GET /api/v1/stress/jobs/{id}", requireAPIKey(apiKey, func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		job, ok := mgr.GetJob(id)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "job not found"})
			return
		}
		writeJSON(w, http.StatusOK, job)
	}))

	mux.HandleFunc("POST /api/v1/stress/jobs/{id}/cancel", requireAPIKey(apiKey, func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		job, err := mgr.CancelJob(id)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		log.Printf("cancelled stress job=%s", job.ID)
		writeJSON(w, http.StatusOK, job)
	}))

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           loggingMiddleware(mux),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("cassandra-stress runner listening on :%s (stress_bin=%s, profiles_dir=%s)", port, stressBin, profilesDir)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	log.Println("cassandra-stress runner shut down cleanly")
}

func requireAPIKey(expected string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if expected != "" && r.Header.Get("X-API-Key") != expected {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next(w, r)
	}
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
