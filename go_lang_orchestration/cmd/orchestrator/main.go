package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cassandra-benchmark/orchestrator/internal/api"
	"github.com/cassandra-benchmark/orchestrator/internal/config"
	"github.com/cassandra-benchmark/orchestrator/internal/metrics"
	"github.com/cassandra-benchmark/orchestrator/internal/orchestrator"
	"github.com/cassandra-benchmark/orchestrator/internal/storage"
	"github.com/cassandra-benchmark/orchestrator/internal/stressclient"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("configuration error: %v", err)
	}

	initCtx, initCancel := context.WithTimeout(context.Background(), 15*time.Second)
	repo, err := storage.NewPostgresRepo(initCtx, cfg.DatabaseURL)
	if err == nil {
		err = repo.EnsureSchema(initCtx)
	}
	initCancel()
	if err != nil {
		log.Fatalf("postgres initialization error: %v", err)
	}
	defer repo.Close()

	var cassandraStress orchestrator.StressClient
	if cfg.StressRunnerURL != "" {
		cassandraStress = stressclient.New(cfg.StressRunnerURL, cfg.StressRunnerAPIKey, cfg.HTTPClientTimeout)
	}
	collector := metrics.NewCollector(cfg.NodeExporterPort, 5*time.Second)

	svc := orchestrator.New(
		repo,
		cassandraStress,
		collector,
		cfg.DefaultCassandraNodes,
		cfg.NodeExporterPort,
		cfg.DefaultMetricsPollIntervalMS,
		cfg.StressPollInterval,
	)

	if cfg.CouchDBStressRunnerURL != "" || len(cfg.DefaultCouchDBNodes) > 0 {
		var couchStress orchestrator.StressClient
		if cfg.CouchDBStressRunnerURL != "" {
			couchStress = stressclient.New(cfg.CouchDBStressRunnerURL, cfg.CouchDBStressRunnerAPIKey, cfg.HTTPClientTimeout)
		}
		couchCollector := collector
		if cfg.CouchDBNodeExporterPort != cfg.NodeExporterPort {
			couchCollector = metrics.NewCollector(cfg.CouchDBNodeExporterPort, 5*time.Second)
		}
		svc.ConfigureCouchDB(orchestrator.CouchDBConfig{
			StressClient:     couchStress,
			MetricsCollector: couchCollector,
			DefaultNodes:     cfg.DefaultCouchDBNodes,
			DefaultPort:      cfg.DefaultCouchDBPort,
			NodeExporterPort: cfg.CouchDBNodeExporterPort,
			DefaultUsername:  cfg.DefaultCouchDBUsername,
			DefaultPassword:  cfg.DefaultCouchDBPassword,
		})
	}

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           api.NewHandler(svc),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("go orchestrator listening on :%s (cassandra_runner=%s, cassandra_nodes=%v, cassandra_exporter_port=%d, couchdb_runner=%s, couchdb_nodes=%v, couchdb_exporter_port=%d)",
			cfg.Port, cfg.StressRunnerURL, cfg.DefaultCassandraNodes, cfg.NodeExporterPort, cfg.CouchDBStressRunnerURL, cfg.DefaultCouchDBNodes, cfg.CouchDBNodeExporterPort)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Println("go orchestrator shut down cleanly")
}
