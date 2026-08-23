package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/testorade/testorade/pkg/kafka"
	"github.com/testorade/testorade/pkg/orchestrator"
	"github.com/testorade/testorade/pkg/tracing"
)

func main() {
	cfg := loadConfig()

	log.Printf("Starting TestOracle Orchestrator v1.0 (env=%s)", cfg.Env)

	// ── OTEL tracing ────────────────────────────────────────────────────────
	ctx := context.Background()
	if cfg.OTLPEndpoint != "" {
		shutdown, err := tracing.Init(ctx, "testorade-orchestrator", cfg.OTLPEndpoint)
		if err != nil {
			log.Printf("WARN: tracing init failed: %v (continuing without tracing)", err)
		} else {
			defer shutdown(ctx)
		}
	}

	// ── PostgreSQL store ─────────────────────────────────────────────────────
	store, err := orchestrator.NewStore(cfg.DatabaseURL)
	if err != nil {
		log.Printf("WARN: connect to postgres: %v", err)
		log.Println("WARN: Running without PostgreSQL — data will not be persisted. Start Postgres and restart.")
		// Create an in-memory no-op store so the orchestrator can still serve requests
		store = orchestrator.NewNoopStore()
	} else {
		defer store.Close()
		log.Println("Connected to PostgreSQL")
	}

	// ── Scheduler ───────────────────────────────────────────────────────────
	sched := orchestrator.NewScheduler(store)

	// ── Raft node ────────────────────────────────────────────────────────────
	raftNode, err := orchestrator.NewRaftNode(
		cfg.NodeID, cfg.RaftBindAddr, cfg.RaftDataDir, cfg.SingleNode, sched,
	)
	if err != nil {
		log.Fatalf("FATAL: raft init: %v", err)
	}
	defer raftNode.Shutdown()
	log.Printf("Raft node started (nodeID=%s, bindAddr=%s)", cfg.NodeID, cfg.RaftBindAddr)

	// ── Kafka producer (optional) ────────────────────────────────────────────
	var producer *kafka.Producer
	if len(cfg.KafkaBrokers) > 0 {
		producer = kafka.NewProducer(cfg.KafkaBrokers)
		defer producer.Close()
		if err := kafka.EnsureTopics(cfg.KafkaBrokers); err != nil {
			log.Printf("WARN: kafka topic creation: %v (continuing)", err)
		} else {
			log.Printf("Kafka connected (%v)", cfg.KafkaBrokers)
		}
	} else {
		log.Println("WARN: Kafka not configured; events will not be published")
	}

	// ── HTTP server ──────────────────────────────────────────────────────────
	handler := NewHandler(sched, store, raftNode, producer)
	srv := &http.Server{
		Addr:         cfg.HTTPAddr,
		Handler:      handler.Routes(),
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 60 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	go func() {
		log.Printf("HTTP server listening on %s", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server: %v", err)
		}
	}()

	// ── Graceful shutdown ────────────────────────────────────────────────────
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP shutdown error: %v", err)
	}
	log.Println("Orchestrator stopped")
}
