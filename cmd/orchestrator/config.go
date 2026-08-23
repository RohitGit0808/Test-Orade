package main

import (
	"os"
	"strings"
)

// Config holds all orchestrator configuration.
type Config struct {
	Env          string
	HTTPAddr     string
	DatabaseURL  string
	NodeID       string
	RaftBindAddr string
	RaftDataDir  string
	SingleNode   bool
	KafkaBrokers []string
	OTLPEndpoint string
}

func loadConfig() Config {
	cfg := Config{
		Env:          getEnv("TESTORADE_ENV", "local"),
		HTTPAddr:     getEnv("ORCHESTRATOR_HTTP_ADDR", ":8080"),
		DatabaseURL:  getEnv("DATABASE_URL", "postgres://testorade:testorade@localhost:5432/testorade?sslmode=disable"),
		NodeID:       getEnv("RAFT_NODE_ID", "node-1"),
		RaftBindAddr: getEnv("RAFT_BIND_ADDR", "127.0.0.1:7000"),
		RaftDataDir:  getEnv("RAFT_DATA_DIR", "/tmp/testorade/raft"),
		SingleNode:   getEnv("RAFT_SINGLE_NODE", "true") == "true",
		OTLPEndpoint: getEnv("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
	}

	brokers := getEnv("KAFKA_BROKERS", "")
	if brokers != "" {
		cfg.KafkaBrokers = strings.Split(brokers, ",")
	}

	return cfg
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
