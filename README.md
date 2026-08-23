# 🔮 TestOracle
<img width="1280" height="832" alt="Screenshot 2026-08-23 at 11 47 27 AM" src="https://github.com/user-attachments/assets/90cb2d4e-7e36-44d7-903c-c119e4dc908a" />

> **Kubernetes-native distributed test orchestration with Raft consensus, OTEL tracing, and real-time dashboards.**

[![Go](https://img.shields.io/badge/Go-1.22+-00ADD8?logo=go)](https://go.dev)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.6-3178C6?logo=typescript)](https://typescriptlang.org)
[![Playwright](https://img.shields.io/badge/Playwright-1.48-45ba4b?logo=playwright)](https://playwright.dev)
[![Kafka](https://img.shields.io/badge/Kafka-7.7-231F20?logo=apachekafka)](https://kafka.apache.org)

---

## What is TestOracle?

TestOracle is a distributed test execution platform that:

- **Orchestrates** Playwright, k6, and API tests across Kubernetes worker pods
- **Ensures reliability** via Raft consensus (exactly-once semantics, leader election)
- **Streams results** in real-time via WebSocket to a live dashboard
- **Collects traces** with OpenTelemetry → Kafka → OTEL Collector pipeline
- **Retries intelligently** with configurable backoff and dependency ordering

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    TestOracle Stack                      │
├─────────────────────────────────────────────────────────┤
│                                                           │
│   testctl CLI ──► REST API ──► Orchestrator (Go)         │
│   Dashboard ─────► WebSocket ──► Raft State Machine      │
│                                    │                     │
│                    ┌───────────────┼──────────────────┐  │
│                    ▼               ▼                  ▼  │
│             Worker Pod 1    Worker Pod 2    Worker Pod N │
│             (Playwright)    (Playwright)    (k6/API)    │
│                    │               │               │    │
│                    └───────────────┼───────────────┘    │
│                                    ▼                     │
│                             Kafka Topics                 │
│                        (test-events, test-results,       │
│                         otel-traces)                     │
│                                    │                     │
│                                    ▼                     │
│                         OTEL Collector                   │
│                         PostgreSQL (metadata)            │
│                         Redis (cache)                    │
└─────────────────────────────────────────────────────────┘
```

---

## Quick Start

```bash
# Install deps + start infra + migrate DB
make setup

# Build & run everything (orchestrator + worker)
make run

# Start the React dashboard
make dashboard
# → http://localhost:3000

# Submit a test suite
./bin/testctl submit --file docs/examples/sample-suite.yaml

# Watch it run
./bin/testctl status <suite-id> --watch

# View workers
./bin/testctl workers
```

---

## Project Structure

```
testorade/
├── cmd/
│   ├── orchestrator/       # Go: HTTP+gRPC server, Raft bootstrap, config
│   ├── worker/             # Go: worker agent (registers, polls tasks, executes)
│   └── cli/                # Go: testctl CLI
├── pkg/
│   ├── orchestrator/       # Scheduler, Raft FSM, PostgreSQL store
│   ├── worker/             # Task executor (Docker runner)
│   ├── kafka/              # Producer + consumer wrappers
│   ├── tracing/            # OTEL SDK setup
│   └── models/             # Shared Go types
├── proto/                  # gRPC protobuf definitions
├── test-worker/            # Playwright Docker image (Node.js + TypeScript)
│   └── src/                # runner.ts, reporter.ts, tracing.ts
├── dashboard/              # React + Vite dashboard
│   └── src/                # App.tsx, hooks.ts, types.ts
├── infra/
│   ├── docker-compose.yml  # Kafka, Zookeeper, OTEL, PostgreSQL, Redis
│   └── otel-collector-config.yaml
├── k8s/                    # Kubernetes manifests
│   ├── namespace.yaml
│   ├── orchestrator-deployment.yaml
│   ├── worker-daemonset.yaml
│   ├── kafka-statefulset.yaml
│   ├── postgres-statefulset.yaml
│   ├── rbac.yaml
│   ├── services.yaml
│   └── configmaps.yaml
├── db/migrations/          # PostgreSQL schema
├── tests/integration/      # Integration tests (E2E)
├── docs/                   # Setup, API, Architecture guides
└── Makefile
```

---

## Key Features (Phase 1 MVP)

| Feature | Status |
|---------|--------|
| Raft consensus (leader election, log replication) | ✅ |
| Test queue with topological sort (depends_on) | ✅ |
| Retry with exponential backoff | ✅ |
| Worker registration + heartbeat | ✅ |
| REST API (submit, status, cancel, workers) | ✅ |
| WebSocket live event streaming | ✅ |
| React dashboard (real-time queue + results) | ✅ |
| Playwright worker Docker image + OTEL spans | ✅ |
| Kafka event publishing | ✅ |
| OpenTelemetry Collector pipeline | ✅ |
| PostgreSQL metadata persistence | ✅ |
| Kubernetes manifests (DaemonSet, Deployment) | ✅ |
| Prometheus metrics | ✅ |
| CLI (`testctl submit/status/cancel/workers`) | ✅ |

---

## Makefile Targets

```bash
make setup              # Install deps, start infra, run migrations
make run                # Build + run orchestrator + worker
make build              # Build all Go binaries
make dashboard          # Start React dashboard dev server
make test               # Run unit tests
make test-integration   # Run integration tests
make k8s-apply          # Deploy to Kubernetes
make minikube-setup     # Setup Minikube for local K8s
make build-worker-image # Build test-worker Docker image
make stop               # Stop all services
make clean              # Remove build artifacts
make logs               # Tail Docker Compose logs
make submit-sample      # Submit the sample test suite
```

---

## Documentation

- [Setup Guide](docs/setup.md)
- [API Reference](docs/api.md)
- [Example Suite](docs/examples/sample-suite.yaml)

---

## Roadmap

- **Phase 2 (Weeks 4-6):** Trace Correlator (DuckDB + ClickHouse), LLM Analysis Engine (Claude API), Anomaly Detection
- **Phase 3 (Weeks 7-9):** Multi-node Raft, Kubernetes Operator (CRD), Multi-tenant isolation, Mutation Testing
- **Phase 4 (Weeks 10-12):** Flakiness prediction (ML), Property-based test generation, Production traffic replay
