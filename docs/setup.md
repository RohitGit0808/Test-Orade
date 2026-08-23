# TestOracle Phase 1 MVP — Setup Guide

## Prerequisites

| Tool | Minimum version | Install |
|------|----------------|---------|
| Docker + Docker Compose | 24+ | https://docs.docker.com/get-docker/ |
| Go | 1.22+ | https://go.dev/dl/ |
| Node.js | 20+ | https://nodejs.org |
| `psql` CLI | any | via brew / apt |

**Optional (for Kubernetes deployment):**
- `kubectl` 1.28+
- `minikube` 1.33+

---

## Quick Start (local, Docker Compose)

```bash
# 1. Clone the repo
git clone https://github.com/testorade/testorade.git
cd testorade

# 2. Install all deps, start infra, run migrations
make setup

# 3. Start orchestrator + worker
make run

# 4. (In another terminal) Start the dashboard
make dashboard
# → Open http://localhost:3000
```

---

## Step-by-step

### 1. Start infrastructure

```bash
cd infra && docker compose up -d
```

This starts:
- **PostgreSQL** on port 5432
- **Kafka + Zookeeper** on port 9092
- **OpenTelemetry Collector** on ports 4317/4318
- **Kafka UI** on port 8090 → http://localhost:8090
- **Redis** on port 6379

### 2. Run database migrations

```bash
make migrate
```

Or manually:
```bash
PGPASSWORD=testorade psql -h localhost -U testorade -d testorade -f db/migrations/001_initial.sql
```

### 3. Build Go binaries

```bash
make build
# Produces: bin/orchestrator, bin/worker, bin/testctl
```

### 4. Start the orchestrator

```bash
make run-orchestrator
# → Listening on http://localhost:8080
# → Raft bound on 127.0.0.1:7000
```

Verify: `curl http://localhost:8080/healthz`

### 5. Start a worker agent

```bash
make run-worker
# → Registers with orchestrator
# → Polls for tasks every 2s
```

### 6. Start the dashboard

```bash
make dashboard
# → http://localhost:3000
```

### 7. Submit a test suite

**Via CLI:**
```bash
./bin/testctl submit --file docs/examples/sample-suite.yaml
./bin/testctl status <suite-id> --watch
```

**Via REST:**
```bash
curl -X POST http://localhost:8080/api/v1/test-suites \
  -H "Content-Type: application/json" \
  -d '{
    "name": "smoke-tests",
    "parallelism": 4,
    "tests": [
      {
        "name": "homepage-load",
        "type": "playwright",
        "file": "tests/e2e/homepage.spec.ts",
        "timeout_sec": 30
      },
      {
        "name": "login-flow",
        "type": "playwright",
        "file": "tests/e2e/login.spec.ts",
        "timeout_sec": 60,
        "depends_on": ["homepage-load"]
      }
    ]
  }'
```

---

## Environment Variables

### Orchestrator

| Variable | Default | Description |
|----------|---------|-------------|
| `ORCHESTRATOR_HTTP_ADDR` | `:8080` | HTTP listen address |
| `DATABASE_URL` | `postgres://testorade:testorade@localhost:5432/testorade?sslmode=disable` | PostgreSQL DSN |
| `KAFKA_BROKERS` | _(empty)_ | Comma-separated Kafka brokers |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | _(empty)_ | OTEL Collector gRPC endpoint |
| `RAFT_NODE_ID` | `node-1` | Raft node identifier |
| `RAFT_BIND_ADDR` | `127.0.0.1:7000` | Raft TCP bind address |
| `RAFT_SINGLE_NODE` | `true` | Bootstrap as single-node cluster |
| `RAFT_DATA_DIR` | `/tmp/testorade/raft` | Raft log/snapshot directory |

### Worker

| Variable | Default | Description |
|----------|---------|-------------|
| `ORCHESTRATOR_URL` | `http://localhost:8080` | Orchestrator base URL |
| `WORKER_ID` | _(random UUID)_ | Worker identifier |
| `WORKER_IMAGE` | `testorade/test-worker:latest` | Docker image for test containers |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | _(empty)_ | OTEL Collector gRPC endpoint |

---

## Kubernetes Deployment

```bash
# 1. Setup Minikube
make minikube-setup

# 2. Build images in Minikube's Docker daemon
eval $(minikube docker-env)
docker build -t testorade/orchestrator:latest -f Dockerfile.orchestrator .
docker build -t testorade/worker:latest -f Dockerfile.worker .
make build-worker-image

# 3. Apply all manifests
make k8s-apply

# 4. Port-forward the orchestrator
kubectl -n testorade port-forward svc/orchestrator 8080:8080

# 5. Port-forward the dashboard
kubectl -n testorade port-forward svc/dashboard 3000:3000
```

---

## Running Tests

```bash
# Unit tests
make test

# Integration tests (requires running orchestrator)
make test-integration
```

---

## Monitoring

- **Prometheus metrics:** `http://localhost:8080/metrics`
- **OTEL Collector metrics:** `http://localhost:8888/metrics`
- **Kafka UI:** `http://localhost:8090`

---

## Common Issues

**Postgres connection refused:**  
Wait 5-10 seconds after `docker compose up -d` and retry `make migrate`.

**Worker can't connect to orchestrator:**  
Ensure orchestrator started without errors: `make run-orchestrator`

**Playwright tests fail in worker:**  
The test-worker Docker image must be built: `make build-worker-image`

**Raft won't bootstrap:**  
Delete the raft data dir and restart: `rm -rf /tmp/testorade/raft && make run-orchestrator`
