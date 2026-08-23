.PHONY: setup run stop build test dashboard proto migrate clean

# ── Go path detection ────────────────────────────────────────────────────────
# Support Go installed in ~/go/bin (no-sudo install) or system-wide
GOBIN  := $(shell echo $${HOME}/go/bin)
export PATH := $(GOBIN):$(PATH)
export GOPATH := $(HOME)/gopath

# ── Environment ─────────────────────────────────────────────────────────────
GOCMD      = go
GOBUILD    = $(GOCMD) build
GOTEST     = $(GOCMD) test
GOMOD      = $(GOCMD) mod
DOCKER     = docker
KUBECTL    = kubectl
MINIKUBE   = minikube

ORCHESTRATOR_BIN = bin/orchestrator
WORKER_BIN       = bin/worker
CLI_BIN          = bin/testctl

# ── Setup ────────────────────────────────────────────────────────────────────
setup: install-go check-deps install-tools
	@echo "==> Downloading Go dependencies..."
	$(GOMOD) tidy
	@echo "==> Building dashboard dependencies..."
	cd dashboard && npm install
	@if which docker > /dev/null 2>&1; then \
	  echo "==> Starting infrastructure (Kafka, Postgres, OTEL)..."; \
	  cd infra && $(DOCKER) compose up -d; \
	  echo "==> Waiting for Postgres to be ready..."; \
	  sleep 8; \
	  $(MAKE) migrate; \
	else \
	  echo "⚠️  Docker not found — skipping infra startup. See docs/setup.md for manual setup."; \
	fi
	@echo ""
	@echo "✅ Setup complete. Run 'make run' to start everything."

# Install Go if not present (macOS arm64)
install-go:
	@if ! which go > /dev/null 2>&1; then \
	  echo "==> Go not found. Installing Go 1.22 to ~/go ..."; \
	  ARCH=$$(uname -m); \
	  if [ "$$ARCH" = "arm64" ]; then GOARCH=arm64; else GOARCH=amd64; fi; \
	  curl -sL https://go.dev/dl/go1.22.10.darwin-$${GOARCH}.tar.gz -o /tmp/go.tar.gz; \
	  tar -xzf /tmp/go.tar.gz -C $${HOME}/; \
	  echo "✅ Go installed at ~/go/bin/go"; \
	else \
	  echo "✅ Go already installed: $$(go version)"; \
	fi

check-deps:
	@which go > /dev/null || (echo "ERROR: go not found. Run 'make install-go'" && exit 1)
	@which npm > /dev/null || (echo "ERROR: npm not found. Install Node.js from https://nodejs.org" && exit 1)
	@which docker > /dev/null 2>&1 || echo "⚠️  Warning: docker not found. Infra (Kafka/Postgres) requires Docker Desktop."

install-tools:
	@which protoc > /dev/null 2>&1 || echo "Warning: protoc not found; skipping proto generation"
	@go install google.golang.org/protobuf/cmd/protoc-gen-go@latest 2>/dev/null || true
	@go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest 2>/dev/null || true

# ── Build ────────────────────────────────────────────────────────────────────
build: build-orchestrator build-worker build-cli

build-orchestrator:
	@echo "==> Building orchestrator..."
	@mkdir -p bin
	$(GOBUILD) -o $(ORCHESTRATOR_BIN) ./cmd/orchestrator/...

build-worker:
	@echo "==> Building worker agent..."
	@mkdir -p bin
	$(GOBUILD) -o $(WORKER_BIN) ./cmd/worker/...

build-cli:
	@echo "==> Building CLI (testctl)..."
	@mkdir -p bin
	$(GOBUILD) -o $(CLI_BIN) ./cmd/cli/...

build-worker-image:
	@echo "==> Building test-worker Docker image..."
	$(DOCKER) build -t testorade/test-worker:latest ./test-worker/

# ── Proto generation ─────────────────────────────────────────────────────────
proto:
	@which protoc > /dev/null 2>&1 || (echo "ERROR: protoc not installed" && exit 1)
	protoc --go_out=. --go_opt=paths=source_relative \
	       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
	       proto/orchestrator.proto

# ── Database migrations ──────────────────────────────────────────────────────
migrate:
	@echo "==> Running database migrations..."
	@for f in db/migrations/*.sql; do \
	  echo "  Applying $$f..."; \
	  PGPASSWORD=testorade psql -h localhost -U testorade -d testorade -f $$f 2>&1 || true; \
	done

# ── Run (local Docker Compose) ───────────────────────────────────────────────
run: build
	@if which docker > /dev/null 2>&1; then \
	  echo "==> Starting infrastructure..."; \
	  cd infra && $(DOCKER) compose up -d; \
	  sleep 3; \
	else \
	  echo "⚠️  Docker not found — starting orchestrator without Kafka/Postgres."; \
	  echo "   Set DATABASE_URL and KAFKA_BROKERS env vars to connect to external services."; \
	fi
	@echo "==> Starting orchestrator (background)..."
	@TESTORADE_ENV=local DATABASE_URL="$${DATABASE_URL:-postgres://testorade:testorade@localhost:5432/testorade?sslmode=disable}" \
	  KAFKA_BROKERS="$${KAFKA_BROKERS:-}" \
	  $(ORCHESTRATOR_BIN) &
	@sleep 1
	@echo "==> Starting worker agent (background)..."
	@TESTORADE_ENV=local ORCHESTRATOR_URL="http://localhost:8080" $(WORKER_BIN) &
	@echo ""
	@echo "✅ TestOracle running!"
	@echo "   Orchestrator API: http://localhost:8080"
	@echo "   Metrics:          http://localhost:8080/metrics"
	@echo "   Dashboard:        http://localhost:3000"
	@echo ""
	@echo "Run 'make dashboard' in another terminal to start the React dashboard"

run-infra:
	cd infra && $(DOCKER) compose up -d

run-orchestrator: build-orchestrator
	TESTORADE_ENV=local $(ORCHESTRATOR_BIN)

run-worker: build-worker
	TESTORADE_ENV=local ORCHESTRATOR_URL="http://localhost:8080" $(WORKER_BIN)

dashboard:
	@echo "==> Starting dashboard dev server..."
	@echo "   Open: http://localhost:3000"
	cd dashboard && npm run dev

# ── Stop ─────────────────────────────────────────────────────────────────────
stop:
	@pkill -f "bin/orchestrator" || true
	@pkill -f "bin/worker" || true
	cd infra && $(DOCKER) compose down

# ── Test ─────────────────────────────────────────────────────────────────────
test:
	$(GOTEST) -v -race ./...

test-integration:
	$(GOTEST) -v -tags=integration ./tests/integration/...

# ── Kubernetes ───────────────────────────────────────────────────────────────
k8s-apply:
	$(KUBECTL) apply -f k8s/namespace.yaml
	$(KUBECTL) apply -f k8s/configmaps.yaml
	$(KUBECTL) apply -f k8s/rbac.yaml
	$(KUBECTL) apply -f k8s/services.yaml
	$(KUBECTL) apply -f k8s/postgres-statefulset.yaml
	$(KUBECTL) apply -f k8s/kafka-statefulset.yaml
	$(KUBECTL) apply -f k8s/orchestrator-deployment.yaml
	$(KUBECTL) apply -f k8s/worker-daemonset.yaml

k8s-delete:
	$(KUBECTL) delete -f k8s/ --ignore-not-found

minikube-setup:
	$(MINIKUBE) start --memory=8192 --cpus=4 --driver=docker
	$(MINIKUBE) addons enable ingress
	$(MINIKUBE) addons enable metrics-server
	eval $$($(MINIKUBE) docker-env)
	$(MAKE) build-worker-image

# ── Clean ────────────────────────────────────────────────────────────────────
clean:
	rm -rf bin/
	cd infra && $(DOCKER) compose down -v || true

logs:
	cd infra && $(DOCKER) compose logs -f

logs-orchestrator:
	cd infra && $(DOCKER) compose logs -f orchestrator

submit-sample:
	@echo "==> Submitting sample test suite..."
	$(CLI_BIN) submit --file docs/examples/sample-suite.yaml

help:
	@echo "TestOracle Makefile targets:"
	@echo "  make setup              Install deps, start infra, run migrations"
	@echo "  make run                Build and run everything locally"
	@echo "  make build              Build all Go binaries"
	@echo "  make dashboard          Start React dashboard dev server"
	@echo "  make test               Run unit tests"
	@echo "  make test-integration   Run integration tests"
	@echo "  make k8s-apply          Deploy to Kubernetes"
	@echo "  make minikube-setup     Setup Minikube for local K8s testing"
	@echo "  make stop               Stop all services"
	@echo "  make clean              Remove build artifacts and volumes"
	@echo "  make logs               Tail Docker Compose logs"
	@echo "  make submit-sample      Submit a sample test suite"
