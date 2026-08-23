# ── Stage 1: Build ────────────────────────────────────────────────────────────
FROM node:20-slim AS builder

WORKDIR /app
COPY package.json tsconfig.json ./
RUN npm install
COPY src/ ./src/
RUN npm run build

# ── Stage 2: Runtime ─────────────────────────────────────────────────────────
FROM mcr.microsoft.com/playwright:v1.48.0-jammy

# System deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy built runner
COPY --from=builder /app/dist/ ./dist/
COPY --from=builder /app/node_modules/ ./node_modules/
COPY package.json ./

# Install Playwright browsers
RUN npx playwright install --with-deps chromium

# Default environment (overridden by docker run -e)
ENV TASK_ID=""
ENV SUITE_ID=""
ENV TEST_FILE=""
ENV TEST_NAME=""
ENV TEST_TIMEOUT="60"
ENV WORKER_ID=""
ENV OTEL_EXPORTER_OTLP_ENDPOINT=""
ENV KAFKA_BROKERS=""
ENV BASE_URL="http://localhost:3000"

# Unprivileged user
RUN groupadd -r testorade && useradd -r -g testorade testorade
RUN chown -R testorade:testorade /app
USER testorade

ENTRYPOINT ["node", "dist/runner.js"]
