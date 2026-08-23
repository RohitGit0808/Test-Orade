-- TestOracle Phase 1 Database Schema
-- Migration 001: Initial tables

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ── Test Suites ──────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS test_suites (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            TEXT NOT NULL,
    description     TEXT,
    status          TEXT NOT NULL DEFAULT 'queued'
                        CHECK (status IN ('queued','running','completed','failed','cancelled')),
    parallelism     INT NOT NULL DEFAULT 1,
    retry_policy    JSONB NOT NULL DEFAULT '{"max_retries":2,"backoff_multiplier":2,"initial_delay_sec":5}',
    labels          JSONB NOT NULL DEFAULT '{}',
    total_tests     INT NOT NULL DEFAULT 0,
    completed_tests INT NOT NULL DEFAULT 0,
    passed_tests    INT NOT NULL DEFAULT 0,
    failed_tests    INT NOT NULL DEFAULT 0,
    submitted_by    TEXT,
    idempotency_key TEXT UNIQUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_test_suites_status    ON test_suites (status);
CREATE INDEX IF NOT EXISTS idx_test_suites_created   ON test_suites (created_at DESC);

-- ── Test Specs (individual tests within a suite) ─────────────────────────────

CREATE TABLE IF NOT EXISTS test_specs (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    suite_id    UUID NOT NULL REFERENCES test_suites(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    type        TEXT NOT NULL DEFAULT 'playwright'
                    CHECK (type IN ('playwright','k6','api','jmeter')),
    file        TEXT NOT NULL,
    env         JSONB NOT NULL DEFAULT '{}',
    timeout_sec INT NOT NULL DEFAULT 60,
    depends_on  TEXT[] DEFAULT '{}',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_test_specs_suite ON test_specs (suite_id);

-- ── Test Runs (one row per execution attempt of a test) ──────────────────────

CREATE TABLE IF NOT EXISTS test_runs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    suite_id        UUID NOT NULL REFERENCES test_suites(id) ON DELETE CASCADE,
    test_id         UUID NOT NULL REFERENCES test_specs(id) ON DELETE CASCADE,
    attempt         INT NOT NULL DEFAULT 1,
    status          TEXT NOT NULL DEFAULT 'queued'
                        CHECK (status IN ('queued','running','passed','failed','skipped','cancelled')),
    worker_id       UUID,
    duration_ms     BIGINT,
    failure_reason  TEXT,
    trace_id        TEXT,
    artifacts       JSONB DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_test_runs_suite     ON test_runs (suite_id);
CREATE INDEX IF NOT EXISTS idx_test_runs_test      ON test_runs (test_id);
CREATE INDEX IF NOT EXISTS idx_test_runs_status    ON test_runs (status);
CREATE INDEX IF NOT EXISTS idx_test_runs_worker    ON test_runs (worker_id);
CREATE INDEX IF NOT EXISTS idx_test_runs_trace     ON test_runs (trace_id);
CREATE INDEX IF NOT EXISTS idx_test_runs_created   ON test_runs (created_at DESC);

-- ── Workers ──────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS workers (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    hostname        TEXT NOT NULL,
    ip              TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'idle'
                        CHECK (status IN ('idle','busy','draining','offline')),
    capabilities    TEXT[] NOT NULL DEFAULT '{playwright}',
    max_parallel    INT NOT NULL DEFAULT 4,
    running_tests   INT NOT NULL DEFAULT 0,
    registered_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_workers_status    ON workers (status);
CREATE INDEX IF NOT EXISTS idx_workers_heartbeat ON workers (last_heartbeat DESC);

-- ── Test Events (Kafka event log in DB for durability) ───────────────────────

CREATE TABLE IF NOT EXISTS test_events (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    suite_id        UUID NOT NULL REFERENCES test_suites(id) ON DELETE CASCADE,
    test_id         UUID,
    test_name       TEXT,
    event_type      TEXT NOT NULL,
    status          TEXT,
    duration_ms     BIGINT,
    failure_reason  TEXT,
    trace_id        TEXT,
    worker_id       UUID,
    payload         JSONB DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_test_events_suite   ON test_events (suite_id);
CREATE INDEX IF NOT EXISTS idx_test_events_created ON test_events (created_at DESC);

-- ── Raft State (for local single-node fallback; Raft uses its own BoltDB) ────

CREATE TABLE IF NOT EXISTS raft_metadata (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ── Flaky Test Predictions (Phase 2 placeholder) ─────────────────────────────

CREATE TABLE IF NOT EXISTS flaky_test_predictions (
    test_id                 UUID,
    predicted_failure_prob  FLOAT,
    predicted_failure_time  TIMESTAMPTZ,
    quarantined             BOOLEAN DEFAULT FALSE,
    created_at              TIMESTAMPTZ DEFAULT now()
);
