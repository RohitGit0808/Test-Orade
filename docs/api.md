# TestOracle API Reference

Base URL: `http://localhost:8080`

All request/response bodies are JSON.

---

## Health

### GET /healthz
Returns 200 OK when the service is alive.

### GET /readyz
```json
{
  "status": "ok",
  "is_leader": true,
  "leader": "127.0.0.1:7000",
  "queue_depth": 3
}
```

---

## Test Suites

### POST /api/v1/test-suites
Submit a test suite for execution.

**Request:**
```json
{
  "name": "smoke-tests",
  "description": "Optional description",
  "parallelism": 4,
  "retry_policy": {
    "max_retries": 2,
    "backoff_multiplier": 2,
    "initial_delay_sec": 5
  },
  "labels": { "team": "payments", "env": "staging" },
  "tests": [
    {
      "name": "homepage-load",
      "type": "playwright",
      "file": "tests/e2e/homepage.spec.ts",
      "timeout_sec": 30,
      "env": { "BASE_URL": "https://staging.example.com" }
    },
    {
      "name": "login-flow",
      "type": "playwright",
      "file": "tests/e2e/login.spec.ts",
      "timeout_sec": 60,
      "depends_on": ["homepage-load"]
    }
  ]
}
```

**Response 201:**
```json
{
  "suite_id": "550e8400-e29b-41d4-a716-446655440000",
  "message": "test suite queued",
  "total_tests": 2
}
```

---

### GET /api/v1/test-suites
List recent test suites.

Query params: `limit` (default 20), `offset` (default 0)

**Response 200:**
```json
{
  "suites": [
    {
      "id": "...",
      "name": "smoke-tests",
      "status": "running",
      "total_tests": 10,
      "completed_tests": 7,
      "passed_tests": 6,
      "failed_tests": 1,
      "created_at": "2026-08-23T11:00:00Z"
    }
  ],
  "queue_depth": 3
}
```

---

### GET /api/v1/test-suites/:id
Get a test suite with full details.

---

### POST /api/v1/test-suites/:id/cancel
Cancel a running suite.

**Response 200:** `{ "message": "suite cancelled" }`

---

### GET /api/v1/test-suites/:id/runs
Get all test run results for a suite.

---

### GET /api/v1/test-suites/:id/events
Get test events for a suite.

Query params: `limit` (default 100)

---

## Workers

### POST /api/v1/workers/register
Register a worker agent.

**Request:**
```json
{
  "hostname": "worker-1",
  "ip": "10.0.0.1",
  "capabilities": ["playwright", "k6"],
  "max_parallel": 4
}
```

**Response 201:** `{ "worker_id": "...", "accepted": true }`

---

### POST /api/v1/workers/:id/heartbeat
```json
{ "status": "busy", "running_tests": 2 }
```

---

### DELETE /api/v1/workers/:id
Deregister a worker.

---

### GET /api/v1/workers
List active workers.

---

## Task Polling (Worker → Orchestrator)

### POST /api/v1/tasks/poll
```json
{ "worker_id": "...", "capabilities": ["playwright"] }
```

**Response (task available):**
```json
{
  "has_task": true,
  "task_id": "...",
  "suite_id": "...",
  "test": { "id": "...", "name": "login-flow", "type": "playwright", "file": "...", "timeout_sec": 60 },
  "env": { "BASE_URL": "https://staging.example.com" }
}
```

**Response (no task):** `{ "has_task": false }`

---

### POST /api/v1/tasks/:id/complete
Report task completion.

```json
{
  "worker_id": "...",
  "suite_id": "...",
  "test_id": "...",
  "test_name": "login-flow",
  "test_type": "playwright",
  "status": "passed",
  "duration_ms": 1250,
  "trace_id": "abc123"
}
```

---

## WebSocket

### WS /ws/events
Stream all test events across all suites.

### WS /ws/suites/:id/events
Stream events for a specific suite.

Messages are JSON:
```json
{ "type": "state", "suite": { ... } }
{ "type": "event", "event": { "event_type": "passed", "test_name": "...", ... } }
```

---

## Metrics

### GET /metrics
Prometheus metrics. Key metrics:
- `testorade_queue_depth` — pending tasks
- `testorade_suites_submitted_total` — total suites submitted
- `testorade_tests_completed_total{status="passed|failed"}` — completed tests
- `testorade_active_workers` — connected worker count
