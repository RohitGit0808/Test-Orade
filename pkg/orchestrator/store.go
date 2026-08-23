package orchestrator

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"github.com/testorade/testorade/pkg/models"
)

// Store handles all PostgreSQL operations.
type Store struct {
	db *sql.DB
}

// NewNoopStore returns a Store that silently no-ops all operations.
// Used when PostgreSQL is unavailable; allows the orchestrator to start without persistence.
func NewNoopStore() *Store {
	return &Store{db: nil}
}

func (s *Store) available() bool { return s.db != nil }

func NewStore(dsn string) (*Store, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open db: %w", err)
	}
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping db: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	if s.db == nil { return nil }
	return s.db.Close()
}

// ── Test Suites ──────────────────────────────────────────────────────────────

func (s *Store) CreateTestSuite(ctx context.Context, suite *models.TestSuite) error {
	if !s.available() { return nil }
	retryJSON, _ := json.Marshal(suite.RetryPolicy)
	labelsJSON, _ := json.Marshal(suite.Labels)

	_, err := s.db.ExecContext(ctx, `
		INSERT INTO test_suites
			(id, name, description, status, parallelism, retry_policy, labels, total_tests, submitted_by, idempotency_key)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		ON CONFLICT (idempotency_key) DO NOTHING`,
		suite.ID, suite.Name, suite.Description, string(suite.Status),
		suite.Parallelism, string(retryJSON), string(labelsJSON),
		suite.TotalTests, suite.SubmittedBy, suite.IdempotencyKey,
	)
	if err != nil {
		return fmt.Errorf("create suite: %w", err)
	}

	for _, t := range suite.Tests {
		if t.ID == "" {
			t.ID = uuid.New().String()
		}
		envJSON, _ := json.Marshal(t.Env)
		_, err = s.db.ExecContext(ctx, `
			INSERT INTO test_specs (id, suite_id, name, type, file, env, timeout_sec, depends_on)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
			t.ID, suite.ID, t.Name, string(t.Type), t.File,
			string(envJSON), t.TimeoutSec, t.DependsOn,
		)
		if err != nil {
			return fmt.Errorf("create test spec %s: %w", t.Name, err)
		}
	}
	return nil
}

func (s *Store) GetTestSuite(ctx context.Context, id string) (*models.TestSuite, error) {
	if !s.available() { return nil, nil }
	row := s.db.QueryRowContext(ctx, `
		SELECT id, name, description, status, parallelism, retry_policy, labels,
		       total_tests, completed_tests, passed_tests, failed_tests,
		       submitted_by, created_at, started_at, completed_at
		FROM test_suites WHERE id = $1`, id)

	suite := &models.TestSuite{}
	var retryJSON, labelsJSON []byte
	var startedAt, completedAt sql.NullTime

	err := row.Scan(
		&suite.ID, &suite.Name, &suite.Description, &suite.Status,
		&suite.Parallelism, &retryJSON, &labelsJSON,
		&suite.TotalTests, &suite.CompletedTests, &suite.PassedTests, &suite.FailedTests,
		&suite.SubmittedBy, &suite.CreatedAt, &startedAt, &completedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get suite: %w", err)
	}

	json.Unmarshal(retryJSON, &suite.RetryPolicy)
	json.Unmarshal(labelsJSON, &suite.Labels)
	if startedAt.Valid {
		suite.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		suite.CompletedAt = &completedAt.Time
	}

	// Load test specs
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, name, type, file, env, timeout_sec, depends_on FROM test_specs WHERE suite_id = $1`, id)
	if err != nil {
		return nil, fmt.Errorf("get test specs: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var t models.TestSpec
		var envJSON []byte
		if err := rows.Scan(&t.ID, &t.Name, &t.Type, &t.File, &envJSON, &t.TimeoutSec, &t.DependsOn); err != nil {
			return nil, err
		}
		json.Unmarshal(envJSON, &t.Env)
		suite.Tests = append(suite.Tests, t)
	}
	return suite, nil
}

func (s *Store) ListTestSuites(ctx context.Context, limit, offset int) ([]*models.TestSuite, error) {
	if !s.available() { return nil, nil }
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, name, status, total_tests, completed_tests, passed_tests, failed_tests, created_at
		FROM test_suites ORDER BY created_at DESC LIMIT $1 OFFSET $2`, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var suites []*models.TestSuite
	for rows.Next() {
		s := &models.TestSuite{}
		if err := rows.Scan(&s.ID, &s.Name, &s.Status,
			&s.TotalTests, &s.CompletedTests, &s.PassedTests, &s.FailedTests, &s.CreatedAt); err != nil {
			return nil, err
		}
		suites = append(suites, s)
	}
	return suites, nil
}

func (s *Store) UpdateSuiteStatus(ctx context.Context, id string, status models.SuiteStatus) error {
	if !s.available() { return nil }
	var q string
	var args []any
	switch status {
	case models.SuiteRunning:
		q = `UPDATE test_suites SET status=$1, started_at=now() WHERE id=$2`
		args = []any{string(status), id}
	case models.SuiteCompleted, models.SuiteFailed, models.SuiteCancelled:
		q = `UPDATE test_suites SET status=$1, completed_at=now() WHERE id=$2`
		args = []any{string(status), id}
	default:
		q = `UPDATE test_suites SET status=$1 WHERE id=$2`
		args = []any{string(status), id}
	}
	_, err := s.db.ExecContext(ctx, q, args...)
	return err
}

func (s *Store) IncrementSuiteCounters(ctx context.Context, suiteID string, passed, failed int) error {
	if !s.available() { return nil }
	_, err := s.db.ExecContext(ctx, `
		UPDATE test_suites SET
			completed_tests = completed_tests + $1,
			passed_tests    = passed_tests + $2,
			failed_tests    = failed_tests + $3
		WHERE id = $4`,
		passed+failed, passed, failed, suiteID)
	return err
}

// ── Test Runs ────────────────────────────────────────────────────────────────

func (s *Store) CreateTestRun(ctx context.Context, run *models.TestRun) error {
	if !s.available() { return nil }
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO test_runs (id, suite_id, test_id, attempt, status, created_at)
		VALUES ($1,$2,$3,$4,$5,now())`,
		run.ID, run.SuiteID, run.TestID, run.Attempt, string(run.Status))
	return err
}

func (s *Store) UpdateTestRun(ctx context.Context, run *models.TestRun) error {
	if !s.available() { return nil }
	artifactsJSON, _ := json.Marshal(run.Artifacts)
	_, err := s.db.ExecContext(ctx, `
		UPDATE test_runs SET
			status=$1, worker_id=$2, duration_ms=$3,
			failure_reason=$4, trace_id=$5, artifacts=$6,
			started_at=$7, completed_at=$8
		WHERE id=$9`,
		string(run.Status), run.WorkerID, run.DurationMS,
		run.FailureReason, run.TraceID, string(artifactsJSON),
		run.StartedAt, run.CompletedAt, run.ID)
	return err
}

func (s *Store) GetTestRuns(ctx context.Context, suiteID string) ([]*models.TestRun, error) {
	if !s.available() { return nil, nil }
	rows, err := s.db.QueryContext(ctx, `
		SELECT r.id, r.suite_id, r.test_id, s.name, r.attempt, r.status,
		       r.worker_id, r.duration_ms, r.failure_reason, r.trace_id,
		       r.created_at, r.started_at, r.completed_at
		FROM test_runs r
		JOIN test_specs s ON r.test_id = s.id
		WHERE r.suite_id = $1
		ORDER BY r.created_at`, suiteID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var runs []*models.TestRun
	for rows.Next() {
		r := &models.TestRun{}
		var workerID sql.NullString
		var durationMS sql.NullInt64
		var failureReason, traceID sql.NullString
		var startedAt, completedAt sql.NullTime
		if err := rows.Scan(
			&r.ID, &r.SuiteID, &r.TestID, &r.TestName, &r.Attempt, &r.Status,
			&workerID, &durationMS, &failureReason, &traceID,
			&r.CreatedAt, &startedAt, &completedAt,
		); err != nil {
			return nil, err
		}
		if workerID.Valid { r.WorkerID = workerID.String }
		if durationMS.Valid { r.DurationMS = durationMS.Int64 }
		if failureReason.Valid { r.FailureReason = failureReason.String }
		if traceID.Valid { r.TraceID = traceID.String }
		if startedAt.Valid { r.StartedAt = &startedAt.Time }
		if completedAt.Valid { r.CompletedAt = &completedAt.Time }
		runs = append(runs, r)
	}
	return runs, nil
}

// ── Workers ──────────────────────────────────────────────────────────────────

func (s *Store) UpsertWorker(ctx context.Context, w *models.Worker) error {
	if !s.available() { return nil }
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO workers (id, hostname, ip, status, capabilities, max_parallel, running_tests, last_heartbeat)
		VALUES ($1,$2,$3,$4,$5,$6,$7,now())
		ON CONFLICT (id) DO UPDATE SET
			status=EXCLUDED.status,
			running_tests=EXCLUDED.running_tests,
			last_heartbeat=now()`,
		w.ID, w.Hostname, w.IP, string(w.Status), w.Capabilities, w.MaxParallel, w.RunningTests)
	return err
}

func (s *Store) UpdateWorkerStatus(ctx context.Context, id string, status models.WorkerStatus, running int) error {
	if !s.available() { return nil }
	_, err := s.db.ExecContext(ctx,
		`UPDATE workers SET status=$1, running_tests=$2, last_heartbeat=now() WHERE id=$3`,
		string(status), running, id)
	return err
}

func (s *Store) ListWorkers(ctx context.Context) ([]*models.Worker, error) {
	if !s.available() { return nil, nil }
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, hostname, ip, status, capabilities, max_parallel, running_tests, registered_at, last_heartbeat
		FROM workers WHERE last_heartbeat > now() - interval '60 seconds'
		ORDER BY last_heartbeat DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var workers []*models.Worker
	for rows.Next() {
		w := &models.Worker{}
		if err := rows.Scan(
			&w.ID, &w.Hostname, &w.IP, &w.Status,
			&w.Capabilities, &w.MaxParallel, &w.RunningTests,
			&w.RegisteredAt, &w.LastHeartbeat,
		); err != nil {
			return nil, err
		}
		workers = append(workers, w)
	}
	return workers, nil
}

// ── Test Events ──────────────────────────────────────────────────────────────

func (s *Store) RecordTestEvent(ctx context.Context, evt *models.TestEvent) error {
	if !s.available() { return nil }
	payloadJSON, _ := json.Marshal(map[string]any{})
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO test_events
			(id, suite_id, test_id, test_name, event_type, status, duration_ms, failure_reason, trace_id, worker_id, payload)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		evt.EventID, evt.SuiteID, evt.TestID, evt.TestName,
		evt.EventType, string(evt.Status), evt.DurationMS,
		evt.FailureReason, evt.TraceID, evt.WorkerID, string(payloadJSON),
	)
	return err
}

func (s *Store) GetTestEvents(ctx context.Context, suiteID string, limit int) ([]*models.TestEvent, error) {
	if !s.available() { return nil, nil }
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, suite_id, test_id, test_name, event_type, status,
		       duration_ms, failure_reason, trace_id, worker_id, created_at
		FROM test_events WHERE suite_id = $1
		ORDER BY created_at DESC LIMIT $2`, suiteID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []*models.TestEvent
	for rows.Next() {
		e := &models.TestEvent{}
		var testID, testName, failureReason, traceID, workerID sql.NullString
		var durationMS sql.NullInt64
		if err := rows.Scan(
			&e.EventID, &e.SuiteID, &testID, &testName,
			&e.EventType, &e.Status,
			&durationMS, &failureReason, &traceID, &workerID, &e.Timestamp,
		); err != nil {
			return nil, err
		}
		if testID.Valid { e.TestID = testID.String }
		if testName.Valid { e.TestName = testName.String }
		if failureReason.Valid { e.FailureReason = failureReason.String }
		if traceID.Valid { e.TraceID = traceID.String }
		if workerID.Valid { e.WorkerID = workerID.String }
		if durationMS.Valid { e.DurationMS = durationMS.Int64 }
		events = append(events, e)
	}
	return events, nil
}
