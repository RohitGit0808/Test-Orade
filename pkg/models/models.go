package models

import (
	"time"

	"github.com/google/uuid"
)

// ── Status types ─────────────────────────────────────────────────────────────

type SuiteStatus string

const (
	SuiteQueued    SuiteStatus = "queued"
	SuiteRunning   SuiteStatus = "running"
	SuiteCompleted SuiteStatus = "completed"
	SuiteFailed    SuiteStatus = "failed"
	SuiteCancelled SuiteStatus = "cancelled"
)

type TestStatus string

const (
	TestQueued   TestStatus = "queued"
	TestRunning  TestStatus = "running"
	TestPassed   TestStatus = "passed"
	TestFailed   TestStatus = "failed"
	TestSkipped  TestStatus = "skipped"
	TestCancelled TestStatus = "cancelled"
)

type WorkerStatus string

const (
	WorkerIdle     WorkerStatus = "idle"
	WorkerBusy     WorkerStatus = "busy"
	WorkerDraining WorkerStatus = "draining"
	WorkerOffline  WorkerStatus = "offline"
)

type TestType string

const (
	TestTypePlaywright TestType = "playwright"
	TestTypeK6         TestType = "k6"
	TestTypeAPI        TestType = "api"
	TestTypeJMeter     TestType = "jmeter"
)

// ── Core models ──────────────────────────────────────────────────────────────

type RetryPolicy struct {
	MaxRetries        int `json:"max_retries" yaml:"max_retries"`
	BackoffMultiplier int `json:"backoff_multiplier" yaml:"backoff_multiplier"`
	InitialDelaySec   int `json:"initial_delay_sec" yaml:"initial_delay_sec"`
}

func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{MaxRetries: 2, BackoffMultiplier: 2, InitialDelaySec: 5}
}

type TestSpec struct {
	ID         string            `json:"id" yaml:"id"`
	Name       string            `json:"name" yaml:"name"`
	Type       TestType          `json:"type" yaml:"type"`
	File       string            `json:"file" yaml:"file"`
	Env        map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
	TimeoutSec int               `json:"timeout_sec" yaml:"timeout_sec"`
	DependsOn  []string          `json:"depends_on,omitempty" yaml:"depends_on,omitempty"`
}

type TestSuite struct {
	ID             string            `json:"id"`
	Name           string            `json:"name" yaml:"name"`
	Description    string            `json:"description,omitempty" yaml:"description,omitempty"`
	Tests          []TestSpec        `json:"tests" yaml:"tests"`
	RetryPolicy    RetryPolicy       `json:"retry_policy" yaml:"retry_policy"`
	Parallelism    int               `json:"parallelism" yaml:"parallelism"`
	Labels         map[string]string `json:"labels,omitempty" yaml:"labels,omitempty"`
	Status         SuiteStatus       `json:"status"`
	TotalTests     int               `json:"total_tests"`
	CompletedTests int               `json:"completed_tests"`
	PassedTests    int               `json:"passed_tests"`
	FailedTests    int               `json:"failed_tests"`
	RunningTests   int               `json:"running_tests"`
	SubmittedBy    string            `json:"submitted_by,omitempty"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
	CreatedAt      time.Time         `json:"created_at"`
	StartedAt      *time.Time        `json:"started_at,omitempty"`
	CompletedAt    *time.Time        `json:"completed_at,omitempty"`
}

func NewTestSuite(name string, tests []TestSpec) *TestSuite {
	return &TestSuite{
		ID:          uuid.New().String(),
		Name:        name,
		Tests:       tests,
		RetryPolicy: DefaultRetryPolicy(),
		Parallelism: 4,
		Status:      SuiteQueued,
		TotalTests:  len(tests),
		Labels:      make(map[string]string),
		CreatedAt:   time.Now().UTC(),
	}
}

type TestRun struct {
	ID            string     `json:"id"`
	SuiteID       string     `json:"suite_id"`
	TestID        string     `json:"test_id"`
	TestName      string     `json:"test_name"`
	Attempt       int        `json:"attempt"`
	Status        TestStatus `json:"status"`
	WorkerID      string     `json:"worker_id,omitempty"`
	DurationMS    int64      `json:"duration_ms,omitempty"`
	FailureReason string     `json:"failure_reason,omitempty"`
	TraceID       string     `json:"trace_id,omitempty"`
	Artifacts     Artifacts  `json:"artifacts,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	CompletedAt   *time.Time `json:"completed_at,omitempty"`
}

type Artifacts struct {
	ScreenshotURL string `json:"screenshot_url,omitempty"`
	VideoURL      string `json:"video_url,omitempty"`
	HARFile       string `json:"har_file,omitempty"`
	LogsURL       string `json:"logs_url,omitempty"`
}

type Worker struct {
	ID           string       `json:"id"`
	Hostname     string       `json:"hostname"`
	IP           string       `json:"ip"`
	Status       WorkerStatus `json:"status"`
	Capabilities []string     `json:"capabilities"`
	MaxParallel  int          `json:"max_parallel"`
	RunningTests int          `json:"running_tests"`
	RegisteredAt time.Time    `json:"registered_at"`
	LastHeartbeat time.Time   `json:"last_heartbeat"`
}

// ── Kafka event ──────────────────────────────────────────────────────────────

type TestEvent struct {
	EventID       string     `json:"event_id"`
	SuiteID       string     `json:"suite_id"`
	TestID        string     `json:"test_id,omitempty"`
	TestName      string     `json:"test_name,omitempty"`
	EventType     string     `json:"event_type"`
	Status        TestStatus `json:"status,omitempty"`
	DurationMS    int64      `json:"duration_ms,omitempty"`
	FailureReason string     `json:"failure_reason,omitempty"`
	TraceID       string     `json:"trace_id,omitempty"`
	WorkerID      string     `json:"worker_id,omitempty"`
	Timestamp     time.Time  `json:"timestamp"`
}

const (
	EventTypeQueued    = "queued"
	EventTypeStarted   = "started"
	EventTypePassed    = "passed"
	EventTypeFailed    = "failed"
	EventTypeCancelled = "cancelled"
	EventTypeSuiteStarted   = "suite_started"
	EventTypeSuiteCompleted = "suite_completed"
)

// ── Task (internal scheduler unit) ──────────────────────────────────────────

type Task struct {
	ID      string
	SuiteID string
	TestSpec TestSpec
	Attempt  int
	Env      map[string]string
}
