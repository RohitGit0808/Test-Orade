package orchestrator

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/testorade/testorade/pkg/models"
)

// Scheduler manages the test queue and assigns tasks to workers.
type Scheduler struct {
	mu      sync.RWMutex
	store   *Store
	queue   []*models.Task          // FIFO queue of pending tasks
	workers map[string]*models.Worker
	// subscribers for live event streaming (WebSocket)
	subs    map[string][]chan *models.TestEvent
	subsMu  sync.RWMutex
}

func NewScheduler(store *Store) *Scheduler {
	return &Scheduler{
		store:   store,
		workers: make(map[string]*models.Worker),
		subs:    make(map[string][]chan *models.TestEvent),
	}
}

// EnqueueSuite breaks a suite into individual tasks and adds them to the queue.
func (s *Scheduler) EnqueueSuite(ctx context.Context, suite *models.TestSuite) error {
	if err := s.store.CreateTestSuite(ctx, suite); err != nil {
		return fmt.Errorf("persist suite: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Enqueue tests respecting depends_on order (simple topological sort)
	ordered := topoSort(suite.Tests)
	for _, t := range ordered {
		testID := t.ID
		if testID == "" {
			testID = uuid.New().String()
		}
		task := &models.Task{
			ID:       uuid.New().String(),
			SuiteID:  suite.ID,
			TestSpec: t,
			Attempt:  1,
			Env:      mergeEnv(suite.Labels, t.Env),
		}
		s.queue = append(s.queue, task)
	}

	s.publishEvent(suite.ID, &models.TestEvent{
		EventID:   uuid.New().String(),
		SuiteID:   suite.ID,
		EventType: models.EventTypeSuiteStarted,
		Timestamp: time.Now().UTC(),
	})

	_ = s.store.UpdateSuiteStatus(ctx, suite.ID, models.SuiteRunning)
	log.Printf("[scheduler] enqueued %d tasks for suite %s", len(suite.Tests), suite.ID)
	return nil
}

// PollTask returns the next available task for a worker with matching capabilities.
func (s *Scheduler) PollTask(workerID string, capabilities []string) *models.Task {
	s.mu.Lock()
	defer s.mu.Unlock()

	capSet := make(map[string]bool)
	for _, c := range capabilities {
		capSet[c] = true
	}

	for i, task := range s.queue {
		if capSet[string(task.TestSpec.Type)] || capSet["*"] {
			s.queue = append(s.queue[:i], s.queue[i+1:]...)
			return task
		}
	}
	return nil
}

// CompleteTask records the result of a completed task.
func (s *Scheduler) CompleteTask(ctx context.Context, task *models.Task, result *TaskResult) error {
	now := time.Now().UTC()
	run := &models.TestRun{
		ID:            uuid.New().String(),
		SuiteID:       task.SuiteID,
		TestID:        task.TestSpec.ID,
		TestName:      task.TestSpec.Name,
		Attempt:       task.Attempt,
		Status:        result.Status,
		WorkerID:      result.WorkerID,
		DurationMS:    result.DurationMS,
		FailureReason: result.FailureReason,
		TraceID:       result.TraceID,
		Artifacts:     result.Artifacts,
		StartedAt:     result.StartedAt,
		CompletedAt:   &now,
	}

	if err := s.store.UpdateTestRun(ctx, run); err != nil {
		log.Printf("[scheduler] warn: update run: %v", err)
	}

	passed, failed := 0, 0
	if result.Status == models.TestPassed {
		passed = 1
	} else {
		failed = 1
		// Re-enqueue for retry if under max retries
		suite, _ := s.store.GetTestSuite(ctx, task.SuiteID)
		if suite != nil && task.Attempt < suite.RetryPolicy.MaxRetries {
			s.mu.Lock()
			retask := *task
			retask.Attempt++
			s.queue = append([]*models.Task{&retask}, s.queue...)
			s.mu.Unlock()
			log.Printf("[scheduler] retrying %s (attempt %d)", task.TestSpec.Name, retask.Attempt)
		}
	}

	_ = s.store.IncrementSuiteCounters(ctx, task.SuiteID, passed, failed)

	evt := &models.TestEvent{
		EventID:       uuid.New().String(),
		SuiteID:       task.SuiteID,
		TestID:        task.TestSpec.ID,
		TestName:      task.TestSpec.Name,
		EventType:     string(result.Status),
		Status:        result.Status,
		DurationMS:    result.DurationMS,
		FailureReason: result.FailureReason,
		TraceID:       result.TraceID,
		WorkerID:      result.WorkerID,
		Timestamp:     now,
	}
	_ = s.store.RecordTestEvent(ctx, evt)
	s.publishEvent(task.SuiteID, evt)

	// Check if suite is complete
	go s.checkSuiteComplete(context.Background(), task.SuiteID)
	return nil
}

func (s *Scheduler) checkSuiteComplete(ctx context.Context, suiteID string) {
	suite, err := s.store.GetTestSuite(ctx, suiteID)
	if err != nil || suite == nil {
		return
	}
	if suite.Status != models.SuiteRunning {
		return
	}

	s.mu.RLock()
	queued := 0
	for _, t := range s.queue {
		if t.SuiteID == suiteID {
			queued++
		}
	}
	s.mu.RUnlock()

	if queued == 0 && suite.CompletedTests >= suite.TotalTests {
		status := models.SuiteCompleted
		if suite.FailedTests > 0 {
			status = models.SuiteFailed
		}
		_ = s.store.UpdateSuiteStatus(ctx, suiteID, status)
		s.publishEvent(suiteID, &models.TestEvent{
			EventID:   uuid.New().String(),
			SuiteID:   suiteID,
			EventType: models.EventTypeSuiteCompleted,
			Timestamp: time.Now().UTC(),
		})
	}
}

// CancelSuite removes all queued tasks for the suite.
func (s *Scheduler) CancelSuite(ctx context.Context, suiteID string) error {
	s.mu.Lock()
	remaining := s.queue[:0]
	for _, t := range s.queue {
		if t.SuiteID != suiteID {
			remaining = append(remaining, t)
		}
	}
	s.queue = remaining
	s.mu.Unlock()

	return s.store.UpdateSuiteStatus(ctx, suiteID, models.SuiteCancelled)
}

// QueueDepth returns the number of pending tasks.
func (s *Scheduler) QueueDepth() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.queue)
}

// ── Worker management ────────────────────────────────────────────────────────

func (s *Scheduler) RegisterWorker(w *models.Worker) {
	s.mu.Lock()
	s.workers[w.ID] = w
	s.mu.Unlock()
	log.Printf("[scheduler] worker registered: %s (%s)", w.Hostname, w.ID)
}

func (s *Scheduler) HeartbeatWorker(workerID string, status models.WorkerStatus, running int) bool {
	s.mu.Lock()
	w, ok := s.workers[workerID]
	if ok {
		w.Status = status
		w.RunningTests = running
		w.LastHeartbeat = time.Now().UTC()
	}
	s.mu.Unlock()
	return ok
}

func (s *Scheduler) DeregisterWorker(workerID string) {
	s.mu.Lock()
	delete(s.workers, workerID)
	s.mu.Unlock()
}

func (s *Scheduler) ListWorkers() []*models.Worker {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*models.Worker, 0, len(s.workers))
	for _, w := range s.workers {
		out = append(out, w)
	}
	return out
}

// ── Event pub/sub (for WebSocket streaming) ──────────────────────────────────

func (s *Scheduler) Subscribe(suiteID string) chan *models.TestEvent {
	ch := make(chan *models.TestEvent, 64)
	s.subsMu.Lock()
	s.subs[suiteID] = append(s.subs[suiteID], ch)
	s.subsMu.Unlock()
	return ch
}

func (s *Scheduler) Unsubscribe(suiteID string, ch chan *models.TestEvent) {
	s.subsMu.Lock()
	defer s.subsMu.Unlock()
	subs := s.subs[suiteID]
	for i, sub := range subs {
		if sub == ch {
			s.subs[suiteID] = append(subs[:i], subs[i+1:]...)
			break
		}
	}
}

func (s *Scheduler) publishEvent(suiteID string, evt *models.TestEvent) {
	s.subsMu.RLock()
	defer s.subsMu.RUnlock()
	for _, ch := range s.subs[suiteID] {
		select {
		case ch <- evt:
		default:
		}
	}
	// Also broadcast to "*" subscribers (all-suites feed)
	for _, ch := range s.subs["*"] {
		select {
		case ch <- evt:
		default:
		}
	}
}

// ── Helpers ──────────────────────────────────────────────────────────────────

// TaskResult holds the outcome of a test execution.
type TaskResult struct {
	Status        models.TestStatus
	WorkerID      string
	DurationMS    int64
	FailureReason string
	TraceID       string
	Artifacts     models.Artifacts
	StartedAt     *time.Time
}

func mergeEnv(labels map[string]string, env map[string]string) map[string]string {
	merged := make(map[string]string)
	for k, v := range labels {
		merged[k] = v
	}
	for k, v := range env {
		merged[k] = v
	}
	return merged
}

// topoSort orders tests so dependencies come first (Kahn's algorithm).
func topoSort(tests []models.TestSpec) []models.TestSpec {
	if len(tests) == 0 {
		return tests
	}
	nameIndex := make(map[string]int)
	for i, t := range tests {
		nameIndex[t.Name] = i
	}
	inDegree := make([]int, len(tests))
	for _, t := range tests {
		for _, dep := range t.DependsOn {
			if _, ok := nameIndex[dep]; ok {
				inDegree[nameIndex[t.Name]]++
			}
		}
	}
	queue := []int{}
	for i, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, i)
		}
	}
	var result []models.TestSpec
	for len(queue) > 0 {
		idx := queue[0]
		queue = queue[1:]
		result = append(result, tests[idx])
		for _, t := range tests {
			for _, dep := range t.DependsOn {
				if dep == tests[idx].Name {
					inDegree[nameIndex[t.Name]]--
					if inDegree[nameIndex[t.Name]] == 0 {
						queue = append(queue, nameIndex[t.Name])
					}
				}
			}
		}
	}
	// Append any remaining (cycles or isolated)
	if len(result) < len(tests) {
		for _, t := range tests {
			found := false
			for _, r := range result {
				if r.ID == t.ID {
					found = true
					break
				}
			}
			if !found {
				result = append(result, t)
			}
		}
	}
	return result
}
