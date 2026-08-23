package orchestrator

import (
	"context"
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
	suites  map[string]*models.TestSuite // in-memory suite registry
	// subscribers for live event streaming (WebSocket)
	subs    map[string][]chan *models.TestEvent
	subsMu  sync.RWMutex
}

func NewScheduler(store *Store) *Scheduler {
	return &Scheduler{
		store:   store,
		workers: make(map[string]*models.Worker),
		suites:  make(map[string]*models.TestSuite),
		subs:    make(map[string][]chan *models.TestEvent),
	}
}

// EnqueueSuite breaks a suite into individual tasks and adds them to the queue.
func (s *Scheduler) EnqueueSuite(ctx context.Context, suite *models.TestSuite) error {
	if err := s.store.CreateTestSuite(ctx, suite); err != nil {
		log.Printf("[scheduler] warn: persist suite: %v (continuing in-memory)", err)
	}

	s.mu.Lock()
	// Store in-memory copy
	suiteCopy := *suite
	s.suites[suite.ID] = &suiteCopy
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
		// Re-enqueue for retry if under max retries (check in-memory first, then DB)
		s.mu.RLock()
		memSuite := s.suites[task.SuiteID]
		s.mu.RUnlock()
		var maxRetries int
		if memSuite != nil {
			maxRetries = memSuite.RetryPolicy.MaxRetries
		} else {
			suite, _ := s.store.GetTestSuite(ctx, task.SuiteID)
			if suite != nil { maxRetries = suite.RetryPolicy.MaxRetries }
		}
		if task.Attempt < maxRetries {
			s.mu.Lock()
			retask := *task
			retask.Attempt++
			s.queue = append([]*models.Task{&retask}, s.queue...)
			s.mu.Unlock()
			log.Printf("[scheduler] retrying %s (attempt %d)", task.TestSpec.Name, retask.Attempt)
		}
	}

	// Update in-memory suite counters
	s.mu.Lock()
	if mem := s.suites[task.SuiteID]; mem != nil {
		mem.CompletedTests++
		if passed == 1 { mem.PassedTests++ } else { mem.FailedTests++ }
	}
	s.mu.Unlock()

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
	s.mu.Lock()
	mem := s.suites[suiteID]
	if mem == nil || mem.Status != models.SuiteRunning {
		s.mu.Unlock()
		return
	}
	queued := 0
	for _, t := range s.queue {
		if t.SuiteID == suiteID { queued++ }
	}
	if queued == 0 && mem.CompletedTests >= mem.TotalTests {
		status := models.SuiteCompleted
		if mem.FailedTests > 0 { status = models.SuiteFailed }
		mem.Status = status
		now := time.Now().UTC()
		mem.CompletedAt = &now
	}
	s.mu.Unlock()

	s.mu.RLock()
	mem = s.suites[suiteID]
	s.mu.RUnlock()
	if mem != nil && (mem.Status == models.SuiteCompleted || mem.Status == models.SuiteFailed) {
		_ = s.store.UpdateSuiteStatus(ctx, suiteID, mem.Status)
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
	if mem := s.suites[suiteID]; mem != nil {
		mem.Status = models.SuiteCancelled
	}
	s.mu.Unlock()

	return s.store.UpdateSuiteStatus(ctx, suiteID, models.SuiteCancelled)
}

// QueueDepth returns the number of pending tasks.
func (s *Scheduler) QueueDepth() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.queue)
}

// GetSuite returns the in-memory suite by ID (fast path; DB is fallback in handler).
func (s *Scheduler) GetSuite(id string) *models.TestSuite {
	s.mu.RLock()
	defer s.mu.RUnlock()
	suite := s.suites[id]
	if suite == nil { return nil }
	copy := *suite
	return &copy
}

// ListSuites returns all in-memory suites, most recent first.
func (s *Scheduler) ListSuites() []*models.TestSuite {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*models.TestSuite, 0, len(s.suites))
	for _, suite := range s.suites {
		copy := *suite
		out = append(out, &copy)
	}
	// Sort by created_at descending
	for i := 0; i < len(out)-1; i++ {
		for j := i + 1; j < len(out); j++ {
			if out[j].CreatedAt.After(out[i].CreatedAt) {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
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
