package main

import (
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/testorade/testorade/pkg/kafka"
	"github.com/testorade/testorade/pkg/models"
	"github.com/testorade/testorade/pkg/orchestrator"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// Prometheus metrics
var (
	queueDepthGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "testorade_queue_depth",
		Help: "Number of pending test tasks in the queue",
	})
	suitesSubmittedCounter = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "testorade_suites_submitted_total",
		Help: "Total test suites submitted",
	})
	testsCompletedCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "testorade_tests_completed_total",
		Help: "Total test executions completed",
	}, []string{"status"})
	activeWorkersGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "testorade_active_workers",
		Help: "Number of active worker agents",
	})
)

func init() {
	prometheus.MustRegister(queueDepthGauge, suitesSubmittedCounter, testsCompletedCounter, activeWorkersGauge)
}

// Handler holds all HTTP/WebSocket route handlers.
type Handler struct {
	scheduler *orchestrator.Scheduler
	store     *orchestrator.Store
	raftNode  *orchestrator.RaftNode
	producer  *kafka.Producer
}

func NewHandler(sched *orchestrator.Scheduler, store *orchestrator.Store, raft *orchestrator.RaftNode, producer *kafka.Producer) *Handler {
	return &Handler{scheduler: sched, store: store, raftNode: raft, producer: producer}
}

func (h *Handler) Routes() *mux.Router {
	r := mux.NewRouter()

	// Health
	r.HandleFunc("/healthz", h.handleHealth).Methods("GET")
	r.HandleFunc("/readyz", h.handleReady).Methods("GET")

	// Metrics
	r.Handle("/metrics", promhttp.Handler())

	// API v1
	api := r.PathPrefix("/api/v1").Subrouter()

	// Test suites
	api.HandleFunc("/test-suites", h.handleSubmitSuite).Methods("POST")
	api.HandleFunc("/test-suites", h.handleListSuites).Methods("GET")
	api.HandleFunc("/test-suites/{id}", h.handleGetSuite).Methods("GET")
	api.HandleFunc("/test-suites/{id}/cancel", h.handleCancelSuite).Methods("POST")
	api.HandleFunc("/test-suites/{id}/runs", h.handleGetRuns).Methods("GET")
	api.HandleFunc("/test-suites/{id}/events", h.handleGetEvents).Methods("GET")

	// Workers
	api.HandleFunc("/workers", h.handleListWorkers).Methods("GET")
	api.HandleFunc("/workers/register", h.handleRegisterWorker).Methods("POST")
	api.HandleFunc("/workers/{id}/heartbeat", h.handleWorkerHeartbeat).Methods("POST")
	api.HandleFunc("/workers/{id}", h.handleDeregisterWorker).Methods("DELETE")

	// Task polling (used by worker agents)
	api.HandleFunc("/tasks/poll", h.handlePollTask).Methods("POST")
	api.HandleFunc("/tasks/{id}/complete", h.handleCompleteTask).Methods("POST")

	// WebSocket live feed
	r.HandleFunc("/ws/suites/{id}/events", h.handleWebSocketEvents)
	r.HandleFunc("/ws/events", h.handleWebSocketAllEvents)

	// CORS + logging middleware
	r.Use(corsMiddleware)
	r.Use(loggingMiddleware)

	return r
}

// ── Health ───────────────────────────────────────────────────────────────────

func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) handleReady(w http.ResponseWriter, r *http.Request) {
	resp := map[string]any{
		"status":     "ok",
		"is_leader":  h.raftNode.IsLeader(),
		"leader":     h.raftNode.LeaderAddr(),
		"queue_depth": h.scheduler.QueueDepth(),
	}
	writeJSON(w, http.StatusOK, resp)
}

// ── Test Suites ──────────────────────────────────────────────────────────────

func (h *Handler) handleSubmitSuite(w http.ResponseWriter, r *http.Request) {
	var suite models.TestSuite
	if err := json.NewDecoder(r.Body).Decode(&suite); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}

	if suite.Name == "" {
		writeError(w, http.StatusBadRequest, "suite name is required")
		return
	}
	if len(suite.Tests) == 0 {
		writeError(w, http.StatusBadRequest, "at least one test is required")
		return
	}

	// Ensure each test has defaults
	for i := range suite.Tests {
		if suite.Tests[i].ID == "" {
			suite.Tests[i].ID = uuid.New().String()
		}
		if suite.Tests[i].Type == "" {
			suite.Tests[i].Type = models.TestTypePlaywright
		}
		if suite.Tests[i].TimeoutSec == 0 {
			suite.Tests[i].TimeoutSec = 60
		}
	}
	if suite.ID == "" {
		suite.ID = uuid.New().String()
	}
	if suite.Parallelism == 0 {
		suite.Parallelism = 4
	}
	if suite.RetryPolicy.MaxRetries == 0 {
		suite.RetryPolicy = models.DefaultRetryPolicy()
	}
	suite.Status = models.SuiteQueued
	suite.TotalTests = len(suite.Tests)
	suite.CreatedAt = time.Now().UTC()

	ctx := r.Context()

	// Apply via Raft for consensus (falls back gracefully on single-node)
	_ = h.raftNode.Apply(orchestrator.CmdEnqueueSuite, suite)

	if err := h.scheduler.EnqueueSuite(ctx, &suite); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to enqueue suite: "+err.Error())
		return
	}

	suitesSubmittedCounter.Inc()
	queueDepthGauge.Set(float64(h.scheduler.QueueDepth()))

	// Publish to Kafka
	if h.producer != nil {
		evt := models.TestEvent{
			EventID:   uuid.New().String(),
			SuiteID:   suite.ID,
			EventType: models.EventTypeSuiteStarted,
			Timestamp: time.Now().UTC(),
		}
		_ = h.producer.Publish(ctx, kafka.TopicTestEvents, suite.ID, evt)
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"suite_id": suite.ID,
		"message":  "test suite queued",
		"total_tests": suite.TotalTests,
	})
}

func (h *Handler) handleListSuites(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	if limit == 0 {
		limit = 20
	}
	// Try DB first; fall back to in-memory scheduler state
	suites, err := h.store.ListTestSuites(r.Context(), limit, offset)
	if err != nil || len(suites) == 0 {
		suites = h.scheduler.ListSuites()
		if offset < len(suites) {
			suites = suites[offset:]
		}
		if limit < len(suites) {
			suites = suites[:limit]
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"suites":      suites,
		"queue_depth": h.scheduler.QueueDepth(),
	})
}

func (h *Handler) handleGetSuite(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	// Try DB first; fall back to in-memory
	suite, err := h.store.GetTestSuite(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if suite == nil {
		suite = h.scheduler.GetSuite(id)
	}
	if suite == nil {
		writeError(w, http.StatusNotFound, "suite not found")
		return
	}
	writeJSON(w, http.StatusOK, suite)
}

func (h *Handler) handleCancelSuite(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	if err := h.scheduler.CancelSuite(r.Context(), id); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"message": "suite cancelled"})
}

func (h *Handler) handleGetRuns(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	runs, err := h.store.GetTestRuns(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
}

func (h *Handler) handleGetEvents(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit == 0 {
		limit = 100
	}
	events, err := h.store.GetTestEvents(r.Context(), id, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

// ── Workers ──────────────────────────────────────────────────────────────────

func (h *Handler) handleListWorkers(w http.ResponseWriter, r *http.Request) {
	workers := h.scheduler.ListWorkers()
	writeJSON(w, http.StatusOK, map[string]any{"workers": workers})
}

func (h *Handler) handleRegisterWorker(w http.ResponseWriter, r *http.Request) {
	var worker models.Worker
	if err := json.NewDecoder(r.Body).Decode(&worker); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if worker.ID == "" {
		worker.ID = uuid.New().String()
	}
	if worker.MaxParallel == 0 {
		worker.MaxParallel = 4
	}
	if len(worker.Capabilities) == 0 {
		worker.Capabilities = []string{"playwright"}
	}
	worker.Status = models.WorkerIdle
	worker.RegisteredAt = time.Now().UTC()
	worker.LastHeartbeat = time.Now().UTC()

	h.scheduler.RegisterWorker(&worker)
	_ = h.store.UpsertWorker(r.Context(), &worker)
	activeWorkersGauge.Set(float64(len(h.scheduler.ListWorkers())))

	writeJSON(w, http.StatusCreated, map[string]any{
		"worker_id": worker.ID,
		"accepted":  true,
	})
}

func (h *Handler) handleWorkerHeartbeat(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	var req struct {
		Status       models.WorkerStatus `json:"status"`
		RunningTests int                 `json:"running_tests"`
	}
	json.NewDecoder(r.Body).Decode(&req)
	if req.Status == "" {
		req.Status = models.WorkerIdle
	}
	ok := h.scheduler.HeartbeatWorker(id, req.Status, req.RunningTests)
	if ok {
		_ = h.store.UpdateWorkerStatus(r.Context(), id, req.Status, req.RunningTests)
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": ok})
}

func (h *Handler) handleDeregisterWorker(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	h.scheduler.DeregisterWorker(id)
	_ = h.store.UpdateWorkerStatus(r.Context(), id, models.WorkerOffline, 0)
	activeWorkersGauge.Set(float64(len(h.scheduler.ListWorkers())))
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// ── Task polling ─────────────────────────────────────────────────────────────

func (h *Handler) handlePollTask(w http.ResponseWriter, r *http.Request) {
	var req struct {
		WorkerID     string   `json:"worker_id"`
		Capabilities []string `json:"capabilities"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	task := h.scheduler.PollTask(req.WorkerID, req.Capabilities)
	if task == nil {
		writeJSON(w, http.StatusOK, map[string]bool{"has_task": false})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"has_task": true,
		"task_id":  task.ID,
		"suite_id": task.SuiteID,
		"test":     task.TestSpec,
		"env":      task.Env,
	})
}

func (h *Handler) handleCompleteTask(w http.ResponseWriter, r *http.Request) {
	taskID := mux.Vars(r)["id"]
	var req struct {
		WorkerID      string            `json:"worker_id"`
		Status        models.TestStatus `json:"status"`
		DurationMS    int64             `json:"duration_ms"`
		FailureReason string            `json:"failure_reason"`
		TraceID       string            `json:"trace_id"`
		SuiteID       string            `json:"suite_id"`
		TestID        string            `json:"test_id"`
		TestName      string            `json:"test_name"`
		TestType      models.TestType   `json:"test_type"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	task := &models.Task{
		ID:      taskID,
		SuiteID: req.SuiteID,
		TestSpec: models.TestSpec{
			ID:   req.TestID,
			Name: req.TestName,
			Type: req.TestType,
		},
	}
	now := time.Now().UTC()
	started := now.Add(-time.Duration(req.DurationMS) * time.Millisecond)
	result := &orchestrator.TaskResult{
		Status:        req.Status,
		WorkerID:      req.WorkerID,
		DurationMS:    req.DurationMS,
		FailureReason: req.FailureReason,
		TraceID:       req.TraceID,
		StartedAt:     &started,
	}

	ctx := r.Context()
	if err := h.scheduler.CompleteTask(ctx, task, result); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	testsCompletedCounter.With(prometheus.Labels{"status": string(req.Status)}).Inc()
	queueDepthGauge.Set(float64(h.scheduler.QueueDepth()))

	if h.producer != nil {
		evt := models.TestEvent{
			EventID:       uuid.New().String(),
			SuiteID:       req.SuiteID,
			TestID:        req.TestID,
			TestName:      req.TestName,
			EventType:     string(req.Status),
			Status:        req.Status,
			DurationMS:    req.DurationMS,
			FailureReason: req.FailureReason,
			TraceID:       req.TraceID,
			WorkerID:      req.WorkerID,
			Timestamp:     now,
		}
		_ = h.producer.Publish(ctx, kafka.TopicTestResults, req.SuiteID, evt)
	}

	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// ── WebSocket ─────────────────────────────────────────────────────────────────

func (h *Handler) handleWebSocketEvents(w http.ResponseWriter, r *http.Request) {
	suiteID := mux.Vars(r)["id"]
	h.streamEvents(w, r, suiteID)
}

func (h *Handler) handleWebSocketAllEvents(w http.ResponseWriter, r *http.Request) {
	h.streamEvents(w, r, "*")
}

func (h *Handler) streamEvents(w http.ResponseWriter, r *http.Request, suiteID string) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[ws] upgrade error: %v", err)
		return
	}
	defer conn.Close()

	ch := h.scheduler.Subscribe(suiteID)
	defer h.scheduler.Unsubscribe(suiteID, ch)

	// Send initial state
	if suiteID != "*" {
		suite, _ := h.store.GetTestSuite(r.Context(), suiteID)
		if suite != nil {
			conn.WriteJSON(map[string]any{"type": "state", "suite": suite})
		}
	}

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case evt, ok := <-ch:
			if !ok {
				return
			}
			if err := conn.WriteJSON(map[string]any{"type": "event", "event": evt}); err != nil {
				return
			}
		case <-ticker.C:
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		case <-r.Context().Done():
			return
		}
	}
}

// ── Helpers ───────────────────────────────────────────────────────────────────

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET,POST,PUT,DELETE,OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type,Authorization")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s %s", r.Method, r.RequestURI, time.Since(start))
	})
}
