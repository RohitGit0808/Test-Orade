package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/testorade/testorade/pkg/models"
	"github.com/testorade/testorade/pkg/tracing"
	"github.com/testorade/testorade/pkg/worker"
)

type workerConfig struct {
	OrchestratorURL string
	WorkerID        string
	Hostname        string
	MaxParallel     int
	Capabilities    []string
	WorkerImage     string
	OTLPEndpoint    string
	PollInterval    time.Duration
	HeartbeatInterval time.Duration
}

func loadWorkerConfig() workerConfig {
	hostname, _ := os.Hostname()
	return workerConfig{
		OrchestratorURL: getEnv("ORCHESTRATOR_URL", "http://localhost:8080"),
		WorkerID:        getEnv("WORKER_ID", uuid.New().String()),
		Hostname:        getEnv("HOSTNAME", hostname),
		MaxParallel:     4,
		Capabilities:    []string{"playwright", "k6", "api"},
		WorkerImage:     getEnv("WORKER_IMAGE", "testorade/test-worker:latest"),
		OTLPEndpoint:    getEnv("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		PollInterval:    2 * time.Second,
		HeartbeatInterval: 10 * time.Second,
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

type WorkerAgent struct {
	cfg      workerConfig
	executor *worker.Executor
	client   *http.Client
	running  sync.WaitGroup
	sem      chan struct{}
	mu       sync.Mutex
	active   int
}

func NewWorkerAgent(cfg workerConfig) *WorkerAgent {
	return &WorkerAgent{
		cfg:      cfg,
		executor: worker.NewExecutor(cfg.WorkerImage),
		client:   &http.Client{Timeout: 15 * time.Second},
		sem:      make(chan struct{}, cfg.MaxParallel),
	}
}

func (a *WorkerAgent) register(ctx context.Context) error {
	body := models.Worker{
		ID:           a.cfg.WorkerID,
		Hostname:     a.cfg.Hostname,
		Status:       models.WorkerIdle,
		Capabilities: a.cfg.Capabilities,
		MaxParallel:  a.cfg.MaxParallel,
	}
	return a.post(ctx, "/api/v1/workers/register", body, nil)
}

func (a *WorkerAgent) deregister(ctx context.Context) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodDelete,
		a.cfg.OrchestratorURL+"/api/v1/workers/"+a.cfg.WorkerID, nil)
	a.client.Do(req)
}

func (a *WorkerAgent) heartbeat(ctx context.Context) {
	a.mu.Lock()
	status := models.WorkerIdle
	if a.active > 0 {
		status = models.WorkerBusy
	}
	running := a.active
	a.mu.Unlock()

	body := map[string]any{
		"status":        status,
		"running_tests": running,
	}
	url := fmt.Sprintf("%s/api/v1/workers/%s/heartbeat", a.cfg.OrchestratorURL, a.cfg.WorkerID)
	a.post(ctx, "", body, &url)
}

func (a *WorkerAgent) pollTask(ctx context.Context) (*pollTaskResponse, error) {
	body := map[string]any{
		"worker_id":    a.cfg.WorkerID,
		"capabilities": a.cfg.Capabilities,
	}
	data, _ := json.Marshal(body)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost,
		a.cfg.OrchestratorURL+"/api/v1/tasks/poll", bytes.NewBuffer(data))
	req.Header.Set("Content-Type", "application/json")
	httpResp, err := a.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer httpResp.Body.Close()
	var resp pollTaskResponse
	if err := json.NewDecoder(httpResp.Body).Decode(&resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

type pollTaskResponse struct {
	HasTask bool              `json:"has_task"`
	TaskID  string            `json:"task_id"`
	SuiteID string            `json:"suite_id"`
	Test    models.TestSpec   `json:"test"`
	Env     map[string]string `json:"env"`
}

func (a *WorkerAgent) completeTask(ctx context.Context, taskID, suiteID string, spec models.TestSpec, result *worker.ExecuteResult) error {
	body := map[string]any{
		"worker_id":      a.cfg.WorkerID,
		"status":         string(result.Status),
		"duration_ms":    result.DurationMS,
		"failure_reason": result.FailureReason,
		"trace_id":       result.TraceID,
		"suite_id":       suiteID,
		"test_id":        spec.ID,
		"test_name":      spec.Name,
		"test_type":      string(spec.Type),
	}
	url := fmt.Sprintf("%s/api/v1/tasks/%s/complete", a.cfg.OrchestratorURL, taskID)
	return a.post(ctx, "", body, &url)
}

func (a *WorkerAgent) runTask(ctx context.Context, resp *pollTaskResponse) {
	a.sem <- struct{}{}
	a.running.Add(1)
	a.mu.Lock()
	a.active++
	a.mu.Unlock()

	go func() {
		defer func() {
			<-a.sem
			a.running.Done()
			a.mu.Lock()
			a.active--
			a.mu.Unlock()
		}()

		task := &models.Task{
			ID:       resp.TaskID,
			SuiteID:  resp.SuiteID,
			TestSpec: resp.Test,
			Env:      resp.Env,
		}

		log.Printf("[worker] executing task %s: %s (%s)", resp.TaskID, resp.Test.Name, resp.Test.Type)
		result, err := a.executor.Execute(ctx, task)
		if err != nil {
			result = &worker.ExecuteResult{
				Status:        models.TestFailed,
				FailureReason: fmt.Sprintf("executor error: %v", err),
			}
		}

		log.Printf("[worker] task %s complete: %s in %dms", resp.TaskID, result.Status, result.DurationMS)
		if err := a.completeTask(ctx, resp.TaskID, resp.SuiteID, resp.Test, result); err != nil {
			log.Printf("[worker] failed to report task %s: %v", resp.TaskID, err)
		}
	}()
}

func (a *WorkerAgent) post(ctx context.Context, path string, body any, fullURL *string) error {
	url := a.cfg.OrchestratorURL + path
	if fullURL != nil {
		url = *fullURL
	}
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBuffer(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

func (a *WorkerAgent) Run(ctx context.Context) error {
	// Register with orchestrator (retry loop)
	for i := 0; i < 30; i++ {
		if err := a.register(ctx); err == nil {
			break
		}
		log.Printf("[worker] waiting for orchestrator... (attempt %d/30)", i+1)
		time.Sleep(2 * time.Second)
	}
	log.Printf("[worker] registered (id=%s)", a.cfg.WorkerID)

	// Heartbeat loop
	go func() {
		t := time.NewTicker(a.cfg.HeartbeatInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				a.heartbeat(ctx)
			}
		}
	}()

	// Poll loop
	pollTicker := time.NewTicker(a.cfg.PollInterval)
	defer pollTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			a.running.Wait()
			a.deregister(context.Background())
			return nil
		case <-pollTicker.C:
			a.mu.Lock()
			busy := a.active >= a.cfg.MaxParallel
			a.mu.Unlock()
			if busy {
				continue
			}
			resp, err := a.pollTask(ctx)
			if err != nil {
				log.Printf("[worker] poll error: %v", err)
				continue
			}
			if resp != nil && resp.HasTask {
				a.runTask(ctx, resp)
			}
		}
	}
}

func main() {
	cfg := loadWorkerConfig()
	log.Printf("Starting TestOracle Worker (id=%s, parallel=%d)", cfg.WorkerID, cfg.MaxParallel)

	ctx := context.Background()
	if cfg.OTLPEndpoint != "" {
		shutdown, err := tracing.Init(ctx, "testorade-worker", cfg.OTLPEndpoint)
		if err != nil {
			log.Printf("WARN: tracing init failed: %v", err)
		} else {
			defer shutdown(ctx)
		}
	}

	agent := NewWorkerAgent(cfg)
	ctx, cancel := context.WithCancel(ctx)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-quit
		log.Println("Worker shutting down...")
		cancel()
	}()

	if err := agent.Run(ctx); err != nil {
		log.Fatalf("Worker error: %v", err)
	}
}
