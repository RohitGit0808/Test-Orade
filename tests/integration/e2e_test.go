//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/testorade/testorade/pkg/models"
)

var orchestratorURL = func() string {
	if v := os.Getenv("ORCHESTRATOR_URL"); v != "" {
		return v
	}
	return "http://localhost:8080"
}()

// ── Helpers ───────────────────────────────────────────────────────────────────

func postJSON(t *testing.T, path string, body any) *http.Response {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	resp, err := http.Post(orchestratorURL+path, "application/json", bytes.NewBuffer(data))
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	return resp
}

func getJSON(t *testing.T, path string, out any) *http.Response {
	t.Helper()
	resp, err := http.Get(orchestratorURL + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	resp.Body.Close()
	return resp
}

// ── Tests ─────────────────────────────────────────────────────────────────────

func TestHealthCheck(t *testing.T) {
	resp, err := http.Get(orchestratorURL + "/healthz")
	if err != nil {
		t.Fatalf("healthz: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	t.Log("✅ Health check passed")
}

func TestReadiness(t *testing.T) {
	var out map[string]any
	resp := getJSON(t, "/readyz", &out)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	if out["status"] != "ok" {
		t.Fatalf("expected status=ok, got %v", out["status"])
	}
	t.Logf("✅ Readiness: leader=%v, queue_depth=%v", out["is_leader"], out["queue_depth"])
}

func TestSubmitAndPollSuite(t *testing.T) {
	suite := models.TestSuite{
		Name: fmt.Sprintf("integration-test-%d", time.Now().Unix()),
		Tests: []models.TestSpec{
			{
				Name:       "test-pass",
				Type:       models.TestTypePlaywright,
				File:       "tests/sample.spec.ts",
				TimeoutSec: 30,
			},
			{
				Name:       "test-dep",
				Type:       models.TestTypePlaywright,
				File:       "tests/dep.spec.ts",
				TimeoutSec: 30,
				DependsOn:  []string{"test-pass"},
			},
		},
		Parallelism: 2,
		RetryPolicy: models.RetryPolicy{MaxRetries: 1, BackoffMultiplier: 2, InitialDelaySec: 1},
	}

	// Submit
	resp := postJSON(t, "/api/v1/test-suites", suite)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201, got %d", resp.StatusCode)
	}

	var submitResult map[string]any
	json.NewDecoder(resp.Body).Decode(&submitResult)
	resp.Body.Close()

	suiteID, ok := submitResult["suite_id"].(string)
	if !ok || suiteID == "" {
		t.Fatalf("no suite_id in response: %v", submitResult)
	}
	t.Logf("✅ Suite submitted: %s", suiteID)

	// Verify it appears in list
	var listResult struct {
		Suites     []*models.TestSuite `json:"suites"`
		QueueDepth int                 `json:"queue_depth"`
	}
	getJSON(t, "/api/v1/test-suites", &listResult)
	found := false
	for _, s := range listResult.Suites {
		if s.ID == suiteID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("submitted suite not found in list")
	}
	t.Logf("✅ Suite appears in list (queue_depth=%d)", listResult.QueueDepth)

	// Get status
	var suiteStatus models.TestSuite
	getJSON(t, "/api/v1/test-suites/"+suiteID, &suiteStatus)
	if suiteStatus.ID != suiteID {
		t.Fatalf("expected suite ID %s, got %s", suiteID, suiteStatus.ID)
	}
	t.Logf("✅ Suite status: %s", suiteStatus.Status)
}

func TestWorkerRegistrationAndTaskPolling(t *testing.T) {
	worker := models.Worker{
		Hostname:     "integration-test-worker",
		IP:           "127.0.0.1",
		Capabilities: []string{"playwright", "k6"},
		MaxParallel:  2,
	}

	// Register
	resp := postJSON(t, "/api/v1/workers/register", worker)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201, got %d", resp.StatusCode)
	}

	var regResult map[string]any
	json.NewDecoder(resp.Body).Decode(&regResult)
	resp.Body.Close()

	workerID, ok := regResult["worker_id"].(string)
	if !ok || workerID == "" {
		t.Fatalf("no worker_id in response: %v", regResult)
	}
	t.Logf("✅ Worker registered: %s", workerID)

	// Heartbeat
	hbResp := postJSON(t, "/api/v1/workers/"+workerID+"/heartbeat", map[string]any{
		"status": "idle", "running_tests": 0,
	})
	if hbResp.StatusCode != http.StatusOK {
		t.Fatalf("heartbeat failed: %d", hbResp.StatusCode)
	}
	hbResp.Body.Close()
	t.Log("✅ Heartbeat sent")

	// Submit a suite so there's something to poll
	suite := models.TestSuite{
		Name: fmt.Sprintf("poll-test-%d", time.Now().Unix()),
		Tests: []models.TestSpec{
			{Name: "pollable", Type: models.TestTypePlaywright, File: "t.spec.ts", TimeoutSec: 10},
		},
	}
	postJSON(t, "/api/v1/test-suites", suite).Body.Close()

	// Poll for a task
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var taskResp map[string]any
	pollReq := map[string]any{
		"worker_id":    workerID,
		"capabilities": []string{"playwright"},
	}
	data, _ := json.Marshal(pollReq)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost,
		orchestratorURL+"/api/v1/tasks/poll", bytes.NewBuffer(data))
	req.Header.Set("Content-Type", "application/json")
	pollResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	json.NewDecoder(pollResp.Body).Decode(&taskResp)
	pollResp.Body.Close()
	t.Logf("✅ Poll response: has_task=%v", taskResp["has_task"])

	// Deregister
	delReq, _ := http.NewRequest(http.MethodDelete, orchestratorURL+"/api/v1/workers/"+workerID, nil)
	http.DefaultClient.Do(delReq)
	t.Log("✅ Worker deregistered")
}

func TestCancelSuite(t *testing.T) {
	// Submit a suite
	suite := models.TestSuite{
		Name: fmt.Sprintf("cancel-test-%d", time.Now().Unix()),
		Tests: []models.TestSpec{
			{Name: "t1", Type: models.TestTypePlaywright, File: "t.spec.ts", TimeoutSec: 60},
			{Name: "t2", Type: models.TestTypePlaywright, File: "t.spec.ts", TimeoutSec: 60},
		},
	}
	resp := postJSON(t, "/api/v1/test-suites", suite)
	var result map[string]any
	json.NewDecoder(resp.Body).Decode(&result)
	resp.Body.Close()

	suiteID := result["suite_id"].(string)
	t.Logf("Submitted suite: %s", suiteID)

	// Cancel it
	cancelResp := postJSON(t, "/api/v1/test-suites/"+suiteID+"/cancel", nil)
	if cancelResp.StatusCode != http.StatusOK {
		t.Fatalf("cancel failed: %d", cancelResp.StatusCode)
	}
	cancelResp.Body.Close()
	t.Log("✅ Suite cancelled")

	// Verify status
	var suiteStatus models.TestSuite
	getJSON(t, "/api/v1/test-suites/"+suiteID, &suiteStatus)
	if suiteStatus.Status != models.SuiteCancelled {
		t.Fatalf("expected cancelled status, got %s", suiteStatus.Status)
	}
	t.Logf("✅ Status is: %s", suiteStatus.Status)
}

func TestMetricsEndpoint(t *testing.T) {
	resp, err := http.Get(orchestratorURL + "/metrics")
	if err != nil {
		t.Fatalf("metrics: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	t.Log("✅ Metrics endpoint accessible")
}
