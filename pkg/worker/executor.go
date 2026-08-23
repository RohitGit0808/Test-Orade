package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"time"

	"github.com/testorade/testorade/pkg/models"
)

// Executor runs a test task using the appropriate runner.
type Executor struct {
	workerImage string
	httpClient  *http.Client
}

func NewExecutor(workerImage string) *Executor {
	return &Executor{
		workerImage: workerImage,
		httpClient:  &http.Client{Timeout: 30 * time.Second},
	}
}

// ExecuteResult holds the result of a test execution.
type ExecuteResult struct {
	Status        models.TestStatus
	DurationMS    int64
	FailureReason string
	TraceID       string
}

// Execute runs the test spec and returns the result.
func (e *Executor) Execute(ctx context.Context, task *models.Task) (*ExecuteResult, error) {
	start := time.Now()

	switch task.TestSpec.Type {
	case models.TestTypePlaywright:
		return e.runPlaywrightContainer(ctx, task, start)
	case models.TestTypeK6:
		return e.runK6(ctx, task, start)
	case models.TestTypeAPI:
		return e.runAPITest(ctx, task, start)
	default:
		return e.runPlaywrightContainer(ctx, task, start)
	}
}

// runPlaywrightContainer runs a Playwright test in the test-worker Docker container.
func (e *Executor) runPlaywrightContainer(ctx context.Context, task *models.Task, start time.Time) (*ExecuteResult, error) {
	image := e.workerImage
	if image == "" {
		image = "testorade/test-worker:latest"
	}

	// Build docker run command
	args := []string{
		"run", "--rm",
		"--name", fmt.Sprintf("testorade-task-%s", task.ID),
		"-e", fmt.Sprintf("TASK_ID=%s", task.ID),
		"-e", fmt.Sprintf("SUITE_ID=%s", task.SuiteID),
		"-e", fmt.Sprintf("TEST_FILE=%s", task.TestSpec.File),
		"-e", fmt.Sprintf("TEST_NAME=%s", task.TestSpec.Name),
		"-e", fmt.Sprintf("TEST_TIMEOUT=%d", task.TestSpec.TimeoutSec),
	}

	for k, v := range task.Env {
		args = append(args, "-e", fmt.Sprintf("%s=%s", k, v))
	}
	for k, v := range task.TestSpec.Env {
		args = append(args, "-e", fmt.Sprintf("%s=%s", k, v))
	}
	args = append(args, image)

	timeoutCtx, cancel := context.WithTimeout(ctx, time.Duration(task.TestSpec.TimeoutSec+30)*time.Second)
	defer cancel()

	cmd := exec.CommandContext(timeoutCtx, "docker", args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	durationMS := time.Since(start).Milliseconds()

	result := &ExecuteResult{DurationMS: durationMS}
	if err != nil {
		result.Status = models.TestFailed
		result.FailureReason = fmt.Sprintf("exit error: %v | stderr: %s", err, stderr.String())
		return result, nil
	}

	// Parse result from stdout JSON
	var output struct {
		Status  string `json:"status"`
		TraceID string `json:"trace_id"`
		Error   string `json:"error,omitempty"`
	}
	if jsonErr := json.Unmarshal(stdout.Bytes(), &output); jsonErr == nil {
		if output.Status == "passed" {
			result.Status = models.TestPassed
		} else {
			result.Status = models.TestFailed
			result.FailureReason = output.Error
		}
		result.TraceID = output.TraceID
	} else {
		// If stdout isn't JSON, assume success if exit code 0
		result.Status = models.TestPassed
	}

	return result, nil
}

// runK6 executes a k6 performance test.
func (e *Executor) runK6(ctx context.Context, task *models.Task, start time.Time) (*ExecuteResult, error) {
	timeoutCtx, cancel := context.WithTimeout(ctx, time.Duration(task.TestSpec.TimeoutSec+30)*time.Second)
	defer cancel()

	args := []string{"run", "--out", "json=/tmp/k6-results.json", task.TestSpec.File}
	for k, v := range task.Env {
		args = append(args, "--env", fmt.Sprintf("%s=%s", k, v))
	}

	cmd := exec.CommandContext(timeoutCtx, "k6", args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	err := cmd.Run()
	result := &ExecuteResult{DurationMS: time.Since(start).Milliseconds()}
	if err != nil {
		result.Status = models.TestFailed
		result.FailureReason = stderr.String()
	} else {
		result.Status = models.TestPassed
	}
	return result, nil
}

// runAPITest executes a simple HTTP API test.
func (e *Executor) runAPITest(ctx context.Context, task *models.Task, start time.Time) (*ExecuteResult, error) {
	// For MVP, API tests run via the test-worker container too
	return e.runPlaywrightContainer(ctx, task, start)
}
