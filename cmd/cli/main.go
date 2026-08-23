package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/spf13/cobra"
	"github.com/testorade/testorade/pkg/models"
	"gopkg.in/yaml.v3"
)

var orchestratorURL string

func main() {
	root := &cobra.Command{
		Use:   "testctl",
		Short: "TestOracle CLI — manage and monitor test suites",
	}

	root.PersistentFlags().StringVar(&orchestratorURL, "orchestrator", getEnv("ORCHESTRATOR_URL", "http://localhost:8080"), "Orchestrator URL")

	root.AddCommand(submitCmd())
	root.AddCommand(statusCmd())
	root.AddCommand(cancelCmd())
	root.AddCommand(workersCmd())
	root.AddCommand(listCmd())

	if err := root.Execute(); err != nil {
		os.Exit(1)
	}
}

// ── submit ───────────────────────────────────────────────────────────────────

func submitCmd() *cobra.Command {
	var file string
	var name string

	cmd := &cobra.Command{
		Use:   "submit",
		Short: "Submit a test suite",
		Example: `  testctl submit --file suite.yaml
  testctl submit --name "smoke" --file suite.yaml`,
		RunE: func(cmd *cobra.Command, args []string) error {
			var suite models.TestSuite

			if file != "" {
				data, err := os.ReadFile(file)
				if err != nil {
					return fmt.Errorf("read file: %w", err)
				}
				if err := yaml.Unmarshal(data, &suite); err != nil {
					return fmt.Errorf("parse yaml: %w", err)
				}
			} else {
				suite = models.TestSuite{
					Name: name,
					Tests: []models.TestSpec{
						{
							Name:       "sample-test",
							Type:       models.TestTypePlaywright,
							File:       "tests/sample.spec.ts",
							TimeoutSec: 60,
						},
					},
				}
			}
			if name != "" {
				suite.Name = name
			}

			data, _ := json.Marshal(suite)
			resp, err := http.Post(orchestratorURL+"/api/v1/test-suites", "application/json", bytes.NewBuffer(data))
			if err != nil {
				return fmt.Errorf("submit: %w", err)
			}
			defer resp.Body.Close()

			var result map[string]any
			json.NewDecoder(resp.Body).Decode(&result)

			if resp.StatusCode != http.StatusCreated {
				return fmt.Errorf("server error: %v", result["error"])
			}

			fmt.Printf("✅ Suite submitted!\n")
			fmt.Printf("   Suite ID:    %v\n", result["suite_id"])
			fmt.Printf("   Total tests: %v\n", result["total_tests"])
			fmt.Printf("\nMonitor: testctl status %v\n", result["suite_id"])
			return nil
		},
	}

	cmd.Flags().StringVarP(&file, "file", "f", "", "Path to test suite YAML file")
	cmd.Flags().StringVarP(&name, "name", "n", "test-suite-"+time.Now().Format("20060102-150405"), "Suite name")
	return cmd
}

// ── status ───────────────────────────────────────────────────────────────────

func statusCmd() *cobra.Command {
	var watch bool
	cmd := &cobra.Command{
		Use:   "status <suite-id>",
		Short: "Get test suite status",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			for {
				resp, err := http.Get(orchestratorURL + "/api/v1/test-suites/" + args[0])
				if err != nil {
					return fmt.Errorf("get status: %w", err)
				}

				var suite models.TestSuite
				json.NewDecoder(resp.Body).Decode(&suite)
				resp.Body.Close()

				fmt.Printf("\r📊 Suite: %-30s | Status: %-10s | %d/%d tests | ✅%d ❌%d",
					suite.Name, suite.Status,
					suite.CompletedTests, suite.TotalTests,
					suite.PassedTests, suite.FailedTests)

				if !watch || suite.Status == models.SuiteCompleted ||
					suite.Status == models.SuiteFailed || suite.Status == models.SuiteCancelled {
					fmt.Println()
					return nil
				}
				time.Sleep(2 * time.Second)
			}
		},
	}
	cmd.Flags().BoolVarP(&watch, "watch", "w", false, "Watch status until completion")
	return cmd
}

// ── cancel ───────────────────────────────────────────────────────────────────

func cancelCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "cancel <suite-id>",
		Short: "Cancel a running test suite",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			resp, err := http.Post(orchestratorURL+"/api/v1/test-suites/"+args[0]+"/cancel",
				"application/json", nil)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			fmt.Printf("✅ Suite %s cancelled\n", args[0])
			return nil
		},
	}
}

// ── list ─────────────────────────────────────────────────────────────────────

func listCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List recent test suites",
		RunE: func(cmd *cobra.Command, args []string) error {
			resp, err := http.Get(orchestratorURL + "/api/v1/test-suites")
			if err != nil {
				return err
			}
			defer resp.Body.Close()

			var result struct {
				Suites     []*models.TestSuite `json:"suites"`
				QueueDepth int                 `json:"queue_depth"`
			}
			json.NewDecoder(resp.Body).Decode(&result)

			fmt.Printf("Queue depth: %d\n\n", result.QueueDepth)
			fmt.Printf("%-36s  %-30s  %-10s  %s\n", "ID", "Name", "Status", "Tests")
			fmt.Printf("%-36s  %-30s  %-10s  %s\n", strings36(), strings30(), "──────────", "──────")
			for _, s := range result.Suites {
				fmt.Printf("%-36s  %-30s  %-10s  %d/%d\n",
					s.ID, truncate(s.Name, 30), s.Status, s.CompletedTests, s.TotalTests)
			}
			return nil
		},
	}
}

// ── workers ──────────────────────────────────────────────────────────────────

func workersCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "workers",
		Short: "List active workers",
		RunE: func(cmd *cobra.Command, args []string) error {
			resp, err := http.Get(orchestratorURL + "/api/v1/workers")
			if err != nil {
				return err
			}
			defer resp.Body.Close()

			var result struct {
				Workers []*models.Worker `json:"workers"`
			}
			json.NewDecoder(resp.Body).Decode(&result)

			fmt.Printf("%-36s  %-20s  %-10s  %s\n", "ID", "Hostname", "Status", "Running")
			for _, w := range result.Workers {
				fmt.Printf("%-36s  %-20s  %-10s  %d/%d\n",
					w.ID, truncate(w.Hostname, 20), w.Status, w.RunningTests, w.MaxParallel)
			}
			return nil
		},
	}
}

// ── helpers ───────────────────────────────────────────────────────────────────

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-3] + "..."
}

func strings36() string { return "────────────────────────────────────" }
func strings30() string { return "──────────────────────────────" }
