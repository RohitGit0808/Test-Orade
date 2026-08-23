// Shared types mirroring Go models

export type SuiteStatus = 'queued' | 'running' | 'completed' | 'failed' | 'cancelled';
export type TestStatus  = 'queued' | 'running' | 'passed' | 'failed' | 'skipped' | 'cancelled';
export type WorkerStatus = 'idle' | 'busy' | 'draining' | 'offline';

export interface TestSuite {
  id: string;
  name: string;
  description?: string;
  status: SuiteStatus;
  total_tests: number;
  completed_tests: number;
  passed_tests: number;
  failed_tests: number;
  running_tests: number;
  created_at: string;
  started_at?: string;
  completed_at?: string;
}

export interface TestRun {
  id: string;
  suite_id: string;
  test_id: string;
  test_name: string;
  attempt: number;
  status: TestStatus;
  worker_id?: string;
  duration_ms?: number;
  failure_reason?: string;
  trace_id?: string;
  created_at: string;
  started_at?: string;
  completed_at?: string;
}

export interface Worker {
  id: string;
  hostname: string;
  ip: string;
  status: WorkerStatus;
  capabilities: string[];
  max_parallel: number;
  running_tests: number;
  last_heartbeat: string;
}

export interface TestEvent {
  event_id: string;
  suite_id: string;
  test_id?: string;
  test_name?: string;
  event_type: string;
  status?: TestStatus;
  duration_ms?: number;
  failure_reason?: string;
  trace_id?: string;
  worker_id?: string;
  timestamp: string;
}

export interface WsMessage {
  type: 'state' | 'event';
  suite?: TestSuite;
  event?: TestEvent;
}
