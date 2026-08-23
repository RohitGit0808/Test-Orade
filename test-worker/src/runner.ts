/**
 * TestOracle Worker Runner
 *
 * Reads task config from environment variables, executes the Playwright test,
 * emits OTEL traces, and reports results to Kafka.
 * 
 * Exit codes: 0 = success, 1 = test failure, 2 = configuration error
 */

import { spawn } from 'child_process';
import * as fs from 'fs';
import * as path from 'path';
import { v4 as uuidv4 } from 'uuid';
import { initTracing, shutdownTracing, createSpan, getCurrentTraceId } from './tracing';
import { KafkaReporter } from './reporter';

interface TaskConfig {
  taskId: string;
  suiteId: string;
  testFile: string;
  testName: string;
  timeoutSec: number;
  workerId: string;
  otlpEndpoint: string;
  kafkaBrokers: string[];
  baseUrl: string;
}

function loadConfig(): TaskConfig {
  return {
    taskId:       process.env.TASK_ID      ?? uuidv4(),
    suiteId:      process.env.SUITE_ID     ?? '',
    testFile:     process.env.TEST_FILE    ?? '',
    testName:     process.env.TEST_NAME    ?? '',
    timeoutSec:   parseInt(process.env.TEST_TIMEOUT ?? '60', 10),
    workerId:     process.env.WORKER_ID    ?? uuidv4(),
    otlpEndpoint: process.env.OTEL_EXPORTER_OTLP_ENDPOINT ?? '',
    kafkaBrokers: (process.env.KAFKA_BROKERS ?? '').split(',').filter(Boolean),
    baseUrl:      process.env.BASE_URL     ?? 'http://localhost:3000',
  };
}

interface RunResult {
  status: 'passed' | 'failed';
  traceId: string;
  error?: string;
  durationMs: number;
}

async function runPlaywright(config: TaskConfig): Promise<RunResult> {
  const startTime = Date.now();
  const rootSpan = createSpan('test.execution', {
    'task.id':   config.taskId,
    'suite.id':  config.suiteId,
    'test.name': config.testName,
    'test.file': config.testFile,
    'worker.id': config.workerId,
  });

  const traceId = getCurrentTraceId() || uuidv4().replace(/-/g, '');

  return new Promise((resolve) => {
    const args = [
      'test',
      config.testFile || '.',
      '--reporter=json',
      `--timeout=${config.timeoutSec * 1000}`,
      '--workers=1',
    ];

    if (config.testName) {
      args.push(`--grep=${config.testName}`);
    }

    const playwrightProcess = spawn('npx', ['playwright', ...args], {
      env: {
        ...process.env,
        BASE_URL: config.baseUrl,
        SUITE_ID: config.suiteId,
        TASK_ID:  config.taskId,
        TRACE_ID: traceId,
      },
      timeout: (config.timeoutSec + 30) * 1000,
    });

    let stdout = '';
    let stderr = '';
    playwrightProcess.stdout?.on('data', (data: Buffer) => { stdout += data.toString(); });
    playwrightProcess.stderr?.on('data', (data: Buffer) => { stderr += data.toString(); });

    playwrightProcess.on('close', (code: number | null) => {
      const durationMs = Date.now() - startTime;

      if (code === 0) {
        rootSpan.setAttribute('test.status', 'passed');
        rootSpan.end();
        resolve({ status: 'passed', traceId, durationMs });
      } else {
        // Try to parse error from JSON output
        let errorMsg = `Exit code ${code}`;
        try {
          const report = JSON.parse(stdout);
          const failures = report?.suites?.flatMap((s: any) =>
            s.specs?.filter((sp: any) => sp.ok === false)
              .map((sp: any) => sp.tests?.[0]?.results?.[0]?.error?.message)
          ).filter(Boolean);
          if (failures && failures.length > 0) {
            errorMsg = failures[0];
          }
        } catch {
          if (stderr) errorMsg += `: ${stderr.slice(0, 200)}`;
        }

        rootSpan.setAttribute('test.status', 'failed');
        rootSpan.setAttribute('test.error', errorMsg);
        rootSpan.end();
        resolve({ status: 'failed', traceId, error: errorMsg, durationMs });
      }
    });

    playwrightProcess.on('error', (err: Error) => {
      const durationMs = Date.now() - startTime;
      rootSpan.setAttribute('test.status', 'failed');
      rootSpan.setAttribute('test.error', err.message);
      rootSpan.end();
      resolve({ status: 'failed', traceId, error: err.message, durationMs });
    });
  });
}

async function main() {
  const config = loadConfig();

  if (!config.testFile) {
    console.error('[runner] ERROR: TEST_FILE not set');
    process.exit(2);
  }

  // Init OTEL tracing
  initTracing('testorade-test-worker', config.otlpEndpoint);

  // Init Kafka reporter
  const reporter = new KafkaReporter();
  await reporter.connect(config.kafkaBrokers);

  console.log(`[runner] Starting task ${config.taskId}: ${config.testName || config.testFile}`);

  // Emit started event
  await reporter.reportEvent({
    event_type: 'started',
    suite_id:   config.suiteId,
    test_id:    config.taskId,
    test_name:  config.testName,
    worker_id:  config.workerId,
  });

  let result: RunResult;
  try {
    result = await runPlaywright(config);
  } catch (err: any) {
    result = {
      status: 'failed',
      traceId: uuidv4().replace(/-/g, ''),
      error: String(err),
      durationMs: 0,
    };
  }

  // Report result to Kafka
  await reporter.reportResult({
    event_id:       uuidv4(),
    suite_id:       config.suiteId,
    test_id:        config.taskId,
    test_name:      config.testName,
    status:         result.status,
    duration_ms:    result.durationMs,
    failure_reason: result.error,
    trace_id:       result.traceId,
    worker_id:      config.workerId,
    timestamp:      new Date().toISOString(),
  });

  await reporter.disconnect();
  await shutdownTracing();

  // Output JSON result for the Go worker executor to parse
  const output = {
    status:   result.status,
    trace_id: result.traceId,
    error:    result.error ?? '',
    duration_ms: result.durationMs,
  };
  process.stdout.write(JSON.stringify(output) + '\n');

  console.log(`[runner] Task complete: ${result.status} in ${result.durationMs}ms`);
  process.exit(result.status === 'passed' ? 0 : 1);
}

main().catch((err) => {
  console.error('[runner] Fatal:', err);
  process.exit(2);
});
