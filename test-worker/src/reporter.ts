import { Kafka, Producer, Partitioners } from 'kafkajs';

const TOPIC_TEST_EVENTS = 'testorade.test-events';
const TOPIC_TEST_RESULTS = 'testorade.test-results';

export interface TestResultEvent {
  event_id: string;
  suite_id: string;
  test_id: string;
  test_name: string;
  status: 'passed' | 'failed' | 'skipped';
  duration_ms: number;
  failure_reason?: string;
  trace_id?: string;
  worker_id?: string;
  timestamp: string;
}

export class KafkaReporter {
  private producer: Producer | null = null;

  async connect(brokers: string[]): Promise<void> {
    if (brokers.length === 0) return;
    const kafka = new Kafka({
      clientId: 'testorade-test-worker',
      brokers,
      retry: { retries: 3 },
    });
    this.producer = kafka.producer({
      createPartitioner: Partitioners.LegacyPartitioner,
    });
    await this.producer.connect();
  }

  async reportResult(event: TestResultEvent): Promise<void> {
    if (!this.producer) return;
    try {
      await this.producer.send({
        topic: TOPIC_TEST_RESULTS,
        messages: [
          {
            key: event.suite_id,
            value: JSON.stringify(event),
            timestamp: String(Date.now()),
          },
        ],
      });
    } catch (err) {
      console.warn('[kafka] failed to publish result:', err);
    }
  }

  async reportEvent(event: Partial<TestResultEvent> & { event_type: string }): Promise<void> {
    if (!this.producer) return;
    try {
      await this.producer.send({
        topic: TOPIC_TEST_EVENTS,
        messages: [
          {
            key: event.suite_id ?? 'unknown',
            value: JSON.stringify({ ...event, timestamp: new Date().toISOString() }),
          },
        ],
      });
    } catch (err) {
      console.warn('[kafka] failed to publish event:', err);
    }
  }

  async disconnect(): Promise<void> {
    if (this.producer) {
      await this.producer.disconnect();
    }
  }
}
