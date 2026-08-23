import * as api from '@opentelemetry/api';
import { NodeSDK } from '@opentelemetry/sdk-node';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-grpc';
import { Resource } from '@opentelemetry/resources';
import { SEMRESATTRS_SERVICE_NAME, SEMRESATTRS_SERVICE_VERSION } from '@opentelemetry/semantic-conventions';

let sdk: NodeSDK | null = null;

export function initTracing(serviceName: string, otlpEndpoint: string): void {
  if (!otlpEndpoint) return;

  const exporter = new OTLPTraceExporter({ url: otlpEndpoint });

  sdk = new NodeSDK({
    resource: new Resource({
      [SEMRESATTRS_SERVICE_NAME]: serviceName,
      [SEMRESATTRS_SERVICE_VERSION]: '1.0.0',
    }),
    traceExporter: exporter,
  });

  sdk.start();
}

export async function shutdownTracing(): Promise<void> {
  if (sdk) {
    await sdk.shutdown();
  }
}

export function getTracer(): api.Tracer {
  return api.trace.getTracer('testorade-worker');
}

export function createSpan(
  name: string,
  attributes: Record<string, string | number | boolean> = {},
): api.Span {
  const tracer = getTracer();
  const span = tracer.startSpan(name, { attributes });
  return span;
}

export function getCurrentTraceId(): string {
  const span = api.trace.getActiveSpan();
  if (!span) return '';
  return span.spanContext().traceId;
}
