import { debuglog } from 'node:util';

export interface KafkaLogEvent {
  readonly level: 'trace' | 'debug' | 'info' | 'warn' | 'error' | 'fatal';
  readonly component: 'broker' | 'client' | 'replica' | 'storage';
  readonly loggerName?: string;
  readonly message: string;
  readonly cause: unknown;
}

export type KafkaLogHandler = (event: KafkaLogEvent) => void | Promise<void>;

export interface KafkaBrokerMetricEvent {
  readonly name: string;
  readonly metricType: 'counter' | 'gauge';
  readonly unit: 'bytes' | 'count';
  readonly value: number;
  readonly tags: Readonly<Record<string, string>>;
}

export type KafkaBrokerMetricObserver = (event: KafkaBrokerMetricEvent) => void | Promise<void>;

export interface KafkaClientRequestEvent {
  readonly apiKey: number;
  readonly apiVersion: number;
  readonly brokerId?: number;
  readonly requestBodyBytes: number;
  readonly responseBodyBytes: number;
  readonly durationMs: number;
  readonly succeeded: boolean;
  readonly failure?: unknown;
}

export type KafkaClientRequestObserver = (event: KafkaClientRequestEvent) => void | Promise<void>;

const logObserverDebug = debuglog('kafka:observability');

export function emitKafkaLog(onLog: KafkaLogHandler | undefined, event: KafkaLogEvent): void {
  if (!onLog) {
    const details = event.cause === undefined ? [event.message] : [event.message, event.cause];
    switch (event.level) {
      case 'trace':
      case 'debug':
        console.debug(...details);
        break;
      case 'info':
        console.info(...details);
        break;
      case 'warn':
        console.warn(...details);
        break;
      case 'error':
      case 'fatal':
        console.error(...details);
        break;
    }
    return;
  }
  try {
    void Promise.resolve(onLog(event)).catch((cause: unknown) => {
      logObserverDebug('log observer failed: %O', cause);
    });
  } catch (cause) {
    logObserverDebug('log observer failed: %O', cause);
  }
}

export function emitKafkaMetric(
  onMetric: KafkaBrokerMetricObserver | undefined,
  event: KafkaBrokerMetricEvent,
): void {
  if (!onMetric) {
    return;
  }
  try {
    void Promise.resolve(onMetric(event)).catch((cause: unknown) => {
      logObserverDebug('metric observer failed: %O', cause);
    });
  } catch (cause) {
    logObserverDebug('metric observer failed: %O', cause);
  }
}
