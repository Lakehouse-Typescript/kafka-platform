import { gzipSync } from 'node:zlib';
import { debuglog } from 'node:util';
import { performance } from 'node:perf_hooks';
import { invalidRecord, invalidRequest, telemetryTooLarge, throttlingQuotaExceeded, unknownSubscriptionId, unsupportedCompressionType, unsupportedVersion } from '../protocol/error-codes.js';
import { getTelemetrySubscriptionsApiKey, pushTelemetryApiKey, type KafkaGetTelemetrySubscriptionsResponse, type KafkaPushTelemetryRequest, type KafkaPushTelemetryResponse } from '../protocol/telemetry.js';
import { emitKafkaLog, type KafkaClientRequestEvent, type KafkaLogHandler } from '../observability.js';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaClientConnectionRole } from './kafka-client-shared.js';

const zeroUuid = 'AAAAAAAAAAAAAAAAAAAAAA';
const defaultPushIntervalMs = 300_000;
const builtInMetricPrefix = 'kafka_platform.';
const maximumCustomMetricCount = 256;
const telemetryDebug = debuglog('kafka:client-telemetry');
const kafkaStandardMetricPrefix = 'org.apache.kafka.';

export interface KafkaClientTelemetryMetric {
  readonly name: string;
  readonly type: 'counter' | 'gauge';
  readonly value: () => number;
  readonly description?: string;
  readonly unit?: string;
  readonly attributes?: Readonly<Record<string, string | number | boolean>>;
}

export interface KafkaClientTelemetryReporterOptions {
  readonly getSubscriptions: (clientInstanceId: string) => Promise<KafkaGetTelemetrySubscriptionsResponse>;
  readonly push: (request: KafkaPushTelemetryRequest) => Promise<KafkaPushTelemetryResponse>;
  readonly onLog?: KafkaLogHandler;
}

interface TelemetrySubscription {
  readonly clientInstanceId: string;
  readonly subscriptionId: number;
  readonly acceptedCompressionTypes: readonly number[];
  readonly deltaTemporality: boolean;
  readonly requestedMetrics: readonly string[];
  readonly pushIntervalMs: number;
  readonly telemetryMaxBytes: number;
}

interface MetricSample {
  readonly name: string;
  readonly type: 'counter' | 'gauge';
  readonly counterKey?: string;
  readonly value: number;
  readonly description: string;
  readonly unit: string;
  readonly attributes: Readonly<Record<string, string | number | boolean>>;
  readonly commit?: () => void;
}

interface EncodedMetricSample extends MetricSample {
  readonly startTimeNs?: bigint;
  readonly endTimeNs: bigint;
}

interface RequestTotals {
  count: number;
  failures: number;
  requestBytes: number;
  responseBytes: number;
  durationMs: number;
  maxDurationMs: number;
}

interface LatencyWindow {
  count: number;
  totalMs: number;
  maxMs: number;
  afterSnapshotMaxMs?: number;
}

interface ConnectionCreationWindow {
  total: number;
  delta: number;
  eventTimesMs: number[];
  eventHead: number;
}

const connectionCreationRateWindowMs = 60_000;

const producerMetricApiKeys = new Set([0, 22, 24, 25, 26, 28]);
const consumerMetricApiKeys = new Set([1, 8, 9, 10, 11, 12, 13, 14, 15, 16, 68, 78, 79]);

const emptyLatencyWindow = (): LatencyWindow => ({ count: 0, totalMs: 0, maxMs: 0 });

const emptyConnectionCreationWindow = (): ConnectionCreationWindow => ({
  total: 0,
  delta: 0,
  eventTimesMs: [],
  eventHead: 0,
});

const emptyRequestTotals = (): RequestTotals => ({
  count: 0,
  failures: 0,
  requestBytes: 0,
  responseBytes: 0,
  durationMs: 0,
  maxDurationMs: 0,
});

export class KafkaClientTelemetryReporter {
  private readonly metrics = new Map<number, KafkaClientTelemetryMetric>();
  private readonly customMetricIds = new Set<number>();
  private readonly customCounterValues = new Map<number, number>();
  private readonly counterStartTimes = new Map<string, bigint>();
  private readonly waiters = new Set<(clientInstanceId: string | null) => void>();
  private nextMetricId = 1;
  private subscription: TelemetrySubscription | undefined;
  private clientInstanceIdValue: string | undefined;
  private timer: ReturnType<typeof setTimeout> | undefined;
  private inFlight: Promise<void> | undefined;
  private started = false;
  private stopped = false;
  private disabled = false;
  private terminationTask: Promise<void> | undefined;
  private firstPush = true;
  private maximumMetricsPerPush = Number.POSITIVE_INFINITY;
  private readonly disabledMetrics = new Set<string>();
  private readonly processStartTimeNs = unixTimeNs();
  private total = emptyRequestTotals();
  private interval = emptyRequestTotals();
  private intervalDurationCount = 0;
  private durationAfterSnapshotMaxMs = 0;
  private readonly producerNodeLatency = new Map<number, LatencyWindow>();
  private readonly consumerNodeLatency = new Map<number, LatencyWindow>();
  private fetchLatency = emptyLatencyWindow();
  private commitLatency = emptyLatencyWindow();
  private producerQueueTime = emptyLatencyWindow();
  private producerThrottleTime = emptyLatencyWindow();
  private consumerRebalanceLatency = emptyLatencyWindow();
  private consumerRebalanceLatencyTotalMs = 0;
  private consumerRebalanceLatencyDeltaMs = 0;
  private readonly producerConnectionCreation = emptyConnectionCreationWindow();
  private readonly consumerConnectionCreation = emptyConnectionCreationWindow();

  constructor(private readonly options: KafkaClientTelemetryReporterOptions) {}

  observeRequest(event: KafkaClientRequestEvent): void {
    if (event.apiKey === getTelemetrySubscriptionsApiKey || event.apiKey === pushTelemetryApiKey) {
      return;
    }
    this.total.count += 1;
    this.interval.count += 1;
    if (!event.succeeded) {
      this.total.failures += 1;
      this.interval.failures += 1;
    }
    this.total.requestBytes += event.requestBodyBytes;
    this.interval.requestBytes += event.requestBodyBytes;
    this.total.responseBytes += event.responseBodyBytes;
    this.interval.responseBytes += event.responseBodyBytes;
    this.total.durationMs += event.durationMs;
    this.interval.durationMs += event.durationMs;
    this.intervalDurationCount += 1;
    this.durationAfterSnapshotMaxMs = Math.max(this.durationAfterSnapshotMaxMs, event.durationMs);
    this.total.maxDurationMs = Math.max(this.total.maxDurationMs, event.durationMs);
    this.interval.maxDurationMs = Math.max(this.interval.maxDurationMs, event.durationMs);
    if (event.apiKey === 1) {
      addLatency(this.fetchLatency, event.durationMs);
    } else if (event.apiKey === 8) {
      addLatency(this.commitLatency, event.durationMs);
    }
    if (event.brokerId !== undefined) {
      if (producerMetricApiKeys.has(event.apiKey)) {
        addNodeLatency(this.producerNodeLatency, event.brokerId, event.durationMs);
      }
      if (consumerMetricApiKeys.has(event.apiKey)) {
        addNodeLatency(this.consumerNodeLatency, event.brokerId, event.durationMs);
      }
    }
  }

  /** @internal */
  observeConnectionCreation(role: KafkaClientConnectionRole): void {
    const window = role === 'producer'
      ? this.producerConnectionCreation
      : this.consumerConnectionCreation;
    const nowMs = performance.now();
    pruneConnectionCreationEvents(window, nowMs);
    window.total += 1;
    window.delta += 1;
    window.eventTimesMs.push(nowMs);
  }

  /** @internal */
  observeProducerQueueTime(durationMs: number): void {
    if (Number.isFinite(durationMs) && durationMs >= 0) {
      addLatency(this.producerQueueTime, durationMs);
    }
  }

  /** @internal */
  observeProducerThrottleTime(durationMs: number): void {
    if (Number.isFinite(durationMs) && durationMs >= 0) {
      addLatency(this.producerThrottleTime, durationMs);
    }
  }

  /** @internal */
  observeConsumerRebalanceLatency(durationMs: number): void {
    if (!Number.isFinite(durationMs) || durationMs < 0) {
      return;
    }
    addLatency(this.consumerRebalanceLatency, durationMs);
    this.consumerRebalanceLatencyTotalMs += durationMs;
    this.consumerRebalanceLatencyDeltaMs += durationMs;
  }

  registerMetric(metric: KafkaClientTelemetryMetric): () => void {
    return this.addMetric(metric, true);
  }

  /** @internal */
  registerBuiltinMetric(metric: KafkaClientTelemetryMetric): () => void {
    return this.addMetric(metric, false);
  }

  private addMetric(metric: KafkaClientTelemetryMetric, custom: boolean): () => void {
    validateMetric(metric, custom);
    if (custom && this.customMetricIds.size >= maximumCustomMetricCount) {
      throw new KafkaProtocolError('Kafka client telemetry supports up to 256 registered custom metrics');
    }
    const id = this.nextMetricId++;
    if (custom) {
      this.customMetricIds.add(id);
    }
    this.metrics.set(id, {
      ...metric,
      ...(metric.attributes === undefined
        ? {}
        : { attributes: Object.freeze({ ...metric.attributes }) }),
    });
    return () => {
      this.metrics.delete(id);
      this.customMetricIds.delete(id);
      this.customCounterValues.delete(id);
      this.counterStartTimes.delete('custom:' + id);
    };
  }

  start(): void {
    if (this.started || this.stopped || this.disabled) {
      return;
    }
    this.started = true;
    this.run(() => this.refreshSubscription());
  }

  async clientInstanceId(timeoutMs = 0): Promise<string | null> {
    validateTimeout(timeoutMs);
    if (this.clientInstanceIdValue) {
      return this.clientInstanceIdValue;
    }
    if (timeoutMs === 0 || this.stopped || this.disabled) {
      return null;
    }
    return new Promise((resolve) => {
      let timeout: ReturnType<typeof setTimeout> | undefined;
      const waiter = (clientInstanceId: string | null) => {
        if (timeout !== undefined) {
          clearTimeout(timeout);
        }
        this.waiters.delete(waiter);
        resolve(clientInstanceId);
      };
      timeout = setTimeout(() => waiter(null), timeoutMs);
      timeout.unref?.();
      this.waiters.add(waiter);
    });
  }

  stop(): void {
    this.stopped = true;
    if (this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
    this.resolveWaiters(null);
  }

  terminate(): Promise<void> {
    if (this.terminationTask) {
      return this.terminationTask;
    }
    if (this.stopped || this.disabled) {
      return Promise.resolve();
    }
    this.stopped = true;
    this.resolveWaiters(null);
    if (this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
    this.terminationTask = this.finishTermination();
    return this.terminationTask;
  }

  private async finishTermination(): Promise<void> {
    const inFlight = this.inFlight;
    if (inFlight) {
      await inFlight;
    }
    if (!this.subscription || this.subscription.requestedMetrics.length === 0) {
      return;
    }
    try {
      await this.pushMetrics(true);
    } catch (cause) {
      this.log('Kafka final client telemetry push failed', cause);
    }
  }

  private run(operation: () => Promise<void>): void {
    const task = operation().catch((cause: unknown) => {
      this.log('Kafka client telemetry operation failed', cause);
    });
    this.inFlight = task;
    void task.finally(() => {
      if (this.inFlight === task) {
        this.inFlight = undefined;
      }
    });
  }

  private async refreshSubscription(): Promise<void> {
    if (this.disabled) {
      return;
    }
    const clientInstanceId = this.clientInstanceIdValue ?? zeroUuid;
    try {
      const response = await this.options.getSubscriptions(clientInstanceId);
      if (response.errorCode !== 0) {
        if (isFatalTelemetryError(response.errorCode)) {
          this.disable('Kafka broker disabled client telemetry after a subscription error');
          return;
        }
        if (!this.stopped) {
          this.schedule(response.pushIntervalMs > 0 ? response.pushIntervalMs : defaultPushIntervalMs,
            () => this.refreshSubscription());
        }
        return;
      }
      if (!response.clientInstanceId || response.clientInstanceId === zeroUuid) {
        throw new KafkaProtocolError('Kafka broker returned an invalid client telemetry instance ID');
      }
      const pushIntervalMs = response.pushIntervalMs > 0
        ? response.pushIntervalMs
        : defaultPushIntervalMs;
      if (this.subscription && this.subscription.deltaTemporality !== response.deltaTemporality) {
        this.customCounterValues.clear();
        this.counterStartTimes.clear();
      }
      this.clientInstanceIdValue = response.clientInstanceId;
      this.subscription = {
        clientInstanceId: response.clientInstanceId,
        subscriptionId: response.subscriptionId,
        acceptedCompressionTypes: response.acceptedCompressionTypes,
        deltaTemporality: response.deltaTemporality,
        requestedMetrics: response.requestedMetrics,
        pushIntervalMs,
        telemetryMaxBytes: response.telemetryMaxBytes,
      };
      this.resolveWaiters(response.clientInstanceId);
      if (this.stopped) {
        return;
      }
      this.maximumMetricsPerPush = Number.POSITIVE_INFINITY;
      this.disabledMetrics.clear();
      if (response.requestedMetrics.length === 0) {
        this.firstPush = true;
        this.schedule(pushIntervalMs, () => this.refreshSubscription());
        return;
      }
      const delayMs = Math.round(pushIntervalMs * (this.firstPush ? 0.5 + Math.random() : 1));
      this.firstPush = false;
      this.schedule(delayMs, () => this.pushMetrics(false));
    } catch (cause) {
      if (!this.stopped) {
        this.schedule(this.subscription?.pushIntervalMs ?? defaultPushIntervalMs,
          () => this.refreshSubscription());
      }
      this.log('Kafka client telemetry subscription refresh failed', cause);
    }
  }

  private async pushMetrics(terminating: boolean): Promise<void> {
    const subscription = this.subscription;
    if (!subscription || this.disabled) {
      return;
    }
    const nowNs = unixTimeNs();
    const snapshot = this.metricSnapshot(subscription, nowNs);
    const encoded = this.encodePayload(snapshot.samples, subscription);
    try {
      const response = await this.options.push({
        clientInstanceId: subscription.clientInstanceId,
        subscriptionId: subscription.subscriptionId,
        terminating,
        compressionType: encoded.compressionType,
        metrics: encoded.metrics,
      });
      if (response.errorCode === 0) {
        snapshot.commit(encoded.samples);
        if (Number.isFinite(this.maximumMetricsPerPush)) {
          this.maximumMetricsPerPush = Math.min(snapshot.samples.length, this.maximumMetricsPerPush + 1);
        }
        if (!terminating && !this.stopped) {
          this.schedule(subscription.pushIntervalMs, () => this.pushMetrics(false));
        }
        return;
      }
      this.handlePushError(response.errorCode, subscription, encoded.samples);
    } catch (cause) {
      if (!this.stopped) {
        this.schedule(subscription.pushIntervalMs, () => this.pushMetrics(false));
      }
      this.log('Kafka client telemetry push failed', cause);
    }
  }

  private handlePushError(
    errorCode: number,
    subscription: TelemetrySubscription,
    sentSamples: readonly EncodedMetricSample[],
  ): void {
    if (errorCode === unknownSubscriptionId || errorCode === unsupportedCompressionType) {
      if (!this.stopped) {
        this.schedule(0, () => this.refreshSubscription());
      }
      return;
    }
    if (errorCode === telemetryTooLarge) {
      if (sentSamples.length === 0) {
        this.disable('Kafka broker rejected an empty client telemetry payload as too large');
        return;
      }
      if (sentSamples.length === 1) {
        this.disabledMetrics.add(sentSamples[0]!.name);
      } else {
        this.maximumMetricsPerPush = Math.max(1, Math.floor(sentSamples.length / 2));
      }
      if (!this.stopped) {
        this.schedule(subscription.pushIntervalMs, () => this.pushMetrics(false));
      }
      return;
    }
    if (errorCode === throttlingQuotaExceeded) {
      if (!this.stopped) {
        this.schedule(subscription.pushIntervalMs, () => this.pushMetrics(false));
      }
      return;
    }
    this.disable('Kafka broker disabled client telemetry after a push error');
  }

  private metricSnapshot(subscription: TelemetrySubscription, nowNs: bigint): {
    readonly samples: readonly EncodedMetricSample[];
    readonly commit: (samples: readonly EncodedMetricSample[]) => void;
  } {
    const samples: MetricSample[] = [];
    this.durationAfterSnapshotMaxMs = 0;
    const requestCounter = (name: string, description: string, unit: string,
      totalKey: keyof RequestTotals, intervalKey: keyof RequestTotals) => {
      const intervalValue = this.interval[intervalKey];
      const value = subscription.deltaTemporality
        ? intervalValue
        : this.total[totalKey];
      samples.push({
        name,
        type: 'counter',
        counterKey: name,
        value,
        description,
        unit,
        attributes: {},
        commit: () => {
          this.interval[intervalKey] = Math.max(0, this.interval[intervalKey] - intervalValue);
        },
      });
    };
    requestCounter(
      'kafka_platform.client.request.total',
      'Total number of Kafka protocol requests sent by this client.',
      '{request}',
      'count',
      'count',
    );
    requestCounter(
      'kafka_platform.client.request.failure.total',
      'Total number of Kafka protocol requests that failed.',
      '{request}',
      'failures',
      'failures',
    );
    requestCounter(
      'kafka_platform.client.request.request.bytes.total',
      'Total number of Kafka request body bytes sent.',
      'By',
      'requestBytes',
      'requestBytes',
    );
    requestCounter(
      'kafka_platform.client.request.response.bytes.total',
      'Total number of Kafka response body bytes received.',
      'By',
      'responseBytes',
      'responseBytes',
    );
    this.addRequestDurationSamples(samples, subscription.deltaTemporality);
    this.addNodeLatencySamples(samples, 'org.apache.kafka.producer.node.request.latency', this.producerNodeLatency);
    this.addNodeLatencySamples(samples, 'org.apache.kafka.consumer.node.request.latency', this.consumerNodeLatency);
    this.addConnectionCreationMetrics(samples, subscription.deltaTemporality);
    this.addLatencySamples(
      samples,
      'org.apache.kafka.consumer.fetch.manager.fetch.latency',
      this.fetchLatency,
      'Average time taken for a consumer fetch request.',
    );
    this.addLatencySamples(
      samples,
      'org.apache.kafka.consumer.coordinator.commit.latency',
      this.commitLatency,
      'Average time taken for a consumer offset commit request.',
    );
    this.addCumulativeLatencySamples(
      samples,
      'org.apache.kafka.producer.record.queue.time',
      this.producerQueueTime,
      'Average time a producer record spends queued before it is sent.',
    );
    this.addCumulativeLatencySamples(
      samples,
      'org.apache.kafka.producer.produce.throttle.time',
      this.producerThrottleTime,
      'Average time a Produce response reports the producer was throttled.',
    );
    this.addCumulativeLatencySamples(
      samples,
      'org.apache.kafka.consumer.coordinator.rebalance.latency',
      this.consumerRebalanceLatency,
      'Average time taken for a successful consumer group rebalance.',
    );
    const rebalanceLatencyDeltaMs = this.consumerRebalanceLatencyDeltaMs;
    const rebalanceLatencyTotalMs = subscription.deltaTemporality
      ? rebalanceLatencyDeltaMs
      : this.consumerRebalanceLatencyTotalMs;
    if (rebalanceLatencyTotalMs > 0) {
      samples.push({
        name: 'org.apache.kafka.consumer.coordinator.rebalance.latency.total',
        type: 'counter',
        counterKey: 'builtin:consumer.rebalance.latency.total',
        value: rebalanceLatencyTotalMs,
        description: 'Total time spent in successful consumer group rebalances.',
        unit: 'ms',
        attributes: {},
        ...(subscription.deltaTemporality ? {
          commit: () => {
            this.consumerRebalanceLatencyDeltaMs = Math.max(
              0,
              this.consumerRebalanceLatencyDeltaMs - rebalanceLatencyDeltaMs,
            );
          },
        } : {}),
      });
    }
    const counterUpdates = new Map<number, number>();
    for (const [id, metric] of this.metrics) {
      let value: number;
      try {
        value = metric.value();
      } catch (cause) {
        this.log('Kafka custom telemetry metric callback failed', cause);
        continue;
      }
      if (!Number.isFinite(value) || (metric.type === 'counter' && value < 0)) {
        continue;
      }
      if (metric.type === 'counter') {
        const previous = this.customCounterValues.get(id) ?? 0;
        counterUpdates.set(id, value);
        if (subscription.deltaTemporality) {
          value = value >= previous ? value - previous : value;
        }
      }
      samples.push({
        name: metric.name,
        type: metric.type,
        ...(metric.type === 'counter' ? { counterKey: 'custom:' + id } : {}),
        value,
        description: metric.description ?? '',
        unit: metric.unit ?? '',
        attributes: metric.attributes ?? {},
        ...(metric.type === 'counter' ? {
          commit: () => {
            const counterValue = counterUpdates.get(id);
            if (counterValue !== undefined) {
              this.customCounterValues.set(id, counterValue);
            }
          },
        } : {}),
      });
    }
    const selected = samples.filter(({ name }) =>
      subscription.requestedMetrics.some((prefix) => prefix === '*' || name.startsWith(prefix)));
    const encodedSamples = selected.map((sample): EncodedMetricSample => ({
      ...sample,
      attributes: { ...sample.attributes },
      ...(sample.type === 'counter' ? {
        startTimeNs: subscription.deltaTemporality
          ? this.counterStartTimes.get(sample.counterKey ?? sample.name) ?? this.processStartTimeNs
          : this.processStartTimeNs,
      } : {}),
      endTimeNs: nowNs,
    }));
    return {
      samples: encodedSamples,
      commit: (sentSamples) => {
        for (const sample of sentSamples) {
          sample.commit?.();
          if (sample.type === 'counter') {
            this.counterStartTimes.set(sample.counterKey ?? sample.name, sample.endTimeNs);
          }
        }
      },
    };
  }

  private addRequestDurationSamples(samples: MetricSample[], deltaTemporality: boolean): void {
    const intervalDurationCount = this.intervalDurationCount;
    const intervalDurationMs = this.interval.durationMs;
    const durationCount = deltaTemporality ? intervalDurationCount : this.total.count;
    const durationTotal = deltaTemporality ? intervalDurationMs : this.total.durationMs;
    const durationMax = deltaTemporality ? this.interval.maxDurationMs : this.total.maxDurationMs;
    let committed = false;
    const commit = () => {
      if (committed) {
        return;
      }
      committed = true;
      this.intervalDurationCount -= intervalDurationCount;
      this.interval.durationMs = Math.max(0, this.interval.durationMs - intervalDurationMs);
      this.interval.maxDurationMs = this.durationAfterSnapshotMaxMs;
    };
    samples.push({
      name: 'kafka_platform.client.request.duration.avg',
      type: 'gauge',
      value: durationCount === 0 ? 0 : durationTotal / durationCount,
      description: 'Average Kafka protocol request duration.',
      unit: 'ms',
      attributes: {},
      commit,
    }, {
      name: 'kafka_platform.client.request.duration.max',
      type: 'gauge',
      value: durationMax,
      description: 'Maximum Kafka protocol request duration.',
      unit: 'ms',
      attributes: {},
      commit,
    });
  }

  private addNodeLatencySamples(
    samples: MetricSample[],
    namePrefix: string,
    windows: Map<number, LatencyWindow>,
  ): void {
    for (const [brokerId, window] of windows) {
      const attributes = { node_id: String(brokerId) };
      const commitWindow = snapshotLatencyWindow(window);
      const commit = () => {
        commitWindow();
        if (window.count === 0) {
          windows.delete(brokerId);
        }
      };
      samples.push({
        name: namePrefix + '.avg',
        type: 'gauge',
        value: window.count === 0 ? 0 : window.totalMs / window.count,
        description: 'Average Kafka request latency for a broker node.',
        unit: 'ms',
        attributes,
        commit,
      });
      samples.push({
        name: namePrefix + '.max',
        type: 'gauge',
        value: window.maxMs,
        description: 'Maximum Kafka request latency for a broker node.',
        unit: 'ms',
        attributes,
        commit,
      });
    }
  }

  private addConnectionCreationSamples(
    samples: MetricSample[],
    namePrefix: string,
    window: ConnectionCreationWindow,
    deltaTemporality: boolean,
    nowMs: number,
  ): void {
    pruneConnectionCreationEvents(window, nowMs);
    const eventCount = window.eventTimesMs.length - window.eventHead;
    const firstEventMs = window.eventTimesMs[window.eventHead];
    const elapsedSeconds = eventCount === 0 || firstEventMs === undefined
      ? 0
      : Math.max(0.001, Math.min(connectionCreationRateWindowMs, nowMs - firstEventMs) / 1_000);
    samples.push({
      name: namePrefix + '.rate',
      type: 'gauge',
      value: elapsedSeconds === 0 ? 0 : eventCount / elapsedSeconds,
      description: 'New Kafka connections established per second in the rolling 60-second window.',
      unit: '{connection}/s',
      attributes: {},
    });
    const delta = window.delta;
    samples.push({
      name: namePrefix + '.total',
      type: 'counter',
      counterKey: namePrefix + '.total',
      value: deltaTemporality ? delta : window.total,
      description: 'Total number of new Kafka connections established.',
      unit: '{connection}',
      attributes: {},
      ...(deltaTemporality ? {
        commit: () => {
          window.delta = Math.max(0, window.delta - delta);
        },
      } : {}),
    });
  }

  private addConnectionCreationMetrics(samples: MetricSample[], deltaTemporality: boolean): void {
    const nowMs = performance.now();
    this.addConnectionCreationSamples(samples, 'org.apache.kafka.producer.connection.creation',
      this.producerConnectionCreation, deltaTemporality, nowMs);
    this.addConnectionCreationSamples(samples, 'org.apache.kafka.consumer.connection.creation',
      this.consumerConnectionCreation, deltaTemporality, nowMs);
  }

  private addLatencySamples(
    samples: MetricSample[],
    namePrefix: string,
    window: LatencyWindow,
    description: string,
  ): void {
    const commit = snapshotLatencyWindow(window);
    samples.push({
      name: namePrefix + '.avg',
      type: 'gauge',
      value: window.count === 0 ? 0 : window.totalMs / window.count,
      description,
      unit: 'ms',
      attributes: {},
      commit,
    });
    samples.push({
      name: namePrefix + '.max',
      type: 'gauge',
      value: window.maxMs,
      description: description.replace('Average', 'Maximum'),
      unit: 'ms',
      attributes: {},
      commit,
    });
  }

  private addCumulativeLatencySamples(
    samples: MetricSample[],
    namePrefix: string,
    window: LatencyWindow,
    description: string,
  ): void {
    if (window.count === 0) {
      return;
    }
    samples.push({
      name: namePrefix + '.avg',
      type: 'gauge',
      value: window.totalMs / window.count,
      description,
      unit: 'ms',
      attributes: {},
    });
    samples.push({
      name: namePrefix + '.max',
      type: 'gauge',
      value: window.maxMs,
      description: description.replace('Average', 'Maximum'),
      unit: 'ms',
      attributes: {},
    });
  }

  private encodePayload(samples: readonly EncodedMetricSample[], subscription: TelemetrySubscription): {
    readonly samples: readonly EncodedMetricSample[];
    readonly metrics: Uint8Array;
    readonly compressionType: number;
  } {
    const accepted = subscription.acceptedCompressionTypes;
    const compressionType = accepted.includes(1) ? 1 : 0;
    const eligibleSamples = samples.filter(({ name }) => !this.disabledMetrics.has(name));
    let candidates = eligibleSamples.slice(0, this.maximumMetricsPerPush);
    let payload = encodeMetricsData(candidates, subscription.deltaTemporality);
    let metrics = compressionType === 1 ? new Uint8Array(gzipSync(payload)) : payload;
    while (metrics.byteLength > subscription.telemetryMaxBytes && candidates.length > 0) {
      candidates = candidates.slice(0, -1);
      payload = encodeMetricsData(candidates, subscription.deltaTemporality);
      metrics = compressionType === 1 ? new Uint8Array(gzipSync(payload)) : payload;
    }
    if (metrics.byteLength > subscription.telemetryMaxBytes) {
      return { samples: [], metrics: new Uint8Array(), compressionType: 0 };
    }
    return { samples: candidates, metrics, compressionType };
  }

  private schedule(delayMs: number, operation: () => Promise<void>): void {
    if (this.stopped || this.disabled) {
      return;
    }
    if (this.timer !== undefined) {
      clearTimeout(this.timer);
    }
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.run(operation);
    }, Math.max(0, Math.min(delayMs, 0x7fff_ffff)));
    this.timer.unref?.();
  }

  private disable(message: string): void {
    this.disabled = true;
    if (this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
    this.resolveWaiters(null);
    this.log(message);
  }

  private resolveWaiters(clientInstanceId: string | null): void {
    for (const waiter of this.waiters) {
      waiter(clientInstanceId);
    }
  }

  private log(message: string, cause?: unknown): void {
    const error = cause ?? new KafkaProtocolError(message);
    if (this.options.onLog) {
      emitKafkaLog(this.options.onLog, {
        level: 'warn',
        component: 'client',
        message,
        cause: error,
      });
    } else {
      telemetryDebug('%s: %O', message, error);
    }
  }
}

function validateMetric(metric: KafkaClientTelemetryMetric, custom: boolean): void {
  if (!metric || (metric.type !== 'counter' && metric.type !== 'gauge') ||
    typeof metric.value !== 'function') {
    throw new KafkaProtocolError('Kafka custom telemetry metrics need a dotted name, a counter or gauge type, and a value callback');
  }
  validateMetricName(metric.name, custom);
  if (metric.description !== undefined &&
    (typeof metric.description !== 'string' || metric.description.length > 1024)) {
    throw new KafkaProtocolError('Kafka custom telemetry metric description must be a string');
  }
  if (metric.unit !== undefined && (typeof metric.unit !== 'string' || metric.unit.length > 64)) {
    throw new KafkaProtocolError('Kafka custom telemetry metric unit must be a string');
  }
  const attributes = Object.entries(metric.attributes ?? {});
  if (attributes.length > 32) {
    throw new KafkaProtocolError('Kafka custom telemetry metrics support up to 32 attributes');
  }
  for (const [key, value] of attributes) {
    if (!isValidMetricAttribute(key, value)) {
      throw new KafkaProtocolError('Kafka custom telemetry metric attributes need valid names and finite scalar values');
    }
  }
}

function validateMetricName(name: string, custom: boolean): void {
  if (typeof name !== 'string' || !/^[A-Za-z][A-Za-z0-9_.]*$/.test(name) || !name.includes('.') ||
    name.length > 255 || name.startsWith(builtInMetricPrefix) ||
    (custom && name.startsWith(kafkaStandardMetricPrefix))) {
    throw new KafkaProtocolError('Kafka custom telemetry metrics need a dotted application metric name');
  }
}

function isValidMetricAttribute(key: string, value: string | number | boolean): boolean {
  if (!/^[A-Za-z][A-Za-z0-9_.-]*$/.test(key) || key.length > 255) {
    return false;
  }
  if (typeof value === 'number') {
    return Number.isFinite(value);
  }
  if (typeof value === 'string') {
    return value.length <= 1024;
  }
  return typeof value === 'boolean';
}

function addLatency(window: LatencyWindow, durationMs: number): void {
  window.count += 1;
  window.totalMs += durationMs;
  window.maxMs = Math.max(window.maxMs, durationMs);
  if (window.afterSnapshotMaxMs !== undefined) {
    window.afterSnapshotMaxMs = Math.max(window.afterSnapshotMaxMs, durationMs);
  }
}

function addNodeLatency(
  windows: Map<number, LatencyWindow>,
  brokerId: number,
  durationMs: number,
): void {
  const window = windows.get(brokerId) ?? emptyLatencyWindow();
  addLatency(window, durationMs);
  windows.set(brokerId, window);
}

function snapshotLatencyWindow(window: LatencyWindow): () => void {
  const count = window.count;
  const totalMs = window.totalMs;
  window.afterSnapshotMaxMs = 0;
  let committed = false;
  return () => {
    if (committed) {
      return;
    }
    committed = true;
    window.count -= count;
    window.totalMs = Math.max(0, window.totalMs - totalMs);
    window.maxMs = window.afterSnapshotMaxMs ?? 0;
    delete window.afterSnapshotMaxMs;
  };
}

function pruneConnectionCreationEvents(window: ConnectionCreationWindow, nowMs: number): void {
  const cutoffMs = nowMs - connectionCreationRateWindowMs;
  while (window.eventHead < window.eventTimesMs.length &&
    window.eventTimesMs[window.eventHead]! <= cutoffMs) {
    window.eventHead += 1;
  }
  if (window.eventHead > 128 && window.eventHead * 2 >= window.eventTimesMs.length) {
    window.eventTimesMs = window.eventTimesMs.slice(window.eventHead);
    window.eventHead = 0;
  }
}

function validateTimeout(timeoutMs: number): void {
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka client telemetry timeout must be a non-negative INT32');
  }
}

function isFatalTelemetryError(errorCode: number): boolean {
  return errorCode === invalidRequest || errorCode === invalidRecord || errorCode === unsupportedVersion;
}

function unixTimeNs(): bigint {
  return BigInt(Date.now()) * 1_000_000n;
}

function encodeMetricsData(samples: readonly EncodedMetricSample[], deltaTemporality: boolean): Uint8Array {
  const metricsData: Uint8Array[] = [];
  for (const sample of samples) {
    const point = encodeNumberDataPoint(sample);
    const metricFields: Uint8Array[] = [
      encodeStringField(1, sample.name),
      ...(sample.description ? [encodeStringField(2, sample.description)] : []),
      ...(sample.unit ? [encodeStringField(3, sample.unit)] : []),
    ];
    if (sample.type === 'counter') {
      const sum = concat([
        encodeBytesField(1, point),
        encodeVarintField(2, deltaTemporality ? 1 : 2),
        encodeVarintField(3, 1),
      ]);
      metricFields.push(encodeBytesField(7, sum));
    } else {
      metricFields.push(encodeBytesField(5, encodeBytesField(1, point)));
    }
    const scopeMetrics = encodeBytesField(2, concat(metricFields));
    const resourceMetrics = concat([
      encodeBytesField(1, new Uint8Array()),
      encodeBytesField(2, scopeMetrics),
    ]);
    metricsData.push(encodeBytesField(1, resourceMetrics));
  }
  return concat(metricsData);
}

function encodeNumberDataPoint(sample: EncodedMetricSample): Uint8Array {
  const fields: Uint8Array[] = [];
  if (sample.startTimeNs !== undefined) {
    fields.push(encodeFixed64Field(2, sample.startTimeNs));
  }
  fields.push(encodeFixed64Field(3, sample.endTimeNs));
  fields.push(encodeDoubleField(4, sample.value));
  for (const [key, value] of Object.entries(sample.attributes).sort(([left], [right]) => left.localeCompare(right))) {
    fields.push(encodeBytesField(7, encodeKeyValue(key, value)));
  }
  return concat(fields);
}

function encodeKeyValue(key: string, value: string | number | boolean): Uint8Array {
  let anyValue: Uint8Array;
  if (typeof value === 'string') {
    anyValue = encodeStringField(1, value);
  } else if (typeof value === 'boolean') {
    anyValue = encodeVarintField(2, value ? 1 : 0);
  } else if (Number.isSafeInteger(value)) {
    anyValue = encodeVarintField(3, BigInt(value));
  } else {
    anyValue = encodeDoubleField(4, value);
  }
  return concat([encodeStringField(1, key), encodeBytesField(2, anyValue)]);
}

function encodeStringField(fieldNumber: number, value: string): Uint8Array {
  return encodeBytesField(fieldNumber, new TextEncoder().encode(value));
}

function encodeBytesField(fieldNumber: number, value: Uint8Array): Uint8Array {
  return concat([encodeVarint(BigInt(fieldNumber * 8 + 2)), encodeVarint(BigInt(value.byteLength)), value]);
}

function encodeVarintField(fieldNumber: number, value: number | bigint): Uint8Array {
  return concat([encodeVarint(BigInt(fieldNumber * 8)), encodeVarint(BigInt(value))]);
}

function encodeFixed64Field(fieldNumber: number, value: bigint): Uint8Array {
  const result = new Uint8Array(9);
  result[0] = fieldNumber * 8 + 1;
  new DataView(result.buffer).setBigUint64(1, BigInt.asUintN(64, value), true);
  return result;
}

function encodeDoubleField(fieldNumber: number, value: number): Uint8Array {
  const result = new Uint8Array(9);
  result[0] = fieldNumber * 8 + 1;
  new DataView(result.buffer).setFloat64(1, value, true);
  return result;
}

function encodeVarint(value: bigint): Uint8Array {
  let remaining = BigInt.asUintN(64, value);
  const bytes: number[] = [];
  while (remaining > 0x7fn) {
    bytes.push(Number((remaining & 0x7fn) | 0x80n));
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Uint8Array.from(bytes);
}

function concat(values: readonly Uint8Array[]): Uint8Array {
  const length = values.reduce((total, value) => total + value.byteLength, 0);
  const result = new Uint8Array(length);
  let offset = 0;
  for (const value of values) {
    result.set(value, offset);
    offset += value.byteLength;
  }
  return result;
}
