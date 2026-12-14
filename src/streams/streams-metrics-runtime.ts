import {
  KafkaStreamsMetricName,
  type KafkaStreamsMetricsRegistry,
  type KafkaStreamsRecordingLevel,
  type KafkaStreamsSensor,
} from './streams-metrics.js';
import type { KafkaStreamsStateStore } from './streams-builder.js';
import type { KafkaStreamsStateStoreBuffer } from './streams-state-store-buffer.js';
import { KafkaProtocolError } from '../errors.js';
import type {
  KafkaStreamsThreadLatencyOperation,
  KafkaStreamsThreadRecordOperation,
  KafkaStreamsThreadState,
} from './streams-thread-runtime.js';

type KafkaStreamsClientState = 'created' | 'rebalancing' | 'running' | 'stopping' | 'stopped' | 'failed';

const stateValues: Readonly<Record<KafkaStreamsClientState, number>> = {
  created: 0,
  rebalancing: 1,
  running: 2,
  stopping: 3,
  stopped: 4,
  failed: 6,
};

const recordingLevelValues: Readonly<Record<KafkaStreamsRecordingLevel, number>> = {
  INFO: 0,
  DEBUG: 1,
  TRACE: 2,
};

const threadStateValues: Readonly<Record<KafkaStreamsThreadState, number>> = {
  CREATED: 0,
  STARTING: 1,
  PARTITIONS_REVOKED: 2,
  PARTITIONS_ASSIGNED: 3,
  RUNNING: 4,
  PENDING_SHUTDOWN: 5,
  DEAD: 6,
};

interface KafkaStreamsThreadMetricValues {
  readonly stateMetric: KafkaStreamsMetricName;
  readonly startTimeMetric: KafkaStreamsMetricName;
  readonly latencySensors: Readonly<Record<KafkaStreamsThreadLatencyOperation, KafkaStreamsSensor>>;
  readonly processRecordsRateSensor: KafkaStreamsSensor;
  readonly pollRecordCountsSensor: KafkaStreamsSensor;
  readonly processRecordCountsSensor: KafkaStreamsSensor;
  state: KafkaStreamsThreadState;
  startTimeMs: number;
}

export class KafkaStreamsClientMetricsRuntime {
  private failedStreamThreadCount = 0;
  private readonly clientState: KafkaStreamsMetricName;
  private readonly aliveStreamThreads: KafkaStreamsMetricName;
  private readonly failedStreamThreads: KafkaStreamsMetricName;
  private readonly recordingLevel: KafkaStreamsMetricName;
  private readonly threadMetricValues = new Map<number, KafkaStreamsThreadMetricValues>();
  private readonly activeThreadIndexes = new Set<number>();

  constructor(
    private readonly registry: KafkaStreamsMetricsRegistry,
    applicationId: string,
    private readonly clientId: string,
    private readonly getProcessId: () => string | undefined,
    private readonly getState: () => KafkaStreamsClientState,
    private readonly getLiveThreadCount: () => number,
    configuredRecordingLevel: KafkaStreamsRecordingLevel,
  ) {
    const clientTags = { 'client-id': clientId };
    this.clientState = new KafkaStreamsMetricName(
      'client-state', 'stream-metrics', 'The state of the Kafka Streams client as a number',
      { ...clientTags, 'application-id': applicationId },
    );
    this.aliveStreamThreads = new KafkaStreamsMetricName(
      'alive-stream-threads', 'stream-metrics', 'The current number of live stream threads', clientTags,
    );
    this.failedStreamThreads = new KafkaStreamsMetricName(
      'failed-stream-threads', 'stream-metrics',
      'The number of failed stream threads since the Kafka Streams client started', clientTags,
    );
    this.recordingLevel = new KafkaStreamsMetricName(
      'recording-level', 'stream-metrics',
      'The metric recording level as a number (0 = INFO, 1 = DEBUG, 2 = TRACE)', clientTags,
    );
    registry.addGaugeMetric(this.clientState, () => stateValues[this.getState()]);
    registry.addGaugeMetric(this.aliveStreamThreads, this.getLiveThreadCount);
    registry.addGaugeMetric(this.failedStreamThreads, () => this.failedStreamThreadCount);
    registry.addGaugeMetric(this.recordingLevel, () => recordingLevelValues[configuredRecordingLevel]);
  }

  recordState(): void {
    this.registry.recordGaugeMetric(this.clientState);
  }

  recordLiveThreads(): void {
    this.registry.recordGaugeMetric(this.aliveStreamThreads);
  }

  recordFailedThread(): void {
    this.failedStreamThreadCount += 1;
    this.registry.recordGaugeMetric(this.failedStreamThreads);
  }

  recordAll(): void {
    this.recordState();
    this.recordLiveThreads();
    this.registry.recordGaugeMetric(this.failedStreamThreads);
    this.registry.recordGaugeMetric(this.recordingLevel);
  }

  setThreadState(threadIndex: number, state: KafkaStreamsThreadState): void {
    let threadMetrics = this.threadMetricValues.get(threadIndex);
    if (threadMetrics === undefined) {
      threadMetrics = this.registerThreadMetrics(threadIndex, state);
    } else if (threadMetrics.state !== state) {
      threadMetrics.state = state;
      this.registry.recordGaugeMetric(threadMetrics.stateMetric);
      if (state === 'STARTING') {
        threadMetrics.startTimeMs = Date.now();
        this.registry.recordGaugeMetric(threadMetrics.startTimeMetric);
      }
    }
    if (state === 'DEAD') {
      this.activeThreadIndexes.delete(threadIndex);
    } else {
      this.activeThreadIndexes.add(threadIndex);
    }
  }

  setThreadStates(state: KafkaStreamsThreadState): void {
    for (const threadIndex of this.activeThreadIndexes) {
      this.setThreadState(threadIndex, state);
    }
  }

  recordThreadLatency(
    threadIndex: number,
    operation: KafkaStreamsThreadLatencyOperation,
    durationMs: number,
    eventCount = 1,
  ): void {
    if (!Number.isFinite(durationMs) || durationMs < 0) {
      throw new KafkaProtocolError('Kafka Streams thread latency must be a finite non-negative number');
    }
    if (!Number.isSafeInteger(eventCount) || eventCount < 0) {
      throw new KafkaProtocolError('Kafka Streams thread metric event counts must be non-negative safe integers');
    }
    const sensor = this.threadMetricValues.get(threadIndex)?.latencySensors[operation];
    const threadMetrics = this.threadMetricValues.get(threadIndex);
    if (sensor === undefined || threadMetrics === undefined) {
      throw new KafkaProtocolError(`Kafka Streams thread ${threadIndex + 1} metrics are not registered`);
    }
    sensor.record(durationMs);
    if (operation === 'process') {
      threadMetrics.processRecordsRateSensor.record(eventCount);
      threadMetrics.processRecordCountsSensor.record(eventCount);
    }
  }

  recordThreadRecords(
    threadIndex: number,
    operation: KafkaStreamsThreadRecordOperation,
    recordCount: number,
  ): void {
    if (!Number.isSafeInteger(recordCount) || recordCount < 0) {
      throw new KafkaProtocolError('Kafka Streams thread record counts must be non-negative safe integers');
    }
    const threadMetrics = this.threadMetricValues.get(threadIndex);
    if (threadMetrics === undefined) {
      throw new KafkaProtocolError(`Kafka Streams thread ${threadIndex + 1} metrics are not registered`);
    }
    const sensor = operation === 'poll'
      ? threadMetrics.pollRecordCountsSensor
      : threadMetrics.processRecordCountsSensor;
    sensor.record(recordCount);
  }

  async measureThreadOperation<Result>(
    threadIndex: number,
    operation: KafkaStreamsThreadLatencyOperation,
    action: () => Promise<Result>,
    eventCount = 1,
  ): Promise<Result> {
    const startedAtMs = Date.now();
    let completed = false;
    try {
      const result = await action();
      completed = true;
      return result;
    } finally {
      this.recordThreadLatency(
        threadIndex,
        operation,
        Date.now() - startedAtMs,
        operation === 'process' && !completed ? 0 : eventCount,
      );
    }
  }

  private registerThreadMetrics(threadIndex: number, state: KafkaStreamsThreadState): KafkaStreamsThreadMetricValues {
    const processId = this.getProcessId();
    if (processId === undefined) {
      throw new KafkaProtocolError('Kafka Streams thread metrics require an initialized process ID');
    }
    const threadId = `${this.clientId}-StreamThread-${threadIndex + 1}`;
    const stateMetric = new KafkaStreamsMetricName(
      'thread-state', 'stream-thread-metrics', 'The state of the Kafka Streams thread as a number',
      { 'thread-id': threadId, 'process-id': processId },
    );
    const startTimeMetric = new KafkaStreamsMetricName(
      'thread-start-time', 'stream-thread-metrics', 'The system timestamp in ms that the thread was started',
      { 'thread-id': threadId },
    );
    const latencySensors = {
      poll: this.registry.addLatencyRateTotalSensor('thread', threadId, 'poll', 'INFO'),
      process: this.registry.addLatencySensor('thread', threadId, 'process', 'INFO'),
      commit: this.registry.addLatencyRateTotalSensor('thread', threadId, 'commit', 'INFO'),
    };
    const processRecordsRateSensor = this.registry.addWeightedRateTotalSensor('thread', threadId, 'process', 'INFO');
    const pollRecordCountsSensor = this.registry.addAverageMaxSensor(
      'thread', threadId, 'poll-records', 'INFO', 'number of records polled within an iteration',
    );
    const processRecordCountsSensor = this.registry.addAverageMaxSensor(
      'thread', threadId, 'process-records', 'INFO', 'number of records processed within an iteration',
    );
    const threadMetrics = {
      stateMetric, startTimeMetric, latencySensors, processRecordsRateSensor,
      pollRecordCountsSensor, processRecordCountsSensor, state, startTimeMs: Date.now(),
    };
    this.threadMetricValues.set(threadIndex, threadMetrics);
    this.registry.addGaugeMetric(stateMetric, () => threadStateValues[threadMetrics.state]);
    this.registry.addGaugeMetric(startTimeMetric, () => threadMetrics.startTimeMs);
    this.registry.recordGaugeMetric(stateMetric);
    this.registry.recordGaugeMetric(startTimeMetric);
    return threadMetrics;
  }
}

export function registerKafkaStreamsStateStoreMetrics(
  registry: KafkaStreamsMetricsRegistry,
  applicationId: string,
  stateStores: readonly KafkaStreamsStateStore[],
  stateStoreBuffer: KafkaStreamsStateStoreBuffer,
): void {
  for (const stateStore of stateStores) {
    const metricName = new KafkaStreamsMetricName(
      'uncommitted-bytes', 'stream-state-metrics',
      'Approximate number of bytes in uncommitted state-store records',
      { 'application-id': applicationId, 'store-id': stateStore.name },
    );
    registry.addGaugeMetric(metricName, () => stateStoreBuffer.bytesForStore(stateStore.name));
    stateStoreBuffer.observeStoreBytes(stateStore.name, () => registry.recordGaugeMetric(metricName));
  }
}
