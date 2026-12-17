import { mkdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { KafkaProtocolError } from '../errors.js';
import { appendArray } from '../utils/array.js';
import type { KafkaConsumerRecord } from '../client/kafka-consumer.js';
import type { KafkaRecordHeader } from '../protocol/produce.js';
import type {
  KafkaStreamsCancellable,
  KafkaStreamsOperation,
  KafkaStreamsProcessorContext,
  KafkaStreamsPunctuationType,
  KafkaStreamsPunctuator,
  KafkaStreamsProcessorStateStore,
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
  KafkaStreamsStateStore,
  KafkaStreamsTopology,
} from './streams-types.js';
import type { KafkaStreamsGlobalStoreRuntime } from './streams-global-store-runtime.js';
import type { KafkaStreamsReadOnlyKeyValueStore } from './streams-table.js';
import type { KafkaStreamsSerde } from './serde.js';
import { KafkaStreamsTaskId } from './streams-task-id.js';
import type { KafkaStreamsMetrics } from './streams-metrics.js';
import type { KafkaStreamsTaskMetricsRuntime } from './streams-task-metrics-runtime.js';
import type {
  KafkaStreamsWindowJoinBatch,
  KafkaStreamsWindowJoinStoredValue,
} from './streams-window-join-runtime.js';
import { normalizeMappedRecord } from './streams-transform-runtime.js';
import {
  cloneKafkaRecordHeaders,
  cloneStateStoreValue,
  compareSerializedKeys,
  kafkaStreamsApplicationStateDirectory,
  stateKeyFromId,
  stateKeyId,
  stateStoreTopicName,
  timestampedValue,
} from './streams-runtime-utils.js';

type ProcessorOperation = Extract<KafkaStreamsOperation, { readonly kind: 'processor' }>;
type ProcessorState = Map<string, Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>>;
type OutputBatches = Map<string, KafkaStreamsWindowJoinBatch>;

/** @internal */
export interface KafkaStreamsProcessorBinding {
  readonly operation: ProcessorOperation;
  readonly subtopologyId: number;
  readonly sourceTopics: readonly string[];
}

export function resolveKafkaStreamsStateDirectory(value: unknown): string {
  if (value === undefined) {
    return resolve(tmpdir(), 'kafka-streams');
  }
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new KafkaProtocolError('Kafka Streams stateDir must be a non-empty path');
  }
  return resolve(value);
}

export function createKafkaStreamsProcessorBindings(
  topology: KafkaStreamsTopology,
  physicalTopicName: (name: string) => string,
  branchSubtopologyIds?: readonly number[],
): KafkaStreamsProcessorBinding[] {
  const bindings = new Map<ProcessorOperation, {
    operation: ProcessorOperation;
    subtopologyId: number;
    sourceTopics: Set<string>;
  }>();
  topology.branches.forEach((branch, subtopologyId) => {
    const taskSubtopologyId = branchSubtopologyIds?.[subtopologyId] ?? subtopologyId;
    const sourceTopics = branch.sourceTopics.map(physicalTopicName);
    for (const operation of branch.operations) {
      if (operation.kind !== 'processor') {
        continue;
      }
      const binding = bindings.get(operation);
      if (binding === undefined) {
        bindings.set(operation, { operation, subtopologyId: taskSubtopologyId, sourceTopics: new Set(sourceTopics) });
      } else {
        for (const topic of sourceTopics) {
          binding.sourceTopics.add(topic);
        }
      }
    }
  });
  return [...bindings.values()].map((binding) => ({
    operation: binding.operation,
    subtopologyId: binding.subtopologyId,
    sourceTopics: [...binding.sourceTopics],
  }));
}

const processorStreamTimeKey = '__kafka_platform_stream_time__';
const minimumTimestampMs = -(1n << 63n);
const maximumTimestampMs = (1n << 63n) - 1n;

export function validateKafkaStreamsApplicationId(applicationId: string): void {
  if (typeof applicationId !== 'string' || applicationId.trim().length === 0) {
    throw new KafkaProtocolError('Kafka Streams applicationId must be a non-empty string');
  }
}

export function validateKafkaStreamsProcessingGuarantee(value: string): void {
  if (value !== 'at_least_once' && value !== 'exactly_once_v2') {
    throw new KafkaProtocolError('Kafka Streams processingGuarantee must be at_least_once or exactly_once_v2');
  }
}

export function validateKafkaStreamsReplicationFactor(value: number, topicKind: string): void {
  if (!Number.isSafeInteger(value) || (value !== -1 && (value < 1 || value > 0x7fff))) {
    throw new KafkaProtocolError(`Kafka Streams ${topicKind} replication factor must be -1 or a positive INT16`);
  }
}

function freezeApplicationConfig(
  value: unknown,
  runtimeSettings: Readonly<Record<string, unknown>>,
): Readonly<Record<string, unknown>> {
  if (value === undefined) {
    return Object.freeze({ ...runtimeSettings });
  }
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new KafkaProtocolError('Kafka Streams applicationConfig must be a property record');
  }
  return Object.freeze({ ...(value as Readonly<Record<string, unknown>>), ...runtimeSettings });
}

interface RuntimeProcessor {
  init?(context: KafkaStreamsProcessorContext<unknown, unknown>): void | Promise<void>;
  process(record: KafkaStreamsRecord<unknown, unknown>): void | Promise<void>;
  close?(): void | Promise<void>;
}

interface ActiveRecord {
  source: KafkaConsumerRecord | undefined;
  message: KafkaStreamsRecord<unknown, unknown> | undefined;
  outputs: KafkaStreamsRecord<unknown, unknown>[] | undefined;
  outputBatches: OutputBatches | undefined;
  punctuationTimestamp: bigint | undefined;
  closed: boolean;
}

interface ProcessorInstance {
  readonly processor: RuntimeProcessor;
  readonly active: ActiveRecord;
  readonly punctuations: ScheduledPunctuation[];
  readonly taskId: KafkaStreamsTaskId;
  readonly stateDirectory: string;
  streamTimeMs: bigint | undefined;
  latestSource: KafkaConsumerRecord | undefined;
}

interface ScheduledPunctuation {
  readonly type: KafkaStreamsPunctuationType;
  readonly intervalMs: bigint;
  readonly punctuate: KafkaStreamsPunctuator;
  nextTimeMs: bigint;
  cancelled: boolean;
}

export interface KafkaStreamsProcessorPunctuationResult {
  readonly operation: ProcessorOperation;
  readonly partition: number;
  readonly source: KafkaConsumerRecord | undefined;
  readonly timestampMs: bigint;
  readonly records: readonly KafkaStreamsRecord<unknown, unknown>[];
}

export class KafkaStreamsProcessorRuntime {
  private readonly instances = new Map<ProcessorOperation, Map<number, ProcessorInstance>>();
  private readonly processorBindings: ReadonlyMap<ProcessorOperation, KafkaStreamsProcessorBinding>;
  private readonly processorOperations: readonly ProcessorOperation[];
  private readonly taskStreamTimeOperations: ReadonlyMap<number, ProcessorOperation>;
  private readonly streamTimes = new Map<string, bigint>();
  private readonly pendingStreamTimeResults: KafkaStreamsProcessorPunctuationResult[] = [];
  private assignmentSignature = '';
  private activeTaskIds: ReadonlySet<string> | undefined;
  private initializationPending = false;
  private currentSystemTimeMsValue = BigInt(Date.now());
  private readonly applicationConfig: Readonly<Record<string, unknown>>;

  constructor(
    private readonly applicationId: string,
    private readonly stateValues: ProcessorState,
    processorBindings: readonly KafkaStreamsProcessorBinding[],
    applicationConfig: Readonly<Record<string, unknown>> | undefined,
    runtimeSettings: Readonly<Record<string, unknown>>,
    private readonly stateDirectory: string,
    private readonly metrics: KafkaStreamsMetrics,
    private readonly globalStoreRuntime: KafkaStreamsGlobalStoreRuntime,
    private readonly isRunning: () => boolean,
    private readonly taskMetrics: KafkaStreamsTaskMetricsRuntime,
  ) {
    this.processorBindings = new Map(processorBindings.map((binding) => [binding.operation, binding]));
    this.processorOperations = processorBindings.map(({ operation }) => operation);
    const taskStreamTimeOperations = new Map<number, ProcessorOperation>();
    for (const binding of processorBindings) {
      if (binding.operation.streamTimeStores.length > 0 && !taskStreamTimeOperations.has(binding.subtopologyId)) {
        taskStreamTimeOperations.set(binding.subtopologyId, binding.operation);
      }
    }
    this.taskStreamTimeOperations = taskStreamTimeOperations;
    this.applicationConfig = freezeApplicationConfig(applicationConfig, runtimeSettings);
  }

  get needsInitialization(): boolean {
    return this.initializationPending && this.processorOperations.length > 0;
  }

  getTaskStreamTime(taskId: string): bigint | undefined {
    return this.streamTimes.get(taskId);
  }

  async syncAssignment(
    assignment: readonly { readonly topic: string; readonly partition: number }[],
    activeTaskIds?: ReadonlySet<string>,
  ): Promise<void> {
    const signature = JSON.stringify({
      assignment: [...assignment]
        .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition),
      activeTaskIds: activeTaskIds === undefined ? null : [...activeTaskIds].sort(),
    });
    if (signature === this.assignmentSignature) {
      return;
    }
    await this.closeInstances();
    this.assignmentSignature = signature;
    this.activeTaskIds = activeTaskIds === undefined ? undefined : new Set(activeTaskIds);
    this.initializationPending = assignment.length > 0 && this.processorOperations.some((operation) =>
      this.isOperationAssigned(operation, assignment));
    const assignedTasks = new Set<string>();
    for (const operation of this.processorOperations) {
      const binding = this.processorBindings.get(operation)!;
      const sourceTopics = new Set(binding.sourceTopics);
      for (const { topic, partition } of assignment) {
        const taskId = this.taskId(operation, partition).toString();
        if (sourceTopics.has(topic) && (this.activeTaskIds === undefined || this.activeTaskIds.has(taskId))) {
          assignedTasks.add(taskId);
        }
      }
    }
    for (const taskId of this.streamTimes.keys()) {
      if (!assignedTasks.has(taskId)) {
        this.streamTimes.delete(taskId);
      }
    }
  }

  updateSystemTime(timestampMs: bigint): void {
    this.currentSystemTimeMsValue = timestampMs;
  }

  hasDueWallClockPunctuation(
    timestampMs: bigint,
    assignment?: readonly { readonly topic: string; readonly partition: number }[],
  ): boolean {
    for (const [operation, byPartition] of this.instances) {
      for (const instance of byPartition.values()) {
        if (assignment !== undefined && !this.isOperationAssigned(operation, assignment, instance.taskId.partition)) {
          continue;
        }
        if (instance.punctuations.some((punctuation) =>
          !punctuation.cancelled && punctuation.type === 'wall_clock_time' &&
          timestampMs >= punctuation.nextTimeMs)) {
          return true;
        }
      }
    }
    return false;
  }

  async initializeAssigned(
    assignment: readonly { readonly topic: string; readonly partition: number }[],
    outputBatches: OutputBatches,
  ): Promise<void> {
    if (!this.initializationPending) {
      return;
    }
    for (const operation of this.processorOperations) {
      const sourceTopics = new Set(this.processorBindings.get(operation)!.sourceTopics);
      const partitions = [...new Set(assignment
        .filter(({ topic }) => sourceTopics.has(topic))
        .map(({ partition }) => partition)
        .filter((partition) => this.activeTaskIds === undefined ||
          this.activeTaskIds.has(this.taskId(operation, partition).toString())))].sort((left, right) => left - right);
      for (const partition of partitions) {
        const key = this.streamTimeKey(operation, partition);
        const restoredStreamTime = this.readRestoredStreamTime(operation, partition);
        if (restoredStreamTime === undefined) {
          this.streamTimes.delete(key);
        } else {
          this.streamTimes.set(key, restoredStreamTime);
        }
        await this.instanceFor(operation, partition, outputBatches);
      }
    }
    this.initializationPending = false;
  }

  advanceStreamTime(
    sourceTopic: string,
    partition: number,
    timestampMs: bigint,
    outputBatches: OutputBatches,
  ): void {
    for (const operation of this.processorOperations) {
      const binding = this.processorBindings.get(operation)!;
      if (!binding.sourceTopics.includes(sourceTopic) ||
        (this.activeTaskIds !== undefined &&
          !this.activeTaskIds.has(this.taskId(operation, partition).toString()))) {
        continue;
      }
      this.advanceOperationStreamTime(operation, partition, timestampMs, outputBatches);
    }
  }

  async process(
    operation: ProcessorOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    outputBatches: OutputBatches,
    threadIndex: number,
    hasRecordMetadata = true,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const instance = await this.instanceFor(operation, source.partition, outputBatches);
    const outputs: KafkaStreamsRecord<unknown, unknown>[] = [];
    for (const message of messages) {
      const streamTimeMs = instance.streamTimeMs ?? message.timestamp;
      if (hasRecordMetadata) {
        instance.latestSource = source;
      }
      const forwarded: KafkaStreamsRecord<unknown, unknown>[] = [];
      instance.active.source = hasRecordMetadata ? source : undefined;
      instance.active.message = message;
      instance.active.outputs = forwarded;
      instance.active.outputBatches = outputBatches;
      try {
        await instance.processor.process(message);
      } finally {
        instance.active.source = undefined;
        instance.active.message = undefined;
        instance.active.outputs = undefined;
        instance.active.outputBatches = undefined;
      }
      appendArray(outputs, forwarded);
      const punctuated = await this.punctuateDue(
        instance,
        'stream_time',
        streamTimeMs,
        outputBatches,
        threadIndex,
      );
      if (punctuated.length > 0) {
        this.pendingStreamTimeResults.push({
          operation,
          partition: source.partition,
          source: instance.latestSource,
          timestampMs: streamTimeMs,
          records: punctuated,
        });
      }
    }
    return outputs;
  }

  drainStreamTimePunctuations(
    partitionOrAssignment?: number | readonly { readonly topic: string; readonly partition: number }[],
  ): readonly KafkaStreamsProcessorPunctuationResult[] {
    if (partitionOrAssignment === undefined) {
      return this.pendingStreamTimeResults.splice(0);
    }
    const results: KafkaStreamsProcessorPunctuationResult[] = [];
    for (let index = this.pendingStreamTimeResults.length - 1; index >= 0; index -= 1) {
      const result = this.pendingStreamTimeResults[index]!;
      const assigned = typeof partitionOrAssignment === 'number'
        ? result.partition === partitionOrAssignment
        : this.isOperationAssigned(result.operation, partitionOrAssignment, result.partition);
      if (assigned) {
        results.unshift(result);
        this.pendingStreamTimeResults.splice(index, 1);
      }
    }
    return results;
  }

  async processPendingStreamTimePunctuations(
    processResult: (result: KafkaStreamsProcessorPunctuationResult) => void | Promise<void>,
    partitionOrAssignment?: number | readonly { readonly topic: string; readonly partition: number }[],
  ): Promise<void> {
    while (true) {
      const results = this.drainStreamTimePunctuations(partitionOrAssignment);
      if (results.length === 0) {
        return;
      }
      for (const result of results) {
        await processResult(result);
      }
    }
  }

  async punctuatePendingStreamTime(
    partition: number,
    source: KafkaConsumerRecord,
    outputBatches: OutputBatches,
    threadIndex: number,
  ): Promise<void> {
    for (const [operation, byPartition] of this.instances) {
      if (!this.processorBindings.get(operation)!.sourceTopics.includes(source.topic)) {
        continue;
      }
      const instance = byPartition.get(partition);
      if (instance === undefined || instance.streamTimeMs === undefined) {
        continue;
      }
      const timestampMs = instance.streamTimeMs;
      const records = await this.punctuateDue(instance, 'stream_time', timestampMs, outputBatches, threadIndex);
      if (records.length > 0) {
        this.pendingStreamTimeResults.push({
          operation,
          partition,
          source: instance.latestSource ?? source,
          timestampMs,
          records,
        });
      }
    }
  }

  private readRestoredStreamTime(operation: ProcessorOperation, partition: number): bigint | undefined {
    let latest: bigint | undefined;
    for (const stateStore of this.taskStreamTimeStores(operation)) {
      const values = this.stateValues.get(stateStore.name)?.get(partition);
      if (values === undefined) {
        continue;
      }
      const key = stateStore.keySerde.serialize(processorStreamTimeKey);
      if (key === null) {
        throw new KafkaProtocolError(
          `Kafka Streams processor time store ${stateStore.name} serialized its key to null`,
        );
      }
      const stored = values.get(stateKeyId(key));
      if (stored === undefined) {
        continue;
      }
      if (typeof stored.value !== 'bigint') {
        throw new KafkaProtocolError(`Kafka Streams processor time store ${stateStore.name} has invalid state`);
      }
      if (latest === undefined || stored.value > latest) {
        latest = stored.value;
      }
    }
    return latest;
  }

  private persistStreamTime(
    operation: ProcessorOperation,
    partition: number,
    timestampMs: bigint,
    outputBatches: OutputBatches,
  ): void {
    for (const stateStore of this.taskStreamTimeStores(operation)) {
      const values = this.stateValues.get(stateStore.name)?.get(partition);
      if (values === undefined) {
        continue;
      }
      const key = stateStore.keySerde.serialize(processorStreamTimeKey);
      if (key === null) {
        throw new KafkaProtocolError(
          `Kafka Streams processor time store ${stateStore.name} serialized its key to null`,
        );
      }
      const encodedValue = stateStore.valueSerde.serialize(timestampMs);
      if (encodedValue === null) {
        throw new KafkaProtocolError(
          `Kafka Streams processor time store ${stateStore.name} serialized its time to null`,
        );
      }
      values.set(stateKeyId(key), { value: timestampMs, timestamp: timestampMs });
      const topic = stateStoreTopicName(this.applicationId, stateStore);
      const batch = outputBatches.get(topic) ?? { topic, messages: [] };
      batch.messages.push({
        key: new Uint8Array(key),
        value: timestampedValue(encodedValue, timestampMs),
        timestamp: timestampMs,
        headers: [] as readonly KafkaRecordHeader[],
        partition,
      });
      outputBatches.set(topic, batch);
    }
  }

  async punctuateWallClock(
    timestampMs: bigint,
    outputBatches: OutputBatches,
    threadIndex: number,
    assignment?: readonly { readonly topic: string; readonly partition: number }[],
  ): Promise<readonly KafkaStreamsProcessorPunctuationResult[]> {
    this.updateSystemTime(timestampMs);
    const results: KafkaStreamsProcessorPunctuationResult[] = [];
    for (const [operation, byPartition] of this.instances) {
      for (const [partition, instance] of byPartition) {
        if (assignment !== undefined && !this.isOperationAssigned(operation, assignment, partition)) {
          continue;
        }
        const records = await this.punctuateDue(
          instance,
          'wall_clock_time',
          timestampMs,
          outputBatches,
          threadIndex,
        );
        if (records.length > 0) {
          results.push({ operation, partition, source: instance.latestSource, timestampMs, records });
        }
      }
    }
    return results;
  }

  async close(): Promise<void> {
    await this.closeInstances();
    this.pendingStreamTimeResults.length = 0;
  }

  private async instanceFor(
    operation: ProcessorOperation,
    partition: number,
    outputBatches: OutputBatches,
  ): Promise<ProcessorInstance> {
    let byPartition = this.instances.get(operation);
    if (byPartition === undefined) {
      byPartition = new Map();
      this.instances.set(operation, byPartition);
    }
    const existing = byPartition.get(partition);
    if (existing !== undefined) {
      return existing;
    }

    const taskId = this.taskId(operation, partition);
    const stateDirectory = this.stateDirectoryFor(taskId);
    await mkdir(stateDirectory, { recursive: true });

    const processor = operation.create() as RuntimeProcessor | null;
    if (processor === null || typeof processor !== 'object' || typeof processor.process !== 'function') {
      throw new KafkaProtocolError('Kafka Streams processor supplier must return an object with process()');
    }
    const active: ActiveRecord = {
      source: undefined,
      message: undefined,
      outputs: undefined,
      outputBatches,
      punctuationTimestamp: undefined,
      closed: false,
    };
    const instance: ProcessorInstance = {
      processor,
      active,
      punctuations: [],
      taskId,
      stateDirectory,
      streamTimeMs: this.streamTimes.get(taskId.toString()),
      latestSource: undefined,
    };
    const context = this.createContext(operation, partition, instance);
    try {
      await processor.init?.(context);
    } catch (cause) {
      active.outputBatches = undefined;
      try {
        await processor.close?.();
      } catch {}
      throw cause;
    }
    active.outputBatches = undefined;
    byPartition.set(partition, instance);
    return instance;
  }

  private taskId(operation: ProcessorOperation, partition: number): KafkaStreamsTaskId {
    const binding = this.processorBindings.get(operation);
    if (binding === undefined) {
      throw new KafkaProtocolError('Kafka Streams processor is missing its topology task binding');
    }
    return new KafkaStreamsTaskId(binding.subtopologyId, partition);
  }

  private isOperationAssigned(
    operation: ProcessorOperation,
    assignment: readonly { readonly topic: string; readonly partition: number }[],
    taskPartition?: number,
  ): boolean {
    const sourceTopics = new Set(this.processorBindings.get(operation)!.sourceTopics);
    return assignment.some(({ topic, partition }) => sourceTopics.has(topic) &&
      (taskPartition === undefined || partition === taskPartition) &&
      (this.activeTaskIds === undefined ||
        this.activeTaskIds.has(this.taskId(operation, partition).toString())));
  }

  private streamTimeKey(operation: ProcessorOperation, partition: number): string {
    return this.taskId(operation, partition).toString();
  }

  private taskStreamTimeStores(operation: ProcessorOperation): readonly KafkaStreamsStateStore[] {
    const binding = this.processorBindings.get(operation);
    return binding === undefined
      ? []
      : this.taskStreamTimeOperations.get(binding.subtopologyId)?.streamTimeStores ?? [];
  }

  private stateDirectoryFor(taskId: KafkaStreamsTaskId): string {
    return join(kafkaStreamsApplicationStateDirectory(this.stateDirectory, this.applicationId), taskId.toString());
  }

  private advanceOperationStreamTime(
    operation: ProcessorOperation,
    partition: number,
    timestampMs: bigint,
    outputBatches: OutputBatches,
  ): void {
    const key = this.streamTimeKey(operation, partition);
    const current = this.streamTimes.get(key);
    const next = current === undefined || timestampMs > current ? timestampMs : current;
    if (next !== current) {
      this.streamTimes.set(key, next);
      this.persistStreamTime(operation, partition, timestampMs, outputBatches);
    }
    for (const [candidate, byPartition] of this.instances) {
      if (this.taskId(candidate, partition).equals(this.taskId(operation, partition))) {
        const instance = byPartition.get(partition);
        if (instance !== undefined) {
          instance.streamTimeMs = next;
        }
      }
    }
  }

  private createContext(
    operation: ProcessorOperation,
    partition: number,
    instance: ProcessorInstance,
  ): KafkaStreamsProcessorContext<unknown, unknown> {
    const active = instance.active;
    const attachedStores = new Map(operation.stateStores.map((store) => [store.name, store]));
    const stores = new Map<string, KafkaStreamsProcessorStateStore<unknown, unknown>>();
    const globalStores = new Map<string, KafkaStreamsReadOnlyKeyValueStore<unknown, unknown>>();
    const schedule = (...args: unknown[]): KafkaStreamsCancellable => {
      if (active.closed) {
        throw new KafkaProtocolError('Kafka Streams processor cannot schedule punctuation after close');
      }
      let startTimeMs: bigint | undefined;
      let intervalMs: bigint;
      let type: KafkaStreamsPunctuationType;
      let punctuate: KafkaStreamsPunctuator;
      if (args.length === 3) {
        [intervalMs, type, punctuate] = args as [bigint, KafkaStreamsPunctuationType, KafkaStreamsPunctuator];
      } else if (args.length === 4) {
        [startTimeMs, intervalMs, type, punctuate] = args as [
          bigint,
          bigint,
          KafkaStreamsPunctuationType,
          KafkaStreamsPunctuator,
        ];
      } else {
        throw new KafkaProtocolError('Kafka Streams schedule requires an interval, type, and callback');
      }
      if (typeof intervalMs !== 'bigint' || intervalMs < 1n || intervalMs > maximumTimestampMs) {
        throw new KafkaProtocolError('Kafka Streams punctuation interval must fit a positive signed 64-bit value');
      }
      if (type !== 'stream_time' && type !== 'wall_clock_time') {
        throw new KafkaProtocolError('Kafka Streams punctuation type must be stream_time or wall_clock_time');
      }
      if (typeof punctuate !== 'function') {
        throw new KafkaProtocolError('Kafka Streams punctuation callback must be a function');
      }
      if (args.length === 4 && (typeof startTimeMs !== 'bigint' || startTimeMs < minimumTimestampMs ||
        startTimeMs > maximumTimestampMs)) {
        throw new KafkaProtocolError('Kafka Streams punctuation start time must fit a signed 64-bit value');
      }
      const currentTime = type === 'stream_time'
        ? instance.streamTimeMs ?? 0n
        : this.currentSystemTimeMsValue;
      const nextTimeMs = startTimeMs ?? currentTime + intervalMs;
      if (nextTimeMs < minimumTimestampMs || nextTimeMs > maximumTimestampMs) {
        throw new KafkaProtocolError('Kafka Streams punctuation time must fit a signed 64-bit value');
      }
      const punctuation: ScheduledPunctuation = {
        type,
        intervalMs,
        punctuate,
        nextTimeMs,
        cancelled: false,
      };
      instance.punctuations.push(punctuation);
      return Object.freeze({
        cancel: (): void => {
          if (punctuation.cancelled) {
            return;
          }
          punctuation.cancelled = true;
          const index = instance.punctuations.indexOf(punctuation);
          if (index >= 0) {
            instance.punctuations.splice(index, 1);
          }
        },
      });
    };
    return Object.freeze({
      applicationId: this.applicationId,
      taskId: (): KafkaStreamsTaskId => instance.taskId,
      stateDir: (): string => instance.stateDirectory,
      appConfigs: (): Readonly<Record<string, unknown>> => this.applicationConfig,
      appConfigsWithPrefix: (prefix: string): Readonly<Record<string, unknown>> => {
        if (typeof prefix !== 'string') {
          throw new KafkaProtocolError('Kafka Streams application config prefix must be a string');
        }
        const matching = Object.entries(this.applicationConfig)
          .filter(([name]) => name.startsWith(prefix))
          .map(([name, value]) => [name.slice(prefix.length), value]);
        return Object.freeze(Object.fromEntries(matching));
      },
      recordMetadata: (): KafkaStreamsRecordContext | null => {
        if (active.closed || active.punctuationTimestamp !== undefined) {
          return null;
        }
        if (active.message?.recordContext !== undefined) {
          return active.message.recordContext;
        }
        const source = active.source;
        return source === undefined ? null : {
          topic: source.topic,
          partition: source.partition,
          offset: source.offset,
          leaderEpoch: source.leaderEpoch,
        };
      },
      headers: (): readonly KafkaRecordHeader[] => cloneKafkaRecordHeaders(active.message?.headers ?? []),
      currentStreamTimeMs: (): bigint => instance.streamTimeMs ?? -1n,
      currentSystemTimeMs: (): bigint => this.currentSystemTimeMsValue,
      keySerde: <Key>(): KafkaStreamsSerde<Key> => operation.keySerde as KafkaStreamsSerde<Key>,
      valueSerde: <Value>(): KafkaStreamsSerde<Value> => operation.valueSerde as KafkaStreamsSerde<Value>,
      metrics: (): KafkaStreamsMetrics => this.metrics,
      getStateStore: <Key, Value>(name: string): KafkaStreamsProcessorStateStore<Key, Value> => {
        if (typeof name !== 'string' || name.length === 0) {
          throw new KafkaProtocolError('Kafka Streams processor state store name must be non-empty');
        }
        const existing = stores.get(name);
        if (existing !== undefined) {
          return existing as KafkaStreamsProcessorStateStore<Key, Value>;
        }
        const stateStore = attachedStores.get(name);
        if (stateStore === undefined) {
          throw new KafkaProtocolError(`Kafka Streams processor is not connected to state store ${name}`);
        }
        const store = this.createStateStore(stateStore, partition, active);
        stores.set(name, store as KafkaStreamsProcessorStateStore<unknown, unknown>);
        return store as KafkaStreamsProcessorStateStore<Key, Value>;
      },
      getGlobalStore: <Key, Value>(name: string): KafkaStreamsReadOnlyKeyValueStore<Key, Value> => {
        if (typeof name !== 'string' || name.length === 0) {
          throw new KafkaProtocolError('Kafka Streams global store name must be non-empty');
        }
        const existing = globalStores.get(name);
        if (existing !== undefined) {
          return existing as KafkaStreamsReadOnlyKeyValueStore<Key, Value>;
        }
        const store = this.globalStoreRuntime.store<Key, Value>(name, this.isRunning);
        globalStores.set(name, store as KafkaStreamsReadOnlyKeyValueStore<unknown, unknown>);
        return store;
      },
      schedule,
      commit: (): void => {
        // Poll batches commit after all processor and punctuation callbacks finish.
      },
      forward: (record: KafkaStreamsRecord<unknown, unknown>): void => {
        const message = active.message;
        const outputs = active.outputs;
        if (outputs === undefined || active.closed) {
          throw new KafkaProtocolError('Kafka Streams processor can forward records only while active');
        }
        const sourceContext = active.source === undefined ? undefined : {
          topic: active.source.topic,
          partition: active.source.partition,
          offset: active.source.offset,
          leaderEpoch: active.source.leaderEpoch,
        };
        const base = message ?? {
          key: null,
          value: null,
          timestamp: active.punctuationTimestamp ?? 0n,
          headers: [],
          ...(sourceContext === undefined ? {} : { recordContext: sourceContext }),
        };
        const mapped = normalizeMappedRecord(record, base);
        outputs.push(operation.fixedKey && message !== undefined ? { ...mapped, key: message.key } : mapped);
      },
    });
  }

  private async punctuateDue(
    instance: ProcessorInstance,
    type: KafkaStreamsPunctuationType,
    timestampMs: bigint,
    outputBatches: OutputBatches,
    threadIndex: number,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const due = [...instance.punctuations].filter((punctuation) =>
      !punctuation.cancelled && punctuation.type === type && timestampMs >= punctuation.nextTimeMs);
    const records: KafkaStreamsRecord<unknown, unknown>[] = [];
    for (const punctuation of due) {
      if (punctuation.cancelled) {
        continue;
      }
      const elapsedIntervals = (timestampMs - punctuation.nextTimeMs) / punctuation.intervalMs + 1n;
      punctuation.nextTimeMs += elapsedIntervals * punctuation.intervalMs;
      const forwarded: KafkaStreamsRecord<unknown, unknown>[] = [];
      instance.active.source = undefined;
      instance.active.message = undefined;
      instance.active.outputs = forwarded;
      instance.active.outputBatches = outputBatches;
      instance.active.punctuationTimestamp = instance.streamTimeMs ?? -1n;
      const startedAt = process.hrtime.bigint();
      try {
        await punctuation.punctuate(timestampMs);
      } finally {
        instance.active.source = undefined;
        instance.active.message = undefined;
        instance.active.outputs = undefined;
        instance.active.outputBatches = undefined;
        instance.active.punctuationTimestamp = undefined;
        this.taskMetrics.recordTaskPunctuation(
          threadIndex,
          instance.taskId.toString(),
          Number(process.hrtime.bigint() - startedAt),
        );
      }
      appendArray(records, forwarded);
    }
    instance.punctuations.splice(0, instance.punctuations.length,
      ...instance.punctuations.filter((punctuation) => !punctuation.cancelled));
    return records;
  }

  private createStateStore(
    stateStore: KafkaStreamsStateStore,
    partition: number,
    active: ActiveRecord,
  ): KafkaStreamsProcessorStateStore<unknown, unknown> {
    const getPartitionValues = (): Map<string, KafkaStreamsWindowJoinStoredValue> => {
      const values = this.stateValues.get(stateStore.name)?.get(partition);
      if (values === undefined) {
        throw new KafkaProtocolError(
          `Kafka Streams processor state store ${stateStore.name} is not restored for partition ${partition}`,
        );
      }
      return values;
    };
    const serializeKey = (key: unknown): Uint8Array => {
      if (key === null) {
        throw new KafkaProtocolError(`Kafka Streams processor state store ${stateStore.name} key must not be null`);
      }
      const encoded = stateStore.keySerde.serialize(key);
      if (encoded === null) {
        throw new KafkaProtocolError(
          `Kafka Streams processor state store ${stateStore.name} serialized a non-null key to null`,
        );
      }
      return new Uint8Array(encoded);
    };
    const cloneValue = (value: unknown): unknown => cloneStateStoreValue(stateStore, value);
    const currentHeaders = (): readonly KafkaRecordHeader[] =>
      stateStore.headersAware ? cloneKafkaRecordHeaders(active.message?.headers ?? []) : Object.freeze([]);
    const requireOutputBatches = (): OutputBatches => {
      const batches = active.outputBatches;
      if (batches === undefined) {
        throw new KafkaProtocolError('Kafka Streams processor state stores can be changed only while processing');
      }
      return batches;
    };
    const emitChange = (
      key: Uint8Array,
      value: Uint8Array | null,
      headers: readonly KafkaRecordHeader[] = Object.freeze([]),
    ): void => {
      const batches = requireOutputBatches();
      if (stateStore.loggingEnabled === false) {
        return;
      }
      const topic = stateStoreTopicName(this.applicationId, stateStore);
      const batch = batches.get(topic) ?? { topic, messages: [] };
      const timestamp = active.punctuationTimestamp ?? active.message?.timestamp ?? 0n;
      batch.messages.push({
        key,
        value: timestampedValue(value, timestamp),
        timestamp,
        headers: cloneKafkaRecordHeaders(headers),
        partition,
      });
      batches.set(topic, batch);
    };
    const entries = (): { key: unknown; value: unknown; serializedKey: Uint8Array }[] => {
      const result: { key: unknown; value: unknown; serializedKey: Uint8Array }[] = [];
      for (const [keyId, stored] of getPartitionValues()) {
        const serializedKey = stateKeyFromId(keyId);
        const key = stateStore.keySerde.deserialize(serializedKey);
        if (key === null || stored.value === null) {
          throw new KafkaProtocolError(`Kafka Streams processor state store ${stateStore.name} has invalid state`);
        }
        result.push({ key, value: cloneValue(stored.value), serializedKey });
      }
      return result.sort((left, right) => compareSerializedKeys(left.serializedKey, right.serializedKey));
    };
    const putValue = (
      key: unknown,
      value: unknown | null,
      headers: readonly KafkaRecordHeader[],
      requireHeaders: boolean,
    ): void => {
      requireOutputBatches();
      if (requireHeaders && !stateStore.headersAware) {
        throw new KafkaProtocolError(
          `Kafka Streams processor state store ${stateStore.name} is not headers-aware`,
        );
      }
      if (!Array.isArray(headers)) {
        throw new KafkaProtocolError('Kafka Streams processor state headers must be an array');
      }
      const storedHeaders = stateStore.headersAware ? cloneKafkaRecordHeaders(headers) : Object.freeze([]);
      const keyBytes = serializeKey(key);
      const keyId = stateKeyId(keyBytes);
      const values = getPartitionValues();
      if (value === null) {
        values.delete(keyId);
        emitChange(keyBytes, null);
        return;
      }
      const encodedValue = stateStore.valueSerde.serialize(value);
      if (encodedValue === null) {
        throw new KafkaProtocolError(
          `Kafka Streams processor state store ${stateStore.name} serialized a live value to null`,
        );
      }
      const timestamp = active.punctuationTimestamp ?? active.message?.timestamp ?? 0n;
      values.set(keyId, { value: cloneValue(value), timestamp, headers: storedHeaders });
      emitChange(keyBytes, encodedValue, storedHeaders);
    };
    return Object.freeze({
      get: (key: unknown): unknown | null => {
        const stored = getPartitionValues().get(stateKeyId(serializeKey(key)));
        return stored === undefined ? null : cloneValue(stored.value);
      },
      getWithHeaders: (key: unknown) => {
        if (!stateStore.headersAware) {
          throw new KafkaProtocolError(
            `Kafka Streams processor state store ${stateStore.name} is not headers-aware`,
          );
        }
        const stored = getPartitionValues().get(stateKeyId(serializeKey(key)));
        return stored === undefined
          ? null
          : Object.freeze({
            value: cloneValue(stored.value),
            timestamp: stored.timestamp,
            headers: cloneKafkaRecordHeaders(stored.headers ?? []),
          });
      },
      put: (key: unknown, value: unknown | null): void => {
        putValue(key, value, currentHeaders(), false);
      },
      putWithHeaders: (
        key: unknown,
        value: unknown | null,
        headers: readonly KafkaRecordHeader[],
      ): void => {
        putValue(key, value, headers, true);
      },
      delete: (key: unknown): unknown | null => {
        requireOutputBatches();
        const keyBytes = serializeKey(key);
        const keyId = stateKeyId(keyBytes);
        const values = getPartitionValues();
        const previous = values.get(keyId);
        values.delete(keyId);
        emitChange(keyBytes, null);
        return previous === undefined ? null : cloneValue(previous.value);
      },
      all: () => Object.freeze(entries().map(({ key, value }) => Object.freeze({ key, value }))),
      range: (from: unknown | null, to: unknown | null) => {
        const fromBytes = from === null ? null : serializeKey(from);
        const toBytes = to === null ? null : serializeKey(to);
        if (fromBytes !== null && toBytes !== null && compareSerializedKeys(fromBytes, toBytes) > 0) {
          return Object.freeze([]);
        }
        return Object.freeze(entries()
          .filter(({ serializedKey }) =>
            (fromBytes === null || compareSerializedKeys(serializedKey, fromBytes) >= 0) &&
            (toBytes === null || compareSerializedKeys(serializedKey, toBytes) <= 0))
          .map(({ key, value }) => Object.freeze({ key, value })));
      },
      approximateNumEntries: () => BigInt(getPartitionValues().size),
    });
  }

  private async closeInstances(): Promise<void> {
    let hasFailure = false;
    let failure: unknown;
    for (const byPartition of this.instances.values()) {
      for (const instance of byPartition.values()) {
        instance.active.closed = true;
        instance.punctuations.length = 0;
        try {
          await instance.processor.close?.();
        } catch (cause) {
          if (!hasFailure) {
            hasFailure = true;
            failure = cause;
          }
        }
      }
    }
    this.instances.clear();
    this.pendingStreamTimeResults.length = 0;
    if (hasFailure) {
      throw failure;
    }
  }
}
