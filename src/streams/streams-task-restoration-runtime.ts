import type { KafkaConsumer, KafkaConsumerPartition } from '../client/kafka-consumer.js';
import { KafkaProtocolError } from '../errors.js';
import { emitKafkaLog, type KafkaLogHandler } from '../observability.js';
import {
  prepareKafkaStreamsLocalStateStoreRestore,
  restoreKafkaStreamsStateStore,
  type KafkaStreamsLocalStateStoreResumePoint,
  type KafkaStreamsLocalStateStoreRestorePlan,
} from './streams-local-state-store.js';
import { stateStoreTopicName } from './streams-runtime-utils.js';
import {
  kafkaStreamsStateStorePartitions,
  kafkaStreamsStateStoreTaskIds,
  type KafkaStreamsTaskOffsetRuntimeOptions,
} from './streams-task-offsets-runtime.js';
import type { KafkaStreamsWindowJoinStoredValue } from './streams-window-join-runtime.js';
import type { KafkaStreamsRestoreListenerRuntime } from './streams-restore-listener-runtime.js';
import type { KafkaStreamsTaskId } from './streams-task-id.js';
import type { KafkaStreamsStateStore } from './streams-types.js';

export interface KafkaStreamsInactiveTaskRestoreOptions extends KafkaStreamsTaskOffsetRuntimeOptions {
  readonly stateDirectory: string;
  readonly topicIds: ReadonlyMap<string, string | null>;
  readonly stateStoreSnapshotOffsets: Map<string, Map<number, bigint>>;
  readonly stateValues: Map<string, Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>>;
  readonly consumer: KafkaConsumer | undefined;
  readonly onLog: KafkaLogHandler | undefined;
  readonly restoreListeners: KafkaStreamsRestoreListenerRuntime;
  readonly onTaskUpdateBatch?: (taskId: string, recordCount: bigint) => void;
}

export interface KafkaStreamsStateStoreRestoreWithLoggingOptions {
  readonly stateDirectory: string;
  readonly applicationId: string;
  readonly stateStores: readonly KafkaStreamsStateStore[];
  readonly topicIds: ReadonlyMap<string, string | null>;
  readonly stateValues: Map<string, Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>>;
  readonly stateStoreChangelogOffsets: Map<string, Map<number, bigint>>;
  readonly stateStoreSnapshotOffsets: Map<string, Map<number, bigint>>;
  readonly consumer: KafkaConsumer | undefined;
  readonly restoreListeners: KafkaStreamsRestoreListenerRuntime;
  readonly onLog: KafkaLogHandler | undefined;
  readonly stateStore: KafkaStreamsStateStore;
  readonly partitions: readonly KafkaConsumerPartition[];
  readonly signal: AbortSignal;
  readonly resumeState?: ReadonlyMap<number, KafkaStreamsLocalStateStoreResumePoint>;
  readonly restorePlan?: KafkaStreamsLocalStateStoreRestorePlan;
  readonly activeTaskPartitions?: ReadonlySet<number>;
  readonly activeTaskIds?: ReadonlyMap<number, KafkaStreamsTaskId>;
  readonly standbyTaskIds?: ReadonlyMap<number, KafkaStreamsTaskId>;
  readonly onTaskRestoreBatch?: (taskId: string, recordCount: bigint) => void;
  readonly onTaskRestoreOffsetProgress?: (taskId: string, offsetSlotsDelta: bigint) => void;
  readonly onTaskUpdateBatch?: (taskId: string, recordCount: bigint) => void;
}

export async function prepareKafkaStreamsStateStoreRestoreWithLogging(
  options: KafkaStreamsStateStoreRestoreWithLoggingOptions,
): Promise<KafkaStreamsLocalStateStoreRestorePlan> {
  const consumer = options.consumer;
  if (consumer === undefined) {
    throw new KafkaProtocolError('Kafka Streams state restore consumer is not available');
  }
  return prepareKafkaStreamsLocalStateStoreRestore({
    consumer,
    stateDirectory: options.stateDirectory,
    applicationId: options.applicationId,
    stateStore: options.stateStore,
    changelogTopicId: options.topicIds.get(options.stateStore.name) ?? null,
    partitions: options.partitions,
    ...(options.resumeState === undefined ? {} : { resumeState: options.resumeState }),
    signal: options.signal,
    onInvalidSnapshot: (partition, reason) => emitKafkaLog(options.onLog, {
      level: 'warn',
      component: 'client',
      loggerName: 'KafkaStreams',
      message: `Kafka Streams is restoring ${options.stateStore.name} partition ${partition} from its changelog: ${reason}`,
      cause: new KafkaProtocolError(reason),
    }),
  });
}

export async function restoreKafkaStreamsStateStoreWithLogging(
  options: KafkaStreamsStateStoreRestoreWithLoggingOptions,
): Promise<void> {
  await restoreKafkaStreamsStateStore({
    consumer: options.consumer,
    stateDirectory: options.stateDirectory,
    applicationId: options.applicationId,
    stateStores: options.stateStores,
    topicIds: options.topicIds,
    stateValues: options.stateValues,
    stateStoreChangelogOffsets: options.stateStoreChangelogOffsets,
    stateStoreSnapshotOffsets: options.stateStoreSnapshotOffsets,
    stateStore: options.stateStore,
    partitions: options.partitions,
    ...(options.resumeState === undefined ? {} : { resumeState: options.resumeState }),
    ...(options.restorePlan === undefined ? {} : { restorePlan: options.restorePlan }),
    ...(options.activeTaskPartitions === undefined ? {} : { activeTaskPartitions: options.activeTaskPartitions }),
    ...(options.activeTaskIds === undefined ? {} : { activeTaskIds: options.activeTaskIds }),
    ...(options.standbyTaskIds === undefined ? {} : { standbyTaskIds: options.standbyTaskIds }),
    ...(options.onTaskRestoreBatch === undefined ? {} : { onTaskRestoreBatch: options.onTaskRestoreBatch }),
    ...(options.onTaskRestoreOffsetProgress === undefined
      ? {}
      : { onTaskRestoreOffsetProgress: options.onTaskRestoreOffsetProgress }),
    ...(options.onTaskUpdateBatch === undefined ? {} : { onTaskUpdateBatch: options.onTaskUpdateBatch }),
    restoreListeners: options.restoreListeners,
    signal: options.signal,
    onSnapshotError: (cause) => emitKafkaLog(options.onLog, {
      level: 'warn',
      component: 'client',
      loggerName: 'KafkaStreams',
      message: `Kafka Streams could not write the local snapshot for ${options.stateStore.name}`,
      cause,
    }),
    onInvalidSnapshot: kafkaStreamsInvalidSnapshotLogger(options),
  });
}

function kafkaStreamsInvalidSnapshotLogger(
  options: KafkaStreamsStateStoreRestoreWithLoggingOptions,
): (partition: number, reason: string) => void {
  return (partition, reason) => emitKafkaLog(options.onLog, {
    level: 'warn',
    component: 'client',
    loggerName: 'KafkaStreams',
    message: `Kafka Streams is restoring ${options.stateStore.name} partition ${partition} from its changelog: ${reason}`,
    cause: new KafkaProtocolError(reason),
  });
}

export async function refreshKafkaStreamsInactiveTaskState(
  options: KafkaStreamsInactiveTaskRestoreOptions,
  signal: AbortSignal,
): Promise<void> {
  const membership = options.membership;
  if (membership === undefined) {
    return;
  }
  const inactiveTaskIds = new Set([...membership.standbyTasks, ...membership.warmupTasks]);
  if (inactiveTaskIds.size === 0) {
    return;
  }
  for (const stateStore of options.stateStores) {
    if (stateStore.loggingEnabled === false) {
      continue;
    }
    const taskPartitions = kafkaStreamsStateStorePartitions(
      options,
      stateStore.name,
      [],
      inactiveTaskIds,
    );
    if (taskPartitions.length === 0) {
      continue;
    }
    const valuesByPartition = options.stateValues.get(stateStore.name) ?? new Map();
    const offsetsByPartition = options.stateStoreChangelogOffsets.get(stateStore.name);
    const resumeState = new Map<number, KafkaStreamsLocalStateStoreResumePoint>();
    for (const partition of taskPartitions) {
      const nextOffset = offsetsByPartition?.get(partition);
      const values = valuesByPartition.get(partition);
      if (nextOffset !== undefined && values !== undefined) {
        resumeState.set(partition, { nextOffset, values: new Map(values) });
      }
    }
    await restoreKafkaStreamsStateStore({
      consumer: options.consumer,
      stateDirectory: options.stateDirectory,
      applicationId: options.applicationId,
      stateStores: options.stateStores,
      topicIds: options.topicIds,
      stateValues: options.stateValues,
      stateStoreChangelogOffsets: options.stateStoreChangelogOffsets,
      stateStoreSnapshotOffsets: options.stateStoreSnapshotOffsets,
      stateStore,
      partitions: taskPartitions.map((partition) => ({
        topic: stateStoreTopicName(options.applicationId, stateStore),
        partition,
      })),
      resumeState,
      activeTaskPartitions: new Set(),
      standbyTaskIds: kafkaStreamsStateStoreTaskIds(options, stateStore.name, inactiveTaskIds),
      ...(options.onTaskUpdateBatch === undefined ? {} : { onTaskUpdateBatch: options.onTaskUpdateBatch }),
      restoreListeners: options.restoreListeners,
      signal,
      onInvalidSnapshot: (partition, reason) => emitKafkaLog(options.onLog, {
        level: 'warn',
        component: 'client',
        loggerName: 'KafkaStreams',
        message: `Kafka Streams is restoring ${stateStore.name} partition ${partition} from its changelog: ${reason}`,
        cause: new KafkaProtocolError(reason),
      }),
      onSnapshotError: (cause) => emitKafkaLog(options.onLog, {
        level: 'warn',
        component: 'client',
        loggerName: 'KafkaStreams',
        message: `Kafka Streams could not write the local snapshot for ${stateStore.name}`,
        cause,
      }),
    });
  }
}
