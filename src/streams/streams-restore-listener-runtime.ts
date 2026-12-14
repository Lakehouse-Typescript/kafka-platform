import { KafkaProtocolError } from '../errors.js';
import type { KafkaStreamsTaskId } from './streams-task-id.js';
import type { KafkaStreamsTopicPartition } from './streams-metadata.js';

export type KafkaStreamsStandbyUpdateSuspendReason = 'MIGRATED' | 'PROMOTED';

export interface KafkaStreamsStateRestoreListener {
  onRestoreStart(
    topicPartition: KafkaStreamsTopicPartition,
    storeName: string,
    startingOffset: bigint,
    endingOffset: bigint,
  ): void;
  onBatchRestored(
    topicPartition: KafkaStreamsTopicPartition,
    storeName: string,
    batchEndOffset: bigint,
    numRestored: bigint,
  ): void;
  onRestoreEnd(topicPartition: KafkaStreamsTopicPartition, storeName: string, totalRestored: bigint): void;
  onRestoreSuspended?(
    topicPartition: KafkaStreamsTopicPartition,
    storeName: string,
    totalRestored: bigint,
  ): void;
}

export interface KafkaStreamsStandbyUpdateListener {
  onUpdateStart(topicPartition: KafkaStreamsTopicPartition, storeName: string, startingOffset: bigint): void;
  onBatchLoaded(
    topicPartition: KafkaStreamsTopicPartition,
    storeName: string,
    taskId: KafkaStreamsTaskId,
    batchEndOffset: bigint,
    batchSize: bigint,
    currentEndOffset: bigint,
  ): void;
  onUpdateSuspended(
    topicPartition: KafkaStreamsTopicPartition,
    storeName: string,
    storeOffset: bigint,
    currentEndOffset: bigint,
    reason: KafkaStreamsStandbyUpdateSuspendReason,
  ): void;
}

interface KafkaStreamsRestoreProgress {
  readonly topicPartition: KafkaStreamsTopicPartition;
  readonly storeName: string;
  totalRestored: bigint;
}

interface KafkaStreamsStandbyUpdateProgress {
  readonly topicPartition: KafkaStreamsTopicPartition;
  readonly storeName: string;
  readonly taskId: KafkaStreamsTaskId;
  storeOffset: bigint;
  currentEndOffset: bigint;
}

export class KafkaStreamsRestoreListenerRuntime {
  private stateRestoreListener: KafkaStreamsStateRestoreListener | undefined;
  private standbyUpdateListener: KafkaStreamsStandbyUpdateListener | undefined;
  private readonly restoreProgress = new Map<string, KafkaStreamsRestoreProgress>();
  private readonly standbyProgress = new Map<string, KafkaStreamsStandbyUpdateProgress>();

  setStateRestoreListener(listener: KafkaStreamsStateRestoreListener): void {
    assertListenerMethods(listener, ['onRestoreStart', 'onBatchRestored', 'onRestoreEnd'], 'state restore');
    this.stateRestoreListener = listener;
  }

  setStandbyUpdateListener(listener: KafkaStreamsStandbyUpdateListener): void {
    assertListenerMethods(
      listener,
      ['onUpdateStart', 'onBatchLoaded', 'onUpdateSuspended'],
      'standby update',
    );
    this.standbyUpdateListener = listener;
  }

  startRestore(
    topicPartition: KafkaStreamsTopicPartition,
    storeName: string,
    startingOffset: bigint,
    endingOffset: bigint,
  ): void {
    const listener = this.stateRestoreListener;
    if (listener === undefined) {
      return;
    }
    this.invoke('state restore', topicPartition, storeName, () => {
      listener.onRestoreStart(topicPartition, storeName, startingOffset, endingOffset);
    });
    this.restoreProgress.set(restoreKey(topicPartition, storeName), {
      topicPartition,
      storeName,
      totalRestored: 0n,
    });
  }

  restoreBatch(
    topicPartition: KafkaStreamsTopicPartition,
    storeName: string,
    batchEndOffset: bigint,
    numRestored: bigint,
  ): void {
    const listener = this.stateRestoreListener;
    const key = restoreKey(topicPartition, storeName);
    const progress = this.restoreProgress.get(key);
    if (listener === undefined || progress === undefined) {
      return;
    }
    this.invoke('state restore', topicPartition, storeName, () => {
      listener.onBatchRestored(topicPartition, storeName, batchEndOffset, numRestored);
    });
    progress.totalRestored += numRestored;
  }

  finishRestore(topicPartition: KafkaStreamsTopicPartition, storeName: string): void {
    const listener = this.stateRestoreListener;
    const key = restoreKey(topicPartition, storeName);
    const progress = this.restoreProgress.get(key);
    if (listener === undefined || progress === undefined) {
      return;
    }
    this.restoreProgress.delete(key);
    this.invoke('state restore', topicPartition, storeName, () => {
      listener.onRestoreEnd(topicPartition, storeName, progress.totalRestored);
    });
  }

  suspendRestore(topicPartition: KafkaStreamsTopicPartition, storeName: string): void {
    const key = restoreKey(topicPartition, storeName);
    const progress = this.restoreProgress.get(key);
    if (progress === undefined) {
      return;
    }
    this.restoreProgress.delete(key);
    const listener = this.stateRestoreListener;
    if (listener?.onRestoreSuspended === undefined) {
      return;
    }
    this.invoke('state restore', topicPartition, storeName, () => {
      listener.onRestoreSuspended?.(topicPartition, storeName, progress.totalRestored);
    });
  }

  startStandbyUpdate(
    topicPartition: KafkaStreamsTopicPartition,
    storeName: string,
    taskId: KafkaStreamsTaskId,
    startingOffset: bigint,
    currentEndOffset: bigint,
  ): void {
    const listener = this.standbyUpdateListener;
    if (listener === undefined) {
      return;
    }
    const key = standbyKey(taskId, storeName);
    const previous = this.standbyProgress.get(key);
    if (previous !== undefined) {
      previous.currentEndOffset = currentEndOffset;
      return;
    }
    this.invoke('standby update', topicPartition, storeName, () => {
      listener.onUpdateStart(topicPartition, storeName, startingOffset);
    });
    this.standbyProgress.set(key, {
      topicPartition,
      storeName,
      taskId,
      storeOffset: startingOffset - 1n,
      currentEndOffset,
    });
  }

  standbyBatch(
    topicPartition: KafkaStreamsTopicPartition,
    storeName: string,
    taskId: KafkaStreamsTaskId,
    batchEndOffset: bigint,
    batchSize: bigint,
    currentEndOffset: bigint,
  ): void {
    const listener = this.standbyUpdateListener;
    const progress = this.standbyProgress.get(standbyKey(taskId, storeName));
    if (listener === undefined || progress === undefined) {
      return;
    }
    this.invoke('standby update', topicPartition, storeName, () => {
      listener.onBatchLoaded(topicPartition, storeName, taskId, batchEndOffset, batchSize, currentEndOffset);
    });
    progress.storeOffset = batchEndOffset;
    progress.currentEndOffset = currentEndOffset;
  }

  updateStandbyEndOffset(storeName: string, taskId: KafkaStreamsTaskId, currentEndOffset: bigint): void {
    const progress = this.standbyProgress.get(standbyKey(taskId, storeName));
    if (progress !== undefined) {
      progress.currentEndOffset = currentEndOffset;
    }
  }

  suspendStandbyUpdates(
    activeTaskIds: ReadonlySet<string>,
    inactiveTaskIds: ReadonlySet<string>,
    storeName?: string,
  ): void {
    for (const [key, progress] of this.standbyProgress) {
      if (storeName !== undefined && progress.storeName !== storeName) {
        continue;
      }
      const taskId = progress.taskId.toString();
      if (activeTaskIds.has(taskId)) {
        this.suspendStandbyUpdate(key, progress, 'PROMOTED');
      } else if (!inactiveTaskIds.has(taskId)) {
        this.suspendStandbyUpdate(key, progress, 'MIGRATED');
      }
    }
  }

  suspendAllStandbyUpdates(): void {
    for (const [key, progress] of this.standbyProgress) {
      this.suspendStandbyUpdate(key, progress, 'MIGRATED');
    }
  }

  private suspendStandbyUpdate(
    key: string,
    progress: KafkaStreamsStandbyUpdateProgress,
    reason: KafkaStreamsStandbyUpdateSuspendReason,
  ): void {
    this.standbyProgress.delete(key);
    const listener = this.standbyUpdateListener;
    if (listener === undefined) {
      return;
    }
    this.invoke('standby update', progress.topicPartition, progress.storeName, () => {
      listener.onUpdateSuspended(
        progress.topicPartition,
        progress.storeName,
        progress.storeOffset,
        progress.currentEndOffset,
        reason,
      );
    });
  }

  private invoke(
    listenerName: string,
    topicPartition: KafkaStreamsTopicPartition,
    storeName: string,
    callback: () => void,
  ): void {
    try {
      callback();
    } catch (cause) {
      throw new KafkaProtocolError(
        `Kafka Streams ${listenerName} listener failed for store ${storeName} at ` +
          `${topicPartition.topic}[${topicPartition.partition}]`,
        { cause },
      );
    }
  }
}

function assertListenerMethods(
  listener: unknown,
  methods: readonly string[],
  listenerName: string,
): asserts listener is Record<string, unknown> {
  if (typeof listener !== 'object' || listener === null || Array.isArray(listener)) {
    throw new KafkaProtocolError(`Kafka Streams ${listenerName} listener must be an object`);
  }
  for (const method of methods) {
    if (typeof (listener as Record<string, unknown>)[method] !== 'function') {
      throw new KafkaProtocolError(`Kafka Streams ${listenerName} listener must implement ${method}()`);
    }
  }
}

function restoreKey(topicPartition: KafkaStreamsTopicPartition, storeName: string): string {
  return JSON.stringify([topicPartition.topic, topicPartition.partition, storeName]);
}

function standbyKey(taskId: KafkaStreamsTaskId, storeName: string): string {
  return JSON.stringify([taskId.toString(), storeName]);
}
