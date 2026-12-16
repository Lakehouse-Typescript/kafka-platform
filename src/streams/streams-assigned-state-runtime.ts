import type { KafkaConsumer, KafkaConsumerPartition } from '../client/kafka-consumer.js';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaLogHandler } from '../observability.js';
import type { KafkaStreamsStateStore, KafkaStreamsTopologyBranch } from './streams-builder.js';
import type {
  KafkaStreamsLocalStateStoreRestorePlan,
  KafkaStreamsLocalStateStoreResumePoint,
} from './streams-local-state-store.js';
import type { KafkaStreamsStateStorePositionTracker } from './streams-query-runtime.js';
import type { KafkaStreamsRestoreListenerRuntime } from './streams-restore-listener-runtime.js';
import type { KafkaStreamsPatternBranch } from './streams-pattern.js';
import type { KafkaStreamsWindowJoinProcessor, KafkaStreamsWindowJoinStoredValue } from './streams-window-join-runtime.js';
import type { KafkaStreamsTaskAssignmentMembership } from './streams-group-runtime.js';
import {
  kafkaStreamsStateStorePartitions,
  kafkaStreamsStateStoreTaskIds,
  type KafkaStreamsTaskOffsetRuntimeOptions,
} from './streams-task-offsets-runtime.js';
import {
  refreshKafkaStreamsInactiveTaskState,
  prepareKafkaStreamsStateStoreRestoreWithLogging,
  restoreKafkaStreamsStateStoreWithLogging,
} from './streams-task-restoration-runtime.js';
import { offsetKey, stateStoreTopicName } from './streams-runtime-utils.js';
import type { KafkaStreamsTaskId } from './streams-task-id.js';

interface KafkaStreamsAssignedStateStoreRestorePlan {
  readonly stateStore: KafkaStreamsStateStore;
  readonly sourcePartitions: readonly number[];
  readonly taskPartitions: readonly number[];
  readonly inputPartitions: readonly KafkaConsumerPartition[];
  readonly canRestore: boolean;
  readonly resumeState: Map<number, KafkaStreamsLocalStateStoreResumePoint>;
  readonly activeTaskPartitions?: ReadonlySet<number>;
  readonly activeTaskIds?: ReadonlyMap<number, KafkaStreamsTaskId>;
  readonly standbyTaskIds?: ReadonlyMap<number, KafkaStreamsTaskId>;
  readonly restorePlan?: KafkaStreamsLocalStateStoreRestorePlan;
}

export interface KafkaStreamsAssignedStateRuntimeOptions {
  readonly applicationId: string;
  readonly stateStores: readonly KafkaStreamsStateStore[];
  readonly sourceTopicPatterns: readonly string[];
  readonly stateStoreSourceBranches: ReadonlyMap<string, readonly KafkaStreamsTopologyBranch[]>;
  readonly topicPatternBranches: readonly KafkaStreamsPatternBranch[];
  readonly consumer: KafkaConsumer;
  readonly getConsumer?: () => KafkaConsumer;
  readonly getAssignment?: () => readonly KafkaConsumerPartition[];
  readonly stateRestoreConsumer: KafkaConsumer | undefined;
  readonly stateDirectory: string;
  readonly topicIds: Map<string, string | null>;
  readonly stateValues: Map<string, Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>>;
  readonly stateStoreChangelogOffsets: Map<string, Map<number, bigint>>;
  readonly stateStoreSnapshotOffsets: Map<string, Map<number, bigint>>;
  readonly positionTracker: KafkaStreamsStateStorePositionTracker;
  readonly windowJoinProcessor: KafkaStreamsWindowJoinProcessor;
  readonly restoreListeners: KafkaStreamsRestoreListenerRuntime;
  readonly onLog: KafkaLogHandler | undefined;
  readonly isPaused: () => boolean;
  readonly getMembership: () => KafkaStreamsTaskAssignmentMembership | undefined;
  readonly taskOffsetRuntimeOptions: () => KafkaStreamsTaskOffsetRuntimeOptions;
  readonly onTaskRestoreBatch: (taskId: string, recordCount: bigint) => void;
  readonly onTaskRestoreOffsetProgress: (taskId: string, offsetSlotsDelta: bigint) => void;
  readonly onTaskUpdateBatch: (taskId: string, recordCount: bigint) => void;
  readonly physicalTopicName: (topicName: string) => string;
  readonly isStateStorePartitionAssigned: (storeName: string, partition: number) => boolean;
  readonly inputPartitionsForStateStore: (
    storeName: string,
    fallbackTopic: string,
  ) => readonly KafkaConsumerPartition[];
  readonly prepareStateStores: (signal: AbortSignal) => Promise<void>;
}

export class KafkaStreamsAssignedStateRuntime {
  private restoredStateAssignment = '';
  private lastStateRestoreMs = 0;
  private restoreFromChangelog = false;
  private readonly pendingUnloggedState = new Map<string, Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>>();

  constructor(private readonly options: KafkaStreamsAssignedStateRuntimeOptions) {}

  invalidateAssignment(): void {
    this.restoredStateAssignment = '';
  }

  discardUncommittedState(): void {
    this.restoreFromChangelog = true;
    // A classic consumer can briefly have no assignment while its replacement rejoins.
    // Keep committed local values for unlogged stores across that interval.
    for (const store of this.options.stateStores) {
      if (store.loggingEnabled !== false) {
        continue;
      }
      const partitions = this.options.stateValues.get(store.name);
      if (partitions !== undefined) {
        const saved = this.pendingUnloggedState.get(store.name) ?? new Map();
        for (const [partition, values] of partitions) {
          saved.set(partition, new Map(values));
        }
        this.pendingUnloggedState.set(store.name, saved);
      }
    }
    this.invalidateAssignment();
  }

  async restore(signal: AbortSignal): Promise<void> {
    const options = this.options;
    const consumer = options.getConsumer?.() ?? options.consumer;
    if (options.stateStores.length === 0 && options.sourceTopicPatterns.length === 0) {
      return;
    }
    const assignment = options.getAssignment?.() ?? consumer.assignment;
    const membership = options.getMembership();
    const taskOffsetRuntimeOptions = options.taskOffsetRuntimeOptions();
    const refreshInactiveTasks = !options.isPaused() && membership !== undefined &&
      (membership.standbyTasks.size > 0 || membership.warmupTasks.size > 0) &&
      Date.now() - this.lastStateRestoreMs >= membership.stateTaskOffsetIntervalMs;
    const signature = assignedStateSignature(
      options,
      taskOffsetRuntimeOptions,
      assignment,
      membership,
    );
    if (signature === this.restoredStateAssignment && !refreshInactiveTasks) {
      return;
    }
    if (signature === this.restoredStateAssignment && refreshInactiveTasks) {
      await refreshKafkaStreamsInactiveTaskState({
        ...taskOffsetRuntimeOptions,
        stateDirectory: options.stateDirectory,
        topicIds: options.topicIds,
        stateStoreSnapshotOffsets: options.stateStoreSnapshotOffsets,
        stateValues: options.stateValues,
        consumer: options.stateRestoreConsumer,
        onLog: options.onLog,
        restoreListeners: options.restoreListeners,
        onTaskUpdateBatch: options.onTaskUpdateBatch,
      }, signal);
      this.lastStateRestoreMs = Date.now();
      return;
    }
    if (signature !== this.restoredStateAssignment) {
      options.positionTracker.clearQueryablePartitions();
      await options.prepareStateStores(signal);
    }
    if (options.stateStores.length === 0) {
      this.setRestoredAssignment(signature);
      return;
    }
    const committedOffsets = assignment.length === 0
      ? []
      : await consumer.committed(assignment, { signal });
    const committedByPartition = new Map(committedOffsets.map(({ topic, partition, offset }) => [
      offsetKey(topic, partition),
      offset,
    ]));
    options.windowJoinProcessor.reset();
    const restorePlans = await this.prepareStateStoreRestorePlans(
      assignment,
      membership,
      taskOffsetRuntimeOptions,
      committedByPartition,
      signature,
      signal,
    );
    for (const plan of restorePlans) {
      await this.restoreStateStore(
        plan,
        taskOffsetRuntimeOptions,
        membership,
        signal,
      );
    }
    if (assignment.length > 0) {
      this.pendingUnloggedState.clear();
    }
    this.setRestoredAssignment(signature);
  }

  private async prepareStateStoreRestorePlans(
    assignment: readonly KafkaConsumerPartition[],
    membership: KafkaStreamsTaskAssignmentMembership | undefined,
    taskOffsetRuntimeOptions: KafkaStreamsTaskOffsetRuntimeOptions,
    committedByPartition: ReadonlyMap<string, bigint | null>,
    signature: string,
    signal: AbortSignal,
  ): Promise<KafkaStreamsAssignedStateStoreRestorePlan[]> {
    const plans: KafkaStreamsAssignedStateStoreRestorePlan[] = [];
    for (const stateStore of this.options.stateStores) {
      plans.push(await this.prepareStateStoreRestorePlan(
        stateStore,
        assignment,
        membership,
        taskOffsetRuntimeOptions,
        committedByPartition,
        signature,
        signal,
      ));
    }
    this.recordInitialRestoreOffsetSlots(plans);
    return plans;
  }

  private recordInitialRestoreOffsetSlots(plans: readonly KafkaStreamsAssignedStateStoreRestorePlan[]): void {
    const remainingOffsetSlotsByTask = new Map<string, bigint>();
    for (const plan of plans) {
      if (plan.restorePlan === undefined || plan.activeTaskIds === undefined) {
        continue;
      }
      const changelogTopic = stateStoreTopicName(this.options.applicationId, plan.stateStore);
      for (const [partition, taskId] of plan.activeTaskIds) {
        const target = plan.restorePlan.targets.get(offsetKey(changelogTopic, partition)) ?? 0n;
        const startOffset = plan.restorePlan.startOffsets.get(partition) ?? target;
        const remainingOffsetSlots = target > startOffset ? target - startOffset : 0n;
        const taskKey = taskId.toString();
        remainingOffsetSlotsByTask.set(
          taskKey,
          (remainingOffsetSlotsByTask.get(taskKey) ?? 0n) + remainingOffsetSlots,
        );
      }
    }
    for (const [taskId, remainingOffsetSlots] of remainingOffsetSlotsByTask) {
      this.options.onTaskRestoreOffsetProgress(taskId, remainingOffsetSlots);
    }
  }

  private async prepareStateStoreRestorePlan(
    stateStore: KafkaStreamsStateStore,
    assignment: readonly KafkaConsumerPartition[],
    membership: KafkaStreamsTaskAssignmentMembership | undefined,
    taskOffsetRuntimeOptions: KafkaStreamsTaskOffsetRuntimeOptions,
    committedByPartition: ReadonlyMap<string, bigint | null>,
    signature: string,
    signal: AbortSignal,
  ): Promise<KafkaStreamsAssignedStateStoreRestorePlan> {
    const options = this.options;
    const sourceTopic = options.physicalTopicName(stateStore.sourceTopic);
    const sourcePartitions = assignment
      .filter((partition) => partition.topic === sourceTopic &&
        options.isStateStorePartitionAssigned(stateStore.name, partition.partition))
      .map(({ partition }) => partition);
    const taskPartitions = kafkaStreamsStateStorePartitions(taskOffsetRuntimeOptions, stateStore.name, assignment);
    const inputPartitions = options.inputPartitionsForStateStore(stateStore.name, sourceTopic);
    const canRestore = stateStore.loggingEnabled !== false;
    options.positionTracker.initializeStore(
      stateStore.name,
      sourcePartitions,
      inputPartitions,
      committedByPartition,
      canRestore,
    );
    const resumeState = this.retainAssignedTaskState(stateStore.name, taskPartitions);
    this.suspendRevokedStandbyTasks(stateStore.name, membership, signature);
    const activeTaskPartitions = membership === undefined
      ? undefined
      : this.activeTaskPartitions(taskOffsetRuntimeOptions, stateStore.name, taskPartitions, membership);
    const activeTaskIds = membership === undefined
      ? undefined
      : kafkaStreamsStateStoreTaskIds(taskOffsetRuntimeOptions, stateStore.name, membership.activeTasks);
    const inactiveTaskIds = membership === undefined
      ? new Set<string>()
      : new Set([...membership.standbyTasks, ...membership.warmupTasks]);
    const standbyTaskIds = membership === undefined
      ? undefined
      : kafkaStreamsStateStoreTaskIds(taskOffsetRuntimeOptions, stateStore.name, inactiveTaskIds);
    const restorePlan = taskPartitions.length === 0 || !canRestore
      ? undefined
      : await prepareKafkaStreamsStateStoreRestoreWithLogging({
        stateDirectory: options.stateDirectory,
        applicationId: options.applicationId,
        stateStores: options.stateStores,
        topicIds: options.topicIds,
        stateValues: options.stateValues,
        stateStoreChangelogOffsets: options.stateStoreChangelogOffsets,
        stateStoreSnapshotOffsets: options.stateStoreSnapshotOffsets,
        consumer: options.stateRestoreConsumer,
        restoreListeners: options.restoreListeners,
        onLog: options.onLog,
        stateStore,
        partitions: taskPartitions.map((partition) => ({
          topic: stateStoreTopicName(options.applicationId, stateStore),
          partition,
        })),
        signal,
        resumeState,
        ...(activeTaskPartitions === undefined ? {} : { activeTaskPartitions }),
        ...(activeTaskIds === undefined ? {} : { activeTaskIds }),
        ...(standbyTaskIds === undefined ? {} : { standbyTaskIds }),
        onTaskRestoreBatch: options.onTaskRestoreBatch,
        onTaskRestoreOffsetProgress: options.onTaskRestoreOffsetProgress,
        onTaskUpdateBatch: options.onTaskUpdateBatch,
      });
    return {
      stateStore,
      sourcePartitions,
      taskPartitions,
      inputPartitions,
      canRestore,
      resumeState,
      ...(activeTaskPartitions === undefined ? {} : { activeTaskPartitions }),
      ...(activeTaskIds === undefined ? {} : { activeTaskIds }),
      ...(standbyTaskIds === undefined ? {} : { standbyTaskIds }),
      ...(restorePlan === undefined ? {} : { restorePlan }),
    };
  }

  private async restoreStateStore(
    plan: KafkaStreamsAssignedStateStoreRestorePlan,
    taskOffsetRuntimeOptions: KafkaStreamsTaskOffsetRuntimeOptions,
    membership: KafkaStreamsTaskAssignmentMembership | undefined,
    signal: AbortSignal,
  ): Promise<void> {
    const options = this.options;
    const stateStore = plan.stateStore;
    if (plan.taskPartitions.length > 0 && plan.canRestore) {
      if (plan.restorePlan === undefined) {
        throw new KafkaProtocolError(`Kafka Streams could not prepare restore offsets for ${stateStore.name}`);
      }
      await restoreKafkaStreamsStateStoreWithLogging({
        stateDirectory: options.stateDirectory,
        applicationId: options.applicationId,
        stateStores: options.stateStores,
        topicIds: options.topicIds,
        stateValues: options.stateValues,
        stateStoreChangelogOffsets: options.stateStoreChangelogOffsets,
        stateStoreSnapshotOffsets: options.stateStoreSnapshotOffsets,
        consumer: options.stateRestoreConsumer,
        restoreListeners: options.restoreListeners,
        onLog: options.onLog,
        stateStore,
        partitions: plan.taskPartitions.map((partition) => ({
          topic: stateStoreTopicName(options.applicationId, stateStore),
          partition,
        })),
        signal,
        resumeState: plan.resumeState,
        restorePlan: plan.restorePlan,
        ...(plan.activeTaskPartitions === undefined ? {} : { activeTaskPartitions: plan.activeTaskPartitions }),
        ...(plan.activeTaskIds === undefined ? {} : { activeTaskIds: plan.activeTaskIds }),
        ...(plan.standbyTaskIds === undefined ? {} : { standbyTaskIds: plan.standbyTaskIds }),
        onTaskRestoreBatch: options.onTaskRestoreBatch,
        onTaskRestoreOffsetProgress: options.onTaskRestoreOffsetProgress,
        onTaskUpdateBatch: options.onTaskUpdateBatch,
      });
    }
    const standbyPartitions = !plan.canRestore
      ? []
      : kafkaStreamsStateStorePartitions(taskOffsetRuntimeOptions, stateStore.name, [], membership?.standbyTasks);
    options.positionTracker.setQueryablePartitions(stateStore.name, plan.sourcePartitions, standbyPartitions);
  }

  private retainAssignedTaskState(
    storeName: string,
    taskPartitions: readonly number[],
  ): Map<number, KafkaStreamsLocalStateStoreResumePoint> {
    const options = this.options;
    const previousValues = options.stateValues.get(storeName) ??
      new Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>();
    const previousOffsets = options.stateStoreChangelogOffsets.get(storeName) ?? new Map<number, bigint>();
    const previousSnapshotOffsets = options.stateStoreSnapshotOffsets.get(storeName) ?? new Map<number, bigint>();
    const valuesByPartition = new Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>();
    const resumeState = new Map<number, KafkaStreamsLocalStateStoreResumePoint>();
    const changelogOffsets = new Map<number, bigint>();
    const snapshotOffsets = new Map<number, bigint>();
    const stateStore = options.stateStores.find(({ name }) => name === storeName);
    const discardMemory = this.restoreFromChangelog && stateStore?.loggingEnabled !== false;
    for (const partition of taskPartitions) {
      if (discardMemory) {
        continue;
      }
      const values = previousValues.get(partition);
      if (stateStore?.loggingEnabled === false) {
        valuesByPartition.set(partition, new Map(values ?? this.pendingUnloggedState.get(storeName)?.get(partition)));
        continue;
      }
      const nextOffset = previousOffsets.get(partition);
      if (values !== undefined && nextOffset !== undefined) {
        const copy = new Map(values);
        valuesByPartition.set(partition, copy);
        resumeState.set(partition, { nextOffset, values: new Map(copy) });
        changelogOffsets.set(partition, nextOffset);
      }
      const snapshotOffset = previousSnapshotOffsets.get(partition);
      if (snapshotOffset !== undefined) {
        snapshotOffsets.set(partition, snapshotOffset);
      }
    }
    options.stateValues.set(storeName, valuesByPartition);
    options.stateStoreChangelogOffsets.set(storeName, changelogOffsets);
    options.stateStoreSnapshotOffsets.set(storeName, snapshotOffsets);
    return resumeState;
  }

  private suspendRevokedStandbyTasks(
    storeName: string,
    membership: KafkaStreamsTaskAssignmentMembership | undefined,
    signature: string,
  ): void {
    if (signature === this.restoredStateAssignment) {
      return;
    }
    const inactiveTaskIds = membership === undefined
      ? new Set<string>()
      : new Set([...membership.standbyTasks, ...membership.warmupTasks]);
    this.options.restoreListeners.suspendStandbyUpdates(
      membership?.activeTasks ?? new Set(),
      inactiveTaskIds,
      storeName,
    );
  }

  private activeTaskPartitions(
    taskOffsetRuntimeOptions: KafkaStreamsTaskOffsetRuntimeOptions,
    storeName: string,
    taskPartitions: readonly number[],
    membership: KafkaStreamsTaskAssignmentMembership,
  ): ReadonlySet<number> {
    if (this.options.stateStoreSourceBranches.get(storeName) === undefined) {
      return new Set(taskPartitions);
    }
    return new Set(kafkaStreamsStateStoreTaskIds(
      taskOffsetRuntimeOptions,
      storeName,
      membership.activeTasks,
    ).keys());
  }

  private setRestoredAssignment(signature: string): void {
    this.restoredStateAssignment = signature;
    this.lastStateRestoreMs = Date.now();
    this.restoreFromChangelog = false;
  }
}

function assignedStateSignature(
  options: KafkaStreamsAssignedStateRuntimeOptions,
  taskOffsetRuntimeOptions: KafkaStreamsTaskOffsetRuntimeOptions,
  assignment: readonly KafkaConsumerPartition[],
  membership: KafkaStreamsTaskAssignmentMembership | undefined,
): string {
  const stateAssignment = options.stateStores.map((stateStore) => [
    stateStore.name,
    kafkaStreamsStateStorePartitions(taskOffsetRuntimeOptions, stateStore.name, assignment),
  ]);
  const patternAssignment = options.sourceTopicPatterns.length === 0
    ? null
    : assignment
      .map(({ topic, partition }) => ({ topic, partition }))
      .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition);
  return JSON.stringify({
    stateAssignment,
    patternAssignment,
    activeTasks: membership === undefined ? null : [...membership.activeTasks].sort(),
    standbyTasks: membership === undefined ? null : [...membership.standbyTasks].sort(),
    warmupTasks: membership === undefined ? null : [...membership.warmupTasks].sort(),
  });
}
