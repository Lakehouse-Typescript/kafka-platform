import type { KafkaClient } from '../client/kafka-client.js';
import type { KafkaConsumerPartition, KafkaConsumerRecord } from '../client/kafka-consumer.js';
import { offsetKey } from './streams-runtime-utils.js';
import type { KafkaStreamsAssignedStateRuntime } from './streams-assigned-state-runtime.js';
import type { KafkaStreamsGroupMembership } from './streams-group-runtime.js';
import type { KafkaStreamsProcessingControl } from './streams-processing-control.js';
import type { KafkaStreamsProcessorRuntime } from './streams-processor-runtime.js';
import { AsyncLocalStorage } from 'node:async_hooks';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { staleMemberEpoch } from '../protocol/error-codes.js';
import { validateKafkaStreamsPatternSourceAssignments } from './streams-pattern.js';
import { waitForKafkaStreamsGroupInterval } from './streams-group-runtime.js';
import { KafkaStreamsApplicationShutdownError, KafkaStreamsTaskMigrationError } from './streams-errors.js';

type KafkaStreamsConsumer = ReturnType<KafkaClient['consumer']>;

export type KafkaStreamsThreadState =
  | 'CREATED'
  | 'STARTING'
  | 'PARTITIONS_REVOKED'
  | 'PARTITIONS_ASSIGNED'
  | 'RUNNING'
  | 'PENDING_SHUTDOWN'
  | 'DEAD';

export type KafkaStreamsThreadLatencyOperation = 'poll' | 'process' | 'commit';
export type KafkaStreamsThreadRecordOperation = 'poll' | 'process';

interface KafkaStreamsWorkerTask {
  readonly controller: AbortController;
  readonly task: Promise<void>;
}

interface KafkaStreamsThreadRuntimeOptions {
  readonly consumers: readonly KafkaStreamsConsumer[];
  readonly getMembership: () => KafkaStreamsGroupMembership | undefined;
  readonly consumerAssignments: () => readonly KafkaConsumerPartition[];
  readonly applyGroupAssignment: (signal: AbortSignal) => Promise<boolean>;
  readonly processorRuntime: KafkaStreamsProcessorRuntime;
  readonly assignedStateRuntime: KafkaStreamsAssignedStateRuntime;
  readonly processingControl: KafkaStreamsProcessingControl;
  readonly topicPatternBranches: Parameters<typeof validateKafkaStreamsPatternSourceAssignments>[1];
  readonly internalPhysicalTopicNames: ReadonlySet<string>;
  readonly processBatch: (
    records: readonly KafkaConsumerRecord[],
    consumer: KafkaStreamsConsumer,
    threadIndex: number,
    assignment: readonly KafkaConsumerPartition[],
  ) => Promise<void>;
  readonly handleThreadException: (
    cause: unknown,
    threadIndex: number,
  ) => 'REPLACE_THREAD' | 'SHUTDOWN_CLIENT' | 'SHUTDOWN_APPLICATION';
  readonly replaceThread: (threadIndex: number) => Promise<KafkaStreamsConsumer>;
  readonly onWorkerCountChanged: (liveWorkerCount: number) => void;
  readonly recordThreadLatency: (
    threadIndex: number,
    operation: KafkaStreamsThreadLatencyOperation,
    durationMs: number,
  ) => void;
  readonly recordThreadRecords: (
    threadIndex: number,
    operation: KafkaStreamsThreadRecordOperation,
    recordCount: number,
  ) => void;
  readonly onThreadFailure: () => void;
  readonly onThreadStateChanged: (threadIndex: number, state: KafkaStreamsThreadState) => void;
  readonly onAssignmentUpdated: () => void;
  readonly onAssignmentRestoring: () => void;
  readonly onAssignmentRestored: () => void;
  readonly markReady: () => void;
}

export class KafkaStreamsThreadRuntime {
  private runtimeAssignmentSignature: string | undefined;
  private assignmentSyncTask: Promise<void> | undefined;
  private assignmentUpdating = false;
  private activeWorkerBatches = 0;
  private readonly assignmentGateWaiters: (() => void)[] = [];
  private readonly workerBatchIdleWaiters: (() => void)[] = [];
  private readonly unavailableWorkerThreads = new Set<number>();
  private fatalFailure: unknown;
  private hasFatalFailure = false;
  private rootController: AbortController | undefined;
  private readonly workerTasks = new Map<number, KafkaStreamsWorkerTask>();
  private readonly workerContext = new AsyncLocalStorage<number>();

  constructor(private readonly options: KafkaStreamsThreadRuntimeOptions) {}

  get isRunning(): boolean {
    return this.rootController !== undefined && !this.rootController.signal.aborted;
  }

  get currentWorkerThreadIndex(): number | undefined {
    return this.workerContext.getStore();
  }

  get liveWorkerCount(): number {
    return this.workerTasks.size - this.unavailableWorkerThreads.size;
  }

  async run(controller: AbortController): Promise<void> {
    this.rootController = controller;
    for (const [threadIndex, consumer] of this.options.consumers.entries()) {
      this.startWorker(consumer, threadIndex);
    }
    if (!controller.signal.aborted) {
      await new Promise<void>((resolve) => {
        controller.signal.addEventListener('abort', () => resolve(), { once: true });
      });
    }
    const workers = [...this.workerTasks.entries()];
    for (const [threadIndex, worker] of workers) {
      this.options.onThreadStateChanged(threadIndex, 'PENDING_SHUTDOWN');
      worker.controller.abort();
    }
    await Promise.allSettled(workers.map(([, { task }]) => task));
    this.rootController = undefined;
    if (this.hasFatalFailure) {
      throw this.fatalFailure;
    }
  }

  startWorker(consumer: KafkaStreamsConsumer, threadIndex: number): void {
    const controller = this.rootController;
    if (controller === undefined || controller.signal.aborted) {
      throw new KafkaProtocolError('Kafka Streams must be running before a stream thread can be added');
    }
    if (this.workerTasks.has(threadIndex)) {
      throw new KafkaProtocolError(`Kafka Streams thread ${threadIndex + 1} is already running`);
    }
    const workerController = new AbortController();
    const signal = AbortSignal.any([controller.signal, workerController.signal]);
    this.options.onThreadStateChanged(threadIndex, 'CREATED');
    this.options.onThreadStateChanged(threadIndex, 'STARTING');
    const task = this.runWorker(consumer, threadIndex, controller, signal)
      .catch((cause: unknown) => this.fail(cause, controller))
      .then(() => {
        if (this.workerTasks.get(threadIndex)?.controller === workerController) {
          this.options.onThreadStateChanged(threadIndex, 'DEAD');
          this.workerTasks.delete(threadIndex);
          this.unavailableWorkerThreads.delete(threadIndex);
          this.options.onWorkerCountChanged(this.liveWorkerCount);
        }
      });
    this.workerTasks.set(threadIndex, { controller: workerController, task });
    this.options.onWorkerCountChanged(this.liveWorkerCount);
  }

  async stopWorker(threadIndex: number): Promise<void> {
    const worker = this.workerTasks.get(threadIndex);
    if (worker === undefined) {
      return;
    }
    this.options.onThreadStateChanged(threadIndex, 'PENDING_SHUTDOWN');
    worker.controller.abort();
    await worker.task;
  }

  async refreshAssignments(): Promise<void> {
    const controller = this.rootController;
    if (controller === undefined || controller.signal.aborted) {
      return;
    }
    await this.synchronizeRuntimeAssignment(controller.signal);
  }

  failExternally(cause: unknown): void {
    const controller = this.rootController;
    if (controller !== undefined) {
      this.fail(cause, controller);
    }
  }

  private async runWorker(
    initialConsumer: KafkaStreamsConsumer,
    threadIndex: number,
    controller: AbortController,
    signal: AbortSignal,
  ): Promise<void> {
    let consumer = initialConsumer;
    while (!signal.aborted) {
      try {
        await this.runStreamThread(consumer, threadIndex, signal);
        return;
      } catch (cause) {
        if (signal.aborted) {
          return;
        }
        if (cause instanceof KafkaStreamsTaskMigrationError) {
          const replacementConsumer = await this.replaceFailedThread(threadIndex, signal, controller);
          if (replacementConsumer === undefined) {
            return;
          }
          consumer = replacementConsumer;
          continue;
        }
        this.options.onThreadFailure();
        this.options.onThreadStateChanged(threadIndex, 'DEAD');
        this.setWorkerUnavailable(threadIndex);
        if (cause instanceof KafkaStreamsApplicationShutdownError) {
          this.fail(cause, controller);
          return;
        }
        let action: 'REPLACE_THREAD' | 'SHUTDOWN_CLIENT' | 'SHUTDOWN_APPLICATION';
        try {
          action = this.options.handleThreadException(cause, threadIndex);
        } catch (handlerCause) {
          this.fail(handlerCause, controller);
          return;
        }
        if (action === 'REPLACE_THREAD') {
          const replacementConsumer = await this.replaceFailedThread(threadIndex, signal, controller);
          if (replacementConsumer === undefined) {
            return;
          }
          consumer = replacementConsumer;
          this.setWorkerAvailable(threadIndex);
          continue;
        }
        if (action === 'SHUTDOWN_APPLICATION') {
          try {
            await this.waitForApplicationShutdown(consumer, signal);
          } catch (shutdownCause) {
            this.fail(shutdownCause, controller);
          }
          return;
        }
        this.fail(cause, controller);
        return;
      }
    }
  }

  private async replaceFailedThread(
    threadIndex: number,
    signal: AbortSignal,
    controller: AbortController,
  ): Promise<KafkaStreamsConsumer | undefined> {
    try {
      const consumer = await this.options.replaceThread(threadIndex);
      if (signal.aborted) {
        return undefined;
      }
      this.options.onThreadStateChanged(threadIndex, 'STARTING');
      await this.synchronizeRuntimeAssignment(signal, true);
      return consumer;
    } catch (cause) {
      this.fail(cause, controller);
      return undefined;
    }
  }

  private setWorkerUnavailable(threadIndex: number): void {
    if (this.unavailableWorkerThreads.has(threadIndex)) {
      return;
    }
    this.unavailableWorkerThreads.add(threadIndex);
    this.options.onWorkerCountChanged(this.liveWorkerCount);
  }

  private setWorkerAvailable(threadIndex: number): void {
    if (!this.unavailableWorkerThreads.delete(threadIndex)) {
      return;
    }
    this.options.onWorkerCountChanged(this.liveWorkerCount);
  }

  private async waitForApplicationShutdown(
    consumer: KafkaStreamsConsumer,
    signal: AbortSignal,
  ): Promise<void> {
    while (!signal.aborted) {
      const membership = this.options.getMembership();
      membership?.throwHeartbeatError();
      await consumer.poll({ signal });
    }
  }

  private fail(cause: unknown, controller: AbortController): void {
    this.hasFatalFailure = true;
    this.fatalFailure = cause;
    if (!controller.signal.aborted) {
      controller.abort({ cause });
    }
  }

  private async runStreamThread(
    consumer: KafkaStreamsConsumer,
    threadIndex: number,
    signal: AbortSignal,
  ): Promise<void> {
    this.options.onThreadStateChanged(threadIndex, 'PARTITIONS_REVOKED');
    while (!signal.aborted) {
      const membership = this.options.getMembership();
      membership?.throwHeartbeatError();
      if (membership !== undefined) {
        await this.synchronizeRuntimeAssignment(signal);
        if (signal.aborted) {
          return;
        }
        if (consumer.assignment.length === 0) {
          await waitForKafkaStreamsGroupInterval(100, signal);
          continue;
        }
      }
      this.options.processingControl.applyPause(consumer.assignment);
      const pollStartedAtMs = Date.now();
      let records: readonly KafkaConsumerRecord[];
      try {
        records = await consumer.poll({ signal, timestampOrder: true });
      } catch (cause) {
        if (membership !== undefined && cause instanceof KafkaBrokerError && cause.errorCode === staleMemberEpoch) {
          // The next heartbeat can update membership while an OffsetFetch is in flight.
          await waitForKafkaStreamsGroupInterval(100, signal);
          continue;
        }
        throw cause;
      } finally {
        this.options.recordThreadLatency(threadIndex, 'poll', Date.now() - pollStartedAtMs);
      }
      this.options.recordThreadRecords(threadIndex, 'poll', records.length);
      if (signal.aborted) {
        return;
      }
      await this.synchronizeRuntimeAssignment(signal);
      if (signal.aborted) {
        return;
      }
      const workerAssignment = consumer.assignment;
      if (workerAssignment.length === 0 || this.options.processingControl.isPaused) {
        await waitForKafkaStreamsGroupInterval(100, signal);
        continue;
      }
      const assignedKeys = new Set(workerAssignment.map(({ topic, partition }) => offsetKey(topic, partition)));
      const pausedKeys = new Set(consumer.paused.map(({ topic, partition }) => offsetKey(topic, partition)));
      const activeRecords = records.filter((record) => {
        const key = offsetKey(record.topic, record.partition);
        return assignedKeys.has(key) && !pausedKeys.has(key);
      });
      const currentSystemTimeMs = BigInt(Date.now());
      this.options.processorRuntime.updateSystemTime(currentSystemTimeMs);
      if (activeRecords.length > 0 || (!this.options.processingControl.isPaused &&
        this.options.processorRuntime.hasDueWallClockPunctuation(currentSystemTimeMs, workerAssignment))) {
          await this.runWorkerBatch(() =>
            this.options.processBatch(activeRecords, consumer, threadIndex, workerAssignment), signal, threadIndex);
      }
    }
  }

  private async synchronizeRuntimeAssignment(signal: AbortSignal, forceReset = false): Promise<void> {
    const currentTask = this.assignmentSyncTask;
    if (currentTask !== undefined) {
      await currentTask;
      if (!signal.aborted) {
        return this.synchronizeRuntimeAssignment(signal, forceReset);
      }
      return;
    }
    const updateTask = this.synchronizeRuntimeAssignmentExclusive(signal, forceReset);
    this.assignmentSyncTask = updateTask;
    try {
      await updateTask;
    } finally {
      if (this.assignmentSyncTask === updateTask) {
        this.assignmentSyncTask = undefined;
      }
    }
  }

  private async synchronizeRuntimeAssignmentExclusive(
    signal: AbortSignal,
    forceReset = false,
  ): Promise<void> {
    this.assignmentUpdating = true;
    try {
      if (this.activeWorkerBatches > 0) {
        await new Promise<void>((resolve) => this.workerBatchIdleWaiters.push(resolve));
      }
      if (signal.aborted) {
        return;
      }
      if (forceReset) {
        await this.options.processorRuntime.syncAssignment([], undefined);
        this.runtimeAssignmentSignature = undefined;
        this.options.assignedStateRuntime.discardUncommittedState();
      }
      const groupAssignmentChanged = await this.options.applyGroupAssignment(signal);
      const assignment = this.options.consumerAssignments();
      const membership = this.options.getMembership();
      const signature = JSON.stringify({
        assignment: assignment.map(({ topic, partition }) => [topic, partition]),
        activeTasks: membership === undefined ? null : [...membership.activeTasks].sort(),
      });
      validateKafkaStreamsPatternSourceAssignments(
        assignment.map(({ topic }) => topic),
        this.options.topicPatternBranches,
        this.options.internalPhysicalTopicNames,
      );
      if (groupAssignmentChanged || signature !== this.runtimeAssignmentSignature) {
        if (this.runtimeAssignmentSignature !== undefined && signature !== this.runtimeAssignmentSignature) {
          this.options.onAssignmentUpdated();
        }
        await this.options.processorRuntime.syncAssignment(assignment, membership?.activeTasks);
        this.options.onAssignmentRestoring();
      }
      await this.options.assignedStateRuntime.restore(signal);
      this.runtimeAssignmentSignature = signature;
      if (signal.aborted) {
        return;
      }
      if (this.options.processorRuntime.needsInitialization) {
        const firstConsumer = this.options.consumers[0];
        if (firstConsumer !== undefined) {
          await this.options.processBatch([], firstConsumer, 0, assignment);
        }
      }
      this.options.onAssignmentRestored();
      this.options.processingControl.applyPause(assignment);
      this.options.markReady();
    } finally {
      this.assignmentUpdating = false;
      for (const resolve of this.assignmentGateWaiters.splice(0)) {
        resolve();
      }
    }
  }

  private async runWorkerBatch(
    operation: () => Promise<void>,
    signal: AbortSignal,
    threadIndex: number,
  ): Promise<void> {
    while (this.assignmentUpdating && !signal.aborted) {
      await new Promise<void>((resolve) => this.assignmentGateWaiters.push(resolve));
    }
    if (signal.aborted) {
      return;
    }
    this.activeWorkerBatches += 1;
    try {
      await this.workerContext.run(threadIndex, operation);
    } finally {
      this.activeWorkerBatches -= 1;
      if (this.activeWorkerBatches === 0) {
        for (const resolve of this.workerBatchIdleWaiters.splice(0)) {
          resolve();
        }
      }
    }
  }
}
