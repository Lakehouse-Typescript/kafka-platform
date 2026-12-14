import { KafkaProtocolError } from '../errors.js';
import { KafkaClient } from '../client/kafka-client.js';
import type { KafkaConsumer } from '../client/kafka-consumer.js';
import { kafkaStreamsSubscriptionPattern } from './streams-pattern.js';
import type { KafkaStreamsGroupMembership } from './streams-group-runtime.js';
import type { KafkaStreamsThreadRuntime } from './streams-thread-runtime.js';
import {
  KafkaStreamsThreadFailureRuntime,
  type KafkaStreamsThreadFailureRuntimeOptions,
} from './streams-thread-failure-runtime.js';

type KafkaStreamsConsumer = KafkaConsumer;

export interface KafkaStreamsThreadScalingRuntimeOptions
  extends Omit<KafkaStreamsThreadFailureRuntimeOptions, 'getStreamThreadCount'> {
  readonly threadRuntime: KafkaStreamsThreadRuntime;
  readonly groupMembership: KafkaStreamsGroupMembership | undefined;
  readonly canScale: () => boolean;
  readonly onThreadCountChanged: (threadCount: number) => void;
}

export class KafkaStreamsThreadScalingRuntime {
  private requestedThreadCount: number;
  private scalingTask: Promise<void> = Promise.resolve();
  private readonly failureRuntime: KafkaStreamsThreadFailureRuntime;

  constructor(
    initialThreadCount: number,
    private readonly options: KafkaStreamsThreadScalingRuntimeOptions,
  ) {
    this.requestedThreadCount = initialThreadCount;
    this.failureRuntime = new KafkaStreamsThreadFailureRuntime({
      ...options,
      getStreamThreadCount: () => this.threadCount,
    });
  }

  get threadCount(): number {
    return this.options.workerClients.length;
  }

  async waitForPendingScaleChanges(): Promise<void> {
    await this.scalingTask;
  }

  handleThreadException(cause: unknown, threadIndex: number): 'REPLACE_THREAD' | 'SHUTDOWN_CLIENT' | 'SHUTDOWN_APPLICATION' {
    return this.failureRuntime.handle(cause, threadIndex);
  }

  replaceThread(threadIndex: number): Promise<KafkaStreamsConsumer> {
    return this.failureRuntime.replace(threadIndex);
  }

  async addStreamThread(): Promise<string | undefined> {
    if (!this.options.canScale()) {
      return undefined;
    }
    if (this.requestedThreadCount >= 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka Streams cannot add more than INT32_MAX stream threads');
    }
    const threadIndex = this.requestedThreadCount;
    const calledFromWorker = this.options.threadRuntime.currentWorkerThreadIndex !== undefined;
    const task = this.enqueue(1, () => this.addStreamThreadInternal());
    if (calledFromWorker) {
      void task.catch(() => undefined);
      return this.threadName(threadIndex);
    }
    return task;
  }

  removeStreamThread(): Promise<string | undefined>;
  removeStreamThread(timeoutMs: number): Promise<string | undefined>;
  async removeStreamThread(timeoutMs?: number): Promise<string | undefined> {
    if (timeoutMs !== undefined &&
      (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff)) {
      throw new KafkaProtocolError('Kafka Streams thread removal timeout must be a non-negative INT32');
    }
    if (!this.options.canScale() || this.requestedThreadCount === 0) {
      return undefined;
    }
    const threadIndex = this.requestedThreadCount - 1;
    const calledFromWorker = this.options.threadRuntime.currentWorkerThreadIndex !== undefined;
    const task = this.enqueue(-1, () => this.removeStreamThreadInternal(timeoutMs));
    if (calledFromWorker) {
      void task.catch(() => undefined);
      return this.threadName(threadIndex);
    }
    return timeoutMs === undefined ? task : this.waitForRemoval(task, timeoutMs);
  }

  private enqueue<T>(delta: 1 | -1, operation: () => Promise<T>): Promise<T> {
    this.requestedThreadCount += delta;
    const task = this.scalingTask.then(operation);
    this.scalingTask = task.then(() => undefined, (cause: unknown) => {
      if (this.options.canScale()) {
        this.options.threadRuntime.failExternally(cause);
      }
    });
    return task;
  }

  private async addStreamThreadInternal(): Promise<string | undefined> {
    if (!this.options.canScale()) {
      return undefined;
    }
    const threadIndex = this.threadCount;
    const threadName = this.threadName(threadIndex);
    const clientId = this.options.clientOptions.clientId ?? `${this.options.applicationId}-streams`;
    const workerClient = new KafkaClient({
      ...this.options.clientOptions,
      clientId: `${clientId}-StreamThread-${threadIndex + 1}`,
    });
    const producerClient = this.options.processingGuarantee === 'exactly_once_v2'
      ? undefined
      : new KafkaClient({
        ...this.options.clientOptions,
        clientId: `${clientId}-producer-StreamThread-${threadIndex + 1}`,
      });
    const consumer = this.options.createConsumer(workerClient, threadIndex);
    let transactionClient: KafkaClient | undefined;
    let addedToPool = false;
    let workerStarted = false;
    try {
      if (this.options.processingGuarantee === 'exactly_once_v2') {
        transactionClient = await this.options.createTransactionClient(threadIndex);
      }
      if (!this.options.canScale()) {
        throw new KafkaProtocolError('Kafka Streams stopped while a stream thread was being added');
      }
      if (this.options.groupProtocol === 'classic') {
        const sourceTopics = this.options.sourceTopics.map(this.options.physicalTopicName);
        if (this.options.sourceTopicPatterns.length > 0) {
          consumer.subscribePattern(kafkaStreamsSubscriptionPattern(sourceTopics, this.options.sourceTopicPatterns));
        } else {
          await consumer.subscribe(sourceTopics);
        }
      }
      if (!this.options.canScale()) {
        throw new KafkaProtocolError('Kafka Streams stopped while a stream thread was being added');
      }
      this.options.workerClients.push(workerClient);
      this.options.consumers.push(consumer);
      if (producerClient !== undefined) {
        this.options.producerClients.push(producerClient);
      }
      this.options.processingControl.addConsumer(consumer);
      this.options.onThreadCountChanged(this.threadCount);
      addedToPool = true;
      if (this.options.groupMembership !== undefined) {
        this.options.groupMembership.refreshWorkerConsumerMetadata();
        this.options.groupMembership.requestAssignmentRefresh();
      }
      this.options.threadRuntime.startWorker(consumer, threadIndex);
      workerStarted = true;
      if (this.options.groupMembership !== undefined) {
        await this.options.threadRuntime.refreshAssignments();
      }
      return threadName;
    } catch (cause) {
      if (workerStarted) {
        await this.options.threadRuntime.stopWorker(threadIndex);
      }
      if (addedToPool) {
        this.options.processingControl.removeLastConsumer(threadIndex);
        this.options.consumers.pop();
        this.options.workerClients.pop();
        if (producerClient !== undefined) {
          this.options.producerClients.pop();
        }
        this.options.onThreadCountChanged(this.threadCount);
      }
      this.options.transactionClients.delete(threadIndex);
      try {
        await consumer.close({
          groupMembershipOperation: this.options.groupProtocol === 'classic' ? 'LEAVE_GROUP' : 'DEFAULT',
        });
      } catch {}
      const clients = [workerClient, ...(producerClient === undefined ? [] : [producerClient]),
        ...(transactionClient === undefined ? [] : [transactionClient])];
      await Promise.allSettled(clients.map((client) => client.disconnectAsync()));
      if (!this.options.canScale()) {
        return undefined;
      }
      throw cause;
    }
  }

  private async removeStreamThreadInternal(timeoutMs?: number): Promise<string | undefined> {
    const threadIndex = this.threadCount - 1;
    if (threadIndex < 0 || !this.options.canScale()) {
      return undefined;
    }
    await this.options.threadRuntime.stopWorker(threadIndex);
    if (!this.options.canScale()) {
      return undefined;
    }
    // A failed worker may finish replacing its consumer while stopWorker waits
    // for that worker task. Read the pool after the task settles so removal
    // closes the live resources that it is about to remove.
    const consumer = this.options.consumers[threadIndex];
    const workerClient = this.options.workerClients[threadIndex];
    if (consumer === undefined || workerClient === undefined) {
      throw new KafkaProtocolError(`Kafka Streams thread ${threadIndex + 1} could not be removed`);
    }
    await this.options.abortTransaction(threadIndex);
    if (!this.options.canScale()) {
      return undefined;
    }
    const producerClient = this.options.producerClients[threadIndex];
    const transactionClient = this.options.transactionClients.get(threadIndex)?.client;
    this.options.processingControl.removeLastConsumer(threadIndex);
    this.options.consumers.pop();
    this.options.workerClients.pop();
    if (producerClient !== undefined) {
      this.options.producerClients.pop();
    }
    this.options.transactionClients.delete(threadIndex);
    this.options.onThreadCountChanged(this.threadCount);

    let failed = false;
    let failure: unknown;
    const recordFailure = (cause: unknown): void => {
      if (!failed) {
        failed = true;
        failure = cause;
      }
    };
    try {
      if (this.options.groupMembership !== undefined) {
        this.options.groupMembership.requestAssignmentRefresh();
        await this.options.threadRuntime.refreshAssignments();
      }
    } catch (cause) {
      recordFailure(cause);
    }
    try {
      await consumer.close({
        groupMembershipOperation: this.options.groupProtocol === 'classic' ? 'LEAVE_GROUP' : 'DEFAULT',
        ...(timeoutMs === undefined ? {} : { timeoutMs }),
      });
    } catch (cause) {
      recordFailure(cause);
    }
    const disconnectTasks = [workerClient.disconnectAsync()];
    if (producerClient !== undefined) {
      disconnectTasks.push(producerClient.disconnectAsync());
    }
    if (transactionClient !== undefined) {
      disconnectTasks.push(transactionClient.disconnectAsync());
    }
    const disconnectResults = await Promise.allSettled(disconnectTasks);
    for (const result of disconnectResults) {
      if (result.status === 'rejected') {
        recordFailure(result.reason);
      }
    }
    if (failed) {
      throw failure;
    }
    return this.threadName(threadIndex);
  }

  private threadName(threadIndex: number): string {
    const clientId = this.options.clientOptions.clientId ?? `${this.options.applicationId}-streams`;
    return `${clientId}-StreamThread-${threadIndex + 1}`;
  }

  private waitForRemoval<T>(task: Promise<T>, timeoutMs: number): Promise<T> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new KafkaProtocolError(
        `Kafka Streams thread removal timed out after ${timeoutMs} ms`,
      )), timeoutMs);
      void task.then((result) => {
        clearTimeout(timer);
        resolve(result);
      }, (cause: unknown) => {
        clearTimeout(timer);
        reject(cause);
      });
    });
  }
}
