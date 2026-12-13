import { debuglog } from 'node:util';
import { KafkaClient } from '../client/kafka-client.js';
import type { KafkaProduceMessage } from '../protocol/produce.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';
import { brokerNotAvailable, leaderNotAvailable, networkException, notController, requestTimedOut, topicAlreadyExists, unknownTopicOrPartition } from '../protocol/error-codes.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import type { KafkaSASLOptions } from '../client/sasl.js';
import { emitKafkaLog, emitKafkaMetric, type KafkaBrokerMetricObserver, type KafkaLogHandler } from '../observability.js';
import { isValidTopicName } from './server-api-constants.js';

const brokerConfigResourceType = 4;
const groupConfigResourceType = 32;
const topicConfigResourceType = 2;
const dlqTopicConfigName = 'errors.deadletterqueue.topic.name';
const dlqCopyRecordConfigName = 'errors.deadletterqueue.copy.record.enable';
const dlqAutoCreateConfigName = 'errors.deadletterqueue.auto.create.topics.enable';
const dlqTopicPrefixConfigName = 'errors.deadletterqueue.topic.name.prefix';
const dlqTopicEnabledConfigName = 'errors.deadletterqueue.group.enable';
const reservedDlqHeaders = new Set([
  '__dlq.errors.topic',
  '__dlq.errors.partition',
  '__dlq.errors.offset',
  '__dlq.errors.group',
  '__dlq.errors.delivery.count',
  '__dlq.errors.message',
]);
const maximumSourceFetchBytes = 1024 * 1024;
const maximumProduceBatchBytes = 1024 * 1024;
const maximumRecordsPerProduceBatch = 1_000;
const maximumTopicCreateAttempts = 5;
const maximumQueuedDeadLetterEntries = 10_000;
const maximumConcurrentDeadLetterWrites = 4;
const deadLetterQueueMetricNames = {
  recordCount: 'DeadLetterQueueRecordCount',
  totalProduceRequests: 'DeadLetterQueueTotalProduceRequestsPerSec',
  failedProduceRequests: 'DeadLetterQueueFailedProduceRequestsPerSec',
} as const;
const topicCreateRetryableErrors = new Set([
  brokerNotAvailable,
  leaderNotAvailable,
  networkException,
  notController,
  requestTimedOut,
  unknownTopicOrPartition,
]);

const dlqDebug = debuglog('kafka:share-dlq');
const textEncoder = new TextEncoder();

export interface KafkaShareDeadLetterQueueEntry {
  readonly groupId: string;
  readonly sourceTopic: string;
  readonly sourcePartition: number;
  readonly firstOffset: bigint;
  readonly lastOffset: bigint;
  readonly deliveryCount: number;
  readonly message: string | undefined;
  readonly sourceLog: KafkaPartitionLog;
}

export interface KafkaShareDeadLetterQueueOptions {
  readonly logManager: KafkaLogManager;
  readonly brokers: readonly { readonly host: string; readonly port: number }[];
  readonly clientId: string;
  readonly defaultPartitions: number;
  readonly defaultReplicationFactor: number;
  readonly tls?: KafkaTLSOptions;
  readonly sasl?: KafkaSASLOptions;
  readonly onLog?: KafkaLogHandler;
  readonly onMetric?: KafkaBrokerMetricObserver;
}

export class KafkaShareDeadLetterQueue {
  private readonly client: KafkaClient;
  private readonly pendingTopicCreations = new Map<string, Promise<boolean>>();
  private readonly queuedWrites: Array<{
    readonly entry: KafkaShareDeadLetterQueueEntry;
    readonly resolve: () => void;
    readonly reject: (cause: unknown) => void;
  }> = [];
  private readonly closeWaiters = new Set<() => void>();
  private activeWrites = 0;
  private acceptingWrites = true;

  constructor(private readonly options: KafkaShareDeadLetterQueueOptions) {
    this.client = new KafkaClient({
      brokers: options.brokers.map(({ host, port }) => formatBrokerAddress(host, port)),
      clientId: options.clientId,
      idempotent: true,
      lingerMs: 0,
      requestTimeoutMs: 10_000,
      deliveryTimeoutMs: 30_000,
      ...(options.tls === undefined ? {} : { tls: options.tls }),
      ...(options.sasl === undefined ? {} : { sasl: options.sasl }),
    });
  }

  isEnabledForGroup(groupId: string): boolean {
    if ((this.options.logManager.getFinalizedFeatureLevels().get('share.version') ?? 0) < 2) {
      return false;
    }
    return (this.options.logManager.getDynamicConfigs(groupConfigResourceType, groupId)
      .get(dlqTopicConfigName) ?? '').length > 0;
  }

  enqueue(entry: KafkaShareDeadLetterQueueEntry): Promise<void> {
    if (!this.acceptingWrites) {
      return Promise.reject(new KafkaProtocolError('The share-group dead-letter queue writer is closed.'));
    }
    if (this.activeWrites + this.queuedWrites.length >= maximumQueuedDeadLetterEntries) {
      return Promise.reject(new KafkaProtocolError('The share-group dead-letter queue writer is at capacity.'));
    }
    return new Promise<void>((resolve, reject) => {
      this.queuedWrites.push({ entry, resolve, reject });
      this.drainQueuedWrites();
    });
  }

  async close(): Promise<void> {
    this.acceptingWrites = false;
    if (this.activeWrites > 0 || this.queuedWrites.length > 0) {
      await new Promise<void>((resolve) => this.closeWaiters.add(resolve));
    }
    this.client.disconnect();
  }

  private drainQueuedWrites(): void {
    while (this.activeWrites < maximumConcurrentDeadLetterWrites && this.queuedWrites.length > 0) {
      const queued = this.queuedWrites.shift();
      if (!queued) {
        continue;
      }
      this.activeWrites += 1;
      void this.writeEntry(queued.entry).then(() => {
        queued.resolve();
      }, (cause: unknown) => {
        emitKafkaLog(this.options.onLog, {
          level: 'warn',
          component: 'broker',
          message: `Could not write share group '${queued.entry.groupId}' records from ` +
            `${queued.entry.sourceTopic}-${queued.entry.sourcePartition} offsets ` +
            `${queued.entry.firstOffset}-${queued.entry.lastOffset} to its dead-letter queue topic.`,
          cause,
        });
        queued.reject(cause);
      }).finally(() => {
        this.activeWrites -= 1;
        this.drainQueuedWrites();
        if (!this.acceptingWrites && this.activeWrites === 0 && this.queuedWrites.length === 0) {
          for (const resolve of this.closeWaiters) {
            resolve();
          }
          this.closeWaiters.clear();
        }
      });
    }
  }

  private async writeEntry(entry: KafkaShareDeadLetterQueueEntry): Promise<void> {
    const logManager = this.options.logManager;
    if ((logManager.getFinalizedFeatureLevels().get('share.version') ?? 0) < 2) {
      throw new KafkaProtocolError('Share-group dead-letter queues require share.version=2.');
    }
    const topic = logManager.getDynamicConfigs(groupConfigResourceType, entry.groupId).get(dlqTopicConfigName) ?? '';
    if (topic.length === 0) {
      throw new KafkaProtocolError(`Share group '${entry.groupId}' has no dead-letter queue topic configured.`);
    }
    if (!isValidTopicName(topic) || topic.startsWith('__')) {
      throw new KafkaProtocolError(`Share group '${entry.groupId}' has an invalid dead-letter queue topic '${topic}'.`);
    }
    const prefix = logManager.getDynamicConfigs(brokerConfigResourceType, '')
      .get(dlqTopicPrefixConfigName) ?? 'dlq.';
    if (prefix.length > 0 && !topic.startsWith(prefix)) {
      throw new KafkaProtocolError(
        `Dead-letter queue topic '${topic}' does not start with the configured prefix '${prefix}'.`,
      );
    }

    const copyRecord = parseBooleanConfig(
      logManager.getDynamicConfigs(groupConfigResourceType, entry.groupId).get(dlqCopyRecordConfigName),
      false,
    );
    const { partitionCount, topicWasCreated } = await this.ensureDestinationTopic(topic);
    if (!topicWasCreated && !await this.isDestinationTopicEnabled(topic)) {
      throw new KafkaProtocolError(`Topic '${topic}' is not enabled as a group dead-letter queue.`);
    }
    const destinationPartition = entry.sourcePartition % partitionCount;
    const copiedRecords = copyRecord
      ? await this.fetchSourceRecords(entry.sourceLog, entry.firstOffset, entry.lastOffset)
      : new Map();

    let pendingMessages: KafkaProduceMessage[] = [];
    let pendingBytes = 0;
    for (let offset = entry.firstOffset; offset <= entry.lastOffset; offset += 1n) {
      const message = this.createDeadLetterMessage(entry, offset, destinationPartition, copiedRecords.get(offset));
      const messageBytes = estimateMessageBytes(message);
      if (pendingMessages.length > 0 && (pendingBytes + messageBytes > maximumProduceBatchBytes ||
        pendingMessages.length >= maximumRecordsPerProduceBatch)) {
        await this.sendBatch(entry.groupId, topic, pendingMessages);
        pendingMessages = [];
        pendingBytes = 0;
      }
      pendingMessages.push(message);
      pendingBytes += messageBytes;
    }
    if (pendingMessages.length > 0) {
      await this.sendBatch(entry.groupId, topic, pendingMessages);
    }
    dlqDebug('wrote offsets %s-%s from %s-%d to %s partition %d for group %s',
      entry.firstOffset, entry.lastOffset, entry.sourceTopic, entry.sourcePartition,
      topic, destinationPartition, entry.groupId);
  }

  private async sendBatch(
    groupId: string,
    topic: string,
    messages: readonly KafkaProduceMessage[],
  ): Promise<void> {
    emitKafkaMetric(this.options.onMetric, {
      name: deadLetterQueueMetricNames.totalProduceRequests,
      metricType: 'counter',
      unit: 'count',
      value: 1,
      tags: { group: groupId },
    });
    try {
      await this.client.send({ topic, messages });
    } catch (cause) {
      emitKafkaMetric(this.options.onMetric, {
        name: deadLetterQueueMetricNames.failedProduceRequests,
        metricType: 'counter',
        unit: 'count',
        value: 1,
        tags: { group: groupId },
      });
      throw cause;
    }
    emitKafkaMetric(this.options.onMetric, {
      name: deadLetterQueueMetricNames.recordCount,
      metricType: 'counter',
      unit: 'count',
      value: messages.length,
      tags: { group: groupId },
    });
  }

  private async ensureDestinationTopic(topic: string): Promise<{
    readonly partitionCount: number;
    readonly topicWasCreated: boolean;
  }> {
    let topicWasCreated = false;
    if (this.options.logManager.getTopicPartitionMetadata(topic).length === 0) {
      const autoCreate = parseBooleanConfig(
        this.options.logManager.getDynamicConfigs(brokerConfigResourceType, '')
          .get(dlqAutoCreateConfigName),
        false,
      );
      if (!autoCreate) {
        throw new KafkaProtocolError(
          `Dead-letter queue topic '${topic}' does not exist and automatic creation is disabled.`,
        );
      }
      topicWasCreated = await this.createTopic(topic);
    }

    const partitionCount = await this.describeDestinationTopic(topic);
    return { partitionCount, topicWasCreated };
  }

  private async describeDestinationTopic(topic: string): Promise<number> {
    let lastError: unknown;
    for (let attempt = 0; attempt < maximumTopicCreateAttempts; attempt += 1) {
      try {
        const response = await this.client.admin.topics.describeTopicPartitions({ topics: [topic] });
        const described = response.topics.find((candidate) => candidate.name === topic);
        if (!described) {
          throw new KafkaProtocolError(`DescribeTopicPartitions omitted dead-letter queue topic '${topic}'.`);
        }
        if (described.errorCode === 0 && described.partitions.length > 0) {
          return described.partitions.length;
        }
        const errorCode = described.errorCode === 0 ? leaderNotAvailable : described.errorCode;
        const error = new KafkaBrokerError(errorCode,
          `Dead-letter queue topic '${topic}' has no available partitions.`);
        if (!topicCreateRetryableErrors.has(errorCode) || attempt + 1 === maximumTopicCreateAttempts) {
          throw error;
        }
        lastError = error;
      } catch (cause) {
        lastError = cause;
        if (attempt + 1 === maximumTopicCreateAttempts || !isRetriableTopicCreationError(cause)) {
          throw cause;
        }
      }
      await delay(Math.min(2_000, 100 * (2 ** attempt)));
    }
    throw lastError instanceof Error ? lastError : new KafkaProtocolError('Dead-letter queue topic discovery failed.');
  }

  private async createTopic(topic: string): Promise<boolean> {
    const pending = this.pendingTopicCreations.get(topic);
    if (pending) {
      return pending;
    }
    const creation = this.createTopicWithRetry(topic);
    this.pendingTopicCreations.set(topic, creation);
    try {
      return await creation;
    } finally {
      if (this.pendingTopicCreations.get(topic) === creation) {
        this.pendingTopicCreations.delete(topic);
      }
    }
  }

  private async createTopicWithRetry(topic: string): Promise<boolean> {
    let lastError: unknown;
    for (let attempt = 0; attempt < maximumTopicCreateAttempts; attempt += 1) {
      try {
        const response = await this.client.admin.topics.createTopics({
          topics: [{
            name: topic,
            numPartitions: this.options.defaultPartitions,
            replicationFactor: this.options.defaultReplicationFactor,
            configs: [{ name: dlqTopicEnabledConfigName, value: 'true' }],
          }],
        });
        const result = response.topics.find((candidate) => candidate.name === topic);
        if (!result) {
          throw new KafkaProtocolError(`CreateTopics response omitted dead-letter queue topic '${topic}'.`);
        }
        if (result.errorCode === 0) {
          return true;
        }
        if (result.errorCode === topicAlreadyExists) {
          return false;
        }
        if (!topicCreateRetryableErrors.has(result.errorCode) || attempt + 1 === maximumTopicCreateAttempts) {
          throw new KafkaBrokerError(result.errorCode,
            result.errorMessage ?? `Could not create dead-letter queue topic '${topic}'.`);
        }
      } catch (cause) {
        lastError = cause;
        if (attempt + 1 === maximumTopicCreateAttempts || !isRetriableTopicCreationError(cause)) {
          throw cause;
        }
      }
      await delay(Math.min(2_000, 100 * (2 ** attempt)));
    }
    throw lastError instanceof Error ? lastError : new KafkaProtocolError('Dead-letter queue topic creation failed.');
  }

  private async isDestinationTopicEnabled(topic: string): Promise<boolean> {
    const localTopicMetadata = this.options.logManager.getTopicPartitionMetadata(topic);
    const localConfig = this.options.logManager.getTopicConfigValues(topic).get(dlqTopicEnabledConfigName);
    if (localTopicMetadata.length > 0 && localConfig !== undefined) {
      return parseBooleanConfig(localConfig, false);
    }
    const response = await this.client.admin.configs.describeConfigs({
      resources: [{
        resourceType: topicConfigResourceType,
        resourceName: topic,
        configurationKeys: [dlqTopicEnabledConfigName],
      }],
    });
    const result = response.results.find((candidate) => candidate.resourceType === topicConfigResourceType &&
      candidate.resourceName === topic);
    if (!result || result.errorCode !== 0) {
      return false;
    }
    const config = result.configs.find(({ name }) => name === dlqTopicEnabledConfigName);
    return parseBooleanConfig(config?.value ?? undefined, false);
  }

  private async fetchSourceRecords(
    sourceLog: KafkaPartitionLog,
    firstOffset: bigint,
    lastOffset: bigint,
  ): Promise<Map<bigint, ReturnType<typeof decodeRecordSetWithPosition>['records'][number]>> {
    const records = new Map<bigint, ReturnType<typeof decodeRecordSetWithPosition>['records'][number]>();
    let offset = firstOffset;
    while (offset <= lastOffset) {
      try {
        const fetched = offset < sourceLog.localLogStartOffset
          ? await this.options.logManager.fetchRemotePartition(sourceLog.topic, sourceLog.partition, {
            offset,
            maxOffset: sourceLog.highWatermark,
            maxBytes: maximumSourceFetchBytes,
            allowOversizedFirstBatch: true,
            isolationLevel: 1,
            maxFirstBatchBytes: maximumSourceFetchBytes,
            log: sourceLog,
          })
          : await sourceLog.fetch(
            offset,
            maximumSourceFetchBytes,
            true,
            1,
            sourceLog.highWatermark,
            maximumSourceFetchBytes,
          );
        if (!fetched || fetched.oversizedBatch || !fetched.records || fetched.records.byteLength === 0) {
          break;
        }
        const decoded = decodeRecordSetWithPosition(fetched.records);
        for (const record of decoded.records) {
          if (!record.isControlBatch && record.offset >= firstOffset && record.offset <= lastOffset) {
            records.set(record.offset, record);
          }
        }
        const lastBatch = decoded.batches.at(-1);
        if (!lastBatch) {
          break;
        }
        const nextOffset = lastBatch.baseOffset + BigInt(lastBatch.lastOffsetDelta) + 1n;
        if (nextOffset <= offset) {
          break;
        }
        offset = nextOffset;
      } catch (cause) {
        dlqDebug('source read failed at offset %s: %O', offset, cause);
        break;
      }
    }
    return records;
  }

  private createDeadLetterMessage(
    entry: KafkaShareDeadLetterQueueEntry,
    offset: bigint,
    destinationPartition: number,
    sourceRecord: ReturnType<typeof decodeRecordSetWithPosition>['records'][number] | undefined,
  ): KafkaProduceMessage {
    const headers = sourceRecord?.headers.filter(({ key }) => !reservedDlqHeaders.has(key)) ?? [];
    return {
      partition: destinationPartition,
      key: sourceRecord?.key ?? null,
      value: sourceRecord?.value ?? null,
      headers: [
        ...headers,
        { key: '__dlq.errors.topic', value: entry.sourceTopic },
        { key: '__dlq.errors.partition', value: String(entry.sourcePartition) },
        { key: '__dlq.errors.offset', value: offset.toString() },
        { key: '__dlq.errors.group', value: entry.groupId },
        { key: '__dlq.errors.delivery.count', value: String(entry.deliveryCount) },
        ...(entry.message === undefined ? [] : [{ key: '__dlq.errors.message', value: entry.message }]),
      ],
    };
  }
}

function formatBrokerAddress(host: string, port: number): string {
  const normalizedHost = host.includes(':') && !host.startsWith('[') ? `[${host}]` : host;
  return `${normalizedHost}:${port}`;
}

function parseBooleanConfig(value: string | undefined, fallback: boolean): boolean {
  if (value === undefined) {
    return fallback;
  }
  return value.trim().toLowerCase() === 'true';
}

function estimateMessageBytes(message: KafkaProduceMessage): number {
  const bytes = (value: string | Uint8Array | null | undefined): number => {
    if (value === undefined || value === null) {
      return 0;
    }
    return typeof value === 'string' ? textEncoder.encode(value).byteLength : value.byteLength;
  };
  return bytes(message.key) + bytes(message.value) +
    (message.headers?.reduce((total, header) =>
      total + textEncoder.encode(header.key).byteLength + bytes(header.value) + 16, 0) ?? 0) + 64;
}

function isRetriableTopicCreationError(cause: unknown): boolean {
  return cause instanceof KafkaBrokerError && topicCreateRetryableErrors.has(cause.errorCode);
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
