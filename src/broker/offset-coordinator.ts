
import {
  coordinatorNotAvailable,
  fencedInstanceId,
  groupIdNotFound,
  groupSubscribedToTopic,
  illegalGeneration,
  invalidCommitOffsetSize,
  invalidGroupId,
  invalidRequest,
  invalidTopic,
  nonEmptyGroup,
  offsetMetadataTooLarge,
  rebalanceInProgress,
  staleMemberEpoch,
  unstableOffsetCommit,
  unknownMemberId,
  unknownTopicId,
  unknownTopicOrPartition,
  unsupportedVersion,
} from '../protocol/error-codes.js';
import { KafkaProduceError, KafkaProtocolError } from '../errors.js';
import { compileConsumerGroupRegex } from './consumer-group-assignor.js';
import { consumerGroupPartitionKey, flattenConsumerGroupPartitions } from './consumer-group-state.js';
import { KafkaEncoder } from '../protocol/codec.js';
import { decodeConsumerSubscription } from '../protocol/consumer.js';
import { encodeRecordBatch } from '../protocol/produce.js';
import type { KafkaOffsetDeleteRequestOptions, KafkaOffsetDeleteResponse } from '../protocol/offset-admin.js';
import type { KafkaTxnOffsetCommitRequestV0 } from '../protocol/transaction.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaTransactionManager } from '../storage/transaction-manager.js';
import type { ConsumerGroup } from './classic-group-coordinator.js';
import type { ConsumerGroupMemberState, ConsumerGroupState } from './consumer-group-state.js';
import type { ShareGroupState } from './share-group-state.js';
import type { StreamsGroupMemberState, StreamsGroupState } from './streams-group-state.js';

const defaultOffsetRetentionMs = 7 * 24 * 60 * 60 * 1000;
const maxOffsetMetadataLength = 4096;
const maxInt64 = (1n << 63n) - 1n;
const zeroKafkaTopicId = Buffer.alloc(16).toString('base64url');
export const offsetsTopic = '__consumer_offsets';

export interface OffsetValue {
  readonly offset: bigint;
  readonly leaderEpoch: number;
  readonly metadata: string;
  readonly committedAt: bigint;
  readonly retentionMs: bigint;
  readonly expiresAt: bigint;
  readonly topicId?: string;
}

export interface PendingOffsetKey {
  readonly groupId: string;
  readonly topic: string;
  readonly partitionIndex: number;
}

export type KafkaTxnOffsetCommitRequestForCoordinator = Omit<KafkaTxnOffsetCommitRequestV0, 'topics'> & {
  readonly apiVersion: number;
  readonly topics: readonly (KafkaTxnOffsetCommitRequestV0['topics'][number] & {
    readonly topicId?: string;
  })[];
};

export interface KafkaOffsetCommitPartitionRequest {
  readonly partitionIndex: number;
  readonly committedOffset: bigint;
  readonly committedLeaderEpoch?: number;
  readonly committedMetadata: string | null;
}

export interface KafkaOffsetCommitTopicRequest {
  readonly name: string;
  readonly topicId?: string;
  readonly partitions: readonly KafkaOffsetCommitPartitionRequest[];
}

export interface KafkaOffsetFetchTopicRequest {
  readonly name: string;
  readonly topicId?: string;
  readonly partitions: readonly number[];
}

export interface OffsetCommitResponseTopic {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}

function withTopicPartitionErrors<T extends {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}>(topics: readonly T[], errorCode: number): T[] {
  return topics.map((topic) => ({
    ...topic,
    partitions: topic.partitions.map((partition) => ({ ...partition, errorCode })),
  }));
}

function withPartitionErrors<T extends {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}>(
  topics: readonly T[],
  records: readonly { readonly topicName: string; readonly partitionIndex: number }[],
  errorCode: number,
): T[] {
  const failed = new Set(records.map((record) => `${record.topicName}\u0000${record.partitionIndex}`));
  return topics.map((topic) => ({
    ...topic,
    partitions: topic.partitions.map((partition) => failed.has(`${topic.name}\u0000${partition.partitionIndex}`)
      ? { ...partition, errorCode }
      : partition),
  }));
}

function subscribedTopicsForGroup(group: ConsumerGroup): Set<string> | null {
  if (group.members.size === 0 || group.protocolType !== 'consumer') {
    return new Set();
  }
  if (group.protocolName.length === 0) {
    return null;
  }
  const topics = new Set<string>();
  try {
    for (const member of group.members.values()) {
      const metadata = member.protocols.get(group.protocolName);
      if (!metadata) {
        return null;
      }
      for (const topic of decodeConsumerSubscription(metadata).topics) {
        topics.add(topic);
      }
    }
  } catch {
    return null;
  }
  return topics;
}

export function encodeOffsetCommitKey(groupId: string, topic: string, partition: number): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(1)
    .writeString(groupId)
    .writeString(topic)
    .writeInt32(partition)
    .toUint8Array();
}

export function offsetKeyIdentity(groupId: string, topic: string, partitionIndex: number): string {
  return JSON.stringify([groupId, topic, partitionIndex]);
}

function encodeOffsetCommitValueV1(
  offset: bigint,
  metadata: string,
  commitTimestamp: bigint,
  expireTimestamp: bigint,
): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(1)
    .writeInt64(offset)
    .writeString(metadata)
    .writeInt64(commitTimestamp)
    .writeInt64(expireTimestamp)
    .toUint8Array();
}

function encodeOffsetCommitValueV3(
  offset: bigint,
  leaderEpoch: number,
  metadata: string,
  commitTimestamp: bigint,
): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(3)
    .writeInt64(offset)
    .writeInt32(leaderEpoch)
    .writeString(metadata)
    .writeInt64(commitTimestamp)
    .toUint8Array();
}

function encodeOffsetCommitValueV4(
  offset: bigint,
  leaderEpoch: number,
  metadata: string,
  commitTimestamp: bigint,
  topicId: string,
): Uint8Array {
  const topicIdBytes = Buffer.from(topicId, 'base64url');
  if (topicIdBytes.byteLength !== 16 || topicIdBytes.toString('base64url') !== topicId) {
    throw new KafkaProtocolError('Kafka offset commit topic ID must be a 16-byte base64url UUID');
  }
  return new KafkaEncoder()
    .writeInt16(4)
    .writeInt64(offset)
    .writeInt32(leaderEpoch)
    .writeCompactString(metadata)
    .writeInt64(commitTimestamp)
    .writeTaggedFields(new Map([[0, topicIdBytes]]))
    .toUint8Array();
}

function encodeOffsetCommitValue(
  record: {
    readonly offset: bigint;
    readonly leaderEpoch: number;
    readonly metadata: string;
    readonly expiresAt: bigint;
    readonly topicId?: string;
  },
  apiVersion: number,
  requestedRetentionTimeMs: bigint,
  timestamp: bigint,
): Uint8Array {
  if (apiVersion <= 4 && requestedRetentionTimeMs !== -1n) {
    return encodeOffsetCommitValueV1(record.offset, record.metadata, timestamp, record.expiresAt);
  }
  if (apiVersion >= 10 && record.topicId !== undefined) {
    return encodeOffsetCommitValueV4(
      record.offset,
      record.leaderEpoch,
      record.metadata,
      timestamp,
      record.topicId,
    );
  }
  return encodeOffsetCommitValueV3(record.offset, record.leaderEpoch, record.metadata, timestamp);
}

export interface KafkaOffsetCoordinatorContext {
  readonly offsetsTopic: string;
  readonly offsetsPartitions: () => readonly (KafkaPartitionLog | undefined)[];
  readonly offsets: Map<string, Map<string, Map<number, OffsetValue>>>;
  readonly offsetGroupEmptySince: Map<string, bigint>;
  readonly pendingTransactionalOffsets: Map<string, Map<string, PendingOffsetKey>>;
  readonly abortedOffsetTransactions: Map<number, Map<string, bigint[]>>;
  readonly groups: Map<string, ConsumerGroup>;
  readonly consumerGroups: ReadonlyMap<string, ConsumerGroupState>;
  readonly shareGroups: ReadonlyMap<string, ShareGroupState>;
  readonly streamsGroups: ReadonlyMap<string, StreamsGroupState>;
  readonly logManager: KafkaLogManager;
  partitionFor(groupId: string): number;
  isCoordinatorAvailable(groupId: string): boolean;
  withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T>;
  refreshOffsetLogPartition(partition: number): Promise<void>;
  appendOffsetLogBatch(partition: number, offsetLog: KafkaPartitionLog, batch: Uint8Array): Promise<void>;
}

export class KafkaOffsetCoordinator {
  constructor(private readonly context: KafkaOffsetCoordinatorContext) {}

  private get offsetsTopic(): string { return this.context.offsetsTopic; }
  private get offsetsPartitions(): readonly (KafkaPartitionLog | undefined)[] { return this.context.offsetsPartitions(); }
  private get offsets(): Map<string, Map<string, Map<number, OffsetValue>>> { return this.context.offsets; }
  private get offsetGroupEmptySince(): Map<string, bigint> { return this.context.offsetGroupEmptySince; }
  private get pendingTransactionalOffsets(): Map<string, Map<string, PendingOffsetKey>> {
    return this.context.pendingTransactionalOffsets;
  }
  private get abortedOffsetTransactions(): Map<number, Map<string, bigint[]>> {
    return this.context.abortedOffsetTransactions;
  }
  private get shareGroups(): ReadonlyMap<string, ShareGroupState> { return this.context.shareGroups; }
  private get streamsGroups(): ReadonlyMap<string, StreamsGroupState> { return this.context.streamsGroups; }
  private get groups(): Map<string, ConsumerGroup> { return this.context.groups; }
  private get consumerGroups(): ReadonlyMap<string, ConsumerGroupState> { return this.context.consumerGroups; }
  private get logManager(): KafkaLogManager { return this.context.logManager; }
  private partitionFor(groupId: string): number { return this.context.partitionFor(groupId); }
  private isCoordinatorAvailable(groupId: string): boolean { return this.context.isCoordinatorAvailable(groupId); }
  private withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T> {
    return this.context.withOffsetPartitionMutation(partition, operation);
  }
  private refreshOffsetLogPartition(partition: number): Promise<void> {
    return this.context.refreshOffsetLogPartition(partition);
  }
  private appendOffsetLogBatch(partition: number, offsetLog: KafkaPartitionLog, batch: Uint8Array): Promise<void> {
    return this.context.appendOffsetLogBatch(partition, offsetLog, batch);
  }

async commitOffsets(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion: number;
    readonly retentionTimeMs?: bigint;
    readonly topics: readonly KafkaOffsetCommitTopicRequest[];
  }): Promise<readonly OffsetCommitResponseTopic[]> {
    const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(partition, () => this.commitOffsetsWithPartitionLock(request));
  }

async commitOffsetsWithPartitionLock(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion: number;
    readonly retentionTimeMs?: bigint;
    readonly topics: readonly KafkaOffsetCommitTopicRequest[];
  }): Promise<readonly OffsetCommitResponseTopic[]> {
    const responseTopics = request.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map((partition) => ({
        partitionIndex: partition.partitionIndex,
        errorCode: 0,
      })),
    }));
    const requestError = this.validateOffsetCommitRequest(request);
    if (requestError !== 0) {
      return withTopicPartitionErrors(responseTopics, requestError);
    }

    const now = BigInt(Date.now());
    const requestedRetentionTimeMs = request.retentionTimeMs ?? -1n;
    if (requestedRetentionTimeMs < -1n ||
      (requestedRetentionTimeMs >= 0n && requestedRetentionTimeMs > maxInt64 - now)) {
      return withTopicPartitionErrors(responseTopics, invalidRequest);
    }
    const retentionMs = request.apiVersion >= 5 || requestedRetentionTimeMs === -1n
      ? BigInt(defaultOffsetRetentionMs)
      : requestedRetentionTimeMs;
    const validRecords = this.collectOffsetCommitRecords(
      request,
      responseTopics,
      now,
      retentionMs,
    );
    return this.writeOffsetCommitRecords(request, responseTopics, validRecords, requestedRetentionTimeMs);
  }

  private validateOffsetCommitRequest(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion: number;
  }): number {
    if (request.groupId.length === 0) {
      return invalidGroupId;
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return coordinatorNotAvailable;
    }
    return this.validateOffsetCommitMember(request);
  }

  private collectOffsetCommitRecords(
    request: {
      readonly groupId: string;
      readonly generationId: number;
      readonly memberId: string;
      readonly groupInstanceId?: string | null;
      readonly apiVersion: number;
      readonly topics: readonly KafkaOffsetCommitTopicRequest[];
    },
    responseTopics: Array<{ name: string; partitions: Array<{ partitionIndex: number; errorCode: number }> }>,
    now: bigint,
    retentionMs: bigint,
  ): Array<{
      readonly topicName: string;
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly leaderEpoch: number;
      readonly metadata: string;
      readonly expiresAt: bigint;
      readonly topicId?: string;
      readonly offsetLogPartition: number;
    }> {
    const records: Array<{
      readonly topicName: string;
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly leaderEpoch: number;
      readonly metadata: string;
      readonly expiresAt: bigint;
      readonly topicId?: string;
      readonly offsetLogPartition: number;
    }> = [];

    for (let topicIndex = 0; topicIndex < request.topics.length; topicIndex += 1) {
      const topic = request.topics[topicIndex];
      const responseTopic = responseTopics[topicIndex];
      if (!topic || !responseTopic) {
        continue;
      }
      if (topic.name === offsetsTopic) {
        this.setTopicPartitionError(responseTopic, invalidTopic);
        continue;
      }
      const metadata = this.logManager.getTopicPartitionMetadata(topic.name);
      for (let partitionIndex = 0; partitionIndex < topic.partitions.length; partitionIndex += 1) {
        const requested = topic.partitions[partitionIndex];
        const responsePartition = responseTopic.partitions[partitionIndex];
        if (!requested || !responsePartition) {
          continue;
        }
        const record = this.buildOffsetCommitRecord(
          request,
          topic,
          requested,
          metadata,
          responseTopic,
          partitionIndex,
          now,
          retentionMs,
        );
        if (record) {
          records.push(record);
        }
      }
    }
    return records;
  }

  private buildOffsetCommitRecord(
    request: {
      readonly groupId: string;
      readonly generationId: number;
      readonly memberId: string;
      readonly groupInstanceId?: string | null;
      readonly apiVersion: number;
    },
    topic: KafkaOffsetCommitTopicRequest,
    requested: KafkaOffsetCommitPartitionRequest,
    metadata: readonly unknown[],
    responseTopic: { name: string; partitions: Array<{ partitionIndex: number; errorCode: number }> },
    responsePartitionIndex: number,
    now: bigint,
    retentionMs: bigint,
  ):
    | {
      readonly topicName: string;
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly leaderEpoch: number;
      readonly metadata: string;
      readonly expiresAt: bigint;
      readonly topicId?: string;
      readonly offsetLogPartition: number;
    }
    | undefined {
    const setError = (errorCode: number): undefined => {
      const responsePartition = responseTopic.partitions[responsePartitionIndex];
      if (responsePartition) {
        responseTopic.partitions[responsePartitionIndex] = { ...responsePartition, errorCode };
      }
      return undefined;
    };
    if (!metadata[requested.partitionIndex]) {
      return setError(unknownTopicOrPartition);
    }
    if (requested.committedOffset < 0n || requested.committedOffset > maxInt64) {
      return setError(invalidCommitOffsetSize);
    }
    const memberPartitionError = this.validateModernOffsetCommitPartition(
      request,
      topic.name,
      requested.partitionIndex,
    );
    if (memberPartitionError !== 0) {
      return setError(memberPartitionError);
    }
    const leaderEpoch = request.apiVersion >= 6 ? requested.committedLeaderEpoch ?? -1 : -1;
    if (leaderEpoch < -1) {
      return setError(invalidRequest);
    }
    const committedMetadata = requested.committedMetadata ?? '';
    if (committedMetadata.length > maxOffsetMetadataLength) {
      return setError(offsetMetadataTooLarge);
    }
    return {
      topicName: topic.name,
      partitionIndex: requested.partitionIndex,
      offset: requested.committedOffset,
      leaderEpoch,
      metadata: committedMetadata,
      expiresAt: now + retentionMs,
      ...(request.apiVersion >= 10 && topic.topicId !== undefined ? { topicId: topic.topicId } : {}),
      offsetLogPartition: this.partitionFor(request.groupId),
    };
  }

  private setTopicPartitionError(
    topic: { partitions: Array<{ partitionIndex: number; errorCode: number }> },
    errorCode: number,
  ): void {
    for (let index = 0; index < topic.partitions.length; index += 1) {
      const partition = topic.partitions[index];
      if (partition) {
        topic.partitions[index] = { ...partition, errorCode };
      }
    }
  }

  private async writeOffsetCommitRecords(
    request: { readonly groupId: string; readonly apiVersion: number },
    responseTopics: Array<{ name: string; partitions: Array<{ partitionIndex: number; errorCode: number }> }>,
    validRecords: readonly {
      readonly topicName: string;
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly leaderEpoch: number;
      readonly metadata: string;
      readonly expiresAt: bigint;
      readonly topicId?: string;
      readonly offsetLogPartition: number;
    }[],
    requestedRetentionTimeMs: bigint,
  ): Promise<readonly OffsetCommitResponseTopic[]> {
    if (validRecords.length === 0) {
      return responseTopics;
    }
    const offsetLog = this.offsetsPartitions[validRecords[0]?.offsetLogPartition ?? -1];
    if (!offsetLog || validRecords.some((record) => record.offsetLogPartition !== validRecords[0]?.offsetLogPartition)) {
      return withPartitionErrors(responseTopics, validRecords, coordinatorNotAvailable);
    }
    const timestamp = Date.now();
    let batch: Uint8Array;
    try {
      batch = encodeRecordBatch(validRecords.map((record) => ({
        key: encodeOffsetCommitKey(request.groupId, record.topicName, record.partitionIndex),
        value: encodeOffsetCommitValue(record, request.apiVersion, requestedRetentionTimeMs, BigInt(timestamp)),
        timestamp,
      })), this.logManager.maxBatchBytes);
    } catch {
      return withPartitionErrors(responseTopics, validRecords, invalidRequest);
    }
    try {
      await this.appendOffsetLogBatch(validRecords[0]?.offsetLogPartition ?? -1, offsetLog, batch);
    } catch (cause) {
      const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      return withPartitionErrors(responseTopics, validRecords, errorCode);
    }
    await this.refreshOffsetLogPartition(validRecords[0]?.offsetLogPartition ?? -1);
    return responseTopics;
  }

async commitTransactionalOffsets(
    request: KafkaTxnOffsetCommitRequestForCoordinator,
    transactionManager: KafkaTransactionManager,
  ): Promise<readonly OffsetCommitResponseTopic[]> {
    const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(
      partition,
      () => this.commitTransactionalOffsetsWithPartitionLock(request, transactionManager),
    );
  }

async commitTransactionalOffsetsWithPartitionLock(
    request: KafkaTxnOffsetCommitRequestForCoordinator,
    transactionManager: KafkaTransactionManager,
  ): Promise<readonly OffsetCommitResponseTopic[]> {
    const responseTopics = request.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: 0 })),
    }));
    const requestError = this.validateTransactionalOffsetCommitRequest(request);
    if (requestError !== 0) {
      return withTopicPartitionErrors(responseTopics, requestError);
    }
    const validRecords = this.collectTransactionalOffsetCommitRecords(request, responseTopics);
    return this.writeTransactionalOffsetCommitRecords(request, responseTopics, validRecords, transactionManager);
  }

  private validateTransactionalOffsetCommitRequest(
    request: KafkaTxnOffsetCommitRequestForCoordinator,
  ): number {
    if (!request.groupId) {
      return invalidGroupId;
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return coordinatorNotAvailable;
    }
    return this.validateOffsetCommitMember({
      groupId: request.groupId,
      generationId: request.generationIdOrMemberEpoch ?? -1,
      memberId: request.memberId ?? '',
      groupInstanceId: request.groupInstanceId ?? null,
      apiVersion: request.apiVersion,
      isTransactional: true,
    });
  }

  private collectTransactionalOffsetCommitRecords(
    request: KafkaTxnOffsetCommitRequestForCoordinator,
    responseTopics: Array<{ name: string; partitions: Array<{ partitionIndex: number; errorCode: number }> }>,
  ): Array<{
      readonly topicName: string;
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly leaderEpoch: number;
      readonly metadata: string;
      readonly topicId?: string;
      readonly offsetLogPartition: number;
    }> {
    const records: Array<{
      readonly topicName: string;
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly leaderEpoch: number;
      readonly metadata: string;
      readonly topicId?: string;
      readonly offsetLogPartition: number;
    }> = [];
    for (let topicIndex = 0; topicIndex < request.topics.length; topicIndex += 1) {
      const topic = request.topics[topicIndex];
      const responseTopic = responseTopics[topicIndex];
      if (!topic || !responseTopic) {
        continue;
      }
      if (topic.name === offsetsTopic) {
        this.setTopicPartitionError(responseTopic, invalidTopic);
        continue;
      }
      const metadata = this.logManager.getTopicPartitionMetadata(topic.name);
      for (let partitionIndex = 0; partitionIndex < topic.partitions.length; partitionIndex += 1) {
        const requested = topic.partitions[partitionIndex];
        const responsePartition = responseTopic.partitions[partitionIndex];
        if (!requested || !responsePartition) {
          continue;
        }
        const record = this.buildTransactionalOffsetCommitRecord(
          request,
          topic,
          requested,
          metadata,
          responseTopic,
          partitionIndex,
        );
        if (record) {
          records.push(record);
        }
      }
    }
    return records;
  }

  private buildTransactionalOffsetCommitRecord(
    request: KafkaTxnOffsetCommitRequestForCoordinator,
    topic: KafkaTxnOffsetCommitRequestForCoordinator['topics'][number],
    requested: KafkaTxnOffsetCommitRequestForCoordinator['topics'][number]['partitions'][number],
    metadata: readonly unknown[],
    responseTopic: { partitions: Array<{ partitionIndex: number; errorCode: number }> },
    responsePartitionIndex: number,
  ):
    | {
      readonly topicName: string;
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly leaderEpoch: number;
      readonly metadata: string;
      readonly topicId?: string;
      readonly offsetLogPartition: number;
    }
    | undefined {
    const setError = (errorCode: number): undefined => {
      const responsePartition = responseTopic.partitions[responsePartitionIndex];
      if (responsePartition) {
        responseTopic.partitions[responsePartitionIndex] = { ...responsePartition, errorCode };
      }
      return undefined;
    };
    if (request.apiVersion >= 6 && topic.topicId === undefined) {
      return setError(unknownTopicId);
    }
    if (!metadata[requested.partitionIndex]) {
      return setError(unknownTopicOrPartition);
    }
    if (requested.committedOffset < 0n || requested.committedOffset > maxInt64) {
      return setError(invalidCommitOffsetSize);
    }
    const partitionMemberError = this.validateModernOffsetCommitPartition({
      groupId: request.groupId,
      generationId: request.generationIdOrMemberEpoch ?? -1,
      memberId: request.memberId ?? '',
      apiVersion: request.apiVersion,
      isTransactional: true,
    }, topic.name, requested.partitionIndex);
    if (partitionMemberError !== 0) {
      return setError(partitionMemberError);
    }
    const committedMetadata = requested.committedMetadata ?? '';
    if (committedMetadata.length > maxOffsetMetadataLength) {
      return setError(offsetMetadataTooLarge);
    }
    return {
      topicName: topic.name,
      partitionIndex: requested.partitionIndex,
      offset: requested.committedOffset,
      leaderEpoch: requested.committedLeaderEpoch ?? -1,
      metadata: committedMetadata,
      ...(topic.topicId === undefined ? {} : { topicId: topic.topicId }),
      offsetLogPartition: this.partitionFor(request.groupId),
    };
  }

  private async writeTransactionalOffsetCommitRecords(
    request: KafkaTxnOffsetCommitRequestForCoordinator,
    responseTopics: Array<{ name: string; partitions: Array<{ partitionIndex: number; errorCode: number }> }>,
    validRecords: readonly {
      readonly topicName: string;
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly leaderEpoch: number;
      readonly metadata: string;
      readonly topicId?: string;
      readonly offsetLogPartition: number;
    }[],
    transactionManager: KafkaTransactionManager,
  ): Promise<readonly OffsetCommitResponseTopic[]> {
    if (validRecords.length === 0) {
      return responseTopics;
    }
    const offsetLog = this.offsetsPartitions[validRecords[0]?.offsetLogPartition ?? -1];
    if (!offsetLog || validRecords.some((record) => record.offsetLogPartition !== validRecords[0]?.offsetLogPartition)) {
      return withPartitionErrors(responseTopics, validRecords, coordinatorNotAvailable);
    }

    const timestamp = Date.now();
    const records = validRecords.map((record) => ({
      key: encodeOffsetCommitKey(request.groupId, record.topicName, record.partitionIndex),
      value: request.apiVersion >= 6
        ? encodeOffsetCommitValueV4(
          record.offset,
          record.leaderEpoch,
          record.metadata,
          BigInt(timestamp),
          record.topicId ?? zeroKafkaTopicId,
        )
        : encodeOffsetCommitValueV3(record.offset, record.leaderEpoch, record.metadata, BigInt(timestamp)),
      timestamp,
    }));
    try {
      await transactionManager.appendCoordinatorGeneratedTransactionalBatch(
        request.transactionalId,
        request.producerId,
        request.producerEpoch,
        offsetsTopic,
        validRecords[0]?.offsetLogPartition ?? -1,
        records,
      );
    } catch (cause) {
      const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      return withPartitionErrors(responseTopics, validRecords, errorCode);
    }

    for (const record of validRecords) {
      this.addPendingTransactionalOffset(request.producerId, record.offsetLogPartition, {
        groupId: request.groupId,
        topic: record.topicName,
        partitionIndex: record.partitionIndex,
      });
    }

    return responseTopics;
  }

async deleteOffsets(request: KafkaOffsetDeleteRequestOptions): Promise<KafkaOffsetDeleteResponse> {
    const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(
      partition,
      () => this.deleteOffsetsWithPartitionLock(request, partition),
    );
  }

async deleteOffsetsWithPartitionLock(
    request: KafkaOffsetDeleteRequestOptions,
    offsetLogPartition: number,
  ): Promise<KafkaOffsetDeleteResponse> {
    const groupError = await this.validateOffsetDeleteGroup(request, offsetLogPartition);
    if (groupError !== 0) {
      return { errorCode: groupError, throttleTimeMs: 0, topics: [] };
    }
    const group = this.groups.get(request.groupId);
    const hasModernGroup = this.consumerGroups.has(request.groupId) || this.streamsGroups.has(request.groupId);
    const subscribedTopics = group ? subscribedTopicsForGroup(group) : null;

    const responseTopics = request.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map((partitionIndex) => ({ partitionIndex, errorCode: 0 })),
    }));
    const tombstones = this.collectOffsetDeleteTombstones(
      request,
      group,
      hasModernGroup,
      subscribedTopics,
      responseTopics,
    );
    if (tombstones.size === 0) {
      return { errorCode: 0, throttleTimeMs: 0, topics: responseTopics };
    }
    const offsetLog = this.offsetsPartitions[offsetLogPartition];
    if (!offsetLog) {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, topics: [] };
    }
    const timestamp = Date.now();
    let batch: Uint8Array;
    try {
      batch = encodeRecordBatch([...tombstones.values()].map((key) => ({
        key,
        value: null,
        timestamp,
      })), this.logManager.maxBatchBytes);
    } catch {
      return { errorCode: invalidRequest, throttleTimeMs: 0, topics: [] };
    }
    try {
      await this.appendOffsetLogBatch(offsetLogPartition, offsetLog, batch);
      await this.refreshOffsetLogPartition(offsetLogPartition);
    } catch (cause) {
      const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      return { errorCode, throttleTimeMs: 0, topics: [] };
    }
    return { errorCode: 0, throttleTimeMs: 0, topics: responseTopics };
  }

  private async validateOffsetDeleteGroup(
    request: KafkaOffsetDeleteRequestOptions,
    offsetLogPartition: number,
  ): Promise<number> {
    if (request.groupId.length === 0) {
      return invalidGroupId;
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return coordinatorNotAvailable;
    }
    try {
      await this.refreshOffsetLogPartition(offsetLogPartition);
    } catch {
      return coordinatorNotAvailable;
    }
    if (this.shareGroups.has(request.groupId)) {
      return groupIdNotFound;
    }
    const group = this.groups.get(request.groupId);
    if (group && group.members.size > 0 && group.protocolType !== 'consumer') {
      return nonEmptyGroup;
    }
    const hasModernGroup = this.consumerGroups.has(request.groupId) || this.streamsGroups.has(request.groupId);
    if (!group && !hasModernGroup && !this.hasCommittedOffsets(request.groupId) &&
      !this.hasPendingTransactionalOffsets(request.groupId)) {
      return groupIdNotFound;
    }
    return 0;
  }

  private collectOffsetDeleteTombstones(
    request: KafkaOffsetDeleteRequestOptions,
    group: ConsumerGroup | undefined,
    hasModernGroup: boolean,
    subscribedTopics: Set<string> | null,
    responseTopics: Array<{ name: string; partitions: Array<{ partitionIndex: number; errorCode: number }> }>,
  ): Map<string, Uint8Array> {
    const tombstones = new Map<string, Uint8Array>();
    for (let topicIndex = 0; topicIndex < request.topics.length; topicIndex += 1) {
      const topic = request.topics[topicIndex];
      const responseTopic = responseTopics[topicIndex];
      if (!topic || !responseTopic) {
        continue;
      }
      const topicPartitions = this.logManager.getTopicPartitionMetadata(topic.name);
      for (let partitionIndex = 0; partitionIndex < topic.partitions.length; partitionIndex += 1) {
        const requestedPartition = topic.partitions[partitionIndex];
        const responsePartition = responseTopic.partitions[partitionIndex];
        if (requestedPartition === undefined || !responsePartition) {
          continue;
        }
        this.addOffsetDeleteTombstoneIfNeeded(
          request.groupId,
          topic.name,
          requestedPartition,
          topicPartitions,
          group,
          hasModernGroup,
          subscribedTopics,
          responseTopic,
          partitionIndex,
          tombstones,
        );
      }
    }
    return tombstones;
  }

  private addOffsetDeleteTombstoneIfNeeded(
    groupId: string,
    topicName: string,
    partitionIndex: number,
    topicPartitions: readonly { readonly partition: number }[],
    group: ConsumerGroup | undefined,
    hasModernGroup: boolean,
    subscribedTopics: Set<string> | null,
    responseTopic: { partitions: Array<{ partitionIndex: number; errorCode: number }> },
    responsePartitionIndex: number,
    tombstones: Map<string, Uint8Array>,
  ): void {
    const responsePartition = responseTopic.partitions[responsePartitionIndex];
    if (!responsePartition) {
      return;
    }
    if (!topicPartitions.some(({ partition }) => partition === partitionIndex)) {
      responseTopic.partitions[responsePartitionIndex] = {
        ...responsePartition,
        errorCode: unknownTopicOrPartition,
      };
      return;
    }
    if (this.isGroupSubscribedToOffsetTopic(groupId, topicName, group, hasModernGroup, subscribedTopics)) {
      responseTopic.partitions[responsePartitionIndex] = {
        ...responsePartition,
        errorCode: groupSubscribedToTopic,
      };
      return;
    }
    const hasCommittedOffset = this.getOffset(groupId, topicName, partitionIndex) !== undefined;
    const hasPendingOffset = this.hasPendingTransactionalOffset(groupId, topicName, partitionIndex);
    if (hasCommittedOffset || hasPendingOffset) {
      tombstones.set(
        offsetKeyIdentity(groupId, topicName, partitionIndex),
        encodeOffsetCommitKey(groupId, topicName, partitionIndex),
      );
    }
  }

  private isGroupSubscribedToOffsetTopic(
    groupId: string,
    topicName: string,
    group: ConsumerGroup | undefined,
    hasModernGroup: boolean,
    subscribedTopics: Set<string> | null,
  ): boolean {
    const classicGroupSubscribed = group !== undefined && group.members.size > 0 &&
      group.protocolType === 'consumer' &&
      (subscribedTopics === null || subscribedTopics.has(topicName));
    const modernGroupSubscribed = hasModernGroup && this.shouldRetainActiveGroupOffset(groupId, topicName);
    return classicGroupSubscribed || modernGroupSubscribed;
  }

async fetchOffsets(groupId: string, topics: readonly KafkaOffsetFetchTopicRequest[]): Promise<readonly {
    readonly name: string;
    readonly partitions: readonly {
      readonly partitionIndex: number;
      readonly committedOffset: bigint;
      readonly committedLeaderEpoch: number;
      readonly metadata: string | null;
      readonly errorCode: number;
    }[];
  }[]> {
    return (await this.fetchOffsetsResult(groupId, topics)).topics;
  }

async fetchOffsetsResult(
    groupId: string,
    topics: readonly KafkaOffsetFetchTopicRequest[] | null,
    options: {
      readonly apiVersion?: number;
      readonly memberId?: string | null;
      readonly memberEpoch?: number;
      readonly requireStable?: boolean;
    } = {},
  ): Promise<{
    readonly errorCode: number;
    readonly topics: readonly {
      readonly name: string;
      readonly partitions: readonly {
        readonly partitionIndex: number;
        readonly committedOffset: bigint;
        readonly committedLeaderEpoch: number;
        readonly metadata: string | null;
        readonly errorCode: number;
      }[];
    }[];
  }> {
    const partition = this.offsetsPartitions.length === 0 ? -1 : this.partitionFor(groupId);
    return this.withOffsetPartitionMutation(partition, async () => {
      let baseErrorCode = 0;
      if (groupId.length === 0) {
        baseErrorCode = invalidGroupId;
      } else if (!this.isCoordinatorAvailable(groupId)) {
        baseErrorCode = coordinatorNotAvailable;
      }
      if (baseErrorCode === 0) {
        await this.refreshOffsetLogPartition(partition);
      }
      const shareGroup = this.shareGroups.has(groupId);
      const memberErrorCode = baseErrorCode === 0 && !shareGroup && (options.apiVersion ?? 0) >= 9
        ? this.validateOffsetFetchMember({
          groupId,
          memberId: options.memberId ?? null,
          memberEpoch: options.memberEpoch ?? -1,
        })
        : 0;
      const errorCode = baseErrorCode || memberErrorCode;
      const groupOffsets = shareGroup ? undefined : this.offsets.get(groupId);
      const requestedTopics: readonly KafkaOffsetFetchTopicRequest[] = topics ?? [...(groupOffsets?.entries() ?? [])]
        .map(([name, partitions]) => ({
          name,
          partitions: [...partitions.keys()].filter((partitionIndex) =>
            this.getOffset(groupId, name, partitionIndex) !== undefined),
        }))
        .filter((topic) => topic.partitions.length > 0);
      const responseTopics = requestedTopics.map((topic) => ({
        name: topic.name,
        partitions: topic.partitions.map((partitionIndex) => {
          const partitionErrorCode = errorCode || (
            options.requireStable && this.hasPendingTransactionalOffset(groupId, topic.name, partitionIndex)
              ? unstableOffsetCommit
              : 0
          );
          const storedValue = partitionErrorCode === 0 && !shareGroup
            ? this.getOffset(groupId, topic.name, partitionIndex)
            : undefined;
          const mismatchedTopicId = topic.topicId !== undefined && topic.topicId !== zeroKafkaTopicId &&
            storedValue?.topicId !== undefined && storedValue.topicId !== zeroKafkaTopicId &&
            storedValue.topicId !== topic.topicId;
          const value = mismatchedTopicId ? undefined : storedValue;
          return {
            partitionIndex,
            committedOffset: value?.offset ?? -1n,
            committedLeaderEpoch: value?.leaderEpoch ?? -1,
            metadata: value?.metadata ?? '',
            errorCode: partitionErrorCode,
          };
        }),
      }));
      return { errorCode, topics: responseTopics };
    });
  }

validateOffsetCommitMember(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion?: number;
    readonly isTransactional?: boolean;
  }): number {
    const groupIdNotFoundVersion = request.isTransactional ? 6 : 9;
    if (this.shareGroups.has(request.groupId)) {
      return (request.apiVersion ?? 0) >= groupIdNotFoundVersion ? groupIdNotFound : illegalGeneration;
    }
    const consumerGroup = this.consumerGroups.get(request.groupId);
    if (consumerGroup) {
      return this.validateConsumerGroupOffsetCommitMember(request, consumerGroup);
    }
    const group = this.groups.get(request.groupId);
    if (group) {
      return this.validateClassicGroupOffsetCommitMember(request, group);
    }
    const streamsGroup = this.streamsGroups.get(request.groupId);
    if (streamsGroup) {
      return this.validateStreamsGroupOffsetCommitMember(request, streamsGroup);
    }
    return this.validateUnknownGroupOffsetCommitMember(request, groupIdNotFoundVersion);
  }

  private validateConsumerGroupOffsetCommitMember(
    request: {
      readonly generationId: number;
      readonly memberId: string;
      readonly apiVersion?: number;
      readonly isTransactional?: boolean;
      readonly groupInstanceId?: string | null;
    },
    group: ConsumerGroupState,
  ): number {
    if (request.generationId < 0 && group.members.size === 0) {
      return 0;
    }
    if (this.isEmptyTransactionalMemberRequest(request)) {
      return 0;
    }
    const member = group.members.get(request.memberId);
    if (!member) {
      return unknownMemberId;
    }
    if (!request.isTransactional && member.metadata.classicMemberMetadata === null && (request.apiVersion ?? 0) < 9) {
      return unsupportedVersion;
    }
    if (request.generationId > member.currentAssignment.memberEpoch) {
      return this.offsetCommitMemberEpochError(request, member.metadata.classicMemberMetadata !== null);
    }
    return 0;
  }

  private validateClassicGroupOffsetCommitMember(
    request: {
      readonly generationId: number;
      readonly memberId: string;
      readonly groupInstanceId?: string | null;
      readonly isTransactional?: boolean;
    },
    group: ConsumerGroup,
  ): number {
    if (request.generationId < 0 && group.members.size === 0) {
      return 0;
    }
    if (this.isEmptyTransactionalMemberRequest(request)) {
      return 0;
    }
    if (!request.isTransactional && request.generationId < 0 && request.memberId.length === 0 &&
      request.groupInstanceId == null) {
      return unknownMemberId;
    }
    const validatesMembership = request.generationId >= 0 || request.memberId.length > 0 ||
      request.groupInstanceId != null;
    if (validatesMembership) {
      const instanceError = this.validateClassicGroupInstance(request, group);
      if (instanceError !== 0) {
        return instanceError;
      }
      const member = group.members.get(request.memberId);
      if (!member) {
        return unknownMemberId;
      }
      if (request.generationId !== group.generationId) {
        return illegalGeneration;
      }
    }
    if (!request.isTransactional && group.state === 'completing') {
      return rebalanceInProgress;
    }
    return 0;
  }

  private validateClassicGroupInstance(
    request: { readonly memberId: string; readonly groupInstanceId?: string | null },
    group: ConsumerGroup,
  ): number {
    if (request.groupInstanceId == null) {
      return 0;
    }
    const staticMember = [...group.members.values()].find((member) =>
      member.groupInstanceId === request.groupInstanceId);
    if (!staticMember) {
      return unknownMemberId;
    }
    return staticMember.memberId === request.memberId ? 0 : fencedInstanceId;
  }

  private validateStreamsGroupOffsetCommitMember(
    request: {
      readonly generationId: number;
      readonly memberId: string;
      readonly apiVersion?: number;
      readonly isTransactional?: boolean;
    },
    group: StreamsGroupState,
  ): number {
    if (request.generationId < 0 && group.members.size === 0) {
      return 0;
    }
    if (this.isEmptyTransactionalMemberRequest(request)) {
      return 0;
    }
    const member = group.members.get(request.memberId);
    if (!member?.metadata) {
      return unknownMemberId;
    }
    if (!request.isTransactional && (request.apiVersion ?? 0) < 9) {
      return unsupportedVersion;
    }
    if (request.generationId > (member.currentAssignment?.memberEpoch ?? 0)) {
      return this.offsetCommitMemberEpochError(request);
    }
    return 0;
  }

  private isEmptyTransactionalMemberRequest(request: {
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly isTransactional?: boolean;
  }): boolean {
    return request.isTransactional === true && request.generationId === -1 && request.memberId.length === 0 &&
      request.groupInstanceId == null;
  }

  private validateUnknownGroupOffsetCommitMember(
    request: { readonly generationId: number; readonly apiVersion?: number },
    groupIdNotFoundVersion: number,
  ): number {
    if (request.generationId < 0) {
      return 0;
    }
    return (request.apiVersion ?? 0) >= groupIdNotFoundVersion ? groupIdNotFound : illegalGeneration;
  }

validateModernOffsetCommitPartition(
    request: {
      readonly groupId: string;
      readonly generationId: number;
      readonly memberId: string;
      readonly apiVersion: number;
      readonly isTransactional?: boolean;
    },
    topicName: string,
    partitionIndex: number,
  ): number {
    const group = this.consumerGroups.get(request.groupId);
    const member = group?.members.get(request.memberId);
    const consumerGroupError = group && member
      ? this.validateConsumerGroupOffsetCommitPartition(request, member, topicName, partitionIndex)
      : undefined;
    if (consumerGroupError !== undefined) {
      return consumerGroupError;
    }
    const streamsGroup = this.streamsGroups.get(request.groupId);
    const streamsMember = streamsGroup?.members.get(request.memberId);
    const streamsGroupError = streamsGroup && streamsMember?.metadata
      ? this.validateStreamsGroupOffsetCommitPartition(request, streamsGroup, streamsMember, topicName, partitionIndex)
      : undefined;
    if (streamsGroupError !== undefined) {
      return streamsGroupError;
    }
    return 0;
  }

  private validateConsumerGroupOffsetCommitPartition(
    request: {
      readonly groupId: string;
      readonly generationId: number;
      readonly apiVersion: number;
      readonly isTransactional?: boolean;
    },
    member: ConsumerGroupMemberState,
    topicName: string,
    partitionIndex: number,
  ): number | undefined {
    if (request.generationId >= member.currentAssignment.memberEpoch) {
      return undefined;
    }
    const topicId = this.logManager.getTopicId(topicName);
    if (topicId === undefined) {
      return 0;
    }
    const assignmentEpoch = this.findConsumerGroupPartitionAssignmentEpoch(
      member,
      consumerGroupPartitionKey(topicId, partitionIndex),
    );
    if (assignmentEpoch === undefined || request.generationId < assignmentEpoch) {
      return this.offsetCommitMemberEpochError(request, member.metadata.classicMemberMetadata !== null);
    }
    return 0;
  }

  private findConsumerGroupPartitionAssignmentEpoch(
    member: ConsumerGroupMemberState,
    key: string,
  ): number | undefined {
    const assignedEpoch = flattenConsumerGroupPartitions(member.currentAssignment.assignedPartitions)
      .find((partition) => consumerGroupPartitionKey(partition.topicId, partition.partition) === key)?.assignmentEpoch;
    if (assignedEpoch !== undefined) {
      return assignedEpoch;
    }
    return flattenConsumerGroupPartitions(member.currentAssignment.partitionsPendingRevocation)
      .find((partition) => consumerGroupPartitionKey(partition.topicId, partition.partition) === key)?.assignmentEpoch;
  }

  private validateStreamsGroupOffsetCommitPartition(
    request: {
      readonly generationId: number;
      readonly apiVersion: number;
      readonly isTransactional?: boolean;
    },
    group: StreamsGroupState,
    member: StreamsGroupMemberState,
    topicName: string,
    partitionIndex: number,
  ): number | undefined {
    if (request.generationId >= (member.currentAssignment?.memberEpoch ?? 0)) {
      return undefined;
    }
    const subtopology = group.topology?.subtopologies.find(({ sourceTopics, repartitionSourceTopics }) =>
      sourceTopics.includes(topicName) || repartitionSourceTopics.some(({ name }) => name === topicName));
    if (!subtopology) {
      return this.offsetCommitMemberEpochError(request);
    }
    const assignments = [
      ...(member.currentAssignment?.activeTasks ?? []),
      ...(member.currentAssignment?.activeTasksPendingRevocation ?? []),
    ];
    for (const task of assignments) {
      const taskError = this.validateStreamsTaskOffsetCommitPartition(request, task, subtopology.subtopologyId, partitionIndex, member);
      if (taskError !== undefined) {
        return taskError;
      }
    }
    return this.offsetCommitMemberEpochError(request);
  }

  private validateStreamsTaskOffsetCommitPartition(
    request: { readonly generationId: number; readonly apiVersion: number; readonly isTransactional?: boolean },
    task: NonNullable<StreamsGroupMemberState['currentAssignment']>['activeTasks'][number],
    subtopologyId: string,
    partitionIndex: number,
    member: StreamsGroupMemberState,
  ): number | undefined {
    if (task.subtopologyId !== subtopologyId) {
      return undefined;
    }
    const partitionPosition = task.partitions.indexOf(partitionIndex);
    if (partitionPosition < 0) {
      return undefined;
    }
    const assignmentEpoch = task.assignmentEpochs?.[partitionPosition] ?? member.currentAssignment?.memberEpoch;
    return assignmentEpoch !== undefined && request.generationId >= assignmentEpoch
      ? 0
      : this.offsetCommitMemberEpochError(request);
  }

private offsetCommitMemberEpochError(
  request: { readonly apiVersion?: number; readonly isTransactional?: boolean },
  classicMember = false,
): number {
  return classicMember || (request.isTransactional === true && (request.apiVersion ?? 0) < 6)
    ? illegalGeneration
    : staleMemberEpoch;
}

validateOffsetFetchMember(request: {
    readonly groupId: string;
    readonly memberId: string | null;
    readonly memberEpoch: number;
  }): number {
    if (request.memberId === null && request.memberEpoch < 0) {
      return 0;
    }
    const consumerGroup = this.consumerGroups.get(request.groupId);
    if (consumerGroup) {
      const member = request.memberId === null ? undefined : consumerGroup.members.get(request.memberId);
      if (!member) {
        return unknownMemberId;
      }
      if (request.memberEpoch === member.currentAssignment.memberEpoch) {
        return 0;
      }
      return member.metadata.classicMemberMetadata === null ? staleMemberEpoch : illegalGeneration;
    }
    const streamsGroup = this.streamsGroups.get(request.groupId);
    if (streamsGroup) {
      const member = request.memberId === null ? undefined : streamsGroup.members.get(request.memberId);
      if (!member?.metadata) {
        return unknownMemberId;
      }
      return request.memberEpoch === (member.currentAssignment?.memberEpoch ?? 0)
        ? 0
        : staleMemberEpoch;
    }
    return 0;
  }

setOffset(groupId: string, topic: string, partition: number, value: OffsetValue): void {
    let groupOffsets = this.offsets.get(groupId);
    if (!groupOffsets) {
      groupOffsets = new Map();
      this.offsets.set(groupId, groupOffsets);
    }
    let topicOffsets = groupOffsets.get(topic);
    if (!topicOffsets) {
      topicOffsets = new Map();
      groupOffsets.set(topic, topicOffsets);
    }
    topicOffsets.set(partition, value);
  }

deleteOffset(groupId: string, topic: string, partition: number): void {
    const groupOffsets = this.offsets.get(groupId);
    const topicOffsets = groupOffsets?.get(topic);
    topicOffsets?.delete(partition);
    if (topicOffsets?.size === 0) {
      groupOffsets?.delete(topic);
    }
    if (groupOffsets?.size === 0) {
      this.offsets.delete(groupId);
      this.offsetGroupEmptySince.delete(groupId);
      this.removeEmptySimpleClassicGroup(groupId);
    }
  }

private removeEmptySimpleClassicGroup(groupId: string): void {
    if (this.offsets.has(groupId) || this.hasPendingTransactionalOffsets(groupId)) {
      return;
    }
    const group = this.groups.get(groupId);
    if (group?.simple && group.persisted === false && group.members.size === 0) {
      this.groups.delete(groupId);
    }
  }

getOffset(groupId: string, topic: string, partition: number): OffsetValue | undefined {
    const value = this.offsets.get(groupId)?.get(topic)?.get(partition);
    if (!value) {
      return undefined;
    }
    const groupActive = this.isOffsetGroupActive(groupId);
    if (groupActive && this.shouldRetainActiveGroupOffset(groupId, topic)) {
      return value;
    }
    const emptySince = groupActive ? undefined : this.offsetGroupEmptySince.get(groupId);
    const expirationTime = emptySince === undefined
      ? value.expiresAt
      : (value.committedAt > emptySince ? value.committedAt : emptySince) + value.retentionMs;
    if (expirationTime >= 0n && expirationTime <= BigInt(Date.now())) {
      this.deleteOffset(groupId, topic, partition);
      return undefined;
    }
    return value;
  }

isOffsetGroupActive(groupId: string): boolean {
    return (this.groups.get(groupId)?.members.size ?? 0) > 0 ||
      [...(this.consumerGroups.get(groupId)?.members.values() ?? [])]
        .some((member) => member.currentAssignment.memberEpoch !== -2) ||
      [...(this.streamsGroups.get(groupId)?.members.values() ?? [])]
        .some((member) => member.metadata !== null);
  }

shouldRetainActiveGroupOffset(groupId: string, topic: string): boolean {
    const classicGroup = this.groups.get(groupId);
    if (classicGroup && classicGroup.members.size > 0) {
      if (classicGroup.protocolType !== 'consumer' || classicGroup.state !== 'stable') {
        return true;
      }
      const subscribedTopics = subscribedTopicsForGroup(classicGroup);
      return subscribedTopics === null || subscribedTopics.has(topic);
    }

    const consumerGroup = this.consumerGroups.get(groupId);
    for (const member of consumerGroup?.members.values() ?? []) {
      if (member.currentAssignment.memberEpoch === -2) {
        continue;
      }
      if (member.metadata.subscribedTopicNames.includes(topic)) {
        return true;
      }
      if (member.metadata.subscribedTopicRegex !== null) {
        const expression = compileConsumerGroupRegex(member.metadata.subscribedTopicRegex);
        if (expression === null || expression.matches(topic)) {
          return true;
        }
      }
    }

    const streamsGroup = this.streamsGroups.get(groupId);
    if (streamsGroup && [...streamsGroup.members.values()].some((member) => member.metadata !== null)) {
      return streamsGroup.topology?.subtopologies.some(({ sourceTopics }) => sourceTopics.includes(topic)) ?? false;
    }
    return false;
  }

updateOffsetGroupEmptySince(
    groupId: string,
    wasActive: boolean,
    timestamp: bigint,
    memberRemoved: boolean,
  ): void {
    if (this.isOffsetGroupActive(groupId)) {
      this.offsetGroupEmptySince.delete(groupId);
    } else if (wasActive || memberRemoved) {
      this.offsetGroupEmptySince.set(groupId, timestamp);
    }
  }

hasCommittedOffsets(groupId: string): boolean {
    const topics = this.offsets.get(groupId);
    if (!topics) {
      return false;
    }
    for (const [topic, partitions] of topics) {
      for (const partition of partitions.keys()) {
        if (this.getOffset(groupId, topic, partition) !== undefined) {
          return true;
        }
      }
    }
    return false;
  }

hasPendingTransactionalOffsets(groupId: string): boolean {
    return this.pendingOffsetKeysForGroup(groupId).length > 0;
  }

hasPendingTransactionalOffset(groupId: string, topic: string, partitionIndex: number): boolean {
    const offsetLogPartition = this.partitionFor(groupId);
    const identity = `${offsetLogPartition}\u0000${offsetKeyIdentity(groupId, topic, partitionIndex)}`;
    for (const pendingOffsets of this.pendingTransactionalOffsets.values()) {
      if (pendingOffsets.has(identity)) {
        return true;
      }
    }
    return false;
  }

pendingOffsetKeysForGroup(groupId: string): PendingOffsetKey[] {
    const pending: PendingOffsetKey[] = [];
    for (const pendingOffsets of this.pendingTransactionalOffsets.values()) {
      for (const offset of pendingOffsets.values()) {
        if (offset.groupId === groupId) {
          pending.push(offset);
        }
      }
    }
    return pending;
  }

pendingOffsetGroupIds(): Set<string> {
    const groupIds = new Set<string>();
    for (const pendingOffsets of this.pendingTransactionalOffsets.values()) {
      for (const offset of pendingOffsets.values()) {
        groupIds.add(offset.groupId);
      }
    }
    return groupIds;
  }

addPendingTransactionalOffset(producerId: bigint, offsetLogPartition: number, offset: PendingOffsetKey): void {
    const producerKey = producerId.toString();
    let pendingOffsets = this.pendingTransactionalOffsets.get(producerKey);
    if (!pendingOffsets) {
      pendingOffsets = new Map();
      this.pendingTransactionalOffsets.set(producerKey, pendingOffsets);
    }
    pendingOffsets.set(
      `${offsetLogPartition}\u0000${offsetKeyIdentity(offset.groupId, offset.topic, offset.partitionIndex)}`,
      offset,
    );
  }

  clearPendingTransactionalOffsets(producerId: bigint, offsetLogPartition: number): string[] {
    const producerKey = producerId.toString();
    const pendingOffsets = this.pendingTransactionalOffsets.get(producerKey);
    if (!pendingOffsets) {
      return [];
    }
    const partitionPrefix = `${offsetLogPartition}\u0000`;
    const affectedGroupIds = new Set<string>();
    for (const identity of pendingOffsets.keys()) {
      if (identity.startsWith(partitionPrefix)) {
        const pending = pendingOffsets.get(identity);
        if (pending) {
          affectedGroupIds.add(pending.groupId);
        }
        pendingOffsets.delete(identity);
      }
    }
    if (pendingOffsets.size === 0) {
      this.pendingTransactionalOffsets.delete(producerKey);
    }
    return [...affectedGroupIds];
  }
}
