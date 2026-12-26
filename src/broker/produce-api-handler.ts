import { debuglog } from 'node:util';
import { KafkaCorruptMessageError, KafkaMetadataCommitTimeoutError, KafkaProduceError, KafkaProtocolError } from '../errors.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import {
  concurrentTransactions,
  coordinatorLoadInProgress,
  coordinatorNotAvailable,
  corruptMessage,
  invalidRecord,
  invalidTransactionState,
  invalidTopic,
  kafkaStorageError,
  leaderNotAvailable,
  networkException,
  notEnoughReplicas,
  notEnoughReplicasAfterAppend,
  notCoordinator,
  notLeaderOrFollower,
  requestTimedOut,
  topicAuthorizationFailed,
  transactionAbortable,
  transactionalIdAuthorizationFailed,
  unknownTopicId,
  unknownTopicOrPartition,
  duplicateSequenceNumber,
  invalidTimestamp,
} from '../protocol/error-codes.js';
import {
  decodeProduceRequest,
  encodeProduceResponse,
  type KafkaProducePartitionResponse,
  type KafkaProduceTopicResponse,
} from '../protocol/produce.js';
import type { KafkaClientQuotaManager } from './client-quota-manager.js';
import type { KafkaRequestQuotaContext } from './connection-manager.js';
import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaTransactionManager } from '../storage/transaction-manager.js';
import type { KafkaProduceFailurePoint } from './produce-failure-hooks.js';
import { internalTopicNames } from './internal-topics.js';
import { decodeRecordSetWithPosition, rewriteRecordSetCompression, rewriteRecordSetToLogAppendTime } from '../protocol/record-batch.js';
import { defaultKafkaMaxDecompressedMessageBytes, maxKafkaDecompressedMessageBytes } from '../protocol/record-limits.js';
import { isKafkaTopicName } from '../utils/topic-name.js';

const producerIdDebug = debuglog('kafka:producer-id');
const maxConcurrentProducePartitions = 16;
export { internalOffsetsTopic } from './internal-topics.js';

export interface KafkaProduceApiHandlerContext {
  readonly nodeId: () => number;
  readonly autoCreateTopics: () => boolean;
  readonly defaultPartitions: () => number;
  readonly minInSyncReplicas: () => number;
  readonly clusterResourceName: string;
  readonly clientQuotaManager: KafkaClientQuotaManager;
  readonly brokerMetadata: () => readonly {
    readonly nodeId: number;
    readonly host: string;
    readonly port: number;
  }[];
  readonly hasCurrentMetadataLeader: () => boolean;
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly requireLogManager: () => KafkaLogManager;
  readonly requireTransactionManager: () => KafkaTransactionManager;
  readonly transactionPartitionVerificationEnabled: () => boolean;
  readonly ensureTransactionPartition?: (
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    topic: string,
    partition: number,
    verifyOnly?: boolean,
  ) => Promise<number>;
  readonly refreshInSyncReplicas: (
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ) => Promise<void>;
  readonly waitForHighWatermark: (
    logManager: KafkaLogManager,
    partitionLog: KafkaPartitionLog,
    offset: bigint,
    timeoutMs: number,
    signal: AbortSignal,
  ) => Promise<boolean>;
  readonly afterProduceHighWatermark?: (point: KafkaProduceFailurePoint) => Promise<void>;
}

type KafkaProducePartitionInput = ReturnType<typeof decodeProduceRequest>['topics'][number]['partitions'][number];
type KafkaProduceTopicInput = ReturnType<typeof decodeProduceRequest>['topics'][number];

interface KafkaProducePartitionContext {
  readonly context: KafkaProduceApiHandlerContext;
  readonly apiVersion: number;
  readonly request: ReturnType<typeof decodeProduceRequest>;
  readonly signal: AbortSignal;
  readonly quotaContext: KafkaRequestQuotaContext;
  readonly logManager: KafkaLogManager;
  readonly deadline: number;
  readonly transactionalId: string | null;
  readonly leaderIds: Set<number>;
  readonly addProducedBytes: (bytes: number) => void;
  readonly topicName: string;
  readonly topicError: number;
  readonly topicMetadata: readonly KafkaTopicPartitionMetadata[];
  readonly topicLogs: ReturnType<KafkaLogManager['getTopic']>;
}

function producePartitionFailure(
  apiVersion: number,
  leaderIds: Set<number>,
  partitionIndex: number,
  errorCode: number,
  metadata?: KafkaTopicPartitionMetadata,
  partitionLog?: KafkaPartitionLog,
): KafkaProducePartitionResponse {
  const currentLeader = apiVersion >= 10 && errorCode === notLeaderOrFollower && metadata !== undefined
    ? { leaderId: metadata.leaderId, leaderEpoch: metadata.leaderEpoch ?? -1 }
    : undefined;
  if (currentLeader && currentLeader.leaderId >= 0) {
    leaderIds.add(currentLeader.leaderId);
  }
  return {
    partitionIndex,
    errorCode,
    baseOffset: -1n,
    logAppendTimeMs: -1n,
    logStartOffset: partitionLog?.logStartOffset ?? -1n,
    ...(currentLeader === undefined ? {} : { currentLeader }),
  };
}

function producePartitionLeaderError(
  context: KafkaProduceApiHandlerContext,
  topicError: number,
  metadata: KafkaTopicPartitionMetadata | undefined,
): number {
  if (!context.hasCurrentMetadataLeader()) {
    return notLeaderOrFollower;
  }
  if (!metadata) {
    return topicError;
  }
  if (metadata.leaderId < 0) {
    return leaderNotAvailable;
  }
  if (metadata.leaderId !== context.nodeId()) {
    return notLeaderOrFollower;
  }
  return leaderNotAvailable;
}

function resolveLocalProducePartition(
  context: KafkaProduceApiHandlerContext,
  metadata: KafkaTopicPartitionMetadata | undefined,
  partitionLog: KafkaPartitionLog | undefined,
): { readonly metadata: KafkaTopicPartitionMetadata; readonly partitionLog: KafkaPartitionLog } | undefined {
  if (!context.hasCurrentMetadataLeader() || !metadata || !partitionLog) {
    return undefined;
  }
  if (metadata.leaderId < 0 || metadata.leaderId !== context.nodeId()) {
    return undefined;
  }
  return { metadata, partitionLog };
}

function isCurrentProduceLeader(
  context: KafkaProduceApiHandlerContext,
  metadata: KafkaTopicPartitionMetadata,
): boolean {
  return context.hasCurrentMetadataLeader() && metadata.leaderId === context.nodeId();
}

function hasEnoughProduceIsr(metadata: KafkaTopicPartitionMetadata, minimumIsr: number): boolean {
  return metadata.isr.length >= minimumIsr;
}

function createImplicitTransactionPartitionRegistration(
  context: KafkaProduceApiHandlerContext,
  transactionalId: string | null,
  apiVersion: number,
  logManager: KafkaLogManager,
  topicName: string,
  partitionIndex: number,
): ((producerId: bigint, producerEpoch: number) => Promise<void>) | undefined {
  if (transactionalId === null) {
    return undefined;
  }
  const implicitAdd = apiVersion >= 12 && logManager.getFeatureLevel('transaction.version') >= 2;
  const verifyOnly = !implicitAdd;
  if (verifyOnly && !context.transactionPartitionVerificationEnabled()) {
    return undefined;
  }
  return (producerId, producerEpoch) => registerImplicitTransactionPartition(
    context,
    transactionalId,
    topicName,
    partitionIndex,
    producerId,
    producerEpoch,
    verifyOnly,
  );
}

function hasValidTransactionalProduceBatch(recordSet: Uint8Array): boolean {
  const batch = decodeRecordSetWithPosition(recordSet, { validateOnly: {} }).batches[0];
  return batch !== undefined && batch.isTransactional && !batch.isControlBatch && batch.producerId >= 0n;
}

async function registerImplicitTransactionPartition(
  context: KafkaProduceApiHandlerContext,
  transactionalId: string,
  topicName: string,
  partitionIndex: number,
  producerId: bigint,
  producerEpoch: number,
  verifyOnly: boolean,
): Promise<void> {
  let errorCode: number;
  if (context.ensureTransactionPartition) {
    errorCode = await context.ensureTransactionPartition(
      transactionalId,
      producerId,
      producerEpoch,
      topicName,
      partitionIndex,
      verifyOnly,
    );
  } else {
    const transactionManager = context.requireTransactionManager();
    if (verifyOnly) {
      errorCode = (await transactionManager.verifyPartitions(
        transactionalId,
        producerId,
        producerEpoch,
        [{ topic: topicName, partition: partitionIndex }],
        transactionAbortable,
      ))[0] ?? coordinatorNotAvailable;
    } else {
      errorCode = await transactionManager.addPartitions(
        transactionalId,
        producerId,
        producerEpoch,
        [{ topic: topicName, partition: partitionIndex }],
      );
    }
  }
  if (verifyOnly) {
    errorCode = mapLegacyTransactionVerificationError(errorCode);
  }
  if (errorCode !== 0) {
    throw new KafkaProduceError(errorCode, `Kafka transaction could not add ${topicName}-${partitionIndex}`);
  }
}

function mapLegacyTransactionVerificationError(errorCode: number): number {
  if (errorCode === transactionAbortable) {
    return invalidTransactionState;
  }
  if (errorCode === networkException || errorCode === coordinatorLoadInProgress ||
    errorCode === coordinatorNotAvailable || errorCode === notCoordinator ||
    errorCode === concurrentTransactions) {
    return notEnoughReplicas;
  }
  return errorCode;
}

async function appendProduceRecordSet(
  context: KafkaProduceApiHandlerContext,
  partitionLog: KafkaPartitionLog,
  transactionalId: string | null,
  topicName: string,
  partitionIndex: number,
  recordSet: Uint8Array,
  leaderEpoch: number,
  implicitRegistration: ((producerId: bigint, producerEpoch: number) => Promise<void>) | undefined,
): Promise<bigint> {
  if (transactionalId === null) {
    return partitionLog.append(recordSet, leaderEpoch);
  }
  return context.requireTransactionManager().appendTransactional(
    transactionalId,
    topicName,
    partitionIndex,
    recordSet,
    leaderEpoch,
    implicitRegistration,
  );
}

function timestampLimit(configs: ReadonlyMap<string, string>, name: string, fallback: bigint): bigint {
  const value = configs.get(name);
  if (value === undefined) {
    return fallback;
  }
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`);
  }
  const parsed = BigInt(value);
  if (parsed > 0x7fff_ffff_ffff_ffffn) {
    throw new KafkaProtocolError(`Kafka topic config ${name} is outside the supported INT64 range`);
  }
  return parsed;
}

function prepareProduceTimestamp(
  recordSet: Uint8Array,
  topicName: string,
  configs: ReadonlyMap<string, string>,
  now: bigint,
  maxDecompressedMessageBytes: number,
): { readonly recordSet: Uint8Array; readonly logAppendTimeMs: bigint; readonly offsetSpan: bigint } {
  // Check the bounds after decoding so corrupt batches still take precedence.
  let earliest: bigint | undefined;
  let latest: bigint | undefined;
  const decoded = decodeRecordSetWithPosition(recordSet, {
    validateOnly: {
      onTimestamp(timestamp) {
        if (timestamp === -1n) {return;}
        if (earliest === undefined || timestamp < earliest) {earliest = timestamp;}
        if (latest === undefined || timestamp > latest) {latest = timestamp;}
      },
    },
    maxDecompressedMessageBytes,
    maxDecompressedBatchBytes: Math.max(defaultKafkaMaxDecompressedMessageBytes, maxDecompressedMessageBytes),
  });
  const offsetSpan = decoded.batches.reduce((span, batch) => span + BigInt(batch.lastOffsetDelta) + 1n, 0n);
  const timestampType = configs.get('message.timestamp.type') ?? 'CreateTime';
  if (timestampType === 'LogAppendTime') {
    if (decoded.batches.some((batch) => !batch.isControlBatch && batch.usesLogAppendTime)) {
      throw new KafkaProduceError(invalidTimestamp,
        `Kafka producer batches for topic ${topicName} cannot set the LogAppendTime attribute`);
    }
    if (!decoded.batches.some((batch) => !batch.isControlBatch)) {
      return { recordSet, logAppendTimeMs: -1n, offsetSpan };
    }
    return {
      recordSet: rewriteRecordSetToLogAppendTime(recordSet, now),
      logAppendTimeMs: now,
      offsetSpan,
    };
  }
  if (timestampType !== 'CreateTime') {
    throw new KafkaProtocolError(`Kafka topic ${topicName} has an invalid message.timestamp.type value`);
  }
  if (decoded.batches.some((batch) => !batch.isControlBatch && batch.usesLogAppendTime)) {
    throw new KafkaProduceError(invalidTimestamp,
      `Kafka producer batches for topic ${topicName} cannot set the LogAppendTime attribute`);
  }
  const beforeMaxMs = timestampLimit(configs, 'message.timestamp.before.max.ms', 0x7fff_ffff_ffff_ffffn);
  const afterMaxMs = timestampLimit(configs, 'message.timestamp.after.max.ms', 3_600_000n);
  const minimumTimestamp = now - beforeMaxMs;
  const maximumTimestamp = now + afterMaxMs;
  if ((earliest !== undefined && earliest < minimumTimestamp) ||
    (latest !== undefined && latest > maximumTimestamp)) {
    throw new KafkaProduceError(invalidTimestamp,
      `Kafka record timestamp for topic ${topicName} is outside the configured broker time bounds`);
  }
  return { recordSet, logAppendTimeMs: -1n, offsetSpan };
}

function topicMaxDecompressedMessageBytes(configs: ReadonlyMap<string, string>): number {
  const value = configs.get('max.decompressed.message.bytes') ??
    String(defaultKafkaMaxDecompressedMessageBytes);
  const parsed = Number(value);
  if (!/^\d+$/u.test(value) || !Number.isSafeInteger(parsed) || parsed < 1 ||
    parsed > maxKafkaDecompressedMessageBytes) {
    throw new KafkaProtocolError('Kafka topic has an invalid max.decompressed.message.bytes value');
  }
  return parsed;
}

function singleReplicaProduceCanAdvanceHighWatermark(
  context: KafkaProduceApiHandlerContext,
  metadata: KafkaTopicPartitionMetadata,
  minimumIsr: number,
): boolean {
  return metadata.isr.length === 1 && metadata.isr[0] === context.nodeId() &&
    metadata.isr.length >= minimumIsr;
}

function topicCompressionLevels(configValues: ReadonlyMap<string, string>) {
  return {
    compressionGzipLevel: Number(configValues.get('compression.gzip.level') ?? -1),
    compressionLz4Level: Number(configValues.get('compression.lz4.level') ?? 9),
    compressionZstdLevel: Number(configValues.get('compression.zstd.level') ?? 3),
  };
}

async function runAfterProduceHighWatermarkHook(
  context: KafkaProduceApiHandlerContext,
  acknowledgements: number,
  errorCode: number,
  point: Omit<KafkaProduceFailurePoint, 'phase' | 'nodeId'>,
): Promise<void> {
  if (acknowledgements !== -1 || errorCode !== 0) {return;}
  await context.afterProduceHighWatermark?.({
    phase: 'after-high-watermark',
    nodeId: context.nodeId(),
    ...point,
  });
}

async function producePartitionResponse(
  processing: KafkaProducePartitionContext,
  requested: KafkaProducePartitionInput,
): Promise<KafkaProducePartitionResponse> {
  const {
    context,
    apiVersion,
    request,
    signal,
    quotaContext,
    logManager,
    deadline,
    transactionalId,
    leaderIds,
    topicName,
    topicError,
    topicMetadata,
    topicLogs,
  } = processing;
  const localPartition = resolveLocalProducePartition(
    context,
    topicMetadata[requested.partitionIndex],
    topicLogs?.[requested.partitionIndex],
  );
  if (!localPartition) {
    const metadata = topicMetadata[requested.partitionIndex];
    const partitionLog = topicLogs?.[requested.partitionIndex];
    const errorCode = producePartitionLeaderError(context, topicError, metadata);
    return producePartitionFailure(apiVersion, leaderIds, requested.partitionIndex, errorCode, metadata, partitionLog);
  }
  let partitionMetadata = localPartition.metadata;
  const partitionLog = localPartition.partitionLog;
  if (requested.recordSet === null || requested.recordSet === undefined) {
    return producePartitionFailure(apiVersion, leaderIds, requested.partitionIndex, invalidRecord, partitionMetadata, partitionLog);
  }
  try {
    await context.refreshInSyncReplicas(
      topicName,
      requested.partitionIndex,
      partitionMetadata,
      partitionLog,
      logManager,
    );
    partitionMetadata = logManager.getTopicPartitionMetadataForPartition(topicName, requested.partitionIndex) ?? partitionMetadata;
    if (!isCurrentProduceLeader(context, partitionMetadata)) {
      return producePartitionFailure(
        apiVersion,
        leaderIds,
        requested.partitionIndex,
        notLeaderOrFollower,
        partitionMetadata,
        partitionLog,
      );
    }
    const topicConfigValues = logManager.getTopicConfigValues(topicName);
    const configuredMinimumIsr = Number(topicConfigValues
      .get('min.insync.replicas') ?? context.minInSyncReplicas());
    const minimumIsr = Math.min(configuredMinimumIsr, partitionMetadata.replicas.length);
    if (request.acks === -1 && !hasEnoughProduceIsr(partitionMetadata, minimumIsr)) {
      return producePartitionFailure(
        apiVersion,
        leaderIds,
        requested.partitionIndex,
        notEnoughReplicas,
        partitionMetadata,
        partitionLog,
      );
    }
    const timestampedRecordSet = prepareProduceTimestamp(
      requested.recordSet,
      topicName,
      topicConfigValues,
      BigInt(Date.now()),
      topicMaxDecompressedMessageBytes(topicConfigValues),
    );
    const recordSet = rewriteRecordSetCompression(
      timestampedRecordSet.recordSet,
      topicConfigValues.get('compression.type'),
      topicCompressionLevels(topicConfigValues),
    );
    if (recordSet === null || recordSet === undefined) {
      return producePartitionFailure(apiVersion, leaderIds, requested.partitionIndex, invalidRecord, partitionMetadata, partitionLog);
    }
    const implicitRegistration = createImplicitTransactionPartitionRegistration(
      context,
      transactionalId,
      apiVersion,
      logManager,
      topicName,
      requested.partitionIndex,
    );
    if (implicitRegistration && !hasValidTransactionalProduceBatch(recordSet)) {
      return producePartitionFailure(apiVersion, leaderIds, requested.partitionIndex, invalidRecord, partitionMetadata, partitionLog);
    }
    const baseOffset = await appendProduceRecordSet(
      context,
      partitionLog,
      transactionalId,
      topicName,
      requested.partitionIndex,
      recordSet,
      partitionMetadata.leaderEpoch,
      implicitRegistration,
    );
    processing.addProducedBytes(recordSet.byteLength);
    if (singleReplicaProduceCanAdvanceHighWatermark(context, partitionMetadata, minimumIsr)) {
      await partitionLog.advanceHighWatermark(partitionLog.logEndOffset);
    }
    logManager.notifyRecordsAppended();
    let replicated = true;
    if (request.acks === -1) {
      replicated = await waitForProduceReplication(
        context,
        logManager,
        partitionLog,
        baseOffset + timestampedRecordSet.offsetSpan,
        deadline,
        signal,
        quotaContext,
      );
    }
    const afterAppendMetadata = logManager.getTopicPartitionMetadataForPartition(topicName, requested.partitionIndex) ??
      partitionMetadata;
    const afterAppendMinimumIsr = Math.min(configuredMinimumIsr, afterAppendMetadata.replicas.length);
    let errorCode = 0;
    if (request.acks === -1 && !hasEnoughProduceIsr(afterAppendMetadata, afterAppendMinimumIsr)) {
      errorCode = notEnoughReplicasAfterAppend;
    } else if (!replicated) {
      errorCode = requestTimedOut;
    }
    await runAfterProduceHighWatermarkHook(context, request.acks, errorCode, {
      topic: topicName,
      partition: requested.partitionIndex,
      baseOffset,
      logEndOffset: partitionLog.logEndOffset,
      highWatermark: partitionLog.highWatermark,
      signal,
    });
    producerIdDebug(
      'Produce %s-%d acks=%d returned error %d base offset %s replicated=%s',
      topicName,
      requested.partitionIndex,
      request.acks,
      errorCode,
      errorCode === 0 ? baseOffset : -1n,
      replicated,
    );
    return {
      partitionIndex: requested.partitionIndex,
      errorCode,
      baseOffset: errorCode === 0 ? baseOffset : -1n,
      logAppendTimeMs: errorCode === 0 ? timestampedRecordSet.logAppendTimeMs : -1n,
      logStartOffset: partitionLog.logStartOffset,
    };
  } catch (cause) {
    return handleProducePartitionError(
      cause,
      processing,
      requested,
      partitionMetadata,
      partitionLog,
    );
  }
}

async function waitForProduceReplication(
  context: KafkaProduceApiHandlerContext,
  logManager: KafkaLogManager,
  partitionLog: KafkaPartitionLog,
  offset: bigint,
  deadline: number,
  signal: AbortSignal,
  quotaContext: KafkaRequestQuotaContext,
): Promise<boolean> {
  const waitStartedAt = performance.now();
  try {
    return await context.waitForHighWatermark(
      logManager,
      partitionLog,
      offset,
      Math.max(0, deadline - Date.now()),
      signal,
    );
  } finally {
    quotaContext.awaitedWaitMs += performance.now() - waitStartedAt;
  }
}

async function duplicateBatchResult(
  processing: KafkaProducePartitionContext,
  partitionIndex: number,
  metadata: KafkaTopicPartitionMetadata,
  partitionLog: KafkaPartitionLog,
  endOffset: bigint,
): Promise<number> {
  const { context, request, signal, quotaContext, logManager, deadline, topicName } = processing;
  if (request.acks !== -1) {return 0;}
  const replicated = await waitForProduceReplication(
    context, logManager, partitionLog, endOffset, deadline, signal, quotaContext,
  );
  const current = logManager.getTopicPartitionMetadataForPartition(topicName, partitionIndex);
  if (!current || !isCurrentProduceLeader(context, current) || current.leaderEpoch !== metadata.leaderEpoch) {
    return notLeaderOrFollower;
  }
  if (!replicated) {return requestTimedOut;}
  const minimum = Number(logManager.getTopicConfigValues(topicName).get('min.insync.replicas') ?? context.minInSyncReplicas());
  return hasEnoughProduceIsr(current, Math.min(minimum, current.replicas.length)) ? 0 : notEnoughReplicasAfterAppend;
}

async function handleProducePartitionError(
  cause: unknown,
  processing: KafkaProducePartitionContext,
  requested: KafkaProducePartitionInput,
  metadata: KafkaTopicPartitionMetadata,
  partitionLog: KafkaPartitionLog,
): Promise<KafkaProducePartitionResponse> {
  const { request, leaderIds, apiVersion } = processing;
  producerIdDebug(
    'Produce %s-%d acks=%d failed: %O',
    processing.topicName,
    requested.partitionIndex,
    request.acks,
    cause,
  );
  if (cause instanceof KafkaProduceError) {
    // A retry after a lost reply must return the original offset. A duplicate
    // of just one batch cannot confirm an entire multi-batch record set.
    const bytes = requested.recordSet;
    if (cause.errorCode === duplicateSequenceNumber && cause.baseOffset !== undefined &&
      cause.endOffset !== undefined && cause.endOffset > cause.baseOffset &&
      bytes && bytes.byteLength >= 12 &&
      new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getInt32(8) === bytes.byteLength - 12) {
      const errorCode = await duplicateBatchResult(processing, requested.partitionIndex, metadata, partitionLog, cause.endOffset);
      return {
        partitionIndex: requested.partitionIndex,
        errorCode,
        baseOffset: errorCode === 0 ? cause.baseOffset : -1n,
        logAppendTimeMs: -1n,
        logStartOffset: partitionLog.logStartOffset,
      };
    }
    return {
      partitionIndex: requested.partitionIndex,
      errorCode: cause.errorCode,
      baseOffset: cause.baseOffset ?? -1n,
      logAppendTimeMs: -1n,
      logStartOffset: partitionLog.logStartOffset,
    };
  }
  let errorCode = kafkaStorageError;
  if (cause instanceof KafkaCorruptMessageError) {
    errorCode = corruptMessage;
  } else if (cause instanceof KafkaProtocolError) {
    errorCode = invalidRecord;
  }
  return producePartitionFailure(apiVersion, leaderIds, requested.partitionIndex, errorCode, metadata, partitionLog);
}

type KafkaProduceTopicPreparation =
  | { readonly kind: 'rejected'; readonly response: KafkaProduceTopicResponse }
  | {
    readonly kind: 'ready';
    readonly topicName: string;
    readonly topicId: string | undefined;
    readonly topicLogs: ReturnType<KafkaLogManager['getTopic']>;
    readonly topicError: number;
  };

function produceTopicFailureResponse(
  apiVersion: number,
  leaderIds: Set<number>,
  topicName: string | null,
  topicId: string | undefined,
  partitions: KafkaProduceTopicInput['partitions'],
  errorCode: number,
  includeProvidedTopicId = false,
): KafkaProduceTopicResponse {
  let topicIdField: { readonly topicId?: string } = {};
  if (topicId !== undefined && (includeProvidedTopicId || apiVersion >= 13)) {
    topicIdField = { topicId };
  }
  return {
    name: topicName,
    ...topicIdField,
    partitions: partitions.map(({ partitionIndex }) =>
      producePartitionFailure(apiVersion, leaderIds, partitionIndex, errorCode)),
  };
}

function isProduceTopicCreationAuthorized(
  context: KafkaProduceApiHandlerContext,
  principal: string,
  clientHost: string,
  topicName: string,
): boolean {
  return context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.cluster,
    context.clusterResourceName,
    kafkaAclOperations.create,
  ) || context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.topic,
    topicName,
    kafkaAclOperations.create,
  );
}

async function createProduceTopicIfNeeded(
  context: KafkaProduceApiHandlerContext,
  principal: string,
  clientId: string | null,
  topicName: string,
  deadline: number,
  quotaContext: KafkaRequestQuotaContext,
  logManager: KafkaLogManager,
  topicLogs: ReturnType<KafkaLogManager['getTopic']>,
): Promise<{ readonly topicLogs: ReturnType<KafkaLogManager['getTopic']>; readonly topicError: number }> {
  if (topicLogs || !context.autoCreateTopics() || !context.hasCurrentMetadataLeader()) {
    return { topicLogs, topicError: unknownTopicOrPartition };
  }
  const quotaResult = context.clientQuotaManager.recordControllerMutation(
    principal,
    clientId,
    context.defaultPartitions(),
    false,
  );
  quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, quotaResult.throttleTimeMs);
  try {
    const remainingTimeoutMs = Math.max(0, deadline - Date.now());
    const createdTopicLogs = await logManager.ensureTopic(
      topicName,
      context.defaultPartitions(),
      remainingTimeoutMs,
    );
    return { topicLogs: createdTopicLogs, topicError: unknownTopicOrPartition };
  } catch (cause) {
    if (!(cause instanceof KafkaMetadataCommitTimeoutError)) {
      throw cause;
    }
    return { topicLogs: undefined, topicError: requestTimedOut };
  }
}

async function prepareProduceTopic(
  context: KafkaProduceApiHandlerContext,
  apiVersion: number,
  topic: KafkaProduceTopicInput,
  transactionalIdAuthorized: boolean,
  principal: string,
  clientHost: string,
  clientId: string | null,
  deadline: number,
  quotaContext: KafkaRequestQuotaContext,
  logManager: KafkaLogManager,
  leaderIds: Set<number>,
): Promise<KafkaProduceTopicPreparation> {
  const topicName = apiVersion >= 13
    ? logManager.getTopicName(topic.topicId ?? '') ?? null
    : topic.name;
  if (topicName === null) {
    return {
      kind: 'rejected',
      response: produceTopicFailureResponse(
        apiVersion,
        leaderIds,
        null,
        topic.topicId,
        topic.partitions,
        unknownTopicId,
        true,
      ),
    };
  }
  const topicId = logManager.getTopicId(topicName) ?? topic.topicId;
  if (internalTopicNames.has(topicName)) {
    return {
      kind: 'rejected',
      response: produceTopicFailureResponse(apiVersion, leaderIds, topicName, topicId, topic.partitions, invalidTopic),
    };
  }
  const topicAuthorized = context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.topic,
    topicName,
    kafkaAclOperations.write,
  );
  if (!transactionalIdAuthorized || !topicAuthorized) {
    const errorCode = transactionalIdAuthorized ? topicAuthorizationFailed : transactionalIdAuthorizationFailed;
    return {
      kind: 'rejected',
      response: produceTopicFailureResponse(apiVersion, leaderIds, topicName, topicId, topic.partitions, errorCode),
    };
  }
  let topicLogs = logManager.getTopic(topicName);
  if (!topicLogs && !isKafkaTopicName(topicName)) {
    return {
      kind: 'rejected',
      response: produceTopicFailureResponse(apiVersion, leaderIds, topicName, topicId, topic.partitions, invalidTopic),
    };
  }
  if (!topicLogs && context.autoCreateTopics() && context.hasCurrentMetadataLeader() &&
    !isProduceTopicCreationAuthorized(context, principal, clientHost, topicName)) {
    return {
      kind: 'rejected',
      response: produceTopicFailureResponse(
        apiVersion,
        leaderIds,
        topicName,
        topicId,
        topic.partitions,
        topicAuthorizationFailed,
      ),
    };
  }
  let topicError = unknownTopicOrPartition;
  if (!topicLogs && context.autoCreateTopics() && context.hasCurrentMetadataLeader()) {
    const creation = await createProduceTopicIfNeeded(
      context,
      principal,
      clientId,
      topicName,
      deadline,
      quotaContext,
      logManager,
      topicLogs,
    );
    topicLogs = creation.topicLogs;
    topicError = creation.topicError;
  }
  return { kind: 'ready', topicName, topicId, topicLogs, topicError };
}

export async function produceApiResponse(
  context: KafkaProduceApiHandlerContext,
  apiVersion: number,
  body: Uint8Array,
  signal: AbortSignal,
  principal: string,
  clientHost: string,
  clientId: string | null,
  quotaContext: KafkaRequestQuotaContext,
): Promise<Uint8Array | null> {
  const logManager = context.requireLogManager();
  const request = decodeProduceRequest(apiVersion, body, { borrowRecordSets: true });
  const transactionalId = request.transactionalId ?? null;
  const transactionalIdAuthorized = transactionalId === null || context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.transactionalId,
    transactionalId,
    kafkaAclOperations.write,
  );
  const deadline = Date.now() + request.timeoutMs;
  const topics: KafkaProduceTopicResponse[] = [];
  const leaderIds = new Set<number>();
  let producedBytes = 0;
      for (const topic of request.topics) {
    const preparation = await prepareProduceTopic(
      context,
      apiVersion,
      topic,
      transactionalIdAuthorized,
      principal,
      clientHost,
      clientId,
      deadline,
      quotaContext,
      logManager,
      leaderIds,
    );
    if (preparation.kind === 'rejected') {
      topics.push(preparation.response);
      continue;
    }
    const { topicName, topicId, topicLogs, topicError } = preparation;
    const topicMetadata = logManager.getTopicPartitionMetadata(topicName);
    const partitionContext: KafkaProducePartitionContext = {
      context,
      apiVersion,
      request,
      signal,
      quotaContext,
      logManager,
      deadline,
      transactionalId,
      leaderIds,
      addProducedBytes: (bytes) => { producedBytes += bytes; },
      topicName,
      topicError,
      topicMetadata,
      topicLogs,
    };
    const partitions: KafkaProducePartitionResponse[] = [];
    for (let start = 0; start < topic.partitions.length; start += maxConcurrentProducePartitions) {
      const batch = topic.partitions.slice(start, start + maxConcurrentProducePartitions);
      partitions.push(...await Promise.all(batch.map((requested) => producePartitionResponse(partitionContext, requested))));
    }
    topics.push({
      name: topicName,
      ...(apiVersion >= 13 && topicId !== undefined ? { topicId } : {}),
      partitions,
    });
  }
  quotaContext.throttleTimeMs = Math.max(
    quotaContext.throttleTimeMs,
    context.clientQuotaManager.recordProducerBytes(principal, clientId, producedBytes),
  );
  if (request.acks === 0) {
    if (topics.some((topic) => topic.partitions.some((partition) => partition.errorCode !== 0))) {
      throw new KafkaProtocolError('Produce request with acks=0 failed');
    }
    return null;
  }
  const endpoints = context.brokerMetadata().filter((broker) => leaderIds.has(broker.nodeId));
  return encodeProduceResponse(apiVersion, {
    topics,
    throttleTimeMs: 0,
    ...(apiVersion >= 10 && endpoints.length > 0
      ? { nodeEndpoints: endpoints.map(({ nodeId, host, port }) => ({ nodeId, host, port, rack: null })) }
      : {}),
  });
}
