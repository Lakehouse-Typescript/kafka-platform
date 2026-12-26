import { concurrentTransactions, coordinatorLoadInProgress, coordinatorNotAvailable, fencedLeaderEpoch, kafkaErrorNames as brokerErrorNames, kafkaStorageError, leaderNotAvailable, networkException, notCoordinator, notEnoughReplicas, notEnoughReplicasAfterAppend, notLeaderOrFollower, rebootstrapRequired, replicaNotAvailable, requestTimedOut, unknownLeaderEpoch, unknownTopicId, unknownTopicOrPartition } from '../protocol/error-codes.js';
import { pbkdf2 } from 'node:crypto';
import { Buffer } from 'node:buffer';
import { debuglog } from 'node:util';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { requestHeaderVersionForApi as requestHeaderVersion, responseHeaderVersionForApi as responseHeaderVersion } from '../protocol/frame.js';
import { apiVersionsKey, decodeApiVersionsBody, decodeApiVersionsResponseBody, encodeApiVersionsRequestBodyV3, encodeApiVersionsRequestBodyV5, negotiateApiVersion, type ApiVersionRange, type KafkaApiVersionsNodeIdentity, type KafkaApiVersionsResponse, type KafkaApiVersion } from '../protocol/api-versions.js';
import { encodeMetadataRequest, type KafkaMetadata, type KafkaMetadataTopicInput } from '../protocol/metadata.js';
import { type KafkaDescribeLogDirsRequestTopic, type KafkaDescribeLogDirsResponse } from '../protocol/log-dirs.js';
import { type KafkaAlterReplicaLogDirsResponse } from '../protocol/alter-replica-log-dirs.js';
import { type KafkaAlterPartitionReassignmentsRequest, type KafkaListPartitionReassignmentsRequest } from '../protocol/partition-reassignments.js';
import { type KafkaDescribeTransactionsRequest, type KafkaDescribeTransactionState, type KafkaListTransactionsRequest } from '../protocol/transaction-admin.js';
import { type KafkaCompressionCodec, type KafkaProduceMessage } from '../protocol/produce.js';
import { type KafkaTxnOffsetCommitTopicV0 } from '../protocol/transaction.js';
import { type KafkaCreatePartitionsRequestTopic, type KafkaCreateTopicsRequestTopic } from '../protocol/admin.js';
import type { KafkaConnection, KafkaResponse, KafkaTLSOptions } from '../network/kafka-connection.js';
import { type KafkaClientRequestObserver, type KafkaLogHandler } from '../observability.js';
import { type KafkaAlterConfigsRequest, type KafkaIncrementalAlterConfigsRequest } from '../protocol/configs.js';
import { type KafkaScramCredentialDeletionInput, type KafkaScramCredentialUpsertionInput, type KafkaScramMechanismName } from '../protocol/scram-admin.js';
import { type KafkaAclBinding, type KafkaAclFilter } from '../protocol/acl.js';
import { type KafkaOffsetDeleteRequestTopic } from '../protocol/offset-admin.js';
import type { KafkaListOffsetsResponse } from '../protocol/list-offsets.js';
import type {
  KafkaOffsetCommitRequestTopic,
  KafkaOffsetCommitResponse,
  KafkaOffsetFetchResponse,
} from '../protocol/offset.js';
import { type KafkaSASLOptions } from './sasl.js';

export const metadataApiKey = 3;

export const defaultConnectionTimeoutMs = 10_000;

export const defaultRequestTimeoutMs = 30_000;

export const defaultDeliveryTimeoutMs = 120_000;

export const defaultTransactionTimeoutMs = 60_000;

export const defaultMetadataRefreshIntervalMs = 30_000;

export const defaultMaxFrameBytes = 100 * 1024 * 1024;

export const defaultProducerLingerMs = 5;

export const defaultProducerBatchSizeBytes = 16 * 1024;

export const defaultProducerBufferMemoryBytes = 32 * 1024 * 1024;

export const estimatedProduceBatchHeaderBytes = 64;

export const estimatedProduceRequestOverheadBytes = 128;

export const estimatedProduceRecordOverheadBytes = 16;

export const initialCoordinatorRetryBackoffMs = 25;

export const maxCoordinatorRetryBackoffMs = 1_000;

export function isKafkaCoordinatorError(errorCode: number): boolean {
  return errorCode === coordinatorLoadInProgress ||
    errorCode === coordinatorNotAvailable ||
    errorCode === notCoordinator;
}

export async function waitForKafkaCoordinatorRetry(
  attempt: number,
  deliveryDeadlineMs: number,
): Promise<void> {
  const remainingMs = deliveryDeadlineMs - Date.now();
  if (remainingMs <= 0) {
    return;
  }
  const backoffMs = Math.min(
    maxCoordinatorRetryBackoffMs,
    initialCoordinatorRetryBackoffMs * 2 ** Math.min(attempt, 6),
  );
  await new Promise((resolve) => setTimeout(resolve, Math.min(backoffMs, remainingMs)));
}

export const topicMetadataRetryIntervalMs = 50;

export const retryableProduceErrors: ReadonlySet<number> = new Set([
  unknownTopicOrPartition,
  leaderNotAvailable,
  notLeaderOrFollower,
  replicaNotAvailable,
  networkException,
  notEnoughReplicas,
  concurrentTransactions,
  kafkaStorageError,
  fencedLeaderEpoch,
  unknownLeaderEpoch,
  unknownTopicId,
]);

export const retryableIdempotentProduceErrors: ReadonlySet<number> = new Set([
  ...retryableProduceErrors,
  requestTimedOut,
  notEnoughReplicasAfterAppend,
  concurrentTransactions,
]);


export const kafkaClientDebug = debuglog('kafka:client');

export function waitForAbort<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) {
    return operation;
  }
  if (signal.aborted) {
    void operation.catch(() => undefined);
    return Promise.reject(signal.reason ?? new KafkaTransportError('Kafka operation aborted'));
  }
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      signal.removeEventListener('abort', onAbort);
      reject(signal.reason ?? new KafkaTransportError('Kafka operation aborted'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
    operation.then((value) => {
      signal.removeEventListener('abort', onAbort);
      resolve(value);
    }, (cause: unknown) => {
      signal.removeEventListener('abort', onAbort);
      reject(cause);
    });
  });
}

export function isRetryableBootstrapConnectionFailure(cause: unknown): boolean {
  if (cause instanceof KafkaTransportError) {
    return true;
  }
  if (!(cause instanceof AggregateError)) {
    return false;
  }
  return cause.errors.length > 0 && cause.errors.every((error: unknown) => error instanceof KafkaTransportError);
}

export interface KafkaBrokerAddress {
  readonly host: string;
  readonly port: number;
}

interface KafkaClientCommonOptions {
  readonly clientId?: string;
  readonly bootstrapResolveTimeoutMs?: number;
  readonly connectionTimeoutMs?: number;
  readonly requestTimeoutMs?: number;
  readonly deliveryTimeoutMs?: number;
  readonly metadataRefreshIntervalMs?: number;
  readonly maxFrameBytes?: number;
  readonly compression?: KafkaCompressionCodec;
  readonly compressionGzipLevel?: number;
  readonly compressionLz4Level?: number;
  readonly compressionZstdLevel?: number;
  readonly batchSizeBytes?: number;
  readonly bufferMemoryBytes?: number;
  readonly lingerMs?: number;
  readonly idempotent?: boolean;
  readonly transactionalId?: string;
  readonly transactionTimeoutMs?: number;
  readonly enable2Pc?: boolean;
  readonly tls?: boolean | KafkaTLSOptions;
  readonly sasl?: KafkaSASLOptions;
  readonly enableMetricsPush?: boolean;
  readonly onLog?: KafkaLogHandler;
  readonly onRequest?: KafkaClientRequestObserver;
}

export type KafkaClientOptions = KafkaClientCommonOptions & (
  | { readonly brokers: readonly string[]; readonly controllers?: readonly string[] }
  | { readonly brokers?: readonly string[]; readonly controllers: readonly string[] }
);

export interface KafkaBrokerRequestOptions {
  readonly connectionRole?: KafkaClientConnectionRole;
  readonly connectionScope?: object;
  readonly connectionTimeoutMs?: number;
  readonly minimumTimeoutMs?: number;
  readonly timeoutMs?: number;
  readonly signal?: AbortSignal;
}

export interface KafkaSendOptions {
  readonly topic: string;
  readonly messages: readonly KafkaProduceMessage[];
  readonly acks?: 0 | 1 | -1;
  readonly timeoutMs?: number;
}

export interface KafkaDeleteRecordsOptions {
  readonly partitions: readonly {
    readonly topic: string;
    readonly partition: number;
    readonly offset: bigint;
  }[];
  readonly timeoutMs?: number;
}

export interface KafkaDescribeLogDirsOptions {
  readonly brokerIds?: readonly number[];
  readonly topics?: readonly KafkaDescribeLogDirsRequestTopic[] | null;
}

export interface KafkaDescribeLogDirsBrokerResponse {
  readonly brokerId: number;
  readonly response: KafkaDescribeLogDirsResponse;
}

export interface KafkaAlterReplicaLogDirsOptions {
  readonly assignments: readonly {
    readonly brokerId: number;
    readonly topic: string;
    readonly partition: number;
    readonly logDir: string;
  }[];
}

export interface KafkaAlterReplicaLogDirsBrokerResponse {
  readonly brokerId: number;
  readonly response: KafkaAlterReplicaLogDirsResponse;
}

export interface KafkaElectLeadersOptions {
  readonly electionType?: 'preferred' | 'unclean';
  readonly topicPartitions?: readonly {
    readonly topic: string;
    readonly partitions: readonly number[];
  }[] | null;
  readonly timeoutMs?: number;
}

export type KafkaAlterPartitionReassignmentsOptions = KafkaAlterPartitionReassignmentsRequest;

export type KafkaListPartitionReassignmentsOptions = KafkaListPartitionReassignmentsRequest;

export type KafkaDescribeTransactionsOptions = KafkaDescribeTransactionsRequest;

export type KafkaListTransactionsOptions = KafkaListTransactionsRequest;

export interface KafkaCreateTopicsOptions {
  readonly topics: readonly KafkaCreateTopicsRequestTopic[];
  readonly timeoutMs?: number;
  readonly validateOnly?: boolean;
}

export interface KafkaCreatePartitionsOptions {
  readonly topics: readonly KafkaCreatePartitionsRequestTopic[];
  readonly timeoutMs?: number;
  readonly validateOnly?: boolean;
}

export interface KafkaDeleteTopicsOptions {
  readonly topics: readonly string[];
  readonly timeoutMs?: number;
}

export interface KafkaCreateAclsOptions {
  readonly creations: readonly KafkaAclBinding[];
}

export interface KafkaDeleteAclsOptions {
  readonly filters: readonly KafkaAclFilter[];
}

export interface KafkaListGroupsOptions {
  readonly statesFilter?: readonly string[];
  readonly typesFilter?: readonly string[];
}

export interface KafkaDescribeFeaturesOptions {
  readonly endpointType?: 1 | 2;
}

export interface KafkaDescribeGroupsOptions {
  readonly groupIds: readonly string[];
  readonly includeAuthorizedOperations?: boolean;
}

export interface KafkaDescribeConsumerGroupsOptions {
  readonly groupIds: readonly string[];
  readonly includeAuthorizedOperations?: boolean;
}

export interface KafkaDescribeStreamsGroupsOptions {
  readonly groupIds: readonly string[];
  readonly includeAuthorizedOperations?: boolean;
  readonly includeTopologyDescription?: boolean;
}

export interface KafkaDeleteGroupsOptions {
  readonly groupIds: readonly string[];
}

export interface KafkaRemoveGroupMembersOptions {
  readonly groupId: string;
  readonly members: readonly {
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly reason?: string | null;
  }[];
}

export interface KafkaDeleteOffsetsOptions {
  readonly groupId: string;
  readonly topics: readonly KafkaOffsetDeleteRequestTopic[];
}

export interface KafkaFetchGroupOffsetsOptions {
  readonly groupId: string;
}

export interface KafkaAlterGroupOffsetsOptions {
  readonly groupId: string;
  readonly topics: readonly KafkaOffsetCommitRequestTopic[];
}

export type KafkaFetchGroupOffsetsResponse = KafkaOffsetFetchResponse;
export type KafkaAlterGroupOffsetsResponse = KafkaOffsetCommitResponse;

export interface KafkaDescribeConfigsOptions {
  readonly resources: readonly {
    readonly resourceType: number;
    readonly resourceName: string;
    readonly configurationKeys?: readonly string[] | null;
  }[];
  readonly includeSynonyms?: boolean;
  readonly includeDocumentation?: boolean;
}

export interface KafkaIncrementalAlterConfigsOptions {
  readonly resources: KafkaIncrementalAlterConfigsRequest['resources'];
  readonly validateOnly?: boolean;
}

export interface KafkaAlterConfigsOptions {
  readonly resources: KafkaAlterConfigsRequest['resources'];
  readonly validateOnly?: boolean;
}

export interface KafkaAlterUserScramCredentialsOptions {
  readonly deletions?: readonly KafkaScramCredentialDeletionInput[];
  readonly upsertions?: readonly KafkaScramCredentialUpsertionInput[];
}

export interface KafkaTransactionalOffset {
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
  readonly leaderEpoch?: number;
  readonly metadata?: string | null;
}

export interface KafkaTransactionalGroupMetadata {
  readonly generationIdOrMemberEpoch: number;
  readonly memberId: string;
  readonly groupInstanceId?: string | null;
}

export interface KafkaRecordMetadata {
  readonly topic: string;
  readonly partition: number;
  readonly baseOffset: bigint | null;
}

export interface KafkaDeleteRecordsResult {
  readonly topic: string;
  readonly partition: number;
  readonly lowWatermark: bigint;
}

export interface KafkaOffsetBounds {
  readonly partition: number;
  readonly low: bigint;
  readonly high: bigint;
}

export interface KafkaOffsetAtTimestamp {
  readonly partition: number;
  readonly offset: bigint;
}

export interface KafkaListOffsetsOptions {
  readonly partitions: readonly {
    readonly topic: string;
    readonly partition: number;
    readonly timestamp: bigint;
  }[];
  readonly isolationLevel?: 'read_uncommitted' | 'read_committed';
}

export type KafkaListOffsetsResult = KafkaListOffsetsResponse;

export interface KafkaBrokerConnection {
  readonly connection: KafkaConnection;
  readonly apiVersions: readonly KafkaApiVersion[];
  readonly apiVersionsResponse: KafkaApiVersionsResponse;
}

export type KafkaClientConnectionRole = 'producer' | 'consumer';

export interface PendingIdempotentBatch {
  readonly key: string;
  readonly topic: string;
  readonly partition: number;
  readonly recordSet: Uint8Array;
  readonly baseSequence: number;
  readonly recordCount: number;
  readonly timeoutMs: number;
  readonly deliveryDeadlineMs: number;
  readonly transactionalId: string | null;
}

export interface BufferedProduceCall {
  readonly messages: readonly KafkaProduceMessage[];
  readonly enqueuedAt: number;
  readonly resolve: (metadata: readonly KafkaRecordMetadata[]) => void;
  readonly reject: (cause: unknown) => void;
}

export interface PendingBufferedProduceBatch {
  readonly topic: string;
  readonly acks: 0 | 1 | -1;
  readonly timeoutMs: number;
  deliveryDeadlineMs: number;
  readonly calls: BufferedProduceCall[];
  readonly ready: Promise<void>;
  readonly release: () => void;
  operation: Promise<void>;
  estimatedBytes: number;
  readonly estimatedBytesByPartition: Map<number, number>;
  timer: ReturnType<typeof setTimeout> | undefined;
  cancelled: Error | undefined;
}

function validateProduceMessageFields(message: KafkaProduceMessage): void {
  const validBytes = (value: unknown): boolean =>
    value === null || typeof value === 'string' || value instanceof Uint8Array;
  if (!validBytes(message.value) || (message.key !== undefined && !validBytes(message.key))) {
    throw new KafkaProtocolError('Kafka record keys and values must be strings, byte arrays, or null');
  }
  if (message.headers !== undefined && (!Array.isArray(message.headers) ||
    message.headers.some((header) => header === null || typeof header !== 'object' ||
      typeof header.key !== 'string' ||
      header.value !== null && typeof header.value !== 'string' && !(header.value instanceof Uint8Array)))) {
    throw new KafkaProtocolError('Kafka record headers must be an array of { key: string, value: string | Uint8Array | null }');
  }
}

type ProduceValue = KafkaProduceMessage['value'];

export function snapshotProduceMessage(message: KafkaProduceMessage): KafkaProduceMessage {
  return copyProduceMessage(message, (value) => value instanceof Uint8Array ? new Uint8Array(value) : value);
}

function copyProduceMessage(
  message: KafkaProduceMessage,
  copyBytes: (value: ProduceValue) => ProduceValue,
): KafkaProduceMessage {
  validateProduceMessageFields(message);
  return {
    ...message,
    ...(message.key === undefined ? {} : { key: copyBytes(message.key) }),
    value: copyBytes(message.value),
    ...(message.headers === undefined ? {} : {
      headers: message.headers.map((header) => ({
        ...header,
        value: copyBytes(header.value),
      })),
    }),
  };
}

/** Copy mutable payloads into disjoint slices of one private buffer per send. */
export function snapshotProduceMessages(
  messages: readonly KafkaProduceMessage[],
  byteLength: number,
): KafkaProduceMessage[] {
  if (messages.length === 1 || byteLength === 0) {
    return messages.map(snapshotProduceMessage);
  }
  const bytes = new Uint8Array(byteLength);
  let offset = 0;
  const copyBytes = (value: ProduceValue): ProduceValue => {
    if (!(value instanceof Uint8Array)) {
      return value;
    }
    const start = offset;
    bytes.set(value, start);
    offset += value.byteLength;
    return bytes.subarray(start, offset);
  };
  return messages.map((message) => copyProduceMessage(message, copyBytes));
}

export function estimateProduceMessagePayloadBytes(
  message: KafkaProduceMessage,
  reservation?: { binaryBytes: number },
): number {
  validateProduceMessageFields(message);
  const byteLength = (value: string | Uint8Array | null | undefined): number => {
    if (value === null || value === undefined) {return 0;}
    if (typeof value === 'string') {return Buffer.byteLength(value);}
    if (reservation) {reservation.binaryBytes += value.byteLength;}
    return value.byteLength;
  };
  return byteLength(message.key) + byteLength(message.value) +
    (message.headers?.reduce((size, header) =>
      size + Buffer.byteLength(header.key) + byteLength(header.value) + 16, 0) ?? 0);
}

export function validateTransactionalGroupMetadata(groupMetadata: KafkaTransactionalGroupMetadata | undefined): void {
  if (groupMetadata === undefined) {
    return;
  }
  if (!Number.isSafeInteger(groupMetadata.generationIdOrMemberEpoch) ||
    groupMetadata.generationIdOrMemberEpoch < 0 || groupMetadata.generationIdOrMemberEpoch > 0x7fff_ffff ||
    typeof groupMetadata.memberId !== 'string' || groupMetadata.memberId.length === 0 ||
    (groupMetadata.groupInstanceId !== undefined && groupMetadata.groupInstanceId !== null &&
      (typeof groupMetadata.groupInstanceId !== 'string' || groupMetadata.groupInstanceId.length === 0))) {
    throw new KafkaProtocolError('Transactional group metadata contains an invalid generation or member identity');
  }
}

export function groupTransactionalOffsetTopics(
  offsets: readonly KafkaTransactionalOffset[],
): readonly KafkaTxnOffsetCommitTopicV0[] {
  const groupedOffsets = new Map<string, Array<{
    partitionIndex: number;
    committedOffset: bigint;
    committedLeaderEpoch: number;
    committedMetadata: string | null;
  }>>();
  const seen = new Set<string>();
  for (const offset of offsets) {
    if (!offset.topic || offset.topic.length > 249 ||
      !Number.isSafeInteger(offset.partition) || offset.partition < 0 ||
      offset.offset < 0n || offset.offset > 0x7fff_ffff_ffff_ffffn ||
      (offset.leaderEpoch !== undefined &&
        (!Number.isSafeInteger(offset.leaderEpoch) || offset.leaderEpoch < -1 ||
          offset.leaderEpoch > 0x7fff_ffff)) ||
      (offset.metadata !== undefined && offset.metadata !== null && typeof offset.metadata !== 'string')) {
      throw new KafkaProtocolError('Transactional offset contains an invalid topic, partition, offset, or metadata');
    }
    const key = JSON.stringify([offset.topic, offset.partition]);
    if (seen.has(key)) {
      throw new KafkaProtocolError(`Transactional offset list contains duplicate ${offset.topic} partition ${offset.partition}`);
    }
    seen.add(key);
    const topicOffsets = groupedOffsets.get(offset.topic) ?? [];
    topicOffsets.push({
      partitionIndex: offset.partition,
      committedOffset: offset.offset,
      committedLeaderEpoch: offset.leaderEpoch ?? -1,
      committedMetadata: offset.metadata ?? null,
    });
    groupedOffsets.set(offset.topic, topicOffsets);
  }
  return [...groupedOffsets].map(([name, partitions]) => ({ name, partitions }));
}

export function minimumTxnOffsetCommitVersion(
  groupMetadata: KafkaTransactionalGroupMetadata | undefined,
  offsets: readonly KafkaTransactionalOffset[],
): number {
  if (groupMetadata !== undefined) {
    return 3;
  }
  return offsets.some((offset) => offset.leaderEpoch !== undefined && offset.leaderEpoch !== -1) ? 2 : 0;
}

export function throwOnTransactionalOffsetError(errorCode: number, context: string): void {
  if (errorCode === 0) {
    return;
  }
  const errorName = brokerErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
  throw new KafkaBrokerError(errorCode, `${context}: ${errorName}`);
}

export function parseBrokerAddress(value: string): KafkaBrokerAddress {
  const address = value.trim();
  const ipv6 = /^\[([^\]]+)\]:(\d+)$/u.exec(address);
  const host = ipv6?.[1] ?? address.slice(0, address.lastIndexOf(':'));
  const portValue = ipv6?.[2] ?? address.slice(address.lastIndexOf(':') + 1);
  if (!host || (!ipv6 && (address.indexOf(':') !== address.lastIndexOf(':')))) {
    throw new KafkaProtocolError(`Invalid Kafka bootstrap address: ${value}`);
  }
  const port = Number(portValue);
  if (!Number.isSafeInteger(port) || port < 1 || port > 65535) {
    throw new KafkaProtocolError(`Invalid Kafka bootstrap port: ${portValue}`);
  }
  return { host, port };
}

export function positiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} must be a positive INT32`);
  }
  return value;
}

export function scramMechanismId(mechanism: KafkaScramMechanismName): 1 | 2 {
  return mechanism === 'SCRAM-SHA-256' ? 1 : 2;
}

export function validateScramCredentialInput(input: KafkaScramCredentialUpsertionInput): void {
  const iterations = input.iterations ?? 4_096;
  if (input.name.length === 0 || input.name.includes('\0') ||
    typeof input.password !== 'string' || input.password.includes('\0') ||
    !Number.isSafeInteger(iterations) || iterations < 4_096 || iterations > 16_384) {
    throw new KafkaProtocolError('Kafka SCRAM credential name, password, or iteration count is invalid');
  }
}

export function deriveScramSaltedPassword(
  password: string,
  salt: Uint8Array,
  iterations: number,
  mechanism: 1 | 2,
): Promise<Buffer> {
  const keyLength = mechanism === 1 ? 32 : 64;
  const digest = mechanism === 1 ? 'sha256' : 'sha512';
  return new Promise((resolve, reject) => {
    pbkdf2(password, salt, iterations, keyLength, digest, (error, derivedKey) => {
      if (error) {
        reject(error);
      } else {
        resolve(derivedKey);
      }
    });
  });
}

export function metadataRequestBody(
  topics: readonly KafkaMetadataTopicInput[] | undefined,
  apiVersion: number,
  allowAutoTopicCreation = true,
): Uint8Array {
  return encodeMetadataRequest(apiVersion, topics ?? null, allowAutoTopicCreation);
}

export function assertMetadataSuccess(metadata: KafkaMetadata): void {
  const errorCode = metadata.errorCode ?? 0;
  if (errorCode !== 0) {
    const errorName = brokerErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
    throw new KafkaBrokerError(errorCode, `Kafka Metadata failed: ${errorName}`);
  }
}

export function mergeKafkaMetadata(
  previous: KafkaMetadata | undefined,
  next: KafkaMetadata,
  requestedTopics: readonly KafkaMetadataTopicInput[] | undefined,
): KafkaMetadata {
  let topics = next.topics;
  if (previous !== undefined && requestedTopics !== undefined) {
    const mergedTopics = [...previous.topics];
    for (const replacement of next.topics) {
      const index = mergedTopics.findIndex((current) =>
        (replacement.topicId !== undefined && current.topicId === replacement.topicId) ||
        (replacement.name !== null && current.name === replacement.name));
      if (index < 0) {
        mergedTopics.push(replacement);
      } else {
        mergedTopics[index] = replacement;
      }
    }
    topics = mergedTopics;
  }
  return {
    ...next,
    brokers: next.brokers.length > 0 ? next.brokers : previous?.brokers ?? [],
    topics,
    ...(next.clusterId === undefined && previous?.clusterId !== undefined
      ? { clusterId: previous.clusterId }
      : {}),
    ...(next.controllerId === undefined && previous?.controllerId !== undefined
      ? { controllerId: previous.controllerId }
      : {}),
    ...(next.clusterAuthorizedOperations === undefined && previous?.clusterAuthorizedOperations !== undefined
      ? { clusterAuthorizedOperations: previous.clusterAuthorizedOperations }
      : {}),
  };
}

export function canRefreshMetadataFromAnotherBroker(cause: unknown): boolean {
  return cause instanceof KafkaTransportError || cause instanceof AggregateError ||
    (cause instanceof KafkaBrokerError && cause.errorCode === rebootstrapRequired);
}

export function isRetryableMetadataRefreshFailure(cause: unknown): boolean {
  if (cause instanceof AggregateError) {
    return cause.errors.length > 0 && cause.errors.every(isRetryableMetadataRefreshFailure);
  }
  return canRefreshMetadataFromAnotherBroker(cause);
}

export async function requestApiVersions(
  connection: KafkaConnection,
  identity?: KafkaApiVersionsNodeIdentity,
  legacyOnly = false,
): Promise<KafkaApiVersionsResponse> {
  const legacyResponse = await connection.request({
    apiKey: apiVersionsKey,
    apiVersion: 0,
    body: new Uint8Array(0),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
  });
  const legacyVersions = decodeApiVersionsBody(legacyResponse.body);
  negotiateApiVersion(legacyVersions, apiVersionsKey, { minimum: 0, maximum: 0 });
  const legacyApiVersions: KafkaApiVersionsResponse = {
    errorCode: 0,
    versions: legacyVersions,
    supportedFeatures: [],
    finalizedFeaturesEpoch: -1n,
    finalizedFeatures: [],
    zkMigrationReady: false,
  };
  // SASL brokers expect the handshake immediately after the first ApiVersions request.
  if (legacyOnly) {
    return legacyApiVersions;
  }
  const supportedRange = legacyVersions.find(({ apiKey }) => apiKey === apiVersionsKey);
  if (!supportedRange || supportedRange.maxVersion < 3) {
    return legacyApiVersions;
  }
  const apiVersion = identity && supportedRange.maxVersion >= 5 ? 5 : 3;
  try {
    const response = await connection.request({
      apiKey: apiVersionsKey,
      apiVersion,
      body: apiVersion === 5 && identity
        ? encodeApiVersionsRequestBodyV5(identity)
        : encodeApiVersionsRequestBodyV3(),
      requestHeaderVersion: requestHeaderVersion(apiVersionsKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(apiVersionsKey, apiVersion),
    });
    const apiVersions = decodeApiVersionsResponseBody(apiVersion, response.body);
    negotiateApiVersion(apiVersions.versions, apiVersionsKey, { minimum: 0, maximum: 0 });
    return apiVersions;
  } catch (cause) {
    if (cause instanceof KafkaBrokerError && cause.errorCode === rebootstrapRequired) {
      throw cause;
    }
    if (connection.connected) {
      return legacyApiVersions;
    }
    throw cause;
  }
}

export async function requestKafkaAdminOnController(
  connection: KafkaConnection,
  apiVersions: readonly KafkaApiVersion[],
  apiKey: number,
  supportedVersions: ApiVersionRange,
  bodyForVersion: (apiVersion: number) => Uint8Array,
  minimumTimeoutMs?: number,
): Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }> {
  const apiVersion = negotiateApiVersion(apiVersions, apiKey, supportedVersions);
  const response = await connection.request({
    apiKey,
    apiVersion,
    body: bodyForVersion(apiVersion),
    requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
    responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
    ...(minimumTimeoutMs === undefined ? {} : { minimumTimeoutMs }),
  });
  return { response, apiVersion };
}

export function emptyTransactionDescription(
  transactionalId: string,
  errorCode: number,
): KafkaDescribeTransactionState {
  return {
    errorCode,
    transactionalId,
    transactionState: '',
    transactionTimeoutMs: 0,
    transactionStartTimeMs: -1n,
    producerId: -1n,
    producerEpoch: -1,
    topics: [],
  };
}

export function positiveMurmur2(bytes: Uint8Array): number {
  let hash = 0x9747_b28c ^ bytes.byteLength;
  const multiplier = 0x5bd1_e995;
  let offset = 0;
  let remaining = bytes.byteLength;
  while (remaining >= 4) {
    let value = (bytes[offset] ?? 0) & 0xff;
    value |= ((bytes[offset + 1] ?? 0) & 0xff) << 8;
    value |= ((bytes[offset + 2] ?? 0) & 0xff) << 16;
    value |= ((bytes[offset + 3] ?? 0) & 0xff) << 24;
    value = Math.imul(value, multiplier);
    value ^= value >>> 24;
    value = Math.imul(value, multiplier);
    hash = Math.imul(hash, multiplier) ^ value;
    offset += 4;
    remaining -= 4;
  }
  if (remaining === 3) {hash ^= (bytes[offset + 2] ?? 0) << 16;}
  if (remaining >= 2) {hash ^= (bytes[offset + 1] ?? 0) << 8;}
  if (remaining >= 1) {
    hash ^= bytes[offset] ?? 0;
    hash = Math.imul(hash, multiplier);
  }
  hash ^= hash >>> 13;
  hash = Math.imul(hash, multiplier);
  hash ^= hash >>> 15;
  return hash & 0x7fff_ffff;
}

export function isRetriableIdempotentError(error: Error): boolean {
  return error instanceof KafkaTransportError ||
    (error instanceof KafkaBrokerError &&
      retryableIdempotentProduceErrors.has(error.errorCode));
}

export { KafkaBrokerConnectionError } from '../error-definitions.js';
