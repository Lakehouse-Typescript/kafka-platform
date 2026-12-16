import { randomBytes } from 'node:crypto';
import type { KafkaCompressionType } from '../protocol/compression.js';

import { access, mkdir, open, readFile, readdir, realpath, rename, rm, unlink, type FileHandle } from 'node:fs/promises';

import { basename, dirname, isAbsolute, join } from 'node:path';

import { KafkaBrokerError, KafkaMetadataCommitTimeoutError, KafkaProtocolError } from '../errors.js';

import { compareOrderedScalars } from '../utils/comparison.js';

import { emitKafkaLog, type KafkaLogHandler } from '../observability.js';

import { invalidRequest, kafkaStorageError, replicaNotAvailable, staleBrokerEpoch, unknownTopicOrPartition } from '../protocol/error-codes.js';

import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';

import {
  kafka44ApiVersionsFeatureState,
  kafka44FeatureCapabilityMap,
  kafka44SnapshotFeatureLevels,
  type KafkaApiVersionsFeatureState,
} from '../protocol/features.js';

import {
  decodeKafkaMetadataRecord,
  encodeKafkaMetadataRecord,
  type KafkaMetadataRecord,
  type KafkaAccessControlEntryRecord,
  type KafkaBrokerRegistrationChangeRecord,
  type KafkaBrokerRegistrationRecord,
  type KafkaControllerRegistrationRecord,
  type KafkaClientMetricsConfigRecord,
  type KafkaDynamicConfigRecord,
  type KafkaClientQuotaRecord,
  type KafkaDelegationTokenRecord,
  type KafkaFeatureLevelRecord,
  type KafkaPartitionChangeRecord,
  type KafkaPartitionRecord,
  type KafkaRemoveAccessControlEntryRecord,
  type KafkaRemoveDelegationTokenRecord,
  type KafkaRemoveUserScramCredentialRecord,
  type KafkaRemoveTopicRecord,
  type KafkaRemoteLogSegmentRecord,
  type KafkaRemoteLogSegmentUpdateRecord,
  type KafkaUserScramCredentialRecord,
  type KafkaUnregisterControllerRecord,
} from '../protocol/metadata-record.js';

import { encodeRecordBatch } from '../protocol/produce.js';

import { encodeKafkaLeaderChangeControlRecord } from '../raft/control-record.js';

import { KafkaAppendSyncCoordinator } from './append-sync-coordinator.js';

import {
  loadKafkaDirectoryState,
  logDirectoryPathSuffix,
  partitionDirectoryStateKey,
  saveKafkaDirectoryState,
  type KafkaLocalDirectoryAssignment,
  type KafkaPendingDirectoryMove,
} from './directory-state.js';

import { syncDirectory } from './filesystem.js';

import { defaultIndexIntervalBytes, defaultIndexSizeMaxBytes } from './partition-log-internal.js';

import type { KafkaRemoteLogStorageProvider } from './remote-log-storage.js';

import {
  compactCommittedHistory,
  KafkaTopicPartitionMetadataHistory,
} from './metadata-history.js';

import type { KafkaCommittedTopicMetadata } from './metadata-history.js';

import {
  decodeKafkaVotersRecord,
  encodeKafkaControlRecordKey,
  encodeKafkaVotersRecord,
  kafkaVotersControlRecordType,
  validateKafkaBootstrapVoters,
  type KafkaBootstrapVoter,
  type KafkaStaticControllerVoter,
} from './bootstrap-snapshot.js';

import {
  decodeKafkaMetadataSnapshotFile,
  encodeKafkaMetadataSnapshotBatches,
} from './metadata-snapshot.js';

import {
  type KafkaPartitionLog,
  type KafkaFetchedBatches,
  type KafkaPartitionLogRuntimeConfig,
} from './partition-log.js';

import {
  generateKafkaUuid,
  loadKafkaStorageDirectoryIdentity,
  loadKafkaStorageIdentity,
  type KafkaStorageDirectoryIdentity,
  type KafkaStorageIdentity,
} from './storage-format.js';

export interface PersistedTopic {
  readonly name: string;
  readonly partitionCount: number;
}

export interface PersistedMetadataV1 {
  readonly version: 1;
  readonly topics: readonly PersistedTopic[];
}

export interface PersistedMetadata {
  readonly version: 2;
  readonly clusterId: string;
  readonly topics: readonly PersistedTopic[];
}

export interface KafkaDirectoryMoveWorker {
  readonly controller: AbortController;
  task: Promise<void>;
}

export interface KafkaBrokerRegistrationHistoryEntry {
  readonly record: KafkaBrokerRegistrationRecord | null;
  readonly endOffset: bigint;
  readonly isRegistrationRecord: boolean;
}

export interface KafkaControllerRegistrationHistoryEntry {
  readonly record: KafkaControllerRegistrationRecord | null;
  readonly endOffset: bigint;
}

export interface KafkaFeatureLevelHistoryEntry {
  readonly record: KafkaFeatureLevelRecord;
  readonly endOffset: bigint;
}

export interface KafkaClientMetricsConfigHistoryEntry {
  readonly record: KafkaClientMetricsConfigRecord | null;
  readonly endOffset: bigint;
}

export interface KafkaDynamicConfigHistoryEntry {
  readonly record: KafkaDynamicConfigRecord | null;
  readonly endOffset: bigint;
}

export interface KafkaLogManagerOptions {
  readonly logDirectory: string;
  readonly logDirectories?: readonly string[];
  readonly nodeId: number;
  readonly staticControllerVoters?: readonly KafkaStaticControllerVoter[];
  readonly maxBatchBytes: number;
  /** @internal */
  readonly messageMaxBytes?: number;
  /** @internal */
  readonly maxDecompressedMessageBytes?: number;
  /** @internal */
  readonly maxBatchBytesConfigured?: boolean;
  /** @internal */
  readonly messageMaxBytesConfigured?: boolean;
  readonly producerIdExpirationMs?: number;
  readonly logSegmentBytes?: number;
  readonly logIndexIntervalBytes?: number;
  readonly logIndexSizeMaxBytes?: number;
  readonly logSegmentMs?: bigint;
  readonly logSegmentJitterMs?: bigint;
  readonly logSegmentDeleteDelayMs?: bigint;
  readonly logRetentionMs?: bigint;
  readonly logRetentionBytes?: bigint;
  readonly logLocalRetentionMs?: bigint;
  readonly logLocalRetentionBytes?: bigint;
  readonly logRemoteCopyLagMs?: bigint;
  readonly logRemoteCopyLagBytes?: bigint;
  readonly compressionType?: KafkaCompressionType;
  readonly compressionGzipLevel?: number;
  readonly compressionLz4Level?: number;
  readonly compressionZstdLevel?: number;
  readonly logMessageTimestampType?: 'CreateTime' | 'LogAppendTime';
  readonly logMessageTimestampBeforeMaxMs?: bigint;
  readonly logMessageTimestampAfterMaxMs?: bigint;
  readonly minInSyncReplicas?: number;
  readonly uncleanLeaderElectionEnable?: boolean | undefined;
  readonly logRetentionCheckIntervalMs?: number;
  readonly replicaHighWatermarkCheckpointIntervalMs?: number;
  readonly logAppendSyncIntervalMs?: number;
  readonly logFlushSchedulerIntervalMs?: bigint;
  readonly logFlushIntervalMessages?: bigint;
  readonly logFlushIntervalMs?: bigint;
  readonly remoteLogStorageProvider?: KafkaRemoteLogStorageProvider;
  /** @internal */
  readonly isMetadataLeader?: () => boolean;
  /** @internal */
  readonly forwardRemoteLogMetadata?: (
    record: KafkaRemoteLogSegmentRecord | KafkaRemoteLogSegmentUpdateRecord,
    leaderEpoch: number,
  ) => Promise<bigint>;
  readonly metadataSnapshotMaxRecordBytesBetweenSnapshots?: bigint;
  readonly metadataSnapshotMaxIntervalMs?: bigint;
  readonly defaultPartitions: number;
  readonly brokerIds?: readonly number[];
  readonly defaultReplicationFactor?: number;
  readonly onLog?: KafkaLogHandler;
}

export interface KafkaMetadataSnapshotChunk {
  readonly size: bigint;
  readonly position: bigint;
  readonly records: Uint8Array | null;
}

export type KafkaMetadataSnapshotChunkReader = (
  position: bigint,
  maxBytes: number,
) => Promise<KafkaMetadataSnapshotChunk>;

export interface KafkaLogDirectoryView {
  readonly path: string;
  readonly directoryId: string;
  readonly partitions: readonly {
    readonly topic: string;
    readonly partition: number;
    readonly log: KafkaPartitionLog;
    readonly isFuture: boolean;
  }[];
}

export interface KafkaTopicCreationResult {
  readonly partitions: readonly KafkaPartitionLog[];
  readonly created: boolean;
  readonly committed: boolean;
}

export type KafkaTopicPartitionExpansionResult =
  | { readonly status: 'expanded' | 'validated'; readonly partitionCount: number; readonly committed: true }
  | { readonly status: 'missing' }
  | { readonly status: 'invalid-count'; readonly currentCount: number }
  | { readonly status: 'invalid-assignment'; readonly message: string }
  | { readonly status: 'too-many' }
  | { readonly status: 'timeout'; readonly partitionCount: number };

export type KafkaTopicDeletionResult =
  | { readonly status: 'deleted'; readonly topicId: string }
  | { readonly status: 'missing' }
  | { readonly status: 'unknown-topic-id' }
  | { readonly status: 'timeout'; readonly topicId: string };

export interface KafkaTopicPartitionMetadata {
  readonly partition: number;
  readonly leaderId: number;
  readonly leaderEpoch: number;
  readonly replicas: readonly number[];
  readonly isr: readonly number[];
  readonly addingReplicas: readonly number[];
  readonly removingReplicas: readonly number[];
}

export type KafkaPartitionChangeResult =
  | { readonly status: 'updated'; readonly record: KafkaPartitionRecord }
  | { readonly status: 'stale'; readonly record: KafkaPartitionRecord }
  | { readonly status: 'missing' }
  | { readonly status: 'timeout'; readonly record: KafkaPartitionRecord };

export interface KafkaPartitionChangeRequest {
  readonly topicId: string;
  readonly partitionId: number;
  readonly expectedLeaderEpoch: number;
  readonly expectedPartitionEpoch: number;
  readonly isr?: readonly number[];
  readonly leader?: number;
  readonly replicas?: readonly number[];
  readonly directories?: readonly string[];
  readonly addingReplicas?: readonly number[];
  readonly removingReplicas?: readonly number[];
  readonly leaderRecoveryState?: number;
}

export interface KafkaScramCredentialHistoryEntry {
  readonly record: KafkaUserScramCredentialRecord | null;
  readonly endOffset: bigint;
}

export interface KafkaAclHistoryEntry {
  readonly record: KafkaAccessControlEntryRecord | null;
  readonly endOffset: bigint;
}

export interface KafkaClientQuotaHistoryEntry {
  readonly record: KafkaClientQuotaRecord;
  readonly endOffset: bigint;
}

export interface KafkaDelegationTokenHistoryEntry {
  readonly record: KafkaDelegationTokenRecord | null;
  readonly endOffset: bigint;
}

export const legacyMetadataFile = 'metadata.json';

export const defaultLogSegmentBytes = 1024 * 1024 * 1024;

export const defaultLogIndexIntervalBytes = defaultIndexIntervalBytes;

export const defaultLogFlushIntervalMessages = 0x7fff_ffff_ffff_ffffn;

export const defaultLogFlushIntervalMs = 0x7fff_ffff_ffff_ffffn;

export const defaultLogFlushSchedulerIntervalMs = 0x7fff_ffff_ffff_ffffn;

export const defaultLogIndexSizeMaxBytes = defaultIndexSizeMaxBytes;

export const defaultLogSegmentMs = 604_800_000n;

export const defaultLogSegmentJitterMs = 0n;

export const defaultLogSegmentDeleteDelayMs = 60_000n;

export const defaultLogRetentionMs = 604_800_000n;

export const defaultLogRetentionBytes = -1n;

export const defaultLogDeleteRetentionMs = 86_400_000n;

export const defaultMinCleanableDirtyRatio = 0.5;

export const defaultMinCompactionLagMs = 0n;

export const defaultMaxCompactionLagMs = 0x7fff_ffff_ffff_ffffn;

export const defaultRetentionCheckIntervalMs = 300_000;

export const defaultReplicaHighWatermarkCheckpointIntervalMs = 5_000;

export const defaultMetadataSnapshotMaxRecordBytesBetweenSnapshots = 20n * 1024n * 1024n;

export const defaultMetadataSnapshotMaxIntervalMs = 3_600_000n;

export const maxConcurrentPartitionLogRecoveries = 4;

export const unassignedDirectoryId = 'AAAAAAAAAAAAAAAAAAAAAA';

export const directoryMoveStateFilename = 'log-directory-state.json';

export const directoryMoveCheckIntervalMs = 200;

export const producerIdBlockSize = 1_000;

export const maxProducerId = 0x7fff_ffff_ffff_ffffn;

export const internalTopicsWithoutDeleteRetention = new Set([
  '__consumer_offsets',
  '__transaction_state',
  '__share_group_state',
]);

export const internalTopicsWithDefaultCompaction = new Set([
  '__consumer_offsets',
  '__transaction_state',
]);

export function topicCleanupPolicies(value: string): ReadonlySet<'delete' | 'compact'> {
  return new Set(value.split(',').map((policy) => policy.trim()).filter(
    (policy): policy is 'delete' | 'compact' => policy === 'delete' || policy === 'compact',
  ));
}

export async function hasLogFiles(path: string): Promise<boolean> {
  let entries: string[];
  try {
    entries = await readdir(dirname(path));
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      return false;
    }
    throw cause;
  }
  const stem = basename(path);
  return entries.some((entry) => entry === stem || entry.startsWith(`${stem}.`));
}

export async function removeLogFiles(path: string): Promise<void> {
  let entries: string[];
  try {
    entries = await readdir(dirname(path));
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      return;
    }
    throw cause;
  }
  const stem = basename(path);
  for (const entry of entries) {
    if (entry === stem || entry.startsWith(`${stem}.`)) {
      await unlink(join(dirname(path), entry));
    }
  }
  await syncDirectory(dirname(path));
}

export function delay(timeoutMs: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', finish);
      resolve();
    };
    const timer = setTimeout(finish, timeoutMs);
    signal?.addEventListener('abort', finish, { once: true });
  });
}

export function partitionDirectoryId(
  record: KafkaPartitionRecord,
  nodeId: number,
  defaultDirectoryId: string,
): string | undefined {
  const replicaIndex = record.replicas.indexOf(nodeId);
  if (replicaIndex < 0) {
    return undefined;
  }
  return record.directories.length === 0 ? defaultDirectoryId : record.directories[replicaIndex];
}

export function topicConfigInt32(
  configs: ReadonlyMap<string, string> | undefined,
  name: string,
  fallback: number | undefined,
  minimum = 1024 * 1024,
  maximum = 0x7fff_ffff,
): number | undefined {
  const value = configs?.get(name);
  if (value === undefined) {
    return fallback;
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > maximum) {
    throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`);
  }
  return parsed;
}

export function topicConfigNonNegativeInt32(
  configs: ReadonlyMap<string, string> | undefined,
  name: string,
  fallback: number | undefined,
): number | undefined {
  const value = configs?.get(name);
  if (value === undefined) {
    return fallback;
  }
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`);
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0 || parsed > 0x7fff_ffff) {
    throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`);
  }
  return parsed;
}

export function topicConfigInt64(
  configs: ReadonlyMap<string, string> | undefined,
  name: string,
  fallback: bigint,
): bigint {
  const value = configs?.get(name);
  if (value === undefined) {
    return fallback;
  }
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`);
  }
  try {
    const parsed = BigInt(value);
    let minimum = name === 'local.retention.ms' || name === 'local.retention.bytes' ? -2n : -1n;
    if (name === 'segment.ms' || name === 'max.compaction.lag.ms') {
      minimum = 1n;
    } else if (name === 'delete.retention.ms' || name === 'min.compaction.lag.ms') {
      minimum = 0n;
    }
    if (parsed < minimum || parsed > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`);
    }
    return parsed;
  } catch (cause) {
    if (cause instanceof KafkaProtocolError) {
      throw cause;
    }
    throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`, { cause });
  }
}

export function topicConfigDouble(
  configs: ReadonlyMap<string, string> | undefined,
  name: string,
  fallback: number,
): number {
  const value = configs?.get(name);
  if (value === undefined) {
    return fallback;
  }
  const parsed = Number(value);
  if (!Number.isFinite(parsed) || parsed < 0 || parsed > 1) {
    throw new KafkaProtocolError(`Kafka topic config ${name} has an invalid value`);
  }
  return parsed;
}

export function scramCredentialKey(name: string, mechanism: number): string {
  return `${name}\u0000${mechanism}`;
}

export function clientQuotaRecordKey(
  entity: KafkaClientQuotaRecord['entity'],
  quotaKey: string,
): string {
  const canonicalEntity = [...entity]
    .sort((left, right) => left.entityType.localeCompare(right.entityType))
    .map(({ entityType, entityName }) => [entityType, entityName]);
  return JSON.stringify([canonicalEntity, quotaKey]);
}

export function compareScramCredentialKeys(left: string, right: string): number {
  const leftSeparator = left.lastIndexOf('\u0000');
  const rightSeparator = right.lastIndexOf('\u0000');
  const nameOrder = left.slice(0, leftSeparator).localeCompare(right.slice(0, rightSeparator));
  return nameOrder || Number(left.slice(leftSeparator + 1)) - Number(right.slice(rightSeparator + 1));
}

export function readKafkaControlRecordType(key: Uint8Array | null): number {
  if (key === null || key.byteLength !== 4) {
    throw new KafkaProtocolError('Kafka control record has an invalid key');
  }
  const view = new DataView(key.buffer, key.byteOffset, key.byteLength);
  const version = view.getInt16(0, false);
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka control record key version ${version} is not supported`);
  }
  return view.getInt16(2, false);
}

export function validateTopicName(name: string): void {
  if (typeof name !== 'string' || name.length === 0 || Buffer.byteLength(name, 'utf8') > 249 ||
    name === '.' || name === '..') {
    throw new KafkaProtocolError('Kafka topic name must contain between 1 and 249 UTF-8 bytes');
  }
}

export function parsePersistedMetadata(value: unknown, path: string): PersistedMetadataV1 | PersistedMetadata {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new KafkaProtocolError(`Kafka metadata at ${path} has an unsupported format`);
  }
  const record = value as Record<string, unknown>;
  if ((record.version !== 1 && record.version !== 2) || !Array.isArray(record.topics)) {
    throw new KafkaProtocolError(`Kafka metadata at ${path} has an unsupported format`);
  }
  const seenTopics = new Set<string>();
  const topics = record.topics.map((topic): PersistedTopic => {
    if (!topic || typeof topic !== 'object' || Array.isArray(topic)) {
      throw new KafkaProtocolError(`Kafka metadata at ${path} contains an invalid topic`);
    }
    const persistedTopic = topic as Record<string, unknown>;
    if (typeof persistedTopic.name !== 'string' ||
      !Number.isSafeInteger(persistedTopic.partitionCount) ||
      (persistedTopic.partitionCount as number) < 1 ||
      (persistedTopic.partitionCount as number) > 0x7fff_ffff) {
      throw new KafkaProtocolError(`Kafka metadata at ${path} contains an invalid topic`);
    }
    validateTopicName(persistedTopic.name);
    if (seenTopics.has(persistedTopic.name)) {
      throw new KafkaProtocolError(`Kafka metadata at ${path} repeats topic ${persistedTopic.name}`);
    }
    seenTopics.add(persistedTopic.name);
    return { name: persistedTopic.name, partitionCount: persistedTopic.partitionCount as number };
  });
  if (record.version === 1) {
    return { version: 1, topics };
  }
  if (typeof record.clusterId !== 'string') {
    throw new KafkaProtocolError(`Kafka metadata at ${path} has an invalid cluster ID`);
  }
  const clusterIdBytes = Buffer.from(record.clusterId, 'base64url');
  if (clusterIdBytes.byteLength !== 16 || clusterIdBytes.toString('base64url') !== record.clusterId) {
    throw new KafkaProtocolError(`Kafka metadata at ${path} has an invalid cluster ID`);
  }
  return { version: 2, clusterId: record.clusterId, topics };
}

export { randomBytes, access, mkdir, open, readFile, readdir, realpath, rename, rm, unlink, type FileHandle, basename, dirname, isAbsolute, join, KafkaBrokerError, KafkaMetadataCommitTimeoutError, KafkaProtocolError, compareOrderedScalars, emitKafkaLog, type KafkaLogHandler, invalidRequest, kafkaStorageError, replicaNotAvailable, staleBrokerEpoch, unknownTopicOrPartition, decodeRecordSetWithPosition, kafka44ApiVersionsFeatureState, kafka44FeatureCapabilityMap, kafka44SnapshotFeatureLevels, type KafkaApiVersionsFeatureState, decodeKafkaMetadataRecord, encodeKafkaMetadataRecord, type KafkaMetadataRecord, type KafkaAccessControlEntryRecord, type KafkaBrokerRegistrationChangeRecord, type KafkaBrokerRegistrationRecord, type KafkaControllerRegistrationRecord, type KafkaClientMetricsConfigRecord, type KafkaDynamicConfigRecord, type KafkaClientQuotaRecord, type KafkaDelegationTokenRecord, type KafkaFeatureLevelRecord, type KafkaPartitionChangeRecord, type KafkaPartitionRecord, type KafkaRemoteLogSegmentRecord, type KafkaRemoteLogSegmentUpdateRecord, type KafkaRemoveAccessControlEntryRecord, type KafkaRemoveDelegationTokenRecord, type KafkaRemoveUserScramCredentialRecord, type KafkaRemoveTopicRecord, type KafkaUserScramCredentialRecord, type KafkaUnregisterControllerRecord, encodeRecordBatch, encodeKafkaLeaderChangeControlRecord, KafkaAppendSyncCoordinator, loadKafkaDirectoryState, logDirectoryPathSuffix, partitionDirectoryStateKey, saveKafkaDirectoryState, type KafkaLocalDirectoryAssignment, type KafkaPendingDirectoryMove, syncDirectory, compactCommittedHistory, KafkaTopicPartitionMetadataHistory, type KafkaCommittedTopicMetadata, decodeKafkaVotersRecord, encodeKafkaControlRecordKey, encodeKafkaVotersRecord, kafkaVotersControlRecordType, validateKafkaBootstrapVoters, type KafkaBootstrapVoter, decodeKafkaMetadataSnapshotFile, encodeKafkaMetadataSnapshotBatches, type KafkaFetchedBatches, type KafkaPartitionLogRuntimeConfig, generateKafkaUuid, loadKafkaStorageDirectoryIdentity, loadKafkaStorageIdentity, type KafkaStorageDirectoryIdentity, type KafkaStorageIdentity };
export { KafkaPartitionLog } from './partition-log.js';
