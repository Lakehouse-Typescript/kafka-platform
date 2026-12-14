export type { KafkaLogManagerOptions, KafkaMetadataSnapshotChunk, KafkaMetadataSnapshotChunkReader, KafkaLogDirectoryView, KafkaTopicCreationResult, KafkaTopicPartitionExpansionResult, KafkaTopicDeletionResult, KafkaTopicPartitionMetadata, KafkaPartitionChangeResult, KafkaPartitionChangeRequest } from './log-manager-internal.js';
import { type KafkaLogManagerOptions, KafkaProtocolError, type KafkaStorageDirectoryIdentity, type KafkaStorageIdentity, defaultLogRetentionBytes, defaultLogRetentionMs, defaultRetentionCheckIntervalMs, loadKafkaStorageDirectoryIdentity, loadKafkaStorageIdentity, mkdir, realpath, readdir, join } from './log-manager-internal.js';
import { KafkaLogManagerApplication } from './log-manager-application.js';
import type { KafkaRemoteLogMetadataManager } from './remote-log-metadata.js';
import { type KafkaRemoteLogSegmentTransferManager } from './remote-log-transfer.js';
import type { KafkaRemoteLogStorageProvider } from './remote-log-storage.js';
import { kafkaNoDirectoryId } from './bootstrap-snapshot.js';
import {
  isKafkaCompressionType,
  isKafkaGzipCompressionLevel,
  isKafkaLz4CompressionLevel,
  isKafkaZstdCompressionLevel,
} from '../protocol/compression.js';
import { maxKafkaDecompressedMessageBytes } from '../protocol/record-limits.js';
import { delayedDeletionDeadline, scheduleDelayedDeletion } from './delayed-file-deletion.js';

function validateLogDirectoryOption(options: KafkaLogManagerOptions): void {
  const directories = options.logDirectories;
  if (directories !== undefined && (!Array.isArray(directories) || directories.length > 999 ||
    directories.some((directory) => typeof directory !== 'string' || directory.length === 0))) {
    throw new KafkaProtocolError('Kafka log directories must be a list of non-empty paths');
  }
}

async function loadStorageDirectories(
  options: KafkaLogManagerOptions,
  identity: KafkaStorageIdentity,
): Promise<readonly KafkaStorageDirectoryIdentity[]> {
  const configuredDirectories = [options.logDirectory, ...(options.logDirectories ?? [])];
  if (configuredDirectories.length > 1_000 || configuredDirectories.some((directory) =>
    typeof directory !== 'string' || directory.length === 0)) {
    throw new KafkaProtocolError('Kafka log directories must be a list of non-empty paths');
  }
  const storageDirectories: KafkaStorageDirectoryIdentity[] = [];
  const canonicalPaths = new Set<string>();
  const directoryIds = new Set<string>();
  const voterDirectoryIds = new Set(identity.controllerVoters
    .map((voter) => voter.directoryId)
    .filter((directoryId) => directoryId !== kafkaNoDirectoryId));
  for (const [directoryIndex, directory] of configuredDirectories.entries()) {
    await mkdir(directory, { recursive: true });
    const canonicalPath = await realpath(directory);
    if (canonicalPaths.has(canonicalPath)) {
      throw new KafkaProtocolError(`Kafka log directory ${directory} is listed more than once`);
    }
    canonicalPaths.add(canonicalPath);
    const directoryIdentity = await loadKafkaStorageDirectoryIdentity(directory);
    if (directoryIdentity.clusterId !== identity.clusterId || directoryIdentity.nodeId !== identity.nodeId) {
      throw new KafkaProtocolError(`Kafka log directory ${directory} is formatted for a different cluster or node`);
    }
    if (directoryIds.has(directoryIdentity.directoryId)) {
      throw new KafkaProtocolError(`Kafka directory ID ${directoryIdentity.directoryId} is repeated`);
    }
    if (directoryIndex > 0 && voterDirectoryIds.has(directoryIdentity.directoryId)) {
      throw new KafkaProtocolError(
        `Kafka data directory ID ${directoryIdentity.directoryId} conflicts with a static controller voter`,
      );
    }
    directoryIds.add(directoryIdentity.directoryId);
    storageDirectories.push(directoryIdentity);
  }
  if (storageDirectories[0]?.directoryId !== identity.directoryId) {
    throw new KafkaProtocolError('Kafka primary log directory identity changed during startup');
  }
  return storageDirectories;
}

function validateBrokerOptions(options: KafkaLogManagerOptions): void {
  const brokerIds = options.brokerIds ?? [options.nodeId];
  if (brokerIds.length === 0 || new Set(brokerIds).size !== brokerIds.length || !brokerIds.includes(options.nodeId)) {
    throw new KafkaProtocolError('Kafka broker membership must contain unique IDs and include this node');
  }
  const defaultReplicationFactor = options.defaultReplicationFactor ?? 1;
  if (!Number.isSafeInteger(defaultReplicationFactor) || defaultReplicationFactor < 1 ||
    defaultReplicationFactor > brokerIds.length) {
    throw new KafkaProtocolError('Kafka default replication factor must fit the configured broker set');
  }
  const producerIdExpirationMs = options.producerIdExpirationMs ?? 86_400_000;
  if (!Number.isSafeInteger(producerIdExpirationMs) || producerIdExpirationMs < 1 ||
    producerIdExpirationMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka producer ID expiration must be a positive INT32');
  }
}

function hasInvalidSnapshotSettings(options: KafkaLogManagerOptions): boolean {
  return (options.metadataSnapshotMaxRecordBytesBetweenSnapshots !== undefined &&
    (options.metadataSnapshotMaxRecordBytesBetweenSnapshots < 1n ||
      options.metadataSnapshotMaxRecordBytesBetweenSnapshots > 0x7fff_ffff_ffff_ffffn)) ||
    (options.metadataSnapshotMaxIntervalMs !== undefined &&
      (options.metadataSnapshotMaxIntervalMs < 1n ||
        options.metadataSnapshotMaxIntervalMs > 0x7fff_ffff_ffff_ffffn));
}

function isInvalidOptionalInt64(value: bigint | undefined, minimum: bigint): boolean {
  return value !== undefined && (value < minimum || value > 0x7fff_ffff_ffff_ffffn);
}

function hasInvalidLogRetentionBounds(options: KafkaLogManagerOptions): boolean {
  const limits: readonly (readonly [bigint | undefined, bigint])[] = [
    [options.logSegmentMs, 1n],
    [options.logSegmentJitterMs, 0n],
    [options.logSegmentDeleteDelayMs, 0n],
    [options.logRetentionMs, -1n],
    [options.logRetentionBytes, -1n],
    [options.logLocalRetentionMs, -2n],
    [options.logLocalRetentionBytes, -2n],
    [options.logRemoteCopyLagMs, -1n],
    [options.logRemoteCopyLagBytes, -1n],
  ];
  return limits.some(([value, minimum]) => isInvalidOptionalInt64(value, minimum));
}

function hasInvalidLogSyncSettings(options: KafkaLogManagerOptions): boolean {
  return (options.logAppendSyncIntervalMs !== undefined &&
      (!Number.isSafeInteger(options.logAppendSyncIntervalMs) || options.logAppendSyncIntervalMs < 0 ||
        options.logAppendSyncIntervalMs > 1000)) ||
    isInvalidOptionalInt64(options.logFlushSchedulerIntervalMs, 0n) ||
    isInvalidOptionalInt64(options.logFlushIntervalMessages, 1n) ||
    isInvalidOptionalInt64(options.logFlushIntervalMs, 0n);
}

function hasInvalidMaxDecompressedMessageBytes(options: KafkaLogManagerOptions): boolean {
  const value = options.maxDecompressedMessageBytes;
  return value !== undefined && (!Number.isSafeInteger(value) || value < 1 ||
    value > maxKafkaDecompressedMessageBytes);
}

function hasInvalidLogManagerLimits(
  options: KafkaLogManagerOptions,
  retentionCheckIntervalMs: number,
): boolean {
  return (options.minInSyncReplicas !== undefined &&
      (!Number.isSafeInteger(options.minInSyncReplicas) || options.minInSyncReplicas < 1 ||
        options.minInSyncReplicas > 0x7fff_ffff)) ||
    !Number.isSafeInteger(retentionCheckIntervalMs) || retentionCheckIntervalMs < 1 ||
    retentionCheckIntervalMs > 0x7fff_ffff ||
    hasInvalidMaxDecompressedMessageBytes(options) ||
    (options.replicaHighWatermarkCheckpointIntervalMs !== undefined &&
      !Number.isSafeInteger(options.replicaHighWatermarkCheckpointIntervalMs)) ||
    hasInvalidLogSyncSettings(options) ||
    (options.logMessageTimestampType !== undefined && options.logMessageTimestampType !== 'CreateTime' &&
      options.logMessageTimestampType !== 'LogAppendTime') ||
    (options.compressionType !== undefined && !isKafkaCompressionType(options.compressionType)) ||
    (options.compressionGzipLevel !== undefined && !isKafkaGzipCompressionLevel(options.compressionGzipLevel)) ||
    (options.compressionLz4Level !== undefined && !isKafkaLz4CompressionLevel(options.compressionLz4Level)) ||
    (options.compressionZstdLevel !== undefined && !isKafkaZstdCompressionLevel(options.compressionZstdLevel)) ||
    isInvalidOptionalInt64(options.logMessageTimestampBeforeMaxMs, 0n) ||
    isInvalidOptionalInt64(options.logMessageTimestampAfterMaxMs, 0n);
}

function hasInvalidRemoteLogStorageProvider(options: KafkaLogManagerOptions): boolean {
  const provider = options.remoteLogStorageProvider;
  return provider !== undefined && (!provider || typeof provider !== 'object' ||
    typeof provider.storeSegment !== 'function' || typeof provider.readSegmentFile !== 'function' ||
    typeof provider.listSegments !== 'function' || typeof provider.deleteSegment !== 'function' ||
    (provider.close !== undefined && typeof provider.close !== 'function'));
}

function hasInvalidRemoteCopyLag(options: KafkaLogManagerOptions): boolean {
  const retentionMs = options.logRetentionMs ?? defaultLogRetentionMs;
  const retentionBytes = options.logRetentionBytes ?? defaultLogRetentionBytes;
  const localRetentionMs = options.logLocalRetentionMs ?? -2n;
  const localRetentionBytes = options.logLocalRetentionBytes ?? -2n;
  const effectiveLocalRetentionMs = localRetentionMs === -2n ? retentionMs : localRetentionMs;
  const effectiveLocalRetentionBytes = localRetentionBytes === -2n ? retentionBytes : localRetentionBytes;
  const remoteCopyLagMs = options.logRemoteCopyLagMs ?? 0n;
  const remoteCopyLagBytes = options.logRemoteCopyLagBytes ?? -1n;
  return (remoteCopyLagMs > 0n && effectiveLocalRetentionMs >= 0n &&
      remoteCopyLagMs > effectiveLocalRetentionMs) ||
    (remoteCopyLagBytes > 0n && effectiveLocalRetentionBytes >= 0n &&
      remoteCopyLagBytes > effectiveLocalRetentionBytes);
}

function validateLogSettings(options: KafkaLogManagerOptions): void {
  const retentionCheckIntervalMs = options.logRetentionCheckIntervalMs ?? defaultRetentionCheckIntervalMs;
  if (hasInvalidLogRetentionBounds(options) ||
    hasInvalidLogManagerLimits(options, retentionCheckIntervalMs) ||
    hasInvalidRemoteLogStorageProvider(options) || hasInvalidSnapshotSettings(options)) {
    throw new KafkaProtocolError('Kafka log segment and retention settings are invalid');
  }
  if (hasInvalidRemoteCopyLag(options)) {
    throw new KafkaProtocolError('Kafka remote copy lag must fit within effective local retention');
  }
}

export class KafkaLogManager extends KafkaLogManagerApplication implements KafkaRemoteLogMetadataManager {
  readonly remoteLogStorageProvider: KafkaRemoteLogStorageProvider | undefined;
  readonly remoteLogSegmentTransferManager: KafkaRemoteLogSegmentTransferManager | undefined;

  private constructor(options: KafkaLogManagerOptions, identity: KafkaStorageIdentity, storageDirectories: readonly KafkaStorageDirectoryIdentity[]) {
    super(options, identity, storageDirectories);
    this.remoteLogStorageProvider = options.remoteLogStorageProvider;
    this.remoteLogSegmentTransferManager = this.getRemoteLogSegmentTransferManager();
  }
  static async open(options: KafkaLogManagerOptions): Promise<KafkaLogManager> {
    validateLogDirectoryOption(options);
    await mkdir(options.logDirectory, { recursive: true });
    const identityOptions = options.staticControllerVoters === undefined
      ? {}
      : { staticControllerVoters: options.staticControllerVoters };
    const identity = await loadKafkaStorageIdentity(options.logDirectory, identityOptions);
    if (identity.nodeId !== options.nodeId) {
      throw new KafkaProtocolError(
        `Kafka node ID ${options.nodeId} does not match the formatted storage node ID ${identity.nodeId}`,
      );
    }
    const storageDirectories = await loadStorageDirectories(options, identity);
    validateBrokerOptions(options);
    validateLogSettings(options);
    const manager = new KafkaLogManager(options, identity, storageDirectories);
    try {
      await manager.initializeOnOpen();
    } catch (cause) {
      await manager.close().catch(() => undefined);
      throw cause;
    }
    return manager;
  }
  private async initializeOnOpen(): Promise<void> {
    await this.loadDirectoryState();
    await Promise.all(this.storageDirectories.map(async (directory) => {
      const topicsDirectory = join(directory.path, 'topics');
      const entries = await readdir(topicsDirectory).catch((cause: unknown) => {
        if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
          return [];
        }
        throw cause;
      });
      for (const entry of entries) {
        const deleteAfterMs = delayedDeletionDeadline(entry);
        if (deleteAfterMs !== undefined) {
          scheduleDelayedDeletion(join(topicsDirectory, entry), deleteAfterMs);
        }
      }
    }));
    await this.recover();
    await this.resumePendingDirectoryMoves();
    await this.cleanupRetentionOnce();
    this.startRetentionCleanup();
    this.startLogFlushScheduler();
    this.startHighWatermarkCheckpointScheduler();
  }
}
