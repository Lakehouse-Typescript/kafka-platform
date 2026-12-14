import {
  duplicateSequenceNumber,
  invalidProducerEpoch,
  invalidRecord,
  invalidTransactionState,
  messageTooLarge,
  outOfOrderSequenceNumber,
  transactionCoordinatorFenced,
} from '../protocol/error-codes.js';

import { randomBytes } from 'node:crypto';

import { mkdir, open, readFile, readdir, rename, stat, unlink, type FileHandle } from 'node:fs/promises';

import { basename, dirname, join } from 'node:path';

import { KafkaProduceError, KafkaProtocolError } from '../errors.js';

import { compareOrderedScalars } from '../utils/comparison.js';

import { crc32c } from '../protocol/crc32c.js';

import {
  decodeRecordSetWithPosition,
  filterRecordBatchByRemovedOffsets,
  filterRecordBatchFromOffset,
} from '../protocol/record-batch.js';
import { maxKafkaDecompressedMessageBytes } from '../protocol/record-limits.js';

import { StoredBatchIndex, type StoredBatch } from './stored-batch-index.js';
import type { KafkaRemoteLogSegmentSources } from './remote-log-storage.js';

import {
  batchHeaderBytes,
  batchIndexEntryBytes,
  batchIndexHeaderBytes,
  batchIndexMagic,
  cleanShutdownEntryBytes,
  cleanShutdownHeaderBytes,
  cleanShutdownMaximumBytes,
  cleanerOffsetBytes,
  cleanerOffsetMagic,
  decodeBatchIndexEntry,
  decodeCleanShutdownMarker,
  decodeLogTruncationMarker,
  decodeMetadataSnapshotInstallMarker,
  encodeBatchIndexEntry,
  encodeCleanShutdownMarker,
  encodeLogTruncationMarker,
  encodeMetadataSnapshotInstallMarker,
  encodeOffsetIndex,
  encodePartitionStateSnapshot,
  encodeTimeIndex,
  encodeTransactionIndex,
  highWatermarkBytes,
  highWatermarkMagic,
  indexHeaderBytes,
  indexChecksumBytes,
  leaderEpochEntryBytes,
  legacyHighWatermarkBytes,
  legacyHighWatermarkMagic,
  legacyPartitionStateMagic,
  legacyProducerStateEntryBytes,
  logTruncationMarkerPath,
  logStartOffsetBytes,
  logStartOffsetMagic,
  maxProducerSequence,
  maxRecentProducerBatches,
  minimumBatchLength,
  partitionStateHeaderBytes,
  partitionStateMagic,
  producerStateEntryBytes,
  producerStateEntryHeaderBytes,
  replaceArrayContents,
  segmentOwnerBaseOffset,
  segmentOwnerName,
} from './partition-log-format.js';

import type { CleanShutdownSegment } from './partition-log-format.js';

export const defaultSegmentBytes = 1024 * 1024 * 1024;

export const defaultSegmentMs = 604_800_000n;

export const defaultSegmentJitterMs = 0n;

export const defaultSegmentDeleteDelayMs = 60_000n;

export const defaultMinCleanableDirtyRatio = 0.5;

export const defaultMinCompactionLagMs = 0n;

export const defaultMaxCompactionLagMs = 0x7fff_ffff_ffff_ffffn;

export const defaultLogFlushIntervalMessages = 0x7fff_ffff_ffff_ffffn;

export const defaultLogFlushIntervalMs = 0x7fff_ffff_ffff_ffffn;

export const defaultProducerIdExpirationMs = 86_400_000;

export const defaultIndexIntervalBytes = 4096;

export const defaultIndexSizeMaxBytes = 10 * 1024 * 1024;

export const offsetIndexEntryBytes = 12;

export const timeIndexEntryBytes = 20;

export const appendBatchWindowBypassBytes = 8 * 1024;

export const maxBatchedAppendBytes = 4 * 1024 * 1024;

export const maxBatchedAppendRequests = 256;

export const maxRecordBatchBytes = 0x7fff_ffff;

export const maxBuffersPerWrite = 64;

export const recoveryReadBufferBytes = 1024 * 1024;

export interface OffsetIndexEntry {
  readonly offset: bigint;
  readonly position: number;
}

export interface TimeIndexEntry {
  readonly timestamp: bigint;
  readonly offset: bigint;
  readonly position: number;
}

export interface LogSegment {
  readonly baseOffset: bigint;
  readonly path: string;
  file: FileHandle;
  readonly createdAtMs: number;
  readonly rollJitterMs: bigint;
  readonly offsetIndexEntries: OffsetIndexEntry[];
  readonly timeIndexEntries: TimeIndexEntry[];
  readonly transactionIndexEntries: AbortedTransaction[];
  size: number;
  firstBatchTimestamp: bigint | null | undefined;
  bytesSinceLastIndexEntry: number;
  indexDirty: boolean;
  indexFailed: boolean;
  maxTimestampSoFar: bigint;
  maxTimestampOffset: bigint;
  maxTimestampPosition: number;
  batchIndexChecksum: number | undefined;
}

/** @internal */
export interface KafkaPartitionLogRemoteSegmentSnapshot {
  readonly baseOffset: bigint;
  /** Inclusive upper bound of the segment's offsets. */
  readonly endOffset: bigint;
  readonly maxTimestampMs: bigint;
  readonly lastModifiedMs: bigint;
  /** Bytes in newer local segments, including the active segment. */
  readonly newerLogSizeBytes: bigint;
  readonly segmentSizeBytes: number;
  readonly segmentLeaderEpochs: readonly { readonly epoch: number; readonly startOffset: bigint }[];
  readonly transactionIndexEmpty: boolean;
  readonly customMetadata: Uint8Array;
  readonly files: KafkaRemoteLogSegmentSources;
}

export interface LogTruncationPlan {
  readonly offset: bigint;
  readonly targetSegment: LogSegment;
  readonly keepBatchCount: number;
  readonly keepSegmentCount: number;
  readonly truncatePosition: number;
}

export interface StableCompactionSegment {
  readonly segment: LogSegment;
  readonly batches: readonly StoredBatch[];
  readonly endOffset: bigint;
}

export interface CleanableCompactionSegment {
  readonly segment: LogSegment;
  readonly batches: readonly StoredBatch[];
}

export interface CleanableCompactionPlan {
  readonly segments: readonly CleanableCompactionSegment[];
  readonly cleanBytes: bigint;
  readonly cleanableBytes: bigint;
  readonly shouldCompact: boolean;
}

export interface LatestCompactedRecord {
  readonly offset: bigint;
  readonly value: Uint8Array | null;
  readonly deleteHorizonMs: bigint | null;
}

export interface CompactedSegmentRemovals {
  readonly offsets: ReadonlySet<bigint>;
  readonly needsDeleteHorizon: boolean;
}

export interface SelectedFetchBatch {
  readonly batch: StoredBatch;
  bytes: Uint8Array | undefined;
}

export interface FetchBatchSelection {
  readonly batches: SelectedFetchBatch[];
  size: number;
}

export interface OversizedFetchSelection {
  readonly oversized: KafkaFetchedBatches;
}

export interface PendingAppendRequest {
  readonly recordSet: Uint8Array;
  readonly offsetSpan: bigint;
  readonly resolve: (baseOffset: bigint) => void;
  readonly reject: (cause: unknown) => void;
}

export interface PendingAppendGroup {
  readonly leaderEpoch: number | undefined;
  readonly windowMs: number;
  readonly requests: PendingAppendRequest[];
  byteLength: number;
  sealed: boolean;
}

export interface RecentProducerBatch {
  readonly firstSequence: number;
  readonly lastSequence: number;
  readonly baseOffset: bigint;
}

export interface ProducerState {
  readonly epoch: number;
  readonly lastSequence: number;
  readonly lastTimestamp: bigint;
  readonly coordinatorEpoch: number;
  readonly recentBatches: readonly RecentProducerBatch[];
}

export interface LeaderEpochEndOffset {
  readonly epoch: number;
  readonly endOffset: bigint;
}

export function createLogSegment(
  baseOffset: bigint,
  path: string,
  file: FileHandle,
  size: number,
  createdAtMs = Date.now(),
  rollJitterMs = defaultSegmentJitterMs,
): LogSegment {
  return {
    baseOffset,
    path,
    file,
    createdAtMs,
    rollJitterMs,
    size,
    offsetIndexEntries: [],
    timeIndexEntries: [],
    transactionIndexEntries: [],
    bytesSinceLastIndexEntry: 0,
    indexDirty: false,
    indexFailed: false,
    firstBatchTimestamp: undefined,
    maxTimestampSoFar: -1n,
    maxTimestampOffset: -1n,
    maxTimestampPosition: 0,
    batchIndexChecksum: undefined,
  };
}

export function cleanShutdownPath(path: string): string {
  return path + '.clean';
}

export function metadataSnapshotInstallMarkerPath(path: string): string {
  return `${path}.snapshot-install`;
}

export function metadataSnapshotInstallStagingPath(path: string, offset: bigint): string {
  return `${path}.snapshot-install.${offset.toString().padStart(20, '0')}`;
}

export function metadataSnapshotInstallSegmentPath(path: string, offset: bigint): string {
  return `${path}.segment.${offset.toString().padStart(20, '0')}`;
}

export async function syncDirectory(path: string): Promise<void> {
  const directory = await open(path, 'r');
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
}

export async function writeBufferVectors(file: FileHandle, buffers: readonly Buffer[]): Promise<number> {
  let bufferIndex = 0;
  let bufferOffset = 0;
  let totalBytesWritten = 0;
  while (bufferIndex < buffers.length) {
    while (bufferIndex < buffers.length && bufferOffset === buffers[bufferIndex]?.byteLength) {
      bufferIndex += 1;
      bufferOffset = 0;
    }
    if (bufferIndex >= buffers.length) {
      break;
    }
    const pending: Buffer[] = [];
    const endIndex = Math.min(bufferIndex + maxBuffersPerWrite, buffers.length);
    for (let index = bufferIndex; index < endIndex; index += 1) {
      const buffer = buffers[index];
      if (buffer) {
        pending.push(index === bufferIndex && bufferOffset > 0 ? buffer.subarray(bufferOffset) : buffer);
      }
    }
    const requestedBytes = pending.reduce((total, buffer) => total + buffer.byteLength, 0);
    const { bytesWritten } = await file.writev(pending);
    if (bytesWritten <= 0 || bytesWritten > requestedBytes) {
      throw new Error('Kafka log append write did not make valid progress');
    }
    totalBytesWritten += bytesWritten;
    let unconsumedWriteBytes = bytesWritten;
    while (unconsumedWriteBytes > 0) {
      const buffer = buffers[bufferIndex];
      if (!buffer) {
        throw new Error('Kafka log append write exceeded its batch buffers');
      }
      const remainingBufferBytes = buffer.byteLength - bufferOffset;
      if (unconsumedWriteBytes >= remainingBufferBytes) {
        unconsumedWriteBytes -= remainingBufferBytes;
        bufferIndex += 1;
        bufferOffset = 0;
      } else {
        bufferOffset += unconsumedWriteBytes;
        unconsumedWriteBytes = 0;
      }
    }
  }
  return totalBytesWritten;
}

export async function writeDurableFile(path: string, contents: Uint8Array): Promise<void> {
  const temporaryPath = `${path}.${process.pid}.${randomBytes(8).toString('hex')}.tmp`;
  let file: FileHandle | undefined;
  try {
    file = await open(temporaryPath, 'wx', 0o600);
    await file.writeFile(contents);
    await file.sync();
    await file.close();
    file = undefined;
    await rename(temporaryPath, path);
    await syncDirectory(dirname(path));
  } catch (cause) {
    await file?.close().catch(() => undefined);
    await unlink(temporaryPath).catch(() => undefined);
    throw cause;
  }
}

export async function clampTruncationHighWatermark(options: KafkaPartitionLogOptions, offset: bigint): Promise<void> {
  const path = `${options.path}.highwatermark`;
  let checkpoint: Buffer;
  try {
    checkpoint = await readFile(path);
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      return;
    }
    throw new KafkaProtocolError(
      `Kafka high watermark for ${options.topic}-${options.partition} could not be read during truncation recovery`,
      { cause },
    );
  }

  const isLegacyCheckpoint = checkpoint.byteLength === legacyHighWatermarkBytes &&
    checkpoint.subarray(0, legacyHighWatermarkMagic.byteLength).equals(legacyHighWatermarkMagic);
  const isCurrentCheckpoint = checkpoint.byteLength === highWatermarkBytes &&
    checkpoint.subarray(0, highWatermarkMagic.byteLength).equals(highWatermarkMagic) &&
    checkpoint.readUInt32BE(12) === crc32c(checkpoint.subarray(0, 12));
  if (!isLegacyCheckpoint && !isCurrentCheckpoint) {
    throw new KafkaProtocolError(
      `Kafka high watermark for ${options.topic}-${options.partition} has an invalid format`,
    );
  }

  const highWatermark = checkpoint.readBigInt64BE(highWatermarkMagic.byteLength);
  if (highWatermark < 0n) {
    throw new KafkaProtocolError(
      `Kafka high watermark for ${options.topic}-${options.partition} is outside the log bounds`,
    );
  }
  if (highWatermark <= offset) {
    return;
  }

  const clampedCheckpoint = Buffer.alloc(highWatermarkBytes);
  highWatermarkMagic.copy(clampedCheckpoint);
  clampedCheckpoint.writeBigInt64BE(offset, highWatermarkMagic.byteLength);
  clampedCheckpoint.writeUInt32BE(crc32c(clampedCheckpoint.subarray(0, 12)), 12);
  await writeDurableFile(path, clampedCheckpoint);
}

export async function completeLogTruncation(options: KafkaPartitionLogOptions): Promise<void> {
  const markerPath = logTruncationMarkerPath(options.path);
  let markerBytes: Buffer;
  try {
    markerBytes = await readFile(markerPath);
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      return;
    }
    throw new KafkaProtocolError('Kafka log truncation marker could not be read', { cause });
  }

  const marker = decodeLogTruncationMarker(markerBytes);
  const directory = dirname(options.path);
  const legacyName = basename(options.path);
  const targetName = marker.legacySegment
    ? legacyName
    : `${legacyName}.segment.${marker.segmentBaseOffset.toString().padStart(20, '0')}`;
  const targetPath = join(directory, targetName);
  let targetFile: FileHandle | undefined;
  try {
    targetFile = await open(targetPath, 'r+');
    const stat = await targetFile.stat({ bigint: true });
    if (stat.size < BigInt(marker.truncatePosition)) {
      throw new KafkaProtocolError('Kafka log truncation marker is beyond the target segment end');
    }
    await targetFile.truncate(marker.truncatePosition);
    await targetFile.sync();
  } catch (cause) {
    if (cause instanceof KafkaProtocolError) {
      throw cause;
    }
    throw new KafkaProtocolError('Kafka log truncation target segment could not be recovered', { cause });
  } finally {
    await targetFile?.close();
  }

  for (const entry of await readdir(directory)) {
    const owner = segmentOwnerName(entry, legacyName);
    if (owner === undefined) {
      continue;
    }
    const baseOffset = segmentOwnerBaseOffset(owner, legacyName);
    if (baseOffset === undefined || baseOffset < marker.segmentBaseOffset) {
      continue;
    }
    const keepTargetData = baseOffset === marker.segmentBaseOffset && owner === targetName && entry === owner;
    if (keepTargetData) {
      continue;
    }
    await unlink(join(directory, entry)).catch((cause: unknown) => {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw cause;
      }
    });
  }
  await syncDirectory(directory);
  await clampTruncationHighWatermark(options, marker.offset);
  await unlink(markerPath);
  await syncDirectory(directory);
}

export async function completeMetadataSnapshotInstall(options: KafkaPartitionLogOptions): Promise<void> {
  const markerPath = metadataSnapshotInstallMarkerPath(options.path);
  let marker: Buffer;
  try {
    marker = await readFile(markerPath);
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
      throw new KafkaProtocolError('Kafka metadata snapshot install marker could not be read', { cause });
    }
    const legacyName = basename(options.path);
    for (const entry of await readdir(dirname(options.path))) {
      if (entry.startsWith(`${legacyName}.snapshot-install.`)) {
        await unlink(join(dirname(options.path), entry)).catch((cleanupCause: unknown) => {
          if ((cleanupCause as NodeJS.ErrnoException).code !== 'ENOENT') {
            throw cleanupCause;
          }
        });
      }
    }
    return;
  }

  const { offset, epoch } = decodeMetadataSnapshotInstallMarker(marker);
  const directory = dirname(options.path);
  const legacyName = basename(options.path);
  const stagingPath = metadataSnapshotInstallStagingPath(options.path, offset);
  const segmentPath = metadataSnapshotInstallSegmentPath(options.path, offset);
  let stagingExists = true;
  try {
    await readFile(stagingPath);
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
      throw new KafkaProtocolError('Kafka metadata snapshot install segment could not be read', { cause });
    }
    stagingExists = false;
  }
  if (stagingExists) {
    await unlink(segmentPath).catch((cause: unknown) => {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw cause;
      }
    });
    await rename(stagingPath, segmentPath);
  } else {
    let segment: FileHandle | undefined;
    try {
      segment = await open(segmentPath, 'r');
      const stat = await segment.stat();
      if (stat.size !== 0) {
        throw new KafkaProtocolError('Kafka installed snapshot segment contains unexpected data');
      }
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        throw new KafkaProtocolError('Kafka metadata snapshot install has no staged segment', { cause });
      }
      throw cause;
    } finally {
      await segment?.close();
    }
  }

  const highWatermark = Buffer.alloc(highWatermarkBytes);
  highWatermarkMagic.copy(highWatermark);
  highWatermark.writeBigInt64BE(offset, highWatermarkMagic.byteLength);
  highWatermark.writeUInt32BE(crc32c(highWatermark.subarray(0, 12)), 12);
  const logStartOffset = Buffer.alloc(logStartOffsetBytes);
  logStartOffsetMagic.copy(logStartOffset);
  logStartOffset.writeBigInt64BE(offset, logStartOffsetMagic.byteLength);
  logStartOffset.writeUInt32BE(crc32c(logStartOffset.subarray(0, 12)), 12);
  const cleanerOffset = Buffer.alloc(cleanerOffsetBytes);
  cleanerOffsetMagic.copy(cleanerOffset);
  cleanerOffset.writeBigInt64BE(offset, cleanerOffsetMagic.byteLength);
  cleanerOffset.writeUInt32BE(crc32c(cleanerOffset.subarray(0, 12)), 12);
  const producerState = encodePartitionStateSnapshot(
    offset,
    new Map(),
    epoch < 0 ? [] : [{ epoch, endOffset: offset }],
  );
  await writeDurableFile(`${options.path}.highwatermark`, highWatermark);
  await writeDurableFile(`${options.path}.logstart`, logStartOffset);
  await writeDurableFile(`${options.path}.cleaner-offset-checkpoint`, cleanerOffset);
  await writeDurableFile(`${options.path}.producer-state`, producerState);

  const segmentName = basename(segmentPath);
  for (const entry of await readdir(directory)) {
    const owner = segmentOwnerName(entry, legacyName);
    if (owner !== undefined && entry !== segmentName) {
      await unlink(join(directory, entry));
    }
  }
  await syncDirectory(directory);
  await unlink(markerPath);
  await syncDirectory(directory);
}

export interface KafkaPartitionLogOptions {
  readonly path: string;
  readonly topic: string;
  readonly partition: number;
  readonly maxBatchBytes: number;
  readonly maxMessageBytes?: number;
  readonly maxDecompressedMessageBytes?: number;
  readonly producerIdExpirationMs?: number;
  readonly logSegmentBytes?: number;
  readonly logIndexIntervalBytes?: number;
  readonly logIndexSizeMaxBytes?: number;
  readonly logSegmentMs?: bigint;
  readonly logSegmentJitterMs?: bigint;
  readonly fileDeleteDelayMs?: bigint;
  readonly retentionMs?: bigint;
  readonly retentionBytes?: bigint;
  readonly localRetentionMs?: bigint;
  readonly localRetentionBytes?: bigint;
  readonly remoteCopyLagMs?: bigint;
  readonly remoteCopyLagBytes?: bigint;
  readonly remoteStorageEnabled?: boolean;
  readonly compactionEnabled?: boolean;
  readonly minCleanableDirtyRatio?: number;
  readonly minCompactionLagMs?: bigint;
  readonly maxCompactionLagMs?: bigint;
  readonly singleReplica?: boolean;
  /** @internal */
  readonly replicaHighWatermarkCheckpointIntervalMs?: number;
  readonly initialLogStartOffset?: bigint;
  readonly appendBatchWindowMs?: number;
  readonly flushMessages?: bigint;
  readonly flushMs?: bigint;
}

export interface KafkaPartitionLogRuntimeConfig {
  readonly maxMessageBytes?: number;
  readonly maxDecompressedMessageBytes: number;
  readonly logSegmentBytes: number;
  readonly logIndexIntervalBytes?: number;
  readonly logIndexSizeMaxBytes?: number;
  readonly logSegmentMs: bigint;
  readonly logSegmentJitterMs: bigint;
  readonly fileDeleteDelayMs: bigint;
  readonly retentionMs: bigint;
  readonly retentionBytes: bigint;
  readonly localRetentionMs: bigint;
  readonly localRetentionBytes: bigint;
  readonly remoteCopyLagMs: bigint;
  readonly remoteCopyLagBytes: bigint;
  readonly remoteStorageEnabled: boolean;
  readonly compactionEnabled: boolean;
  readonly minCleanableDirtyRatio: number;
  readonly minCompactionLagMs: bigint;
  readonly maxCompactionLagMs: bigint;
  readonly flushMessages: bigint;
  readonly flushMs: bigint;
}

export type KafkaPartitionLogResolvedRuntimeConfig = Omit<
  KafkaPartitionLogRuntimeConfig,
  'maxMessageBytes' | 'logIndexIntervalBytes' | 'logIndexSizeMaxBytes'
> & {
  readonly maxMessageBytes: number;
  readonly logIndexIntervalBytes: number;
  readonly logIndexSizeMaxBytes: number;
};

export interface KafkaFetchedBatches {
  readonly records: Uint8Array | null;
  readonly oversizedBatch?: boolean;
  readonly highWatermark: bigint;
  readonly lastStableOffset: bigint;
  readonly logStartOffset: bigint;
  readonly abortedTransactions: readonly {
    readonly producerId: bigint;
    readonly firstOffset: bigint;
    readonly markerOffset: bigint;
  }[] | null;
}

export interface KafkaActiveProducerState {
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly lastSequence: number;
  readonly lastTimestamp: bigint;
  readonly coordinatorEpoch: number;
  readonly currentTxnStartOffset: bigint;
}

export interface OngoingTransaction {
  readonly firstOffset: bigint;
  readonly producerEpoch: number;
}

export function compareBigIntOffsets(left: bigint, right: bigint): number {
  return compareOrderedScalars(left, right);
}

export function firstBigIntOffsetAtOrAfter(offsets: readonly bigint[], startIndex: number, offset: bigint): number {
  let index = startIndex;
  while (index < offsets.length) {
    const currentOffset = offsets[index];
    if (currentOffset === undefined || currentOffset >= offset) {
      break;
    }
    index += 1;
  }
  return index;
}

export interface AbortedTransaction {
  readonly producerId: bigint;
  readonly firstOffset: bigint;
  readonly markerOffset: bigint;
}

function hasInvalidLogSegmentOption(options: KafkaPartitionLogOptions): boolean {
  const logSegmentBytes = options.logSegmentBytes ?? defaultSegmentBytes;
  return !Number.isSafeInteger(logSegmentBytes) || logSegmentBytes < 1 || logSegmentBytes > 0x7fff_ffff;
}

function hasInvalidLogIndexOptions(options: KafkaPartitionLogOptions): boolean {
  const logIndexIntervalBytes = options.logIndexIntervalBytes ?? defaultIndexIntervalBytes;
  const logIndexSizeMaxBytes = options.logIndexSizeMaxBytes ?? defaultIndexSizeMaxBytes;
  return !Number.isSafeInteger(logIndexIntervalBytes) || logIndexIntervalBytes < 0 ||
    logIndexIntervalBytes > 0x7fff_ffff || !Number.isSafeInteger(logIndexSizeMaxBytes) ||
    logIndexSizeMaxBytes < 4 || logIndexSizeMaxBytes > 0x7fff_ffff;
}

export function hasInvalidLogStorageOptions(options: KafkaPartitionLogOptions): boolean {
  return hasInvalidLogSegmentOption(options) || hasInvalidLogIndexOptions(options);
}

export function randomSegmentRollJitter(maximumJitterMs: bigint): bigint {
  if (maximumJitterMs <= 1n) {
    return 0n;
  }
  return randomBytes(8).readBigUInt64BE() % maximumJitterMs;
}

const maximumKafkaInt64 = 0x7fff_ffff_ffff_ffffn;

function isOutsideKafkaInt64(value: bigint, minimum: bigint): boolean {
  return value < minimum || value > maximumKafkaInt64;
}

function isInvalidOptionalKafkaInt64(value: bigint | undefined, minimum: bigint): boolean {
  return value !== undefined && isOutsideKafkaInt64(value, minimum);
}

function hasInvalidRetentionOptionBounds(options: KafkaPartitionLogOptions): boolean {
  const limits: readonly (readonly [bigint | undefined, bigint])[] = [
    [options.logSegmentMs, 1n],
    [options.logSegmentJitterMs, 0n],
    [options.fileDeleteDelayMs, 0n],
    [options.retentionMs, -1n],
    [options.retentionBytes, -1n],
    [options.localRetentionMs, -1n],
    [options.localRetentionBytes, -1n],
    [options.remoteCopyLagMs, -1n],
    [options.remoteCopyLagBytes, -1n],
  ];
  return limits.some(([value, minimum]) => isInvalidOptionalKafkaInt64(value, minimum));
}

function hasInvalidFlushOptions(options: KafkaPartitionLogOptions): boolean {
  return isInvalidOptionalKafkaInt64(options.flushMessages, 1n) ||
    isInvalidOptionalKafkaInt64(options.flushMs, 0n);
}

function hasInvalidRemoteRetentionOptions(options: KafkaPartitionLogOptions): boolean {
  const localRetentionMs = options.localRetentionMs ?? options.retentionMs ?? -1n;
  const localRetentionBytes = options.localRetentionBytes ?? options.retentionBytes ?? -1n;
  const remoteCopyLagMs = options.remoteCopyLagMs ?? 0n;
  const remoteCopyLagBytes = options.remoteCopyLagBytes ?? -1n;
  const remoteStorageEnabled = options.remoteStorageEnabled ?? false;
  return (remoteStorageEnabled && remoteCopyLagMs > 0n && localRetentionMs >= 0n &&
      remoteCopyLagMs > localRetentionMs) ||
    (remoteStorageEnabled && remoteCopyLagBytes > 0n && localRetentionBytes >= 0n &&
      remoteCopyLagBytes > localRetentionBytes) ||
    (options.remoteStorageEnabled !== undefined && typeof options.remoteStorageEnabled !== 'boolean');
}

export function hasInvalidRetentionOptions(options: KafkaPartitionLogOptions): boolean {
  return hasInvalidRetentionOptionBounds(options) || hasInvalidRemoteRetentionOptions(options);
}

export function hasInvalidCompactionOptions(options: KafkaPartitionLogOptions): boolean {
  return (options.minCleanableDirtyRatio !== undefined &&
    (!Number.isFinite(options.minCleanableDirtyRatio) || options.minCleanableDirtyRatio < 0 ||
      options.minCleanableDirtyRatio > 1)) ||
    (options.minCompactionLagMs !== undefined &&
      (options.minCompactionLagMs < 0n || options.minCompactionLagMs > 0x7fff_ffff_ffff_ffffn)) ||
    (options.maxCompactionLagMs !== undefined &&
      (options.maxCompactionLagMs < 1n || options.maxCompactionLagMs > 0x7fff_ffff_ffff_ffffn));
}

export function hasInvalidInitialLogStartOffset(options: KafkaPartitionLogOptions): boolean {
  return options.initialLogStartOffset !== undefined &&
    (options.initialLogStartOffset < 0n || options.initialLogStartOffset > 0x7fff_ffff_ffff_ffffn);
}

export function hasInvalidAppendBatchWindow(options: KafkaPartitionLogOptions): boolean {
  return options.appendBatchWindowMs !== undefined &&
    (!Number.isSafeInteger(options.appendBatchWindowMs) || options.appendBatchWindowMs < 0 ||
      options.appendBatchWindowMs > 1000);
}

export function validatePartitionLogOptions(options: KafkaPartitionLogOptions): void {
  if (hasInvalidLogSegmentOption(options)) {
    throw new KafkaProtocolError('Kafka log segment size must be a positive INT32');
  }
  if (hasInvalidLogIndexOptions(options)) {
    throw new KafkaProtocolError('Kafka log index interval and size limits are invalid');
  }
  const maxMessageBytes = options.maxMessageBytes ?? options.maxBatchBytes;
  if (!Number.isSafeInteger(maxMessageBytes) || maxMessageBytes < 0 || maxMessageBytes > maxRecordBatchBytes) {
    throw new KafkaProtocolError('Kafka maximum record batch size must be a non-negative INT32');
  }
  const maxDecompressedMessageBytes = options.maxDecompressedMessageBytes ?? maxKafkaDecompressedMessageBytes;
  if (!Number.isSafeInteger(maxDecompressedMessageBytes) || maxDecompressedMessageBytes < 1 ||
    maxDecompressedMessageBytes > maxKafkaDecompressedMessageBytes) {
    throw new KafkaProtocolError('Kafka maximum decompressed record size must be between 1 and 2147483639 bytes');
  }
  const producerIdExpirationMs = options.producerIdExpirationMs ?? defaultProducerIdExpirationMs;
  if (!Number.isSafeInteger(producerIdExpirationMs) || producerIdExpirationMs < 1 ||
    producerIdExpirationMs > 0x7fff_ffff || hasInvalidRetentionOptions(options) ||
    hasInvalidCompactionOptions(options) || hasInvalidInitialLogStartOffset(options) ||
    hasInvalidAppendBatchWindow(options) || hasInvalidFlushOptions(options)) {
    throw new KafkaProtocolError('Kafka log segment, retention, and compaction limits are invalid');
  }
}

function hasInvalidRuntimeRetentionBounds(config: KafkaPartitionLogRuntimeConfig): boolean {
  const limits: readonly (readonly [bigint, bigint])[] = [
    [config.logSegmentMs, 1n],
    [config.logSegmentJitterMs, 0n],
    [config.fileDeleteDelayMs, 0n],
    [config.retentionMs, -1n],
    [config.retentionBytes, -1n],
    [config.localRetentionMs, -1n],
    [config.localRetentionBytes, -1n],
    [config.remoteCopyLagMs, -1n],
    [config.remoteCopyLagBytes, -1n],
  ];
  return limits.some(([value, minimum]) => isOutsideKafkaInt64(value, minimum));
}

function hasInvalidRuntimeRemoteRetention(config: KafkaPartitionLogRuntimeConfig): boolean {
  return typeof config.remoteStorageEnabled !== 'boolean' ||
    (config.remoteStorageEnabled && config.retentionMs >= 0n &&
      (config.localRetentionMs < 0n || config.localRetentionMs > config.retentionMs)) ||
    (config.remoteStorageEnabled && config.retentionBytes >= 0n &&
      (config.localRetentionBytes < 0n || config.localRetentionBytes > config.retentionBytes)) ||
    (config.remoteStorageEnabled && config.remoteCopyLagMs > 0n && config.localRetentionMs >= 0n &&
      config.remoteCopyLagMs > config.localRetentionMs) ||
    (config.remoteStorageEnabled && config.remoteCopyLagBytes > 0n && config.localRetentionBytes >= 0n &&
      config.remoteCopyLagBytes > config.localRetentionBytes);
}

function hasInvalidRuntimeCompactionConfig(config: KafkaPartitionLogRuntimeConfig): boolean {
  return !Number.isFinite(config.minCleanableDirtyRatio) || config.minCleanableDirtyRatio < 0 ||
    config.minCleanableDirtyRatio > 1 || isOutsideKafkaInt64(config.minCompactionLagMs, 0n) ||
    isOutsideKafkaInt64(config.maxCompactionLagMs, 1n);
}

export function hasInvalidRuntimeConfig(config: KafkaPartitionLogRuntimeConfig): boolean {
  const logSegmentBytes = config.logSegmentBytes;
  const logIndexIntervalBytes = config.logIndexIntervalBytes ?? defaultIndexIntervalBytes;
  const logIndexSizeMaxBytes = config.logIndexSizeMaxBytes ?? defaultIndexSizeMaxBytes;
  const maxMessageBytes = config.maxMessageBytes;
  return maxMessageBytes === undefined || !Number.isSafeInteger(maxMessageBytes) || maxMessageBytes < 0 ||
    maxMessageBytes > 0x7fff_ffff ||
    !Number.isSafeInteger(config.maxDecompressedMessageBytes) || config.maxDecompressedMessageBytes < 1 ||
    config.maxDecompressedMessageBytes > maxKafkaDecompressedMessageBytes ||
    !Number.isSafeInteger(logSegmentBytes) || logSegmentBytes < 1 || logSegmentBytes > 0x7fff_ffff ||
    !Number.isSafeInteger(logIndexIntervalBytes) || logIndexIntervalBytes < 0 ||
    logIndexIntervalBytes > 0x7fff_ffff || !Number.isSafeInteger(logIndexSizeMaxBytes) ||
    logIndexSizeMaxBytes < 4 || logIndexSizeMaxBytes > 0x7fff_ffff ||
    isOutsideKafkaInt64(config.flushMessages, 1n) || isOutsideKafkaInt64(config.flushMs, 0n) ||
    hasInvalidRuntimeRetentionBounds(config) || hasInvalidRuntimeRemoteRetention(config) ||
    hasInvalidRuntimeCompactionConfig(config);
}

export function sparseIndexMaxEntries(indexSizeMaxBytes: number, entrySizeBytes: number): number {
  const availableEntryBytes = indexSizeMaxBytes - indexHeaderBytes - indexChecksumBytes;
  return availableEntryBytes > 0 ? Math.floor(availableEntryBytes / entrySizeBytes) : 0;
}

export function hasChangedRuntimeConfig(
  next: KafkaPartitionLogRuntimeConfig,
  current: KafkaPartitionLogRuntimeConfig,
): boolean {
  return next.maxDecompressedMessageBytes !== current.maxDecompressedMessageBytes ||
    next.flushMessages !== current.flushMessages || next.flushMs !== current.flushMs ||
    next.logSegmentBytes !== current.logSegmentBytes || next.logSegmentMs !== current.logSegmentMs ||
    next.fileDeleteDelayMs !== current.fileDeleteDelayMs ||
    next.retentionMs !== current.retentionMs || next.retentionBytes !== current.retentionBytes ||
    next.localRetentionMs !== current.localRetentionMs || next.localRetentionBytes !== current.localRetentionBytes ||
    next.remoteCopyLagMs !== current.remoteCopyLagMs || next.remoteCopyLagBytes !== current.remoteCopyLagBytes ||
    next.remoteStorageEnabled !== current.remoteStorageEnabled ||
    next.compactionEnabled !== current.compactionEnabled ||
    next.minCleanableDirtyRatio !== current.minCleanableDirtyRatio ||
    next.minCompactionLagMs !== current.minCompactionLagMs ||
    next.maxCompactionLagMs !== current.maxCompactionLagMs;
}

export function advanceProducerState(
  previous: ProducerState | undefined,
  epoch: number,
  baseSequence: number,
  lastOffsetDelta: number,
  baseOffset: bigint,
  lastTimestamp: bigint,
  coordinatorEpoch?: number,
): ProducerState {
  if (previous) {
    if (epoch < previous.epoch) {
      throw new KafkaProduceError(
        invalidProducerEpoch,
        `Kafka producer epoch ${epoch} is older than the current epoch ${previous.epoch}`,
      );
    }
    if (baseSequence >= 0 && epoch === previous.epoch) {
      const lastSequence = (baseSequence + lastOffsetDelta) % maxProducerSequence;
      const duplicate = previous.recentBatches.find((batch) =>
        batch.firstSequence === baseSequence && batch.lastSequence === lastSequence);
      if (duplicate) {
        const recordCount = (duplicate.lastSequence - duplicate.firstSequence + maxProducerSequence) %
          maxProducerSequence + 1;
        throw new KafkaProduceError(
          duplicateSequenceNumber,
          'Kafka producer batch sequence was already appended',
          duplicate.baseOffset,
          duplicate.baseOffset + BigInt(recordCount),
        );
      }
      const expectedSequence = (previous.lastSequence + 1) % maxProducerSequence;
      if (baseSequence !== expectedSequence) {
        throw new KafkaProduceError(
          outOfOrderSequenceNumber,
          `Kafka producer sequence ${baseSequence} does not match expected sequence ${expectedSequence}`,
        );
      }
    } else if (baseSequence >= 0 && epoch > previous.epoch && baseSequence !== 0) {
      throw new KafkaProduceError(
        outOfOrderSequenceNumber,
        'Kafka producer epoch changes must begin with sequence zero',
      );
    }
  }

  let lastSequence = previous && previous.epoch === epoch ? previous.lastSequence : -1;
  const recentBatches = previous && previous.epoch === epoch
    ? [...previous.recentBatches]
    : [];
  if (baseSequence >= 0) {
    lastSequence = (baseSequence + lastOffsetDelta) % maxProducerSequence;
    recentBatches.push({ firstSequence: baseSequence, lastSequence, baseOffset });
    if (recentBatches.length > maxRecentProducerBatches) {
      recentBatches.splice(0, recentBatches.length - maxRecentProducerBatches);
    }
  }
  return {
    epoch,
    lastSequence,
    lastTimestamp,
    coordinatorEpoch: coordinatorEpoch ?? previous?.coordinatorEpoch ?? -1,
    recentBatches,
  };
}


export { duplicateSequenceNumber, invalidProducerEpoch, invalidRecord, invalidTransactionState, messageTooLarge, outOfOrderSequenceNumber, transactionCoordinatorFenced, randomBytes, mkdir, open, readFile, readdir, rename, stat, unlink, type FileHandle, basename, dirname, join, KafkaProduceError, KafkaProtocolError, compareOrderedScalars, crc32c, decodeRecordSetWithPosition, filterRecordBatchByRemovedOffsets, filterRecordBatchFromOffset, StoredBatchIndex, type StoredBatch, batchHeaderBytes, batchIndexEntryBytes, batchIndexHeaderBytes, batchIndexMagic, cleanShutdownEntryBytes, cleanShutdownHeaderBytes, cleanShutdownMaximumBytes, cleanerOffsetBytes, cleanerOffsetMagic, decodeBatchIndexEntry, decodeCleanShutdownMarker, decodeLogTruncationMarker, decodeMetadataSnapshotInstallMarker, encodeBatchIndexEntry, encodeCleanShutdownMarker, encodeLogTruncationMarker, encodeMetadataSnapshotInstallMarker, encodeOffsetIndex, encodePartitionStateSnapshot, encodeTimeIndex, encodeTransactionIndex, highWatermarkBytes, highWatermarkMagic, indexChecksumBytes, leaderEpochEntryBytes, legacyHighWatermarkBytes, legacyHighWatermarkMagic, legacyPartitionStateMagic, legacyProducerStateEntryBytes, logTruncationMarkerPath, logStartOffsetBytes, logStartOffsetMagic, maxProducerSequence, maxRecentProducerBatches, minimumBatchLength, partitionStateHeaderBytes, partitionStateMagic, producerStateEntryBytes, producerStateEntryHeaderBytes, replaceArrayContents, segmentOwnerBaseOffset, segmentOwnerName, type CleanShutdownSegment };
