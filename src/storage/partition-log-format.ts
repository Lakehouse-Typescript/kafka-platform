import { KafkaProtocolError } from '../errors.js';
import { crc32c } from '../protocol/crc32c.js';
import type { StoredBatch } from './stored-batch-index.js';

interface OffsetIndexEntry {
  readonly offset: bigint;
  readonly position: number;
}

interface TimeIndexEntry {
  readonly timestamp: bigint;
  readonly offset: bigint;
  readonly position: number;
}

interface AbortedTransaction {
  readonly producerId: bigint;
  readonly firstOffset: bigint;
  readonly markerOffset: bigint;
}

interface LogSegment {
  readonly baseOffset: bigint;
  readonly path: string;
  readonly offsetIndexEntries: readonly OffsetIndexEntry[];
  readonly timeIndexEntries: readonly TimeIndexEntry[];
  readonly transactionIndexEntries: readonly AbortedTransaction[];
}

export interface CleanShutdownSegment {
  readonly baseOffset: bigint;
  readonly dataSize: number;
  readonly mtimeNs: bigint;
  readonly ctimeNs: bigint;
  readonly batchCount: number;
  readonly batchIndexChecksum: number;
}

interface RecentProducerBatch {
  readonly firstSequence: number;
  readonly lastSequence: number;
  readonly baseOffset: bigint;
}

interface ProducerState {
  readonly epoch: number;
  readonly lastSequence: number;
  readonly lastTimestamp: bigint;
  readonly coordinatorEpoch: number;
  readonly recentBatches: readonly RecentProducerBatch[];
}

interface LeaderEpochEndOffset {
  readonly epoch: number;
  readonly endOffset: bigint;
}

export interface LogTruncationMarker {
  readonly offset: bigint;
  readonly segmentBaseOffset: bigint;
  readonly truncatePosition: number;
  readonly legacySegment: boolean;
}

export const batchHeaderBytes = 12;
export const minimumBatchLength = 49;
export const maxProducerSequence = 0x8000_0000;
export const maxRecentProducerBatches = 5;
export const legacyHighWatermarkMagic = Buffer.from('KHW1', 'ascii');
export const legacyHighWatermarkBytes = 12;
export const highWatermarkMagic = Buffer.from('KHW2', 'ascii');
export const highWatermarkBytes = 16;
export const logStartOffsetMagic = Buffer.from('KLS1', 'ascii');
export const logStartOffsetBytes = 16;
export const cleanerOffsetMagic = Buffer.from('KCC1', 'ascii');
export const cleanerOffsetBytes = 16;
const offsetIndexMagic = Buffer.from('KOF1', 'ascii');
const timeIndexMagic = Buffer.from('KTI1', 'ascii');
const transactionIndexMagic = Buffer.from('KTN1', 'ascii');
export const batchIndexMagic = Buffer.from('KBI1', 'ascii');
const cleanShutdownMagic = Buffer.from('KCL1', 'ascii');
export const indexHeaderBytes = 20;
export const indexChecksumBytes = 4;
export const batchIndexHeaderBytes = 28;
export const batchIndexEntryBytes = 48;
export const cleanShutdownHeaderBytes = 12;
export const cleanShutdownEntryBytes = 40;
export const cleanShutdownMaximumBytes = 64 * 1024 * 1024;
const minimumBatchBytes = batchHeaderBytes + minimumBatchLength;
export const legacyPartitionStateMagic = Buffer.from('KPS1', 'ascii');
export const partitionStateMagic = Buffer.from('KPS2', 'ascii');
const snapshotInstallMagic = Buffer.from('KSI1', 'ascii');
const snapshotInstallMarkerBytes = 22;
const logTruncationMagic = Buffer.from('KTR1', 'ascii');
const logTruncationMarkerBytes = 35;
export const partitionStateHeaderBytes = 24;
export const legacyProducerStateEntryBytes = 20 + maxRecentProducerBatches * 16;
export const producerStateEntryHeaderBytes = 32;
export const producerStateEntryBytes = producerStateEntryHeaderBytes + maxRecentProducerBatches * 16;
export const leaderEpochEntryBytes = 12;

export function encodeBatchIndexEntry(batch: StoredBatch): Buffer {
  const entry = Buffer.alloc(batchIndexEntryBytes);
  let flags = 0;
  if (batch.isTransactional) {
    flags |= 1;
  }
  if (batch.isControlBatch) {
    flags |= 2;
  }
  if (batch.controlRecordType !== undefined) {
    flags |= 4;
  }
  if (batch.coordinatorEpoch !== undefined) {
    flags |= 8;
  }
  entry.writeBigInt64BE(batch.baseOffset, 0);
  entry.writeInt32BE(batch.leaderEpoch, 8);
  entry.writeBigInt64BE(batch.maxTimestamp, 12);
  entry.writeBigInt64BE(batch.producerId, 20);
  entry.writeInt16BE(batch.producerEpoch, 28);
  entry.writeInt32BE(batch.baseSequence, 30);
  entry.writeInt32BE(batch.lastOffsetDelta, 34);
  entry.writeUInt8(flags, 38);
  entry.writeUInt8(batch.controlRecordType ?? 0, 39);
  entry.writeInt32BE(batch.coordinatorEpoch ?? 0, 40);
  entry.writeUInt32BE(batch.byteLength, 44);
  return entry;
}

export function decodeBatchIndexEntry(
  entry: Buffer,
  expectedSegmentBaseOffset: bigint,
  expectedPosition: number,
): StoredBatch {
  const flags = entry.readUInt8(38);
  const baseOffset = entry.readBigInt64BE(0);
  const lastOffsetDelta = entry.readInt32BE(34);
  const batch: StoredBatch = {
    baseOffset,
    endOffset: baseOffset + BigInt(lastOffsetDelta) + 1n,
    leaderEpoch: entry.readInt32BE(8),
    maxTimestamp: entry.readBigInt64BE(12),
    producerId: entry.readBigInt64BE(20),
    producerEpoch: entry.readInt16BE(28),
    baseSequence: entry.readInt32BE(30),
    lastOffsetDelta,
    isTransactional: (flags & 1) !== 0,
    isControlBatch: (flags & 2) !== 0,
    ...((flags & 4) === 0 ? {} : { controlRecordType: entry.readUInt8(39) }),
    ...((flags & 8) === 0 ? {} : { coordinatorEpoch: entry.readInt32BE(40) }),
    segmentBaseOffset: expectedSegmentBaseOffset,
    position: expectedPosition,
    byteLength: entry.readUInt32BE(44),
  };
  if ((flags & 0xf0) !== 0 || batch.baseOffset < 0n || batch.endOffset <= batch.baseOffset ||
    batch.endOffset > 0x7fff_ffff_ffff_ffffn ||
    batch.leaderEpoch < -1 || batch.maxTimestamp < -1n || batch.producerId < -1n ||
    batch.producerEpoch < -1 || batch.baseSequence < -1 || batch.lastOffsetDelta < 0 ||
    (batch.coordinatorEpoch !== undefined && batch.coordinatorEpoch < -1) ||
    (batch.isTransactional && batch.producerId < 0n) ||
    batch.endOffset !== batch.baseOffset + BigInt(batch.lastOffsetDelta) + 1n ||
    batch.segmentBaseOffset !== expectedSegmentBaseOffset || batch.byteLength < minimumBatchBytes ||
    (batch.controlRecordType !== undefined && (!batch.isControlBatch ||
      (batch.controlRecordType !== 0 && batch.controlRecordType !== 1)))) {
    throw new KafkaProtocolError('Kafka partition batch index contains invalid batch metadata');
  }
  return batch;
}

export function encodeCleanShutdownMarker(segments: readonly CleanShutdownSegment[]): Buffer {
  const contentLength = cleanShutdownHeaderBytes + segments.length * cleanShutdownEntryBytes;
  const marker = Buffer.alloc(contentLength + indexChecksumBytes);
  cleanShutdownMagic.copy(marker);
  marker.writeUInt16BE(1, 4);
  marker.writeUInt32BE(segments.length, 8);
  let position = cleanShutdownHeaderBytes;
  for (const segment of segments) {
    marker.writeBigInt64BE(segment.baseOffset, position);
    marker.writeBigUInt64BE(BigInt(segment.dataSize), position + 8);
    marker.writeBigUInt64BE(segment.mtimeNs, position + 16);
    marker.writeBigUInt64BE(segment.ctimeNs, position + 24);
    marker.writeUInt32BE(segment.batchCount, position + 32);
    marker.writeUInt32BE(segment.batchIndexChecksum, position + 36);
    position += cleanShutdownEntryBytes;
  }
  marker.writeUInt32BE(crc32c(marker.subarray(0, contentLength)), contentLength);
  return marker;
}

export function decodeCleanShutdownMarker(bytes: Buffer): CleanShutdownSegment[] {
  if (bytes.byteLength < cleanShutdownHeaderBytes + indexChecksumBytes ||
    !bytes.subarray(0, cleanShutdownMagic.byteLength).equals(cleanShutdownMagic) ||
    bytes.readUInt16BE(4) !== 1 || bytes.readUInt16BE(6) !== 0) {
    throw new KafkaProtocolError('Kafka clean shutdown marker has an invalid format');
  }
  const segmentCount = bytes.readUInt32BE(8);
  const contentLength = cleanShutdownHeaderBytes + segmentCount * cleanShutdownEntryBytes;
  if (!Number.isSafeInteger(contentLength) || contentLength + indexChecksumBytes !== bytes.byteLength ||
    bytes.readUInt32BE(contentLength) !== crc32c(bytes.subarray(0, contentLength))) {
    throw new KafkaProtocolError('Kafka clean shutdown marker has an invalid checksum or length');
  }
  const segments: CleanShutdownSegment[] = [];
  let position = cleanShutdownHeaderBytes;
  for (let index = 0; index < segmentCount; index += 1) {
    const baseOffset = bytes.readBigInt64BE(position);
    const dataSize = bytes.readBigUInt64BE(position + 8);
    const mtimeNs = bytes.readBigUInt64BE(position + 16);
    const ctimeNs = bytes.readBigUInt64BE(position + 24);
    const batchCount = bytes.readUInt32BE(position + 32);
    const batchIndexChecksum = bytes.readUInt32BE(position + 36);
    const previous = segments[index - 1];
    if (baseOffset < 0n || (previous && baseOffset <= previous.baseOffset) ||
      dataSize > BigInt(Number.MAX_SAFE_INTEGER) || batchCount > Number(dataSize / BigInt(minimumBatchBytes))) {
      throw new KafkaProtocolError('Kafka clean shutdown marker contains invalid segment metadata');
    }
    segments.push({
      baseOffset,
      dataSize: Number(dataSize),
      mtimeNs,
      ctimeNs,
      batchCount,
      batchIndexChecksum,
    });
    position += cleanShutdownEntryBytes;
  }
  return segments;
}

export function replaceArrayContents<Value>(target: Value[], source: readonly Value[]): void {
  target.length = 0;
  for (const value of source) {
    target.push(value);
  }
}

export function encodeOffsetIndex(segment: LogSegment): Buffer {
  const entries = segment.offsetIndexEntries;
  const entryBytes = 12;
  const checksumPosition = indexHeaderBytes + entries.length * entryBytes;
  const index = Buffer.alloc(checksumPosition + indexChecksumBytes);
  offsetIndexMagic.copy(index, 0);
  index.writeUInt16BE(1, 4);
  index.writeUInt32BE(entries.length, 8);
  index.writeBigInt64BE(segment.baseOffset, 12);
  for (let indexEntry = 0; indexEntry < entries.length; indexEntry += 1) {
    const entry = entries[indexEntry];
    if (!entry || entry.position < 0 || entry.position > 0xffff_ffff) {
      throw new KafkaProtocolError(`Kafka log segment ${segment.path} has an invalid offset index entry`);
    }
    const position = indexHeaderBytes + indexEntry * entryBytes;
    index.writeBigInt64BE(entry.offset, position);
    index.writeUInt32BE(entry.position, position + 8);
  }
  index.writeUInt32BE(crc32c(index.subarray(0, checksumPosition)), checksumPosition);
  return index;
}

export function encodeTimeIndex(segment: LogSegment): Buffer {
  const entries = segment.timeIndexEntries;
  const entryBytes = 20;
  const checksumPosition = indexHeaderBytes + entries.length * entryBytes;
  const index = Buffer.alloc(checksumPosition + indexChecksumBytes);
  timeIndexMagic.copy(index, 0);
  index.writeUInt16BE(1, 4);
  index.writeUInt32BE(entries.length, 8);
  index.writeBigInt64BE(segment.baseOffset, 12);
  for (let indexEntry = 0; indexEntry < entries.length; indexEntry += 1) {
    const entry = entries[indexEntry];
    if (!entry || entry.position < 0 || entry.position > 0xffff_ffff) {
      throw new KafkaProtocolError(`Kafka log segment ${segment.path} has an invalid time index entry`);
    }
    const position = indexHeaderBytes + indexEntry * entryBytes;
    index.writeBigInt64BE(entry.timestamp, position);
    index.writeBigInt64BE(entry.offset, position + 8);
    index.writeUInt32BE(entry.position, position + 16);
  }
  index.writeUInt32BE(crc32c(index.subarray(0, checksumPosition)), checksumPosition);
  return index;
}

export function encodeTransactionIndex(segment: LogSegment): Buffer {
  const entries = segment.transactionIndexEntries;
  const entryBytes = 24;
  const checksumPosition = indexHeaderBytes + entries.length * entryBytes;
  const index = Buffer.alloc(checksumPosition + indexChecksumBytes);
  transactionIndexMagic.copy(index, 0);
  index.writeUInt16BE(1, 4);
  index.writeUInt32BE(entries.length, 8);
  index.writeBigInt64BE(segment.baseOffset, 12);
  for (let indexEntry = 0; indexEntry < entries.length; indexEntry += 1) {
    const entry = entries[indexEntry];
    if (!entry) {
      throw new KafkaProtocolError(`Kafka log segment ${segment.path} has an invalid transaction index entry`);
    }
    const position = indexHeaderBytes + indexEntry * entryBytes;
    index.writeBigInt64BE(entry.producerId, position);
    index.writeBigInt64BE(entry.firstOffset, position + 8);
    index.writeBigInt64BE(entry.markerOffset, position + 16);
  }
  index.writeUInt32BE(crc32c(index.subarray(0, checksumPosition)), checksumPosition);
  return index;
}

export function encodePartitionStateSnapshot(
  offset: bigint,
  producers: ReadonlyMap<bigint, ProducerState>,
  leaderEpochs: readonly LeaderEpochEndOffset[],
): Buffer {
  const contentLength = partitionStateHeaderBytes + producers.size * producerStateEntryBytes +
    leaderEpochs.length * leaderEpochEntryBytes;
  const checkpoint = Buffer.alloc(contentLength + indexChecksumBytes);
  partitionStateMagic.copy(checkpoint, 0);
  checkpoint.writeUInt16BE(2, 4);
  checkpoint.writeBigInt64BE(offset, 8);
  checkpoint.writeUInt32BE(producers.size, 16);
  checkpoint.writeUInt32BE(leaderEpochs.length, 20);
  let position = partitionStateHeaderBytes;
  for (const [producerId, state] of producers) {
    const lastBatch = state.recentBatches[state.recentBatches.length - 1];
    if (producerId < 0n || state.epoch < 0 || state.lastSequence < -1 ||
      state.lastSequence >= maxProducerSequence || state.lastTimestamp < -1n || state.coordinatorEpoch < -1 ||
      state.recentBatches.length > maxRecentProducerBatches ||
      (state.recentBatches.length === 0 ? state.lastSequence !== -1 : lastBatch?.lastSequence !== state.lastSequence)) {
      throw new KafkaProtocolError('Kafka producer state snapshot contains invalid producer state');
    }
    checkpoint.writeBigInt64BE(producerId, position);
    checkpoint.writeInt32BE(state.epoch, position + 8);
    checkpoint.writeInt32BE(state.lastSequence, position + 12);
    checkpoint.writeInt32BE(state.coordinatorEpoch, position + 16);
    checkpoint.writeBigInt64BE(state.lastTimestamp, position + 20);
    checkpoint.writeUInt8(state.recentBatches.length, position + 28);
    for (let batchIndex = 0; batchIndex < state.recentBatches.length; batchIndex += 1) {
      const batch = state.recentBatches[batchIndex];
      if (!batch) {
        throw new KafkaProtocolError('Kafka producer state snapshot contains an incomplete batch history');
      }
      const batchPosition = position + producerStateEntryHeaderBytes + batchIndex * 16;
      checkpoint.writeInt32BE(batch.firstSequence, batchPosition);
      checkpoint.writeInt32BE(batch.lastSequence, batchPosition + 4);
      checkpoint.writeBigInt64BE(batch.baseOffset, batchPosition + 8);
    }
    position += producerStateEntryBytes;
  }
  for (const entry of leaderEpochs) {
    checkpoint.writeInt32BE(entry.epoch, position);
    checkpoint.writeBigInt64BE(entry.endOffset, position + 4);
    position += leaderEpochEntryBytes;
  }
  checkpoint.writeUInt32BE(crc32c(checkpoint.subarray(0, contentLength)), contentLength);
  return checkpoint;
}

export function encodeMetadataSnapshotInstallMarker(offset: bigint, epoch: number): Buffer {
  const marker = Buffer.alloc(snapshotInstallMarkerBytes);
  snapshotInstallMagic.copy(marker);
  marker.writeUInt16BE(1, 4);
  marker.writeBigInt64BE(offset, 6);
  marker.writeInt32BE(epoch, 14);
  marker.writeUInt32BE(crc32c(marker.subarray(0, 18)), 18);
  return marker;
}

export function decodeMetadataSnapshotInstallMarker(bytes: Buffer): { readonly offset: bigint; readonly epoch: number } {
  if (bytes.byteLength !== snapshotInstallMarkerBytes ||
    !bytes.subarray(0, snapshotInstallMagic.byteLength).equals(snapshotInstallMagic) ||
    bytes.readUInt16BE(4) !== 1 || bytes.readUInt32BE(18) !== crc32c(bytes.subarray(0, 18))) {
    throw new KafkaProtocolError('Kafka metadata snapshot install marker has an invalid format');
  }
  const offset = bytes.readBigInt64BE(6);
  const epoch = bytes.readInt32BE(14);
  if (offset < 0n || epoch < -1) {
    throw new KafkaProtocolError('Kafka metadata snapshot install marker has an invalid snapshot ID');
  }
  return { offset, epoch };
}

export function segmentOwnerName(entry: string, legacyName: string): string | undefined {
  const localStartCheckpoint = `${legacyName}.localstart`;
  if (entry === localStartCheckpoint || entry.startsWith(`${localStartCheckpoint}.`)) {
    return legacyName;
  }
  const segmentPrefix = `${legacyName}.segment.`;
  const isSegmentName = (name: string): boolean => name === legacyName ||
    (name.startsWith(segmentPrefix) && /^\d{20}(?:\.deleted\.[0-9a-f]{16}|\.cleaning\.[0-9a-f]{16})?$/u
      .test(name.slice(segmentPrefix.length)));
  if (isSegmentName(entry)) {
    return entry;
  }
  for (const suffix of ['.offset-index', '.time-index', '.transaction-index', '.batch-index']) {
    const suffixPosition = entry.indexOf(suffix);
    if (suffixPosition < 0) {
      continue;
    }
    const owner = entry.slice(0, suffixPosition);
    const tail = entry.slice(suffixPosition + suffix.length);
    if (isSegmentName(owner) && (tail.length === 0 || tail.startsWith('.tmp.'))) {
      return owner;
    }
  }
  return undefined;
}

export function segmentOwnerBaseOffset(owner: string, legacyName: string): bigint | undefined {
  if (owner === legacyName) {
    return 0n;
  }
  const segmentPrefix = `${legacyName}.segment.`;
  if (!owner.startsWith(segmentPrefix)) {
    return undefined;
  }
  const match = /^(\d{20})(?:\.(?:deleted|cleaning)\.[0-9a-f]{16})?$/u.exec(owner.slice(segmentPrefix.length));
  return match?.[1] === undefined ? undefined : BigInt(match[1]);
}

export function logTruncationMarkerPath(path: string): string {
  return `${path}.truncate`;
}

export function encodeLogTruncationMarker(marker: LogTruncationMarker): Buffer {
  if (marker.offset < 0n || marker.offset > 0x7fff_ffff_ffff_ffffn || marker.segmentBaseOffset < 0n ||
    marker.segmentBaseOffset > marker.offset || !Number.isSafeInteger(marker.truncatePosition) ||
    marker.truncatePosition < 0) {
    throw new KafkaProtocolError('Kafka log truncation marker contains an invalid boundary');
  }
  const bytes = Buffer.alloc(logTruncationMarkerBytes);
  logTruncationMagic.copy(bytes);
  bytes.writeUInt16BE(1, 4);
  bytes.writeBigInt64BE(marker.segmentBaseOffset, 6);
  bytes.writeBigInt64BE(marker.offset, 14);
  bytes.writeBigUInt64BE(BigInt(marker.truncatePosition), 22);
  bytes.writeUInt8(marker.legacySegment ? 1 : 0, 30);
  bytes.writeUInt32BE(crc32c(bytes.subarray(0, 31)), 31);
  return bytes;
}

export function decodeLogTruncationMarker(bytes: Buffer): LogTruncationMarker {
  if (bytes.byteLength !== logTruncationMarkerBytes ||
    !bytes.subarray(0, logTruncationMagic.byteLength).equals(logTruncationMagic) ||
    bytes.readUInt16BE(4) !== 1 || bytes.readUInt32BE(31) !== crc32c(bytes.subarray(0, 31)) ||
    bytes.readUInt8(30) > 1) {
    throw new KafkaProtocolError('Kafka log truncation marker has an invalid format');
  }
  const segmentBaseOffset = bytes.readBigInt64BE(6);
  const offset = bytes.readBigInt64BE(14);
  const truncatePosition = bytes.readBigUInt64BE(22);
  if (segmentBaseOffset < 0n || offset < segmentBaseOffset || truncatePosition > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new KafkaProtocolError('Kafka log truncation marker contains an invalid boundary');
  }
  return {
    segmentBaseOffset,
    offset,
    truncatePosition: Number(truncatePosition),
    legacySegment: bytes.readUInt8(30) === 1,
  };
}
