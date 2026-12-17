import { KafkaProtocolError } from '../errors.js';
import { appendArray } from '../utils/array.js';
import { compareOrderedScalars } from '../utils/comparison.js';
import { crc32c } from '../protocol/crc32c.js';
import { decodeRecordSetWithPosition, filterRecordBatchFromOffset } from '../protocol/record-batch.js';
import type { KafkaFetchedBatches } from './partition-log-internal.js';
import type { KafkaRemoteLogSegmentMetadata } from './remote-log-metadata.js';
import type {
  KafkaRemoteLogSegmentDescriptor,
  KafkaRemoteLogSegmentIdentity,
  KafkaRemoteLogSegmentScope,
  KafkaRemoteLogStorageProvider,
} from './remote-log-storage.js';

const remoteOffsetIndexHeaderBytes = 20;
const remoteOffsetIndexEntryBytes = 12;
const remoteIndexChecksumBytes = 4;
const remoteTransactionIndexHeaderBytes = 20;
const remoteTransactionIndexEntryBytes = 24;
const remoteBatchHeaderBytes = 27;
const minimumKafkaRecordBatchLength = 49;

interface RemoteOffsetIndexEntry {
  readonly offset: bigint;
  readonly position: number;
}

interface RemoteAbortedTransaction {
  readonly producerId: bigint;
  readonly firstOffset: bigint;
  readonly markerOffset: bigint;
}

export interface KafkaRemoteLogFetchRequest {
  readonly provider: KafkaRemoteLogStorageProvider;
  readonly scope: KafkaRemoteLogSegmentScope;
  readonly metadata: readonly KafkaRemoteLogSegmentMetadata[];
  readonly storedSegments: readonly KafkaRemoteLogSegmentDescriptor[];
  readonly offset: bigint;
  readonly localLogStartOffset: bigint;
  readonly maxOffset: bigint;
  readonly maxBytes: number;
  readonly allowOversizedFirstBatch: boolean;
  readonly isolationLevel: 0 | 1;
  readonly maxFirstBatchBytes: number;
  readonly highWatermark: bigint;
  readonly lastStableOffset: bigint;
  readonly logStartOffset: bigint;
}

export interface KafkaRemoteLogFetchResult extends KafkaFetchedBatches {
  /** Offset immediately after the last returned batch, or the requested offset when no batch was returned. */
  readonly nextOffset: bigint;
}

function remoteSegmentIdentity(
  scope: KafkaRemoteLogSegmentScope,
  metadata: KafkaRemoteLogSegmentMetadata,
): KafkaRemoteLogSegmentIdentity {
  return {
    ...scope,
    segmentId: metadata.segmentId,
    baseOffset: metadata.startOffset,
  };
}

function descriptorKey(descriptor: KafkaRemoteLogSegmentDescriptor): string {
  return `${descriptor.clusterId}\u0000${descriptor.topicId}\u0000${descriptor.partition}\u0000` +
    `${descriptor.segmentId}\u0000${descriptor.baseOffset}\u0000${descriptor.endOffset}`;
}

function matchesScope(
  descriptor: KafkaRemoteLogSegmentDescriptor | KafkaRemoteLogSegmentMetadata,
  scope: KafkaRemoteLogSegmentScope,
): boolean {
  return descriptor.clusterId === scope.clusterId && descriptor.topicId === scope.topicId &&
    descriptor.partition === scope.partition;
}

async function readExactFileRange(
  provider: KafkaRemoteLogStorageProvider,
  identity: KafkaRemoteLogSegmentIdentity,
  fileName: 'log' | 'offset-index' | 'transaction-index',
  position: bigint,
  length: number,
): Promise<Buffer> {
  if (!Number.isSafeInteger(length) || length < 0 || position < 0n) {
    throw new KafkaProtocolError(`Kafka remote ${fileName} read range is invalid`);
  }
  const result = Buffer.allocUnsafe(length);
  let bytesRead = 0;
  while (bytesRead < length) {
    const bytes = await provider.readSegmentFile(identity, fileName, position + BigInt(bytesRead), length - bytesRead);
    if (!(bytes instanceof Uint8Array) || bytes.byteLength === 0 || bytes.byteLength > length - bytesRead) {
      throw new KafkaProtocolError(`Kafka remote ${fileName} file ended before the requested range`);
    }
    Buffer.from(bytes).copy(result, bytesRead);
    bytesRead += bytes.byteLength;
  }
  return result;
}

async function readRemoteOffsetIndex(
  provider: KafkaRemoteLogStorageProvider,
  identity: KafkaRemoteLogSegmentIdentity,
  metadata: KafkaRemoteLogSegmentMetadata,
): Promise<readonly RemoteOffsetIndexEntry[]> {
  const header = await readExactFileRange(provider, identity, 'offset-index', 0n, remoteOffsetIndexHeaderBytes);
  const entryCount = header.readUInt32BE(8);
  const fileSize = BigInt(remoteOffsetIndexHeaderBytes) +
    BigInt(entryCount) * BigInt(remoteOffsetIndexEntryBytes) + BigInt(remoteIndexChecksumBytes);
  if (!header.subarray(0, 4).equals(Buffer.from('KOF1', 'ascii')) ||
    header.readUInt16BE(4) !== 1 || header.readUInt16BE(6) !== 0 ||
    header.readBigInt64BE(12) !== metadata.startOffset ||
    fileSize > BigInt(metadata.segmentSizeBytes) || fileSize > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new KafkaProtocolError('Kafka remote offset index header is invalid');
  }
  const bytes = await readExactFileRange(provider, identity, 'offset-index', 0n, Number(fileSize));
  const checksumPosition = bytes.byteLength - remoteIndexChecksumBytes;
  if (bytes.readUInt32BE(checksumPosition) !== crc32c(bytes.subarray(0, checksumPosition))) {
    throw new KafkaProtocolError('Kafka remote offset index checksum is invalid');
  }
  const entries: RemoteOffsetIndexEntry[] = [];
  let previousOffset = metadata.startOffset - 1n;
  let previousPosition = -1;
  for (let index = 0; index < entryCount; index += 1) {
    const position = remoteOffsetIndexHeaderBytes + index * remoteOffsetIndexEntryBytes;
    const offset = bytes.readBigInt64BE(position);
    const filePosition = bytes.readUInt32BE(position + 8);
    if (offset < metadata.startOffset || offset > metadata.endOffset || offset <= previousOffset ||
      filePosition <= previousPosition) {
      throw new KafkaProtocolError('Kafka remote offset index contains invalid entries');
    }
    entries.push({ offset, position: filePosition });
    previousOffset = offset;
    previousPosition = filePosition;
  }
  return entries;
}

function startingLogPosition(entries: readonly RemoteOffsetIndexEntry[], offset: bigint): number {
  let lower = 0;
  let upper = entries.length;
  while (lower < upper) {
    const middle = lower + Math.floor((upper - lower) / 2);
    const entry = entries[middle];
    if (entry && entry.offset <= offset) {
      lower = middle + 1;
    } else {
      upper = middle;
    }
  }
  return entries[lower - 1]?.position ?? 0;
}

async function readRecordBatchHeader(
  provider: KafkaRemoteLogStorageProvider,
  identity: KafkaRemoteLogSegmentIdentity,
  position: number,
  maximumPosition: number,
): Promise<{ readonly baseOffset: bigint; readonly endOffset: bigint; readonly byteLength: number }> {
  if (!Number.isSafeInteger(position) || position < 0 || position + remoteBatchHeaderBytes > maximumPosition) {
    throw new KafkaProtocolError('Kafka remote record batch position is outside its segment');
  }
  const header = await readExactFileRange(provider, identity, 'log', BigInt(position), remoteBatchHeaderBytes);
  const baseOffset = header.readBigInt64BE(0);
  const batchLength = header.readInt32BE(8);
  const lastOffsetDelta = header.readInt32BE(23);
  const byteLength = batchLength + 12;
  const endOffset = baseOffset + BigInt(lastOffsetDelta) + 1n;
  if (batchLength < minimumKafkaRecordBatchLength || byteLength > 0x7fff_ffff ||
    baseOffset < 0n || lastOffsetDelta < 0 || endOffset > 0x7fff_ffff_ffff_ffffn) {
    throw new KafkaProtocolError('Kafka remote log contains a record batch with invalid boundaries');
  }
  return { baseOffset, endOffset, byteLength };
}

async function readRemoteRecordBatch(
  provider: KafkaRemoteLogStorageProvider,
  identity: KafkaRemoteLogSegmentIdentity,
  position: number,
  byteLength: number,
  expectedBaseOffset: bigint,
  expectedEndOffset: bigint,
): Promise<Buffer> {
  const bytes = await readExactFileRange(provider, identity, 'log', BigInt(position), byteLength);
  const decoded = decodeRecordSetWithPosition(bytes, { skipOrdinaryRecordParsing: true });
  const batch = decoded.batches[0];
  if (decoded.batches.length !== 1 || !batch || batch.baseOffset !== expectedBaseOffset ||
    batch.lastOffsetDelta < 0 ||
    batch.baseOffset + BigInt(batch.lastOffsetDelta) + 1n !== expectedEndOffset ||
    BigInt(byteLength) !== BigInt(bytes.readInt32BE(8)) + 12n ||
    batch.baseOffset + BigInt(batch.lastOffsetDelta) + 1n <= batch.baseOffset) {
    throw new KafkaProtocolError('Kafka remote log batch does not match its record boundary');
  }
  return bytes;
}

async function readAbortedTransactions(
  provider: KafkaRemoteLogStorageProvider,
  scope: KafkaRemoteLogSegmentScope,
  metadata: KafkaRemoteLogSegmentMetadata,
): Promise<readonly RemoteAbortedTransaction[]> {
  if (metadata.transactionIndexEmpty) {
    return [];
  }
  const identity = remoteSegmentIdentity(scope, metadata);
  const header = await readExactFileRange(
    provider,
    identity,
    'transaction-index',
    0n,
    remoteTransactionIndexHeaderBytes,
  );
  const entryCount = header.readUInt32BE(8);
  const fileSize = BigInt(remoteTransactionIndexHeaderBytes) +
    BigInt(entryCount) * BigInt(remoteTransactionIndexEntryBytes) + BigInt(remoteIndexChecksumBytes);
  if (!header.subarray(0, 4).equals(Buffer.from('KTN1', 'ascii')) ||
    header.readUInt16BE(4) !== 1 || header.readUInt16BE(6) !== 0 ||
    header.readBigInt64BE(12) !== metadata.startOffset ||
    entryCount === 0 || fileSize > BigInt(metadata.segmentSizeBytes) ||
    fileSize > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new KafkaProtocolError('Kafka remote transaction index header is invalid');
  }
  const bytes = await readExactFileRange(provider, identity, 'transaction-index', 0n, Number(fileSize));
  const checksumPosition = bytes.byteLength - remoteIndexChecksumBytes;
  if (bytes.readUInt32BE(checksumPosition) !== crc32c(bytes.subarray(0, checksumPosition))) {
    throw new KafkaProtocolError('Kafka remote transaction index checksum is invalid');
  }
  const transactions: RemoteAbortedTransaction[] = [];
  let previousMarkerOffset = -1n;
  for (let index = 0; index < entryCount; index += 1) {
    const position = remoteTransactionIndexHeaderBytes + index * remoteTransactionIndexEntryBytes;
    const transaction = {
      producerId: bytes.readBigInt64BE(position),
      firstOffset: bytes.readBigInt64BE(position + 8),
      markerOffset: bytes.readBigInt64BE(position + 16),
    };
    if (transaction.producerId < 0n || transaction.firstOffset < 0n ||
      transaction.markerOffset < transaction.firstOffset ||
      transaction.markerOffset > metadata.endOffset || transaction.markerOffset <= previousMarkerOffset) {
      throw new KafkaProtocolError('Kafka remote transaction index contains invalid entries');
    }
    transactions.push(transaction);
    previousMarkerOffset = transaction.markerOffset;
  }
  return transactions;
}

interface SegmentFetchSelection {
  readonly bytes: readonly Uint8Array[];
  readonly size: number;
  readonly nextOffset: bigint;
  readonly oversized: boolean;
  readonly completed: boolean;
  readonly stoppedByFetchLimit?: true;
}

interface RemoteSegmentBatchCollection {
  readonly bytes: readonly Uint8Array[];
  readonly size: number;
  readonly nextOffset: bigint;
  readonly oversized: boolean;
  readonly stoppedByFetchLimit?: true;
}

async function selectRemoteSegmentBatches(
  request: KafkaRemoteLogFetchRequest,
  metadata: KafkaRemoteLogSegmentMetadata,
  startOffset: bigint,
  visibleOffset: bigint,
  remainingBytes: number,
  firstBatch: boolean,
): Promise<SegmentFetchSelection> {
  const identity = remoteSegmentIdentity(request.scope, metadata);
  const offsetIndex = await readRemoteOffsetIndex(request.provider, identity, metadata);
  let position = startingLogPosition(offsetIndex, startOffset);
  const selected: Uint8Array[] = [];
  let size = 0;
  let nextOffset = startOffset;
  let firstSelected = firstBatch;
  const segmentEndOffset = metadata.endOffset + 1n;
  while (position >= 0) {
    const header = await readRecordBatchHeader(
      request.provider,
      identity,
      position,
      metadata.segmentSizeBytes,
    );
    if (header.baseOffset < metadata.startOffset || header.endOffset > segmentEndOffset) {
      throw new KafkaProtocolError('Kafka remote record batch exceeds its segment metadata');
    }
    if (header.baseOffset >= visibleOffset || header.endOffset > visibleOffset) {
      return { bytes: selected, size, nextOffset, oversized: false, completed: false, stoppedByFetchLimit: true };
    }
    if (header.endOffset <= startOffset) {
      position += header.byteLength;
      continue;
    }
    if (header.byteLength > request.maxFirstBatchBytes && firstSelected) {
      return { bytes: selected, size, nextOffset, oversized: true, completed: false };
    }
    if (header.baseOffset >= startOffset && size + header.byteLength > remainingBytes &&
      (selected.length > 0 || !request.allowOversizedFirstBatch)) {
      return { bytes: selected, size, nextOffset, oversized: false, completed: false, stoppedByFetchLimit: true };
    }
    const rawBatch = await readRemoteRecordBatch(
      request.provider,
      identity,
      position,
      header.byteLength,
      header.baseOffset,
      header.endOffset,
    );
    const outputBatch = header.baseOffset < startOffset
      ? filterRecordBatchFromOffset(rawBatch, startOffset)
      : rawBatch;
    if (outputBatch) {
      if (firstSelected && outputBatch.byteLength > request.maxFirstBatchBytes) {
        return { bytes: selected, size, nextOffset, oversized: true, completed: false };
      }
      if (size + outputBatch.byteLength > remainingBytes && (selected.length > 0 || !request.allowOversizedFirstBatch)) {
        return { bytes: selected, size, nextOffset, oversized: false, completed: false, stoppedByFetchLimit: true };
      }
      selected.push(outputBatch);
      size += outputBatch.byteLength;
      nextOffset = header.endOffset;
      firstSelected = false;
    }
    position += header.byteLength;
    if (position === 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka remote log segment position exceeds the supported range');
    }
    if (header.endOffset >= segmentEndOffset) {
      return { bytes: selected, size, nextOffset, oversized: false, completed: true };
    }
  }
  throw new KafkaProtocolError('Kafka remote log segment could not be read');
}

function validateRemoteFetchRequest(request: KafkaRemoteLogFetchRequest): void {
  if (request.offset < 0n || request.logStartOffset < 0n ||
    request.localLogStartOffset < request.logStartOffset ||
    request.offset < request.logStartOffset || request.offset >= request.localLogStartOffset ||
    request.maxOffset < request.offset || request.maxOffset > 0x7fff_ffff_ffff_ffffn ||
    request.highWatermark < 0n || request.lastStableOffset < 0n ||
    !Number.isSafeInteger(request.maxBytes) || request.maxBytes < 0 ||
    !Number.isSafeInteger(request.maxFirstBatchBytes) || request.maxFirstBatchBytes < 0 ||
    (request.isolationLevel !== 0 && request.isolationLevel !== 1)) {
    throw new KafkaProtocolError('Kafka remote fetch request is invalid');
  }
}

function fetchableRemoteLogSegments(
  request: KafkaRemoteLogFetchRequest,
): KafkaRemoteLogSegmentMetadata[] {
  const storedSegments = new Set(request.storedSegments
    .filter((descriptor) => matchesScope(descriptor, request.scope))
    .map(descriptorKey));
  const segments = request.metadata
    .filter((metadata) => matchesScope(metadata, request.scope) &&
      metadata.state === 'COPY_SEGMENT_FINISHED' &&
      metadata.endOffset >= metadata.startOffset && metadata.segmentSizeBytes > 0 &&
      metadata.endOffset < request.localLogStartOffset &&
      storedSegments.has(descriptorKey({
        ...request.scope,
        segmentId: metadata.segmentId,
        baseOffset: metadata.startOffset,
        endOffset: metadata.endOffset,
      })))
    .sort((left, right) => compareOrderedScalars(left.startOffset, right.startOffset));
  for (let index = 1; index < segments.length; index += 1) {
    const previous = segments[index - 1];
    const current = segments[index];
    if (previous && current && current.startOffset <= previous.endOffset) {
      throw new KafkaProtocolError('Kafka remote log segments contain overlapping offset ranges');
    }
  }
  return segments;
}

async function collectRemoteSegmentBatches(
  request: KafkaRemoteLogFetchRequest,
  segments: readonly KafkaRemoteLogSegmentMetadata[],
  visibleOffset: bigint,
): Promise<RemoteSegmentBatchCollection> {
  const selected: Uint8Array[] = [];
  let size = 0;
  let nextOffset = request.offset;
  let firstBatch = true;
  for (const metadata of segments) {
    if (metadata.endOffset < nextOffset) {
      continue;
    }
    if (metadata.startOffset > nextOffset) {
      if (nextOffset < request.localLogStartOffset) {
        throw new KafkaProtocolError('Kafka remote segments do not cover the requested offset');
      }
      break;
    }
    const selection = await selectRemoteSegmentBatches(
      request,
      metadata,
      nextOffset,
      visibleOffset,
      Math.max(0, request.maxBytes - size),
      firstBatch,
    );
    if (selection.oversized) {
      return { bytes: selected, size, nextOffset, oversized: true };
    }
    appendArray(selected, selection.bytes);
    size += selection.size;
    nextOffset = selection.nextOffset;
    firstBatch &&= selection.bytes.length === 0;
    if (!selection.completed) {
      return {
        bytes: selected, size, nextOffset, oversized: false,
        ...(selection.stoppedByFetchLimit ? { stoppedByFetchLimit: true } : {}),
      };
    }
    nextOffset = metadata.endOffset + 1n;
    if (nextOffset >= request.localLogStartOffset || size >= request.maxBytes) {
      break;
    }
  }
  return { bytes: selected, size, nextOffset, oversized: false };
}

async function collectRemoteAbortedTransactions(
  request: KafkaRemoteLogFetchRequest,
  segments: readonly KafkaRemoteLogSegmentMetadata[],
  nextOffset: bigint,
): Promise<readonly RemoteAbortedTransaction[]> {
  const transactions: RemoteAbortedTransaction[] = [];
  for (const metadata of segments) {
    if (metadata.endOffset < request.offset) {
      continue;
    }
    for (const transaction of await readAbortedTransactions(request.provider, request.scope, metadata)) {
      if (transaction.markerOffset >= request.offset && transaction.firstOffset < nextOffset) {
        transactions.push(transaction);
      }
    }
  }
  transactions.sort((left, right) =>
    compareOrderedScalars(left.markerOffset, right.markerOffset) ||
    compareOrderedScalars(left.producerId, right.producerId) ||
    compareOrderedScalars(left.firstOffset, right.firstOffset));
  return transactions;
}

function remoteFetchResult(
  request: KafkaRemoteLogFetchRequest,
  collection: RemoteSegmentBatchCollection,
  visibleOffset: bigint,
  abortedTransactions: readonly RemoteAbortedTransaction[] | null,
): KafkaRemoteLogFetchResult {
  if (collection.oversized) {
    return {
      records: null,
      oversizedBatch: true,
      highWatermark: request.highWatermark,
      lastStableOffset: request.lastStableOffset,
      logStartOffset: request.logStartOffset,
      abortedTransactions: request.isolationLevel === 1 ? [] : null,
      nextOffset: collection.nextOffset,
    };
  }
  if (!collection.stoppedByFetchLimit && collection.bytes.length === 0 && request.offset < visibleOffset &&
    collection.nextOffset === request.offset &&
    request.offset < request.localLogStartOffset) {
    throw new KafkaProtocolError('Kafka remote segments do not contain the requested offset');
  }
  return {
    records: collection.bytes.length === 0
      ? null
      : Buffer.concat(collection.bytes.map((bytes) => Buffer.from(bytes)), collection.size),
    highWatermark: request.highWatermark,
    lastStableOffset: request.lastStableOffset,
    logStartOffset: request.logStartOffset,
    abortedTransactions,
    nextOffset: collection.nextOffset,
  };
}

export async function fetchKafkaRemoteLogSegments(
  request: KafkaRemoteLogFetchRequest,
): Promise<KafkaRemoteLogFetchResult> {
  validateRemoteFetchRequest(request);
  const segments = fetchableRemoteLogSegments(request);
  const visibleOffset = request.isolationLevel === 1 && request.lastStableOffset < request.maxOffset
    ? request.lastStableOffset
    : request.maxOffset;
  const collection = await collectRemoteSegmentBatches(request, segments, visibleOffset);
  if (collection.oversized) {
    return remoteFetchResult(request, collection, visibleOffset, null);
  }
  const abortedTransactions = request.isolationLevel === 1
    ? await collectRemoteAbortedTransactions(request, segments, collection.nextOffset)
    : null;
  return remoteFetchResult(request, collection, visibleOffset, abortedTransactions);
}
