import { constants as zlibConstants, gzipSync, gunzipSync, zstdCompressSync, zstdDecompressSync } from 'node:zlib';
import { KafkaCorruptMessageError, KafkaInvalidRecordError, KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { defaultKafkaGzipCompressionLevel, defaultKafkaLz4CompressionLevel, defaultKafkaZstdCompressionLevel, isKafkaCompressionType, type KafkaCompressionLevels } from './compression.js';
import { crc32c } from './crc32c.js';
import { decodeKafkaLz4, encodeKafkaLz4 } from './lz4.js';
import { maxKafkaDecompressedMessageBytes } from './record-limits.js';
import { decodeKafkaSnappy, encodeKafkaSnappy } from './snappy.js';

export interface KafkaConsumedHeader {
  readonly key: string;
  readonly value: Uint8Array | null;
}

export interface KafkaDecodedRecord {
  readonly offset: bigint;
  readonly timestamp: bigint;
  readonly producerId: bigint;
  readonly isTransactional: boolean;
  readonly key: Uint8Array | null;
  readonly value: Uint8Array | null;
  readonly headers: readonly KafkaConsumedHeader[];
  readonly isControlBatch: boolean;
}

export interface KafkaDecodedRecordSet {
  readonly records: readonly KafkaDecodedRecord[];
  readonly batches: readonly KafkaDecodedRecordBatch[];
  readonly nextOffset: bigint | null;
}

export interface KafkaDecodedRecordBatch {
  readonly baseOffset: bigint;
  readonly leaderEpoch: number;
  readonly lastOffsetDelta: number;
  readonly maxTimestamp: bigint;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly baseSequence: number;
  readonly recordCount: number;
  readonly checksum: number;
  readonly isTransactional: boolean;
  readonly isControlBatch: boolean;
  readonly usesLogAppendTime: boolean;
  readonly deleteHorizonMs: bigint | null;
  readonly controlRecordType?: number;
  readonly coordinatorEpoch?: number;
}

interface DecodeRecordSetOptions {
  readonly includeControlRecords?: boolean;
  readonly allowIncompleteLastBatch?: boolean;
  readonly skipOrdinaryRecordParsing?: boolean;
  /** @internal Payload arrays alias the input and must not outlive its validation call. */
  readonly borrowRecordPayloads?: boolean;
  /** @internal Parse and validate every ordinary record without retaining it. */
  readonly validateOnly?: { readonly onTimestamp?: (timestamp: bigint) => void };
  readonly maxDecompressedMessageBytes?: number;
  /** Bounds the total decompressed payload of each batch before decoding records. */
  readonly maxDecompressedBatchBytes?: number;
}

interface RecordBatchEnvelope {
  readonly baseOffset: bigint;
  readonly bytes: Uint8Array;
}

interface ParsedRecordBatch {
  readonly decodedBatch: KafkaDecodedRecordBatch;
  readonly baseOffset: bigint;
  readonly baseTimestamp: bigint;
  readonly maxTimestamp: bigint;
  readonly lastOffsetDelta: number;
  readonly recordCount: number;
  readonly producerId: bigint;
  readonly isTransactional: boolean;
  readonly isControlBatch: boolean;
  readonly compressionType: number;
  readonly recordPayload: Uint8Array;
  readonly logAppendTime: boolean;
}

interface RecordBatchCompactionHeader {
  readonly baseOffset: bigint;
  readonly partitionLeaderEpoch: number;
  readonly magic: number;
  readonly attributes: number;
  readonly lastOffsetDelta: number;
  readonly baseTimestamp: bigint;
  readonly maxTimestamp: bigint;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly baseSequence: number;
  readonly recordCount: number;
  readonly recordBytes: Uint8Array;
}

interface RetainedCompactionRecord {
  readonly bytes: Uint8Array;
  readonly record: KafkaDecodedRecord;
}

const maximumRecordsPerBatch = 1_000_000;
const maximumDecompressedRecordBatchBytes = maxKafkaDecompressedMessageBytes;
const textDecoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

type PayloadMode = 'copy' | 'borrow' | 'skip';

function readVarBytes(decoder: KafkaDecoder, label: string, mode: PayloadMode): Uint8Array | null {
  const length = decoder.readVarInt();
  if (length === -1) {
    return null;
  }
  if (length < 0) {
    throw new KafkaProtocolError(`${label} has an invalid negative length`);
  }
  if (mode === 'skip') {
    decoder.skipRawBytes(length);
    return null;
  }
  return mode === 'borrow' ? decoder.readRawBytesView(length) : decoder.readRawBytes(length);
}

function writeVarBytes(encoder: KafkaEncoder, bytes: Uint8Array | null): void {
  if (bytes === null) {
    encoder.writeVarInt(-1);
    return;
  }
  encoder.writeVarInt(bytes.byteLength).writeRawBytes(bytes);
}

function rebaseRecordTimestampDelta(
  bytes: Uint8Array,
  originalBaseTimestamp: bigint,
  newBaseTimestamp: bigint,
): Uint8Array {
  const decoder = new KafkaDecoder(bytes);
  const attributes = decoder.readInt8();
  const timestampDelta = decoder.readVarLong();
  const offsetDelta = decoder.readVarInt();
  const key = readVarBytes(decoder, 'Kafka record key', 'borrow');
  const value = readVarBytes(decoder, 'Kafka record value', 'borrow');
  const headerCount = decoder.readVarInt();
  if (offsetDelta < 0 || headerCount < 0 || headerCount > maximumRecordsPerBatch) {
    throw new KafkaProtocolError('Kafka record batch compaction found invalid record metadata');
  }
  const headers: Array<{ readonly key: Uint8Array; readonly value: Uint8Array | null }> = [];
  for (let index = 0; index < headerCount; index += 1) {
    const keyLength = decoder.readVarInt();
    if (keyLength < 0) {
      throw new KafkaProtocolError('Kafka record batch compaction found an invalid header key length');
    }
    headers.push({
      key: decoder.readRawBytesView(keyLength),
      value: readVarBytes(decoder, 'Kafka record header value', 'borrow'),
    });
  }
  decoder.expectEnd('Kafka record batch compaction timestamp rewrite');

  const rewritten = new KafkaEncoder()
    .writeInt8(attributes)
    .writeVarLong(BigInt.asIntN(64, originalBaseTimestamp + timestampDelta - newBaseTimestamp))
    .writeVarInt(offsetDelta);
  writeVarBytes(rewritten, key);
  writeVarBytes(rewritten, value);
  rewritten.writeVarInt(headers.length);
  for (const header of headers) {
    rewritten.writeVarInt(header.key.byteLength).writeRawBytes(header.key);
    writeVarBytes(rewritten, header.value);
  }
  return rewritten.toUint8Array();
}

function recordTimestamp(batch: ParsedRecordBatch, delta: bigint): bigint {
  if (batch.logAppendTime) {
    return batch.maxTimestamp;
  }
  return delta === 0n ? batch.baseTimestamp : BigInt.asIntN(64, batch.baseTimestamp + delta);
}

function decodeRecord(
  decoder: KafkaDecoder,
  batch: ParsedRecordBatch,
  mode: PayloadMode,
  onTimestamp: ((timestamp: bigint) => void) | undefined,
): KafkaDecodedRecord | undefined {
  const attributes = decoder.readInt8();
  if (attributes !== 0) {
    throw new KafkaProtocolError(`Kafka record has unsupported attributes ${attributes}`);
  }
  const timestampDelta = decoder.readVarLong();
  const offsetDelta = decoder.readVarInt();
  if (offsetDelta < 0) {
    throw new KafkaProtocolError('Kafka record has a negative offset delta');
  }
  const key = readVarBytes(decoder, 'Kafka record key', mode);
  const value = readVarBytes(decoder, 'Kafka record value', mode);
  const headerCount = decoder.readVarInt();
  if (headerCount < 0 || headerCount > maximumRecordsPerBatch) {
    throw new KafkaProtocolError('Kafka record has an invalid header count');
  }
  const headers: KafkaConsumedHeader[] | undefined = mode === 'skip' ? undefined : [];
  for (let index = 0; index < headerCount; index += 1) {
    const keyLength = decoder.readVarInt();
    if (keyLength < 0) {
      throw new KafkaProtocolError('Kafka record header key has an invalid length');
    }
    const headerKey = textDecoder.decode(decoder.readRawBytesView(keyLength));
    const headerValue = readVarBytes(decoder, 'Kafka record header value', mode);
    headers?.push({ key: headerKey, value: headerValue });
  }
  if (offsetDelta > batch.lastOffsetDelta) {
    throw new KafkaProtocolError('Kafka record offset exceeds its record batch range');
  }
  if (headers === undefined) {
    onTimestamp?.(recordTimestamp(batch, timestampDelta));
    return undefined;
  }
  return {
    offset: batch.baseOffset + BigInt(offsetDelta),
    timestamp: recordTimestamp(batch, timestampDelta),
    producerId: batch.producerId,
    isTransactional: batch.isTransactional,
    key,
    value,
    headers,
    isControlBatch: batch.isControlBatch,
  };
}

function decompressRecords(
  compressionType: number,
  bytes: Uint8Array,
  maximumOutputBytes = maximumDecompressedRecordBatchBytes,
): Uint8Array {
  if (!Number.isSafeInteger(maximumOutputBytes) || maximumOutputBytes < 1 ||
    maximumOutputBytes > maxKafkaDecompressedMessageBytes) {
    throw new KafkaProtocolError('Kafka maximum decompressed batch size must be a positive INT32');
  }
  if (compressionType === 0) {
    if (bytes.byteLength > maximumOutputBytes) {
      throw new KafkaProtocolError('Kafka record batch exceeds the decompressed size limit');
    }
    return bytes;
  }
  if (compressionType === 1) {
    try {
      return gunzipSync(bytes, { maxOutputLength: maximumOutputBytes });
    } catch (cause) {
      throw new KafkaProtocolError(
        'Kafka record batch has invalid gzip data or exceeds the decompressed size limit',
        { cause },
      );
    }
  }
  if (compressionType === 2) {
    return decodeKafkaSnappy(bytes, maximumOutputBytes);
  }
  if (compressionType === 3) {
    return decodeKafkaLz4(bytes, maximumOutputBytes);
  }
  if (compressionType === 4) {
    try {
      return zstdDecompressSync(bytes, { maxOutputLength: maximumOutputBytes });
    } catch (cause) {
      throw new KafkaProtocolError(
        'Kafka record batch has invalid Zstandard data or exceeds the decompressed size limit',
        { cause },
      );
    }
  }
  throw new KafkaProtocolError(
    `Kafka record batch uses unsupported compression codec ${compressionType}`,
  );
}

export function compressRecords(
  compressionType: number,
  bytes: Uint8Array,
  levels: KafkaCompressionLevels = {},
): Uint8Array {
  try {
    if (compressionType === 0) {
      return bytes;
    }
    if (compressionType === 1) {
      return gzipSync(bytes, { level: levels.compressionGzipLevel ?? defaultKafkaGzipCompressionLevel });
    }
    if (compressionType === 2) {
      return encodeKafkaSnappy(bytes);
    }
    if (compressionType === 3) {
      return encodeKafkaLz4(bytes, levels.compressionLz4Level ?? defaultKafkaLz4CompressionLevel);
    }
    if (compressionType === 4) {
      return zstdCompressSync(bytes, {
        params: {
          [zlibConstants.ZSTD_c_compressionLevel]: levels.compressionZstdLevel ?? defaultKafkaZstdCompressionLevel,
        },
      });
    }
  } catch (cause) {
    throw new KafkaProtocolError(`Kafka record batch could not be re-encoded with compression codec ${compressionType}`, {
      cause,
    });
  }
  throw new KafkaProtocolError(`Kafka record batch uses unsupported compression codec ${compressionType}`);
}

/** @internal */
export function rewriteRecordSetCompression(
  bytes: Uint8Array,
  compressionType = 'producer',
  levels: KafkaCompressionLevels = {},
): Uint8Array {
  if (!isKafkaCompressionType(compressionType)) {
    throw new KafkaProtocolError(`Kafka topic has unsupported compression.type '${compressionType}'`);
  }
  if (compressionType === 'producer') {
    return bytes;
  }
  let targetCompressionType: number;
  switch (compressionType) {
    case 'uncompressed': targetCompressionType = 0; break;
    case 'gzip': targetCompressionType = 1; break;
    case 'snappy': targetCompressionType = 2; break;
    case 'lz4': targetCompressionType = 3; break;
    case 'zstd': targetCompressionType = 4; break;
  }
  const decoded = decodeRecordSetWithPosition(bytes, {
    includeControlRecords: true,
    skipOrdinaryRecordParsing: true,
  });
  if (!decoded.batches.some((batch) => !batch.isControlBatch)) {
    return bytes;
  }

  const rewrittenBatches: Uint8Array[] = [];
  let position = 0;
  let changed = false;
  for (const batch of decoded.batches) {
    const view = new DataView(bytes.buffer, bytes.byteOffset + position, bytes.byteLength - position);
    const batchLength = view.getInt32(8, false);
    const byteLength = 12 + batchLength;
    const attributes = view.getInt16(21, false);
    const sourceCompressionType = attributes & 0x07;
    if (batch.isControlBatch || sourceCompressionType === targetCompressionType) {
      rewrittenBatches.push(bytes.subarray(position, position + byteLength));
      position += byteLength;
      continue;
    }

    const recordPayload = bytes.subarray(position + 61, position + byteLength);
    const compressedPayload = compressRecords(
      targetCompressionType,
      decompressRecords(sourceCompressionType, recordPayload),
      levels,
    );
    if (compressedPayload.byteLength > 0x7fff_ffff - 49) {
      throw new KafkaProtocolError('Kafka compressed record batch exceeds the supported INT32 size');
    }
    const rewrittenBatch = new Uint8Array(61 + compressedPayload.byteLength);
    rewrittenBatch.set(bytes.subarray(position, position + 61));
    rewrittenBatch.set(compressedPayload, 61);
    const rewrittenView = new DataView(rewrittenBatch.buffer);
    rewrittenView.setInt32(8, rewrittenBatch.byteLength - 12, false);
    rewrittenView.setInt16(21, (attributes & ~0x07) | targetCompressionType, false);
    rewrittenView.setUint32(17, crc32c(rewrittenBatch.subarray(21)), false);
    rewrittenBatches.push(rewrittenBatch);
    position += byteLength;
    changed = true;
  }
  if (!changed) {
    return bytes;
  }

  const totalLength = rewrittenBatches.reduce((total, batch) => total + batch.byteLength, 0);
  if (!Number.isSafeInteger(totalLength)) {
    throw new KafkaProtocolError('Kafka compressed record set exceeds the supported size');
  }
  const rewritten = new Uint8Array(totalLength);
  position = 0;
  for (const batch of rewrittenBatches) {
    rewritten.set(batch, position);
    position += batch.byteLength;
  }
  return rewritten;
}

export function decodeRecordSetWithPosition(
  bytes: Uint8Array,
  options: DecodeRecordSetOptions = {},
): KafkaDecodedRecordSet {
  const decoder = new KafkaDecoder(bytes);
  const records: KafkaDecodedRecord[] = [];
  const batches: KafkaDecodedRecordBatch[] = [];
  let nextOffset: bigint | null = null;
  while (decoder.remaining > 0) {
    const envelope = readRecordBatchEnvelope(decoder, options.allowIncompleteLastBatch === true);
    if (envelope === null) {
      break;
    }
    const batch = decodeRecordBatch(envelope, options, records);
    batches.push(batch);
    const batchNextOffset = batch.baseOffset + BigInt(batch.lastOffsetDelta) + 1n;
    if (nextOffset === null || batchNextOffset > nextOffset) {
      nextOffset = batchNextOffset;
    }
  }
  return { records, batches, nextOffset };
}

function readRecordBatchEnvelope(decoder: KafkaDecoder, allowIncomplete: boolean): RecordBatchEnvelope | null {
  if (decoder.remaining < 12) {
    if (allowIncomplete) {
      return null;
    }
    throw new KafkaProtocolError('Kafka record set ends with an incomplete batch header');
  }
  const baseOffset = decoder.readInt64();
  const batchLength = decoder.readInt32();
  if (batchLength < 49) {
    throw new KafkaProtocolError(`Kafka record batch has invalid length ${batchLength}`);
  }
  if (batchLength > decoder.remaining) {
    if (allowIncomplete) {
      return null;
    }
    throw new KafkaProtocolError(`Kafka record batch has invalid length ${batchLength}`);
  }
  return { baseOffset, bytes: decoder.readRawBytesView(batchLength) };
}

function decodeRecordBatch(
  envelope: RecordBatchEnvelope,
  options: DecodeRecordSetOptions,
  records: KafkaDecodedRecord[],
): KafkaDecodedRecordBatch {
  const parsed = parseRecordBatch(envelope);
  if (options.skipOrdinaryRecordParsing === true && !parsed.isControlBatch) {
    if (parsed.compressionType > 4) {
      throw new KafkaProtocolError(
        `Kafka record batch uses unsupported compression codec ${parsed.compressionType}`,
      );
    }
    return parsed.decodedBatch;
  }
  return decodeBatchRecords(parsed, options, records);
}

function parseRecordBatch(envelope: RecordBatchEnvelope): ParsedRecordBatch {
  const batch = new KafkaDecoder(envelope.bytes);
  const leaderEpoch = batch.readInt32();
  const magic = batch.readInt8();
  const checksum = batch.readUInt32();
  if (magic !== 2) {
    throw new KafkaProtocolError(`Kafka record batch has unsupported magic ${magic}`);
  }
  if (crc32c(envelope.bytes.subarray(9)) !== checksum) {
    throw new KafkaCorruptMessageError('Kafka record batch failed CRC-32C validation');
  }
  const attributes = batch.readInt16();
  const lastOffsetDelta = batch.readInt32();
  const baseTimestamp = batch.readInt64();
  const maxTimestamp = batch.readInt64();
  const producerId = batch.readInt64();
  const producerEpoch = batch.readInt16();
  const baseSequence = batch.readInt32();
  const recordCount = batch.readInt32();
  const isTransactional = (attributes & 0x10) !== 0;
  const isControlBatch = (attributes & 0x20) !== 0;
  validateRecordBatchMetadata(leaderEpoch, recordCount, lastOffsetDelta, producerId,
    producerEpoch, baseSequence, isTransactional, isControlBatch);
  const decodedBatch: KafkaDecodedRecordBatch = {
    baseOffset: envelope.baseOffset,
    leaderEpoch,
    lastOffsetDelta,
    maxTimestamp,
    producerId,
    producerEpoch,
    baseSequence,
    recordCount,
    checksum,
    isTransactional,
    isControlBatch,
    usesLogAppendTime: (attributes & 0x08) !== 0,
    deleteHorizonMs: (attributes & 0x40) !== 0 ? baseTimestamp : null,
  };
  const recordPayloadStart = envelope.bytes.byteLength - batch.remaining;
  return {
    decodedBatch,
    baseOffset: envelope.baseOffset,
    baseTimestamp,
    maxTimestamp,
    lastOffsetDelta,
    recordCount,
    producerId,
    isTransactional,
    isControlBatch,
    compressionType: attributes & 0x07,
    recordPayload: envelope.bytes.subarray(recordPayloadStart),
    logAppendTime: (attributes & 0x08) !== 0,
  };
}

function validateRecordBatchMetadata(
  leaderEpoch: number,
  recordCount: number,
  lastOffsetDelta: number,
  producerId: bigint,
  producerEpoch: number,
  baseSequence: number,
  isTransactional: boolean,
  isControlBatch: boolean,
): void {
  const invalidProducerMetadata = leaderEpoch < -1 || recordCount < 0 ||
    recordCount > maximumRecordsPerBatch || lastOffsetDelta < 0 || producerId < -1n ||
    (producerId === -1n && isTransactional) ||
    (producerId >= 0n && (producerEpoch < 0 || baseSequence < -1 ||
      (isControlBatch && baseSequence !== -1)));
  if (invalidProducerMetadata) {
    throw new KafkaProtocolError('Kafka record batch has invalid producer metadata or offset fields');
  }
}

function decodeBatchRecords(
  parsed: ParsedRecordBatch,
  options: DecodeRecordSetOptions,
  records: KafkaDecodedRecord[],
): KafkaDecodedRecordBatch {
  const recordBytes = decompressRecords(parsed.compressionType, parsed.recordPayload, options.maxDecompressedBatchBytes);
  const decoder = new KafkaDecoder(recordBytes);
  // Control markers still need their key and value for transaction metadata.
  let mode: PayloadMode = options.borrowRecordPayloads ? 'borrow' : 'copy';
  if (options.validateOnly && !parsed.isControlBatch) {
    mode = 'skip';
  }
  const readRecord = () => decodeRecord(decoder, parsed, mode, options.validateOnly?.onTimestamp);
  let controlRecordType: number | undefined;
  let coordinatorEpoch: number | undefined;
  const maxDecompressedMessageBytes = options.maxDecompressedMessageBytes;
  if (maxDecompressedMessageBytes !== undefined &&
    (!Number.isSafeInteger(maxDecompressedMessageBytes) || maxDecompressedMessageBytes < 1 ||
      maxDecompressedMessageBytes > maxKafkaDecompressedMessageBytes)) {
    throw new KafkaProtocolError('Kafka maximum decompressed record size must be a positive INT32');
  }
  for (let index = 0; index < parsed.recordCount; index += 1) {
    const recordLength = decoder.readVarInt();
    if (recordLength < 0) {
      throw new KafkaProtocolError('Kafka record has a negative length');
    }
    if (maxDecompressedMessageBytes !== undefined && recordLength > maxDecompressedMessageBytes) {
      throw new KafkaInvalidRecordError(
        `Kafka record size ${recordLength} exceeds the configured decompressed record limit of ${maxDecompressedMessageBytes} bytes`,
      );
    }
    const record = decoder.readBounded(recordLength, 'Kafka record', readRecord);
    if (record === undefined) {
      continue;
    }
    if (parsed.isControlBatch && index === 0) {
      const marker = decodeTransactionMarker(record);
      controlRecordType = marker.controlRecordType;
      coordinatorEpoch = marker.coordinatorEpoch;
    }
    if (!parsed.isControlBatch || options.includeControlRecords === true) {
      records.push(record);
    }
  }
  decoder.expectEnd('Kafka record batch records');
  if (!parsed.isControlBatch) {
    return parsed.decodedBatch;
  }
  return {
    ...parsed.decodedBatch,
    ...(controlRecordType === undefined ? {} : { controlRecordType }),
    ...(coordinatorEpoch === undefined ? {} : { coordinatorEpoch }),
  };
}

function decodeTransactionMarker(
  record: KafkaDecodedRecord,
): Pick<KafkaDecodedRecordBatch, 'controlRecordType' | 'coordinatorEpoch'> {
  if (!record.key || record.key.byteLength < 4) {
    return {};
  }
  const keyView = new DataView(record.key.buffer, record.key.byteOffset, record.key.byteLength);
  if (keyView.getInt16(0, false) !== 0) {
    return {};
  }
  const controlRecordType = keyView.getInt16(2, false);
  if ((controlRecordType !== 0 && controlRecordType !== 1) || !record.value || record.value.byteLength < 6) {
    return { controlRecordType };
  }
  const valueView = new DataView(record.value.buffer, record.value.byteOffset, record.value.byteLength);
  const valueVersion = valueView.getInt16(0, false);
  const coordinatorEpoch = valueView.getInt32(2, false);
  return (valueVersion === 0 || valueVersion === 1) && coordinatorEpoch >= 0
    ? { controlRecordType, coordinatorEpoch }
    : { controlRecordType };
}

export function decodeRecordSet(bytes: Uint8Array): readonly KafkaDecodedRecord[] {
  return decodeRecordSetWithPosition(bytes).records;
}

/** @internal */
export function rewriteRecordSetToLogAppendTime(bytes: Uint8Array, timestamp: bigint): Uint8Array {
  if (timestamp < 0n || timestamp > 0x7fff_ffff_ffff_ffffn) {
    throw new KafkaProtocolError('Kafka log append timestamp is outside the supported INT64 range');
  }
  const decoded = decodeRecordSetWithPosition(bytes, {
    includeControlRecords: true,
    skipOrdinaryRecordParsing: true,
  });
  if (!decoded.batches.some((batch) => !batch.isControlBatch)) {
    return bytes;
  }
  const rewritten = Uint8Array.from(bytes);
  const view = new DataView(rewritten.buffer, rewritten.byteOffset, rewritten.byteLength);
  let position = 0;
  let changed = false;
  for (const batch of decoded.batches) {
    const batchLength = view.getInt32(position + 8, false);
    const byteLength = 12 + batchLength;
    const attributes = view.getInt16(position + 21, false);
    if (!batch.isControlBatch) {
      if ((attributes & 0x08) !== 0) {
        throw new KafkaProtocolError('Kafka producer record batches cannot set the LogAppendTime attribute');
      }
      view.setInt16(position + 21, attributes | 0x08, false);
      view.setBigInt64(position + 35, timestamp, false);
      view.setUint32(position + 17, crc32c(rewritten.subarray(position + 21, position + byteLength)), false);
      changed = true;
    }
    position += byteLength;
  }
  return changed ? rewritten : bytes;
}

export function filterRecordBatchFromOffset(
  bytes: Uint8Array,
  minimumOffset: bigint,
): Uint8Array | null {
  return filterRecordBatchRange(bytes, minimumOffset);
}

export function filterRecordBatchRange(
  bytes: Uint8Array,
  minimumOffset: bigint,
  maximumOffset?: bigint,
): Uint8Array | null {
  const decoded = decodeRecordSetWithPosition(bytes, {
    includeControlRecords: true,
    borrowRecordPayloads: true,
  });
  if (decoded.batches.length !== 1) {
    throw new KafkaProtocolError('Kafka record batch filtering requires exactly one batch');
  }
  const batchInput = new KafkaDecoder(bytes);
  const baseOffset = batchInput.readInt64();
  const batchLength = batchInput.readInt32();
  if (batchLength !== batchInput.remaining) {
    throw new KafkaProtocolError('Kafka record batch filtering received an incomplete batch');
  }
  const partitionLeaderEpoch = batchInput.readInt32();
  const magic = batchInput.readInt8();
  const checksum = batchInput.readUInt32();
  const attributes = batchInput.readInt16();
  const lastOffsetDelta = batchInput.readInt32();
  const baseTimestamp = batchInput.readInt64();
  const maxTimestamp = batchInput.readInt64();
  const producerId = batchInput.readInt64();
  const producerEpoch = batchInput.readInt16();
  const baseSequence = batchInput.readInt32();
  const recordCount = batchInput.readInt32();
  if (magic !== 2 || crc32c(bytes.subarray(21)) !== checksum || recordCount < 0 ||
    lastOffsetDelta < 0) {
    throw new KafkaProtocolError('Kafka record batch filtering received invalid batch metadata');
  }
  const recordBytes = decompressRecords(attributes & 0x07, batchInput.readRawBytesView(batchInput.remaining));
  const recordInput = new KafkaDecoder(recordBytes);
  const retainedRecords: Uint8Array[] = [];
  let filtered = false;
  let rewrittenLastOffsetDelta = lastOffsetDelta;
  if (maximumOffset !== undefined && maximumOffset < baseOffset + BigInt(lastOffsetDelta)) {
    if (maximumOffset < baseOffset) {
      return null;
    }
    rewrittenLastOffsetDelta = Number(maximumOffset - baseOffset);
    filtered = true;
  }
  for (let index = 0; index < recordCount; index += 1) {
    const recordLength = recordInput.readVarInt();
    if (recordLength < 0) {
      throw new KafkaProtocolError('Kafka record batch filtering found a negative record length');
    }
    const record = recordInput.readRawBytesView(recordLength);
    const recordInputView = new KafkaDecoder(record);
    recordInputView.readInt8();
    recordInputView.readVarLong();
    const offsetDelta = recordInputView.readVarInt();
    if (offsetDelta < 0) {
      throw new KafkaProtocolError('Kafka record batch filtering found a negative offset delta');
    }
    const offset = baseOffset + BigInt(offsetDelta);
    if (offset >= minimumOffset && (maximumOffset === undefined || offset <= maximumOffset)) {
      retainedRecords.push(record);
    } else {
      filtered = true;
    }
  }
  recordInput.expectEnd('Kafka record batch filtering');
  if (!filtered) {
    return bytes;
  }
  if (retainedRecords.length === 0) {
    return null;
  }
  const encodedRecords = new KafkaEncoder();
  for (const record of retainedRecords) {
    encodedRecords.writeVarInt(record.byteLength).writeRawBytes(record);
  }
  const attributesAndRecords = new KafkaEncoder(maximumDecompressedRecordBatchBytes + 2 * 1024 * 1024)
    .writeInt16(attributes)
    .writeInt32(rewrittenLastOffsetDelta)
    .writeInt64(baseTimestamp)
    .writeInt64(maxTimestamp)
    .writeInt64(producerId)
    .writeInt16(producerEpoch)
    .writeInt32(baseSequence)
    .writeInt32(retainedRecords.length)
    .writeRawBytes(compressRecords(attributes & 0x07, encodedRecords.toUint8Array()))
    .toUint8Array();
  const rewrittenBatchLength = 9 + attributesAndRecords.byteLength;
  return new KafkaEncoder(maximumDecompressedRecordBatchBytes + 2 * 1024 * 1024)
    .writeInt64(baseOffset)
    .writeInt32(rewrittenBatchLength)
    .writeInt32(partitionLeaderEpoch)
    .writeInt8(magic)
    .writeUInt32(crc32c(attributesAndRecords))
    .writeRawBytes(attributesAndRecords)
    .toUint8Array();
}

export function filterRecordBatchByRemovedOffsets(
  bytes: Uint8Array,
  removedOffsets: ReadonlySet<bigint>,
  options: { readonly deleteHorizonMs?: bigint; readonly maxDecompressedMessageBytes?: number } = {},
): Uint8Array {
  if (removedOffsets.size === 0 && options.deleteHorizonMs === undefined &&
    options.maxDecompressedMessageBytes === undefined) {
    return bytes;
  }
  const decoded = decodeRecordSetWithPosition(bytes, {
    includeControlRecords: true,
    borrowRecordPayloads: true,
    ...(options.maxDecompressedMessageBytes === undefined ? {} : {
      maxDecompressedMessageBytes: options.maxDecompressedMessageBytes,
    }),
  });
  if (decoded.batches.length !== 1) {
    throw new KafkaProtocolError('Kafka record batch compaction requires exactly one batch');
  }
  const decodedBatch = decoded.batches[0];
  if (!decodedBatch || decodedBatch.isControlBatch) {
    return bytes;
  }
  const header = readRecordBatchCompactionHeader(bytes);
  const retainedRecords = collectRetainedCompactionRecords(header, decoded, removedOffsets);
  const deleteHorizonMs = resolveRecordBatchDeleteHorizon(decodedBatch, options, retainedRecords);
  if (retainedRecords.length === header.recordCount && deleteHorizonMs === undefined) {
    return bytes;
  }
  return encodeCompactedRecordBatch(header, decodedBatch, retainedRecords, deleteHorizonMs);
}

function readRecordBatchCompactionHeader(bytes: Uint8Array): RecordBatchCompactionHeader {
  const batchInput = new KafkaDecoder(bytes);
  const baseOffset = batchInput.readInt64();
  const batchLength = batchInput.readInt32();
  if (batchLength !== batchInput.remaining) {
    throw new KafkaProtocolError('Kafka record batch compaction received an incomplete batch');
  }
  const partitionLeaderEpoch = batchInput.readInt32();
  const magic = batchInput.readInt8();
  const checksum = batchInput.readUInt32();
  const attributes = batchInput.readInt16();
  const lastOffsetDelta = batchInput.readInt32();
  const baseTimestamp = batchInput.readInt64();
  const maxTimestamp = batchInput.readInt64();
  const producerId = batchInput.readInt64();
  const producerEpoch = batchInput.readInt16();
  const baseSequence = batchInput.readInt32();
  const recordCount = batchInput.readInt32();
  if (magic !== 2 || crc32c(bytes.subarray(21)) !== checksum || recordCount < 0 ||
    lastOffsetDelta < 0) {
    throw new KafkaProtocolError('Kafka record batch compaction received invalid batch metadata');
  }
  return {
    baseOffset,
    partitionLeaderEpoch,
    magic,
    attributes,
    lastOffsetDelta,
    baseTimestamp,
    maxTimestamp,
    producerId,
    producerEpoch,
    baseSequence,
    recordCount,
    recordBytes: batchInput.readRawBytesView(batchInput.remaining),
  };
}

function collectRetainedCompactionRecords(
  header: RecordBatchCompactionHeader,
  decoded: KafkaDecodedRecordSet,
  removedOffsets: ReadonlySet<bigint>,
): RetainedCompactionRecord[] {
  const recordBytes = decompressRecords(header.attributes & 0x07, header.recordBytes);
  const recordInput = new KafkaDecoder(recordBytes);
  const decodedRecordsByOffset = new Map(decoded.records.map((record) => [record.offset, record]));
  const retainedRecords: RetainedCompactionRecord[] = [];
  for (let index = 0; index < header.recordCount; index += 1) {
    const recordLength = recordInput.readVarInt();
    if (recordLength < 0) {
      throw new KafkaProtocolError('Kafka record batch compaction found a negative record length');
    }
    const record = recordInput.readRawBytesView(recordLength);
    const recordInputView = new KafkaDecoder(record);
    recordInputView.readInt8();
    recordInputView.readVarLong();
    const offsetDelta = recordInputView.readVarInt();
    if (offsetDelta < 0) {
      throw new KafkaProtocolError('Kafka record batch compaction found a negative offset delta');
    }
    const offset = header.baseOffset + BigInt(offsetDelta);
    if (!removedOffsets.has(offset)) {
      const decodedRecord = decodedRecordsByOffset.get(offset);
      if (!decodedRecord) {
        throw new KafkaProtocolError('Kafka record batch compaction could not match a decoded record');
      }
      retainedRecords.push({ bytes: record, record: decodedRecord });
    }
  }
  recordInput.expectEnd('Kafka record batch compaction');
  return retainedRecords;
}

function resolveRecordBatchDeleteHorizon(
  decodedBatch: KafkaDecodedRecordBatch,
  options: { readonly deleteHorizonMs?: bigint },
  retainedRecords: readonly RetainedCompactionRecord[],
): bigint | undefined {
  const hasRetainedTombstone = retainedRecords.some(({ record }) => record.key !== null && record.value === null);
  const deleteHorizonMs = decodedBatch.deleteHorizonMs === null && hasRetainedTombstone
    ? options.deleteHorizonMs
    : undefined;
  if (deleteHorizonMs !== undefined &&
    (deleteHorizonMs < 0n || deleteHorizonMs > 0x7fff_ffff_ffff_ffffn)) {
    throw new KafkaProtocolError('Kafka record batch compaction delete horizon is outside the supported range');
  }
  return deleteHorizonMs;
}

function encodeCompactedRecordBatch(
  header: RecordBatchCompactionHeader,
  decodedBatch: KafkaDecodedRecordBatch,
  retainedRecords: readonly RetainedCompactionRecord[],
  deleteHorizonMs: bigint | undefined,
): Uint8Array {
  const usesLogAppendTime = (header.attributes & 0x08) !== 0;
  const rewrittenBaseTimestamp = resolveCompactedBaseTimestamp(
    header.baseTimestamp,
    decodedBatch,
    retainedRecords,
    deleteHorizonMs,
  );
  const rewrittenMaxTimestamp = resolveCompactedMaxTimestamp(
    header.maxTimestamp,
    usesLogAppendTime,
    retainedRecords,
  );
  const encodedRecords = encodeCompactedRecords(retainedRecords, usesLogAppendTime,
    header.baseTimestamp, rewrittenBaseTimestamp);
  const rewrittenAttributes = deleteHorizonMs === undefined ? header.attributes : header.attributes | 0x40;
  const attributesAndRecords = new KafkaEncoder(maximumDecompressedRecordBatchBytes + 2 * 1024 * 1024)
    .writeInt16(rewrittenAttributes)
    .writeInt32(header.lastOffsetDelta)
    .writeInt64(rewrittenBaseTimestamp)
    .writeInt64(rewrittenMaxTimestamp)
    .writeInt64(header.producerId)
    .writeInt16(header.producerEpoch)
    .writeInt32(header.baseSequence)
    .writeInt32(retainedRecords.length)
    .writeRawBytes(compressRecords(header.attributes & 0x07, encodedRecords))
    .toUint8Array();
  const rewrittenBatchLength = 9 + attributesAndRecords.byteLength;
  return new KafkaEncoder(maximumDecompressedRecordBatchBytes + 2 * 1024 * 1024)
    .writeInt64(header.baseOffset)
    .writeInt32(rewrittenBatchLength)
    .writeInt32(header.partitionLeaderEpoch)
    .writeInt8(header.magic)
    .writeUInt32(crc32c(attributesAndRecords))
    .writeRawBytes(attributesAndRecords)
    .toUint8Array();
}

function resolveCompactedBaseTimestamp(
  originalBaseTimestamp: bigint,
  decodedBatch: KafkaDecodedRecordBatch,
  retainedRecords: readonly RetainedCompactionRecord[],
  deleteHorizonMs: bigint | undefined,
): bigint {
  if (deleteHorizonMs !== undefined) {
    return deleteHorizonMs;
  }
  if (decodedBatch.deleteHorizonMs === null && retainedRecords.length > 0) {
    return retainedRecords[0]!.record.timestamp;
  }
  return originalBaseTimestamp;
}

function resolveCompactedMaxTimestamp(
  originalMaxTimestamp: bigint,
  usesLogAppendTime: boolean,
  retainedRecords: readonly RetainedCompactionRecord[],
): bigint {
  if (usesLogAppendTime || retainedRecords.length === 0) {
    return originalMaxTimestamp;
  }
  return retainedRecords.reduce(
    (maximum, { record }) => record.timestamp > maximum ? record.timestamp : maximum,
    retainedRecords[0]!.record.timestamp,
  );
}

function encodeCompactedRecords(
  retainedRecords: readonly RetainedCompactionRecord[],
  usesLogAppendTime: boolean,
  originalBaseTimestamp: bigint,
  rewrittenBaseTimestamp: bigint,
): Uint8Array {
  const encodedRecords = new KafkaEncoder();
  for (const { bytes: record } of retainedRecords) {
    const rewrittenRecord = !usesLogAppendTime && rewrittenBaseTimestamp !== originalBaseTimestamp
      ? rebaseRecordTimestampDelta(record, originalBaseTimestamp, rewrittenBaseTimestamp)
      : record;
    encodedRecords.writeVarInt(rewrittenRecord.byteLength).writeRawBytes(rewrittenRecord);
  }
  return encodedRecords.toUint8Array();
}
