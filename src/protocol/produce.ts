import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { crc32c } from './crc32c.js';
import { compressRecords } from './record-batch.js';
import { isKafkaGzipCompressionLevel, isKafkaLz4CompressionLevel, isKafkaZstdCompressionLevel, type KafkaCompressionLevels } from './compression.js';

export const produceApiKey = 0;
export const produceApiVersion = 3;
export const produceApiMaxVersion = 13;
export const produceApiMaxVersionBeforeTransactionV2 = 11;

const produceFlexibleVersion = 9;
const produceTopicIdsVersion = 13;
const zeroTopicId = Buffer.alloc(16).toString('base64url');
const compressionTypes: Readonly<Record<KafkaCompressionCodec, number>> = {
  none: 0,
  gzip: 1,
  snappy: 2,
  lz4: 3,
  zstd: 4,
};

export interface KafkaRecordHeader {
  readonly key: string;
  readonly value: string | Uint8Array | null;
}

export type KafkaCompressionCodec = 'none' | 'gzip' | 'snappy' | 'lz4' | 'zstd';

export interface KafkaProduceMessage {
  readonly key?: string | Uint8Array | null;
  readonly value: string | Uint8Array | null;
  readonly partition?: number;
  readonly timestamp?: number | bigint;
  readonly headers?: readonly KafkaRecordHeader[];
}

export interface KafkaProducePartition {
  readonly partitionIndex: number;
  readonly records: readonly KafkaProduceMessage[];
  readonly recordSet?: Uint8Array | null;
  readonly batchOptions?: KafkaRecordBatchOptions;
}

export interface KafkaProduceTopic {
  readonly name: string;
  readonly partitions: readonly KafkaProducePartition[];
  readonly topicId?: string;
}

export interface KafkaProduceRequest {
  readonly acks: 0 | 1 | -1;
  readonly timeoutMs: number;
  readonly transactionalId?: string | null;
  readonly topics: readonly KafkaProduceTopic[];
}

export interface KafkaRecordBatchOptions extends KafkaCompressionLevels {
  readonly compression?: KafkaCompressionCodec;
  readonly partitionLeaderEpoch?: number;
  readonly baseOffset?: bigint;
  readonly baseTimestamp?: number | bigint;
  readonly producerId?: bigint;
  readonly producerEpoch?: number;
  readonly baseSequence?: number;
  readonly isTransactional?: boolean;
  readonly isControlBatch?: boolean;
  readonly coordinatorGenerated?: boolean;
}

export interface KafkaProducePartitionResponse {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly baseOffset: bigint;
  readonly logAppendTimeMs: bigint;
  readonly logStartOffset?: bigint;
  readonly recordErrors?: readonly KafkaProduceRecordError[];
  readonly errorMessage?: string | null;
  readonly currentLeader?: KafkaProduceCurrentLeader;
}

export interface KafkaProduceRecordError {
  readonly batchIndex: number;
  readonly errorMessage: string | null;
}

export interface KafkaProduceCurrentLeader {
  readonly leaderId: number;
  readonly leaderEpoch: number;
}

export interface KafkaProduceNodeEndpoint {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
  readonly rack?: string | null;
}

export interface KafkaProduceTopicResponse {
  readonly name: string | null;
  readonly partitions: readonly KafkaProducePartitionResponse[];
  readonly topicId?: string;
}

export interface KafkaProduceResponse {
  readonly topics: readonly KafkaProduceTopicResponse[];
  readonly throttleTimeMs: number;
  readonly nodeEndpoints?: readonly KafkaProduceNodeEndpoint[];
}

type RecordValue = KafkaProduceMessage['value'];

function recordValueLength(value: RecordValue): number {
  if (value === null) {return -1;}
  return typeof value === 'string' ? Buffer.byteLength(value) : value.byteLength;
}

function writeNullableVarBytes(output: KafkaEncoder, value: RecordValue, length = recordValueLength(value)): void {
  output.writeVarInt(length);
  if (typeof value === 'string') {
    output.writeRawUtf8(value, length);
  } else if (value !== null) {
    output.writeRawBytes(value);
  }
}

function encodedVarIntLength(value: number): number {
  if (!Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError('VARINT is outside its valid range');
  }
  let remaining = ((value << 1) ^ (value >> 31)) >>> 0;
  let length = 1;
  while (remaining > 0x7f) {
    remaining >>>= 7;
    length += 1;
  }
  return length;
}

function encodedVarLongLength(value: bigint): number {
  if (value === 0n) {return 1;}
  let remaining = BigInt.asUintN(64, (value << 1n) ^ (value >> 63n));
  let length = 1;
  while (remaining > 0x7fn) {
    remaining >>= 7n;
    length += 1;
  }
  return length;
}

function nullableVarBytesLength(length: number): number {
  return length === -1 ? 1 : encodedVarIntLength(length) + length;
}

const kafkaTimestampMinimum = -(1n << 63n);
const kafkaTimestampMaximum = (1n << 63n) - 1n;

function kafkaTimestamp(value: number | bigint, label: string): bigint {
  let timestamp: bigint | undefined;
  if (typeof value === 'bigint') {
    timestamp = value;
  } else if (Number.isSafeInteger(value)) {
    timestamp = BigInt(value);
  }
  if (timestamp === undefined || timestamp < kafkaTimestampMinimum || timestamp > kafkaTimestampMaximum) {
    throw new KafkaProtocolError(label + ' must fit the Kafka INT64 timestamp range');
  }
  return timestamp;
}

function encodeRecordBody(
  output: KafkaEncoder,
  message: KafkaProduceMessage,
  offsetDelta: number,
  baseTimestamp: bigint,
): void {
  if (message.value === undefined) {
    throw new KafkaProtocolError('Kafka record value must be provided; use null for a tombstone');
  }
  // Kafka computes timestamp deltas with signed 64-bit arithmetic.
  const timestamp = message.timestamp;
  const timestampDelta = timestamp == null ? 0n :
    BigInt.asIntN(64, kafkaTimestamp(timestamp, 'Kafka record timestamp') - baseTimestamp);
  const key = message.key ?? null;
  const value = message.value;
  const keyLength = recordValueLength(key);
  const valueLength = recordValueLength(value);
  const headers = message.headers;
  const headerCount = headers?.length ?? 0;
  let bodyLength = 1 + encodedVarLongLength(timestampDelta) + encodedVarIntLength(offsetDelta) +
    nullableVarBytesLength(keyLength) + nullableVarBytesLength(valueLength) + encodedVarIntLength(headerCount);
  if (headers) {
    for (const header of headers) {
      bodyLength += nullableVarBytesLength(recordValueLength(header.key)) +
        nullableVarBytesLength(recordValueLength(header.value ?? null));
    }
  }
  output.writeVarInt(bodyLength)
    .writeInt8(0)
    .writeVarLong(timestampDelta)
    .writeVarInt(offsetDelta);
  writeNullableVarBytes(output, key, keyLength);
  writeNullableVarBytes(output, value, valueLength);
  output.writeVarInt(headerCount);
  if (headers) {
    for (const header of headers) {
      writeNullableVarBytes(output, header.key);
      writeNullableVarBytes(output, header.value ?? null);
    }
  }
}

export function encodeRecordBatch(
  messages: readonly KafkaProduceMessage[],
  maxBytes = 100 * 1024 * 1024,
  options: KafkaRecordBatchOptions = {},
): Uint8Array {
  validateRecordBatchProducerOptions(options);
  validateRecordCount(messages.length);
  validateRecordMessages(messages);
  const defaultTimestamp = kafkaTimestamp(options.baseTimestamp ?? Date.now(), 'Kafka record batch timestamp');
  const { baseTimestamp, maxTimestamp } = resolveRecordBatchTimestamps(messages, defaultTimestamp);
  const compressionType = compressionTypes[options.compression ?? 'none'];
  if (compressionType === undefined) {
    throw new KafkaProtocolError(`Kafka record batch uses unsupported compression codec ${options.compression}`);
  }
  // Reserve the length and checksum until the record bytes are final.
  const batch = new KafkaEncoder(maxBytes)
    .writeInt64(options.baseOffset ?? 0n)
    .writeInt32(0)
    .writeInt32(options.partitionLeaderEpoch ?? -1)
    .writeInt8(2)
    .writeUInt32(0)
    .writeInt16(compressionType | (options.isTransactional ? 0x10 : 0) | (options.isControlBatch ? 0x20 : 0))
    .writeInt32(messages.length - 1)
    .writeInt64(baseTimestamp)
    .writeInt64(maxTimestamp)
    .writeInt64(options.producerId ?? -1n)
    .writeInt16(options.producerEpoch ?? -1)
    .writeInt32(options.isControlBatch ? -1 : options.baseSequence ?? -1)
    .writeInt32(messages.length);
  const records = compressionType === 0 ? batch : new KafkaEncoder(maxBytes);
  messages.forEach((message, offsetDelta) => {
    encodeRecordBody(records, message, offsetDelta, baseTimestamp);
  });
  if (compressionType !== 0) {
    batch.writeRawBytes(compressRecords(compressionType, records.writtenBytesView(), options));
  }
  const batchLength = batch.length - 12;
  if (batchLength > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka record batch length exceeds the INT32 limit');
  }
  const bytes = batch.toUint8Array();
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  view.setInt32(8, batchLength, false);
  view.setUint32(17, crc32c(bytes.subarray(21)), false);
  return bytes;
}

function validateRecordBatchProducerOptions(options: KafkaRecordBatchOptions): void {
  if (options.compressionGzipLevel !== undefined && !isKafkaGzipCompressionLevel(options.compressionGzipLevel)) {
    throw new KafkaProtocolError('Kafka record batch gzip compression level must be -1 or between 1 and 9');
  }
  if (options.compressionLz4Level !== undefined && !isKafkaLz4CompressionLevel(options.compressionLz4Level)) {
    throw new KafkaProtocolError('Kafka record batch LZ4 compression level must be between 1 and 17');
  }
  if (options.compressionZstdLevel !== undefined && !isKafkaZstdCompressionLevel(options.compressionZstdLevel)) {
    throw new KafkaProtocolError('Kafka record batch Zstandard compression level must be between -131072 and 22');
  }
  const producerFieldsPresent = options.producerId !== undefined ||
    options.producerEpoch !== undefined || options.baseSequence !== undefined;
  const coordinatorGenerated = options.coordinatorGenerated ?? false;
  if (producerFieldsPresent && !hasRequiredProducerFields(options, coordinatorGenerated)) {
    throw new KafkaProtocolError('Kafka producer ID, epoch, and sequence must be provided together');
  }
  if (options.producerId !== undefined && !hasValidProducerMetadataRange(options, coordinatorGenerated)) {
    throw new KafkaProtocolError('Kafka record batch producer metadata is outside its valid range');
  }
  if (options.isTransactional && options.producerId === undefined) {
    throw new KafkaProtocolError('A transactional Kafka record batch requires producer metadata');
  }
}

function hasRequiredProducerFields(options: KafkaRecordBatchOptions, coordinatorGenerated: boolean): boolean {
  return options.producerId !== undefined && options.producerEpoch !== undefined &&
    (options.isControlBatch || coordinatorGenerated || options.baseSequence !== undefined);
}

function hasValidProducerMetadataRange(options: KafkaRecordBatchOptions, coordinatorGenerated: boolean): boolean {
  return isValidProducerId(options.producerId) && isValidProducerEpoch(options.producerEpoch) &&
    hasValidProducerSequence(options, coordinatorGenerated);
}

function isValidProducerId(producerId: bigint | undefined): boolean {
  return producerId !== undefined && producerId >= 0n && producerId <= 0x7fff_ffff_ffff_ffffn;
}

function isValidProducerEpoch(producerEpoch: number | undefined): boolean {
  return producerEpoch !== undefined && Number.isSafeInteger(producerEpoch) &&
    producerEpoch >= 0 && producerEpoch <= 0x7fff;
}

function hasValidProducerSequence(options: KafkaRecordBatchOptions, coordinatorGenerated: boolean): boolean {
  const controlSequenceIsValid = !options.isControlBatch || options.baseSequence === undefined ||
    options.baseSequence === -1;
  const generatedSequenceIsValid = !coordinatorGenerated ||
    (options.isTransactional === true && options.baseSequence === -1);
  const clientSequenceIsValid = options.isControlBatch || coordinatorGenerated ||
    (Number.isSafeInteger(options.baseSequence) && options.baseSequence! >= 0 &&
      options.baseSequence! <= 0x7fff_ffff);
  return controlSequenceIsValid && generatedSequenceIsValid && clientSequenceIsValid;
}

function validateRecordCount(recordCount: number): void {
  if (recordCount === 0) {
    throw new KafkaProtocolError('A Kafka record batch must contain at least one record');
  }
  if (recordCount > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka record batch exceeds the record count limit');
  }
}

function validateRecordMessages(messages: readonly KafkaProduceMessage[]): void {
  for (let index = 0; index < messages.length; index += 1) {
    const message = messages[index];
    if (message === undefined || message === null || typeof message !== 'object' || Array.isArray(message)) {
      throw new KafkaProtocolError(`Kafka record batch record at index ${index} must be an object`);
    }
  }
}

function resolveRecordBatchTimestamps(
  messages: readonly KafkaProduceMessage[],
  defaultTimestamp: bigint,
): { readonly baseTimestamp: bigint; readonly maxTimestamp: bigint } {
  let maxTimestamp: bigint | undefined;
  let baseTimestamp: bigint | undefined;
  for (const message of messages) {
    const time = message.timestamp;
    const timestamp = time == null ? defaultTimestamp : kafkaTimestamp(time, 'Kafka record timestamp');
    if (baseTimestamp === undefined) {
      baseTimestamp = timestamp;
    }
    if (maxTimestamp === undefined || timestamp > maxTimestamp) {
      maxTimestamp = timestamp;
    }
  }
  if (baseTimestamp === undefined || maxTimestamp === undefined) {
    throw new KafkaProtocolError('Kafka record batch has no base timestamp');
  }
  return { baseTimestamp, maxTimestamp };
}

function validateProduceVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < produceApiVersion || apiVersion > produceApiMaxVersion) {
    throw new KafkaProtocolError(`Produce API version ${apiVersion} is not supported`);
  }
}

function isFlexible(apiVersion: number): boolean {
  return apiVersion >= produceFlexibleVersion;
}

function writeString(output: KafkaEncoder, apiVersion: number, value: string): void {
  if (isFlexible(apiVersion)) {
    output.writeCompactString(value);
  } else {
    output.writeString(value);
  }
}

function readString(input: KafkaDecoder, apiVersion: number): string {
  return isFlexible(apiVersion) ? input.readCompactString() : input.readString();
}

function writeNullableString(output: KafkaEncoder, apiVersion: number, value: string | null): void {
  if (isFlexible(apiVersion)) {
    output.writeCompactNullableString(value);
  } else {
    output.writeNullableString(value);
  }
}

function readNullableString(input: KafkaDecoder, apiVersion: number): string | null {
  return isFlexible(apiVersion) ? input.readCompactNullableString() : input.readNullableString();
}

function writeNullableBytes(output: KafkaEncoder, apiVersion: number, value: Uint8Array | null): void {
  if (isFlexible(apiVersion)) {
    output.writeCompactNullableBytes(value);
  } else {
    output.writeNullableBytes(value);
  }
}

function readNullableBytes(input: KafkaDecoder, apiVersion: number, borrow: boolean): Uint8Array | null {
  if (borrow) {
    return isFlexible(apiVersion) ? input.readCompactNullableBytesView() : input.readNullableBytesView();
  }
  return isFlexible(apiVersion) ? input.readCompactNullableBytes() : input.readNullableBytes();
}

function writeArray<Value>(
  output: KafkaEncoder,
  apiVersion: number,
  values: readonly Value[],
  writeValue: (value: Value, output: KafkaEncoder) => void,
): void {
  if (isFlexible(apiVersion)) {
    output.writeCompactArray(values, writeValue);
  } else {
    output.writeArray(values, writeValue);
  }
}

function readArray<Value>(
  input: KafkaDecoder,
  apiVersion: number,
  readValue: (input: KafkaDecoder) => Value,
): Value[] {
  return isFlexible(apiVersion)
    ? input.readCompactArray(readValue)
    : input.readArray(readValue);
}

function topicIdBytes(topicId: string | undefined, allowZero = false): Uint8Array {
  if (topicId === undefined || (!allowZero && topicId === zeroTopicId)) {
    throw new KafkaProtocolError('Produce v13 requires a Kafka topic ID');
  }
  const bytes = Buffer.from(topicId, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== topicId) {
    throw new KafkaProtocolError('Kafka topic ID must be a 16-byte base64url UUID');
  }
  return bytes;
}

function topicIdString(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString('base64url');
}

function validateRequest(request: KafkaProduceRequest): void {
  if (request.acks !== 0 && request.acks !== 1 && request.acks !== -1) {
    throw new KafkaProtocolError('Produce acks must be 0, 1, or -1');
  }
  if (!Number.isSafeInteger(request.timeoutMs) || request.timeoutMs < 0 ||
    request.timeoutMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('Produce timeout must be a non-negative INT32');
  }
}

export function encodeProduceRequest(
  apiVersion: number,
  request: KafkaProduceRequest,
  maxBytes = 100 * 1024 * 1024,
): Uint8Array {
  validateProduceVersion(apiVersion);
  validateRequest(request);
  const encoder = new KafkaEncoder(maxBytes);
  if (isFlexible(apiVersion)) {
    encoder.writeCompactNullableString(request.transactionalId ?? null);
  } else {
    encoder.writeNullableString(request.transactionalId ?? null);
  }
  encoder.writeInt16(request.acks).writeInt32(request.timeoutMs);
  writeArray(encoder, apiVersion, request.topics, (topic, output) => {
    if (apiVersion >= produceTopicIdsVersion) {
      output.writeRawBytes(topicIdBytes(topic.topicId));
    } else {
      writeString(output, apiVersion, topic.name);
    }
    writeArray(output, apiVersion, topic.partitions, (partition, partitionOutput) => {
      if (!Number.isSafeInteger(partition.partitionIndex) || partition.partitionIndex < 0) {
        throw new KafkaProtocolError('Produce partition must be a non-negative safe integer');
      }
      partitionOutput.writeInt32(partition.partitionIndex);
      const recordSet = partition.recordSet === undefined
        ? encodeRecordBatch(partition.records, maxBytes, partition.batchOptions)
        : partition.recordSet;
      writeNullableBytes(partitionOutput, apiVersion, recordSet);
      if (isFlexible(apiVersion)) {
        partitionOutput.writeTaggedFields();
      }
    });
    if (isFlexible(apiVersion)) {
      output.writeTaggedFields();
    }
  });
  if (isFlexible(apiVersion)) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function encodeProduceRequestV3(
  request: KafkaProduceRequest,
  maxBytes = 100 * 1024 * 1024,
): Uint8Array {
  return encodeProduceRequest(produceApiVersion, request, maxBytes);
}

export function decodeProduceRequest(
  apiVersion: number,
  body: Uint8Array,
  options: {
    /** Return record sets as views of the input buffer. */
    readonly borrowRecordSets?: boolean;
  } = {},
): KafkaProduceRequest {
  validateProduceVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const transactionalId = isFlexible(apiVersion)
    ? decoder.readCompactNullableString()
    : decoder.readNullableString();
  const acks = decoder.readInt16() as KafkaProduceRequest['acks'];
  const timeoutMs = decoder.readInt32();
  const topics = readArray(decoder, apiVersion, (input) => {
    const topicId = apiVersion >= produceTopicIdsVersion
      ? topicIdString(input.readRawBytesView(16))
      : undefined;
    const name = topicId === undefined ? readString(input, apiVersion) : '';
    const partitions = readArray(input, apiVersion, (partition) => {
      const partitionIndex = partition.readInt32();
      const recordSet = readNullableBytes(partition, apiVersion, options.borrowRecordSets === true);
      if (isFlexible(apiVersion)) {
        partition.readTaggedFields();
      }
      return {
        partitionIndex,
        records: [],
        recordSet,
      };
    });
    if (isFlexible(apiVersion)) {
      input.readTaggedFields();
    }
    return { name, partitions, ...(topicId === undefined ? {} : { topicId }) };
  });
  if (isFlexible(apiVersion)) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`Produce v${apiVersion} request`);
  const request = { acks, timeoutMs, transactionalId, topics };
  validateRequest(request);
  const topicIds = new Set<string>();
  const names = new Set<string>();
  for (const topic of topics) {
    if (topic.topicId !== undefined) {
      if (topicIds.has(topic.topicId)) {
        throw new KafkaProtocolError(`Produce request repeats topic ID ${topic.topicId}`);
      }
      topicIds.add(topic.topicId);
    } else {
      if (topic.name.length === 0 || names.has(topic.name)) {
        throw new KafkaProtocolError(`Produce request repeats or omits topic ${topic.name}`);
      }
      names.add(topic.name);
    }
    const partitions = new Set<number>();
    for (const partition of topic.partitions) {
      if (!Number.isSafeInteger(partition.partitionIndex) || partition.partitionIndex < 0 ||
        partitions.has(partition.partitionIndex)) {
        throw new KafkaProtocolError(`Produce request repeats or invalidates partition ${partition.partitionIndex}`);
      }
      partitions.add(partition.partitionIndex);
    }
  }
  return request;
}

export function decodeProduceRequestV3(body: Uint8Array): KafkaProduceRequest {
  return decodeProduceRequest(produceApiVersion, body);
}

export function encodeProduceResponse(
  apiVersion: number,
  response: KafkaProduceResponse,
  maxBytes = 100 * 1024 * 1024,
): Uint8Array {
  validateProduceVersion(apiVersion);
  if (!Number.isSafeInteger(response.throttleTimeMs) || response.throttleTimeMs < 0) {
    throw new KafkaProtocolError('Produce response throttle time must be a non-negative INT32');
  }
  const encoder = new KafkaEncoder(maxBytes);
  writeArray(encoder, apiVersion, response.topics, (topic, output) => {
    if (apiVersion >= produceTopicIdsVersion) {
      output.writeRawBytes(topicIdBytes(topic.topicId, true));
    } else {
      if (topic.name === null) {
        throw new KafkaProtocolError(`Produce v${apiVersion} response requires topic names`);
      }
      writeString(output, apiVersion, topic.name);
    }
    writeArray(output, apiVersion, topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex)
        .writeInt16(partition.errorCode)
        .writeInt64(partition.baseOffset);
      if (apiVersion >= 2) {
        partitionOutput.writeInt64(partition.logAppendTimeMs);
      }
      if (apiVersion >= 5) {
        partitionOutput.writeInt64(partition.logStartOffset ?? -1n);
      }
      const tags = new Map<number, Uint8Array>();
      if (apiVersion >= 8) {
        writeArray(partitionOutput, apiVersion, partition.recordErrors ?? [], (recordError, output) => {
          output.writeInt32(recordError.batchIndex);
          writeNullableString(output, apiVersion, recordError.errorMessage);
          if (isFlexible(apiVersion)) {
            output.writeTaggedFields();
          }
        });
        writeNullableString(partitionOutput, apiVersion, partition.errorMessage ?? null);
      }
      if (apiVersion >= 10 && partition.currentLeader !== undefined) {
        tags.set(0, new KafkaEncoder().writeInt32(partition.currentLeader.leaderId)
          .writeInt32(partition.currentLeader.leaderEpoch)
          .writeTaggedFields()
          .toUint8Array());
      }
      if (isFlexible(apiVersion)) {
        partitionOutput.writeTaggedFields(tags);
      }
    });
    if (isFlexible(apiVersion)) {
      output.writeTaggedFields();
    }
  });
  if (apiVersion >= 1) {
    encoder.writeInt32(response.throttleTimeMs);
  }
  if (isFlexible(apiVersion)) {
    const tags = new Map<number, Uint8Array>();
    if (apiVersion >= 10 && response.nodeEndpoints !== undefined) {
      const endpoints = new KafkaEncoder(maxBytes);
      writeArray(endpoints, apiVersion, response.nodeEndpoints, (endpoint, output) => {
        output.writeInt32(endpoint.nodeId)
          .writeCompactString(endpoint.host)
          .writeInt32(endpoint.port)
          .writeCompactNullableString(endpoint.rack ?? null)
          .writeTaggedFields();
      });
      tags.set(0, endpoints.toUint8Array());
    }
    encoder.writeTaggedFields(tags);
  }
  return encoder.toUint8Array();
}

export function decodeProduceResponse(apiVersion: number, body: Uint8Array): KafkaProduceResponse {
  validateProduceVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const topics = readArray(decoder, apiVersion, (input) => {
    const topicId = apiVersion >= produceTopicIdsVersion
      ? topicIdString(input.readRawBytesView(16))
      : undefined;
    const name = topicId === undefined ? readString(input, apiVersion) : null;
    const partitions = readArray(input, apiVersion, (partition) => {
      const partitionIndex = partition.readInt32();
      const errorCode = partition.readInt16();
      const baseOffset = partition.readInt64();
      const logAppendTimeMs = apiVersion >= 2 ? partition.readInt64() : -1n;
      const logStartOffset = apiVersion >= 5 ? partition.readInt64() : undefined;
      const recordErrors = apiVersion >= 8
        ? readArray(partition, apiVersion, (recordError) => {
          const value = {
            batchIndex: recordError.readInt32(),
            errorMessage: readNullableString(recordError, apiVersion),
          };
          if (isFlexible(apiVersion)) {
            recordError.readTaggedFields();
          }
          return value;
        })
        : undefined;
      const errorMessage = apiVersion >= 8 ? readNullableString(partition, apiVersion) : undefined;
      let currentLeader: KafkaProduceCurrentLeader | undefined;
      if (isFlexible(apiVersion)) {
        const tags = partition.readTaggedFields();
        const currentLeaderBytes = tags.get(0);
        if (currentLeaderBytes !== undefined) {
          const leaderDecoder = new KafkaDecoder(currentLeaderBytes);
          currentLeader = {
            leaderId: leaderDecoder.readInt32(),
            leaderEpoch: leaderDecoder.readInt32(),
          };
          leaderDecoder.readTaggedFields();
          leaderDecoder.expectEnd('Produce current leader tag');
        }
      }
      return {
        partitionIndex,
        errorCode,
        baseOffset,
        logAppendTimeMs,
        ...(logStartOffset === undefined ? {} : { logStartOffset }),
        ...(recordErrors === undefined ? {} : { recordErrors }),
        ...(errorMessage === undefined ? {} : { errorMessage }),
        ...(currentLeader === undefined ? {} : { currentLeader }),
      };
    });
    if (isFlexible(apiVersion)) {
      input.readTaggedFields();
    }
    return { name, partitions, ...(topicId === undefined ? {} : { topicId }) };
  });
  const throttleTimeMs = apiVersion >= 1 ? decoder.readInt32() : 0;
  let nodeEndpoints: KafkaProduceNodeEndpoint[] | undefined;
  if (isFlexible(apiVersion)) {
    const tags = decoder.readTaggedFields();
    const endpointsBytes = tags.get(0);
    if (endpointsBytes !== undefined) {
      const endpointsDecoder = new KafkaDecoder(endpointsBytes);
      nodeEndpoints = readArray(endpointsDecoder, apiVersion, (input) => {
        const endpoint = {
          nodeId: input.readInt32(),
          host: input.readCompactString(),
          port: input.readInt32(),
          rack: input.readCompactNullableString(),
        };
        input.readTaggedFields();
        return endpoint;
      });
      endpointsDecoder.expectEnd('Produce node endpoints tag');
    }
  }
  decoder.expectEnd(`Produce v${apiVersion} response`);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError(`Produce v${apiVersion} response has a negative throttle time`);
  }
  const topicKeys = new Set<string>();
  for (const topic of topics) {
    const key = topic.topicId === undefined ? `name:${topic.name ?? ''}` : `id:${topic.topicId}`;
    if ((topic.name === null && topic.topicId === undefined) || topicKeys.has(key)) {
      throw new KafkaProtocolError(`Produce v${apiVersion} response repeats or omits a topic`);
    }
    topicKeys.add(key);
    const partitions = new Set<number>();
    for (const partition of topic.partitions) {
      if (!Number.isSafeInteger(partition.partitionIndex) || partition.partitionIndex < 0 ||
        partitions.has(partition.partitionIndex)) {
        throw new KafkaProtocolError(`Produce response repeats or invalidates partition ${partition.partitionIndex}`);
      }
      partitions.add(partition.partitionIndex);
      if (partition.recordErrors?.some(({ batchIndex }) =>
        !Number.isSafeInteger(batchIndex) || batchIndex < 0)) {
        throw new KafkaProtocolError('Produce response has an invalid record error batch index');
      }
    }
  }
  if (nodeEndpoints !== undefined) {
    const nodeIds = new Set<number>();
    for (const endpoint of nodeEndpoints) {
      if (endpoint.nodeId < 0 || endpoint.host.length === 0 || endpoint.port < 1 || endpoint.port > 65535 ||
        nodeIds.has(endpoint.nodeId)) {
        throw new KafkaProtocolError('Produce response has an invalid or repeated node endpoint');
      }
      nodeIds.add(endpoint.nodeId);
    }
  }
  return { topics, throttleTimeMs, ...(nodeEndpoints === undefined ? {} : { nodeEndpoints }) };
}

export function encodeProduceResponseV3(
  topics: readonly KafkaProduceTopicResponse[],
): Uint8Array {
  return encodeProduceResponse(produceApiVersion, { topics, throttleTimeMs: 0 });
}

export function decodeProduceResponseV3(body: Uint8Array): KafkaProduceResponse {
  return decodeProduceResponse(produceApiVersion, body);
}
