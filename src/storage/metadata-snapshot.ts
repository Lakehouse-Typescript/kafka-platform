import { constants as bufferConstants } from 'node:buffer';
import { open, type FileHandle } from 'node:fs/promises';
import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from '../protocol/codec.js';
import { decodeKafkaMetadataRecord, encodeKafkaMetadataRecord, type KafkaMetadataRecord } from '../protocol/metadata-record.js';
import { decodeRecordSetWithPosition, type KafkaDecodedRecord } from '../protocol/record-batch.js';
import { encodeRecordBatch, type KafkaProduceMessage } from '../protocol/produce.js';
import { kafka44SnapshotFeatureLevels } from '../protocol/features.js';
import {
  decodeKafkaVotersRecord,
  encodeKafkaControlRecordKey,
  encodeKafkaVotersRecord,
  validateKafkaBootstrapVoters,
  type KafkaBootstrapVoter,
} from './bootstrap-snapshot.js';

const snapshotHeaderRecordType = 3;
const snapshotFooterRecordType = 4;
const kraftVersionRecordType = 5;
const kraftVotersRecordType = 6;
const featureLevelRecordType = 12;
const metadataFrameVersion = 1;
const maxRaftSnapshotBatchBytes = 8 * 1024 * 1024;
const maxMetadataSnapshotBatchBytes = 100 * 1024 * 1024;
const featureLevels44 = kafka44SnapshotFeatureLevels;

export interface KafkaMetadataSnapshot {
  readonly lastContainedLogTimestamp: bigint;
  readonly leaderEpoch: number;
  readonly kraftVersion: number;
  readonly controllerVoters: readonly KafkaBootstrapVoter[];
  readonly featureLevels: ReadonlyMap<string, number>;
  readonly records: readonly KafkaMetadataRecord[];
}

export interface KafkaMetadataSnapshotOptions {
  readonly controllerVoters: readonly KafkaBootstrapVoter[];
  readonly kraftVersion?: number;
  readonly records: Iterable<KafkaMetadataRecord>;
  readonly featureLevels?: ReadonlyMap<string, number>;
  readonly leaderEpoch: number;
  readonly lastContainedLogTimestamp: number;
  readonly maxBatchBytes: number;
}

export function encodeKafkaMetadataSnapshot(options: KafkaMetadataSnapshotOptions): Uint8Array {
  const batches: Uint8Array[] = [];
  let totalBytes = 0;
  for (const batch of encodeKafkaMetadataSnapshotBatches(options)) {
    totalBytes += batch.byteLength;
    if (!Number.isSafeInteger(totalBytes) || totalBytes > bufferConstants.MAX_LENGTH) {
      throw new KafkaProtocolError('Kafka metadata snapshot exceeds the supported single-buffer size');
    }
    batches.push(batch);
  }
  const bytes = new Uint8Array(totalBytes);
  let position = 0;
  for (const batch of batches) {
    bytes.set(batch, position);
    position += batch.byteLength;
  }
  return bytes;
}

export function* encodeKafkaMetadataSnapshotBatches(
  options: KafkaMetadataSnapshotOptions,
): Generator<Uint8Array> {
  validateOptions(options);
  const kraftVersion = options.kraftVersion ?? 1;
  if (kraftVersion === 1) {
    validateKafkaBootstrapVoters(options.controllerVoters);
  } else if (kraftVersion !== 0) {
    throw new KafkaProtocolError(`Kafka metadata snapshot uses unsupported KRaft version ${kraftVersion}`);
  }
  const maxBatchBytes = Math.min(options.maxBatchBytes, maxRaftSnapshotBatchBytes);

  const controlRecords: KafkaProduceMessage[] = [
    {
      key: encodeKafkaControlRecordKey(snapshotHeaderRecordType),
      value: new KafkaEncoder()
        .writeInt16(0)
        .writeInt64(BigInt(options.lastContainedLogTimestamp))
        .writeTaggedFields()
        .toUint8Array(),
    },
    {
      key: encodeKafkaControlRecordKey(kraftVersionRecordType),
      value: new KafkaEncoder()
        .writeInt16(0)
        .writeInt16(kraftVersion)
        .writeTaggedFields()
        .toUint8Array(),
    },
    ...(kraftVersion === 1 ? [{
      key: encodeKafkaControlRecordKey(kraftVotersRecordType),
      value: encodeKafkaVotersRecord(options.controllerVoters),
    }] : []),
  ];
  const featureLevels = options.featureLevels ?? new Map(featureLevels44);
  if ((featureLevels.get('metadata.version') ?? 0) < 1) {
    throw new KafkaProtocolError('Kafka metadata snapshot must contain a finalized metadata.version');
  }
  const featureRecords = [...featureLevels]
    .filter(([name, featureLevel]) => name !== 'kraft.version' && featureLevel > 0)
    .map(([name, featureLevel]) => {
      if (name.length === 0 || !Number.isInteger(featureLevel) || featureLevel > 0x7fff) {
        throw new KafkaProtocolError('Kafka metadata snapshot contains an invalid feature level');
      }
      return { key: null, value: encodeFeatureLevelRecord(name, featureLevel) };
    });
  const footer: KafkaProduceMessage = {
    key: encodeKafkaControlRecordKey(snapshotFooterRecordType),
    value: new KafkaEncoder().writeInt16(0).writeTaggedFields().toUint8Array(),
  };

  let nextOffset = 0n;
  const controlBatch = encodeRecordBatch(controlRecords, maxBatchBytes, {
    partitionLeaderEpoch: options.leaderEpoch,
    baseOffset: nextOffset,
    baseTimestamp: options.lastContainedLogTimestamp,
    isControlBatch: true,
  });
  yield controlBatch;
  nextOffset += BigInt(controlRecords.length);

  const featureBatch = encodeRecordBatch(featureRecords, maxBatchBytes, {
    partitionLeaderEpoch: options.leaderEpoch,
    baseOffset: nextOffset,
    baseTimestamp: options.lastContainedLogTimestamp,
  });
  yield featureBatch;
  nextOffset += BigInt(featureRecords.length);

  const records = options.records[Symbol.iterator]();
  const pendingRecords: KafkaMetadataRecord[] = [];
  let recordsComplete = false;
  try {
    while (!recordsComplete || pendingRecords.length > 0) {
      while (!recordsComplete && pendingRecords.length < 128) {
        const next = records.next();
        if (next.done) {
          recordsComplete = true;
        } else {
          pendingRecords.push(next.value);
        }
      }
      if (pendingRecords.length === 0) {
        break;
      }
      const encoded = encodeMetadataRecordBatch(
        pendingRecords,
        maxBatchBytes,
        options.leaderEpoch,
        options.lastContainedLogTimestamp,
        nextOffset,
      );
      yield encoded.batch;
      nextOffset += BigInt(encoded.recordCount);
      pendingRecords.splice(0, encoded.recordCount);
    }
  } finally {
    if (!recordsComplete) {
      records.return?.();
    }
  }

  yield encodeRecordBatch([footer], maxBatchBytes, {
    partitionLeaderEpoch: options.leaderEpoch,
    baseOffset: nextOffset,
    baseTimestamp: options.lastContainedLogTimestamp,
    isControlBatch: true,
  });
}

function encodeMetadataRecordBatch(
  records: readonly KafkaMetadataRecord[],
  maxBatchBytes: number,
  leaderEpoch: number,
  timestamp: number,
  baseOffset: bigint,
): { readonly batch: Uint8Array; readonly recordCount: number } {
  let recordCount = records.length;
  while (true) {
    try {
      const messages = records.slice(0, recordCount).map((record) => ({
        key: null,
        value: encodeKafkaMetadataRecord(record),
      }));
      return {
        batch: encodeRecordBatch(messages, maxBatchBytes, {
          partitionLeaderEpoch: leaderEpoch,
          baseOffset,
          baseTimestamp: timestamp,
        }),
        recordCount,
      };
    } catch (cause) {
      if (recordCount === 1) {
        throw cause;
      }
      recordCount = Math.max(1, Math.floor(recordCount / 2));
    }
  }
}

export function decodeKafkaMetadataSnapshot(bytes: Uint8Array): KafkaMetadataSnapshot {
  const decoder = new KafkaMetadataSnapshotDecoder();
  let position = 0;
  while (position < bytes.byteLength) {
    const batchLength = readSnapshotBatchLength(bytes, position, bytes.byteLength - position);
    decoder.appendBatch(bytes.subarray(position, position + batchLength));
    position += batchLength;
  }
  return decoder.finish();
}

export async function decodeKafkaMetadataSnapshotFile(path: string): Promise<{
  readonly snapshot: KafkaMetadataSnapshot;
  readonly sizeBytes: bigint;
}> {
  let file: FileHandle | undefined;
  try {
    file = await open(path, 'r');
    const { size } = await file.stat();
    if (!Number.isSafeInteger(size) || size < 1) {
      throw new KafkaProtocolError('Kafka metadata snapshot file has an invalid size');
    }
    const decoder = new KafkaMetadataSnapshotDecoder();
    const header = Buffer.alloc(12);
    let position = 0;
    while (position < size) {
      const remaining = size - position;
      if (remaining < header.byteLength) {
        throw new KafkaProtocolError('Kafka metadata snapshot file ends with an incomplete batch header');
      }
      await readSnapshotFileRange(file, header, 0, header.byteLength, position);
      const batchLength = readSnapshotBatchLength(header, 0, remaining);
      const batch = Buffer.allocUnsafe(batchLength);
      header.copy(batch, 0);
      await readSnapshotFileRange(file, batch, header.byteLength, batchLength - header.byteLength,
        position + header.byteLength);
      decoder.appendBatch(batch);
      position += batchLength;
    }
    return { snapshot: decoder.finish(), sizeBytes: BigInt(size) };
  } catch (cause) {
    if (cause instanceof KafkaProtocolError) {
      throw cause;
    }
    throw new KafkaProtocolError(`Kafka metadata snapshot at ${path} could not be decoded`, { cause });
  } finally {
    await file?.close();
  }
}

export class KafkaMetadataSnapshotDecoder {
  private nextOffset = 0n;
  private leaderEpochValue: number | undefined;
  private lastContainedLogTimestampValue: bigint | undefined;
  private kraftVersionValue: number | undefined;
  private controllerVotersValue: readonly KafkaBootstrapVoter[] | undefined;
  private readonly featureLevelsValue = new Map<string, number>();
  private readonly metadataRecordsValue: KafkaMetadataRecord[] = [];
  private recordIndex = 0;
  private footerSeen = false;
  private metadataRecordsStarted = false;

  appendBatch(bytes: Uint8Array): void {
    if (bytes.byteLength > maxMetadataSnapshotBatchBytes) {
      throw new KafkaProtocolError('Kafka metadata snapshot batch exceeds the supported size');
    }
    const decoded = decodeRecordSetWithPosition(bytes, { includeControlRecords: true });
    const batch = decoded.batches[0];
    if (decoded.batches.length !== 1 || !batch || decoded.records.length === 0 ||
      batch.baseOffset !== this.nextOffset || batch.leaderEpoch < 0 ||
      (this.leaderEpochValue !== undefined && batch.leaderEpoch !== this.leaderEpochValue)) {
      throw new KafkaProtocolError('Kafka metadata snapshot has an invalid batch sequence or leader epoch');
    }
    this.leaderEpochValue = batch.leaderEpoch;
    for (const record of decoded.records) {
      if (this.footerSeen || record.offset !== this.nextOffset) {
        throw new KafkaProtocolError('Kafka metadata snapshot has a non-contiguous record sequence');
      }
      this.processRecord(record);
      this.nextOffset += 1n;
    }
    if (decoded.nextOffset !== this.nextOffset) {
      throw new KafkaProtocolError('Kafka metadata snapshot has an invalid record count or offset range');
    }
  }

  finish(): KafkaMetadataSnapshot {
    const minimumRecordCount = this.kraftVersionValue === 0 ? 4 : 5;
    if (this.recordIndex < minimumRecordCount || !this.featureLevelsValue.has('metadata.version') || !this.footerSeen ||
      this.leaderEpochValue === undefined ||
      this.lastContainedLogTimestampValue === undefined || this.kraftVersionValue === undefined ||
      this.controllerVotersValue === undefined) {
      throw new KafkaProtocolError('Kafka metadata snapshot is missing required KRaft records or its footer');
    }
    return {
      lastContainedLogTimestamp: this.lastContainedLogTimestampValue,
      leaderEpoch: this.leaderEpochValue,
      kraftVersion: this.kraftVersionValue,
      controllerVoters: this.controllerVotersValue,
      featureLevels: this.featureLevelsValue,
      records: this.metadataRecordsValue,
    };
  }

  private processRecord(record: KafkaDecodedRecord): void {
    if (this.recordIndex === 0) {
      if (!record.isControlBatch || controlRecordType(record) !== snapshotHeaderRecordType) {
        throw new KafkaProtocolError('Kafka metadata snapshot is missing its KRaft header');
      }
      this.lastContainedLogTimestampValue = decodeSnapshotHeader(record.value);
    } else if (this.recordIndex === 1) {
      if (!record.isControlBatch || controlRecordType(record) !== kraftVersionRecordType) {
        throw new KafkaProtocolError('Kafka metadata snapshot is missing its KRaft version');
      }
      this.kraftVersionValue = decodeKRaftVersionRecord(record.value);
      if (this.kraftVersionValue !== 0 && this.kraftVersionValue !== 1) {
        throw new KafkaProtocolError(`Kafka metadata snapshot uses unsupported KRaft version ${this.kraftVersionValue}`);
      }
      if (this.kraftVersionValue === 0) {
        this.controllerVotersValue = [];
      }
    } else if (this.kraftVersionValue === 1 && this.recordIndex === 2) {
      if (!record.isControlBatch || controlRecordType(record) !== kraftVotersRecordType) {
        throw new KafkaProtocolError('Kafka metadata snapshot is missing its voter state');
      }
      this.controllerVotersValue = decodeKafkaVotersRecord(record.value);
      validateKafkaBootstrapVoters(this.controllerVotersValue);
    } else if (record.isControlBatch) {
      if (controlRecordType(record) !== snapshotFooterRecordType) {
        throw new KafkaProtocolError('Kafka metadata snapshot contains an unexpected control record');
      }
      decodeSnapshotFooter(record.value);
      this.footerSeen = true;
    } else {
      if (record.key !== null || record.value === null) {
        throw new KafkaProtocolError('Kafka metadata snapshot has an invalid metadata record');
      }
      if (isFeatureLevelRecord(record.value)) {
        if (this.metadataRecordsStarted) {
          throw new KafkaProtocolError('Kafka metadata snapshot has a feature level after metadata records');
        }
        const feature = decodeFeatureLevelRecord(record.value);
        if (feature.name === 'kraft.version' || feature.name.length === 0 || feature.featureLevel < 1 ||
          this.featureLevelsValue.has(feature.name)) {
          throw new KafkaProtocolError('Kafka metadata snapshot contains an invalid or repeated feature level');
        }
        this.featureLevelsValue.set(feature.name, feature.featureLevel);
      } else {
        this.metadataRecordsStarted = true;
        const metadataRecord = decodeKafkaMetadataRecord(record.value);
        if (metadataRecord.type === 'feature-level') {
          throw new KafkaProtocolError('Kafka metadata snapshot feature levels must precede metadata records');
        }
        this.metadataRecordsValue.push(metadataRecord);
      }
    }
    this.recordIndex += 1;
  }
}

function readSnapshotBatchLength(bytes: Uint8Array, position: number, remaining: number): number {
  if (remaining < 12 || position < 0 || position + 12 > bytes.byteLength) {
    throw new KafkaProtocolError('Kafka metadata snapshot ends with an incomplete batch header');
  }
  const batchLength = new DataView(bytes.buffer, bytes.byteOffset + position + 8, 4).getInt32(0, false);
  const totalLength = 12 + batchLength;
  if (batchLength < 49 || totalLength > maxMetadataSnapshotBatchBytes || totalLength > remaining) {
    throw new KafkaProtocolError('Kafka metadata snapshot has an invalid batch length');
  }
  return totalLength;
}

async function readSnapshotFileRange(
  file: FileHandle,
  target: Buffer,
  targetOffset: number,
  length: number,
  position: number,
): Promise<void> {
  let bytesRead = 0;
  while (bytesRead < length) {
    const result = await file.read(target, targetOffset + bytesRead, length - bytesRead, position + bytesRead);
    if (result.bytesRead === 0) {
      throw new KafkaProtocolError('Kafka metadata snapshot file ended before the next batch was complete');
    }
    bytesRead += result.bytesRead;
  }
}

function encodeFeatureLevelRecord(name: string, featureLevel: number): Uint8Array {
  return new KafkaEncoder()
    .writeUnsignedVarInt(metadataFrameVersion)
    .writeUnsignedVarInt(featureLevelRecordType)
    .writeUnsignedVarInt(0)
    .writeCompactString(name)
    .writeInt16(featureLevel)
    .writeTaggedFields()
    .toUint8Array();
}

function decodeFeatureLevelRecord(value: Uint8Array): { readonly name: string; readonly featureLevel: number } {
  const decoder = new KafkaDecoder(value);
  if (decoder.readUnsignedVarInt() !== metadataFrameVersion ||
    decoder.readUnsignedVarInt() !== featureLevelRecordType ||
    decoder.readUnsignedVarInt() !== 0) {
    throw new KafkaProtocolError('Kafka metadata snapshot contains an unsupported metadata record');
  }
  const name = decoder.readCompactString();
  const featureLevel = decoder.readInt16();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka FeatureLevelRecord');
  return { name, featureLevel };
}

function isFeatureLevelRecord(value: Uint8Array): boolean {
  const decoder = new KafkaDecoder(value);
  return decoder.readUnsignedVarInt() === metadataFrameVersion &&
    decoder.readUnsignedVarInt() === featureLevelRecordType;
}

function decodeSnapshotHeader(value: Uint8Array | null): bigint {
  const decoder = new KafkaDecoder(requireControlValue(value, 'SnapshotHeaderRecord'));
  if (decoder.readInt16() !== 0) {
    throw new KafkaProtocolError('Kafka metadata snapshot has an unsupported header version');
  }
  const timestamp = decoder.readInt64();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka SnapshotHeaderRecord');
  if (timestamp < 0n) {
    throw new KafkaProtocolError('Kafka metadata snapshot has an invalid header timestamp');
  }
  return timestamp;
}

function decodeKRaftVersionRecord(value: Uint8Array | null): number {
  const decoder = new KafkaDecoder(requireControlValue(value, 'KRaftVersionRecord'));
  if (decoder.readInt16() !== 0) {
    throw new KafkaProtocolError('Kafka metadata snapshot has an unsupported KRaftVersionRecord version');
  }
  const decodedVersion = decoder.readInt16();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka KRaftVersionRecord');
  return decodedVersion;
}

function decodeSnapshotFooter(value: Uint8Array | null): void {
  const decoder = new KafkaDecoder(requireControlValue(value, 'SnapshotFooterRecord'));
  if (decoder.readInt16() !== 0) {
    throw new KafkaProtocolError('Kafka metadata snapshot has an unsupported footer version');
  }
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka SnapshotFooterRecord');
}

function controlRecordType(record: KafkaDecodedRecord): number {
  if (record.key === null || record.value === null) {
    throw new KafkaProtocolError('Kafka metadata snapshot control records must have keys and values');
  }
  const key = new KafkaDecoder(record.key);
  if (key.readInt16() !== 0) {
    throw new KafkaProtocolError('Kafka metadata snapshot uses an unsupported control record key version');
  }
  const type = key.readInt16();
  key.expectEnd('Kafka control record key');
  return type;
}

function requireControlValue(value: Uint8Array | null, label: string): Uint8Array {
  if (value === null) {
    throw new KafkaProtocolError(`Kafka metadata snapshot has a null ${label} value`);
  }
  return value;
}

function validateOptions(options: KafkaMetadataSnapshotOptions): void {
  if (!Number.isSafeInteger(options.leaderEpoch) || options.leaderEpoch < 0 || options.leaderEpoch > 0x7fff_ffff ||
    !Number.isSafeInteger(options.lastContainedLogTimestamp) || options.lastContainedLogTimestamp < 0 ||
    !Number.isSafeInteger(options.maxBatchBytes) || options.maxBatchBytes < 61 ||
    options.maxBatchBytes > 0x7fff_ffff ||
    typeof options.records?.[Symbol.iterator] !== 'function') {
    throw new KafkaProtocolError('Kafka metadata snapshot options are invalid');
  }
}
