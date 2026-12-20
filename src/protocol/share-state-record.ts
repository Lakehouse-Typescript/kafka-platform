import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';

export interface KafkaShareStateKey {
  readonly type: 'snapshot' | 'update';
  readonly groupId: string;
  readonly topicId: string;
  readonly partition: number;
}

export interface KafkaShareStateBatch {
  readonly firstOffset: bigint;
  readonly lastOffset: bigint;
  readonly deliveryState: 0 | 2 | 3 | 4;
  readonly deliveryCount: number;
}

export interface KafkaShareSnapshotValue {
  readonly snapshotEpoch: number;
  readonly stateEpoch: number;
  readonly leaderEpoch: number;
  readonly startOffset: bigint;
  readonly deliveryCompleteCount: number;
  readonly createTimestamp: bigint;
  readonly writeTimestamp: bigint;
  readonly stateBatches: readonly KafkaShareStateBatch[];
}

export interface KafkaShareUpdateValue {
  readonly snapshotEpoch: number;
  readonly leaderEpoch: number;
  readonly startOffset: bigint;
  readonly deliveryCompleteCount: number;
  readonly stateBatches: readonly KafkaShareStateBatch[];
}

export type KafkaShareStateValue = KafkaShareSnapshotValue | KafkaShareUpdateValue;

export interface KafkaDecodedShareStateRecord {
  readonly key: KafkaShareStateKey;
  readonly value: KafkaShareStateValue | null;
}

const recordTypeByKey = { snapshot: 0, update: 1 } as const;

export function encodeKafkaShareStateKey(key: KafkaShareStateKey): Uint8Array {
  if (key.groupId.trim().length === 0 || !Number.isSafeInteger(key.partition) || key.partition < 0 ||
    key.partition > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka share state key contains an invalid group or partition');
  }
  return new KafkaEncoder().writeInt16(recordTypeByKey[key.type])
    .writeString(key.groupId)
    .writeRawBytes(encodeKafkaUuid(key.topicId, 'Kafka share state topic ID'))
    .writeInt32(key.partition)
    .toUint8Array();
}

export function decodeKafkaShareStateKey(bytes: Uint8Array): KafkaShareStateKey {
  const decoder = new KafkaDecoder(bytes);
  const recordType = decoder.readInt16();
  const groupId = decoder.readString();
  const topicId = decodeKafkaUuid(decoder.readRawBytesView(16), 'Kafka share state topic ID');
  const partition = decoder.readInt32();
  decoder.expectEnd('Kafka share state key');
  if ((recordType !== recordTypeByKey.snapshot && recordType !== recordTypeByKey.update) ||
    groupId.trim().length === 0 || partition < 0) {
    throw new KafkaProtocolError('Kafka share state key contains an invalid record type or identifier');
  }
  return { type: recordType === recordTypeByKey.snapshot ? 'snapshot' : 'update', groupId, topicId, partition };
}

export function encodeKafkaShareStateValue(
  type: KafkaShareStateKey['type'],
  value: KafkaShareStateValue,
): Uint8Array {
  const encoder = new KafkaEncoder().writeInt16(0);
  writeInt32(value.snapshotEpoch, 'Kafka share snapshot epoch');
  if (type === 'snapshot') {
    if (!('stateEpoch' in value)) {
      throw new KafkaProtocolError('Kafka share snapshot value is missing its state epoch');
    }
    encoder.writeInt32(value.snapshotEpoch)
      .writeInt32(value.stateEpoch)
      .writeInt32(value.leaderEpoch)
      .writeInt64(value.startOffset)
      .writeInt64(value.createTimestamp)
      .writeInt64(value.writeTimestamp);
  } else {
    if ('stateEpoch' in value) {
      throw new KafkaProtocolError('Kafka share update value contains snapshot-only fields');
    }
    encoder.writeInt32(value.snapshotEpoch)
      .writeInt32(value.leaderEpoch)
      .writeInt64(value.startOffset);
  }
  writeStateBatches(encoder, value.stateBatches);
  return encoder.writeTaggedFields(encodeDeliveryCompleteCount(value.deliveryCompleteCount)).toUint8Array();
}

export function decodeKafkaShareStateValue(
  type: KafkaShareStateKey['type'],
  bytes: Uint8Array,
): KafkaShareStateValue {
  const decoder = new KafkaDecoder(bytes);
  const version = decoder.readInt16();
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka share ${type} value version ${version} is not supported`);
  }
  const snapshotEpoch = decoder.readInt32();
  if (type === 'snapshot') {
    const stateEpoch = decoder.readInt32();
    const leaderEpoch = decoder.readInt32();
    const startOffset = decoder.readInt64();
    const createTimestamp = decoder.readInt64();
    const writeTimestamp = decoder.readInt64();
    const stateBatches = readStateBatches(decoder);
    const deliveryCompleteCount = readDeliveryCompleteCount(decoder);
    decoder.expectEnd('Kafka share snapshot value');
    return {
      snapshotEpoch,
      stateEpoch,
      leaderEpoch,
      startOffset,
      deliveryCompleteCount,
      createTimestamp,
      writeTimestamp,
      stateBatches,
    };
  }
  const leaderEpoch = decoder.readInt32();
  const startOffset = decoder.readInt64();
  const stateBatches = readStateBatches(decoder);
  const deliveryCompleteCount = readDeliveryCompleteCount(decoder);
  decoder.expectEnd('Kafka share update value');
  return { snapshotEpoch, leaderEpoch, startOffset, deliveryCompleteCount, stateBatches };
}

export function decodeKafkaShareStateRecord(
  keyBytes: Uint8Array,
  valueBytes: Uint8Array | null,
): KafkaDecodedShareStateRecord {
  const key = decodeKafkaShareStateKey(keyBytes);
  if (valueBytes === null) {
    if (key.type !== 'snapshot') {
      throw new KafkaProtocolError('Kafka share update record cannot be a tombstone');
    }
    return { key, value: null };
  }
  return { key, value: decodeKafkaShareStateValue(key.type, valueBytes) };
}

function writeStateBatches(encoder: KafkaEncoder, batches: readonly KafkaShareStateBatch[]): void {
  encoder.writeCompactArray(batches, (batch, output) => {
    if (batch.firstOffset < 0n || batch.lastOffset < batch.firstOffset ||
      ![0, 2, 3, 4].includes(batch.deliveryState) || !Number.isInteger(batch.deliveryCount) ||
      batch.deliveryCount < 0 || batch.deliveryCount > 0x7fff) {
      throw new KafkaProtocolError('Kafka share state batch contains invalid offsets or delivery state');
    }
    output.writeInt64(batch.firstOffset)
      .writeInt64(batch.lastOffset)
      .writeInt8(batch.deliveryState)
      .writeInt16(batch.deliveryCount)
      .writeTaggedFields();
  });
}

function readStateBatches(decoder: KafkaDecoder): KafkaShareStateBatch[] {
  const batches = decoder.readCompactArray((input) => {
    const batch = {
      firstOffset: input.readInt64(),
      lastOffset: input.readInt64(),
      deliveryState: input.readInt8(),
      deliveryCount: input.readInt16(),
    };
    input.readTaggedFields();
    if (batch.firstOffset < 0n || batch.lastOffset < batch.firstOffset ||
      ![0, 2, 3, 4].includes(batch.deliveryState) || batch.deliveryCount < 0) {
      throw new KafkaProtocolError('Kafka share state batch contains invalid offsets or delivery state');
    }
    return batch as KafkaShareStateBatch;
  }, true);
  if (batches === null) {
    throw new KafkaProtocolError('Kafka share state batches are null');
  }
  return batches;
}

function encodeDeliveryCompleteCount(value: number): Map<number, Uint8Array> {
  if (!Number.isInteger(value) || value < -1 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka share delivery complete count is outside its valid range');
  }
  return value === -1
    ? new Map()
    : new Map([[0, new KafkaEncoder().writeInt32(value).toUint8Array()]]);
}

function readDeliveryCompleteCount(decoder: KafkaDecoder): number {
  const tag = decoder.readTaggedFields().get(0);
  if (tag === undefined) {
    return -1;
  }
  const tagDecoder = new KafkaDecoder(tag);
  const value = tagDecoder.readInt32();
  tagDecoder.expectEnd('Kafka share delivery complete count tag');
  if (value < -1) {
    throw new KafkaProtocolError('Kafka share delivery complete count is outside its valid range');
  }
  return value;
}

function writeInt32(value: number, label: string): void {
  if (!Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${label} is outside the INT32 range`);
  }
}
