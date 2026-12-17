import { KafkaProtocolError } from '../errors.js';
import { kafkaStreamsLongSerde, type KafkaStreamsSerde } from './serde.js';

export type KafkaStreamsTaggedForeignKey<Key> =
  | { readonly kind: 'null' }
  | { readonly kind: 'value'; readonly value: Key };

export interface KafkaStreamsForeignKeyJoinRow<Key, Value> {
  readonly key: Key;
  readonly value: Value;
}

export interface KafkaStreamsForeignKeyRevision<Value> {
  readonly revision: bigint;
  readonly value: Value | null;
}

export function kafkaStreamsForeignKeyRevisionSerde<Value>(
  valueSerde: KafkaStreamsSerde<Value>,
): KafkaStreamsSerde<KafkaStreamsForeignKeyRevision<Value>> {
  return {
    serialize(revised) {
      if (revised === null) {
        return null;
      }
      if (revised.revision <= 0n) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join revision must be positive');
      }
      const revision = serializeRequired(kafkaStreamsLongSerde, revised.revision, 'revision');
      const value = revised.value === null ? null : serializeRequired(valueSerde, revised.value, 'revision value');
      return serializePair(revision, value);
    },
    deserialize(bytes) {
      if (bytes === null) {
        return null;
      }
      const [revisionBytes, valueBytes] = deserializePair(bytes);
      const revision = kafkaStreamsLongSerde.deserialize(revisionBytes);
      const value = valueBytes === null ? null : valueSerde.deserialize(valueBytes);
      if (revision === null || revision <= 0n || (valueBytes !== null && value === null)) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join revision is invalid');
      }
      return { revision, value };
    },
  };
}

export function kafkaStreamsForeignKeyJoinRowSerde<Key, Value>(
  keySerde: KafkaStreamsSerde<Key>,
  valueSerde: KafkaStreamsSerde<Value>,
): KafkaStreamsSerde<KafkaStreamsForeignKeyJoinRow<Key, Value>> {
  return {
    serialize(row) {
      if (row === null) {
        return null;
      }
      if (row.key === null || row.key === undefined || row.value === null || row.value === undefined) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join row must have a key and value');
      }
      return serializePair(
        serializeRequired(keySerde, row.key, 'row key'),
        serializeRequired(valueSerde, row.value, 'row value'),
      );
    },
    deserialize(bytes) {
      if (bytes === null) {
        return null;
      }
      const [keyBytes, valueBytes] = deserializePair(bytes);
      if (valueBytes === null) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join row has no value bytes');
      }
      const key = keySerde.deserialize(keyBytes);
      const value = valueSerde.deserialize(valueBytes);
      if (key === null || key === undefined || value === null || value === undefined) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join row decoded a null key or value');
      }
      return { key, value };
    },
  };
}

export type KafkaStreamsForeignKeyJoinIndex<Key, Value> = Map<
  string,
  KafkaStreamsForeignKeyJoinRow<Key, Value>
>;

export interface KafkaStreamsForeignKeyJoinValue<Key, LeftValue, RightValue> {
  readonly rows: KafkaStreamsForeignKeyJoinIndex<Key, LeftValue>;
  readonly rightValue: RightValue | null;
}

const maximumLength = 0x7fff_ffff;

function serializePair(
  first: Uint8Array,
  second: Uint8Array | null,
): Uint8Array {
  const secondLength = second?.byteLength ?? -1;
  const totalLength = 8 + first.byteLength + (second?.byteLength ?? 0);
  if (first.byteLength > maximumLength || (second?.byteLength ?? 0) > maximumLength ||
    totalLength > maximumLength) {
    throw new KafkaProtocolError('Kafka Streams foreign-key join value exceeds the INT32 length limit');
  }
  const bytes = new Uint8Array(totalLength);
  const view = new DataView(bytes.buffer);
  view.setInt32(0, first.byteLength, false);
  view.setInt32(4, secondLength, false);
  bytes.set(first, 8);
  if (second !== null) {
    bytes.set(second, 8 + first.byteLength);
  }
  return bytes;
}

function deserializePair(bytes: Uint8Array): readonly [Uint8Array, Uint8Array | null] {
  if (bytes.byteLength < 8) {
    throw new KafkaProtocolError('Kafka Streams foreign-key join value is shorter than its length header');
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const firstLength = view.getInt32(0, false);
  const secondLength = view.getInt32(4, false);
  if (firstLength < 0 || secondLength < -1 ||
    8 + firstLength + Math.max(secondLength, 0) !== bytes.byteLength) {
    throw new KafkaProtocolError('Kafka Streams foreign-key join value has invalid lengths');
  }
  const first = bytes.subarray(8, 8 + firstLength);
  const second = secondLength === -1
    ? null
    : bytes.subarray(8 + firstLength, 8 + firstLength + secondLength);
  return [first, second];
}

function keyId(bytes: Uint8Array): string {
  let id = '';
  for (const byte of bytes) {
    id += byte.toString(16).padStart(2, '0');
  }
  return id;
}

function serializeRequired<Value>(
  serde: KafkaStreamsSerde<Value>,
  value: Value,
  kind: string,
): Uint8Array {
  const bytes = serde.serialize(value);
  if (bytes === null) {
    throw new KafkaProtocolError(`Kafka Streams foreign-key join ${kind} serde serialized a value to null`);
  }
  if (bytes.byteLength > maximumLength) {
    throw new KafkaProtocolError(`Kafka Streams foreign-key join ${kind} exceeds the INT32 length limit`);
  }
  return bytes;
}

export function kafkaStreamsTaggedForeignKey<Key>(
  key: Key | null,
): KafkaStreamsTaggedForeignKey<Key> {
  return key === null ? { kind: 'null' } : { kind: 'value', value: key };
}

export function kafkaStreamsTaggedForeignKeySerde<Key>(
  keySerde: KafkaStreamsSerde<Key>,
): KafkaStreamsSerde<KafkaStreamsTaggedForeignKey<Key>> {
  return {
    serialize(value) {
      if (value === null) {
        return null;
      }
      if (value.kind === 'null') {
        return Uint8Array.of(0);
      }
      if (value.kind !== 'value' || value.value === null || value.value === undefined) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join received an invalid tagged key');
      }
      const keyBytes = serializeRequired(keySerde, value.value, 'key');
      if (keyBytes.byteLength >= maximumLength) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join key exceeds the INT32 length limit');
      }
      const bytes = new Uint8Array(keyBytes.byteLength + 1);
      bytes[0] = 1;
      bytes.set(keyBytes, 1);
      return bytes;
    },
    deserialize(bytes) {
      if (bytes === null) {
        return null;
      }
      if (bytes.byteLength === 0) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join tagged key is empty');
      }
      if (bytes[0] === 0 && bytes.byteLength === 1) {
        return { kind: 'null' };
      }
      if (bytes[0] !== 1) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join tagged key has an invalid marker');
      }
      const value = keySerde.deserialize(bytes.subarray(1));
      if (value === null || value === undefined) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join key serde decoded a null key');
      }
      return { kind: 'value', value };
    },
  };
}

export function kafkaStreamsForeignKeyJoinIndexSerde<Key, Value>(
  keySerde: KafkaStreamsSerde<Key>,
  valueSerde: KafkaStreamsSerde<Value>,
): KafkaStreamsSerde<KafkaStreamsForeignKeyJoinIndex<Key, Value>> {
  return {
    serialize(index) {
      if (index === null) {
        return null;
      }
      if (!(index instanceof Map) || index.size > maximumLength) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join index must be a bounded Map');
      }
      const entries = [...index.entries()].map(([storedId, row]) => {
        if (row === null || typeof row !== 'object' || row.key === null || row.key === undefined ||
          row.value === null || row.value === undefined) {
          throw new KafkaProtocolError('Kafka Streams foreign-key join index contains an invalid row');
        }
        const keyBytes = serializeRequired(keySerde, row.key, 'row key');
        if (storedId !== keyId(keyBytes)) {
          throw new KafkaProtocolError('Kafka Streams foreign-key join index row key changed after insertion');
        }
        const valueBytes = serializeRequired(valueSerde, row.value, 'row value');
        return { id: storedId, keyBytes, valueBytes };
      }).sort((left, right) => left.id.localeCompare(right.id));
      const totalLength = 4 + entries.reduce(
        (length, entry) => length + 8 + entry.keyBytes.byteLength + entry.valueBytes.byteLength,
        0,
      );
      if (totalLength > maximumLength) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join index exceeds the INT32 length limit');
      }
      const bytes = new Uint8Array(totalLength);
      const view = new DataView(bytes.buffer);
      view.setUint32(0, entries.length, false);
      let offset = 4;
      for (const entry of entries) {
        view.setInt32(offset, entry.keyBytes.byteLength, false);
        view.setInt32(offset + 4, entry.valueBytes.byteLength, false);
        offset += 8;
        bytes.set(entry.keyBytes, offset);
        offset += entry.keyBytes.byteLength;
        bytes.set(entry.valueBytes, offset);
        offset += entry.valueBytes.byteLength;
      }
      return bytes;
    },
    deserialize(bytes) {
      if (bytes === null) {
        return null;
      }
      if (bytes.byteLength < 4) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join index is shorter than its entry count');
      }
      const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
      const count = view.getUint32(0, false);
      if (count > Math.floor((bytes.byteLength - 4) / 8)) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join index has an invalid entry count');
      }
      const index: KafkaStreamsForeignKeyJoinIndex<Key, Value> = new Map();
      let offset = 4;
      for (let entry = 0; entry < count; entry += 1) {
        if (offset + 8 > bytes.byteLength) {
          throw new KafkaProtocolError('Kafka Streams foreign-key join index has a truncated entry header');
        }
        const keyLength = view.getInt32(offset, false);
        const valueLength = view.getInt32(offset + 4, false);
        offset += 8;
        if (keyLength < 0 || valueLength < 0 || offset + keyLength + valueLength > bytes.byteLength) {
          throw new KafkaProtocolError('Kafka Streams foreign-key join index has invalid entry lengths');
        }
        const keyBytes = bytes.subarray(offset, offset + keyLength);
        offset += keyLength;
        const valueBytes = bytes.subarray(offset, offset + valueLength);
        offset += valueLength;
        const key = keySerde.deserialize(keyBytes);
        const value = valueSerde.deserialize(valueBytes);
        if (key === null || key === undefined || value === null || value === undefined) {
          throw new KafkaProtocolError('Kafka Streams foreign-key join index decoded a null row');
        }
        const id = keyId(keyBytes);
        if (index.has(id)) {
          throw new KafkaProtocolError('Kafka Streams foreign-key join index contains a duplicate row key');
        }
        index.set(id, { key, value });
      }
      if (offset !== bytes.byteLength) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join index has trailing bytes');
      }
      return index;
    },
  };
}

export function kafkaStreamsForeignKeyJoinValueSerde<Key, LeftValue, RightValue>(
  indexSerde: KafkaStreamsSerde<KafkaStreamsForeignKeyJoinIndex<Key, LeftValue>>,
  rightValueSerde: KafkaStreamsSerde<RightValue>,
): KafkaStreamsSerde<KafkaStreamsForeignKeyJoinValue<Key, LeftValue, RightValue>> {
  return {
    serialize(value) {
      if (value === null) {
        return null;
      }
      const indexBytes = serializeRequired(indexSerde, value.rows, 'index');
      const rightValueBytes = value.rightValue === null
        ? null
        : serializeRequired(rightValueSerde, value.rightValue, 'right value');
      return serializePair(indexBytes, rightValueBytes);
    },
    deserialize(bytes) {
      if (bytes === null) {
        return null;
      }
      const [indexBytes, rightValueBytes] = deserializePair(bytes);
      const rows = indexSerde.deserialize(indexBytes);
      const rightValue = rightValueBytes === null
        ? null
        : rightValueSerde.deserialize(rightValueBytes);
      if (rows === null || (rightValueBytes !== null && (rightValue === null || rightValue === undefined))) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join value decoded an invalid row set');
      }
      return { rows, rightValue };
    },
  };
}

export function kafkaStreamsSerializedValuesEqual(
  left: Uint8Array | null,
  right: Uint8Array | null,
): boolean {
  if (left === null || right === null) {
    return left === right;
  }
  if (left.byteLength !== right.byteLength) {
    return false;
  }
  for (let index = 0; index < left.byteLength; index += 1) {
    if (left[index] !== right[index]) {
      return false;
    }
  }
  return true;
}
