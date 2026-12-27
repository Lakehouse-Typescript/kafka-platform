import { KafkaProtocolError } from '../errors.js';
import type { KafkaRecordHeader } from '../protocol/produce.js';

export interface KafkaStreamsSerde<Value> {
  serialize(value: Value | null, headers?: readonly KafkaRecordHeader[]): Uint8Array | null;
  deserialize(value: Uint8Array | null, headers?: readonly KafkaRecordHeader[]): Value | null;
}

const textEncoder = new TextEncoder();
const stringDecoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

const jsonDecoder = new TextDecoder('utf-8', { fatal: true });

export const kafkaStreamsBytesSerde: KafkaStreamsSerde<Uint8Array> = Object.freeze({
  serialize(value: Uint8Array | null) {
    if (value === null) {
      return null;
    }
    if (!(value instanceof Uint8Array)) {
      throw new KafkaProtocolError('Kafka Streams byte serde requires Uint8Array values');
    }
    return value;
  },
  deserialize(value: Uint8Array | null) {
    return value;
  },
});

export const kafkaStreamsStringSerde: KafkaStreamsSerde<string> = Object.freeze({
  serialize(value: string | null) {
    if (value === null) {
      return null;
    }
    if (typeof value !== 'string') {
      throw new KafkaProtocolError('Kafka Streams string serde requires string values');
    }
    return textEncoder.encode(value);
  },
  deserialize(value: Uint8Array | null) {
    return value === null ? null : stringDecoder.decode(value);
  },
});

const kafkaLongMinimum = -(1n << 63n);
const kafkaLongMaximum = (1n << 63n) - 1n;

export const kafkaStreamsLongSerde: KafkaStreamsSerde<bigint> = Object.freeze({
  serialize(value: bigint | null) {
    if (value === null) {
      return null;
    }
    if (typeof value !== 'bigint' || value < kafkaLongMinimum || value > kafkaLongMaximum) {
      throw new KafkaProtocolError('Kafka Streams long serde requires a signed 64-bit bigint');
    }
    const bytes = new Uint8Array(8);
    new DataView(bytes.buffer).setBigInt64(0, value, false);
    return bytes;
  },
  deserialize(value: Uint8Array | null) {
    if (value === null) {
      return null;
    }
    if (value.byteLength !== 8) {
      throw new KafkaProtocolError('Kafka Streams long serde requires exactly eight bytes');
    }
    return new DataView(value.buffer, value.byteOffset, value.byteLength).getBigInt64(0, false);
  },
});

export function kafkaStreamsJsonSerde<Value>(): KafkaStreamsSerde<Value> {
  return {
    serialize(value) {
      if (value === null) {
        return null;
      }
      const encoded = JSON.stringify(value);
      if (encoded === undefined) {
        throw new KafkaProtocolError('Kafka Streams JSON serde cannot encode an undefined value');
      }
      return textEncoder.encode(encoded);
    },
    deserialize(value) {
      return value === null ? null : JSON.parse(jsonDecoder.decode(value)) as Value;
    },
  };
}
