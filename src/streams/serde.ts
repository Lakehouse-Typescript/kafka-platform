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

export interface KafkaStreamsJsonSerdeOptions {
  /** Decode plain JSON integers as bigint for exact IDs. Defaults to number. */
  readonly integers?: 'number' | 'bigint';
}

// Node 22 supplies rawJSON and the original token in the JSON.parse reviver.
const rawJson = (JSON as typeof JSON & { rawJSON(text: string): unknown }).rawJSON;

function checkJsonNumber(value: number): void {
  if (!Number.isFinite(value)) {
    throw new KafkaProtocolError('Kafka Streams bigint JSON requires finite numbers');
  }
  if (Number.isInteger(value) && !Number.isSafeInteger(value)) {
    throw new KafkaProtocolError('Kafka Streams bigint JSON requires a plain integer token or bigint for large integers');
  }
}

function readJsonNumber(_key: string, value: unknown, context?: { readonly source?: string }): unknown {
  if (typeof value !== 'number') {
    return value;
  }
  const token = context?.source;
  if (token === undefined) {
    throw new KafkaProtocolError('Kafka Streams bigint JSON requires JSON.parse source tokens');
  }
  if (!/[.eE]/u.test(token)) {
    return BigInt(token);
  }
  checkJsonNumber(value);
  if (value === 0 && /^-?[0.]*[1-9]/u.test(token)) {
    throw new KafkaProtocolError('Kafka Streams bigint JSON number underflows to zero');
  }
  return value;
}

function writeJsonNumber(_key: string, value: unknown): unknown {
  if (typeof value === 'bigint') {
    return rawJson(value.toString());
  }
  if (typeof value !== 'number') {
    return value;
  }
  checkJsonNumber(value);
  // Keep the number type when a decimal or exponent evaluates to an integer.
  if (Number.isInteger(value)) {
    return rawJson(Object.is(value, -0) ? '-0.0' : `${value}.0`);
  }
  return value;
}

export function kafkaStreamsJsonSerde<Value>(options: KafkaStreamsJsonSerdeOptions = {}): KafkaStreamsSerde<Value> {
  if (options.integers !== undefined && options.integers !== 'number' && options.integers !== 'bigint') {
    throw new KafkaProtocolError('Kafka Streams JSON integers must be number or bigint');
  }
  const exact = options.integers === 'bigint';
  return {
    serialize(value) {
      if (value === null) {
        return null;
      }
      const encoded = exact ? JSON.stringify(value, writeJsonNumber) : JSON.stringify(value);
      if (encoded === undefined) {
        throw new KafkaProtocolError('Kafka Streams JSON serde cannot encode an undefined value');
      }
      return textEncoder.encode(encoded);
    },
    deserialize(value) {
      if (value === null) {
        return null;
      }
      const text = jsonDecoder.decode(value);
      return (exact ? JSON.parse(text, readJsonNumber) : JSON.parse(text)) as Value;
    },
  };
}
