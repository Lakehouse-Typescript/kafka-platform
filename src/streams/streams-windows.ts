import { KafkaProtocolError } from '../errors.js';
import type { KafkaRecordHeader } from '../protocol/produce.js';
import type { KafkaStreamsSerde } from './serde.js';
import type { KafkaStreamsWindowBounds, KafkaStreamsWindowedKey } from './streams-types.js';

const kafkaStreamsWindowTypes: readonly KafkaStreamsWindowBounds['type'][] = ['time', 'session', 'sliding'];
const kafkaStreamsWindowMinTimestamp = -(1n << 63n);
const kafkaStreamsWindowMaxTimestamp = (1n << 63n) - 1n;

export function kafkaStreamsWindowedKeySerde<Key>(
  keySerde: KafkaStreamsSerde<Key>,
): KafkaStreamsSerde<KafkaStreamsWindowedKey<Key>> {
  return {
    serialize(value) {
      if (value === null) {
        return null;
      }
      if (value === null || typeof value !== 'object' || value.window === null ||
        typeof value.window !== 'object' || !kafkaStreamsWindowTypes.includes(value.window.type) ||
        typeof value.window.start !== 'bigint' || typeof value.window.end !== 'bigint' ||
        value.window.start < kafkaStreamsWindowMinTimestamp || value.window.start > kafkaStreamsWindowMaxTimestamp ||
        value.window.end < value.window.start || value.window.end > kafkaStreamsWindowMaxTimestamp) {
        throw new KafkaProtocolError('Kafka Streams windowed key has invalid key or window metadata');
      }
      const keyBytes = keySerde.serialize(value.key);
      if (keyBytes === null) {
        throw new KafkaProtocolError('Kafka Streams windowed key serde cannot encode a null key');
      }
      const serialized = new Uint8Array(keyBytes.byteLength + 17);
      serialized.set(keyBytes);
      const offset = keyBytes.byteLength;
      const view = new DataView(serialized.buffer);
      view.setBigInt64(offset, value.window.start, false);
      view.setBigInt64(offset + 8, value.window.end, false);
      serialized[offset + 16] = kafkaStreamsWindowTypes.indexOf(value.window.type);
      return serialized;
    },
    deserialize(value) {
      if (value === null) {
        return null;
      }
      if (value.byteLength < 17) {
        throw new KafkaProtocolError('Kafka Streams windowed key bytes are shorter than the window suffix');
      }
      const offset = value.byteLength - 17;
      const key = keySerde.deserialize(value.subarray(0, offset));
      const windowType = value[offset + 16];
      if (key === null || windowType === undefined || windowType >= kafkaStreamsWindowTypes.length) {
        throw new KafkaProtocolError('Kafka Streams windowed key bytes contain invalid key or window metadata');
      }
      const view = new DataView(value.buffer, value.byteOffset + offset, 16);
      const start = view.getBigInt64(0, false);
      const end = view.getBigInt64(8, false);
      if (end < start) {
        throw new KafkaProtocolError('Kafka Streams windowed key bytes contain an inverted window');
      }
      return Object.freeze({
        key: key as Key,
        window: Object.freeze({ type: kafkaStreamsWindowTypes[windowType]!, start, end }),
      });
    },
  };
}

export interface KafkaStreamsWindowJoinEntry {
  readonly id: string;
  readonly timestamp: bigint;
  readonly value: unknown;
  readonly matched: boolean;
  readonly outerEmitted: boolean;
  readonly headers?: readonly KafkaRecordHeader[];
}

interface EncodedKafkaStreamsWindowJoinHeader {
  readonly key: string;
  readonly value: string | null;
  readonly valueEncoding: 'null' | 'string' | 'hex';
}

function encodeWindowJoinHeaders(headers: readonly KafkaRecordHeader[]): EncodedKafkaStreamsWindowJoinHeader[] {
  if (!Array.isArray(headers)) {
    throw new KafkaProtocolError('Kafka Streams window join headers must be an array');
  }
  return headers.map(({ key, value }) => {
    if (typeof key !== 'string') {
      throw new KafkaProtocolError('Kafka Streams window join state contains an invalid header key');
    }
    if (value === null) {
      return { key, value: null, valueEncoding: 'null' };
    }
    if (typeof value === 'string') {
      return { key, value, valueEncoding: 'string' };
    }
    return { key, value: encodeHex(value), valueEncoding: 'hex' };
  });
}

function decodeWindowJoinHeaders(value: unknown): readonly KafkaRecordHeader[] {
  if (!Array.isArray(value)) {
    throw new KafkaProtocolError('Kafka Streams window join state contains invalid headers');
  }
  return Object.freeze(value.map((candidate) => {
    if (candidate === null || typeof candidate !== 'object') {
      throw new KafkaProtocolError('Kafka Streams window join state contains an invalid header');
    }
    const header = candidate as Record<string, unknown>;
    if (typeof header.key !== 'string' ||
      (header.valueEncoding === 'null' && header.value !== null) ||
      (header.valueEncoding === 'string' && typeof header.value !== 'string') ||
      (header.valueEncoding === 'hex' && typeof header.value !== 'string') ||
      (header.valueEncoding !== 'null' && header.valueEncoding !== 'string' && header.valueEncoding !== 'hex')) {
      throw new KafkaProtocolError('Kafka Streams window join state contains an invalid header');
    }
    if (header.valueEncoding === 'null') {
      return Object.freeze({ key: header.key, value: null });
    }
    if (header.valueEncoding === 'string') {
      return Object.freeze({ key: header.key, value: header.value as string });
    }
    return Object.freeze({ key: header.key, value: decodeHex(header.value as string) });
  }));
}

function encodeHex(bytes: Uint8Array): string {
  let encoded = '';
  for (const byte of bytes) {
    encoded += byte.toString(16).padStart(2, '0');
  }
  return encoded;
}

function decodeHex(value: string): Uint8Array {
  if (value.length % 2 !== 0 || !/^[0-9a-f]*$/i.test(value)) {
    throw new KafkaProtocolError('Kafka Streams window state contains invalid encoded value bytes');
  }
  const bytes = new Uint8Array(value.length / 2);
  for (let index = 0; index < bytes.length; index += 1) {
    bytes[index] = Number.parseInt(value.slice(index * 2, index * 2 + 2), 16);
  }
  return bytes;
}

/** @internal */
export function kafkaStreamsWindowJoinEntriesSerde(
  valueSerde: KafkaStreamsSerde<unknown>,
): KafkaStreamsSerde<unknown> {
  const encoder = new TextEncoder();
  const decoder = new TextDecoder('utf-8', { fatal: true });
  return {
    serialize(value) {
      if (value === null) {
        return null;
      }
      if (!Array.isArray(value)) {
        throw new KafkaProtocolError('Kafka Streams window join state must be an array');
      }
      const entries = (value as KafkaStreamsWindowJoinEntry[]).map((entry) => {
        const encodedValue = valueSerde.serialize(entry.value);
        if (encodedValue === null) {
          throw new KafkaProtocolError('Kafka Streams window join state cannot encode a null input value');
        }
        return {
          id: entry.id,
          timestamp: entry.timestamp.toString(),
          value: encodeHex(encodedValue),
          matched: entry.matched,
          outerEmitted: entry.outerEmitted,
          ...(entry.headers === undefined ? {} : { headers: encodeWindowJoinHeaders(entry.headers) }),
        };
      });
      return encoder.encode(JSON.stringify(entries));
    },
    deserialize(value) {
      if (value === null) {
        return null;
      }
      let decoded: unknown;
      try {
        decoded = JSON.parse(decoder.decode(value)) as unknown;
      } catch (cause) {
        throw new KafkaProtocolError('Kafka Streams window join state is not valid JSON', { cause });
      }
      if (!Array.isArray(decoded)) {
        throw new KafkaProtocolError('Kafka Streams window join state must be an array');
      }
      return decoded.map((candidate): KafkaStreamsWindowJoinEntry => {
        if (candidate === null || typeof candidate !== 'object') {
          throw new KafkaProtocolError('Kafka Streams window join state contains an invalid entry');
        }
        const entry = candidate as {
          id?: unknown;
          timestamp?: unknown;
          value?: unknown;
          matched?: unknown;
          outerEmitted?: unknown;
          headers?: unknown;
        };
        if (typeof entry.id !== 'string' || entry.id.length === 0 ||
          typeof entry.timestamp !== 'string' || !/^-?\d+$/.test(entry.timestamp) ||
          typeof entry.value !== 'string' || typeof entry.matched !== 'boolean' ||
          typeof entry.outerEmitted !== 'boolean') {
          throw new KafkaProtocolError('Kafka Streams window join state contains an invalid entry');
        }
        let timestamp: bigint;
        try {
          timestamp = BigInt(entry.timestamp);
        } catch (cause) {
          throw new KafkaProtocolError('Kafka Streams window join state contains an invalid timestamp', { cause });
        }
        const decodedValue = valueSerde.deserialize(decodeHex(entry.value));
        if (decodedValue === null) {
          throw new KafkaProtocolError('Kafka Streams window join state decoded a null input value');
        }
        return {
          id: entry.id,
          timestamp,
          value: decodedValue,
          matched: entry.matched,
          outerEmitted: entry.outerEmitted,
          ...(entry.headers === undefined ? {} : { headers: decodeWindowJoinHeaders(entry.headers) }),
        };
      });
    },
  };
}

export class KafkaStreamsJoinWindows {
  private constructor(
    readonly beforeMs: number,
    readonly afterMs: number,
    readonly graceMs: number,
  ) {
    if (!Number.isSafeInteger(beforeMs) || !Number.isSafeInteger(afterMs) ||
      !Number.isSafeInteger(graceMs) || graceMs < 0 || !Number.isSafeInteger(beforeMs + afterMs) ||
      beforeMs + afterMs < 0 || !Number.isSafeInteger(beforeMs + afterMs + graceMs)) {
      throw new KafkaProtocolError('Kafka Streams join windows must have a valid non-negative width and grace');
    }
    Object.freeze(this);
  }

  static ofTimeDifferenceAndGrace(timeDifferenceMs: number, graceMs: number): KafkaStreamsJoinWindows {
    if (!Number.isSafeInteger(timeDifferenceMs) || timeDifferenceMs < 0) {
      throw new KafkaProtocolError('Kafka Streams join window timeDifferenceMs must be a non-negative safe integer');
    }
    if (!Number.isSafeInteger(graceMs) || graceMs < 0) {
      throw new KafkaProtocolError('Kafka Streams join window graceMs must be a non-negative safe integer');
    }
    return new KafkaStreamsJoinWindows(timeDifferenceMs, timeDifferenceMs, graceMs);
  }

  static ofTimeDifferenceWithNoGrace(timeDifferenceMs: number): KafkaStreamsJoinWindows {
    return KafkaStreamsJoinWindows.ofTimeDifferenceAndGrace(timeDifferenceMs, 0);
  }

  before(milliseconds: number): KafkaStreamsJoinWindows {
    this.validateWindowSide(milliseconds);
    return new KafkaStreamsJoinWindows(milliseconds, this.afterMs, this.graceMs);
  }

  after(milliseconds: number): KafkaStreamsJoinWindows {
    this.validateWindowSide(milliseconds);
    return new KafkaStreamsJoinWindows(this.beforeMs, milliseconds, this.graceMs);
  }

  private validateWindowSide(milliseconds: number): void {
    if (!Number.isSafeInteger(milliseconds)) {
      throw new KafkaProtocolError('Kafka Streams join window before/after must be a safe integer');
    }
  }
}

export class KafkaStreamsTimeWindows {
  readonly windowType = 'time' as const;

  private constructor(
    readonly sizeMs: number,
    readonly advanceMs: number,
    readonly graceMs: number,
  ) {
    if (!Number.isSafeInteger(sizeMs) || sizeMs <= 0 || !Number.isSafeInteger(advanceMs) ||
      advanceMs <= 0 || advanceMs > sizeMs || !Number.isSafeInteger(graceMs) || graceMs < 0 ||
      !Number.isSafeInteger(sizeMs + graceMs)) {
      throw new KafkaProtocolError('Kafka Streams time windows require a positive size and advance with valid grace');
    }
    Object.freeze(this);
  }

  static ofSizeWithNoGrace(sizeMs: number): KafkaStreamsTimeWindows {
    return new KafkaStreamsTimeWindows(sizeMs, sizeMs, 0);
  }

  static ofSizeAndGrace(sizeMs: number, graceMs: number): KafkaStreamsTimeWindows {
    return new KafkaStreamsTimeWindows(sizeMs, sizeMs, graceMs);
  }

  advanceBy(advanceMs: number): KafkaStreamsTimeWindows {
    return new KafkaStreamsTimeWindows(this.sizeMs, advanceMs, this.graceMs);
  }

  windowsFor(timestamp: bigint): readonly KafkaStreamsWindowBounds[] {
    if (timestamp < 0n) {
      return Object.freeze([]);
    }
    const size = BigInt(this.sizeMs);
    const advance = BigInt(this.advanceMs);
    const firstCandidate = timestamp - size + advance;
    const firstStart = (firstCandidate < 0n ? 0n : firstCandidate) / advance * advance;
    const windows: KafkaStreamsWindowBounds[] = [];
    for (let start = firstStart; start <= timestamp; start += advance) {
      const end = start + size;
      if (end > kafkaStreamsWindowMaxTimestamp) {
        throw new KafkaProtocolError('Kafka Streams window boundary must fit a signed 64-bit timestamp');
      }
      windows.push(Object.freeze({ type: 'time', start, end }));
    }
    return Object.freeze(windows);
  }
}

export class KafkaStreamsSessionWindows {
  readonly windowType = 'session' as const;

  private constructor(
    readonly inactivityGapMs: number,
    readonly graceMs: number,
  ) {
    if (!Number.isSafeInteger(inactivityGapMs) || inactivityGapMs < 0 ||
      !Number.isSafeInteger(graceMs) || graceMs < 0 ||
      !Number.isSafeInteger(inactivityGapMs + graceMs)) {
      throw new KafkaProtocolError('Kafka Streams session windows require a non-negative gap and valid grace');
    }
    Object.freeze(this);
  }

  static ofInactivityGapWithNoGrace(inactivityGapMs: number): KafkaStreamsSessionWindows {
    return new KafkaStreamsSessionWindows(inactivityGapMs, 0);
  }

  static ofInactivityGapAndGrace(inactivityGapMs: number, graceMs: number): KafkaStreamsSessionWindows {
    return new KafkaStreamsSessionWindows(inactivityGapMs, graceMs);
  }
}

export class KafkaStreamsSlidingWindows {
  readonly windowType = 'sliding' as const;

  private constructor(
    readonly timeDifferenceMs: number,
    readonly graceMs: number,
  ) {
    if (!Number.isSafeInteger(timeDifferenceMs) || timeDifferenceMs < 0 ||
      !Number.isSafeInteger(graceMs) || graceMs < 0) {
      throw new KafkaProtocolError('Kafka Streams sliding windows require a non-negative time difference and grace');
    }
    Object.freeze(this);
  }

  static ofTimeDifferenceWithNoGrace(timeDifferenceMs: number): KafkaStreamsSlidingWindows {
    return new KafkaStreamsSlidingWindows(timeDifferenceMs, 0);
  }

  static ofTimeDifferenceAndGrace(timeDifferenceMs: number, graceMs: number): KafkaStreamsSlidingWindows {
    return new KafkaStreamsSlidingWindows(timeDifferenceMs, graceMs);
  }
}
