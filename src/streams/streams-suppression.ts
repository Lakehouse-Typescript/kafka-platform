import { KafkaProtocolError } from '../errors.js';
import type { KafkaRecordHeader } from '../protocol/produce.js';
import type {
  KafkaStreamsFixedKeyProcessor,
  KafkaStreamsProcessorContext,
  KafkaStreamsProcessorStateStore,
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
} from './streams-types.js';
import type { KafkaStreamsSerde } from './serde.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
const maximumInt32 = 0x7fff_ffff;
const minimumInt64 = -(1n << 63n);
const maximumInt64 = (1n << 63n) - 1n;

export type KafkaStreamsSuppressionBufferPolicy = 'eager' | 'strict';

export interface KafkaStreamsSuppressionBufferSettings {
  readonly policy: KafkaStreamsSuppressionBufferPolicy;
  readonly maxRecords: number | null;
  readonly maxBytes: number | null;
  readonly fullStrategy: 'emit' | 'shutdown';
  readonly loggingEnabled: boolean;
  readonly logConfig: Readonly<Record<string, string>> | undefined;
}

function requirePositiveLimit(value: number, label: string): number {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new KafkaProtocolError('Kafka Streams suppression ' + label + ' must be a non-negative safe integer');
  }
  return value;
}

function copyConfig<Value>(value: Value, label: string): Value {
  if (value === null || value === undefined || typeof value !== 'object' || Array.isArray(value)) {
    throw new KafkaProtocolError('Kafka Streams suppression ' + label + ' must be a property record');
  }
  const config = value as Record<string, unknown>;
  const entries = Object.entries(config);
  for (const [name, entryValue] of entries) {
    if (name.length === 0 || typeof entryValue !== 'string') {
      throw new KafkaProtocolError('Kafka Streams suppression topic config names and values must be strings');
    }
  }
  return Object.freeze(Object.fromEntries(entries)) as Value;
}

export class KafkaStreamsSuppressionBufferConfig<
  Policy extends KafkaStreamsSuppressionBufferPolicy = KafkaStreamsSuppressionBufferPolicy,
> {
  readonly policy: Policy;
  readonly maxRecords: number | null;
  readonly maxBytes: number | null;
  readonly fullStrategy: 'emit' | 'shutdown';
  readonly loggingEnabled: boolean;
  readonly logConfig: Readonly<Record<string, string>> | undefined;

  private constructor(settings: KafkaStreamsSuppressionBufferSettings) {
    this.policy = settings.policy as Policy;
    this.maxRecords = settings.maxRecords;
    this.maxBytes = settings.maxBytes;
    this.fullStrategy = settings.fullStrategy;
    this.loggingEnabled = settings.loggingEnabled;
    this.logConfig = settings.logConfig;
    Object.freeze(this);
  }

  static maxRecords(recordLimit: number): KafkaStreamsSuppressionBufferConfig<'eager'> {
    return new KafkaStreamsSuppressionBufferConfig({
      policy: 'eager',
      maxRecords: requirePositiveLimit(recordLimit, 'record limit'),
      maxBytes: null,
      fullStrategy: 'emit',
      loggingEnabled: true,
      logConfig: undefined,
    });
  }

  static maxBytes(byteLimit: number): KafkaStreamsSuppressionBufferConfig<'eager'> {
    return new KafkaStreamsSuppressionBufferConfig({
      policy: 'eager',
      maxRecords: null,
      maxBytes: requirePositiveLimit(byteLimit, 'byte limit'),
      fullStrategy: 'emit',
      loggingEnabled: true,
      logConfig: undefined,
    });
  }

  static unbounded(): KafkaStreamsSuppressionBufferConfig<'strict'> {
    return new KafkaStreamsSuppressionBufferConfig({
      policy: 'strict',
      maxRecords: null,
      maxBytes: null,
      fullStrategy: 'shutdown',
      loggingEnabled: true,
      logConfig: undefined,
    });
  }

  withMaxRecords(recordLimit: number): KafkaStreamsSuppressionBufferConfig<Policy> {
    return this.copy({
      maxRecords: requirePositiveLimit(recordLimit, 'record limit'),
    });
  }

  withMaxBytes(byteLimit: number): KafkaStreamsSuppressionBufferConfig<Policy> {
    return this.copy({
      maxBytes: requirePositiveLimit(byteLimit, 'byte limit'),
    });
  }

  withNoBound(): KafkaStreamsSuppressionBufferConfig<'strict'> {
    return this.copy({
      policy: 'strict',
      maxRecords: null,
      maxBytes: null,
      fullStrategy: 'shutdown',
    }) as KafkaStreamsSuppressionBufferConfig<'strict'>;
  }

  shutDownWhenFull(): KafkaStreamsSuppressionBufferConfig<'strict'> {
    return this.copy({
      policy: 'strict',
      fullStrategy: 'shutdown',
    }) as KafkaStreamsSuppressionBufferConfig<'strict'>;
  }

  emitEarlyWhenFull(): KafkaStreamsSuppressionBufferConfig<'eager'> {
    return this.copy({
      policy: 'eager',
      fullStrategy: 'emit',
    }) as KafkaStreamsSuppressionBufferConfig<'eager'>;
  }

  withLoggingDisabled(): KafkaStreamsSuppressionBufferConfig<Policy> {
    return this.copy({
      loggingEnabled: false,
      logConfig: undefined,
    });
  }

  withLoggingEnabled(config: Readonly<Record<string, string>> = {}): KafkaStreamsSuppressionBufferConfig<Policy> {
    const logConfig = copyConfig(config, 'logging config');
    return this.copy({
      loggingEnabled: true,
      logConfig,
    });
  }

  private copy(settings: Partial<KafkaStreamsSuppressionBufferSettings>): KafkaStreamsSuppressionBufferConfig<Policy> {
    return new KafkaStreamsSuppressionBufferConfig({
      policy: this.policy,
      maxRecords: this.maxRecords,
      maxBytes: this.maxBytes,
      fullStrategy: this.fullStrategy,
      loggingEnabled: this.loggingEnabled,
      logConfig: this.logConfig,
      ...settings,
    });
  }
}

export type KafkaStreamsSuppressionKind = 'time-limit' | 'window-close';

export class KafkaStreamsSuppressed {
  readonly kind: KafkaStreamsSuppressionKind;
  readonly durationMs: number;
  readonly bufferConfig: KafkaStreamsSuppressionBufferConfig<'eager' | 'strict'>;
  readonly name: string | undefined;

  private constructor(
    kind: KafkaStreamsSuppressionKind,
    durationMs: number,
    bufferConfig: KafkaStreamsSuppressionBufferConfig<'eager' | 'strict'>,
    name?: string,
  ) {
    this.kind = kind;
    this.durationMs = durationMs;
    this.bufferConfig = bufferConfig;
    this.name = name;
    Object.freeze(this);
  }

  static untilTimeLimit(
    durationMs: number,
    bufferConfig: KafkaStreamsSuppressionBufferConfig<'eager' | 'strict'>,
  ): KafkaStreamsSuppressed {
    if (!Number.isSafeInteger(durationMs) || durationMs < 0) {
      throw new KafkaProtocolError('Kafka Streams suppression duration must be a non-negative safe integer');
    }
    if (!(bufferConfig instanceof KafkaStreamsSuppressionBufferConfig)) {
      throw new KafkaProtocolError('Kafka Streams time-limit suppression requires a buffer config');
    }
    return new KafkaStreamsSuppressed('time-limit', durationMs, bufferConfig);
  }

  static untilWindowCloses(
    bufferConfig: KafkaStreamsSuppressionBufferConfig<'strict'>,
  ): KafkaStreamsSuppressed {
    if (!(bufferConfig instanceof KafkaStreamsSuppressionBufferConfig) || bufferConfig.policy !== 'strict') {
      throw new KafkaProtocolError('Kafka Streams window-close suppression requires a strict buffer config');
    }
    return new KafkaStreamsSuppressed('window-close', 0, bufferConfig);
  }

  withName(name: string): KafkaStreamsSuppressed {
    if (typeof name !== 'string' || !/^[a-zA-Z0-9._-]{1,240}$/.test(name) || name === '.' || name === '..') {
      throw new KafkaProtocolError('Kafka Streams suppression name must be a valid Kafka topic name prefix');
    }
    return new KafkaStreamsSuppressed(this.kind, this.durationMs, this.bufferConfig, name);
  }
}

interface KafkaStreamsSuppressionState<Value> {
  readonly pending: boolean;
  readonly bufferTimeMs: bigint;
  readonly timestamp: bigint;
  readonly value: Value | null;
  readonly headers: readonly KafkaRecordHeader[];
  readonly recordContext: KafkaStreamsRecordContext | null;
}

interface KafkaStreamsSuppressionRecord<Key, Value> {
  readonly key: Key;
  readonly keyBytes: Uint8Array;
  readonly state: KafkaStreamsSuppressionState<Value>;
  readonly bytes: number;
}

function encodeInt32(value: number): Uint8Array {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setInt32(0, value, false);
  return bytes;
}

function encodeInt64(value: bigint): Uint8Array {
  if (value < minimumInt64 || value > maximumInt64) {
    throw new KafkaProtocolError('Kafka Streams suppression timestamp must fit a signed 64-bit value');
  }
  const bytes = new Uint8Array(8);
  new DataView(bytes.buffer).setBigInt64(0, value, false);
  return bytes;
}

function encodeLengthPrefixed(value: Uint8Array | null): Uint8Array {
  if (value === null) {
    return encodeInt32(-1);
  }
  if (value.byteLength > maximumInt32) {
    throw new KafkaProtocolError('Kafka Streams suppression buffer field exceeds the INT32 length limit');
  }
  const result = new Uint8Array(4 + value.byteLength);
  new DataView(result.buffer).setInt32(0, value.byteLength, false);
  result.set(value, 4);
  return result;
}

function concatenate(parts: readonly Uint8Array[]): Uint8Array {
  const totalLength = parts.reduce((length, part) => length + part.byteLength, 0);
  if (!Number.isSafeInteger(totalLength) || totalLength > maximumInt32) {
    throw new KafkaProtocolError('Kafka Streams suppression buffer state exceeds the INT32 length limit');
  }
  const result = new Uint8Array(totalLength);
  let offset = 0;
  for (const part of parts) {
    result.set(part, offset);
    offset += part.byteLength;
  }
  return result;
}

class KafkaStreamsSuppressionReader {
  private offset = 0;

  constructor(private readonly bytes: Uint8Array) {}

  byte(): number {
    this.require(1);
    return this.bytes[this.offset++]!;
  }

  int32(): number {
    this.require(4);
    const value = new DataView(this.bytes.buffer, this.bytes.byteOffset + this.offset, 4).getInt32(0, false);
    this.offset += 4;
    return value;
  }

  int64(): bigint {
    this.require(8);
    const value = new DataView(this.bytes.buffer, this.bytes.byteOffset + this.offset, 8).getBigInt64(0, false);
    this.offset += 8;
    return value;
  }

  lengthPrefixed(): Uint8Array | null {
    const length = this.int32();
    if (length === -1) {
      return null;
    }
    if (length < 0) {
      throw new KafkaProtocolError('Kafka Streams suppression buffer state contains a negative field length');
    }
    this.require(length);
    const value = this.bytes.subarray(this.offset, this.offset + length);
    this.offset += length;
    return value;
  }

  finish(): void {
    if (this.offset !== this.bytes.byteLength) {
      throw new KafkaProtocolError('Kafka Streams suppression buffer state contains trailing bytes');
    }
  }

  remaining(): number {
    return this.bytes.byteLength - this.offset;
  }

  private require(length: number): void {
    if (length < 0 || this.offset + length > this.bytes.byteLength) {
      throw new KafkaProtocolError('Kafka Streams suppression buffer state is truncated');
    }
  }
}

function encodeSuppressionRecordContext(
  value: KafkaStreamsRecordContext | null,
): Uint8Array[] {
  if (value === null) {
    return [new Uint8Array([0])];
  }
  if (value === undefined || typeof value !== 'object' || typeof value.topic !== 'string' ||
    !Number.isSafeInteger(value.partition) || value.partition < 0 || value.partition > maximumInt32 ||
    !Number.isSafeInteger(value.leaderEpoch) || value.leaderEpoch < -1 ||
    value.leaderEpoch > maximumInt32 || typeof value.offset !== 'bigint') {
    throw new KafkaProtocolError('Kafka Streams suppression record context has invalid fields');
  }
  return [
    new Uint8Array([1]),
    encodeLengthPrefixed(encoder.encode(value.topic)),
    encodeInt32(value.partition),
    encodeInt64(value.offset),
    encodeInt32(value.leaderEpoch),
  ];
}

function encodeSuppressionHeaders(headers: readonly KafkaRecordHeader[]): Uint8Array[] {
  if (headers.length > maximumInt32) {
    throw new KafkaProtocolError('Kafka Streams suppression header count exceeds the INT32 limit');
  }
  const parts = [encodeInt32(headers.length)];
  for (const header of headers) {
    if (header === null || typeof header !== 'object' || typeof header.key !== 'string') {
      throw new KafkaProtocolError('Kafka Streams suppression record headers have invalid fields');
    }
    parts.push(encodeLengthPrefixed(encoder.encode(header.key)));
    if (header.value === null) {
      parts.push(new Uint8Array([0]));
    } else if (typeof header.value === 'string') {
      parts.push(new Uint8Array([1]), encodeLengthPrefixed(encoder.encode(header.value)));
    } else if (header.value instanceof Uint8Array) {
      parts.push(new Uint8Array([2]), encodeLengthPrefixed(header.value));
    } else {
      throw new KafkaProtocolError('Kafka Streams suppression record header value must be a string, bytes, or null');
    }
  }
  return parts;
}

export function kafkaStreamsSuppressionStateSerde<Value>(
  valueSerde: KafkaStreamsSerde<Value>,
): KafkaStreamsSerde<KafkaStreamsSuppressionState<Value>> {
  return {
    serialize(state) {
      if (state === null) {
        return null;
      }
      if (typeof state.pending !== 'boolean' ||
        typeof state.timestamp !== 'bigint' || typeof state.bufferTimeMs !== 'bigint' ||
        !Array.isArray(state.headers)) {
        throw new KafkaProtocolError('Kafka Streams suppression buffer state has invalid fields');
      }
      if (state.headers.length > maximumInt32) {
        throw new KafkaProtocolError('Kafka Streams suppression header count exceeds the INT32 limit');
      }
      const valueBytes = state.value === null ? null : valueSerde.serialize(state.value);
      if (state.value !== null && valueBytes === null) {
        throw new KafkaProtocolError('Kafka Streams suppression value serde encoded a live value as null');
      }
      const flags = (state.pending ? 1 : 0) |
        (state.value === null ? 0 : 2) | (state.recordContext === null ? 0 : 4);
      const parts: Uint8Array[] = [
        new Uint8Array([1, flags]),
        encodeInt64(state.bufferTimeMs),
        encodeInt64(state.timestamp),
        encodeLengthPrefixed(valueBytes),
      ];
      parts.push(...encodeSuppressionRecordContext(state.recordContext));
      parts.push(...encodeSuppressionHeaders(state.headers));
      return concatenate(parts);
    },
    deserialize(bytes) {
      if (bytes === null) {
        return null;
      }
      const reader = new KafkaStreamsSuppressionReader(bytes);
      if (reader.byte() !== 1) {
        throw new KafkaProtocolError('Kafka Streams suppression buffer state has an unsupported version');
      }
      const flags = reader.byte();
      if ((flags & ~7) !== 0) {
        throw new KafkaProtocolError('Kafka Streams suppression buffer state has invalid flags');
      }
      const bufferTimeMs = reader.int64();
      const timestamp = reader.int64();
      const encodedValue = reader.lengthPrefixed();
      const hasContext = reader.byte();
      if (hasContext > 1) {
        throw new KafkaProtocolError('Kafka Streams suppression buffer state has an invalid context flag');
      }
      let recordContext: KafkaStreamsRecordContext | null = null;
      if (hasContext === 1) {
        const topicBytes = reader.lengthPrefixed();
        if (topicBytes === null) {
          throw new KafkaProtocolError('Kafka Streams suppression context topic must not be null');
        }
        recordContext = {
          topic: decoder.decode(topicBytes),
          partition: reader.int32(),
          offset: reader.int64(),
          leaderEpoch: reader.int32(),
        };
      }
      const headerCount = reader.int32();
      if (headerCount < 0 || headerCount > Math.floor(reader.remaining() / 5)) {
        throw new KafkaProtocolError('Kafka Streams suppression buffer state has an invalid header count');
      }
      const headers: KafkaRecordHeader[] = [];
      for (let index = 0; index < headerCount; index += 1) {
        const keyBytes = reader.lengthPrefixed();
        const valueKind = reader.byte();
        if (keyBytes === null || valueKind > 2) {
          throw new KafkaProtocolError('Kafka Streams suppression buffer state has an invalid header');
        }
        let headerValue: string | Uint8Array | null;
        if (valueKind === 0) {
          headerValue = null;
        } else {
          const headerBytes = reader.lengthPrefixed();
          if (headerBytes === null) {
            throw new KafkaProtocolError('Kafka Streams suppression buffer header value must not be null');
          }
          headerValue = valueKind === 1 ? decoder.decode(headerBytes) : new Uint8Array(headerBytes);
        }
        headers.push({ key: decoder.decode(keyBytes), value: headerValue });
      }
      reader.finish();
      const hasContextFlag = (flags & 4) !== 0;
      if (hasContextFlag !== (hasContext === 1)) {
        throw new KafkaProtocolError('Kafka Streams suppression buffer state context flag does not match its payload');
      }
      const hasValue = (flags & 2) !== 0;
      if (hasValue !== (encodedValue !== null)) {
        throw new KafkaProtocolError('Kafka Streams suppression buffer state value flag does not match its payload');
      }
      const value = encodedValue === null ? null : valueSerde.deserialize(encodedValue);
      if (encodedValue !== null && value === null) {
        throw new KafkaProtocolError('Kafka Streams suppression value serde decoded a live value as null');
      }
      return {
        pending: (flags & 1) !== 0,
        bufferTimeMs,
        timestamp,
        value: value as Value | null,
        headers,
        recordContext,
      };
    },
  };
}

function compareBytes(left: Uint8Array, right: Uint8Array): number {
  const length = Math.min(left.byteLength, right.byteLength);
  for (let index = 0; index < length; index += 1) {
    const difference = left[index]! - right[index]!;
    if (difference !== 0) {
      return difference;
    }
  }
  return left.byteLength - right.byteLength;
}

interface KafkaStreamsSuppressionQueueEntry<Key> {
  readonly key: Key;
  readonly keyBytes: Uint8Array;
  readonly bufferTimeMs: bigint;
}

class KafkaStreamsSuppressionQueue<Key> {
  private readonly entries: KafkaStreamsSuppressionQueueEntry<Key>[] = [];

  get size(): number {
    return this.entries.length;
  }

  peek(): KafkaStreamsSuppressionQueueEntry<Key> | undefined {
    return this.entries[0];
  }

  pop(): KafkaStreamsSuppressionQueueEntry<Key> | undefined {
    const first = this.entries[0];
    const last = this.entries.pop();
    if (first === undefined || last === undefined || this.entries.length === 0) {
      return first;
    }
    this.entries[0] = last;
    let index = 0;
    while (true) {
      const leftIndex = index * 2 + 1;
      const rightIndex = leftIndex + 1;
      let smallestIndex = index;
      if (leftIndex < this.entries.length &&
        this.compare(this.entries[leftIndex]!, this.entries[smallestIndex]!) < 0) {
        smallestIndex = leftIndex;
      }
      if (rightIndex < this.entries.length &&
        this.compare(this.entries[rightIndex]!, this.entries[smallestIndex]!) < 0) {
        smallestIndex = rightIndex;
      }
      if (smallestIndex === index) {
        return first;
      }
      [this.entries[index], this.entries[smallestIndex]] = [
        this.entries[smallestIndex]!,
        this.entries[index]!,
      ];
      index = smallestIndex;
    }
  }

  push(entry: KafkaStreamsSuppressionQueueEntry<Key>): void {
    this.entries.push(entry);
    let index = this.entries.length - 1;
    while (index > 0) {
      const parentIndex = Math.floor((index - 1) / 2);
      if (this.compare(this.entries[index]!, this.entries[parentIndex]!) >= 0) {
        return;
      }
      [this.entries[index], this.entries[parentIndex]] = [
        this.entries[parentIndex]!,
        this.entries[index]!,
      ];
      index = parentIndex;
    }
  }

  private compare(
    left: KafkaStreamsSuppressionQueueEntry<Key>,
    right: KafkaStreamsSuppressionQueueEntry<Key>,
  ): number {
    if (left.bufferTimeMs < right.bufferTimeMs) {
      return -1;
    }
    if (left.bufferTimeMs > right.bufferTimeMs) {
      return 1;
    }
    return compareBytes(left.keyBytes, right.keyBytes);
  }
}

export function createKafkaStreamsSuppressionProcessor<Key, Value>(options: {
  readonly storeName: string;
  readonly keySerde: KafkaStreamsSerde<Key>;
  readonly valueSerde: KafkaStreamsSerde<Value>;
  readonly bufferConfig: KafkaStreamsSuppressionBufferSettings;
  readonly kind: KafkaStreamsSuppressionKind;
  readonly durationMs: number;
  readonly windowGraceMs: number | undefined;
}): () => KafkaStreamsFixedKeyProcessor<Key, Value, Value> {
  const bufferSerde = kafkaStreamsSuppressionStateSerde(options.valueSerde);
  if (options.kind === 'window-close' &&
    (options.windowGraceMs === undefined || !Number.isSafeInteger(options.windowGraceMs) ||
      options.windowGraceMs < 0)) {
    throw new KafkaProtocolError('Kafka Streams window-close suppression requires a window grace period');
  }
  const durationMs = BigInt(options.kind === 'window-close'
    ? options.windowGraceMs!
    : options.durationMs);
  return () => {
    let processorContext: KafkaStreamsProcessorContext<Key, Value> | undefined;
    let store: KafkaStreamsProcessorStateStore<Key, KafkaStreamsSuppressionState<Value>> | undefined;
    const queue = new KafkaStreamsSuppressionQueue<Key>();
    let pendingCount = 0;
    let pendingBytes = 0;
    const requireState = (): {
      readonly context: KafkaStreamsProcessorContext<Key, Value>;
      readonly store: KafkaStreamsProcessorStateStore<Key, KafkaStreamsSuppressionState<Value>>;
    } => {
      if (processorContext === undefined || store === undefined) {
        throw new KafkaProtocolError('Kafka Streams suppression processor was not initialized');
      }
      return { context: processorContext, store };
    };
    const makeRecord = (
      key: Key,
      state: KafkaStreamsSuppressionState<Value>,
      serializedKey?: Uint8Array,
    ): KafkaStreamsSuppressionRecord<Key, Value> => {
      const encodedKey = serializedKey ?? options.keySerde.serialize(key);
      if (encodedKey === null) {
        throw new KafkaProtocolError('Kafka Streams suppression key serde encoded a live key as null');
      }
      const keyBytes = new Uint8Array(encodedKey);
      const storedKey = options.keySerde.deserialize(keyBytes);
      if (storedKey === null) {
        throw new KafkaProtocolError('Kafka Streams suppression key serde decoded a live key as null');
      }
      const encodedState = bufferSerde.serialize(state);
      if (encodedState === null) {
        throw new KafkaProtocolError('Kafka Streams suppression buffer state serde encoded a live state as null');
      }
      const bytes = 8 + keyBytes.byteLength + encodedState.byteLength;
      if (!Number.isSafeInteger(bytes)) {
        throw new KafkaProtocolError('Kafka Streams suppression buffer size exceeds the safe integer limit');
      }
      return { key: storedKey, keyBytes, state, bytes };
    };
    const nextPending = (
      stateStore: KafkaStreamsProcessorStateStore<Key, KafkaStreamsSuppressionState<Value>>,
    ): KafkaStreamsSuppressionRecord<Key, Value> | undefined => {
      while (queue.size > 0) {
        const oldest = queue.peek()!;
        const state = stateStore.get(oldest.key);
        if (state === null || !state.pending || state.bufferTimeMs !== oldest.bufferTimeMs) {
          queue.pop();
          continue;
        }
        return makeRecord(oldest.key, state, oldest.keyBytes);
      }
      return undefined;
    };
    const emit = (
      stateStore: KafkaStreamsProcessorStateStore<Key, KafkaStreamsSuppressionState<Value>>,
      entry: KafkaStreamsSuppressionRecord<Key, Value>,
      context: KafkaStreamsProcessorContext<Key, Value>,
    ): void => {
      const shouldEmit = entry.state.value !== null || options.kind === 'time-limit';
      if (shouldEmit) {
        context.forward({
          key: entry.key,
          value: entry.state.value,
          timestamp: entry.state.timestamp,
          headers: entry.state.headers,
          ...(entry.state.recordContext === null ? {} : { recordContext: entry.state.recordContext }),
        });
      }
      stateStore.delete(entry.key);
      const removed = queue.pop();
      if (removed === undefined || removed.bufferTimeMs !== entry.state.bufferTimeMs ||
        compareBytes(removed.keyBytes, entry.keyBytes) !== 0) {
        throw new KafkaProtocolError('Kafka Streams suppression buffer ordering became inconsistent');
      }
      pendingCount -= 1;
      pendingBytes -= entry.bytes;
    };
    const enforceConstraints = (
      context: KafkaStreamsProcessorContext<Key, Value>,
      stateStore: KafkaStreamsProcessorStateStore<Key, KafkaStreamsSuppressionState<Value>>,
      streamTimeMs: bigint,
    ): void => {
      const expiryTimeMs = streamTimeMs - durationMs;
      const isOverCapacity = (): boolean =>
        (options.bufferConfig.maxRecords !== null && pendingCount > options.bufferConfig.maxRecords) ||
        (options.bufferConfig.maxBytes !== null && pendingBytes > options.bufferConfig.maxBytes);
      let oldest = nextPending(stateStore);
      while (oldest !== undefined && oldest.state.bufferTimeMs <= expiryTimeMs) {
        emit(stateStore, oldest, context);
        oldest = nextPending(stateStore);
      }
      if (!isOverCapacity()) {
        return;
      }
      if (options.bufferConfig.fullStrategy === 'shutdown') {
        throw new KafkaProtocolError(
          'Kafka Streams suppression buffer exceeded capacity: ' + pendingCount + '/' +
          (options.bufferConfig.maxRecords ?? 'unbounded') + ' records, ' + pendingBytes + '/' +
          (options.bufferConfig.maxBytes ?? 'unbounded') + ' bytes',
        );
      }
      while (isOverCapacity()) {
        oldest = nextPending(stateStore);
        if (oldest === undefined) {
          throw new KafkaProtocolError('Kafka Streams suppression buffer capacity accounting is inconsistent');
        }
        emit(stateStore, oldest, context);
      }
    };
    return {
      init(context) {
        processorContext = context;
        store = context.getStateStore(options.storeName);
        for (const entry of store.all()) {
          if (!entry.value.pending) {
            continue;
          }
          const record = makeRecord(entry.key, entry.value);
          queue.push({
            key: record.key,
            keyBytes: record.keyBytes,
            bufferTimeMs: record.state.bufferTimeMs,
          });
          pendingCount += 1;
          pendingBytes += record.bytes;
        }
      },
      process(record: KafkaStreamsRecord<Key, Value>) {
        if (record.key === null) {
          return;
        }
        const { context, store: stateStore } = requireState();
        const previous = stateStore.get(record.key);
        let bufferTimeMs = record.timestamp;
        if (options.kind === 'window-close') {
          const windowedKey = record.key as {
            readonly window?: { readonly end?: unknown };
          };
          const windowEnd = windowedKey.window?.end;
          if (typeof windowEnd !== 'bigint' || windowEnd < minimumInt64 || windowEnd > maximumInt64) {
            throw new KafkaProtocolError('Kafka Streams window-close suppression requires a windowed table key');
          }
          bufferTimeMs = windowEnd;
        } else if (previous?.pending === true) {
          bufferTimeMs = previous.bufferTimeMs;
        }
        const timestamp = record.timestamp;
        const recordContext: KafkaStreamsRecordContext | null = context.recordMetadata();
        const nextState: KafkaStreamsSuppressionState<Value> = {
          pending: true,
          bufferTimeMs,
          timestamp,
          value: record.value,
          headers: record.headers,
          recordContext,
        };
        const previousEntry = previous?.pending === true
          ? makeRecord(record.key, previous)
          : undefined;
        const nextEntry = makeRecord(record.key, nextState);
        stateStore.put(record.key, nextState);
        if (previousEntry === undefined) {
          queue.push({
            key: nextEntry.key,
            keyBytes: nextEntry.keyBytes,
            bufferTimeMs,
          });
          pendingCount += 1;
        }
        pendingBytes += nextEntry.bytes - (previousEntry?.bytes ?? 0);
        const streamTimeMs = context.currentStreamTimeMs();
        enforceConstraints(context, stateStore, streamTimeMs < timestamp ? timestamp : streamTimeMs);
      },
    };
  };
}
