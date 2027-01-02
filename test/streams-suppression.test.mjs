import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { kafkaStreamsStringSerde } from '../dist/streams/serde.js';
import {
  createKafkaStreamsSuppressionProcessor,
  KafkaStreamsSuppressed,
  KafkaStreamsSuppressionBufferConfig as BufferConfig,
  kafkaStreamsSuppressionStateSerde,
} from '../dist/streams/streams-suppression.js';

const metadata = { topic: 'orders', partition: 2, offset: 17n, leaderEpoch: 3 };
const headers = [{ key: 'text', value: 'hello' }, { key: 'bytes', value: Uint8Array.of(1, 2) }, { key: 'empty', value: null }];

function makeProcessor({ kind = 'time-limit', durationMs = 10, grace, config = BufferConfig.unbounded(), keySerde = kafkaStreamsStringSerde, entries = [] } = {}) {
  const values = new Map(entries.map(({ key, value }) => [Buffer.from(keySerde.serialize(key)).toString('hex'), { key, value }]));
  const keyId = (key) => Buffer.from(keySerde.serialize(key)).toString('hex');
  const store = {
    get: (key) => values.get(keyId(key))?.value ?? null,
    put: (key, value) => values.set(keyId(key), { key, value }),
    delete: (key) => values.delete(keyId(key)),
    all: () => [...values.values()],
  };
  const output = [];
  let streamTime = -(1n << 63n);
  const context = {
    getStateStore: () => store,
    recordMetadata: () => metadata,
    currentStreamTimeMs: () => streamTime,
    forward: (record) => output.push(record),
  };
  const processor = createKafkaStreamsSuppressionProcessor({
    storeName: 'buffer', keySerde, valueSerde: kafkaStreamsStringSerde, bufferConfig: config,
    kind, durationMs, windowGraceMs: grace,
  })();
  processor.init(context);
  return {
    processor, context, store, output,
    process(key, value, timestamp, recordHeaders = []) {
      if (timestamp > streamTime) { streamTime = timestamp; }
      processor.process({ key, value, timestamp, headers: recordHeaders });
    },
  };
}

test('suppression settings retain limits, policy, logging and names independently', () => {
  const config = BufferConfig.maxRecords(3).withMaxBytes(200).withLoggingEnabled({ 'retention.ms': '500' });
  const strict = config.shutDownWhenFull();
  assert.deepEqual([config.policy, config.maxRecords, config.maxBytes, config.fullStrategy], ['eager', 3, 200, 'emit']);
  assert.deepEqual([strict.policy, strict.fullStrategy, strict.logConfig], ['strict', 'shutdown', { 'retention.ms': '500' }]);
  assert.deepEqual([strict.withNoBound().maxRecords, strict.withNoBound().maxBytes], [null, null]);
  assert.equal(strict.emitEarlyWhenFull().policy, 'eager');
  assert.equal(BufferConfig.maxBytes(10).withMaxRecords(2).maxRecords, 2);
  assert.equal(config.withLoggingDisabled().loggingEnabled, false);
  assert.equal(config.withLoggingDisabled().withLoggingEnabled().loggingEnabled, true);
  assert.equal(Object.isFrozen(config), true);
  assert.equal(KafkaStreamsSuppressed.untilTimeLimit(0, config).withName('buffer-1').name, 'buffer-1');
  assert.equal(KafkaStreamsSuppressed.untilWindowCloses(strict).kind, 'window-close');
  for (const value of [-1, 0.5, NaN, Infinity]) {
    assert.throws(() => BufferConfig.maxRecords(value), /record limit/u);
    assert.throws(() => BufferConfig.maxBytes(value), /byte limit/u);
    assert.throws(() => KafkaStreamsSuppressed.untilTimeLimit(value, config), /duration/u);
  }
  assert.throws(() => config.withLoggingEnabled({ invalid: 42 }), /names and values/u);
  assert.throws(() => config.withLoggingEnabled([]), /property record/u);
  assert.throws(() => KafkaStreamsSuppressed.untilTimeLimit(1, {}), /buffer config/u);
  assert.throws(() => KafkaStreamsSuppressed.untilWindowCloses(config), /strict buffer/u);
  assert.throws(() => KafkaStreamsSuppressed.untilWindowCloses(strict).withName('..'), /topic name/u);
});

test('suppression state preserves metadata, typed headers, tombstones and signed timestamps', () => {
  const serde = kafkaStreamsSuppressionStateSerde(kafkaStreamsStringSerde);
  const state = { pending: true, bufferTimeMs: -10n, timestamp: 20n, value: 'value', headers, recordContext: metadata };
  assert.equal(serde.serialize(null), null);
  assert.equal(serde.deserialize(null), null);
  assert.deepEqual(serde.deserialize(serde.serialize(state)), state);
  const tombstone = { ...state, pending: false, value: null, headers: [], recordContext: null };
  assert.deepEqual(serde.deserialize(serde.serialize(tombstone)), tombstone);
  const bytes = Buffer.from(serde.serialize(tombstone));
  for (const [index, value, message] of [[0, 2, /version/u], [1, 8, /flags/u], [22, 2, /context flag/u], [1, 2, /value flag/u]]) {
    const changed = Buffer.from(bytes);
    changed[index] = value;
    assert.throws(() => serde.deserialize(changed), message);
  }
  assert.throws(() => serde.deserialize(bytes.subarray(0, 8)), /truncated/u);
  assert.throws(() => serde.deserialize(Buffer.concat([bytes, Buffer.of(0)])), /trailing/u);
  assert.throws(() => serde.serialize({ ...state, timestamp: 1n << 63n }), /64-bit/u);
  assert.throws(() => serde.serialize({ ...state, recordContext: { ...metadata, partition: -1 } }), /context/u);
  assert.throws(() => serde.serialize({ ...state, headers: [{ key: 'bad', value: 42 }] }), /header value/u);
});

test('suppression state rejects damaged persisted fields and invalid serializers', () => {
  const serde = kafkaStreamsSuppressionStateSerde(kafkaStreamsStringSerde);
  const state = { pending: true, bufferTimeMs: 1n, timestamp: 2n, value: null,
    headers: [{ key: 'a', value: 'x' }], recordContext: null };
  const encoded = Buffer.from(serde.serialize(state));
  const mutate = (change, message) => {
    const bytes = Buffer.from(encoded);
    change(bytes);
    assert.throws(() => serde.deserialize(bytes), message);
  };
  mutate((bytes) => bytes.writeInt32BE(-2, 18), /negative field length/u);
  mutate((bytes) => bytes.writeInt32BE(-1, 23), /invalid header count/u);
  mutate((bytes) => bytes.writeInt32BE(100, 23), /invalid header count/u);
  mutate((bytes) => { bytes.writeInt32BE(-1, 27); bytes[31] = 0; }, /invalid header/u);
  mutate((bytes) => { bytes[32] = 3; }, /invalid header/u);
  mutate((bytes) => bytes.writeInt32BE(-1, 33), /header value must not be null/u);
  mutate((bytes) => { bytes[1] |= 4; }, /context flag does not match/u);

  const withContext = Buffer.from(serde.serialize({ ...state, recordContext: metadata }));
  withContext.writeInt32BE(-1, 23);
  assert.throws(() => serde.deserialize(withContext), /context topic must not be null/u);
  const withValue = Buffer.from(serde.serialize({ ...state, value: 'live' }));
  withValue[1] &= ~2;
  assert.throws(() => serde.deserialize(withValue), /value flag does not match/u);
  const nullSerde = kafkaStreamsSuppressionStateSerde({ serialize: () => null, deserialize: () => null });
  assert.throws(() => nullSerde.serialize({ ...state, value: 'live' }), /encoded a live value as null/u);
  assert.throws(() => nullSerde.deserialize(serde.serialize({ ...state, value: 'live' })), /decoded a live value as null/u);
  for (const [patch, message] of [
    [{ pending: 1 }, /invalid fields/u], [{ timestamp: 1n << 63n }, /signed 64-bit/u],
    [{ recordContext: { ...metadata, partition: -1 } }, /context has invalid fields/u],
    [{ headers: [null] }, /headers have invalid fields/u],
    [{ headers: [{ key: 'a', value: 42 }] }, /header value must be a string, bytes, or null/u],
  ]) {
    assert.throws(() => serde.serialize({ ...state, ...patch }), message);
  }
});

test('time-limit suppression keeps the first deadline and emits the latest value', () => {
  const { process, output, store } = makeProcessor();
  process('a', 'first', 10n, headers);
  process('a', 'latest', 14n, headers);
  process('b', 'second', 19n);
  assert.equal(output.length, 0);
  process('clock', null, 20n);
  assert.deepEqual(output, [{ key: 'a', value: 'latest', timestamp: 14n, headers, recordContext: metadata }]);
  assert.equal(store.get('a'), null);
  process('clock2', 'tick', 30n);
  assert.deepEqual(output.map(({ key, value }) => [key, value]), [['a', 'latest'], ['b', 'second'], ['clock', null]]);
});

test('eager buffers emit oldest entries with deterministic key ties and strict buffers stop', () => {
  const eager = makeProcessor({ durationMs: 100, config: BufferConfig.maxRecords(2) });
  eager.process('z', 'z', 10n);
  eager.process('a', 'a', 10n);
  eager.process('b', 'b', 10n);
  assert.deepEqual(eager.output.map(({ key }) => key), ['a']);
  eager.process('c', 'c', 11n);
  eager.process('d', 'd', 12n);
  assert.deepEqual(eager.output.map(({ key }) => key), ['a', 'b', 'z']);
  const strict = makeProcessor({ durationMs: 100, config: BufferConfig.maxRecords(1).shutDownWhenFull() });
  strict.process('a', 'a', 1n);
  assert.throws(() => strict.process('b', 'b', 2n), /exceeded capacity/u);
  const bytes = makeProcessor({ durationMs: 100, config: BufferConfig.maxBytes(0) });
  bytes.process('a', 'a', 1n);
  assert.deepEqual(bytes.output.map(({ key }) => key), ['a']);
});

test('window-close suppression restores pending state and drops closed tombstones', () => {
  const keySerde = {
    serialize: (key) => Buffer.from(`${key.id}:${key.window.end}`),
    deserialize: (bytes) => { const [id, end] = Buffer.from(bytes).toString().split(':'); return { id, window: { end: BigInt(end) } }; },
  };
  const key = (id, end) => ({ id, window: { end } });
  const pending = (value, end) => ({ pending: true, bufferTimeMs: end, timestamp: 1n, value, headers: [], recordContext: null });
  const instance = makeProcessor({ kind: 'window-close', grace: 5, keySerde, entries: [
    { key: key('a', 10n), value: pending('restored', 10n) },
    { key: key('b', 11n), value: pending(null, 11n) },
    { key: key('done', 1n), value: { ...pending('done', 1n), pending: false } },
  ] });
  instance.process(key('clock', 50n), 'tick', 16n);
  assert.deepEqual(instance.output.map(({ key, value }) => [key.id, value]), [['a', 'restored']]);
  assert.equal(instance.store.get(key('b', 11n)), null);
  assert.throws(() => instance.process({ id: 'bad', window: {} }, 'bad', 17n), /windowed table key/u);
  for (const grace of [undefined, -1, 0.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => makeProcessor({ kind: 'window-close', grace }),
      (error) => error instanceof KafkaProtocolError && /grace period/u.test(error.message));
  }
});

test('suppression orders equal deadlines and validates processor serdes', () => {
  const instance = makeProcessor({ durationMs: 100 });
  for (const key of ['h', 'c', 'g', 'a', 'f', 'b', 'e', 'd']) {
    instance.process(key, key, 10n);
  }
  instance.process('clock', 'tick', 110n);
  assert.deepEqual(instance.output.map(({ key }) => key), ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h']);

  for (const [keySerde, message] of [
    [{ serialize: () => null, deserialize: () => 'key' }, /encoded a live key as null/u],
    [{ serialize: () => Uint8Array.of(1), deserialize: () => null }, /decoded a live key as null/u],
  ]) {
    const invalid = createKafkaStreamsSuppressionProcessor({
      storeName: 'buffer', keySerde, valueSerde: kafkaStreamsStringSerde,
      bufferConfig: BufferConfig.unbounded(), kind: 'time-limit', durationMs: 10, windowGraceMs: undefined,
    })();
    invalid.init({ getStateStore: () => ({ all: () => [], get: () => null }), recordMetadata: () => null });
    assert.throws(() => invalid.process({ key: 'key', value: 'value', timestamp: 1n, headers: [] }), message);
  }
  const processor = createKafkaStreamsSuppressionProcessor({
    storeName: 'buffer', keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde,
    bufferConfig: BufferConfig.unbounded(), kind: 'time-limit', durationMs: 10, windowGraceMs: undefined,
  })();
  processor.process({ key: null, value: 'ignored', timestamp: 1n, headers: [] });
  assert.throws(() => processor.process({ key: 'key', value: 'value', timestamp: 1n, headers: [] }), /not initialized/u);
});

test('suppression drops queue entries removed from the state store', () => {
  const instance = makeProcessor({ durationMs: 10 });
  instance.process('removed', 'old', 1n);
  instance.store.delete('removed');

  instance.process('late', 'late value', -100n);
  assert.deepEqual(instance.output.map(({ key, value }) => [key, value]), [['late', 'late value']]);
  instance.process('removed', 'new', 2n);
  instance.process('clock', 'tick', 12n);
  assert.deepEqual(instance.output.map(({ key, value }) => [key, value]), [
    ['late', 'late value'], ['removed', 'new'],
  ]);
});

test('suppression state round-trips large header lists', () => {
  const serde = kafkaStreamsSuppressionStateSerde(kafkaStreamsStringSerde);
  const state = {
    pending: true, timestamp: 1n, bufferTimeMs: 1n, recordContext: null, value: null,
    headers: Array(70000).fill({ key: 'x', value: null }),
  };
  assert.deepEqual(serde.deserialize(serde.serialize(state)), state);
});
