import assert from 'node:assert/strict';
import test from 'node:test';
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
  assert.throws(() => makeProcessor({ kind: 'window-close' }), /grace period/u);
});
