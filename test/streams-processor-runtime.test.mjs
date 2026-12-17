import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import {
  createKafkaStreamsProcessorBindings, KafkaStreamsProcessorRuntime, resolveKafkaStreamsStateDirectory,
  validateKafkaStreamsApplicationId, validateKafkaStreamsProcessingGuarantee, validateKafkaStreamsReplicationFactor,
} from '../dist/streams/streams-processor-runtime.js';

const serde = kafkaStreamsStringSerde;
const assignment = [{ topic: 'orders', partition: 0 }];
const source = { topic: 'orders', partition: 0, offset: 4n, leaderEpoch: 2 };

function runtimeFor(directory, factory, stateValues = new Map(), options = {}) {
  const builder = new KafkaStreamsBuilder();
  builder.stream('orders', { keySerde: serde, valueSerde: serde }).process(factory, {
    keySerde: serde, valueSerde: serde,
    stateStores: [{ name: 'orders-store', keySerde: options.storeSerde ?? serde,
      valueSerde: options.storeSerde ?? serde, storeFormat: options.storeFormat ?? 'HEADERS' }],
  }).to('output');
  const bindings = createKafkaStreamsProcessorBindings(builder.build(), (name) => name);
  for (const store of [...bindings[0].operation.stateStores, ...bindings[0].operation.streamTimeStores]) {
    if (!stateValues.has(store.name)) {stateValues.set(store.name, new Map([[0, new Map()]]));}
  }
  const punctuation = [];
  const runtime = new KafkaStreamsProcessorRuntime('app', stateValues, bindings, { 'custom.setting': 'yes' },
    { 'runtime.setting': true }, directory, {}, options.globalStoreRuntime ?? {}, () => true,
    { recordTaskPunctuation: (...args) => punctuation.push(args) });
  return { runtime, operation: bindings[0].operation, stateValues, punctuation };
}

test('processor state, metadata and punctuation follow task lifecycle', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-processor-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  let context;
  let store;
  let cancelled;
  let closed = 0;
  const factory = () => ({
    init(ctx) {
      context = ctx;
      store = ctx.getStateStore('orders-store');
      assert.equal(ctx.getStateStore('orders-store'), store);
      assert.equal(ctx.appConfigsWithPrefix('custom.').setting, 'yes');
      assert.equal(ctx.appConfigs()['runtime.setting'], true);
      assert.equal(ctx.recordMetadata(), null);
      assert.throws(() => ctx.getStateStore('missing'), KafkaProtocolError);
      assert.throws(() => ctx.schedule(0n, 'stream_time', () => {}), KafkaProtocolError);
      ctx.schedule(10n, 'stream_time', (timestamp) => ctx.forward({ key: 'stream', value: String(timestamp), timestamp }));
      cancelled = ctx.schedule(1000n, 5n, 'wall_clock_time', (timestamp) => ctx.forward({ key: 'wall', value: String(timestamp), timestamp }));
    },
    process(record) {
      assert.deepEqual(context.recordMetadata(), source);
      assert.deepEqual(context.headers(), record.headers);
      store.put(record.key, record.value);
      store.putWithHeaders('b', 'second', [{ key: 'explicit', value: 'header' }]);
      assert.equal(store.get('a'), 'first');
      assert.equal(store.getWithHeaders('a').timestamp, 15n);
      assert.deepEqual(store.range('a', 'b').map(({ key }) => key), ['a', 'b']);
      assert.deepEqual(store.range('z', 'a'), []);
      assert.equal(store.approximateNumEntries(), 2n);
      assert.equal(store.delete('b'), 'second');
      assert.deepEqual(store.all().map(({ key }) => key), ['a']);
      context.commit();
      context.forward(record);
    },
    close() {closed += 1;},
  });
  const { runtime, operation, stateValues, punctuation } = runtimeFor(directory, factory);
  const batches = new Map();
  runtime.updateSystemTime(1000n);
  await runtime.syncAssignment(assignment);
  await runtime.initializeAssigned(assignment, batches);
  runtime.advanceStreamTime('orders', 0, 15n, batches);
  const record = { key: 'a', value: 'first', timestamp: 15n, headers: [{ key: 'source', value: 'x' }] };
  assert.deepEqual(await runtime.process(operation, [record], source, batches, 0), [record]);
  const streamEvents = [];
  await runtime.processPendingStreamTimePunctuations((event) => streamEvents.push(event), 0);
  assert.equal(streamEvents[0].records[0].key, 'stream');
  assert.equal(runtime.hasDueWallClockPunctuation(1000n, assignment), true);
  const wall = await runtime.punctuateWallClock(1000n, batches, 0, assignment);
  assert.equal(wall[0].records[0].key, 'wall');
  cancelled.cancel();
  assert.equal(runtime.hasDueWallClockPunctuation(2000n), false);
  assert.ok(punctuation.length >= 2);
  assert.ok(batches.size >= 1);
  assert.throws(() => context.forward(record), KafkaProtocolError);
  assert.throws(() => store.put('x', 'y'), KafkaProtocolError);
  await runtime.close();
  assert.equal(closed, 1);
  assert.throws(() => context.schedule(1n, 'stream_time', () => {}), KafkaProtocolError);
  const restored = runtimeFor(directory, factory, stateValues);
  await restored.runtime.syncAssignment(assignment);
  await restored.runtime.initializeAssigned(assignment, new Map());
  assert.equal(restored.runtime.getTaskStreamTime('0_0'), 15n);
  await restored.runtime.close();
});

test('processor initialization failures close the supplier and validate configuration', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-processor-failure-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  let closed = 0;
  const failure = new Error('init failed');
  const { runtime } = runtimeFor(directory, () => ({
    init() {throw failure;}, process() {}, close() {closed += 1;},
  }));
  await runtime.syncAssignment(assignment);
  await assert.rejects(runtime.initializeAssigned(assignment, new Map()), (error) => error === failure);
  assert.equal(closed, 1);
  await runtime.close();
  assert.throws(() => resolveKafkaStreamsStateDirectory(''), KafkaProtocolError);
  assert.throws(() => validateKafkaStreamsApplicationId(' '), KafkaProtocolError);
  assert.throws(() => validateKafkaStreamsProcessingGuarantee('other'), KafkaProtocolError);
  assert.throws(() => validateKafkaStreamsReplicationFactor(0, 'store'), KafkaProtocolError);
  validateKafkaStreamsReplicationFactor(-1, 'store');
});

test('processor contexts validate punctuation, store access, and serialization', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-processor-validation-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const storeSerde = {
    serialize: (value) => value === 'unserializable' ? null : serde.serialize(value),
    deserialize: (value) => serde.deserialize(value),
  };
  for (const storeFormat of ['TIMESTAMPED', 'HEADERS']) {
    const globalStore = {};
    const globalCalls = [];
    let context;
    let store;
    const { runtime, operation, stateValues } = runtimeFor(directory, () => ({
      init(ctx) {
        context = ctx;
        store = ctx.getStateStore('orders-store');
        assert.throws(() => ctx.appConfigsWithPrefix(null), /prefix must be a string/u);
        assert.throws(() => ctx.getStateStore(''), /store name must be non-empty/u);
        assert.throws(() => ctx.getGlobalStore(''), /global store name must be non-empty/u);
        assert.equal(ctx.getGlobalStore('customers'), globalStore);
        assert.equal(ctx.getGlobalStore('customers'), globalStore);
        for (const [args, message] of [
          [[], /schedule requires/u], [[0n, 'stream_time', () => {}], /interval/u],
          [[1n, 'invalid', () => {}], /punctuation type/u], [[1n, 'stream_time', null], /callback/u],
          [['invalid', 1n, 'stream_time', () => {}], /start time/u],
          [[1n, 'wall_clock_time', () => {}], /punctuation time/u],
        ]) {assert.throws(() => ctx.schedule(...args), message);}
      },
      process() {
        assert.throws(() => store.put(null, 'value'), /key must not be null/u);
        assert.throws(() => store.put('unserializable', 'value'), /serialized a non-null key to null/u);
        assert.throws(() => store.put('key', 'unserializable'), /serialized a live value to null/u);
        if (storeFormat === 'HEADERS') {
          assert.throws(() => store.putWithHeaders('key', 'value', null), /headers must be an array/u);
        } else {
          assert.throws(() => store.putWithHeaders('key', 'value', []), /not headers-aware/u);
          assert.throws(() => store.getWithHeaders('key'), /not headers-aware/u);
        }
        store.put('key', 'value');
        assert.deepEqual(store.range(null, null), [{ key: 'key', value: 'value' }]);
        store.put('key', null);
        assert.equal(store.get('key'), null);
      },
    }), new Map(), { storeFormat, storeSerde, globalStoreRuntime: {
      store(name, isRunning) {globalCalls.push([name, isRunning()]); return globalStore;},
    } });
    runtime.updateSystemTime((1n << 63n) - 1n);
    await runtime.syncAssignment(assignment);
    await runtime.initializeAssigned(assignment, new Map());
    assert.deepEqual(globalCalls, [['customers', true]]);
    const values = stateValues.get('orders-store').get(0);
    stateValues.get('orders-store').delete(0);
    assert.throws(() => store.get('key'), /not restored for partition/u);
    stateValues.get('orders-store').set(0, values);
    await runtime.process(operation, [{ key: 'key', value: 'value', timestamp: 1n }], source, new Map(), 0);
    await runtime.close();
    assert.throws(() => context.schedule(1n, 'stream_time', () => {}), /after close/u);
  }
});
