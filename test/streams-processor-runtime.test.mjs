import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import { KafkaStreamsMetricsRegistry } from '../dist/streams/streams-metrics.js';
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
    { 'runtime.setting': true }, directory, options.metrics ?? {}, options.globalStoreRuntime ?? {}, () => true,
    { recordTaskPunctuation: (...args) => punctuation.push(args) });
  return { runtime, operation: bindings[0].operation, stateValues, punctuation };
}

test('processor context exposes task identity, clocks, serdes and isolated record metadata', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-processor-context-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const metrics = new KafkaStreamsMetricsRegistry({});
  const observed = [];
  const upstream = { topic: 'upstream', partition: 2, offset: 8n, leaderEpoch: 3 };
  let context;
  const { runtime, operation } = runtimeFor(directory, () => ({
    init(ctx) {
      context = ctx;
      assert.equal(ctx.applicationId, 'app');
      assert.equal(ctx.taskId().toString(), '0_0');
      assert.equal(ctx.stateDir(), join(directory, 'app', '0_0'));
      assert.equal(ctx.currentStreamTimeMs(), -1n);
      assert.equal(ctx.currentSystemTimeMs(), 1000n);
      assert.equal(ctx.keySerde(), serde);
      assert.equal(ctx.valueSerde(), serde);
      assert.equal(ctx.metrics(), metrics);
      ctx.schedule(1002n, 5n, 'wall_clock_time', () => {
        assert.equal(ctx.recordMetadata(), null);
        assert.deepEqual(ctx.headers(), []);
        assert.equal(ctx.currentStreamTimeMs(), 12n);
        assert.equal(ctx.currentSystemTimeMs(), 1005n);
      });
    },
    process(record) {
      observed.push(context.recordMetadata());
      assert.equal(context.currentStreamTimeMs(), 12n);
      const headers = context.headers();
      assert.notEqual(headers, record.headers);
      assert.notEqual(headers[0].value, record.headers[0].value);
      headers[0].value[0] = 9;
      assert.equal(record.headers[0].value[0], 1);
    },
  }), new Map(), { metrics });
  const batches = new Map();
  runtime.updateSystemTime(1000n);
  await runtime.syncAssignment(assignment);
  await runtime.initializeAssigned(assignment, batches);
  runtime.advanceStreamTime('orders', 0, 12n, batches);
  runtime.advanceStreamTime('orders', 0, 4n, batches);
  const record = { key: 'key', value: 'value', timestamp: 4n, headers: [{ key: 'h', value: Uint8Array.of(1) }] };
  await runtime.process(operation, [{ ...record, recordContext: upstream },
    { ...record, recordContext: null }, record], source, batches, 0);
  await runtime.process(operation, [record], source, batches, 0, false);
  assert.deepEqual(observed, [upstream, null, source, null]);
  assert.deepEqual(await runtime.punctuateWallClock(1005n, batches, 0, assignment), []);
  assert.equal(context.recordMetadata(), null);
  await runtime.close();
});

test('pending stream punctuation follows the assigned partition and last record source', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-processor-punctuation-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const ticks = [];
  const { runtime, operation } = runtimeFor(directory, () => ({
    init(ctx) {
      ctx.schedule(10n, 'stream_time', (timestamp) => {
        assert.equal(ctx.recordMetadata(), null);
        ticks.push(timestamp);
        ctx.forward({ key: 'tick', value: String(timestamp), timestamp, headers: [] });
      });
    },
    process() {},
  }));
  const batches = new Map();
  await runtime.syncAssignment(assignment);
  await runtime.initializeAssigned(assignment, batches);
  await runtime.punctuatePendingStreamTime(0, source, batches, 0);
  assert.deepEqual(runtime.drainStreamTimePunctuations(), []);

  runtime.advanceStreamTime('orders', 0, 12n, batches);
  await runtime.punctuatePendingStreamTime(0, { ...source, topic: 'other' }, batches, 0);
  await runtime.punctuatePendingStreamTime(1, source, batches, 0);
  await runtime.punctuatePendingStreamTime(0, source, batches, 0);
  const first = runtime.drainStreamTimePunctuations(assignment);
  assert.equal(first.length, 1);
  assert.equal(first[0].source, source);
  assert.deepEqual(first[0].records.map(({ value }) => value), ['12']);

  await runtime.process(operation, [{ key: 'a', value: 'v', timestamp: 12n, headers: [] }], source, batches, 0);
  runtime.advanceStreamTime('orders', 0, 25n, batches);
  await runtime.punctuatePendingStreamTime(0, { ...source, offset: 5n }, batches, 0);
  assert.deepEqual(runtime.drainStreamTimePunctuations(1), []);
  const second = runtime.drainStreamTimePunctuations(0);
  assert.equal(second[0].source, source);
  assert.deepEqual(ticks, [12n, 25n]);
  assert.deepEqual(runtime.drainStreamTimePunctuations(), []);
  await runtime.close();
});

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

test('wall clock punctuation follows assigned tasks and closes every processor after a failure', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-processor-task-close-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const ticks = [];
  const closed = [];
  const failure = new Error('first task close failed');
  const { runtime } = runtimeFor(directory, () => {
    let task;
    return {
      init(ctx) {
        task = ctx.taskId().toString();
        ctx.schedule(task === '0_0' ? 1000n : 2000n, 10n, 'wall_clock_time', () => ticks.push(task));
      },
      process() {},
      close() {closed.push(task); throw task === '0_0' ? failure : new Error('second task close failed');},
    };
  });
  const partitions = [0, 1].map((partition) => ({ topic: 'orders', partition }));
  const batches = new Map();
  runtime.updateSystemTime(1000n);
  await runtime.syncAssignment(partitions);
  await runtime.initializeAssigned(partitions, batches);
  assert.equal(runtime.hasDueWallClockPunctuation(1000n, [partitions[1]]), false);
  assert.deepEqual(await runtime.punctuateWallClock(1000n, batches, 0, [partitions[1]]), []);
  assert.deepEqual(ticks, []);
  assert.equal(runtime.hasDueWallClockPunctuation(1000n, [partitions[0]]), true);
  await runtime.punctuateWallClock(1000n, batches, 0, [partitions[0]]);
  assert.deepEqual(ticks, ['0_0']);
  await assert.rejects(runtime.close(), (error) => error === failure);
  assert.deepEqual(closed, ['0_0', '0_1']);
  await runtime.close();
});

test('processor store iteration rejects an undecodable restored key', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-processor-restored-key-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const storeSerde = {
    serialize: (value) => serde.serialize(value),
    deserialize: (bytes) => bytes?.[0] === 0xff ? null : serde.deserialize(bytes),
  };
  let store;
  const { runtime, operation, stateValues } = runtimeFor(directory, () => ({
    init(ctx) {store = ctx.getStateStore('orders-store');},
    process() {assert.throws(() => store.all(), /has invalid state/u);},
  }), new Map(), { storeSerde });
  stateValues.get('orders-store').get(0).set('ff', { value: 'restored', timestamp: 1n });
  await runtime.syncAssignment(assignment);
  await runtime.initializeAssigned(assignment, new Map());
  await runtime.process(operation, [{ key: 'k', value: 'v', timestamp: 2n, headers: [] }], source, new Map(), 0);
  await runtime.close();
});

test('processor runtime rejects invalid supplier results and application configuration', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-processor-supplier-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  for (const processor of [null, {}, { process: 'invalid' }]) {
    const { runtime } = runtimeFor(directory, () => processor);
    await runtime.syncAssignment(assignment);
    await assert.rejects(runtime.initializeAssigned(assignment, new Map()), /supplier must return an object with process/u);
    await runtime.close();
  }
  for (const config of [null, [], 'invalid']) {
    assert.throws(() => new KafkaStreamsProcessorRuntime('app', new Map(), [], config, {}, directory, {}, {},
      () => true, { recordTaskPunctuation() {} }), /applicationConfig must be a property record/u);
  }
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

test('processor stream time rejects invalid restored state and failed serialization', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-processor-stream-time-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const timeKey = Buffer.from(serde.serialize('__kafka_platform_stream_time__')).toString('hex');

  function setup(storeOverrides = {}) {
    const { operation, stateValues } = runtimeFor(directory, () => ({ process() {} }));
    const originalStore = operation.streamTimeStores[0];
    const timeStore = { ...originalStore, ...storeOverrides };
    const modifiedOperation = { ...operation, streamTimeStores: [timeStore] };
    const runtime = new KafkaStreamsProcessorRuntime('app', stateValues, [{
      operation: modifiedOperation, subtopologyId: 0, sourceTopics: ['orders'],
    }], {}, {}, directory, {}, {}, () => true, { recordTaskPunctuation() {} });
    return { runtime, values: stateValues.get(timeStore.name).get(0), stateValues, timeStore };
  }

  const invalidKey = setup({ keySerde: { serialize: () => null } });
  await invalidKey.runtime.syncAssignment(assignment);
  await assert.rejects(invalidKey.runtime.initializeAssigned(assignment, new Map()), /serialized its key to null/u);
  await invalidKey.runtime.close();

  const invalidState = setup();
  invalidState.values.set(timeKey, { value: 'bad', timestamp: 2n });
  await invalidState.runtime.syncAssignment(assignment);
  await assert.rejects(invalidState.runtime.initializeAssigned(assignment, new Map()), /has invalid state/u);
  await invalidState.runtime.close();

  let keyCalls = 0;
  const invalidWriteKey = setup({ keySerde: {
    serialize: (key) => ++keyCalls === 1 ? serde.serialize(key) : null,
  } });
  await invalidWriteKey.runtime.syncAssignment(assignment);
  await invalidWriteKey.runtime.initializeAssigned(assignment, new Map());
  assert.throws(() => invalidWriteKey.runtime.advanceStreamTime('orders', 0, 3n, new Map()), /serialized its key to null/u);
  await invalidWriteKey.runtime.close();

  const invalidWriteValue = setup({ valueSerde: { serialize: () => null } });
  await invalidWriteValue.runtime.syncAssignment(assignment);
  await invalidWriteValue.runtime.initializeAssigned(assignment, new Map());
  assert.throws(() => invalidWriteValue.runtime.advanceStreamTime('orders', 0, 3n, new Map()), /serialized its time to null/u);
  await invalidWriteValue.runtime.close();

  const missingStore = setup();
  missingStore.stateValues.get(missingStore.timeStore.name).delete(0);
  await missingStore.runtime.syncAssignment(assignment);
  await missingStore.runtime.initializeAssigned(assignment, new Map());
  missingStore.runtime.advanceStreamTime('orders', 0, 3n, new Map());
  assert.equal(missingStore.runtime.getTaskStreamTime('0_0'), 3n);
  await missingStore.runtime.close();
});
