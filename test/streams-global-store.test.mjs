import assert from 'node:assert/strict';
import test from 'node:test';
import { kafkaStreamsJsonSerde, kafkaStreamsStringSerde as serde } from '../dist/streams/serde.js';
import { KafkaStreamsGlobalStoreRuntime } from '../dist/streams/streams-global-store-runtime.js';
import { KafkaStreamsRestoreListenerRuntime } from '../dist/streams/streams-restore-listener-runtime.js';
import { offsetKey } from '../dist/streams/streams-runtime-utils.js';

const tick = () => new Promise((resolve) => setImmediate(resolve));
const partition = { topic: 'products', partition: 0 };
const record = (offset, key, value) => ({ ...partition, offset, timestamp: offset + 100n,
  key: key === null ? null : Buffer.from(key), value: value === null ? null : Buffer.from(value), headers: [] });
const stores = ['catalog', 'search'].map((name) => ({ name, sourceTopic: 'products', keySerde: serde, valueSerde: serde }));

test('global tables keep adjacent 64-bit JSON keys separate through updates and tombstones', () => {
  const json = kafkaStreamsJsonSerde({ integers: 'bigint' });
  const store = { name: 'catalog', sourceTopic: 'products', keySerde: json, valueSerde: json };
  const runtime = new KafkaStreamsGlobalStoreRuntime(new Map(), [store], {}, 'read_uncommitted', {});
  runtime.apply([store], [
    record(0n, '{"id":9007199254740992}', '{"stock":11}'),
    record(1n, '{"id":9007199254740993}', '{"stock":12}'),
    record(2n, '{"id":9007199254740992}', '{"stock":13}'),
  ]);
  runtime.markReady();
  const catalog = runtime.store('catalog', () => true);
  assert.equal(catalog.approximateNumEntries(), 2n);
  assert.deepEqual(catalog.get({ id: 9007199254740992n }).value, { stock: 13n });
  runtime.apply([store], [record(3n, '{"id":9007199254740992}', null)]);
  assert.equal(catalog.get({ id: 9007199254740992n }), null);
  assert.deepEqual(catalog.get({ id: 9007199254740993n }).value, { stock: 12n });
});

test('global stores restore to a snapshot, apply buffered updates and expose ordered reads', async () => {
  const events = [];
  const listeners = new KafkaStreamsRestoreListenerRuntime();
  listeners.setStateRestoreListener({
    onRestoreStart: (part, name, start, end) => events.push(['start', name, start, end]),
    onBatchRestored: (part, name, end, count) => events.push(['batch', name, end, count]),
    onRestoreEnd: (part, name, count) => events.push(['end', name, count]),
  });
  let offset = 0n;
  let polls = 0;
  let closed = 0;
  const actions = [];
  const consumer = {
    async partitionsFor() {return [{ partitionIndex: 0 }];},
    async assign(parts) {actions.push(['assign', parts]);},
    async beginningOffsets() {return [{ ...partition, offset: 0n }];},
    async seek(part, at) {offset = at; actions.push(['seek', at]);},
    async endOffsets() {return [{ ...partition, offset: 2n }];},
    async position() {return offset;},
    pause(parts) {actions.push(['pause', parts]);},
    resume(parts) {actions.push(['resume', parts]);},
    async poll({ signal }) {
      if (polls++ === 0) {
        offset = 3n;
        return [record(0n, 'a', 'apple'), record(1n, 'b', 'banana'), record(2n, 'a', null)];
      }
      if (polls === 2) {
        return [record(3n, 'b', 'ripe banana')];
      }
      return new Promise((_, reject) => {
        if (signal.aborted) {reject(signal.reason);}
        else {signal.addEventListener('abort', () => reject(signal.reason), { once: true });}
      });
    },
    async close() {closed++;},
  };
  const client = { consumer(options) {
    assert.equal(options.autoOffsetReset, 'earliest');
    assert.equal(options.isolationLevel, 'read_committed');
    return consumer;
  } };
  const runtime = new KafkaStreamsGlobalStoreRuntime(new Map([['products', client]]), stores, {}, 'read_committed', listeners);
  const catalog = runtime.store('catalog', () => true);
  assert.throws(() => catalog.get('a'), /not available/u);
  await runtime.prepare(new AbortController().signal);
  assert.deepEqual(events.filter(([type]) => type === 'start').map((event) => event.slice(1)),
    [['catalog', 0n, 2n], ['search', 0n, 2n]]);
  assert.deepEqual(events.filter(([type]) => type === 'end').map((event) => event.slice(1)),
    [['catalog', 2n], ['search', 2n]]);
  assert.deepEqual(actions.map(([action]) => action), ['assign', 'seek', 'pause', 'resume']);
  runtime.markReady();
  assert.deepEqual(catalog.get('a'), { value: 'apple', timestamp: 100n });
  assert.deepEqual(catalog.all().map(({ key }) => key), ['a', 'b']);
  assert.deepEqual(catalog.reverseAll().map(({ key }) => key), ['b', 'a']);
  assert.deepEqual(catalog.range('a', 'b').map(({ key }) => key), ['a', 'b']);
  assert.deepEqual(catalog.reverseRange('a', 'b').map(({ key }) => key), ['b', 'a']);
  assert.deepEqual(catalog.range('b', 'a'), []);
  assert.deepEqual(catalog.reverseRange('b', 'a'), []);
  assert.deepEqual(catalog.prefixScan('a', serde).map(({ key }) => key), ['a']);
  assert.equal(catalog.approximateNumEntries(), 2n);
  assert.equal(catalog.readOnly('READ_COMMITTED'), catalog);
  assert.throws(() => catalog.prefixScan(null, serde), /prefix/u);
  assert.throws(() => catalog.get(null), /must not be null/u);
  assert.throws(() => catalog.readOnly('invalid'));
  assert.throws(() => runtime.store('missing', () => true));
  assert.throws(() => runtime.position('missing'));
  assert.throws(() => runtime.lookup('missing', Buffer.from('a')));
  const controller = new AbortController();
  runtime.start(controller);
  await tick();
  assert.equal(catalog.get('a'), null);
  assert.equal(runtime.lookup('search', Buffer.from('b')).value, 'ripe banana');
  assert.equal(runtime.position('search').getPartitionPositions('products').get(0), 3n);
  controller.abort();
  await runtime.close();
  assert.equal(closed, 1);
  assert.throws(() => catalog.all(), /not available/u);
});

test('global restoration reports missing clients and suspends on cancellation', async () => {
  const listeners = new KafkaStreamsRestoreListenerRuntime();
  const events = [];
  listeners.setStateRestoreListener({
    onRestoreStart() {events.push('start');}, onBatchRestored() {}, onRestoreEnd() {},
    onRestoreSuspended() {events.push('suspended');},
  });
  const missing = new KafkaStreamsGlobalStoreRuntime(new Map(), stores, {}, 'read_uncommitted', listeners);
  await assert.rejects(missing.prepare(new AbortController().signal), /has no client/u);
  const controller = new AbortController();
  const failure = new Error('cancelled');
  const consumer = {
    async partitionsFor() {return [{ partitionIndex: 0 }];}, async assign() {},
    async beginningOffsets() {return [];}, async seek() {},
    async endOffsets() {return [{ ...partition, offset: 1n }];}, async position() {return 0n;},
    async poll() {controller.abort(failure); throw failure;}, async close() {},
  };
  const runtime = new KafkaStreamsGlobalStoreRuntime(new Map([['products', { consumer: () => consumer }]]),
    stores, {}, 'read_uncommitted', listeners);
  await assert.rejects(runtime.prepare(controller.signal), (error) => error === failure);
  assert.deepEqual(events, ['start', 'start', 'suspended', 'suspended']);
  await runtime.close();
});

test('global store updates honor restore bounds and serde nulls', () => {
  const store = {
    name: 'catalog', sourceTopic: 'products',
    keySerde: {
      deserialize: (bytes) => Buffer.from(bytes).toString() === 'filtered' ? null : Buffer.from(bytes).toString(),
      serialize: (key) => key === 'invalid' ? null : Buffer.from(key),
    },
    valueSerde: {
      deserialize: (bytes) => Buffer.from(bytes).toString() === 'filtered' ? null : Buffer.from(bytes).toString(),
      serialize: (value) => Buffer.from(value),
    },
  };
  const runtime = new KafkaStreamsGlobalStoreRuntime(new Map(), [store], {}, 'read_uncommitted', {});
  const batches = runtime.apply([store], [
    record(0n, 'a', 'apple'), record(1n, 'b', 'banana'), record(2n, null, 'ignored'),
    record(3n, 'filtered', 'ignored'), record(4n, 'a', null), record(5n, 'b', 'filtered'),
    record(6n, 'c', 'cherry'), record(7n, 'later', 'outside snapshot'),
  ], new Map([[offsetKey('products', 0), 7n]]));
  assert.deepEqual(batches.get('catalog').get(0), { endOffset: 6n, count: 7n });
  assert.equal(runtime.position('catalog').getPartitionPositions('products').get(0), 6n);
  runtime.markReady();
  const catalog = runtime.store('catalog', () => true);
  assert.equal(catalog.get('a'), null);
  assert.equal(catalog.get('b'), null);
  assert.deepEqual(catalog.get('c'), { value: 'cherry', timestamp: 106n });
  assert.equal(catalog.get('later'), null);
  assert.throws(() => runtime.apply([store], [record(8n, 'invalid', 'value')]), /serialized.*to null/u);
  assert.throws(() => runtime.apply([{ ...store, name: 'missing' }], [record(9n, 'key', 'value')]), /not registered/u);
});

test('global store restoration closes clients when a source has no partitions', async () => {
  let closes = 0;
  const consumer = {
    async partitionsFor() { return []; },
    async close() { closes += 1; },
  };
  const runtime = new KafkaStreamsGlobalStoreRuntime(
    new Map([['products', { consumer: () => consumer }]]), stores, {}, 'read_uncommitted', {},
  );
  await assert.rejects(runtime.prepare(new AbortController().signal), /source products has no partitions/u);
  await runtime.close();
  assert.equal(closes, 1);
});

test('global store background failures abort processing and survive close failures', async () => {
  const failure = new Error('poll failed');
  const closeFailure = new Error('close failed');
  const controller = new AbortController();
  let closes = 0;
  const consumer = {
    async partitionsFor() { return [{ partitionIndex: 0 }]; },
    async assign() {},
    async beginningOffsets() { return [{ ...partition, offset: 0n }]; },
    async seek() {},
    async endOffsets() { return [{ ...partition, offset: 0n }]; },
    async position() { return 0n; },
    pause() {},
    resume() {},
    async poll() { throw failure; },
    async close() { closes += 1; throw closeFailure; },
  };
  const runtime = new KafkaStreamsGlobalStoreRuntime(
    new Map([['products', { consumer: () => consumer }]]), stores, {}, 'read_uncommitted', new KafkaStreamsRestoreListenerRuntime(),
  );
  await runtime.prepare(controller.signal);
  runtime.markReady();
  runtime.start(controller);
  await tick();
  assert.equal(controller.signal.reason, failure);
  await assert.rejects(runtime.close(), (cause) => cause === failure);
  assert.equal(closes, 1);

  const closing = new KafkaStreamsGlobalStoreRuntime(
    new Map([['products', { consumer: () => consumer }]]), stores, {}, 'read_uncommitted', new KafkaStreamsRestoreListenerRuntime(),
  );
  await closing.prepare(new AbortController().signal);
  await assert.rejects(closing.close(), (cause) => cause === closeFailure);
  assert.equal(closes, 2);
});

test('global store lookups reject invalid serialized keys and restored entries', () => {
  let invalidRestoredKey = false;
  const store = {
    name: 'catalog', sourceTopic: 'products',
    keySerde: {
      serialize: (key) => key === 'invalid' ? null : serde.serialize(key),
      deserialize: (bytes) => invalidRestoredKey ? null : serde.deserialize(bytes),
    },
    valueSerde: serde,
  };
  const runtime = new KafkaStreamsGlobalStoreRuntime(new Map(), [store], {}, 'read_uncommitted', {});
  runtime.apply([store], [record(0n, 'a', 'apple')]);
  invalidRestoredKey = true;
  runtime.markReady();
  const catalog = runtime.store('catalog', () => true);
  assert.throws(() => catalog.get('invalid'), /lookup key to null/u);
  assert.throws(() => catalog.prefixScan('a', { serialize: () => null }), /prefix serde returned null/u);
  assert.throws(() => catalog.all(), /contains invalid state/u);
});
