import assert from 'node:assert/strict';
import test from 'node:test';
import { kafkaStreamsStringSerde as serde } from '../dist/streams/serde.js';
import { KafkaStreamsGlobalStoreRuntime } from '../dist/streams/streams-global-store-runtime.js';
import { KafkaStreamsRestoreListenerRuntime } from '../dist/streams/streams-restore-listener-runtime.js';

const tick = () => new Promise((resolve) => setImmediate(resolve));
const partition = { topic: 'products', partition: 0 };
const record = (offset, key, value) => ({ ...partition, offset, timestamp: offset + 100n,
  key: key === null ? null : Buffer.from(key), value: value === null ? null : Buffer.from(value), headers: [] });
const stores = ['catalog', 'search'].map((name) => ({ name, sourceTopic: 'products', keySerde: serde, valueSerde: serde }));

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
  assert.equal(runtime.lookup('search', Buffer.from('b')).value, 'banana');
  assert.equal(runtime.position('search').getPartitionPositions('products').get(0), 2n);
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
