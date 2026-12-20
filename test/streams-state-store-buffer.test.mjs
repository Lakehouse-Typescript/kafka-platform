import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsStateStoreBuffer } from '../dist/streams/streams-state-store-buffer.js';

const stored = (value, headers = []) => ({value, timestamp: 1n, headers});
const serde = {
  serialize(value) {
    if (value === 'unserializable') {throw new Error('cannot serialize');}
    return value === null ? null : Buffer.from(String(value));
  },
  deserialize(value) {return value === null ? null : Buffer.from(value).toString();},
};
const store = (name, loggingEnabled = true) => ({
  name, sourceTopic: name, keySerde: serde, valueSerde: serde, loggingEnabled, headersAware: true,
});
function setup(stores = [store('logged')]) {
  const values = new Map(stores.map(({name}) => [name, new Map([[0, new Map()]])]));
  const buffer = new KafkaStreamsStateStoreBuffer(stores);
  const view = buffer.wrap(values);
  return {buffer, values, view, partition: view.get(stores[0].name).get(0)};
}
function deferred() {
  let resolve;
  const promise = new Promise((complete) => {resolve = complete;});
  return {promise, resolve};
}

test('state-store views expose transactional map operations and byte counts', async () => {
  const {buffer, values, view, partition} = setup();
  const updates = [];
  buffer.observeStoreBytes('logged', (bytes) => updates.push(bytes));
  const original = stored('original');
  partition.set('01', original);
  assert.equal(values.get('logged').get(0).get('01'), original);
  assert.equal(view.get('logged'), view.get('logged'));
  assert.equal(view.get('logged').get(0), partition);
  for (const map of [view, view.get('logged'), partition]) {
    assert.equal(Object.prototype.toString.call(map), '[object Map]');
    assert.equal(map.toString(), '[object Map]');
    assert.ok(map instanceof Map);
  }
  assert.throws(() => buffer.begin(), /context is missing/u);

  await buffer.runInTransaction(async () => {
    buffer.begin();
    assert.throws(() => buffer.begin(), /already has an active transaction/u);
    assert.equal(partition.has('01'), true);
    assert.equal(partition.delete('ff'), false);
    partition.set('02', stored('two', [{key: 'source', value: 'web'}]));
    const firstBytes = buffer.uncommittedBytes;
    assert.ok(firstBytes > 0);
    assert.equal(buffer.bytesForStore('logged'), firstBytes);
    partition.set('02', stored('unserializable'));
    assert.ok(buffer.uncommittedBytes > firstBytes);
    assert.equal(partition.delete('01'), true);
    assert.equal(partition.delete('01'), false);
    assert.equal(partition.size, 1);
    assert.deepEqual([...partition.keys()], ['02']);
    assert.deepEqual([...partition.values()].map(({value}) => value), ['unserializable']);
    assert.deepEqual([...partition.entries()].map(([key]) => key), ['02']);
    const visited = [];
    partition.forEach((value, key, map) => {visited.push([key, value.value, map === partition]);});
    assert.deepEqual(visited, [['02', 'unserializable', true]]);
    assert.equal(values.get('logged').get(0).has('01'), true);
    assert.equal(values.get('logged').get(0).has('02'), false);
    buffer.commit();
    assert.equal(buffer.uncommittedBytes, 0);
    buffer.commit();
  });
  assert.equal(values.get('logged').get(0).has('01'), false);
  assert.equal(values.get('logged').get(0).get('02').value, 'unserializable');
  assert.equal(updates.at(-1), 0);
  assert.equal(buffer.bytesForStore('logged'), 0);

  await buffer.runInTransaction(async () => {
    buffer.begin();
    partition.set('03', stored('three'));
    partition.clear();
    assert.equal(partition.size, 0);
    buffer.abort();
  });
  assert.deepEqual([...partition].map(([key]) => key), ['02']);
  assert.equal(updates.at(-1), 0);
  const partitions = view.get('logged');
  assert.equal([...partitions.values()][0], partition);
  assert.equal([...partitions.entries()][0][1], partition);
  const seen = [];
  partitions.forEach((value, key, map) => seen.push([key, value === partition, map === partitions]));
  assert.deepEqual(seen, [[0, true, true]]);
  partitions.set(1, partition);
  assert.equal(values.get('logged').get(1), values.get('logged').get(0));
  view.set('copy', partitions);
  assert.equal(values.get('copy'), values.get('logged'));
});

test('state-store transactions isolate concurrent work and release bytes on failure', async () => {
  const {buffer, values, partition} = setup();
  const ready = deferred();
  const finish = deferred();
  const first = buffer.runInTransaction(async () => {
    buffer.begin();
    partition.set('01', stored('first'));
    ready.resolve();
    await finish.promise;
    assert.equal(partition.get('02').value, 'second');
    throw new Error('rollback');
  });
  await ready.promise;
  assert.equal(partition.get('01').value, 'first');
  assert.ok(buffer.uncommittedBytes > 0);
  await buffer.runInTransaction(async () => {
    buffer.begin();
    assert.equal(partition.has('01'), false);
    partition.set('02', stored('second'));
    buffer.commit();
  });
  finish.resolve();
  await assert.rejects(first, /rollback/u);
  assert.deepEqual([...values.get('logged').get(0)].map(([key]) => key), ['02']);
  assert.equal(buffer.uncommittedBytes, 0);
});

test('replacing a value with the same serialized size keeps byte accounting stable', async () => {
  const {buffer, values, partition} = setup();
  const updates = [];
  buffer.observeStoreBytes('logged', (bytes) => updates.push(bytes));

  await buffer.runInTransaction(async () => {
    buffer.begin();
    partition.set('01', stored('one'));
    const bytes = buffer.uncommittedBytes;
    assert.ok(bytes > 0);
    partition.set('01', stored('two'));
    assert.equal(buffer.uncommittedBytes, bytes);
    assert.equal(buffer.bytesForStore('logged'), bytes);
    assert.deepEqual(updates, [bytes]);
    buffer.commit();
  });

  assert.equal(values.get('logged').get(0).get('01').value, 'two');
  assert.equal(buffer.uncommittedBytes, 0);
  assert.equal(updates.at(-1), 0);
});

test('unlogged-only transactions buffer only unlogged stores', async () => {
  const {buffer, values, view, partition} = setup([store('logged'), store('unlogged', false)]);
  const unlogged = view.get('unlogged').get(0);
  await buffer.runInTransaction(async () => {
    buffer.begin(true);
    partition.set('01', stored('logged'));
    unlogged.set('02', stored('unlogged'));
    assert.equal(buffer.bytesForStore('logged'), 0);
    assert.ok(buffer.bytesForStore('unlogged') > 0);
    buffer.abort();
  });
  assert.equal(values.get('logged').get(0).get('01').value, 'logged');
  assert.equal(values.get('unlogged').get(0).has('02'), false);

  const loggedOnly = setup();
  await loggedOnly.buffer.runInTransaction(async () => {
    loggedOnly.buffer.begin(true);
    loggedOnly.partition.set('01', stored('direct'));
    assert.equal(loggedOnly.buffer.uncommittedBytes, 0);
  });
  assert.equal(loggedOnly.values.get('logged').get(0).get('01').value, 'direct');
});

test('unregistered state maps remain directly accessible through the view', async () => {
  const { buffer, view } = setup();
  const external = new Map();
  view.set('external', new Map([[0, external]]));
  assert.equal(view.get('external').get(0), external);
  await buffer.runInTransaction(async () => {
    buffer.begin();
    view.get('external').get(0).set('01', stored('external'));
    assert.equal(buffer.uncommittedBytes, 0);
    buffer.abort();
  });
  assert.equal(external.get('01').value, 'external');
});
