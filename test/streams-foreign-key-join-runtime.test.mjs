import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsBuilder, kafkaStreamsJsonSerde, kafkaStreamsStringSerde } from '../dist/streams/index.js';

function joinProcessors({
  leftKeySerde = kafkaStreamsStringSerde,
  rightValueSerde = kafkaStreamsStringSerde,
} = {}) {
  const builder = new KafkaStreamsBuilder();
  const orders = builder.table('orders', {
    keySerde: leftKeySerde, valueSerde: kafkaStreamsJsonSerde(), storeName: 'orders-store',
  });
  const customers = builder.table('customers', {
    keySerde: kafkaStreamsStringSerde, valueSerde: rightValueSerde, storeName: 'customers-store',
  });
  orders.leftJoin(customers, (_key, order) => order.customer,
    (_key, order, customer) => `${order.amount}:${customer ?? '-'}`,
    { storeName: 'joined', valueSerde: kafkaStreamsStringSerde }).toStream().to('output');
  const operations = builder.build().branches.flatMap(({ operations }) => operations);
  const processors = operations.filter(({ kind }) => kind === 'processor');
  const find = (prefix) => processors.find(({ stateStores }) => stateStores.some(({ name }) => name.startsWith(prefix)));
  return { sequence: find('KTABLE-FK-JOIN-SEQUENCE-'), join: find('FKJOIN-'),
    ordering: processors.find(({ stateStores }) => stateStores.some(({ name }) => name.endsWith('-accepted'))),
    group: operations.find(({ kind }) => kind === 'table-group-by'),
    aggregate: operations.find(({ kind }) => kind === 'table-group-aggregate'),
    map: operations.find(({ kind }) => kind === 'map') };
}

function initialize(operation) {
  const values = new Map();
  const forwarded = [];
  const processor = operation.create();
  const store = {
    get: (key) => values.get(JSON.stringify(key)) ?? null,
    put: (key, value) => values.set(JSON.stringify(key), value),
    delete: (key) => values.delete(JSON.stringify(key)),
  };
  processor.init({ getStateStore: () => store, recordMetadata: () => ({ topic: 'orders', partition: 0 }),
    forward: (record) => forwarded.push(record) });
  return { processor, store, forwarded };
}

test('foreign-key joins emit changed rows and tombstones once', async () => {
  const { join } = joinProcessors();
  const uninitialized = join.create();
  const key = { kind: 'value', value: 'customer-1' };
  const base = { key, timestamp: 10n, headers: [] };
  await uninitialized.process({ ...base, key: null, value: null });
  await assert.rejects(uninitialized.process({ ...base, value: null }), /not initialized/u);

  const { processor, store, forwarded } = initialize(join);
  const row = (key, revision, amount) => ({ key, value: { revision, value: { customer: 'customer-1', amount } } });
  const first = row('order-1', 1n, 10);
  const second = row('order-2', 2n, 20);
  const update = (rows, rightValue) => processor.process({ ...base, value: { rows: new Map(rows), rightValue } });
  await update([['1', first], ['2', second]], 'User03');
  assert.deepEqual(forwarded.splice(0).map(({ key, value }) => [key, value]), [
    ['order-1', { revision: 1n, value: '10:User03' }], ['order-2', { revision: 2n, value: '20:User03' }],
  ]);
  await update([['1', row('order-1', 1n, 10)], ['2', row('order-2', 2n, 20)]], 'User03');
  assert.deepEqual(forwarded, []);
  await update([['1', row('order-1', 3n, 15)]], 'User03');
  assert.deepEqual(forwarded.splice(0).map(({ key, value }) => [key, value]), [
    ['order-2', { revision: 2n, value: null }], ['order-1', { revision: 3n, value: '15:User03' }],
  ]);
  await update([['1', row('order-1', 3n, 15)]], 'User06');
  assert.deepEqual(forwarded.splice(0).map(({ key, value }) => [key, value]),
    [['order-1', { revision: 3n, value: '15:User06' }]]);
  await update([['1', row('order-1', 3n, 15)]], null);
  assert.deepEqual(forwarded.splice(0).map(({ key, value }) => [key, value]),
    [['order-1', { revision: 3n, value: '15:-' }]]);
  await processor.process({ ...base, value: null });
  assert.deepEqual(forwarded.splice(0).map(({ key, value }) => [key, value]),
    [['order-1', { revision: 3n, value: null }]]);
  assert.equal(store.get(key), null);
  await processor.process({ ...base, value: null });
  assert.deepEqual(forwarded, []);
  await assert.rejects(update([['bad', { key: 'bad', value: { revision: 4n, value: null } }]], 'User06'),
    /left revision has no value/u);
});

test('foreign-key revisions advance and older results are ignored', async () => {
  const operations = joinProcessors();
  const sequence = initialize(operations.sequence);
  const record = { key: 'order-1', value: { customer: 'customer-1' }, timestamp: 1n, headers: [] };
  await sequence.processor.process({ ...record, key: null });
  await sequence.processor.process(record);
  await sequence.processor.process({ ...record, value: null });
  assert.deepEqual(sequence.forwarded.map(({ value }) => value), [{ revision: 1n, value: record.value }, null]);
  assert.equal(sequence.store.get('sequence'), 2n);

  const ordering = initialize(operations.ordering);
  const result = (revision, value) => ({ ...record, value: { revision, value } });
  await ordering.processor.process(result(3n, 'latest'));
  await ordering.processor.process(result(2n, 'stale'));
  await ordering.processor.process(result(3n, 'same revision'));
  await ordering.processor.process(result(4n, null));
  assert.deepEqual(ordering.forwarded.map(({ value }) => value), ['latest', 'same revision', null]);
  assert.equal(ordering.store.get('order-1'), 4n);
});

test('foreign-key processors ignore empty records and require initialization for values', () => {
  const operations = joinProcessors();
  const record = { key: 'order-1', value: { customer: 'customer-1' }, timestamp: 1n, headers: [] };
  const sequence = operations.sequence.create();
  assert.doesNotThrow(() => sequence.process({ ...record, key: null }));
  assert.throws(() => sequence.process(record), /sequence processor was not initialized/u);

  const ordering = operations.ordering.create();
  assert.doesNotThrow(() => ordering.process({ ...record, key: null }));
  assert.doesNotThrow(() => ordering.process({ ...record, value: null }));
  assert.throws(() => ordering.process({ ...record, value: { revision: 1n, value: 'order' } }),
    /ordering processor was not initialized/u);
});

test('foreign-key joins validate extracted keys and custom serdes', async () => {
  const text = kafkaStreamsStringSerde;
  const { group, aggregate, map, join } = joinProcessors({
    leftKeySerde: { ...text, serialize: (key) => key === 'invalid' ? null : text.serialize(key) },
    rightValueSerde: { ...text, serialize: (value) => value === 'invalid' ? null : text.serialize(value) },
  });
  const revision = (value) => ({ revision: 1n, value });
  await assert.rejects(group.select('order', revision(null), null), /left revision has no value/u);
  await assert.rejects(group.select('order', revision({}), null), /extractor must return a key or null/u);
  assert.deepEqual((await group.select('order', revision({ customer: null }), null)).key, { kind: 'null' });
  await assert.rejects(map.apply({ key: null, value: 'customer' }, null), /table keys cannot be null/u);

  const row = { key: 'invalid', value: revision({ customer: 'customer' }) };
  assert.throws(() => aggregate.add('customer', row, new Map(), null), /left key serde/u);
  assert.throws(() => aggregate.subtract('customer', row, new Map(), null), /left key serde/u);

  const { processor } = initialize(join);
  const record = { key: { kind: 'value', value: 'customer' }, timestamp: 1n, headers: [] };
  const rows = new Map([['order', { key: 'order', value: revision({ amount: 10 }) }]]);
  await processor.process({ ...record, value: { rows, rightValue: 'User03' } });
  await assert.rejects(processor.process({ ...record, value: { rows, rightValue: 'invalid' } }),
    /value serde serialized a value to null/u);
});
