import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde as serde } from '../dist/streams/index.js';

const serdes = { keySerde: serde, valueSerde: serde };
const record = { key: 'order-1', value: 'customer-1', timestamp: 10n, headers: [] };

test('groupBy selects keys and materializes a repartitioned table', async () => {
  const builder = new KafkaStreamsBuilder();
  const stream = builder.stream('orders', serdes);
  for (const action of [() => stream.groupBy(null), () => stream.groupBy(() => '', null),
    () => stream.groupBy(() => '', { name: '' })]) {assert.throws(action, KafkaProtocolError);}
  const table = stream.groupBy((_key, value) => value, { ...serdes, name: 'customers' }).count({ storeName: 'counts' });
  const result = table.toStream();
  assert.equal(result.stateStoreForTable().name, 'counts');
  result.to((key) => 'out-' + key);
  const topology = builder.build();
  assert.ok(topology.repartitionTopics.length > 0);
  const branch = topology.branches.find(({ sinkTopicExtractor }) => sinkTopicExtractor);
  assert.equal(branch.sinkTopicExtractor('customer-1', record.value), 'out-customer-1');
  const mapping = topology.branches.flatMap(({ operations }) => operations).find(({ kind }) => kind === 'map');
  assert.deepEqual(await mapping.apply(record, null), { key: 'customer-1', value: 'customer-1' });
});

test('stream transformations preserve filter direction and dynamic sink options', async () => {
  const builder = new KafkaStreamsBuilder();
  const stream = builder.stream('orders', serdes);
  assert.equal(stream.stateStoreForTable(), undefined);
  assert.throws(() => stream.to(null), KafkaProtocolError);
  assert.throws(() => stream.to(''), KafkaProtocolError);
  assert.throws(() => stream.to('out', null), KafkaProtocolError);
  assert.throws(() => stream.to('out', { partitioner: 1 }), KafkaProtocolError);
  stream.filterNot(({ value }) => value === 'skip').flatMap((entry) => [entry, { ...entry, key: 'copy' }])
    .to((key) => 'out-' + key, { partitioner: () => 1 });
  const [branch] = builder.build().branches;
  const [filter, flatMap] = branch.operations;
  assert.equal(filter.negate, true);
  assert.equal(await filter.apply(record, null), false);
  assert.equal([...await flatMap.apply(record, null)].length, 2);
  assert.equal(branch.sinkPartitioner(), 1);
  assert.equal(branch.sinkTopicExtractor('a', 'b'), 'out-a');
});

test('table materialization retains its store through transformations', () => {
  const builder = new KafkaStreamsBuilder();
  const table = builder.stream('orders', serdes).selectKey((_key, value) => value, { keySerde: serde })
    .toTable({ storeName: 'orders-table' });
  const mapped = table.mapValues((value) => value, { storeName: 'mapped' });
  assert.equal(table.toStream().stateStoreForTable().name, 'orders-table');
  assert.equal(mapped.toStream().stateStoreForTable().name, 'mapped');
  mapped.toStream().to('out');
  assert.ok(builder.build().repartitionTopics.length > 0);
});

test('reduce uses the first value and passes later values and context to the reducer', async () => {
  const builder = new KafkaStreamsBuilder();
  const grouped = builder.stream('orders', serdes).groupBy((_key, value) => value, serdes);
  assert.throws(() => grouped.reduce(null), KafkaProtocolError);
  const calls = [];
  grouped.reduce(async (previous, next, context) => {
    calls.push({ previous, next, context });
    return previous + next;
  }, { storeName: 'combined' }).toStream().to('out');
  const topology = builder.build();
  assert.ok(topology.repartitionTopics.length > 0);
  const operation = topology.branches.flatMap(({ operations }) => operations).find(({ kind }) => kind === 'aggregate');
  assert.equal(operation.stateStore.name, 'combined');
  assert.equal(await operation.initialize(), null);
  const context = { timestamp: 12n };
  const first = await operation.aggregate('customer', 'a', null, context);
  assert.equal(first, 'a');
  assert.deepEqual(calls, []);
  assert.equal(await operation.aggregate('customer', 'b', first, context), 'ab');
  assert.deepEqual(calls, [{ previous: 'a', next: 'b', context }]);
});
