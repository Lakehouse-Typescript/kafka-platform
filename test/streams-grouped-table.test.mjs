import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde as serde } from '../dist/streams/index.js';
import { createKafkaKGroupedTable } from '../dist/streams/streams-grouped-table.js';
import { KafkaStreamsTableGroupByProcessor } from '../dist/streams/streams-table-groupby-runtime.js';

const serdes = { keySerde: serde, valueSerde: serde };

test('grouped table updates subtract old values and add new values across groups', async () => {
  const builder = new KafkaStreamsBuilder();
  const grouped = builder.table('orders', serdes).groupBy((_key, value) => {
    const [group, item] = value.split(':');
    return group === 'skip' ? null : { key: group, value: item };
  }, { ...serdes, name: 'group' });
  grouped.count({ storeName: 'counts' }).toStream().to('out');
  const topology = builder.build();
  const mapping = topology.branches.find((branch) => branch.internalSink && branch.sinkTopic === 'group-repartition');
  const mapOperation = mapping.operations.find(({ kind }) => kind === 'table-group-by');
  const aggregate = topology.branches.find(({ sinkTopic }) => sinkTopic === 'out').operations.at(-1);
  const mappingSerde = mapOperation.stateStore.valueSerde;
  const changeSerde = mapping.sinkValueSerde;
  for (const pair of [{ key: 'a', value: 'one' }, { key: null, value: 'two' }, { key: 'a', value: null }]) {
    assert.deepEqual(mappingSerde.deserialize(mappingSerde.serialize(pair)), pair);
  }
  for (const change of [{ oldValue: null, newValue: 'one' }, { oldValue: 'one', newValue: null }]) {
    assert.deepEqual(changeSerde.deserialize(changeSerde.serialize(change)), change);
  }
  assert.equal(mappingSerde.serialize(null), null);
  assert.equal(mappingSerde.deserialize(null), null);
  for (const bytes of [Buffer.alloc(7), Buffer.from('00000000fffffffe', 'hex'), Buffer.from('fffffffeffffffff', 'hex'), Buffer.from('00000001ffffffff', 'hex')]) {
    assert.throws(() => mappingSerde.deserialize(bytes), /header|length/u);
  }
  const state = new Map();
  const batches = new Map();
  const processor = new KafkaStreamsTableGroupByProcessor();
  const source = { topic: 'orders', partition: 0, offset: 0n };
  const process = async (value, timestamp) => {
    const changes = await processor.processGroupBy(mapOperation, [{ key: 'order', value, timestamp, headers: [] }],
      source, null, batches, state, 'app');
    const results = await processor.processAggregate(aggregate, changes,
      { ...source, topic: aggregate.stateStore.sourceTopic }, null, batches, state, 'app', (topic) => topic);
    return [changes.map(({ key, value }) => [key, value]), results.map(({ key, value }) => [key, value])];
  };
  assert.deepEqual(await process('a:one', 1n), [[['a', { oldValue: null, newValue: 'one' }]], [['a', 1n]]]);
  assert.deepEqual(await process('a:two', 2n), [[['a', { oldValue: 'one', newValue: 'two' }]], [['a', 1n]]]);
  assert.deepEqual(await process('b:three', 3n), [
    [['a', { oldValue: 'two', newValue: null }], ['b', { oldValue: null, newValue: 'three' }]], [['a', 0n], ['b', 1n]],
  ]);
  assert.deepEqual(await process('skip:none', 4n), [[['b', { oldValue: 'three', newValue: null }]], [['b', 0n]]]);
  assert.deepEqual(await process(null, 5n), [[], []]);
  await assert.rejects(processor.processAggregate(aggregate, [], source, null, batches, state, 'app', (topic) => topic), /received/u);
});

test('grouped table validates options and repartitions multiple or patterned sources', () => {
  const builder = new KafkaStreamsBuilder();
  const table = builder.table('orders', serdes);
  const select = (key, value) => ({ key, value });
  for (const options of [null, 1, { name: '' }, { name: 1 }, { partitionCountSourceTopic: '' }, { partitionCountSourceTopic: 1 }]) {
    assert.throws(() => table.groupBy(select, options), /groupBy|grouped table/u);
  }
  const grouped = table.groupBy(select, serdes);
  for (const action of [() => grouped.reduce(null, () => ''), () => grouped.reduce(() => '', null),
    () => grouped.aggregate(null, () => '', () => '', { valueSerde: serde }),
    () => grouped.aggregate(() => '', () => '', () => '', null)]) {
    assert.throws(action, /requires/u);
  }
  const input = { builder, paths: [], keySerde: serde, valueSerde: serde, selector: select, options: {} };
  assert.throws(() => createKafkaKGroupedTable(input), /source topics/u);
  const multi = builder.stream(['one', 'two'], serdes).groupTableBy(select, { ...serdes, name: 'multi' });
  const pattern = builder.stream(/^events-/, serdes).groupTableBy(select, { ...serdes, name: 'pattern' });
  multi.reduce((a, b) => a + b, (a, b) => a.replace(b, ''), { storeName: 'multi-store' }).toStream().to('multi-out');
  pattern.count({ storeName: 'pattern-store' }).toStream().to('pattern-out');
  const topology = builder.build();
  assert.ok(topology.repartitionTopics.some(({ sourceTopics }) => sourceTopics.length === 2));
  assert.ok(topology.repartitionTopics.some(({ sourceTopicPatterns }) => sourceTopicPatterns.length > 0));
});
