import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import { KafkaStreamsTableGroupByProcessor } from '../dist/streams/streams-table-groupby-runtime.js';
import { KafkaStreamsTableJoinRuntime } from '../dist/streams/streams-table-join-runtime.js';
import { validateKafkaStreamsCoPartitionTopology } from '../dist/streams/streams-cogrouped-runtime.js';

test('a table joined to itself emits one result per update', async () => {
  const builder = new KafkaStreamsBuilder();
  const table = builder.table('orders', { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde });
  table.join(table, (key, left, right) => `${key}:${left}:${right}`, { storeName: 'self-join' })
    .toStream().to('out');
  const branches = builder.build().branches.filter(({ sinkTopic }) => sinkTopic === 'out');
  assert.equal(branches.length, 1);
  const stateValues = new Map();
  const batches = new Map();
  const tables = new KafkaStreamsTableGroupByProcessor();
  const joins = new KafkaStreamsTableJoinRuntime({ applicationId: 'app', stateValues,
    physicalTopicName: (name) => name, globalStoreRuntime: {} });
  const process = async (value, timestamp) => {
    const source = { topic: 'orders', partition: 0, offset: timestamp };
    let messages = [{ key: 'key', value, timestamp, headers: [] }];
    for (const operation of branches[0].operations) {
      if (operation.kind === 'table-update') {
        messages = await tables.process(operation, messages, source, null, batches, stateValues, 'app', (name) => name);
      } else {
        assert.equal(operation.kind, 'table-table-join');
        messages = await joins.processTableTableJoin(operation, messages, source, null, batches);
      }
    }
    return messages.map(({ value: result }) => result);
  };
  assert.deepEqual(await process('first', 1n), ['key:first:first']);
  assert.deepEqual(await process('second', 2n), ['key:second:second']);
  assert.deepEqual(await process(null, 3n), [null]);
});

test('table joins report custom serdes that cannot encode lookup keys', async () => {
  const builder = new KafkaStreamsBuilder();
  const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
  const stream = builder.stream('orders', serdes);
  const table = builder.table('prices', { ...serdes, storeName: 'prices' });
  const global = builder.globalTable('catalog', { ...serdes, storeName: 'catalog' });
  stream.join(table, (_key, value, price) => `${value}:${price}`).to('table-out');
  stream.join(global, () => 'key', (_key, _lookup, value, item) => `${value}:${item}`).to('global-out');
  table.outerJoin(builder.table('inventory', { ...serdes, storeName: 'inventory' }),
    (_key, left, right) => `${left}:${right}`, { storeName: 'joined' }).toStream().to('joined-out');
  const topology = builder.build();
  const runtime = new KafkaStreamsTableJoinRuntime({ applicationId: 'app', stateValues: new Map(),
    physicalTopicName: (name) => name, globalStoreRuntime: { lookup() {throw new Error('Unexpected lookup');} } });
  const messages = [{ key: 'key', value: 'value', timestamp: 1n, headers: [] }];
  const invalidStore = (store) => ({ ...store, keySerde: { serialize: () => null } });
  const operation = (sink) => topology.branches.find(({ sinkTopic }) => sinkTopic === sink).operations.at(-1);
  const tableJoin = operation('table-out');
  await assert.rejects(runtime.processTableJoin({ ...tableJoin, stateStore: invalidStore(tableJoin.stateStore) },
    messages, { partition: 0 }, null), /serialized a non-null join key to null/u);
  const globalJoin = operation('global-out');
  await assert.rejects(runtime.processGlobalTableJoin({ ...globalJoin, stateStore: invalidStore(globalJoin.stateStore) },
    messages, null), /serialized a non-null lookup key to null/u);
  const branch = topology.branches.find(({ sinkTopic }) => sinkTopic === 'joined-out');
  const tableJoinOperation = branch.operations.find(({ kind }) => kind === 'table-table-join');
  const source = { topic: branch.sourceTopics[0], partition: 0 };
  for (const store of ['resultStateStore', 'leftStateStore', 'rightStateStore']) {
    await assert.rejects(runtime.processTableTableJoin({ ...tableJoinOperation,
      [store]: invalidStore(tableJoinOperation[store]) }, messages, source, null, new Map()),
    /serialized a non-null join key to null/u);
  }
});

test('chained table joins accept updates from every upstream source', async () => {
  const builder = new KafkaStreamsBuilder();
  const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
  const a = builder.table('a', serdes);
  const b = builder.table('b', serdes);
  const c = builder.table('c', serdes);
  const joined = a.outerJoin(b, (_key, left, right) => `${left ?? '-'}+${right ?? '-'}`, { storeName: 'ab' })
    .outerJoin(c, (_key, left, right) => `${left ?? '-'}/${right ?? '-'}`, { storeName: 'abc' })
  const stream = joined.toStream();
  assert.equal(stream.stateStoreForTable()?.name, 'abc');
  stream.to('out');
  const topology = builder.build();
  assert.deepEqual(topology.coPartitionGroups, [['a', 'b'], ['a', 'b', 'c']]);
  validateKafkaStreamsCoPartitionTopology(topology, { groupProtocol: 'classic' });
  const stateValues = new Map();
  const outputBatches = new Map();
  const physicalTopicName = (name) => 'physical-' + name;
  const tables = new KafkaStreamsTableGroupByProcessor();
  const joins = new KafkaStreamsTableJoinRuntime({
    applicationId: 'app', stateValues, physicalTopicName, globalStoreRuntime: {},
  });
  const process = async (topic, value, timestamp) => {
    const branch = topology.branches.find((entry) => entry.sinkTopic === 'out' && entry.sourceTopics.includes(topic));
    const source = { topic: physicalTopicName(topic), partition: 0, offset: 0n };
    let messages = [{ key: 'key', value, timestamp, headers: [] }];
    for (const operation of branch.operations) {
      if (operation.kind === 'table-update') {
        messages = await tables.process(operation, messages, source, null, outputBatches, stateValues, 'app', physicalTopicName);
      } else {
        assert.equal(operation.kind, 'table-table-join');
        messages = await joins.processTableTableJoin(operation, messages, source, null, outputBatches);
      }
    }
    return messages.map((message) => message.value);
  };
  assert.deepEqual(await process('a', 'a', 1n), ['a+-/-']);
  assert.deepEqual(await process('c', 'c', 2n), ['a+-/c']);
  assert.deepEqual(await process('b', 'b', 3n), ['a+b/c']);
  assert.deepEqual(await process('b', null, 4n), ['a+-/c']);
  const operation = topology.branches.find((branch) => branch.sinkTopic === 'out' && branch.sourceTopics.includes('b'))
    .operations.at(-1);
  await assert.rejects(joins.processTableTableJoin(operation, [], { topic: 'physical-other', partition: 0 }, null, outputBatches),
    /unexpected source/u);
});

test('table joins emit a tombstone only when a result existed', async () => {
  const builder = new KafkaStreamsBuilder();
  const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
  const left = builder.table('left', serdes);
  const right = builder.table('right', serdes);
  left.outerJoin(right, (_key, l, r) => l === 'drop' ? null : `${l ?? '-'}/${r ?? '-'}`,
    { storeName: 'joined' }).toStream().to('out');
  const topology = builder.build();
  const stateValues = new Map();
  const batches = new Map();
  const tables = new KafkaStreamsTableGroupByProcessor();
  const joins = new KafkaStreamsTableJoinRuntime({ applicationId: 'app', stateValues,
    physicalTopicName: (name) => name, globalStoreRuntime: {} });
  const process = async (topic, value, timestamp) => {
    const branch = topology.branches.find((entry) => entry.sinkTopic === 'out' && entry.sourceTopics.includes(topic));
    const source = { topic, partition: 0, offset: timestamp };
    let messages = [{ key: 'key', value, timestamp, headers: [] }];
    for (const operation of branch.operations) {
      messages = operation.kind === 'table-update'
        ? await tables.process(operation, messages, source, null, batches, stateValues, 'app', (name) => name)
        : await joins.processTableTableJoin(operation, messages, source, null, batches);
    }
    return messages.map(({ value: result }) => result);
  };
  assert.deepEqual(await process('left', 'drop', 1n), []);
  assert.deepEqual(await process('left', 'keep', 2n), ['keep/-']);
  assert.deepEqual(await process('left', 'drop', 3n), [null]);
  assert.deepEqual(await process('left', 'drop', 4n), []);
  assert.deepEqual(await process('right', 'value', 5n), []);
  assert.deepEqual(await process('left', 'restore', 6n), ['restore/value']);
});

test('global joins handle a null lookup key according to the join type', async () => {
  const builder = new KafkaStreamsBuilder();
  const serdes = {keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde};
  const stream = builder.stream('orders', serdes);
  const catalog = builder.globalTable('catalog', {...serdes, storeName: 'catalog-store'});
  const select = (_key, value) => value === 'unmatched' ? null : value;
  const join = (_key, lookup, value, item) => `${lookup ?? '-'}:${value}:${item ?? '-'}`;
  stream.join(catalog, select, join).to('inner');
  stream.leftJoin(catalog, select, join).to('left');
  const topology = builder.build();
  const lookups = [];
  const runtime = new KafkaStreamsTableJoinRuntime({applicationId: 'app', stateValues: new Map(),
    physicalTopicName: (name) => name, globalStoreRuntime: {lookup(_name, key) {
      lookups.push(Buffer.from(key).toString());
      return {value: 'item', timestamp: 1n};
    }}});
  const messages = ['unmatched', 'found', null].map((value) => ({key: 'order', value, timestamp: 1n, headers: []}));
  for (const [sink, expected] of [['inner', ['found:found:item']], ['left', ['-:unmatched:-', 'found:found:item']]]) {
    const operation = topology.branches.find(({sinkTopic}) => sinkTopic === sink).operations.at(-1);
    const joined = await runtime.processGlobalTableJoin(operation, messages, null);
    assert.deepEqual(joined.map(({value}) => value), expected);
  }
  assert.deepEqual(lookups, ['found', 'found']);
});

test('table joins ignore records with null keys', async () => {
  const builder = new KafkaStreamsBuilder();
  const serdes = {keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde};
  builder.table('left', serdes).join(builder.table('right', serdes), () => assert.fail('null key joined'),
    {storeName: 'joined'}).toStream().to('out');
  const operation = builder.build().branches.find(({sinkTopic}) => sinkTopic === 'out')
    .operations.find(({kind}) => kind === 'table-table-join');
  const runtime = new KafkaStreamsTableJoinRuntime({applicationId: 'app', stateValues: new Map(),
    physicalTopicName: (name) => name, globalStoreRuntime: {}});
  assert.deepEqual(await runtime.processTableTableJoin(operation,
    [{key: null, value: 'value', timestamp: 1n, headers: []}], {topic: 'left', partition: 0}, null, new Map()), []);
});
