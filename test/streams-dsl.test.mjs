import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaStreamsBuilder, KafkaStreamsJoinWindows, kafkaStreamsStringSerde as serde } from '../dist/streams/index.js';
import { processKafkaStreamsStatelessOperation } from '../dist/streams/streams-stateless-runtime.js';
import { KafkaStreamsTableGroupByProcessor } from '../dist/streams/streams-table-groupby-runtime.js';
import { KafkaStreamsTableJoinRuntime } from '../dist/streams/streams-table-join-runtime.js';

const serdes = { keySerde: serde, valueSerde: serde };
const record = (key, value, timestamp = 1n) => ({ key, value, timestamp, headers: [] });

test('stream branches route once and apply value transformations and printing', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-stream-branches-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const output = join(directory, 'events.log');
  const builder = new KafkaStreamsBuilder();
  const stream = builder.stream('events', serdes);
  const observed = [];
  const branches = stream.split({ prefix: 'route-' })
    .branch(({ value }) => value.startsWith('a'), { name: 'a' })
    .branch(({ value }) => value.length > 2, { name: 'long', consumer: (branch) => branch.foreach((r) => observed.push(r.value)) })
    .defaultBranch({ name: 'other', transform: (branch) => branch.mapValues((value) => value.toUpperCase()) });
  assert.deepEqual([...branches.keys()], ['route-a', 'route-other']);
  branches.get('route-a').flatMapValues((value) => [value, value + '!']).print({ filePath: output, label: 'a' });
  branches.get('route-other').to('other');
  const topology = builder.build();
  const input = [record('1', 'apple'), record('2', 'pear'), record('3', 'ox')];
  const routed = new Map();
  const outputs = [];
  for (const branch of topology.branches) {
    let messages = input;
    for (const operation of branch.operations) {
      messages = await processKafkaStreamsStatelessOperation(operation, messages, null, routed);
    }
    outputs.push([branch.sinkTopic, messages.map(({ value }) => value)]);
  }
  assert.deepEqual(observed, ['pear']);
  assert.deepEqual(outputs, [[null, []], [null, []], ['other', ['OX']]]);
  assert.equal(await readFile(output, 'utf8'), '[a]: 1, apple\n[a]: 1, apple!\n');
  assert.throws(() => stream.split().branch(null), /predicate/u);
  assert.throws(() => builder.stream('late'), /already built/u);
});

test('table transforms maintain state through updates and tombstones', async () => {
  const builder = new KafkaStreamsBuilder();
  const table = builder.table('orders', { ...serdes, storeName: 'orders-store' });
  table.filter((_key, value) => value.startsWith('a'), { storeName: 'filtered' })
    .mapValuesWithKey((key, value) => `${key}:${value}`, { storeName: 'mapped' })
    .toStream((key) => key.toUpperCase()).to('output');
  const topology = builder.build();
  const operations = topology.branches.find(({ sinkTopic }) => sinkTopic === 'output').operations;
  const state = new Map();
  const batches = new Map();
  const processor = new KafkaStreamsTableGroupByProcessor();
  const process = async (value, timestamp) => {
    let messages = [record('key', value, timestamp)];
    for (const operation of operations) {
      const tableResult = await processor.process(operation, messages, { topic: 'orders', partition: 0, offset: timestamp },
        null, batches, state, 'app', (name) => name);
      messages = tableResult ?? await processKafkaStreamsStatelessOperation(operation, messages, null, new Map());
    }
    return messages.map(({ key, value }) => [key, value]);
  };
  assert.deepEqual(await process('apple', 1n), [['KEY', 'key:apple']]);
  assert.deepEqual(await process('pear', 2n), [['KEY', null]]);
  assert.deepEqual(await process(null, 3n), []);
  assert.ok(batches.size >= 3);
});

test('key-aware stream value mappings preserve keys, context, and record metadata', async () => {
  const builder = new KafkaStreamsBuilder();
  const calls = [];
  builder.stream('orders', serdes)
    .mapValuesWithKey(async (key, value, context) => {
      calls.push(['map', key, value, context]);
      return value === null ? null : `${key}:${value}`;
    })
    .flatMapValuesWithKey((key, value, context) => {
      calls.push(['flatMap', key, value, context]);
      return value === null ? [] : [value, key];
    }).to('out');
  const operations = builder.build().branches.find(({ sinkTopic }) => sinkTopic === 'out').operations;
  const context = { topic: 'orders', partition: 0, offset: 2n };
  const input = [record('a', 'one', 10n), record(null, null, 11n)];
  let messages = input;
  for (const operation of operations) {
    messages = await processKafkaStreamsStatelessOperation(operation, messages, context, new Map());
  }
  assert.deepEqual(messages, [record('a', 'a:one', 10n), record('a', 'a', 10n)]);
  assert.deepEqual(calls, [
    ['map', 'a', 'one', context], ['map', null, null, context],
    ['flatMap', 'a', 'a:one', context], ['flatMap', null, null, context],
  ]);
});

test('table filterNot retracts matching values and validates asynchronous predicates', async () => {
  const builder = new KafkaStreamsBuilder();
  builder.table('orders', { ...serdes, storeName: 'orders-store' })
    .filterNot(async (key, value) => {
      assert.equal(key, 'a');
      return value === 'invalid' ? undefined : value === 'skip';
    }, { storeName: 'filtered' })
    .toStream().to('out');
  const operations = builder.build().branches.find(({ sinkTopic }) => sinkTopic === 'out').operations;
  const processor = new KafkaStreamsTableGroupByProcessor();
  const state = new Map();
  const batches = new Map();
  const process = async (value, offset) => {
    let messages = [record('a', value, offset)];
    for (const operation of operations) {
      const result = await processor.process(operation, messages, { topic: 'orders', partition: 0, offset },
        null, batches, state, 'app', (name) => name);
      messages = result ?? await processKafkaStreamsStatelessOperation(operation, messages, null, new Map());
    }
    return messages.map(({ key, value: output }) => [key, output]);
  };
  assert.deepEqual(await process('keep', 1n), [['a', 'keep']]);
  assert.deepEqual(await process('skip', 2n), [['a', null]]);
  assert.deepEqual(await process(null, 3n), []);
  await assert.rejects(process('invalid', 4n), /predicate must return a boolean/u);
});

test('stream joins use table state and global lookup keys', async () => {
  const builder = new KafkaStreamsBuilder();
  const stream = builder.stream('orders', serdes);
  const table = builder.table('prices', { ...serdes, storeName: 'prices-store' });
  const global = builder.globalTable('catalog', { ...serdes, storeName: 'catalog-store' });
  stream.join(table, (_key, order, price) => `${order}:${price}`, { name: 'inner', valueSerde: serde }).to('inner-out');
  stream.leftJoin(table, (_key, order, price) => `${order}:${price ?? '-'}`, { name: 'left' }).to('left-out');
  stream.join(global, (_key, order) => order, (_key, lookup, order, item) => `${lookup}:${order}:${item}`).to('global-out');
  stream.leftJoin(global, (_key, order) => order === 'none' ? null : order,
    (_key, _lookup, order, item) => `${order}:${item ?? '-'}`).to('global-left-out');
  const topology = builder.build();
  assert.equal(global.queryableStoreName(), 'catalog-store');
  assert.equal(topology.repartitionTopics.length, 2);
  const state = new Map([['prices-store', new Map([[0, new Map([[
    Buffer.from('a').toString('hex'), { value: '10', timestamp: 1n },
  ]])]])]]);
  const runtime = new KafkaStreamsTableJoinRuntime({ applicationId: 'app', stateValues: state,
    physicalTopicName: (name) => name,
    globalStoreRuntime: { lookup: (name, bytes) => name === 'catalog-store' && Buffer.from(bytes).toString() === 'a'
      ? { value: '10', timestamp: 1n } : undefined },
  });
  const input = [record('a', 'a'), record('b', 'b'), record(null, 'none'), record('c', null)];
  for (const [sink, expected] of [
    ['inner-out', ['a:10']], ['left-out', ['a:10', 'b:-', 'none:-']],
    ['global-out', ['a:a:10']], ['global-left-out', ['a:10', 'b:-', 'none:-']],
  ]) {
    const operation = topology.branches.find(({ sinkTopic }) => sinkTopic === sink).operations.at(-1);
    const result = operation.kind === 'table-join'
      ? await runtime.processTableJoin(operation, input, { partition: 0 }, null)
      : await runtime.processGlobalTableJoin(operation, input, null);
    assert.deepEqual(result.map(({ value }) => value), expected, sink);
  }
});

test('window joins and grouping register partitioned inputs', () => {
  const builder = new KafkaStreamsBuilder();
  const left = builder.stream('left', serdes).selectKey((_key, value) => value);
  const right = builder.stream('right', serdes);
  const windows = KafkaStreamsJoinWindows.ofTimeDifferenceAndGrace(10, 5);
  left.outerJoin(right, (_key, a, b) => `${a ?? '-'}:${b ?? '-'}`, windows,
    { name: 'joined', storeName: 'window', numberOfPartitions: 2 }).to('out');
  const topology = builder.build();
  assert.deepEqual(topology.repartitionTopics.map(({ name }) => name), ['joined-left-repartition', 'joined-right-repartition']);
  assert.deepEqual(topology.coPartitionGroups, [['joined-left-repartition', 'joined-right-repartition']]);
  assert.deepEqual(topology.stateStores.map(({ name }) => name), ['window-left', 'window-right', 'window-stream-time']);
});

test('stream filters and branches validate asynchronous predicates and shared routing', async () => {
  const input = [record('a', 'one'), record('b', 'two')];
  await assert.rejects(processKafkaStreamsStatelessOperation({ kind: 'filter', negate: false,
    apply: async () => 'yes' }, input, null, new Map()), /filter must return a boolean/u);
  const invalidRouter = { predicates: [async () => undefined], defaultBranchIndex: 1 };
  await assert.rejects(processKafkaStreamsStatelessOperation({ kind: 'branch', router: invalidRouter, branchIndex: 0 },
    input, null, new Map()), /branch predicate must return a boolean/u);
  const router = { predicates: [async ({ key }) => key === 'a'], defaultBranchIndex: 1 };
  const routed = new Map();
  assert.deepEqual(await processKafkaStreamsStatelessOperation({ kind: 'branch', router, branchIndex: 0 },
    input, null, routed), [input[0]]);
  assert.deepEqual(await processKafkaStreamsStatelessOperation({ kind: 'branch', router, branchIndex: 1 },
    input, null, routed), [input[1]]);
  await assert.rejects(processKafkaStreamsStatelessOperation({ kind: 'branch', router, branchIndex: 1 },
    input.slice(1), null, routed), /different record counts/u);
});
