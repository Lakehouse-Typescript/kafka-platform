import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsBuilder, KafkaStreamsTimeWindows, kafkaStreamsLongSerde, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import {
  createKafkaStreamsGroupTopologyDescription, createKafkaStreamsSubtopologyMapping,
} from '../dist/streams/streams-group-runtime.js';

const strings = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };

test('shared state joins source groups into one subtopology', () => {
  const builder = new KafkaStreamsBuilder();
  const left = builder.stream('left', strings).groupByKey();
  const right = builder.stream('right', strings).groupByKey();
  left.cogroup((_key, _value, sum) => (sum ?? 0n) + 1n)
    .cogroup(right, (_key, _value, sum) => (sum ?? 0n) + 10n)
    .aggregate(() => 0n, { storeName: 'sum', valueSerde: kafkaStreamsLongSerde }).toStream().to('out');
  builder.stream('independent', strings).to('other');
  const topology = builder.build();
  const mapping = createKafkaStreamsSubtopologyMapping(topology);
  assert.deepEqual(mapping.branchIds, [0, 0, 1]);
  assert.deepEqual(mapping.groups.map(({ branchIndices }) => branchIndices), [[0, 1], [2]]);
});

test('table joins and overlapping sources share a task while repartition boundaries remain separate', () => {
  const builder = new KafkaStreamsBuilder();
  const left = builder.table('left', strings);
  const right = builder.table('right', strings);
  left.leftJoin(right, (_key, a, b) => a + (b ?? ''), { storeName: 'joined' }).toStream().to('out');
  builder.stream('left', strings).to('copy');
  builder.stream('rekey', strings).selectKey(() => 'key').groupByKey()
    .count({ storeName: 'counts' }).toStream().to('counts-out');
  const topology = builder.build();
  const mapping = createKafkaStreamsSubtopologyMapping(topology);
  const idsFor = (source) => topology.branches.flatMap((branch, index) =>
    branch.sourceTopics.includes(source) ? [mapping.branchIds[index]] : []);
  assert.equal(new Set([...idsFor('left'), ...idsFor('right')]).size, 1);
  const repartition = topology.repartitionTopics.find(({ sourceTopics }) => sourceTopics.includes('rekey'));
  assert.ok(repartition);
  assert.notEqual(idsFor('rekey')[0], idsFor(repartition.name)[0]);
});

test('a pattern and a matching named source share a subtopology', () => {
  const builder = new KafkaStreamsBuilder();
  builder.stream(/^orders-.+$/, strings).to('pattern-out');
  builder.stream('orders-eu', strings).to('named-out');
  assert.deepEqual(createKafkaStreamsSubtopologyMapping(builder.build()).branchIds, [0, 0]);
});

test('topology descriptions preserve shared branches, table stores, and global stores', () => {
  const builder = new KafkaStreamsBuilder();
  const filtered = builder.stream('orders', strings).filter((_key, value) => value !== null);
  filtered.to('accepted');
  filtered.to('audit');
  builder.table('prices', { ...strings, storeName: 'prices-store' }).toStream().to('price-events');
  builder.globalTable('catalog', { ...strings, storeName: 'catalog-store' });
  const topology = builder.build();
  const mapping = createKafkaStreamsSubtopologyMapping(topology);
  const description = createKafkaStreamsGroupTopologyDescription(topology, mapping, (name) => 'physical-' + name);
  const orderGroup = description.subtopologies.find(({ nodes }) =>
    nodes.some(({ sourceTopics }) => sourceTopics.includes('physical-orders')));
  const filter = orderGroup.nodes.find(({ name }) => name.startsWith('KSTREAM-FILTER'));
  assert.equal(filter.successors.length, 2);
  assert.deepEqual(orderGroup.nodes.filter(({ nodeType }) => nodeType === 3)
    .map(({ sinkTopic }) => sinkTopic).sort(), ['physical-accepted', 'physical-audit']);
  const tableGroup = description.subtopologies.find(({ nodes }) =>
    nodes.some(({ sourceTopics }) => sourceTopics.includes('physical-prices')));
  assert.ok(tableGroup.nodes.some(({ stores }) => stores.includes('prices-store')));
  const global = description.globalStores[0];
  assert.deepEqual(global.source.sourceTopics, ['physical-catalog']);
  assert.deepEqual(global.source.successors, [global.processor.name]);
  assert.deepEqual(global.processor.stores, ['catalog-store']);
});

test('topology descriptions name stream, table, window and global join processors', () => {
  const builder = new KafkaStreamsBuilder();
  const stream = builder.stream('orders', strings);
  stream.map((record) => record).flatMap((record) => [record]).peek(() => {}).foreach(() => {});
  const branches = stream.split({ prefix: 'route-' }).branch(() => true, { name: 'match' }).defaultBranch({ name: 'other' });
  for (const [name, branch] of branches) { branch.to(name); }
  stream.groupByKey().windowedBy(KafkaStreamsTimeWindows.ofSizeWithNoGrace(10))
    .count({ storeName: 'window-counts' }).toStream().to('counts');
  builder.table('prices', strings).filter(() => true, { storeName: 'filtered-prices' }).toStream().to('prices-out');
  const global = builder.globalTable('catalog', { ...strings, storeName: 'catalog-store' });
  stream.join(global, () => 'key', (_key, _lookup, value) => value).to('joined');
  const topology = builder.build();
  const description = createKafkaStreamsGroupTopologyDescription(topology, createKafkaStreamsSubtopologyMapping(topology), (name) => name);
  const names = description.subtopologies.flatMap(({ nodes }) => nodes.map(({ name }) => name));
  for (const prefix of ['KSTREAM-MAP', 'KSTREAM-FLATMAP', 'KSTREAM-PEEK', 'KSTREAM-FOREACH', 'KSTREAM-BRANCH',
    'KSTREAM-WINDOWED-AGGREGATE', 'KTABLE-TRANSFORM', 'KSTREAM-GLOBALTABLE-JOIN']) {
    assert.ok(names.some((name) => name.startsWith(prefix + '-')), prefix);
  }
});
