import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsBuilder, kafkaStreamsLongSerde, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import { createKafkaStreamsSubtopologyMapping } from '../dist/streams/streams-group-runtime.js';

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
