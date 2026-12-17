import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import { KafkaStreamsTableGroupByProcessor } from '../dist/streams/streams-table-groupby-runtime.js';
import { KafkaStreamsTableJoinRuntime } from '../dist/streams/streams-table-join-runtime.js';
import { validateKafkaStreamsCoPartitionTopology } from '../dist/streams/streams-cogrouped-runtime.js';

test('chained table joins accept updates from every upstream source', async () => {
  const builder = new KafkaStreamsBuilder();
  const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
  const a = builder.table('a', serdes);
  const b = builder.table('b', serdes);
  const c = builder.table('c', serdes);
  a.outerJoin(b, (_key, left, right) => `${left ?? '-'}+${right ?? '-'}`, { storeName: 'ab' })
    .outerJoin(c, (_key, left, right) => `${left ?? '-'}/${right ?? '-'}`, { storeName: 'abc' })
    .toStream().to('out');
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
