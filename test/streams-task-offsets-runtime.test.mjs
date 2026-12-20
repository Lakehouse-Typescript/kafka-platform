import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaBrokerError } from '../dist/errors.js';
import {
  kafkaStreamsLocalTaskOffsetSums, kafkaStreamsStateStorePartitions, kafkaStreamsStateStoreTaskIds,
  readKafkaStreamsGroupTaskOffsets,
} from '../dist/streams/streams-task-offsets-runtime.js';

function fixture() {
  const branches = [{}, {}];
  const stateStores = [
    { name: 'a', sourceTopic: 'first' }, { name: 'a2', sourceTopic: 'first' },
    { name: 'b', sourceTopic: 'second' }, { name: 'local', sourceTopic: 'first', loggingEnabled: false },
    { name: 'global', sourceTopic: 'catalog' },
  ];
  return {
    applicationId: 'app', topology: { branches }, mapping: { branchIds: [0, 1] }, stateStores,
    membership: { assignedTaskIds: new Set(['0_0', '0_2', '1_0', 'invalid']) },
    stateStoreSourceBranches: new Map([['a', [branches[0]]], ['a2', [branches[0]]], ['b', [branches[1]]], ['local', [branches[0]]]]),
    stateStoreChangelogOffsets: new Map([
      ['a', new Map([[0, 5n], [2, -1n]])], ['a2', new Map([[0, (1n << 63n) - 1n], [2, 9n]])],
      ['b', new Map([[0, 3n]])], ['local', new Map([[0, 100n]])],
    ]),
    physicalTopicName: (topic) => `physical-${topic}`,
    client: { admin: { topics: { listOffsets: async () => {assert.fail('unexpected offset request');} } } },
  };
}

const signal = new AbortController().signal;

test('store task partitions follow assigned subtopologies or source assignments', () => {
  const options = fixture();
  const assignment = [
    { topic: 'physical-first', partition: 2 }, { topic: 'physical-second', partition: 4 },
    { topic: 'physical-first', partition: 0 },
  ];
  assert.deepEqual(kafkaStreamsStateStorePartitions(options, 'unknown', assignment), []);
  assert.deepEqual(kafkaStreamsStateStorePartitions({ ...options, membership: undefined }, 'a', assignment), [0, 2]);
  assert.deepEqual(kafkaStreamsStateStorePartitions(options, 'a', assignment), [0, 2]);
  assert.deepEqual(kafkaStreamsStateStorePartitions(options, 'b', assignment, new Set(['1_3', '0_1', 'invalid'])), [3]);
  assert.equal(kafkaStreamsStateStoreTaskIds({ ...options, membership: undefined }, 'a', new Set(['0_0'])).size, 0);
  assert.deepEqual([...kafkaStreamsStateStoreTaskIds(options, 'a', new Set(['0_2', '1_0']))]
    .map(([partition, task]) => [partition, task.toString()]), [[2, '0_2']]);
  assert.deepEqual([...kafkaStreamsLocalTaskOffsetSums(options, ['0_0', '0_2', '1_0'])], [
    ['0_0', (1n << 63n) - 1n], ['0_2', 9n], ['1_0', 3n],
  ]);
});

test('group task offsets aggregate committed changelogs and handle unavailable offsets', async () => {
  const options = fixture();
  const aborted = AbortSignal.abort();
  assert.deepEqual(await readKafkaStreamsGroupTaskOffsets(options, aborted), { taskOffsets: [], taskEndOffsets: [] });
  assert.deepEqual(await readKafkaStreamsGroupTaskOffsets({ ...options, membership: undefined }, signal),
    { taskOffsets: [], taskEndOffsets: [] });
  options.client.admin.topics.listOffsets = async (request) => {
    assert.equal(request.isolationLevel, 'read_committed');
    assert.deepEqual(request.partitions.map(({ topic, partition }) => [topic, partition]), [
      ['app-a-changelog', 0], ['app-a-changelog', 2], ['app-a2-changelog', 0], ['app-a2-changelog', 2],
      ['app-b-changelog', 0],
    ]);
    return { topics: [
      { name: 'app-a-changelog', partitions: [{ partitionIndex: 0, errorCode: 0, offset: 10n }] },
      { name: 'app-a2-changelog', partitions: [
        { partitionIndex: 0, errorCode: 0, offset: 4n }, { partitionIndex: 2, errorCode: 0, offset: -1n },
      ] },
    ] };
  };
  const result = await readKafkaStreamsGroupTaskOffsets(options, signal);
  assert.deepEqual(result.taskEndOffsets, [
    { subtopologyId: '0', partition: 0, offset: 14n }, { subtopologyId: '0', partition: 2, offset: 0n },
    { subtopologyId: '1', partition: 0, offset: 0n },
  ]);
  assert.equal(result.taskOffsets[0].offset, (1n << 63n) - 1n);
  options.client.admin.topics.listOffsets = async () => ({ topics: [{ name: 'app-a-changelog',
    partitions: [{ partitionIndex: 0, errorCode: 6, offset: -1n }] }] });
  await assert.rejects(readKafkaStreamsGroupTaskOffsets(options, signal),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 6);
});
