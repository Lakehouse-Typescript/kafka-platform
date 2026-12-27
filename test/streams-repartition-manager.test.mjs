import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { KafkaProtocolError } from '../dist/errors.js';
import { KafkaStreamsRepartitionManager } from '../dist/streams/streams-repartition-manager.js';

function fixture(counts = {}, options = {}) {
  const partitions = new Map(Object.entries(counts));
  const created = [];
  const signal = new AbortController().signal;
  const consumer = {
    async partitionsFor(name, lookup) {
      assert.equal(lookup.signal, signal);
      return Array.from({ length: partitions.get(name) ?? 0 }, (_, partition) => ({ partition }));
    },
    async listTopics() {
      return [...partitions.keys(), null].map((name) => ({ name }));
    },
  };
  const client = {
    admin: {
      topics: {
        async createTopics({ topics }) {
          created.push(...topics);
          if (options.createResult) {return { topics: options.createResult };}
          for (const topic of topics) {partitions.set(topic.name, topic.numPartitions);}
          return { topics: topics.map(({ name }) => ({ name, errorCode: 0 })) };
        },
      },
      configs: {
        async describeConfigs({ resources }) {
          const { resourceName } = resources[0];
          return { results: options.configResult ?? [{
            resourceName,
            errorCode: 0,
            configs: [
              { name: 'cleanup.policy', value: 'delete' },
              { name: 'retention.ms', value: '-1' },
            ],
          }] };
        },
      },
    },
  };
  const prepare = (topics, groups = [], internal = []) =>
    new KafkaStreamsRepartitionManager(client, consumer, 'app', 2, topics, new Set(internal), groups)
      .prepare(signal, (name) => name);
  return { prepare, created, partitions };
}

test('repartition setup waits for metadata when another instance created the topic', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
  const { prepare, created, partitions } = fixture({}, { createResult: [{ name: 'r', errorCode: 36 }] });
  const ready = prepare([{ name: 'r', sourceTopics: [], numberOfPartitions: 2 }]);
  await nextTurn();
  assert.equal(created.length, 1);
  partitions.set('r', 2);
  t.mock.timers.tick(50);
  assert.deepEqual([...await ready], [['r', 2]]);
  assert.equal(created.length, 1);
});

test('repartition topics share transitive partition counts and ignore internal pattern matches', async () => {
  const { prepare, created } = fixture({
    orders: 3, 'orders-extra': 2, 'orders-internal': 12, returns: 5, payments: 4,
  });
  const counts = await prepare([
    { name: 'r1', sourceTopics: ['orders'], sourceTopicPatterns: ['orders-.*'] },
    { name: 'r2', sourceTopics: ['returns'], partitionCountSourceTopic: 'returns' },
  ], [['r1', 'orders'], ['orders', 'r2', 'payments']], ['orders-internal']);
  assert.deepEqual([...counts], [['r1', 5], ['r2', 5]]);
  assert.deepEqual(created.map(({ name, numPartitions, replicationFactor }) =>
    [name, numPartitions, replicationFactor]), [['r1', 5, 2], ['r2', 5, 2]]);
  assert.deepEqual(created[0].configs, [
    { name: 'cleanup.policy', value: 'delete' }, { name: 'retention.ms', value: '-1' },
  ]);
});

test('repartition preparation reports missing sources and conflicting partition requirements', async () => {
  const { prepare } = fixture({ orders: 3 });
  const rejects = (promise, message) => assert.rejects(promise,
    (error) => error instanceof KafkaProtocolError && message.test(error.message));
  await rejects(prepare([{ name: 'r', sourceTopics: [], sourceTopicPatterns: ['missing.*'] }]), /matching source/);
  await rejects(prepare([{ name: 'r', sourceTopics: ['missing'] }]), /source topic missing has no partitions/);
  await rejects(prepare([{ name: 'r', sourceTopics: [], partitionCountSourceTopic: 'missing' }]), /partition-count source/);
  await rejects(prepare([{
    name: 'r', sourceTopics: [], partitionCountSourceTopic: 'orders', numberOfPartitions: 2,
  }]), /does not match/);
  await rejects(prepare([
    { name: 'r1', sourceTopics: [], numberOfPartitions: 2 },
    { name: 'r2', sourceTopics: [], numberOfPartitions: 3 },
  ], [['r1', 'r2']]), /incompatible fixed partition counts/);
  await rejects(prepare([{ name: 'r', sourceTopics: [] }], [['r', 'missing']]), /co-partition source/);
});

test('repartition preparation validates creation results, partition counts, and configuration', async () => {
  const topic = [{ name: 'r', sourceTopics: [], numberOfPartitions: 2 }];
  const failure = async (counts, options, message) => {
    const { prepare } = fixture(counts, options);
    await assert.rejects(prepare(topic), message);
  };
  await failure({}, { createResult: [] }, /could not create.*unknown/);
  await failure({}, { createResult: [{ name: 'r', errorCode: 42, errorMessage: 'unavailable' }] }, /unavailable/);
  await failure({ r: 1 }, {}, /expected 2; actual 1/);
  await failure({ r: 2 }, { configResult: [] }, /could not inspect.*unknown/);
  await failure({ r: 2 }, { configResult: [{ resourceName: 'r', errorCode: 42, errorMessage: 'unavailable' }] },
    /could not inspect.*unavailable/);
  await failure({ r: 2 }, { configResult: [{ resourceName: 'r', errorCode: 0, configs: [] }] },
    /must use cleanup.policy=delete and retention.ms=-1/);
});
