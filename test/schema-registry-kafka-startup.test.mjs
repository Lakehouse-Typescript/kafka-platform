import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { InMemoryRegistryStore, KafkaRegistryStore, SchemaRegistryService } from '../dist/schema-registry/index.js';

test('Kafka registry startup closes its clients when initialization fails', async (t) => {
  const topic = '_schemas';
  const readyTopic = { name: topic, errorCode: 0, partitions: [{ leaderId: 1 }] };
  const cases = [
    { name: 'connection failure', connectError: new Error('offline'), message: /offline/u },
    { name: 'missing create result', results: [], message: /did not return a result/u },
    { name: 'creation failure', results: [{ name: topic, errorCode: 29 }], metadata: [],
      message: /Failed to create.*Kafka error 29/u },
    { name: 'existing topic with multiple partitions', results: [{ name: topic, errorCode: 36 }],
      metadata: [{ ...readyTopic, partitions: [{ leaderId: 1 }, { leaderId: 1 }] }],
      message: /must have exactly one partition/u },
    { name: 'cluster discovery failure', clusterError: new Error('cluster unavailable'),
      message: /cluster unavailable/u },
    { name: 'topic never becomes ready', metadata: [{ ...readyTopic, partitions: [{ leaderId: -1 }] }],
      message: /Timed out waiting for Kafka Schema Registry topic/u },
  ];
  for (const scenario of cases) {
    await t.test(scenario.name, async (subtest) => {
      let closedConsumers = 0;
      let disconnectedClients = 0;
      let requestedTopics;
      subtest.mock.method(KafkaClient.prototype, 'consumer', () => ({
        close: async () => {closedConsumers += 1;},
      }));
      subtest.mock.method(KafkaClient.prototype, 'connect', async () => {
        if (scenario.connectError) {throw scenario.connectError;}
      });
      subtest.mock.method(KafkaClient.prototype, 'disconnect', () => {disconnectedClients += 1;});
      subtest.mock.method(KafkaClient.prototype, 'createTopics', async (request) => {
        requestedTopics = request.topics;
        return { topics: scenario.results ?? [{ name: topic, errorCode: 0 }] };
      });
      subtest.mock.method(KafkaClient.prototype, 'fetchMetadata', async () => ({
        topics: scenario.metadata ?? [readyTopic],
      }));
      subtest.mock.method(KafkaClient.prototype, 'describeCluster', async () => {
        if (scenario.clusterError) {throw scenario.clusterError;}
        return { clusterId: 'cluster' };
      });
      await assert.rejects(KafkaRegistryStore.connect({ brokers: ['localhost:9092'], startupTimeoutMs: 10 }),
        scenario.message);
      assert.equal(closedConsumers, 1);
      assert.equal(disconnectedClients, 2);
      if (!scenario.connectError) {
        assert.deepEqual(requestedTopics, [{ name: topic, numPartitions: 1, replicationFactor: 1,
          configs: [{ name: 'cleanup.policy', value: 'compact' }] }]);
      }
    });
  }
});

test('Kafka registry handles failed consumers and synchronization barriers', async (t) => {
  for (const scenario of ['missing offset', 'unsafe offset', 'consumer failure', 'unsafe record offset', 'timeout', 'connected']) {
    await t.test(scenario, async (subtest) => {
      let resolvePoll;
      let rejectPoll;
      let closed = 0;
      const failure = new Error('consumer stopped');
      const consumer = {
        subscribe() {},
        poll: () => new Promise((resolve, reject) => {resolvePoll = resolve; rejectPoll = reject;}),
        close: async () => {closed += 1; resolvePoll?.([]);},
      };
      subtest.mock.method(KafkaClient.prototype, 'consumer', () => consumer);
      subtest.mock.method(KafkaClient.prototype, 'connect', async () => {});
      subtest.mock.method(KafkaClient.prototype, 'disconnect', () => {});
      subtest.mock.method(KafkaClient.prototype, 'createTopics', async () => ({
        topics: [{ name: '_schemas', errorCode: 0 }],
      }));
      subtest.mock.method(KafkaClient.prototype, 'fetchMetadata', async () => ({
        topics: [{ name: '_schemas', errorCode: 0, partitions: [{ leaderId: 1 }] }],
      }));
      subtest.mock.method(KafkaClient.prototype, 'describeCluster', async () => ({ clusterId: 'cluster' }));
      subtest.mock.method(KafkaClient.prototype, 'send', async () => {
        if (scenario === 'missing offset') {return [];}
        if (scenario === 'unsafe offset') {return [{ partition: 0, baseOffset: 0x20_0000_0000_0000n }];}
        if (scenario === 'consumer failure') {setImmediate(() => rejectPoll(failure));}
        if (scenario === 'connected' || scenario === 'unsafe record offset') {
          setImmediate(() => resolvePoll([{ key: null, value: null, timestamp: 0n, partition: 0,
            offset: scenario === 'connected' ? 0n : 0x20_0000_0000_0000n }]));
        }
        return [{ partition: 0, baseOffset: 0n }];
      });
      const connecting = KafkaRegistryStore.connect({ brokers: ['localhost:9092'],
        startupTimeoutMs: scenario === 'timeout' ? 30 : 2000 });
      if (scenario === 'connected') {
        const store = await connecting;
        rejectPoll(failure);
        await new Promise(setImmediate);
        await assert.rejects(store.read(() => {}), (error) => error.cause === failure);
        await store.close();
        await store.close();
      } else {
        const expected = {
          'missing offset': /barrier offset/u, 'unsafe offset': /safe integer range/u,
          'consumer failure': /consumer stopped/u, 'unsafe record offset': /safe integer range/u,
          timeout: /Timed out synchronizing/u,
        }[scenario];
        await assert.rejects(connecting, expected);
      }
      assert.equal(closed, 1);
    });
  }
});

test('Kafka registry migrates a legacy snapshot and recovers from writer failures', async (t) => {
  const sourceStore = new InMemoryRegistryStore();
  const source = new SchemaRegistryService({ store: sourceStore, modeMutability: true });
  const schema = { schemaType: 'AVRO', schema: JSON.stringify({
    type: 'record', name: 'Order', fields: [{ name: 'id', type: 'string' }],
  }) };
  const registered = await source.register('orders', schema);
  await source.putMode('READONLY', ':finance:');
  await source.putConfig({ compatibilityLevel: 'FULL' }, ':audit:events');
  const legacy = await sourceStore.read((state) => state);
  delete legacy.globalConfigExplicit;
  delete legacy.nextSchemaIds;
  delete legacy.contexts;
  delete legacy.associations;
  for (const entry of Object.values(legacy.schemas)) {delete entry.context;}
  for (const versions of Object.values(legacy.subjects)) {
    for (const version of versions) {delete version.context;}
  }

  const queued = [];
  const pendingWrites = new WeakMap();
  let waitingPoll;
  let nextOffset = 0n;
  let legacyRead = false;
  let legacyClosed = 0;
  let commits = 0;
  let aborts = 0;
  let nextCommitFailure;
  let remainingFences = 0;
  const fencedFailure = new Error('producer fenced repeatedly');
  const enqueue = (messages) => {
    const firstOffset = nextOffset;
    for (const { key, value } of messages) {
      queued.push({ key: Buffer.from(key), value: value === null ? null : Buffer.from(value),
        timestamp: 1n, partition: 0, offset: nextOffset++ });
    }
    if (waitingPoll) {
      const resolve = waitingPoll;
      waitingPoll = undefined;
      resolve(queued.splice(0));
    }
    return firstOffset;
  };
  const consumer = {
    subscribe() {},
    poll: () => queued.length ? Promise.resolve(queued.splice(0)) : new Promise((resolve) => {waitingPoll = resolve;}),
    close: async () => {waitingPoll?.([]); waitingPoll = undefined;},
  };
  const legacyConsumer = {
    subscribe() {},
    poll: async () => {
      if (legacyRead) {return [];}
      legacyRead = true;
      return [{ key: Buffer.from('registry-state'), value: Buffer.from(JSON.stringify(legacy)) }];
    },
    close: async () => {legacyClosed += 1;},
  };
  t.mock.method(KafkaClient.prototype, 'consumer', ({ groupId }) =>
    groupId.startsWith('schema-registry-legacy-') ? legacyConsumer : consumer);
  t.mock.method(KafkaClient.prototype, 'connect', async () => {});
  t.mock.method(KafkaClient.prototype, 'disconnect', () => {});
  t.mock.method(KafkaClient.prototype, 'createTopics', async () => ({ topics: [{ name: '_schemas', errorCode: 0 }] }));
  t.mock.method(KafkaClient.prototype, 'fetchMetadata', async (topics) => ({ topics: [{
    name: topics ? '_schemas' : '__schema_registry_typescript', errorCode: 0, partitions: [{ leaderId: 1 }],
  }] }));
  t.mock.method(KafkaClient.prototype, 'describeCluster', async () => ({ clusterId: 'cluster' }));
  t.mock.method(KafkaClient.prototype, 'initTransactions', async () => {});
  t.mock.method(KafkaClient.prototype, 'beginTransaction', () => {});
  t.mock.method(KafkaClient.prototype, 'send', async function ({ messages }) {
    if (JSON.parse(messages[0].key).keytype === 'NOOP') {
      return [{ partition: 0, baseOffset: enqueue(messages) }];
    }
    pendingWrites.set(this, messages);
    return [];
  });
  t.mock.method(KafkaClient.prototype, 'commitTransaction', async function () {
    commits += 1;
    if (commits === 1) {throw new Error('producer fenced');}
    if (remainingFences > 0) {
      remainingFences -= 1;
      throw fencedFailure;
    }
    if (nextCommitFailure) {
      const failure = nextCommitFailure;
      nextCommitFailure = undefined;
      throw failure;
    }
    enqueue(pendingWrites.get(this));
    pendingWrites.delete(this);
  });
  t.mock.method(KafkaClient.prototype, 'abortTransaction', async function () {
    aborts += 1;
    pendingWrites.delete(this);
  });

  const options = { brokers: ['localhost:9092'], readConsistency: 'local', startupTimeoutMs: 2000 };
  legacy.nextSchemaIds = { ':finance:': 0 };
  await assert.rejects(KafkaRegistryStore.connect(options), /state record is invalid/u);
  assert.equal(legacyClosed, 1);
  assert.equal(commits, 0);
  delete legacy.nextSchemaIds;
  legacyRead = false;

  remainingFences = 7;
  await assert.rejects(KafkaRegistryStore.connect(options), (error) => error === fencedFailure);
  assert.equal(commits, 8);
  assert.equal(aborts, 8);
  assert.equal(legacyClosed, 2);
  legacyRead = false;
  remainingFences = 1;
  const store = await KafkaRegistryStore.connect(options);
  t.after(() => store.close());
  const migrated = new SchemaRegistryService({ store });
  assert.equal((await migrated.getVersion('orders', 'latest')).id, registered.id);
  assert.equal((await migrated.getVersion('orders', 'latest')).schema, (await source.getVersion('orders', 'latest')).schema);
  assert.equal(legacyClosed, 3);
  assert.equal(commits, 10);
  assert.equal(aborts, 9);
  const state = await store.read((snapshot) => snapshot);
  assert.equal(state.subjects.orders[0].context, '.');
  assert.ok(state.nextSchemaIds['.'] > registered.id);
  assert.equal(state.contexts[':finance:'], true);
  assert.equal(state.contexts[':audit:'], true);
  assert.equal(await migrated.getMode(':finance:'), 'READONLY');
  assert.equal((await migrated.getConfig(':audit:events')).compatibilityLevel, 'FULL');

  const failure = new Error('commit unavailable');
  nextCommitFailure = failure;
  await assert.rejects(migrated.register('payments', schema), (error) => error === failure);
  assert.equal(aborts, 10);
  assert.equal(await store.read((snapshot) => snapshot.subjects.payments), undefined);
  const payment = await migrated.register('payments', schema);
  assert.equal((await migrated.getVersion('payments', 'latest')).id, payment.id);
  const priorAborts = aborts;
  remainingFences = 8;
  await assert.rejects(migrated.register('refunds', schema), (error) => error === fencedFailure);
  assert.equal(aborts, priorAborts + 8);
  assert.equal(await store.read((snapshot) => snapshot.subjects.refunds), undefined);
  const refund = await migrated.register('refunds', schema);
  assert.equal((await migrated.getVersion('refunds', 'latest')).id, refund.id);
  await assert.rejects(store.transact(() => {throw 'operation failed';}), (error) => error === 'operation failed');
  assert.equal((await migrated.getVersion('orders', 'latest')).id, registered.id);
});
