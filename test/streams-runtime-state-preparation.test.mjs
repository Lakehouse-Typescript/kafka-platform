import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreams, KafkaStreamsBuilder, KafkaStreamsJoinWindows, kafkaStreamsStringSerde as serde } from '../dist/streams/index.js';

const signal = new AbortController().signal;
const serdes = { keySerde: serde, valueSerde: serde };

function tableStreams(scenario) {
  const builder = new KafkaStreamsBuilder();
  builder.table('orders', { ...serdes, storeName: 'orders-store' }).toStream().to('output');
  const streams = new KafkaStreams(builder.build(), { applicationId: 'app', brokers: ['localhost:9092'] });
  const calls = [];
  let created = false;
  streams.consumer.partitionsFor = async (topic) => {
    calls.push(['partitions', topic]);
    if (topic === 'orders') {return scenario === 'missing-source' ? [] : [{ partitionIndex: 0 }];}
    return created ? [{ partitionIndex: 0 }] : [];
  };
  streams.client.createTopics = async ({ topics }) => {
    calls.push(['create', topics]);
    created = true;
    return { topics: [{ name: topics[0].name, errorCode: 0 }] };
  };
  streams.client.describeConfigs = async ({ resources }) => {
    calls.push(['config', resources]);
    return { results: [{ resourceName: resources[0].resourceName, errorCode: 0,
      configs: [{ name: 'cleanup.policy', value: 'compact' }] }] };
  };
  streams.client.fetchMetadata = async (names) => {
    calls.push(['metadata', names]);
    return { topics: scenario === 'missing-metadata' ? [] : names.map((name) => ({ name, errorCode: 0, topicId: 'id' })) };
  };
  return { streams, calls };
}

test('Streams prepares changelog partitions and remembers their topic identity', async () => {
  const { streams, calls } = tableStreams();
  try {
    await streams.prepareStateStores(signal);
    assert.equal(streams.stateStorePartitionCounts.get('orders-store'), 1);
    assert.equal(streams.stateStoreTopicIds.get('orders-store'), 'id');
    const creation = calls.find(([kind]) => kind === 'create')[1][0];
    assert.equal(creation.name, 'app-orders-store-changelog');
    assert.equal(creation.numPartitions, 1);
    assert.ok(creation.configs.some(({ name, value }) => name === 'cleanup.policy' && value === 'compact'));
    await streams.prepareStateStores(signal);
    assert.equal(calls.filter(([kind]) => kind === 'create').length, 1);
    assert.equal(calls.filter(([kind]) => kind === 'config').length, 1);
  } finally {
    await streams.close();
  }
});

test('Streams reports missing source and changelog metadata during preparation', async () => {
  for (const [scenario, message] of [
    ['missing-source', /source topic orders has no partitions/u],
    ['missing-metadata', /could not read metadata for changelog topic/u],
  ]) {
    const { streams } = tableStreams(scenario);
    try {
      await assert.rejects(streams.prepareStateStores(signal), message);
    } finally {
      await streams.close();
    }
  }
});

test('Streams purges only committed repartition offsets and reports cleanup failures', async () => {
  const builder = new KafkaStreamsBuilder();
  builder.stream('orders', serdes).repartition({ name: 'aligned', numberOfPartitions: 1 }).to('output');
  const logs = [];
  const streams = new KafkaStreams(builder.build(), {
    applicationId: 'app', brokers: ['localhost:9092'], onLog: (event) => logs.push(event),
  });
  const topic = streams.physicalTopicName(streams.repartitionTopics[0].name);
  const calls = [];
  streams.client.deleteRecords = async (request) => {calls.push(request);};
  try {
    await streams.purgeCommittedRepartitionRecords([{ topic: 'orders', partition: 0, offset: 5n }]);
    assert.deepEqual(calls, []);
    await streams.purgeCommittedRepartitionRecords([
      { topic: 'orders', partition: 0, offset: 5n }, { topic, partition: 1, offset: 9n },
    ]);
    assert.deepEqual(calls, [{ partitions: [{ topic, partition: 1, offset: 9n }] }]);
    const failure = new Error('delete unavailable');
    streams.client.deleteRecords = async () => {throw failure;};
    await streams.purgeCommittedRepartitionRecords([{ topic, partition: 0, offset: 2n }]);
    assert.equal(logs.at(-1).cause, failure);
    assert.match(logs.at(-1).message, /could not purge committed repartition records/u);
  } finally {
    await streams.close();
  }
});

test('Streams keeps transaction identities stable and rejects active identity changes', async () => {
  const builder = new KafkaStreamsBuilder();
  builder.stream('orders', serdes).to('output');
  const streams = new KafkaStreams(builder.build(), {
    applicationId: 'app', brokers: ['localhost:9092'], processingGuarantee: 'exactly_once_v2',
  });
  try {
    await assert.rejects(streams.getTransactionClient(0, []), /without assigned source partitions/u);
    await assert.rejects(streams.createTransactionClient(0), /identity is not initialized/u);
    streams.processId = 'process-a';
    let disconnected = 0;
    const previous = { id: 'old', active: true, client: { async disconnectAsync() {disconnected += 1;} } };
    streams.transactionClients.set(0, previous);
    await assert.rejects(streams.createTransactionClient(0), /during an active transaction/u);
    previous.active = false;
    const producer = await streams.createTransactionClient(0);
    assert.equal(disconnected, 1);
    assert.equal(streams.transactionClients.get(0).id, 'app-process-a-1');
    assert.equal(await streams.createTransactionClient(0), producer);
  } finally {
    await streams.close();
  }
});

test('Streams prepares unlogged stores without creating changelogs', async () => {
  const builder = new KafkaStreamsBuilder();
  builder.stream('orders', serdes).processValues(() => ({ process() {} }), {
    stateStores: [{ name: 'local', ...serdes, loggingEnabled: false }],
  }).to('output');
  const streams = new KafkaStreams(builder.build(), { applicationId: 'app', brokers: ['localhost:9092'] });
  const created = [];
  const partitions = [{ partitionIndex: 0 }, { partitionIndex: 1 }];
  streams.consumer.partitionsFor = async (topic) => topic === 'orders' || created.includes(topic) ? partitions : [];
  streams.client.createTopics = async ({ topics }) => {
    created.push(...topics.map(({ name }) => name));
    return { topics: topics.map(({ name }) => ({ name, errorCode: 0 })) };
  };
  streams.client.describeConfigs = async ({ resources }) => ({ results: [{
    resourceName: resources[0].resourceName, errorCode: 0, configs: [{ name: 'cleanup.policy', value: 'compact' }],
  }] });
  streams.client.fetchMetadata = async (topics) => {
    assert.ok(topics.every((topic) => !topic.includes('-local-')));
    return { topics: topics.map((name) => ({ name, errorCode: 0, topicId: 'id' })) };
  };
  try {
    await streams.prepareStateStores(signal);
    await streams.prepareStateStores(signal);
    assert.equal(streams.stateStorePartitionCounts.get('local'), 2);
    assert.equal(streams.stateStoreTopicIds.has('local'), false);
    assert.equal(created.length, 1);
  } finally {
    await streams.close();
  }
});

test('Streams rejects changelog names beyond the Kafka topic limit', async () => {
  const builder = new KafkaStreamsBuilder();
  builder.table('orders', { ...serdes, storeName: 'orders-store' }).toStream().to('output');
  const streams = new KafkaStreams(builder.build(), { applicationId: 'a'.repeat(245), brokers: ['localhost:9092'] });
  streams.consumer.partitionsFor = async () => [{ partitionIndex: 0 }];
  try {
    await assert.rejects(streams.prepareStateStores(signal), /changelog topic name.*is invalid/u);
    assert.equal(streams.stateStorePartitionCounts.size, 0);
  } finally {
    await streams.close();
  }
});

test('Streams checks join store counts for topologies without co-partition groups', async () => {
  for (const type of ['table', 'stream']) {
    const builder = new KafkaStreamsBuilder();
    if (type === 'table') {
      builder.table('a', { ...serdes, storeName: 'a-store' })
        .leftJoin(builder.table('b', { ...serdes, storeName: 'b-store' }), (_key, a, b) => a + b,
          { storeName: 'joined' }).toStream().to('output');
    } else {
      builder.stream('a', serdes).join(builder.stream('b', serdes), (_key, a, b) => a + b,
        KafkaStreamsJoinWindows.ofTimeDifferenceWithNoGrace(10), { storeName: 'joined', valueSerde: serde }).to('output');
    }
    const topology = { ...builder.build(), coPartitionGroups: [] };
    const streams = new KafkaStreams(topology, { applicationId: 'app', brokers: ['localhost:9092'] });
    streams.stateStores = streams.stateStores.map((store) => ({ ...store, loggingEnabled: false }));
    let count = 2;
    streams.consumer.partitionsFor = async (topic) => Array.from({ length: topic === 'a' ? 1 : count },
      (_, partitionIndex) => ({ partitionIndex }));
    try {
      await assert.rejects(streams.prepareStateStores(signal), type === 'table'
        ? /table joins require both tables/u : /window joins require both input streams/u);
      count = 1;
      await streams.prepareStateStores(signal);
    } finally {
      await streams.close();
    }
  }
});
