import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreams, KafkaStreamsBuilder, kafkaStreamsStringSerde as serde } from '../dist/streams/index.js';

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
