import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';
import { KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';

function topic(name, partitionCount = 1, errorCode = 0) {
  return { name, errorCode, partitions: Array.from({ length: partitionCount }, (_, partitionIndex) => ({
    partitionIndex, errorCode: 0, leaderId: 1, replicas: [1], inSyncReplicas: [1], offlineReplicas: [2],
  })) };
}

function createConsumer(options = {}) {
  const client = { registerBuiltinTelemetryMetric: () => () => {}, getMetadataRefreshIntervalMs: () => 0 };
  return { client, consumer: new KafkaConsumer(client, { groupId: 'group', enableAutoCommit: false, ...options }) };
}

test('pattern subscriptions use the client metadata refresh interval', async () => {
  for (const [interval, expectedCalls] of [[0, 2], [60_000, 1]]) {
    const client = new KafkaClient({ brokers: ['localhost:9092'], metadataRefreshIntervalMs: interval });
    const consumer = client.consumer({ groupId: 'pattern-group', enableAutoCommit: false });
    let calls = 0;
    let topics = [topic('orders.a')];
    client.fetchMetadata = async () => {calls += 1; return { topics };};
    try {
      consumer.subscribePattern('orders\\..*');
      await consumer.refreshLocalTopicPattern();
      topics = [topic('orders.b')];
      await consumer.refreshLocalTopicPattern();
      assert.equal(calls, expectedCalls);
      assert.deepEqual(consumer.subscription(), [interval === 0 ? 'orders.b' : 'orders.a']);
    } finally {
      await consumer.close();
      client.disconnect();
    }
  }
});

test('Classic pattern subscriptions refresh only when metadata changes', async () => {
  const { client, consumer } = createConsumer();
  let topics = [topic('orders.b'), topic('other'), topic('orders.a'), topic(null)];
  let calls = 0;
  let interval = 60_000;
  client.getMetadataRefreshIntervalMs = () => interval;
  client.fetchMetadata = async () => { calls += 1; return { topics }; };
  consumer.subscribePattern('orders\\..*');
  await consumer.refreshLocalTopicPattern();
  assert.deepEqual(consumer.subscription(), ['orders.a', 'orders.b']);
  consumer.needsRejoin = false;
  topics = [topic('orders.a', 2), topic('orders.c')];
  await consumer.refreshLocalTopicPattern();
  assert.equal(calls, 1);
  assert.equal(consumer.needsRejoin, false);
  interval = 0;
  await consumer.refreshLocalTopicPattern();
  assert.deepEqual(consumer.subscription(), ['orders.a', 'orders.c']);
  assert.equal(consumer.needsRejoin, true);
  consumer.needsRejoin = false;
  await consumer.refreshLocalTopicPattern();
  assert.equal(consumer.needsRejoin, false);

  let finish;
  client.fetchMetadata = () => new Promise((resolve) => { finish = resolve; });
  const refresh = consumer.refreshLocalTopicPattern();
  await consumer.subscribe(['manual']);
  finish({ topics });
  await refresh;
  assert.deepEqual(consumer.subscription(), ['manual']);
  await consumer.close();
});

test('Consumer metadata returns independent snapshots and handles missing topics', async () => {
  const { client, consumer } = createConsumer();
  const source = topic('orders');
  let topics = [source, topic(null)];
  client.fetchMetadata = async () => ({ topics });
  const listed = await consumer.listTopics();
  assert.equal(listed.length, 1);
  listed[0].partitions[0].replicas.push(99);
  listed[0].partitions[0].inSyncReplicas.push(99);
  listed[0].partitions[0].offlineReplicas.push(99);
  assert.deepEqual(source.partitions[0].replicas, [1]);
  assert.deepEqual(source.partitions[0].inSyncReplicas, [1]);
  assert.deepEqual(source.partitions[0].offlineReplicas, [2]);
  const partitions = await consumer.partitionsFor('orders');
  partitions[0].replicas.push(99);
  assert.deepEqual(source.partitions[0].replicas, [1]);
  assert.deepEqual(await consumer.partitionsFor('missing'), []);
  topics = [topic('orders', 1, 3)];
  assert.deepEqual(await consumer.partitionsFor('orders'), []);
  topics = [topic('orders')];
  topics[0].partitions[0].errorCode = 3;
  assert.deepEqual(await consumer.partitionsFor('orders'), []);
  topics[0].partitions[0].errorCode = 29;
  await assert.rejects(consumer.partitionsFor('orders'));
  topics = [topic('orders', 1, 29)];
  await assert.rejects(consumer.partitionsFor('orders'));
  await assert.rejects(consumer.partitionsFor(' '), KafkaProtocolError);
  const abort = new AbortController();
  const reason = new Error('cancelled');
  abort.abort(reason);
  await assert.rejects(consumer.listTopics({ signal: abort.signal }), (error) => error === reason);
  await consumer.close();
});

test('Consumer validates group metadata, seeking and rebalances', async () => {
  const { consumer } = createConsumer({ groupProtocol: 'consumer' });
  assert.throws(() => consumer.groupMetadata(), KafkaTransportError);
  for (const [id, epoch] of [['', 1], ['member', 0], ['member', -1], ['member', 0x8000_0000]]) {
    assert.throws(() => consumer.setStreamsGroupMetadata(id, epoch), KafkaProtocolError);
  }
  consumer.setStreamsGroupMetadata('member', 4);
  assert.deepEqual(consumer.groupMetadata(), {
    groupId: 'group', generationIdOrMemberEpoch: 4, memberId: 'member', groupInstanceId: null,
  });
  consumer.clearStreamsGroupMetadata();
  assert.throws(() => consumer.groupMetadata(), KafkaTransportError);
  const partition = { topic: 'orders', partition: 0 };
  consumer.currentAssignment = [partition];
  consumer.pause([partition]);
  assert.deepEqual(consumer.paused, [partition]);
  assert.throws(() => consumer.resume([{ ...partition, partition: 1 }]), /unassigned/u);
  consumer.resume([partition]);
  await consumer.seek(partition, 12n, 2);
  await assert.rejects(consumer.seek(partition, -1n), KafkaProtocolError);
  await assert.rejects(consumer.seek(partition, 1n, -2), KafkaProtocolError);
  await assert.rejects(consumer.seek({ ...partition, partition: 1 }, 1n), /unassigned/u);
  await consumer.close();
});

test('manual reassignment preserves pauses only for partitions still assigned', async () => {
  const { consumer } = createConsumer();
  const partitions = [0, 1, 2].map((partition) => ({topic: 'orders', partition}));
  try {
    await consumer.assign(partitions.slice(0, 2));
    consumer.pause(partitions.slice(0, 2));
    await consumer.assign(partitions.slice(1));
    assert.deepEqual(consumer.paused, [partitions[1]]);
    await consumer.assign(partitions);
    assert.deepEqual(consumer.paused, [partitions[1]]);
    consumer.resume([partitions[1]]);
    assert.deepEqual(consumer.paused, []);
  } finally {
    await consumer.close();
  }
});
