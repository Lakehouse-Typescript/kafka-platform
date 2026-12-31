import assert from 'node:assert/strict';
import test from 'node:test';
import { createKafkaTestBroker } from 'kafka-platform/testing';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';
import { decodeFetchRequest, encodeFetchResponse } from '../dist/protocol/fetch.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';

test('a one-batch Fetch budget lets every busy partition progress across topics', async (t) => {
  const broker = await createKafkaTestBroker({
    brokerOptions: { offsetsTopicPartitions: 1, transactionStateTopicPartitions: 1 },
  });
  t.after(() => broker.close());
  const client = broker.client();
  const topics = ['orders', 'shipments'];
  const assignment = topics.flatMap((topic) => [0, 1, 2].map((partition) => ({ topic, partition })));
  await client.createTopics({
    topics: topics.map((name) => ({ name, numPartitions: 3, replicationFactor: 1 })),
  });
  // Each response fits one batch. Keep all six partitions backlogged for two rounds.
  for (let i = 0; i < 3; i += 1) {
    await Promise.all(topics.map((topic) => client.send({
      topic,
      messages: [0, 1, 2].map((partition) => ({ partition, value: 'x'.repeat(150) })),
    })));
  }
  const consumer = client.consumer({
    groupId: 'fetch-order', autoOffsetReset: 'earliest', enableAutoCommit: false,
    fetchMaxBytes: 256, fetchMaxWaitMs: 10, maxPollRecords: 1,
  });
  try {
    await consumer.assign(assignment);
    for (let round = 0; round < 2; round += 1) {
      for (let i = 0; i < assignment.length; i += 1) {
        const records = await consumer.poll();
        assert.equal(records.length, 1);
        assert.equal(records[0].offset, BigInt(round));
      }
      assert.deepEqual(consumer.assignment, assignment);
      await consumer.commit();
      const committed = await consumer.committed(assignment);
      assert.deepEqual(committed.map(({ offset }) => offset), assignment.map(() => BigInt(round + 1)));
    }
  } finally {
    await consumer.close();
  }
});

for (const apiVersion of [4, 16]) {
  test(`Fetch v${apiVersion} rotates past idle siblings and matches reordered topic responses`, async (t) => {
    const topics = ['orders', 'shipments'].map((name, i) => ({
      name, topicId: Buffer.alloc(16, i + 1).toString('base64url'),
      partitions: [0, 1].map((partitionIndex) => ({ partitionIndex, leaderId: 1, leaderEpoch: 0 })),
    }));
    const client = {
      metadataSnapshot: { brokers: [{ nodeId: 1, host: 'broker', port: 9092 }], topics },
      registerBuiltinTelemetryMetric: () => () => {},
      async connectWithRole() {},
      async requestBrokerWithVersion(_broker, apiKey, _versions, encode) {
        assert.equal(apiKey, 1);
        const request = decodeFetchRequest(apiVersion, encode(apiVersion));
        let served = false;
        const response = request.topics.map(({ name, topicId, partitions }) => ({
          name, topicId,
          partitions: partitions.map(({ partitionIndex, fetchOffset }) => {
            // Only partition zero of each topic has records. One batch fills the response.
            const end = partitionIndex === 0 ? 50n : 0n;
            const records = !served && fetchOffset < end
              ? encodeRecordBatch([{ value: name ?? topicId }], 1024, { baseOffset: fetchOffset, baseTimestamp: 1 })
              : null;
            if (records) { served = true; }
            return { partitionIndex, errorCode: 0, highWatermark: end, lastStableOffset: end,
              abortedTransactions: null, records };
          }).reverse(),
        })).reverse();
        return { apiVersion, response: { body: encodeFetchResponse(apiVersion, response) } };
      },
    };
    const consumer = new KafkaConsumer(client, { fetchMaxBytes: 1 });
    t.after(() => consumer.close());
    const orders = { topic: 'orders', partition: 0 };
    const idle = { topic: 'orders', partition: 1 };
    const shipments = { topic: 'shipments', partition: 0 };
    await consumer.assign([orders, idle, shipments]);
    for (const partition of consumer.assignment) {
      await consumer.seek(partition, 0n);
    }
    const poll = async () => {
      const records = await consumer.poll();
      assert.equal(records.length, 1);
      const [record] = records;
      const topic = topics.find(({ name }) => name === record.topic);
      assert.equal(Buffer.from(record.value).toString(), apiVersion === 4 ? topic.name : topic.topicId);
      return [record.topic, record.offset];
    };
    assert.deepEqual(await poll(), ['orders', 0n]);
    assert.deepEqual(await poll(), ['shipments', 0n]);
    consumer.pause([orders]);
    assert.deepEqual(await poll(), ['shipments', 1n]);
    consumer.resume([orders]);
    assert.deepEqual(await poll(), ['orders', 1n]);
    assert.equal(await consumer.position(idle), 0n);
    await consumer.assign([orders, idle]);
    assert.deepEqual(await poll(), ['orders', 2n]);
  });
}
