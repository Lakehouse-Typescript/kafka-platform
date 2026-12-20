import assert from 'node:assert/strict';
import test from 'node:test';
import { createKafkaTestBroker } from 'kafka-platform/testing';

test('public testing subpath starts an isolated broker and creates client connections', async () => {
  const kafka = await createKafkaTestBroker();
  const client = kafka.client({ requestTimeoutMs: 5_000 });
  try {
    assert.equal(kafka.brokers.length, 1);
    assert.match(kafka.brokers[0], /^127\.0\.0\.1:\d+$/);
    const topic = `public-test-${Date.now()}`;
    const created = await client.createTopics({
      topics: [{ name: topic, numPartitions: 1, replicationFactor: 1 }],
    });
    assert.equal(created.topics[0]?.errorCode, 0);
    const produced = await client.send({
      topic,
      messages: [{ key: 'key', value: 'value' }],
      acks: -1,
    });
    assert.equal(produced.length, 1);
    assert.equal(produced[0]?.baseOffset, 0n);
  } finally {
    client.disconnect();
    await kafka.close();
    await kafka.close();
  }
});
