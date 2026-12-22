import assert from 'node:assert/strict';
import test from 'node:test';
import { createKafkaTestBroker } from 'kafka-platform/testing';

test('public testing subpath starts an isolated broker and creates client connections', async () => {
  const kafka = await createKafkaTestBroker();
  const client = kafka.client({ requestTimeoutMs: 5_000 });
  let disconnectCalls = 0;
  const disconnectAsync = client.disconnectAsync.bind(client);
  client.disconnectAsync = async () => {
    disconnectCalls += 1;
    await disconnectAsync();
  };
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
    await Promise.all([kafka.close(), kafka.close()]);
  }
  assert.equal(disconnectCalls, 1);
  assert.throws(() => kafka.client(), /Test broker is closed/u);
});

test('public testing subpath restarts a broker from its retained storage', async () => {
  const kafka = await createKafkaTestBroker();
  const firstClient = kafka.client({ requestTimeoutMs: 5_000 });
  const topic = `public-restart-${Date.now()}`;
  try {
    await firstClient.createTopics({
      topics: [{ name: topic, numPartitions: 1, replicationFactor: 1 }],
    });
    const first = await firstClient.send({
      topic,
      messages: [{ key: 'first', value: 'before restart' }],
      acks: -1,
    });
    assert.equal(first[0]?.baseOffset, 0n);

    await kafka.crash();
    assert.throws(() => kafka.server, /Test broker is stopped/u);
    const restartedAddress = await kafka.restart();
    assert.deepEqual(restartedAddress, kafka.address);

    const restartedClient = kafka.client({ requestTimeoutMs: 5_000 });
    const metadata = await restartedClient.fetchMetadata([topic]);
    assert.ok(metadata.topics.some(({ name }) => name === topic));
    const second = await restartedClient.send({
      topic,
      messages: [{ key: 'second', value: 'after restart' }],
      acks: -1,
    });
    assert.equal(second[0]?.baseOffset, 1n);
  } finally {
    await kafka.close();
  }
});
