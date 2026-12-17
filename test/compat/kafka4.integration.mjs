import assert from 'node:assert/strict';
import test from 'node:test';
import { randomUUID } from 'node:crypto';
import { KafkaClient } from '../../dist/client/kafka-client.js';

const brokerAddress = process.env.KAFKA_TEST_BROKER ?? '127.0.0.1:9092';

async function waitForBroker(client) {
  const deadline = Date.now() + 60_000;
  let lastError;
  while (Date.now() < deadline) {
    try {
      await client.connect();
      return;
    } catch (cause) {
      lastError = cause;
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
  }
  throw new Error(`Apache Kafka at ${brokerAddress} did not become ready`, { cause: lastError });
}

test('client produces and consumes through Apache Kafka 4.x', { timeout: 90_000 }, async () => {
  const id = randomUUID().replaceAll('-', '');
  const topic = `kafka4-interop-${id}`;
  const expectedValues = [`value-${id}-1`, `value-${id}-2`];
  const transactionalId = `kafka4-txn-${id}`;
  const client = new KafkaClient({
    brokers: [brokerAddress],
    clientId: 'kafka-platform-kafka4-test',
    connectionTimeoutMs: 1_000,
    requestTimeoutMs: 5_000,
    compression: 'lz4',
    lingerMs: 100,
  });
  const consumer = client.consumer({
    groupId: `kafka4-interop-${id}`,
    autoOffsetReset: 'earliest',
    fetchMaxWaitMs: 250,
    isolationLevel: 'read_committed',
    enableAutoCommit: false,
  });
  const transactionalClient = new KafkaClient({
    brokers: [brokerAddress],
    clientId: 'kafka-platform-kafka4-transaction-test',
    connectionTimeoutMs: 1_000,
    requestTimeoutMs: 10_000,
    transactionalId,
  });

  try {
    await waitForBroker(client);
    consumer.subscribe([topic]);
    const created = await client.createTopics({ topics: [{
      name: topic,
      numPartitions: 1,
      replicationFactor: 1,
    }] });
    assert.equal(created.topics[0]?.errorCode, 0);
    const sends = expectedValues.map((value) => client.send({
      topic,
      messages: [{ key: 'compatibility', value }],
    }));
    await client.flush();
    const metadata = await Promise.all(sends);
    assert.equal(metadata.length, 2);
    assert.equal(metadata[1]?.[0]?.baseOffset, (metadata[0]?.[0]?.baseOffset ?? -1n) + 1n);

    const deadline = Date.now() + 30_000;
    let received = [];
    while (received.length < expectedValues.length && Date.now() < deadline) {
      received = [...received, ...await consumer.poll()];
    }
    assert.deepEqual(received.map(({ value }) => Buffer.from(value ?? []).toString('utf8')), expectedValues);
    await consumer.commit();
    await consumer.commit([{ topic, partition: 0, offset: 1n }]);

    await waitForBroker(transactionalClient);
    transactionalClient.beginTransaction();
    await transactionalClient.sendOffsetsToTransaction(`kafka4-interop-${id}`, [{ topic, partition: 0, offset: 2n }],
      consumer.groupMetadata());
    let lookupSettled = false;
    const stableOffset = consumer.committed([{ topic, partition: 0 }]).finally(() => { lookupSettled = true; });
    void stableOffset.catch(() => undefined);
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.equal(lookupSettled, false, 'the offset stays unstable until the transaction finishes');
    await transactionalClient.commitTransaction();
    assert.equal((await stableOffset)[0]?.offset, 2n);

    transactionalClient.beginTransaction();
    const transactionSend = transactionalClient.send({
      topic, messages: [{ key: 'transaction', value: `committed-${id}` }],
    });
    await Promise.all([transactionSend, transactionalClient.commitTransaction()]);
    transactionalClient.beginTransaction();
    await transactionalClient.send({ topic, messages: [{ key: 'transaction', value: `aborted-${id}` }] });
    await transactionalClient.abortTransaction();

    const transactionDeadline = Date.now() + 30_000;
    let transactionRecords = [];
    let emptyPollsAfterCommit = 0;
    while (Date.now() < transactionDeadline &&
      (!transactionRecords.some(({ value }) => Buffer.from(value ?? []).toString('utf8') === `committed-${id}`) ||
        emptyPollsAfterCommit < 3)) {
      const polled = await consumer.poll();
      transactionRecords = [...transactionRecords, ...polled];
      if (transactionRecords.some(({ value }) => Buffer.from(value ?? []).toString('utf8') === `committed-${id}`) &&
        polled.length === 0) {
        emptyPollsAfterCommit += 1;
      }
    }
    assert.equal(emptyPollsAfterCommit, 3, 'consumer should poll past the aborted transaction');
    assert.deepEqual(transactionRecords.map(({ value }) => Buffer.from(value ?? []).toString('utf8')),
      [`committed-${id}`]);
  } finally {
    await consumer.close().catch(() => undefined);
    client.disconnect();
    transactionalClient.disconnect();
  }
});

test('two consumers sharing a client split Kafka 4 partitions without duplicate delivery', {
  timeout: 90_000,
}, async () => {
  const id = randomUUID().replaceAll('-', '');
  const topic = `kafka4-shared-group-${id}`;
  const groupId = `kafka4-shared-group-${id}`;
  const expectedValues = [`${id}-0a`, `${id}-0b`, `${id}-1a`, `${id}-1b`];
  const client = new KafkaClient({
    brokers: [brokerAddress],
    clientId: 'kafka-platform-kafka4-shared-consumers',
    connectionTimeoutMs: 1_000,
    requestTimeoutMs: 10_000,
  });
  const options = {
    groupId,
    autoOffsetReset: 'earliest',
    fetchMaxWaitMs: 100,
    sessionTimeoutMs: 10_000,
    heartbeatIntervalMs: 3_000,
    rebalanceTimeoutMs: 10_000,
    maxPollRecords: 1,
  };
  const first = client.consumer(options);
  const second = client.consumer(options);

  try {
    await waitForBroker(client);
    const created = await client.createTopics({ topics: [{
      name: topic,
      numPartitions: 2,
      replicationFactor: 1,
    }] });
    assert.equal(created.topics[0]?.errorCode, 0);
    first.subscribe([topic]);
    second.subscribe([topic]);
    await client.send({ topic, acks: -1, messages: [
      { key: '0a', value: expectedValues[0], partition: 0 },
      { key: '0b', value: expectedValues[1], partition: 0 },
      { key: '1a', value: expectedValues[2], partition: 1 },
      { key: '1b', value: expectedValues[3], partition: 1 },
    ] });

    let received = [];
    const deadline = Date.now() + 45_000;
    while (received.length < expectedValues.length && Date.now() < deadline) {
      const batches = await Promise.all([first.poll(), second.poll()]);
      assert.ok(batches.every((batch) => batch.length <= 1));
      received = [...received, ...batches.flat()];
    }

    const assignments = [first.assignment, second.assignment];
    const assignedPartitions = assignments.flat().map(({ partition }) => partition).sort((left, right) => left - right);
    assert.deepEqual(assignedPartitions, [0, 1]);
    assert.notEqual(assignments[0]?.[0]?.partition, assignments[1]?.[0]?.partition);
    const values = received.map(({ value }) => Buffer.from(value ?? []).toString('utf8')).sort();
    assert.deepEqual(values, [...expectedValues].sort());
    assert.equal(new Set(received.map(({ partition, offset }) => `${partition}:${offset}`)).size, received.length);
  } finally {
    await Promise.all([first.close(), second.close()]);
    client.disconnect();
  }
});
