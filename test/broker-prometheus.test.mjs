import assert from 'node:assert/strict';
import test from 'node:test';
import { createKafkaTestBroker } from 'kafka-platform/testing';

test('local broker metrics report traffic, partition leadership and committed lag', async t => {
  const broker = await createKafkaTestBroker({ brokerOptions: { metricsPort: 0 } });
  t.after(() => broker.close());
  const client = broker.client();
  const topic = 'orders';
  await client.createTopics({ topics: [{ name: topic, numPartitions: 1, replicationFactor: 1 }] });
  await client.send({ topic, messages: [{ value: 'a' }, { value: 'b' }] });
  const consumer = client.consumer({ groupId: 'reader', autoOffsetReset: 'earliest', maxPollRecords: 1, enableAutoCommit: false });
  try {
    await consumer.subscribe([topic]);
    await consumer.poll({ maxWaitMs: 5000 });
    await consumer.commit();
    const text = await (await fetch('http://127.0.0.1:' + broker.server.metricsPort + '/metrics')).text();
    assert.match(text, /kafka_broker_requests_total [1-9]/);
    assert.match(text, /kafka_partition_available\{topic="orders",partition="0"\} 1/);
    assert.match(text, /kafka_consumer_lag\{group="reader",topic="orders",partition="0"\} 1/);
  } finally {await consumer.close();}
});
