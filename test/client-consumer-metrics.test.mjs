import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';
import { KafkaTransportError } from '../dist/errors.js';
import { createKafkaTestBroker } from 'kafka-platform/testing';

test('consumer metrics return a local snapshot of delivery, assignment, lag, and commits', async () => {
  const kafka = await createKafkaTestBroker();
  const client = kafka.client({ requestTimeoutMs: 5_000 });
  const topic = `consumer-metrics-${Date.now()}`;
  const consumer = client.consumer({
    groupId: `${topic}-group`,
    autoOffsetReset: 'earliest',
    enableAutoCommit: false,
    fetchMaxWaitMs: 10,
    maxPollRecords: 1,
  });
  try {
    await client.createTopics({ topics: [{ name: topic, numPartitions: 1, replicationFactor: 1 }] });
    await client.send({
      topic,
      messages: [
        { key: 'one', value: 'one' },
        { key: 'two', value: 'two' },
        { key: 'three', value: 'three' },
      ],
      acks: -1,
    });

    await consumer.subscribe([topic]);
    const first = await consumer.poll({ maxWaitMs: 5_000 });
    assert.equal(first.length, 1);

    const metadataFetch = client.fetchMetadata.bind(client);
    let metadataFetches = 0;
    client.fetchMetadata = (...args) => {
      metadataFetches += 1;
      return metadataFetch(...args);
    };
    const fetchesBeforeSnapshot = metadataFetches;
    const firstSnapshot = consumer.metrics();
    assert.equal(metadataFetches, fetchesBeforeSnapshot);
    assert.ok(firstSnapshot.rebalances >= 1);
    assert.equal(firstSnapshot.recordsFetched, 3);
    assert.equal(firstSnapshot.recordsDelivered, 1);
    assert.deepEqual(firstSnapshot.assignedPartitions, [{ topic, partition: 0 }]);
    assert.deepEqual(firstSnapshot.fetchLag, [{
      topic,
      partition: 0,
      position: 1n,
      endOffset: 3n,
      lag: 2n,
    }]);

    firstSnapshot.assignedPartitions[0].partition = 99;
    firstSnapshot.fetchLag[0].position = 99n;
    const secondSnapshot = consumer.metrics();
    assert.equal(secondSnapshot.assignedPartitions[0].partition, 0);
    assert.equal(secondSnapshot.fetchLag[0].position, 1n);

    const second = await consumer.poll({ maxWaitMs: 0 });
    assert.equal(second.length, 1);
    assert.equal(consumer.metrics().recordsFetched, 3);
    assert.equal(consumer.metrics().recordsDelivered, 2);

    await consumer.commit();
    const committedMetrics = consumer.metrics().commitLatency;
    assert.equal(committedMetrics.count, 1);
    assert.equal(committedMetrics.failures, 0);
    assert.ok(committedMetrics.totalMs >= 0);
    assert.equal(committedMetrics.averageMs, committedMetrics.totalMs);
  } finally {
    await consumer.close();
    await kafka.close();
  }
});

test('consumer metrics count failed broker offset commits', async () => {
  const broker = { nodeId: 1, host: 'broker', port: 9092 };
  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const failure = new KafkaTransportError('broker connection failed');
  const consumer = new KafkaConsumer({
    metadataSnapshot: {
      brokers: [broker],
      topics: [{ name: 'orders', topicId, errorCode: 0, partitions: [] }],
    },
    registerBuiltinTelemetryMetric: () => () => {},
    getMetadataRefreshIntervalMs: () => 0,
    async requestBrokerWithVersion() {
      throw failure;
    },
  }, { groupId: 'orders-metrics', enableAutoCommit: false });
  consumer.currentCoordinator = broker;
  consumer.memberId = 'member-a';
  consumer.generationId = 1;
  consumer.currentAssignment = [{ topic: 'orders', partition: 0 }];
  consumer.positions.set('orders\u00000', 4n);
  try {
    await assert.rejects(consumer.commit(), (error) => error === failure);
    const metrics = consumer.metrics().commitLatency;
    assert.equal(metrics.count, 1);
    assert.equal(metrics.failures, 1);
    assert.ok(metrics.totalMs >= 0);
    assert.equal(metrics.averageMs, metrics.totalMs);
  } finally {
    consumer.memberId = '';
    await consumer.close();
  }
});
