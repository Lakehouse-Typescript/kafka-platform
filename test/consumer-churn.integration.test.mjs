import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';
import { createTestBrokerServer } from './fixtures/broker-test-harness.mjs';
import { controllerTestTls } from './fixtures/controller-tls.mjs';

test('consumers continue through repeated joins and leaves', { timeout: 45_000 }, async () => {
  const listener = createServer();
  await new Promise((resolve, reject) => listener.once('error', reject).listen(0, '127.0.0.1', resolve));
  const controllerPort = listener.address().port;
  await new Promise((resolve) => listener.close(resolve));
  const root = await mkdtemp(join(tmpdir(), 'kafka-consumer-churn-'));
  const logDirectory = join(root, 'broker');
  const stop = new AbortController();
  const consumers = [];
  const seen = new Set();
  let broker;
  let client;
  let tasks = [];
  try {
    await formatKafkaStorage({
      logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1,
      controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: controllerPort },
    });
    broker = createTestBrokerServer({
      host: '127.0.0.1', controllerBindHost: '127.0.0.1', port: 0, logDirectory,
      controllerTls: controllerTestTls, controlledShutdownEnable: false, groupInitialRebalanceDelayMs: 0,
    });
    const address = await broker.start();
    client = new KafkaClient({ brokers: [address.host + ':' + address.port] });
    await client.createTopics({ topics: [{ name: 'orders', numPartitions: 4, replicationFactor: 1 }] });
    const total = 4_000;
    await client.send({
      topic: 'orders',
      messages: Array.from({ length: total }, (_, i) => ({ partition: i % 4, value: String(i) })),
    });
    const createConsumer = () => {
      const consumer = client.consumer({
        groupId: 'churn', autoOffsetReset: 'earliest', enableAutoCommit: false,
        heartbeatIntervalMs: 1_000, sessionTimeoutMs: 6_000, rebalanceTimeoutMs: 6_000,
        fetchMaxWaitMs: 100, maxPollRecords: 100,
      });
      consumers.push(consumer);
      consumer.subscribe(['orders']);
      return consumer;
    };
    const poll = async (consumer, transient) => {
      while (!stop.signal.aborted) {
        try {
          const records = await consumer.poll({ signal: stop.signal });
          for (const record of records) {
            seen.add(record.partition + ':' + record.offset);
          }
          if (records.length) {
            await consumer.commit();
          }
          if (transient && consumer.assignment.length) {
            return;
          }
        } catch {
          if (stop.signal.aborted) {
            return;
          }
          await delay(25);
        }
      }
    };
    let joins = 0;
    tasks = [
      poll(createConsumer(), false),
      (async () => {
        for (; joins < 6 && !stop.signal.aborted; joins += 1) {
          const consumer = createConsumer();
          await poll(consumer, true);
          await consumer.close();
          await delay(20);
        }
      })(),
    ];
    const deadline = Date.now() + 20_000;
    while ((seen.size < total || joins < 6) && Date.now() < deadline) {
      await delay(50);
    }
    assert.equal(joins, 6);
    assert.equal(seen.size, total);
  } finally {
    stop.abort();
    await Promise.allSettled(tasks);
    await Promise.allSettled(consumers.map((consumer) => consumer.close()));
    client?.disconnect();
    await broker?.close();
    await rm(root, { recursive: true, force: true });
  }
});
