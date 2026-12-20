import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';
import { createTestBrokerServer } from './fixtures/broker-test-harness.mjs';
import { controllerTestTls } from './fixtures/controller-tls.mjs';

async function reservePort() {
  const server = createServer();
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

test('share consumers acknowledge, release and renew records across sessions', { timeout: 30_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-share-runtime-'));
  const logDirectory = join(root, 'broker');
  let broker;
  let client;
  const consumers = [];
  t.after(async () => {
    try {
      await Promise.allSettled(consumers.map((consumer) => consumer.close()));
    } finally {
      client?.disconnect();
      await broker?.close();
      await rm(root, { recursive: true, force: true });
    }
  });
  await formatKafkaStorage({
    logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: await reservePort() },
  });
  broker = createTestBrokerServer({
    host: '127.0.0.1', controllerBindHost: '127.0.0.1', port: 0, logDirectory,
    controllerTls: controllerTestTls, controlledShutdownEnable: false,
    groupShareHeartbeatIntervalMs: 1_000, groupShareSessionTimeoutMs: 60_000,
  });
  const address = await broker.start();
  client = new KafkaClient({ brokers: [`${address.host}:${address.port}`] });
  await client.createTopics({ topics: [{ name: 'share-orders', numPartitions: 1, replicationFactor: 1 }] });
  const reset = await client.incrementalAlterConfigs({ resources: ['share-explicit', 'share-renewing', 'share-implicit'].map((resourceName) => ({
    resourceType: 32, resourceName, configs: [{ name: 'share.auto.offset.reset', operation: 0, value: 'earliest' }],
  })) });
  assert.deepEqual(reset.responses.map(({ errorCode }) => errorCode), [0, 0, 0]);
  await client.send({ topic: 'share-orders', messages: ['one', 'two', 'three', 'four'].map((value) => ({ value, partition: 0 })) });

  const explicit = client.shareConsumer({
    groupId: 'share-explicit', acknowledgementMode: 'explicit', shareAcquireMode: 'record_limit', maxRecords: 4,
  });
  consumers.push(explicit);
  await explicit.subscribe(['share-orders']);
  assert.deepEqual(explicit.subscription(), ['share-orders']);
  const records = await explicit.poll({ maxWaitMs: 1_000 });
  assert.deepEqual(records.map(({ value }) => Buffer.from(value).toString()), ['one', 'two', 'three', 'four']);
  assert.deepEqual(explicit.getAssignment(), [{ topic: 'share-orders', partition: 0 }]);
  assert.ok(explicit.acquisitionLockTimeoutMs() > 0);
  assert.throws(() => explicit.poll({ maxWaitMs: 0 }), /Acknowledge every record/u);
  explicit.acknowledge(records[0]);
  explicit.acknowledge('share-orders', 0, records[1].offset, 'release');
  explicit.acknowledge(records[2], 'reject');
  explicit.acknowledge(records[3]);
  await explicit.commitSync();
  const next = await explicit.poll({ maxWaitMs: 1_000 });
  assert.ok(next.some(({ offset }) => offset === records[1].offset));
  for (const record of next) {explicit.acknowledge(record);}
  await explicit.commitAsync();
  await explicit.unsubscribe();
  assert.deepEqual(explicit.subscription(), []);
  await explicit.close();
  assert.throws(() => explicit.subscription(), /closed/u);

  const renewing = client.shareConsumer({ groupId: 'share-renewing', acknowledgementMode: 'explicit' });
  consumers.push(renewing);
  await renewing.subscribe(['share-orders']);
  const acquired = await renewing.poll({ maxWaitMs: 1_000 });
  assert.ok(acquired.length > 0);
  for (const record of acquired) {renewing.acknowledge(record, 'renew');}
  await renewing.commitSync();
  const renewed = await renewing.poll({ maxWaitMs: 0 });
  assert.deepEqual(renewed.map(({ offset }) => offset), acquired.map(({ offset }) => offset));
  for (const record of renewed) {renewing.acknowledge(record);}
  await renewing.commitSync();
  await renewing.close();

  const implicit = client.shareConsumer({ groupId: 'share-implicit', maxRecords: 2 });
  consumers.push(implicit);
  await implicit.subscribe(['share-orders']);
  const first = await implicit.poll({ maxWaitMs: 1_000 });
  assert.ok(first.length > 0);
  assert.throws(() => implicit.acknowledge(first[0]), /explicit/u);
  await implicit.commitSync();
  await implicit.close();

  const latest = client.shareConsumer({ groupId: 'share-default-latest' });
  consumers.push(latest);
  await latest.subscribe(['share-orders']);
  assert.deepEqual(await latest.poll({ maxWaitMs: 1_000 }), []);
  await client.send({ topic: 'share-orders', messages: [{ value: 'new', partition: 0 }] });
  const fresh = await latest.poll({ maxWaitMs: 1_000 });
  assert.deepEqual(fresh.map(({ value }) => Buffer.from(value).toString()), ['new']);
  await latest.close();
});
