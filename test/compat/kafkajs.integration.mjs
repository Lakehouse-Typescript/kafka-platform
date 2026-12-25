import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { CompressionTypes, Kafka, logLevel } from 'kafkajs';
import { KafkaBrokerServer } from '../../dist/broker/server.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

async function reservePort() {
  const server = createServer();
  await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

test('KafkaJS produces compressed records and consumes them by group', { timeout: 60_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-kafkajs-'));
  const logDirectory = join(root, 'store');
  let broker;
  let admin;
  let producer;
  let consumer;
  t.after(async () => {
    await Promise.allSettled([consumer?.disconnect(), producer?.disconnect(), admin?.disconnect()]);
    await broker?.close();
    await rm(root, { recursive: true, force: true });
  });
  await formatKafkaStorage({
    logDirectory, clusterId: generateKafkaUuid(), nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: await reservePort() },
  });
  broker = new KafkaBrokerServer({ host: '127.0.0.1', port: 0, controllerBindHost: '127.0.0.1',
    logDirectory, controlledShutdownEnable: false });
  const address = await broker.start();
  const kafka = new Kafka({ brokers: [`${address.host}:${address.port}`], logLevel: logLevel.NOTHING });
  admin = kafka.admin();
  producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
  consumer = kafka.consumer({ groupId: 'kafkajs-reader' });
  await admin.connect();
  await admin.createTopics({ topics: [{ topic: 'orders', numPartitions: 1, replicationFactor: 1 }] });
  await producer.connect();
  await producer.send({ topic: 'orders', compression: CompressionTypes.GZIP,
    messages: [{ key: '1', value: 'first', headers: { source: 'kafkajs' } }, { key: '2', value: 'second' }] });
  await consumer.connect();
  await consumer.subscribe({ topic: 'orders', fromBeginning: true });
  const values = [];
  let timeout;
  const received = new Promise((resolve, reject) => {
    timeout = setTimeout(() => reject(new Error('Timed out waiting for KafkaJS records')), 30_000);
    consumer.run({ eachMessage: async ({ message }) => {
      values.push({ value: message.value.toString(), header: message.headers?.source?.toString() });
      if (values.length === 2) {resolve();}
    } }).catch(reject);
  });
  try {
    await received;
    assert.deepEqual(values, [{ value: 'first', header: 'kafkajs' }, { value: 'second', header: undefined }]);
  } finally {
    clearTimeout(timeout);
  }
});

test('KafkaJS reuses an idempotent producer after losing a successful reply', { timeout: 60_000 }, async (t) => {
  const { createKafkaTestBroker } = await import('../../dist/testing/index.js');
  const { default: Broker } = await import('kafkajs/src/broker/index.js');
  const { default: { KafkaJSConnectionError } } = await import('kafkajs/src/errors.js');
  const cluster = await createKafkaTestBroker({ brokerOptions: { controlledShutdownEnable: false } });
  const kafka = new Kafka({ brokers: cluster.brokers, logLevel: logLevel.NOTHING });
  const admin = kafka.admin();
  const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1, retry: { retries: 3, initialRetryTime: 10 } });
  t.after(async () => {
    await Promise.allSettled([producer.disconnect(), admin.disconnect()]);
    await cluster.close();
  });
  await admin.connect();
  const topic = 'lost-reply';
  await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
  await producer.connect();
  const original = Broker.prototype.produce;
  let dropped = false;
  t.mock.method(Broker.prototype, 'produce', async function (args) {
    const result = await original.call(this, args);
    if (!dropped) {
      dropped = true;
      throw new KafkaJSConnectionError('reply lost after append', { broker: cluster.brokers[0] });
    }
    return result;
  });
  for (const value of ['first', 'second']) {
    const [receipt] = await producer.send({ topic, acks: -1, messages: [{ partition: 0, value }] });
    assert.equal(receipt.baseOffset, value === 'first' ? '0' : '1');
  }
  assert.equal(dropped, true);
  assert.equal((await admin.fetchTopicOffsets(topic))[0].high, '2');
});

test('the KafkaJS example requires every requested partition exactly once', async () => {
  const { sendChecked } = await import('../../docs/send-checked.mjs');
  const messages = Array.from({ length: 4096 }, (_, id) => ({
    partition: id < 3277 ? 0 : 1 + (id - 3277) % 15, value: String(id),
  }));
  const receipts = Array.from({ length: 16 }, (_, partition) => ({ topicName: 'orders', partition, errorCode: 0 }));
  const send = (result) => sendChecked({ send: async () => result }, 'orders', messages);
  const partial = receipts.filter(({ partition }) => partition % 3 !== 0);
  await assert.rejects(send(partial), /0, 3, 6, 9, 12, 15/);
  await assert.rejects(send([...partial, ...partial]), /Unexpected/);
  await assert.rejects(send([{ ...receipts[0], errorCode: 6 }, ...receipts.slice(1)]), /code 6/);
  await assert.rejects(sendChecked({}, 'orders', [{ value: 'automatic' }]), /explicit partition/);
  assert.equal(await send(receipts), receipts);
});
