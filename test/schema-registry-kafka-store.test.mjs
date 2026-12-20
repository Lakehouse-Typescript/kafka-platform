import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaRegistryStore, SchemaRegistryService } from '../dist/schema-registry/index.js';
import { formatKafkaStorage, generateKafkaUuid } from '../dist/storage/storage-format.js';
import { controllerTestTls } from './fixtures/controller-tls.mjs';
import { createTestBrokerServer } from './fixtures/broker-test-harness.mjs';

async function reservePorts(count) {
  const servers = [];
  try {
    const ports = [];
    for (let index = 0; index < count; index += 1) {
      const server = createServer();
      servers.push(server);
      await new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(0, '127.0.0.1', resolve);
      });
      const address = server.address();
      assert.ok(address && typeof address !== 'string');
      ports.push(address.port);
    }
    return ports;
  } finally {
    await Promise.all(servers.filter((server) => server.listening).map((server) =>
      new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()))));
  }
}

test('Kafka-backed registry validates read consistency before connecting', async () => {
  await assert.rejects(
    KafkaRegistryStore.connect({ brokers: ['localhost:9092'], readConsistency: 'invalid' }),
    /readConsistency must be committed or local/,
  );
});

test('Kafka-backed registry requires brokers and distinct migration topics', async () => {
  await assert.rejects(KafkaRegistryStore.connect({ brokers: [] }), /requires at least one broker/u);
  await assert.rejects(KafkaRegistryStore.connect({
    brokers: ['localhost:9092'], topic: 'schemas', legacyTopic: 'schemas',
  }), /legacy snapshot topic/u);
});

test('Kafka-backed registries coordinate writes and recover their schemas after reopening', {
  timeout: 180_000,
}, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-registry-store-'));
  const logDirectory = join(root, 'store');
  const services = [];
  const stores = [];
  let broker;
  t.after(async () => {
    await Promise.all(services.map((service) => service.close().catch(() => undefined)));
    await broker?.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });
  const clusterId = generateKafkaUuid();
  const [brokerPort, controllerPort] = await reservePorts(2);
  await formatKafkaStorage({
    logDirectory,
    clusterId,
    nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: controllerPort },
  });
  broker = createTestBrokerServer({
    host: '127.0.0.1',
    controllerBindHost: '127.0.0.1',
    port: brokerPort,
    logDirectory,
    controllerTls: controllerTestTls,
  });
  const address = await broker.start();
  const options = { brokers: [`127.0.0.1:${address.port}`], startupTimeoutMs: 30_000 };
  const open = async () => {
    const store = await KafkaRegistryStore.connect(options);
    stores.push(store);
    const service = new SchemaRegistryService({ store });
    services.push(service);
    return service;
  };
  const first = await open();
  const second = await open();
  assert.equal(await stores[0].getKafkaClusterId(), clusterId);
  assert.equal((await first.getClusterMetadata()).scope.clusters['kafka-cluster'],
    process.env.SCHEMA_REGISTRY_KAFKA_CLUSTER_ID ?? clusterId);
  const order = {
    schemaType: 'AVRO',
    schema: JSON.stringify({ type: 'record', name: 'Order', fields: [{ name: 'id', type: 'string' }] }),
  };
  const customer = {
    schemaType: 'AVRO',
    schema: JSON.stringify({ type: 'record', name: 'Customer', fields: [{ name: 'id', type: 'long' }] }),
  };
  const [orderVersion, customerVersion] = await Promise.all([
    first.register('orders', order),
    second.register('customers', customer),
  ]);
  assert.notEqual(orderVersion.id, customerVersion.id);
  assert.equal(orderVersion.version, 1);
  assert.equal(customerVersion.version, 1);
  const firstStore = stores[0];
  const write = firstStore.writeRecords.bind(firstStore);
  let signalDraftReady;
  let resumeFirst;
  const draftReady = new Promise((resolve) => { signalDraftReady = resolve; });
  const resume = new Promise((resolve) => { resumeFirst = resolve; });
  let intercept = true;
  firstStore.writeRecords = async (records) => {
    if (intercept) {
      intercept = false;
      signalDraftReady();
      await resume;
    }
    return write(records);
  };
  const shipment = { schemaType: 'AVRO', schema: JSON.stringify({ type: 'record', name: 'Shipment', fields: [] }) };
  const invoice = { schemaType: 'AVRO', schema: JSON.stringify({ type: 'record', name: 'Invoice', fields: [] }) };
  const firstRegistration = first.register('shipments', shipment);
  await Promise.race([draftReady, firstRegistration.then(() => { throw new Error('Registration skipped the write'); })]);
  let invoiceVersion;
  try {
    invoiceVersion = await second.register('invoices', invoice);
  } finally {
    resumeFirst();
  }
  const shipmentVersion = await firstRegistration;
  assert.notEqual(shipmentVersion.id, invoiceVersion.id);
  assert.equal((await first.getVersion('invoices', 'latest')).id, invoiceVersion.id);
  const poll = firstStore.consumer.poll.bind(firstStore.consumer);
  let signalPaused;
  let resumePolling;
  const paused = new Promise((resolve) => { signalPaused = resolve; });
  const resumed = new Promise((resolve) => { resumePolling = resolve; });
  firstStore.consumer.poll = async () => {
    signalPaused();
    await resumed;
    return poll();
  };
  await paused;
  let receiptVersion;
  let receiptRead;
  try {
    receiptVersion = await second.register('receipts', {
      schemaType: 'AVRO', schema: JSON.stringify({ type: 'record', name: 'Receipt', fields: [] }),
    });
    receiptRead = first.getVersion('receipts', 'latest');
    const pending = Symbol('pending');
    const outcome = await Promise.race([
      receiptRead,
      new Promise((resolve) => { setTimeout(() => resolve(pending), 100); }),
    ]);
    assert.equal(outcome, pending, 'committed reads wait for the local replica');
  } finally {
    resumePolling();
    firstStore.consumer.poll = poll;
  }
  assert.equal((await receiptRead).id, receiptVersion.id);
  await Promise.all([first.close(), second.close()]);
  await assert.rejects(stores[0].read(() => {}), /not connected/u);
  await assert.rejects(stores[0].transact(() => {}), /not connected/u);
  await stores[0].close();
  const reopened = await open();
  assert.equal((await reopened.getVersion('orders', 'latest')).id, orderVersion.id);
  assert.equal((await reopened.getVersion('customers', 'latest')).id, customerVersion.id);
  assert.equal((await reopened.getVersion('shipments', 'latest')).id, shipmentVersion.id);
  assert.equal((await reopened.getVersion('invoices', 'latest')).id, invoiceVersion.id);
  assert.equal((await reopened.getVersion('receipts', 'latest')).id, receiptVersion.id);
  assert.equal((await reopened.lookup('orders', order)).id, orderVersion.id);
});
