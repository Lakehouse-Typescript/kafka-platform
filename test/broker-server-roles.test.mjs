import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaBrokerServer } from '../dist/broker/server.js';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';

async function unusedPort() {
  const server = createServer();
  await new Promise((resolve, reject) => {server.once('error', reject); server.listen(0, '127.0.0.1', resolve);});
  const { port } = server.address();
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return port;
}

test('controller-only nodes open their controller listeners and reject a mismatched quorum listener', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-controller-role-'));
  let server;
  let client;
  t.after(async () => {
    client?.disconnect();
    await server?.close();
    await rm(root, { recursive: true, force: true });
  });
  const port = await unusedPort();
  const endpoint = { name: 'CONTROLLER', host: '127.0.0.1', port };
  await formatKafkaStorage({ logDirectory: root, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1,
    controllerEndpoint: endpoint });
  const options = { processRoles: ['controller'], logDirectory: root, nodeId: 1, onLog() {} };
  server = new KafkaBrokerServer({ ...options, controllerListeners: [{ name: 'OTHER', port: 0 }] });
  await assert.rejects(server.start(), /must match the stored quorum listener/u);
  await server.close();
  server = new KafkaBrokerServer({ ...options, controllerListeners: [
    { name: 'CONTROLLER', port: 0 }, { name: 'SECOND', port: 0 },
  ] });
  assert.deepEqual(await server.start(), { host: '127.0.0.1', port });
  assert.equal(server.address, undefined);
  assert.deepEqual(server.controllerAddress, { host: '127.0.0.1', port });
  assert.equal(server.controllerServerForListener('controller').address().port, port);
  assert.ok(server.controllerServerForListener('second').address().port > 0);
  assert.equal(server.controllerServerForListener('missing'), undefined);
  client = new KafkaClient({ controllers: ['127.0.0.1:' + port] });
  const features = await client.admin.cluster.describeFeatures({ endpointType: 2 });
  assert.ok(features.supportedFeatures.some(({ name }) => name === 'metadata.version'));
});

test('listener addresses follow the availability of each listener', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-listener-addresses-'));
  const port = await unusedPort();
  await formatKafkaStorage({ logDirectory: root, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port } });
  const server = new KafkaBrokerServer({ logDirectory: root, nodeId: 1, controlledShutdownEnable: false, onLog() {},
    listeners: [{ name: 'INTERNAL', port: 0 }, { name: 'PUBLIC', port: 0 }],
    controllerListeners: [{ name: 'CONTROLLER', port: 0 }, { name: 'SECOND', port: 0 }] });
  t.after(async () => {await server.close(); await rm(root, { recursive: true, force: true });});

  assert.deepEqual(server.brokerListenerAddresses, []);
  assert.deepEqual(server.controllerListenerAddresses, []);
  await server.start();
  assert.deepEqual(server.brokerListenerAddresses.map(({ name }) => name), ['INTERNAL', 'PUBLIC']);
  assert.deepEqual(server.controllerListenerAddresses.map(({ name }) => name), ['CONTROLLER', 'SECOND']);

  for (const listener of [server.brokerServerForListener('PUBLIC'), server.controllerServerForListener('SECOND')]) {
    await new Promise((resolve, reject) => listener.close((error) => error ? reject(error) : resolve()));
  }
  assert.deepEqual(server.brokerListenerAddresses.map(({ name }) => name), ['INTERNAL']);
  assert.deepEqual(server.controllerListenerAddresses.map(({ name }) => name), ['CONTROLLER']);
});
