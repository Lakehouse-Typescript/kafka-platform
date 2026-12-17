import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { parseProto } from 'buffers-protocol/compiler';
import { KafkaClient } from '../dist/client/index.js';
import { InMemoryRegistryStore, KafkaRegistryStore, SchemaRegistryService } from '../dist/schema-registry/index.js';
import { formatKafkaStorage, generateKafkaUuid } from '../dist/storage/storage-format.js';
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

test('a legacy snapshot migrates schemas, contexts, configuration and associations', { timeout: 90_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'registry-migration-'));
  const logDirectory = join(root, 'broker');
  const memory = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store: memory, modeMutability: true });
  let broker;
  let client;
  let migrated;
  t.after(async () => {
    await migrated?.close();
    await service.close();
    client?.disconnect();
    await broker?.close();
    await rm(root, { recursive: true, force: true });
  });

  const avro = { schemaType: 'AVRO', schema: '"string"' };
  const proto = { schemaType: 'PROTOBUF', schema: 'syntax = "proto3"; message Order { string id = 1; }' };
  const first = await service.register('orders', avro);
  const second = await service.register(':team:events', proto);
  await service.putConfig({ compatibilityLevel: 'FULL' }, ':team:events');
  await service.putMode('READONLY', ':team:events');
  await service.createAssociation({ resourceName: 'orders', resourceNamespace: 'team', resourceId: 'orders-id',
    associations: [{ subject: 'orders', lifecycle: 'WEAK' }] });
  const legacy = await memory.read((state) => structuredClone(state));
  delete legacy.globalConfigExplicit;
  delete legacy.nextSchemaIds;
  delete legacy.contexts;
  delete legacy.contextModes;
  for (const version of Object.values(legacy.subjects).flat()) {delete version.context;}
  for (const association of legacy.associations) {delete association.guid;}
  const oldProto = JSON.stringify(parseProto(proto.schema, 'schema.proto'));
  const protoSchema = Object.values(legacy.schemas).find(({ id }) => id === second.id);
  protoSchema.canonicalSchema = oldProto;
  protoSchema.schema = oldProto;

  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: await reservePort() } });
  broker = createTestBrokerServer({ host: '127.0.0.1', controllerBindHost: '127.0.0.1', port: 0,
    logDirectory, controllerTls: controllerTestTls });
  const address = await broker.start();
  const brokers = [`127.0.0.1:${address.port}`];
  client = new KafkaClient({ brokers });
  await client.createTopics({ topics: ['legacy', 'invalid'].map((name) => ({ name, numPartitions: 1, replicationFactor: 1 })) });
  await client.send({ topic: 'legacy', messages: [
    { key: 'ignored', value: '{}' }, { key: 'registry-state', value: null },
    { key: 'registry-state', value: JSON.stringify(legacy) },
  ] });
  await client.send({ topic: 'invalid', messages: [{ key: 'registry-state', value: '{"nextSchemaId":0}' }] });
  const options = { brokers, topic: 'schemas', legacyTopic: 'legacy', readConsistency: 'local', startupTimeoutMs: 20_000 };
  migrated = await KafkaRegistryStore.connect(options);
  const restored = new SchemaRegistryService({ store: migrated });
  assert.equal((await restored.getVersion('orders', 'latest')).id, first.id);
  const event = await restored.getVersion(':team:events', 'latest');
  assert.equal(event.id, second.id);
  assert.match(event.schema, /message Order/u);
  assert.equal((await restored.getConfig(':team:events')).compatibilityLevel, 'FULL');
  assert.equal(await restored.getMode(':team:events'), 'READONLY');
  const associations = await restored.getAssociationsBySubject('orders');
  assert.equal(associations.length, 1);
  assert.match(associations[0].guid, /^[0-9a-f-]{36}$/u);
  await assert.rejects(KafkaRegistryStore.connect({ ...options, topic: 'bad-schemas', legacyTopic: 'invalid' }),
    /state record is invalid/u);
  await assert.rejects(KafkaRegistryStore.connect({ ...options, topic: 'legacy' }), /legacy snapshot topic/u);
});
