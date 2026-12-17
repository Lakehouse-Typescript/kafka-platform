import assert from 'node:assert/strict';
import test from 'node:test';
import { createRegistryState, InMemoryRegistryStore, SchemaRegistryService } from '../dist/schema-registry/index.js';
import { applyRegistryRecord, diffRegistryState, recordsForRegistryState } from '../dist/schema-registry/storage/kafka-format.js';

test('registry Kafka records replay schemas, configuration and tombstones', async (t) => {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store, modeMutability: true });
  t.after(() => service.close());
  await service.register('orders', { schemaType: 'JSON', schema: '{"type":"object"}' });
  await service.putConfig({ compatibilityLevel: 'FULL' }, 'orders');
  const initial = await store.read((state) => structuredClone(state));
  const replayed = createRegistryState();
  for (const { key, value } of recordsForRegistryState(initial)) {
    applyRegistryRecord(replayed, key, value ?? undefined, undefined);
  }
  const restored = new SchemaRegistryService({ store: new InMemoryRegistryStore(replayed) });
  t.after(() => restored.close());
  assert.deepEqual(await restored.listVersions('orders'), [1]);
  assert.equal((await restored.getConfig('orders')).compatibilityLevel, 'FULL');
  assert.equal((await restored.getVersion('orders', 1)).schema, (await service.getVersion('orders', 1)).schema);

  await service.deleteVersion('orders', 1);
  const deleted = await store.read((state) => structuredClone(state));
  for (const { key, value } of diffRegistryState(initial, deleted)) {
    applyRegistryRecord(replayed, key, value ?? undefined, undefined);
  }
  assert.equal(replayed.subjects.orders[0].deleted, true);
  await service.deleteVersion('orders', 1, { permanent: true });
  const purged = await store.read((state) => structuredClone(state));
  for (const { key, value } of diffRegistryState(deleted, purged)) {
    applyRegistryRecord(replayed, key, value ?? undefined, undefined);
  }
  assert.equal(replayed.subjects.orders, undefined);
});

test('registry Kafka records replay and remove resource associations', async (t) => {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store });
  t.after(() => service.close());
  await service.register('orders-value', { schemaType: 'JSON', schema: '{"type":"object"}' });
  await service.createAssociation({
    resourceName: 'orders',
    resourceNamespace: 'cluster',
    resourceId: 'resource-1',
    associations: [{ subject: 'orders-value', associationType: 'value', lifecycle: 'WEAK' }],
  });
  const initial = await store.read((state) => structuredClone(state));
  const replayed = createRegistryState();
  for (const { key, value } of recordsForRegistryState(initial)) {
    applyRegistryRecord(replayed, key, value ?? undefined, undefined);
  }
  assert.deepEqual(replayed.associations, initial.associations);
  await service.deleteAssociations('resource-1');
  const removed = await store.read((state) => structuredClone(state));
  for (const { key, value } of diffRegistryState(initial, removed)) {
    applyRegistryRecord(replayed, key, value ?? undefined, undefined);
  }
  assert.deepEqual(replayed.associations, []);
});

test('versioned metadata and inherited rules survive Kafka record replay', async (t) => {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store });
  t.after(() => service.close());
  const original = { schemaType: 'PROTOBUF', schema: 'syntax = "proto3"; message Order { string id = 1; }' };
  const next = { schemaType: 'PROTOBUF', schema: 'syntax = "proto3"; message Order { string id = 1; int32 count = 2; }' };
  await service.register('orders', {
    ...original, metadata: { properties: { team: 'orders', 'confluent:version': '1' } },
    ruleSet: { domainRules: [{ name: 'checkOrder', type: 'CEL', expr: 'true' }] },
  });
  const registered = await service.register('orders', next);
  const replayed = createRegistryState();
  for (const { key, value } of recordsForRegistryState(await store.read((state) => state))) {
    applyRegistryRecord(replayed, key, value ?? undefined, undefined);
  }
  const restored = new SchemaRegistryService({ store: new InMemoryRegistryStore(replayed) });
  t.after(() => restored.close());
  assert.deepEqual((await restored.getVersion('orders', 2)).metadata.properties, { 'confluent:version': '2', team: 'orders' });
  assert.equal((await restored.lookup('orders', next)).id, registered.id);
  assert.equal((await restored.register('orders', next)).id, registered.id);
  assert.equal((await restored.getVersion('orders', 2)).ruleSet.domainRules[0].name, 'checkOrder');
});
