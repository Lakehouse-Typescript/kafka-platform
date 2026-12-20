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

test('Kafka record replay preserves contextual references and configuration overrides', async (t) => {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store, modeMutability: true });
  t.after(() => service.close());
  const detail = { type: 'record', name: 'Detail', namespace: 'shop', fields: [{ name: 'id', type: 'string' }] };
  const order = { type: 'record', name: 'Order', fields: [{ name: 'detail', type: 'shop.Detail' }] };
  const referenced = { schemaType: 'AVRO', schema: JSON.stringify(order),
    references: [{ name: 'shop.Detail', subject: 'details', version: 1 }] };
  await service.register(':team:details', { schemaType: 'AVRO', schema: JSON.stringify(detail) });
  await service.putConfig({ compatibilityLevel: 'FULL', overrideRuleSet: { enableAt: 'SERVER',
    domainRules: [{ name: 'checkOrder', type: 'CEL', expr: 'true' }] } }, ':team:orders');
  const registered = await service.register(':team:orders', referenced);
  await service.putMode('READONLY', ':team:');

  const state = await store.read((value) => structuredClone(value));
  const replayed = createRegistryState();
  for (const { key, value } of recordsForRegistryState(state)) {
    applyRegistryRecord(replayed, key, value ?? undefined, undefined);
  }
  const restored = new SchemaRegistryService({ store: new InMemoryRegistryStore(replayed), modeMutability: true });
  t.after(() => restored.close());
  const { createTs: restoredCreated, ...restoredVersion } = await restored.getVersion(':team:orders', 1);
  const { createTs: originalCreated, ...originalVersion } = await service.getVersion(':team:orders', 1);
  assert.deepEqual(restoredVersion, originalVersion);
  assert.ok(Number.isSafeInteger(restoredCreated) && Number.isSafeInteger(originalCreated));
  assert.deepEqual(await restored.getConfig(':team:orders'), await service.getConfig(':team:orders'));
  assert.equal(await restored.getMode(':team:'), 'READONLY');
  assert.equal((await restored.lookup(':team:orders', referenced)).id, registered.id);
  assert.deepEqual(await restored.getReferencedBy(':team:details', 1), [registered.id]);
});
