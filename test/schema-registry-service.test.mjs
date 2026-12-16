import assert from 'node:assert/strict';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryError, SchemaRegistryService } from '../dist/schema-registry/index.js';

function createService(t) {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store });
  t.after(() => service.close());
  return { service, store };
}

const avro = (fields) => ({
  schemaType: 'AVRO',
  schema: JSON.stringify({ type: 'record', name: 'Order', fields }),
});

test('registry round trips schemas and deduplicates concurrent registrations', async (t) => {
  const { service } = createService(t);
  const schemas = [
    avro([{ name: 'id', type: 'string' }]),
    { schemaType: 'JSON', schema: JSON.stringify({ type: 'object', properties: { id: { type: 'string' } } }) },
    { schemaType: 'PROTOBUF', schema: 'syntax = "proto3"; message Order { string id = 1; }' },
  ];
  for (const [index, schema] of schemas.entries()) {
    const subject = `orders-${index}`;
    const results = await Promise.all(Array.from({ length: 4 }, () => service.register(subject, schema)));
    assert.ok(results.every(({ id, version }) => id === results[0].id && version === 1));
    assert.deepEqual(await service.listVersions(subject), [1]);
    assert.equal((await service.getVersion(subject, 'latest')).schemaType, schema.schemaType);
    assert.equal((await service.lookup(subject, schema)).id, results[0].id);
  }
});

test('registry rejects incompatible changes without advancing the subject', async (t) => {
  const { service, store } = createService(t);
  const original = avro([{ name: 'id', type: 'string' }]);
  const incompatible = avro([{ name: 'id', type: 'string' }, { name: 'quantity', type: 'int' }]);
  const compatible = avro([{ name: 'id', type: 'string' }, { name: 'quantity', type: 'int', default: 0 }]);
  await service.register('orders', original);
  assert.equal((await service.checkCompatibility('orders', incompatible)).isCompatible, false);
  await assert.rejects(service.register('orders', incompatible), SchemaRegistryError);
  assert.deepEqual(await service.listVersions('orders'), [1]);
  assert.equal((await service.register('orders', compatible)).version, 2);

  await assert.rejects(store.transact((draft) => {
    draft.nextSchemaId = 999;
    throw new Error('rollback');
  }), /rollback/u);
  assert.notEqual(await store.read((state) => state.nextSchemaId), 999);
});

test('logical provenance keeps field identities across registered versions', async (t) => {
  const { service } = createService(t);
  await service.putConfig({ compatibilityPolicy: 'LOGICAL', compatibilityLevel: 'BACKWARD' }, 'orders');
  await service.register('orders', avro([{ name: 'id', type: 'string' }]));
  await service.register('orders', avro([
    { name: 'id', type: 'string' },
    { name: 'quantity', type: ['null', 'int'], default: null },
  ]));
  const provenance = await service.getProvenance('orders', {
    fromVersion: '1', toVersion: '2', includeInterior: true, compatibilityPolicy: 'LOGICAL',
  });
  assert.deepEqual(provenance.versions.map(({ version, compatible }) => [version, compatible]), [[1, true], [2, true]]);
  assert.equal(provenance.versions[0].fields[0].pid, provenance.versions[1].fields[0].pid);
  await assert.rejects(service.getProvenance('orders', { fromVersion: '1', fromId: 1, toVersion: '2' }),
    (error) => error instanceof SchemaRegistryError && error.status === 422);
});

test('schema listing filters associations and resolves aliases', async (t) => {
  const { service } = createService(t);
  await service.register('orders-value', avro([{ name: 'id', type: 'string' }]));
  await service.register('other-value', avro([{ name: 'id', type: 'string' }]));
  await service.putConfig({ alias: 'orders-value' }, 'orders-alias');
  await service.createAssociation({
    resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'resource-1',
    associations: [{ subject: 'orders-value', associationType: 'value', lifecycle: 'WEAK' }],
  });
  const linked = await service.listSchemas({ aliases: true, lifecycles: ['WEAK'], associationTypes: ['value'] });
  assert.equal(linked.length, 1);
  assert.equal(linked[0].subject, 'orders-value');
  assert.deepEqual(linked[0].aliases, ['orders-alias']);
  assert.equal(linked[0].associations[0].lifecycle, 'WEAK');
  const unlinked = await service.listSchemas({ lifecycles: ['NONE'] });
  assert.deepEqual(unlinked.map(({ subject }) => subject), ['other-value']);
});
