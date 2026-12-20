import assert from 'node:assert/strict';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryError, SchemaRegistryService } from '../dist/schema-registry/index.js';

function createService(t, options = {}) {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store, ...options });
  t.after(() => service.close());
  return { service, store };
}

const avro = (fields) => ({
  schemaType: 'AVRO',
  schema: JSON.stringify({ type: 'record', name: 'Order', fields }),
});

test('imported registrations preserve the original schema ID and version', async (t) => {
  const { service } = createService(t, { modeMutability: true });
  const schema = avro([{ name: 'id', type: 'string' }]);
  await service.putMode('IMPORT', 'orders');
  const original = await service.register('orders', { ...schema, id: 40, version: 5 });
  assert.deepEqual(await service.register('orders', { ...schema, id: 40, version: 5 }), original);
  for (const requested of [{ id: 41, version: 5 }, { id: 40, version: 6 }]) {
    await assert.rejects(service.register('orders', { ...schema, ...requested }),
      (error) => error instanceof SchemaRegistryError && error.status === 409 && error.errorCode === 409);
  }
  assert.deepEqual(await service.listVersions('orders'), [5]);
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

test('normalized Avro registrations retain distinct long defaults', async (t) => {
  const { service } = createService(t);
  const request = (name, namespace, value) => ({
    schemaType: 'AVRO',
    schema: `{"type":"record","name":"${name}"${namespace ? `,"namespace":"${namespace}"` : ''},` +
      `"fields":[{"name":"id","type":"long","default":${value}}]}`,
  });
  const first = await service.register('orders', request('Order', 'example', '9007199254740993'), { normalize: true });
  const equivalent = await service.register('orders', request('example.Order', '', '9007199254740993'), { normalize: true });
  const changed = await service.register('orders', request('example.Order', '', '9007199254740992'), { normalize: true });
  assert.equal(equivalent.id, first.id);
  assert.notEqual(changed.id, first.id);
  assert.equal((await service.lookup('orders', request('Order', 'example', '9007199254740993'), { normalize: true })).id, first.id);
  assert.match((await service.getVersion('orders', 1)).schema, /9007199254740993/u);
});

test('lookups match subject versions and preserve metadata and rules', async (t) => {
  const { service } = createService(t);
  const schema = { schemaType: 'PROTOBUF', schema: 'syntax = "proto3"; message Order { string id = 1; }' };
  const rules = { domainRules: [{ name: 'checkOrder', type: 'CEL', expr: 'true' }] };
  const metadata = (team, version) => ({
    tags: { Order: ['private'] },
    properties: { team, ...(version === undefined ? {} : { 'confluent:version': String(version) }) },
    sensitive: ['team'],
  });
  const first = await service.register('orders', { ...schema, metadata: metadata('first'), ruleSet: rules });
  const second = await service.register('orders', { ...schema, metadata: metadata('second'), ruleSet: rules });
  assert.equal(second.version, 2);
  assert.equal((await service.lookup('orders', { ...schema, metadata: metadata('first', 1), ruleSet: rules })).id, first.id);
  assert.equal((await service.lookup('orders', { ...schema, metadata: metadata('second'), ruleSet: rules })).id, second.id);
  assert.equal((await service.lookup('orders', schema)).id, second.id);
  for (const request of [
    { ...schema, metadata: metadata('first', 2), ruleSet: rules },
    { ...schema, metadata: metadata('other', 1), ruleSet: rules },
    { ...schema, metadata: metadata('first', 1), ruleSet: { domainRules: [{ name: 'checkOrder', type: 'CEL', expr: 'false' }] } },
  ]) {
    await assert.rejects(service.lookup('orders', request), (error) => error instanceof SchemaRegistryError && error.status === 404);
  }
});

test('registrations inherit settings and assign versions only when requested', async (t) => {
  const { service } = createService(t);
  const firstSchema = avro([{ name: 'id', type: 'string' }]);
  const nextSchema = avro([{ name: 'id', type: 'string' }, { name: 'count', type: 'int', default: 0 }]);
  const rules = { domainRules: [{ name: 'checkOrder', type: 'CEL', expr: 'true' }] };
  await service.register('plain', firstSchema);
  assert.equal((await service.getVersion('plain', 1)).metadata, undefined);
  await assert.rejects(service.getLatestWithMetadata('plain', { 'confluent:version': '1' }), SchemaRegistryError);

  const first = await service.register('versioned', {
    ...firstSchema, metadata: { properties: { team: 'orders', 'confluent:version': '99' } }, ruleSet: rules,
  });
  assert.equal((await service.getVersion('versioned', 1)).metadata.properties['confluent:version'], '1');
  assert.equal((await service.register('versioned', firstSchema)).id, first.id);
  const second = await service.register('versioned', nextSchema);
  assert.equal(second.version, 2);
  const latest = await service.getVersion('versioned', 'latest');
  assert.deepEqual(latest.metadata.properties, { 'confluent:version': '2', team: 'orders' });
  assert.equal(latest.ruleSet.domainRules[0].name, 'checkOrder');
  assert.equal((await service.lookup('versioned', nextSchema)).id, second.id);
});

test('resolved Avro schemas find registrations with external references', async (t) => {
  const { service } = createService(t);
  const detail = { type: 'record', name: 'Detail', namespace: 'example', fields: [{ name: 'id', type: 'string' }] };
  await service.register('details', { schemaType: 'AVRO', schema: JSON.stringify(detail) });
  const order = { type: 'record', name: 'Order', namespace: 'example', fields: [{ name: 'detail', type: 'example.Detail' }] };
  const referenced = {
    schemaType: 'AVRO', schema: JSON.stringify(order),
    references: [{ name: 'example.Detail', subject: 'details', version: 1 }],
  };
  const registered = await service.register('orders', referenced);
  const resolved = (value) => ({
    schemaType: 'AVRO',
    schema: JSON.stringify({ ...order, fields: [{ name: 'detail', type: value }] }),
  });
  assert.equal((await service.lookup('orders', resolved(detail))).id, registered.id);
  assert.equal((await service.register('orders', resolved(detail))).id, registered.id);
  assert.deepEqual(await service.listVersions('orders'), [1]);
  await assert.rejects(service.lookup('orders', resolved({ ...detail, fields: [{ name: 'id', type: 'long' }] })),
    SchemaRegistryError);
  await assert.rejects(service.lookup('orders', { ...resolved(detail), metadata: { properties: { team: 'other' } } }),
    SchemaRegistryError);
});

test('latest references are pinned and protect their active versions from deletion', async (t) => {
  const { service } = createService(t);
  const detail = (fields) => ({
    schemaType: 'AVRO',
    schema: JSON.stringify({ type: 'record', name: 'Detail', namespace: 'example', fields }),
  });
  const fields = [{ name: 'id', type: 'string' }];
  await service.register('details', detail(fields));
  await service.register('details', detail([...fields, { name: 'count', type: 'int', default: 0 }]));
  const order = {
    schemaType: 'AVRO',
    schema: '{"type":"record","name":"Order","namespace":"example","fields":[{"name":"detail","type":"example.Detail"}]}',
    references: [{ name: 'example.Detail', subject: 'details', version: -1 }],
  };
  const registered = await service.register('orders', order);
  const pinned = { ...order, references: [{ ...order.references[0], version: 2 }] };
  assert.deepEqual((await service.getVersion('orders', 1)).references, pinned.references);
  assert.equal((await service.lookup('orders', order)).id, registered.id);
  await service.register('details', detail([...fields, { name: 'count', type: 'int', default: 0 },
    { name: 'label', type: 'string', default: '' }]));
  await assert.rejects(service.lookup('orders', order), SchemaRegistryError);
  assert.equal((await service.lookup('orders', pinned)).id, registered.id);
  const referenced = (error) => error instanceof SchemaRegistryError && error.errorCode === 42206;
  await assert.rejects(service.deleteVersion('details', 2), referenced);
  await assert.rejects(service.deleteSubject('details'), referenced);
  await service.deleteVersion('orders', 1);
  await service.deleteVersion('details', 2);
  assert.equal((await service.lookup('orders', pinned, { includeDeleted: true })).id, registered.id);
  await assert.rejects(service.register('other', pinned), SchemaRegistryError);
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
