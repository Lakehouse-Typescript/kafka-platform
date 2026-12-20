import assert from 'node:assert/strict';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryError, SchemaRegistryService } from '../dist/schema-registry/index.js';

const schema = { schemaType: 'AVRO', schema: '{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}' };

function serviceFor(t, options = {}) {
  const service = new SchemaRegistryService({ store: new InMemoryRegistryStore(), ...options });
  t.after(() => service.close());
  return service;
}

test('associations register strong schemas and query weak and strong resources', async (t) => {
  const service = serviceFor(t);
  await service.register('shared', schema);
  const resource = { resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'id-1' };
  const request = { ...resource, associations: [
    { associationType: 'value', schema }, { associationType: 'key', subject: 'shared', lifecycle: 'WEAK' },
  ] };
  const preview = await service.createAssociation(request, { dryRun: true });
  assert.deepEqual(preview.associations, []);
  assert.deepEqual(await service.getAssociationsByResourceId('id-1'), []);
  const created = await service.createAssociation(request);
  assert.deepEqual(created.associations.map(({ subject, lifecycle }) => [subject, lifecycle]), [
    [':.cluster:orders-value', 'STRONG'], ['shared', 'WEAK'],
  ]);
  assert.equal((await service.getAssociationsBySubject('shared', { lifecycle: 'WEAK' })).length, 1);
  assert.equal((await service.getAssociationsByResourceName('*', 'cluster', { associationTypes: ['key'] })).length, 1);
  const batch = await service.batchGetAssociations({ requests: [
    { resourceId: 'id-1' }, { resourceName: 'orders', resourceNamespace: 'cluster', lifecycle: 'WEAK' },
    { resourceName: 'orders' }, { resourceId: 'missing' },
  ] }, true);
  assert.equal(batch.results[0].result.associations.length, 2);
  assert.ok(batch.results[0].result.associations.every(({ schema: value }) => value));
  assert.equal(batch.results[1].result.associations[0].subject, 'shared');
  assert.equal(batch.results[2].error.error_code, 500);
  assert.deepEqual(batch.results[3].result.associations, []);
  await assert.rejects(service.createAssociation(request), SchemaRegistryError);
  await assert.rejects(service.deleteAssociations('id-1'), (error) => error.errorCode === 40908);
  assert.equal(await service.deleteAssociations('id-1', { cascadeLifecycle: true, dryRun: true }), 2);
  assert.equal(await service.deleteAssociations('id-1', { cascadeLifecycle: true }), 2);
  assert.deepEqual(await service.getAssociationsByResourceId('id-1'), []);
  await assert.rejects(service.getVersion(':.cluster:orders-value', 'latest'), SchemaRegistryError);
  assert.equal((await service.getVersion('shared', 'latest')).version, 1);
});

test('association updates validate lifecycle and protect frozen subjects', async (t) => {
  const service = serviceFor(t);
  await service.register('one', schema);
  await service.register('two', schema);
  const resource = { resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'id' };
  await service.createAssociation({ ...resource, associations: [{ subject: 'one', lifecycle: 'WEAK' }] });
  const updated = await service.createOrUpdateAssociation({ ...resource, associations: [{ subject: 'two', lifecycle: 'WEAK' }] });
  assert.equal(updated.associations[0].subject, 'two');
  assert.deepEqual(await service.getAssociationsBySubject('one'), []);
  for (const request of [
    { ...resource, associations: [{ subject: 'two', lifecycle: 'WEAK', frozen: true }] },
    { ...resource, associations: [{ associationType: 'wrong', subject: 'two' }] },
    { ...resource, associations: [{ subject: 'missing' }] },
    { ...resource, associations: [{ subject: 'two' }, { subject: 'one' }] },
    { ...resource, resourceType: 'other', associations: [{ subject: 'two' }] },
    { ...resource, associations: [] },
  ]) {await assert.rejects(service.createOrUpdateAssociation(request), SchemaRegistryError);}
  await assert.rejects(service.batchGetAssociations({ requests: [] }), SchemaRegistryError);
  assert.equal(await service.deleteAssociations('id', { associationTypes: ['value'] }), 1);
  await assert.rejects(service.deleteAssociations('id'), SchemaRegistryError);
});

test('association previews reject incompatible schemas without changing the registry', async (t) => {
  const service = serviceFor(t);
  const resource = { resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'id' };
  const subject = ':.cluster:orders-value';
  const original = await service.register(subject, schema);
  const incompatible = { ...schema, schema: JSON.stringify({
    type: 'record', name: 'Order', fields: [{ name: 'id', type: 'int' }],
  }) };
  await assert.rejects(
    service.createAssociation({ ...resource, associations: [{ schema: incompatible }] }, { dryRun: true }),
    (error) => error instanceof SchemaRegistryError && error.errorCode === 409,
  );
  assert.deepEqual(await service.getAssociationsByResourceId('id'), []);
  assert.equal((await service.getVersion(subject, 'latest')).id, original.id);
  assert.deepEqual(await service.listVersions(subject), [1]);
});

test('concurrent associations preserve resource and subject uniqueness', async (t) => {
  const service = serviceFor(t);
  for (const subject of ['one', 'two', 'shared', ':.cluster:orders-value']) {
    await service.register(subject, schema);
  }
  const race = async (requests, code) => {
    const results = await Promise.allSettled(requests.map((request) => service.createAssociation(request)));
    assert.equal(results.filter(({ status }) => status === 'fulfilled').length, 1);
    const failed = results.find(({ status }) => status === 'rejected');
    assert.equal(failed.reason.errorCode, code);
  };
  const resource = { resourceName: 'orders', resourceNamespace: 'cluster' };
  await race(['one', 'two'].map((subject) => ({ ...resource, resourceId: 'same',
    associations: [{ subject, lifecycle: 'WEAK' }] })), 40903);
  await race(['a', 'b'].map((resourceId) => ({ ...resource, resourceId,
    associations: [{ subject: 'shared', lifecycle: 'WEAK' }] })), 40904);
  await race(['c', 'd'].map((resourceId) => ({ ...resource, resourceId,
    associations: [{ lifecycle: 'STRONG' }] })), 40905);
});

test('association lookups retain links to deleted versions without returning a missing schema', async (t) => {
  const service = serviceFor(t);
  await service.register('shared', schema);
  const resource = { resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'id' };
  await service.createAssociation({ ...resource, associations: [{ subject: 'shared', lifecycle: 'WEAK' }] });
  await service.deleteVersion('shared', 1);
  const batch = await service.batchGetAssociations({ requests: [
    { resourceId: 'id' },
    { resourceName: 'orders', resourceNamespace: 'cluster', associationTypes: ['value'] },
    { resourceId: 'id', lifecycle: 'INVALID' },
    { resourceId: 'id', associationTypes: [1] },
  ] }, true);
  for (const result of batch.results.slice(0, 2)) {
    assert.equal(result.result.associations[0].subject, 'shared');
    assert.equal(result.result.associations[0].schema, undefined);
  }
  assert.ok(batch.results.slice(2).every(({ error }) => error.error_code === 500));
  assert.equal(await service.deleteAssociations('id'), 1);
});

test('strong associations protect subjects and reject references and duplicate resources', async (t) => {
  const service = serviceFor(t, { modeMutability: true });
  const resource = { resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'id' };
  const subject = ':.cluster:orders-value';
  await service.register(subject, schema);
  await service.register('envelope', {
    schemaType: 'AVRO',
    schema: '{"type":"record","name":"Envelope","fields":[{"name":"order","type":"Order"}]}',
    references: [{ name: 'Order', subject, version: 1 }],
  });
  await assert.rejects(service.createAssociation({ ...resource, associations: [{ lifecycle: 'STRONG' }] }),
    (error) => error.errorCode === 42206);
  await service.deleteSubject('envelope');
  await service.deleteSubject('envelope', { permanent: true });
  await service.createAssociation({ ...resource, associations: [{ lifecycle: 'STRONG' }] });
  await assert.rejects(service.createAssociation({ ...resource, resourceId: 'another',
    associations: [{ lifecycle: 'STRONG' }] }), (error) => error.errorCode === 40905);
  await assert.rejects(service.deleteSubject(subject), (error) => error.errorCode === 40908);
  await service.putMode('READONLY', subject);
  await assert.rejects(service.deleteAssociations('id', { cascadeLifecycle: true }),
    (error) => error.errorCode === 42205);
  await service.deleteMode(subject);
  assert.equal(await service.deleteAssociations('id', { cascadeLifecycle: true }), 1);
  await assert.rejects(service.getVersion(subject, 'latest'), (error) => error.status === 404);
});

test('registry modes, configuration scopes and deletion follow their lifecycles', async (t) => {
  const service = serviceFor(t, { modeMutability: true, serverMetadata: {
    kafkaClusterId: 'kafka', schemaRegistryClusterId: 'registry', version: '1', commitId: 'abc', deploymentAttributes: ['local'],
  } });
  assert.deepEqual(await service.listSchemaTypes(), ['AVRO', 'JSON', 'PROTOBUF']);
  assert.equal((await service.getClusterMetadata()).scope.clusters['kafka-cluster'], 'kafka');
  assert.deepEqual(service.getServerVersion(), { version: '1', commitId: 'abc' });
  assert.deepEqual(service.getDeployment(), { attributes: ['local'] });
  await service.putConfig({ compatibilityLevel: 'NONE', normalize: true });
  await service.putConfig({ compatibilityLevel: 'FULL', compatibilityPolicy: 'LOGICAL' }, 'orders');
  assert.equal((await service.getConfig('orders', { defaultToGlobal: true })).normalize, true);
  await assert.rejects(service.putConfig({ compatibilityLevel: 'FORWARD', compatibilityPolicy: 'LOGICAL' }, 'bad'), SchemaRegistryError);
  await service.register('orders', schema);
  await service.putMode('READONLY', 'orders');
  await assert.rejects(service.register('orders', schema), SchemaRegistryError);
  await assert.rejects(service.putMode('IMPORT', 'orders'), SchemaRegistryError);
  assert.equal(await service.deleteMode('orders'), 'READONLY');
  await service.putMode('IMPORT', 'imported');
  await assert.rejects(service.register('imported', schema), SchemaRegistryError);
  const imported = await service.register('imported', { ...schema,
    schema: schema.schema.replace('Order', 'ImportedOrder'), id: 42, version: 3 });
  assert.equal(imported.id, 42);
  assert.equal(imported.version, 3);
  assert.equal((await service.getSchemaByGuid(imported.guid)).id, 42);
  assert.deepEqual(await service.getIdsByGuid(imported.guid), [{ context: '.', id: 42 }]);
  assert.deepEqual(await service.getVersionsById(42), [{ subject: 'imported', version: 3 }]);
  await assert.rejects(service.deleteVersion('imported', 'latest', { permanent: true }), SchemaRegistryError);
  assert.equal(await service.deleteVersion('imported', 3), 3);
  assert.deepEqual(await service.listVersions('imported', { deletedAsNegative: true }), [-3]);
  assert.equal(await service.deleteVersion('imported', 3, { permanent: true }), 3);
  assert.equal(await service.deleteConfig('orders'), 'FULL');
  assert.equal(await service.deleteConfig(), 'NONE');
});
