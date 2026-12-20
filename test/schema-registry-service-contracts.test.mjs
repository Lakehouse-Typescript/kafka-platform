import assert from 'node:assert/strict';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryError, SchemaRegistryService } from '../dist/schema-registry/index.js';

const schema = { schemaType: 'AVRO', schema: JSON.stringify({ type: 'record', name: 'Order',
  fields: [{ name: 'id', type: 'string' }] }) };
const registryError = (status, code) => (error) => error instanceof SchemaRegistryError &&
  error.status === status && error.errorCode === code;

function serviceFor(t, options = {}) {
  const service = new SchemaRegistryService({ store: new InMemoryRegistryStore(), ...options });
  t.after(() => service.close());
  return service;
}

test('registry lookups report the requested subject, version and schema boundaries', async (t) => {
  const service = serviceFor(t, { modeMutability: true });
  const registered = await service.register('orders', { ...schema, metadata: { properties: { owner: 'sales' } } });
  assert.equal((await service.getLatestWithMetadata('orders', { owner: 'sales' })).version, 1);
  assert.equal((await service.getSchema(registered.id, 'orders', { fetchMaxId: true })).maxId, registered.id);
  await assert.rejects(service.listVersions('missing'), registryError(404, 40401));
  await assert.rejects(service.getLatestWithMetadata('missing'), registryError(404, 40401));
  await assert.rejects(service.getLatestWithMetadata('orders', { owner: 'other' }), registryError(404, 40403));
  await assert.rejects(service.getVersion('orders', 2), registryError(404, 40402));
  await assert.rejects(service.getSchema(registered.id, 'other'), registryError(404, 40403));
  await assert.rejects(service.getSchemaByGuid('missing'), registryError(404, 40403));
  await assert.rejects(service.getIdsByGuid('missing'), registryError(404, 40403));
  await assert.rejects(service.getVersionsById(999), registryError(404, 40403));
  await service.deleteSubject('orders');
  await assert.rejects(service.getLatestWithMetadata('orders'), registryError(404, 40403));
  assert.equal((await service.getLatestWithMetadata('orders', { owner: 'sales' }, true)).version, 1);
});

test('registry configuration and mode changes enforce their scope and mutability', async (t) => {
  const immutable = serviceFor(t);
  await assert.rejects(immutable.putMode('READONLY'), registryError(422, 42205));
  await assert.rejects(immutable.deleteMode(), registryError(422, 42205));
  const service = serviceFor(t, { modeMutability: true });
  await assert.rejects(service.getConfig('missing'), registryError(404, 40408));
  await assert.rejects(service.deleteConfig('missing'), registryError(404, 40408));
  await assert.rejects(service.getMode('missing'), registryError(404, 40409));
  await assert.rejects(service.deleteMode('missing'), registryError(404, 40409));
  await assert.rejects(service.deleteMode(':missing:'), registryError(404, 40409));
  assert.equal(await service.deleteMode(':missing:', true), undefined);
  await assert.rejects(service.putMode('FORWARD', 'orders'), registryError(422, 42204));
  await assert.rejects(service.putConfig({ compatibilityPolicy: 'UNKNOWN' }), registryError(422, 42206));
  await service.register('orders', schema);
  await assert.rejects(service.putMode('IMPORT', 'orders'), registryError(422, 42205));
  await assert.rejects(service.deleteSubject('orders', { permanent: true }), registryError(422, 42207));
  await assert.rejects(service.deleteVersion('orders', 'latest', { permanent: true }), registryError(422, 42202));
});

test('registry registration validates subjects, references and available providers', async (t) => {
  const service = serviceFor(t);
  await assert.rejects(service.register('', schema), registryError(422, 42203));
  await assert.rejects(service.register('orders', { ...schema, references: {} }), registryError(422, 42206));
  await assert.rejects(service.register('orders', { ...schema, references: [{ name: 'a', subject: 'base', version: 0 }] }),
    registryError(422, 42206));
  const reference = { name: 'a', subject: 'base', version: 1 };
  await assert.rejects(service.register('orders', { ...schema, references: [reference, reference] }),
    (error) => registryError(422, 42206)(error) && error.message.includes('Duplicate reference'));
  const noProviders = serviceFor(t, { providers: [] });
  await assert.rejects(noProviders.register('orders', schema), registryError(422, 42201));
});

test('registry lookups distinguish missing subjects, schemas and versions', async (t) => {
  const service = serviceFor(t);
  await assert.rejects(service.lookup('missing', schema), registryError(404, 40401));
  await assert.rejects(service.getVersion('missing', 1), registryError(404, 40401));
  await assert.rejects(service.deleteSubject('missing'), registryError(404, 40401));
  await assert.rejects(service.deleteVersion('missing', 1), registryError(404, 40401));
  await assert.rejects(service.checkCompatibility('missing', schema, { version: 'latest' }), registryError(404, 40402));
  await assert.rejects(service.getSchema(999), registryError(404, 40403));
  await assert.rejects(service.getSchemaByGuid('missing'), registryError(404, 40403));
  await assert.rejects(service.getIdsByGuid('missing'), registryError(404, 40403));
  await assert.rejects(service.deleteAssociations('id', { resourceType: 'stream' }), registryError(422, 42212));

  const registered = await service.register('orders', schema);
  await assert.rejects(service.checkCompatibility('orders', schema, { version: 2 }), registryError(404, 40402));
  const other = { ...schema, schema: JSON.stringify({ type: 'record', name: 'Other', fields: [] }) };
  await assert.rejects(service.lookup('orders', other), registryError(404, 40403));
  await assert.rejects(service.getReferencedBy('orders', 2), registryError(404, 40402));
  await assert.rejects(service.deleteVersion('orders', 2), registryError(404, 40402));
  await service.deleteVersion('orders', 1);
  await assert.rejects(service.lookup('orders', schema), registryError(404, 40401));
  assert.equal((await service.lookup('orders', schema, { includeDeleted: true })).id, registered.id);
});
