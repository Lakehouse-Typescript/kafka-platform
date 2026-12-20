import assert from 'node:assert/strict';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryError, SchemaRegistryService } from '../dist/schema-registry/index.js';

const schema = (fields = [{ name: 'id', type: 'string' }]) => ({
  schemaType: 'AVRO',
  schema: JSON.stringify({ type: 'record', name: 'Order', fields }),
});
const fieldTag = (path, ...tags) => ({ schemaEntity: { entityType: 'sr_field', entityPath: path }, tags });

function createService(t, options = {}) {
  const service = new SchemaRegistryService({ store: new InMemoryRegistryStore(), modeMutability: true, ...options });
  t.after(() => service.close());
  return service;
}

test('context deletion preserves live and soft-deleted subjects and clears scoped settings', async (t) => {
  const service = createService(t);
  await service.register('orders', schema());
  await service.register(':team:orders', schema());
  await service.register(':other:orders', schema());
  await service.putConfig({ compatibilityLevel: 'FULL' }, ':team:');
  await service.putConfig({ normalize: true }, ':team:unused');
  await service.putMode('READONLY', ':team:');
  await service.putMode('READONLY', ':team:unused');
  assert.deepEqual(await service.listContexts('te'), ['team']);
  assert.deepEqual(await service.listSubjects(false, ':team:', { subjectPrefix: ':team:o' }), [':team:orders']);
  await service.deleteContext('.');
  await assert.rejects(service.deleteContext('team'), SchemaRegistryError);
  await service.deleteSubject(':team:orders');
  assert.deepEqual(await service.listSubjects(false, ':team:', { deletedOnly: true }), [':team:orders']);
  await assert.rejects(service.deleteContext(':team:'), SchemaRegistryError);
  await service.deleteSubject(':team:orders', { permanent: true });
  await service.deleteContext(':team:');
  assert.deepEqual(await service.listContexts(), ['.', 'other']);
  assert.deepEqual(await service.listSubjects(), [':other:orders', 'orders']);
  await assert.rejects(service.getConfig(':team:'), SchemaRegistryError);
  await assert.rejects(service.getConfig(':team:unused'), SchemaRegistryError);
  await assert.rejects(service.getMode(':team:unused'), SchemaRegistryError);
});

test('schema tags propagate across versions, can be removed, and can be filtered', async (t) => {
  const service = createService(t);
  const first = await service.register('orders', {
    ...schema(), schemaTagsToAdd: [fieldTag('Order.id', 'private', 'identifier')],
  });
  const next = schema([{ name: 'id', type: 'string' }, { name: 'count', type: 'int', default: 0 }]);
  const second = await service.register('orders', {
    ...next, propagateSchemaTags: true, schemaTagsToRemove: [fieldTag('Order.id', 'private')],
    schemaTagsToAdd: [fieldTag('Order.count', 'public')],
  });
  assert.notEqual(first.id, second.id);
  const version = await service.getVersion('orders', 'latest');
  assert.deepEqual(version.schemaTags.map(({ schemaEntity, tags }) => [schemaEntity.entityPath, tags]), [
    ['Order.id', ['identifier']], ['Order.count', ['public']],
  ]);
  const filtered = await service.getVersion('orders', 2, { findTags: ['public'] });
  assert.deepEqual(filtered.schemaTags.map(({ schemaEntity, tags }) => [schemaEntity.entityPath, tags]), [
    ['Order.count', ['public']],
  ]);
  const lookup = await service.lookup('orders', { ...next, propagateSchemaTags: true });
  assert.equal(lookup.id, second.id);
  await service.register('orders', { schemaType: 'JSON', schema: '{"type":"object"}', propagateSchemaTags: true }, { force: true });
  assert.equal((await service.getVersion('orders', 'latest')).schemaTags, undefined);
});

test('tag propagation reads tags from older stored schemas without cached tags', async (t) => {
  const store = new InMemoryRegistryStore();
  const service = createService(t, { store });
  const first = await service.register('orders', {
    ...schema(), schemaTagsToAdd: [fieldTag('Order.id', 'private')],
  });
  await store.transact((state) => {
    for (const stored of Object.values(state.schemas)) {delete stored.schemaTags;}
  });
  assert.equal((await service.lookup('orders', { ...schema(), propagateSchemaTags: true })).id, first.id);
  const next = schema([{ name: 'id', type: 'string' }, { name: 'count', type: 'int', default: 0 }]);
  await service.register('orders', { ...next, propagateSchemaTags: true });
  const latest = await service.getVersion('orders', 'latest');
  assert.deepEqual(latest.schemaTags.map(({ schemaEntity, tags }) => [schemaEntity.entityPath, tags]), [
    ['Order.id', ['private']],
  ]);
});

test('recursive mode deletion respects context boundaries and import clears deleted history', async (t) => {
  const service = createService(t);
  await service.register('orders', schema());
  await service.register(':team:orders', schema());
  await service.putMode('READONLY', 'orders');
  await service.putMode('READONLY', ':team:');
  await service.putMode('READONLY', ':team:orders');
  assert.equal(await service.deleteMode(undefined, true), 'READWRITE');
  assert.equal(await service.getMode('orders', true), 'READWRITE');
  assert.equal(await service.getMode(':team:orders', true), 'READONLY');
  assert.equal(await service.deleteMode(':team:', true), 'READONLY');
  assert.equal(await service.getMode(':team:orders', true), 'READWRITE');
  await service.deleteSubject('orders');
  await service.putMode('IMPORT', 'orders');
  const imported = await service.register('orders', { ...schema(), id: 40, version: 5 });
  assert.deepEqual([imported.id, imported.version], [40, 5]);
  assert.deepEqual(await service.listVersions('orders', { includeDeleted: true }), [5]);
});

test('context import checks live subjects and clears only its deleted history', async (t) => {
  const service = createService(t);
  await service.register('orders', schema());
  await service.register(':team:orders', schema());
  await service.register(':other:orders', schema());
  await assert.rejects(service.putMode('IMPORT', ':team:'), (error) =>
    error instanceof SchemaRegistryError && error.errorCode === 42205);
  await service.deleteSubject(':team:orders');
  assert.equal(await service.putMode('IMPORT', ':team:'), 'IMPORT');
  assert.deepEqual(await service.listSubjects(true, ':team:'), []);
  assert.deepEqual(await service.listSubjects(), [':other:orders', 'orders']);
  assert.equal(await service.getMode(':team:orders', true), 'IMPORT');
  assert.equal(await service.getMode('orders', true), 'READWRITE');
});

test('global import clears deleted histories across contexts after checking live subjects', async (t) => {
  const service = createService(t);
  await service.register('orders', schema());
  await service.register(':team:orders', schema());
  await assert.rejects(service.putMode('IMPORT'), (error) =>
    error instanceof SchemaRegistryError && error.errorCode === 42205);
  await service.deleteSubject('orders');
  await service.deleteSubject(':team:orders');
  assert.equal(await service.putMode('IMPORT'), 'IMPORT');
  assert.deepEqual(await service.listSubjects(true), []);
  const imported = await service.register(':team:orders', { ...schema(), id: 50, version: 3 });
  assert.deepEqual([imported.id, imported.version], [50, 3]);
});
