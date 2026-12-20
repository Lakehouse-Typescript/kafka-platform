import assert from 'node:assert/strict';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryError, SchemaRegistryService } from '../dist/schema-registry/index.js';
import { schemaStoreKey } from '../dist/schema-registry/service/registry-service-utils.js';

const schema = { schemaType: 'JSON', schema: '{"type":"object"}' };
const reference = (subject, version = 1) => ({ name: 'base.json', subject, version });
const registryError = (code, message) => (error) => error instanceof SchemaRegistryError &&
  error.status === 422 && error.errorCode === code && message.test(error.message);

function createService(t) {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store });
  t.after(() => service.close());
  return { service, store };
}

test('registration rejects empty schemas and references to missing or deleted versions', async (t) => {
  const { service } = createService(t);
  for (const request of [undefined, null, {}, { ...schema, schema: '' }]) {
    await assert.rejects(service.register('orders', request), registryError(42201, /schema may not be empty/u));
  }
  for (const value of [null, {}, { ...reference('base'), name: '' }, { ...reference('base'), subject: '' },
    reference('base', -2), reference('base', 0), reference('base', 1.5), reference('base', 0x8000_0000)]) {
    await assert.rejects(service.register('orders', { ...schema, references: [value] }),
      registryError(42206, /Invalid schema reference/u));
  }
  const withReference = (version) => ({ ...schema, references: [reference('base', version)] });
  await assert.rejects(service.register('orders', withReference(-1)), registryError(42206, /missing subject 'base'/u));
  await service.register('base', schema);
  await service.deleteVersion('base', 1);
  for (const version of [-1, 1, 2]) {
    await assert.rejects(service.register('orders', withReference(version)), registryError(42206, /missing subject 'base'/u));
  }
  assert.deepEqual(await service.listSubjects(), []);
  await service.register('base', schema);
  const registered = await service.register('orders', withReference(-1));
  assert.equal(registered.version, 1);
  assert.equal((await service.getVersion('orders', 1)).references[0].version, 2);
});

test('stored references report missing schemas and cycles without committing a registration', async (t) => {
  const { service, store } = createService(t);
  const base = await service.register('base', schema);
  const key = schemaStoreKey('.', base.id);
  const request = { ...schema, references: [reference('base')] };
  let original;
  await store.transact((state) => {original = state.schemas[key]; delete state.schemas[key];});
  await assert.rejects(service.register('orders', request), registryError(42206, /missing schema id/u));
  await store.transact((state) => {state.schemas[key] = { ...original, references: [reference('base')] };});
  await assert.rejects(service.register('orders', request), registryError(42201, /Cyclic schema reference/u));
  assert.deepEqual(await service.listSubjects(), ['base']);
  await store.transact((state) => {state.schemas[key] = original;});
  assert.equal((await service.register('orders', request)).version, 1);
});
