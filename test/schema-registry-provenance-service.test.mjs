import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AvroSchemaProvider,
  InMemoryRegistryStore,
  JsonSchemaProvider,
  SchemaRegistryError,
  SchemaRegistryService,
} from '../dist/schema-registry/index.js';
import { schemaStoreKey } from '../dist/schema-registry/service/registry-service-utils.js';

const avro = (fields) => ({
  schemaType: 'AVRO',
  schema: JSON.stringify({ type: 'record', name: 'Order', fields }),
});
const first = avro([{ name: 'id', type: 'string' }]);
const second = avro([{ name: 'id', type: 'string' }, { name: 'quantity', type: 'int', default: 0 }]);
const json = { schemaType: 'JSON', schema: JSON.stringify({ type: 'object', properties: { id: { type: 'string' } } }) };
const errorCode = (code) => (error) => error instanceof SchemaRegistryError && error.errorCode === code;

async function createService(options = {}) {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store, ...options });
  await service.putConfig({ compatibilityLevel: 'NONE' }, 'orders');
  return { service, store };
}

test('provenance resolves both ends, deleted versions, and schema type changes', async (t) => {
  const { service, store } = await createService({ provenanceInteriorMaxVersions: 2 });
  t.after(() => service.close());
  const one = await service.register('orders', first);
  const two = await service.register('orders', second);
  const three = await service.register('orders', json, { force: true });
  await service.deleteVersion('orders', 1);
  const reused = await service.register('orders', first, { force: true });
  assert.equal(reused.version, 4);
  assert.equal(reused.id, one.id);

  const result = await service.getProvenance('orders', {
    fromId: two.id, toVersion: 'latest', compatibilityPolicy: ' logical ',
  });
  assert.deepEqual(result.versions.map(({ version }) => version), [2, 4]);
  assert.match(result.versions[1].messages[0], /reuses schema id/);

  const reverse = await service.getProvenance('orders', {
    fromVersion: '-1', toId: three.id, includeInterior: true, compatibilityPolicy: 'LOGICAL',
  });
  assert.deepEqual(reverse.versions.map(({ version }) => version), [3, 4]);
  assert.match(reverse.versions[0].messages[0], /Schema type changed from AVRO to JSON/);

  for (const request of [
    {}, { fromVersion: '1', fromId: one.id, toVersion: '2' },
    { fromVersion: '1', toVersion: '2', toId: two.id },
    { fromVersion: '1', toVersion: '2', compatibilityPolicy: 'BACKWARD' },
  ]) {
    await assert.rejects(service.getProvenance('orders', request), errorCode(42215));
  }
  await assert.rejects(service.getProvenance('missing', { fromVersion: '1', toVersion: '2' }), errorCode(40401));
  await assert.rejects(service.getProvenance('orders', { fromVersion: '99', toVersion: '1' }), errorCode(40402));
  await assert.rejects(service.getProvenance('orders', { fromId: 1.5, toVersion: '1' }), errorCode(42202));
  await assert.rejects(service.getProvenance('orders', { fromId: 9999, toVersion: '1' }), errorCode(40411));
  await assert.rejects(service.getProvenance('orders', {
    fromVersion: '1', toVersion: 'latest', includeInterior: true,
  }), errorCode(42219));

  for (const version of [2, 3, 4]) {await service.deleteVersion('orders', version);}
  await assert.rejects(service.getProvenance('orders', { fromVersion: 'latest', toVersion: '1' }), errorCode(40402));
  await store.transact((state) => {delete state.schemas[schemaStoreKey('.', one.id)];});
  await assert.rejects(service.getProvenance('orders', { fromVersion: '1', toVersion: '1' }), errorCode(50001));
});

test('logical provenance reports conversion failures and limits compatibility messages', async (t) => {
  const provider = new AvroSchemaProvider();
  const convert = provider.toLogicalSchema.bind(provider);
  let failure;
  let messages;
  provider.toLogicalSchema = (parsed, edition) => {
    if (failure?.(parsed)) {throw new Error('conversion unavailable');}
    return convert(parsed, edition);
  };
  const check = provider.checkCompatibility.bind(provider);
  provider.checkCompatibility = (...args) => messages === undefined
    ? check(...args)
    : { isCompatible: false, messages };
  const { service } = await createService({ providers: [provider, new JsonSchemaProvider()] });
  t.after(() => service.close());
  await service.register('orders', first);
  await service.register('orders', second);
  const request = { fromVersion: '1', toVersion: '2', includeInterior: true, compatibilityPolicy: 'LOGICAL' };

  failure = (parsed) => parsed.source === second.schema;
  const failed = await service.getProvenance('orders', request);
  assert.equal(failed.versions[1].compatible, false);
  assert.match(failed.versions[1].messages[0], /conversion unavailable/);

  failure = (parsed) => parsed.source === first.schema;
  const previousFailed = await service.getProvenance('orders', request);
  assert.equal(previousFailed.versions[0].compatible, false);
  assert.equal(previousFailed.versions[1].compatible, true);

  failure = undefined;
  messages = Array.from({ length: 105 }, (_, index) => `message ${index}`);
  const limited = await service.getProvenance('orders', request);
  assert.equal(limited.versions[1].messages.length, 100);
  assert.equal(limited.versions[1].messages.at(-1), '7 more messages not listed');
  messages = [];
  const incompatible = await service.getProvenance('orders', request);
  assert.equal(incompatible.versions[1].messages[0], 'Schema is not compatible with the previous version');
  assert.match(incompatible.versions[1].messages[1], /REQUIRED_FIELD_ADDED/);
});
