import assert from 'node:assert/strict';
import test from 'node:test';
import {
  InMemoryRegistryStore,
  SchemaRegistryHttpServer,
  SchemaRegistryService,
} from '../dist/schema-registry/index.js';

async function createRegistry(t) {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store, modeMutability: true });
  const server = new SchemaRegistryHttpServer({ service });
  await server.listen(0, '127.0.0.1');
  t.after(async () => {
    await server.close();
    await store.close();
  });
  const address = server.server.address();
  assert.ok(address && typeof address !== 'string');
  return async (method, path, body) => {
    const response = await fetch(`http://127.0.0.1:${address.port}${path}`, {
      method,
      ...(body === undefined ? {} : {
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      }),
    });
    const text = await response.text();
    return { status: response.status, body: text ? JSON.parse(text) : undefined };
  };
}

test('registry HTTP routes register, retrieve, configure and delete schemas', async (t) => {
  const request = await createRegistry(t);
  const schema = { schemaType: 'JSON', schema: JSON.stringify({ type: 'object' }) };
  const registered = await request('POST', '/subjects/orders-value/versions', schema);
  assert.equal(registered.status, 200);
  assert.equal(registered.body.version, 1);
  assert.deepEqual((await request('GET', '/subjects/orders-value/versions')).body, [1]);
  assert.equal((await request('GET', '/subjects/orders-value/versions/latest')).body.id, registered.body.id);
  assert.equal((await request('GET', `/schemas/ids/${registered.body.id}/schema`)).body, registered.body.schema);
  assert.deepEqual((await request('GET', `/schemas/ids/${registered.body.id}/subjects`)).body, ['orders-value']);
  assert.equal((await request('POST', '/subjects/orders-value', schema)).body.id, registered.body.id);
  assert.equal((await request('PUT', '/config/orders-value', { compatibility: 'FULL' })).status, 200);
  assert.equal((await request('GET', '/config/orders-value')).body.compatibilityLevel, 'FULL');
  assert.equal((await request('GET', '/subjects/orders-value/versions/1/schema')).body, registered.body.schema);
  assert.equal((await request('DELETE', '/subjects/orders-value/versions/1')).status, 200);
  assert.equal((await request('GET', '/subjects/orders-value/versions/1')).status, 404);
  assert.equal((await request('GET', '/unknown')).status, 404);
});

test('registry HTTP routes list and delete empty contexts', async (t) => {
  const request = await createRegistry(t);
  assert.deepEqual(await request('GET', '/'), { status: 200, body: {} });
  assert.deepEqual(await request('POST', '/', {}), { status: 200, body: {} });
  const subject = encodeURIComponent(':team:orders');
  const context = encodeURIComponent(':team:');
  assert.equal((await request('POST', `/subjects/${subject}/versions`, {
    schemaType: 'JSON', schema: JSON.stringify({ type: 'object' }),
  })).status, 200);
  assert.deepEqual((await request('GET', '/contexts?contextPrefix=te')).body, ['team']);
  assert.equal((await request('DELETE', `/contexts/${context}`)).body.error_code, 42211);
  assert.equal((await request('DELETE', `/subjects/${subject}`)).status, 200);
  assert.equal((await request('DELETE', `/subjects/${subject}?permanent=true`)).status, 200);
  assert.deepEqual(await request('DELETE', `/contexts/${context}`), { status: 204, body: undefined });
  assert.deepEqual((await request('GET', '/contexts')).body, ['.']);
});

test('registry association batches preserve per-entry results and dry runs', async (t) => {
  const request = await createRegistry(t);
  await request('POST', '/subjects/orders-value/versions', {
    schemaType: 'JSON',
    schema: JSON.stringify({ type: 'object' }),
  });
  const entry = {
    resourceName: 'orders',
    resourceNamespace: 'cluster',
    resourceId: 'resource-1',
    associations: [{ opType: 'CREATE', associationType: 'value', subject: 'orders-value', lifecycle: 'WEAK' }],
  };
  const dryRun = await request('POST', '/associations:batchMutate?dryRun=true', { requests: [entry] });
  assert.equal(dryRun.status, 207);
  assert.ok(dryRun.body.results[0].result);
  assert.deepEqual((await request('GET', '/associations/resources/resource-1')).body, []);
  const result = await request('POST', '/associations:batch', {
    requests: [entry, { ...entry, associations: [{ opType: 'INVALID' }] }],
  });
  assert.equal(result.status, 207);
  assert.equal(result.body.results[0].result.associations[0].subject, 'orders-value');
  assert.equal(result.body.results[1].error.error_code, 42212);
  const associations = await request('GET', '/associations/subjects/orders-value');
  assert.equal(associations.body[0].resourceId, 'resource-1');
  const batch = await request('POST', '/associations:batchGet', { requests: [{ resourceId: 'resource-1' }] });
  assert.equal(batch.status, 207);
  assert.equal(batch.body.results[0].result.associations[0].subject, 'orders-value');
  assert.equal((await request('DELETE', '/associations/resources/resource-1')).status, 204);
});
