import assert from 'node:assert/strict';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryHttpServer, SchemaRegistryService } from '../dist/schema-registry/index.js';

async function fixture(t, options = {}) {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store, modeMutability: true });
  const server = new SchemaRegistryHttpServer({ service, ...options });
  await server.listen(0, '127.0.0.1');
  t.after(async () => {await server.close(); await store.close();});
  const { port } = server.server.address();
  return async (method, path, body, headers = {}) => {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method, headers: { 'Content-Type': 'application/json', ...headers },
      ...(body === undefined ? {} : { body: typeof body === 'string' ? body : JSON.stringify(body) }),
    });
    const text = await response.text();
    return { status: response.status, headers: response.headers, body: text ? JSON.parse(text) : undefined };
  };
}

const schema = { schemaType: 'AVRO', schema: '{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}' };

test('registry HTTP validates registration, metadata and tag requests', async (t) => {
  const request = await fixture(t);
  assert.equal((await request('POST', '/subjects/orders/versions', '{')).status, 400);
  assert.equal((await request('GET', '/subjects/%E0%A4/versions')).status, 400);
  for (const [body, code] of [
    [[], 422], [{}, 42201], [{ ...schema, id: '1' }, 42202], [{ ...schema, version: '1' }, 42202],
    [{ ...schema, schemaType: 'OTHER' }, 42201], [{ ...schema, propagateSchemaTags: 1 }, 42201],
    [{ ...schema, references: {} }, 42206], [{ ...schema, ruleSet: 'bad' }, 42210],
    [{ ...schema, metadata: { properties: { owner: 2 } } }, 42206],
    [{ ...schema, metadata: { tags: { id: [1] } } }, 42206],
    [{ ...schema, metadata: { sensitive: [1] } }, 42206],
    [{ ...schema, schemaTagsToAdd: {} }, 422],
    [{ ...schema, schemaTagsToAdd: [{ schemaEntity: { entityPath: 3 } }] }, 422],
    [{ ...schema, schemaTagsToAdd: [{ schemaEntity: { entityPath: 'Order', entityType: 'other' }, tags: [] }] }, 422],
    [{ ...schema, schemaTagsToAdd: [{ schemaEntity: { entityPath: 'Order', entityType: 'sr_record' }, tags: [2] }] }, 422],
  ]) {
    const result = await request('POST', '/subjects/orders/versions', body);
    assert.equal(result.status, 422);
    assert.equal(result.body.error_code, code);
  }
  assert.equal((await request('POST', '/subjects/orders/versions', schema)).status, 200);
  for (const body of [
    { newVersion: '2' }, { metadata: [] }, { ruleSet: [] }, { rulesToMerge: [] }, { rulesToRemove: [1] },
  ]) {
    assert.equal((await request('POST', '/subjects/orders/versions/1/tags', body)).status, 422);
  }
  const tagged = await request('POST', '/subjects/orders/versions/1/tags', { tagsToAdd: [
    { schemaEntity: { entityPath: 'Order.id', entityType: 'sr_field' }, tags: ['key'] },
  ] });
  assert.equal(tagged.status, 200);
  assert.match(tagged.body.schema, /confluent:tags/u);
});

test('registry HTTP validates and applies association batch operations', async (t) => {
  const request = await fixture(t);
  await request('POST', '/subjects/orders/versions', schema);
  const base = { resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'orders-id' };
  const entries = [
    { ...base, associations: [{ opType: 'CREATE', subject: 'orders', lifecycle: 'WEAK' }] },
    { ...base, associations: [{ opType: 'UPSERT', subject: 'orders', lifecycle: 'WEAK', frozen: false }] },
    { ...base, associations: [{ opType: 'DELETE' }] },
    { ...base, associations: [{ opType: 'DELETE', cascadeLifecycle: 'yes' }] },
    { ...base, associations: [{ opType: 'DELETE', async: 'yes' }] },
    { ...base, associations: [{ opType: 'CREATE', associationType: 'wrong' }] },
    { ...base, associations: [{ opType: 'CREATE' }, { opType: 'CREATE' }] },
    { ...base, resourceNamespace: '', associations: [{ opType: 'CREATE' }] },
  ];
  const batch = await request('POST', '/associations:batchMutate', { requests: entries });
  assert.equal(batch.status, 207);
  assert.ok(batch.body.results.slice(0, 3).every(({ result }) => result));
  assert.ok(batch.body.results.slice(3).every(({ error }) => error.error_code === 42212));
  assert.deepEqual((await request('GET', '/associations/resources/orders-id')).body, []);
  assert.equal((await request('POST', '/associations:batchGet', { requests: [] })).status, 422);
  for (const body of [{}, { requests: null }, { requests: [] }]) {
    const invalidBatch = await request('POST', '/associations:batchMutate', body);
    assert.equal(invalidBatch.status, 422);
    assert.equal(invalidBatch.body.error_code, 42212);
  }
  assert.equal((await request('POST', '/associations:batchGet', { requests: [{ lifecycle: 'invalid' }] })).status, 422);
  assert.equal((await request('POST', '/associations:batchGet', { requests: [{ associationTypes: [1] }] })).status, 422);
  assert.equal((await request('GET', '/associations/resources/orders-id?lifecycle=invalid')).status, 422);
  assert.equal((await request('PUT', '/associations/resources/orders-id', { ...base, resourceId: 'different' })).status, 422);
});

test('registry HTTP exposes mode, compatibility and authentication responses', async (t) => {
  const request = await fixture(t, { authenticator: { challenge: 'Basic realm=registry', authenticate: (req) => req.headers['x-access'] === 'yes' } });
  const headers = { 'x-access': 'yes' };
  const denied = await request('GET', '/');
  assert.equal(denied.status, 401);
  assert.equal(denied.headers.get('www-authenticate'), 'Basic realm=registry');
  assert.equal((await request('OPTIONS', '/')).status, 204);
  assert.equal((await request('POST', '/subjects/orders/versions', schema, headers)).status, 200);
  assert.equal((await request('PUT', '/config', { compatibility: 'FULL', normalize: true }, headers)).status, 200);
  assert.equal((await request('GET', '/config', undefined, headers)).body.compatibilityLevel, 'FULL');
  assert.equal((await request('PUT', '/config', { normalize: 'yes' }, headers)).status, 422);
  const compatibility = await request('POST', '/compatibility/subjects/orders/versions/latest?verbose=true', schema, headers);
  assert.equal(compatibility.body.is_compatible, true);
  assert.ok(Array.isArray(compatibility.body.messages));
  assert.equal((await request('GET', '/mode', undefined, headers)).body.mode, 'READWRITE');
  assert.equal((await request('PUT', '/mode/orders', { mode: 'READONLY' }, headers)).body.mode, 'READONLY');
  assert.equal((await request('DELETE', '/mode/orders', undefined, headers)).status, 200);
  assert.equal((await request('DELETE', '/config', undefined, headers)).status, 200);
});

test('registry HTTP reports provenance and checks compatibility across versions', async (t) => {
  const request = await fixture(t);
  const first = await request('POST', '/subjects/orders/versions', schema);
  const updated = { ...schema, schema: JSON.stringify({ type: 'record', name: 'Order', fields: [
    { name: 'id', type: 'string' }, { name: 'quantity', type: 'int', default: 0 },
  ] }) };
  const second = await request('POST', '/subjects/orders/versions', updated);
  assert.equal(second.status, 200);
  const provenance = await request('GET',
    `/subjects/orders/provenance?fromId=${first.body.id}&toId=${second.body.id}&includeInterior=true&compatibilityPolicy=LOGICAL`);
  assert.equal(provenance.status, 200);
  assert.deepEqual(provenance.body.versions.map(({ version }) => version), [1, 2]);
  const byVersion = await request('GET', '/subjects/orders/provenance?fromVersion=1&toVersion=latest');
  assert.deepEqual(byVersion.body.versions.map(({ version }) => version), [1, 2]);
  assert.equal((await request('GET', '/subjects/orders/provenance?fromId=invalid&toVersion=1')).status, 422);
  assert.equal((await request('GET', '/subjects/orders/provenance?fromVersion=1&toVersion=2&includeInterior=yes')).status, 400);
  const compatibility = await request('POST', '/compatibility/subjects/orders/versions?verbose=true', updated);
  assert.equal(compatibility.body.is_compatible, true);
  assert.ok(Array.isArray(compatibility.body.messages));
});

test('association endpoints validate individual request fields', async (t) => {
  const request = await fixture(t);
  const resource = { resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'id' };
  for (const [body, message] of [
    [{ ...resource, associations: {} }, /associations: must be an array/u],
    [{ ...resource, associations: [null] }, /Association info must be a JSON object/u],
    [{ ...resource, associations: [{ lifecycle: 'NONE' }] }, /lifecycle: must be/u],
    [{ ...resource, associations: [{ frozen: 'false' }] }, /frozen: must be a boolean/u],
    [{ ...resource, associations: [{ normalize: 1 }] }, /normalize: must be a boolean/u],
    [{ ...resource, associations: [{ schema: [] }] }, /schema: must be an object/u],
    [{ ...resource, associations: [{ schema: null }] }, /schema: must be an object/u],
    [{ ...resource, resourceName: '', associations: [{}] }, /resourceName: cannot be/u],
    [{ ...resource, resourceNamespace: '', associations: [{}] }, /resourceNamespace: cannot be/u],
    [{ ...resource, resourceId: '', associations: [{}] }, /resourceId: cannot be/u],
    [{ ...resource, resourceType: 'other', associations: [{}] }, /resourceType: must be/u],
  ]) {
    const response = await request('POST', '/associations', body);
    assert.equal(response.status, 422);
    assert.match(response.body.message, message);
  }
  for (const entry of [
    { ...resource, associations: [] },
    { ...resource, resourceName: '', associations: [{ opType: 'DELETE' }] },
    { ...resource, resourceType: 'other', associations: [{ opType: 'DELETE' }] },
    { ...resource, resourceId: '', associations: [{ opType: 'DELETE' }] },
  ]) {
    const response = await request('POST', '/associations:batchMutate', { requests: [entry] });
    assert.equal(response.status, 207);
    assert.equal(response.body.results[0].error.error_code, 42212);
  }
});

test('configuration and mode routes validate values and reset scopes', async (t) => {
  const request = await fixture(t);
  for (const [body, message] of [
    [{ aliasForDeks: 1 }, /aliasForDeks must be a string/u],
    [{ alias: 1 }, /alias must be a string/u],
    [{ compatibilityGroup: 1 }, /compatibilityGroup must be a string/u],
    [{ compatibilityPolicy: 'UNKNOWN' }, /Invalid compatibility policy/u],
  ]) {
    const response = await request('PUT', '/config/orders', body);
    assert.equal(response.status, 422);
    assert.match(response.body.message, message);
  }
  assert.equal((await request('PUT', '/mode', { mode: 1 })).body.error_code, 42204);
  assert.equal((await request('PUT', '/mode/orders', { mode: 'READONLY' })).status, 200);
  assert.equal((await request('PUT', '/mode', { mode: 'READWRITE' })).status, 200);
  assert.equal((await request('DELETE', '/mode?recursive=true')).status, 200);
  assert.equal((await request('GET', '/mode/orders?defaultToGlobal=true')).body.mode, 'READWRITE');
  assert.equal((await request('GET', '/schemas?lifecycle=invalid')).status, 422);
  assert.equal((await request('GET', '/subjects?limit=not-a-number')).status, 400);
  assert.equal((await request('GET', '/subjects?offset=-1')).status, 400);
});
