import assert from 'node:assert/strict';
import test from 'node:test';
import {
  InMemoryRegistryStore, SchemaRegistryClient, SchemaRegistryError, SchemaRegistryHttpServer, SchemaRegistryService,
} from '../dist/schema-registry/index.js';

const schema = { schemaType: 'JSON', schema: JSON.stringify({ type: 'object', properties: { id: { type: 'string' } } }),
  metadata: { properties: { team: 'orders' } } };

test('registry client exercises schema, configuration and association routes', async (t) => {
  const service = new SchemaRegistryService({ store: new InMemoryRegistryStore(), modeMutability: true });
  const server = new SchemaRegistryHttpServer({ service });
  await server.listen(0, '127.0.0.1');
  t.after(async () => {await server.close(); await service.close();});
  const address = server.server.address();
  const client = new SchemaRegistryClient({ baseUrl: `http://127.0.0.1:${address.port}` });
  const subject = 'orders/value';
  const registered = await client.registerSchema(subject, schema, { normalize: true });
  assert.equal(registered.version, 1);
  assert.equal((await client.lookupSchema(subject, schema, { normalize: true })).id, registered.id);
  assert.deepEqual(await client.listSubjects({ subjectPrefix: 'orders' }), [subject]);
  assert.deepEqual(await client.listVersions(subject), [1]);
  assert.equal((await client.getVersion(subject, 'latest')).id, registered.id);
  assert.equal((await client.getLatestWithMetadata(subject, { team: 'orders' })).version, 1);
  assert.equal(await client.getSchemaByVersion(subject, 1), registered.schema);
  const byId = await client.getSchemaById(registered.id, { subject, fetchMaxId: true });
  assert.equal(byId.schema, registered.schema);
  assert.ok(byId.maxId >= registered.id);
  assert.equal(await client.getSchemaStringById(registered.id, subject), registered.schema);
  assert.deepEqual(await client.getSubjectsById(registered.id), [subject]);
  assert.deepEqual(await client.getVersionsById(registered.id), [{ subject, version: 1 }]);
  assert.equal((await client.getSchemaByGuid(registered.guid)).guid, registered.guid);
  assert.deepEqual(await client.getIdsByGuid(registered.guid), [{ context: '.', id: registered.id }]);
  assert.deepEqual(await client.getReferencedBy(subject, 1), []);
  assert.deepEqual(await client.listSchemaTypes(), ['AVRO', 'JSON', 'PROTOBUF']);
  assert.equal((await client.listSchemas({ latestOnly: true, subject }))[0].subject, subject);
  assert.equal((await client.checkCompatibility(subject, schema, { version: 'latest', verbose: true })).isCompatible, true);
  assert.equal((await client.getConfig(subject, true)).compatibilityLevel, 'BACKWARD');
  assert.equal((await client.putConfig({ compatibilityLevel: 'FULL' }, subject)).compatibilityLevel, 'FULL');
  assert.equal(await client.deleteConfig(subject), 'FULL');
  assert.equal(await client.getMode(subject, true), 'READWRITE');
  assert.equal(await client.putMode('READONLY', subject), 'READONLY');
  assert.equal(await client.deleteMode(subject), 'READONLY');
  assert.ok((await client.listContexts()).includes('.'));
  assert.ok((await client.getClusterMetadata()).scope.clusters);
  assert.ok((await client.getServerVersion()).version);
  assert.ok(Array.isArray((await client.getDeployment()).attributes));

  const resource = { resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'resource' };
  await client.createAssociation({ ...resource, associations: [{ subject, lifecycle: 'WEAK' }] });
  assert.equal((await client.getAssociationsBySubject(subject))[0].resourceId, 'resource');
  assert.equal((await client.getAssociationsByResourceId('resource', { associationType: ['value'] })).length, 1);
  assert.equal((await client.getAssociationsByResourceName('cluster', 'orders'))[0].subject, subject);
  const batch = await client.batchGetAssociations({ requests: [{ resourceId: 'resource' }] }, true);
  assert.equal(batch.results[0].result.associations[0].schema.version, 1);
  await client.createOrUpdateAssociation('resource', { ...resource, associations: [{ subject, lifecycle: 'WEAK' }] });
  await client.deleteAssociations('resource');
  assert.deepEqual(await client.getAssociationsByResourceId('resource'), []);
  await assert.rejects(client.getVersion('missing', 'latest'), (error) => error instanceof SchemaRegistryError && error.status === 404);
  assert.equal(await client.deleteVersion(subject, 1), 1);
  assert.deepEqual(await client.deleteSubject(subject, true), [1]);
});

test('registry client encodes query arrays and preserves HTTP error details', async () => {
  const calls = [];
  let response = () => Response.json({ is_compatible: false, messages: ['changed'] });
  const client = new SchemaRegistryClient({ baseUrl: 'http://example.invalid/prefix', bearerToken: 'token',
    headers: { 'X-Example': 'value' }, fetch: async (url, options) => {calls.push({ url, options }); return response();} });
  assert.deepEqual(await client.checkCompatibility('a/b', schema, { version: 2, verbose: true }),
    { isCompatible: false, messages: ['changed'] });
  assert.equal(calls[0].url.pathname, '/prefix/compatibility/subjects/a%2Fb/versions/2');
  assert.equal(calls[0].url.searchParams.get('verbose'), 'true');
  assert.equal(calls[0].options.headers.Authorization, 'Bearer token');
  assert.equal(calls[0].options.headers['X-Example'], 'value');
  response = () => Response.json({});
  await client.getLatestWithMetadata('orders', { a: '1', b: '2' });
  assert.deepEqual(calls[1].url.searchParams.getAll('key'), ['a', 'b']);
  assert.deepEqual(calls[1].url.searchParams.getAll('value'), ['1', '2']);
  response = () => Response.json({ error_code: 40401, message: 'missing' }, { status: 404 });
  await assert.rejects(client.listSubjects(), (error) => error.status === 404 && error.errorCode === 40401 && error.message === 'missing');
  response = () => new Response('unavailable', { status: 503 });
  await assert.rejects(client.listSubjects(), (error) => error.status === 503 && error.errorCode === 503);
  response = () => new Response(null, { status: 204 });
  assert.equal(await client.deleteContext(':.example:'), undefined);
  await assert.rejects(client.getVersion('..', 1), /dot segments/u);
  const requestCount = calls.length;
  for (const subject of ['', null, 42]) {
    await assert.rejects(client.getVersion(subject, 1), /non-empty strings/u);
  }
  assert.equal(calls.length, requestCount);
  const basic = new SchemaRegistryClient({ baseUrl: 'http://example.invalid', basicAuth: { username: 'user', password: 'pass' },
    fetch: async (_, options) => {assert.equal(options.headers.Authorization, 'Basic dXNlcjpwYXNz'); return Response.json([]);} });
  await basic.listSubjects();
});

test('registry client tags versions, reads provenance, and mutates association batches', async (t) => {
  const service = new SchemaRegistryService({ store: new InMemoryRegistryStore(), modeMutability: true });
  const server = new SchemaRegistryHttpServer({ service });
  await server.listen(0, '127.0.0.1');
  t.after(async () => {await server.close(); await service.close();});
  const client = new SchemaRegistryClient({ baseUrl: `http://127.0.0.1:${server.server.address().port}` });
  await client.registerSchema('orders/value', schema);
  const tagged = await client.tagSchema('orders/value', 1, { metadata: { properties: { team: 'shipping' } } });
  assert.equal(tagged.version, 2);
  const provenance = await client.getProvenance('orders/value', {
    fromVersion: '1', toVersion: '2', includeInterior: true, compatibilityPolicy: 'LOGICAL',
  });
  assert.deepEqual(provenance.versions.map(({ version }) => version), [1, 2]);

  const request = { requests: [{ resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'resource-1',
    associations: [{ opType: 'CREATE', associationType: 'value', subject: 'orders/value', lifecycle: 'WEAK' }] }] };
  const dryRun = await client.mutateAssociations(request, true, '.');
  assert.ok(dryRun.results[0].result);
  assert.deepEqual(await client.getAssociationsByResourceId('resource-1'), []);
  const changed = await client.mutateAssociations(request);
  assert.equal(changed.results[0].result.associations[0].subject, 'orders/value');
  assert.equal((await client.getAssociationsByResourceId('resource-1')).length, 1);
});
