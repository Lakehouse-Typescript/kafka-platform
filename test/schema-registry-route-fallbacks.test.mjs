import assert from 'node:assert/strict';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryHttpServer, SchemaRegistryService } from '../dist/schema-registry/index.js';

test('unrecognized operations on registry routes return 404 without changing subjects', async (t) => {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store, modeMutability: true });
  const server = new SchemaRegistryHttpServer({ service });
  await server.listen(0, '127.0.0.1');
  t.after(async () => {await server.close(); await store.close();});
  const { port } = server.server.address();
  for (const [method, path] of [
    ['GET', '/associations:batch'], ['GET', '/associations:batchGet'], ['POST', '/associations/subjects/orders'],
    ['POST', '/subjects/orders/metadata'], ['PUT', '/subjects/orders/versions/1/schema'],
    ['POST', '/schemas/ids/1'], ['GET', '/schemas/unknown'], ['POST', '/config/orders/extra'],
    ['GET', '/compatibility/unknown'], ['POST', '/mode/orders/extra'], ['POST', '/contexts/orders/extra'],
  ]) {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method,
      ...(method === 'GET' ? {} : { headers: { 'content-type': 'application/json' }, body: '{}' }),
    });
    const body = await response.json();
    assert.equal(response.status, 404, `${method} ${path}`);
    assert.equal(body.error_code, 404);
    assert.match(body.message, /Unknown endpoint/u);
  }
  const subjects = await fetch(`http://127.0.0.1:${port}/subjects`);
  assert.deepEqual(await subjects.json(), []);
});
