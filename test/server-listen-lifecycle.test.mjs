import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import test from 'node:test';
import { closeListeningServer, listen } from '../dist/broker/server-listeners.js';
import { InMemoryRegistryStore, SchemaRegistryHttpServer, SchemaRegistryService } from '../dist/schema-registry/index.js';

test('broker and registry listeners can retry after a port is occupied', async (t) => {
  const occupied = createServer();
  const broker = createServer();
  const store = new InMemoryRegistryStore();
  const registry = new SchemaRegistryHttpServer({ service: new SchemaRegistryService({ store }) });
  t.after(async () => {
    await Promise.all([occupied, broker, registry.server].map(closeListeningServer));
    await store.close();
  });

  await listen(occupied, 0, '127.0.0.1');
  const { port } = occupied.address();
  const registryListeningListeners = registry.server.listenerCount('listening');
  await assert.rejects(listen(broker, port, '127.0.0.1'), { code: 'EADDRINUSE' });
  await assert.rejects(registry.listen(port, '127.0.0.1'), { code: 'EADDRINUSE' });
  assert.equal(broker.listenerCount('listening'), 0);
  assert.equal(registry.server.listenerCount('listening'), registryListeningListeners);

  await closeListeningServer(occupied);
  await listen(broker, port, '127.0.0.1');
  await closeListeningServer(broker);
  await registry.listen(port, '127.0.0.1');
  const response = await fetch(`http://127.0.0.1:${port}/`);
  assert.equal(response.status, 200);
  await response.text();
});
