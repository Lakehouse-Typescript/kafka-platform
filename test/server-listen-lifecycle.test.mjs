import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import test from 'node:test';
import { closeListeningServer, listen } from '../dist/broker/server-listeners.js';

test('broker listeners can retry after a port is occupied', async (t) => {
  const occupied = createServer();
  const broker = createServer();
  t.after(async () => {
    await Promise.all([occupied, broker].map(closeListeningServer));
  });

  await listen(occupied, 0, '127.0.0.1');
  const { port } = occupied.address();
  await assert.rejects(listen(broker, port, '127.0.0.1'), { code: 'EADDRINUSE' });
  assert.equal(broker.listenerCount('listening'), 0);

  await closeListeningServer(occupied);
  await listen(broker, port, '127.0.0.1');
  await closeListeningServer(broker);
});
