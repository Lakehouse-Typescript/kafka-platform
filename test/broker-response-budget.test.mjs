import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer, connect } from 'node:net';
import test from 'node:test';
import { KafkaBrokerConnectionManager } from '../dist/broker/connection-manager.js';
import { encodeRequestFrame } from '../dist/protocol/frame.js';

function manager(
  maxBufferedResponseBytes = 10,
  maxBufferedRequestBytes = 10,
  requestReceiveTimeoutMs = 0,
  maxBufferedRequestBytesPerIp = maxBufferedRequestBytes,
  maxBufferedResponseBytesPerIp = maxBufferedResponseBytes,
) {
  return new KafkaBrokerConnectionManager({
    maxBufferedResponseBytes,
    maxBufferedResponseBytesPerIp,
    maxBufferedRequestBytes,
    maxBufferedRequestBytesPerIp,
    requestReceiveTimeoutMs,
    responseWriteTimeoutMs: 0,
  });
}

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

test('response capacity is granted to queued requests in FIFO order', async () => {
  const connectionManager = manager();
  const signal = new AbortController().signal;
  await connectionManager.reserveBufferedResponseBytes(8, signal);

  let firstGranted = false;
  let secondGranted = false;
  const first = connectionManager.reserveBufferedResponseBytes(7, signal).then(() => {
    firstGranted = true;
  });
  const second = connectionManager.reserveBufferedResponseBytes(4, signal).then(() => {
    secondGranted = true;
  });

  assert.equal(firstGranted, false);
  assert.equal(secondGranted, false);
  connectionManager.releaseBufferedResponseBytes(8);
  await first;
  assert.equal(firstGranted, true);
  assert.equal(secondGranted, false);

  connectionManager.releaseBufferedResponseBytes(7);
  await second;
  assert.equal(secondGranted, true);
  connectionManager.releaseBufferedResponseBytes(4);
  assert.equal(connectionManager.bufferedResponseBytesValue, 0);
});

test('per-IP response limits let another address progress past a saturated address', async () => {
  const connectionManager = manager(20, 20, 0, 20, 10);
  const signal = new AbortController().signal;
  await connectionManager.reserveBufferedResponseBytes(8, signal, 'client-a');

  let sameAddressGranted = false;
  const sameAddress = connectionManager.reserveBufferedResponseBytes(3, signal, 'client-a').then(() => {
    sameAddressGranted = true;
  });
  const otherAddress = connectionManager.reserveBufferedResponseBytes(10, signal, 'client-b');
  await otherAddress;
  assert.equal(sameAddressGranted, false);
  assert.equal(connectionManager.bufferedResponseBytesValue, 18);

  connectionManager.releaseBufferedResponseBytes(10, 'client-b');
  connectionManager.releaseBufferedResponseBytes(8, 'client-a');
  await sameAddress;
  assert.equal(connectionManager.bufferedResponseBytesValue, 3);
  connectionManager.releaseBufferedResponseBytes(3, 'client-a');
  assert.equal(connectionManager.bufferedResponseBytesValue, 0);
  assert.equal(connectionManager.bufferedResponseBytesByAddress.size, 0);
});

test('aborted response waiters leave the queue without changing reservations', async () => {
  const connectionManager = manager();
  await connectionManager.reserveBufferedResponseBytes(10, new AbortController().signal);
  const abortController = new AbortController();
  const waiting = connectionManager.reserveBufferedResponseBytes(1, abortController.signal);
  abortController.abort();

  await assert.rejects(waiting, /reservation was aborted/u);
  assert.equal(connectionManager.responseBudgetWaiters.length, 0);
  assert.equal(connectionManager.bufferedResponseBytesValue, 10);
  connectionManager.releaseBufferedResponseBytes(10);
  assert.equal(connectionManager.bufferedResponseBytesValue, 0);
});

test('request capacity is granted to paused connections in FIFO order', async () => {
  const connectionManager = manager(10, 10);
  const signal = new AbortController().signal;
  await connectionManager.reserveBufferedRequestBytes(8, signal, 0);

  let firstGranted = false;
  let secondGranted = false;
  const first = connectionManager.reserveBufferedRequestBytes(7, signal, 0).then(() => {
    firstGranted = true;
  });
  const second = connectionManager.reserveBufferedRequestBytes(4, signal, 0).then(() => {
    secondGranted = true;
  });

  assert.equal(firstGranted, false);
  assert.equal(secondGranted, false);
  connectionManager.releaseBufferedRequestBytes(8);
  await first;
  assert.equal(firstGranted, true);
  assert.equal(secondGranted, false);

  connectionManager.releaseBufferedRequestBytes(7);
  await second;
  assert.equal(secondGranted, true);
  connectionManager.releaseBufferedRequestBytes(4);
  assert.equal(connectionManager.bufferedRequestBytesValue, 0);
});

test('per-IP request limits backpressure one address while another can use shared capacity', async () => {
  const connectionManager = manager(20, 20, 0, 10, 20);
  const signal = new AbortController().signal;
  await connectionManager.reserveBufferedRequestBytes(8, signal, 0, 'client-a');

  let sameAddressGranted = false;
  const sameAddress = connectionManager.reserveBufferedRequestBytes(3, signal, 0, 'client-a').then(() => {
    sameAddressGranted = true;
  });
  const otherAddress = connectionManager.reserveBufferedRequestBytes(10, signal, 0, 'client-b');
  await otherAddress;
  assert.equal(sameAddressGranted, false);
  assert.equal(connectionManager.bufferedRequestBytesValue, 18);

  connectionManager.releaseBufferedRequestBytes(10, 'client-b');
  connectionManager.releaseBufferedRequestBytes(8, 'client-a');
  await sameAddress;
  assert.equal(connectionManager.bufferedRequestBytesValue, 3);
  connectionManager.releaseBufferedRequestBytes(3, 'client-a');
  assert.equal(connectionManager.bufferedRequestBytesValue, 0);
  assert.equal(connectionManager.bufferedRequestBytesByAddress.size, 0);
});

test('reservations larger than a per-IP budget are rejected immediately', async () => {
  const connectionManager = manager(10, 10, 0, 5, 5);
  await assert.rejects(
    connectionManager.reserveBufferedRequestBytes(6, new AbortController().signal, 0, 'client-a'),
    /per-IP request buffer limit/u,
  );
  await assert.rejects(
    connectionManager.reserveBufferedResponseBytes(6, new AbortController().signal, 'client-a'),
    /per-IP response buffer limit/u,
  );
  assert.equal(connectionManager.bufferedRequestBytesValue, 0);
  assert.equal(connectionManager.bufferedResponseBytesValue, 0);
});

test('aborted and timed out request budget waiters leave the queue', async () => {
  const connectionManager = manager(10, 10, 20);
  await connectionManager.reserveBufferedRequestBytes(10, new AbortController().signal, 0);

  const abortController = new AbortController();
  const aborted = connectionManager.reserveBufferedRequestBytes(1, abortController.signal, 20);
  abortController.abort();
  await assert.rejects(aborted, /Kafka request reservation was aborted/u);

  const keepAlive = setInterval(() => {}, 1_000);
  try {
    await assert.rejects(
      connectionManager.reserveBufferedRequestBytes(1, new AbortController().signal, 20),
      /Kafka request buffer wait timed out/u,
    );
  } finally {
    clearInterval(keepAlive);
  }
  assert.equal(connectionManager.requestBudgetWaiters.length, 0);
  assert.equal(connectionManager.bufferedRequestBytesValue, 10);
  connectionManager.releaseBufferedRequestBytes(10);
  assert.equal(connectionManager.bufferedRequestBytesValue, 0);
});

test('request larger than the aggregate buffer limit is rejected without waiting', async () => {
  const connectionManager = manager(10, 10);
  await assert.rejects(
    connectionManager.reserveBufferedRequestBytes(11, new AbortController().signal, 0),
    /reservation exceeds the aggregate request buffer limit/u,
  );
  assert.equal(connectionManager.requestBudgetWaiters.length, 0);
  assert.equal(connectionManager.bufferedRequestBytesValue, 0);
});

test('a connection pauses for shared request capacity and resumes when it is released', {
  timeout: 5_000,
}, async () => {
  const firstStarted = deferred();
  const secondStarted = deferred();
  const releaseFirst = deferred();
  let connectionManager;
  const server = createServer((socket) => connectionManager.accept(socket, 'broker', 'BROKER'));
  connectionManager = new KafkaBrokerConnectionManager({
    maxRequestBytes: 1024,
    maxUnauthenticatedRequestBytes: 1024,
    maxBufferedRequestBytes: 2_500,
    maxBufferedRequestBytesPerIp: 2_500,
    maxBufferedResponseBytes: 4_096,
    maxBufferedResponseBytesPerIp: 4_096,
    maxResponseBytes: 4_096,
    responseWriteTimeoutMs: 100,
    maxConnections: 4,
    maxConnectionsPerIp: 4,
    connectionsMaxIdleMs: 0,
    requestReceiveTimeoutMs: 1_000,
    saslMechanismsForListener: () => [],
    clientQuotaManager: {
      recordConnectionCreation: async () => true,
      recordRequestTime: () => 0,
    },
    clientTelemetryManager: { onDisconnect: () => undefined },
    canAcceptConnection: () => true,
    isClosing: () => false,
    applyTlsClientPrincipal: async () => true,
    getShareFetchManager: () => undefined,
    dispatch: async (request) => {
      if (request.clientId === 'hold1') {
        firstStarted.resolve();
        await releaseFirst.promise;
      } else if (request.clientId === 'hold2') {
        secondStarted.resolve();
      }
      return null;
    },
    acceptWithQuota: async (socket, listener) => connectionManager.acceptWithQuota(socket, listener),
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  let firstSocket;
  let secondSocket;

  try {
    const sendRequest = async (clientId) => {
      const socket = connect(address.port, '127.0.0.1');
      await once(socket, 'connect');
      socket.write(encodeRequestFrame({
        apiKey: 18,
        apiVersion: 0,
        correlationId: 1,
        clientId,
      }, new Uint8Array(0)));
      return socket;
    };
    firstSocket = await sendRequest('hold1');
    await firstStarted.promise;
    secondSocket = await sendRequest('hold2');
    await new Promise((resolve) => setTimeout(resolve, 30));

    assert.equal(secondSocket.destroyed, false);
    assert.equal(connectionManager.requestBudgetWaiters.length, 1);

    releaseFirst.resolve();
    await secondStarted.promise;
    const deadline = Date.now() + 1_000;
    while (connectionManager.bufferedRequestBytesValue > 0 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    assert.equal(connectionManager.bufferedRequestBytesValue, 0);
    assert.equal(secondSocket.destroyed, false);
  } finally {
    releaseFirst.resolve();
    firstSocket?.destroy();
    secondSocket?.destroy();
    connectionManager.closeConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});

test('response capacity queue waits for every connected requester in FIFO order', async () => {
  const connectionManager = manager(1);
  await connectionManager.reserveBufferedResponseBytes(1, new AbortController().signal);
  const waiters = Array.from({ length: 1_025 }, () => {
    const waiting = connectionManager.reserveBufferedResponseBytes(1, new AbortController().signal);
    return waiting;
  });
  assert.equal(connectionManager.responseBudgetWaiters.length, 1_025);

  connectionManager.releaseBufferedResponseBytes(1);
  for (const waiter of waiters) {
    await waiter;
    connectionManager.releaseBufferedResponseBytes(1);
  }
  assert.equal(connectionManager.bufferedResponseBytesValue, 0);
  assert.equal(connectionManager.responseBudgetWaiters.length, 0);
});

test('incomplete request frames time out and completed frames cancel the deadline', { timeout: 15_000 }, async () => {
  const incomplete = [];
  const dispatched = [];
  let nextIncomplete = deferred();
  let nextDispatch = deferred();
  let connectionManager;
  const server = createServer((socket) => connectionManager.accept(socket, 'broker', 'BROKER'));
  connectionManager = new KafkaBrokerConnectionManager({
    maxRequestBytes: 1024, maxUnauthenticatedRequestBytes: 1024,
    maxBufferedRequestBytes: 4096, maxBufferedRequestBytesPerIp: 4096,
    maxBufferedResponseBytes: 4096, maxBufferedResponseBytesPerIp: 4096, maxResponseBytes: 4096,
    responseWriteTimeoutMs: 1000, requestReceiveTimeoutMs: 500,
    maxConnections: 4, maxConnectionsPerIp: 4, connectionsMaxIdleMs: 0,
    saslMechanismsForListener: () => [],
    clientQuotaManager: { recordConnectionCreation: async () => true, recordRequestTime: () => 0 },
    clientTelemetryManager: { onDisconnect: () => undefined },
    canAcceptConnection: () => true, isClosing: () => false,
    applyTlsClientPrincipal: async () => true, getShareFetchManager: () => undefined,
    dispatch: async (request) => {
      dispatched.push(request.correlationId);
      nextDispatch.resolve();
      return null;
    },
    acceptWithQuota: (socket, listener, name) => connectionManager.acceptWithQuota(socket, listener, name),
  });
  const processChunk = connectionManager.processInputChunk.bind(connectionManager);
  connectionManager.processInputChunk = async (state, chunk) => {
    await processChunk(state, chunk);
    if (state.decoder.hasIncompleteFrame) {
      incomplete.push(state.decoder.incompleteFrameBytes);
      nextIncomplete.resolve();
    }
  };
  await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  const sockets = [];
  const open = async () => {
    const socket = connect(address.port, '127.0.0.1');
    sockets.push(socket);
    socket.on('error', () => {});
    await once(socket, 'connect');
    return socket;
  };
  const frame = (correlationId) => encodeRequestFrame({
    apiKey: 18, apiVersion: 0, correlationId, clientId: 'frames',
  }, new Uint8Array());
  const waitFor = async (promise) => {
    let timer;
    try {
      await Promise.race([promise, new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error('Request frame did not reach the expected state')), 5_000);
      })]);
    } finally {
      clearTimeout(timer);
    }
  };
  try {
    const partial = await open();
    const closed = new Promise((resolve) => partial.once('close', resolve));
    partial.write(frame(1).subarray(0, 2));
    await waitFor(nextIncomplete.promise);
    await waitFor(closed);
    assert.deepEqual(dispatched, []);
    assert.equal(incomplete.length, 1);

    nextIncomplete = deferred();
    const complete = await open();
    const request = frame(2);
    complete.write(request.subarray(0, 2));
    await waitFor(nextIncomplete.promise);
    complete.write(request.subarray(2));
    await waitFor(nextDispatch.promise);
    await new Promise((resolve) => setTimeout(resolve, 650));
    assert.equal(complete.destroyed, false);
    nextDispatch = deferred();
    complete.write(frame(3));
    await waitFor(nextDispatch.promise);
    assert.deepEqual(dispatched, [2, 3]);
  } finally {
    for (const socket of sockets) {socket.destroy();}
    connectionManager.closeConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});
