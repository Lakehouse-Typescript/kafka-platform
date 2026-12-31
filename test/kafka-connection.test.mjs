import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import { performance } from 'node:perf_hooks';
import test from 'node:test';
import { KafkaConnection } from '../dist/network/kafka-connection.js';
import { KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import { KafkaDecoder, KafkaEncoder } from '../dist/protocol/codec.js';
import { KafkaFrameDecoder, encodeFrame } from '../dist/protocol/frame.js';

function listen(server) {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      server.off('error', reject);
      const address = server.address();
      assert.ok(address && typeof address !== 'string');
      resolve(address.port);
    });
  });
}

function close(server) {
  return new Promise((resolve) => server.close(() => resolve()));
}

function makeConnection(port, overrides = {}) {
  return new KafkaConnection({
    host: '127.0.0.1',
    port,
    clientId: 'connection-test',
    connectionTimeoutMs: 1_000,
    requestTimeoutMs: 1_000,
    ...overrides,
  });
}

function readRequests(socket, handler) {
  const frames = new KafkaFrameDecoder();
  socket.on('data', (chunk) => {
    for (const frame of frames.push(chunk)) {
      const request = new KafkaDecoder(frame);
      const apiKey = request.readInt16();
      const apiVersion = request.readInt16();
      const correlationId = request.readInt32();
      handler({ socket, apiKey, apiVersion, correlationId, request });
    }
  });
}

test('close releases the local socket even if the broker keeps its half open', async (t) => {
  let peer;
  const server = createServer({ allowHalfOpen: true }, (socket) => {
    peer = socket;
    socket.resume();
  });
  const connection = makeConnection(await listen(server));
  t.after(async () => {
    peer?.destroy();
    connection.close();
    await close(server);
  });
  await connection.connect();
  const socket = connection.socket;
  const closed = new Promise((resolve) => socket.once('close', resolve));
  connection.close();
  let timeout;
  try {
    await Promise.race([
      closed,
      new Promise((_, reject) => {
        timeout = setTimeout(() => reject(new Error('still waiting for the broker to close')), 1_000);
      }),
    ]);
  } finally {
    clearTimeout(timeout);
  }
  assert.equal(socket.destroyed, true);
});

test('connection request, send, and close enforce the connection lifecycle', async (t) => {
  const received = [];
  let resolveReceived;
  const receivedPromise = new Promise((resolve) => { resolveReceived = resolve; });
  const server = createServer((socket) => readRequests(socket, (request) => {
    received.push(request);
    resolveReceived(request);
  }));
  const port = await listen(server);
  const connection = makeConnection(port);
  t.after(async () => {
    connection.close();
    await close(server);
  });

  await assert.rejects(connection.request({
    apiKey: 3, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
  }), KafkaTransportError);
  await assert.rejects(connection.send({
    apiKey: 3, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
  }), KafkaTransportError);

  await connection.connect();
  await connection.connect();
  assert.equal(connection.connected, true);
  await connection.send({
    apiKey: 3, apiVersion: 0, body: Uint8Array.of(1), requestHeaderVersion: 1, responseHeaderVersion: 0,
  });
  await receivedPromise;
  assert.equal(received.length, 1);
  assert.equal(received[0].apiKey, 3);
  assert.equal(received[0].request.readNullableString(), 'connection-test');
  assert.deepEqual(received[0].request.readRawBytes(received[0].request.remaining), Uint8Array.of(1));

  connection.close();
  connection.close();
  assert.equal(connection.connected, false);
  await assert.rejects(connection.connect(), /cannot be reopened/u);
});

test('connection request observer reports request sizes, latency, and failures', async (t) => {
  const events = [];
  let requestCount = 0;
  const server = createServer((socket) => readRequests(socket, ({ correlationId }) => {
    requestCount += 1;
    if (requestCount === 1) {
      socket.write(encodeFrame(new KafkaEncoder()
        .writeInt32(correlationId)
        .writeRawBytes(Uint8Array.of(4, 5))
        .toUint8Array()));
    }
  }));
  const port = await listen(server);
  const connection = makeConnection(port, {
    requestTimeoutMs: 25,
    onRequest: (event) => events.push(event),
  });
  t.after(async () => {
    connection.close();
    await close(server);
  });
  await connection.connect();

  const response = await connection.request({
    apiKey: 3,
    apiVersion: 0,
    body: Uint8Array.of(1, 2, 3),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
  });
  assert.deepEqual(response.body, Uint8Array.of(4, 5));
  assert.deepEqual(events[0], {
    apiKey: 3,
    apiVersion: 0,
    requestBodyBytes: 3,
    responseBodyBytes: 2,
    durationMs: events[0]?.durationMs,
    succeeded: true,
  });
  assert.ok(events[0]?.durationMs >= 0);

  await assert.rejects(connection.request({
    apiKey: 11,
    apiVersion: 0,
    body: Uint8Array.of(6),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
  }), /request timed out/u);
  assert.equal(events[1]?.apiKey, 11);
  assert.equal(events[1]?.requestBodyBytes, 1);
  assert.equal(events[1]?.responseBodyBytes, 0);
  assert.equal(events[1]?.succeeded, false);
  assert.ok(events[1]?.failure instanceof KafkaTransportError);
});

test('observer failures leave successful requests and the connection intact', async (t) => {
  const server = createServer((socket) => readRequests(socket, ({ correlationId }) => {
    socket.write(encodeFrame(new KafkaEncoder().writeInt32(correlationId).writeRawBytes(Uint8Array.of(7)).toUint8Array()));
  }));
  const port = await listen(server);
  let observed = 0;
  const connection = makeConnection(port, { onRequest: () => {
    observed += 1;
    if (observed === 1) {throw new Error('observer unavailable');}
    return Promise.reject(new Error('observer unavailable'));
  } });
  t.after(async () => {connection.close(); await close(server);});
  await connection.connect();
  assert.equal(connection.host, '127.0.0.1');
  const request = { apiKey: 3, apiVersion: 0, body: new Uint8Array(),
    requestHeaderVersion: 1, responseHeaderVersion: 0 };
  for (let index = 0; index < 2; index += 1) {
    assert.deepEqual((await connection.request(request)).body, Uint8Array.of(7));
  }
  assert.equal(observed, 2);
  assert.equal(connection.connected, true);
});

test('concurrent requests wait for one shared SASL re-authentication', async (t) => {
  const received = [];
  const server = createServer((socket) => readRequests(socket, (request) => {
    received.push(request.apiKey);
    if (request.apiKey === 3) {
      socket.write(encodeFrame(new KafkaEncoder()
        .writeInt32(request.correlationId)
        .writeInt16(0)
        .toUint8Array()));
    }
  }));
  const port = await listen(server);
  const connection = makeConnection(port);
  t.after(async () => {
    connection.close();
    await close(server);
  });
  await connection.connect();

  let reauthenticationCalls = 0;
  let markStarted;
  const started = new Promise((resolve) => { markStarted = resolve; });
  let releaseReauthentication;
  const reauthenticationGate = new Promise((resolve) => { releaseReauthentication = resolve; });
  connection.setSaslReauthenticationHandler(async () => {
    reauthenticationCalls += 1;
    markStarted();
    await reauthenticationGate;
    return 10_000;
  }, 1);
  await new Promise((resolve) => setTimeout(resolve, 5));

  const request = connection.request({
    apiKey: 3, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
  });
  const send = connection.send({
    apiKey: 4, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
  });
  await started;
  assert.deepEqual(received, []);
  releaseReauthentication();
  await Promise.all([request, send]);

  assert.equal(reauthenticationCalls, 1);
  assert.deepEqual(received, [3, 4]);
});

test('SASL re-authentication is scheduled within Kafka Java session jitter bounds', async () => {
  const connection = makeConnection(1);
  const lifetimeMs = 10_000;
  const handler = async () => lifetimeMs;

  let scheduledAt = performance.now();
  connection.setSaslReauthenticationHandler(handler, lifetimeMs);
  let delayMs = connection.saslReauthenticationDeadlineMs - scheduledAt;
  assert.ok(delayMs >= 8_400 && delayMs <= 9_500, `initial re-auth delay was ${delayMs} ms`);

  connection.saslReauthenticationDeadlineMs = 0;
  await connection.reauthenticateIfDue();
  scheduledAt = performance.now();
  delayMs = connection.saslReauthenticationDeadlineMs - scheduledAt;
  assert.ok(delayMs >= 8_400 && delayMs <= 9_500, `renewal re-auth delay was ${delayMs} ms`);
  connection.close();
});

test('connection matches out-of-order classic and flexible responses', async (t) => {
  const responses = [];
  const server = createServer((socket) => readRequests(socket, (request) => {
    if (request.apiVersion === 0) {
      responses[0] = encodeFrame(new KafkaEncoder()
        .writeInt32(request.correlationId)
        .writeInt16(111)
        .toUint8Array());
    } else {
      responses[1] = encodeFrame(new KafkaEncoder()
        .writeInt32(request.correlationId)
        .writeTaggedFields()
        .writeInt16(222)
        .toUint8Array());
    }
    if (responses.length === 2) {socket.write(Buffer.concat([responses[1], responses[0]]));}
  }));
  const port = await listen(server);
  const connection = makeConnection(port);
  t.after(async () => {
    connection.close();
    await close(server);
  });
  await connection.connect();

  const classic = connection.request({
    apiKey: 3, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
  });
  const flexible = connection.request({
    apiKey: 3, apiVersion: 9, body: new Uint8Array(), requestHeaderVersion: 2, responseHeaderVersion: 1,
  });
  const [classicResponse, flexibleResponse] = await Promise.all([classic, flexible]);
  assert.equal(classicResponse.correlationId, 1);
  assert.equal(new KafkaDecoder(classicResponse.body).readInt16(), 111);
  assert.equal(flexibleResponse.correlationId, 2);
  assert.equal(new KafkaDecoder(flexibleResponse.body).readInt16(), 222);
});

test('an aborted request discards its late response without closing the shared connection', async (t) => {
  let firstCorrelationId;
  let resolveFirstRequest;
  const firstRequest = new Promise((resolve) => { resolveFirstRequest = resolve; });
  let requestCount = 0;
  const server = createServer((socket) => readRequests(socket, (request) => {
    requestCount += 1;
    if (requestCount === 1) {
      firstCorrelationId = request.correlationId;
      resolveFirstRequest();
      return;
    }
    socket.write(Buffer.concat([
      encodeFrame(new KafkaEncoder().writeInt32(request.correlationId).writeInt16(222).toUint8Array()),
      encodeFrame(new KafkaEncoder().writeInt32(firstCorrelationId).writeInt16(111).toUint8Array()),
    ]));
  }));
  const port = await listen(server);
  const connection = makeConnection(port);
  t.after(async () => {
    connection.close();
    await close(server);
  });
  await connection.connect();

  const controller = new AbortController();
  const aborted = connection.request({
    apiKey: 3,
    apiVersion: 0,
    body: new Uint8Array(),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
    signal: controller.signal,
  });
  await firstRequest;
  controller.abort();
  await assert.rejects(aborted, (cause) => cause?.name === 'AbortError');

  const response = await connection.request({
    apiKey: 3,
    apiVersion: 0,
    body: new Uint8Array(),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
  });
  assert.equal(new KafkaDecoder(response.body).readInt16(), 222);
  assert.equal(connection.connected, true);
});

test('an aborted request cannot time out the shared connection later', async (t) => {
  let resolveFirstRequest;
  const firstRequest = new Promise((resolve) => { resolveFirstRequest = resolve; });
  let first;
  const server = createServer((socket) => readRequests(socket, (request) => {
    if (!first) {
      first = request;
      resolveFirstRequest();
      return;
    }
    socket.write(Buffer.concat([
      encodeFrame(new KafkaEncoder().writeInt32(first.correlationId).writeInt16(111).toUint8Array()),
      encodeFrame(new KafkaEncoder().writeInt32(request.correlationId).writeInt16(222).toUint8Array()),
    ]));
  }));
  const port = await listen(server);
  const connection = makeConnection(port, { requestTimeoutMs: 100 });
  t.after(async () => {
    connection.close();
    await close(server);
  });
  await connection.connect();
  const options = {
    apiKey: 3, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
  };
  const controller = new AbortController();
  const aborted = connection.request({ ...options, signal: controller.signal });
  await firstRequest;
  controller.abort();
  await assert.rejects(aborted, (cause) => cause?.name === 'AbortError');
  await new Promise((resolve) => setTimeout(resolve, 200));
  const response = await connection.request(options);
  assert.equal(new KafkaDecoder(response.body).readInt16(), 222);
  assert.equal(connection.connected, true);
});

test('correlation IDs are not reused while a cancelled response is outstanding', async (t) => {
  const received = [];
  let resolveFirstRequest;
  const firstRequest = new Promise((resolve) => { resolveFirstRequest = resolve; });
  const server = createServer((socket) => readRequests(socket, (request) => {
    received.push(request.correlationId);
    if (received.length === 1) {
      resolveFirstRequest();
      return;
    }
    socket.write(encodeFrame(new KafkaEncoder().writeInt32(request.correlationId).toUint8Array()));
  }));
  const port = await listen(server);
  const connection = makeConnection(port);
  t.after(async () => {
    connection.close();
    await close(server);
  });
  await connection.connect();
  const options = {
    apiKey: 3, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
  };
  const controller = new AbortController();
  const aborted = connection.request({ ...options, signal: controller.signal });
  await firstRequest;
  controller.abort();
  await assert.rejects(aborted, (cause) => cause?.name === 'AbortError');
  connection.correlationId = 0x7fff_ffff;
  await connection.request(options);
  await connection.request(options);
  assert.deepEqual(received, [1, 0x7fff_ffff, 2]);
});

test('too many unanswered cancelled requests close the connection', async (t) => {
  const server = createServer((socket) => socket.resume());
  const port = await listen(server);
  const connection = makeConnection(port, { requestTimeoutMs: 30_000 });
  t.after(async () => {
    connection.close();
    await close(server);
  });
  await connection.connect();
  const options = {
    apiKey: 3, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
  };
  const pending = assert.rejects(connection.request(options), /too many discarded responses/u);
  for (let index = 0; index < 4_097; index += 1) {
    const controller = new AbortController();
    const request = connection.request({ ...options, signal: controller.signal });
    controller.abort();
    await assert.rejects(request, (cause) => cause?.name === 'AbortError');
  }
  await pending;
  assert.equal(connection.connected, false);
});

test('connection rejects pending requests when the peer closes or sends an unknown correlation ID', async (t) => {
  const server = createServer((socket) => readRequests(socket, ({ socket: clientSocket }) => clientSocket.destroy()));
  const port = await listen(server);
  const connection = makeConnection(port);
  t.after(async () => {
    connection.close();
    await close(server);
  });
  await connection.connect();
  await assert.rejects(connection.request({
    apiKey: 3, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
  }), KafkaTransportError);

  const unknownServer = createServer((socket) => readRequests(socket, ({ socket: clientSocket }) => {
    clientSocket.write(encodeFrame(new KafkaEncoder().writeInt32(999).toUint8Array()));
  }));
  const unknownPort = await listen(unknownServer);
  const unknownConnection = makeConnection(unknownPort);
  t.after(async () => {
    unknownConnection.close();
    await close(unknownServer);
  });
  await unknownConnection.connect();
  await assert.rejects(unknownConnection.request({
    apiKey: 3, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
  }), /unknown correlation ID 999/u);
});

test('connection times out pending requests and rejects failed connections', async (t) => {
  const server = createServer((socket) => readRequests(socket, () => {}));
  const port = await listen(server);
  const connection = makeConnection(port, { requestTimeoutMs: 25 });
  t.after(async () => {
    connection.close();
    await close(server);
  });
  await connection.connect();
  await assert.rejects(connection.request({
    apiKey: 3, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
  }), /request timed out/u);

  const closedServer = createServer();
  const closedPort = await listen(closedServer);
  await close(closedServer);
  const failedConnection = makeConnection(closedPort);
  await assert.rejects(failedConnection.connect(), KafkaTransportError);
  assert.equal(failedConnection.connected, false);
  failedConnection.close();
  await assert.rejects(failedConnection.connect(), /cannot be reopened/u);
});

test('connection requests can extend their minimum response timeout', async (t) => {
  const server = createServer((socket) => readRequests(socket, ({ correlationId }) => {
    setTimeout(() => {
      socket.write(encodeFrame(new KafkaEncoder().writeInt32(correlationId).toUint8Array()));
    }, 40);
  }));
  const port = await listen(server);
  const connection = makeConnection(port, { requestTimeoutMs: 20 });
  t.after(async () => {
    connection.close();
    await close(server);
  });
  await connection.connect();

  const response = await connection.request({
    apiKey: 11,
    apiVersion: 5,
    body: new Uint8Array(),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
    minimumTimeoutMs: 100,
  });
  assert.equal(response.correlationId, 1);
  await assert.rejects(connection.request({
    apiKey: 11,
    apiVersion: 5,
    body: new Uint8Array(),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
    minimumTimeoutMs: 0x8000_0000,
  }), /minimum timeout must be a non-negative INT32/u);
  await assert.rejects(connection.request({
    apiKey: 11,
    apiVersion: 5,
    body: new Uint8Array(),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
    timeoutMs: 0,
  }), /request timeout must be a positive INT32/u);
  await assert.rejects(connection.request({
    apiKey: 11,
    apiVersion: 5,
    body: new Uint8Array(),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
    timeoutMs: 10,
  }), /request timed out/u);
});

test('connection timeout closes an in-flight socket and ignores its late connect event', async (t) => {
  const server = createServer();
  const port = await listen(server);
  const connection = makeConnection(port);
  t.after(async () => {
    connection.close();
    await close(server);
  });

  const nativeSetTimeout = globalThis.setTimeout;
  let timeoutCallback;
  let connectPromise;
  let socket;
  try {
    globalThis.setTimeout = (callback, delay, ...args) => {
      if (delay === 1_000) {
        timeoutCallback = callback;
        return nativeSetTimeout(() => {}, delay);
      }
      return nativeSetTimeout(callback, delay, ...args);
    };
    connectPromise = connection.connect();
    socket = connection.socket;
  } finally {
    globalThis.setTimeout = nativeSetTimeout;
  }

  assert.ok(timeoutCallback);
  assert.ok(socket);
  timeoutCallback();
  socket.emit('connect');
  await assert.rejects(connectPromise, /timed out/u);
  assert.equal(connection.connected, false);
});

test('connection options validate frame limits and request sizes', async (t) => {
  assert.throws(() => makeConnection(1, { maxFrameBytes: 0 }), KafkaProtocolError);
  const server = createServer((socket) => readRequests(socket, () => {}));
  const port = await listen(server);
  const connection = makeConnection(port, { maxFrameBytes: 8 });
  t.after(async () => {
    connection.close();
    await close(server);
  });
  await connection.connect();
  assert.throws(() => connection.request({
    apiKey: 3,
    apiVersion: 0,
    body: Buffer.alloc(100),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
  }), /exceeds the configured size limit/u);
});

test('connection converts callback and synchronous socket write failures to transport errors', async () => {
  const options = {
    apiKey: 3,
    apiVersion: 3,
    body: new Uint8Array(),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
  };
  const writeError = new Error('write failed');
  const readyConnection = (write) => {
    const connection = makeConnection(1);
    connection.state = 'connected';
    connection.socket = { write, destroy() {} };
    return connection;
  };

  const callbackRequest = readyConnection((_frame, callback) => callback(writeError));
  await assert.rejects(callbackRequest.request(options), KafkaTransportError);

  const thrownRequest = readyConnection(() => { throw writeError; });
  await assert.rejects(thrownRequest.request(options), KafkaTransportError);

  const callbackSend = readyConnection((_frame, callback) => callback(writeError));
  await assert.rejects(callbackSend.send(options), KafkaTransportError);

  const thrownSend = readyConnection(() => { throw writeError; });
  await assert.rejects(thrownSend.send(options), KafkaTransportError);
});

test('connection rejects TLS handshakes that reach a non-TLS listener', async (t) => {
  const server = createServer((socket) => socket.destroy());
  const port = await listen(server);
  const connection = makeConnection(port, { host: 'localhost', tls: { rejectUnauthorized: false } });
  t.after(async () => {
    connection.close();
    await close(server);
  });
  await assert.rejects(connection.connect(), KafkaTransportError);
  assert.equal(connection.connected, false);
});
