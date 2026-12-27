import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import { createServer } from 'node:net';
import test from 'node:test';
import { KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import { KafkaConnection } from '../dist/network/kafka-connection.js';
import { KafkaDecoder, KafkaEncoder } from '../dist/protocol/codec.js';
import { encodeFrame, KafkaFrameDecoder } from '../dist/protocol/frame.js';

const options = {
  apiKey: 3, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
};

async function connect(t) {
  const received = [];
  const server = createServer((socket) => {
    const frames = new KafkaFrameDecoder();
    socket.on('data', (chunk) => {
      for (const frame of frames.push(chunk)) {
        const request = new KafkaDecoder(frame);
        const apiKey = request.readInt16();
        request.readInt16();
        const correlationId = request.readInt32();
        received.push(apiKey);
        socket.write(encodeFrame(new KafkaEncoder().writeInt32(correlationId).toUint8Array()));
      }
    });
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const connection = new KafkaConnection({
    host: '127.0.0.1', port: server.address().port, clientId: 'reauth-test',
    connectionTimeoutMs: 10_000, requestTimeoutMs: 10_000,
  });
  t.after(async () => {
    connection.close();
    await new Promise((resolve) => server.close(resolve));
  });
  await connection.connect();
  return { connection, received };
}

test('cancelling requests waiting for re-authentication preserves the shared session', async (t) => {
  const { connection, received } = await connect(t);
  let start;
  let release;
  const started = new Promise((resolve) => { start = resolve; });
  const gate = new Promise((resolve) => { release = resolve; });
  let calls = 0;
  connection.setSaslReauthenticationHandler(async () => {
    calls += 1;
    await connection.requestAuthentication({ ...options, apiKey: 17 });
    start();
    await gate;
    return 0;
  }, 1);
  connection.saslReauthenticationDeadlineMs = 0;

  const alreadyAborted = new AbortController();
  const firstReason = new Error('cancelled before re-authentication');
  alreadyAborted.abort(firstReason);
  const first = assert.rejects(connection.request({ ...options, signal: alreadyAborted.signal }),
    (cause) => cause === firstReason);
  const controller = new AbortController();
  const second = connection.send({ ...options, signal: controller.signal });
  const surviving = connection.request(options);
  await started;
  await first;
  assert.equal(getEventListeners(controller.signal, 'abort').length, 1);
  const secondReason = new Error('cancelled during re-authentication');
  controller.abort(secondReason);
  await assert.rejects(second, (cause) => cause === secondReason);
  assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
  assert.deepEqual(received, [17]);

  release();
  await surviving;
  await connection.request(options);
  assert.equal(calls, 1);
  assert.deepEqual(received, [17, 3, 3]);
  assert.equal(connection.connected, true);
});

test('delivery deadlines that expire during re-authentication prevent both kinds of socket write', async (t) => {
  const { connection, received } = await connect(t);
  let now = 1_000;
  t.mock.method(Date, 'now', () => now);
  connection.setSaslReauthenticationHandler(async () => {
    now += 110;
    return 0;
  }, 1);
  connection.saslReauthenticationDeadlineMs = 0;

  const expiring = { ...options, apiKey: 0, deliveryDeadlineMs: now + 100 };
  await Promise.all([
    assert.rejects(connection.request(expiring), /delivery deadline expired/u),
    assert.rejects(connection.send(expiring), /delivery deadline expired/u),
  ]);
  await connection.request(options);
  assert.deepEqual(received, [3]);
});

test('failed re-authentication rejects waiting requests and closes the session', async (t) => {
  for (const [result, expectedError] of [
    [() => Promise.reject('authentication failed'), KafkaTransportError],
    [() => Promise.resolve(-1), KafkaProtocolError],
  ]) {
    const { connection, received } = await connect(t);
    connection.setSaslReauthenticationHandler(result, 1);
    connection.saslReauthenticationDeadlineMs = 0;
    const controller = new AbortController();
    const request = connection.request({ ...options, signal: controller.signal });
    const send = connection.send(options);
    await Promise.all([assert.rejects(request, expectedError), assert.rejects(send, expectedError)]);
    assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
    assert.equal(connection.connected, false);
    assert.deepEqual(received, []);
  }
});
