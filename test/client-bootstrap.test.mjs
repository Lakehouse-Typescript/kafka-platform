import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import test from 'node:test';
import { KafkaClient, parseBrokerAddress } from '../dist/client/kafka-client.js';
import { KafkaBrokerConnectionError } from '../dist/client/kafka-client-shared.js';
import { KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import { KafkaConnection } from '../dist/network/kafka-connection.js';
import { KafkaDecoder, KafkaEncoder } from '../dist/protocol/codec.js';
import {
  decodeSaslAuthenticateRequest,
  decodeSaslHandshakeRequest,
  encodeSaslAuthenticateResponse,
  encodeSaslHandshakeResponse,
} from '../dist/protocol/sasl.js';
import {
  KafkaFrameDecoder,
  encodeFrame,
  requestHeaderVersionForApi,
} from '../dist/protocol/frame.js';

function listen(server) {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      server.off('error', reject);
      const address = server.address();
      if (!address || typeof address === 'string') {
        reject(new Error('Expected a TCP server address'));
      } else {
        resolve(address.port);
      }
    });
  });
}

function closeServer(server) {
  if (!server.listening) {
    return Promise.resolve();
  }
  return new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

function apiVersionsResponse(correlationId, apiVersion, errorCode = 0, versionRanges = [
    { apiKey: 3, minVersion: 0, maxVersion: 0 },
    { apiKey: 18, minVersion: 0, maxVersion: 5 },
  ]) {
  const versions = versionRanges;
  if (apiVersion === 0) {
    return new KafkaEncoder().writeInt32(correlationId).writeInt16(0)
      .writeArray(versions, (version, output) => {
        output.writeInt16(version.apiKey)
          .writeInt16(version.minVersion)
          .writeInt16(version.maxVersion);
      })
      .toUint8Array();
  }
  const flexibleBody = new KafkaEncoder()
    .writeInt16(errorCode)
    .writeCompactArray(versions, (version, output) => {
      output.writeInt16(version.apiKey)
        .writeInt16(version.minVersion)
        .writeInt16(version.maxVersion)
        .writeTaggedFields();
    })
    .writeInt32(0)
    .writeTaggedFields()
    .toUint8Array();
  return new KafkaEncoder()
    .writeInt32(correlationId)
    .writeTaggedFields()
    .writeRawBytes(flexibleBody)
    .toUint8Array();
}

function apiVersionsServer(versionRanges) {
  let connections = 0;
  const server = createServer((socket) => {
    connections += 1;
    const frames = new KafkaFrameDecoder();
    socket.on('data', (chunk) => {
      for (const frame of frames.push(chunk)) {
        const request = new KafkaDecoder(frame);
        const apiKey = request.readInt16();
        const apiVersion = request.readInt16();
        const correlationId = request.readInt32();
        const headerVersion = requestHeaderVersionForApi(apiKey, apiVersion);
        if (headerVersion === 1) {
          request.readNullableString();
        } else {
          request.readNullableString();
          request.readTaggedFields();
        }
        assert.equal(apiKey, 18);
        assert.equal(apiVersion, 0);
        request.expectEnd('ApiVersions request');
        socket.write(encodeFrame(apiVersionsResponse(correlationId, 0, 0, versionRanges)));
      }
    });
  });
  return { server, get connections() { return connections; } };
}

function metadataResponse(
  correlationId,
  port,
  topicNames = ['events'],
  brokers = [{ nodeId: 1, host: '127.0.0.1', port }],
) {
  const leaderId = brokers[0]?.nodeId ?? 1;
  return new KafkaEncoder()
    .writeInt32(correlationId)
    .writeArray(brokers, (broker, output) => {
      output.writeInt32(broker.nodeId).writeString(broker.host).writeInt32(broker.port);
    })
    .writeArray(topicNames.map((name) => ({
      errorCode: 0,
      name,
      partitions: [{
        errorCode: 0,
        partitionIndex: 0,
        leaderId,
        replicas: [leaderId],
        inSyncReplicas: [leaderId],
      }],
    })), (topic, output) => {
      output.writeInt16(topic.errorCode).writeString(topic.name)
        .writeArray(topic.partitions, (partition, partitionOutput) => {
          partitionOutput.writeInt16(partition.errorCode)
            .writeInt32(partition.partitionIndex)
            .writeInt32(partition.leaderId)
            .writeArray(partition.replicas, (id, replicaOutput) => replicaOutput.writeInt32(id))
            .writeArray(partition.inSyncReplicas, (id, replicaOutput) => replicaOutput.writeInt32(id));
        });
    })
    .toUint8Array();
}

function metadataApiServer(metadataResponseForRequest) {
  const sockets = new Set();
  let port = 0;
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
    const frames = new KafkaFrameDecoder();
    socket.on('data', (chunk) => {
      for (const frame of frames.push(chunk)) {
        const request = new KafkaDecoder(frame);
        const apiKey = request.readInt16();
        const apiVersion = request.readInt16();
        const correlationId = request.readInt32();
        const headerVersion = requestHeaderVersionForApi(apiKey, apiVersion);
        if (headerVersion === 1) {
          request.readNullableString();
        } else {
          request.readNullableString();
          request.readTaggedFields();
        }
        if (apiKey === 18) {
          if (apiVersion === 0) {
            request.expectEnd('ApiVersions request');
          } else {
            assert.equal(apiVersion, 3);
            request.readCompactString();
            request.readCompactString();
            request.readTaggedFields();
            request.expectEnd('ApiVersions v3 request');
          }
          socket.write(encodeFrame(apiVersionsResponse(correlationId, apiVersion)));
        } else if (apiKey === 3) {
          assert.equal(apiVersion, 0);
          const topics = request.readArray((input) => input.readString());
          request.expectEnd('Metadata request');
          socket.write(encodeFrame(metadataResponseForRequest(correlationId, port, topics)));
        } else {
          throw new Error(`Unexpected Kafka API key: ${apiKey}`);
        }
      }
    });
  });
  return {
    server,
    sockets,
    setPort(value) { port = value; },
  };
}

test('bootstrap negotiates API versions and loads broker and topic metadata', async (t) => {
  const requestedTopics = [];
  const allTopics = ['events', 'orders'];
  let port = 0;
  const server = createServer((socket) => {
    const frames = new KafkaFrameDecoder();
    socket.on('data', (chunk) => {
      for (const frame of frames.push(chunk)) {
        const request = new KafkaDecoder(frame);
        const apiKey = request.readInt16();
        const apiVersion = request.readInt16();
        const correlationId = request.readInt32();
        const headerVersion = requestHeaderVersionForApi(apiKey, apiVersion);
        if (headerVersion === 1) {
          request.readNullableString();
        } else {
          request.readNullableString();
          request.readTaggedFields();
        }
        if (apiKey === 18) {
          if (apiVersion === 0) {
            request.expectEnd('ApiVersions request');
          } else {
            assert.equal(apiVersion, 3);
            request.readCompactString();
            request.readCompactString();
            request.readTaggedFields();
            request.expectEnd('ApiVersions v3 request');
          }
          socket.write(encodeFrame(apiVersionsResponse(correlationId, apiVersion)));
        } else if (apiKey === 3) {
          assert.equal(apiVersion, 0);
          const topics = request.readArray((input) => input.readString());
          request.expectEnd('Metadata request');
          requestedTopics.push(topics);
          socket.write(encodeFrame(metadataResponse(
            correlationId,
            port,
            topics.length === 0 ? allTopics : topics,
          )));
        } else {
          throw new Error(`Unexpected Kafka API key: ${apiKey}`);
        }
      }
    });
  });
  port = await listen(server);
  const requestEvents = [];
  const client = new KafkaClient({
    brokers: [`127.0.0.1:${port}`],
    requestTimeoutMs: 2_000,
    metadataRefreshIntervalMs: 0,
    onRequest: (event) => requestEvents.push(event),
  });
  t.after(() => {
    client.disconnect();
    server.close();
  });

  await client.connect();
  assert.equal(client.connected, true);
  assert.equal(client.apiVersions.find(({ apiKey }) => apiKey === 18)?.maxVersion, 5);
  assert.equal(client.metadataSnapshot?.brokers[0]?.port, port);
  assert.equal(client.metadataSnapshot?.topics[0]?.name, 'events');
  assert.ok(requestEvents.some((event) => event.apiKey === 18 && event.succeeded));
  assert.ok(requestEvents.some((event) => event.apiKey === 3 && event.succeeded));
  assert.ok(requestEvents.every((event) => event.durationMs >= 0));

  const metadata = await client.fetchMetadata(['events']);
  assert.deepEqual(requestedTopics, [[], ['events']]);
  assert.deepEqual(metadata.topics.map(({ name }) => name), ['events', 'orders']);
  assert.deepEqual(metadata.topics[0]?.partitions[0], {
    errorCode: 0,
    partitionIndex: 0,
    leaderId: 1,
    replicas: [1],
    inSyncReplicas: [1],
  });
});

test('SASL connections authenticate before requesting flexible API versions', async (t) => {
  const connections = [];
  const versions = [
    { apiKey: 3, minVersion: 0, maxVersion: 0 },
    { apiKey: 17, minVersion: 0, maxVersion: 1 },
    { apiKey: 18, minVersion: 0, maxVersion: 3 },
    { apiKey: 36, minVersion: 0, maxVersion: 0 },
  ];
  let port = 0;
  const server = createServer((socket) => {
    const requests = [];
    connections.push(requests);
    const frames = new KafkaFrameDecoder();
    let authenticated = false;
    socket.on('data', (chunk) => {
      for (const frame of frames.push(chunk)) {
        const request = new KafkaDecoder(frame);
        const apiKey = request.readInt16();
        const apiVersion = request.readInt16();
        const correlationId = request.readInt32();
        request.readNullableString();
        if (requestHeaderVersionForApi(apiKey, apiVersion) > 1) {
          request.readTaggedFields();
        }
        requests.push([apiKey, apiVersion]);
        if (!authenticated && apiKey === 18 && (apiVersion !== 0 || requests.length !== 1)) {
          socket.destroy();
          continue;
        }
        if (apiKey === 18) {
          socket.write(encodeFrame(apiVersionsResponse(correlationId, apiVersion, 0, versions)));
          continue;
        }
        let body;
        if (apiKey === 17) {
          assert.equal(decodeSaslHandshakeRequest(apiVersion, request.readRawBytes(request.remaining)), 'PLAIN');
          body = encodeSaslHandshakeResponse(apiVersion, { errorCode: 0, mechanisms: ['PLAIN'] });
        } else if (apiKey === 36) {
          assert.equal(Buffer.from(decodeSaslAuthenticateRequest(apiVersion, request.readRawBytes(request.remaining))).toString(),
            '\0user\0password');
          authenticated = true;
          body = encodeSaslAuthenticateResponse(apiVersion, {
            errorCode: 0, errorMessage: null, authBytes: new Uint8Array(),
          });
        } else if (apiKey === 3 && authenticated) {
          socket.write(encodeFrame(metadataResponse(correlationId, port)));
          continue;
        } else {
          socket.destroy();
          continue;
        }
        socket.write(encodeFrame(new KafkaEncoder().writeInt32(correlationId).writeRawBytes(body).toUint8Array()));
      }
    });
  });
  port = await listen(server);
  const address = `127.0.0.1:${port}`;
  const client = new KafkaClient({
    brokers: [address], controllers: [address], requestTimeoutMs: 1_000, metadataRefreshIntervalMs: 0,
    sasl: { mechanism: 'plain', username: 'user', password: 'password' },
  });
  t.after(async () => {
    await client.disconnect();
    await closeServer(server);
  });

  await client.connect();
  await client.connectionForBroker({ nodeId: 2, host: '127.0.0.1', port });
  await client.connectionForControllerBootstrap();
  assert.deepEqual(connections, [
    [[18, 0], [17, 1], [36, 0], [3, 0], [18, 0], [18, 3]],
    [[18, 0], [17, 1], [36, 0], [18, 0], [18, 3]],
    [[18, 0], [17, 1], [36, 0], [18, 0], [18, 3]],
  ]);
});

test('client periodically refreshes full metadata and discovers new topics', async (t) => {
  const allTopics = ['events'];
  const fixture = metadataApiServer((correlationId, port, requestedTopics) => metadataResponse(
    correlationId,
    port,
    requestedTopics.length === 0 ? allTopics : requestedTopics,
  ));
  const port = await listen(fixture.server);
  fixture.setPort(port);
  const client = new KafkaClient({
    brokers: [`127.0.0.1:${port}`],
    requestTimeoutMs: 1_000,
    metadataRefreshIntervalMs: 20,
  });
  t.after(async () => {
    client.disconnect();
    await new Promise((resolve, reject) => fixture.server.close((error) => error ? reject(error) : resolve()));
  });

  await client.connect();
  allTopics.push('orders');
  const deadline = Date.now() + 1_000;
  while (!client.metadataSnapshot?.topics.some(({ name }) => name === 'orders')) {
    if (Date.now() >= deadline) {
      assert.fail('Periodic metadata refresh did not discover the new topic');
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.deepEqual(client.metadataSnapshot?.topics.map(({ name }) => name), ['events', 'orders']);
});

test('client reports one warning for each continuous metadata refresh failure period', async (t) => {
  const events = [];
  const client = new KafkaClient({
    brokers: ['127.0.0.1:9092'],
    metadataRefreshIntervalMs: 5,
    onLog: (event) => events.push(event),
  });
  const failure = new Error('broker unavailable');
  let refreshes = 0;
  let mode = 'failure';
  client.fetchMetadata = async () => {
    refreshes += 1;
    if (mode === 'failure') {
      throw failure;
    }
    return {};
  };
  t.after(() => client.disconnect());
  client.startMetadataRefreshTimer();

  const waitFor = async (condition) => {
    const deadline = Date.now() + 1_000;
    while (!condition()) {
      if (Date.now() >= deadline) {
        assert.fail('Timed out waiting for the metadata refresh state');
      }
      await new Promise((resolve) => setTimeout(resolve, 2));
    }
  };
  await waitFor(() => events.length === 1 && refreshes >= 1);
  await waitFor(() => refreshes >= 3);
  assert.equal(events.length, 1);
  assert.deepEqual(events[0], {
    level: 'warn',
    component: 'client',
    message: 'Kafka client metadata refresh failed; retries will continue',
    cause: failure,
  });

  mode = 'success';
  const refreshesBeforeRecovery = refreshes;
  await waitFor(() => refreshes > refreshesBeforeRecovery);
  await new Promise((resolve) => setImmediate(resolve));
  mode = 'failure';
  await waitFor(() => events.length === 2);
  assert.equal(events[1]?.cause, failure);
});

test('client refreshes metadata from a known broker after bootstrap becomes unavailable', async (t) => {
  let knownBrokerPort = 0;
  const knownBroker = metadataApiServer((correlationId, port, requestedTopics) => metadataResponse(
    correlationId,
    port,
    requestedTopics.length === 0 ? ['events', 'orders'] : requestedTopics,
    [{ nodeId: 2, host: '127.0.0.1', port: knownBrokerPort }],
  ));
  knownBrokerPort = await listen(knownBroker.server);
  knownBroker.setPort(knownBrokerPort);

  const bootstrap = metadataApiServer((correlationId, port, requestedTopics) => metadataResponse(
    correlationId,
    port,
    requestedTopics.length === 0 ? ['events'] : requestedTopics,
    [{ nodeId: 2, host: '127.0.0.1', port: knownBrokerPort }],
  ));
  const bootstrapPort = await listen(bootstrap.server);
  bootstrap.setPort(bootstrapPort);
  const client = new KafkaClient({
    brokers: [`127.0.0.1:${bootstrapPort}`],
    requestTimeoutMs: 1_000,
    connectionTimeoutMs: 100,
    metadataRefreshIntervalMs: 0,
  });
  t.after(async () => {
    client.disconnect();
    await Promise.all([closeServer(bootstrap.server), closeServer(knownBroker.server)]);
  });

  await client.connect();
  assert.equal(client.metadataSnapshot?.brokers[0]?.nodeId, 2);
  for (const socket of bootstrap.sockets) {
    socket.destroy();
  }
  await closeServer(bootstrap.server);

  const metadata = await client.fetchMetadata();

  assert.deepEqual(metadata.topics.map(({ name }) => name), ['events', 'orders']);
  assert.equal(client.connected, true);
});

test('metadata requests fail when connection setup completes without a bootstrap socket', async (t) => {
  const client = new KafkaClient({ brokers: ['127.0.0.1:9092'] });
  t.after(() => client.disconnect());
  client.connect = async () => {};
  await assert.rejects(client.fetchMetadata(), /bootstrap connection is unavailable/u);
});

test('metadata fallback shares its timeout across broker attempts', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], metadataRefreshIntervalMs: 0 });
  t.after(() => client.disconnect());
  const brokers = [1, 2].map((nodeId) => ({ nodeId, host: `broker-${nodeId}`, port: 9092 }));
  client.metadataValue = { brokers, topics: [] };
  client.apiVersionList = [{ apiKey: 3, minVersion: 0, maxVersion: 0 }];
  client.connectInternal = async () => {};
  const stalled = (signal) => new Promise((_, reject) => {
    const timer = setTimeout(() => reject(new KafkaTransportError('request stalled')), 1_000);
    signal?.addEventListener('abort', () => {
      clearTimeout(timer);
      reject(signal.reason);
    }, { once: true });
  });
  client.connection = { request: ({ signal }) => stalled(signal), close() {} };
  const attempts = [];
  client.requestToBrokerWithVersion = async (broker, _apiKey, _versions, _body, _response, options) => {
    attempts.push({ broker: broker.nodeId, timeoutMs: options.timeoutMs });
    if (broker.nodeId === 1) {
      return stalled(options.signal);
    }
    return { apiVersion: 0, response: { body: metadataResponse(0, 9092, ['events'], brokers).subarray(4) } };
  };

  const metadata = await client.fetchMetadata(['events'], 600);
  assert.equal(metadata.topics[0]?.name, 'events');
  assert.deepEqual(attempts.map(({ broker }) => broker), [1, 2]);
  assert.ok(attempts.every(({ timeoutMs }) => timeoutMs > 0 && timeoutMs < 600));
});

test('a timed-out metadata response cannot replace the current snapshot later', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], metadataRefreshIntervalMs: 0 });
  t.after(() => client.disconnect());
  const brokers = [{ nodeId: 1, host: 'broker-a', port: 9092 }];
  const snapshot = { brokers, topics: [] };
  client.metadataValue = snapshot;
  client.apiVersionList = [{ apiKey: 3, minVersion: 0, maxVersion: 0 }];
  client.connectInternal = async () => {};
  let finish;
  client.connection = { request: () => new Promise((resolve) => { finish = resolve; }), close() {} };
  client.requestToBrokerWithVersion = async () => { throw new KafkaTransportError('broker unavailable'); };

  await assert.rejects(client.fetchMetadata(['events'], 80));
  finish({ body: metadataResponse(0, 9092, ['events'], brokers).subarray(4) });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(client.metadataSnapshot, snapshot);
});

test('a late request failure does not evict a replacement broker connection', async () => {
  for (const connectionScope of [undefined, {}]) {
    const client = new KafkaClient({ brokers: ['127.0.0.1:9092'] });
    const broker = { nodeId: 1, host: '127.0.0.1', port: 9092 };
    const connections = connectionScope ? new Map() : client.nodeConnections;
    if (connectionScope) {client.scopedNodeConnections.set(connectionScope, connections);}
    const replacement = { connection: { connected: true, close() {} } };
    const failure = new KafkaTransportError('old socket closed');
    client.connect = async () => {};
    client.connectionForBroker = async () => ({
      apiVersions: [{ apiKey: 3, minVersion: 0, maxVersion: 0 }],
      connection: {
        connected: false,
        async request() {
          connections.set(broker.nodeId, replacement);
          throw failure;
        },
      },
    });
    await assert.rejects(client.requestBrokerWithVersion(
      broker, 3, { minimum: 0, maximum: 0 }, () => new Uint8Array(), { connectionScope },
    ), (cause) => cause === failure);
    assert.equal(connections.get(broker.nodeId), replacement);
    client.disconnect();
  }
});

test('reconnecting bootstrap keeps an existing broker socket tracked until disconnect', async (t) => {
  const fixture = metadataApiServer((id, port) => metadataResponse(id, port));
  const port = await listen(fixture.server);
  fixture.setPort(port);
  const client = new KafkaClient({ brokers: [`127.0.0.1:${port}`], metadataRefreshIntervalMs: 0 });
  t.after(async () => {
    client.disconnect();
    for (const socket of fixture.sockets) {socket.destroy();}
    await closeServer(fixture.server);
  });

  // A metadata fallback already opened this broker before bootstrap reconnected.
  const broker = { nodeId: 1, host: '127.0.0.1', port };
  const existing = await client.connectionForBroker(broker);
  await client.connect();
  assert.equal(existing.connection.connected, true);
  client.disconnect();
  assert.equal(existing.connection.connected, false);
});

test('broker connection setup replaces stale sockets and reuses an in-flight connection', async (t) => {
  const fixture = apiVersionsServer([
    { apiKey: 3, minVersion: 0, maxVersion: 0 },
    { apiKey: 18, minVersion: 0, maxVersion: 0 },
  ]);
  const port = await listen(fixture.server);
  const client = new KafkaClient({
    brokers: [`127.0.0.1:${port}`],
    requestTimeoutMs: 2_000,
  });
  t.after(async () => {
    await client.disconnect();
    await new Promise((resolve, reject) => fixture.server.close((error) => error ? reject(error) : resolve()));
  });

  const broker = { nodeId: 2, host: '127.0.0.1', port };
  const first = await client.connectionForBroker(broker);
  assert.equal(first.connection.connected, true);
  assert.equal(first.apiVersions.find(({ apiKey }) => apiKey === 18)?.maxVersion, 0);
  first.connection.close();

  const second = await client.connectionForBroker(broker);
  assert.notEqual(second.connection, first.connection);
  assert.equal(fixture.connections, 2);
  const pendingBroker = { ...broker, nodeId: 3 };
  client.pendingNodeConnections.set(pendingBroker.nodeId, Promise.resolve(second));
  assert.equal(await client.connectionForBroker(pendingBroker), second);
  client.pendingNodeConnections.delete(pendingBroker.nodeId);

  await client.disconnect();
  await assert.rejects(client.connectionForBroker(broker), /client is closed/u);
});

test('bootstrap retries brokers and falls back to legacy versions when the flexible request fails', async (t) => {
  const unavailableServer = createServer();
  const unavailablePort = await listen(unavailableServer);
  await new Promise((resolve, reject) => unavailableServer.close((error) => error ? reject(error) : resolve()));
  const server = createServer((socket) => {
    const frames = new KafkaFrameDecoder();
    socket.on('data', (chunk) => {
      for (const frame of frames.push(chunk)) {
        const request = new KafkaDecoder(frame);
        const apiKey = request.readInt16();
        const apiVersion = request.readInt16();
        const correlationId = request.readInt32();
        const headerVersion = requestHeaderVersionForApi(apiKey, apiVersion);
        if (headerVersion === 1) {
          request.readNullableString();
        } else {
          request.readNullableString();
          request.readTaggedFields();
        }
        if (apiKey === 18) {
          if (apiVersion === 0) {
            request.expectEnd('ApiVersions request');
            socket.write(encodeFrame(apiVersionsResponse(correlationId, 0)));
          } else {
            assert.equal(apiVersion, 3);
            request.readCompactString();
            request.readCompactString();
            request.readTaggedFields();
            socket.write(encodeFrame(apiVersionsResponse(correlationId, 3, 42)));
          }
        } else if (apiKey === 3) {
          assert.equal(apiVersion, 0);
          request.readArray((input) => input.readString());
          request.expectEnd('Metadata request');
          socket.write(encodeFrame(metadataResponse(correlationId, port)));
        } else {
          throw new Error(`Unexpected Kafka API key: ${apiKey}`);
        }
      }
    });
  });
  const port = await listen(server);
  const client = new KafkaClient({
    brokers: [`127.0.0.1:${unavailablePort}`, `127.0.0.1:${port}`],
    requestTimeoutMs: 2_000,
  });
  t.after(() => {
    client.disconnect();
    server.close();
  });

  await client.connect();
  assert.equal(client.connected, true);
  assert.equal(client.apiVersions.find(({ apiKey }) => apiKey === 18)?.maxVersion, 5);
  assert.equal(client.metadataSnapshot?.brokers[0]?.port, port);
});

test('bootstrap reports a flexible ApiVersions failure after the broker closes the socket', async (t) => {
  const server = createServer((socket) => {
    const frames = new KafkaFrameDecoder();
    socket.on('data', (chunk) => {
      for (const frame of frames.push(chunk)) {
        const request = new KafkaDecoder(frame);
        const apiKey = request.readInt16();
        const apiVersion = request.readInt16();
        const correlationId = request.readInt32();
        const headerVersion = requestHeaderVersionForApi(apiKey, apiVersion);
        if (headerVersion === 1) {
          request.readNullableString();
        } else {
          request.readNullableString();
          request.readTaggedFields();
        }
        assert.equal(apiKey, 18);
        if (apiVersion === 0) {
          request.expectEnd('ApiVersions request');
          const versions = [
            { apiKey: 3, minVersion: 0, maxVersion: 0 },
            { apiKey: 18, minVersion: 0, maxVersion: 3 },
          ];
          socket.write(encodeFrame(apiVersionsResponse(correlationId, 0, 0, versions)));
        } else {
          assert.equal(apiVersion, 3);
          socket.destroy();
        }
      }
    });
  });
  const port = await listen(server);
  const client = new KafkaClient({
    brokers: [`127.0.0.1:${port}`],
    requestTimeoutMs: 1_000,
  });
  t.after(() => {
    client.disconnect();
    server.close();
  });

  await assert.rejects(client.connect(), AggregateError);
  assert.equal(client.connected, false);
});

test('controller bootstrap retries endpoints, coalesces concurrent opens, and reconnects stale connections', async (t) => {
  const unavailableServer = createServer();
  const unavailablePort = await listen(unavailableServer);
  await new Promise((resolve, reject) => unavailableServer.close((error) => error ? reject(error) : resolve()));

  const incompatible = apiVersionsServer([{ apiKey: 3, minVersion: 0, maxVersion: 0 }]);
  const incompatiblePort = await listen(incompatible.server);
  const compatible = apiVersionsServer([{ apiKey: 18, minVersion: 0, maxVersion: 0 }]);
  const compatiblePort = await listen(compatible.server);
  const client = new KafkaClient({
    brokers: [],
    controllers: [
      `127.0.0.1:${unavailablePort}`,
      `127.0.0.1:${incompatiblePort}`,
      `127.0.0.1:${compatiblePort}`,
    ],
    connectionTimeoutMs: 500,
    requestTimeoutMs: 500,
  });
  t.after(() => {
    client.disconnect();
    incompatible.server.close();
    compatible.server.close();
  });

  const [first, concurrent] = await Promise.all([
    client.connectionForControllerBootstrap(),
    client.connectionForControllerBootstrap(),
  ]);
  assert.equal(first, concurrent);
  assert.equal(incompatible.connections, 1);
  assert.equal(compatible.connections, 1);
  assert.equal(await client.connectionForControllerBootstrap(), first);

  first.connection.close();
  const reopened = await client.connectionForControllerBootstrap();
  assert.notEqual(reopened, first);
  assert.equal(compatible.connections, 2);

  client.disconnect();
  await assert.rejects(client.connectionForControllerBootstrap(), /client is closed/u);

  const noControllers = new KafkaClient({ brokers: ['127.0.0.1:9092'] });
  t.after(() => noControllers.disconnect());
  await assert.rejects(noControllers.connectionForControllerBootstrap(), /Controller bootstrap addresses are required/u);
});

test('bootstrap addresses accept hostnames, IPv4, and bracketed IPv6', () => {
  assert.deepEqual(parseBrokerAddress('broker.example:9092'), {
    host: 'broker.example',
    port: 9092,
  });
  assert.deepEqual(parseBrokerAddress('127.0.0.1:9093'), {
    host: '127.0.0.1',
    port: 9093,
  });
  assert.deepEqual(parseBrokerAddress('[::1]:9094'), {
    host: '::1',
    port: 9094,
  });
  assert.throws(() => parseBrokerAddress('broker.example'), /Invalid Kafka bootstrap port/u);
  assert.throws(() => parseBrokerAddress('::1:9092'), /Invalid Kafka bootstrap address/u);
});

test('client reports failed bootstrap routes and missing broker responses', async (t) => {
  const broker = { nodeId: 1, host: '127.0.0.1', port: 9092 };
  const unavailableServer = createServer();
  const unavailablePort = await listen(unavailableServer);
  await new Promise((resolve, reject) => unavailableServer.close((error) => error ? reject(error) : resolve()));
  const unavailable = new KafkaClient({
    brokers: [`127.0.0.1:${unavailablePort}`],
    connectionTimeoutMs: 100,
    requestTimeoutMs: 100,
  });
  t.after(() => unavailable.disconnect());
  await assert.rejects(unavailable.connect(), AggregateError);

  const controllerOnly = new KafkaClient({ controllers: ['127.0.0.1:9093'] });
  t.after(() => controllerOnly.disconnect());
  await assert.rejects(controllerOnly.connect(), /broker bootstrap addresses are required/u);

  const withoutConnection = new KafkaClient({ brokers: ['127.0.0.1:9092'] });
  withoutConnection.connect = async () => {};
  await assert.rejects(withoutConnection.requestBootstrapBroker(3, { minimum: 0, maximum: 0 }, new Uint8Array()),
    KafkaTransportError);
  withoutConnection.requestToBroker = async () => undefined;
  await assert.rejects(withoutConnection.requestBroker(broker, 3, { minimum: 0, maximum: 0 }, new Uint8Array()),
    KafkaProtocolError);

  const lostBrokerConnection = new KafkaClient({ brokers: ['127.0.0.1:9092'] });
  lostBrokerConnection.connect = async () => {};
  const failedBroker = {
    apiVersions: [{ apiKey: 55, minVersion: 0, maxVersion: 0 }],
    connection: { connected: false, async request() { throw new Error('connection closed'); } },
  };
  lostBrokerConnection.connectionForBroker = async () => failedBroker;
  lostBrokerConnection.nodeConnections.set(broker.nodeId, failedBroker);
  await assert.rejects(lostBrokerConnection.requestBrokerWithVersion(broker, 55, { minimum: 0, maximum: 0 }, () => new Uint8Array()),
    /connection closed/u);
  assert.equal(lostBrokerConnection.nodeConnections.has(broker.nodeId), false);
});

test('bootstrap stops when the client closes or the deadline passes during address resolution', async (t) => {
  for (const scenario of ['closed', 'deadline']) {
    await t.test(scenario, async (subtest) => {
      let now = Date.now();
      subtest.mock.method(Date, 'now', () => now);
      const client = new KafkaClient({ brokers: ['127.0.0.1:9092'], metadataRefreshIntervalMs: 0 });
      subtest.after(() => client.disconnect());
      client.resolveBootstrapTargets = async () => {
        if (scenario === 'closed') {client.disconnect();}
        else {now += 1001;}
        return [{ bootstrapAddress: { host: '127.0.0.1', port: 9092 }, connectHost: '127.0.0.1' }];
      };
      await assert.rejects(client.connectInternal(now + 1000), (error) => scenario === 'closed'
        ? error instanceof KafkaTransportError && /closed during connection setup/u.test(error.message)
        : error instanceof AggregateError && /deadline expired/u.test(error.errors[0]?.message));
      assert.equal(client.connected, false);
    });
  }
});

test('bootstrap discards a completed handshake after close or delivery deadline', async (t) => {
  for (const scenario of ['closed', 'deadline']) {
    await t.test(scenario, async (subtest) => {
      const fixture = metadataApiServer((correlationId, port, topics) => metadataResponse(correlationId, port, topics));
      const port = await listen(fixture.server);
      fixture.setPort(port);
      const client = new KafkaClient({ brokers: [`127.0.0.1:${port}`], bootstrapResolveTimeoutMs: 0,
        metadataRefreshIntervalMs: 0 });
      subtest.after(async () => {
        client.disconnect();
        await closeServer(fixture.server);
      });
      let now = Date.now();
      subtest.mock.method(Date, 'now', () => now);
      const request = KafkaConnection.prototype.request;
      subtest.mock.method(KafkaConnection.prototype, 'request', async function (options) {
        const response = await request.call(this, options);
        if (options.apiKey === 3) {
          if (scenario === 'closed') {client.disconnect();}
          else {now += 10_001;}
        }
        return response;
      });
      await assert.rejects(client.connectInternal(now + 10_000), (error) => scenario === 'closed'
        ? error instanceof KafkaTransportError && /closed during connection setup/u.test(error.message)
        : error instanceof AggregateError && /deadline expired/u.test(error.errors[0]?.message));
      assert.equal(client.connected, false);
      assert.equal(client.metadataSnapshot, undefined);
    });
  }
});

test('broker requests preserve cancellation and distinguish connection failures', async (t) => {
  const client = new KafkaClient({ brokers: ['localhost:9092'], metadataRefreshIntervalMs: 0 });
  t.after(() => client.disconnect());
  const broker = { nodeId: 2, host: 'localhost', port: 9093 };
  const request = (signal) => client.requestToBrokerWithVersion(broker, 3, { minimum: 0, maximum: 1 },
    () => new Uint8Array(), true, signal ? { signal } : {});
  const cancellation = new AbortController();
  const cancelled = new Error('request cancelled');
  let release;
  client.connectionForBroker = () => new Promise((resolve) => {release = resolve;});
  const pending = request(cancellation.signal);
  cancellation.abort(cancelled);
  await assert.rejects(pending, (error) => error === cancelled);
  release({});

  const unavailable = new KafkaTransportError('connection lost');
  client.connectionForBroker = async () => {throw unavailable;};
  await assert.rejects(request(), (error) => error instanceof KafkaBrokerConnectionError &&
    error.brokerId === broker.nodeId && error.cause === unavailable);
  const invalid = new KafkaProtocolError('invalid broker response');
  client.connectionForBroker = async () => {throw invalid;};
  await assert.rejects(request(), (error) => error === invalid);
});
