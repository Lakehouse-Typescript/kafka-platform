import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaBrokerError, KafkaTransportError } from '../dist/errors.js';
import { KafkaConnection } from '../dist/network/kafka-connection.js';
import { KafkaEncoder } from '../dist/protocol/codec.js';
import { rebootstrapRequired } from '../dist/protocol/error-codes.js';

const oldBroker = { nodeId: 1, host: 'localhost', port: 9092 };
const newBroker = { ...oldBroker, port: 9093 };
const versions = [{ apiKey: 18, minVersion: 0, maxVersion: 3 }];

function mockConnections(t, onRequest = () => {}) {
  const opened = [];
  const closed = [];
  t.mock.method(KafkaConnection.prototype, 'connect', async function () {
    this.state = 'connected';
    opened.push(this);
  });
  t.mock.method(KafkaConnection.prototype, 'close', function () {
    this.state = 'closed';
    closed.push(this);
  });
  t.mock.method(KafkaConnection.prototype, 'request', async function ({ apiVersion }) {
    onRequest(this);
    const writeVersion = (version, output) => {
      output.writeInt16(version.apiKey).writeInt16(version.minVersion).writeInt16(version.maxVersion);
      if (apiVersion >= 3) {output.writeTaggedFields();}
    };
    const encoder = new KafkaEncoder().writeInt16(apiVersion >= 3 && this.options.port === oldBroker.port
      ? rebootstrapRequired : 0);
    if (apiVersion === 0) {encoder.writeArray(versions, writeVersion);}
    else {encoder.writeCompactArray(versions, writeVersion).writeInt32(0).writeTaggedFields();}
    return { body: encoder.toUint8Array() };
  });
  return { opened, closed };
}

function clientFor(t) {
  const client = new KafkaClient({ brokers: ['localhost:9092'], metadataRefreshIntervalMs: 0 });
  t.after(() => client.disconnect());
  client.metadataValue = { brokers: [oldBroker], topics: [] };
  return client;
}

test('rebootstrap refreshes the broker route and preserves the requesting consumer scope', async (t) => {
  const { opened, closed } = mockConnections(t);
  const client = clientFor(t);
  const scope = {};
  const otherScope = {};
  const shared = { close() {throw new Error('bootstrap connection should be preserved');} };
  const stale = { count: 0, close() {this.count += 1;} };
  const scoped = { count: 0, close() {this.count += 1;} };
  const opening = { count: 0, close() {this.count += 1;} };
  client.connection = shared;
  client.nodeConnections.set(2, { connection: stale });
  client.nodeConnections.set(3, { connection: shared });
  client.scopedNodeConnections.set(otherScope, new Map([[2, { connection: scoped }]]));
  client.openingNodeConnections.add(opening);
  let refreshes = 0;
  client.fetchMetadata = async () => {
    refreshes += 1;
    assert.equal(client.metadataValue, undefined);
    return client.metadataValue = { brokers: [newBroker], topics: [] };
  };
  const connection = await client.connectionForBroker(oldBroker, scope);
  assert.equal(connection.connection, opened[1]);
  assert.deepEqual(opened.map(({ options }) => options.port), [9092, 9093]);
  assert.ok(closed.includes(opened[0]));
  assert.deepEqual([stale.count, scoped.count, opening.count, refreshes], [1, 1, 1, 1]);
  assert.equal(client.scopedNodeConnections.get(scope).get(1), connection);
  assert.equal(client.scopedNodeConnections.has(otherScope), false);
  client.connection = undefined;
  client.openingNodeConnections.delete(opening);
});

test('rebootstrap stops before refreshing when the requesting consumer closes', async (t) => {
  const client = clientFor(t);
  const scope = {};
  const { opened, closed } = mockConnections(t, (connection) => {
    if (connection.options.port === oldBroker.port) {client.scopedNodeConnections.delete(scope);}
  });
  let refreshes = 0;
  client.fetchMetadata = async () => {refreshes += 1; return { brokers: [newBroker], topics: [] };};
  await assert.rejects(client.connectionForBroker(oldBroker, scope),
    (error) => error instanceof KafkaTransportError && /consumer closed while rebootstrap/u.test(error.message));
  assert.equal(refreshes, 0);
  assert.equal(opened.length, 1);
  assert.ok(closed.includes(opened[0]));
});

test('rebootstrap stops when the broker disappears or the consumer closes', async (t) => {
  mockConnections(t);
  for (const scenario of ['missing', 'closed', 'disabled']) {
    const client = clientFor(t);
    const scope = {};
    let refreshes = 0;
    client.fetchMetadata = async () => {
      refreshes += 1;
      if (scenario === 'closed') {client.scopedNodeConnections.delete(scope);}
      return { brokers: scenario === 'missing' ? [] : [newBroker], topics: [] };
    };
    await assert.rejects(client.connectionForBroker(oldBroker, scope, 1000, scenario !== 'disabled'),
      (error) => scenario === 'closed'
        ? error instanceof KafkaTransportError && /consumer closed/u.test(error.message)
        : error instanceof KafkaBrokerError && error.errorCode === rebootstrapRequired);
    assert.equal(refreshes, scenario === 'disabled' ? 0 : 1);
  }
});
