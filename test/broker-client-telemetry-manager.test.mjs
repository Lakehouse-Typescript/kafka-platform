import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClientTelemetryManager } from '../dist/broker/client-telemetry-manager.js';
import { throttlingQuotaExceeded } from '../dist/protocol/error-codes.js';

function instanceId(index) {
  const bytes = Buffer.alloc(16);
  bytes.writeUInt32BE(index, 12);
  return bytes.toString('base64url');
}

function context(connectionId) {
  return { clientInstanceId: '', clientId: 'producer', clientSoftwareName: null,
    clientSoftwareVersion: null, clientAddress: null, clientPort: null, connectionId };
}

test('telemetry reconnects retain their state when the old connection closes', (t) => {
  t.mock.method(Date, 'now', () => 1_000_000);
  const manager = new KafkaClientTelemetryManager();
  const request = { clientInstanceId: instanceId(1) };
  const first = manager.getSubscriptions(request, context('old'));
  assert.equal(first.errorCode, 0);
  assert.equal(manager.getSubscriptions(request, context('new')).errorCode, throttlingQuotaExceeded);
  manager.onDisconnect('old');
  assert.equal(manager.getSubscriptions(request, context('new')).errorCode, throttlingQuotaExceeded);
  manager.onDisconnect('new');
  assert.equal(manager.getSubscriptions(request, context('next')).errorCode, 0);
});

test('telemetry evicts the least recently used client at the cache limit', (t) => {
  t.mock.method(Date, 'now', () => 1_000_000);
  const manager = new KafkaClientTelemetryManager();
  const client = context('shared');
  const get = (index) => manager.getSubscriptions({ clientInstanceId: instanceId(index) }, client).errorCode;
  for (let index = 1; index <= 16_384; index += 1) {assert.equal(get(index), 0);}
  assert.equal(get(1), throttlingQuotaExceeded);
  assert.equal(get(16_385), 0);
  assert.equal(get(1), throttlingQuotaExceeded);
  assert.equal(get(2), 0);
  manager.onDisconnect('shared');
  assert.equal(get(1), 0);
});
