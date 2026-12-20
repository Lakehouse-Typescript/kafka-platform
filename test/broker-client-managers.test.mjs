import assert from 'node:assert/strict';
import { lookup } from 'node:dns/promises';
import test from 'node:test';
import {
  KafkaClientQuotaManager,
} from '../dist/broker/client-quota-manager.js';
import {
  KafkaClientTelemetryManager,
  validateKafkaClientMetricsSubscription,
} from '../dist/broker/client-telemetry-manager.js';

const zeroId = 'AAAAAAAAAAAAAAAAAAAAAA';
const clientId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const context = {
  clientInstanceId: clientId,
  clientId: 'orders-producer',
  clientSoftwareName: 'client-app',
  clientSoftwareVersion: '1.2.3',
  clientAddress: '192.0.2.10',
  clientPort: 12345,
  connectionId: 'connection-a',
};

function quota(key, value, entity) {
  return { type: 'client-quota', key, value, entity, remove: false };
}

function userClient(user, client) {
  return [
    { entityType: 'user', entityName: user },
    { entityType: 'client-id', entityName: client },
  ];
}

function subscription(name, configs) {
  return { name, configs: new Map(Object.entries(configs)) };
}

function getRequest(id = clientId) {
  return { clientInstanceId: id };
}

function pushRequest(id, subscriptionId, overrides = {}) {
  return {
    clientInstanceId: id,
    subscriptionId,
    terminating: false,
    compressionType: 0,
    metrics: Uint8Array.of(1),
    ...overrides,
  };
}

async function withClock(start, callback) {
  const original = Date.now;
  let now = start;
  Date.now = () => now;
  try {
    return await callback((value) => { now = value; });
  } finally {
    Date.now = original;
  }
}

test('client quota manager applies principal, client, byte, and processing-time quotas', () => {
  const records = [
    quota('producer_byte_rate', 10, userClient('user03', 'producer')),
    quota('consumer_byte_rate', 5, [{ entityType: 'user', entityName: 'user03' }]),
    quota('request_percentage', 10, [{ entityType: 'user', entityName: null }]),
  ];
  const manager = new KafkaClientQuotaManager(() => records);
  assert.equal(manager.recordProducerBytes('User:user03', 'producer', 100), 0);
  assert.equal(manager.recordProducerBytes('User:user03', 'producer', 20), 2000);
  assert.equal(manager.recordConsumerBytes('user03', 'consumer', 100), 10000);
  assert.equal(manager.recordConsumerBytes('User:user03', null, -1), 0);
  assert.equal(manager.recordConsumerBytes('User:user03', null, Number.NaN), 0);
  assert.equal(manager.recordRequestTime('User:user06', 'client', 1000), 0);
  assert.equal(manager.recordRequestTime('User:user03', null, 1200), 12000);
  assert.equal(manager.recordRequestTime('User:user03', null, Number.POSITIVE_INFINITY), 0);
  assert.equal(manager.recordRequestTime('User:user03', null, -1), 0);
  const zeroByteQuota = new KafkaClientQuotaManager(() => [
    quota('producer_byte_rate', 0, [{ entityType: 'user', entityName: 'blocked' }]),
  ]);
  assert.equal(zeroByteQuota.recordProducerBytes('blocked', null, 1), 0x7fff_ffff);
});

test('client quota manager resolves entity precedence and sliding windows', async () => {
  const candidates = [
    userClient('user03', 'client'),
    userClient('user03', null),
    [{ entityType: 'user', entityName: 'user03' }],
    [{ entityType: 'user', entityName: null }, { entityType: 'client-id', entityName: 'client' }],
    [{ entityType: 'user', entityName: null }, { entityType: 'client-id', entityName: null }],
    [{ entityType: 'user', entityName: null }],
    [{ entityType: 'client-id', entityName: 'client' }],
    [{ entityType: 'client-id', entityName: null }],
  ];
  for (const entity of candidates) {
    const manager = new KafkaClientQuotaManager(() => [quota('producer_byte_rate', 0.1, entity)]);
    assert.equal(manager.recordProducerBytes('User:user03', 'client', 10), 90000);
  }
  const noQuota = new KafkaClientQuotaManager(() => []);
  assert.equal(noQuota.recordProducerBytes('user03', null, 10), 0);
  assert.equal(noQuota.recordProducerBytes('user03', null, -1), 0);

  await withClock(1000, async (setNow) => {
    const manager = new KafkaClientQuotaManager(() => [
      quota('producer_byte_rate', 1, [{ entityType: 'user', entityName: 'user03' }]),
      quota('connection_creation_rate', 1, [{ entityType: 'ip', entityName: '192.0.2.10' }]),
      quota('connection_creation_rate', 1, [{ entityType: 'ip', entityName: null }]),
    ]);
    assert.equal(manager.recordProducerBytes('user03', null, 30), 20000);
    setNow(12_001);
    assert.equal(manager.recordProducerBytes('user03', null, 0), 0);
    assert.equal(await manager.recordConnectionCreation('::ffff:192.0.2.10'), true);
    assert.equal(await manager.recordConnectionCreation('192.0.2.10'), false);
    assert.equal(await manager.recordConnectionCreation('invalid-address'), true);
    setNow(13_002);
    assert.equal(await manager.recordConnectionCreation('192.0.2.10'), true);
    assert.equal(await manager.recordConnectionCreation('198.51.100.2'), true);
    assert.equal(await manager.recordConnectionCreation('198.51.100.2'), false);
  });
});

test('controller mutation quotas enforce burst, strict throttling, and refill', async () => {
  await withClock(1000, (setNow) => {
    const manager = new KafkaClientQuotaManager(() => [
      quota('controller_mutation_rate', 1, [{ entityType: 'user', entityName: 'user03' }]),
      quota('controller_mutation_rate', 0, [{ entityType: 'user', entityName: 'blocked' }]),
    ]);
    assert.deepEqual(manager.recordControllerMutation('user03', null, 0, true), { exceeded: false, throttleTimeMs: 0 });
    assert.deepEqual(manager.recordControllerMutation('user03', null, 1, true), { exceeded: false, throttleTimeMs: 0 });
    assert.deepEqual(manager.recordControllerMutation('user03', null, 9, true), { exceeded: false, throttleTimeMs: 0 });
    assert.deepEqual(manager.recordControllerMutation('user03', null, 1, true), { exceeded: false, throttleTimeMs: 1000 });
    assert.deepEqual(manager.recordControllerMutation('user03', null, 1, true), { exceeded: true, throttleTimeMs: 1000 });
    assert.deepEqual(manager.recordControllerMutation('user03', null, 1, false), { exceeded: false, throttleTimeMs: 2000 });
    setNow(5000);
    assert.deepEqual(manager.recordControllerMutation('user03', null, 1, true), { exceeded: false, throttleTimeMs: 0 });
    assert.deepEqual(manager.recordControllerMutation('blocked', null, 1, false), {
      exceeded: false, throttleTimeMs: 0x7fff_ffff,
    });
    assert.deepEqual(manager.recordControllerMutation('blocked', null, 1, true), {
      exceeded: true, throttleTimeMs: 0x7fff_ffff,
    });
    assert.deepEqual(manager.recordControllerMutation('nobody', null, 1, true), { exceeded: false, throttleTimeMs: 0 });
    assert.deepEqual(manager.recordControllerMutation('user03', null, Number.MAX_SAFE_INTEGER, true), {
      exceeded: false, throttleTimeMs: 0x7fff_ffff,
    });
  });
});

test('client quota manager resolves and expires DNS quotas and cleans stale rate windows', async () => {
  const localAddress = (await lookup('localhost', { all: true, verbatim: true }))[0]?.address;
  assert.ok(localAddress);
  await withClock(5_000_000, async (setNow) => {
    const manager = new KafkaClientQuotaManager(() => [
      quota('producer_byte_rate', 1, [{ entityType: 'user', entityName: 'user03' }]),
      quota('controller_mutation_rate', 1, [{ entityType: 'user', entityName: 'user03' }]),
      quota('connection_creation_rate', 1, [{ entityType: 'ip', entityName: 'localhost' }]),
    ]);
    assert.equal(manager.recordProducerBytes('user03', null, 10), 0);
    manager.recordControllerMutation('user03', null, 1, true);
    assert.equal(await manager.recordConnectionCreation(localAddress), true);
    assert.equal(await manager.recordConnectionCreation(localAddress), false);

    setNow(5_060_001);
    assert.equal(manager.recordProducerBytes('user03', null, 0), 0);
    assert.equal(await manager.recordConnectionCreation(localAddress), true);
  });

  const noIpQuota = new KafkaClientQuotaManager(() => []);
  assert.equal(await noIpQuota.recordConnectionCreation('127.0.0.1'), true);
  const zeroIpQuota = new KafkaClientQuotaManager(() => [
    quota('connection_creation_rate', 0, [{ entityType: 'ip', entityName: '127.0.0.1' }]),
  ]);
  assert.equal(await zeroIpQuota.recordConnectionCreation('127.0.0.1'), false);
  const unresolvedIpQuota = new KafkaClientQuotaManager(() => [
    quota('connection_creation_rate', 1, [{ entityType: 'ip', entityName: 'missing-host.invalid' }]),
  ]);
  assert.equal(await unresolvedIpQuota.recordConnectionCreation('127.0.0.1'), true);
  unresolvedIpQuota.adjustRateWindow('missing-rate-window', 0, -1);
});

test('telemetry subscriptions validate configs, filters, and instance identifiers', () => {
  assert.throws(() => new KafkaClientTelemetryManager({ maxBytes: 0 }), /positive INT32/);
  assert.throws(() => new KafkaClientTelemetryManager({ maxBytes: 0x8000_0000 }), /positive INT32/);
  const manager = new KafkaClientTelemetryManager();
  assert.equal(manager.enabled, false);
  assert.throws(() => validateKafkaClientMetricsSubscription(subscription('', {})), /name/);
  manager.updateSubscriptions([subscription('', {})]);
  for (const value of [
    subscription('unknown', { 'no.such.config': 'x' }),
    subscription('interval', { 'interval.ms': '1.5' }),
    subscription('too-low', { 'interval.ms': '99' }),
    subscription('too-high', { 'interval.ms': '3600001' }),
    subscription('missing-match-equals', { match: 'client_id' }),
    subscription('unsupported-match-field', { match: 'client-name=.*' }),
    subscription('bad-regex', { match: 'client_id=[' }),
  ]) {
    assert.throws(() => validateKafkaClientMetricsSubscription(value));
    assert.throws(() => manager.updateSubscriptions([value]));
  }
  for (const valid of [
    subscription('defaults', {}),
    subscription('all', { metrics: ' ' }),
    subscription('selection', { metrics: 'cpu, memory,', 'interval.ms': '100', match: 'client_id=orders-.*' }),
  ]) {
    assert.doesNotThrow(() => validateKafkaClientMetricsSubscription(valid));
  }
});

test('telemetry manager combines matching subscriptions and refreshes on updates', async () => {
  await withClock(1_000_000, async (setNow) => {
    const exported = [];
    const manager = new KafkaClientTelemetryManager({ exporter: (push) => exported.push(push), maxBytes: 20 });
    assert.equal(manager.enabled, true);
    manager.updateSubscriptions([
      subscription('primary', { metrics: 'cpu, memory, cpu', 'interval.ms': '200', match: 'client_id=orders-.*,client_source_port=12345' }),
      subscription('secondary', { metrics: 'disk,', 'interval.ms': '100', match: 'client_software_name=client-app' }),
      subscription('ignored', { metrics: 'ignored', match: 'client_software_version=2\\..*' }),
    ]);
    manager.updateSubscriptions([
      subscription('primary', { metrics: 'cpu, memory, cpu', 'interval.ms': '200', match: 'client_id=orders-.*,client_source_port=12345' }),
      subscription('secondary', { metrics: 'disk,', 'interval.ms': '100', match: 'client_software_name=client-app' }),
      subscription('ignored', { metrics: 'ignored', match: 'client_software_version=2\\..*' }),
    ]);
    const initial = manager.getSubscriptions(getRequest(), context);
    assert.deepEqual(initial.requestedMetrics, ['cpu', 'disk', 'memory']);
    assert.equal(initial.pushIntervalMs, 100);
    assert.equal(initial.telemetryMaxBytes, 20);
    assert.deepEqual(initial.acceptedCompressionTypes, [4, 3, 1, 2]);
    assert.equal(initial.deltaTemporality, true);
    assert.equal(manager.getSubscriptions(getRequest(), context).errorCode, 89);

    manager.updateSubscriptions([
      subscription('all', { metrics: '*', 'interval.ms': '500' }),
      subscription('later', { metrics: 'extra', 'interval.ms': '100' }),
    ]);
    setNow(1_000_200);
    const refreshed = manager.getSubscriptions(getRequest(), context);
    assert.deepEqual(refreshed.requestedMetrics, ['*']);
    assert.equal(refreshed.pushIntervalMs, 100);
    const unchangedVersion = manager.getSubscriptions(getRequest(), context);
    assert.equal(unchangedVersion.errorCode, 89);
    assert.equal(exported.length, 0);
  });
});

test('telemetry pushes report protocol errors, export metrics, and terminate instances', async () => {
  await withClock(2_000_000, async (setNow) => {
    const delivered = [];
    const manager = new KafkaClientTelemetryManager({
      maxBytes: 2,
      exporter: async (push) => delivered.push(push),
    });
    manager.updateSubscriptions([subscription('metrics', { metrics: 'cpu', 'interval.ms': '100' })]);
    assert.deepEqual(await manager.pushTelemetry(pushRequest(zeroId, 0), context), { throttleTimeMs: 0, errorCode: 42 });

    const get = manager.getSubscriptions(getRequest(), context);
    assert.equal((await manager.pushTelemetry(pushRequest(clientId, get.subscriptionId, { compressionType: 9 }), context)).errorCode, 76);
    assert.equal(manager.getSubscriptions(getRequest(), context).errorCode, 0);
    const current = manager.getSubscriptions(getRequest(), context);
    assert.equal((await manager.pushTelemetry(pushRequest(clientId, current.subscriptionId + 1, {
      terminating: true,
    }), context)).errorCode, 117);
    assert.equal(manager.getSubscriptions(getRequest(), context).errorCode, 0);

    const currentAfterGet = manager.getSubscriptions(getRequest(), context);
    assert.equal((await manager.pushTelemetry(pushRequest(clientId, currentAfterGet.subscriptionId, {
      terminating: true, compressionType: 4, metrics: Uint8Array.of(1, 2, 3),
    }), context)).errorCode, 118);
    setNow(2_000_100);
    const latest = manager.getSubscriptions(getRequest(), context);
    const pushed = await manager.pushTelemetry(pushRequest(clientId, latest.subscriptionId, {
      compressionType: 4, metrics: Uint8Array.of(7, 8),
    }), context);
    assert.deepEqual(pushed, { throttleTimeMs: 0, errorCode: 0 });
    assert.equal((await manager.pushTelemetry(pushRequest(clientId, latest.subscriptionId, {
      compressionType: 4, metrics: Uint8Array.of(8),
    }), context)).errorCode, 89);
    assert.equal(delivered.length, 1);
    assert.deepEqual(delivered[0].metrics, Uint8Array.of(7, 8));

    const terminate = await manager.pushTelemetry(pushRequest(clientId, latest.subscriptionId, {
      terminating: true, compressionType: 3,
    }), context);
    assert.equal(terminate.errorCode, 0);
    assert.equal((await manager.pushTelemetry(pushRequest(clientId, latest.subscriptionId), context)).errorCode, 42);
    setNow(2_000_201);
    assert.equal(manager.getSubscriptions(getRequest(), context).errorCode, 0);
  });
});

test('telemetry expires idle client instances while servicing active clients', async () => {
  await withClock(4_000_000, async (setNow) => {
    const manager = new KafkaClientTelemetryManager({ exporter: () => {} });
    const otherClientId = 'AgICAgICAgICAgICAgICAg';
    manager.updateSubscriptions([subscription('metrics', { metrics: 'cpu', 'interval.ms': '100' })]);
    assert.equal(manager.getSubscriptions(getRequest(), context).errorCode, 0);
    assert.equal(manager.getSubscriptions(getRequest(otherClientId), context).errorCode, 0);

    setNow(4_060_001);
    assert.equal(manager.getSubscriptions(getRequest(otherClientId), context).errorCode, 0);
    assert.equal(manager.getSubscriptions(getRequest(), context).errorCode, 0);
  });
});

test('telemetry manager handles exporter failures, UUID assignment, patterns, and disconnects', async () => {
  await withClock(3_000_000, async (setNow) => {
    const failing = new KafkaClientTelemetryManager({ exporter: () => { throw new Error('sink failed'); } });
    failing.updateSubscriptions([subscription('match', {
      metrics: 'bytes-in', 'interval.ms': '100',
      match: 'client_instance_id=.*,client_source_address=192\\.0\\.2\\.10',
    })]);
    const assigned = failing.getSubscriptions(getRequest(zeroId), context);
    assert.match(assigned.clientInstanceId, /^[A-Za-z0-9_-]{22}$/u);
    assert.deepEqual(assigned.requestedMetrics, ['bytes-in']);
    assert.equal((await failing.pushTelemetry(pushRequest(assigned.clientInstanceId, assigned.subscriptionId, {
      compressionType: 4,
    }), context)).errorCode, 87);

    const wrongMatch = new KafkaClientTelemetryManager();
    wrongMatch.updateSubscriptions([subscription('match', { metrics: 'secret', match: 'client_software_version=2\\..*' })]);
    const noMatch = wrongMatch.getSubscriptions(getRequest(), context);
    assert.deepEqual(noMatch.requestedMetrics, []);
    assert.equal(noMatch.pushIntervalMs, 300_000);

    const disconnectManager = new KafkaClientTelemetryManager({ exporter: () => {} });
    disconnectManager.updateSubscriptions([subscription('metrics', { metrics: 'cpu', 'interval.ms': '100' })]);
    const first = disconnectManager.getSubscriptions(getRequest(), context);
    disconnectManager.onDisconnect('connection-a');
    assert.equal((await disconnectManager.pushTelemetry(pushRequest(clientId, first.subscriptionId, {
      compressionType: 4,
    }), context)).errorCode, 0);
    disconnectManager.onDisconnect('some-other-connection');
    setNow(3_000_101);
    assert.equal(disconnectManager.getSubscriptions(getRequest(), context).errorCode, 0);
  });
});
