import assert from 'node:assert/strict';
import dns from 'node:dns/promises';
import { syncBuiltinESMExports } from 'node:module';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaBootstrapResolutionError, KafkaTransportError } from '../dist/errors.js';

function mockLookup(t, lookup) {
  const original = dns.lookup;
  dns.lookup = lookup;
  syncBuiltinESMExports();
  t.after(() => {dns.lookup = original; syncBuiltinESMExports();});
}

function clientFor(t, options) {
  const client = new KafkaClient({ brokers: ['broker.example:9092'], bootstrapResolveTimeoutMs: 500, ...options });
  t.after(() => client.disconnect());
  return client;
}

test('bootstrap resolution retries DNS and preserves TLS server names', async (t) => {
  let attempts = 0;
  mockLookup(t, async (host, options) => {
    assert.deepEqual(options, { all: true, verbatim: true });
    if (++attempts <= 2) {throw new Error('temporary DNS failure');}
    return host === 'broker.example' ? [{ address: '127.0.0.1', family: 4 }, { address: '::1', family: 6 }]
      : [{ address: host, family: 4 }];
  });
  const client = clientFor(t, { brokers: ['broker.example:9092', '127.0.0.2:9093'] });
  const targets = [];
  client.connectToBootstrapTarget = async (target) => {
    targets.push(target);
    return { connected: true };
  };
  await client.connect();
  assert.ok(attempts >= 3);
  assert.ok(targets[0].connectHost);
  const resolved = await client.resolveBootstrapTargets([
    { host: 'broker.example', port: 9092 }, { host: '127.0.0.2', port: 9093 },
  ]);
  assert.deepEqual(resolved.map(({ connectHost, tlsServername }) => [connectHost, tlsServername]), [
    ['127.0.0.1', 'broker.example'], ['::1', 'broker.example'], ['127.0.0.2', undefined],
  ]);
});

test('bootstrap resolution reports and retains failures', async (t) => {
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  mockLookup(t, async () => {now += 31; throw new Error('DNS unavailable');});
  const logs = [];
  const client = clientFor(t, { bootstrapResolveTimeoutMs: 30, onLog: (entry) => logs.push(entry) });
  let failure;
  await assert.rejects(client.connect(), (error) => {
    failure = error;
    return error instanceof KafkaBootstrapResolutionError && error.cause instanceof AggregateError;
  });
  await assert.rejects(client.connect(), (error) => error === failure);
  assert.ok(logs.some(({ cause }) => cause === failure));
});

test('bootstrap resolution rejects addresses received after its deadline', async (t) => {
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  mockLookup(t, async () => {
    now += 31;
    return [{ address: '127.0.0.1', family: 4 }];
  });
  const client = clientFor(t, { bootstrapResolveTimeoutMs: 30 });
  await assert.rejects(client.connect(), (error) => error instanceof KafkaBootstrapResolutionError &&
    error.cause instanceof KafkaTransportError);
});

test('disconnect cancels pending bootstrap resolution', async (t) => {
  mockLookup(t, () => new Promise(() => {}));
  const client = clientFor(t);
  const connecting = client.connect();
  client.disconnect();
  await assert.rejects(connecting, KafkaTransportError);
});

test('the delivery deadline bounds bootstrap DNS resolution', async (t) => {
  mockLookup(t, () => new Promise(() => {}));
  const client = clientFor(t);
  await assert.rejects(client.connectInternal(Date.now() + 20),
    (error) => error instanceof KafkaTransportError && /deadline/u.test(error.message));
});
