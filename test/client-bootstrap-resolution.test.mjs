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

test('a connection completed at the delivery deadline cannot send a record', async (t) => {
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const client = clientFor(t, { deliveryTimeoutMs: 1000 });
  const connect = t.mock.method(client, 'connectInternal', async () => {now += 1000;});
  await assert.rejects(client.send({ topic: 'orders', messages: [{ value: 'order' }] }),
    (error) => error instanceof KafkaTransportError && /delivery deadline expired/u.test(error.message));
  assert.equal(connect.mock.callCount(), 1);
});

test('disabled bootstrap resolution connects directly without looking up addresses', async (t) => {
  mockLookup(t, async () => {throw new Error('lookup should not run');});
  const client = clientFor(t, { bootstrapResolveTimeoutMs: 0 });
  const addresses = [{ host: 'broker.example', port: 9092 }, { host: '::1', port: 9093 }];
  assert.deepEqual(await client.resolveBootstrapTargets(addresses), addresses.map((bootstrapAddress) => ({
    bootstrapAddress, connectHost: bootstrapAddress.host,
  })));
});

test('a responsive bootstrap address is usable while another lookup is pending', async (t) => {
  let finishPending;
  mockLookup(t, (host) => host === 'slow.example'
    ? new Promise((resolve) => {finishPending = resolve;})
    : Promise.resolve([{ address: '127.0.0.1', family: 4 }]));
  const client = clientFor(t);
  const addresses = [{ host: 'slow.example', port: 9092 }, { host: 'broker.example', port: 9093 }];
  const targets = await client.resolveBootstrapTargets(addresses);
  assert.deepEqual(targets, [{ bootstrapAddress: addresses[1], connectHost: '127.0.0.1', tlsServername: 'broker.example' }]);
  finishPending([{ address: '127.0.0.2', family: 4 }]);
});

test('bootstrap lookup retries when the clock moves back during a timeout', { timeout: 5000 }, async (t) => {
  let now = Date.now();
  let attempts = 0;
  t.mock.method(Date, 'now', () => now);
  mockLookup(t, () => {
    if (attempts++ === 0) {
      now -= 5;
      return new Promise(() => {});
    }
    return Promise.resolve([{ address: '127.0.0.1', family: 4 }]);
  });
  const client = clientFor(t, { bootstrapResolveTimeoutMs: 20 });
  const address = { host: 'broker.example', port: 9092 };
  assert.deepEqual(await client.resolveBootstrapTargets([address]), [{
    bootstrapAddress: address, connectHost: '127.0.0.1', tlsServername: 'broker.example',
  }]);
  assert.equal(attempts, 2);
});

test('bootstrap addresses received at the delivery deadline cannot be used', async (t) => {
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  mockLookup(t, async () => {
    now += 10;
    return [{ address: '127.0.0.1', family: 4 }];
  });
  const client = clientFor(t);
  await assert.rejects(client.resolveBootstrapTargets([{ host: 'broker.example', port: 9092 }], now + 10),
    (error) => error instanceof KafkaTransportError && /delivery deadline expired/u.test(error.message));
});
