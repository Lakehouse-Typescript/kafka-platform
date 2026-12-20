import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';

test('periodic metadata refresh skips overlapping work and reports failures once per outage', async (t) => {
  let tick;
  let cleared = 0;
  const timer = { unref() {} };
  t.mock.method(globalThis, 'setInterval', (callback, interval) => {
    assert.equal(interval, 100);
    assert.equal(tick, undefined);
    tick = callback;
    return timer;
  });
  t.mock.method(globalThis, 'clearInterval', (handle) => {
    assert.equal(handle, timer);
    cleared += 1;
  });
  const logs = [];
  const client = new KafkaClient({ brokers: ['broker:9092'], metadataRefreshIntervalMs: 100,
    onLog: (entry) => logs.push(entry) });
  t.after(() => client.disconnect());
  const failure = new Error('metadata unavailable');
  let attempts = 0;
  let finish;
  client.fetchMetadata = async () => {
    attempts += 1;
    if (attempts === 1) {await new Promise((resolve) => {finish = resolve;});}
    if (attempts !== 3) {throw failure;}
  };

  client.startMetadataRefreshTimer();
  client.startMetadataRefreshTimer();
  tick();
  const first = client.metadataRefreshTask;
  tick();
  assert.equal(attempts, 1);
  finish();
  await first;
  assert.equal(logs.length, 1);
  assert.equal(logs[0].cause, failure);

  client.metadataRequestsInFlight = 1;
  tick();
  assert.equal(attempts, 1);
  client.metadataRequestsInFlight = 0;
  for (let index = 0; index < 3; index += 1) {
    tick();
    await client.metadataRefreshTask;
  }
  assert.equal(attempts, 4);
  assert.equal(logs.length, 2);
  assert.equal(logs[1].cause, failure);

  client.disconnect();
  assert.equal(cleared, 1);
  tick();
  assert.equal(attempts, 4);
});

test('periodic metadata refresh can recover without a log handler', async (t) => {
  let tick;
  t.mock.method(globalThis, 'setInterval', (callback) => {tick = callback; return { unref() {} };});
  t.mock.method(globalThis, 'clearInterval', () => {});
  const client = new KafkaClient({ brokers: ['broker:9092'], metadataRefreshIntervalMs: 100 });
  t.after(() => client.disconnect());
  let attempts = 0;
  client.fetchMetadata = async () => {if (++attempts === 1) {throw new Error('offline');}};
  client.startMetadataRefreshTimer();
  tick();
  await client.metadataRefreshTask;
  tick();
  await client.metadataRefreshTask;
  assert.equal(attempts, 2);
});
