import assert from 'node:assert/strict';
import { setImmediate as nextTurn } from 'node:timers/promises';
import test from 'node:test';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';
import { partitionKey } from '../dist/client/kafka-consumer-shared.js';

function consumer(fetchMaxWaitMs) {
  const client = {
    connectWithRole: async () => {},
    registerBuiltinTelemetryMetric: () => () => {},
    observeConsumerRebalanceLatency() {},
  };
  const member = new KafkaConsumer(client, { groupId: 'idle', fetchMaxWaitMs, enableAutoCommit: false });
  member.subscribe(['orders']);
  member.ensureGroupAssignment = async () => {};
  return member;
}

test('unassigned and paused polls yield to timers', async () => {
  for (const paused of [false, true]) {
    const member = consumer(50);
    if (paused) {
      const key = partitionKey('orders', 0);
      member.currentAssignment = [{ topic: 'orders', partition: 0 }];
      member.positions.set(key, 0n);
      member.pausedPartitions.add(key);
    }
    let settled = false;
    const polled = member.poll().then((records) => {settled = true; return records;});
    await nextTurn();
    assert.equal(settled, false);
    assert.deepEqual(await polled, []);
    await member.close();
  }
});

test('idle polls can be aborted, including with a zero fetch wait', async () => {
  for (const wait of [0, 1_000]) {
    const member = consumer(wait);
    const controller = new AbortController();
    const reason = new Error('stop polling');
    const polled = member.poll({ signal: controller.signal });
    queueMicrotask(() => controller.abort(reason));
    await assert.rejects(polled, (error) => error === reason);
    await member.close();
  }
});
