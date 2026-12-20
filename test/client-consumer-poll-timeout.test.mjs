import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import test from 'node:test';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';

function createConsumer(options = {}, onLog) {
  const client = { registerBuiltinTelemetryMetric: () => () => {}, observeConsumerRebalanceLatency() {} };
  return new KafkaConsumer(client, { groupId: 'orders', maxPollIntervalMs: 25, ...options }, onLog);
}

async function waitForSignal(signal) {
  let timer;
  try {
    await Promise.race([signal, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error('Poll timeout did not run')), 5_000);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

test('poll activity cancels the deadline and the next idle interval leaves the group', async () => {
  for (const groupProtocol of ['classic', 'consumer']) {
    const member = createConsumer({ groupProtocol });
    let notifyLeave;
    const leaving = new Promise((resolve) => {notifyLeave = resolve;});
    let leaves = 0;
    member.leaveGroup = async () => {leaves += 1; notifyLeave();};
    member.memberId = 'member';
    member.generationId = 4;
    member.currentAssignment = [{ topic: 'orders', partition: 0 }];
    try {
      member.startHeartbeats(60_000);
      assert.ok(member.pollTimeoutTimer);
      member.beginPollActivity();
      assert.equal(member.pollTimeoutTimer, undefined);
      member.endPollActivity();
      assert.ok(member.pollTimeoutTimer);
      await waitForSignal(leaving);
      await member.waitForPollTimeout();
      assert.equal(leaves, 1);
      assert.equal(member.heartbeatTimer, undefined);
      assert.equal(member.needsRejoin, true);
      assert.equal(member.rejoinReason, 'consumer poll interval expired');
      if (groupProtocol === 'classic') {
        assert.equal(member.memberId, '');
        assert.equal(member.generationId, -1);
      }
    } finally {
      await member.close();
    }
  }
});

test('poll timeout reports a failed membership cleanup', async () => {
  let notifyLog;
  const logged = new Promise((resolve) => {notifyLog = resolve;});
  const failure = new Error('membership cleanup failed');
  const member = createConsumer({}, (entry) => notifyLog(entry));
  member.expirePollTimedOutMembershipAt = async () => {throw failure;};
  member.lastPollAt = performance.now() - member.maxPollIntervalMs - 1;
  try {
    member.startHeartbeats(60_000);
    await waitForSignal(logged);
    await member.waitForPollTimeout();
    const entry = await logged;
    assert.equal(entry.cause, failure);
    assert.match(entry.message, /poll interval expired/u);
    assert.equal(member.heartbeatTimer, undefined);
  } finally {
    await member.close();
  }
});

test('a heartbeat detects an expired poll before the idle timer runs', async () => {
  const member = createConsumer({ maxPollIntervalMs: 60_000 });
  let notifyLeave;
  const leaving = new Promise((resolve) => {notifyLeave = resolve;});
  member.leaveGroup = async () => {notifyLeave();};
  try {
    member.startHeartbeats(1);
    assert.ok(member.pollTimeoutTimer);
    member.lastPollAt = performance.now() - member.maxPollIntervalMs - 1;
    await waitForSignal(leaving);
    await member.waitForPollTimeout();
    assert.equal(member.pollTimeoutTimer, undefined);
    assert.equal(member.heartbeatTimer, undefined);
    assert.equal(member.needsRejoin, true);
    assert.equal(member.rejoinReason, 'consumer poll interval expired');
  } finally {
    await member.close();
  }
});

test('closing or unsubscribing cancels pending heartbeat and poll timers', async () => {
  for (const operation of ['close', 'unsubscribe']) {
    const member = createConsumer({ maxPollIntervalMs: 60_000 });
    member.startHeartbeats(60_000);
    assert.ok(member.heartbeatTimer);
    assert.ok(member.pollTimeoutTimer);
    try {
      await member[operation]();
      assert.equal(member.heartbeatTimer, undefined);
      assert.equal(member.pollTimeoutTimer, undefined);
    } finally {
      await member.close();
    }
  }
});
