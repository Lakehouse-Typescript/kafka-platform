import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setImmediate as nextTurn } from 'node:timers/promises';
import test from 'node:test';
import { KafkaGroupCoordinator } from '../dist/broker/group-coordinator.js';
import { encodeConsumerSubscriptionV0 } from '../dist/protocol/consumer.js';
import { KafkaLogManager } from '../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-classic-recovery-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1 });
  const logs = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 });
  await logs.createTopicIfAbsent('orders', 2, 100);
  const coordinator = await KafkaGroupCoordinator.open(logs, { nodeId: 1, host: 'localhost', port: 9092 }, true,
    { initialRebalanceDelayMs: 0 });
  t.after(async () => { await coordinator.close(); await logs.close(); await rm(root, { recursive: true, force: true }); });
  return coordinator;
}

async function joinClassic(coordinator, groupId) {
  const request = { groupId, apiVersion: 4, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] };
  const reservation = await coordinator.joinGroup(request);
  assert.equal(reservation.errorCode, 79);
  const joined = await coordinator.joinGroup({ ...request, memberId: reservation.memberId });
  assert.equal(joined.errorCode, 0);
  return joined;
}

function addWaiters(group) {
  const controller = new AbortController();
  let joinResult;
  let syncResult;
  const onAbort = () => {};
  controller.signal.addEventListener('abort', onAbort);
  const timer = setTimeout(() => {}, 60_000);
  timer.unref();
  group.joinWaiters.push({ memberId: 'waiting', signal: controller.signal, onAbort, resolve: (value) => { joinResult = value; } });
  group.syncWaiters.push({ memberId: 'waiting', signal: controller.signal, onAbort, timer, resolve: (value) => { syncResult = value; } });
  return () => ({ joinResult, syncResult, timer });
}

test('empty classic groups resolve waiters even when persistence fails', async (t) => {
  const coordinator = await fixture(t);
  const joined = await joinClassic(coordinator, 'empty-group');
  const group = coordinator.groups.get('empty-group');
  const results = addWaiters(group);
  const classic = coordinator.classicGroupCoordinator;
  const failure = t.mock.method(classic.context, 'appendClassicGroupMetadata', async () => false);
  const left = await coordinator.leaveGroup({ groupId: 'empty-group', members: [{ memberId: joined.memberId }] });
  assert.equal(left.errorCode, 15);
  assert.equal(group.state, 'empty');
  assert.equal(group.members.size, 0);
  assert.equal(results().joinResult.errorCode, 25);
  assert.equal(results().syncResult.errorCode, 25);
  assert.equal(results().timer._destroyed, true);
  failure.mock.restore();
  assert.equal(await classic.completeEmptyGroup(group), true);
  assert.equal(coordinator.offsetGroupEmptySince.has('empty-group'), true);
});

test('classic migration releases pending waiters and timers', async (t) => {
  const coordinator = await fixture(t);
  const joined = await joinClassic(coordinator, 'migrating-group');
  const group = coordinator.groups.get('migrating-group');
  const member = group.members.get(joined.memberId);
  const results = addWaiters(group);
  const heartbeat = await coordinator.consumerGroupHeartbeat(1, { groupId: 'migrating-group', memberId: 'modern', memberEpoch: 0,
    instanceId: null, rackId: null, rebalanceTimeoutMs: 10_000, subscribedTopicNames: ['orders'],
    subscribedTopicRegex: null, serverAssignor: 'range', topicPartitions: [] }, 'client', 'localhost');
  assert.equal(heartbeat.errorCode, 0);
  assert.equal(coordinator.groups.has('migrating-group'), false);
  assert.equal(member.heartbeatTimer, undefined);
  assert.equal(results().joinResult.errorCode, 27);
  assert.equal(results().syncResult.errorCode, 27);
  assert.equal(results().timer._destroyed, true);
  coordinator.classicGroupCoordinator.removeGroupForMigration('missing');
});

test('classic member expiry retries a failed partition mutation', async (t) => {
  const coordinator = await fixture(t);
  const joined = await joinClassic(coordinator, 'expiry-retry');
  const group = coordinator.groups.get('expiry-retry');
  const member = group.members.get(joined.memberId);
  const classic = coordinator.classicGroupCoordinator;
  const timers = [];
  const nativeTimeout = globalThis.setTimeout;
  const capture = t.mock.method(globalThis, 'setTimeout', (callback, delay, ...args) => {
    const handle = nativeTimeout(callback, delay, ...args);
    timers.push({ callback, handle, delay });
    return handle;
  });
  const failure = t.mock.method(classic.context, 'withOffsetPartitionMutation', async () => {
    throw new Error('partition mutation unavailable');
  });
  try {
    classic.refreshMemberTimer(group, member);
    const first = timers.at(-1);
    clearTimeout(first.handle);
    first.callback();
    await nextTurn();
    const retry = timers.at(-1);
    assert.notEqual(retry, first);
    assert.equal(retry.delay, 1000);
    assert.equal(member.heartbeatTimer, retry.handle);
    assert.equal(group.members.has(joined.memberId), true);
    failure.mock.restore();
    clearTimeout(retry.handle);
    retry.callback();
    await coordinator.withOffsetPartitionMutation(coordinator.partitionForGroup(group.groupId), async () => {});
    assert.equal(group.members.has(joined.memberId), false);
    assert.equal(group.state, 'empty');
  } finally {
    failure.mock.restore();
    capture.mock.restore();
    for (const { handle } of timers) {clearTimeout(handle);}
  }
});

test('classic sync deadlines retry after a failed partition mutation', async (t) => {
  const coordinator = await fixture(t);
  const joined = await joinClassic(coordinator, 'sync-expiry-retry');
  const group = coordinator.groups.get('sync-expiry-retry');
  const classic = coordinator.classicGroupCoordinator;
  assert.equal(group.state, 'completing');
  const timers = [];
  const nativeTimeout = globalThis.setTimeout;
  const capture = t.mock.method(globalThis, 'setTimeout', (callback, delay, ...args) => {
    const handle = nativeTimeout(callback, delay, ...args);
    timers.push({ callback, handle, delay });
    return handle;
  });
  const failure = t.mock.method(classic.context, 'withOffsetPartitionMutation', async () => {
    throw new Error('partition mutation unavailable');
  });
  try {
    classic.scheduleSyncTimeout(group);
    const first = timers.at(-1);
    clearTimeout(first.handle);
    first.callback();
    await nextTurn();
    const retry = timers.at(-1);
    assert.notEqual(retry, first);
    assert.equal(retry.delay, 1000);
    assert.equal(group.syncTimer, retry.handle);
    assert.equal(group.members.has(joined.memberId), true);
    failure.mock.restore();
    clearTimeout(retry.handle);
    retry.callback();
    await coordinator.withOffsetPartitionMutation(coordinator.partitionForGroup(group.groupId), async () => {});
    assert.equal(group.members.has(joined.memberId), false);
    assert.equal(group.state, 'empty');
  } finally {
    failure.mock.restore();
    capture.mock.restore();
    for (const { handle } of timers) {clearTimeout(handle);}
  }
});
