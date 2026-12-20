import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaGroupCoordinator } from '../dist/broker/group-coordinator.js';
import { decodeConsumerAssignment, encodeConsumerSubscriptionV0, encodeConsumerSubscriptionV3 } from '../dist/protocol/consumer.js';
import { fencedInstanceId, groupMaxSizeReached, inconsistentGroupProtocol, invalidSessionTimeout } from '../dist/protocol/error-codes.js';
import { KafkaLogManager } from '../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';

async function fixture(t, options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-mixed-group-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1 });
  const logs = await KafkaLogManager.open({
    logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000,
  });
  await logs.createTopicIfAbsent('orders', 2, 100);
  const coordinator = await KafkaGroupCoordinator.open(logs, { nodeId: 1, host: 'localhost', port: 9092 }, true,
    { initialRebalanceDelayMs: 0, ...options });
  t.after(async () => {
    await coordinator.close();
    await logs.close();
    await rm(root, { recursive: true, force: true });
  });
  return coordinator;
}

test('a classic leave queued during a modern join uses the new group', async (t) => {
  const coordinator = await fixture(t);
  const groupId = 'queued-leave';
  const joining = coordinator.consumerGroupHeartbeat(1, {
    groupId, memberId: 'modern', memberEpoch: 0, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'], subscribedTopicRegex: null,
    serverAssignor: 'range', topicPartitions: [],
  }, 'modern-client', 'localhost');
  assert.equal(coordinator.consumerGroups.has(groupId), false);
  const leaving = coordinator.leaveGroup({ groupId, members: [{ memberId: 'modern' }] });
  const [joined, left] = await Promise.all([joining, leaving]);
  assert.equal(joined.errorCode, 0);
  assert.equal(left.errorCode, 0);
  assert.equal(left.members[0].errorCode, 0);
  assert.equal(coordinator.consumerGroups.get(groupId).members.size, 0);
});

test('classic members synchronize and leave a modern consumer group', async (t) => {
  const coordinator = await fixture(t);
  const groupId = 'mixed';
  const modern = await coordinator.consumerGroupHeartbeat(1, {
    groupId, memberId: 'modern', memberEpoch: 0, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'], subscribedTopicRegex: null,
    serverAssignor: 'range', topicPartitions: [],
  }, 'modern-client', 'localhost');
  assert.equal(modern.errorCode, 0);
  const request = {
    groupId, apiVersion: 4, memberId: '', sessionTimeoutMs: 10_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const reserved = await coordinator.joinGroup(request);
  assert.equal(reserved.errorCode, 79);
  const joined = await coordinator.joinGroup({ ...request, memberId: reserved.memberId });
  assert.equal(joined.errorCode, 0);
  const heartbeat = { groupId, memberId: joined.memberId, generationId: joined.generationId };
  assert.equal(coordinator.heartbeat(heartbeat), 0);
  assert.equal(coordinator.heartbeat({ ...heartbeat, generationId: 999 }), 22);
  const sync = { ...heartbeat, assignments: [] };
  for (const [change, code] of [
    [{ generationId: 999 }, 22], [{ groupInstanceId: 'other' }, 82],
    [{ protocolType: 'other' }, 23], [{ protocolName: 'other' }, 23], [{ memberId: 'missing' }, 25],
  ]) {
    assert.equal((await coordinator.syncGroup({ ...sync, ...change })).errorCode, code);
  }
  const synchronized = await coordinator.syncGroup(sync);
  assert.equal(synchronized.errorCode, 0);
  assert.equal(synchronized.protocolName, 'range');
  assert.ok(Array.isArray(decodeConsumerAssignment(synchronized.assignment)));
  const missing = await coordinator.leaveGroup({ groupId, members: [{ memberId: 'missing' }] });
  assert.equal(missing.members[0].errorCode, 25);
  const leavingModern = await coordinator.leaveGroup({ groupId, members: [{ memberId: 'modern' }] });
  assert.equal(leavingModern.members[0].errorCode, 0);
  assert.equal(coordinator.groups.has(groupId), true);
  const leavingClassic = await coordinator.leaveGroup({ groupId, members: [{ memberId: joined.memberId }] });
  assert.equal(leavingClassic.members[0].errorCode, 0);
});

test('classic joins validate identity, protocol and session settings in modern groups', async (t) => {
  const coordinator = await fixture(t);
  const groupId = 'mixed-validation';
  const heartbeat = {groupId, memberId: 'modern', memberEpoch: 0, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'], subscribedTopicRegex: null,
    serverAssignor: 'range', topicPartitions: []};
  assert.equal((await coordinator.consumerGroupHeartbeat(1, heartbeat, 'client', 'localhost')).errorCode, 0);
  const request = {groupId, apiVersion: 1, memberId: 'classic', sessionTimeoutMs: 10_000,
    rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{name: 'range', metadata: encodeConsumerSubscriptionV0(['orders'])}]};
  for (const [change, errorCode] of [
    [{sessionTimeoutMs: 0}, invalidSessionTimeout], [{rebalanceTimeoutMs: 0}, invalidSessionTimeout],
    [{protocolType: 'other'}, inconsistentGroupProtocol], [{protocols: []}, inconsistentGroupProtocol],
    [{protocols: [{name: '', metadata: request.protocols[0].metadata}]}, inconsistentGroupProtocol],
    [{protocols: [{name: 'range', metadata: new Uint8Array()}]}, inconsistentGroupProtocol],
    [{memberId: 'modern', groupInstanceId: 'other'}, fencedInstanceId],
  ]) {
    assert.equal((await coordinator.joinGroup({...request, ...change})).errorCode, errorCode);
    assert.deepEqual([...coordinator.consumerGroups.get(groupId).members.keys()], ['modern']);
  }
  const joined = await coordinator.joinGroup(request);
  assert.equal(joined.errorCode, 0);
  assert.equal((await coordinator.joinGroup({...request, memberId: 'other',
    protocols: [{name: 'different', metadata: request.protocols[0].metadata}]})).errorCode, inconsistentGroupProtocol);
});

test('classic joins honor the modern group size limit', async (t) => {
  const coordinator = await fixture(t, {consumerMaxGroupSize: 1});
  const groupId = 'mixed-size';
  assert.equal((await coordinator.consumerGroupHeartbeat(1, {groupId, memberId: 'modern', memberEpoch: 0,
    instanceId: null, rackId: null, rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'],
    subscribedTopicRegex: null, serverAssignor: 'range', topicPartitions: []}, 'client', 'localhost')).errorCode, 0);
  const result = await coordinator.joinGroup({groupId, apiVersion: 1, memberId: 'classic', sessionTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{name: 'range', metadata: encodeConsumerSubscriptionV0(['orders'])}]});
  assert.equal(result.errorCode, groupMaxSizeReached);
  assert.equal(coordinator.consumerGroups.get(groupId).members.size, 1);
});

test('disabled migration preserves a modern group when a classic member joins', async (t) => {
  const coordinator = await fixture(t, { consumerGroupMigrationPolicy: 'disabled' });
  const groupId = 'migration-disabled';
  const modern = await coordinator.consumerGroupHeartbeat(1, {
    groupId, memberId: 'modern', memberEpoch: 0, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'], subscribedTopicRegex: null,
    serverAssignor: 'range', topicPartitions: [],
  }, 'modern-client', 'localhost');
  assert.equal(modern.errorCode, 0);
  const classic = await coordinator.joinGroup({
    groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 10_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  });
  assert.equal(classic.errorCode, inconsistentGroupProtocol);
  assert.deepEqual([...coordinator.consumerGroups.get(groupId).members.keys()], ['modern']);
  assert.equal(coordinator.groups.has(groupId), false);
});

test('classic join and sync expiration retry after a coordinator failure', async (t) => {
  const coordinator = await fixture(t);
  const group = coordinator.consumerGroupCoordinator;
  const groupId = 'expiration';
  await coordinator.consumerGroupHeartbeat(1, { groupId, memberId: 'modern', memberEpoch: 0,
    instanceId: null, rackId: null, rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'],
    subscribedTopicRegex: null, serverAssignor: 'range', topicPartitions: [] }, 'modern-client', 'localhost');
  const request = { groupId, apiVersion: 4, memberId: '', sessionTimeoutMs: 10_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] };
  for (const kind of ['sync', 'join']) {
    const reserved = await coordinator.joinGroup(request);
    const joined = await coordinator.joinGroup({ ...request, memberId: reserved.memberId });
    assert.equal(joined.errorCode, 0);
    const memberId = joined.memberId;
    if (kind === 'sync') {group.scheduleClassicSyncTimeout(groupId, memberId, 60_000);}
    else {group.scheduleClassicJoinTimeoutIfAbsent(groupId, memberId, 60_000);}
    const timeouts = kind === 'sync' ? group.classicSyncTimeouts : group.classicJoinTimeouts;
    const timeout = timeouts.get(groupId).get(memberId);
    clearTimeout(timeout.timer);
    timeout.timer = undefined;
    const failure = t.mock.method(group.context, 'refreshOffsetLogPartition', async () => {throw new Error('temporarily unavailable');});
    const expire = () => kind === 'sync' ? group.expireClassicSyncTimeout(groupId, memberId, timeout)
      : group.expireClassicJoinTimeout(groupId, memberId, timeout);
    await expire();
    assert.equal(timeout.retryDelayMs, 2000);
    assert.ok(timeout.timer);
    clearTimeout(timeout.timer);
    timeout.timer = undefined;
    failure.mock.restore();
    await expire();
    assert.equal(coordinator.consumerGroups.get(groupId).members.has(memberId), false);
    assert.equal(timeouts.has(groupId), false);
  }
});

test('classic expiration retries lost ownership and cancels a missing member', async (t) => {
  const coordinator = await fixture(t);
  const group = coordinator.consumerGroupCoordinator;
  const groupId = 'expiration-ownership';
  await coordinator.consumerGroupHeartbeat(1, {groupId, memberId: 'modern', memberEpoch: 0,
    instanceId: null, rackId: null, rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'],
    subscribedTopicRegex: null, serverAssignor: 'range', topicPartitions: []}, 'modern', 'localhost');
  const request = { groupId, apiVersion: 4, memberId: '', sessionTimeoutMs: 10_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] };
  const reserved = await coordinator.joinGroup(request);
  const joined = await coordinator.joinGroup({ ...request, memberId: reserved.memberId });
  assert.equal(joined.errorCode, 0);
  const memberId = joined.memberId;
  for (const kind of ['sync', 'join']) {
    const sync = kind === 'sync';
    const schedule = () => sync ? group.scheduleClassicSyncTimeout(groupId, memberId, 60_000)
      : group.scheduleClassicJoinTimeoutIfAbsent(groupId, memberId, 60_000);
    const cancel = () => sync ? group.cancelClassicSyncTimeout(groupId, memberId)
      : group.cancelClassicJoinTimeout(groupId, memberId);
    const timeouts = sync ? group.classicSyncTimeouts : group.classicJoinTimeouts;
    schedule();
    const timeout = timeouts.get(groupId).get(memberId);
    const expire = () => sync ? group.expireClassicSyncTimeout(groupId, memberId, timeout)
      : group.expireClassicJoinTimeout(groupId, memberId, timeout);
    const clearTimer = () => {clearTimeout(timeout.timer); timeout.timer = undefined;};
    const availability = t.mock.method(group.context, 'isCoordinatorAvailable', () => false);
    try {
      clearTimer();
      await expire();
      assert.equal(timeout.retryDelayMs, 2000);
      assert.ok(timeout.timer);
      availability.mock.restore();
      const leave = t.mock.method(group, 'leaveConsumerGroupHeartbeat', async () => ({ errorCode: 15 }));
      try {
        clearTimer();
        await expire();
        assert.equal(timeout.retryDelayMs, 4000);
        assert.ok(timeout.timer);
        leave.mock.mockImplementation(async () => ({ errorCode: 25 }));
        clearTimer();
        await expire();
        assert.equal(timeouts.has(groupId), false);
      } finally {
        leave.mock.restore();
      }
    } finally {
      availability.mock.restore();
      cancel();
    }
  }
});

test('classic expiration leaves modern members and replacement timers alone', async (t) => {
  const coordinator = await fixture(t);
  const group = coordinator.consumerGroupCoordinator;
  const groupId = 'modern-expiration';
  const heartbeat = {groupId, memberId: 'modern', memberEpoch: 0, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'], subscribedTopicRegex: null,
    serverAssignor: 'range', topicPartitions: []};
  assert.equal((await coordinator.consumerGroupHeartbeat(1, heartbeat, 'client', 'localhost')).errorCode, 0);
  for (const kind of ['sync', 'join']) {
    const schedule = (member) => kind === 'sync' ? group.scheduleClassicSyncTimeout(groupId, member, 60_000)
      : group.scheduleClassicJoinTimeoutIfAbsent(groupId, member, 60_000);
    const cancel = (member) => kind === 'sync' ? group.cancelClassicSyncTimeout(groupId, member)
      : group.cancelClassicJoinTimeout(groupId, member);
    const expire = (member, timeout) => kind === 'sync' ? group.expireClassicSyncTimeout(groupId, member, timeout)
      : group.expireClassicJoinTimeout(groupId, member, timeout);
    const timeouts = kind === 'sync' ? group.classicSyncTimeouts : group.classicJoinTimeouts;
    schedule('modern');
    const original = timeouts.get(groupId).get('modern');
    clearTimeout(original.timer);
    const refresh = group.context.refreshOffsetLogPartition.bind(group.context);
    const replacement = t.mock.method(group.context, 'refreshOffsetLogPartition', async (partition) => {
      await refresh(partition);
      cancel('modern');
      schedule('modern');
      clearTimeout(timeouts.get(groupId).get('modern').timer);
    });
    await expire('modern', original);
    replacement.mock.restore();
    const current = timeouts.get(groupId).get('modern');
    assert.notEqual(current, original);
    await expire('modern', original);
    await expire('modern', current);
    assert.equal(timeouts.has(groupId), false);
    assert.equal(coordinator.consumerGroups.get(groupId).members.has('modern'), true);

    schedule('missing');
    const missing = timeouts.get(groupId).get('missing');
    clearTimeout(missing.timer);
    await expire('missing', missing);
    assert.equal(timeouts.has(groupId), false);
  }
});

test('pending consumer assignments retry and commit after a refresh failure', async (t) => {
  const coordinator = await fixture(t);
  const group = coordinator.consumerGroupCoordinator;
  const groupId = 'pending';
  const response = await coordinator.consumerGroupHeartbeat(1, { groupId, memberId: 'modern', memberEpoch: 0,
    instanceId: null, rackId: null, rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'],
    subscribedTopicRegex: null, serverAssignor: 'range', topicPartitions: [] }, 'client', 'localhost');
  assert.equal(response.errorCode, 0);
  const state = coordinator.consumerGroups.get(groupId);
  state.groupEpoch = state.assignmentEpoch + 1;
  group.schedulePendingConsumerGroupAssignment(groupId, 60_000);
  const pending = group.pendingAssignments.get(groupId);
  clearTimeout(pending.timer);
  pending.timer = undefined;
  const failure = t.mock.method(group.context, 'refreshOffsetLogPartition', async () => {throw new Error('temporarily unavailable');});
  await group.completePendingConsumerGroupAssignment(groupId, pending);
  assert.equal(pending.retryDelayMs, 2000);
  assert.ok(pending.timer);
  clearTimeout(pending.timer);
  pending.timer = undefined;
  failure.mock.restore();
  await group.completePendingConsumerGroupAssignment(groupId, pending);
  assert.equal(group.pendingAssignments.has(groupId), false);
  const committed = coordinator.consumerGroups.get(groupId);
  assert.equal(committed.assignmentEpoch, committed.groupEpoch);
});

test('pending assignments wait for regex resolution and stop after a concurrent commit', async (t) => {
  const coordinator = await fixture(t);
  const group = coordinator.consumerGroupCoordinator;
  const groupId = 'pending-regex';
  const joined = await coordinator.consumerGroupHeartbeat(1, {
    groupId, memberId: 'modern', memberEpoch: 0, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'], subscribedTopicRegex: null,
    serverAssignor: 'range', topicPartitions: [],
  }, 'client', 'localhost');
  assert.equal(joined.errorCode, 0);
  const state = coordinator.consumerGroups.get(groupId);
  const member = state.members.get('modern');
  state.groupEpoch = state.assignmentEpoch + 1;
  group.schedulePendingConsumerGroupAssignment(groupId, 60_000);
  const scheduled = group.pendingAssignments.get(groupId);
  assert.ok(scheduled.timer);

  member.metadata.subscribedTopicRegex = 'orders.*';
  group.resolvedRegexTopicNames.delete(groupId);
  group.schedulePendingConsumerGroupAssignment(groupId, 60_000);
  assert.equal(group.pendingAssignments.has(groupId), false);
  assert.equal(scheduled.timer, undefined);

  member.metadata.subscribedTopicRegex = null;
  group.schedulePendingConsumerGroupAssignment(groupId, 60_000);
  const pending = group.pendingAssignments.get(groupId);
  clearTimeout(pending.timer);
  pending.timer = undefined;
  const refresh = t.mock.method(group.context, 'refreshOffsetLogPartition', async () => {
    state.assignmentEpoch = state.groupEpoch;
  });
  try {
    await group.completePendingConsumerGroupAssignment(groupId, pending);
    assert.equal(group.pendingAssignments.has(groupId), false);
    assert.equal(pending.running, false);
  } finally {
    refresh.mock.restore();
  }
});

test('a classic member waits only for partitions still owned by another member', async (t) => {
  const coordinator = await fixture(t);
  const groupId = 'waiting-for-revocation';
  for (const memberId of ['first', 'second']) {
    const response = await coordinator.consumerGroupHeartbeat(1, {groupId, memberId, memberEpoch: 0,
      instanceId: null, rackId: null, rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'],
      subscribedTopicRegex: null, serverAssignor: 'range', topicPartitions: []}, 'client', 'localhost');
    assert.equal(response.errorCode, 0);
  }
  const group = coordinator.consumerGroupCoordinator;
  const state = coordinator.consumerGroups.get(groupId);
  const first = state.members.get('first');
  const second = state.members.get('second');
  const firstAssignment = first.currentAssignment;
  const secondAssignment = second.currentAssignment;
  const target = state.targetAssignments.get('first');
  const topicId = coordinator.logManager.getTopicId('orders');
  const partitions = [{topicId, partitions: [0], assignmentEpochs: [1]}];
  try {
    state.targetAssignments.set('first', partitions);
    first.currentAssignment = {...firstAssignment, assignedPartitions: [], partitionsPendingRevocation: []};
    second.currentAssignment = {...secondAssignment, assignedPartitions: partitions, partitionsPendingRevocation: []};
    assert.equal(group.waitingOnUnreleasedPartition(state, first), true);
    second.currentAssignment = {...second.currentAssignment, assignedPartitions: [], partitionsPendingRevocation: partitions};
    assert.equal(group.waitingOnUnreleasedPartition(state, first), true);
    first.currentAssignment = {...first.currentAssignment, assignedPartitions: partitions};
    assert.equal(group.waitingOnUnreleasedPartition(state, first), false);
    first.currentAssignment = {...first.currentAssignment, assignedPartitions: []};
    second.currentAssignment = {...second.currentAssignment, partitionsPendingRevocation: []};
    assert.equal(group.waitingOnUnreleasedPartition(state, first), false);
  } finally {
    first.currentAssignment = firstAssignment;
    second.currentAssignment = secondAssignment;
    if (target) {state.targetAssignments.set('first', target);} else {state.targetAssignments.delete('first');}
  }
});

test('scheduled classic deadlines expire members and scheduled assignments complete', { timeout: 10_000 }, async (t) => {
  const coordinator = await fixture(t);
  const group = coordinator.consumerGroupCoordinator;
  const groupId = 'scheduled-deadlines';
  const heartbeat = { groupId, memberId: 'modern', memberEpoch: 0, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'], subscribedTopicRegex: null,
    serverAssignor: 'range', topicPartitions: [] };
  assert.equal((await coordinator.consumerGroupHeartbeat(1, heartbeat, 'client', 'localhost')).errorCode, 0);

  async function observeScheduled(method, schedule) {
    const finished = Promise.withResolvers();
    const original = group[method].bind(group);
    const observed = t.mock.method(group, method, async (...args) => {
      try {
        await original(...args);
        finished.resolve();
      } catch (cause) {
        finished.reject(cause);
      }
    });
    const watchdog = setTimeout(() => finished.reject(new Error(`Timed out waiting for ${method}`)), 5_000);
    try {
      schedule();
      await finished.promise;
    } finally {
      clearTimeout(watchdog);
      observed.mock.restore();
    }
  }

  const request = { groupId, apiVersion: 4, memberId: '', sessionTimeoutMs: 10_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] };
  for (const kind of ['Join', 'Sync']) {
    const reserved = await coordinator.joinGroup(request);
    const joined = await coordinator.joinGroup({ ...request, memberId: reserved.memberId });
    assert.equal(joined.errorCode, 0);
    group.cancelClassicJoinTimeout(groupId, joined.memberId);
    group.cancelClassicSyncTimeout(groupId, joined.memberId);
    await observeScheduled(`expireClassic${kind}Timeout`, () => {
      if (kind === 'Join') {group.scheduleClassicJoinTimeoutIfAbsent(groupId, joined.memberId, 1);}
      else {group.scheduleClassicSyncTimeout(groupId, joined.memberId, 1);}
    });
    assert.equal(coordinator.consumerGroups.get(groupId).members.has(joined.memberId), false);
  }

  const state = coordinator.consumerGroups.get(groupId);
  group.clearPendingConsumerGroupAssignment(groupId);
  state.groupEpoch = state.assignmentEpoch + 1;
  await observeScheduled('completePendingConsumerGroupAssignment', () => {
    group.schedulePendingConsumerGroupAssignment(groupId, 1);
  });
  const committed = coordinator.consumerGroups.get(groupId);
  assert.equal(committed.assignmentEpoch, committed.groupEpoch);
  assert.equal(group.pendingAssignments.has(groupId), false);
});

test('pending consumer assignments retain the previous epoch until records are written', async (t) => {
  const coordinator = await fixture(t);
  const group = coordinator.consumerGroupCoordinator;
  const groupId = 'assignment-write-retry';
  const response = await coordinator.consumerGroupHeartbeat(1, { groupId, memberId: 'modern', memberEpoch: 0,
    instanceId: null, rackId: null, rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'],
    subscribedTopicRegex: null, serverAssignor: 'range', topicPartitions: [] }, 'client', 'localhost');
  assert.equal(response.errorCode, 0);
  const state = coordinator.consumerGroups.get(groupId);
  const previousEpoch = state.assignmentEpoch;
  state.groupEpoch = previousEpoch + 1;
  group.schedulePendingConsumerGroupAssignment(groupId, 60_000);
  const pending = group.pendingAssignments.get(groupId);
  const clearTimer = () => {clearTimeout(pending.timer); pending.timer = undefined;};
  clearTimer();
  const append = t.mock.method(group.context, 'appendConsumerGroupRecords', async () => false);
  await group.completePendingConsumerGroupAssignment(groupId, pending);
  assert.equal(coordinator.consumerGroups.get(groupId).assignmentEpoch, previousEpoch);
  assert.equal(pending.retryDelayMs, 2000);
  assert.ok(pending.timer);
  clearTimer();
  append.mock.restore();
  await group.completePendingConsumerGroupAssignment(groupId, pending);
  const committed = coordinator.consumerGroups.get(groupId);
  assert.equal(committed.assignmentEpoch, committed.groupEpoch);
  assert.equal(group.pendingAssignments.has(groupId), false);
});

test('pending assignments recover after the configured assignor and subscription become available', async (t) => {
  const coordinator = await fixture(t);
  const group = coordinator.consumerGroupCoordinator;
  const groupId = 'assignment-config-recovery';
  const joined = await coordinator.consumerGroupHeartbeat(1, {
    groupId, memberId: 'modern', memberEpoch: 0, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'], subscribedTopicRegex: null,
    serverAssignor: 'uniform', topicPartitions: [],
  }, 'client', 'localhost');
  assert.equal(joined.errorCode, 0);
  const state = coordinator.consumerGroups.get(groupId);
  const member = state.members.get('modern');
  const previousEpoch = state.assignmentEpoch;
  const assignors = group.context.consumerAssignors;
  state.groupEpoch += 1;
  group.schedulePendingConsumerGroupAssignment(groupId, 60_000);
  const pending = group.pendingAssignments.get(groupId);
  const clearTimer = () => {clearTimeout(pending.timer); pending.timer = undefined;};
  try {
    clearTimer();
    group.context.consumerAssignors = ['range'];
    await group.completePendingConsumerGroupAssignment(groupId, pending);
    assert.equal(state.assignmentEpoch, previousEpoch);
    assert.equal(pending.retryDelayMs, 2000);
    assert.ok(pending.timer);

    clearTimer();
    group.context.consumerAssignors = assignors;
    member.metadata.subscribedTopicRegex = '[';
    group.resolvedRegexTopicNames.set(groupId, new Set(['orders']));
    await group.completePendingConsumerGroupAssignment(groupId, pending);
    assert.equal(state.assignmentEpoch, previousEpoch);
    assert.equal(pending.retryDelayMs, 4000);
    assert.ok(pending.timer);

    clearTimer();
    member.metadata.subscribedTopicRegex = null;
    await group.completePendingConsumerGroupAssignment(groupId, pending);
    const committed = coordinator.consumerGroups.get(groupId);
    assert.equal(committed.assignmentEpoch, committed.groupEpoch);
    assert.equal(group.pendingAssignments.has(groupId), false);
  } finally {
    group.context.consumerAssignors = assignors;
    member.metadata.subscribedTopicRegex = null;
    group.resolvedRegexTopicNames.delete(groupId);
    if (pending.timer) {clearTimeout(pending.timer);}
  }
});

test('empty modern groups convert to classic groups after a failed metadata write', async (t) => {
  const coordinator = await fixture(t, {consumerGroupMigrationPolicy: 'upgrade'});
  const groupId = 'empty-consumer';
  const heartbeat = {groupId, memberId: 'modern', memberEpoch: 0, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'], subscribedTopicRegex: null,
    serverAssignor: 'range', topicPartitions: []};
  assert.equal((await coordinator.consumerGroupHeartbeat(1, heartbeat, 'client', 'host')).errorCode, 0);
  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    {...heartbeat, memberEpoch: -1, topicPartitions: null}, 'client', 'host')).errorCode, 0);
  assert.equal(coordinator.consumerGroups.get(groupId).members.size, 0);
  const request = {groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 10_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{name: 'range', metadata: encodeConsumerSubscriptionV0(['orders'])}]};
  const failure = t.mock.method(coordinator, 'appendOffsetLogBatch', async () => {throw new Error('write unavailable');});
  assert.equal((await coordinator.joinGroup(request)).errorCode, 15);
  assert.equal(coordinator.consumerGroups.has(groupId), true);
  failure.mock.restore();
  assert.equal((await coordinator.joinGroup(request)).errorCode, 0);
  assert.equal(coordinator.consumerGroups.has(groupId), false);
  assert.equal(coordinator.groups.has(groupId), true);
});

test('empty Streams groups retry topology cleanup before converting to classic groups', async (t) => {
  let failDelete = true;
  const calls = [];
  const plugin = {
    async setTopology(groupId) {calls.push(['set', groupId]);},
    async getTopology() {return null;},
    async deleteTopology(groupId) {
      calls.push(['delete', groupId]);
      if (failDelete) {throw new Error('cleanup unavailable');}
    },
  };
  const coordinator = await fixture(t, {streamsGroupTopologyDescriptionPlugin: plugin});
  const groupId = 'empty-streams';
  const heartbeat = {groupId, memberId: 'streams', memberEpoch: 0, endpointInformationEpoch: -1,
    instanceId: null, rackId: null, rebalanceTimeoutMs: 10_000,
    topology: {epoch: 1, subtopologies: [{subtopologyId: 'source', sourceTopics: ['orders'], sourceTopicRegex: [],
      stateChangelogTopics: [], repartitionSinkTopics: [], repartitionSourceTopics: [], copartitionGroups: []}]},
    activeTasks: null, standbyTasks: null, warmupTasks: null, processId: null, userEndpoint: null,
    clientTags: null, taskOffsets: null, taskEndOffsets: null, shutdownApplication: false};
  assert.equal((await coordinator.streamsGroupHeartbeat(1, heartbeat, 'client', 'host')).errorCode, 0);
  assert.equal((await coordinator.streamsGroupTopologyDescriptionUpdate({groupId, memberId: 'streams', topologyEpoch: 1,
    topologyDescription: {subtopologies: [], globalStores: []}})).errorCode, 0);
  assert.equal((await coordinator.streamsGroupHeartbeat(1,
    {...heartbeat, memberEpoch: -1, topology: null}, 'client', 'host')).errorCode, 0);
  assert.equal(coordinator.streamsGroups.get(groupId).members.size, 0);
  const request = {groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 10_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{name: 'range', metadata: encodeConsumerSubscriptionV0(['orders'])}]};
  assert.equal((await coordinator.joinGroup(request)).errorCode, 15);
  assert.equal(coordinator.streamsGroups.get(groupId).storedDescriptionTopologyEpoch, -2);
  failDelete = false;
  assert.equal((await coordinator.joinGroup(request)).errorCode, 0);
  assert.equal(coordinator.streamsGroups.has(groupId), false);
  assert.equal(coordinator.groups.has(groupId), true);
  assert.deepEqual(calls, [['set', groupId], ['delete', groupId], ['delete', groupId]]);
});


test('classic joins ignore ownership reports for deleted topics', async (t) => {
  const coordinator = await fixture(t);
  const groupId = 'deleted-owned-topic';
  const modern = await coordinator.consumerGroupHeartbeat(1, {
    groupId, memberId: 'modern', memberEpoch: 0, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 30_000, subscribedTopicNames: ['orders'], subscribedTopicRegex: null,
    serverAssignor: 'range', topicPartitions: [],
  }, 'modern-client', 'localhost');
  assert.equal(modern.errorCode, 0);
  const metadata = encodeConsumerSubscriptionV3(['orders', 'removed'], null, [
    { topic: 'orders', partitions: [0] }, { topic: 'removed', partitions: [4] },
  ], 1, null);
  const joined = await coordinator.joinGroup({ groupId, apiVersion: 1, memberId: '',
    sessionTimeoutMs: 10_000, rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata }] });
  assert.equal(joined.errorCode, 0);
  const synced = await coordinator.syncGroup({ groupId, memberId: joined.memberId,
    generationId: joined.generationId, assignments: [] });
  assert.equal(synced.errorCode, 0);
  assert.ok(decodeConsumerAssignment(synced.assignment).every(({ topic }) => topic === 'orders'));
  assert.equal(coordinator.consumerGroups.get(groupId).members.has(joined.memberId), true);
});
