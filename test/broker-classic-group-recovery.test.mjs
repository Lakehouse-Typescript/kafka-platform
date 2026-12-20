import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setImmediate as nextTurn } from 'node:timers/promises';
import test from 'node:test';
import { KafkaGroupCoordinator } from '../dist/broker/group-coordinator.js';
import { encodeConsumerAssignmentV0, encodeConsumerSubscriptionV0 } from '../dist/protocol/consumer.js';
import { coordinatorNotAvailable, groupMaxSizeReached } from '../dist/protocol/error-codes.js';
import { KafkaLogManager } from '../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';

async function fixture(t, options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-classic-recovery-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1 });
  const logs = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 });
  await logs.createTopicIfAbsent('orders', 2, 100);
  const coordinator = await KafkaGroupCoordinator.open(logs, { nodeId: 1, host: 'localhost', port: 9092 }, true,
    { initialRebalanceDelayMs: 0, ...options });
  t.after(async () => { await coordinator.close(); await logs.close(); await rm(root, { recursive: true, force: true }); });
  return coordinator;
}

test('classic group size limits apply during and after a rebalance', async (t) => {
  const request = { groupId: 'limited', apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 60_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] };
  const stable = await fixture(t, { classicGroupMaxSize: 1 });
  const joined = await stable.joinGroup(request);
  assert.equal(joined.errorCode, 0);
  const assignment = encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0, 1] }]);
  assert.equal((await stable.syncGroup({ groupId: request.groupId, generationId: joined.generationId,
    memberId: joined.memberId, assignments: [{ memberId: joined.memberId, assignment }] })).errorCode, 0);
  assert.equal((await stable.joinGroup(request)).errorCode, groupMaxSizeReached);
  assert.equal(stable.groups.get(request.groupId).members.size, 1);

  const preparing = await fixture(t, { classicGroupMaxSize: 1, initialRebalanceDelayMs: 60_000 });
  const controller = new AbortController();
  const pending = preparing.joinGroup(request, controller.signal);
  try {
    const deadline = Date.now() + 10_000;
    while (!preparing.groups.get(request.groupId)?.joinWaiters.length) {
      if (Date.now() >= deadline) {throw new Error('Classic join did not enter the rebalance');}
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    assert.equal(preparing.groups.get(request.groupId).state, 'preparing');
    assert.equal((await preparing.joinGroup(request)).errorCode, groupMaxSizeReached);
  } finally {
    controller.abort();
    assert.equal((await pending).errorCode, coordinatorNotAvailable);
  }
});

async function joinClassic(coordinator, groupId) {
  const request = { groupId, apiVersion: 4, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] };
  const reservation = await coordinator.joinGroup(request);
  assert.equal(reservation.errorCode, 79);
  const joined = await coordinator.joinGroup({ ...request, memberId: reservation.memberId });
  assert.equal(joined.errorCode, 0);
  return joined;
}

test('classic sync returns to rebalance after metadata append or replay fails', async (t) => {
  const coordinator = await fixture(t);
  for (const failure of ['append', 'replay']) {
    const groupId = `classic-sync-${failure}`;
    const joined = await joinClassic(coordinator, groupId);
    const assignment = encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0, 1] }]);
    const append = coordinator.appendOffsetLogBatch.bind(coordinator);
    const refresh = coordinator.refreshOffsetLogPartition.bind(coordinator);
    let appended = false;
    const appendMock = t.mock.method(coordinator, 'appendOffsetLogBatch', async (...args) => {
      if (failure === 'append') {throw new Error('append unavailable');}
      await append(...args);
      appended = true;
    });
    const refreshMock = t.mock.method(coordinator, 'refreshOffsetLogPartition', async (...args) => {
      if (failure === 'replay' && appended) {throw new Error('replay unavailable');}
      return refresh(...args);
    });
    try {
      const response = await coordinator.syncGroup({ groupId, generationId: joined.generationId,
        memberId: joined.memberId, assignments: [{ memberId: joined.memberId, assignment }] });
      assert.equal(response.errorCode, coordinatorNotAvailable);
      assert.equal(appendMock.mock.callCount(), 1);
      assert.equal(coordinator.groups.get(groupId).state, 'preparing');
      assert.equal(appended, failure === 'replay');
    } finally {
      appendMock.mock.restore();
      refreshMock.mock.restore();
    }
  }
});

test('classic group operations report an unavailable offsets log and recover', async (t) => {
  const coordinator = await fixture(t);
  const groupId = 'offset-log-recovery';
  const request = { groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] };
  const needsRecovery = t.mock.method(coordinator, 'offsetLogNeedsRecovery', () => true);
  const refresh = t.mock.method(coordinator, 'refreshOffsetLogPartition', async () => {
    throw new Error('offsets log unavailable');
  });
  try {
    assert.equal((await coordinator.joinGroup(request)).errorCode, coordinatorNotAvailable);
    assert.equal((await coordinator.syncGroup({ groupId, generationId: 1, memberId: 'member', assignments: [] })).errorCode,
      coordinatorNotAvailable);
    assert.equal((await coordinator.leaveGroup({ groupId, members: [{ memberId: 'member', groupInstanceId: null }] })).errorCode,
      coordinatorNotAvailable);
    assert.equal(refresh.mock.callCount(), 3);
  } finally {
    refresh.mock.restore();
    needsRecovery.mock.restore();
  }
  const joined = await coordinator.joinGroup(request);
  assert.equal(joined.errorCode, 0);
  assert.equal((await coordinator.syncGroup({ groupId, generationId: joined.generationId, memberId: joined.memberId,
    assignments: [{ memberId: joined.memberId, assignment: encodeConsumerAssignmentV0([]) }] })).errorCode, 0);
});

test('classic group operations stop when ownership changes while waiting or recovering', async (t) => {
  const coordinator = await fixture(t);
  const context = coordinator.classicGroupCoordinator.context;
  const groupId = 'ownership-change';
  const join = { groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] };
  const sync = { groupId, generationId: 1, memberId: 'member', assignments: [] };
  const leave = { groupId, members: [{ memberId: 'member', groupInstanceId: null }] };
  const operations = [() => coordinator.joinGroup(join), () => coordinator.syncGroup(sync),
    () => coordinator.leaveGroup(leave)];
  let available = true;
  const availability = t.mock.method(context, 'isCoordinatorAvailable', () => available);
  try {
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    const held = coordinator.withOffsetPartitionMutation(coordinator.partitionForGroup(groupId), async () => {
      entered.resolve();
      await release.promise;
    });
    await entered.promise;
    const pending = operations.map((operation) => operation());
    try {
      await nextTurn();
      available = false;
    } finally {release.resolve();}
    await held;
    assert.deepEqual((await Promise.all(pending)).map(({ errorCode }) => errorCode), [15, 15, 15]);

    const needsRecovery = t.mock.method(context, 'offsetLogNeedsRecovery', () => true);
    const refresh = t.mock.method(context, 'refreshOffsetLogPartition', async () => {available = false;});
    try {
      for (const operation of operations) {
        available = true;
        assert.equal((await operation()).errorCode, coordinatorNotAvailable);
      }
      assert.equal(refresh.mock.callCount(), 3);
    } finally {
      refresh.mock.restore();
      needsRecovery.mock.restore();
    }
  } finally {availability.mock.restore();}
});

test('empty Streams groups retry topology cleanup before joining as classic', async (t) => {
  const groupId = 'streams-to-classic';
  let deleteFailure;
  let deletions = 0;
  const plugin = {
    async setTopology() {},
    async getTopology() {return null;},
    async deleteTopology() {deletions += 1; if (deleteFailure) {throw deleteFailure;}},
  };
  const coordinator = await fixture(t, { streamsGroupTopologyDescriptionPlugin: plugin });
  const heartbeat = { groupId, memberId: 'streams-member', memberEpoch: 0, endpointInformationEpoch: -1,
    instanceId: null, rackId: null, rebalanceTimeoutMs: 10_000,
    topology: { epoch: 1, subtopologies: [{ subtopologyId: 'source', sourceTopics: ['orders'],
      sourceTopicRegex: [], stateChangelogTopics: [], repartitionSinkTopics: [], repartitionSourceTopics: [],
      copartitionGroups: [] }] },
    activeTasks: null, standbyTasks: null, warmupTasks: null, processId: null, userEndpoint: null,
    clientTags: null, taskOffsets: null, taskEndOffsets: null, shutdownApplication: false };
  const joined = await coordinator.streamsGroupHeartbeat(1, heartbeat, 'client', 'host');
  assert.equal(joined.errorCode, 0);
  assert.equal((await coordinator.streamsGroupTopologyDescriptionUpdate({ groupId, memberId: heartbeat.memberId,
    topologyEpoch: 1, topologyDescription: { subtopologies: [], globalStores: [] } })).errorCode, 0);
  assert.equal((await coordinator.streamsGroupHeartbeat(1,
    { ...heartbeat, memberEpoch: -1, topology: null }, 'client', 'host')).errorCode, 0);
  const request = { groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] };

  const append = t.mock.method(coordinator.streamsGroupCoordinator, 'appendStreamsGroupRecords', async () => false);
  try {
    assert.equal((await coordinator.joinGroup(request)).errorCode, 15);
    assert.equal(deletions, 0);
  } finally {
    append.mock.restore();
  }
  deleteFailure = new Error('topology store unavailable');
  assert.equal((await coordinator.joinGroup(request)).errorCode, 15);
  assert.equal(coordinator.streamsGroups.get(groupId).storedDescriptionTopologyEpoch, -2);
  deleteFailure = undefined;
  const write = t.mock.method(coordinator, 'appendOffsetLogBatch', async () => {
    throw new Error('group metadata unavailable');
  });
  try {
    assert.equal((await coordinator.joinGroup(request)).errorCode, 15);
    assert.equal(coordinator.streamsGroups.has(groupId), true);
  } finally {
    write.mock.restore();
  }
  const converted = await coordinator.joinGroup(request);
  assert.equal(converted.errorCode, 0);
  assert.equal(deletions, 3);
  assert.equal(coordinator.streamsGroups.has(groupId), false);
  assert.ok(coordinator.groups.get(groupId).members.has(converted.memberId));
});

test('classic joins respect the existing group protocol and member identity', async (t) => {
  const coordinator = await fixture(t);
  const request = {
    apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const share = await coordinator.shareGroupHeartbeat(1, {
    groupId: 'share-group', memberId: 'share-member', memberEpoch: 0,
    rackId: null, subscribedTopicNames: ['orders'],
  }, 'client', 'localhost');
  assert.equal(share.errorCode, 0);
  assert.equal((await coordinator.joinGroup({ ...request, groupId: 'share-group' })).errorCode, 23);

  const heartbeat = {
    groupId: 'streams-group', memberId: 'streams-member', memberEpoch: 0, endpointInformationEpoch: -1,
    instanceId: null, rackId: null, rebalanceTimeoutMs: 10_000,
    topology: { epoch: 1, subtopologies: [{ subtopologyId: 'source', sourceTopics: ['orders'],
      sourceTopicRegex: [], stateChangelogTopics: [], repartitionSinkTopics: [], repartitionSourceTopics: [],
      copartitionGroups: [] }] },
    activeTasks: null, standbyTasks: null, warmupTasks: null, processId: null, userEndpoint: null,
    clientTags: null, taskOffsets: null, taskEndOffsets: null, shutdownApplication: false,
  };
  assert.equal((await coordinator.streamsGroupHeartbeat(1, heartbeat, 'client', 'localhost')).errorCode, 0);
  assert.equal((await coordinator.joinGroup({ ...request, groupId: heartbeat.groupId })).errorCode, 23);
  assert.equal((await coordinator.streamsGroupHeartbeat(1,
    { ...heartbeat, memberEpoch: -1, topology: null }, 'client', 'localhost')).errorCode, 0);
  assert.equal((await coordinator.joinGroup({ ...request, groupId: heartbeat.groupId, memberId: 'old-member' })).errorCode, 25);
  assert.equal((await coordinator.joinGroup({ ...request, groupId: heartbeat.groupId })).errorCode, 0);
});

test('classic static replacement preserves modern assignments when downgrade is disabled', async (t) => {
  const coordinator = await fixture(t, { consumerGroupMigrationPolicy: 'upgrade' });
  const groupId = 'static-modern-replacement';
  const modern = await coordinator.consumerGroupHeartbeat(1, { groupId, memberId: 'modern', memberEpoch: 0,
    instanceId: 'instance', rackId: null, rebalanceTimeoutMs: 10_000, subscribedTopicNames: ['orders'],
    subscribedTopicRegex: null, serverAssignor: 'range', topicPartitions: [] }, 'modern', 'localhost');
  assert.equal(modern.errorCode, 0);
  const original = coordinator.consumerGroups.get(groupId).targetAssignments.get(modern.memberId);
  const request = { groupId, apiVersion: 1, memberId: '', groupInstanceId: 'instance', sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] };
  const append = t.mock.method(coordinator, 'appendConsumerGroupRecords', async () => false);
  try {
    assert.equal((await coordinator.joinGroup(request)).errorCode, 15);
    assert.ok(coordinator.consumerGroups.get(groupId).members.has(modern.memberId));
  } finally {
    append.mock.restore();
  }
  const joined = await coordinator.joinGroup(request);
  assert.equal(joined.errorCode, 0);
  const group = coordinator.consumerGroups.get(groupId);
  assert.equal(group.members.has(modern.memberId), false);
  assert.ok(group.members.has(joined.memberId));
  assert.deepEqual(group.targetAssignments.get(joined.memberId), original);
  assert.equal((await coordinator.syncGroup({ groupId, generationId: joined.generationId,
    memberId: joined.memberId, groupInstanceId: 'instance', protocolType: 'consumer', protocolName: 'range',
    assignments: [] })).errorCode, 0);
});

test('classic rebalances retain expired offsets until subscriptions become stable', async (t) => {
  const coordinator = await fixture(t);
  await coordinator.logManager.createTopicIfAbsent('audit', 1, 100);
  const groupId = 'offsets-during-rebalance';
  const committed = await coordinator.commitOffsets({ groupId, generationId: -1, memberId: '', apiVersion: 2,
    topics: ['orders', 'audit'].map((name) => ({name, partitions: [{partitionIndex: 0, committedOffset: 12n}]})) });
  assert.deepEqual(committed.map(({partitions}) => partitions[0].errorCode), [0, 0]);
  const request = {groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{name: 'range', metadata: encodeConsumerSubscriptionV0(['orders'])}]};
  const leader = await coordinator.joinGroup(request);
  assert.equal(leader.errorCode, 0);
  const sync = (generationId, memberId, members) => coordinator.syncGroup({groupId, generationId, memberId,
    assignments: members.map((id) => ({memberId: id, assignment: encodeConsumerAssignmentV0([])}))});
  assert.equal((await sync(leader.generationId, leader.memberId, [leader.memberId])).errorCode, 0);
  const committedAt = BigInt(Date.now() - 120_000);
  for (const name of ['orders', 'audit']) {
    const offsets = coordinator.offsets.get(groupId).get(name);
    offsets.set(0, {...offsets.get(0), committedAt, retentionMs: 60_000n, expiresAt: committedAt + 60_000n});
  }
  const fetch = async () => (await coordinator.fetchOffsetsResult(groupId,
    ['orders', 'audit'].map((name) => ({name, partitions: [0]})))).topics.map(({partitions}) => partitions[0].committedOffset);
  const controller = new AbortController();
  const joining = coordinator.joinGroup(request, controller.signal);
  try {
    const deadline = Date.now() + 10_000;
    while (coordinator.groups.get(groupId)?.state !== 'preparing') {
      if (Date.now() >= deadline) {throw new Error('Classic group did not enter the rebalance');}
      await nextTurn();
    }
    assert.deepEqual(await fetch(), [12n, 12n]);
    const rejoined = await coordinator.joinGroup({...request, memberId: leader.memberId});
    const follower = await joining;
    assert.equal(rejoined.errorCode, 0);
    assert.equal(follower.errorCode, 0);
    assert.equal((await sync(rejoined.generationId, leader.memberId, [leader.memberId, follower.memberId])).errorCode, 0);
    assert.deepEqual(await fetch(), [12n, -1n]);
  } finally {
    controller.abort();
    await joining;
  }
});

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

test('a failed static member replacement restores the stable group', async (t) => {
  const coordinator = await fixture(t);
  const request = { groupId: 'static-replacement', apiVersion: 1, memberId: '', groupInstanceId: 'instance',
    sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] };
  const joined = await coordinator.joinGroup(request);
  const assignment = encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0, 1] }]);
  assert.equal((await coordinator.syncGroup({ groupId: request.groupId, generationId: joined.generationId,
    memberId: joined.memberId, assignments: [{ memberId: joined.memberId, assignment }] })).errorCode, 0);
  const group = coordinator.groups.get(request.groupId);
  const original = group.members.get(joined.memberId);
  const previous = { leaderId: group.leaderId, timestamp: group.currentStateTimestamp, persisted: group.persisted };
  for (const failure of [async () => false, async () => {throw new Error('write failed');}]) {
    const append = t.mock.method(coordinator.classicGroupCoordinator.context, 'appendClassicGroupMetadata', failure);
    try {
      assert.equal((await coordinator.joinGroup(request)).errorCode, 15);
      assert.deepEqual([...group.members.keys()], [joined.memberId]);
      assert.equal(group.members.get(joined.memberId), original);
      assert.deepEqual(group.assignments.get(joined.memberId), assignment);
      assert.equal(group.leaderId, previous.leaderId);
      assert.equal(group.currentStateTimestamp, previous.timestamp);
      assert.equal(group.persisted, previous.persisted);
      assert.ok(original.heartbeatTimer);
    } finally {
      append.mock.restore();
    }
  }
  const replacement = await coordinator.joinGroup(request);
  assert.equal(replacement.errorCode, 0);
  assert.notEqual(replacement.memberId, joined.memberId);
  assert.deepEqual(group.assignments.get(replacement.memberId), assignment);
});

test('classic joins and leaves wait for pending group cleanup', async (t) => {
  const coordinator = await fixture(t);
  const context = coordinator.classicGroupCoordinator.context;
  for (const pending of [context.pendingClassicGroupTombstones, context.pendingGroupDeletions]) {
    for (const operation of ['join', 'leave']) {
      const groupId = `${operation}-${pending === context.pendingGroupDeletions ? 'deletion' : 'tombstone'}`;
      const gate = Promise.withResolvers();
      pending.set(groupId, gate.promise);
      let settled = false;
      const result = (operation === 'join'
        ? coordinator.joinGroup({ groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000,
          rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
          protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] })
        : coordinator.leaveGroup({ groupId, members: [{ memberId: 'old' }] }))
        .then((value) => {settled = true; return value;});
      try {
        await nextTurn();
        assert.equal(settled, false);
        assert.equal(coordinator.groups.has(groupId), false);
      } finally {
        pending.delete(groupId);
        gate.resolve(true);
      }
      const response = await result;
      assert.equal(response.errorCode, 0);
      assert.equal(coordinator.groups.has(groupId), operation === 'join');
    }
  }
});

test('classic joins and leaves report unavailable offsets after recovery fails or ownership changes', async (t) => {
  const coordinator = await fixture(t);
  const context = coordinator.classicGroupCoordinator.context;
  const recovery = t.mock.method(context, 'offsetLogNeedsRecovery', () => true);
  for (const outcome of ['failure', 'ownership-change']) {
    let checks = 0;
    const available = t.mock.method(context, 'isCoordinatorAvailable', () => ++checks < 3 || outcome === 'failure');
    const refresh = t.mock.method(context, 'refreshOffsetLogPartition', async () => {
      if (outcome === 'failure') {throw new Error('recovery failed');}
    });
    try {
      for (const operation of ['join', 'leave']) {
        checks = 0;
        const groupId = `${outcome}-${operation}`;
        const result = operation === 'join'
          ? await coordinator.joinGroup({ groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000,
            protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] })
          : await coordinator.leaveGroup({ groupId, members: [{ memberId: 'old' }] });
        assert.equal(result.errorCode, 15);
        assert.equal(coordinator.groups.has(groupId), false);
      }
    } finally {
      available.mock.restore();
      refresh.mock.restore();
    }
  }
  recovery.mock.restore();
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

test('classic migration cancels a rebalance already in progress', { timeout: 20_000 }, async (t) => {
  const coordinator = await fixture(t);
  const groupId = 'migrate-during-rebalance';
  const joined = await joinClassic(coordinator, groupId);
  assert.equal((await coordinator.syncGroup({ groupId, generationId: joined.generationId,
    memberId: joined.memberId, assignments: [{ memberId: joined.memberId,
      assignment: encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0, 1] }]) }] })).errorCode, 0);
  const group = coordinator.groups.get(groupId);
  const controller = new AbortController();
  const pending = coordinator.joinGroup({ groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] }, controller.signal);
  try {
    const deadline = Date.now() + 10_000;
    while (!group.rebalanceTimer || group.joinWaiters.length === 0) {
      if (Date.now() >= deadline) {throw new Error('Classic rebalance did not start');}
      await nextTurn();
    }
    const timer = group.rebalanceTimer;
    const response = await coordinator.consumerGroupHeartbeat(1, { groupId, memberId: 'modern', memberEpoch: 0,
      instanceId: null, rackId: null, rebalanceTimeoutMs: 10_000, subscribedTopicNames: ['orders'],
      subscribedTopicRegex: null, serverAssignor: 'range', topicPartitions: [] }, 'client', 'localhost');
    assert.equal(response.errorCode, 0);
    assert.equal((await pending).errorCode, 27);
    assert.equal(group.rebalanceTimer, undefined);
    assert.equal(timer._destroyed, true);
    assert.equal(coordinator.groups.has(groupId), false);
  } finally {
    controller.abort();
    await pending;
  }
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
    const superseded = timers.at(-1);
    superseded.callback();
    classic.refreshMemberTimer(group, member);
    const first = timers.at(-1);
    assert.notEqual(first, superseded);
    await nextTurn();
    assert.equal(member.heartbeatTimer, first.handle);
    assert.equal(group.members.has(joined.memberId), true);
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

test('classic rebalance retries after a failed partition mutation', async (t) => {
  const coordinator = await fixture(t, {initialRebalanceDelayMs: 60_000});
  const classic = coordinator.classicGroupCoordinator;
  const timers = [];
  const nativeTimeout = globalThis.setTimeout;
  const capture = t.mock.method(globalThis, 'setTimeout', (callback, delay, ...args) => {
    const handle = nativeTimeout(callback, delay, ...args);
    timers.push({callback, handle});
    return handle;
  });
  const controller = new AbortController();
  const request = {groupId: 'rebalance-retry', apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 60_000, protocolType: 'consumer',
    protocols: [{name: 'range', metadata: encodeConsumerSubscriptionV0(['orders'])}]};
  const joining = coordinator.joinGroup(request, controller.signal);
  let failure;
  try {
    const deadline = Date.now() + 10_000;
    let group;
    while (!(group = coordinator.groups.get(request.groupId))?.rebalanceTimer) {
      if (Date.now() >= deadline) {throw new Error('Classic join did not enter the rebalance');}
      await nextTurn();
    }
    const first = timers.find(({handle}) => handle === group.rebalanceTimer);
    assert.ok(first);
    failure = t.mock.method(classic.context, 'withOffsetPartitionMutation', async () => {
      throw new Error('partition mutation unavailable');
    });
    clearTimeout(first.handle);
    first.callback();
    await nextTurn();
    const retry = timers.find(({handle}) => handle === group.rebalanceTimer);
    assert.ok(retry);
    assert.notEqual(retry, first);
    assert.equal(group.state, 'preparing');
    failure.mock.restore();
    clearTimeout(retry.handle);
    retry.callback();
    assert.equal((await joining).errorCode, 0);
    assert.equal(group.state, 'completing');
  } finally {
    failure?.mock.restore();
    controller.abort();
    await joining;
    capture.mock.restore();
    for (const {handle} of timers) {clearTimeout(handle);}
  }
});

test('classic sync waits for group cleanup and reports offset recovery failures', async (t) => {
  const coordinator = await fixture(t);
  const groupId = 'sync-recovery';
  const joined = await joinClassic(coordinator, groupId);
  const assignment = encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0, 1] }]);
  const request = { groupId, memberId: joined.memberId, generationId: joined.generationId,
    assignments: [{ memberId: joined.memberId, assignment }] };
  const context = coordinator.classicGroupCoordinator.context;
  const needsRecovery = t.mock.method(context, 'offsetLogNeedsRecovery', () => true);
  const refresh = t.mock.method(context, 'refreshOffsetLogPartition', async () => {throw new Error('recovery failed');});
  assert.equal((await coordinator.syncGroup(request)).errorCode, 15);
  needsRecovery.mock.restore();
  refresh.mock.restore();

  const cancelled = new AbortController();
  cancelled.abort();
  assert.equal((await coordinator.syncGroup(request, cancelled.signal)).errorCode, 15);
  for (const pending of [context.pendingClassicGroupTombstones, context.pendingGroupDeletions]) {
    const gate = Promise.withResolvers();
    pending.set(groupId, gate.promise);
    let settled = false;
    const syncing = coordinator.syncGroup(request).then((result) => {settled = true; return result;});
    try {
      await nextTurn();
      assert.equal(settled, false);
    } finally {
      pending.delete(groupId);
      gate.resolve(true);
    }
    const result = await syncing;
    assert.equal(result.errorCode, 0);
    assert.deepEqual(result.assignment, assignment);
  }
});

test('a failed leader sync starts a new rebalance and accepts a later assignment', async (t) => {
  const coordinator = await fixture(t);
  const context = coordinator.classicGroupCoordinator.context;
  for (const outcome of ['uncommitted', 'failed']) {
    const request = { groupId: `sync-${outcome}`, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000,
      rebalanceTimeoutMs: 1_000, protocolType: 'consumer',
      protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }] };
    const joined = await coordinator.joinGroup(request);
    assert.equal(joined.errorCode, 0);
    const group = coordinator.groups.get(request.groupId);
    const assignment = encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0, 1] }]);
    const sync = { groupId: request.groupId, generationId: joined.generationId, memberId: joined.memberId,
      assignments: [{ memberId: joined.memberId, assignment }] };
    const append = t.mock.method(context, 'appendClassicGroupMetadata', async () => {
      if (outcome === 'failed') {throw new Error('storage unavailable');}
      return false;
    });
    try {
      assert.equal((await coordinator.syncGroup(sync)).errorCode, 15);
      assert.equal(group.state, 'preparing');
      assert.ok(group.rebalanceTimer);
    } finally {
      append.mock.restore();
    }
    const rejoined = await coordinator.joinGroup({ ...request, memberId: joined.memberId });
    assert.equal(rejoined.errorCode, 0);
    const synced = await coordinator.syncGroup({ ...sync, generationId: rejoined.generationId });
    assert.equal(synced.errorCode, 0);
    assert.deepEqual(synced.assignment, assignment);
    assert.equal(group.state, 'stable');
  }
});

test('a new join releases followers waiting for the previous generation', async (t) => {
  const coordinator = await fixture(t);
  const request = {groupId: 'sync-interrupted', apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{name: 'range', metadata: encodeConsumerSubscriptionV0(['orders'])}]};
  const leader = await coordinator.joinGroup(request);
  const nextJoin = coordinator.joinGroup(request);
  const rejoin = coordinator.joinGroup({...request, memberId: leader.memberId});
  const [follower, generation] = await Promise.all([nextJoin, rejoin]);
  assert.equal(follower.errorCode, 0);
  assert.equal(generation.errorCode, 0);
  const group = coordinator.groups.get(request.groupId);
  const controller = new AbortController();
  const waiting = coordinator.syncGroup({groupId: request.groupId, memberId: follower.memberId,
    generationId: generation.generationId, assignments: []}, controller.signal);
  const joins = [];
  try {
    const deadline = Date.now() + 10_000;
    while (group.syncWaiters.length === 0) {
      if (Date.now() >= deadline) {throw new Error('Follower sync did not enter the wait queue');}
      await nextTurn();
    }
    joins.push(coordinator.joinGroup(request, controller.signal));
    assert.equal((await waiting).errorCode, 27);
    assert.equal(group.syncWaiters.length, 0);
    for (const memberId of [leader.memberId, follower.memberId]) {
      joins.push(coordinator.joinGroup({...request, memberId}, controller.signal));
    }
    const results = await Promise.all(joins);
    assert.deepEqual(results.map(({errorCode}) => errorCode), [0, 0, 0]);
    assert.ok(results.every(({generationId}) => generationId > generation.generationId));
  } finally {
    controller.abort();
    await Promise.allSettled([waiting, ...joins]);
  }
});

test('a follower cancelled after preparation does not enter the sync queue', async (t) => {
  const coordinator = await fixture(t);
  const request = {groupId: 'cancelled-follower-sync', apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{name: 'range', metadata: encodeConsumerSubscriptionV0(['orders'])}]};
  const leader = await coordinator.joinGroup(request);
  const joining = coordinator.joinGroup(request);
  const rejoining = coordinator.joinGroup({...request, memberId: leader.memberId});
  const [follower, generation] = await Promise.all([joining, rejoining]);
  assert.equal(follower.errorCode, 0);
  assert.equal(generation.errorCode, 0);
  const group = coordinator.groups.get(request.groupId);
  const classic = coordinator.classicGroupCoordinator;
  const prepare = classic.prepareSyncGroupPartition.bind(classic);
  const controller = new AbortController();
  const preparation = t.mock.method(classic, 'prepareSyncGroupPartition', async (...args) => {
    const result = await prepare(...args);
    queueMicrotask(() => controller.abort());
    return result;
  });
  const sync = {groupId: request.groupId, generationId: generation.generationId,
    memberId: follower.memberId, assignments: []};
  try {
    assert.equal((await coordinator.syncGroup(sync, controller.signal)).errorCode, coordinatorNotAvailable);
    assert.equal(group.syncWaiters.length, 0);
  } finally {preparation.mock.restore();}
  const assignment = encodeConsumerAssignmentV0([{topic: 'orders', partitions: [0]}]);
  assert.equal((await coordinator.syncGroup({...sync, memberId: group.leaderId,
    assignments: [...group.members.keys()].map((memberId) => ({memberId, assignment}))})).errorCode, 0);
  assert.deepEqual((await coordinator.syncGroup(sync)).assignment, assignment);
});

test('failed classic group creation removes its reservation and can be retried', async (t) => {
  const coordinator = await fixture(t);
  const classic = coordinator.classicGroupCoordinator;
  const request = {
    groupId: 'creation-failure', memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const append = t.mock.method(classic.context, 'appendClassicGroupMetadata', async () => false);
  try {
    for (const apiVersion of [1, 4]) {
      const result = await coordinator.joinGroup({ ...request, apiVersion });
      assert.equal(result.errorCode, 15);
      assert.equal(coordinator.groups.has(request.groupId), false);
      assert.equal(classic.pendingClassicMemberIds.size, 0);
    }
  } finally {
    append.mock.restore();
  }
  const joined = await joinClassic(coordinator, request.groupId);
  assert.equal(joined.errorCode, 0);
  assert.equal(coordinator.groups.get(request.groupId).members.size, 1);
});

test('classic member reservations cannot be reused with a static identity', async (t) => {
  const coordinator = await fixture(t);
  const request = {
    groupId: 'reservation-identity', apiVersion: 4, memberId: '', sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const unknown = await coordinator.joinGroup({ ...request, memberId: 'unknown' });
  assert.equal(unknown.errorCode, 25);
  assert.equal(coordinator.groups.has(request.groupId), false);
  const reserved = await coordinator.joinGroup(request);
  assert.equal(reserved.errorCode, 79);
  const changed = await coordinator.joinGroup({ ...request, memberId: reserved.memberId, groupInstanceId: 'static' });
  assert.equal(changed.errorCode, 25);
  const joined = await coordinator.joinGroup({ ...request, memberId: reserved.memberId });
  assert.equal(joined.errorCode, 0);
  assert.equal(joined.memberId, reserved.memberId);
});
