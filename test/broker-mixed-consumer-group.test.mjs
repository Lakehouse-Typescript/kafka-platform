import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaGroupCoordinator } from '../dist/broker/group-coordinator.js';
import { decodeConsumerAssignment, encodeConsumerSubscriptionV0 } from '../dist/protocol/consumer.js';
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
