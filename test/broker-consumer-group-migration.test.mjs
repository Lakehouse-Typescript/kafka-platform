import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaConsumerGroupCoordinator } from '../dist/broker/consumer-group-coordinator.js';
import { newConsumerGroupMemberState } from '../dist/broker/consumer-group-state.js';
import {
  coordinatorNotAvailable, fencedInstanceId, groupIdNotFound, invalidGroupId, invalidRequest,
  invalidRegularExpression, unknownMemberId,
} from '../dist/protocol/error-codes.js';
import {
  convertClassicGroupToConsumerGroup,
  convertConsumerGroupToClassicGroup,
} from '../dist/broker/consumer-group-migration.js';
import {
  decodeConsumerAssignment, encodeConsumerAssignment, encodeConsumerSubscriptionV3,
} from '../dist/protocol/consumer.js';
import { encodeConsumerGroupClassicMemberMetadata } from '../dist/protocol/consumer-group-record.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const missingTopicId = 'AgICAgICAgICAgICAgICAg';

test('consumer heartbeats route membership changes across group types and ownership changes', async () => {
  const calls = [];
  let available = true;
  let moveDuringRefresh = false;
  const groups = new Map();
  const consumerGroups = new Map();
  const shareGroups = new Map();
  const streamsGroups = new Map();
  const record = (operation, ...args) => {calls.push([operation, ...args]); return { errorCode: 0 };};
  const coordinator = new KafkaConsumerGroupCoordinator({
    brokerNodeId: 1, memberIdSequence: { value: 0 }, groups, consumerGroups, shareGroups, streamsGroups,
    isCoordinatorAvailable: () => available,
    partitionFor: () => 3,
    withOffsetPartitionMutation: async (partition, operation) => {assert.equal(partition, 3); return operation();},
    refreshOffsetLogPartition: async () => {if (moveDuringRefresh) {available = false;}},
    joinConsumerGroupHeartbeat: (...args) => record('join', ...args),
    updateConsumerGroupHeartbeat: (...args) => record('update', ...args),
    leaveConsumerGroupHeartbeat: (...args) => record('leave', ...args),
    leaveStaticConsumerGroupHeartbeat: (...args) => record('leave-static', ...args),
    isClosed: () => false,
  });
  const request = { groupId: 'group', memberId: 'member', memberEpoch: 0, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 10_000, subscribedTopicNames: ['orders'], subscribedTopicRegex: null,
    serverAssignor: 'range', topicPartitions: [] };
  const heartbeat = (change = {}, version = 1) => coordinator.consumerGroupHeartbeat(
    version, { ...request, ...change }, 'client', 'localhost',
  );
  try {
    assert.equal((await heartbeat({ groupId: '' })).errorCode, invalidGroupId);
    available = false;
    assert.equal((await heartbeat()).errorCode, coordinatorNotAvailable);
    available = true;
    assert.equal((await heartbeat({ memberId: '' })).errorCode, invalidRequest);
    assert.equal((await heartbeat({ subscribedTopicRegex: '[' })).errorCode, invalidRegularExpression);
    moveDuringRefresh = true;
    assert.equal((await heartbeat()).errorCode, coordinatorNotAvailable);
    moveDuringRefresh = false;
    available = true;

    groups.set('group', { members: new Map([['classic', {}]]) });
    assert.equal((await heartbeat({ memberEpoch: 1 })).errorCode, groupIdNotFound);
    groups.clear();
    for (const other of [shareGroups, streamsGroups]) {
      other.set('group', {});
      assert.equal((await heartbeat()).errorCode, groupIdNotFound);
      other.clear();
    }
    consumerGroups.set('group', { members: new Map([
      ['member', { metadata: { memberId: 'member', instanceId: 'static' } }],
      ['consumer-1-0', { metadata: { memberId: 'consumer-1-0', instanceId: null } }],
    ]) });
    assert.equal((await heartbeat({ memberEpoch: -1, instanceId: 'missing' })).errorCode, unknownMemberId);
    assert.equal((await heartbeat({ memberEpoch: -1, memberId: 'other', instanceId: 'static' })).errorCode, fencedInstanceId);
    assert.equal((await heartbeat({ memberEpoch: -1, instanceId: 'static' })).errorCode, 0);
    assert.equal((await heartbeat({ memberEpoch: -1 })).errorCode, 0);
    assert.equal((await heartbeat({ memberEpoch: -2, instanceId: 'static' })).errorCode, 0);
    assert.equal((await heartbeat({ memberEpoch: 2 })).errorCode, 0);
    assert.equal((await heartbeat({ memberId: '' }, 0)).errorCode, 0);
    assert.deepEqual(calls.slice(0, 4), [
      ['leave', 'group', 'member', 3], ['leave', 'group', 'member', 3],
      ['leave-static', 'group', 'member', 'static', 3], ['update', 1, { ...request, memberEpoch: 2 }, 'client', 'localhost', 3, undefined],
    ]);
    assert.equal(calls[4][0], 'join');
    assert.equal(calls[4][2].memberId, 'consumer-1-1');
  } finally {
    coordinator.close();
  }
});

test('consumer group requests report unavailable ownership and recovery consistently', async () => {
  let mode = 'available';
  let checks = 0;
  const coordinator = new KafkaConsumerGroupCoordinator({
    consumerGroups: new Map(),
    isCoordinatorAvailable: () => mode === 'offline' ? false : mode !== 'moved' || checks++ === 0,
    partitionFor: () => 0,
    withOffsetPartitionMutation: (_partition, operation) => operation(),
    refreshOffsetLogPartition: async () => {if (mode === 'failure') {throw new Error('recovery failed');}},
    isClosed: () => false,
  });
  const requests = [
    (groupId) => coordinator.joinClassicGroup({ groupId, memberId: 'member' }),
    (groupId) => coordinator.syncClassicGroup({ groupId, memberId: 'member' }),
    (groupId) => coordinator.leaveClassicGroup({ groupId, members: [{ memberId: 'member' }] }),
  ];
  for (const [scenario, groupId, expected] of [
    ['available', '', invalidGroupId], ['offline', 'orders', coordinatorNotAvailable],
    ['failure', 'orders', coordinatorNotAvailable], ['moved', 'orders', coordinatorNotAvailable],
  ]) {
    for (const request of requests) {
      mode = scenario;
      checks = 0;
      assert.equal((await request(groupId)).errorCode, expected);
    }
  }
  mode = 'available';
  assert.equal(coordinator.heartbeatClassicGroup({ groupId: '', memberId: 'member' }), invalidGroupId);
  mode = 'offline';
  assert.equal(coordinator.heartbeatClassicGroup({ groupId: 'orders', memberId: 'member' }), coordinatorNotAvailable);
  mode = 'available';
  assert.equal(coordinator.heartbeatClassicGroup({ groupId: 'orders', memberId: 'member' }), unknownMemberId);
  assert.equal((await coordinator.syncClassicGroup({ groupId: 'orders', memberId: 'member' })).errorCode, unknownMemberId);
  assert.equal((await coordinator.leaveClassicGroup({ groupId: 'orders', members: [{ memberId: 'member' }] }))
    .members[0].errorCode, unknownMemberId);
  const controller = new AbortController();
  controller.abort();
  assert.equal((await coordinator.syncClassicGroup({ groupId: 'orders', memberId: 'member' }, controller.signal))
    .errorCode, coordinatorNotAvailable);
  coordinator.close();
});
const logs = {
  getTopicId: (name) => name === 'orders' ? topicId : undefined,
  getTopicName: (id) => id === topicId ? 'orders' : undefined,
  getTopicPartitionMetadata: () => [{ partition: 0, replicas: [1] }, { partition: 1, replicas: [1] }],
};

function classicGroup() {
  const subscription = encodeConsumerSubscriptionV3(['orders'], null, [], 4, 'rack-a');
  const member = (memberId, protocols, partitions) => ({
    memberId, groupInstanceId: `instance-${memberId}`, clientId: memberId, clientHost: 'localhost',
    protocolType: 'consumer', protocols: new Map(protocols.map((name) => [name, subscription])),
    sessionTimeoutMs: 10_000, rebalanceTimeoutMs: 20_000, joined: true, heartbeatTimer: undefined,
    assignment: encodeConsumerAssignment(3, [
      { topic: 'orders', partitions }, { topic: 'deleted', partitions: [0] },
    ]),
  });
  return {
    groupId: 'migration', state: 'stable', generationId: 4, leaderId: 'a',
    protocolType: 'consumer', protocolName: 'range', persisted: true,
    currentStateTimestamp: 0n, initialRebalanceDelay: false, rebalanceTimer: undefined,
    syncTimer: undefined, joinWaiters: [], syncWaiters: [], pendingSyncMemberIds: new Set(),
    members: new Map([
      ['a', member('a', ['range', 'roundrobin'], [0])],
      ['b', member('b', ['roundrobin', 'range'], [1])],
    ]),
    assignments: new Map(),
  };
}

function replaceConsumerMember(state, id, change) {
  const members = new Map(state.members);
  const member = members.get(id);
  members.set(id, { ...member, metadata: { ...member.metadata, ...change } });
  return { ...state, members };
}

test('classic and consumer groups retain assignments and select a shared protocol on migration', () => {
  const classic = classicGroup();
  const converted = convertClassicGroupToConsumerGroup(classic, logs, 10);
  assert.ok(converted);
  const { state, writes } = converted;
  assert.equal(state.groupEpoch, 4);
  assert.equal(state.members.get('a').metadata.rackId, 'rack-a');
  assert.deepEqual(state.targetAssignments.get('a'), [{ topicId, partitions: [0] }]);
  assert.deepEqual(state.targetAssignments.get('b'), [{ topicId, partitions: [1] }]);
  assert.equal(writes.filter(({ key }) => key.type === 'current-assignment').length, 2);

  state.targetAssignments.set('a', [
    { topicId, partitions: [0] }, { topicId: missingTopicId, partitions: [0] },
  ]);
  const restored = convertConsumerGroupToClassicGroup(state, [], logs, 10);
  assert.ok(restored);
  assert.equal(restored.group.protocolName, 'range');
  assert.equal(restored.group.members.get('a').sessionTimeoutMs, 10_000);
  assert.deepEqual(decodeConsumerAssignment(restored.assignments.get('a')), [{ topic: 'orders', partitions: [0] }]);
  assert.deepEqual(decodeConsumerAssignment(restored.assignments.get('b')), [{ topic: 'orders', partitions: [1] }]);
  const remaining = convertConsumerGroupToClassicGroup(state, ['a'], logs, 10);
  assert.equal(remaining.group.leaderId, 'b');
  assert.equal(remaining.group.protocolName, 'roundrobin');
});

test('migration declines incompatible groups and damaged persisted member metadata', () => {
  const classic = classicGroup();
  assert.equal(convertClassicGroupToConsumerGroup({ ...classic, protocolType: 'other' }, logs, 10), undefined);
  assert.equal(convertClassicGroupToConsumerGroup({ ...classic, members: new Map() }, logs, 10), undefined);
  assert.equal(convertClassicGroupToConsumerGroup(classic, logs, 1), undefined);
  const first = classic.members.get('a');
  for (const change of [
    { protocols: new Map() },
    { protocols: new Map([['range', Uint8Array.of(1)]]) },
    { assignment: Uint8Array.of(1) },
    { assignment: encodeConsumerAssignment(0, [], Uint8Array.of(1)) },
  ]) {
    const members = new Map(classic.members);
    members.set('a', { ...first, ...change });
    assert.equal(convertClassicGroupToConsumerGroup({ ...classic, members }, logs, 10), undefined);
  }

  const { state } = convertClassicGroupToConsumerGroup(classic, logs, 10);
  assert.equal(convertConsumerGroupToClassicGroup(state, ['a', 'b'], logs, 10), undefined);
  assert.equal(convertConsumerGroupToClassicGroup(state, [], logs, 1), undefined);
  for (const classicMemberMetadata of [null, Uint8Array.of(1)]) {
    assert.equal(convertConsumerGroupToClassicGroup(
      replaceConsumerMember(state, 'a', { classicMemberMetadata }), [], logs, 10,
    ), undefined);
  }
  const incompatible = encodeConsumerGroupClassicMemberMetadata({
    sessionTimeoutMs: 10_000,
    supportedProtocols: [{ name: 'other', metadata: encodeConsumerSubscriptionV3(['orders'], null, [], 4, null) }],
  });
  assert.equal(convertConsumerGroupToClassicGroup(
    replaceConsumerMember(state, 'b', { classicMemberMetadata: incompatible }), [], logs, 10,
  ), undefined);
  const invalidSubscription = encodeConsumerGroupClassicMemberMetadata({
    sessionTimeoutMs: 10_000, supportedProtocols: [{ name: 'range', metadata: Uint8Array.of(1) }],
  });
  assert.equal(convertConsumerGroupToClassicGroup(
    replaceConsumerMember(state, 'b', { classicMemberMetadata: invalidSubscription }), [], logs, 10,
  ), undefined);
});

test('recovered members use a safe session timeout when classic metadata is missing or invalid', (t) => {
  const schedule = t.mock.method(globalThis, 'setTimeout');
  const coordinator = new KafkaConsumerGroupCoordinator({ consumerSessionTimeoutMs: 60_000 });
  const member = newConsumerGroupMemberState('group', 'member');
  const metadata = (sessionTimeoutMs) => encodeConsumerGroupClassicMemberMetadata({
    sessionTimeoutMs, supportedProtocols: [],
  });
  try {
    for (const [classicMemberMetadata, expected] of [
      [null, 60_000], [metadata(1234), 1234], [metadata(0), 60_000], [Uint8Array.of(1), 60_000],
    ]) {
      member.metadata.classicMemberMetadata = classicMemberMetadata;
      coordinator.touchConsumerGroupMember('group', 'member', member);
      assert.equal(schedule.mock.calls.at(-1).arguments[1], expected);
      assert.equal(member.heartbeatTimer.hasRef(), false);
    }
  } finally {
    clearTimeout(member.heartbeatTimer);
    coordinator.close();
  }
});
