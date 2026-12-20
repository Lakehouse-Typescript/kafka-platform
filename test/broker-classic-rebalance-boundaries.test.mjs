import assert from 'node:assert/strict';
import { setImmediate as nextTurn } from 'node:timers/promises';
import test from 'node:test';
import { KafkaClassicGroupCoordinator } from '../dist/broker/classic-group-coordinator.js';
import {
  coordinatorNotAvailable, fencedInstanceId, illegalGeneration, inconsistentGroupProtocol,
  rebalanceInProgress, unknownMemberId,
} from '../dist/protocol/error-codes.js';

function fixture(t) {
  const groups = new Map();
  const context = {
    groups, offsetGroupEmptySince: new Map(), brokerNodeId: 1,
    memberIdSequence: { value: 0 }, pendingClassicMemberIds: new Map(),
    pendingClassicGroupTombstones: new Map(), pendingGroupDeletions: new Map(),
    consumerGroups: new Map(), shareGroups: new Map(), streamsGroups: new Map(), classicGroupMaxSize: 10,
    isClosed: () => false,
    isCoordinatorAvailable: () => true,
    offsetLogNeedsRecovery: () => false,
    refreshOffsetLogPartition: async () => {},
    acquireStreamsTopologyDescriptionOperation: async () => () => {},
    partitionFor: () => 0,
    withOffsetPartitionMutation: async (_partition, operation) => operation(),
    appendClassicGroupMetadata: async () => true,
    queueClassicGroupMetadataTombstone: () => {},
  };
  const coordinator = new KafkaClassicGroupCoordinator(context, 60_000);
  const group = {
    groupId: 'group', members: new Map(), joinWaiters: [], syncWaiters: [], assignments: new Map(),
    state: 'preparing', generationId: 1, leaderId: 'a', protocolType: 'consumer', protocolName: '',
    currentStateTimestamp: -1n, persisted: false, rebalanceTimer: undefined, initialRebalanceDelay: false,
  };
  groups.set(group.groupId, group);
  const member = (memberId, joined = true, groupInstanceId = null) => ({
    memberId, groupInstanceId, clientId: '', clientHost: '', protocolType: 'consumer',
    protocols: new Map([['range', Uint8Array.of(1)]]), sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 60_000,
    joined, assignment: new Uint8Array(), heartbeatTimer: undefined,
  });
  t.after(() => {
    coordinator.close();
    for (const current of groups.values()) { coordinator.removeGroup(current, false); }
  });
  return { coordinator, group, member, context };
}

test('rebalance waits for a joined member and elects the joined leader', (t) => {
  const { coordinator, group, member } = fixture(t);
  const first = member('a', false, 'static-a');
  const second = member('b', false, 'static-b');
  group.members.set('a', first);
  group.members.set('b', second);
  coordinator.completeRebalance(group);
  assert.ok(group.rebalanceTimer);
  clearTimeout(group.rebalanceTimer);
  group.rebalanceTimer = undefined;

  second.joined = true;
  let response;
  group.joinWaiters.push({ memberId: 'b', resolve: (result) => { response = result; } });
  coordinator.completeRebalance(group);
  assert.equal(group.leaderId, 'b');
  assert.equal(group.state, 'completing');
  assert.equal(response.leader, 'b');
  assert.deepEqual([...group.pendingSyncMemberIds], ['a', 'b']);
  coordinator.markSyncReceived(group, 'b');
  coordinator.markSyncReceived(group, 'a');
  assert.equal(group.syncTimer, undefined);
});

test('expired member reservations release pending joins in deadline order', async (t) => {
  const { coordinator, group, member } = fixture(t);
  group.members.set('existing', member('existing'));
  group.pendingJoinMemberIds = new Set();
  const first = coordinator.reserveMemberId(group.groupId, 60_000);
  const second = coordinator.reserveMemberId(group.groupId, 120_000);
  group.pendingJoinMemberIds.add(first);
  group.pendingJoinMemberIds.add(second);
  const completed = [];
  t.mock.method(coordinator, 'maybeCompleteRebalance', (current) => completed.push(current.groupId));
  const expire = (memberId) => coordinator.pendingClassicMemberIds.set(
    coordinator.classicMemberReservationKey(group.groupId, memberId), 0,
  );
  expire(first);
  coordinator.prunePendingClassicMemberIds();
  await nextTurn();
  assert.deepEqual([...group.pendingJoinMemberIds], [second]);
  assert.deepEqual(completed, []);
  expire(second);
  coordinator.prunePendingClassicMemberIds();
  await nextTurn();
  assert.deepEqual([...group.pendingJoinMemberIds], []);
  assert.deepEqual(completed, ['group']);
  assert.equal(coordinator.pendingClassicMemberIdsExpiryTimer, undefined);
});

test('an abandoned reservation completes a rebalance after the last member leaves', async (t) => {
  const { coordinator, group, context } = fixture(t);
  group.pendingJoinMemberIds = new Set();
  const memberId = coordinator.reserveMemberId(group.groupId, 60_000);
  group.pendingJoinMemberIds.add(memberId);
  coordinator.scheduleRebalance(group, 60_000);
  const append = t.mock.method(context, 'appendClassicGroupMetadata', async () => true);
  coordinator.pendingClassicMemberIds.set(coordinator.classicMemberReservationKey(group.groupId, memberId), 0);
  coordinator.prunePendingClassicMemberIds();
  await nextTurn();
  assert.equal(group.state, 'empty');
  assert.equal(group.generationId, 2);
  assert.equal(group.rebalanceTimer, undefined);
  assert.equal(group.pendingJoinMemberIds.size, 0);
  assert.equal(context.offsetGroupEmptySince.has(group.groupId), true);
  assert.equal(append.mock.callCount(), 1);
});

test('classic rebalance waits for an unjoined static member and ignores its old timer', async (t) => {
  const { coordinator, group, member } = fixture(t);
  const staticMember = member('a', false, 'static-a');
  group.members.set('a', staticMember);
  const timers = [];
  const nativeTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, delay, ...args) => {
    const handle = nativeTimeout(callback, delay, ...args);
    timers.push({ callback, handle });
    return handle;
  });
  try {
    coordinator.scheduleRebalance(group, 60_000);
    const first = timers[0];
    clearTimeout(first.handle);
    first.callback();
    await nextTurn();
    assert.equal(group.state, 'preparing');
    assert.equal(group.members.get('a'), staticMember);
    assert.equal(timers.length, 2);

    first.callback();
    await nextTurn();
    assert.equal(timers.length, 2);

    staticMember.joined = true;
    clearTimeout(timers[1].handle);
    timers[1].callback();
    await nextTurn();
    assert.equal(group.state, 'completing');
    assert.equal(group.leaderId, 'a');
  } finally {
    for (const { handle } of timers) { clearTimeout(handle); }
  }
});

test('stale sync deadlines leave current members intact', async (t) => {
  const { coordinator, group, member } = fixture(t);
  group.state = 'completing';
  group.members.set('a', member('a'));
  group.pendingSyncMemberIds = new Set(['missing']);
  const timers = [];
  const nativeTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, delay, ...args) => {
    const handle = nativeTimeout(callback, delay, ...args);
    timers.push({ callback, handle });
    return handle;
  });
  try {
    coordinator.armSyncTimeout(group, group.generationId, 60_000);
    clearTimeout(timers.at(-1).handle);
    timers.at(-1).callback();
    await nextTurn();
    assert.equal(group.members.size, 1);
    assert.equal(group.pendingSyncMemberIds.size, 0);

    group.pendingSyncMemberIds.add('a');
    coordinator.armSyncTimeout(group, group.generationId, 60_000);
    clearTimeout(timers.at(-1).handle);
    group.generationId += 1;
    timers.at(-1).callback();
    await nextTurn();
    assert.equal(group.members.size, 1);
  } finally {
    for (const { handle } of timers) { clearTimeout(handle); }
  }
});

test('removal preserves pending joins and restarts a stable group', async (t) => {
  const { coordinator, group, member } = fixture(t);
  group.state = 'stable';
  group.pendingJoinMemberIds = new Set(['joining']);
  assert.equal(await coordinator.rebalanceAfterMemberRemoval(group), true);
  assert.equal(group.state, 'preparing');
  assert.ok(group.rebalanceTimer);
  clearTimeout(group.rebalanceTimer);
  group.rebalanceTimer = undefined;

  group.pendingJoinMemberIds.clear();
  group.members.set('a', member('a'));
  group.state = 'stable';
  assert.equal(await coordinator.rebalanceAfterMemberRemoval(group), true);
  assert.equal(group.state, 'preparing');
  assert.equal(group.members.get('a').joined, false);
});

function joinRequest(overrides = {}) {
  return { groupId: 'group', memberId: '', groupInstanceId: null, protocolType: 'consumer',
    sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 60_000, apiVersion: 4,
    protocols: [{ name: 'range', metadata: Uint8Array.of(1) }], ...overrides };
}

test('stable classic members rejoin and static replacements roll back on persistence failure', async (t) => {
  const { coordinator, group, member, context } = fixture(t);
  group.state = 'stable';
  group.protocolName = 'range';
  const leader = member('a', true, 'static-a');
  const follower = member('b', true, 'static-b');
  leader.assignment = Uint8Array.of(2);
  follower.assignment = Uint8Array.of(3);
  group.members.set('a', leader);
  group.members.set('b', follower);
  group.assignments.set('a', leader.assignment);
  group.assignments.set('b', follower.assignment);

  const existing = await coordinator.joinGroup(joinRequest({ memberId: 'b', groupInstanceId: 'static-b' }));
  assert.equal(existing.errorCode, 0);
  assert.equal(existing.memberId, 'b');
  assert.equal(group.state, 'stable');

  context.appendClassicGroupMetadata = async () => {throw new Error('write failed');};
  const failed = await coordinator.joinGroup(joinRequest({ groupInstanceId: 'static-a' }));
  assert.equal(failed.errorCode, coordinatorNotAvailable);
  assert.equal(group.leaderId, 'a');
  assert.equal(group.members.get('a'), leader);
  assert.deepEqual([...group.assignments], [['a', leader.assignment], ['b', follower.assignment]]);

  context.appendClassicGroupMetadata = async () => true;
  const replaced = await coordinator.joinGroup(joinRequest({ groupInstanceId: 'static-a' }));
  assert.equal(replaced.errorCode, 0);
  assert.notEqual(replaced.memberId, 'a');
  assert.equal(group.leaderId, replaced.memberId);
  assert.equal(group.members.has('a'), false);
  assert.deepEqual(group.assignments.get(replaced.memberId), Uint8Array.of(2));
  assert.equal(group.state, 'stable');
});

test('classic sync validates membership and releases a cancelled follower', async (t) => {
  const { coordinator, group, member, context } = fixture(t);
  group.state = 'completing';
  group.protocolName = 'range';
  group.members.set('a', member('a', true, 'static-a'));
  group.members.set('b', member('b', true, 'static-b'));
  const request = { groupId: 'group', memberId: 'b', groupInstanceId: 'static-b',
    generationId: group.generationId, protocolType: 'consumer', protocolName: 'range', assignments: [] };
  for (const [change, code] of [
    [{ memberId: 'missing' }, unknownMemberId], [{ groupInstanceId: 'wrong' }, fencedInstanceId],
    [{ generationId: 0 }, illegalGeneration], [{ protocolName: 'other' }, inconsistentGroupProtocol],
  ]) {
    assert.equal((await coordinator.syncGroup({ ...request, ...change })).errorCode, code);
  }
  group.state = 'preparing';
  assert.equal((await coordinator.syncGroup(request)).errorCode, rebalanceInProgress);
  group.state = 'completing';

  const controller = new AbortController();
  const pending = coordinator.syncGroup(request, controller.signal);
  await nextTurn();
  assert.equal(group.syncWaiters.length, 1);
  controller.abort();
  assert.equal((await pending).errorCode, coordinatorNotAvailable);
  assert.equal(group.syncWaiters.length, 0);

  context.appendClassicGroupMetadata = async () => false;
  const failed = await coordinator.syncGroup({ ...request, memberId: 'a', groupInstanceId: 'static-a' });
  assert.equal(failed.errorCode, coordinatorNotAvailable);
});

test('classic group requests follow a coordinator change during offset recovery', async (t) => {
  const { coordinator, context } = fixture(t);
  let available = true;
  context.isCoordinatorAvailable = () => available;
  context.offsetLogNeedsRecovery = () => true;
  context.refreshOffsetLogPartition = async () => { available = false; };
  const join = joinRequest();
  const sync = { groupId: 'group', memberId: 'a', generationId: 1, assignments: [] };
  const leave = { groupId: 'group', members: [{ memberId: 'a' }] };
  for (const operation of [() => coordinator.joinGroup(join), () => coordinator.syncGroup(sync), () => coordinator.leaveGroup(leave)]) {
    available = true;
    assert.equal((await operation()).errorCode, coordinatorNotAvailable);
  }
  available = true;
  context.refreshOffsetLogPartition = async () => { throw new Error('recovery failed'); };
  for (const operation of [() => coordinator.joinGroup(join), () => coordinator.syncGroup(sync), () => coordinator.leaveGroup(leave)]) {
    assert.equal((await operation()).errorCode, coordinatorNotAvailable);
  }
});

test('classic requests use the consumer protocol when a group changes during recovery', async (t) => {
  const { coordinator, context } = fixture(t);
  const joined = { errorCode: 0, memberId: 'consumer' };
  const synced = { errorCode: 0, assignment: Uint8Array.of(1) };
  const left = { errorCode: 0, members: [] };
  const calls = [];
  context.offsetLogNeedsRecovery = () => true;
  context.refreshOffsetLogPartition = async () => { context.consumerGroups.set('group', { members: new Map([['consumer', {}]]) }); };
  context.joinConsumerGroupClassicProtocol = async (request) => { calls.push(request); return joined; };
  context.syncConsumerGroupClassicProtocol = async (request) => { calls.push(request); return synced; };
  context.leaveConsumerGroupClassicProtocol = async (request) => { calls.push(request); return left; };
  context.heartbeatConsumerGroupClassicProtocol = (request) => { calls.push(request); return 0; };
  const join = joinRequest();
  const sync = { groupId: 'group', memberId: 'consumer', generationId: 1, assignments: [] };
  const leave = { groupId: 'group', members: [{ memberId: 'consumer' }] };
  const heartbeat = { groupId: 'group', memberId: 'consumer', generationId: 1 };
  assert.equal(await coordinator.joinGroup(join), joined);
  assert.equal(await coordinator.leaveGroup(leave), left);
  assert.equal(await coordinator.syncGroup(sync), synced);
  context.consumerGroups.clear();
  assert.equal(await coordinator.syncGroup(sync), synced);
  context.consumerGroups.clear();
  assert.equal(await coordinator.leaveGroup(leave), left);
  assert.equal(coordinator.heartbeat(heartbeat), 0);
  assert.deepEqual(calls, [join, leave, sync, sync, leave, heartbeat]);
});
