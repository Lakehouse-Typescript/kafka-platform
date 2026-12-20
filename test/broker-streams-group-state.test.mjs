import assert from 'node:assert/strict';
import test from 'node:test';
import {
  newStreamsGroupMemberState, newStreamsGroupState, streamsCurrentAssignmentsEqual,
  reconcileStreamsCurrentAssignment, streamsOwnedTasksFitAssignment, streamsOwnedTasksFromHeartbeat,
  streamsGroupEndpointPartitions, streamsGroupHeartbeatEndpointInformation, streamsGroupHeartbeatUserEndpoint,
  streamsTargetAssignmentsEqual,
} from '../dist/broker/streams-group-state.js';

const tasks = (partitions, subtopologyId = '0') => [{ subtopologyId, partitions }];

test('task reconciliation waits for revocations and reports ownership by role', () => {
  const target = {activeTasks: tasks([0, 1]), standbyTasks: tasks([2]), warmupTasks: tasks([3])};
  const current = reconcileStreamsCurrentAssignment(null, target, 2, new Set(), null);
  assert.equal(current.memberEpoch, 2);
  const owned = streamsOwnedTasksFromHeartbeat(target);
  assert.deepEqual([...owned], ['active:1:0:0', 'active:1:0:1', 'standby:1:0:2', 'warmup:1:0:3']);
  assert.equal(streamsOwnedTasksFromHeartbeat({...target, warmupTasks: null}), null);
  assert.equal(streamsOwnedTasksFitAssignment(target, current), true);
  assert.equal(streamsOwnedTasksFitAssignment({...target, warmupTasks: null}, current), false);
  assert.equal(streamsOwnedTasksFitAssignment({...target, standbyTasks: tasks([3])}, current), false);

  const reduced = {activeTasks: tasks([1]), standbyTasks: [], warmupTasks: []};
  const revoking = reconcileStreamsCurrentAssignment(current, reduced, 3, new Set(), owned);
  assert.equal(revoking.state, 2);
  assert.equal(revoking.memberEpoch, 2);
  assert.deepEqual(revoking.activeTasksPendingRevocation[0].partitions, [0]);
  assert.deepEqual(revoking.standbyTasksPendingRevocation[0].partitions, [2]);
  assert.deepEqual(revoking.warmupTasksPendingRevocation[0].partitions, [3]);
  assert.equal(reconcileStreamsCurrentAssignment(revoking, reduced, 3, new Set(), null), revoking);
  const released = reconcileStreamsCurrentAssignment(revoking, reduced, 3, new Set(), new Set());
  assert.equal(released.state, 1);
  assert.equal(released.memberEpoch, 3);
  assert.deepEqual(released.activeTasks[0].partitions, [1]);
});

test('endpoint metadata combines source partitions across members and omits unavailable partitions', () => {
  const group = newStreamsGroupState('streams');
  group.endpointInformationEpoch = 4;
  group.topology = { epoch: 1, subtopologies: [{
    subtopologyId: '0', sourceTopics: ['orders'], sourceTopicRegex: ['^payments-.*'],
    repartitionSourceTopics: [{ name: 'repartition' }], stateChangelogTopics: [],
    repartitionSinkTopics: [], copartitionGroups: [],
  }] };
  const member = (endpoint, assignment) => ({
    ...newStreamsGroupMemberState(), metadata: { userEndpoint: endpoint }, currentAssignment: assignment,
  });
  const assignment = (activeTasks, standbyTasks = [], warmupTasks = []) => ({ activeTasks, standbyTasks, warmupTasks });
  const west = { host: 'west', port: 8080 };
  const east = { host: 'east', port: 8081 };
  group.members.set('a', member(west, assignment(tasks([0, 2]), tasks([1]))));
  group.members.set('b', member(west, assignment(tasks([1]), [], tasks([0]))));
  group.members.set('c', member(east, null));
  group.members.set('d', member(null, assignment(tasks([0]))));
  const counts = { orders: 3, 'payments-eu': 2, repartition: 1 };
  const manager = {
    listTopics: () => Object.keys(counts).map((name) => ({ name })),
    getTopicPartitionMetadata: (name) => Array(counts[name] ?? 0).fill(null),
  };
  const endpoints = [
    { userEndpoint: east, activePartitions: [], standbyPartitions: [] },
    { userEndpoint: west, activePartitions: [
      { topic: 'orders', partitions: [0, 1, 2] }, { topic: 'payments-eu', partitions: [0, 1] },
      { topic: 'repartition', partitions: [0] },
    ], standbyPartitions: [
      { topic: 'orders', partitions: [0, 1] }, { topic: 'payments-eu', partitions: [0, 1] },
      { topic: 'repartition', partitions: [0] },
    ] },
  ];
  assert.deepEqual(streamsGroupEndpointPartitions(group, manager), endpoints);
  assert.deepEqual(streamsGroupHeartbeatEndpointInformation({ endpointInformationEpoch: 3 }, group, manager), {
    endpointInformationEpoch: 4, partitionsByUserEndpoint: endpoints,
  });
  assert.deepEqual(streamsGroupHeartbeatEndpointInformation({ endpointInformationEpoch: 4 }, group, manager), {
    endpointInformationEpoch: 4, partitionsByUserEndpoint: null,
  });
  assert.deepEqual(streamsGroupHeartbeatEndpointInformation({ endpointInformationEpoch: 0 }, undefined, manager), {
    endpointInformationEpoch: 0, partitionsByUserEndpoint: null,
  });
});

test('endpoint and assignment comparisons preserve missing and changed state', () => {
  const endpoint = { host: 'streams', port: 8080 };
  assert.equal(streamsGroupHeartbeatUserEndpoint({ memberEpoch: 0, userEndpoint: null }, { userEndpoint: endpoint }), null);
  assert.deepEqual(streamsGroupHeartbeatUserEndpoint({ memberEpoch: 1, userEndpoint: null }, { userEndpoint: endpoint }), endpoint);
  assert.equal(streamsGroupHeartbeatUserEndpoint({ memberEpoch: 1, userEndpoint: null }, undefined), null);
  const updated = streamsGroupHeartbeatUserEndpoint({ memberEpoch: 1, userEndpoint: endpoint }, null);
  assert.deepEqual(updated, endpoint);
  assert.notEqual(updated, endpoint);

  const assignment = { activeTasks: tasks([0]), standbyTasks: [], warmupTasks: [] };
  const current = new Map([['a', assignment]]);
  assert.equal(streamsTargetAssignmentsEqual(current, new Map([['a', structuredClone(assignment)]])), true);
  assert.equal(streamsTargetAssignmentsEqual(current, new Map()), false);
  assert.equal(streamsTargetAssignmentsEqual(current, new Map([['b', assignment]])), false);
  assert.equal(streamsTargetAssignmentsEqual(current, new Map([['a', { ...assignment, activeTasks: tasks([1]) }]])), false);
  assert.equal(streamsCurrentAssignmentsEqual(null, undefined), false);
  assert.equal(streamsCurrentAssignmentsEqual(assignment, structuredClone(assignment)), true);
  assert.equal(streamsCurrentAssignmentsEqual(assignment, { ...assignment, activeTasks: tasks([1]) }), false);
});
