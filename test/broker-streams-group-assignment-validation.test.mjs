import assert from 'node:assert/strict';
import test from 'node:test';
import {
  computeStreamsGroupTargetAssignments, newStreamsGroupMemberState, newStreamsGroupState,
} from '../dist/broker/streams-group-state.js';

const task = (...partitions) => ({ subtopologyId: 'source', partitions });
const member = (activeTasks = [], standbyTasks = []) => ({ activeTasks, standbyTasks });

function fixture({ stateful = true, processes = {}, sourceAvailable = true } = {}) {
  const group = newStreamsGroupState('streams');
  group.topology = { epoch: 1, subtopologies: [{ subtopologyId: 'source', sourceTopics: ['orders'],
    sourceTopicRegex: [], repartitionSinkTopics: [], repartitionSourceTopics: [], copartitionGroups: [],
    stateChangelogTopics: stateful ? [{ name: 'state', partitions: 2, replicationFactor: 1, topicConfigs: [] }] : [] }] };
  for (const id of ['a', 'b', 'c']) {
    const state = newStreamsGroupMemberState();
    state.metadata = { instanceId: null, rackId: null, processId: processes[id] ?? id, clientTags: [] };
    group.members.set(id, state);
  }
  const logManager = {
    getTopicId: () => '00000000-0000-0000-0000-000000000001',
    getTopicPartitionMetadata: (name) => name === 'orders' && !sourceAvailable ? [] : [{ partition: 0 }, { partition: 1 }],
    listTopics: () => [{ name: 'orders' }, { name: 'state' }],
  };
  return (assign, replicas = 1) => computeStreamsGroupTargetAssignments(group, logManager,
    { name: 'custom', assign }, { numStandbyReplicas: replicas, rackAwareAssignmentTags: [] }, []);
}

function assignments(a = member([task(0, 1)]), b = member(), c = member()) {
  return { members: new Map([['a', a], ['b', b], ['c', c]]) };
}

test('Streams assignments wait for missing source partitions', () => {
  const compute = fixture({sourceAvailable: false});
  const result = compute(() => {throw new Error('Assignor ran before source topics were ready');});
  assert.equal(result.validatedTopologyEpoch, -1);
  assert.deepEqual([...result.assignments.values()], Array.from({length: 3}, () => ({
    activeTasks: [], standbyTasks: [], warmupTasks: [],
  })));
});

test('custom Streams assignors receive topology and member state', () => {
  const compute = fixture();
  const result = compute((spec, topology) => {
    assert.deepEqual(spec.memberIds(), ['a', 'b', 'c']);
    assert.equal(spec.memberMetadata('a').processId, 'a');
    assert.deepEqual(spec.memberAssignmentState('a').activeTasks, []);
    assert.throws(() => spec.memberMetadata('missing'), /Unknown Streams group member/u);
    assert.throws(() => spec.memberAssignmentState('missing'), /Unknown Streams group member/u);
    assert.deepEqual(topology.subtopologies(), ['source']);
    assert.equal(topology.maxNumInputPartitions('source'), 2);
    assert.equal(topology.isStateful('source'), true);
    assert.equal(topology.maxNumInputPartitions('missing'), 0);
    return assignments(member([task(0, 1)]), member([], [task(0, 1)]));
  });
  assert.equal(result.validatedTopologyEpoch, 1);
  assert.equal(result.assignorName, 'custom');
  assert.deepEqual(result.assignments.get('a').activeTasks, [task(0, 1)]);
  assert.deepEqual(result.assignments.get('b').standbyTasks, [task(0, 1)]);
});

test('custom Streams assignments validate complete and distinct task ownership', () => {
  const compute = fixture();
  const cases = [
    [null, /must return a member assignment map/u],
    [{ members: {} }, /must return a member assignment map/u],
    [{ members: new Map([['unknown', member()]]) }, /unknown member/u],
    [assignments({ activeTasks: null, standbyTasks: [] }), /invalid assignments/u],
    [{ members: new Map([['a', member([task(0, 1)])]]) }, /omitted member/u],
    [assignments(member([task(0)])), /omitted active task/u],
    [assignments(member([task(0, 1)]), member([task(0)])), /active task .* more than once/u],
    [assignments(member([task(0, 1)]), member([], [task(0), task(0)])), /standby task .* more than once/u],
    [assignments(member([task(0, 1)]), member([], [task(0)]), member([], [task(0)])), /invalid standby replicas/u],
    [assignments(member([task(0, 0, 1)])), /unknown or invalid task/u],
    [assignments(member([task(0, 2)])), /unknown or invalid task/u],
    [assignments(member([task()])), /unknown or invalid task/u],
    [assignments(member([{ subtopologyId: 'missing', partitions: [0] }])), /unknown or invalid task/u],
  ];
  for (const [assignment, message] of cases) {
    assert.throws(() => compute(() => assignment), message);
  }
  assert.throws(() => fixture({ stateful: false })(() => assignments(member([task(0, 1)]), member([], [task(0)]))),
    /stateless task as standby/u);
  assert.throws(() => fixture({ processes: { b: 'a' } })(() => assignments(member([task(0, 1)]), member([], [task(0)]))),
    /multiple members in one process/u);
});
