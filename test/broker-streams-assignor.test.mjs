import assert from 'node:assert/strict';
import test from 'node:test';
import {
  createKafkaStreamsGroupAssignmentSettings, hasInvalidKafkaStreamsGroupSettings, KafkaStreamsStickyTaskAssignor,
} from '../dist/broker/streams-group-assignor.js';

const task = { subtopologyId: '0', partitions: [0] };
const offset = (value) => [{ subtopologyId: '0', partition: 0, offset: BigInt(value) }];

function assign({ tags = [], states = {}, members = ['a', 'b', 'c'], processes = {}, zones = {}, partitions = 1,
  stateful = true, replicas = 1 } = {}) {
  const spec = {
    memberIds: () => members,
    memberMetadata: (memberId) => ({ memberId, processId: processes[memberId] ?? memberId, instanceId: null,
      rackId: null, clientTags: zones[memberId] === undefined ? [] : [{ key: 'zone', value: zones[memberId] }] }),
    memberAssignmentState: (memberId) => ({ activeTasks: [], standbyTasks: [], taskOffsets: [], taskEndOffsets: [],
      ...states[memberId] }),
    configs: () => ({ numStandbyReplicas: replicas, rackAwareAssignmentTags: tags }),
  };
  const topology = { subtopologies: () => ['0'], maxNumInputPartitions: () => partitions, isStateful: () => stateful };
  return new KafkaStreamsStickyTaskAssignor().assign(spec, topology).members;
}

test('Streams standby assignment prioritizes rack diversity and then previous ownership', () => {
  const states = { a: { activeTasks: [task] }, b: { standbyTasks: [task] } };
  const zones = { a: 'west', b: 'west', c: 'east' };
  const diverse = assign({ states, zones, tags: ['client.tag.zone'] });
  assert.deepEqual(diverse.get('a').activeTasks, [task]);
  assert.deepEqual(diverse.get('c').standbyTasks, [task]);
  assert.deepEqual(diverse.get('b').standbyTasks, []);
  const sticky = assign({ states, zones });
  assert.deepEqual(sticky.get('b').standbyTasks, [task]);
});

test('Streams standby assignment uses recovery lag and separates processes', () => {
  const states = { a: { activeTasks: [task] },
    b: { taskOffsets: offset(10), taskEndOffsets: offset(100) },
    c: { taskOffsets: offset(90), taskEndOffsets: offset(100) } };
  assert.deepEqual(assign({ states }).get('c').standbyTasks, [task]);
  assert.deepEqual(assign({ states: { ...states, b: { taskOffsets: offset(10) },
    c: { taskOffsets: offset(90) } } }).get('c').standbyTasks, [task]);
  const sameProcess = assign({ states, processes: { a: 'one', b: 'one', c: 'two' }, replicas: 2 });
  assert.deepEqual(sameProcess.get('b').standbyTasks, []);
  assert.deepEqual(sameProcess.get('c').standbyTasks, [task]);
  assert.ok([...assign({ stateful: false }).values()].every(({ standbyTasks }) => standbyTasks.length === 0));
  assert.equal(assign({ members: [] }).size, 0);
});

test('Streams standby assignment prefers a known offset when the other candidate has none', () => {
  for (const candidate of ['b', 'c']) {
    const assignments = assign({ states: {
      a: { activeTasks: [task] },
      [candidate]: { taskOffsets: offset(25) },
    } });
    assert.deepEqual(assignments.get(candidate).standbyTasks, [task]);
    assert.deepEqual(assignments.get(candidate === 'b' ? 'c' : 'b').standbyTasks, []);
  }
});

test('Streams keeps active and standby tasks on distinct processes as members leave', () => {
  const processes = new Map([['a-1', 'a'], ['a-2', 'a'], ['b-1', 'b'], ['c-1', 'c'], ['d-1', 'd']]);
  const tags = new Map([
    ['a-1', ['east', 'rack-1']], ['a-2', ['east', 'rack-1']], ['b-1', ['west', 'rack-2']],
    ['c-1', ['east', 'rack-3']], ['d-1', ['north', 'rack-4']],
  ]);
  const topology = {
    subtopologies: () => ['orders', 'payments', 'events'],
    maxNumInputPartitions: (id) => id === 'orders' ? 4 : 2,
    isStateful: (id) => id !== 'events',
  };
  const assignor = new KafkaStreamsStickyTaskAssignor();
  let previous = new Map();
  for (const members of [[...processes.keys()], ['d-1', 'c-1', 'b-1', 'a-2']]) {
    const spec = {
      memberIds: () => members,
      memberMetadata: (memberId) => ({ memberId, processId: processes.get(memberId), instanceId: null, rackId: null,
        clientTags: tags.get(memberId).map((value, index) => ({ key: index ? 'rack' : 'client.tag.zone', value })) }),
      memberAssignmentState: (memberId) => ({ activeTasks: [], standbyTasks: [], taskOffsets: [], taskEndOffsets: [],
        ...previous.get(memberId) }),
      configs: () => ({ numStandbyReplicas: 2, rackAwareAssignmentTags: ['client.tag.zone', 'rack'] }),
    };
    const assignments = assignor.assign(spec, topology).members;
    const tasks = new Map();
    for (const [memberId, { activeTasks, standbyTasks }] of assignments) {
      for (const [role, entries] of [['active', activeTasks], ['standby', standbyTasks]]) {
        for (const { subtopologyId, partitions } of entries) {
          for (const partition of partitions) {
            const key = `${subtopologyId}:${partition}`;
            const owners = tasks.get(key) ?? { active: [], standby: [] };
            owners[role].push(processes.get(memberId));
            tasks.set(key, owners);
          }
        }
      }
    }
    assert.equal(tasks.size, 8);
    for (const [key, { active, standby }] of tasks) {
      assert.equal(active.length, 1, key);
      assert.equal(standby.length, key.startsWith('events:') ? 0 : 2, key);
      assert.equal(new Set([...active, ...standby]).size, active.length + standby.length, key);
    }
    previous = assignments;
    assert.deepEqual(assignor.assign(spec, topology).members, assignments);
  }
});

test('Streams group settings validate assignors, plugins and replica limits', () => {
  const settings = { ...createKafkaStreamsGroupAssignmentSettings({}), streamsGroupHeartbeatIntervalMs: 1,
    streamsGroupSessionTimeoutMs: 1, streamsGroupMaxSize: 1, streamsGroupInternalTopicCreationTimeoutMs: 0,
    streamsGroupDefaultReplicationFactor: 1, streamsGroupTopologyDescriptionPlugin: undefined };
  assert.equal(hasInvalidKafkaStreamsGroupSettings(settings), false);
  for (const change of [{ streamsGroupAssignors: [] }, { streamsGroupAssignors: [{}] },
    { streamsGroupTopologyDescriptionPlugin: {} }, { streamsGroupNumStandbyReplicas: 3 },
    { streamsGroupRackAwareAssignmentTags: ['zone', 'zone'] }, { streamsGroupSessionTimeoutMs: 0 }]) {
    assert.equal(hasInvalidKafkaStreamsGroupSettings({ ...settings, ...change }), true);
  }
});
