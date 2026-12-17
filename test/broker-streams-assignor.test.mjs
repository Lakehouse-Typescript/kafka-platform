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
