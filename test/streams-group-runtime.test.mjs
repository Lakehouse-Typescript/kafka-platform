import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaBrokerError } from '../dist/errors.js';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import { compileKafkaStreamsTopicPattern } from '../dist/streams/streams-pattern.js';
import {
  createKafkaStreamsGroupTopology,
  createKafkaStreamsSubtopologyMapping,
  KafkaStreamsGroupMembership,
  topologyEpochForExistingGroup,
} from '../dist/streams/streams-group-runtime.js';

function topologyWithStore() {
  const builder = new KafkaStreamsBuilder();
  builder.stream('orders', { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde })
    .groupByKey().count({ storeName: 'counts' }).toStream().to('output');
  const topology = builder.build();
  return { topology, mapping: createKafkaStreamsSubtopologyMapping(topology) };
}

test('Streams group declares changelog partitions as undefined', () => {
  const { topology, mapping } = topologyWithStore();
  const metadata = new Map([['app-counts-changelog', {
    name: 'app-counts-changelog', partitions: 3, replicationFactor: 2, topicConfigs: [],
  }]]);
  const groupTopology = createKafkaStreamsGroupTopology(topology, mapping, 'app', 0, (name) => name, metadata);
  assert.deepEqual(groupTopology.subtopologies[0].stateChangelogTopics.map(({ name, partitions, replicationFactor }) =>
    ({ name, partitions, replicationFactor })), [{ name: 'app-counts-changelog', partitions: 0, replicationFactor: 2 }]);
});

test('Streams group copartitions repartitioned co-group inputs', () => {
  const builder = new KafkaStreamsBuilder();
  const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
  const left = builder.stream('left', serdes).selectKey(() => 'key').groupByKey();
  const right = builder.stream('right', serdes).selectKey(() => 'key').groupByKey();
  left.cogroup((_key, value, current) => current + value)
    .cogroup(right, (_key, value, current) => current + value)
    .aggregate(() => '', { storeName: 'combined', valueSerde: kafkaStreamsStringSerde }).toStream().to('out');
  const topology = builder.build();
  const physical = (name) => ['left', 'right'].includes(name) ? name : `app-${name}`;
  const repartitionNames = topology.repartitionTopics.map(({ name }) => physical(name));
  const info = new Map([...repartitionNames, 'app-combined-changelog'].map((name) => [name, {
    name, partitions: 2, replicationFactor: 1, topicConfigs: [],
  }]));
  const group = createKafkaStreamsGroupTopology(topology, createKafkaStreamsSubtopologyMapping(topology),
    'app', 0, physical, info);
  const combined = group.subtopologies.find(({ repartitionSourceTopics }) => repartitionSourceTopics.length === 2);
  assert.ok(combined);
  assert.deepEqual(combined.repartitionSourceTopics.map(({ name }) => name), repartitionNames);
  assert.deepEqual(combined.copartitionGroups, [{
    sourceTopics: [], sourceTopicRegex: [], repartitionSourceTopics: [0, 1],
  }]);
});

test('Streams group reuses the described epoch for configured changelog partitions and copartitioning', () => {
  const topic = { name: 'app-counts-changelog', partitions: 0, replicationFactor: 1, topicConfigs: [] };
  const subtopology = {
    subtopologyId: '0', sourceTopics: ['left', 'right'], sourceTopicRegex: [],
    stateChangelogTopics: [topic], repartitionSinkTopics: [], repartitionSourceTopics: [],
    copartitionGroups: [{ sourceTopics: [0, 1], sourceTopicRegex: [], repartitionSourceTopics: [] }],
  };
  const description = { epoch: 7, subtopologies: [{
    ...subtopology, stateChangelogTopics: [{ ...topic, partitions: 3 }],
  }] };
  assert.equal(topologyEpochForExistingGroup(description, { epoch: 0, subtopologies: [subtopology] }), 7);
  assert.equal(topologyEpochForExistingGroup(description, {
    epoch: 0, subtopologies: [{ ...subtopology, sourceTopics: ['different'] }],
  }), 8);
});

function membership(describeStreamsGroups) {
  return new KafkaStreamsGroupMembership({
    client: { admin: { groups: { describeStreamsGroups } } },
    applicationId: 'app', topology: { branches: [] }, mapping: { branchIds: [], groups: [] },
    internalPhysicalTopicNames: new Set(), stateChangelogReplicationFactor: 1,
    physicalTopicName: (name) => name, rebalanceTimeoutMs: 1, topologyDescriptionPushEnabled: false,
  });
}

test('Streams group preparation retries coordinator lookup and description', async () => {
  let calls = 0;
  const group = membership(async () => {
    calls += 1;
    if (calls === 1) { throw new KafkaBrokerError(15, 'Coordinator is starting'); }
    if (calls === 2) { return [{ errorCode: 14, errorMessage: null }]; }
    return [{ errorCode: 69, topology: null }];
  });
  await group.prepare(new AbortController().signal);
  assert.equal(calls, 3);
});

test('Streams group preparation stops retrying on cancellation or a permanent error', async () => {
  const controller = new AbortController();
  const reason = new Error('Stopped');
  const cancelled = membership(async () => {
    controller.abort(reason);
    throw new KafkaBrokerError(16, 'Coordinator moved');
  });
  await assert.rejects(cancelled.prepare(controller.signal), (cause) => cause === reason);
  const denied = membership(async () => [{ errorCode: 30, errorMessage: 'Access denied' }]);
  await assert.rejects(denied.prepare(new AbortController().signal),
    (cause) => cause instanceof KafkaBrokerError && cause.errorCode === 30);
});

function patternMembership(supportsPatterns, existingTopology = null, publishDescription = false) {
  const builder = new KafkaStreamsBuilder();
  builder.stream(/^orders-.+$/, { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde }).to('output');
  const topology = builder.build();
  const requests = [];
  const descriptions = [];
  const topics = [{ name: 'orders-b' }, { name: 'orders-a' }, { name: 'other' }, { name: 'orders-internal' }];
  const state = { activeTasks: null };
  const consumer = {
    assignment: [],
    listTopics: async () => topics,
    partitionsFor: async (name) => Array.from({ length: name === 'orders-b' ? 1 : 2 }, (_, partition) => ({ partition })),
    async assign(partitions) { this.assignment = partitions; },
  };
  const group = new KafkaStreamsGroupMembership({
    client: { fetchMetadata: async (names) => ({ topics: names.map((name) => ({
      name, errorCode: 0, partitions: [{ replicas: [1] }],
    })) }), admin: { groups: {
      describeStreamsGroups: async () => [{ errorCode: existingTopology === null ? 69 : 0, topology: existingTopology }],
      streamsGroupTopologyDescriptionUpdate: async (request) => { descriptions.push(request); return { errorCode: 0 }; },
      streamsGroupHeartbeat: async (request) => {
        requests.push(request);
        if (!supportsPatterns && requests.length === 1) {
          return { errorCode: 42, errorMessage: 'Regular expressions for source topics are not supported yet.' };
        }
        return {
          errorCode: 0, memberId: request.memberId, memberEpoch: 1, heartbeatIntervalMs: 1_000,
          endpointInformationEpoch: 0, activeTasks: state.activeTasks, standbyTasks: null, warmupTasks: null,
          status: null, partitionsByUserEndpoint: null, topologyDescriptionRequired: publishDescription,
        };
      },
    } } },
    consumer, applicationId: 'app', topology, mapping: createKafkaStreamsSubtopologyMapping(topology),
    topicPatternBranches: [{ branch: topology.branches[0],
      matchers: topology.branches[0].sourceTopicPatterns.map(compileKafkaStreamsTopicPattern) }],
    internalPhysicalTopicNames: new Set(['orders-internal']),
    stateChangelogReplicationFactor: 1, physicalTopicName: (name) => name, rebalanceTimeoutMs: 1_000,
    groupInstanceId: null, rackId: null, applicationServer: null, applicationConfig: {},
    topologyDescriptionPushEnabled: publishDescription, readTaskOffsets: async () => ({ taskOffsets: [], taskEndOffsets: [] }),
    setConsumerGroupMetadata: () => {}, clearConsumerGroupMetadata: () => {},
  });
  return { group, requests, topics, descriptions, consumer, state };
}

test('Streams groups preserve patterns when the coordinator supports them', async () => {
  const { group, requests } = patternMembership(true);
  const signal = new AbortController().signal;
  await group.prepare(signal);
  await group.join(signal);
  assert.equal(requests.length, 1);
  assert.deepEqual(requests[0].topology.subtopologies[0].sourceTopicRegex, ['^orders-.+$']);
});

test('Streams groups assign matching source partitions and discover new topics', async (t) => {
  const { group, consumer, topics, state } = patternMembership(true);
  state.activeTasks = [{ subtopologyId: '0', partitions: [0, 1, 2] }];
  topics.push({ name: null }, { name: 'orders-a' });
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const signal = new AbortController().signal;
  const sorted = () => consumer.assignment.map(({ topic, partition }) => `${topic}-${partition}`).sort();
  await group.prepare(signal);
  await group.join(signal);
  assert.equal(await group.applyAssignment(signal), true);
  assert.deepEqual(sorted(), ['orders-a-0', 'orders-a-1', 'orders-b-0']);
  topics.push({ name: 'orders-c' });
  now += 300_001;
  assert.equal(await group.applyAssignment(signal), true);
  assert.deepEqual(sorted(), ['orders-a-0', 'orders-a-1', 'orders-b-0', 'orders-c-0', 'orders-c-1']);
  await group.leave();
});

test('Streams groups assign resolved patterns without including internal topics', async () => {
  const { group, consumer, state } = patternMembership(false);
  state.activeTasks = [{ subtopologyId: '0', partitions: [0, 1] }];
  const signal = new AbortController().signal;
  await group.prepare(signal);
  await group.join(signal);
  await group.applyAssignment(signal);
  assert.deepEqual(consumer.assignment.map(({ topic, partition }) => `${topic}-${partition}`).sort(),
    ['orders-a-0', 'orders-a-1', 'orders-b-0']);
  await group.leave();
});

test('Streams groups resolve unsupported patterns and report subsequent changes', async (t) => {
  const { group, requests, topics } = patternMembership(false);
  const signal = new AbortController().signal;
  await group.prepare(signal);
  await group.join(signal);
  assert.equal(requests.length, 2);
  assert.deepEqual(requests[1].topology.subtopologies[0].sourceTopics, ['orders-a', 'orders-b']);
  assert.deepEqual(requests[1].topology.subtopologies[0].sourceTopicRegex, []);
  let now = Date.now() + 300_001;
  t.mock.method(Date, 'now', () => now);
  await group.applyAssignment(signal);
  topics.push({ name: 'orders-c' });
  now += 300_001;
  await assert.rejects(group.applyAssignment(signal), /source pattern matches changed/u);
});

test('Streams groups require matching startup snapshots when joining an existing group', async () => {
  const existing = { epoch: 3, subtopologies: [{
    subtopologyId: '0', sourceTopics: ['orders-a'], stateChangelogTopics: [],
    repartitionSinkTopics: [], repartitionSourceTopics: [],
  }] };
  const { group, requests } = patternMembership(false, existing);
  const signal = new AbortController().signal;
  await group.prepare(signal);
  await assert.rejects(group.join(signal), /source patterns differ from the existing group/u);
  assert.equal(requests.length, 1);
});

test('Streams groups explain an empty startup pattern snapshot', async () => {
  const { group, topics } = patternMembership(false);
  topics.splice(0, topics.length, { name: 'other' });
  const signal = new AbortController().signal;
  await group.prepare(signal);
  await assert.rejects(group.join(signal), /source patterns matched no topics/u);
});

test('resolved source patterns preserve copartition indexes and deduplicate overlapping topics', async () => {
  const { group } = patternMembership(false);
  const unchanged = { subtopologyId: '1', sourceTopics: ['fixed'], sourceTopicRegex: [],
    stateChangelogTopics: [], repartitionSinkTopics: [], repartitionSourceTopics: [], copartitionGroups: [] };
  const repartition = { name: 'internal', partitions: 2, replicationFactor: 1, topicConfigs: [] };
  const topology = { epoch: 4, subtopologies: [{
    ...unchanged, subtopologyId: '0', sourceTopics: ['orders-a', 'fixed'],
    sourceTopicRegex: ['^orders-.+$', '.+-b$'],
    copartitionGroups: [{ sourceTopics: [1], sourceTopicRegex: [0, 1], repartitionSourceTopics: [0] }],
    repartitionSourceTopics: [repartition],
  }, unchanged, {
    ...unchanged, subtopologyId: '2', sourceTopics: [], sourceTopicRegex: ['^missing$'],
    repartitionSourceTopics: [repartition],
  }] };
  const resolved = await group.resolvePatternTopics(topology, new AbortController().signal);
  assert.deepEqual(resolved.subtopologies[0].sourceTopics, ['orders-a', 'fixed', 'orders-b']);
  assert.deepEqual(resolved.subtopologies[0].sourceTopicRegex, []);
  assert.deepEqual(resolved.subtopologies[0].copartitionGroups, [{
    sourceTopics: [1, 0, 2], sourceTopicRegex: [], repartitionSourceTopics: [0],
  }]);
  assert.deepEqual(resolved.subtopologies[1], unchanged);
  assert.deepEqual(resolved.subtopologies[2].sourceTopics, []);
  assert.deepEqual(resolved.subtopologies[2].repartitionSourceTopics, [repartition]);
  assert.deepEqual(topology.subtopologies[0].sourceTopicRegex, ['^orders-.+$', '.+-b$']);
});

test('Streams groups publish resolved sources in topology descriptions', async () => {
  const { group, descriptions } = patternMembership(false, null, true);
  const signal = new AbortController().signal;
  await group.prepare(signal);
  await group.join(signal);
  assert.deepEqual(descriptions[0].topologyDescription.subtopologies[0].nodes[0].sourceTopics, ['orders-a', 'orders-b']);
});

function runtimeMembership(overrides = {}) {
  const builder = new KafkaStreamsBuilder();
  builder.stream('orders', { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde }).to('output');
  const topology = builder.build();
  const requests = [];
  const updates = [];
  const assignments = [];
  const metadata = [];
  const logs = [];
  const consumer = {
    assignment: [],
    async partitionsFor() { return [{ partition: 0 }, { partition: 1 }]; },
    async assign(partitions) { this.assignment = partitions; assignments.push(partitions); },
    setStreamsGroupMetadata(id, epoch) { metadata.push([id, epoch]); },
    clearStreamsGroupMetadata() { metadata.push(null); },
  };
  const groups = {
    async describeStreamsGroups() { return [{ errorCode: 69, topology: null }]; },
    async streamsGroupHeartbeat(request) {
      requests.push(request);
      return {
        errorCode: 0, memberId: request.memberId, memberEpoch: 1, heartbeatIntervalMs: 1,
        endpointInformationEpoch: 0, activeTasks: null, standbyTasks: null, warmupTasks: null,
        status: null, partitionsByUserEndpoint: null, taskOffsetIntervalMs: 1,
      };
    },
    async streamsGroupTopologyDescriptionUpdate(request) { updates.push(request); return { errorCode: 0 }; },
    ...overrides.groups,
  };
  const group = new KafkaStreamsGroupMembership({
    client: { admin: { groups } }, consumer, applicationId: 'app', topology,
    mapping: createKafkaStreamsSubtopologyMapping(topology), topicPatternBranches: [],
    internalPhysicalTopicNames: new Set(), stateChangelogReplicationFactor: 1,
    physicalTopicName: (name) => name, rebalanceTimeoutMs: 1_000,
    groupInstanceId: null, rackId: 'rack-a', applicationServer: null,
    applicationConfig: { 'client.tag.zone': 'west', 'client.tag.a': 1, ignored: true },
    topologyDescriptionPushEnabled: false,
    readTaskOffsets: async () => ({ taskOffsets: [], taskEndOffsets: [] }),
    onLog: (event) => logs.push(event), ...overrides.options,
  });
  return { group, groups, topology, consumer, requests, updates, assignments, metadata, logs };
}

test('Streams heartbeats stop before sending when cancellation arrives during preparation', async () => {
  for (const duringPreparation of [false, true]) {
    const controller = new AbortController();
    const fixture = runtimeMembership({options: {readTaskOffsets: async () => {
      controller.abort();
      return {taskOffsets: [], taskEndOffsets: []};
    }}});
    await fixture.group.prepare(controller.signal);
    if (!duringPreparation) {controller.abort();}
    await fixture.group.sendHeartbeat(controller.signal);
    assert.deepEqual(fixture.requests, []);
  }
});

test('Streams heartbeats reuse offset snapshots only for the same task assignment', async () => {
  const failure = new Error('offsets unavailable');
  const snapshot = {
    taskOffsets: [{ subtopologyId: '0', partition: 0, offset: 4n }],
    taskEndOffsets: [{ subtopologyId: '0', partition: 0, offset: 8n }],
  };
  let unavailable = true;
  const { group, logs } = runtimeMembership({ options: { readTaskOffsets: async () => {
    if (unavailable) {throw failure;}
    return snapshot;
  } } });
  const signal = new AbortController().signal;
  await group.prepare(signal);
  const initial = await group.createHeartbeatRequest(signal);
  assert.deepEqual(initial.request.taskOffsets, []);
  assert.deepEqual(initial.request.taskEndOffsets, []);
  unavailable = false;
  const read = await group.createHeartbeatRequest(signal);
  assert.deepEqual(read.request.taskOffsets, snapshot.taskOffsets);
  group.memberEpoch = 1;
  group.lastSentAssignment = read.assignmentSignature;
  unavailable = true;
  const cached = await group.createHeartbeatRequest(signal);
  assert.deepEqual(cached.request.taskOffsets, snapshot.taskOffsets);
  assert.deepEqual(cached.request.taskEndOffsets, snapshot.taskEndOffsets);
  group.activeTaskIds.add('0_1');
  const changed = await group.createHeartbeatRequest(signal);
  assert.equal(changed.request.taskOffsets, null);
  assert.equal(changed.request.taskEndOffsets, null);
  assert.equal(logs.filter(({ cause }) => cause === failure).length, 3);
});

test('Streams membership applies task assignments, refreshes them, and leaves', async () => {
  const fixture = runtimeMembership();
  const heartbeat = fixture.groups.streamsGroupHeartbeat;
  fixture.groups.streamsGroupHeartbeat = async (request) => ({
    ...await heartbeat(request),
    activeTasks: [{ subtopologyId: '0', partitions: [1, 0, 3] }],
    standbyTasks: [{ subtopologyId: '0', partitions: [2] }],
    warmupTasks: [{ subtopologyId: '0', partitions: [4] }],
    partitionsByUserEndpoint: [{ userEndpoint: { host: 'host', port: 8080 },
      activePartitions: [{ topic: 'orders', partitions: [0] }], standbyPartitions: [] }],
  });
  const signal = new AbortController().signal;
  await fixture.group.prepare(signal);
  await fixture.group.join(signal);
  assert.equal(fixture.group.isJoined, true);
  assert.deepEqual(fixture.requests[0].clientTags, [{ key: 'a', value: '1' }, { key: 'zone', value: 'west' }]);
  assert.equal(await fixture.group.applyAssignment(signal), true);
  assert.deepEqual(fixture.consumer.assignment, [{ topic: 'orders', partition: 1 }, { topic: 'orders', partition: 0 }]);
  assert.equal(fixture.group.isBranchTaskActive(fixture.topology.branches[0], 1), true);
  assert.equal(fixture.group.isBranchTaskAssigned(fixture.topology.branches[0], 2), true);
  assert.deepEqual([...fixture.group.assignedTaskIds].sort(), ['0_0', '0_1', '0_2', '0_3', '0_4']);
  assert.deepEqual(fixture.group.partitionsByUserEndpoint[0].activePartitions[0].partitions, [0]);
  fixture.group.requestAssignmentRefresh();
  assert.equal(await fixture.group.applyAssignment(signal), true);
  assert.equal(fixture.assignments.length, 2);
  await fixture.group.leave();
  assert.equal(fixture.requests.at(-1).memberEpoch, -1);
  assert.equal(fixture.group.isJoined, false);
  assert.equal(fixture.group.assignedTaskIds.size, 0);
  assert.equal(fixture.metadata.at(-1), null);
});

test('dynamic Streams members can stop locally while remaining in the group', async () => {
  const fixture = runtimeMembership();
  const signal = new AbortController().signal;
  await fixture.group.prepare(signal);
  await fixture.group.join(signal);
  const heartbeats = fixture.requests.length;
  await fixture.group.leave('REMAIN_IN_GROUP');
  assert.equal(fixture.requests.length, heartbeats);
  assert.equal(fixture.group.isJoined, false);
  assert.equal(fixture.group.assignedTaskIds.size, 0);
  assert.equal(fixture.metadata.at(-1), null);
});

test('Streams worker metadata follows the current consumer across worker changes', async () => {
  let current;
  const fixture = runtimeMembership({ options: { getConsumer: () => current } });
  const received = [];
  const replacement = {
    setStreamsGroupMetadata(id, epoch) {received.push([id, epoch]);},
    clearStreamsGroupMetadata() {received.push(null);},
  };
  current = fixture.consumer;
  const signal = new AbortController().signal;
  fixture.group.refreshWorkerConsumerMetadata();
  assert.equal(fixture.metadata.at(-1), null);
  await fixture.group.prepare(signal);
  await fixture.group.join(signal);
  const joinedMetadata = fixture.metadata.at(-1);
  assert.equal(joinedMetadata[1], 1);
  current = replacement;
  fixture.group.refreshWorkerConsumerMetadata();
  assert.deepEqual(received, [joinedMetadata]);
  await fixture.group.leave();
  assert.deepEqual(received, [joinedMetadata, null]);
});

test('Streams membership fences, retries and recovers a heartbeat loop', async () => {
  const fixture = runtimeMembership();
  const controller = new AbortController();
  const heartbeat = fixture.groups.streamsGroupHeartbeat;
  let calls = 0;
  fixture.groups.streamsGroupHeartbeat = async (request) => {
    calls += 1;
    if (calls === 2) {return { errorCode: 25 };}
    if (calls === 3) {
      assert.equal(request.memberEpoch, 0);
      throw new Error('connection lost');
    }
    if (calls === 4) {return { errorCode: 15 };}
    if (calls === 5) {controller.abort();}
    return heartbeat(request);
  };
  await fixture.group.prepare(controller.signal);
  await fixture.group.join(controller.signal);
  await fixture.group.startHeartbeatLoop(controller.signal);
  assert.equal(calls, 5);
  assert.ok(fixture.logs.some(({ message }) => message.includes('retry')));
  fixture.group.throwHeartbeatError();
});

test('Streams heartbeat cancellation stops a failing in-flight request without retrying', async () => {
  const fixture = runtimeMembership();
  const controller = new AbortController();
  await fixture.group.prepare(controller.signal);
  await fixture.group.join(controller.signal);
  fixture.group.heartbeatIntervalMs = 1;
  let attempts = 0;
  fixture.groups.streamsGroupHeartbeat = async () => {
    attempts += 1;
    controller.abort();
    throw new Error('request cancelled');
  };
  await fixture.group.startHeartbeatLoop(controller.signal);
  assert.equal(attempts, 1);
  assert.equal(fixture.logs.some(({ message }) => message.includes('retry')), false);
  fixture.group.throwHeartbeatError();
});

test('Streams membership reports invalid heartbeats and propagates permanent loop failures', async () => {
  const signal = new AbortController().signal;
  for (const response of [
    { errorCode: 30, errorMessage: 'denied' },
    { errorCode: 0, memberId: '', memberEpoch: 1, heartbeatIntervalMs: 1, endpointInformationEpoch: 0 },
    { errorCode: 0, memberId: 'other', memberEpoch: 1, heartbeatIntervalMs: 1, endpointInformationEpoch: 0 },
  ]) {
    const { group } = runtimeMembership({ groups: { async streamsGroupHeartbeat() { return response; } } });
    await group.prepare(signal);
    await assert.rejects(group.join(signal), /denied|invalid member metadata|changed the member ID/u);
  }
  const fixture = runtimeMembership();
  await fixture.group.prepare(signal);
  await fixture.group.join(signal);
  fixture.groups.streamsGroupHeartbeat = async () => ({ errorCode: 30, errorMessage: 'denied' });
  await fixture.group.startHeartbeatLoop(signal);
  assert.throws(() => fixture.group.throwHeartbeatError(), /denied/u);
  fixture.group.throwHeartbeatError();
});

test('Streams membership handles topology publication failures and static leave', async () => {
  const fixture = runtimeMembership({ options: { groupInstanceId: 'instance-a', topologyDescriptionPushEnabled: true } });
  const heartbeat = fixture.groups.streamsGroupHeartbeat;
  fixture.groups.streamsGroupHeartbeat = async (request) => ({ ...await heartbeat(request), topologyDescriptionRequired: true });
  fixture.groups.streamsGroupTopologyDescriptionUpdate = async () => { throw new Error('unavailable'); };
  const signal = new AbortController().signal;
  await fixture.group.prepare(signal);
  await fixture.group.join(signal);
  assert.ok(fixture.logs.some(({ message }) => message.includes('topology description')));
  fixture.groups.streamsGroupHeartbeat = async () => ({ errorCode: 30, errorMessage: 'leave denied' });
  await assert.rejects(fixture.group.leave(), /leave denied/u);
  assert.equal(fixture.group.isJoined, true);
  fixture.groups.streamsGroupHeartbeat = async (request) => { fixture.requests.push(request); return { errorCode: 25 }; };
  await fixture.group.leave();
  assert.equal(fixture.requests.at(-1).memberEpoch, -2);
  assert.equal(fixture.group.isJoined, false);
  await fixture.group.leave('REMAIN_IN_GROUP');
});

test('Streams membership rejoins after a fenced topology update and reports shutdown', async () => {
  let shutdowns = 0;
  const fixture = runtimeMembership({ options: {
    topologyDescriptionPushEnabled: true, onApplicationShutdown: () => {shutdowns += 1;},
  } });
  fixture.group.heartbeatIntervalMs = 1;
  const heartbeat = fixture.groups.streamsGroupHeartbeat;
  fixture.groups.streamsGroupHeartbeat = async (request) => ({
    ...await heartbeat(request), topologyDescriptionRequired: true, status: [{ statusCode: 4 }],
  });
  let updates = 0;
  fixture.groups.streamsGroupTopologyDescriptionUpdate = async () => ({ errorCode: ++updates === 1 ? 25 : 0 });
  const signal = new AbortController().signal;
  await fixture.group.prepare(signal);
  await fixture.group.join(signal);
  assert.equal(updates, 2);
  assert.deepEqual(fixture.requests.map(({ memberEpoch }) => memberEpoch), [0, 0]);
  assert.equal(shutdowns, 2);
  assert.equal(fixture.group.isJoined, true);
});

test('Streams membership retries connection and topology publication failures', async () => {
  const fixture = runtimeMembership({ options: { topologyDescriptionPushEnabled: true } });
  fixture.group.heartbeatIntervalMs = 1;
  const heartbeat = fixture.groups.streamsGroupHeartbeat;
  const connectionFailure = new Error('connection unavailable');
  let calls = 0;
  fixture.groups.streamsGroupHeartbeat = async (request) => {
    if (++calls === 1) {throw connectionFailure;}
    return { ...await heartbeat(request), topologyDescriptionRequired: true };
  };
  let updates = 0;
  fixture.groups.streamsGroupTopologyDescriptionUpdate = async () => ({ errorCode: ++updates === 1 ? 30 : 0 });
  const signal = new AbortController().signal;
  await fixture.group.prepare(signal);
  await fixture.group.join(signal);
  assert.ok(fixture.logs.some(({ cause }) => cause === connectionFailure));
  assert.ok(fixture.logs.some(({ cause }) => cause instanceof KafkaBrokerError && cause.errorCode === 30));
  fixture.group.requestApplicationShutdown();
  await fixture.group.sendHeartbeat(signal);
  assert.equal(fixture.requests.at(-1).shutdownApplication, true);
  assert.equal(updates, 2);
  await fixture.group.sendHeartbeat(signal);
  assert.equal(updates, 2);
  await assert.rejects(membership(async () => []).prepare(signal), /omitted the application group/u);
});

test('Streams membership reports missing topology, process identity and invalid tasks', async () => {
  const signal = new AbortController().signal;
  let processId = '';
  const fixture = runtimeMembership({ options: { getProcessId: () => processId } });
  await assert.rejects(fixture.group.sendHeartbeat(signal), /topology has not been prepared/u);
  await fixture.group.prepare(signal);
  await assert.rejects(fixture.group.join(signal), /process identity is not initialized/u);
  processId = 'worker';
  await fixture.group.join(signal);
  processId = '';
  await assert.rejects(fixture.group.leave(), /process identity is not initialized/u);
  processId = 'worker';

  const heartbeat = fixture.groups.streamsGroupHeartbeat;
  for (const task of [{ subtopologyId: '9', partitions: [0] }, { subtopologyId: '0', partitions: [-1] }]) {
    fixture.groups.streamsGroupHeartbeat = async (request) => ({ ...await heartbeat(request), activeTasks: [task] });
    await fixture.group.sendHeartbeat(signal);
    await assert.rejects(fixture.group.applyAssignment(signal), /assigned invalid task/u);
  }
  fixture.groups.streamsGroupHeartbeat = heartbeat;
  await fixture.group.leave();

  const { topology, mapping } = topologyWithStore();
  assert.throws(() => createKafkaStreamsGroupTopology(topology, mapping, 'app', 0, (name) => name, new Map()),
    /missing metadata for internal topic app-counts-changelog/u);
  const missing = runtimeMembership({ options: {
    internalPhysicalTopicNames: new Set(['app-counts-changelog']),
    client: { fetchMetadata: async () => ({ topics: [] }) },
  } });
  await assert.rejects(missing.group.prepare(signal), /could not read metadata for internal topic/u);
});
