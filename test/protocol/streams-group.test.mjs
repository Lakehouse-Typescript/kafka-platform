import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeStreamsGroupDescribeRequest,
  decodeStreamsGroupDescribeResponse,
  decodeStreamsGroupHeartbeatRequest,
  decodeStreamsGroupHeartbeatResponse,
  decodeStreamsGroupTopologyDescriptionUpdateRequest,
  decodeStreamsGroupTopologyDescriptionUpdateResponse,
  encodeStreamsGroupDescribeRequest,
  encodeStreamsGroupDescribeResponse,
  encodeStreamsGroupHeartbeatRequest,
  encodeStreamsGroupHeartbeatResponse,
  encodeStreamsGroupTopologyDescriptionUpdateRequest,
  encodeStreamsGroupTopologyDescriptionUpdateResponse,
} from '../../dist/protocol/streams-group.js';

const kv = { key: 'cleanup.policy', value: 'compact' };
const taskIds = { subtopologyId: 'sub-a', partitions: [0, 3] };
const taskOffset = { subtopologyId: 'sub-a', partition: 3, offset: 25n };
const endpoint = { host: 'streams-a', port: 9000 };
const topicInfo = {
  name: 'repartitioned', partitions: 3, replicationFactor: 2, topicConfigs: [kv],
};
const topicPartitions = { topic: 'orders', partitions: [0, 1] };
const endpointPartitions = {
  userEndpoint: endpoint,
  activePartitions: [topicPartitions],
  standbyPartitions: [{ topic: 'payments', partitions: [2] }],
};
const topology = {
  epoch: 5,
  subtopologies: [{
    subtopologyId: 'sub-a',
    sourceTopics: ['orders'],
    sourceTopicRegex: ['^raw-.*'],
    stateChangelogTopics: [topicInfo],
    repartitionSinkTopics: ['repartitioned'],
    repartitionSourceTopics: [{ ...topicInfo, name: 'source-repartition' }],
    copartitionGroups: [{ sourceTopics: [0], sourceTopicRegex: [1], repartitionSourceTopics: [2] }],
  }],
};
const descriptionNode = {
  name: 'source-node', nodeType: 1, sourceTopics: ['orders'], sinkTopic: null,
  stores: ['store-a'], successors: ['processor-node'],
};
const topologyDescription = {
  subtopologies: [{
    subtopologyId: 'sub-a',
    nodes: [descriptionNode, {
      name: 'sink-node', nodeType: 3, sourceTopics: [], sinkTopic: 'payments', stores: [], successors: [],
    }],
  }],
  globalStores: [{
    source: { ...descriptionNode, name: 'global-source' },
    processor: { ...descriptionNode, name: 'global-processor', sinkTopic: 'global-topic' },
  }],
};
const describeSubtopology = {
  subtopologyId: 'sub-a', sourceTopics: ['orders'], repartitionSinkTopics: ['repartitioned'],
  stateChangelogTopics: [topicInfo], repartitionSourceTopics: [{ ...topicInfo, name: 'source-repartition' }],
};
const assignment = { activeTasks: [taskIds], standbyTasks: [], warmupTasks: [taskIds] };

function heartbeatRequest(overrides = {}) {
  return {
    groupId: 'streams-group', memberId: 'member-a', memberEpoch: 4, endpointInformationEpoch: 8,
    instanceId: 'instance-a', rackId: 'rack-a', rebalanceTimeoutMs: 30_000, topology,
    activeTasks: [taskIds], standbyTasks: [], warmupTasks: [taskIds], processId: 'process-a',
    userEndpoint: endpoint, clientTags: [kv], taskOffsets: [taskOffset], taskEndOffsets: [],
    shutdownApplication: false,
    ...overrides,
  };
}

function heartbeatResponse(version, overrides = {}) {
  return {
    throttleTimeMs: 2, errorCode: 0, errorMessage: null, memberId: 'member-a', memberEpoch: 5,
    heartbeatIntervalMs: 3_000,
    ...(version === 0 ? { acceptableRecoveryLagLegacy: 17 } : { acceptableRecoveryLag: 17n }),
    taskOffsetIntervalMs: 4_000, status: [{ statusCode: 1, statusDetail: 'running' }],
    activeTasks: [taskIds], standbyTasks: [], warmupTasks: null,
    ...(version >= 1 ? { topologyDescriptionRequired: true } : {}),
    endpointInformationEpoch: 9, partitionsByUserEndpoint: [endpointPartitions],
    ...overrides,
  };
}

function member(overrides = {}) {
  return {
    memberId: 'member-a', memberEpoch: 4, instanceId: 'instance-a', rackId: 'rack-a',
    clientId: 'client-a', clientHost: '/127.0.0.1', topologyEpoch: 5, processId: 'process-a',
    userEndpoint: endpoint, clientTags: [kv], taskOffsets: [taskOffset], taskEndOffsets: [],
    assignment, targetAssignment: assignment, isClassic: false,
    ...overrides,
  };
}

function describedGroup(version, overrides = {}) {
  return {
    errorCode: 0, errorMessage: null, groupId: 'streams-group', groupState: 'Stable',
    groupEpoch: 5, assignmentEpoch: 6,
    topology: { epoch: 5, subtopologies: [describeSubtopology] },
    members: [member(), member({
      memberId: 'member-b', instanceId: null, rackId: null, userEndpoint: null,
      taskOffsets: [], taskEndOffsets: [], assignment: { activeTasks: [], standbyTasks: [], warmupTasks: [] },
      targetAssignment: { activeTasks: [], standbyTasks: [], warmupTasks: [] }, isClassic: true,
    })],
    authorizedOperations: 15,
    ...(version >= 1 ? {
      topologyDescription,
      topologyDescriptionStatus: 2,
      assignorName: 'streams-assignor',
    } : {}),
    ...overrides,
  };
}

test('streams group heartbeat requests round trip nested topology and nullable assignment state', () => {
  const populated = heartbeatRequest();
  assert.deepEqual(decodeStreamsGroupHeartbeatRequest(0, encodeStreamsGroupHeartbeatRequest(0, populated)), populated);
  const nullable = heartbeatRequest({
    topology: null, activeTasks: null, standbyTasks: null, warmupTasks: null,
    instanceId: null, rackId: null, processId: null, userEndpoint: null,
    clientTags: null, taskOffsets: null, taskEndOffsets: null, shutdownApplication: true,
  });
  assert.deepEqual(decodeStreamsGroupHeartbeatRequest(1, encodeStreamsGroupHeartbeatRequest(1, nullable)), nullable);
});

test('streams group heartbeat responses round trip v0 and v1 fields and assignments', () => {
  for (const version of [0, 1]) {
    const response = heartbeatResponse(version);
    assert.deepEqual(decodeStreamsGroupHeartbeatResponse(version,
      encodeStreamsGroupHeartbeatResponse(version, response)), response);
  }
  assert.deepEqual(decodeStreamsGroupHeartbeatResponse(0,
    encodeStreamsGroupHeartbeatResponse(0, heartbeatResponse(0, {
      status: null, activeTasks: null, standbyTasks: null, warmupTasks: null,
      partitionsByUserEndpoint: null,
    }))).status, null);
  assert.deepEqual(decodeStreamsGroupHeartbeatResponse(1,
    encodeStreamsGroupHeartbeatResponse(1, heartbeatResponse(1, { topologyDescriptionRequired: false })))
    .topologyDescriptionRequired, false);
});

test('streams group heartbeat responses match Kafka 4.4 wire fixtures', () => {
  const fixtures = [
    '00000002000000096d656d6265722d610000000500000bb80000001100000fa000000000000000090000',
    '00000002000000096d656d6265722d610000000500000bb800000fa000000000000000110000000000000000090000',
  ];
  for (const version of [0, 1]) {
    const response = heartbeatResponse(version, {
      status: null, activeTasks: null, standbyTasks: null, warmupTasks: null,
      ...(version === 1 ? { topologyDescriptionRequired: false } : {}),
      partitionsByUserEndpoint: null,
    });
    const fixture = Buffer.from(fixtures[version], 'hex');
    assert.deepEqual(Buffer.from(encodeStreamsGroupHeartbeatResponse(version, response)), fixture);
    assert.deepEqual(decodeStreamsGroupHeartbeatResponse(version, fixture), response);
  }
});

test('streams group describe requests and responses round trip both schema versions', () => {
  const requests = [
    [0, { groupIds: ['streams-group'], includeAuthorizedOperations: true }],
    [1, { groupIds: ['streams-group', 'other'], includeAuthorizedOperations: false, includeTopologyDescription: true }],
  ];
  for (const [version, request] of requests) {
    assert.deepEqual(decodeStreamsGroupDescribeRequest(version,
      encodeStreamsGroupDescribeRequest(version, request)), request);
  }
  const responseV0 = { throttleTimeMs: 4, groups: [describedGroup(0, { topology: null })] };
  assert.deepEqual(decodeStreamsGroupDescribeResponse(0,
    encodeStreamsGroupDescribeResponse(0, responseV0)), responseV0);
  const responseV1 = { throttleTimeMs: 5, groups: [
    describedGroup(1),
    describedGroup(1, { topology: { epoch: 1, subtopologies: null }, topologyDescription: null }),
  ] };
  assert.deepEqual(decodeStreamsGroupDescribeResponse(1,
    encodeStreamsGroupDescribeResponse(1, responseV1)), responseV1);
});

test('streams topology description updates round trip nodes, subtopologies, stores, and results', () => {
  const request = {
    groupId: 'streams-group', memberId: 'member-a', topologyEpoch: 7, topologyDescription,
  };
  assert.deepEqual(decodeStreamsGroupTopologyDescriptionUpdateRequest(0,
    encodeStreamsGroupTopologyDescriptionUpdateRequest(0, request)), request);
  const response = { throttleTimeMs: 3, errorCode: 0, errorMessage: null };
  assert.deepEqual(decodeStreamsGroupTopologyDescriptionUpdateResponse(0,
    encodeStreamsGroupTopologyDescriptionUpdateResponse(0, response)), response);
});

test('streams group protocols reject unsupported versions and invalid request or response values', () => {
  assert.throws(() => encodeStreamsGroupHeartbeatRequest(2, heartbeatRequest()), /API version 2 is not supported/u);
  assert.throws(() => decodeStreamsGroupHeartbeatResponse(-1, new Uint8Array()), /API version -1 is not supported/u);
  assert.throws(() => encodeStreamsGroupHeartbeatResponse(0, heartbeatResponse(0, {
    acceptableRecoveryLagLegacy: undefined,
  })), /requires acceptableRecoveryLagLegacy/u);
  assert.throws(() => encodeStreamsGroupHeartbeatResponse(1, heartbeatResponse(1, {
    acceptableRecoveryLag: undefined,
  })), /requires acceptableRecoveryLag/u);
  assert.throws(() => decodeStreamsGroupHeartbeatRequest(0, encodeStreamsGroupHeartbeatRequest(0,
    heartbeatRequest({ groupId: '' }))), /invalid group, member, or timeout/u);
  assert.throws(() => decodeStreamsGroupHeartbeatRequest(0, encodeStreamsGroupHeartbeatRequest(0,
    heartbeatRequest({ rebalanceTimeoutMs: -2 }))), /invalid group, member, or timeout/u);
  assert.throws(() => decodeStreamsGroupHeartbeatResponse(0, encodeStreamsGroupHeartbeatResponse(0,
    heartbeatResponse(0, { throttleTimeMs: -1 }))), /negative time value/u);
  assert.throws(() => decodeStreamsGroupHeartbeatResponse(1, encodeStreamsGroupHeartbeatResponse(1,
    heartbeatResponse(1, { heartbeatIntervalMs: -1 }))), /negative time value/u);

  assert.throws(() => encodeStreamsGroupDescribeRequest(2, { groupIds: [], includeAuthorizedOperations: false }), /API version 2 is not supported/u);
  assert.throws(() => decodeStreamsGroupDescribeRequest(0, encodeStreamsGroupDescribeRequest(0,
    { groupIds: [''], includeAuthorizedOperations: false })), /empty group ID/u);
  assert.throws(() => encodeStreamsGroupDescribeResponse(1, {
    throttleTimeMs: 0, groups: [describedGroup(1, { topologyDescriptionStatus: undefined })],
  }), /requires topology description status and assignor name/u);
  assert.throws(() => decodeStreamsGroupDescribeResponse(0, encodeStreamsGroupDescribeResponse(0,
    { throttleTimeMs: -1, groups: [] })), /negative throttle time/u);

  assert.throws(() => encodeStreamsGroupTopologyDescriptionUpdateRequest(1, {
    groupId: 'g', memberId: 'm', topologyEpoch: 0, topologyDescription,
  }), /API version 1 is not supported/u);
  assert.throws(() => decodeStreamsGroupTopologyDescriptionUpdateRequest(0,
    encodeStreamsGroupTopologyDescriptionUpdateRequest(0, {
      groupId: '', memberId: 'm', topologyEpoch: 0, topologyDescription,
    })), /invalid group, member, or epoch/u);
  assert.throws(() => decodeStreamsGroupTopologyDescriptionUpdateRequest(0,
    encodeStreamsGroupTopologyDescriptionUpdateRequest(0, {
      groupId: 'g', memberId: 'm', topologyEpoch: -1, topologyDescription,
    })), /invalid group, member, or epoch/u);
  assert.throws(() => decodeStreamsGroupTopologyDescriptionUpdateResponse(0,
    encodeStreamsGroupTopologyDescriptionUpdateResponse(0, {
      throttleTimeMs: -1, errorCode: 0, errorMessage: null,
    })), /negative throttle time/u);
});

test('streams group decoders reject invalid nullable markers and unread bytes', () => {
  const badTopology = new KafkaEncoder()
    .writeCompactString('g').writeCompactString('m').writeInt32(0).writeInt32(0)
    .writeCompactNullableString(null).writeCompactNullableString(null).writeInt32(0)
    .writeInt8(0).toUint8Array();
  assert.throws(() => decodeStreamsGroupHeartbeatRequest(0, badTopology), /topology has an invalid presence value/u);

  const badEndpoint = new KafkaEncoder()
    .writeCompactString('g').writeCompactString('m').writeInt32(0).writeInt32(0)
    .writeCompactNullableString(null).writeCompactNullableString(null).writeInt32(0)
    .writeInt8(-1).writeCompactNullableArray(null).writeCompactNullableArray(null)
    .writeCompactNullableArray(null).writeCompactNullableString(null).writeInt8(0).toUint8Array();
  assert.throws(() => decodeStreamsGroupHeartbeatRequest(0, badEndpoint), /endpoint has an invalid presence value/u);

  const badDescribeTopology = new KafkaEncoder()
    .writeInt32(0)
    .writeCompactArray([true], (_group, output) => output.writeInt16(0)
      .writeCompactNullableString(null).writeCompactString('g').writeCompactString('Stable')
      .writeInt32(0).writeInt32(0).writeInt8(0))
    .writeTaggedFields().toUint8Array();
  assert.throws(() => decodeStreamsGroupDescribeResponse(0, badDescribeTopology), /describe topology has an invalid presence value/u);

  const badDescription = new KafkaEncoder()
    .writeInt32(0)
    .writeCompactArray([true], (_group, output) => output.writeInt16(0)
      .writeCompactNullableString(null).writeCompactString('g').writeCompactString('Stable')
      .writeInt32(0).writeInt32(0).writeInt8(-1).writeCompactArray([])
      .writeInt32(0).writeInt8(0))
    .writeTaggedFields().toUint8Array();
  assert.throws(() => decodeStreamsGroupDescribeResponse(1, badDescription), /topology description has an invalid presence value/u);

  assert.throws(() => decodeStreamsGroupTopologyDescriptionUpdateResponse(0,
    Uint8Array.from([...encodeStreamsGroupTopologyDescriptionUpdateResponse(0, {
      throttleTimeMs: 0, errorCode: 0, errorMessage: null,
    }), 0])), /unread bytes/u);
});
