import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaBrokerError } from '../dist/errors.js';
import {
  decodeFindCoordinatorRequestV1, decodeLeaveGroupRequest, encodeFindCoordinatorResponseV1, encodeLeaveGroupResponse,
} from '../dist/protocol/consumer.js';
import {
  decodeDeleteGroupsRequest,
  encodeDeleteGroupsResponse,
  encodeDescribeGroupsResponse,
  encodeListGroupsResponse,
} from '../dist/protocol/group-admin.js';
import { encodeConsumerGroupDescribeResponse } from '../dist/protocol/consumer-group-admin.js';
import { encodeConsumerGroupHeartbeatResponse } from '../dist/protocol/consumer-group.js';
import {
  encodeShareGroupDescribeResponse,
  encodeShareGroupHeartbeatResponse,
} from '../dist/protocol/share.js';
import {
  encodeAlterShareGroupOffsetsResponse,
  decodeDescribeShareGroupOffsetsRequest,
  encodeDescribeShareGroupOffsetsResponse,
  encodeDeleteShareGroupOffsetsResponse,
} from '../dist/protocol/share-offsets.js';
import {
  encodeStreamsGroupDescribeResponse,
  encodeStreamsGroupHeartbeatResponse,
  encodeStreamsGroupTopologyDescriptionUpdateResponse,
} from '../dist/protocol/streams-group.js';

const broker = { nodeId: 1, host: 'broker-a', port: 9092 };
const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const apiVersions = [
  { apiKey: 10, minVersion: 1, maxVersion: 1 },
  { apiKey: 68, minVersion: 0, maxVersion: 1 },
  { apiKey: 76, minVersion: 1, maxVersion: 1 },
  { apiKey: 88, minVersion: 0, maxVersion: 1 },
  { apiKey: 93, minVersion: 0, maxVersion: 0 },
];

function connectedClient(responder = () => undefined, versions = apiVersions) {
  const requests = [];
  const connection = {
    connected: true,
    async request(request) {
      requests.push(request);
      return responder(request);
    },
    async send(request) {
      requests.push(request);
    },
    close() {
      this.connected = false;
    },
  };
  const client = new KafkaClient({ brokers: [`${broker.host}:${broker.port}`] });
  client.connection = connection;
  client.state = 'connected';
  client.apiVersionList = versions;
  client.metadataValue = { brokers: [broker], topics: [] };
  client.nodeConnections.set(broker.nodeId, { connection, apiVersions: versions });
  return { client, connection, requests };
}

function coordinatorResponse(errorCode = 0) {
  return { body: encodeFindCoordinatorResponseV1(errorCode, broker) };
}

test('client describes share offsets, removes consumer members, and deletes share groups', async (t) => {
  const versions = [
    { apiKey: 10, minVersion: 1, maxVersion: 1 }, { apiKey: 13, minVersion: 3, maxVersion: 5 },
    { apiKey: 42, minVersion: 0, maxVersion: 3 }, { apiKey: 90, minVersion: 0, maxVersion: 1 },
  ];
  const { client, requests } = connectedClient((request) => {
    const { apiKey, apiVersion, body } = request;
    if (apiKey === 10) {
      const { key, keyType } = decodeFindCoordinatorRequestV1(body);
      assert.equal(keyType, 0);
      return coordinatorResponse(key === 'unavailable' ? 15 : 0);
    }
    if (apiKey === 90) {
      const { groups } = decodeDescribeShareGroupOffsetsRequest(apiVersion, body);
      return { body: encodeDescribeShareGroupOffsetsResponse(apiVersion, { throttleTimeMs: 2,
        groups: groups.map(({ groupId }) => ({ groupId, topics: [], errorCode: 0, errorMessage: null })) }) };
    }
    if (apiKey === 13) {
      const { groupId, members } = decodeLeaveGroupRequest(apiVersion, body);
      assert.equal(groupId, 'consumer');
      return { body: encodeLeaveGroupResponse(apiVersion, { errorCode: 0, throttleTimeMs: 3,
        members: members.map(({ memberId, groupInstanceId }) => ({ memberId, groupInstanceId, errorCode: 0 })) }) };
    }
    if (apiKey === 42) {
      const { groupIds } = decodeDeleteGroupsRequest(apiVersion, body);
      return { body: encodeDeleteGroupsResponse(apiVersion, groupIds.map((groupId) => ({ groupId, errorCode: 0 }))) };
    }
    throw new Error(`Unexpected API key ${apiKey}`);
  }, versions);
  t.after(() => client.disconnect());

  const described = await client.describeShareGroupOffsets({ groups: [
    { groupId: 'share', topics: null }, { groupId: 'unavailable', topics: [] },
  ] });
  assert.deepEqual(described.groups.map(({ groupId, errorCode }) => [groupId, errorCode]), [['share', 0], ['unavailable', 15]]);
  const removed = await client.removeMembersFromConsumerGroup({ groupId: 'consumer',
    members: [{ memberId: 'member', groupInstanceId: 'instance', reason: 'removed' }] });
  assert.deepEqual(removed.members, [{ memberId: 'member', groupInstanceId: 'instance', errorCode: 0 }]);
  assert.deepEqual(await client.deleteShareGroups({ groupIds: ['share'] }), [
    { groupId: 'share', errorCode: 0, errorMessage: null },
  ]);
  const count = requests.length;
  await assert.rejects(client.removeMembersFromConsumerGroup({ groupId: '', members: [] }), /requires a group ID/u);
  await assert.rejects(client.removeMembersFromConsumerGroup({ groupId: 'consumer', members: [
    { memberId: 'same' }, { memberId: 'same' },
  ] }), /duplicate member ID/u);
  assert.equal(requests.length, count);
});

test('client routes consumer, share, and streams group heartbeat APIs to their coordinators', async (t) => {
  const { client, requests } = connectedClient((request) => {
    if (request.apiKey === 10) {return coordinatorResponse();}
    if (request.apiKey === 68) {
      return { body: encodeConsumerGroupHeartbeatResponse(request.apiVersion, {
        throttleTimeMs: 1, errorCode: 0, errorMessage: null, memberId: 'member-a',
        memberEpoch: 2, heartbeatIntervalMs: 1_000,
        assignment: { topicPartitions: [{ topicId, partitions: [1] }] },
      }) };
    }
    if (request.apiKey === 76) {
      return { body: encodeShareGroupHeartbeatResponse(request.apiVersion, {
        throttleTimeMs: 2, errorCode: 0, errorMessage: null, memberId: 'share-member',
        memberEpoch: 3, heartbeatIntervalMs: 2_000, assignment: [{ topicId, partitions: [2] }],
      }) };
    }
    if (request.apiKey === 88) {
      return { body: encodeStreamsGroupHeartbeatResponse(request.apiVersion, {
        throttleTimeMs: 3, errorCode: 0, errorMessage: null, memberId: 'streams-member',
        memberEpoch: 4, heartbeatIntervalMs: 3_000, acceptableRecoveryLag: 12n,
        taskOffsetIntervalMs: 4_000, status: [], activeTasks: [], standbyTasks: [], warmupTasks: [],
        topologyDescriptionRequired: false, endpointInformationEpoch: 1, partitionsByUserEndpoint: [],
      }) };
    }
    if (request.apiKey === 93) {
      return { body: encodeStreamsGroupTopologyDescriptionUpdateResponse(request.apiVersion, {
        throttleTimeMs: 4, errorCode: 0, errorMessage: null,
      }) };
    }
    throw new Error(`Unexpected API key ${request.apiKey}`);
  });
  t.after(() => client.disconnect());

  const consumerResponse = await client.consumerGroupHeartbeat({
    groupId: 'consumer-group', memberId: 'member-a', memberEpoch: 1, instanceId: null,
    rackId: null, rebalanceTimeoutMs: 10_000, subscribedTopicNames: ['orders'],
    subscribedTopicRegex: null, serverAssignor: null, topicPartitions: null,
  });
  assert.equal(consumerResponse.memberEpoch, 2);
  const shareResponse = await client.shareGroupHeartbeat({
    groupId: 'share-group', memberId: 'share-member', memberEpoch: 2, rackId: null,
    subscribedTopicNames: ['orders'],
  });
  assert.equal(shareResponse.assignment[0]?.topicId, topicId);
  const streamsResponse = await client.streamsGroupHeartbeat({
    groupId: 'streams-group', memberId: 'streams-member', memberEpoch: 3,
    endpointInformationEpoch: 1, instanceId: null, rackId: null, rebalanceTimeoutMs: 10_000,
    topology: null, activeTasks: null, standbyTasks: null, warmupTasks: null,
    processId: null, userEndpoint: null, clientTags: null, taskOffsets: null,
    taskEndOffsets: null, shutdownApplication: false,
  });
  assert.equal(streamsResponse.acceptableRecoveryLag, 12n);
  const update = await client.streamsGroupTopologyDescriptionUpdate({
    groupId: 'streams-group', memberId: 'streams-member', topologyEpoch: 4,
    topologyDescription: { subtopologies: [], globalStores: [] },
  });
  assert.equal(update.errorCode, 0);
  assert.deepEqual(requests.map(({ apiKey, apiVersion }) => [apiKey, apiVersion]), [
    [10, 1], [68, 1], [10, 1], [76, 1], [10, 1], [88, 1], [10, 1], [93, 0],
  ]);
});

test('client group operations reject empty IDs, coordinator failures, and unsupported APIs', async (t) => {
  const success = connectedClient((request) => {
    if (request.apiKey === 10) {return coordinatorResponse();}
    throw new Error(`Unexpected API key ${request.apiKey}`);
  });
  t.after(() => success.client.disconnect());
  await assert.rejects(success.client.consumerGroupHeartbeat({ groupId: '' }), /group ID must not be empty/u);
  await assert.rejects(success.client.shareGroupHeartbeat({ groupId: '' }), /group ID must not be empty/u);
  await assert.rejects(success.client.streamsGroupHeartbeat({ groupId: '' }), /group ID must not be empty/u);
  await assert.rejects(success.client.streamsGroupTopologyDescriptionUpdate({ groupId: '' }), /group ID must not be empty/u);
  assert.equal(success.requests.length, 0);

  const coordinatorFailure = connectedClient(() => coordinatorResponse(15));
  t.after(() => coordinatorFailure.client.disconnect());
  await assert.rejects(coordinatorFailure.client.consumerGroupHeartbeat({ groupId: 'g' }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  await assert.rejects(coordinatorFailure.client.shareGroupHeartbeat({
    groupId: 'g', memberId: 'm', memberEpoch: 0, rackId: null, subscribedTopicNames: ['orders'],
  }), (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  await assert.rejects(coordinatorFailure.client.streamsGroupHeartbeat({ groupId: 'g', memberId: 'm' }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  await assert.rejects(coordinatorFailure.client.streamsGroupTopologyDescriptionUpdate({
    groupId: 'g', memberId: 'm', topologyEpoch: 1, topologyDescription: { subtopologies: [], globalStores: [] },
  }), (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  await assert.rejects(coordinatorFailure.client.alterShareGroupOffsets({ groupId: 'g', topics: [] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  await assert.rejects(coordinatorFailure.client.deleteShareGroupOffsets({ groupId: 'g', topics: [] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  await assert.rejects(coordinatorFailure.client.describeGroups({ groupIds: ['g'] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  await assert.rejects(coordinatorFailure.client.describeConsumerGroups({ groupIds: ['g'] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  await assert.rejects(coordinatorFailure.client.describeStreamsGroups({ groupIds: ['g'] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  assert.equal(coordinatorFailure.requests.length, 9);

  const unsupported = connectedClient((request) => {
    if (request.apiKey === 10) {return coordinatorResponse();}
    throw new Error(`Unexpected API key ${request.apiKey}`);
  }, apiVersions.filter(({ apiKey }) => apiKey !== 76));
  t.after(() => unsupported.client.disconnect());
  await assert.rejects(unsupported.client.shareGroupHeartbeat({
    groupId: 'g', memberId: 'm', memberEpoch: 0, rackId: null, subscribedTopicNames: null,
  }), /does not support API key 76/u);
  assert.equal(unsupported.requests.length, 1);
});

test('client group describe methods return early for empty selections', async (t) => {
  const { client, requests } = connectedClient();
  t.after(() => client.disconnect());
  assert.deepEqual(await client.describeGroups({ groupIds: [] }), []);
  assert.deepEqual(await client.describeConsumerGroups({ groupIds: [] }), []);
  assert.deepEqual(await client.describeStreamsGroups({ groupIds: [] }), []);
  assert.deepEqual(await client.describeShareGroups({ groupIds: [] }), []);
  assert.deepEqual(await client.describeProducers({ topics: [] }), { throttleTimeMs: 0, topics: [] });
  assert.equal(requests.length, 0);
});

test('client lists, describes, alters, and deletes groups through coordinator routes', async (t) => {
  const groupApiVersions = [
    ...apiVersions,
    { apiKey: 15, minVersion: 0, maxVersion: 1 },
    { apiKey: 16, minVersion: 0, maxVersion: 5 },
    { apiKey: 42, minVersion: 0, maxVersion: 1 },
    { apiKey: 69, minVersion: 0, maxVersion: 1 },
    { apiKey: 77, minVersion: 1, maxVersion: 1 },
    { apiKey: 89, minVersion: 0, maxVersion: 1 },
    { apiKey: 91, minVersion: 0, maxVersion: 0 },
    { apiKey: 92, minVersion: 0, maxVersion: 0 },
  ];
  let coordinatorError = 0;
  let listError = 0;
  let omitShareGroup = false;
  let omitClassicGroup = false;
  let omitConsumerGroup = false;
  let omitStreamsGroup = false;
  let omitDeleteGroupResults = false;
  const requests = [];
  const groupResponse = (groupId) => ({
    groupId,
    errorCode: 0,
    groupState: 'Stable',
    protocolType: 'consumer',
    protocolData: 'range',
    members: [],
    authorizedOperations: 0,
  });
  const consumerGroupResponse = (groupId) => ({
    groupId,
    errorCode: 0,
    errorMessage: null,
    groupState: 'Stable',
    groupEpoch: 1,
    assignmentEpoch: 1,
    assignorName: 'uniform',
    members: [],
    authorizedOperations: 0,
  });
  const shareGroupResponse = (groupId) => ({
    groupId,
    errorCode: 0,
    errorMessage: null,
    groupState: 'Stable',
    groupEpoch: 1,
    assignmentEpoch: 1,
    assignorName: 'simple',
    members: [],
    authorizedOperations: 0,
  });
  const streamsGroupResponse = (groupId) => ({
    groupId,
    errorCode: 0,
    errorMessage: null,
    groupState: 'Stable',
    groupEpoch: 1,
    assignmentEpoch: 1,
    topology: null,
    members: [],
    authorizedOperations: 0,
    topologyDescription: null,
    topologyDescriptionStatus: 0,
    assignorName: null,
  });
  const responder = (request) => {
    requests.push(request);
    if (request.apiKey === 10) {
      return { body: encodeFindCoordinatorResponseV1(coordinatorError, broker) };
    }
    if (request.apiKey === 16) {
      const groups = listError === 0 ? [{
        groupId: 'listed-group', protocolType: 'consumer', state: 'Stable', type: 'consumer',
      }] : [];
      return { body: encodeListGroupsResponse(request.apiVersion, listError, groups) };
    }
    if (request.apiKey === 15) {
      return { body: encodeDescribeGroupsResponse(request.apiVersion, omitClassicGroup ? [] : [
        groupResponse('classic-a'), groupResponse('classic-b'),
      ]) };
    }
    if (request.apiKey === 42) {
      return { body: encodeDeleteGroupsResponse(request.apiVersion, omitDeleteGroupResults ? [] : [
        { groupId: 'delete-a', errorCode: 0 }, { groupId: 'delete-b', errorCode: 0 },
      ]) };
    }
    if (request.apiKey === 69) {
      return { body: encodeConsumerGroupDescribeResponse(request.apiVersion, {
        throttleTimeMs: 0,
        groups: omitConsumerGroup ? [] : [consumerGroupResponse('consumer-a'), consumerGroupResponse('consumer-b')],
      }) };
    }
    if (request.apiKey === 77) {
      const groups = omitShareGroup ? [] : [shareGroupResponse('share-a'), shareGroupResponse('share-b')];
      return { body: encodeShareGroupDescribeResponse(request.apiVersion, { throttleTimeMs: 0, groups }) };
    }
    if (request.apiKey === 89) {
      return { body: encodeStreamsGroupDescribeResponse(request.apiVersion, {
        throttleTimeMs: 0,
        groups: omitStreamsGroup ? [] : [streamsGroupResponse('streams-a'), streamsGroupResponse('streams-b')],
      }) };
    }
    if (request.apiKey === 91) {
      return { body: encodeAlterShareGroupOffsetsResponse(request.apiVersion, {
        throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: [],
      }) };
    }
    if (request.apiKey === 92) {
      return { body: encodeDeleteShareGroupOffsetsResponse(request.apiVersion, {
        throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: [],
      }) };
    }
    throw new Error(`Unexpected API key ${request.apiKey}`);
  };
  const { client } = connectedClient(responder, groupApiVersions);
  client.fetchMetadata = async () => client.metadataValue;
  t.after(() => client.disconnect());

  const listed = await client.listGroups({ statesFilter: ['Stable'], typesFilter: ['consumer'] });
  assert.deepEqual(listed.map(({ groupId }) => groupId), ['listed-group']);
  const classic = await client.describeGroups({ groupIds: ['classic-b', 'classic-a'], includeAuthorizedOperations: true });
  assert.deepEqual(classic.map(({ groupId }) => groupId), ['classic-b', 'classic-a']);
  const consumers = await client.describeConsumerGroups({
    groupIds: ['consumer-b', 'consumer-a'], includeAuthorizedOperations: true,
  });
  assert.deepEqual(consumers.map(({ groupId }) => groupId), ['consumer-b', 'consumer-a']);
  const shares = await client.describeShareGroups({
    groupIds: ['share-b', 'share-a'], includeAuthorizedOperations: true,
  });
  assert.deepEqual(shares.map(({ groupId }) => groupId), ['share-b', 'share-a']);
  const streams = await client.describeStreamsGroups({
    groupIds: ['streams-b', 'streams-a'], includeAuthorizedOperations: true, includeTopologyDescription: true,
  });
  assert.deepEqual(streams.map(({ groupId }) => groupId), ['streams-b', 'streams-a']);
  assert.equal((await client.alterShareGroupOffsets({ groupId: 'share-a', topics: [] })).errorCode, 0);
  assert.equal((await client.deleteShareGroupOffsets({ groupId: 'share-a', topics: [] })).errorCode, 0);
  assert.deepEqual((await client.deleteGroups({ groupIds: ['delete-b', 'delete-a', 'delete-b'] }))
    .map(({ groupId }) => groupId), ['delete-b', 'delete-a']);
  assert.deepEqual(await client.deleteGroups({ groupIds: [] }), []);
  omitDeleteGroupResults = true;
  assert.deepEqual(await client.deleteGroups({ groupIds: ['omitted-delete'] }), [
    { groupId: 'omitted-delete', errorCode: 15 },
  ]);
  omitDeleteGroupResults = false;
  const requestCountBeforeEmptyOffsets = requests.length;
  await assert.rejects(client.alterShareGroupOffsets({ groupId: '', topics: [] }), /group ID must not be empty/u);
  await assert.rejects(client.deleteShareGroupOffsets({ groupId: '', topics: [] }), /group ID must not be empty/u);
  assert.equal(requests.length, requestCountBeforeEmptyOffsets);

  coordinatorError = 15;
  assert.deepEqual((await client.deleteGroups({ groupIds: ['unavailable-delete'] })).map(({ errorCode }) => errorCode), [15]);
  await assert.rejects(client.describeShareGroups({ groupIds: ['coordinator-unavailable'] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  coordinatorError = 0;
  omitShareGroup = true;
  await assert.rejects(client.describeShareGroups({ groupIds: ['omitted-share'] }), /omitted group omitted-share/u);
  omitClassicGroup = true;
  await assert.rejects(client.describeGroups({ groupIds: ['omitted-classic'] }), /omitted group omitted-classic/u);
  omitConsumerGroup = true;
  await assert.rejects(client.describeConsumerGroups({ groupIds: ['omitted-consumer'] }), /omitted group omitted-consumer/u);
  omitStreamsGroup = true;
  await assert.rejects(client.describeStreamsGroups({ groupIds: ['omitted-streams'] }), /omitted group omitted-streams/u);
  listError = 15;
  await assert.rejects(client.listGroups(), (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  assert.ok(requests.some(({ apiKey, apiVersion }) => apiKey === 89 && apiVersion === 1));
  assert.ok(requests.some(({ apiKey }) => apiKey === 92));
});

test('Kafka client and consumer constructors validate configuration', async () => {
  assert.throws(() => new KafkaClient({}), /At least one Kafka bootstrap broker or controller/u);
  assert.throws(() => new KafkaClient({ brokers: ['broker-without-port'] }), /Invalid Kafka bootstrap port/u);
  assert.throws(() => new KafkaClient({ brokers: ['broker:0'] }), /Invalid Kafka bootstrap port/u);
  assert.throws(() => new KafkaClient({ brokers: ['broker:9092'], clientId: '' }), /client ID must not be empty/u);
  assert.throws(() => new KafkaClient({ brokers: ['broker:9092'], connectionTimeoutMs: 0 }), /connectionTimeoutMs must be a positive INT32/u);
  assert.throws(() => new KafkaClient({ brokers: ['broker:9092'], requestTimeoutMs: -1 }), /requestTimeoutMs must be a positive INT32/u);
  assert.throws(() => new KafkaClient({ brokers: ['broker:9092'], deliveryTimeoutMs: 0 }), /deliveryTimeoutMs must be a positive INT32/u);
  assert.throws(() => new KafkaClient({ brokers: ['broker:9092'], metadataRefreshIntervalMs: -1 }), /metadataRefreshIntervalMs must be a non-negative INT32/u);
  assert.throws(() => new KafkaClient({ brokers: ['broker:9092'], maxFrameBytes: 0 }), /maxFrameBytes must be a positive INT32/u);
  assert.throws(() => new KafkaClient({ brokers: ['broker:9092'], transactionalId: '' }), /transactional ID must not be empty/u);
  assert.throws(() => new KafkaClient({ brokers: ['broker:9092'], enable2Pc: true }), /requires a transactional ID/u);

  const client = new KafkaClient({ brokers: ['broker:9092'] });
  assert.equal(client.idempotent, true);
  const nonIdempotentClient = new KafkaClient({ brokers: ['broker:9092'], idempotent: false });
  assert.equal(nonIdempotentClient.idempotent, false);
  assert.throws(() => client.consumer({ groupId: '' }), /consumer group ID must not be blank/u);
  assert.throws(() => client.consumer({ groupId: 'g', groupProtocol: 'invalid' }), /groupProtocol must be classic or consumer/u);
  assert.throws(() => client.consumer({ groupId: 'g', groupProtocol: 'consumer', sessionTimeoutMs: 1 }), /broker-controlled/u);
  assert.throws(() => client.consumer({ groupId: 'g', groupRemoteAssignor: 'remote' }), /requires groupProtocol consumer/u);
  assert.doesNotThrow(() => client.consumer({ groupId: 'g', rackId: 'rack-a' }));
  assert.throws(() => client.consumer({ groupId: 'g', sessionTimeoutMs: 1000, heartbeatIntervalMs: 1000 }), /must be less than sessionTimeoutMs/u);
  assert.throws(() => client.consumer({ groupId: 'g', autoOffsetReset: 'invalid' }), /autoOffsetReset must be earliest, latest, none/u);
  assert.throws(() => client.consumer({ groupId: 'g', isolationLevel: 'invalid' }), /isolationLevel must be read_uncommitted or read_committed/u);
  assert.throws(() => client.beginTransaction(), /Configure transactionalId/u);
  assert.throws(() => client.sendOffsetsToTransaction('g', []), /Configure transactionalId/u);

  const transactionalClient = new KafkaClient({ brokers: ['broker:9092'], transactionalId: 'validation-transaction' });
  assert.throws(() => transactionalClient.sendOffsetsToTransaction('g', [{
    topic: 'orders', partition: 0, offset: 1n,
  }]), /Begin a Kafka transaction/u);
  transactionalClient.beginTransaction();
  assert.throws(() => transactionalClient.beginTransaction(), /already active/u);
  assert.throws(() => transactionalClient.sendOffsetsToTransaction('', [{
    topic: 'orders', partition: 0, offset: 1n,
  }]), /requires a group ID and at least one offset/u);
  assert.throws(() => transactionalClient.sendOffsetsToTransaction('g', [{
    topic: 'orders', partition: 0, offset: 1n,
  }], { generationIdOrMemberEpoch: -1, memberId: '' }), /invalid generation or member identity/u);
  assert.throws(() => transactionalClient.sendOffsetsToTransaction('g', [
    { topic: 'orders', partition: 0, offset: 1n },
    { topic: 'orders', partition: 0, offset: 2n },
  ]), /contains duplicate orders partition 0/u);
  transactionalClient.disconnect();
  client.disconnect();
  await assert.rejects(client.connect(), /Kafka client is closed/u);
});
