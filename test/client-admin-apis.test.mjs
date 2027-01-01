import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaBrokerError, KafkaProtocolError } from '../dist/errors.js';
import { KafkaDecoder, KafkaEncoder } from '../dist/protocol/codec.js';
import {
  decodeDescribeConfigsRequest, decodeIncrementalAlterConfigsRequest,
  encodeDescribeConfigsResponse, encodeIncrementalAlterConfigsResponse,
} from '../dist/protocol/configs.js';
import { encodeDescribeAclsResponse } from '../dist/protocol/acl.js';
import { encodeDescribeClientQuotasResponse } from '../dist/protocol/client-quotas.js';
import { encodeDescribeUserScramCredentialsResponse } from '../dist/protocol/scram-admin.js';
import { encodeUpdateFeaturesResponse } from '../dist/protocol/update-features.js';
import {
  encodeCreateDelegationTokenResponse,
  encodeDescribeDelegationTokenResponse,
  encodeExpireDelegationTokenResponse,
  encodeRenewDelegationTokenResponse,
} from '../dist/protocol/delegation-token.js';
import { encodeListConfigResourcesResponse } from '../dist/protocol/config-resources.js';
import { encodeAlterReplicaLogDirsResponse } from '../dist/protocol/alter-replica-log-dirs.js';
import { encodeControllerLifecycleResponse } from '../dist/protocol/controller-lifecycle.js';
import { encodeDescribeClusterResponse } from '../dist/protocol/describe-cluster.js';
import { decodeDescribeProducersRequest, encodeDescribeProducersResponse } from '../dist/protocol/describe-producers.js';
import { encodeDescribeQuorumResponse } from '../dist/protocol/describe-quorum.js';
import { encodeDescribeLogDirsResponse } from '../dist/protocol/log-dirs.js';
import { encodeDescribeTopicPartitionsResponse } from '../dist/protocol/topic-partitions.js';
import { encodeElectLeadersResponse } from '../dist/protocol/elect-leaders.js';
import { encodeAlterPartitionReassignmentsResponse, encodeListPartitionReassignmentsResponse } from '../dist/protocol/partition-reassignments.js';
import { encodeAddRaftVoterResponse, encodeRemoveRaftVoterResponse } from '../dist/protocol/raft-voters.js';
import {
  decodeDescribeTransactionsRequest,
  encodeDescribeTransactionsResponse,
  encodeListTransactionsResponse,
} from '../dist/protocol/transaction-admin.js';
import { encodeUnregisterBrokerResponse } from '../dist/protocol/broker-lifecycle.js';
import { encodeFindCoordinatorResponseV1 } from '../dist/protocol/consumer.js';
import { decodeOffsetDeleteRequestV0, encodeOffsetDeleteResponseV0 } from '../dist/protocol/offset-admin.js';

const broker = { nodeId: 1, host: 'broker-a', port: 9092 };

test('topic creation allows time for the broker to return its result', async () => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'] });
  const requests = [];
  const stop = new Error('request captured');
  client.requestAdminBrokerWithVersion = async (apiKey, versions, body, minimumTimeoutMs) => {
    requests.push({ apiKey, versions, body: body(versions.minimum), minimumTimeoutMs });
    throw stop;
  };
  for (const timeoutMs of [0, 30_000, 0x7fff_ffff]) {
    await assert.rejects(client.createTopics({ topics: [{ name: 'orders' }], timeoutMs }), (error) => error === stop);
  }
  assert.ok(requests.every(({ versions }) => versions.minimum === 4 && versions.maximum === 4));
  assert.deepEqual(requests.map(({ minimumTimeoutMs }) => minimumTimeoutMs), [5_000, 35_000, 0x7fff_ffff]);
  assert.ok(requests.every(({ apiKey, body }) => apiKey === 19 && body.byteLength > 0));
});

const directoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const versions = [
  { apiKey: 3, minVersion: 1, maxVersion: 1 },
  { apiKey: 34, minVersion: 1, maxVersion: 2 },
  { apiKey: 35, minVersion: 1, maxVersion: 5 },
  { apiKey: 43, minVersion: 1, maxVersion: 2 },
  { apiKey: 45, minVersion: 0, maxVersion: 1 },
  { apiKey: 46, minVersion: 0, maxVersion: 0 },
  { apiKey: 55, minVersion: 0, maxVersion: 2 },
  { apiKey: 60, minVersion: 0, maxVersion: 2 },
  { apiKey: 61, minVersion: 0, maxVersion: 0 },
  { apiKey: 64, minVersion: 0, maxVersion: 0 },
  { apiKey: 65, minVersion: 0, maxVersion: 0 },
  { apiKey: 66, minVersion: 0, maxVersion: 2 },
  { apiKey: 70, minVersion: 0, maxVersion: 0 },
  { apiKey: 75, minVersion: 0, maxVersion: 0 },
  { apiKey: 80, minVersion: 0, maxVersion: 1 },
  { apiKey: 81, minVersion: 0, maxVersion: 0 },
  { apiKey: 94, minVersion: 0, maxVersion: 0 },
];

function metadataResponse() {
  return new KafkaEncoder()
    .writeArray([broker], (value, output) => {
      output.writeInt32(value.nodeId).writeString(value.host).writeInt32(value.port).writeNullableString(null);
    })
    .writeInt32(broker.nodeId)
    .writeArray([], () => {})
    .toUint8Array();
}

function responseBodies(errorCode = 0) {
  const lifecycle = { throttleTimeMs: 1, errorCode, errorMessage: errorCode ? 'failed' : null };
  return new Map([
    [34, encodeAlterReplicaLogDirsResponse(2, {
      throttleTimeMs: 2,
      results: [{ name: 'orders', partitions: [{ partitionIndex: 0, errorCode }] }],
    })],
    [35, encodeDescribeLogDirsResponse(5, {
      throttleTimeMs: 3,
      errorCode,
      results: [{ errorCode, logDir: '/var/lib/kafka', topics: [], totalBytes: 4096n,
        usableBytes: 2048n, isCordoned: false }],
    })],
    [43, encodeElectLeadersResponse(2, { throttleTimeMs: 4, errorCode, results: [] })],
    [45, encodeAlterPartitionReassignmentsResponse(1, {
      throttleTimeMs: 5, allowReplicationFactorChange: true, errorCode,
      errorMessage: errorCode ? 'failed' : null, responses: [],
    })],
    [46, encodeListPartitionReassignmentsResponse({
      throttleTimeMs: 6, errorCode, errorMessage: errorCode ? 'failed' : null, topics: [],
    })],
    [55, encodeDescribeQuorumResponse(2, {
      errorCode, errorMessage: errorCode ? 'failed' : null, topics: [], nodes: [],
    })],
    [60, encodeDescribeClusterResponse(2, {
      throttleTimeMs: 7, errorCode, errorMessage: errorCode ? 'failed' : null,
      endpointType: 1, clusterId: 'cluster-a', controllerId: broker.nodeId,
      brokers: [{ brokerId: broker.nodeId, host: broker.host, port: broker.port, rack: null, isFenced: false }],
      clusterAuthorizedOperations: -0x8000_0000,
    })],
    [61, encodeDescribeProducersResponse(0, {
      throttleTimeMs: 8,
      topics: [{ name: 'missing-topic', partitions: [{
        partitionIndex: 0, errorCode, errorMessage: errorCode ? 'failed' : null, activeProducers: [],
      }] }],
    })],
    [64, encodeUnregisterBrokerResponse(lifecycle)],
    [65, encodeDescribeTransactionsResponse({ throttleTimeMs: 9, transactionStates: [] })],
    [66, encodeListTransactionsResponse({
      throttleTimeMs: 10, errorCode, unknownStateFilters: [], transactionStates: [],
    })],
    [70, encodeControllerLifecycleResponse(lifecycle)],
    [75, encodeDescribeTopicPartitionsResponse({ throttleTimeMs: 11, topics: [], nextCursor: null })],
    [80, encodeAddRaftVoterResponse(1, lifecycle)],
    [81, encodeRemoveRaftVoterResponse(lifecycle)],
    [94, encodeControllerLifecycleResponse(lifecycle)],
  ]);
}

function connectedClient(errorCode = 0) {
  const requests = [];
  const bodies = responseBodies(errorCode);
  const connection = {
    connected: true,
    async request(request) {
      requests.push(request);
      return { body: request.apiKey === 3 ? metadataResponse() : bodies.get(request.apiKey) };
    },
    async send(request) { requests.push(request); },
    close() { this.connected = false; },
  };
  const client = new KafkaClient({
    brokers: [`${broker.host}:${broker.port}`],
    controllers: ['controller-a:9093'],
  });
  client.connection = connection;
  client.state = 'connected';
  client.apiVersionList = versions;
  client.metadataValue = { brokers: [broker], topics: [] };
  client.nodeConnections.set(broker.nodeId, { connection, apiVersions: versions });
  client.controllerBootstrapConnection = { connection, apiVersions: versions };
  return { client, connection, requests };
}

function deleteRecordsResponseBody(topics, throttleTimeMs = 0) {
  return new KafkaEncoder().writeInt32(throttleTimeMs).writeArray(topics, (topic, output) => {
    output.writeString(topic.name).writeArray(topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex)
        .writeInt64(partition.lowWatermark)
        .writeInt16(partition.errorCode);
    });
  }).toUint8Array();
}

test('Kafka client routes administration APIs and returns decoded broker results', async (t) => {
  const { client, requests } = connectedClient();
  t.after(() => client.disconnect());

  const topicPartitions = await client.describeTopicPartitions({ topics: ['orders'] });
  assert.equal(topicPartitions.nextCursor, null);
  const producers = await client.describeProducers({ topics: [{ name: 'missing-topic', partitionIndexes: [0] }] });
  assert.equal(producers.topics[0]?.partitions[0]?.errorCode, 0);
  assert.equal((await client.describeLogDirs({ brokerIds: [1] }))[0]?.response.results[0]?.logDir, '/var/lib/kafka');
  assert.deepEqual(await client.describeLogDirs({ brokerIds: [] }), []);
  assert.deepEqual(await client.alterReplicaLogDirs({ assignments: [] }), []);
  const moved = await client.alterReplicaLogDirs({
    assignments: [
      { brokerId: 1, topic: 'orders', partition: 0, logDir: '/var/lib/kafka-2' },
      { brokerId: 1, topic: 'orders', partition: 0, logDir: '/var/lib/kafka-2' },
    ],
  });
  assert.equal(moved[0]?.response.results[0]?.partitions[0]?.errorCode, 0);

  assert.equal((await client.electLeaders({ electionType: 'unclean', timeoutMs: 0 })).errorCode, 0);
  assert.equal((await client.alterPartitionReassignments({ topics: [] })).errorCode, 0);
  assert.deepEqual((await client.listPartitionReassignments()).topics, []);
  assert.deepEqual((await client.describeTransactions({ transactionalIds: [] })).transactionStates, []);
  assert.equal((await client.listTransactions({ durationFilterMs: 0n, transactionalIdPattern: 'orders-*' })).errorCode, 0);
  assert.equal((await client.describeMetadataQuorum()).errorCode, 0);
  assert.equal((await client.addRaftVoter({
    clusterId: null, timeoutMs: 100, voterId: 2, voterDirectoryId: directoryId,
    listeners: [{ name: 'CONTROLLER', host: 'controller-b', port: 9093 }], ackWhenCommitted: true,
  })).errorCode, 0);
  assert.equal((await client.removeRaftVoter({
    clusterId: null, voterId: 2, voterDirectoryId: directoryId,
  })).errorCode, 0);
  await client.unregisterBroker(2);
  await client.registerController({
    controllerId: 1, incarnationId: directoryId, zkMigrationReady: false,
    listeners: [{ name: 'CONTROLLER', host: 'controller-a', port: 9093, securityProtocol: 0 }],
    features: [{ name: 'kraft.version', minSupportedVersion: 0, maxSupportedVersion: 1 }],
  });
  await client.unregisterController(1);
  assert.equal((await client.describeCluster()).clusterId, 'cluster-a');
  assert.equal((await client.describeCluster({ endpointType: 2 })).errorCode, 0);
  assert.ok(requests.some(({ apiKey }) => apiKey === 3));
  assert.ok(requests.some(({ apiKey }) => apiKey === 94));
});

test('transaction admin APIs route descriptions and merge lists across coordinators', async (t) => {
  const { client } = connectedClient();
  t.after(() => client.disconnect());
  const findRequests = [];
  const describeTargets = [];
  client.requestBootstrapBroker = async (apiKey, _versions, body) => {
    assert.equal(apiKey, 10);
    const request = new KafkaDecoder(body);
    const transactionalId = request.readString();
    assert.equal(request.readInt8(), 1);
    findRequests.push(transactionalId);
    return { body: encodeFindCoordinatorResponseV1(0,
      transactionalId === 'txn-a' ? broker : { nodeId: 2, host: 'broker-b', port: 9093 }) };
  };
  client.requestBrokerWithVersion = async (target, apiKey, _versions, bodyForVersion) => {
    assert.equal(apiKey, 65);
    const apiVersion = 0;
    describeTargets.push(target.nodeId);
    const transactionalId = decodeDescribeTransactionsRequest(bodyForVersion(apiVersion)).transactionalIds[0];
    assert.ok(transactionalId);
    return { apiVersion, response: { body: encodeDescribeTransactionsResponse({
      throttleTimeMs: target.nodeId,
      transactionStates: [{
        errorCode: 0,
        transactionalId,
        transactionState: 'Ongoing',
        transactionTimeoutMs: 60_000,
        transactionStartTimeMs: 1n,
        producerId: BigInt(target.nodeId),
        producerEpoch: 0,
        topics: [],
      }],
    }) } };
  };
  const descriptions = await client.describeTransactions({ transactionalIds: ['txn-a', 'txn-b'] });
  assert.deepEqual(findRequests, ['txn-a', 'txn-b']);
  assert.deepEqual(describeTargets, [1, 2]);
  assert.equal(descriptions.throttleTimeMs, 2);
  assert.deepEqual(descriptions.transactionStates.map(({ transactionalId, producerId }) => [transactionalId, producerId]), [
    ['txn-a', 1n], ['txn-b', 2n],
  ]);

  client.fetchMetadata = async () => ({
    brokers: [broker, { nodeId: 2, host: 'broker-b', port: 9093 }],
    topics: [{
      name: '__transaction_state', errorCode: 0,
      partitions: [
        { partitionIndex: 0, leaderId: 1 },
        { partitionIndex: 1, leaderId: 2 },
      ],
    }],
  });
  const listTargets = [];
  client.requestToBrokerWithVersion = async (target, apiKey, _versions, bodyForVersion) => {
    assert.equal(apiKey, 66);
    const apiVersion = 2;
    bodyForVersion(apiVersion);
    listTargets.push(target.nodeId);
    return {
      apiVersion,
      response: { body: encodeListTransactionsResponse({
        throttleTimeMs: target.nodeId,
        errorCode: 0,
        unknownStateFilters: ['UnknownState'],
        transactionStates: [{
          transactionalId: `txn-${target.nodeId}`,
          producerId: BigInt(target.nodeId),
          transactionState: 'Ongoing',
        }],
      }) },
    };
  };
  const listed = await client.listTransactions({ stateFilters: ['Ongoing'] });
  assert.deepEqual(listTargets, [1, 2]);
  assert.equal(listed.throttleTimeMs, 2);
  assert.deepEqual(listed.unknownStateFilters, ['UnknownState']);
  assert.deepEqual(listed.transactionStates.map(({ transactionalId }) => transactionalId), ['txn-1', 'txn-2']);
});

test('Kafka client deletes topics and routes offset deletion through the group coordinator', async (t) => {
  const { client } = connectedClient();
  t.after(() => client.disconnect());

  let adminRequest;
  client.requestAdminBroker = async (apiKey, supportedVersions, body) => {
    adminRequest = { apiKey, supportedVersions, body };
    return {
      body: new KafkaEncoder().writeInt32(5).writeArray([
        { name: 'orders', errorCode: 0 },
        { name: 'missing', errorCode: 3 },
      ], (topic, output) => output.writeString(topic.name).writeInt16(topic.errorCode)).toUint8Array(),
    };
  };
  const deletedTopics = await client.deleteTopics({ topics: ['orders', 'missing'], timeoutMs: 500 });
  assert.deepEqual(deletedTopics, {
    throttleTimeMs: 5,
    topics: [{ name: 'orders', errorCode: 0 }, { name: 'missing', errorCode: 3 }],
  });
  assert.equal(adminRequest?.apiKey, 20);
  assert.deepEqual(adminRequest?.supportedVersions, { minimum: 1, maximum: 3 });
  const deleteRequest = new KafkaDecoder(adminRequest?.body);
  assert.deepEqual(deleteRequest.readArray((input) => input.readString()), ['orders', 'missing']);
  assert.equal(deleteRequest.readInt32(), 500);
  deleteRequest.expectEnd('DeleteTopics v1 request');

  let coordinatorError = 15;
  let brokerRequests = 0;
  client.requestBootstrapBroker = async (apiKey, supportedVersions, body) => {
    assert.equal(apiKey, 10);
    assert.deepEqual(supportedVersions, { minimum: 1, maximum: 1 });
    const request = new KafkaDecoder(body);
    assert.equal(request.readString(), 'orders-group');
    assert.equal(request.readInt8(), 0);
    request.expectEnd('FindCoordinator v1 request');
    return { body: encodeFindCoordinatorResponseV1(coordinatorError, broker, 'coordinator unavailable', 9) };
  };
  client.requestBroker = async (target, apiKey, supportedVersions, body) => {
    brokerRequests += 1;
    assert.deepEqual(target, broker);
    assert.equal(apiKey, 47);
    assert.deepEqual(supportedVersions, { minimum: 0, maximum: 0 });
    assert.deepEqual(decodeOffsetDeleteRequestV0(body), {
      groupId: 'orders-group',
      topics: [{ name: 'orders', partitions: [0, 1] }],
    });
    return { body: encodeOffsetDeleteResponseV0({
      errorCode: 0,
      throttleTimeMs: 2,
      topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 0 }] }],
    }) };
  };

  assert.deepEqual(await client.deleteOffsets({ groupId: '', topics: [] }), {
    errorCode: 24, throttleTimeMs: 0, topics: [],
  });
  assert.deepEqual(await client.deleteOffsets({
    groupId: 'orders-group', topics: [{ name: 'orders', partitions: [0, 1] }],
  }), { errorCode: 15, throttleTimeMs: 9, topics: [] });
  assert.equal(brokerRequests, 0);

  coordinatorError = 0;
  assert.deepEqual(await client.deleteOffsets({
    groupId: 'orders-group', topics: [{ name: 'orders', partitions: [0, 1] }],
  }), {
    errorCode: 0,
    throttleTimeMs: 2,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 0 }] }],
  });
  assert.equal(brokerRequests, 1);
});

test('Kafka client describes broker configs separately and preserves resource order', async (t) => {
  const { client } = connectedClient();
  t.after(() => client.disconnect());
  client.requestAdminBrokerWithVersion = async (apiKey, _versions, bodyForVersion) => {
    assert.equal(apiKey, 32);
    bodyForVersion(4);
    return {
      apiVersion: 4,
      response: { body: encodeDescribeConfigsResponse(4, {
        throttleTimeMs: 5,
        results: [{
          errorCode: 0,
          errorMessage: null,
          resourceType: 2,
          resourceName: 'orders',
          configs: [],
        }],
      }) },
    };
  };
  client.requestBrokerWithVersion = async (target, apiKey, _versions, bodyForVersion) => {
    assert.equal(target.nodeId, 1);
    assert.equal(apiKey, 32);
    bodyForVersion(4);
    return {
      apiVersion: 4,
      response: { body: encodeDescribeConfigsResponse(4, {
        throttleTimeMs: 10,
        results: [{
          errorCode: 0,
          errorMessage: null,
          resourceType: 4,
          resourceName: '1',
          configs: [],
        }],
      }) },
    };
  };

  const result = await client.describeConfigs({
    resources: [
      { resourceType: 4, resourceName: 'invalid' },
      { resourceType: 4, resourceName: '2147483648' },
      { resourceType: 4, resourceName: '2' },
      { resourceType: 4, resourceName: '1' },
      { resourceType: 2, resourceName: 'orders' },
    ],
    includeSynonyms: true,
    includeDocumentation: true,
  });
  assert.equal(result.throttleTimeMs, 10);
  assert.deepEqual(result.results.map(({ errorCode, resourceName }) => [errorCode, resourceName]), [
    [42, 'invalid'],
    [42, '2147483648'],
    [8, '2'],
    [0, '1'],
    [0, 'orders'],
  ]);

});

test('Kafka client reports top-level Metadata API errors', async (t) => {
  const { client, connection } = connectedClient();
  t.after(() => client.disconnect());
  client.apiVersionList = versions.map((range) => range.apiKey === 3
    ? { ...range, minVersion: 0, maxVersion: 13 }
    : range);
  connection.request = async (request) => {
    assert.equal(request.apiKey, 3);
    assert.equal(request.apiVersion, 13);
    const body = new KafkaEncoder()
      .writeInt32(0)
      .writeCompactArray([broker], (metadataBroker, output) => {
        output.writeInt32(metadataBroker.nodeId)
          .writeCompactString(metadataBroker.host)
          .writeInt32(metadataBroker.port)
          .writeCompactNullableString(null)
          .writeTaggedFields();
      })
      .writeCompactNullableString('cluster-a')
      .writeInt32(broker.nodeId)
      .writeCompactArray([], () => {})
      .writeInt16(5)
      .writeTaggedFields()
      .toUint8Array();
    return { body };
  };

  await assert.rejects(client.fetchMetadata(), (error) =>
    error instanceof KafkaBrokerError && error.errorCode === 5);
});

test('Kafka client sends one-way broker requests and removes failed routes', async (t) => {
  const { client, connection, requests } = connectedClient();
  t.after(() => client.disconnect());
  const sent = await client.requestToBrokerWithVersion(
    broker,
    61,
    { minimum: 0, maximum: 0 },
    () => Uint8Array.of(1),
    false,
  );
  assert.deepEqual(sent, { response: undefined, apiVersion: 0 });
  assert.equal(requests.at(-1)?.apiKey, 61);

  const requestError = new Error('broker disconnected');
  connection.request = async () => {
    connection.connected = false;
    throw requestError;
  };
  await assert.rejects(client.requestToBrokerWithVersion(
    broker,
    61,
    { minimum: 0, maximum: 0 },
    () => new Uint8Array(0),
  ), requestError);
  assert.equal(client.nodeConnections.has(broker.nodeId), false);

  let openingConnectionClosed = false;
  client.openingNodeConnections.add({ close() { openingConnectionClosed = true; } });
  client.disconnect();
  assert.equal(openingConnectionClosed, true);
});

test('Kafka client deletes records by leader and reports metadata or response failures', async (t) => {
  const { client } = connectedClient();
  t.after(() => client.disconnect());
  let metadataValue = {
    brokers: [broker, { nodeId: 2, host: 'broker-b', port: 9093 }],
    topics: [
      { name: 'orders', errorCode: 0, partitions: [{ partitionIndex: 0, errorCode: 0, leaderId: 1 }] },
      { name: 'payments', errorCode: 0, partitions: [{ partitionIndex: 1, errorCode: 0, leaderId: 2 }] },
    ],
  };
  let responseError = 0;
  let omitResponse = false;
  const requests = [];
  client.fetchMetadata = async () => metadataValue;
  client.requestToBroker = async (target, apiKey, supportedVersions, body) => {
    assert.equal(apiKey, 21);
    assert.deepEqual(supportedVersions, { minimum: 1, maximum: 1 });
    const decoder = new KafkaDecoder(body);
    const topics = decoder.readArray((input) => ({
      name: input.readString(),
      partitions: input.readArray((partition) => ({
        partitionIndex: partition.readInt32(),
        offset: partition.readInt64(),
      })),
    }));
    const timeoutMs = decoder.readInt32();
    decoder.expectEnd('DeleteRecords v1 request');
    requests.push({ target, topics, timeoutMs });
    if (omitResponse) {
      return undefined;
    }
    return { body: deleteRecordsResponseBody(omitResponse ? [] : topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map((partition) => ({
        partitionIndex: partition.partitionIndex,
        lowWatermark: 4n,
        errorCode: responseError,
      })),
    })), 3) };
  };

  assert.deepEqual(await client.deleteRecords({ partitions: [] }), []);
  await assert.rejects(client.deleteRecords({ timeoutMs: -1, partitions: [] }), /timeout/u);
  await assert.rejects(client.deleteRecords({ partitions: [
    { topic: '.', partition: 0, offset: 0n },
  ] }), KafkaProtocolError);
  await assert.rejects(client.deleteRecords({ partitions: [
    { topic: 'orders', partition: 0, offset: -2n },
  ] }), KafkaProtocolError);
  await assert.rejects(client.deleteRecords({ partitions: [
    { topic: 'orders', partition: 0, offset: 1n },
    { topic: 'orders', partition: 0, offset: 2n },
  ] }), /duplicate/u);

  const requested = [
    { topic: 'orders', partition: 0, offset: 7n },
    { topic: 'payments', partition: 1, offset: -1n },
  ];
  const results = await client.deleteRecords({ timeoutMs: 500, partitions: requested });
  assert.deepEqual(results, [
    { topic: 'orders', partition: 0, lowWatermark: 4n },
    { topic: 'payments', partition: 1, lowWatermark: 4n },
  ]);
  assert.deepEqual(requests.map(({ target, topics, timeoutMs }) => [target.nodeId, topics.length, timeoutMs]), [
    [1, 1, 500], [2, 1, 500],
  ]);

  metadataValue = { brokers: [broker], topics: [] };
  await assert.rejects(client.deleteRecords({ partitions: [requested[0]] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 3);
  metadataValue = { brokers: [broker], topics: [{ name: 'orders', errorCode: 6, partitions: [] }] };
  await assert.rejects(client.deleteRecords({ partitions: [requested[0]] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 6);
  metadataValue = { brokers: [broker], topics: [{ name: 'orders', errorCode: 0, partitions: [] }] };
  await assert.rejects(client.deleteRecords({ partitions: [requested[0]] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 3);
  metadataValue = { brokers: [broker], topics: [{
    name: 'orders', errorCode: 0, partitions: [{ partitionIndex: 0, errorCode: 6, leaderId: 1 }],
  }] };
  await assert.rejects(client.deleteRecords({ partitions: [requested[0]] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 6);
  metadataValue.topics[0].partitions[0].errorCode = 0;
  metadataValue.topics[0].partitions[0].leaderId = -1;
  await assert.rejects(client.deleteRecords({ partitions: [requested[0]] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 5);
  metadataValue.topics[0].partitions[0].leaderId = 9;
  await assert.rejects(client.deleteRecords({ partitions: [requested[0]] }), /no address for leader 9/u);
  metadataValue.topics[0].partitions[0].leaderId = 1;
  responseError = 5;
  await assert.rejects(client.deleteRecords({ partitions: [requested[0]] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 5);
  responseError = 0;
  omitResponse = true;
  await assert.rejects(client.deleteRecords({ partitions: [requested[0]] }), /no DeleteRecords response/u);
  omitResponse = false;
  client.requestToBroker = async () => ({ body: deleteRecordsResponseBody([]) });
  await assert.rejects(client.deleteRecords({ partitions: [requested[0]] }), /response omitted/u);
});

test('Kafka client routes DescribeProducers by partition leader and falls back for unresolved partitions', async (t) => {
  const { client, connection: bootstrapConnection } = connectedClient();
  t.after(() => client.disconnect());
  const remoteBroker = { nodeId: 2, host: 'broker-b', port: 9093 };
  const remoteRequests = [];
  const bootstrapRequests = [];
  const makeResponse = (requests, throttleTimeMs) => ({
    connected: true,
    async request(request) {
      requests.push(request);
      const decoded = decodeDescribeProducersRequest(0, request.body);
      return { body: encodeDescribeProducersResponse(0, {
        throttleTimeMs,
        topics: decoded.topics.map((topic) => ({
          name: topic.name,
          partitions: topic.partitionIndexes.filter((partitionIndex) => partitionIndex !== 4).map((partitionIndex) => ({
            partitionIndex,
            errorCode: 0,
            errorMessage: null,
            activeProducers: [],
          })),
        })),
      }) };
    },
    async send() {},
    close() { this.connected = false; },
  });
  const remoteConnection = makeResponse(remoteRequests, 8);
  bootstrapConnection.request = makeResponse(bootstrapRequests, 3).request;
  client.nodeConnections.set(remoteBroker.nodeId, { connection: remoteConnection, apiVersions: versions });
  client.fetchMetadata = async () => ({
    brokers: [broker, remoteBroker],
    topics: [{
      name: 'orders', errorCode: 0,
      partitions: [
        { partitionIndex: 0, errorCode: 0, leaderId: remoteBroker.nodeId },
        { partitionIndex: 1, errorCode: 0, leaderId: broker.nodeId },
        { partitionIndex: 2, errorCode: 5, leaderId: broker.nodeId },
      ],
    }],
  });

  const described = await client.describeProducers({
    topics: [{ name: 'orders', partitionIndexes: [0, 1, 2, 3, 4] }],
  });
  assert.deepEqual(described.topics[0]?.partitions.map(({ partitionIndex, errorCode }) => [partitionIndex, errorCode]), [
    [0, 0], [1, 0], [2, 0], [3, 0], [4, 3],
  ]);
  assert.equal(described.throttleTimeMs, 8);
  assert.equal(remoteRequests.length, 1);
  assert.equal(decodeDescribeProducersRequest(0, remoteRequests[0].body).topics[0]?.partitionIndexes[0], 0);
  assert.equal(bootstrapRequests.length, 2);
  assert.equal(decodeDescribeProducersRequest(0, bootstrapRequests[0].body).topics[0]?.partitionIndexes[0], 1);
  assert.deepEqual(decodeDescribeProducersRequest(0, bootstrapRequests[1].body).topics[0]?.partitionIndexes, [2, 3, 4]);
});

test('Kafka client reports missing broker routes and empty admin responses', async (t) => {
  const { client } = connectedClient();
  t.after(() => client.disconnect());
  client.fetchMetadata = async () => client.metadataValue;
  client.metadataValue = {
    brokers: [broker],
    topics: [{
      name: 'orders',
      errorCode: 0,
      partitions: [{ partitionIndex: 0, errorCode: 0, leaderId: broker.nodeId }],
    }],
  };

  await assert.rejects(client.describeLogDirs({ brokerIds: [2] }), /no address for broker 2/u);
  await assert.rejects(client.alterReplicaLogDirs({ assignments: [{
    brokerId: 2, topic: 'orders', partition: 0, logDir: '/var/lib/kafka-2',
  }] }), /no address for broker 2/u);
  client.metadataValue.brokers = [];
  const unresolved = await client.describeProducers({
    topics: [{ name: 'orders', partitionIndexes: [0] }],
  });
  assert.equal(unresolved.topics[0]?.partitions[0]?.errorCode, 3);

  client.metadataValue.brokers = [broker];
  client.requestToBrokerWithVersion = async () => ({ response: undefined, apiVersion: 0 });
  await assert.rejects(client.describeProducers({
    topics: [{ name: 'orders', partitionIndexes: [0] }],
  }), /did not return a DescribeProducers response/u);
  await assert.rejects(client.describeLogDirs(), /did not return a DescribeLogDirs response/u);
  await assert.rejects(client.alterReplicaLogDirs({ assignments: [{
    brokerId: 1, topic: 'orders', partition: 0, logDir: '/var/lib/kafka-2',
  }] }), /did not return an AlterReplicaLogDirs response/u);

  const bootstrapUnavailable = new KafkaClient({ brokers: ['broker-a:9092'] });
  bootstrapUnavailable.connect = async () => {};
  t.after(() => bootstrapUnavailable.disconnect());
  await assert.rejects(bootstrapUnavailable.describeCluster(), /bootstrap connection is unavailable/u);
});

test('Kafka client admin APIs validate arguments and surface broker errors', async (t) => {
  const { client } = connectedClient(42);
  t.after(() => client.disconnect());

  await assert.rejects(client.alterReplicaLogDirs({ assignments: [{
    brokerId: 1, topic: 'orders', partition: -1, logDir: '/var/lib/kafka',
  }] }), KafkaProtocolError);
  await assert.rejects(client.alterReplicaLogDirs({ assignments: [
    { brokerId: 1, topic: 'orders', partition: 0, logDir: '/var/lib/kafka' },
    { brokerId: 1, topic: 'orders', partition: 0, logDir: '/var/lib/kafka-2' },
  ] }), /multiple log directories/u);
  await assert.rejects(client.electLeaders({ timeoutMs: -1 }), /non-negative INT32/u);
  await assert.rejects(client.electLeaders({ topicPartitions: [{ topic: '', partitions: [0] }] }), /topic partitions/u);
  await assert.rejects(client.electLeaders(), (error) => error instanceof KafkaBrokerError && error.errorCode === 42);
  await assert.rejects(client.alterPartitionReassignments({ topics: [] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 42);
  await assert.rejects(client.listPartitionReassignments(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 42);
  await assert.rejects(client.listTransactions(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 42);
  await assert.rejects(client.describeLogDirs({ brokerIds: [1] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 42);
  await assert.rejects(client.describeMetadataQuorum(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 42);
  await assert.rejects(client.addRaftVoter({
    clusterId: null, timeoutMs: 1, voterId: 2, voterDirectoryId: directoryId,
    listeners: [{ name: 'CONTROLLER', host: 'controller-b', port: 9093 }],
  }), (error) => error instanceof KafkaBrokerError && error.errorCode === 42);
  await assert.rejects(client.removeRaftVoter({ clusterId: null, voterId: 2, voterDirectoryId: directoryId }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 42);
  await assert.rejects(client.unregisterBroker(2),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 42);
  await assert.rejects(client.unregisterController(1),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 42);
  await assert.rejects(client.registerController({
    controllerId: 1, incarnationId: directoryId, zkMigrationReady: false,
    listeners: [{ name: 'CONTROLLER', host: 'controller-a', port: 9093, securityProtocol: 0 }],
    features: [{ name: 'kraft.version', minSupportedVersion: 0, maxSupportedVersion: 1 }],
  }), (error) => error instanceof KafkaBrokerError && error.errorCode === 42);
  await assert.rejects(client.describeCluster(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 42);
});

test('Kafka client reports the assigned names for broker IDs 102 and 109', async (t) => {
  for (const [errorCode, expectedName] of [
    [102, 'BROKER_ID_NOT_REGISTERED'],
    [109, 'OFFSET_MOVED_TO_TIERED_STORAGE'],
  ]) {
    const { client } = connectedClient(errorCode);
    t.after(() => client.disconnect());
    await assert.rejects(client.describeLogDirs({ brokerIds: [broker.nodeId] }), (error) => {
      assert.ok(error instanceof KafkaBrokerError);
      assert.equal(error.errorCode, errorCode);
      assert.equal(error.message, `Kafka DescribeLogDirs failed: ${expectedName}`);
      return true;
    });
  }
});

test('Kafka client reports broker errors from ACL, quota, feature, SCRAM, token, and config APIs', async (t) => {
  const { client, connection } = connectedClient();
  t.after(() => client.disconnect());
  const apiVersions = [
    ...versions,
    { apiKey: 29, minVersion: 1, maxVersion: 3 },
    { apiKey: 39, minVersion: 1, maxVersion: 2 },
    { apiKey: 40, minVersion: 1, maxVersion: 2 },
    { apiKey: 48, minVersion: 0, maxVersion: 1 },
    { apiKey: 50, minVersion: 0, maxVersion: 0 },
    { apiKey: 57, minVersion: 0, maxVersion: 1 },
    { apiKey: 74, minVersion: 0, maxVersion: 1 },
  ];
  client.apiVersionList = apiVersions;
  client.nodeConnections.set(broker.nodeId, { connection, apiVersions });
  client.controllerBootstrapConnection = { connection, apiVersions };
  const errorResponse = { throttleTimeMs: 0, errorCode: 42, errorMessage: 'broker rejected request' };
  const responses = new Map([
    [29, (version) => encodeDescribeAclsResponse(version, { ...errorResponse, resources: [] })],
    [39, (version) => encodeRenewDelegationTokenResponse(version, { ...errorResponse, expiryTimestampMs: 0n })],
    [40, (version) => encodeExpireDelegationTokenResponse(version, { ...errorResponse, expiryTimestampMs: 0n })],
    [48, (version) => encodeDescribeClientQuotasResponse(version, { ...errorResponse, entries: [] })],
    [50, (version) => encodeDescribeUserScramCredentialsResponse(version, { ...errorResponse, results: [] })],
    [57, (version) => encodeUpdateFeaturesResponse(version, { ...errorResponse, results: [] })],
    [74, (version) => encodeListConfigResourcesResponse(version, { throttleTimeMs: 0, errorCode: 42, resources: [] })],
  ]);
  connection.request = async ({ apiKey, apiVersion }) => {
    if (apiKey === 3) {return { body: metadataResponse() };}
    const encode = responses.get(apiKey);
    assert.ok(encode, `unexpected admin API key ${apiKey}`);
    return { body: encode(apiVersion) };
  };

  const brokerRejected = (error) => error instanceof KafkaBrokerError && error.errorCode === 42;
  await assert.rejects(client.describeAcls({
    resourceType: 0, resourceName: null, patternType: 0, principal: null, host: null, operation: 0, permissionType: 0,
  }), brokerRejected);
  await assert.rejects(client.describeClientQuotas({ components: [], strict: false }), brokerRejected);
  await assert.rejects(client.describeUserScramCredentials(), brokerRejected);
  await assert.rejects(client.renewDelegationToken({ hmac: new Uint8Array(32), renewPeriodMs: 5n }), brokerRejected);
  await assert.rejects(client.expireDelegationToken({ hmac: new Uint8Array(32), expiryTimePeriodMs: -1n }), brokerRejected);
  await assert.rejects(client.listConfigResources(), brokerRejected);
  await assert.rejects(client.updateFeatures({ featureUpdates: [] }), brokerRejected);

  responses.set(57, (version) => encodeUpdateFeaturesResponse(version, {
    throttleTimeMs: 0,
    errorCode: 0,
    errorMessage: null,
    results: [{ feature: 'kraft.version', errorCode: 42, errorMessage: 'feature rejected' }],
  }));
  await assert.rejects(client.updateFeatures({ featureUpdates: [] }), /UpdateFeatures failed for kraft\.version/u);
});

test('Kafka client routes delegation-token APIs through bootstrap when metadata has no controller', async (t) => {
  const { client, connection, requests } = connectedClient();
  t.after(() => client.disconnect());
  const apiVersions = [
    ...versions,
    { apiKey: 38, minVersion: 1, maxVersion: 3 },
    { apiKey: 39, minVersion: 1, maxVersion: 2 },
    { apiKey: 40, minVersion: 1, maxVersion: 2 },
    { apiKey: 41, minVersion: 1, maxVersion: 3 },
  ];
  client.apiVersionList = apiVersions;
  client.nodeConnections.set(broker.nodeId, { connection, apiVersions });
  client.controllerBootstrapConnection = { connection, apiVersions };

  const metadataWithoutController = new KafkaEncoder()
    .writeArray([broker], (value, output) => {
      output.writeInt32(value.nodeId).writeString(value.host).writeInt32(value.port).writeNullableString(null);
    })
    .writeInt32(-1)
    .writeArray([], () => {})
    .toUint8Array();
  const tokenResponse = {
    throttleTimeMs: 0,
    errorCode: 0,
    principalType: 'User',
    principalName: 'user03',
    requesterPrincipalType: 'User',
    requesterPrincipalName: 'admin',
    issueTimestampMs: 10n,
    expiryTimestampMs: 20n,
    maxTimestampMs: 30n,
    tokenId: 'token-a',
    hmac: Uint8Array.of(1, 2, 3),
  };
  connection.request = async ({ apiKey, apiVersion }) => {
    requests.push({ apiKey, apiVersion });
    if (apiKey === 3) {return { body: metadataWithoutController };}
    if (apiKey === 38) {return { body: encodeCreateDelegationTokenResponse(apiVersion, tokenResponse) };}
    if (apiKey === 39) {return { body: encodeRenewDelegationTokenResponse(apiVersion, {
      throttleTimeMs: 0, errorCode: 0, expiryTimestampMs: 40n,
    }) };}
    if (apiKey === 40) {return { body: encodeExpireDelegationTokenResponse(apiVersion, {
      throttleTimeMs: 0, errorCode: 0, expiryTimestampMs: 15n,
    }) };}
    if (apiKey === 41) {return { body: encodeDescribeDelegationTokenResponse(apiVersion, {
      throttleTimeMs: 0, errorCode: 0, tokens: [{
        principalType: 'User', principalName: 'user03',
        requesterPrincipalType: 'User', requesterPrincipalName: 'admin',
        issueTimestamp: 10n, expiryTimestamp: 20n, maxTimestamp: 30n,
        tokenId: 'token-a', hmac: Uint8Array.of(1, 2, 3), renewers: [],
      }],
    }) };}
    throw new Error(`Unexpected admin API key ${apiKey}`);
  };

  assert.equal((await client.createDelegationToken({ renewers: [], maxLifetimeMs: 50n })).tokenId, 'token-a');
  assert.equal((await client.renewDelegationToken({ hmac: Uint8Array.of(1), renewPeriodMs: 10n })).expiryTimestampMs, 40n);
  assert.equal((await client.expireDelegationToken({ hmac: Uint8Array.of(1), expiryTimePeriodMs: 5n })).expiryTimestampMs, 15n);
  assert.equal((await client.describeDelegationTokens()).tokens[0]?.principalName, 'user03');
  assert.deepEqual(requests.map(({ apiKey }) => apiKey), [3, 38, 3, 39, 3, 40, 3, 41]);

  await assert.rejects(client.alterUserScramCredentials({
    upsertions: [{ name: '', password: 'secret', mechanism: 'SCRAM-SHA-256' }],
  }), /credential name, password, or iteration count is invalid/u);
  await assert.rejects(client.alterUserScramCredentials({
    upsertions: [{ name: 'user03', password: 'secret', mechanism: 'SCRAM-SHA-256', iterations: 4095 }],
  }), /credential name, password, or iteration count is invalid/u);
});

test('broker config operations preserve resource order and report missing responses', async (t) => {
  const { client } = connectedClient();
  t.after(() => client.disconnect());
  client.requestBootstrapBroker = async (apiKey) => {
    assert.equal(apiKey, 3);
    return { body: metadataResponse() };
  };
  const routed = [];
  const responseFor = (apiKey, version, body, route) => {
    const request = apiKey === 32 ? decodeDescribeConfigsRequest(version, body)
      : decodeIncrementalAlterConfigsRequest(version, body);
    routed.push([route, request.resources.map(({ resourceName }) => resourceName)]);
    const resource = request.resources[0];
    const result = { errorCode: 0, errorMessage: null, resourceType: resource.resourceType, resourceName: resource.resourceName };
    return {
      apiVersion: version,
      response: { body: apiKey === 32
        ? encodeDescribeConfigsResponse(version, { throttleTimeMs: 3, results: [{ ...result, configs: [] }] })
        : encodeIncrementalAlterConfigsResponse(version, { throttleTimeMs: 3, responses: [result] }) },
    };
  };
  client.requestAdminBrokerWithVersion = async (apiKey, _versions, body) => {
    const version = apiKey === 32 ? 4 : 1;
    return responseFor(apiKey, version, body(version), 'admin');
  };
  client.requestBrokerWithVersion = async (target, apiKey, _versions, body) => {
    assert.equal(target.nodeId, 1);
    const version = apiKey === 32 ? 4 : 1;
    return responseFor(apiKey, version, body(version), 'broker');
  };
  for (const operation of ['describe', 'alter']) {
    const type = operation === 'describe' ? 4 : 8;
    const resources = [
      { resourceType: type, resourceName: 'bad' }, { resourceType: type, resourceName: '2147483648' },
      { resourceType: type, resourceName: '2' }, { resourceType: type, resourceName: '1' },
      { resourceType: type, resourceName: '01' }, { resourceType: 2, resourceName: 'orders' },
      { resourceType: type, resourceName: '' },
    ];
    const result = operation === 'describe'
      ? await client.describeConfigs({ resources })
      : await client.incrementalAlterConfigs({ resources: resources.map((resource) => ({ ...resource, configs: [] })), validateOnly: true });
    const entries = operation === 'describe' ? result.results : result.responses;
    assert.equal(result.throttleTimeMs, 3);
    assert.deepEqual(entries.map(({ errorCode, resourceName }) => [errorCode, resourceName]), [
      [42, 'bad'], [42, '2147483648'], [8, '2'], [0, '1'], [8, '01'], [0, 'orders'], [8, ''],
    ]);
    assert.deepEqual(routed.splice(0), [['admin', ['orders', '']], ['broker', ['1', '01']]]);
  }
});
