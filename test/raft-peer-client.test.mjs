import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaConnection } from '../dist/network/kafka-connection.js';
import { KafkaEncoder } from '../dist/protocol/codec.js';
import { encodeBrokerHeartbeatResponse, encodeBrokerRegistrationResponse } from '../dist/protocol/broker-lifecycle.js';
import { encodeControllerLifecycleResponse } from '../dist/protocol/controller-lifecycle.js';
import { encodeDescribeQuorumResponse } from '../dist/protocol/describe-quorum.js';
import { decodeFetchRequest, encodeFetchResponse } from '../dist/protocol/fetch.js';
import { encodeAllocateProducerIdsResponse } from '../dist/protocol/producer-id.js';
import {
  decodeAddRaftVoterRequest, decodeRemoveRaftVoterRequest, decodeUpdateRaftVoterRequest,
  encodeAddRaftVoterResponse, encodeRemoveRaftVoterResponse, encodeUpdateRaftVoterResponse,
} from '../dist/protocol/raft-voters.js';
import { decodeRemoteLogMetadataRequest, encodeRemoteLogMetadataResponse } from '../dist/protocol/remote-log-metadata.js';
import { encodeAlterPartitionResponseV2 } from '../dist/raft/alter-partition-protocol.js';
import { encodeBeginQuorumEpochResponse } from '../dist/raft/epoch-protocol.js';
import { encodeRaftFetchResponseV12, metadataTopicId } from '../dist/raft/fetch-protocol.js';
import { encodeFetchSnapshotResponse } from '../dist/raft/fetch-snapshot-protocol.js';
import { encodeVoteResponse } from '../dist/raft/protocol.js';
import { KafkaRaftPeerClient } from '../dist/raft/peer-client.js';

const directoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const registration = {
  controllerId: 1, incarnationId: directoryId, zkMigrationReady: true,
  listeners: [{ name: 'CONTROLLER', host: 'localhost', port: 9093, securityProtocol: 0 }],
  features: [{ name: 'kraft.version', minSupportedVersion: 0, maxSupportedVersion: 1 }],
};

test('Raft peer client routes every controller and broker request to its response codec', async () => {
  const lifecycleResponse = { throttleTimeMs: 0, errorCode: 0, errorMessage: null };
  const epochResponse = { apiVersion: 1, errorCode: 0, topics: [] };
  const brokerRegistrationResponse = { throttleTimeMs: 0, errorCode: 0, brokerEpoch: 4n };
  const heartbeatResponse = {
    throttleTimeMs: 0, errorCode: 0, isCaughtUp: true, isFenced: false, shouldShutDown: false,
  };
  const voterResponse = { throttleTimeMs: 0, errorCode: 0, errorMessage: null };
  const updateResponse = { throttleTimeMs: 0, errorCode: 0,
    currentLeader: { leaderId: 1, leaderEpoch: 2, host: 'localhost', port: 9093 } };
  const responseBodies = new Map([
    [70, encodeControllerLifecycleResponse(lifecycleResponse)],
    [94, encodeControllerLifecycleResponse(lifecycleResponse)],
    [18, encodeApiVersionsBody()],
    [55, encodeDescribeQuorumResponse(2, {
      errorCode: 0, errorMessage: null,
      topics: [{ name: '__cluster_metadata', partitions: [{
        partitionIndex: 0, errorCode: 0, errorMessage: null, leaderId: 1, leaderEpoch: 2,
        highWatermark: 3n,
        currentVoters: [{
          replicaId: 1, replicaDirectoryId: directoryId, logEndOffset: 3n,
          lastFetchTimestamp: 2n, lastCaughtUpTimestamp: 2n,
        }],
        observers: [],
      }] }],
      nodes: [],
    })],
    [52, encodeVoteResponse({ apiVersion: 2, errorCode: 0, topics: [] })],
    [53, encodeBeginQuorumEpochResponse(epochResponse)],
    [54, encodeBeginQuorumEpochResponse(epochResponse)],
    [1, encodeRaftFetchResponseV12({ errorCode: 0, sessionId: 0, topics: [] })],
    [59, encodeFetchSnapshotResponse(1, { throttleTimeMs: 0, errorCode: 0, topics: [] })],
    [56, encodeAlterPartitionResponseV2({ topics: [] })],
    [67, encodeAllocateProducerIdsResponse({
      throttleTimeMs: 0, errorCode: 0, producerIdStart: 10n, producerIdLen: 5,
    })],
    [62, encodeBrokerRegistrationResponse(brokerRegistrationResponse)],
    [63, encodeBrokerHeartbeatResponse(heartbeatResponse)],
    [80, encodeAddRaftVoterResponse(1, voterResponse)],
    [81, encodeRemoveRaftVoterResponse(voterResponse)],
    [82, encodeUpdateRaftVoterResponse(0, updateResponse)],
    [1000, encodeRemoteLogMetadataResponse({ errorCode: 0, committedOffset: 12n })],
  ]);

  const originalMethods = {
    connect: KafkaConnection.prototype.connect,
    request: KafkaConnection.prototype.request,
    close: KafkaConnection.prototype.close,
  };
  const calls = [];
  const requestTimeouts = [];
  let closeCount = 0;
  KafkaConnection.prototype.connect = async function connect() {};
  KafkaConnection.prototype.request = async function request(options) {
    calls.push(options);
    requestTimeouts.push({ apiKey: options.apiKey, timeoutMs: this.options.requestTimeoutMs });
    const body = options.apiKey === 18 && options.apiVersion === 0
      ? new KafkaEncoder().writeInt16(0).writeArray([
        { apiKey: 18, minVersion: 0, maxVersion: 5 },
        { apiKey: 1, minVersion: 12, maxVersion: 12 },
        { apiKey: 56, minVersion: 2, maxVersion: 3 },
      ], (version, output) => output.writeInt16(version.apiKey)
        .writeInt16(version.minVersion).writeInt16(version.maxVersion)).toUint8Array()
      : responseBodies.get(options.apiKey);
    assert.ok(body, `No fake response for API key ${options.apiKey}`);
    return { correlationId: 1, body };
  };
  KafkaConnection.prototype.close = function close() { closeCount += 1; };

  try {
    const client = new KafkaRaftPeerClient({
      endpoint: { name: 'CONTROLLER', host: 'localhost', port: 9093 },
      connectionTimeoutMs: 100, requestTimeoutMs: 50,
    });
    assert.deepEqual(await client.registerController(registration), lifecycleResponse);
    assert.deepEqual(await client.unregisterController(1), lifecycleResponse);
    assert.deepEqual(await client.getSupportedKRaftVersionRange(), {
      name: 'kraft.version', minVersion: 1, maxVersion: 2,
    });

    const quorumResponse = await client.describeMetadataQuorum();
    assert.equal(quorumResponse.errorCode, 0);
    assert.equal(quorumResponse.topics[0].name, '__cluster_metadata');

    const voteRequest = {
      apiVersion: 2, clusterId: 'cluster-a', voterId: 1,
      topics: [{ name: 'orders', partitions: [{
        partitionIndex: 0, replicaEpoch: 2, replicaId: 1,
        replicaDirectoryId: directoryId, voterDirectoryId: directoryId,
        lastOffsetEpoch: 1, lastOffset: 5n, preVote: true,
      }] }],
    };
    assert.deepEqual(await client.requestVote(voteRequest), {
      apiVersion: 2, errorCode: 0, topics: [],
    });
    assert.deepEqual(await client.beginQuorumEpoch({ clusterId: null, voterId: 1, topics: [], leaderEndpoints: [] }), epochResponse);
    assert.deepEqual(await client.endQuorumEpoch({ clusterId: null, topics: [], leaderEndpoints: [] }), epochResponse);

    const fetchRequest = {
      clusterId: 'cluster-a', replicaId: -1, maxWaitMs: 100, minBytes: 1, maxBytes: 1024,
      isolationLevel: 0, sessionId: 0, sessionEpoch: -1, topics: [],
    };
    assert.deepEqual(await client.fetchMetadataLog(fetchRequest), { errorCode: 0, sessionId: 0, topics: [] });
    const snapshotRequest = { clusterId: null, replicaId: -1, maxBytes: 1024, topics: [] };
    assert.deepEqual(await client.fetchMetadataSnapshot(1, snapshotRequest), {
      throttleTimeMs: 0, errorCode: 0, topics: [],
    });
    assert.deepEqual(await client.alterPartition({ brokerId: 1, brokerEpoch: 1n, topics: [] }), {
      throttleTimeMs: 0, errorCode: 0, topics: [],
    });
    assert.deepEqual(await client.allocateProducerIds(1, 2n), {
      throttleTimeMs: 0, errorCode: 0, producerIdStart: 10n, producerIdLen: 5,
    });

    const brokerRegistration = {
      brokerId: 1, clusterId: 'cluster-a', incarnationId: directoryId,
      listeners: [{ name: 'PLAINTEXT', host: 'localhost', port: 9092, securityProtocol: 0 }],
      features: [{ name: 'metadata.version', minSupportedVersion: 1, maxSupportedVersion: 2 }],
      rack: null, isMigratingZkBroker: false, logDirs: [directoryId], previousBrokerEpoch: -1n,
    };
    assert.deepEqual(await client.registerBroker(4, brokerRegistration), brokerRegistrationResponse);
    assert.deepEqual(await client.brokerHeartbeat(2, {
      brokerId: 1, brokerEpoch: 4n, currentMetadataOffset: 3n,
      wantFence: false, wantShutDown: false, offlineLogDirs: [], cordonedLogDirs: null,
    }), heartbeatResponse);

    const listeners = [{ name: 'CONTROLLER', host: 'localhost', port: 9093 }];
    const voter = { clusterId: 'cluster-a', voterId: 2, voterDirectoryId: directoryId };
    const add = { ...voter, timeoutMs: 7_000, listeners, ackWhenCommitted: true };
    const update = { ...voter, currentLeaderEpoch: 2, listeners,
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1 };
    const remote = { brokerEpoch: 3n, leaderEpoch: 2, record: {
      type: 'remote-log-segment', clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', topicId: 'AgICAgICAgICAgICAgICAg',
      segmentId: 'AwMDAwMDAwMDAwMDAwMDAw', partition: 0, startOffset: 0n, endOffset: 9n,
      maxTimestampMs: 10n, brokerId: 1, eventTimestampMs: 20n, segmentSizeBytes: 100,
      segmentLeaderEpochs: [{ epoch: 2, startOffset: 0n }], transactionIndexEmpty: true, state: 'COPY_SEGMENT_STARTED',
    } };
    assert.deepEqual(await client.addRaftVoter(add), voterResponse);
    assert.deepEqual(await client.removeRaftVoter(voter), voterResponse);
    assert.deepEqual(await client.updateRaftVoter(update), updateResponse);
    assert.deepEqual(await client.commitRemoteLogMetadata(remote), { errorCode: 0, committedOffset: 12n });
    const call = (key) => calls.find(({ apiKey }) => apiKey === key);
    assert.deepEqual(decodeAddRaftVoterRequest(1, call(80).body), add);
    assert.deepEqual(decodeRemoveRaftVoterRequest(call(81).body), voter);
    assert.deepEqual(decodeUpdateRaftVoterRequest(0, call(82).body), update);
    assert.deepEqual(decodeRemoteLogMetadataRequest(call(1000).body), remote);

    assert.deepEqual(calls.map(({ apiKey, apiVersion }) => [apiKey, apiVersion]), [
      [70, 0], [94, 0], [18, 3], [55, 2], [52, 2], [53, 1], [54, 1],
      [18, 0], [18, 3], [1, 12], [59, 1], [18, 0], [18, 3], [56, 3], [67, 0], [62, 4], [63, 2],
      [80, 1], [81, 0], [82, 0], [1000, 0],
    ]);
    assert.equal(calls[0].requestHeaderVersion, 2);
    assert.equal(calls[0].responseHeaderVersion, 1);
    assert.equal(calls[2].apiVersion, 3);
    assert.equal(calls[2].responseHeaderVersion, 0);
    assert.equal(requestTimeouts.find(({ apiKey }) => apiKey === 62)?.timeoutMs, 35_000);
    assert.equal(requestTimeouts.find(({ apiKey }) => apiKey === 80)?.timeoutMs, 8_000);
    assert.equal(requestTimeouts.find(({ apiKey }) => apiKey === 1000)?.timeoutMs, 35_000);
    assert.equal(closeCount, calls.length - 4);
  } finally {
    KafkaConnection.prototype.connect = originalMethods.connect;
    KafkaConnection.prototype.request = originalMethods.request;
    KafkaConnection.prototype.close = originalMethods.close;
  }
});

test('Raft peer fetch maps negotiated request and response partition metadata', async () => {
  const original = { connect: KafkaConnection.prototype.connect, request: KafkaConnection.prototype.request,
    close: KafkaConnection.prototype.close };
  let sent;
  let timeout;
  let closed = 0;
  KafkaConnection.prototype.connect = async function connect() {};
  KafkaConnection.prototype.request = async function request(options) {
    if (options.apiKey === 18) {
      return { body: options.apiVersion === 0
        ? new KafkaEncoder().writeInt16(0).writeArray([
          { apiKey: 18, minVersion: 0, maxVersion: 5 }, { apiKey: 1, minVersion: 12, maxVersion: 18 },
        ], (version, output) => output.writeInt16(version.apiKey)
          .writeInt16(version.minVersion).writeInt16(version.maxVersion)).toUint8Array()
        : encodeApiVersionsBody(18) };
    }
    assert.equal(options.apiKey, 1);
    assert.equal(options.apiVersion, 18);
    sent = decodeFetchRequest(options.apiVersion, options.body);
    timeout = this.options.requestTimeoutMs;
    return { body: encodeFetchResponse(18, [{ name: null, topicId: metadataTopicId, partitions: [
      { partitionIndex: 0, errorCode: 0, highWatermark: 8n, lastStableOffset: 7n, logStartOffset: 1n,
        preferredReadReplica: -1, records: Uint8Array.of(1, 2), currentLeader: { leaderId: 2, leaderEpoch: 4 },
        divergingEpoch: { epoch: 3, endOffset: 5n }, snapshotId: { endOffset: 6n, epoch: 4 },
        abortedTransactions: null },
      { partitionIndex: 1, errorCode: 47, highWatermark: 0n, lastStableOffset: 0n,
        logStartOffset: 0n, preferredReadReplica: -1, records: null, abortedTransactions: null },
    ] }], { sessionId: 2 }) };
  };
  KafkaConnection.prototype.close = function close() { closed += 1; };
  try {
    const client = new KafkaRaftPeerClient({ endpoint: { name: 'CONTROLLER', host: 'localhost', port: 9093 },
      requestTimeoutMs: 50 });
    const response = await client.fetchMetadataLog({
      clusterId: 'cluster-a', replicaId: 1, maxWaitMs: 7000, minBytes: 1, maxBytes: 1024,
      isolationLevel: 1, sessionId: 2, sessionEpoch: 0,
      topics: [{ name: '__cluster_metadata', partitions: [
        { partitionIndex: 0, currentLeaderEpoch: 4, fetchOffset: 3n, lastFetchedEpoch: 3,
          logStartOffset: 1n, maxBytes: 512, replicaDirectoryId: directoryId, highWatermark: 2n },
        { partitionIndex: 1, currentLeaderEpoch: 4, fetchOffset: 0n, lastFetchedEpoch: -1,
          logStartOffset: 0n, maxBytes: 512 },
      ] }],
    });
    assert.equal(sent.replicaId, 1);
    assert.equal(sent.clusterId, 'cluster-a');
    assert.equal(sent.topics[0].topicId, metadataTopicId);
    assert.equal(sent.topics[0].partitions[0].replicaDirectoryId, directoryId);
    assert.equal(sent.topics[0].partitions[0].highWatermark, 2n);
    assert.equal(sent.topics[0].partitions[1].highWatermark, undefined);
    assert.equal(timeout, 8000);
    assert.equal(closed, 1);
    assert.deepEqual(response, { errorCode: 0, sessionId: 2, topics: [{ name: '__cluster_metadata', partitions: [
      { partitionIndex: 0, errorCode: 0, highWatermark: 8n, lastStableOffset: 7n, logStartOffset: 1n,
        currentLeaderId: 2, currentLeaderEpoch: 4, preferredReadReplica: -1, records: Uint8Array.of(1, 2),
        divergingEpoch: { epoch: 3, endOffset: 5n }, snapshotId: { endOffset: 6n, epoch: 4 } },
      { partitionIndex: 1, errorCode: 47, highWatermark: 0n, lastStableOffset: 0n, logStartOffset: 0n,
        currentLeaderId: -1, currentLeaderEpoch: -1, preferredReadReplica: -1, records: null },
    ] }] });
  } finally {
    KafkaConnection.prototype.connect = original.connect;
    KafkaConnection.prototype.request = original.request;
    KafkaConnection.prototype.close = original.close;
  }
});

function encodeApiVersionsBody(maxFetchVersion = 12) {
  const supportedFeatures = new KafkaEncoder().writeCompactArray([{
    name: 'kraft.version', minVersion: 1, maxVersion: 2,
  }], (feature, output) => output.writeCompactString(feature.name)
    .writeInt16(feature.minVersion).writeInt16(feature.maxVersion).writeTaggedFields()).toUint8Array();
  return new KafkaEncoder().writeInt16(0).writeCompactArray([
    { apiKey: 18, minVersion: 0, maxVersion: 5 },
    { apiKey: 1, minVersion: 12, maxVersion: maxFetchVersion },
    { apiKey: 56, minVersion: 2, maxVersion: 3 },
  ], (version, output) => output.writeInt16(version.apiKey)
    .writeInt16(version.minVersion).writeInt16(version.maxVersion).writeTaggedFields()).writeInt32(0)
    .writeTaggedFields(new Map([[0, supportedFeatures]])).toUint8Array();
}

test('Raft peer frames both epoch requests for static and dynamic quorums', async (t) => {
  const { decodeBrokerRequest, encodeBrokerResponse } = await import('../dist/broker/protocol.js');
  const { encodeRequestFrame, decodeResponseBody } = await import('../dist/protocol/frame.js');
  const { decodeBeginQuorumEpochRequest, decodeEndQuorumEpochRequest } = await import('../dist/raft/epoch-protocol.js');
  t.mock.method(KafkaConnection.prototype, 'connect', async () => {});
  t.mock.method(KafkaConnection.prototype, 'close', () => {});
  t.mock.method(KafkaConnection.prototype, 'request', async (options) => {
    const { apiKey, apiVersion, requestHeaderVersion, responseHeaderVersion } = options;
    const wire = encodeRequestFrame({ apiKey, apiVersion, clientId: 'peer', correlationId: 7,
      headerVersion: requestHeaderVersion }, options.body);
    const request = decodeBrokerRequest(wire.subarray(4));
    const decode = apiKey === 53 ? decodeBeginQuorumEpochRequest : decodeEndQuorumEpochRequest;
    assert.equal(decode(request.body, apiVersion).topics[0].partitions[0].leaderEpoch, 5);
    const reply = encodeBeginQuorumEpochResponse({ apiVersion, errorCode: 0, topics: [] });
    const response = encodeBrokerResponse(7, reply, 1024, apiVersion === 1);
    return { body: decodeResponseBody(response.subarray(4), 7, responseHeaderVersion) };
  });
  const peer = new KafkaRaftPeerClient({ endpoint: registration.listeners[0] });
  for (const apiVersion of [0, 1]) {
    const request = { apiVersion, voterId: 2, clusterId: directoryId, topics: [{
      name: '__cluster_metadata', partitions: [{ partitionIndex: 0, leaderId: 1, leaderEpoch: 5,
        voterDirectoryId: directoryId, preferredCandidates: [], preferredSuccessors: [] }],
    }] };
    assert.equal((await peer.beginQuorumEpoch(request)).errorCode, 0);
    assert.equal((await peer.endQuorumEpoch(request)).errorCode, 0);
  }
});

test('controller requests use CreateTopics v4 for defaults and v2 for explicit counts', async (t) => {
  const client = new KafkaRaftPeerClient({ endpoint: { host: 'localhost', port: 9093 } });
  const versions = [];
  t.mock.method(client, 'request', async (key, version) => {
    assert.equal(key, 19);
    versions.push(version);
    return new KafkaEncoder().writeInt32(0).writeInt32(0).toUint8Array();
  });
  await client.createTopics([{ name: 'defaults' }], 100);
  await client.createTopics([{ name: 'explicit', numPartitions: 1, replicationFactor: 1 }], 100);
  assert.deepEqual(versions, [4, 2]);
});
