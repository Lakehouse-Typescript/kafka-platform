import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../dist/protocol/codec.js';
import {
  decodeRaftFetchRequestV12,
  decodeRaftFetchResponseV12,
  encodeRaftFetchRequestV12,
  encodeRaftFetchResponseV12,
} from '../dist/raft/fetch-protocol.js';
import {
  decodeFetchSnapshotRequest,
  decodeFetchSnapshotResponse,
  encodeFetchSnapshotRequest,
  encodeFetchSnapshotResponse,
} from '../dist/raft/fetch-snapshot-protocol.js';

const directoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';

test('Raft Fetch v12 round trips cluster tags and partition metadata', () => {
  const request = {
    clusterId: 'cluster-a', replicaId: -1, maxWaitMs: 100, minBytes: 1, maxBytes: 1024,
    isolationLevel: 0, sessionId: 3, sessionEpoch: -1,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 2, currentLeaderEpoch: 7, fetchOffset: 12n, lastFetchedEpoch: 6,
      logStartOffset: 2n, maxBytes: 4096,
    }] }],
  };
  assert.deepEqual(decodeRaftFetchRequestV12(encodeRaftFetchRequestV12(request)), request);
  const noCluster = { ...request, clusterId: null };
  assert.deepEqual(decodeRaftFetchRequestV12(encodeRaftFetchRequestV12(noCluster)), noCluster);
  assert.deepEqual(decodeRaftFetchRequestV12(encodeRequestWithForgottenTopics()), {
    clusterId: 'cluster-a', replicaId: -1, maxWaitMs: 0, minBytes: 0, maxBytes: 4096,
    isolationLevel: 0, sessionId: 3, sessionEpoch: -1, topics: [],
  });

  const response = {
    errorCode: 0, sessionId: 3,
    topics: [{ name: 'orders', partitions: [
      {
        partitionIndex: 2, errorCode: 0, highWatermark: 20n, lastStableOffset: 19n,
        logStartOffset: 2n, currentLeaderId: 4, currentLeaderEpoch: 7, preferredReadReplica: -1,
        records: Uint8Array.of(1, 2), divergingEpoch: { epoch: 6, endOffset: 15n },
        snapshotId: { endOffset: 18n, epoch: 7 },
      },
      {
        partitionIndex: 3, errorCode: 47, highWatermark: 0n, lastStableOffset: 0n,
        logStartOffset: 0n, currentLeaderId: -1, currentLeaderEpoch: -1,
        preferredReadReplica: 2, records: null,
      },
    ] }],
  };
  assert.deepEqual(decodeRaftFetchResponseV12(encodeRaftFetchResponseV12(response)), response);
  assert.deepEqual(decodeRaftFetchResponseV12(encodeResponseWithAbortedTransactions()), {
    errorCode: 0, sessionId: 3,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 2, errorCode: 0, highWatermark: 20n, lastStableOffset: 19n,
      logStartOffset: 2n, currentLeaderId: -1, currentLeaderEpoch: -1,
      preferredReadReplica: -1, records: null,
    }] }],
  });
});

test('FetchSnapshot versions round trip request IDs, leader tags, and endpoints', () => {
  const request = {
    clusterId: 'cluster-a', replicaId: -1, maxBytes: 4096,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 2, currentLeaderEpoch: 7, snapshotId: { endOffset: 18n, epoch: 6 },
      position: 10n, replicaDirectoryId: directoryId,
    }] }],
  };
  assert.deepEqual(decodeFetchSnapshotRequest(0, encodeFetchSnapshotRequest(0, request)), {
    ...request, topics: [{ name: 'orders', partitions: [{
      partitionIndex: 2, currentLeaderEpoch: 7,
      snapshotId: { endOffset: 18n, epoch: 6 }, position: 10n,
    }] }],
  });
  assert.deepEqual(decodeFetchSnapshotRequest(1, encodeFetchSnapshotRequest(1, request)), request);

  const response = {
    throttleTimeMs: 4, errorCode: 0,
    topics: [{ name: 'orders', partitions: [
      {
        partitionIndex: 2, errorCode: 0, snapshotId: { endOffset: 18n, epoch: 6 },
        currentLeaderId: 4, currentLeaderEpoch: 7, size: 100n, position: 10n, records: Uint8Array.of(1, 2),
      },
      {
        partitionIndex: 3, errorCode: 98, snapshotId: { endOffset: 0n, epoch: -1 },
        currentLeaderId: 0, currentLeaderEpoch: 0, size: 0n, position: 0n, records: null,
      },
    ] }],
  };
  assert.deepEqual(decodeFetchSnapshotResponse(0, encodeFetchSnapshotResponse(0, response)), response);
  const withEndpoints = { ...response, nodeEndpoints: [{ nodeId: 4, host: 'broker.local', port: 9092 }] };
  assert.deepEqual(decodeFetchSnapshotResponse(1, encodeFetchSnapshotResponse(1, withEndpoints)), withEndpoints);

  const noLeaderTag = encodeSnapshotResponseWithoutLeader();
  assert.deepEqual(decodeFetchSnapshotResponse(0, noLeaderTag), {
    throttleTimeMs: 0, errorCode: 0, topics: [{ name: 'orders', partitions: [{
      partitionIndex: 2, errorCode: 0, snapshotId: { endOffset: 18n, epoch: 6 },
      currentLeaderId: -1, currentLeaderEpoch: -1, size: 100n, position: 10n, records: null,
    }] }],
  });
});

test('FetchSnapshot rejects invalid versions and malformed directory IDs', () => {
  const request = {
    clusterId: null, replicaId: -1, maxBytes: 1024,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0, currentLeaderEpoch: 0, snapshotId: { endOffset: 0n, epoch: 0 },
      position: 0n, replicaDirectoryId: 'bad',
    }] }],
  };
  assert.throws(() => encodeFetchSnapshotRequest(-1, request), /version -1 is not supported/u);
  assert.throws(() => decodeFetchSnapshotRequest(2, new Uint8Array()), /version 2 is not supported/u);
  assert.throws(() => encodeFetchSnapshotResponse(-1, { throttleTimeMs: 0, errorCode: 0, topics: [] }), /version -1 is not supported/u);
  assert.throws(() => decodeFetchSnapshotResponse(2, new Uint8Array()), /version 2 is not supported/u);
  assert.throws(() => encodeFetchSnapshotRequest(0.5, request), /version 0.5 is not supported/u);
  assert.throws(() => encodeFetchSnapshotRequest(1, request), /16-byte base64url UUID/u);
  assert.throws(() => decodeFetchSnapshotRequest(1, encodeSnapshotRequestWithInvalidDirectoryTag()), /16-byte UUID/u);
});

function encodeSnapshotRequestWithInvalidDirectoryTag() {
  return new KafkaEncoder().writeInt32(-1).writeInt32(1024)
    .writeCompactArray([{ name: 'orders' }], (topic, output) => output
      .writeCompactString(topic.name)
      .writeCompactArray([{}], (partition, partitionOutput) => partitionOutput
        .writeInt32(0).writeInt32(0).writeInt64(0n).writeInt32(0).writeTaggedFields().writeInt64(0n)
        .writeTaggedFields(new Map([[0, Uint8Array.of(1)]])))
      .writeTaggedFields())
    .writeTaggedFields().toUint8Array();
}

function encodeSnapshotResponseWithoutLeader() {
  return new KafkaEncoder().writeInt32(0).writeInt16(0)
    .writeCompactArray([{ name: 'orders' }], (topic, output) => output
      .writeCompactString(topic.name)
      .writeCompactArray([{}], (_partition, partitionOutput) => partitionOutput
        .writeInt32(2).writeInt16(0).writeInt64(18n).writeInt32(6).writeTaggedFields()
        .writeInt64(100n).writeInt64(10n).writeCompactNullableBytes(null).writeTaggedFields())
      .writeTaggedFields())
    .writeTaggedFields().toUint8Array();
}

function encodeRequestWithForgottenTopics() {
  const clusterId = new KafkaEncoder().writeCompactNullableString('cluster-a').toUint8Array();
  return new KafkaEncoder().writeInt32(-1).writeInt32(0).writeInt32(0).writeInt32(4096)
    .writeInt8(0).writeInt32(3).writeInt32(-1)
    .writeCompactArray([], () => undefined)
    .writeCompactArray([{ name: 'old-orders', partitions: [2] }], (topic, output) => output
      .writeCompactString(topic.name)
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => partitionOutput.writeInt32(partition))
      .writeTaggedFields())
    .writeCompactString('rack-a')
    .writeTaggedFields(new Map([[0, clusterId]]))
    .toUint8Array();
}

function encodeResponseWithAbortedTransactions() {
  return new KafkaEncoder().writeInt32(0).writeInt16(0).writeInt32(3)
    .writeCompactArray([{ name: 'orders' }], (topic, output) => output
      .writeCompactString(topic.name)
      .writeCompactArray([{}], (_partition, partitionOutput) => partitionOutput
        .writeInt32(2).writeInt16(0).writeInt64(20n).writeInt64(19n).writeInt64(2n)
        .writeCompactArray([{ producerId: 5n, firstOffset: 10n }], (aborted, abortedOutput) => abortedOutput
          .writeInt64(aborted.producerId).writeInt64(aborted.firstOffset))
        .writeInt32(-1).writeNullableBytes(null).writeTaggedFields())
      .writeTaggedFields())
    .writeTaggedFields().toUint8Array();
}
