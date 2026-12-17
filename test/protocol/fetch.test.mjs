import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeFetchRequest,
  decodeFetchRequestV4,
  decodeFetchRequestV5,
  decodeFetchResponse,
  decodeFetchResponseV4,
  decodeFetchResponseV5,
  encodeFetchRequest,
  encodeFetchRequestV4,
  encodeFetchRequestV5,
  encodeFetchResponse,
  encodeFetchResponseV4,
  encodeFetchResponseV5,
} from '../../dist/protocol/fetch.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const replicaDirectoryId = 'AgICAgICAgICAgICAgICAg';

function requestInput(version, overrides = {}) {
  return {
    replicaId: 2,
    replicaEpoch: 5n,
    maxWaitMs: 1_000,
    minBytes: 1,
    maxBytes: 50_000,
    isolationLevel: 1,
    sessionId: 8,
    sessionEpoch: 3,
    topics: [{
      name: version >= 13 ? null : 'orders',
      ...(version >= 13 ? { topicId } : {}),
      partitions: [{
        partitionIndex: 1,
        currentLeaderEpoch: 4,
        fetchOffset: 20n,
        lastFetchedEpoch: 2,
        logStartOffset: 12n,
        maxBytes: 4_096,
        ...(version >= 17 ? { replicaDirectoryId } : {}),
        ...(version >= 18 ? { highWatermark: 19n } : {}),
      }],
    }],
    forgottenTopics: version < 13
      ? [{ name: 'expired', partitions: [0, 3] }]
      : [{ name: null, topicId: 'AwMDAwMDAwMDAwMDAwMDAw', partitions: [2] }],
    rackId: 'rack-a',
    clusterId: 'cluster-a',
    ...overrides,
  };
}

function expectedRequest(version, input) {
  return {
    replicaId: version <= 14 ? input.replicaId : input.replicaId,
    replicaEpoch: version >= 15 ? input.replicaEpoch : -1n,
    maxWaitMs: input.maxWaitMs,
    minBytes: input.minBytes,
    maxBytes: input.maxBytes,
    isolationLevel: input.isolationLevel,
    sessionId: version >= 7 ? input.sessionId : 0,
    sessionEpoch: version >= 7 ? input.sessionEpoch : -1,
    topics: input.topics.map((topic) => ({
      name: version >= 13 ? null : topic.name,
      ...(version >= 13 ? { topicId: topic.topicId } : {}),
      partitions: topic.partitions.map((partition) => ({
        partitionIndex: partition.partitionIndex,
        currentLeaderEpoch: version >= 9 ? partition.currentLeaderEpoch : -1,
        fetchOffset: partition.fetchOffset,
        lastFetchedEpoch: version >= 12 ? partition.lastFetchedEpoch : -1,
        logStartOffset: version >= 5 ? partition.logStartOffset : -1n,
        maxBytes: partition.maxBytes,
        ...(version >= 17 ? { replicaDirectoryId: partition.replicaDirectoryId } : {}),
        ...(version >= 18 ? { highWatermark: partition.highWatermark } : {}),
      })),
    })),
    forgottenTopics: version < 7 ? [] : input.forgottenTopics.map((topic) => ({
      name: version >= 13 ? null : topic.name,
      ...(version >= 13 ? { topicId: topic.topicId } : {}),
      partitions: topic.partitions,
    })),
    rackId: version >= 11 ? input.rackId : '',
    clusterId: version >= 12 ? input.clusterId : null,
  };
}

function responseInput(version) {
  return {
    throttleTimeMs: 7,
    errorCode: 0,
    sessionId: 9,
    topics: [{
      name: version >= 13 ? null : 'orders',
      ...(version >= 13 ? { topicId } : {}),
      partitions: [{
        partitionIndex: 1,
        errorCode: 0,
        highWatermark: 25n,
        lastStableOffset: 23n,
        logStartOffset: 11n,
        abortedTransactions: [{ producerId: 44n, firstOffset: 21n }],
        preferredReadReplica: 3,
        records: Uint8Array.of(1, 2, 3),
        ...(version >= 12 ? {
          divergingEpoch: { epoch: 2, endOffset: 19n },
          currentLeader: { leaderId: 4, leaderEpoch: 5 },
          snapshotId: { endOffset: 22n, epoch: 3 },
        } : {}),
      }],
    }],
    ...(version >= 16 ? { nodeEndpoints: [{ nodeId: 4, host: 'broker-a', port: 9092, rack: null }] } : {}),
  };
}

function expectedResponse(version, input) {
  return {
    throttleTimeMs: input.throttleTimeMs,
    errorCode: version >= 7 ? input.errorCode : 0,
    sessionId: version >= 7 ? input.sessionId : 0,
    topics: input.topics.map((topic) => ({
      name: version >= 13 ? null : topic.name,
      ...(version >= 13 ? { topicId: topic.topicId } : {}),
      partitions: topic.partitions.map((partition) => ({
        partitionIndex: partition.partitionIndex,
        errorCode: partition.errorCode,
        highWatermark: partition.highWatermark,
        lastStableOffset: partition.lastStableOffset,
        logStartOffset: version >= 5 ? partition.logStartOffset : -1n,
        abortedTransactions: partition.abortedTransactions,
        preferredReadReplica: version >= 11 ? partition.preferredReadReplica : -1,
        records: partition.records,
        ...(version >= 12 ? {
          divergingEpoch: partition.divergingEpoch,
          currentLeader: partition.currentLeader,
          snapshotId: partition.snapshotId,
        } : {}),
      })),
    })),
    ...(version >= 16 ? { nodeEndpoints: input.nodeEndpoints } : {}),
  };
}

test('Fetch request codecs round trip versions 4 through 18 and evolving request fields', () => {
  for (let version = 4; version <= 18; version += 1) {
    const input = requestInput(version);
    assert.deepEqual(decodeFetchRequest(version, encodeFetchRequest(version, input)), expectedRequest(version, input));
  }

  const request4 = {
    maxWaitMs: 10, minBytes: 1, maxBytes: 1_000,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, fetchOffset: 1n, maxBytes: 512 }] }],
  };
  assert.deepEqual(decodeFetchRequestV4(encodeFetchRequestV4(request4)), decodeFetchRequest(4, encodeFetchRequest(4, request4)));
  const request5 = {
    ...request4,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, fetchOffset: 1n, logStartOffset: 0n, maxBytes: 512 }] }],
  };
  assert.deepEqual(decodeFetchRequestV5(encodeFetchRequestV5(request5)), decodeFetchRequest(5, encodeFetchRequest(5, request5)));
});

test('Fetch response codecs round trip schema boundaries, tags, and node endpoints', () => {
  for (let version = 4; version <= 18; version += 1) {
    const input = responseInput(version);
    const options = {
      throttleTimeMs: input.throttleTimeMs,
      errorCode: input.errorCode,
      sessionId: input.sessionId,
      ...(input.nodeEndpoints === undefined ? {} : { nodeEndpoints: input.nodeEndpoints }),
    };
    assert.deepEqual(decodeFetchResponse(version, encodeFetchResponse(version, input.topics, options)), expectedResponse(version, input));
  }

  const topics = [{
    name: 'orders',
    partitions: [{
      partitionIndex: 0, errorCode: 0, highWatermark: 2n, lastStableOffset: 2n,
      abortedTransactions: null, records: null,
    }],
  }];
  assert.deepEqual(decodeFetchResponseV4(encodeFetchResponseV4(topics)), decodeFetchResponse(4, encodeFetchResponse(4, topics)));
  assert.deepEqual(decodeFetchResponseV5(encodeFetchResponseV5(topics)), decodeFetchResponse(5, encodeFetchResponse(5, topics)));
});

test('Fetch record sets copy by default and can use scoped views', () => {
  for (const version of [4, 12, 16, 18]) {
    const input = responseInput(version);
    const body = encodeFetchResponse(version, input.topics, input);
    const copied = decodeFetchResponse(version, body).topics[0]?.partitions[0]?.records;
    const viewed = decodeFetchResponse(version, body, { borrowRecordSets: true }).topics[0]?.partitions[0]?.records;
    assert.ok(copied);
    assert.ok(viewed);
    assert.notEqual(copied.buffer, body.buffer);
    assert.equal(viewed.buffer, body.buffer);
    viewed[0] = 9;
    assert.equal(copied[0], 1);
    assert.equal(decodeFetchResponse(version, body).topics[0]?.partitions[0]?.records?.[0], 9);
  }
});

test('Fetch codecs reject unsupported versions and invalid names, UUIDs, and numeric fields', () => {
  const input = requestInput(4);
  assert.throws(() => encodeFetchRequest(3, input), /version 3 is not supported/u);
  assert.throws(() => decodeFetchRequest(19, new Uint8Array()), /version 19 is not supported/u);
  assert.throws(() => encodeFetchResponse(3, [], {}), /version 3 is not supported/u);
  assert.throws(() => decodeFetchResponse(19, new Uint8Array()), /version 19 is not supported/u);
  assert.throws(() => encodeFetchRequest(4, { ...input, topics: [{ name: null, partitions: [] }] }), /requires a topic name/u);
  assert.throws(() => encodeFetchRequest(13, {
    ...requestInput(13), topics: [{ name: null, topicId: 'AAAAAAAAAAAAAAAAAAAAAA', partitions: [] }],
  }), /requires a non-zero Kafka topic ID/u);
  assert.throws(() => encodeFetchRequest(13, {
    ...requestInput(13), topics: [{ name: null, topicId: 'bad', partitions: [] }],
  }), /16-byte base64url UUID/u);
  assert.throws(() => encodeFetchRequest(13, {
    ...requestInput(13), forgottenTopics: [{ name: null, topicId: undefined, partitions: [] }],
  }), /requires a non-zero Kafka topic ID/u);
  assert.throws(() => encodeFetchResponse(12, [{ name: null, partitions: [] }]), /requires a topic name/u);
  assert.throws(() => encodeFetchResponse(13, [{ name: null, topicId: 'bad', partitions: [] }]), /16-byte base64url UUID/u);

  for (const [overrides, pattern] of [
    [{ replicaId: -2 }, /invalid top-level fields/u],
    [{ maxWaitMs: -1 }, /invalid top-level fields/u],
    [{ isolationLevel: 2 }, /invalid top-level fields/u],
    [{ sessionId: -1 }, /invalid top-level fields/u],
    [{ sessionEpoch: -2 }, /invalid top-level fields/u],
  ]) {
    const bad = requestInput(12, overrides);
    assert.throws(() => decodeFetchRequest(12, encodeFetchRequest(12, bad)), pattern);
  }
  assert.throws(() => decodeFetchRequest(4, encodeFetchRequest(4, {
    ...requestInput(4), topics: [{ name: 'orders', partitions: [{ partitionIndex: -1, fetchOffset: -1n, maxBytes: -1 }] }],
  })), /invalid topic or partition data/u);
  assert.throws(() => decodeFetchRequest(7, encodeFetchRequest(7, {
    ...requestInput(7), forgottenTopics: [{ name: 'old', partitions: [-1] }],
  })), /invalid forgotten-topic data/u);

  const response = responseInput(16);
  assert.throws(() => decodeFetchResponse(16, encodeFetchResponse(16, response.topics, {
    throttleTimeMs: -1, nodeEndpoints: response.nodeEndpoints,
  })), /invalid top-level fields/u);
});

test('Fetch request decoder rejects future tags in flexible partitions and top-level replica state', () => {
  const unknownPartitionTag = new KafkaEncoder()
    .writeInt32(-1).writeInt32(0).writeInt32(0).writeInt32(1).writeInt8(0)
    .writeInt32(0).writeInt32(-1)
    .writeCompactArray([{ name: 'orders' }], (topic, output) => {
      output.writeCompactString(topic.name)
        .writeCompactArray([{ partitionIndex: 0 }], (_partition, partitionOutput) => {
          partitionOutput.writeInt32(0).writeInt32(-1).writeInt64(0n).writeInt32(-1).writeInt64(-1n)
            .writeInt32(1).writeTaggedFields(new Map([[0, Uint8Array.of(1)]]));
        })
        .writeTaggedFields();
    })
    .writeCompactArray([]).writeCompactString('').writeTaggedFields().toUint8Array();
  assert.throws(() => decodeFetchRequest(12, unknownPartitionTag), /future partition tag/u);

  const unknownHighWatermarkTag = new KafkaEncoder()
    .writeInt32(0).writeInt32(0).writeInt32(1).writeInt8(0)
    .writeInt32(0).writeInt32(-1)
    .writeCompactArray([true], (_topic, output) => {
      output.writeRawBytes(Buffer.from(topicId, 'base64url'))
        .writeCompactArray([true], (_partition, partitionOutput) => {
          partitionOutput.writeInt32(0).writeInt32(-1).writeInt64(0n)
            .writeInt32(-1).writeInt64(-1n).writeInt32(1)
            .writeTaggedFields(new Map([[1, new KafkaEncoder().writeInt64(1n).toUint8Array()]]));
        })
        .writeTaggedFields();
    })
    .writeCompactArray([]).writeCompactString('').writeTaggedFields().toUint8Array();
  assert.throws(() => decodeFetchRequest(17, unknownHighWatermarkTag), /future high-watermark tag/u);

  const unknownReplicaState = new KafkaEncoder()
    .writeInt32(0).writeInt32(0).writeInt32(0).writeInt32(1).writeInt8(0)
    .writeInt32(0).writeInt32(-1)
    .writeCompactArray([]).writeCompactArray([]).writeCompactString('')
    .writeTaggedFields(new Map([[1, new KafkaEncoder().writeInt32(1).writeInt64(1n).writeTaggedFields().toUint8Array()]]))
    .toUint8Array();
  assert.throws(() => decodeFetchRequest(12, unknownReplicaState), /future replica-state tag/u);
});
