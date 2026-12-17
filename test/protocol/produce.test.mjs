import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeProduceRequest,
  decodeProduceRequestV3,
  decodeProduceResponse,
  decodeProduceResponseV3,
  encodeProduceRequest,
  encodeProduceRequestV3,
  encodeProduceResponse,
  encodeProduceResponseV3,
  encodeRecordBatch,
} from '../../dist/protocol/produce.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const zeroTopicId = 'AAAAAAAAAAAAAAAAAAAAAA';

function requestFor(version) {
  const topic = version >= 13
    ? { name: 'ignored-name', topicId, partitions: [{ partitionIndex: 0, recordSet: Uint8Array.of(1, 2, 3) }] }
    : { name: 'orders', partitions: [{ partitionIndex: 0, recordSet: Uint8Array.of(1, 2, 3) }] };
  return { acks: -1, timeoutMs: 30_000, transactionalId: 'tx-1', topics: [topic] };
}

test('Produce request codecs round trip classic, flexible, and topic ID versions', () => {
  for (const version of [3, 8, 9, 12, 13]) {
    const request = requestFor(version);
    const encoded = encodeProduceRequest(version, request);
    const decoded = decodeProduceRequest(version, encoded);
    assert.equal(decoded.acks, request.acks);
    assert.equal(decoded.timeoutMs, request.timeoutMs);
    assert.equal(decoded.transactionalId, request.transactionalId);
    assert.equal(decoded.topics[0]?.name, version >= 13 ? '' : 'orders');
    assert.equal(decoded.topics[0]?.topicId, version >= 13 ? topicId : undefined);
    assert.deepEqual(decoded.topics[0]?.partitions[0]?.recordSet, Uint8Array.of(1, 2, 3));
  }

  assert.deepEqual(decodeProduceRequestV3(encodeProduceRequestV3(requestFor(3))), decodeProduceRequest(3, encodeProduceRequest(3, requestFor(3))));
});

test('Produce record sets copy by default and can use scoped views', () => {
  for (const version of [3, 9, 13]) {
    const body = encodeProduceRequest(version, requestFor(version));
    const copied = decodeProduceRequest(version, body).topics[0]?.partitions[0]?.recordSet;
    const viewed = decodeProduceRequest(version, body, { borrowRecordSets: true }).topics[0]?.partitions[0]?.recordSet;
    assert.ok(copied);
    assert.ok(viewed);
    assert.notEqual(copied.buffer, body.buffer);
    assert.equal(viewed.buffer, body.buffer);
    viewed[0] = 9;
    assert.equal(copied[0], 1);
    assert.equal(decodeProduceRequest(version, body).topics[0]?.partitions[0]?.recordSet?.[0], 9);
  }
});

test('Produce request validation covers record batches, producer metadata, and request constraints', () => {
  const encodedBatch = encodeRecordBatch([
    { key: 'key-a', value: 'first', timestamp: 100, headers: [{ key: 'trace', value: 'abc' }, { key: 'nil', value: null }] },
    { key: Uint8Array.of(1, 2), value: null, timestamp: 95 },
  ], 10_000, { baseOffset: 5n, partitionLeaderEpoch: 2, baseTimestamp: 90 });
  assert.ok(encodedBatch.byteLength > 61);

  const transactionalBatch = encodeRecordBatch(
    [{ value: 'transactional', timestamp: 200 }],
    10_000,
    { producerId: 10n, producerEpoch: 2, baseSequence: 7, isTransactional: true },
  );
  assert.ok(transactionalBatch.byteLength > 61);
  assert.throws(() => encodeRecordBatch([], 100), /at least one record/);
  assert.throws(() => encodeRecordBatch(new Array(0x8000_0000), 100), /record count limit/u);
  assert.throws(() => encodeRecordBatch(new Array(1), 100), /record at index 0 must be an object/u);
  assert.throws(() => encodeRecordBatch([{ value: undefined }], 100), /value must be provided/);
  assert.throws(() => encodeRecordBatch([{ value: 'v', timestamp: Number.NaN }], 100),
    /timestamp must fit the Kafka INT64 timestamp range/u);
  assert.throws(() => encodeRecordBatch([{ value: 'v' }], 100, { baseTimestamp: Number.POSITIVE_INFINITY }),
    /timestamp must fit the Kafka INT64 timestamp range/u);
  assert.throws(() => encodeRecordBatch([{ value: 'v' }], 100, { producerId: 1n }), /provided together/);
  assert.throws(() => encodeRecordBatch([{ value: 'v' }], 100, { producerId: 1n, producerEpoch: -1, baseSequence: 0 }), /outside its valid range/);
  assert.throws(() => encodeRecordBatch([{ value: 'v' }], 100, { isTransactional: true }), /requires producer metadata/);
  assert.throws(() => encodeRecordBatch([{ value: 'v' }], 100, {
    producerId: 1n, producerEpoch: 0, baseSequence: 0, isTransactional: true,
    coordinatorGenerated: true,
  }), /outside its valid range/);
  assert.throws(() => encodeRecordBatch([{ value: 'v' }], 100, {
    producerId: 1n, producerEpoch: 0, baseSequence: 0, isControlBatch: true,
  }), /outside its valid range/);

  assert.throws(() => encodeProduceRequest(2, requestFor(3)), /not supported/);
  assert.throws(() => encodeProduceRequest(14, requestFor(13)), /not supported/);
  assert.throws(() => encodeProduceRequest(3, { ...requestFor(3), acks: 2 }), /acks/);
  assert.throws(() => encodeProduceRequest(3, { ...requestFor(3), timeoutMs: -1 }), /timeout/);
  assert.throws(() => encodeProduceRequest(3, { ...requestFor(3), timeoutMs: 0x8000_0000 }), /timeout/);
  assert.throws(() => encodeProduceRequest(3, {
    ...requestFor(3),
    topics: [{ name: 'orders', partitions: [{ partitionIndex: -1, recordSet: null }] }],
  }), /partition must be a non-negative/);
  assert.throws(() => encodeProduceRequest(13, {
    ...requestFor(13),
    topics: [{ name: 'orders', topicId: zeroTopicId, partitions: [] }],
  }), /requires a Kafka topic ID/);
  assert.throws(() => encodeProduceRequest(13, {
    ...requestFor(13),
    topics: [{ name: 'orders', topicId: 'short', partitions: [] }],
  }), /16-byte base64url UUID/);
});

test('Produce request decoder rejects repeated topic IDs, names, partitions, and trailing bytes', () => {
  const duplicateNames = {
    acks: 1, timeoutMs: 10, topics: [
      { name: 'orders', partitions: [] },
      { name: 'orders', partitions: [] },
    ],
  };
  assert.throws(() => decodeProduceRequest(3, encodeProduceRequest(3, duplicateNames)), /repeats or omits topic/);

  const duplicatePartitions = {
    acks: 1, timeoutMs: 10, topics: [{ name: 'orders', partitions: [
      { partitionIndex: 0, recordSet: null },
      { partitionIndex: 0, recordSet: null },
    ] }],
  };
  assert.throws(() => decodeProduceRequest(3, encodeProduceRequest(3, duplicatePartitions)), /repeats or invalidates partition/);

  const duplicateIds = {
    acks: 1, timeoutMs: 10, topics: [
      { name: 'a', topicId, partitions: [] },
      { name: 'b', topicId, partitions: [] },
    ],
  };
  assert.throws(() => decodeProduceRequest(13, encodeProduceRequest(13, duplicateIds)), /repeats topic ID/);
  assert.throws(() => decodeProduceRequest(3, Uint8Array.of(0)), KafkaProtocolError);
  assert.throws(() => decodeProduceRequest(3, Uint8Array.from([
    ...encodeProduceRequest(3, { acks: 1, timeoutMs: 0, topics: [] }), 0,
  ])), /unread bytes/);
});

function responseFor(version) {
  const topic = version >= 13
    ? { name: null, topicId: zeroTopicId, partitions: [{
      partitionIndex: 0, errorCode: 0, baseOffset: 21n, logAppendTimeMs: 22n, logStartOffset: 4n,
      recordErrors: [{ batchIndex: 0, errorMessage: 'record rejected' }], errorMessage: null,
      currentLeader: { leaderId: 2, leaderEpoch: 3 },
    }] }
    : { name: 'orders', partitions: [{
      partitionIndex: 0, errorCode: 7, baseOffset: -1n, logAppendTimeMs: 22n, logStartOffset: 4n,
      recordErrors: [{ batchIndex: 0, errorMessage: 'record rejected' }], errorMessage: 'invalid record',
      currentLeader: { leaderId: 2, leaderEpoch: 3 },
    }] };
  return {
    topics: [topic],
    throttleTimeMs: 5,
    ...(version >= 10 ? { nodeEndpoints: [{ nodeId: 2, host: 'localhost', port: 9092, rack: 'rack-a' }] } : {}),
  };
}

test('Produce response codecs round trip schema boundaries and flexible tags', () => {
  for (const version of [3, 4, 5, 7, 8, 9, 10, 12, 13]) {
    const expected = responseFor(version);
    const decoded = decodeProduceResponse(version, encodeProduceResponse(version, expected));
    assert.equal(decoded.throttleTimeMs, expected.throttleTimeMs);
    assert.equal(decoded.topics[0]?.name, version >= 13 ? null : 'orders');
    assert.equal(decoded.topics[0]?.topicId, version >= 13 ? zeroTopicId : undefined);
    const partition = decoded.topics[0]?.partitions[0];
    assert.equal(partition?.baseOffset, expected.topics[0]?.partitions[0]?.baseOffset);
    assert.equal(partition?.logAppendTimeMs, 22n);
    assert.equal(partition?.logStartOffset, version >= 5 ? 4n : undefined);
    assert.equal(partition?.recordErrors?.[0]?.batchIndex, version >= 8 ? 0 : undefined);
    assert.deepEqual(partition?.currentLeader, version >= 10 ? { leaderId: 2, leaderEpoch: 3 } : undefined);
    assert.deepEqual(decoded.nodeEndpoints, version >= 10 ? expected.nodeEndpoints : undefined);
  }

  assert.deepEqual(
    decodeProduceResponseV3(encodeProduceResponseV3(responseFor(3).topics)),
    decodeProduceResponse(3, encodeProduceResponse(3, { topics: responseFor(3).topics, throttleTimeMs: 0 })),
  );
});

test('Produce response codecs reject invalid versions, fields, identifiers, and endpoints', () => {
  const negativeThrottle = new KafkaEncoder().writeArray([], () => {}).writeInt32(-1).toUint8Array();
  assert.throws(() => decodeProduceResponse(3, negativeThrottle), /negative throttle time/u);
  const base = responseFor(3);
  assert.throws(() => encodeProduceResponse(2, base), /not supported/);
  assert.throws(() => encodeProduceResponse(14, base), /not supported/);
  assert.throws(() => encodeProduceResponse(3, { ...base, throttleTimeMs: -1 }), /throttle/);
  assert.throws(() => encodeProduceResponse(3, {
    topics: [{ name: null, partitions: [] }], throttleTimeMs: 0,
  }), /requires topic names/);
  assert.throws(() => encodeProduceResponse(13, {
    topics: [{ name: null, partitions: [] }], throttleTimeMs: 0,
  }), /requires a Kafka topic ID/);
  assert.throws(() => decodeProduceResponse(3, Uint8Array.from([
    ...encodeProduceResponse(3, { topics: [], throttleTimeMs: 0 }), 0,
  ])), /unread bytes/);

  const duplicateTopicResponse = {
    topics: [
      { name: 'orders', partitions: [] },
      { name: 'orders', partitions: [] },
    ], throttleTimeMs: 0,
  };
  assert.throws(() => decodeProduceResponse(3, encodeProduceResponse(3, duplicateTopicResponse)), /repeats or omits a topic/);

  const duplicatePartitionResponse = {
    topics: [{ name: 'orders', partitions: [
      { partitionIndex: 0, errorCode: 0, baseOffset: 0n, logAppendTimeMs: 0n },
      { partitionIndex: 0, errorCode: 0, baseOffset: 0n, logAppendTimeMs: 0n },
    ] }], throttleTimeMs: 0,
  };
  assert.throws(() => decodeProduceResponse(3, encodeProduceResponse(3, duplicatePartitionResponse)), /repeats or invalidates partition/);

  assert.throws(() => decodeProduceResponse(8, encodeProduceResponse(8, {
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0, errorCode: 0, baseOffset: 0n, logAppendTimeMs: 0n,
      recordErrors: [{ batchIndex: -1, errorMessage: null }],
    }] }], throttleTimeMs: 0,
  })), /invalid record error batch index/);

  for (const endpoint of [
    { nodeId: -1, host: 'localhost', port: 9092 },
    { nodeId: 1, host: '', port: 9092 },
    { nodeId: 1, host: 'localhost', port: 0 },
    { nodeId: 1, host: 'localhost', port: 65536 },
  ]) {
    assert.throws(() => decodeProduceResponse(10, encodeProduceResponse(10, {
      topics: [], throttleTimeMs: 0, nodeEndpoints: [endpoint],
    })), /invalid or repeated node endpoint/);
  }
  assert.throws(() => decodeProduceResponse(10, encodeProduceResponse(10, {
    topics: [], throttleTimeMs: 0, nodeEndpoints: [
      { nodeId: 1, host: 'localhost', port: 9092 },
      { nodeId: 1, host: 'localhost', port: 9093 },
    ],
  })), /invalid or repeated node endpoint/);
});
