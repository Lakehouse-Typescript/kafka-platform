import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeAddOffsetsToTxnRequest,
  decodeAddOffsetsToTxnRequestV0,
  decodeAddOffsetsToTxnResponse,
  decodeAddOffsetsToTxnResponseV0,
  decodeAddPartitionsToTxnRequest,
  decodeAddPartitionsToTxnRequestV0,
  decodeAddPartitionsToTxnResponse,
  decodeAddPartitionsToTxnResponseV0,
  decodeEndTxnRequest,
  decodeEndTxnRequestV0,
  decodeEndTxnResponse,
  decodeEndTxnResponseV0,
  decodeTxnOffsetCommitRequest,
  decodeTxnOffsetCommitRequestV0,
  decodeTxnOffsetCommitResponse,
  decodeTxnOffsetCommitResponseV0,
  decodeWriteTxnMarkersRequest,
  decodeWriteTxnMarkersResponse,
  encodeAddOffsetsToTxnRequest,
  encodeAddOffsetsToTxnRequestV0,
  encodeAddOffsetsToTxnResponse,
  encodeAddOffsetsToTxnResponseV0,
  encodeAddPartitionsToTxnRequest,
  encodeAddPartitionsToTxnRequestV0,
  encodeAddPartitionsToTxnResponse,
  encodeAddPartitionsToTxnResponseV0,
  encodeEndTxnRequest,
  encodeEndTxnRequestV0,
  encodeEndTxnResponse,
  encodeEndTxnResponseV0,
  encodeKafkaTransactionMarkerBatch,
  encodeTxnOffsetCommitRequest,
  encodeTxnOffsetCommitRequestV0,
  encodeTxnOffsetCommitResult,
  encodeTxnOffsetCommitResultV0,
  encodeWriteTxnMarkersRequest,
  encodeWriteTxnMarkersResponse,
} from '../../dist/protocol/transaction.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const partitionTopics = [{ name: 'orders', partitions: [0, 2] }];

test('AddPartitionsToTxn and AddOffsetsToTxn round trip all supported versions', () => {
  const partitionsRequest = {
    transactionalId: 'tx-a', producerId: 17n, producerEpoch: 2, topics: partitionTopics,
  };
  const partitionResponse = {
    throttleTimeMs: 4,
    topics: [{ name: 'orders', partitions: [
      { partitionIndex: 0, errorCode: 0 }, { partitionIndex: 2, errorCode: 47 },
    ] }],
  };
  const partitionResponseWithDefaults = { ...partitionResponse, errorCode: 0, transactions: [] };
  for (let version = 0; version <= 3; version += 1) {
    const request = encodeAddPartitionsToTxnRequest(version, partitionsRequest);
    assert.deepEqual(decodeAddPartitionsToTxnRequest(version, request), partitionsRequest);
    const response = encodeAddPartitionsToTxnResponse(version, partitionResponse.topics, partitionResponse.throttleTimeMs);
    assert.deepEqual(decodeAddPartitionsToTxnResponse(version, response), partitionResponseWithDefaults);
  }
  assert.deepEqual(decodeAddPartitionsToTxnRequestV0(encodeAddPartitionsToTxnRequestV0(partitionsRequest)), partitionsRequest);
  assert.deepEqual(decodeAddPartitionsToTxnResponseV0(
    encodeAddPartitionsToTxnResponseV0(partitionResponse.topics, partitionResponse.throttleTimeMs)), partitionResponse);

  const offsetsRequest = { transactionalId: 'tx-a', producerId: 17n, producerEpoch: 2, groupId: 'group-a' };
  for (let version = 0; version <= 4; version += 1) {
    assert.deepEqual(decodeAddOffsetsToTxnRequest(version,
      encodeAddOffsetsToTxnRequest(version, offsetsRequest)), offsetsRequest);
    const response = { throttleTimeMs: version, errorCode: version === 4 ? 47 : 0 };
    assert.deepEqual(decodeAddOffsetsToTxnResponse(version,
      encodeAddOffsetsToTxnResponse(version, response.errorCode, response.throttleTimeMs)), response);
  }
  assert.deepEqual(decodeAddOffsetsToTxnRequestV0(encodeAddOffsetsToTxnRequestV0(offsetsRequest)), offsetsRequest);
  assert.deepEqual(decodeAddOffsetsToTxnResponseV0(encodeAddOffsetsToTxnResponseV0(0, 5)), {
    throttleTimeMs: 5, errorCode: 0,
  });
});

test('EndTxn round trips all request and response versions including v5 producer identity', () => {
  const request = { transactionalId: 'tx-a', producerId: 17n, producerEpoch: 2, committed: true };
  for (let version = 0; version <= 5; version += 1) {
    assert.deepEqual(decodeEndTxnRequest(version, encodeEndTxnRequest(version, request)), request);
    const producerId = version >= 5 ? 17n : -1n;
    const producerEpoch = version >= 5 ? 2 : -1;
    const response = { throttleTimeMs: version, errorCode: 0, producerId, producerEpoch };
    assert.deepEqual(decodeEndTxnResponse(version,
      encodeEndTxnResponse(version, 0, response.throttleTimeMs, producerId, producerEpoch)), response);
  }
  assert.deepEqual(decodeEndTxnRequestV0(encodeEndTxnRequestV0(request)), request);
  assert.deepEqual(decodeEndTxnResponseV0(encodeEndTxnResponseV0(7, 6)), {
    throttleTimeMs: 6, errorCode: 7,
  });
  assert.deepEqual(decodeEndTxnResponse(5, encodeEndTxnResponse(5, 47, 2)), {
    throttleTimeMs: 2, errorCode: 47, producerId: -1n, producerEpoch: -1,
  });
});

test('TxnOffsetCommit requests and results round trip name, epoch, group, flexible, and topic ID schemas', () => {
  for (let version = 0; version <= 6; version += 1) {
    const input = {
      transactionalId: 'tx-a', groupId: 'group-a', producerId: 17n, producerEpoch: 2,
      ...(version >= 3 ? { generationIdOrMemberEpoch: 5, memberId: 'member-a', groupInstanceId: null } : {}),
      topics: [{
        ...(version >= 6 ? { topicId } : { name: 'orders' }),
        partitions: [{
          partitionIndex: 1, committedOffset: 25n, committedLeaderEpoch: 4,
          committedMetadata: 'metadata',
        }],
      }],
    };
    const expectedRequest = {
      transactionalId: input.transactionalId,
      groupId: input.groupId,
      producerId: input.producerId,
      producerEpoch: input.producerEpoch,
      ...(version >= 3 ? {
        generationIdOrMemberEpoch: input.generationIdOrMemberEpoch,
        memberId: input.memberId,
        groupInstanceId: null,
      } : {}),
      topics: input.topics.map((topic) => ({
        ...(version >= 6 ? { topicId } : { name: 'orders' }),
        partitions: [version >= 2 ? topic.partitions[0] : {
          partitionIndex: 1, committedOffset: 25n, committedMetadata: 'metadata',
        }],
      })),
    };
    assert.deepEqual(decodeTxnOffsetCommitRequest(version,
      encodeTxnOffsetCommitRequest(version, input)), expectedRequest);

    const results = [{
      ...(version >= 6 ? { topicId } : { name: 'orders' }),
      partitions: [{ partitionIndex: 1, errorCode: 0 }],
    }];
    const decoded = decodeTxnOffsetCommitResponse(version,
      encodeTxnOffsetCommitResult(version, results, 7));
    assert.deepEqual(decoded, { throttleTimeMs: 7, topics: results });
  }

  const requestV0 = {
    transactionalId: 'tx-a', groupId: 'group-a', producerId: 17n, producerEpoch: 2,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 1, committedOffset: 25n, committedMetadata: null }] }],
  };
  assert.deepEqual(decodeTxnOffsetCommitRequestV0(encodeTxnOffsetCommitRequestV0(requestV0)), requestV0);
  const resultV0 = [{ name: 'orders', partitions: [{ partitionIndex: 1, errorCode: 0 }] }];
  assert.deepEqual(decodeTxnOffsetCommitResponseV0(encodeTxnOffsetCommitResultV0(resultV0, 3)), {
    throttleTimeMs: 3, topics: resultV0,
  });
});

test('WriteTxnMarkers and transaction marker batches round trip markers and control records', () => {
  for (const version of [1, 2]) {
    const request = { markers: [{
      producerId: 17n, producerEpoch: 2, committed: version === 2,
      topics: partitionTopics, coordinatorEpoch: 4,
      ...(version >= 2 ? { transactionVersion: 3 } : {}),
    }] };
    assert.deepEqual(decodeWriteTxnMarkersRequest(version,
      encodeWriteTxnMarkersRequest(version, request)), request);
    const response = { markers: [{
      producerId: 17n,
      topics: [{ name: 'orders', partitions: [
        { partitionIndex: 0, errorCode: 0 }, { partitionIndex: 2, errorCode: 47 },
      ] }],
    }] };
    assert.deepEqual(decodeWriteTxnMarkersResponse(version,
      encodeWriteTxnMarkersResponse(version, response)), response);
  }

  for (const committed of [false, true]) {
    const batch = encodeKafkaTransactionMarkerBatch({
      producerId: 17n, producerEpoch: 2, committed, coordinatorEpoch: 5, timestamp: 10,
    });
    assert.ok(batch.byteLength > 61);
  }
});

test('transaction codecs validate versions, identities, epochs, topics, and response values', () => {
  const partitionsRequest = {
    transactionalId: 'tx-a', producerId: 17n, producerEpoch: 2, topics: partitionTopics,
  };
  assert.throws(() => encodeAddPartitionsToTxnRequest(-1, partitionsRequest), /API version -1 is not supported/u);
  assert.throws(() => decodeAddPartitionsToTxnRequest(6, new Uint8Array()), /API version 6 is not supported/u);
  assert.throws(() => encodeAddOffsetsToTxnRequest(5, {}), /API version 5 is not supported/u);
  assert.throws(() => encodeEndTxnRequest(6, {}), /API version 6 is not supported/u);
  assert.throws(() => encodeTxnOffsetCommitRequest(7, {}), /API version 7 is not supported/u);
  assert.throws(() => encodeWriteTxnMarkersRequest(0, { markers: [] }), /version 0 is not supported/u);
  assert.throws(() => decodeWriteTxnMarkersResponse(3, new Uint8Array()), /version 3 is not supported/u);

  assert.throws(() => encodeAddPartitionsToTxnRequestV0({ ...partitionsRequest, transactionalId: '' }), /transactional ID must not be empty/u);
  assert.throws(() => encodeEndTxnRequestV0({ ...partitionsRequest, transactionalId: '' }), /transactional ID must not be empty/u);
  for (const request of [
    { ...partitionsRequest, producerId: -1n },
    { ...partitionsRequest, producerEpoch: -1 },
    { ...partitionsRequest, producerEpoch: 0x8000 },
  ]) {
    assert.throws(() => encodeAddPartitionsToTxnRequestV0(request), /producer identity/u);
  }
  assert.throws(() => encodeAddPartitionsToTxnRequestV0({ ...partitionsRequest,
    topics: [{ name: '', partitions: [0] }],
  }), /invalid topic partitions/u);
  assert.throws(() => encodeAddPartitionsToTxnRequestV0({ ...partitionsRequest,
    topics: [{ name: 'orders', partitions: [-1] }],
  }), /invalid topic partitions/u);
  assert.throws(() => encodeAddPartitionsToTxnResponseV0([], -1), /throttle time/u);
  assert.throws(() => decodeAddPartitionsToTxnRequestV0(Uint8Array.from([
    ...encodeAddPartitionsToTxnRequestV0(partitionsRequest), 0,
  ])), /unread bytes/u);

  assert.throws(() => encodeAddOffsetsToTxnRequestV0({
    transactionalId: '', producerId: 1n, producerEpoch: 0, groupId: 'g',
  }), /requires a transactional ID and group ID/u);
  assert.throws(() => encodeAddOffsetsToTxnRequestV0({
    transactionalId: 'tx', producerId: 1n, producerEpoch: 0, groupId: '',
  }), /requires a transactional ID and group ID/u);
  assert.throws(() => encodeAddOffsetsToTxnResponseV0(0x8000), /invalid error or throttle/u);
  assert.throws(() => encodeEndTxnResponseV0(0x8000), /invalid error or throttle/u);
  assert.throws(() => decodeEndTxnResponseV0(new KafkaEncoder().writeInt32(-1).writeInt16(0).toUint8Array()), /negative throttle/u);

  const offsetInput = {
    transactionalId: 'tx', groupId: 'g', producerId: 1n, producerEpoch: 0,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 1n, committedMetadata: null }] }],
  };
  assert.throws(() => encodeTxnOffsetCommitRequestV0({ ...offsetInput, transactionalId: '' }), /requires a transactional ID/u);
  assert.throws(() => encodeTxnOffsetCommitRequestV0({ ...offsetInput, producerEpoch: -1 }), /producer identity/u);
  assert.throws(() => encodeTxnOffsetCommitRequestV0({ ...offsetInput, topics: [{ name: '', partitions: [] }] }), /topic name/u);
  assert.throws(() => encodeTxnOffsetCommitRequestV0({ ...offsetInput,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: -1, committedOffset: 1n, committedMetadata: null }] }],
  }), /invalid topic partitions/u);
  assert.throws(() => encodeTxnOffsetCommitRequest(6, { ...offsetInput,
    topics: [{ name: 'orders', partitions: [] }],
  }), /require a topic ID/u);
  assert.throws(() => encodeTxnOffsetCommitRequest(6, { ...offsetInput,
    topics: [{ topicId: 'bad', partitions: [] }],
  }), /16-byte base64url UUID/u);
  assert.throws(() => encodeTxnOffsetCommitRequest(2, { ...offsetInput,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 1n, committedLeaderEpoch: 0x8000_0000, committedMetadata: null }] }],
  }), /invalid topic partitions/u);
  assert.throws(() => encodeTxnOffsetCommitResult(6, [{
    name: 'orders', partitions: [],
  }]), /requires topic IDs/u);
  assert.throws(() => encodeTxnOffsetCommitResult(6, [{
    topicId: 'bad', partitions: [],
  }]), /16-byte base64url UUID/u);
  assert.throws(() => decodeTxnOffsetCommitResponse(3, encodeTxnOffsetCommitResult(3, [], -1)), /invalid error or throttle/u);

  assert.throws(() => encodeEndTxnResponse(5, 0, 0, -1n, -1), /invalid producer identity/u);
  assert.throws(() => encodeEndTxnResponse(5, 0, 0, 1n, -1), /invalid producer identity/u);
  assert.throws(() => encodeKafkaTransactionMarkerBatch({ producerId: -1n, producerEpoch: 0, committed: true }), /producer identity/u);
  assert.throws(() => encodeKafkaTransactionMarkerBatch({
    producerId: 1n, producerEpoch: 0, committed: true, coordinatorEpoch: -1,
  }), /coordinator epoch/u);
  assert.throws(() => encodeKafkaTransactionMarkerBatch({
    producerId: 1n, producerEpoch: 0, committed: true, timestamp: Number.NaN,
  }), /timestamp must fit the Kafka INT64 timestamp range/u);

  const marker = {
    producerId: 17n, producerEpoch: 2, committed: true,
    topics: partitionTopics, coordinatorEpoch: 4,
  };
  assert.throws(() => encodeWriteTxnMarkersRequest(1, { markers: [marker, {
    ...marker, topics: [{ name: 'orders', partitions: [0, 0] }],
  }] }), /repeats a topic partition/u);
  assert.throws(() => encodeWriteTxnMarkersRequest(2, { markers: [{
    ...marker, transactionVersion: 128,
  }] }), /invalid marker version or epoch/u);
  assert.throws(() => encodeWriteTxnMarkersRequest(1, { markers: [{ ...marker, coordinatorEpoch: -1 }] }), /invalid marker version or epoch/u);
  assert.throws(() => encodeWriteTxnMarkersRequest(1, { markers: [null] }), /invalid marker list/u);
  assert.throws(() => encodeWriteTxnMarkersResponse(1, { markers: [{
    producerId: 1n,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: -1, errorCode: 0 }] }],
  }] }), /invalid partition result/u);
});

test('flexible transaction batches validate identities and reject repeated transactions on decode', () => {
  const transaction = {
    transactionalId: 'tx-a', producerId: 17n, producerEpoch: 2, verifyOnly: true, topics: partitionTopics,
  };
  for (const [change, message] of [
    [{ transactionalId: '' }, /empty transactional ID/u],
    [{ verifyOnly: undefined }, /verifyOnly must be a boolean/u],
    [{ producerEpoch: -1 }, /producer identity/u],
    [{ topics: [{ name: 'orders', partitions: [-1] }] }, /invalid topic partitions/u],
  ]) {
    assert.throws(() => encodeAddPartitionsToTxnRequest(4, { transactions: [{ ...transaction, ...change }] }), message);
  }
  assert.throws(() => encodeAddPartitionsToTxnRequest(4, transaction), /requires transactions/u);
  const duplicate = encodeAddPartitionsToTxnRequest(4, { transactions: [transaction, transaction] });
  assert.throws(() => decodeAddPartitionsToTxnRequest(4, duplicate), /repeats a transactional ID/u);
  assert.throws(() => encodeAddPartitionsToTxnResponse(4, [{ transactionalId: '', topics: [] }]),
    /requires a transactional ID/u);
  const response = Buffer.from(encodeAddPartitionsToTxnResponse(4, [{ transactionalId: 'tx-a', topics: [] }]));
  response.writeInt32BE(-1, 0);
  assert.throws(() => decodeAddPartitionsToTxnResponse(4, response), /invalid fields/u);
  const emptyId = new KafkaEncoder().writeCompactArray([''], (id, output) => {
    output.writeCompactString(id).writeInt64(17n).writeInt16(2).writeBoolean(false)
      .writeCompactArray([], () => {}).writeTaggedFields();
  }).writeTaggedFields().toUint8Array();
  assert.throws(() => decodeAddPartitionsToTxnRequest(4, emptyId), /invalid fields/u);
  const legacy = new KafkaEncoder().writeCompactString('').writeInt64(17n).writeInt16(2)
    .writeCompactArray([], () => {}).writeTaggedFields().toUint8Array();
  assert.throws(() => decodeAddPartitionsToTxnRequest(3, legacy), /invalid fields/u);
  assert.throws(() => encodeAddPartitionsToTxnRequest(3, { ...transaction, transactionalId: '' }),
    /transactional ID must not be empty/u);
  const legacyResponse = Buffer.from(encodeAddPartitionsToTxnResponse(3, []));
  legacyResponse.writeInt32BE(-1, 0);
  assert.throws(() => decodeAddPartitionsToTxnResponse(3, legacyResponse), /invalid fields/u);
});

test('transaction decoders reject incomplete, empty, and trailing payloads', () => {
  assert.throws(() => decodeAddPartitionsToTxnResponseV0(encodeAddPartitionsToTxnResponseV0([], 0).subarray(0, 3)));
  assert.throws(() => decodeAddOffsetsToTxnResponseV0(Uint8Array.from([
    ...encodeAddOffsetsToTxnResponseV0(0, 0), 0,
  ])), /unread bytes/u);
  assert.throws(() => decodeEndTxnRequestV0(new KafkaEncoder()
    .writeString('').writeInt64(1n).writeInt16(0).writeBoolean(false).toUint8Array()), /empty transactional ID/u);
  assert.throws(() => decodeTxnOffsetCommitResponseV0(Uint8Array.from([
    ...encodeTxnOffsetCommitResultV0([], 0), 0,
  ])), /unread bytes/u);
  assert.throws(() => decodeWriteTxnMarkersRequest(2, new KafkaEncoder()
    .writeCompactNullableArray(null, () => {}).writeTaggedFields().toUint8Array()), /COMPACT_ARRAY cannot be null/u);
});

test('transaction codecs reject structurally valid payloads with invalid fields', () => {
  const emptyAddPartitionsRequest = new KafkaEncoder()
    .writeString('').writeInt64(1n).writeInt16(0).writeArray([], () => {}).toUint8Array();
  assert.throws(() => decodeAddPartitionsToTxnRequestV0(emptyAddPartitionsRequest), /invalid top-level fields/u);
  assert.throws(() => decodeAddPartitionsToTxnResponseV0(new KafkaEncoder()
    .writeInt32(-1).writeArray([], () => {}).toUint8Array()), /invalid top-level fields/u);
  assert.throws(() => decodeAddPartitionsToTxnResponse(3, new KafkaEncoder()
    .writeInt32(-1).writeCompactArray([], () => {}).writeTaggedFields().toUint8Array()), /invalid fields/u);
  assert.throws(() => encodeAddPartitionsToTxnRequest(3, {
    transactionalId: '', producerId: 1n, producerEpoch: 0, topics: partitionTopics,
  }), /transactional ID must not be empty/u);
  assert.throws(() => decodeAddPartitionsToTxnRequest(3, new KafkaEncoder()
    .writeCompactString('').writeInt64(1n).writeInt16(0).writeCompactArray([], () => {})
    .writeTaggedFields().toUint8Array()), /invalid fields/u);

  assert.throws(() => decodeAddOffsetsToTxnRequestV0(new KafkaEncoder()
    .writeString('').writeInt64(1n).writeInt16(0).writeString('group').toUint8Array()), /requires a transactional ID/u);
  assert.throws(() => encodeAddOffsetsToTxnRequest(3, {
    transactionalId: '', producerId: 1n, producerEpoch: 0, groupId: 'group',
  }), /requires a transactional ID/u);
  assert.throws(() => decodeAddOffsetsToTxnRequest(3, new KafkaEncoder()
    .writeCompactString('tx').writeInt64(1n).writeInt16(0).writeCompactString('').writeTaggedFields().toUint8Array()),
  /requires a transactional ID and group ID/u);

  assert.throws(() => encodeEndTxnRequest(3, {
    transactionalId: '', producerId: 1n, producerEpoch: 0, committed: false,
  }), /empty transactional ID/u);
  assert.throws(() => decodeEndTxnRequest(3, new KafkaEncoder()
    .writeCompactString('').writeInt64(1n).writeInt16(0).writeBoolean(false).writeTaggedFields().toUint8Array()),
  /empty transactional ID/u);

  assert.throws(() => decodeTxnOffsetCommitRequestV0(new KafkaEncoder()
    .writeString('tx').writeString('').writeInt64(1n).writeInt16(0).writeArray([], () => {}).toUint8Array()),
  /invalid top-level fields/u);
  assert.throws(() => encodeTxnOffsetCommitRequest(3, {
    transactionalId: '', groupId: 'group', producerId: 1n, producerEpoch: 0, topics: [],
  }), /requires a transactional ID and group ID/u);
  assert.throws(() => encodeTxnOffsetCommitResult(0, [{ partitions: [] }]), /requires topic names/u);
  assert.throws(() => encodeTxnOffsetCommitResult(3, [{ partitions: [] }]), /requires topic names/u);
  assert.throws(() => decodeTxnOffsetCommitResponseV0(new KafkaEncoder()
    .writeInt32(-1).writeArray([], () => {}).toUint8Array()), /invalid top-level fields/u);
  assert.throws(() => decodeTxnOffsetCommitResponse(3, new KafkaEncoder()
    .writeInt32(-1).writeCompactArray([], () => {}).writeTaggedFields().toUint8Array()), /invalid fields/u);

  const invalidMarkerResponse = new KafkaEncoder()
    .writeCompactArray([{ producerId: 1n, topics: [{ name: '', partitions: [] }] }], (marker, output) => output
      .writeInt64(marker.producerId)
      .writeCompactArray(marker.topics, (topic, topicOutput) => topicOutput
        .writeCompactString(topic.name).writeCompactArray(topic.partitions, () => {}).writeTaggedFields())
      .writeTaggedFields())
    .writeTaggedFields().toUint8Array();
  assert.throws(() => decodeWriteTxnMarkersResponse(1, invalidMarkerResponse), /invalid topic partitions/u);
});
