import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeMetadataResponse,
  decodeMetadataResponseV0,
  decodeMetadataResponseV1,
  encodeMetadataRequest,
  encodeMetadataRequestV0,
} from '../../dist/protocol/metadata.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const zeroTopicId = 'AAAAAAAAAAAAAAAAAAAAAA';

function metadataResponse(version, overrides = {}) {
  const flexible = version >= 9;
  const response = {
    brokers: [{ nodeId: 1, host: 'broker-a', port: 9092, rack: 'rack-a' }],
    topics: [{
      errorCode: 0, name: 'orders', topicId,
      isInternal: true, topicAuthorizedOperations: 17,
      partitions: [{
        errorCode: 0, partitionIndex: 0, leaderId: 1, leaderEpoch: 3,
        replicas: [1, 2], inSyncReplicas: [1], offlineReplicas: [2],
      }],
    }],
    clusterId: 'cluster-a', controllerId: 1, throttleTimeMs: 4,
    clusterAuthorizedOperations: 11, errorCode: 0,
    ...overrides,
  };
  const encoder = new KafkaEncoder();
  const writeArray = (output, values, writeValue) => flexible
    ? output.writeCompactArray(values, writeValue)
    : output.writeArray(values, writeValue);
  const writeString = (output, value) => flexible ? output.writeCompactString(value) : output.writeString(value);
  const writeNullableString = (output, value) => flexible
    ? output.writeCompactNullableString(value)
    : output.writeNullableString(value);

  if (version >= 3) {encoder.writeInt32(response.throttleTimeMs);}
  writeArray(encoder, response.brokers, (broker, output) => {
    output.writeInt32(broker.nodeId);
    writeString(output, broker.host);
    output.writeInt32(broker.port);
    if (version >= 1) {writeNullableString(output, broker.rack ?? null);}
    if (flexible) {output.writeTaggedFields();}
  });
  if (version >= 2) {writeNullableString(encoder, response.clusterId);}
  if (version >= 1) {encoder.writeInt32(response.controllerId);}
  writeArray(encoder, response.topics, (topic, output) => {
    output.writeInt16(topic.errorCode);
    if (version >= 12) {writeNullableString(output, topic.name);}
    else {writeString(output, topic.name);}
    if (version >= 10) {output.writeRawBytes(Buffer.from(topic.topicId ?? zeroTopicId, 'base64url'));}
    if (version >= 1) {output.writeBoolean(topic.isInternal ?? false);}
    writeArray(output, topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt16(partition.errorCode)
        .writeInt32(partition.partitionIndex)
        .writeInt32(partition.leaderId);
      if (version >= 7) {partitionOutput.writeInt32(partition.leaderEpoch ?? -1);}
      writeArray(partitionOutput, partition.replicas, (replica, nested) => nested.writeInt32(replica));
      writeArray(partitionOutput, partition.inSyncReplicas, (replica, nested) => nested.writeInt32(replica));
      if (version >= 5) {
        writeArray(partitionOutput, partition.offlineReplicas ?? [], (replica, nested) => nested.writeInt32(replica));
      }
      if (flexible) {partitionOutput.writeTaggedFields();}
    });
    if (version >= 8) {output.writeInt32(topic.topicAuthorizedOperations ?? -1);}
    if (flexible) {output.writeTaggedFields();}
  });
  if (version >= 8 && version <= 10) {encoder.writeInt32(response.clusterAuthorizedOperations ?? -1);}
  if (version >= 13) {encoder.writeInt16(response.errorCode ?? 0);}
  if (flexible) {encoder.writeTaggedFields();}
  return encoder.toUint8Array();
}

function expectedMetadata(version, overrides = {}) {
  const response = {
    brokers: [{ nodeId: 1, host: 'broker-a', port: 9092, rack: 'rack-a' }],
    topics: [{
      errorCode: 0, name: 'orders', topicId,
      isInternal: true, topicAuthorizedOperations: 17,
      partitions: [{
        errorCode: 0, partitionIndex: 0, leaderId: 1, leaderEpoch: 3,
        replicas: [1, 2], inSyncReplicas: [1], offlineReplicas: [2],
      }],
    }],
    clusterId: 'cluster-a', controllerId: 1, throttleTimeMs: 4,
    clusterAuthorizedOperations: 11, errorCode: 0,
    ...overrides,
  };
  return {
    brokers: response.brokers.map(({ nodeId, host, port, rack }) => ({
      nodeId, host, port, ...(version >= 1 ? { rack } : {}),
    })),
    topics: response.topics.map((topic) => ({
      errorCode: topic.errorCode,
      name: topic.name,
      ...(version >= 10 ? { topicId: topic.topicId ?? zeroTopicId } : {}),
      ...(version >= 1 ? { isInternal: topic.isInternal ?? false } : {}),
      ...(version >= 8 ? { topicAuthorizedOperations: topic.topicAuthorizedOperations ?? -1 } : {}),
      partitions: topic.partitions.map((partition) => ({
        errorCode: partition.errorCode,
        partitionIndex: partition.partitionIndex,
        leaderId: partition.leaderId,
        ...(version >= 7 ? { leaderEpoch: partition.leaderEpoch ?? -1 } : {}),
        replicas: partition.replicas,
        inSyncReplicas: partition.inSyncReplicas,
        ...(version >= 5 ? { offlineReplicas: partition.offlineReplicas ?? [] } : {}),
      })),
    })),
    ...(version >= 2 ? { clusterId: response.clusterId } : {}),
    ...(version >= 1 ? { controllerId: response.controllerId } : {}),
    ...(version >= 3 ? { throttleTimeMs: response.throttleTimeMs } : {}),
    ...(version >= 8 && version <= 10 ? { clusterAuthorizedOperations: response.clusterAuthorizedOperations } : {}),
    ...(version >= 13 ? { errorCode: response.errorCode } : {}),
  };
}

test('Metadata request encoder emits every schema boundary and validates topic identities', () => {
  assert.ok(encodeMetadataRequestV0(['orders']).byteLength > 0);
  for (const version of [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]) {
    const topics = version >= 12
      ? [{ name: 'orders', topicId }, { name: null, topicId }]
      : [version >= 10 ? { name: 'orders', topicId: zeroTopicId } : 'orders'];
    assert.ok(encodeMetadataRequest(version, topics, false, true, true).byteLength > 0);
    assert.ok(encodeMetadataRequest(version, null).byteLength > 0);
  }
  assert.throws(() => encodeMetadataRequest(14), /not supported/);
  assert.throws(() => encodeMetadataRequest(0, [{ name: null, topicId }]), /does not support a null topic name/);
  assert.throws(() => encodeMetadataRequest(0, [{ name: 'orders', topicId }]), /does not support topic IDs/);
  assert.throws(() => encodeMetadataRequest(2, [{ name: 'orders', topicId }]), /does not support topic IDs/);
  assert.throws(() => encodeMetadataRequest(8, [{ name: null, topicId }]), /does not support a null topic name/);
  assert.throws(() => encodeMetadataRequest(10, [{ name: 'orders', topicId }]), /does not support topic ID lookups/);
  assert.throws(() => encodeMetadataRequest(12, [{ name: null }]), /requires a non-zero topic ID/);
  assert.throws(() => encodeMetadataRequest(12, [{ name: 'orders', topicId: 'bad' }]), /16-byte base64url UUID/);
});

test('Metadata v13 writes zero IDs for names and preserves explicit topic IDs', () => {
  const topics = ['a', { name: null, topicId }, { name: 'b', topicId: zeroTopicId }];
  const expected = Uint8Array.from([
    4,
    ...new Uint8Array(16), 2, 0x61, 0,
    ...new Uint8Array(16).fill(1), 0, 0,
    ...new Uint8Array(16), 2, 0x62, 0,
    1, 0, 0,
  ]);
  assert.deepEqual(encodeMetadataRequest(13, topics), expected);
});

test('Metadata response decoders preserve versioned broker, cluster, topic, and partition fields', () => {
  for (const version of [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]) {
    assert.deepEqual(decodeMetadataResponse(version, metadataResponse(version)), expectedMetadata(version));
  }
  assert.deepEqual(decodeMetadataResponseV0(metadataResponse(0)), expectedMetadata(0));
  assert.throws(() => decodeMetadataResponse(14, new Uint8Array()), /not supported/);
});

test('Metadata response decoder rejects invalid and duplicate broker, topic, partition, and controller data', () => {
  for (const broker of [
    { nodeId: -1, host: 'broker', port: 9092 },
    { nodeId: 1, host: '', port: 9092 },
    { nodeId: 1, host: 'broker', port: 0 },
    { nodeId: 1, host: 'broker', port: 65536 },
  ]) {
    assert.throws(() => decodeMetadataResponse(1, metadataResponse(1, { brokers: [broker] })), /invalid broker address/);
  }
  assert.throws(() => decodeMetadataResponse(1, metadataResponse(1, {
    brokers: [
      { nodeId: 1, host: 'broker-a', port: 9092 },
      { nodeId: 1, host: 'broker-b', port: 9093 },
    ],
  })), /repeats broker/);
  assert.throws(() => decodeMetadataResponse(1, metadataResponse(1, { controllerId: 2 })), /omitted controller broker/);
  assert.throws(() => decodeMetadataResponse(1, metadataResponse(1, { controllerId: -2 })), /invalid controller ID/);
  assert.throws(() => decodeMetadataResponse(12, metadataResponse(12, {
    topics: [{ errorCode: 1, name: null, topicId: zeroTopicId, partitions: [] }],
  })), /null topic name without a topic ID/);
  assert.throws(() => decodeMetadataResponse(12, metadataResponse(12, {
    topics: [{ errorCode: 0, name: null, topicId, partitions: [] }],
  })), /null topic name for a successful topic/);
  assert.throws(() => decodeMetadataResponse(10, metadataResponse(10, {
    topics: [{ errorCode: 0, name: 'orders', topicId: zeroTopicId, partitions: [] }],
  })), /zero topic ID/);
  assert.throws(() => decodeMetadataResponse(3, metadataResponse(3, {
    topics: [
      { errorCode: 0, name: 'orders', partitions: [] },
      { errorCode: 0, name: 'orders', partitions: [] },
    ],
  })), /repeats topic/);
  assert.throws(() => decodeMetadataResponse(10, metadataResponse(10, {
    topics: [
      { errorCode: 0, name: 'a', topicId, partitions: [] },
      { errorCode: 0, name: 'b', topicId, partitions: [] },
    ],
  })), /repeats topic/);
  assert.throws(() => decodeMetadataResponse(3, metadataResponse(3, {
    topics: [{ errorCode: 0, name: 'orders', partitions: [
      { errorCode: 0, partitionIndex: 0, leaderId: 1, replicas: [], inSyncReplicas: [] },
      { errorCode: 0, partitionIndex: 0, leaderId: 1, replicas: [], inSyncReplicas: [] },
    ] }],
  })), /invalid partition list/);
  assert.throws(() => decodeMetadataResponse(3, metadataResponse(3, {
    topics: [{ errorCode: 0, name: 'orders', partitions: [
      { errorCode: 0, partitionIndex: -1, leaderId: 1, replicas: [], inSyncReplicas: [] },
    ] }],
  })), /invalid partition list/);
});

test('Metadata v1 controller response validates its broker list and controller membership', () => {
  const response = new KafkaEncoder()
    .writeArray([{ nodeId: 1, host: 'broker-a', port: 9092 }], (broker, output) => {
      output.writeInt32(broker.nodeId).writeString(broker.host).writeInt32(broker.port).writeNullableString(null);
    })
    .writeInt32(1)
    .writeArray([{ name: 'orders' }], (topic, output) => {
      output.writeInt16(0).writeString(topic.name).writeBoolean(false).writeArray([0], (partition, nested) => {
        nested.writeInt16(0).writeInt32(partition).writeInt32(1)
          .writeArray([1], (replica, entry) => entry.writeInt32(replica))
          .writeArray([1], (replica, entry) => entry.writeInt32(replica));
      });
    })
    .toUint8Array();
  assert.deepEqual(decodeMetadataResponseV1(response), {
    brokers: [{ nodeId: 1, host: 'broker-a', port: 9092 }], controllerId: 1,
  });
  const missingController = Buffer.from(response);
  missingController.writeInt32BE(2, 24);
  assert.throws(() => decodeMetadataResponseV1(missingController), /omitted controller broker/);
  const badController = Buffer.from(response);
  badController.writeInt32BE(-2, 24);
  assert.throws(() => decodeMetadataResponseV1(badController), /invalid controller ID/);
  const badBroker = new KafkaEncoder()
    .writeArray([{ nodeId: -1, host: '', port: 0 }], (broker, output) => {
      output.writeInt32(broker.nodeId).writeString(broker.host).writeInt32(broker.port).writeNullableString(null);
    })
    .writeInt32(-1)
    .writeArray([], () => {})
    .toUint8Array();
  assert.throws(() => decodeMetadataResponseV1(badBroker), /invalid broker address/);
  const duplicateBroker = metadataResponse(1, { brokers: [
    { nodeId: 1, host: 'broker-a', port: 9092 },
    { nodeId: 1, host: 'broker-b', port: 9093 },
  ] });
  assert.throws(() => decodeMetadataResponseV1(duplicateBroker), /repeats broker 1/);
});
