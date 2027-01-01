import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaDecoder, KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeCreatePartitionsResponseV1,
  decodeCreateTopicsResponseV2,
  decodeDeleteRecordsResponseV1,
  decodeDeleteTopicsResponseV1,
  encodeCreatePartitionsRequestV1,
  encodeCreateTopicsRequest,
  encodeCreateTopicsRequestV2,
  encodeDeleteRecordsRequestV1,
  encodeDeleteTopicsRequestV1,
} from '../../dist/protocol/admin.js';

test('topic administration request codecs preserve creation and deletion options', () => {
  const createTopics = encodeCreateTopicsRequestV2([
    {
      name: 'orders',
      assignments: [{ partitionIndex: 0, brokerIds: [1, 2] }, { partitionIndex: 1, brokerIds: [2, 3] }],
      configs: [{ name: 'cleanup.policy', value: 'compact' }, { name: 'retention.ms', value: null }],
    },
  ], { timeoutMs: 5000, validateOnly: true });
  const createDecoder = new KafkaDecoder(createTopics);
  assert.deepEqual(createDecoder.readArray((input) => ({
    name: input.readString(), numPartitions: input.readInt32(), replicationFactor: input.readInt16(),
    assignments: input.readArray((assignment) => ({
      partitionIndex: assignment.readInt32(), brokerIds: assignment.readArray((broker) => broker.readInt32()),
    })),
    configs: input.readArray((config) => ({ name: config.readString(), value: config.readNullableString() })),
  })), [{
    name: 'orders', numPartitions: -1, replicationFactor: -1,
    assignments: [{ partitionIndex: 0, brokerIds: [1, 2] }, { partitionIndex: 1, brokerIds: [2, 3] }],
    configs: [{ name: 'cleanup.policy', value: 'compact' }, { name: 'retention.ms', value: null }],
  }]);
  assert.equal(createDecoder.readInt32(), 5000);
  assert.equal(createDecoder.readBoolean(), true);
  createDecoder.expectEnd('CreateTopics test request');

  const createDefaults = new KafkaDecoder(encodeCreateTopicsRequest(4, [{ name: 'events' }], { timeoutMs: 0 }));
  assert.deepEqual(createDefaults.readArray((input) => ({
    name: input.readString(), partitions: input.readInt32(), replicationFactor: input.readInt16(),
    assignments: input.readArray((assignment) => assignment.readInt32()),
    configs: input.readArray((config) => config.readString()),
  })), [{ name: 'events', partitions: -1, replicationFactor: -1, assignments: [], configs: [] }]);
  assert.equal(createDefaults.readInt32(), 0);
  assert.equal(createDefaults.readBoolean(), false);

  const createPartitions = new KafkaDecoder(encodeCreatePartitionsRequestV1([
    { name: 'orders', count: 4, assignments: [{ brokerIds: [1, 2] }] },
    { name: 'events', count: 2, assignments: null },
  ], { timeoutMs: 3000 }));
  assert.deepEqual(createPartitions.readArray((input) => ({
    name: input.readString(), count: input.readInt32(),
    assignments: input.readArray((assignment) => ({ brokerIds: assignment.readArray((broker) => broker.readInt32()) }), true),
  })), [
    { name: 'orders', count: 4, assignments: [{ brokerIds: [1, 2] }] },
    { name: 'events', count: 2, assignments: null },
  ]);
  assert.equal(createPartitions.readInt32(), 3000);
  assert.equal(createPartitions.readBoolean(), false);

  const deleteTopics = new KafkaDecoder(encodeDeleteTopicsRequestV1(['orders', 'events'], 2000));
  assert.deepEqual(deleteTopics.readArray((input) => input.readString()), ['orders', 'events']);
  assert.equal(deleteTopics.readInt32(), 2000);

  const deleteRecords = new KafkaDecoder(encodeDeleteRecordsRequestV1([
    { name: 'orders', partitions: [{ partitionIndex: 1, offset: 22n }, { partitionIndex: 2, offset: -1n }] },
  ], 1000));
  assert.deepEqual(deleteRecords.readArray((input) => ({
    name: input.readString(), partitions: input.readArray((partition) => ({
      partitionIndex: partition.readInt32(), offset: partition.readInt64(),
    })),
  })), [{ name: 'orders', partitions: [{ partitionIndex: 1, offset: 22n }, { partitionIndex: 2, offset: -1n }] }]);
  assert.equal(deleteRecords.readInt32(), 1000);
});

test('topic administration response codecs decode successful and failed results', () => {
  const createResponse = new KafkaEncoder().writeInt32(1).writeArray([
    { name: 'orders', errorCode: 0, errorMessage: null },
    { name: 'events', errorCode: 36, errorMessage: 'already exists' },
  ], (topic, output) => output.writeString(topic.name).writeInt16(topic.errorCode).writeNullableString(topic.errorMessage)).toUint8Array();
  assert.deepEqual(decodeCreateTopicsResponseV2(createResponse), {
    throttleTimeMs: 1,
    topics: [{ name: 'orders', errorCode: 0, errorMessage: null }, { name: 'events', errorCode: 36, errorMessage: 'already exists' }],
  });

  const partitionsResponse = new KafkaEncoder().writeInt32(1).writeArray([
    { name: 'orders', errorCode: 0, errorMessage: null },
  ], (topic, output) => output.writeString(topic.name).writeInt16(topic.errorCode).writeNullableString(topic.errorMessage)).toUint8Array();
  assert.deepEqual(decodeCreatePartitionsResponseV1(partitionsResponse), {
    throttleTimeMs: 1, topics: [{ name: 'orders', errorCode: 0, errorMessage: null }],
  });

  const deleteTopicsResponse = new KafkaEncoder().writeInt32(0).writeArray([
    { name: 'events', errorCode: 0 },
  ], (topic, output) => output.writeString(topic.name).writeInt16(topic.errorCode)).toUint8Array();
  assert.deepEqual(decodeDeleteTopicsResponseV1(deleteTopicsResponse), {
    throttleTimeMs: 0, topics: [{ name: 'events', errorCode: 0 }],
  });

  const deleteRecordsResponse = new KafkaEncoder().writeInt32(0).writeArray([
    { name: 'orders', partitions: [{ partitionIndex: 1, lowWatermark: 19n, errorCode: 0 }] },
  ], (topic, output) => output.writeString(topic.name).writeArray(topic.partitions, (partition, nested) => {
    nested.writeInt32(partition.partitionIndex).writeInt64(partition.lowWatermark).writeInt16(partition.errorCode);
  })).toUint8Array();
  assert.deepEqual(decodeDeleteRecordsResponseV1(deleteRecordsResponse), {
    throttleTimeMs: 0, topics: [{ name: 'orders', partitions: [{ partitionIndex: 1, lowWatermark: 19n, errorCode: 0 }] }],
  });

  const invalidDeleteRecordsResponse = new KafkaEncoder().writeInt32(0).writeArray([
    { name: 'orders', partitions: [{ partitionIndex: -1, lowWatermark: 19n, errorCode: 0 }] },
  ], (topic, output) => output.writeString(topic.name).writeArray(topic.partitions, (partition, nested) => {
    nested.writeInt32(partition.partitionIndex).writeInt64(partition.lowWatermark).writeInt16(partition.errorCode);
  })).toUint8Array();
  assert.throws(() => decodeDeleteRecordsResponseV1(invalidDeleteRecordsResponse), /invalid topic or partition data/u);

  for (const decode of [decodeCreateTopicsResponseV2, decodeCreatePartitionsResponseV1, decodeDeleteTopicsResponseV1]) {
    assert.throws(() => decode(new KafkaEncoder().writeInt32(-1).writeArray([], () => {}).toUint8Array()), /invalid topic or throttle/);
  }
});

test('topic administration encoders reject invalid names, timeouts, duplicates, and assignments', () => {
  assert.throws(() => encodeCreateTopicsRequestV2([{ name: '.' }], { timeoutMs: 1 }), /invalid topic name/);
  assert.throws(() => encodeCreateTopicsRequestV2([{ name: 'orders' }, { name: 'orders' }], { timeoutMs: 1 }), /duplicate topic/);
  assert.throws(() => encodeCreateTopicsRequestV2([{ name: 'orders', numPartitions: 0 }], { timeoutMs: 1 }), /invalid counts/);
  assert.throws(() => encodeCreateTopicsRequestV2([{ name: 'orders', assignments: [{ partitionIndex: 0, brokerIds: [] }] }], { timeoutMs: 1 }), /invalid assignment/);
  assert.throws(() => encodeCreateTopicsRequestV2([{ name: 'orders', numPartitions: 2, assignments: [{ partitionIndex: 0, brokerIds: [1] }] }], { timeoutMs: 1 }), /assignment count/);
  assert.throws(() => encodeCreateTopicsRequestV2([{ name: 'orders', configs: [{ name: 'a', value: null }, { name: 'a', value: 'b' }] }], { timeoutMs: 1 }), /duplicate config/);
  assert.throws(() => encodeCreateTopicsRequestV2([], { timeoutMs: -1 }), /timeout/);

  assert.throws(() => encodeCreatePartitionsRequestV1([{ name: 'orders', count: 1, assignments: [] }], { timeoutMs: 1 }), /must include new partitions/);
  assert.throws(() => encodeCreatePartitionsRequestV1([{ name: 'orders', count: 0 }], { timeoutMs: 1 }), /invalid count/);
  assert.throws(() => encodeCreatePartitionsRequestV1([{ name: 'orders', count: 1 }, { name: 'orders', count: 2 }], { timeoutMs: 1 }), /duplicate topic/);
  assert.throws(() => encodeDeleteTopicsRequestV1(['orders', 'orders'], 1), /duplicate topic/);
  assert.throws(() => encodeDeleteRecordsRequestV1([{ name: 'orders', partitions: [{ partitionIndex: 0, offset: -2n }] }], 1), /invalid partition or offset/);
});

test('CreateTopics separates manual assignments and broker defaults', () => {
  const options = { timeoutMs: 200 };
  assert.throws(() => encodeCreateTopicsRequestV2([{ name: 'events' }], options), /v4/);
  const assignments = [{ partitionIndex: 0, brokerIds: [1] }];
  for (const counts of [{ numPartitions: 1 }, { replicationFactor: 1 }]) {
    assert.throws(() => encodeCreateTopicsRequestV2([{ name: 'events', assignments, ...counts }], options), /manual/);
  }
});
