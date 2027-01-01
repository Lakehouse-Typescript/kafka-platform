import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeConsumerGroupRecordKey,
  decodeConsumerGroupRecordValue,
  encodeConsumerGroupRecordKey,
  encodeConsumerGroupRecordValue,
} from '../../dist/protocol/consumer-group-record.js';
import {
  decodeKafkaShareStateRecord,
  decodeKafkaShareStateValue,
  encodeKafkaShareStateKey,
  encodeKafkaShareStateValue,
} from '../../dist/protocol/share-state-record.js';
import {
  decodeTransactionLogRecord,
  encodeTransactionLogKey,
  encodeTransactionLogValue,
  transactionStatePartition,
} from '../../dist/protocol/transaction-state.js';

const topicId = 'AAAAAAAAAAAAAAAAAAAAAA';

function roundTripConsumerRecord(key, value) {
  const encodedKey = encodeConsumerGroupRecordKey(key);
  const keyType = new DataView(encodedKey.buffer, encodedKey.byteOffset, 2).getInt16(0);
  const decodedKey = decodeConsumerGroupRecordKey(keyType, encodedKey.subarray(2));
  assert.deepEqual(decodedKey, key);
  assert.deepEqual(decodeConsumerGroupRecordValue(decodedKey, encodeConsumerGroupRecordValue(value)), value);
}

test('consumer group metadata record keys and values round trip all variants', () => {
  roundTripConsumerRecord(
    { type: 'group-metadata', groupId: 'group-a' },
    { type: 'group-metadata', groupEpoch: 3, metadataHash: 15n },
  );
  roundTripConsumerRecord(
    { type: 'member-metadata', groupId: 'group-a', memberId: 'member-a' },
    {
      type: 'member-metadata', groupId: 'group-a', memberId: 'member-a', instanceId: 'instance-a', rackId: null,
      clientId: 'client-a', clientHost: '127.0.0.1', subscribedTopicNames: ['orders'], subscribedTopicRegex: null,
      rebalanceTimeoutMs: 10_000, serverAssignor: 'range', classicMemberMetadata: Uint8Array.of(1, 2),
    },
  );
  roundTripConsumerRecord(
    { type: 'current-assignment', groupId: 'group-a', memberId: 'member-a' },
    {
      type: 'current-assignment', memberEpoch: 3, previousMemberEpoch: 2, state: 1,
      assignedPartitions: [{ topicId, partitions: [0, 1], assignmentEpochs: [3, 3] }],
      partitionsPendingRevocation: [{ topicId, partitions: [2] }],
    },
  );
  roundTripConsumerRecord(
    { type: 'target-assignment', groupId: 'group-a', memberId: 'member-a' },
    { type: 'target-assignment', partitions: [{ topicId, partitions: [0, 1] }] },
  );
  roundTripConsumerRecord(
    { type: 'target-assignment-metadata', groupId: 'group-a' },
    { type: 'target-assignment-metadata', assignmentEpoch: 3, assignmentTimestamp: 123n },
  );
});

test('consumer group record keys handle unknown types and reject malformed known keys', () => {
  assert.equal(decodeConsumerGroupRecordKey(99, new Uint8Array()), null);
  const emptyGroupKey = new KafkaEncoder().writeString('').toUint8Array();
  assert.throws(() => decodeConsumerGroupRecordKey(3, emptyGroupKey), /empty identifier/);
  const unsupportedValue = Uint8Array.of(0, 1);
  assert.throws(() => decodeConsumerGroupRecordValue({ type: 'group-metadata', groupId: 'g' }, unsupportedValue), /version/);
  const emptyMemberKey = encodeConsumerGroupRecordKey({ type: 'member-metadata', groupId: 'g', memberId: '' });
  assert.throws(() => decodeConsumerGroupRecordKey(5, emptyMemberKey.subarray(2)), /empty identifier/);
});

test('consumer group assignment records reject epoch counts that do not match partitions', () => {
  const value = encodeConsumerGroupRecordValue({
    type: 'current-assignment',
    memberEpoch: 2,
    previousMemberEpoch: 1,
    state: 1,
    assignedPartitions: [{ topicId, partitions: [0, 1], assignmentEpochs: [2] }],
    partitionsPendingRevocation: [],
  });

  assert.throws(() => decodeConsumerGroupRecordValue({
    type: 'current-assignment', groupId: 'group-a', memberId: 'member-a',
  }, value), /assignment epoch count does not match/u);
});

test('transaction log records preserve tagged fields, partitions, timestamps, and tombstones', () => {
  const state = {
    transactionalId: 'txn-1', producerId: 20n, producerEpoch: 3, previousProducerId: 19n,
    nextProducerId: 21n, nextProducerEpoch: 4, clientTransactionVersion: 2, transactionTimeoutMs: 30_000,
    status: 'ongoing', partitions: [{ topic: 'z', partition: 2 }, { topic: 'a', partition: 1 }, { topic: 'z', partition: 1 }],
    transactionStartTimeMs: 100, lastUpdateTimeMs: 120,
  };
  const key = encodeTransactionLogKey(state.transactionalId);
  const value = encodeTransactionLogValue(state);
  assert.deepEqual(decodeTransactionLogRecord(key, value), {
    transactionalId: 'txn-1',
    state: { ...state, partitions: [{ topic: 'a', partition: 1 }, { topic: 'z', partition: 1 }, { topic: 'z', partition: 2 }] },
  });
  assert.deepEqual(decodeTransactionLogRecord(key, null), { transactionalId: 'txn-1', state: null });

  const emptyState = {
    transactionalId: 'empty', producerId: 1n, producerEpoch: 0, transactionTimeoutMs: 1,
    status: 'empty', partitions: [], transactionStartTimeMs: null, lastUpdateTimeMs: 0,
  };
  const emptyResult = decodeTransactionLogRecord(
    encodeTransactionLogKey('empty'), encodeTransactionLogValue(emptyState),
  );
  assert.equal(emptyResult.state.status, 'empty');
  assert.deepEqual(emptyResult.state.partitions, []);
  assert.equal(emptyResult.state.transactionStartTimeMs, null);
  assert.equal(transactionStatePartition('orders', 50), transactionStatePartition('orders', 50));
  assert.ok(transactionStatePartition('orders', 50) >= 0 && transactionStatePartition('orders', 50) < 50);
});

test('transaction log validation rejects invalid identifiers, versions, and state fields', () => {
  assert.throws(() => encodeTransactionLogKey(''), /must not be empty/);
  assert.throws(() => transactionStatePartition('', 3), /input is invalid/);
  assert.throws(() => transactionStatePartition('x', 0), /input is invalid/);
  assert.throws(() => encodeTransactionLogValue({
    transactionalId: 'bad', producerId: -1n, producerEpoch: 0, transactionTimeoutMs: 1,
    status: 'empty', partitions: [], transactionStartTimeMs: null, lastUpdateTimeMs: 0,
  }), /invalid fields/);
  const badKey = new KafkaEncoder().writeInt16(1).writeInt16(0).writeString('txn').toUint8Array();
  assert.throws(() => decodeTransactionLogRecord(badKey, null), /unsupported type or version/);
});

test('transaction log decoding preserves legacy values and rejects invalid legacy states and timestamps', () => {
  const legacyKey = encodeTransactionLogKey('legacy-txn');
  const encodeLegacyValue = ({ stateId, partitions, lastUpdateTimeMs = 123n, startTimeMs = -1n }) =>
    new KafkaEncoder()
      .writeInt16(0)
      .writeInt64(20n)
      .writeInt16(3)
      .writeInt32(30_000)
      .writeInt8(stateId)
      .writeNullableArray(partitions, (topic, output) => {
        output.writeString(topic.name)
          .writeArray(topic.partitions, (partition, partitionOutput) => partitionOutput.writeInt32(partition));
      })
      .writeInt64(lastUpdateTimeMs)
      .writeInt64(startTimeMs)
      .toUint8Array();

  assert.deepEqual(decodeTransactionLogRecord(legacyKey, encodeLegacyValue({
    stateId: 7,
    partitions: [{ name: 'orders', partitions: [0, 2] }],
  })), {
    transactionalId: 'legacy-txn',
    state: {
      transactionalId: 'legacy-txn',
      producerId: 20n,
      producerEpoch: 3,
      previousProducerId: -1n,
      nextProducerId: -1n,
      clientTransactionVersion: 0,
      nextProducerEpoch: -1,
      transactionTimeoutMs: 30_000,
      status: 'preparing_abort',
      partitions: [{ topic: 'orders', partition: 0 }, { topic: 'orders', partition: 2 }],
      transactionStartTimeMs: null,
      lastUpdateTimeMs: 123,
    },
  });
  assert.deepEqual(decodeTransactionLogRecord(legacyKey, encodeLegacyValue({
    stateId: 6,
    partitions: null,
  })), { transactionalId: 'legacy-txn', state: null });

  const emptyIdKey = new KafkaEncoder().writeInt16(0).writeInt16(0).writeString('').toUint8Array();
  assert.throws(() => decodeTransactionLogRecord(emptyIdKey, null), /empty transactional ID/u);
  assert.throws(() => decodeTransactionLogRecord(legacyKey, new KafkaEncoder().writeInt16(2).toUint8Array()), /unsupported/u);
  assert.throws(() => decodeTransactionLogRecord(legacyKey, encodeLegacyValue({ stateId: 8, partitions: [] })), /unknown state 8/u);
  assert.throws(() => decodeTransactionLogRecord(legacyKey, encodeLegacyValue({
    stateId: 1,
    partitions: [],
    lastUpdateTimeMs: BigInt(Number.MAX_SAFE_INTEGER) + 1n,
  })), /timestamp is outside/u);
});

test('share state snapshots, updates, keys, and tombstones round trip', () => {
  const key = { type: 'snapshot', groupId: 'share-a', topicId, partition: 2 };
  const snapshot = {
    snapshotEpoch: 3, stateEpoch: 4, leaderEpoch: 5, startOffset: 10n,
    deliveryCompleteCount: 2, createTimestamp: 100n, writeTimestamp: 120n,
    stateBatches: [{ firstOffset: 10n, lastOffset: 12n, deliveryState: 2, deliveryCount: 1 }],
  };
  const encodedKey = encodeKafkaShareStateKey(key);
  assert.deepEqual(decodeKafkaShareStateRecord(encodedKey, encodeKafkaShareStateValue(key.type, snapshot)), { key, value: snapshot });
  assert.deepEqual(decodeKafkaShareStateRecord(encodedKey, null), { key, value: null });

  const updateKey = { ...key, type: 'update' };
  const update = {
    snapshotEpoch: 3, leaderEpoch: 5, startOffset: 10n, deliveryCompleteCount: -1,
    stateBatches: [{ firstOffset: 13n, lastOffset: 13n, deliveryState: 4, deliveryCount: 2 }],
  };
  const updateBytes = encodeKafkaShareStateValue(updateKey.type, update);
  assert.deepEqual(decodeKafkaShareStateValue(updateKey.type, updateBytes), update);
  assert.throws(() => decodeKafkaShareStateRecord(encodeKafkaShareStateKey(updateKey), null), /cannot be a tombstone/);
});

test('share state rejects malformed keys, values, and batches', () => {
  assert.throws(() => encodeKafkaShareStateKey({ type: 'snapshot', groupId: ' ', topicId, partition: -1 }), /invalid group or partition/);
  for (const [groupId, partition, type] of [
    ['share-a', 0, 2],
    [' ', 0, 0],
    ['share-a', -1, 0],
  ]) {
    const invalidKey = new KafkaEncoder()
      .writeInt16(type)
      .writeString(groupId)
      .writeRawBytes(Buffer.from(topicId, 'base64url'))
      .writeInt32(partition)
      .toUint8Array();
    assert.throws(() => decodeKafkaShareStateRecord(invalidKey, null), /invalid record type or identifier/u);
  }
  const invalidVersion = new KafkaEncoder().writeInt16(7).toUint8Array();
  assert.throws(() => decodeKafkaShareStateValue('update', invalidVersion), /version/);
  assert.throws(() => encodeKafkaShareStateValue('snapshot', {
    snapshotEpoch: 0, leaderEpoch: 0, startOffset: 0n, deliveryCompleteCount: 0,
    createTimestamp: 0n, writeTimestamp: 0n, stateBatches: [],
  }), /missing its state epoch/u);
  assert.throws(() => encodeKafkaShareStateValue('update', {
    snapshotEpoch: 0, leaderEpoch: 0, startOffset: 0n, deliveryCompleteCount: -2,
    stateBatches: [],
  }), /delivery complete count is outside/u);
  assert.throws(() => encodeKafkaShareStateValue('snapshot', {
    snapshotEpoch: 0, stateEpoch: 0, leaderEpoch: 0, startOffset: 0n,
    deliveryCompleteCount: 0, createTimestamp: 0n, writeTimestamp: 0n,
    stateBatches: [{ firstOffset: 2n, lastOffset: 1n, deliveryState: 0, deliveryCount: 0 }],
  }), /invalid offsets or delivery state/);
  assert.throws(() => encodeKafkaShareStateValue('update', {
    snapshotEpoch: 0, leaderEpoch: 0, startOffset: 0n, deliveryCompleteCount: 0,
    stateBatches: [{ firstOffset: 0n, lastOffset: 0n, deliveryState: 1, deliveryCount: 0 }],
  }), /invalid offsets or delivery state/u);
  assert.throws(() => encodeKafkaShareStateValue('update', {
    snapshotEpoch: 0, stateEpoch: 0, leaderEpoch: 0, startOffset: 0n, deliveryCompleteCount: 0,
    stateBatches: [],
  }), /snapshot-only fields/);

  const invalidBatch = new KafkaEncoder()
    .writeInt16(0)
    .writeInt32(0)
    .writeInt32(0)
    .writeInt64(0n)
    .writeCompactArray([{ firstOffset: 0n, lastOffset: 0n, deliveryState: 1, deliveryCount: 0 }],
      (batch, output) => output.writeInt64(batch.firstOffset)
        .writeInt64(batch.lastOffset)
        .writeInt8(batch.deliveryState)
        .writeInt16(batch.deliveryCount)
        .writeTaggedFields())
    .writeTaggedFields()
    .toUint8Array();
  assert.throws(() => decodeKafkaShareStateValue('update', invalidBatch), /invalid offsets or delivery state/u);
  const negativeDeliveryCompleteCount = new KafkaEncoder()
    .writeInt16(0)
    .writeInt32(0)
    .writeInt32(0)
    .writeInt64(0n)
    .writeCompactArray([], () => {})
    .writeTaggedFields(new Map([[0, new KafkaEncoder().writeInt32(-2).toUint8Array()]]))
    .toUint8Array();
  assert.throws(() => decodeKafkaShareStateValue('update', negativeDeliveryCompleteCount),
    /delivery complete count is outside/u);
});

test('classic member tag includes the nullable struct marker in its size', () => {
  const key = { type: 'member-metadata', groupId: 'g', memberId: 'm' };
  const bytes = encodeConsumerGroupRecordValue({
    ...key, instanceId: null, rackId: null, clientId: 'c', clientHost: 'h', subscribedTopicNames: [],
    subscribedTopicRegex: null, rebalanceTimeoutMs: 100, serverAssignor: null,
    classicMemberMetadata: Uint8Array.of(0, 0, 0, 10, 1, 0),
  });
  assert.deepEqual(bytes.slice(-10), Uint8Array.of(1, 0, 7, 1, 0, 0, 0, 10, 1, 0));
  const legacy = Uint8Array.of(...bytes.slice(0, -10), 1, 0, 6, 0, 0, 0, 10, 1, 0);
  assert.deepEqual(decodeConsumerGroupRecordValue(key, legacy), decodeConsumerGroupRecordValue(key, bytes));
  const absent = Uint8Array.of(...bytes.slice(0, -10), 1, 0, 1, 0);
  assert.equal(decodeConsumerGroupRecordValue(key, absent).classicMemberMetadata, null);
});
