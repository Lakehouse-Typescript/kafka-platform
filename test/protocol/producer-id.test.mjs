import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeAllocateProducerIdsRequest,
  decodeAllocateProducerIdsResponse,
  decodeInitProducerIdRequest,
  decodeInitProducerIdRequestV0,
  decodeInitProducerIdResponse,
  decodeInitProducerIdResponseV0,
  encodeAllocateProducerIdsRequest,
  encodeAllocateProducerIdsResponse,
  encodeInitProducerIdRequest,
  encodeInitProducerIdRequestV0,
  encodeInitProducerIdResponse,
  encodeInitProducerIdResponseV0,
} from '../../dist/protocol/producer-id.js';

test('producer ID allocation and initialization codecs round trip supported versions', () => {
  const allocationRequest = { brokerId: 2, brokerEpoch: 8n };
  assert.deepEqual(decodeAllocateProducerIdsRequest(encodeAllocateProducerIdsRequest(allocationRequest)), allocationRequest);
  const allocationResponse = { throttleTimeMs: 1, errorCode: 0, producerIdStart: 100n, producerIdLen: 10 };
  assert.deepEqual(decodeAllocateProducerIdsResponse(encodeAllocateProducerIdsResponse(allocationResponse)), allocationResponse);

  const defaultRequest = { transactionalId: null, transactionTimeoutMs: 60_000 };
  assert.deepEqual(decodeInitProducerIdRequestV0(encodeInitProducerIdRequestV0(defaultRequest)), {
    ...defaultRequest, producerId: -1n, producerEpoch: -1, enable2Pc: false, keepPreparedTxn: false,
  });
  const idempotentRequest = { transactionalId: null, transactionTimeoutMs: -1 };
  assert.deepEqual(decodeInitProducerIdRequest(4, encodeInitProducerIdRequest(4, idempotentRequest)), {
    ...idempotentRequest, producerId: -1n, producerEpoch: -1, enable2Pc: false, keepPreparedTxn: false,
  });
  for (const version of [0, 1, 2, 3, 5, 6]) {
    const request = {
      transactionalId: 'txn-a', transactionTimeoutMs: 30_000,
      ...(version >= 3 ? { producerId: 7n, producerEpoch: 2 } : {}),
      ...(version >= 6 ? { enable2Pc: true, keepPreparedTxn: true } : {}),
    };
    const expected = {
      transactionalId: 'txn-a', transactionTimeoutMs: 30_000,
      producerId: version >= 3 ? 7n : -1n,
      producerEpoch: version >= 3 ? 2 : -1,
      enable2Pc: version >= 6,
      keepPreparedTxn: version >= 6,
    };
    assert.deepEqual(decodeInitProducerIdRequest(version, encodeInitProducerIdRequest(version, request)), expected);
    const response = {
      throttleTimeMs: 1, errorCode: 0, producerId: 7n, producerEpoch: 2,
      ...(version >= 6 ? { ongoingTxnProducerId: 6n, ongoingTxnProducerEpoch: 1 } : {}),
    };
    const expectedResponse = version >= 6
      ? response
      : { throttleTimeMs: 1, errorCode: 0, producerId: 7n, producerEpoch: 2 };
    assert.deepEqual(decodeInitProducerIdResponse(version, encodeInitProducerIdResponse(version, response)), expectedResponse);
  }
  const responseV0 = { throttleTimeMs: 0, errorCode: 0, producerId: 7n, producerEpoch: 2 };
  assert.deepEqual(decodeInitProducerIdResponseV0(encodeInitProducerIdResponseV0(responseV0)), responseV0);
});

test('producer ID codecs reject invalid versions and producer fields', () => {
  assert.throws(() => encodeInitProducerIdRequest(7, { transactionalId: null, transactionTimeoutMs: 1 }), /not supported/);
  assert.throws(() => encodeInitProducerIdRequest(3, {
    transactionalId: 'txn-a', transactionTimeoutMs: 1, producerId: 2n,
  }), /invalid producer identity/);
  assert.throws(() => encodeInitProducerIdRequest(0, { transactionalId: '', transactionTimeoutMs: 1 }), /invalid fields/);
  assert.throws(() => encodeAllocateProducerIdsRequest({ brokerId: -1, brokerEpoch: 0n }), /invalid broker identity/);
  assert.throws(() => decodeAllocateProducerIdsRequest(new KafkaEncoder()
    .writeInt32(-1).writeInt64(0n).writeTaggedFields().toUint8Array()), /invalid broker identity/);
  assert.throws(() => decodeAllocateProducerIdsRequest(new KafkaEncoder()
    .writeInt32(1).writeInt64(-2n).writeTaggedFields().toUint8Array()), /invalid broker identity/);
  const invalidAllocationResponse = new KafkaEncoder().writeInt32(0).writeInt16(0)
    .writeInt64(-1n).writeInt32(0).writeTaggedFields().toUint8Array();
  assert.throws(() => decodeAllocateProducerIdsResponse(invalidAllocationResponse), /invalid fields/);
  const emptySuccessfulAllocation = new KafkaEncoder().writeInt32(0).writeInt16(0)
    .writeInt64(1n).writeInt32(0).writeTaggedFields().toUint8Array();
  assert.throws(() => decodeAllocateProducerIdsResponse(emptySuccessfulAllocation), /invalid fields/);
  assert.throws(() => encodeInitProducerIdResponse(6, {
    throttleTimeMs: 0, errorCode: 0, producerId: 7n, producerEpoch: 2,
    ongoingTxnProducerId: 8n, ongoingTxnProducerEpoch: -1,
  }), /invalid fields/);
});

test('producer ID allocation validates response bounds in both directions', () => {
  const response = { throttleTimeMs: 0, errorCode: 0, producerIdStart: 1n, producerIdLen: 10 };
  for (const invalid of [
    { throttleTimeMs: -1 }, { throttleTimeMs: 0x8000_0000 }, { errorCode: 0x8000 },
    { producerIdStart: -2n }, { producerIdStart: 0x8000_0000_0000_0000n },
    { producerIdLen: -1 }, { producerIdLen: 0x8000_0000 },
  ]) {
    assert.throws(() => encodeAllocateProducerIdsResponse({ ...response, ...invalid }), /invalid fields/u);
  }
  for (const [throttle, start, length] of [[-1, 1n, 10], [0, -2n, 10], [0, 1n, -1]]) {
    const bytes = new KafkaEncoder().writeInt32(throttle).writeInt16(1)
      .writeInt64(start).writeInt32(length).writeTaggedFields().toUint8Array();
    assert.throws(() => decodeAllocateProducerIdsResponse(bytes), /invalid fields/u);
  }
});
