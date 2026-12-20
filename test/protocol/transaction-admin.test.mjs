import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeDescribeTransactionsRequest,
  decodeDescribeTransactionsResponse,
  decodeListTransactionsRequest,
  decodeListTransactionsResponse,
  describeTransactionsApiKey,
  describeTransactionsMaxVersion,
  describeTransactionsMinVersion,
  encodeDescribeTransactionsRequest,
  encodeDescribeTransactionsResponse,
  encodeListTransactionsRequest,
  encodeListTransactionsResponse,
  listTransactionsApiKey,
  listTransactionsMaxVersion,
  listTransactionsMinVersion,
} from '../../dist/protocol/transaction-admin.js';

test('DescribeTransactions request and response codecs preserve nested transaction state', () => {
  assert.deepEqual(
    [describeTransactionsApiKey, describeTransactionsMinVersion, describeTransactionsMaxVersion,
      listTransactionsApiKey, listTransactionsMinVersion, listTransactionsMaxVersion],
    [65, 0, 0, 66, 0, 2],
  );
  const request = { transactionalIds: ['txn-a', 'txn-b'] };
  assert.deepEqual(decodeDescribeTransactionsRequest(encodeDescribeTransactionsRequest(request)), request);

  const response = {
    throttleTimeMs: 5,
    transactionStates: [{
      errorCode: 0, transactionalId: 'txn-a', transactionState: 'Ongoing', transactionTimeoutMs: 30_000,
      transactionStartTimeMs: 100n, producerId: 20n, producerEpoch: 3,
      topics: [{ name: 'orders', partitions: [0, 1] }, { name: 'payments', partitions: [2] }],
    }],
  };
  assert.deepEqual(decodeDescribeTransactionsResponse(encodeDescribeTransactionsResponse(response)), response);
  assert.deepEqual(decodeDescribeTransactionsRequest(encodeDescribeTransactionsRequest({ transactionalIds: [] })), {
    transactionalIds: [],
  });
  assert.deepEqual(decodeDescribeTransactionsResponse(encodeDescribeTransactionsResponse({
    throttleTimeMs: 0, transactionStates: [],
  })), { throttleTimeMs: 0, transactionStates: [] });
});

test('ListTransactions codecs round trip versions 0 through 2 and optional filters', () => {
  for (const version of [0, 1, 2]) {
    const request = {
      stateFilters: ['Ongoing', 'PrepareCommit'],
      producerIdFilters: [20n, 21n],
      durationFilterMs: 900n,
      transactionalIdPattern: 'txn-*',
    };
    assert.deepEqual(decodeListTransactionsRequest(version, encodeListTransactionsRequest(version, request)), {
      stateFilters: request.stateFilters,
      producerIdFilters: request.producerIdFilters,
      durationFilterMs: version >= 1 ? 900n : -1n,
      transactionalIdPattern: version >= 2 ? 'txn-*' : null,
    });
  }

  const emptyRequest = decodeListTransactionsRequest(0, encodeListTransactionsRequest(0));
  assert.deepEqual(emptyRequest, {
    stateFilters: [], producerIdFilters: [], durationFilterMs: -1n, transactionalIdPattern: null,
  });

  const response = {
    throttleTimeMs: 4, errorCode: 0, unknownStateFilters: ['Unknown'],
    transactionStates: [
      { transactionalId: 'txn-a', producerId: 10n, transactionState: 'Ongoing' },
      { transactionalId: 'txn-b', producerId: 11n, transactionState: 'CompleteCommit' },
    ],
  };
  assert.deepEqual(decodeListTransactionsResponse(encodeListTransactionsResponse(response)), response);
  assert.deepEqual(decodeListTransactionsResponse(encodeListTransactionsResponse({
    throttleTimeMs: 0, errorCode: 3, unknownStateFilters: [], transactionStates: [],
  })), { throttleTimeMs: 0, errorCode: 3, unknownStateFilters: [], transactionStates: [] });
});

test('Transaction administration decoders reject unsupported versions and incomplete bodies', () => {
  assert.throws(() => encodeListTransactionsRequest(-1), /not supported/);
  assert.throws(() => encodeListTransactionsRequest(3), /not supported/);
  assert.throws(() => decodeListTransactionsRequest(3, new Uint8Array()), /not supported/);
  assert.throws(() => decodeDescribeTransactionsRequest(Uint8Array.of(0)), /transactional IDs must not be null/);
  assert.throws(() => decodeDescribeTransactionsResponse(new Uint8Array()), /Kafka message ended/);
  assert.throws(() => decodeListTransactionsResponse(new Uint8Array()), /Kafka message ended/);

  const trailingRequest = Uint8Array.from([...encodeDescribeTransactionsRequest({ transactionalIds: [] }), 0]);
  assert.throws(() => decodeDescribeTransactionsRequest(trailingRequest), /unread bytes/);
  const trailingResponse = Uint8Array.from([...encodeListTransactionsResponse({
    throttleTimeMs: 0, errorCode: 0, unknownStateFilters: [], transactionStates: [],
  }), 0]);
  assert.throws(() => decodeListTransactionsResponse(trailingResponse), /unread bytes/);
  const nullStateFilters = new KafkaEncoder().writeUnsignedVarInt(0).writeUnsignedVarInt(1).writeTaggedFields().toUint8Array();
  assert.throws(() => decodeListTransactionsRequest(0, nullStateFilters), /state filters must not be null/);
});
