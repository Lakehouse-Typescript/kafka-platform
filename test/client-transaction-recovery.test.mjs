import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaPreparedTxnState } from '../dist/client/prepared-txn-state.js';
import { KafkaBrokerError, KafkaProtocolError } from '../dist/errors.js';
import { decodeInitProducerIdRequest, encodeInitProducerIdResponse } from '../dist/protocol/producer-id.js';
import { decodeDescribeTransactionsRequest, encodeDescribeTransactionsResponse } from '../dist/protocol/transaction-admin.js';
import {
  decodeEndTxnRequest, decodeWriteTxnMarkersRequest, encodeEndTxnResponse, encodeWriteTxnMarkersResponse,
} from '../dist/protocol/transaction.js';

function transactionClient(t) {
  const client = new KafkaClient({
    brokers: ['broker:9092'], transactionalId: 'orders-txn', enable2Pc: true,
  });
  t.after(() => client.disconnect());
  return client;
}

function coordinator(client, ongoing = [-1n, -1]) {
  const requests = [];
  client.requestTransactionCoordinator = async (id, apiKey, _versions, encode) => {
    assert.equal(id, 'orders-txn');
    if (apiKey === 22) {
      const request = decodeInitProducerIdRequest(6, encode(6));
      requests.push({ apiKey, request });
      return { apiVersion: 6, response: { body: encodeInitProducerIdResponse(6, {
        throttleTimeMs: 0, errorCode: 0, producerId: 9n, producerEpoch: 3,
        ongoingTxnProducerId: ongoing[0], ongoingTxnProducerEpoch: ongoing[1],
      }) } };
    }
    assert.equal(apiKey, 26);
    const request = decodeEndTxnRequest(4, encode(4));
    requests.push({ apiKey, request });
    return { apiVersion: 4, response: { body: encodeEndTxnResponse(4, 0) } };
  };
  return requests;
}

test('transaction descriptions preserve per-ID errors and reject incomplete responses', async (t) => {
  const client = transactionClient(t);
  const requests = [];
  const failure = new Error('connection failed');
  client.requestTransactionCoordinator = async (id, apiKey, _versions, encode) => {
    assert.equal(apiKey, 65);
    assert.deepEqual(decodeDescribeTransactionsRequest(encode(0)).transactionalIds, [id]);
    requests.push(id);
    if (id === 'denied') {throw new KafkaBrokerError(29, 'denied');}
    if (id === 'offline') {throw failure;}
    const states = id === 'missing' ? [] : [{
      errorCode: 0, transactionalId: id, transactionState: 'Ongoing', transactionTimeoutMs: 60_000,
      transactionStartTimeMs: 1n, producerId: 9n, producerEpoch: 2, topics: [{ name: 'orders', partitions: [0] }],
    }];
    return { response: { body: encodeDescribeTransactionsResponse({ throttleTimeMs: 7, transactionStates: states }) } };
  };
  const result = await client.describeTransactions({ transactionalIds: ['', 'active', 'denied'] });
  assert.equal(result.throttleTimeMs, 7);
  assert.deepEqual(requests, ['active', 'denied']);
  assert.deepEqual(result.transactionStates.map(({ transactionalId, errorCode, producerId }) =>
    [transactionalId, errorCode, producerId]), [['', 42, -1n], ['active', 0, 9n], ['denied', 29, -1n]]);
  await assert.rejects(client.describeTransactions({ transactionalIds: ['missing'] }), /omitted missing/u);
  await assert.rejects(client.describeTransactions({ transactionalIds: ['offline'] }), (error) => error === failure);
});

test('retaining without an ongoing transaction completes with an empty token', async (t) => {
  const client = transactionClient(t);
  const requests = coordinator(client);
  await client.initTransactions(true);
  assert.equal(requests[0].request.keepPreparedTxn, true);
  assert.equal(requests[0].request.enable2Pc, true);
  await client.completeTransaction('');
  assert.equal(requests.length, 1);
  client.beginTransaction();
  const token = await client.prepareTransaction();
  assert.equal(token.toString(), '9:3');
  await client.completeTransaction(token);
  assert.equal(requests.length, 1);
});

test('recovered transactions commit matching tokens and abort mismatched tokens', async (t) => {
  for (const [token, committed] of [['9:2', true], ['8:1', false]]) {
    const client = transactionClient(t);
    const requests = coordinator(client, [9n, 2]);
    await client.initTransactions(true);
    await client.completeTransaction(new KafkaPreparedTxnState(token));
    assert.equal(requests.length, 2);
    assert.deepEqual(requests[1].request, {
      transactionalId: 'orders-txn', producerId: 9n, producerEpoch: 3, committed,
    });
  }
});

test('transaction preparation rejects invalid lifecycle transitions', async (t) => {
  const client = transactionClient(t);
  await assert.rejects(client.prepareTransaction(), KafkaProtocolError);
  await assert.rejects(client.completeTransaction('9:2'), KafkaProtocolError);
  await assert.rejects(client.completeTransaction('bad'), KafkaProtocolError);
  await assert.rejects(client.initTransactions('yes'), KafkaProtocolError);
  coordinator(client);
  client.beginTransaction();
  await assert.rejects(client.initTransactions(), KafkaProtocolError);
  const failure = new Error('flush failed');
  client.flush = async () => { throw failure; };
  await assert.rejects(client.prepareTransaction(), (error) => error === failure);
  assert.equal(client.transactionPreparing, false);
});

test('transaction preparation handles concurrent operations and failures', async (t) => {
  const unconfigured = new KafkaClient({ brokers: ['broker:9092'] });
  const disabled = new KafkaClient({ brokers: ['broker:9092'], transactionalId: 'orders-txn' });
  t.after(() => {unconfigured.disconnect(); disabled.disconnect();});
  await assert.rejects(unconfigured.prepareTransaction(), /Configure transactionalId/u);
  await assert.rejects(disabled.prepareTransaction(), /Enable two-phase commit/u);

  const client = transactionClient(t);
  client.beginTransaction();
  const failure = new Error('transaction failed');
  client.transactionFailure = failure;
  await assert.rejects(client.prepareTransaction(), (error) => error === failure);
  client.transactionFailure = undefined;
  client.flush = async () => {client.transactionFailure = failure;};
  await assert.rejects(client.prepareTransaction(), (error) => error === failure);
  assert.equal(client.transactionPreparing, false);
  client.transactionFailure = undefined;
  client.flush = async () => {};
  client.ensureProducerIdentity = async () => {};
  await assert.rejects(client.prepareTransaction(), /producer identity is not initialized/u);

  let release;
  client.flush = () => new Promise((resolve) => {release = resolve;});
  const preparing = client.prepareTransaction();
  await assert.rejects(client.prepareTransaction(), /already being prepared/u);
  await assert.rejects(client.completeTransaction('9:3'), /preparation to finish/u);
  await assert.rejects(client.commitTransaction(), /operation to finish/u);
  client.producerId = 9n;
  client.transactionProducerIdentity = { producerId: 9n, producerEpoch: 3 };
  release();
  assert.equal((await preparing).toString(), '9:3');
  assert.equal(client.transactionPreparing, false);
});

test('administrative abort validates metadata and marker responses', async (t) => {
  const client = transactionClient(t);
  const options = { topic: 'orders', partition: 2, producerId: 9n, producerEpoch: 2, coordinatorEpoch: 4 };
  for (const invalid of [
    { topic: '' }, { partition: -1 }, { producerId: -1n }, { producerEpoch: 0x8000 }, { coordinatorEpoch: -1 },
  ]) {
    await assert.rejects(client.abortAdminTransaction({ ...options, ...invalid }), KafkaProtocolError);
  }
  const broker = { nodeId: 1, host: 'broker', port: 9092 };
  let metadata = { brokers: [broker], topics: [{ name: 'orders', errorCode: 0,
    partitions: [{ partitionIndex: 2, errorCode: 0, leaderId: 1 }] }] };
  client.fetchMetadata = async () => metadata;
  metadata = { ...metadata, brokers: [] };
  await assert.rejects(client.abortAdminTransaction(options), KafkaProtocolError);
  metadata = { ...metadata, brokers: [broker], topics: [] };
  await assert.rejects(client.abortAdminTransaction(options), KafkaBrokerError);
  metadata = { ...metadata, topics: [{ name: 'orders', errorCode: 0,
    partitions: [{ partitionIndex: 2, errorCode: 0, leaderId: 1 }] }] };
  let markers = [];
  client.requestToBrokerWithVersion = async (target, apiKey, _versions, encode) => {
    assert.equal(target, broker);
    assert.equal(apiKey, 27);
    const request = decodeWriteTxnMarkersRequest(1, encode(1));
    assert.deepEqual(request.markers[0], {
      producerId: 9n, producerEpoch: 2, committed: false,
      topics: [{ name: 'orders', partitions: [2] }], coordinatorEpoch: 4,
    });
    return { apiVersion: 1, response: { body: encodeWriteTxnMarkersResponse(1, { markers }) } };
  };
  await assert.rejects(client.abortAdminTransaction(options), KafkaProtocolError);
  markers = [{ producerId: 9n, topics: [{ name: 'orders', partitions: [{ partitionIndex: 2, errorCode: 6 }] }] }];
  await assert.rejects(client.abortAdminTransaction(options),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 6);
  markers[0].topics[0].partitions[0].errorCode = 0;
  await client.abortAdminTransaction(options);
});
