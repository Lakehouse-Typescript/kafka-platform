import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaPreparedTxnState } from '../dist/client/prepared-txn-state.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import { decodeFindCoordinatorRequestV1, encodeFindCoordinatorResponseV1 } from '../dist/protocol/consumer.js';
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

test('transaction initialization and termination report broker failures without changing identity', async (t) => {
  const unconfigured = new KafkaClient({ brokers: ['broker:9092'] });
  t.after(() => unconfigured.disconnect());
  await assert.rejects(unconfigured.initTransactions(), /Configure transactionalId/u);
  await assert.rejects(unconfigured.findTransactionCoordinator(), /Configure transactionalId/u);

  const client = transactionClient(t);
  await assert.rejects(client.forceTerminateTransaction(''), /must not be empty/u);
  let errorCode = 29;
  const requests = [];
  client.requestTransactionCoordinator = async (id, apiKey, _versions, encode) => {
    assert.equal(apiKey, 22);
    const request = decodeInitProducerIdRequest(6, encode(6));
    requests.push([id, request.transactionalId]);
    return { apiVersion: 6, response: { body: encodeInitProducerIdResponse(6, {
      throttleTimeMs: 0, errorCode, producerId: -1n, producerEpoch: -1,
    }) } };
  };
  for (const code of [29, 9999]) {
    errorCode = code;
    await assert.rejects(client.initTransactions(), (error) =>
      error instanceof KafkaBrokerError && error.errorCode === code);
    await assert.rejects(client.forceTerminateTransaction('other-txn'), (error) =>
      error instanceof KafkaBrokerError && error.errorCode === code);
    assert.equal(client.producerId, undefined);
  }
  assert.deepEqual(requests, [
    ['orders-txn', 'orders-txn'], ['other-txn', 'other-txn'],
    ['orders-txn', 'orders-txn'], ['other-txn', 'other-txn'],
  ]);
});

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

test('transaction initialization refreshes stale routes and retries transient coordinator failures', async (t) => {
  const client = transactionClient(t);
  const brokers = [1, 2, 3].map((nodeId) => ({ nodeId, host: `broker-${nodeId}`, port: 9092 }));
  const lookups = [];
  client.requestBootstrapBroker = async (apiKey, _versions, body) => {
    assert.equal(apiKey, 10);
    const request = decodeFindCoordinatorRequestV1(body);
    assert.equal(request.key, 'orders-txn');
    lookups.push(request.key);
    const index = lookups.length - 2;
    return { body: encodeFindCoordinatorResponseV1(index < 0 ? 15 : 0, brokers[Math.max(0, index)]) };
  };
  const attempts = [];
  client.requestBrokerWithVersion = async (broker, apiKey, _versions, encode) => {
    assert.equal(apiKey, 22);
    const request = decodeInitProducerIdRequest(6, encode(6));
    assert.equal(request.transactionalId, 'orders-txn');
    attempts.push(broker.nodeId);
    if (attempts.length === 1) {throw new KafkaTransportError('connection lost');}
    let errorCode = 0;
    if (attempts.length === 2) {errorCode = 16;}
    if (attempts.length === 3) {errorCode = 51;}
    return { apiVersion: 6, response: { body: encodeInitProducerIdResponse(6, {
      throttleTimeMs: 0, errorCode, producerId: errorCode ? -1n : 9n, producerEpoch: errorCode ? -1 : 3,
    }) } };
  };
  const retries = [];
  client.waitForCoordinatorRetry = async (attempt) => {
    retries.push(attempt);
    assert.ok(attempt < 4, 'retry limit exceeded');
  };
  await client.initTransactions();
  assert.deepEqual(attempts, [1, 2, 3, 3]);
  assert.equal(lookups.length, 4);
  assert.deepEqual(retries, [0, 1, 2, 3]);
  assert.equal(client.producerId, 9n);
  assert.equal(client.producerEpoch, 3);
  assert.deepEqual(client.transactionCoordinator, brokers[2]);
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

test('sends are rejected while a transaction is preparing or prepared', async (t) => {
  const client = transactionClient(t);
  coordinator(client);
  await client.initTransactions();
  client.beginTransaction();
  let release;
  const barrier = new Promise((resolve) => {release = resolve;});
  client.flush = () => barrier;
  const preparing = client.prepareTransaction();
  try {
    await assert.rejects(client.send({ topic: 'orders', messages: [{ value: 'early' }] }), /being prepared/u);
  } finally {
    release();
  }
  const token = await preparing;
  await assert.rejects(client.send({ topic: 'orders', messages: [{ value: 'late' }] }), /prepared Kafka transaction/u);
  await client.completeTransaction(token);
  assert.equal(client.transactionActive, false);
});

test('offset commits and sends reject while a transaction changes state', async (t) => {
  const client = transactionClient(t);
  coordinator(client);
  await client.initTransactions();
  client.beginTransaction();
  const offsets = [{ topic: 'orders', partition: 0, offset: 1n }];
  const send = () => client.send({ topic: 'orders', messages: [{ value: 'order' }] });

  let releasePrepare;
  client.flush = () => new Promise((resolve) => {releasePrepare = resolve;});
  const preparing = client.prepareTransaction();
  try {
    assert.throws(() => client.sendOffsetsToTransaction('group', offsets), /being prepared/u);
  } finally {
    releasePrepare();
  }
  const token = await preparing;
  assert.throws(() => client.sendOffsetsToTransaction('group', offsets), /prepared Kafka transaction/u);

  let releaseComplete;
  client.flush = () => new Promise((resolve) => {releaseComplete = resolve;});
  const completing = client.completeTransaction(token);
  try {
    assert.throws(() => client.sendOffsetsToTransaction('group', offsets), /being completed/u);
    await assert.rejects(send(), /being completed/u);
    await assert.rejects(client.abortTransaction(), /operation to finish/u);
  } finally {
    releaseComplete();
  }
  await completing;
});

test('transaction preparation and completion wait for an in-flight commit', async (t) => {
  const client = transactionClient(t);
  coordinator(client);
  await client.initTransactions();
  client.beginTransaction();

  let release;
  client.flush = () => new Promise((resolve) => {release = resolve;});
  const committing = client.commitTransaction();
  try {
    await assert.rejects(client.prepareTransaction(), /being completed/u);
    await assert.rejects(client.completeTransaction('9:3'), /being completed/u);
    await assert.rejects(client.abortTransaction(), /operation to finish/u);
    assert.equal(client.transactionActive, true);
  } finally {
    release();
  }
  await committing;
  assert.equal(client.transactionActive, false);
  assert.equal(client.transactionEnding, false);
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

test('finishing a legacy transaction upgrades the producer epoch for the next transaction', async (t) => {
  for (const hasOperations of [false, true]) {
    const client = transactionClient(t);
    client.producerId = 7n;
    client.producerEpoch = 2;
    client.producerSequences.set('orders-0', 5);
    client.beginTransaction();
    client.transactionHasOperations = hasOperations;
    client.finalizedFeatures = [{ name: 'transaction.version', maxVersionLevel: 2 }];
    const requests = [];
    client.requestTransactionCoordinator = async (_id, apiKey, versions, encode) => {
      if (apiKey === 26) {
        assert.equal(versions.maximum, 4);
        requests.push(['end', decodeEndTxnRequest(4, encode(4))]);
        return { apiVersion: 4, response: { body: encodeEndTxnResponse(4, 0) } };
      }
      assert.equal(apiKey, 22);
      const request = decodeInitProducerIdRequest(6, encode(6));
      requests.push(['bump', request]);
      return { apiVersion: 6, response: { body: encodeInitProducerIdResponse(6, {
        throttleTimeMs: 0, errorCode: 0, producerId: 7n, producerEpoch: 3,
      }) } };
    };
    await client.commitTransaction();
    assert.deepEqual(requests.map(([kind]) => kind), hasOperations ? ['end', 'bump'] : ['bump']);
    assert.equal(requests.at(-1)[1].producerId, 7n);
    assert.equal(requests.at(-1)[1].producerEpoch, 2);
    assert.equal(client.producerEpoch, 3);
    assert.equal(client.producerSequences.size, 0);
    assert.equal(client.transactionV2Enabled, true);
    assert.equal(client.transactionActive, false);
    client.beginTransaction();
    assert.equal(client.transactionV2ForCurrentTransaction, true);
  }
});

test('a transaction version downgrade requires an abort before another transaction', async (t) => {
  const client = transactionClient(t);
  client.producerId = 7n;
  client.producerEpoch = 2;
  client.finalizedFeatures = [{ name: 'transaction.version', maxVersionLevel: 2 }];
  client.transactionV2Enabled = true;
  client.beginTransaction();
  client.transactionHasOperations = true;
  client.finalizedFeatures = [];
  const requests = [];
  client.requestTransactionCoordinator = async (_id, apiKey, _versions, encode) => {
    assert.equal(apiKey, 26);
    requests.push(decodeEndTxnRequest(5, encode(5)));
    return { apiVersion: 5, response: { body: encodeEndTxnResponse(5, 0, 0, 7n, 3) } };
  };
  await assert.rejects(client.commitTransaction(), /downgraded during an active transaction/u);
  assert.equal(requests.length, 0);
  await client.abortTransaction();
  assert.equal(requests[0].committed, false);
  assert.equal(client.transactionActive, false);
  assert.equal(client.transactionFailure, undefined);
  assert.equal(client.transactionV2Enabled, false);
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
  for (const [partitions, errorCode] of [
    [[], 3],
    [[{ partitionIndex: 2, errorCode: 6, leaderId: 1 }], 6],
    [[{ partitionIndex: 2, errorCode: 0, leaderId: -1 }], 5],
  ]) {
    metadata = { ...metadata, topics: [{ name: 'orders', errorCode: 0, partitions }] };
    await assert.rejects(client.abortAdminTransaction(options),
      (error) => error instanceof KafkaBrokerError && error.errorCode === errorCode);
  }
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
  client.requestToBrokerWithVersion = async () => ({ apiVersion: 1, response: undefined });
  await assert.rejects(client.abortAdminTransaction(options), /did not return a WriteTxnMarkers response/u);
});

test('a reset producer identity prevents commit while abort uses the original identity', async (t) => {
  const client = transactionClient(t);
  const requests = coordinator(client);
  await client.initTransactions();
  client.beginTransaction();
  client.transactionHasOperations = true;
  client.producerId = undefined;
  client.producerEpoch = -1;
  await assert.rejects(client.commitTransaction(), /producer identity was reset/u);
  assert.equal(client.transactionActive, true);
  await client.abortTransaction();
  assert.deepEqual(requests[1].request, {
    transactionalId: 'orders-txn', producerId: 9n, producerEpoch: 3, committed: false,
  });
  assert.equal(client.transactionActive, false);
});

test('transaction completion initializes a missing producer identity before ending', async (t) => {
  const client = transactionClient(t);
  const requests = coordinator(client);
  client.beginTransaction();
  client.transactionHasOperations = true;
  await client.abortTransaction();
  assert.equal(requests.length, 2);
  assert.equal(requests[0].apiKey, 22);
  assert.deepEqual(requests[1].request, {
    transactionalId: 'orders-txn', producerId: 9n, producerEpoch: 3, committed: false,
  });
});
