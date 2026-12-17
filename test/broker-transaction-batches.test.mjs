import assert from 'node:assert/strict';
import test from 'node:test';
import { dispatchTransactionApiRequest } from '../dist/broker/transaction-api-handler.js';
import { decodeAddPartitionsToTxnResponse, encodeAddPartitionsToTxnRequest } from '../dist/protocol/transaction.js';
import { invalidTransactionState, operationNotAttempted, transactionAbortable } from '../dist/protocol/error-codes.js';

test('batched transaction registration and verification report per-partition results', async () => {
  const calls = [];
  const manager = {
    async verifyPartitions(...args) {calls.push(['verify', ...args]); return [0, 47];},
    async addPartitions(...args) {calls.push(['add', ...args]); return args[0] === 'failed' ? 47 : 0;},
  };
  const context = {
    errors: { clusterResourceName: 'cluster', unknownTopicOrPartition: 3 },
    isAuthorized: () => true,
    requireLogManager: () => ({ getTopicPartitionMetadata: (name) => name === 'orders' ? [{}, {}] : [] }),
    requireTransactionManager: () => manager,
  };
  const transaction = (transactionalId, verifyOnly, topics) => ({
    transactionalId, verifyOnly, producerId: 9n, producerEpoch: 2, topics,
  });
  const topics = [{ name: 'orders', partitions: [0, 1] }];
  const transactions = [
    transaction('verify', true, topics),
    transaction('added', false, topics),
    transaction('failed', false, topics),
    transaction('missing', false, [...topics, { name: 'missing', partitions: [0] }]),
  ];
  for (const version of [4, 5]) {
    calls.length = 0;
    const response = await dispatchTransactionApiRequest(context, {
      apiKey: 24, apiVersion: version, body: encodeAddPartitionsToTxnRequest(version, { transactions }),
    }, new AbortController().signal, 'broker', 'localhost', { principal: 'test' });
    const decoded = decodeAddPartitionsToTxnResponse(version, response);
    assert.equal(decoded.errorCode, 0);
    assert.deepEqual(decoded.transactions.map(({ topics }) => topics.flatMap(({ partitions }) =>
      partitions.map(({ errorCode }) => errorCode))), [
      [0, 47], [0, 0], [47, 47], [operationNotAttempted, operationNotAttempted, 3],
    ]);
    assert.deepEqual(calls.map(([kind, id]) => [kind, id]), [['verify', 'verify'], ['add', 'added'], ['add', 'failed']]);
    assert.equal(calls[0].at(-1), version === 5 ? transactionAbortable : invalidTransactionState);
  }
});
