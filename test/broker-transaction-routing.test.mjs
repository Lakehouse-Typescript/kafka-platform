import assert from 'node:assert/strict';
import test from 'node:test';
import { createKafkaBrokerServerRuntime } from '../dist/broker/server-runtime.js';
import { dispatchTransactionApiRequest } from '../dist/broker/transaction-api-handler.js';
import { KafkaBrokerError, KafkaProtocolError } from '../dist/errors.js';
import {
  decodeAddPartitionsToTxnRequest, decodeTxnOffsetCommitResponse, encodeAddPartitionsToTxnResponse,
  encodeTxnOffsetCommitRequest, txnOffsetCommitApiKey,
} from '../dist/protocol/transaction.js';

function fixture() {
  const calls = [];
  let leader = 2;
  let reply = () => {throw new Error('unexpected request');};
  const local = {
    addPartitions: async (...args) => {calls.push(['add', ...args]); return 0;},
    verifyPartitions: async (...args) => {calls.push(['verify', ...args]); return [47];},
  };
  const host = {
    nodeId: 1, interBrokerListenerName: 'PLAINTEXT',
    brokerListeners: [{ name: 'PLAINTEXT', advertisedHost: 'localhost', bindPort: 9092 }],
    brokers: [{ nodeId: 1, host: 'localhost', port: 9092 }, { nodeId: 2, host: 'remote', port: 9093 }],
    brokerServerForListener: () => undefined,
    logManager: {
      getBrokerRegistration: () => undefined,
      getTopicPartitionMetadata: () => leader === undefined ? [] : [{ partition: 0, leaderId: leader, leaderEpoch: 1 }],
    },
    transactionManager: local,
    forwardBrokerRequest: async (apiKey, version, body, broker) => {
      const request = decodeAddPartitionsToTxnRequest(version, body);
      calls.push([apiKey, version, request, broker]);
      return reply(version, request);
    },
  };
  return {
    runtime: createKafkaBrokerServerRuntime(host), calls, host, local,
    setLeader: (value) => {leader = value;},
    setReply: (value) => {reply = value;},
  };
}

function response(version, errorCode = 0, topLevelError = 0) {
  const topics = [{ name: 'orders', partitions: [{ partitionIndex: 0, errorCode }] }];
  return encodeAddPartitionsToTxnResponse(version,
    version >= 4 ? [{ transactionalId: 'txn', topics }] : topics, 0, topLevelError);
}

test('transaction partition routing handles local, remote and unavailable coordinators', async () => {
  const { runtime, calls, setLeader, local } = fixture();
  const ensure = (verify = false) => runtime.ensureTransactionPartition('txn', 9n, 2, 'orders', 0, verify);
  setLeader(undefined);
  assert.equal(await ensure(), 15);
  setLeader(-1);
  assert.equal(await ensure(), 15);
  setLeader(1);
  assert.equal(await ensure(), 0);
  assert.equal(await ensure(true), 47);
  assert.deepEqual(calls[0], ['add', 'txn', 9n, 2, [{ topic: 'orders', partition: 0 }]]);
  assert.equal(calls[1][0], 'verify');
  local.verifyPartitions = async () => [];
  assert.equal(await ensure(true), 15);
  setLeader(2);
  assert.equal(await runtime.ensureTransactionPartition('', 9n, 2, 'orders', 0), 42);
});

test('remote transaction partition requests negotiate versions and propagate errors', async () => {
  const { runtime, calls, setReply } = fixture();
  const ensure = (verify = false) => runtime.ensureTransactionPartition('txn', 9n, 2, 'orders', 0, verify);
  setReply((version) => response(version, 47));
  assert.equal(await ensure(true), 47);
  assert.equal(calls[0][1], 5);
  assert.equal(calls[0][2].transactions[0].verifyOnly, true);
  assert.equal(calls[0][3].nodeId, 2);
  setReply((version) => response(version, 0, 27));
  assert.equal(await ensure(), 27);

  setReply((version) => version >= 4 ? response(version, 0, 35) : response(version, 90));
  assert.equal(await ensure(), 90);
  assert.deepEqual(calls.slice(-3).map((entry) => entry[1]), [5, 4, 3]);
  assert.equal(await ensure(true), 0);
  assert.deepEqual(calls.slice(-2).map((entry) => entry[1]), [5, 4]);

  setReply((version) => {
    if (version === 5) {throw new KafkaBrokerError(35, 'unsupported');}
    return version === 4 ? encodeAddPartitionsToTxnResponse(4, []) : response(version);
  });
  assert.equal(await ensure(), 0);
  assert.equal(await ensure(true), 15);
  setReply((version) => version >= 4 ? Uint8Array.of(1) : response(version));
  assert.equal(await ensure(), 0);
  assert.equal(await ensure(true), 15);
  setReply(() => {throw new KafkaBrokerError(7, 'request failed');});
  assert.equal(await ensure(), 7);
  setReply(() => {throw new KafkaProtocolError('bad response');});
  assert.equal(await ensure(), 15);
  setReply(() => {throw new Error('connection failed');});
  assert.equal(await ensure(), 15);
});

test('transactional offset commits report registration failures alongside invalid partitions', async () => {
  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const registrations = [];
  const context = {
    errors: { unknownTopicOrPartition: 3, unknownTopicId: 100 },
    isAuthorized: () => true,
    requireLogManager: () => ({
      getTopicId: (name) => name === 'orders' ? topicId : undefined,
      getTopicName: (id) => id === topicId ? 'orders' : undefined,
      getTopicPartitionMetadata: () => [{ partition: 0 }, { partition: 1 }],
      getFeatureLevel: () => 2,
    }),
    requireGroupCoordinator: () => ({
      partitionForGroup: () => 4,
      commitTransactionalOffsets: () => {throw new Error('Unexpected offset commit');},
    }),
    requireTransactionManager: () => {throw new Error('Unexpected transaction manager');},
    ensureTransactionPartition: async (...args) => {registrations.push(args); return 15;},
  };
  for (const apiVersion of [5, 6]) {
    const body = encodeTxnOffsetCommitRequest(apiVersion, {
      transactionalId: 'txn', groupId: 'group', producerId: 9n, producerEpoch: 2,
      generationIdOrMemberEpoch: 1, memberId: 'member', groupInstanceId: null,
      topics: [{ ...(apiVersion === 6 ? { topicId } : { name: 'orders' }), partitions: [
        { partitionIndex: 0, committedOffset: 10n, committedLeaderEpoch: 0, committedMetadata: null },
        { partitionIndex: 8, committedOffset: 11n, committedLeaderEpoch: 0, committedMetadata: null },
        { partitionIndex: 1, committedOffset: 12n, committedLeaderEpoch: 0, committedMetadata: null },
      ] }],
    });
    const response = await dispatchTransactionApiRequest(context, { apiKey: txnOffsetCommitApiKey, apiVersion, body },
      new AbortController().signal, 'broker', 'localhost', { principal: 'User:test' });
    assert.deepEqual(decodeTxnOffsetCommitResponse(apiVersion, response).topics[0].partitions, [
      { partitionIndex: 0, errorCode: 15 }, { partitionIndex: 8, errorCode: 3 },
      { partitionIndex: 1, errorCode: 15 },
    ]);
  }
  assert.deepEqual(registrations, [
    ['txn', 9n, 2, '__consumer_offsets', 4], ['txn', 9n, 2, '__consumer_offsets', 4],
  ]);
});
