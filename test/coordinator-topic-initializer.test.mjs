import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaCoordinatorTopicInitializer } from '../dist/broker/coordinator-topic-initializer.js';
import { KafkaRaftPeerClient } from '../dist/raft/peer-client.js';
import { KafkaConnection } from '../dist/network/kafka-connection.js';
import { decodeCreateTopicsRequest, encodeCreateTopicsResponse } from '../dist/broker/protocol.js';
import { dispatchClassicGroupApiRequest } from '../dist/broker/classic-group-api-handler.js';
import { decodeFindCoordinatorResponse, encodeFindCoordinatorRequest, findCoordinatorApiKey } from '../dist/protocol/consumer.js';
import { coordinatorNotAvailable, topicAlreadyExists } from '../dist/protocol/error-codes.js';

function context(overrides = {}) {
  return {
    logManager: { getTopic: () => undefined, createTopicIfAbsent: async () => ({ committed: true }) },
    controller: { isLeader: true, hasCurrentMetadataLeader: true },
    tls: undefined,
    sasl: undefined,
    closing: false,
    offsetsPartitions: 7,
    offsetsReplicationFactor: 3,
    transactionPartitions: 5,
    defaultReplicationFactor: 2,
    ...overrides,
  };
}

test('coordinator topics use their configured layouts and share concurrent creation', async () => {
  const calls = [];
  let finish;
  const state = context({ logManager: {
    getTopic: () => undefined,
    async createTopicIfAbsent(...args) {
      calls.push(args);
      await new Promise((resolve) => { finish = resolve; });
      return { committed: true };
    },
  } });
  const initializer = new KafkaCoordinatorTopicInitializer(() => state);
  const first = initializer.request('group');
  assert.equal(initializer.request('group'), first);
  assert.deepEqual(calls[0].slice(0, 4), ['__consumer_offsets', 7, 10_000, 3]);
  finish();
  await first;

  const transaction = initializer.request('transaction');
  assert.deepEqual(calls[1].slice(0, 4), ['__transaction_state', 5, 10_000, 2]);
  finish();
  await transaction;

  const share = initializer.request('share');
  assert.deepEqual(calls[2].slice(0, 4), ['__share_group_state', 50, 10_000, 2]);
  assert.deepEqual(calls[2][5], new Map([['cleanup.policy', 'delete'], ['retention.ms', '-1']]));
  finish();
  await share;
});

test('coordinator initialization retries after an unavailable or uncommitted controller', async () => {
  let attempts = 0;
  const state = context({ logManager: {
    getTopic: () => undefined,
    async createTopicIfAbsent() {
      attempts += 1;
      return { committed: attempts > 1 };
    },
  } });
  const initializer = new KafkaCoordinatorTopicInitializer(() => state);
  state.closing = true;
  await initializer.request('group');
  state.closing = false;
  state.controller.hasCurrentMetadataLeader = false;
  await initializer.request('group');
  assert.equal(attempts, 0);
  state.controller.hasCurrentMetadataLeader = true;
  await initializer.request('group');
  await initializer.request('group');
  assert.equal(attempts, 2);
  state.logManager.getTopic = () => [];
  await initializer.request('group');
  assert.equal(attempts, 2);
});

test('followers forward initialization and retry a rejected or incomplete response', async (t) => {
  const calls = [];
  const responses = [
    { topics: [] },
    { topics: [{ name: '__consumer_offsets', errorCode: 41 }] },
    { topics: [{ name: '__consumer_offsets', errorCode: topicAlreadyExists }] },
  ];
  t.mock.method(KafkaRaftPeerClient.prototype, 'createTopics', async (topics, timeout) => {
    calls.push({ topics, timeout });
    return responses.shift();
  });
  const state = context({ controller: { isLeader: false } });
  const initializer = new KafkaCoordinatorTopicInitializer(() => state);
  await initializer.request('group');
  assert.equal(calls.length, 0);
  state.controller.leaderEndpoint = { name: 'CONTROLLER', host: '127.0.0.1', port: 1234 };
  for (let index = 0; index < 3; index += 1) {await initializer.request('group');}
  assert.equal(calls.length, 3);
  assert.deepEqual(calls[0], { topics: [{ name: '__consumer_offsets', numPartitions: 7, replicationFactor: 3 }],
    timeout: 10_000 });
});

test('coordinator lookup initializes only authorized, valid missing topics', async () => {
  const requested = [];
  const broker = { nodeId: 1, host: '127.0.0.1', port: 9092 };
  const unavailable = { errorCode: coordinatorNotAvailable, broker };
  const context = {
    errors: { coordinatorNotAvailable, clusterResourceName: 'kafka-cluster', clusterAuthorizationFailed: 31,
      groupAuthorizationFailed: 30, transactionalIdAuthorizationFailed: 53, invalidRequest: 42 },
    isAuthorized: (_principal, _host, _type, key) => key !== 'denied',
    requireGroupCoordinator: () => ({ findCoordinator: () => ({ broker }) }),
    findGroupCoordinator: (key) => key === 'ready' ? { errorCode: 0, broker } : unavailable,
    findTransactionCoordinator: () => unavailable,
    requireShareStateManager: () => ({ findCoordinator: () => unavailable }),
    brokerAddresses: () => [broker],
    requestCoordinatorTopic: (kind) => requested.push(kind),
  };
  async function lookup(keyType, keys) {
    const body = encodeFindCoordinatorRequest(6, { keyType, keys });
    const response = await dispatchClassicGroupApiRequest(context,
      { apiKey: findCoordinatorApiKey, apiVersion: 6, body },
      new AbortController().signal, '127.0.0.1', { principal: 'User:client' });
    return decodeFindCoordinatorResponse(6, response).coordinators;
  }
  const group = await lookup(0, ['missing', 'ready', 'denied']);
  assert.deepEqual(group.map(({ errorCode }) => errorCode), [15, 0, 30]);
  await lookup(1, ['transaction']);
  const topicId = Buffer.alloc(16, 1).toString('base64url');
  await lookup(2, [`group:${topicId}:0`, 'invalid']);
  assert.deepEqual(requested, ['group', 'transaction', 'share']);
});

test('controller topic creation uses the matching Kafka request headers', async (t) => {
  let request;
  t.mock.method(KafkaConnection.prototype, 'connect', async () => {});
  t.mock.method(KafkaConnection.prototype, 'close', () => {});
  t.mock.method(KafkaConnection.prototype, 'request', async (options) => {
    request = options;
    return { body: encodeCreateTopicsResponse(2, [{ name: '__consumer_offsets', errorCode: 0,
      errorMessage: null, numPartitions: 3, replicationFactor: 2 }], 0) };
  });
  const client = new KafkaRaftPeerClient({ endpoint: { name: 'CONTROLLER', host: 'localhost', port: 9093 } });
  const response = await client.createTopics([{ name: '__consumer_offsets', numPartitions: 3, replicationFactor: 2 }], 5000);
  assert.equal(response.topics[0].errorCode, 0);
  assert.deepEqual([request.apiKey, request.apiVersion, request.requestHeaderVersion, request.responseHeaderVersion],
    [19, 2, 1, 0]);
  const decoded = decodeCreateTopicsRequest(2, request.body);
  assert.equal(decoded.topics[0].name, '__consumer_offsets');
  assert.equal(decoded.timeoutMs, 5000);
});
