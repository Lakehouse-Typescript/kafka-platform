import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaShareConsumer } from '../dist/client/kafka-share-consumer.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import { fencedMemberEpoch, invalidShareSessionEpoch, shareSessionNotFound } from '../dist/protocol/error-codes.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';
import {
  decodeShareAcknowledgeRequest, decodeShareFetchRequest, encodeShareAcknowledgeResponse, encodeShareFetchResponse,
  shareAcknowledgeApiKey, shareFetchApiKey,
} from '../dist/protocol/share.js';

const topicId = 'AAAAAAAAAAAAAAAAAAAAAQ';
const broker = { nodeId: 1, host: 'localhost', port: 9092 };
const leader = { leaderId: 1, leaderEpoch: 2 };

function shareFixture(options = {}) {
  const state = { heartbeats: [], requests: [], fetchErrors: [], ackErrors: [], heartbeatErrors: [], ackPartitionError: 0 };
  const batch = encodeRecordBatch([{ key: 'id', value: 'one' }, { value: 'two' }], 1_000_000, { baseOffset: 0n });
  const client = {
    connectWithRole: async (role) => { state.role = role; },
    fetchMetadata: async () => state.metadata ?? { brokers: [broker], topics: [{ name: 'orders', topicId, errorCode: 0,
      partitions: [{ partitionIndex: 0, leaderId: 1, errorCode: 0 }] }] },
    shareGroupHeartbeat: async (request) => {
      state.heartbeats.push(request);
      return { throttleTimeMs: 0, errorCode: state.heartbeatErrors.shift() ?? 0, errorMessage: null,
        memberId: request.memberId, memberEpoch: request.memberEpoch + 1, heartbeatIntervalMs: 60_000,
        assignment: state.assignment ?? [{ topicId, partitions: [0] }] };
    },
    requestBrokerWithVersion: async (target, apiKey, versions, encode) => {
      const version = state.version ?? versions.maximum;
      const body = encode(version);
      if (apiKey === shareFetchApiKey) {
        const request = decodeShareFetchRequest(version, body);
        state.requests.push(['fetch', request]);
        if (state.fetchFailureBroker === target.nodeId) {
          state.fetchFailureBroker = undefined;
          throw new KafkaTransportError('fetch connection failed');
        }
        const partitionIndex = request.topics[0]?.partitions[0]?.partitionIndex ?? 0;
        const errorCode = request.maxRecords === 0 ? 0 : state.fetchErrors.shift() ?? 0;
        const responses = errorCode || request.maxRecords === 0 || state.empty ? [] : [{ topicId, partitions: [{
          partitionIndex, errorCode: 0, errorMessage: null, acknowledgeErrorCode: 0,
          acknowledgeErrorMessage: null, currentLeader: leader, records: batch,
          acquiredRecords: [{ firstOffset: 0n, lastOffset: 1n, deliveryCount: 2 }],
        }] }];
        state.editFetchResponse?.(responses, request, target);
        return { apiVersion: version, response: { body: encodeShareFetchResponse(version, {
          throttleTimeMs: 0, errorCode, errorMessage: null, acquisitionLockTimeoutMs: 30_000, responses, nodeEndpoints: [],
        }) } };
      }
      assert.equal(apiKey, shareAcknowledgeApiKey);
      const request = decodeShareAcknowledgeRequest(version, body);
      state.requests.push(['ack', request]);
      const errorCode = state.ackErrors.shift() ?? 0;
      const responses = errorCode || state.omitAck ? [] : request.topics.map(({ topicId: id, partitions }) => ({ topicId: id,
        partitions: partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: state.ackPartitionError,
          errorMessage: null, currentLeader: leader })) }));
      return { apiVersion: version, response: { body: encodeShareAcknowledgeResponse(version, {
        throttleTimeMs: 0, errorCode, errorMessage: null, acquisitionLockTimeoutMs: 30_000, responses, nodeEndpoints: [],
      }) } };
    },
  };
  return { consumer: new KafkaShareConsumer(client, { groupId: 'workers', acknowledgementMode: 'explicit', ...options }), state };
}

test('share fetch and acknowledgement sessions recover once after fencing', async (t) => {
  const { consumer, state } = shareFixture();
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  state.fetchErrors.push(shareSessionNotFound);
  const records = await consumer.poll({ maxWaitMs: 0 });
  assert.deepEqual(records.map(({ offset, deliveryCount }) => [offset, deliveryCount]), [[0n, 2], [1n, 2]]);
  assert.equal(consumer.acquisitionLockTimeoutMs(), 30_000);
  assert.equal(state.requests.filter(([kind]) => kind === 'fetch').length, 2);
  consumer.acknowledge(records[0], 'renew');
  consumer.acknowledge(records[1], 'renew');
  state.ackErrors.push(invalidShareSessionEpoch);
  await consumer.commitSync();
  const requests = state.requests.map(([kind, request]) => [kind, request.shareSessionEpoch]);
  assert.deepEqual(requests, [['fetch', 0], ['fetch', 0], ['ack', 1], ['fetch', 0], ['ack', 1]]);
  const renewed = await consumer.poll({ maxWaitMs: 0 });
  assert.deepEqual(renewed, records);
  for (const record of renewed) {consumer.acknowledge(record);}
  await consumer.commitAsync();
});

test('partition acknowledgement failures retain records for a later commit', async (t) => {
  const { consumer, state } = shareFixture();
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  const records = await consumer.poll({ maxWaitMs: 0 });
  for (const record of records) {consumer.acknowledge(record);}
  state.ackPartitionError = 5;
  await assert.rejects(consumer.commitSync(), (error) => error instanceof KafkaBrokerError && error.errorCode === 5);
  state.ackPartitionError = 0;
  await consumer.commitSync();
  assert.equal(state.requests.filter(([kind]) => kind === 'ack').length, 2);
});

test('a fenced member rejoins with a new identity and clears its old session', async (t) => {
  const { consumer, state } = shareFixture({ acknowledgementMode: 'implicit' });
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  await consumer.poll({ maxWaitMs: 0 });
  const original = state.heartbeats[0].memberId;
  state.heartbeatErrors.push(fencedMemberEpoch, 0);
  consumer.nextHeartbeatAt = 0;
  state.empty = true;
  await consumer.poll({ maxWaitMs: 0 });
  assert.equal(state.heartbeats.length, 3);
  assert.notEqual(state.heartbeats[2].memberId, original);
  assert.equal(state.heartbeats[2].memberEpoch, 0);
  assert.ok(state.requests.some(([kind, request]) => kind === 'ack' && request.shareSessionEpoch === -1));
});

test('share consumer rejects invalid operations, cancellation and unsupported renewal versions', async (t) => {
  for (const options of [{ groupId: '' }, { groupId: 'a\0b' }, { acknowledgementMode: 'bad' },
    { shareAcquireMode: 'bad' }, { maxRecords: 0 }, { maxWaitMs: -1 }]) {
    assert.throws(() => new KafkaShareConsumer({}, { groupId: 'g', ...options }), KafkaProtocolError);
  }
  const { consumer, state } = shareFixture();
  t.after(() => consumer.close());
  for (const topics of [[''], ['a', 'a'], ['a\0b']]) {assert.throws(() => consumer.subscribe(topics), KafkaProtocolError);}
  await assert.rejects(consumer.poll({ maxWaitMs: 0 }), /Subscribe/u);
  await consumer.subscribe(['orders']);
  const controller = new AbortController();
  controller.abort(new Error('cancelled'));
  await assert.rejects(consumer.poll({ signal: controller.signal }), /cancelled/u);
  const records = await consumer.poll({ maxWaitMs: 0 });
  assert.throws(() => consumer.acknowledge({ ...records[0] }), KafkaProtocolError);
  assert.throws(() => consumer.acknowledge('orders', -1, 0n), KafkaProtocolError);
  assert.throws(() => consumer.acknowledge(records[0], 'bad'), KafkaProtocolError);
  for (const record of records) {consumer.acknowledge(record, 'renew');}
  state.version = 1;
  await assert.rejects(consumer.commitSync(), /requires ShareAcknowledge v2/u);
  state.version = 2;
  await consumer.commitSync();
  await consumer.close();
  assert.throws(() => consumer.poll(), KafkaTransportError);
});

function twoBrokerFixture(options = {}) {
  const fixture = shareFixture(options);
  fixture.state.assignment = [{ topicId, partitions: [0, 1] }];
  fixture.state.metadata = {
    brokers: [broker, { nodeId: 2, host: 'localhost', port: 9093 }],
    topics: [{ name: 'orders', topicId, errorCode: 0, partitions: [
      { partitionIndex: 0, leaderId: 1, errorCode: 0 }, { partitionIndex: 1, leaderId: 2, errorCode: 0 },
    ] }],
  };
  return fixture;
}

test('record-limited share fetches rotate fairly across brokers', async (t) => {
  const { consumer, state } = twoBrokerFixture({ shareAcquireMode: 'record_limit', maxRecords: 2 });
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  for (const partition of [0, 1, 0, 1]) {
    const records = await consumer.poll({ maxWaitMs: 0 });
    assert.deepEqual(records.map((record) => record.partition), [partition, partition]);
    for (const record of records) {consumer.acknowledge('orders', partition, record.offset, 'accept');}
  }
  assert.deepEqual(state.requests.filter(([kind]) => kind === 'fetch')
    .map(([, request]) => request.topics[0].partitions[0].partitionIndex), [0, 1, 0, 1]);
  await consumer.commitSync();
});

test('share fetch retains records from healthy brokers when another broker fails', async (t) => {
  for (const failure of ['transport', 'partition', 'unknown-topic']) {
    const { consumer, state } = twoBrokerFixture();
    t.after(() => consumer.close());
    await consumer.subscribe(['orders']);
    if (failure === 'transport') {
      state.fetchFailureBroker = 2;
    } else {
      state.editFetchResponse = (responses, _request, target) => {
        if (target.nodeId !== 2 || responses.length === 0) {return;}
        if (failure === 'partition') {responses[0].partitions[0].errorCode = 5;}
        else {responses[0].topicId = 'AAAAAAAAAAAAAAAAAAAAAg';}
      };
    }
    let expectedError;
    if (failure === 'transport') {expectedError = /fetch connection failed/u;}
    else if (failure === 'partition') {expectedError = KafkaBrokerError;}
    else {expectedError = /unknown topic ID/u;}
    await assert.rejects(consumer.poll({ maxWaitMs: 0 }), expectedError);
    const fetchCount = state.requests.filter(([kind]) => kind === 'fetch').length;
    state.editFetchResponse = undefined;
    const buffered = await consumer.poll({ maxWaitMs: 0 });
    assert.deepEqual(buffered.map(({ partition, offset }) => [partition, offset]), [[0, 0n], [0, 1n]]);
    assert.equal(state.requests.filter(([kind]) => kind === 'fetch').length, fetchCount);
  }
});

test('share acknowledgements retry omitted responses and repeated session errors', async (t) => {
  const { consumer, state } = shareFixture();
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  const records = await consumer.poll({ maxWaitMs: 0 });
  for (const record of records) {consumer.acknowledge(record, 'release');}
  state.omitAck = true;
  await assert.rejects(consumer.commitSync(), /response omitted/u);
  state.omitAck = false;
  state.ackErrors.push(invalidShareSessionEpoch, shareSessionNotFound);
  await assert.rejects(consumer.commitSync(), KafkaBrokerError);
  await consumer.commitSync();
  assert.equal(state.requests.filter(([kind]) => kind === 'ack').length, 4);
});

test('share record iteration yields polled records and stops when closed', async () => {
  const { consumer } = shareFixture({ acknowledgementMode: 'implicit' });
  await consumer.subscribe(['orders']);
  const iterator = consumer.records({ maxWaitMs: 0 });
  assert.equal((await iterator.next()).value.offset, 0n);
  assert.equal((await iterator.next()).value.offset, 1n);
  await consumer.close();
  assert.equal((await iterator.next()).done, true);
});

test('unsubscribe closes sessions and clears membership even when session close fails', async (t) => {
  for (const errorCode of [shareSessionNotFound, 5]) {
    const { consumer, state } = shareFixture();
    t.after(() => consumer.close());
    await consumer.subscribe(['orders']);
    const records = await consumer.poll({ maxWaitMs: 0 });
    for (const record of records) { consumer.acknowledge(record, 'release'); }
    state.ackErrors.push(errorCode);
    if (errorCode === shareSessionNotFound) {
      await consumer.unsubscribe();
    } else {
      await assert.rejects(consumer.unsubscribe(), (error) => error instanceof KafkaBrokerError && error.errorCode === 5);
    }
    assert.deepEqual(consumer.subscription(), []);
    assert.deepEqual(consumer.getAssignment(), []);
    assert.equal(state.heartbeats.at(-1).memberEpoch, -1);
    assert.equal(state.requests.at(-1)[1].shareSessionEpoch, -1);
    await consumer.subscribe(['orders']);
    await consumer.poll({ maxWaitMs: 0 });
    assert.notEqual(state.heartbeats.at(-1).memberId, state.heartbeats[0].memberId);
  }
});

test('a queued subscription proceeds after a failed leave', async (t) => {
  const { consumer, state } = shareFixture();
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  await consumer.poll({ maxWaitMs: 0 });
  const heartbeat = consumer.client.shareGroupHeartbeat.bind(consumer.client);
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  consumer.client.shareGroupHeartbeat = async (request) => {
    if (request.memberEpoch !== -1) { return heartbeat(request); }
    await gate;
    return { errorCode: 29, errorMessage: 'Leave rejected' };
  };
  const leaving = consumer.unsubscribe();
  const rejected = assert.rejects(leaving, (error) => error instanceof KafkaBrokerError && error.errorCode === 29);
  const subscription = consumer.subscribe(['invoices']);
  try {
    assert.throws(() => consumer.poll(), /membership change/u);
    assert.throws(() => consumer.commitSync(), /membership change/u);
  } finally {
    release();
    await rejected;
    await subscription;
    consumer.client.shareGroupHeartbeat = heartbeat;
  }
  assert.deepEqual(consumer.subscription(), ['invoices']);
  assert.equal(state.heartbeats[0].memberId, state.heartbeats.at(-1).memberId);
});

test('share assignment reports missing topics, partitions and leaders', async (t) => {
  for (const [metadata, error] of [
    [{ brokers: [broker], topics: [] }, /did not include share topic ID/u],
    [{ brokers: [broker], topics: [{ name: 'orders', topicId, partitions: [] }] }, /no available leader/u],
    [{ brokers: [], topics: [{ name: 'orders', topicId, partitions: [{ partitionIndex: 0, leaderId: 1, errorCode: 0 }] }] },
      /no address for leader 1/u],
  ]) {
    const { consumer, state } = shareFixture();
    t.after(() => consumer.close());
    state.metadata = metadata;
    await consumer.subscribe(['orders']);
    await assert.rejects(consumer.poll({ maxWaitMs: 0 }), error);
  }
});

test('concurrent share commits share one operation and block new work', async (t) => {
  const { consumer, state } = shareFixture();
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  const records = await consumer.poll({ maxWaitMs: 0 });
  for (const record of records) {consumer.acknowledge('orders', 0, record.offset, 'accept');}
  assert.throws(() => consumer.acknowledge('orders', 0, 99n), /latest poll/u);
  const request = consumer.client.requestBrokerWithVersion;
  let release;
  const gate = new Promise((resolve) => {release = resolve;});
  consumer.client.requestBrokerWithVersion = async (...args) => {
    if (args[1] === shareAcknowledgeApiKey) {await gate;}
    return request(...args);
  };
  const first = consumer.commitSync();
  const second = consumer.commitAsync();
  try {
    assert.equal(first, second);
    assert.throws(() => consumer.poll(), /acknowledgement commit/u);
    assert.throws(() => consumer.subscribe(['other']), /active Kafka share consumer work/u);
  } finally {
    release();
    await first;
    consumer.client.requestBrokerWithVersion = request;
  }
  assert.equal(state.requests.filter(([kind]) => kind === 'ack').length, 1);
});

test('share assignments sort partitions and close sessions for removed brokers', async (t) => {
  const { consumer, state } = shareFixture({ acknowledgementMode: 'implicit' });
  t.after(() => consumer.close());
  const otherId = 'AAAAAAAAAAAAAAAAAAAAAg';
  state.assignment = [{ topicId: otherId, partitions: [0] }, { topicId, partitions: [1, 0] }];
  state.metadata = { brokers: [broker], topics: [
    { name: 'orders', topicId, errorCode: 0, partitions: [0, 1].map((partitionIndex) => ({ partitionIndex, leaderId: 1, errorCode: 0 })) },
    { name: 'accounts', topicId: otherId, errorCode: 0, partitions: [{ partitionIndex: 0, leaderId: 1, errorCode: 0 }] },
  ] };
  state.empty = true;
  await consumer.subscribe(['orders', 'accounts']);
  assert.deepEqual(await consumer.poll({ maxWaitMs: 0 }), []);
  const fetch = state.requests.find(([kind]) => kind === 'fetch')[1];
  assert.deepEqual(fetch.topics.map(({ topicId: id, partitions }) => [id, partitions.map(({ partitionIndex }) => partitionIndex)]),
    [[otherId, [0]], [topicId, [0, 1]]]);
  state.assignment = [];
  state.ackErrors.push(shareSessionNotFound);
  consumer.nextHeartbeatAt = 0;
  assert.deepEqual(await consumer.poll({ maxWaitMs: 0 }), []);
  assert.equal(consumer.sessions.size, 0);
  assert.equal(state.requests.at(-1)[1].shareSessionEpoch, -1);
});
