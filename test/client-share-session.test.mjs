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
  const state = { heartbeats: [], requests: [], fetchErrors: [], openErrors: [], ackErrors: [], heartbeatErrors: [], ackPartitionError: 0 };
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
        const errorCode = request.maxRecords === 0 ? state.openErrors.shift() ?? 0 : state.fetchErrors.shift() ?? 0;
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
  const iterator = consumer[Symbol.asyncIterator]();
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

test('queued unsubscribe cancels an active poll and leaves the group once', async (t) => {
  const { consumer, state } = shareFixture();
  t.after(() => consumer.close());
  const telemetryCalls = [];
  consumer.client.telemetry = { async clientInstanceId(timeout) {telemetryCalls.push(timeout); return 'instance';} };
  assert.equal(await consumer.clientInstanceId(123), 'instance');
  assert.deepEqual(telemetryCalls, [123]);
  await consumer.subscribe(['orders']);

  const fetchMetadata = consumer.client.fetchMetadata;
  const started = Promise.withResolvers();
  const gate = Promise.withResolvers();
  consumer.client.fetchMetadata = async (...args) => {
    started.resolve();
    await gate.promise;
    return fetchMetadata(...args);
  };
  const polling = consumer.poll({ maxWaitMs: 0 });
  const cancelled = assert.rejects(polling, { name: 'AbortError' });
  await started.promise;
  try {
    assert.throws(() => consumer.commitSync(), /active Kafka share consumer poll/u);
    const leaving = consumer.subscribe([]);
    const queuedLeave = consumer.unsubscribe();
    gate.resolve();
    await Promise.all([cancelled, leaving, queuedLeave]);
    assert.deepEqual(consumer.subscription(), []);
    assert.equal(state.heartbeats.filter(({ memberEpoch }) => memberEpoch === -1).length, 1);
  } finally {
    gate.resolve();
    consumer.client.fetchMetadata = fetchMetadata;
  }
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
  state.assignment = [{ topicId: otherId, partitions: [0] }, { topicId, partitions: [2, 1, 0] }];
  state.metadata = { brokers: [broker], topics: [
    { name: 'orders', topicId, errorCode: 0, partitions: [0, 1, 2].map((partitionIndex) => ({ partitionIndex, leaderId: 1, errorCode: 0 })) },
    { name: 'accounts', topicId: otherId, errorCode: 0, partitions: [{ partitionIndex: 0, leaderId: 1, errorCode: 0 }] },
  ] };
  state.empty = true;
  await consumer.subscribe(['orders', 'accounts']);
  assert.deepEqual(await consumer.poll({ maxWaitMs: 0 }), []);
  const fetch = state.requests.find(([kind]) => kind === 'fetch')[1];
  assert.deepEqual(fetch.topics.map(({ topicId: id, partitions }) => [id, partitions.map(({ partitionIndex }) => partitionIndex)]),
    [[otherId, [0]], [topicId, [0, 1, 2]]]);
  state.assignment = [{ topicId, partitions: [0] }];
  consumer.nextHeartbeatAt = 0;
  assert.deepEqual(await consumer.poll({ maxWaitMs: 0 }), []);
  const incremental = state.requests.filter(([kind]) => kind === 'fetch').at(-1)[1];
  assert.deepEqual(incremental.forgottenTopicsData, [
    { topicId: otherId, partitions: [0] }, { topicId, partitions: [1, 2] },
  ]);
  state.assignment = [];
  state.ackErrors.push(shareSessionNotFound);
  consumer.nextHeartbeatAt = 0;
  assert.deepEqual(await consumer.poll({ maxWaitMs: 0 }), []);
  assert.equal(consumer.sessions.size, 0);
  assert.equal(state.requests.at(-1)[1].shareSessionEpoch, -1);
});

test('share acknowledgements group multiple topics and partitions on one broker', async (t) => {
  const { consumer, state } = shareFixture();
  t.after(() => consumer.close());
  const otherId = 'AAAAAAAAAAAAAAAAAAAAAg';
  state.assignment = [{ topicId, partitions: [0, 1] }, { topicId: otherId, partitions: [0] }];
  state.metadata = { brokers: [broker], topics: [
    { name: 'orders', topicId, errorCode: 0, partitions: [0, 1].map((partitionIndex) => ({ partitionIndex, leaderId: 1, errorCode: 0 })) },
    { name: 'accounts', topicId: otherId, errorCode: 0, partitions: [{ partitionIndex: 0, leaderId: 1, errorCode: 0 }] },
  ] };
  state.editFetchResponse = (responses, request) => {
    const template = responses[0]?.partitions[0];
    if (template) {
      responses.splice(0, responses.length, ...request.topics.map(({ topicId: id, partitions }) => ({
        topicId: id, partitions: partitions.map(({ partitionIndex }) => ({ ...template, partitionIndex })),
      })));
    }
  };
  await consumer.subscribe(['orders', 'accounts']);
  const records = await consumer.poll({ maxWaitMs: 0 });
  assert.equal(records.length, 6);
  for (const record of [...records].reverse()) {
    consumer.acknowledge(record, record.offset === 0n ? 'accept' : 'release');
  }
  await consumer.commitSync();
  const request = state.requests.find(([kind]) => kind === 'ack')[1];
  const batch = [{ firstOffset: 0n, lastOffset: 1n, acknowledgeTypes: [1, 2] }];
  const byTopic = new Map(request.topics.map(({ topicId: id, partitions }) => [id,
    new Map(partitions.map(({ partitionIndex, acknowledgementBatches }) => [partitionIndex, acknowledgementBatches]))]));
  assert.deepEqual(byTopic, new Map([[topicId, new Map([[0, batch], [1, batch]])], [otherId, new Map([[0, batch]])]]));
});

test('a subscription changed during a heartbeat is reported on the next heartbeat', async (t) => {
  const { consumer, state } = shareFixture({ acknowledgementMode: 'implicit' });
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  await consumer.poll({ maxWaitMs: 0 });
  const heartbeat = consumer.client.shareGroupHeartbeat;
  const started = Promise.withResolvers();
  const gate = Promise.withResolvers();
  let delayed = true;
  consumer.client.shareGroupHeartbeat = async (request) => {
    if (delayed) {
      delayed = false;
      started.resolve();
      await gate.promise;
    }
    return heartbeat(request);
  };
  const inFlight = consumer.queueHeartbeat();
  await started.promise;
  try {
    await consumer.subscribe(['invoices']);
    const ensuring = consumer.ensureHeartbeat();
    gate.resolve();
    await Promise.all([inFlight, ensuring]);
    assert.deepEqual(state.heartbeats.at(-1).subscribedTopicNames, ['invoices']);
  } finally {
    gate.resolve();
    consumer.client.shareGroupHeartbeat = heartbeat;
  }
});

test('close waits for an in-flight acknowledgement commit', async () => {
  const { consumer, state } = shareFixture();
  await consumer.subscribe(['orders']);
  const records = await consumer.poll({ maxWaitMs: 0 });
  for (const record of records) {consumer.acknowledge(record);}
  const request = consumer.client.requestBrokerWithVersion;
  const started = Promise.withResolvers();
  const gate = Promise.withResolvers();
  consumer.client.requestBrokerWithVersion = async (...args) => {
    if (args[1] === shareAcknowledgeApiKey && state.requests.every(([kind]) => kind !== 'ack')) {
      started.resolve();
      await gate.promise;
    }
    return request(...args);
  };
  const commit = consumer.commitSync();
  await started.promise;
  let closed = false;
  const closing = consumer.close().then(() => {closed = true;});
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(closed, false);
  } finally {
    gate.resolve();
    await Promise.all([commit, closing]);
  }
  assert.equal(state.heartbeats.at(-1).memberEpoch, -1);
  assert.equal(state.requests.at(-1)[1].shareSessionEpoch, -1);
});

test('close preserves the session error while still leaving the share group', async () => {
  const { consumer, state } = shareFixture({ acknowledgementMode: 'implicit' });
  await consumer.subscribe(['orders']);
  await consumer.poll({ maxWaitMs: 0 });
  state.ackErrors.push(5);
  state.heartbeatErrors.push(29);
  await assert.rejects(consumer.close(), (error) => error instanceof KafkaBrokerError && error.errorCode === 5);
  assert.equal(state.heartbeats.at(-1).memberEpoch, -1);
  assert.deepEqual(consumer.getAssignment(), []);
  await consumer.close();
});

test('close handles final acknowledgement errors, expired sessions and renewal versions', async () => {
  for (const scenario of ['partition-error', 'expired', 'renewal']) {
    const { consumer, state } = shareFixture({ shareAcquireMode: 'record_limit' });
    await consumer.subscribe(['orders']);
    const records = await consumer.poll({ maxWaitMs: 0 });
    for (const record of records) {consumer.acknowledge(record, scenario === 'renewal' ? 'renew' : 'accept');}
    if (scenario === 'partition-error') {state.ackPartitionError = 5;}
    if (scenario === 'expired') {state.ackErrors.push(shareSessionNotFound);}
    if (scenario === 'renewal') {state.version = 1;}
    if (scenario === 'expired') {
      await consumer.close();
    } else {
      await assert.rejects(consumer.close(), scenario === 'renewal' ? /requires ShareAcknowledge v2/u
        : (cause) => cause instanceof KafkaBrokerError && cause.errorCode === 5);
    }
    assert.equal(state.heartbeats.at(-1).memberEpoch, -1);
    assert.deepEqual(consumer.getAssignment(), []);
    await consumer.close();
  }
});

test('explicit share consumers require acknowledgements before the next poll', async (t) => {
  const { consumer, state } = shareFixture();
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  const records = await consumer.poll({ maxWaitMs: 0 });
  consumer.acknowledge(records[0]);
  assert.throws(() => consumer.poll({ maxWaitMs: 0 }), /Acknowledge every record/u);
  assert.equal(state.requests.filter(([kind]) => kind === 'fetch').length, 1);
  consumer.acknowledge(records[1], 'release');
  const next = await consumer.poll({ maxWaitMs: 0 });
  assert.equal(next.length, 2);
  assert.ok(state.requests.some(([kind]) => kind === 'ack'));
  for (const record of next) {consumer.acknowledge(record);}
});

test('share fetch surfaces partition acknowledgement errors and keeps the session usable', async (t) => {
  const { consumer, state } = shareFixture({ acknowledgementMode: 'implicit' });
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  state.editFetchResponse = (responses) => {
    if (responses.length) {
      responses[0].partitions[0].acknowledgeErrorCode = 121;
      responses[0].partitions[0].acknowledgeErrorMessage = 'lock expired';
    }
  };
  await assert.rejects(consumer.poll({ maxWaitMs: 0 }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 121);
  state.editFetchResponse = undefined;
  const records = await consumer.poll({ maxWaitMs: 0 });
  assert.deepEqual(records.map(({ offset }) => offset), [0n, 1n]);
  assert.throws(() => consumer.sessionFor(999), /no broker address/u);
});

test('share consumer retries after broker failures during fetch, acknowledgement and session opening', async (t) => {
  const { consumer, state } = shareFixture();
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  const isBrokerFailure = (error) => error instanceof KafkaBrokerError && error.errorCode === 5;

  state.fetchErrors.push(5);
  await assert.rejects(consumer.poll({ maxWaitMs: 0 }), isBrokerFailure);
  const records = await consumer.poll({ maxWaitMs: 0 });
  for (const record of records) {consumer.acknowledge(record);}

  state.ackErrors.push(5);
  await assert.rejects(consumer.commitSync(), isBrokerFailure);
  state.ackErrors.push(invalidShareSessionEpoch);
  state.openErrors.push(5);
  await assert.rejects(consumer.commitSync(), isBrokerFailure);
  await consumer.commitSync();
  assert.equal(state.openErrors.length, 0);
});

for (const acknowledgementMode of ['implicit', 'explicit']) {
  test(`share iteration commits only yielded records in ${acknowledgementMode} mode`, async (t) => {
    const { consumer, state } = shareFixture({ acknowledgementMode });
    t.after(() => consumer.close());
    await consumer.subscribe(['orders']);
    const iterator = consumer.records({ maxWaitMs: 0 });
    const first = (await iterator.next()).value;
    assert.equal(first.offset, 0n);
    if (acknowledgementMode === 'explicit') {
      assert.throws(() => consumer.acknowledge('orders', 0, 1n), /latest poll/u);
      consumer.acknowledge(first);
    }
    await consumer.commitSync();
    const request = state.requests.find(([kind]) => kind === 'ack')[1];
    assert.deepEqual(request.topics[0].partitions[0].acknowledgementBatches,
      [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [1] }]);
    await iterator.return();
    state.empty = true;
    const remaining = await consumer.poll({ maxWaitMs: 0 });
    assert.deepEqual(remaining.map(({ offset }) => offset), [1n]);
    assert.equal(state.requests.filter(([kind]) => kind === 'fetch').length, 1);
    if (acknowledgementMode === 'explicit') {consumer.acknowledge(remaining[0]);}
    await consumer.commitAsync();
  });
}

test('share iterators drain one acquisition across commits and stop on close', async () => {
  const { consumer, state } = shareFixture();
  try {
    await consumer.subscribe(['orders']);
    const iterator = consumer[Symbol.asyncIterator]();
    const first = (await iterator.next()).value;
    consumer.acknowledge(first);
    await consumer.commitAsync();
    const second = (await iterator.next()).value;
    assert.equal(second.offset, 1n);
    consumer.acknowledge(second);
    assert.equal(state.requests.filter(([kind]) => kind === 'fetch').length, 1);
    const nextBatch = consumer.records();
    assert.equal((await nextBatch.next()).value.offset, 0n);
    await consumer.close();
    assert.equal((await nextBatch.next()).done, true);
  } finally {
    await consumer.close();
  }
});
