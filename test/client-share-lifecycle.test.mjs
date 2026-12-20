import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { KafkaShareConsumer } from '../dist/client/kafka-share-consumer.js';
import { KafkaBrokerError, KafkaTransportError } from '../dist/errors.js';
import { fencedMemberEpoch } from '../dist/protocol/error-codes.js';

const topicId = 'AAAAAAAAAAAAAAAAAAAAAQ';

function fixture(options = {}) {
  const requests = [];
  const state = { errors: [], assignment: [], interval: 60_000 };
  const client = {
    connectWithRole: async () => {},
    fetchMetadata: async () => ({ brokers: [], topics: [{ name: 'orders', topicId, errorCode: 0, partitions: [] }] }),
    shareGroupHeartbeat: async (request) => {
      requests.push(request);
      if (request.memberEpoch === -1) {state.onLeave?.();}
      return {
        errorCode: state.errors.shift() ?? 0, errorMessage: null, memberId: request.memberId,
        memberEpoch: request.memberEpoch + 1, heartbeatIntervalMs: state.interval, assignment: state.assignment,
      };
    },
  };
  return { consumer: new KafkaShareConsumer(client, { groupId: 'workers', ...options }), requests, state };
}

test('share polls and record iteration cancel while waiting for an assignment', async (t) => {
  const { consumer } = fixture();
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  const controller = new AbortController();
  const iterator = consumer.records({ maxWaitMs: 5_000, signal: controller.signal });
  const next = iterator.next();
  await delay(10);
  assert.throws(() => consumer.poll(), KafkaTransportError);
  controller.abort(new Error('stop polling'));
  await assert.rejects(next, /stop polling/u);
  assert.deepEqual(await consumer.poll({ maxWaitMs: 0 }), []);
});

test('closing a share consumer ends an active record iterator', async () => {
  const { consumer } = fixture();
  const metadata = consumer.client.fetchMetadata;
  const started = Promise.withResolvers();
  consumer.client.fetchMetadata = async (...args) => {
    started.resolve();
    return metadata(...args);
  };
  try {
    await consumer.subscribe(['orders']);
    const iterator = consumer.records({ maxWaitMs: 5_000 });
    const next = iterator.next();
    await started.promise;
    await consumer.close();
    assert.deepEqual(await next, { value: undefined, done: true });
  } finally {
    await consumer.close();
  }
});

test('share polls return after the assignment wait expires', async (t) => {
  const { consumer } = fixture();
  t.after(() => consumer.close());
  const metadata = t.mock.method(consumer.client, 'fetchMetadata');
  await consumer.subscribe(['orders']);
  assert.deepEqual(await consumer.poll({ maxWaitMs: 100 }), []);
  assert.ok(metadata.mock.callCount() >= 2);
});

test('share consumers leave after the poll interval and rejoin on the next poll', async (t) => {
  const { consumer, requests, state } = fixture({ maxPollIntervalMs: 15 });
  t.after(() => consumer.close());
  let timeout;
  const left = new Promise((resolve, reject) => {
    state.onLeave = resolve;
    timeout = setTimeout(() => reject(new Error('Share consumer did not leave on time')), 2_000);
  });
  await consumer.subscribe(['orders']);
  await consumer.poll({ maxWaitMs: 0 });
  const original = requests[0].memberId;
  try {await left;} finally {clearTimeout(timeout);}
  assert.equal(requests[1].memberEpoch, -1);
  assert.equal(requests[1].memberId, original);
  await consumer.poll({ maxWaitMs: 0 });
  assert.notEqual(requests[2].memberId, original);
  assert.deepEqual(requests[2].subscribedTopicNames, ['orders']);
});

test('share membership errors propagate and a later poll retries the heartbeat', async (t) => {
  const { consumer, requests, state } = fixture();
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  state.errors.push(29);
  await assert.rejects(consumer.poll({ maxWaitMs: 0 }), (error) => error instanceof KafkaBrokerError && error.errorCode === 29);
  await assert.rejects(consumer.poll({ maxWaitMs: 0 }), KafkaBrokerError);
  assert.deepEqual(await consumer.poll({ maxWaitMs: 0 }), []);
  state.errors.push(fencedMemberEpoch, 0);
  consumer.nextHeartbeatAt = 0;
  assert.deepEqual(await consumer.poll({ maxWaitMs: 0 }), []);
  assert.notEqual(requests.at(-1).memberId, requests.at(-2).memberId);
  await consumer.unsubscribe();
  assert.deepEqual(consumer.subscription(), []);
  assert.equal(requests.at(-1).memberEpoch, -1);
});

test('background share heartbeat failures surface once and polling resumes', async (t) => {
  const { consumer, requests, state } = fixture();
  t.after(() => consumer.close());
  state.interval = 20;
  const heartbeat = consumer.client.shareGroupHeartbeat;
  const failed = Promise.withResolvers();
  consumer.client.shareGroupHeartbeat = async (request) => {
    const response = await heartbeat(request);
    if (response.errorCode !== 0) {failed.resolve();}
    return response;
  };
  await consumer.subscribe(['orders']);
  await consumer.poll({ maxWaitMs: 0 });
  state.errors.push(29);
  const watchdog = setTimeout(() => failed.reject(new Error('Heartbeat did not run')), 5_000);
  try {
    await failed.promise;
    await consumer.heartbeatInFlight?.catch(() => undefined);
    await assert.rejects(consumer.poll({ maxWaitMs: 0 }), (error) =>
      error instanceof KafkaBrokerError && error.errorCode === 29);
    assert.deepEqual(await consumer.poll({ maxWaitMs: 0 }), []);
    assert.ok(requests.length >= 3);
  } finally {
    clearTimeout(watchdog);
    consumer.client.shareGroupHeartbeat = heartbeat;
  }
});

test('a failed share poll-timeout leave is retried before the next membership', async (t) => {
  const { consumer, requests, state } = fixture({ maxPollIntervalMs: 15 });
  t.after(() => consumer.close());
  const left = Promise.withResolvers();
  let leaves = 0;
  state.onLeave = () => {
    leaves += 1;
    if (leaves === 2) {left.resolve();}
  };
  await consumer.subscribe(['orders']);
  await consumer.poll({ maxWaitMs: 0 });
  const original = requests[0].memberId;
  state.errors.push(29, 0);
  const watchdog = setTimeout(() => left.reject(new Error('Leave was not retried')), 5_000);
  try {
    await left.promise;
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(requests.slice(1).map(({ memberEpoch }) => memberEpoch), [-1, -1]);
    await assert.rejects(consumer.poll({ maxWaitMs: 0 }), (error) =>
      error instanceof KafkaBrokerError && error.errorCode === 29);
    assert.deepEqual(await consumer.poll({ maxWaitMs: 0 }), []);
    assert.notEqual(requests.at(-1).memberId, original);
  } finally {
    clearTimeout(watchdog);
  }
});
