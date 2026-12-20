import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KafkaShareFetchManager } from '../dist/broker/share-fetch-manager.js';
import {
  computeShareNextOffset,
  notifyGenerationChange,
  waitForGenerationChange,
} from '../dist/broker/share-fetch-utils.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';
import { KafkaLogManager } from '../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';

const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';

function createStateClient() {
  const states = new Map();
  const key = (identity) => `${identity.groupId}:${identity.topicId}:${identity.partition}`;
  return {
    readState(identity) {
      const state = states.get(key(identity));
      return state
        ? { partition: identity.partition, errorCode: 0, errorMessage: null, ...state }
        : { partition: identity.partition, errorCode: 42, errorMessage: null, stateEpoch: -1, startOffset: -1n, stateBatches: [] };
    },
    initializeState(identity, stateEpoch, startOffset) {
      states.set(key(identity), {
        stateEpoch,
        leaderEpoch: 0,
        startOffset,
        stateBatches: [],
      });
      return { partition: identity.partition, errorCode: 0, errorMessage: null };
    },
    writeState(identity, update) {
      const previous = states.get(key(identity));
      states.set(key(identity), {
        stateEpoch: update.stateEpoch,
        leaderEpoch: update.leaderEpoch,
        startOffset: update.startOffset,
        stateBatches: [...(previous?.stateBatches ?? []), ...update.stateBatches],
      });
      return { partition: identity.partition, errorCode: 0, errorMessage: null };
    },
  };
}

async function createShareFixture(t, {
  recordCount = 1,
  stateClient = createStateClient(),
  maximumInFlightRecords = 2_000,
  recordLockDurationMs = 100,
  deadLetterQueue,
} = {}) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-share-fetch-fixture-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  await logManager.createTopicIfAbsent('orders', 1, 100);
  const topicId = logManager.getTopicId('orders');
  const log = logManager.getTopic('orders')?.[0];
  assert.ok(topicId);
  assert.ok(log);
  await log.append(encodeRecordBatch(Array.from({ length: recordCount }, (_, index) => ({
    key: `key-${index}`,
    value: `value-${index}`,
    timestamp: 100 + index,
  })), 1_000_000));
  await log.advanceHighWatermark(BigInt(recordCount));
  const manager = new KafkaShareFetchManager(
    1,
    logManager,
    () => stateClient,
    () => [{ nodeId: 1, host: '127.0.0.1', port: 9092 }],
    recordLockDurationMs,
    5,
    maximumInFlightRecords,
    deadLetterQueue,
  );
  t.after(async () => {
    await manager.close();
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });
  return { logManager, topicId, log, manager, stateClient };
}

function fetchRequest(topicId, overrides = {}) {
  return {
    groupId: 'share-orders',
    memberId: 'reader-one',
    shareSessionEpoch: 0,
    maxWaitMs: 0,
    minBytes: 0,
    maxBytes: 1_000_000,
    maxRecords: 10,
    batchSize: 10,
    shareAcquireMode: 0,
    isRenewAck: false,
    topics: [{ topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] }],
    forgottenTopicsData: [],
    ...overrides,
  };
}

test('share fetch reserves response capacity and caps the first batch before reading', async (t) => {
  const { topicId, log, manager } = await createShareFixture(t);
  const originalFetch = log.fetch;
  let fetchArguments;
  log.fetch = function observedFetch(...args) {
    fetchArguments = args;
    return originalFetch.apply(this, args);
  };
  const reservations = [];
  const releases = [];

  const response = await manager.fetch(
    2,
    fetchRequest(topicId),
    'budget-connection',
    new AbortController().signal,
    undefined,
    {
      maxFirstBatchBytes: 1,
      reserve: async () => reservations.push('reserved'),
      release: () => releases.push('released'),
    },
  );

  assert.equal(response?.errorCode, 0);
  assert.equal(response?.responses[0]?.partitions[0]?.errorCode, 10);
  assert.equal(fetchArguments?.[5], 1);
  assert.deepEqual(reservations, ['reserved']);
  assert.deepEqual(releases, ['released']);
});

test('share fetch manager validates sessions, acquires records, renews locks, acknowledges, and releases', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-share-fetch-manager-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  const created = await logManager.createTopicIfAbsent('orders', 1, 100);
  const topicId = logManager.getTopicId('orders');
  const log = created.partitions[0];
  assert.ok(topicId);
  assert.ok(log);
  await log.append(encodeRecordBatch([{ key: 'one', value: 'first', timestamp: 100 }], 1_000_000));
  await log.advanceHighWatermark(1n);

  const stateClient = createStateClient();
  const manager = new KafkaShareFetchManager(
    1,
    logManager,
    () => stateClient,
    () => [{ nodeId: 1, host: '127.0.0.1', port: 9092 }],
    100,
  );
  t.after(async () => {
    await manager.close();
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });

  const request = (overrides = {}) => ({
    groupId: 'share-orders',
    memberId: 'reader-one',
    shareSessionEpoch: 0,
    maxWaitMs: 0,
    minBytes: 0,
    maxBytes: 1_000_000,
    maxRecords: 10,
    batchSize: 10,
    shareAcquireMode: 0,
    isRenewAck: false,
    topics: [{ topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] }],
    forgottenTopicsData: [],
    ...overrides,
  });
  const partition = (response) => response.responses[0]?.partitions[0];
  const signal = () => new AbortController().signal;

  assert.equal((await manager.fetch(0, request(), 'connection-one', signal())).errorCode, 42);
  assert.equal((await manager.fetch(2, request({ groupId: null }), 'connection-one', signal())).errorCode, 42);
  assert.equal((await manager.fetch(2, request({ shareAcquireMode: 2 }), 'connection-one', signal())).errorCode, 42);
  assert.equal((await manager.fetch(2, request({
    topics: [{ topicId, partitions: [{
      partitionIndex: 0,
      acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [1] }],
    }] }],
  }), 'connection-one', signal())).errorCode, 42);
  assert.equal((await manager.fetch(2, request({ shareSessionEpoch: 1 }), 'connection-one', signal())).errorCode, 122);

  const acquired = await manager.fetch(2, request(), 'connection-one', signal());
  assert.equal(acquired.errorCode, 0);
  assert.equal(partition(acquired)?.acquiredRecords[0]?.firstOffset, 0n);
  assert.equal(partition(acquired)?.acquiredRecords[0]?.deliveryCount, 1);
  assert.deepEqual(acquired.nodeEndpoints, [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: null }]);
  assert.equal((await manager.fetch(2, request({ shareSessionEpoch: 9 }), 'connection-one', signal())).errorCode, 123);

  const unauthorized = await manager.fetch(2, request({
    groupId: 'unauthorized-group',
  }), 'connection-two', signal(), () => false);
  assert.equal(partition(unauthorized)?.errorCode, 29);

  const ackRequest = (overrides = {}) => ({
    groupId: 'share-orders',
    memberId: 'reader-one',
    shareSessionEpoch: 1,
    isRenewAck: false,
    topics: [{ topicId, partitions: [{
      partitionIndex: 0,
      acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [1] }],
    }] }],
    ...overrides,
  });
  assert.equal((await manager.acknowledge(1, ackRequest({ groupId: '' }))).errorCode, 42);
  assert.equal((await manager.acknowledge(1, ackRequest({ shareSessionEpoch: 0 }))).errorCode, 123);
  assert.equal((await manager.acknowledge(1, ackRequest({ memberId: 'missing' }))).errorCode, 122);
  assert.equal((await manager.acknowledge(1, ackRequest({ shareSessionEpoch: 9 }))).errorCode, 123);
  assert.equal((await manager.acknowledge(1, ackRequest(), () => false)).responses[0]?.partitions[0]?.errorCode, 29);
  const acknowledged = await manager.acknowledge(1, ackRequest({ shareSessionEpoch: 2 }));
  assert.equal(acknowledged.responses[0]?.partitions[0]?.errorCode, 0);
  await manager.connectionClosed('connection-one');

  await log.append(encodeRecordBatch([{ key: 'two', value: 'second', timestamp: 200 }], 1_000_000));
  await log.advanceHighWatermark(2n);
  const secondMember = 'reader-two';
  const secondRequest = (overrides = {}) => request({ memberId: secondMember, ...overrides });
  const secondAcquired = await manager.fetch(2, secondRequest(), 'connection-three', signal());
  assert.equal(partition(secondAcquired)?.acquiredRecords[0]?.firstOffset, 1n);

  const renewed = await manager.fetch(2, secondRequest({
    shareSessionEpoch: 1,
    isRenewAck: true,
    maxWaitMs: 0,
    minBytes: 0,
    maxBytes: 0,
    maxRecords: 0,
    topics: [{ topicId, partitions: [{
      partitionIndex: 0,
      acknowledgementBatches: [{ firstOffset: 1n, lastOffset: 1n, acknowledgeTypes: [4] }],
    }] }],
  }), 'connection-three', signal());
  assert.equal(renewed.errorCode, 0);
  assert.equal(partition(renewed)?.acquiredRecords.length, 0);

  await new Promise((resolve) => setTimeout(resolve, 120));
  const redelivered = await manager.fetch(2, secondRequest({ shareSessionEpoch: 2 }), 'connection-three', signal());
  assert.equal(partition(redelivered)?.acquiredRecords[0]?.firstOffset, 1n);
  assert.equal(partition(redelivered)?.acquiredRecords[0]?.deliveryCount, 2);
  const released = await manager.fetch(2, secondRequest({ shareSessionEpoch: -1, topics: [] }), 'connection-three', signal());
  assert.equal(released.errorCode, 0);

  const unknownTopic = await manager.fetch(2, request({
    groupId: 'unknown-topic',
    topics: [{ topicId: 'AgICAgICAgICAgICAgICAg', partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] }],
  }), 'connection-four', signal());
  assert.equal(partition(unknownTopic)?.errorCode, 100);

  const noRuntime = await manager.fetch(2, request({ groupId: 'no-runtime', maxRecords: 0 }), 'connection-five', signal());
  assert.equal(noRuntime.errorCode, 0);
  const noRuntimeAck = await manager.acknowledge(1, {
    groupId: 'no-runtime',
    memberId: 'reader-one',
    shareSessionEpoch: 1,
    isRenewAck: false,
    topics: [{ topicId, partitions: [{
      partitionIndex: 0,
      acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [1] }],
    }] }],
  });
  assert.equal(noRuntimeAck.responses[0]?.partitions[0]?.errorCode, 121);

  const failingStateClient = {
    readState: (identity) => ({
      partition: identity.partition,
      errorCode: 0,
      errorMessage: null,
      stateEpoch: 0,
      leaderEpoch: 0,
      startOffset: 0n,
      stateBatches: [],
    }),
    writeState: (identity) => ({
      partition: identity.partition,
      errorCode: 15,
      errorMessage: 'state coordinator unavailable',
    }),
  };
  const failingManager = new KafkaShareFetchManager(
    1,
    logManager,
    () => failingStateClient,
    () => [],
    100,
  );
  const failureRequest = request({ groupId: 'failed-state-write' });
  const acquiredForFailedAck = await failingManager.fetch(2, failureRequest, 'connection-six', signal());
  assert.equal(acquiredForFailedAck?.errorCode, 0);
  const failedAck = await failingManager.acknowledge(1, {
    groupId: 'failed-state-write',
    memberId: 'reader-one',
    shareSessionEpoch: 1,
    isRenewAck: false,
    topics: [{ topicId, partitions: [{
      partitionIndex: 0,
      acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [1] }],
    }] }],
  });
  assert.equal(failedAck.responses[0]?.partitions[0]?.errorCode, 15);
  await failingManager.close();
  await manager.close();
});

test('share fetch manager rejects invalid session updates and enforces the session limit', async (t) => {
  const { topicId, manager } = await createShareFixture(t);
  const signal = () => new AbortController().signal;
  for (const apiVersion of [0, 3]) {
    assert.equal((await manager.fetch(apiVersion, fetchRequest(topicId), 'connection', signal())).errorCode, 42);
  }
  for (const override of [
    { maxWaitMs: -1 },
    { minBytes: -1 },
    { maxBytes: -1 },
    { maxRecords: -1 },
    { batchSize: -1 },
    { shareAcquireMode: -1 },
    { isRenewAck: true, maxBytes: 1 },
    { isRenewAck: true, maxWaitMs: 1 },
    { isRenewAck: true, topics: [{ topicId, partitions: [{
      partitionIndex: 0,
      acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [1] }],
    }] }] },
  ]) {
    assert.equal((await manager.fetch(2, fetchRequest(topicId, override), 'connection', signal())).errorCode, 42);
  }

  const duplicatePartition = fetchRequest(topicId, { topics: [{ topicId, partitions: [
    { partitionIndex: 0, acknowledgementBatches: [] },
    { partitionIndex: 0, acknowledgementBatches: [] },
  ] }] });
  assert.equal((await manager.fetch(2, duplicatePartition, 'connection', signal())).errorCode, 42);
  const negativePartition = fetchRequest(topicId, { topics: [{ topicId, partitions: [
    { partitionIndex: -1, acknowledgementBatches: [] },
  ] }] });
  assert.equal((await manager.fetch(2, negativePartition, 'connection', signal())).errorCode, 42);
  const initialAcknowledgement = fetchRequest(topicId, { topics: [{ topicId, partitions: [{
    partitionIndex: 0,
    acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [1] }],
  }] }] });
  assert.equal((await manager.fetch(2, initialAcknowledgement, 'connection', signal())).errorCode, 42);

  for (let index = 0; index < 2_000; index += 1) {
    manager.sessions.set(`preloaded-${index}`, {
      groupId: `preloaded-${index}`,
      memberId: 'member',
      connectionId: 'connection',
      partitions: new Map(),
      epoch: 1,
    });
  }
  const limited = await manager.fetch(2, fetchRequest(topicId, { groupId: 'over-limit' }), 'connection', signal());
  assert.equal(limited.errorCode, 133);
  assert.match(limited.errorMessage, /session limit/u);
});

test('share fetch archives offsets removed from the start of the log around active locks', async (t) => {
  const { topicId, log, manager, stateClient } = await createShareFixture(t, {
    recordCount: 3,
    recordLockDurationMs: 60_000,
  });
  const signal = new AbortController().signal;
  const first = await manager.fetch(2, fetchRequest(topicId, {
    maxRecords: 1,
    batchSize: 1,
    shareAcquireMode: 1,
  }), 'connection', signal);
  assert.equal(first.responses[0]?.partitions[0]?.acquiredRecords[0]?.firstOffset, 0n);
  const runtime = [...manager.partitions.values()][0];
  assert.ok(runtime);
  runtime.startOffset = 0n;

  await log.advanceLogStartOffset(2n);
  assert.equal(log.logStartOffset, 2n);
  const next = await manager.fetch(2, fetchRequest(topicId, {
    shareSessionEpoch: 1,
    maxRecords: 1,
    batchSize: 1,
  }), 'connection', signal);
  assert.equal(next.errorCode, 0);

  const state = stateClient.readState({ groupId: 'share-orders', topicId, partition: 0 });
  assert.ok(state);
  assert.ok(state.stateBatches.some(({ firstOffset, lastOffset, deliveryState }) =>
    firstOffset === 1n && lastOffset === 1n && deliveryState === 4),
  `expected compacted offset 1 to be archived; received ${JSON.stringify(state.stateBatches, (_key, value) =>
    typeof value === 'bigint' ? `${value}n` : value)}`);
});

test('share fetch archives a skipped prefix without disturbing a later active lock', async (t) => {
  const { topicId, log, manager, stateClient } = await createShareFixture(t, { recordCount: 3 });
  const signal = new AbortController().signal;
  await manager.fetch(2, fetchRequest(topicId, { maxRecords: 1, batchSize: 1 }), 'connection', signal);
  const runtime = [...manager.partitions.values()][0];
  assert.ok(runtime);
  runtime.startOffset = 0n;
  runtime.locks = [{
    firstOffset: 1n,
    lastOffset: 1n,
    deliveryCount: 2,
    memberId: 'another-reader',
    expiresAt: Date.now() + 1_000,
  }];

  await log.advanceLogStartOffset(2n);
  const response = await manager.fetch(2, fetchRequest(topicId, {
    shareSessionEpoch: 1,
    maxRecords: 1,
    batchSize: 1,
  }), 'connection', signal);

  assert.equal(response.responses[0]?.partitions[0]?.acquiredRecords[0]?.firstOffset, 2n);
  const state = stateClient.readState({ groupId: 'share-orders', topicId, partition: 0 });
  assert.ok(state.stateBatches.some(({ firstOffset, lastOffset, deliveryState }) =>
    firstOffset === 0n && lastOffset === 0n && deliveryState === 4));
  assert.deepEqual(runtime.locks.map(({ firstOffset, lastOffset, memberId }) => [firstOffset, lastOffset, memberId]), [
    [1n, 1n, 'another-reader'],
    [2n, 2n, 'reader-one'],
  ]);
});

test('share fetch preserves a lock when retention removes only its records', async (t) => {
  const { topicId, log, manager, stateClient } = await createShareFixture(t, {
    recordCount: 2,
    recordLockDurationMs: 60_000,
  });
  const signal = new AbortController().signal;
  const first = await manager.fetch(2, fetchRequest(topicId, {
    maxRecords: 1,
    batchSize: 1,
    shareAcquireMode: 1,
  }), 'connection', signal);
  assert.equal(first.responses[0]?.partitions[0]?.acquiredRecords[0]?.firstOffset, 0n);

  await log.advanceLogStartOffset(1n);
  const next = await manager.fetch(2, fetchRequest(topicId, {
    shareSessionEpoch: 1,
    maxRecords: 1,
    batchSize: 1,
    shareAcquireMode: 1,
  }), 'connection', signal);
  assert.equal(next.responses[0]?.partitions[0]?.acquiredRecords[0]?.firstOffset, 1n);
  const state = stateClient.readState({ groupId: 'share-orders', topicId, partition: 0 });
  assert.ok(!state.stateBatches.some(({ firstOffset, lastOffset, deliveryState }) =>
    firstOffset <= 0n && lastOffset >= 0n && deliveryState === 4));

  const acknowledgement = await manager.acknowledge(2, {
    groupId: 'share-orders',
    memberId: 'reader-one',
    shareSessionEpoch: 2,
    topics: [{ topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [
      { firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [1] },
    ] }] }],
  });
  assert.equal(acknowledgement.responses[0]?.partitions[0]?.errorCode, 0);
});

test('share fetch manager acknowledges typed ranges and recovers state failures', async (t) => {
  const { topicId, manager } = await createShareFixture(t, { recordCount: 3 });
  const signal = () => new AbortController().signal;
  const partitionResponse = (response) => response.responses[0]?.partitions[0];
  const acquired = await manager.fetch(2, fetchRequest(topicId), 'connection', signal());
  assert.equal(partitionResponse(acquired)?.acquiredRecords[0]?.lastOffset, 2n);

  const request = (epoch, acknowledgementBatches, overrides = {}) => ({
    groupId: 'share-orders',
    memberId: 'reader-one',
    shareSessionEpoch: epoch,
    isRenewAck: false,
    topics: [{ topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches }] }],
    ...overrides,
  });
  assert.equal((await manager.acknowledge(2, request(0, []))).errorCode, 123);
  assert.equal((await manager.acknowledge(2, request(9, [], { groupId: 'missing-group' }))).errorCode, 122);
  assert.equal((await manager.acknowledge(2, request(1, [], { groupId: '' }))).errorCode, 42);
  assert.equal((await manager.acknowledge(2, request(1, [
    { firstOffset: -1n, lastOffset: 0n, acknowledgeTypes: [1] },
  ]))).responses[0]?.partitions[0]?.errorCode, 121);
  assert.equal((await manager.acknowledge(2, request(2, [
    { firstOffset: 0n, lastOffset: 2n, acknowledgeTypes: [] },
  ]))).responses[0]?.partitions[0]?.errorCode, 121);
  assert.equal((await manager.acknowledge(2, request(3, [
    { firstOffset: 0n, lastOffset: 2n, acknowledgeTypes: [1, 2] },
  ]))).responses[0]?.partitions[0]?.errorCode, 121);
  assert.equal((await manager.acknowledge(2, request(4, [
    { firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [9] },
  ]))).responses[0]?.partitions[0]?.errorCode, 42);
  assert.equal((await manager.acknowledge(2, request(5, [
    { firstOffset: 9n, lastOffset: 9n, acknowledgeTypes: [1] },
  ]))).responses[0]?.partitions[0]?.errorCode, 121);
  assert.equal((await manager.acknowledge(1, request(6, [
    { firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [4] },
  ]))).responses[0]?.partitions[0]?.errorCode, 42);
  assert.equal((await manager.acknowledge(2, request(7, [
    { firstOffset: 0n, lastOffset: 2n, acknowledgeTypes: [4] },
  ], { isRenewAck: true }))).responses[0]?.partitions[0]?.errorCode, 0);
  assert.equal((await manager.acknowledge(2, request(8, [
    { firstOffset: 0n, lastOffset: 2n, acknowledgeTypes: [0, 1, 2] },
  ]))).responses[0]?.partitions[0]?.errorCode, 0);

  const fetchedAgain = await manager.fetch(2, fetchRequest(topicId, {
    shareSessionEpoch: 9,
    topics: [{ topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] }],
  }), 'connection', signal());
  assert.equal(partitionResponse(fetchedAgain)?.acquiredRecords[0]?.firstOffset, 2n);
  const completed = await manager.acknowledge(2, request(10, [
    { firstOffset: 2n, lastOffset: 2n, acknowledgeTypes: [3] },
  ]));
  assert.equal(completed.responses[0]?.partitions[0]?.errorCode, 0);

  const emptySession = await manager.fetch(2, fetchRequest(topicId, {
    shareSessionEpoch: 11,
    topics: [],
    forgottenTopicsData: [{ topicId, partitions: [0] }],
  }), 'connection', signal());
  assert.equal(emptySession.errorCode, 0);

  const limitedInFlight = await createShareFixture(t, { recordCount: 2, maximumInFlightRecords: 1 });
  const first = await limitedInFlight.manager.fetch(2, fetchRequest(limitedInFlight.topicId), 'connection', signal());
  assert.equal(partitionResponse(first)?.acquiredRecords.length, 1);
  const second = await limitedInFlight.manager.fetch(2, fetchRequest(limitedInFlight.topicId, {
    shareSessionEpoch: 1,
    maxRecords: 10,
  }), 'connection', signal());
  assert.equal(partitionResponse(second)?.acquiredRecords.length, 0);
});

test('share fetch merges adjacent acknowledgements with the same delivery type', async (t) => {
  const { topicId, manager } = await createShareFixture(t, { recordCount: 3 });
  const signal = new AbortController().signal;
  const acquired = await manager.fetch(2, fetchRequest(topicId), 'connection', signal);
  assert.equal(acquired.responses[0]?.partitions[0]?.acquiredRecords[0]?.lastOffset, 2n);
  const acknowledged = await manager.acknowledge(2, {
    groupId: 'share-orders',
    memberId: 'reader-one',
    shareSessionEpoch: 1,
    isRenewAck: false,
    topics: [{ topicId, partitions: [{
      partitionIndex: 0,
      acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 2n, acknowledgeTypes: [3, 3, 3] }],
    }] }],
  });
  assert.equal(acknowledged.responses[0]?.partitions[0]?.errorCode, 0);
});

test('share fetch rejects sparse acknowledgement type sequences', async (t) => {
  const { topicId, manager } = await createShareFixture(t, { recordCount: 2 });
  await manager.fetch(2, fetchRequest(topicId), 'sparse-ack-connection', new AbortController().signal);
  const acknowledgeTypes = new Array(2);
  acknowledgeTypes[1] = 1;
  const result = await manager.acknowledgePartition({
    groupId: 'share-orders',
    topicId,
    partition: 0,
  }, 'reader-one', [{
    firstOffset: 0n,
    lastOffset: 1n,
    acknowledgeTypes,
  }], 2, false);
  assert.equal(result.errorCode, 42);
});

test('share fetch long polling resumes when an acknowledgement releases a locked record', async (t) => {
  const { topicId, manager } = await createShareFixture(t);
  const signal = new AbortController().signal;
  const first = await manager.fetch(2, fetchRequest(topicId), 'first-connection', signal);
  assert.equal(first.responses[0]?.partitions[0]?.acquiredRecords[0]?.firstOffset, 0n);

  const waitingRequest = fetchRequest(topicId, {
    memberId: 'reader-two',
    maxWaitMs: 500,
    minBytes: 1,
  });
  const waitingFetch = manager.fetch(2, waitingRequest, 'second-connection', signal);
  await new Promise((resolve) => setTimeout(resolve, 10));
  const released = await manager.acknowledge(2, {
    groupId: 'share-orders',
    memberId: 'reader-one',
    shareSessionEpoch: 1,
    isRenewAck: false,
    topics: [{ topicId, partitions: [{
      partitionIndex: 0,
      acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [2] }],
    }] }],
  });
  assert.equal(released.responses[0]?.partitions[0]?.errorCode, 0);
  const resumed = await waitingFetch;
  assert.equal(resumed.responses[0]?.partitions[0]?.acquiredRecords[0]?.firstOffset, 0n);
  assert.equal(resumed.responses[0]?.partitions[0]?.acquiredRecords[0]?.deliveryCount, 2);

  const aborted = new AbortController();
  aborted.abort();
  await manager.waitForFetchChange(manager.logManager.dataGeneration, manager.shareStateGeneration, 100, aborted.signal);
});

test('share fetch polling keeps prior partition errors and stops after its record limit', async (t) => {
  const { topicId, manager, logManager } = await createShareFixture(t);
  const missingTopicId = 'AgICAgICAgICAgICAgICAg';
  const waiting = manager.fetch(2, fetchRequest(topicId, {
    maxWaitMs: 40,
    minBytes: 1_000_000,
    maxRecords: 1,
    topics: [
      { topicId: missingTopicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] },
      { topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] },
    ],
  }), 'polling-connection', new AbortController().signal);
  const notifyTimer = setTimeout(() => logManager.notifyRecordsAppended(), 5);
  const response = await waiting;
  clearTimeout(notifyTimer);

  const partitions = response.responses.flatMap(({ partitions: values }) => values);
  assert.equal(partitions.find(({ partitionIndex, errorCode }) => partitionIndex === 0 && errorCode === 0)
    ?.acquiredRecords.length, 1);
  assert.equal(partitions.find(({ errorCode }) => errorCode === 100)?.errorCode, 100);
});

test('share fetch stops scanning additional batches after its acquisition limit', async (t) => {
  const { topicId, log, manager } = await createShareFixture(t);
  await log.append(encodeRecordBatch([{ key: 'second', value: 'value-2', timestamp: 101 }], 1_000_000));
  await log.advanceHighWatermark(2n);

  const response = await manager.fetch(2, fetchRequest(topicId, {
    maxRecords: 1,
    batchSize: 1,
  }), 'limited-batch-connection', new AbortController().signal);

  assert.deepEqual(response.responses[0]?.partitions[0]?.acquiredRecords.map(({ firstOffset, lastOffset }) => [
    firstOffset,
    lastOffset,
  ]), [[0n, 0n]]);
});

test('share fetch long polling merges later batches and splits acquired ranges at batch boundaries', async (t) => {
  const { topicId, log, manager } = await createShareFixture(t);
  const controller = new AbortController();
  const firstBatchBytes = (await log.fetch(0n, 1_000_000, true, 1, log.highWatermark)).records.byteLength;
  const waitingFetch = manager.fetch(2, fetchRequest(topicId, {
    maxWaitMs: 500,
    minBytes: firstBatchBytes + 1,
    batchSize: 1,
  }), 'connection', controller.signal);
  await new Promise((resolve) => setTimeout(resolve, 10));
  await log.append(encodeRecordBatch([{ key: 'key-1', value: 'value-1', timestamp: 101 }], 1_000_000));
  await log.advanceHighWatermark(2n);
  manager.logManager.notifyRecordsAppended();

  const response = await waitingFetch;
  const partition = response.responses[0]?.partitions[0];
  assert.ok(partition);
  assert.ok(partition.records.byteLength > firstBatchBytes);
  assert.deepEqual(partition.acquiredRecords.map(({ firstOffset, lastOffset }) => [firstOffset, lastOffset]), [
    [0n, 0n],
    [1n, 1n],
  ]);
});

test('share fetch splits one acquired range at adjacent record batch boundaries', async (t) => {
  const { topicId, log, manager } = await createShareFixture(t);
  await log.append(encodeRecordBatch([{ key: 'key-1', value: 'value-1', timestamp: 101 }], 1_000_000));
  await log.advanceHighWatermark(2n);

  const response = await manager.fetch(2, fetchRequest(topicId, {
    maxRecords: 2,
    batchSize: 1,
  }), 'connection', new AbortController().signal);

  assert.deepEqual(response.responses[0]?.partitions[0]?.acquiredRecords.map(({ firstOffset, lastOffset }) => [
    firstOffset,
    lastOffset,
  ]), [[0n, 0n], [1n, 1n]]);
});

test('share fetch renews a subrange and replaces and forgets sessions without keeping stale locks', async (t) => {
  const { topicId, manager } = await createShareFixture(t, { recordCount: 3 });
  const signal = () => new AbortController().signal;
  const request = (overrides = {}) => fetchRequest(topicId, overrides);
  const acquired = await manager.fetch(2, request(), 'connection-one', signal());
  assert.deepEqual(acquired.responses[0]?.partitions[0]?.acquiredRecords, [
    { firstOffset: 0n, lastOffset: 2n, deliveryCount: 1 },
  ]);

  const renewed = await manager.acknowledge(2, {
    groupId: 'share-orders',
    memberId: 'reader-one',
    shareSessionEpoch: 1,
    isRenewAck: true,
    topics: [{ topicId, partitions: [{
      partitionIndex: 0,
      acknowledgementBatches: [{ firstOffset: 1n, lastOffset: 1n, acknowledgeTypes: [4] }],
    }] }],
  });
  assert.equal(renewed.responses[0]?.partitions[0]?.errorCode, 0);
  const runtime = [...manager.partitions.values()][0];
  assert.ok(runtime);
  assert.deepEqual(runtime.locks.map(({ firstOffset, lastOffset }) => [firstOffset, lastOffset]), [
    [0n, 0n],
    [1n, 1n],
    [2n, 2n],
  ]);

  const replacement = await manager.fetch(2, request(), 'connection-two', signal());
  assert.equal(replacement.errorCode, 0);
  assert.equal(replacement.responses[0]?.partitions[0]?.acquiredRecords[0]?.deliveryCount, 2);

  const forgotten = await manager.fetch(2, request({
    shareSessionEpoch: 1,
    topics: [],
    forgottenTopicsData: [{ topicId, partitions: [0] }],
  }), 'connection-two', signal());
  assert.equal(forgotten.responses.length, 0);
  assert.equal(runtime.locks.length, 0);

  const rejoined = await manager.fetch(2, request({
    shareSessionEpoch: 2,
    topics: [{ topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] }],
  }), 'connection-two', signal());
  assert.equal(rejoined.responses[0]?.partitions[0]?.acquiredRecords[0]?.firstOffset, 0n);
  const finalAcknowledgement = await manager.acknowledge(2, {
    groupId: 'share-orders',
    memberId: 'reader-one',
    shareSessionEpoch: -1,
    isRenewAck: false,
    topics: [],
  });
  assert.equal(finalAcknowledgement.errorCode, 0);
  assert.equal(manager.sessions.has('share-orders\u0000reader-one'), false);
  assert.equal(runtime.locks.length, 0);
});

test('share fetch maps authorization failures on acknowledgements and aborts cleanly', async (t) => {
  const { topicId, manager } = await createShareFixture(t);
  const signal = () => new AbortController().signal;
  await manager.fetch(2, fetchRequest(topicId), 'connection', signal());

  const unauthorized = await manager.fetch(2, fetchRequest(topicId, {
    shareSessionEpoch: 1,
    topics: [{ topicId, partitions: [{
      partitionIndex: 0,
      acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [1] }],
    }] }],
  }), 'connection', signal(), () => false);
  assert.equal(unauthorized.responses[0]?.partitions[0]?.errorCode, 29);
  assert.equal(unauthorized.responses[0]?.partitions[0]?.acknowledgeErrorCode, 29);

  const aborted = new AbortController();
  aborted.abort();
  assert.equal(await manager.fetch(2, fetchRequest(topicId, { groupId: 'aborted-group' }), 'aborted', aborted.signal), null);
});

test('share fetch maps partition leadership and lookup failures for fetch and acknowledgement requests', async (t) => {
  const { topicId, manager, logManager } = await createShareFixture(t);
  const signal = () => new AbortController().signal;
  const originalMetadata = logManager.getTopicPartitionMetadata.bind(logManager);
  let metadataOverride = {};
  logManager.getTopicPartitionMetadata = (topicName) => originalMetadata(topicName).map((partition) => ({
    ...partition,
    ...metadataOverride,
  }));
  const fetch = (groupId, partitionIndex = 0) => manager.fetch(2, fetchRequest(topicId, {
    groupId,
    topics: [{ topicId, partitions: [{ partitionIndex, acknowledgementBatches: [] }] }],
  }), `${groupId}-connection`, signal());

  assert.equal((await fetch('missing-partition', 4)).responses[0]?.partitions[0]?.errorCode, 3);
  metadataOverride = { leaderId: -1 };
  assert.equal((await fetch('unavailable-leader')).responses[0]?.partitions[0]?.errorCode, 5);
  metadataOverride = { leaderId: 2 };
  assert.equal((await fetch('remote-leader')).responses[0]?.partitions[0]?.errorCode, 6);
  metadataOverride = { leaderId: 1, leaderEpoch: undefined };
  assert.equal((await fetch('missing-leader-epoch')).responses[0]?.partitions[0]?.errorCode, 5);

  metadataOverride = {};
  await manager.fetch(2, fetchRequest(topicId, { groupId: 'ack-leader', maxRecords: 0 }), 'ack-leader', signal());
  let epoch = 1;
  const acknowledge = () => manager.acknowledge(2, {
    groupId: 'ack-leader',
    memberId: 'reader-one',
    shareSessionEpoch: epoch++,
    isRenewAck: false,
    topics: [{ topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] }],
  });
  metadataOverride = { leaderId: -1 };
  assert.equal((await acknowledge()).responses[0]?.partitions[0]?.errorCode, 5);
  metadataOverride = { leaderId: 2 };
  assert.equal((await acknowledge()).responses[0]?.partitions[0]?.errorCode, 6);
  metadataOverride = { leaderId: 1, leaderEpoch: undefined };
  assert.equal((await acknowledge()).responses[0]?.partitions[0]?.errorCode, 121);
});

test('share acknowledgements reject versioned lock renewals and report unknown topic partitions', async (t) => {
  const { topicId, manager, stateClient } = await createShareFixture(t);
  const signal = new AbortController().signal;
  const unknownTopicId = 'AgICAgICAgICAgICAgICAg';
  const opened = await manager.fetch(2, fetchRequest(topicId, {
    topics: [
      { topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] },
      { topicId: unknownTopicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] },
    ],
  }), 'acknowledgement-edge-connection', signal);
  assert.equal(opened.errorCode, 0);
  assert.equal(opened.responses[0]?.partitions[0]?.acquiredRecords.length, 1);

  const renewalOnV1 = await manager.acknowledge(1, {
    groupId: 'share-orders',
    memberId: 'reader-one',
    shareSessionEpoch: 1,
    isRenewAck: true,
    topics: [{ topicId, partitions: [{
      partitionIndex: 0,
      acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [4] }],
    }] }],
  });
  assert.equal(renewalOnV1.responses[0]?.partitions[0]?.errorCode, 42);

  const missingPartitions = await manager.acknowledge(2, {
    groupId: 'share-orders',
    memberId: 'reader-one',
    shareSessionEpoch: 2,
    isRenewAck: false,
    topics: [
      { topicId: unknownTopicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] },
      { topicId, partitions: [{ partitionIndex: 4, acknowledgementBatches: [] }] },
    ],
  });
  assert.deepEqual(missingPartitions.responses.map(({ partitions }) => partitions.map(({ errorCode }) => errorCode)), [
    [100],
    [3],
  ]);

  const runtime = [...manager.partitions.values()][0];
  assert.ok(runtime?.locks[0]);
  const writeState = stateClient.writeState.bind(stateClient);
  stateClient.writeState = (identity, update) => update.stateBatches.some(({ deliveryState }) => deliveryState === 0)
    ? { partition: identity.partition, errorCode: 15, errorMessage: 'state coordinator unavailable' }
    : writeState(identity, update);
  runtime.locks[0].expiresAt = Date.now() - 1;
  const expiredLock = await manager.acknowledge(2, {
    groupId: 'share-orders',
    memberId: 'reader-one',
    shareSessionEpoch: 3,
    isRenewAck: false,
    topics: [{ topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] }],
  });
  assert.equal(expiredLock.responses[0]?.partitions[0]?.errorCode, 15);
});

test('share fetch reports coordinator read, initialization, and persisted offset failures', async (t) => {
  const failureCases = [
    {
      name: 'read',
      stateClient: { readState: (identity) => ({ partition: identity.partition, errorCode: 15, errorMessage: null }) },
    },
    {
      name: 'initialize',
      stateClient: {
        readState: (identity) => ({ partition: identity.partition, errorCode: 42, errorMessage: null }),
        initializeState: (identity) => ({ partition: identity.partition, errorCode: 15, errorMessage: null }),
      },
    },
    {
      name: 'read-after-initialize',
      stateClient: {
        reads: 0,
        readState(identity) {
          this.reads += 1;
          return {
            partition: identity.partition,
            errorCode: this.reads === 1 ? 42 : 15,
            errorMessage: null,
          };
        },
        initializeState: (identity) => ({ partition: identity.partition, errorCode: 0, errorMessage: null }),
      },
    },
    {
      name: 'persist-start-offset',
      stateClient: {
        readState: (identity) => ({
          partition: identity.partition,
          errorCode: 0,
          errorMessage: null,
          stateEpoch: 0,
          leaderEpoch: 0,
          startOffset: -1n,
          stateBatches: [],
        }),
        writeState: (identity) => ({ partition: identity.partition, errorCode: 15, errorMessage: null }),
      },
    },
  ];
  for (const { name, stateClient } of failureCases) {
    const { topicId, manager } = await createShareFixture(t, { stateClient });
    const response = await manager.fetch(2, fetchRequest(topicId, { groupId: name }), name,
      new AbortController().signal);
    assert.equal(response.responses[0]?.partitions[0]?.errorCode, 15, name);
  }
});

test('share fetch archives records from aborted transactions instead of acquiring them', async (t) => {
  const { topicId, log, manager, stateClient } = await createShareFixture(t);
  await log.appendTransactional(encodeRecordBatch([{ key: 'aborted', value: 'discard', timestamp: 200 }], 1_000_000, {
    baseTimestamp: 200,
    producerId: 77n,
    producerEpoch: 0,
    baseSequence: 0,
    isTransactional: true,
  }), 77n, 0);
  await log.appendTransactionMarker(encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 0),
    value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], 1_000_000, {
    baseTimestamp: 300,
    producerId: 77n,
    producerEpoch: 0,
    isTransactional: true,
    isControlBatch: true,
  }), 77n, 0, false);
  await log.advanceHighWatermark(3n);

  const response = await manager.fetch(2, fetchRequest(topicId), 'connection', new AbortController().signal);
  const partition = response.responses[0]?.partitions[0];
  assert.deepEqual(partition?.acquiredRecords.map(({ firstOffset }) => firstOffset), [0n]);
  const state = stateClient.readState({ groupId: 'share-orders', topicId, partition: 0 });
  assert.ok(state.stateBatches.some(({ firstOffset, lastOffset, deliveryState }) =>
    firstOffset === 1n && lastOffset === 2n && deliveryState === 4));
});

test('share fetch returns persistence failures while expiring locks or forgetting partitions', async (t) => {
  const { topicId, manager, stateClient } = await createShareFixture(t);
  const signal = () => new AbortController().signal;
  const acquired = await manager.fetch(2, fetchRequest(topicId), 'connection', signal());
  assert.equal(acquired.errorCode, 0);
  const runtime = [...manager.partitions.values()][0];
  assert.ok(runtime);

  const writeState = stateClient.writeState.bind(stateClient);
  stateClient.writeState = (identity, update) => {
    if (update.stateBatches.some(({ deliveryState }) => deliveryState === 0)) {
      return { partition: identity.partition, errorCode: 15, errorMessage: 'state service unavailable' };
    }
    return writeState(identity, update);
  };
  runtime.locks[0].expiresAt = Date.now() - 1;
  const expirationFailure = await manager.fetch(2, fetchRequest(topicId, { shareSessionEpoch: 1 }), 'connection', signal());
  assert.equal(expirationFailure.responses[0]?.partitions[0]?.errorCode, 15);

  runtime.locks[0].expiresAt = Date.now() + 10_000;
  const duplicatePartitions = await manager.fetch(2, fetchRequest(topicId, {
    shareSessionEpoch: 2,
    topics: [{ topicId, partitions: [
      { partitionIndex: 0, acknowledgementBatches: [] },
      { partitionIndex: 0, acknowledgementBatches: [] },
    ] }],
  }), 'connection', signal());
  assert.equal(duplicatePartitions.errorCode, 42);

  const forgotten = await manager.fetch(2, fetchRequest(topicId, {
    shareSessionEpoch: 2,
    topics: [],
    forgottenTopicsData: [{ topicId, partitions: [0] }],
  }), 'connection', signal());
  assert.equal(forgotten.errorCode, 15);
  assert.match(forgotten.errorMessage ?? '', /coordinator/u);
  await manager.connectionClosed('connection');
});

test('share fetch respects in-flight limits and archives records after the delivery limit', async (t) => {
  const capped = await createShareFixture(t, { recordCount: 3, maximumInFlightRecords: 1 });
  const signal = () => new AbortController().signal;
  const first = await capped.manager.fetch(2, fetchRequest(capped.topicId, {
    shareAcquireMode: 1,
    maxRecords: 3,
    batchSize: 1,
  }), 'first-connection', signal());
  assert.deepEqual(first.responses[0]?.partitions[0]?.acquiredRecords.map(({ firstOffset, lastOffset }) => [
    firstOffset, lastOffset,
  ]), [[0n, 0n]]);

  const second = await capped.manager.fetch(2, fetchRequest(capped.topicId, {
    memberId: 'reader-two',
    shareAcquireMode: 1,
  }), 'second-connection', signal());
  assert.deepEqual(second.responses[0]?.partitions[0]?.acquiredRecords, []);

  let persistedUpdates = [];
  const deliveryLimitState = {
    readState(identity) {
      return {
        partition: identity.partition,
        errorCode: 0,
        errorMessage: null,
        stateEpoch: 0,
        leaderEpoch: 0,
        startOffset: 0n,
        stateBatches: [{ firstOffset: 0n, lastOffset: 0n, deliveryState: 0, deliveryCount: 5 }],
      };
    },
    writeState(identity, update) {
      persistedUpdates = update.stateBatches;
      return { partition: identity.partition, errorCode: 0, errorMessage: null };
    },
  };
  const deliveryLimited = await createShareFixture(t, { stateClient: deliveryLimitState });
  const archived = await deliveryLimited.manager.fetch(2,
    fetchRequest(deliveryLimited.topicId, { groupId: 'delivery-limit' }), 'delivery-connection', signal());
  assert.deepEqual(archived.responses[0]?.partitions[0]?.acquiredRecords, []);
  assert.deepEqual(persistedUpdates.map(({ firstOffset, lastOffset, deliveryState, deliveryCount }) => [
    firstOffset, lastOffset, deliveryState, deliveryCount,
  ]), [[0n, 0n, 4, 5]]);
});

test('share fetch retries delivery-limit archival after a state write fails', async (t) => {
  for (const useDeadLetterQueue of [false, true]) {
    const writes = [];
    const entries = [];
    const stateClient = {
      readState: (identity) => ({ partition: identity.partition, errorCode: 0, errorMessage: null,
        stateEpoch: 0, leaderEpoch: 0, startOffset: 0n,
        stateBatches: [{ firstOffset: 0n, lastOffset: 0n, deliveryState: 0, deliveryCount: 5 }] }),
      writeState(identity, update) {
        writes.push(update.stateBatches.map(({ deliveryState }) => deliveryState));
        return { partition: identity.partition, errorCode: writes.length === 1 ? 56 : 0, errorMessage: null };
      },
    };
    const queue = useDeadLetterQueue ? {
      isEnabledForGroup: () => true,
      enqueue: async (entry) => {entries.push(entry);},
      async close() {},
    } : undefined;
    const { topicId, manager } = await createShareFixture(t, { stateClient, deadLetterQueue: queue });
    const fetch = (connection) => manager.fetch(2, fetchRequest(topicId), connection, new AbortController().signal);
    const failed = await fetch('first');
    assert.equal(failed.responses[0].partitions[0].errorCode, 56);
    assert.equal(entries.length, 0);
    const retried = await fetch('second');
    assert.equal(retried.responses[0].partitions[0].errorCode, 0);
    assert.deepEqual(retried.responses[0].partitions[0].acquiredRecords, []);
    await Promise.all(manager.deadLetterQueueTasks);
    assert.deepEqual(writes, useDeadLetterQueue ? [[3], [3], [4]] : [[4], [4]]);
    assert.equal(entries.length, Number(useDeadLetterQueue));
  }
});

test('share fetch returns empty when the partition log has no readable records', async (t) => {
  const { topicId, log, manager } = await createShareFixture(t);
  const originalFetch = log.fetch;
  log.fetch = async () => ({
    records: null,
    highWatermark: log.highWatermark,
    lastStableOffset: log.lastStableOffset,
    logStartOffset: log.logStartOffset,
    abortedTransactions: null,
  });
  try {
    const empty = await manager.fetch(2, fetchRequest(topicId), 'empty-connection', new AbortController().signal);
    assert.deepEqual(empty.responses[0]?.partitions[0]?.acquiredRecords, []);
    const direct = await manager.fetchPartition({ groupId: 'direct-empty', topicId, partition: 0 },
      'reader-one', 0, 1, 1, 0);
    assert.deepEqual(direct.response.acquiredRecords, []);
  } finally {
    log.fetch = originalFetch;
  }
});

test('dead-letter queue writes deduplicate and retry archival after state failures', async (t) => {
  for (const failureMode of ['error code', 'exception']) {
    const entries = [];
    let rejectWrite;
    const queue = {
      isEnabledForGroup: () => true,
      enqueue(entry) {
        entries.push(entry);
        return new Promise((_resolve, reject) => {rejectWrite = reject;});
      },
      async close() {},
    };
    const {topicId, manager, stateClient, log} = await createShareFixture(t, {
      deadLetterQueue: queue, recordLockDurationMs: 30_000,
    });
    const acquired = await manager.fetch(2, fetchRequest(topicId), 'connection', new AbortController().signal);
    assert.equal(acquired.responses[0].partitions[0].acquiredRecords[0].firstOffset, 0n);
    const originalWrite = stateClient.writeState;
    stateClient.writeState = (identity, update) => {
      if (update.stateBatches.some(({deliveryState}) => deliveryState === 4)) {
        if (failureMode === 'exception') {throw new Error('state unavailable');}
        return {partition: 0, errorCode: 56, errorMessage: 'state unavailable'};
      }
      return originalWrite(identity, update);
    };
    const response = await manager.acknowledge(2, {
      groupId: 'share-orders', memberId: 'reader-one', shareSessionEpoch: 1, isRenewAck: false,
      topics: [{topicId, partitions: [{partitionIndex: 0, acknowledgementBatches: [
        {firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [3]},
      ]}]}],
    });
    assert.equal(response.responses[0].partitions[0].errorCode, 0);
    const runtime = [...manager.partitions.values()][0];
    const lookup = manager.lookupPartition(topicId, 0);
    const batch = runtime.stateBatches.find(({deliveryState}) => deliveryState === 3);
    assert.ok(batch);
    assert.equal(entries[0].sourceLog, log);
    assert.equal(entries[0].message, 'Offset rejected by client.');
    manager.scheduleDeadLetterQueueWrite(runtime, lookup, batch, undefined);
    manager.scheduleDeadLetterQueueWrite(runtime, lookup, {...batch, deliveryState: 4}, undefined);
    assert.equal(entries.length, 1);
    rejectWrite(new Error('queue unavailable'));
    await Promise.all(manager.deadLetterQueueTasks);
    assert.ok(runtime.stateBatches.some(({deliveryState}) => deliveryState === 3));
    stateClient.writeState = originalWrite;
    queue.enqueue = async (entry) => {entries.push(entry);};
    manager.scheduleDeadLetterQueueWrite(runtime, lookup, batch, undefined);
    await Promise.all(manager.deadLetterQueueTasks);
    assert.equal(entries.length, 2);
    assert.equal(runtime.startOffset, 1n);
    assert.equal(runtime.stateBatches.length, 0);
  }
});

test('share fetch cancels a minimum-byte wait and omits unusable broker endpoints', async (t) => {
  const { topicId, manager } = await createShareFixture(t);
  const aborted = new AbortController();
  const waiting = manager.fetch(2, fetchRequest(topicId, {
    maxWaitMs: 10_000,
    minBytes: 1_000_000,
  }), 'abortable-wait', aborted.signal);
  const waiterDeadline = Date.now() + 1_000;
  while (manager.shareStateWaiters.size === 0 && Date.now() < waiterDeadline) {
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  assert.equal(manager.shareStateWaiters.size, 1);
  aborted.abort();
  assert.equal(await waiting, null);
  assert.equal(manager.shareStateWaiters.size, 0);

  const originalBrokers = manager.brokers;
  manager.brokers = () => [{ nodeId: 1, host: '127.0.0.1', port: 0 }];
  try {
    const response = await manager.fetch(2, fetchRequest(topicId), 'invalid-endpoint',
      new AbortController().signal);
    assert.deepEqual(response.nodeEndpoints, []);
  } finally {
    manager.brokers = originalBrokers;
  }
});

test('share fetch computes available offsets and releases state waiters', async (t) => {
  const { topicId, manager } = await createShareFixture(t, { recordCount: 3 });
  const signal = () => new AbortController().signal;
  const missingMember = await manager.fetch(2, fetchRequest(topicId, { memberId: null }), 'missing-member', signal());
  assert.equal(missingMember.errorCode, 42);

  const acquired = await manager.fetch(2, fetchRequest(topicId, { maxRecords: 1, batchSize: 1 }), 'connection', signal());
  assert.equal(acquired.responses[0]?.partitions[0]?.acquiredRecords[0]?.firstOffset, 0n);
  const runtime = [...manager.partitions.values()][0];
  const session = [...manager.sessions.values()][0];
  assert.ok(runtime);
  assert.ok(session);
  assert.ok((manager.nextLockExpiry(session) ?? 0) > Date.now());

  const originalStartOffset = runtime.startOffset;
  const originalStateBatches = runtime.stateBatches;
  const originalLocks = [...runtime.locks];
  try {
    runtime.startOffset = 5n;
    runtime.stateBatches = [{ firstOffset: 0n, lastOffset: 2n, deliveryState: 1, deliveryCount: 1 }];
    assert.equal(computeShareNextOffset(runtime.startOffset, runtime.stateBatches), 5n);
    runtime.stateBatches = [{ firstOffset: 7n, lastOffset: 8n, deliveryState: 1, deliveryCount: 1 }];
    assert.equal(computeShareNextOffset(runtime.startOffset, runtime.stateBatches), 5n);
    runtime.stateBatches = [{ firstOffset: 5n, lastOffset: 5n, deliveryState: 0, deliveryCount: 1 }];
    assert.equal(computeShareNextOffset(runtime.startOffset, runtime.stateBatches), 5n);
    runtime.stateBatches = [{ firstOffset: 5n, lastOffset: 5n, deliveryState: 1, deliveryCount: 1 }];
    assert.equal(computeShareNextOffset(runtime.startOffset, runtime.stateBatches), 6n);

    runtime.stateBatches = [{ firstOffset: 4n, lastOffset: 8n, deliveryState: 0, deliveryCount: 1 }];
    runtime.locks = [{ firstOffset: 5n, lastOffset: 6n, deliveryCount: 1, memberId: 'reader-one', expiresAt: Date.now() + 1_000 }];
    assert.equal(manager.nextAvailableOffset(runtime), 7n);
  } finally {
    runtime.startOffset = originalStartOffset;
    runtime.stateBatches = originalStateBatches;
    runtime.locks = originalLocks;
  }

  runtime.locks = [{
    firstOffset: 1n,
    lastOffset: 2n,
    deliveryCount: 1,
    memberId: 'reader-one',
    expiresAt: Date.now() - 1,
  }];
  runtime.startOffset = 5n;
  runtime.nextOffset = 5n;
  assert.equal(await manager.expireLocks(runtime), 0);
  assert.equal(runtime.nextOffset, 1n);

  const waiters = new Set();
  let generation = 0;
  await waitForGenerationChange(generation, () => generation, 0, signal(), waiters);
  const changedGeneration = generation;
  const changedWait = waitForGenerationChange(changedGeneration, () => generation, 1_000, signal(), waiters);
  assert.equal(waiters.size, 1);
  generation = notifyGenerationChange(waiters, generation);
  await changedWait;
  assert.equal(waiters.size, 0);

  const aborted = new AbortController();
  const abortedWait = waitForGenerationChange(generation, () => generation, 1_000, aborted.signal, waiters);
  aborted.abort();
  await abortedWait;
  assert.equal(waiters.size, 0);

  const observedGeneration = generation;
  const missedNotificationSignal = {
    aborted: false,
    addEventListener(_type, listener) {
      generation = notifyGenerationChange(waiters, generation);
      this.listener = listener;
    },
    removeEventListener(_type, listener) {
      if (this.listener === listener) {
        this.listener = undefined;
      }
    },
  };
  await waitForGenerationChange(observedGeneration, () => generation, 1_000, missedNotificationSignal, waiters);
  assert.equal(waiters.size, 0);
});

test('share fetch archives compacted offset gaps around an active lock', async (t) => {
  const { topicId, log, manager, stateClient } = await createShareFixture(t);
  await manager.fetch(2, fetchRequest(topicId), 'gap-connection', new AbortController().signal);
  const runtime = [...manager.partitions.values()][0];
  assert.ok(runtime);

  const originalFetch = log.fetch;
  const originalWriteState = stateClient.writeState.bind(stateClient);
  let persistedStateBatches = [];
  stateClient.writeState = (identity, update) => {
    persistedStateBatches = update.stateBatches;
    return originalWriteState(identity, update);
  };
  runtime.nextOffset = 0n;
  runtime.stateBatches = [];
  runtime.locks = [{
    firstOffset: 1n,
    lastOffset: 1n,
    deliveryCount: 1,
    memberId: 'another-reader',
    expiresAt: Date.now() + 10_000,
  }];
  const compactedBatch = encodeRecordBatch([{ value: 'after-compaction' }], 1_000_000, {
    baseOffset: 3n,
    baseTimestamp: 100,
  });
  log.fetch = async () => ({
    records: compactedBatch,
    highWatermark: 4n,
    lastStableOffset: 4n,
    logStartOffset: 0n,
    abortedTransactions: null,
  });
  try {
    const result = await manager.fetchPartition({ groupId: 'share-orders', topicId, partition: 0 },
      'reader-one', 1_000_000, 10, 10, 0);
    assert.equal(result.acquiredCount, 1);
    assert.deepEqual(persistedStateBatches.map(({ firstOffset, lastOffset, deliveryState }) => [
      firstOffset, lastOffset, deliveryState,
    ]), [[0n, 0n, 4], [2n, 2n, 4]]);
    assert.equal(runtime.locks.find(({ firstOffset }) => firstOffset === 1n)?.memberId, 'another-reader');

    runtime.startOffset = 10n;
    runtime.nextOffset = 0n;
    runtime.stateBatches = [];
    runtime.locks = [];
    const entirelyBeforeStart = await manager.fetchPartition({ groupId: 'share-orders', topicId, partition: 0 },
      'reader-one', 1_000_000, 10, 10, 0);
    assert.equal(entirelyBeforeStart.acquiredCount, 0);
    assert.equal(runtime.nextOffset, 10n);
  } finally {
    log.fetch = originalFetch;
  }
});

test('final share fetch returns acknowledgements and releases the session', async (t) => {
  const { topicId, manager } = await createShareFixture(t, { recordCount: 2 });
  const signal = new AbortController().signal;
  const acquired = await manager.fetch(2, fetchRequest(topicId), 'connection', signal);
  assert.deepEqual(acquired.responses[0].partitions[0].acquiredRecords,
    [{ firstOffset: 0n, lastOffset: 1n, deliveryCount: 1 }]);
  const final = await manager.fetch(2, fetchRequest(topicId, {
    shareSessionEpoch: -1,
    topics: [
      { topicId, partitions: [
        { partitionIndex: 0, acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [1] }] },
        { partitionIndex: 1, acknowledgementBatches: [] },
      ] },
      { topicId: 'AgICAgICAgICAgICAgICAg', partitions: [
        { partitionIndex: 0, acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [1] }] },
      ] },
    ],
  }), 'connection', signal);
  assert.equal(final.errorCode, 0);
  assert.equal(final.responses.length, 2);
  assert.equal(final.responses[0].partitions.length, 1);
  assert.equal(final.responses[0].partitions[0].acknowledgeErrorCode, 0);
  assert.equal(final.responses[1].partitions[0].acknowledgeErrorCode, 100);
  assert.equal(manager.sessions.size, 0);
  const next = await manager.fetch(2, fetchRequest(topicId), 'new-connection', signal);
  assert.equal(next.responses[0].partitions[0].acquiredRecords[0].firstOffset, 1n);
});

test('a share fetch waiting on records reports an epoch advanced by another request', async (t) => {
  const { topicId, manager } = await createShareFixture(t, { recordLockDurationMs: 10_000 });
  const controller = new AbortController();
  const first = await manager.fetch(2, fetchRequest(topicId), 'first', controller.signal);
  assert.equal(first.responses[0].partitions[0].acquiredRecords[0].firstOffset, 0n);

  const waiting = manager.fetch(2, fetchRequest(topicId, {
    memberId: 'reader-two', maxWaitMs: 5_000, minBytes: 1,
  }), 'second', controller.signal);
  try {
    const deadline = Date.now() + 2_000;
    while (manager.shareStateWaiters.size === 0 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 1));
    }
    assert.equal(manager.shareStateWaiters.size, 1);
    const advanced = await manager.acknowledge(2, {
      groupId: 'share-orders', memberId: 'reader-two', shareSessionEpoch: 1,
      isRenewAck: false, topics: [],
    });
    assert.equal(advanced.errorCode, 0);
    const released = await manager.acknowledge(2, {
      groupId: 'share-orders', memberId: 'reader-one', shareSessionEpoch: 1,
      isRenewAck: false, topics: [{ topicId, partitions: [{
        partitionIndex: 0,
        acknowledgementBatches: [{ firstOffset: 0n, lastOffset: 0n, acknowledgeTypes: [2] }],
      }] }],
    });
    assert.equal(released.responses[0].partitions[0].errorCode, 0);
    assert.equal((await waiting).errorCode, 123);
  } finally {
    controller.abort();
    await waiting;
  }
});

test('an invalid share fetch update leaves the previous session intact', async (t) => {
  const { topicId, manager } = await createShareFixture(t, { recordLockDurationMs: 10_000 });
  const signal = new AbortController().signal;
  await manager.fetch(2, fetchRequest(topicId), 'connection', signal);
  const session = [...manager.sessions.values()][0];
  const runtime = [...manager.partitions.values()][0];
  const previous = new Map(session.partitions);

  const rejected = await manager.fetch(2, fetchRequest(topicId, {
    shareSessionEpoch: 1,
    topics: [{ topicId, partitions: [{ partitionIndex: 1, acknowledgementBatches: [] }] }],
    forgottenTopicsData: [{ topicId, partitions: [0, -1] }],
  }), 'connection', signal);

  assert.equal(rejected.errorCode, 42);
  assert.equal(session.epoch, 1);
  assert.deepEqual(session.partitions, previous);
  const final = await manager.fetch(2, fetchRequest(topicId, {
    shareSessionEpoch: -1, topics: [],
  }), 'connection', signal);
  assert.equal(final.errorCode, 0);
  assert.equal(runtime.locks.length, 0);
});

test('a failed share session replacement retains the original session and locks', async (t) => {
  const { topicId, manager, stateClient } = await createShareFixture(t, { recordLockDurationMs: 10_000 });
  const signal = new AbortController().signal;
  await manager.fetch(2, fetchRequest(topicId), 'original', signal);
  const session = [...manager.sessions.values()][0];
  const runtime = [...manager.partitions.values()][0];
  const writeState = stateClient.writeState.bind(stateClient);
  stateClient.writeState = () => ({ errorCode: 15 });

  const failed = await manager.fetch(2, fetchRequest(topicId), 'replacement', signal);
  assert.equal(failed.errorCode, 15);
  assert.equal([...manager.sessions.values()][0], session);
  assert.equal(runtime.locks[0]?.memberId, 'reader-one');

  stateClient.writeState = writeState;
  const retried = await manager.fetch(2, fetchRequest(topicId), 'replacement', signal);
  assert.equal(retried.errorCode, 0);
  assert.equal(retried.responses[0].partitions[0].acquiredRecords[0].deliveryCount, 2);
});
