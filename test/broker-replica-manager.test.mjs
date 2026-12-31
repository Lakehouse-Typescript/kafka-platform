import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import test from 'node:test';
import { KafkaDecoder, KafkaEncoder } from '../dist/protocol/codec.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';
import { decodeFetchRequest, encodeFetchResponse, fetchApiKey } from '../dist/protocol/fetch.js';
import { KafkaFrameDecoder, encodeFrame, requestHeaderVersionForApi } from '../dist/protocol/frame.js';
import { KafkaReplicaManager } from '../dist/broker/replica-manager.js';
import { KafkaReplicaProgressTracker } from '../dist/broker/replica-progress-tracker.js';
import { kafkaStorageError, notLeaderOrFollower, unknownTopicId } from '../dist/protocol/error-codes.js';

test('replica reassignment drops failure history for removed partitions', async () => {
  const keys = [0, 1].map((partition) => `orders\0${partition}`);
  const metadata = [
    { leaderId: 2, replicas: [1, 2], isr: [1, 2] },
    { leaderId: 1, replicas: [1, 2], isr: [1, 2] },
  ];
  const manager = createReplicaManager({
    nodeId: 1, brokers: [{ nodeId: 2, host: 'localhost', port: 9092 }],
    logManager: {
      listTopics: () => [{ name: 'orders', partitions: [{}, {}] }],
      getTopicPartitionMetadata: () => metadata,
    },
  });
  const worker = {
    key: '2:0', leaderId: 2, controller: new AbortController(), task: Promise.resolve(),
    partitions: new Map(keys.map((key, partition) => [key, { key, partition }])),
    partitionFailuresReported: new Set(keys),
    partitionFailureSince: new Map(keys.map((key) => [key, 100])),
  };
  manager.workers.set(worker.key, worker);
  try {
    manager.reconcileWorkers();
    assert.deepEqual([...worker.partitions.keys()], [keys[0]]);
    assert.deepEqual([...worker.partitionFailuresReported], [keys[0]]);
    assert.deepEqual([...worker.partitionFailureSince], [[keys[0], 100]]);
  } finally {
    await manager.close();
  }
});

function createReplicaManager(options) {
  options.logManager.getTopicPartitionMetadataForPartition ??= (topic, partition) =>
    options.logManager.getTopicPartitionMetadata(topic)[partition];
  return new KafkaReplicaManager({ onLog: () => {}, ...options });
}

function getBrokerRegistration(nodeId) {
  return nodeId === 1 ? { brokerEpoch: 42n } : undefined;
}

test('replica fetch reports a top-level broker error and accepts a later response', async () => {
  const manager = createReplicaManager({
    nodeId: 1, brokers: [], logManager: {}, getBrokerEpoch: () => 42n, maxBatchBytes: 1_000_000,
  });
  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const topics = new Map([['orders', { topicId, name: null, partitions: [{
    partitionIndex: 0, currentLeaderEpoch: 2, fetchOffset: 3n, lastFetchedEpoch: 2,
    logStartOffset: 0n, maxBytes: 1_000,
  }] }]]);
  let attempts = 0;
  const connection = {
    async request(request) {
      assert.equal(request.apiKey, fetchApiKey);
      const decoded = decodeFetchRequest(request.apiVersion, request.body);
      assert.equal(decoded.topics[0].topicId, topicId);
      assert.equal(decoded.topics[0].partitions[0].fetchOffset, 3n);
      return { body: encodeFetchResponse(request.apiVersion, [], {
        throttleTimeMs: 0, errorCode: ++attempts === 1 ? 70 : 0, sessionId: 0,
      }) };
    },
  };
  try {
    await assert.rejects(manager.requestReplicaFetch(connection, 16, topics), /Fetch failed with error code 70/u);
    assert.equal((await manager.requestReplicaFetch(connection, 16, topics)).errorCode, 0);
    assert.equal(attempts, 2);
  } finally {
    await manager.close();
  }
});

test('replica selection reads logs once per topic per pass and rechecks the fetched partition', async () => {
  let reads = 0;
  let epoch = 1;
  const metadataReads = [];
  const logManager = {
    getTopic() { reads++; return [{}, {}]; },
    getTopicPartitionMetadata() { assert.fail('unexpected topic-wide metadata scan'); },
    getTopicPartitionMetadataForPartition(topic, partition) {
      metadataReads.push([topic, partition]);
      return { leaderId: 2, leaderEpoch: epoch, replicas: [1, 2] };
    },
  };
  const manager = createReplicaManager({ nodeId: 1, brokers: [], logManager });
  const targets = ['orders', 'events'].flatMap((topic) =>
    [0, 1].map((partition) => ({ topic, partition, key: topic + partition })));
  const worker = {
    leaderId: 2, controller: new AbortController(),
    partitions: new Map(targets.map((target) => [target.key, target])),
  };
  const selected = manager.collectEligibleReplicaTargets(worker, new Map(), 10);
  assert.equal(selected.targets.length, 4);
  assert.equal(reads, 2);
  assert.equal(metadataReads.length, 4);
  epoch++;
  await manager.applyFetchedPartition(worker, selected.targets[1], { errorCode: kafkaStorageError });
  assert.deepEqual(metadataReads.at(-1), ['orders', 1]);
  assert.equal(metadataReads.length, 5);
  const retryAfter = new Map(targets.slice(0, 2).map(({ key }) => [key, 100]));
  const next = manager.collectEligibleReplicaTargets(worker, retryAfter, 20);
  assert.equal(next.targets.length, 2);
  assert.equal(next.activeTargetKeys.size, 4);
  assert.equal(reads, 3);
  assert.equal(next.targets[0].metadata.leaderEpoch, 2);
  await manager.close();
});

test('idle follower fetches skip config reads and advancing fetches recheck minimum ISR', async () => {
  const tracker = new KafkaReplicaProgressTracker({ nodeId: 1, minInSyncReplicas: 1 });
  const log = {
    logEndOffset: 3n, highWatermark: 3n,
    async advanceHighWatermark(next) { this.highWatermark = next; },
  };
  let reads = 0;
  let minimum = 2;
  const manager = {
    getTopicConfigValues() { reads++; return new Map([['min.insync.replicas', String(minimum)]]); },
    notifyRecordsAppended() {},
  };
  const metadata = { replicas: [1, 2], isr: [1, 2] };
  const advance = (offset) => tracker.advanceFollowerHighWatermark(
    'orders', 'key', metadata, log, manager, new Map([[2, offset]]),
  );
  await advance(3n);
  log.logEndOffset = 4n;
  await advance(3n);
  assert.equal(reads, 0);
  metadata.isr = [1];
  tracker.canReplicaRejoinIsr = () => false;
  await advance(4n);
  assert.equal(log.highWatermark, 3n);
  minimum = 1;
  await advance(4n);
  assert.equal(log.highWatermark, 4n);
  assert.equal(reads, 2);
  await tracker.stop();
});

test('stale follower epochs discard progress without advancing the high watermark', async (t) => {
  const metadata = { leaderId: 1, leaderEpoch: 2, replicas: [1, 2], isr: [1, 2] };
  let notifications = 0;
  const manager = {
    getTopicId: () => 'orders-id',
    getBrokerRegistration: (id) => ({ brokerEpoch: id === 2 ? 20n : 10n }),
    getTopicConfigValues: () => new Map(),
    notifyRecordsAppended: () => {notifications += 1;},
  };
  const log = {
    logEndOffset: 10n, logStartOffset: 0n, highWatermark: 2n,
    async advanceHighWatermark(offset) {this.highWatermark = offset;},
  };
  const tracker = new KafkaReplicaProgressTracker({
    nodeId: 1, replicaLagTimeMaxMs: 10_000, minInSyncReplicas: 1, isClosing: () => false,
  });
  const refreshes = [];
  t.mock.method(tracker, 'refreshInSyncReplicas', async (...args) => {refreshes.push(args);});
  const key = tracker.partitionKey('orders', 0, manager);
  const fetch = (epoch, offset, start) =>
    tracker.recordFollowerFetch('orders', 0, 2, epoch, offset, start, metadata, log, manager);
  await fetch(20n, 4n, 1n);
  assert.equal(log.highWatermark, 4n);
  assert.equal(tracker.logStartOffsetLowWatermark('orders', 0, metadata, log, manager), 0n);
  await fetch(19n, 8n, 2n);
  for (const progress of [tracker.replicaFetchOffsets, tracker.replicaLogStartOffsets,
    tracker.replicaFetchContactTimes, tracker.replicaFetchLeaderEndOffsets, tracker.replicaLastCaughtUpTimes]) {
    assert.equal(progress.get(key)?.has(2), false);
  }
  assert.equal(log.highWatermark, 4n);
  await fetch(20n, 12n, 2n);
  assert.equal(tracker.replicaFetchOffsets.get(key).get(2), 10n);
  assert.equal(log.highWatermark, 10n);
  assert.equal(tracker.replicaLogStartOffsets.get(key).get(2), 2n);
  assert.equal(refreshes.length, 3);
  assert.ok(notifications >= 3);
  await tracker.stop();
});

test('waiting for a replicated log start observes notifications, cancellation and deadlines', async () => {
  const metadata = { leaderId: 1, replicas: [1, 2], isr: [1, 2] };
  const log = { logStartOffset: 0n };
  let lowWatermark = 0n;
  let wakes = 0;
  const manager = {
    getTopicPartitionMetadata: () => [metadata],
    getTopicPartitionMetadataForPartition: (_name, partition) => partition === 0 ? metadata : undefined,
    dataGeneration: 0,
    async waitForDataAfter() {wakes += 1; lowWatermark = 5n;},
  };
  const tracker = new KafkaReplicaProgressTracker({
    nodeId: 1, logStartOffsetLowWatermark: () => lowWatermark,
  });
  const signal = new AbortController();
  const wait = (deadline) => tracker.waitForLogStartOffset('orders', 0, 5n, metadata, log, manager, deadline, signal.signal);
  assert.equal(await wait(Date.now() + 10_000), true);
  assert.equal(wakes, 1);
  lowWatermark = 0n;
  assert.equal(await wait(Date.now() - 1), false);
  signal.abort();
  assert.equal(await wait(Date.now() + 10_000), false);
  assert.equal(wakes, 1);
});

test('replica refreshes coalesce repeated partitions and bound concurrent work', async (t) => {
  const concurrencyLimit = 32;
  const tracker = new KafkaReplicaProgressTracker({
    nodeId: 1, replicaLagTimeMaxMs: 10_000, isClosing: () => false, reportRefreshError: assert.fail,
  });
  const running = [];
  const calls = [];
  t.mock.method(tracker, 'refreshInSyncReplicasNow', async (_topic, partition) => {
    calls.push(partition);
    await new Promise((resolve) => running.push({ partition, resolve }));
  });
  const metadata = { leaderId: 1 };
  const manager = { getTopicId: () => 'orders-id' };
  const refresh = (partition) => tracker.refreshInSyncReplicas('orders', partition, metadata, {}, manager);
  const tasks = Array.from({ length: concurrencyLimit + 1 }, (_, partition) => refresh(partition));
  tasks.push(refresh(0));
  assert.deepEqual(calls, Array.from({ length: concurrencyLimit }, (_, partition) => partition));
  running[0].resolve();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(calls.at(-1), concurrencyLimit);
  running[1].resolve();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(calls.at(-1), 0);
  for (const { resolve } of running) {resolve();}
  await Promise.all(tasks);
  assert.equal(calls.filter((partition) => partition === 0).length, 2);
  await tracker.stop();
});

test('replica refresh releases its slot when error reporting fails', async (t) => {
  const failure = new Error('refresh failed');
  const reportingFailure = new Error('report failed');
  const tracker = new KafkaReplicaProgressTracker({
    nodeId: 1, replicaLagTimeMaxMs: 10_000, isClosing: () => false,
    reportRefreshError: (cause) => {assert.equal(cause, failure); throw reportingFailure;},
  });
  const run = t.mock.method(tracker, 'refreshInSyncReplicasNow', async () => {throw failure;});
  const refresh = () => tracker.refreshInSyncReplicas('orders', 0, { leaderId: 1 }, {}, { getTopicId: () => 'id' });
  await assert.rejects(refresh(), (cause) => cause === reportingFailure);
  run.mock.mockImplementation(async () => {});
  await refresh();
  await tracker.stop();
});

test('a recovering leader reports recovery before adding followers to ISR', async () => {
  const metadata = { leaderId: 1, leaderEpoch: 2, replicas: [1, 2], isr: [1] };
  let recoveryState = 1;
  const updates = [];
  const epochs = [];
  const manager = {
    getTopicId: () => 'orders-id',
    getTopicPartitionMetadata: () => [metadata],
    getTopicPartitionMetadataForPartition: (_name, partition) => partition === 0 ? metadata : undefined,
    getPartitionRecord: () => ({ leaderRecoveryState: recoveryState }),
    getBrokerRegistration: () => ({ brokerEpoch: 1n, fenced: false, inControlledShutdown: false }),
  };
  const tracker = new KafkaReplicaProgressTracker({
    nodeId: 1,
    getBrokerEpoch: () => 99n,
    replicaLagTimeMaxMs: 10_000,
    isClosing: () => false,
    submitInSyncReplicaChange: async (_topic, _id, _partition, _metadata, isr, states) => {
      updates.push(isr);
      epochs.push(states);
    },
  });
  const log = { logEndOffset: 0n, highWatermark: 0n, logStartOffset: 0n, endOffsetForLeaderEpoch: () => undefined };
  const key = tracker.partitionKey('orders', 0, manager);
  tracker.replicaFetchOffsets.set(key, new Map([[2, 0n]]));
  tracker.replicaFetchContactTimes.set(key, new Map([[2, Date.now()]]));
  tracker.replicaLastCaughtUpTimes.set(key, new Map([[2, Date.now()]]));
  tracker.partitionLeaderEpochs.set(key, 2);
  await tracker.refreshInSyncReplicasNow('orders', 0, metadata, log, manager);
  assert.deepEqual(updates, [[1]]);
  recoveryState = 0;
  await tracker.refreshInSyncReplicasNow('orders', 0, metadata, log, manager);
  assert.deepEqual(updates, [[1], [1, 2]]);
  assert.equal(epochs[0][0].brokerEpoch, 99n);
  metadata.isr = [2, 1];
  await tracker.refreshInSyncReplicasNow('orders', 0, metadata, log, manager);
  assert.deepEqual(updates, [[1], [1, 2]]);
});

test('a follower can rejoin ISR after reaching the high watermark during continuous writes', async () => {
  const metadata = { leaderId: 1, leaderEpoch: 2, replicas: [1, 2], isr: [1] };
  const manager = {
    getTopicId: () => 'orders-id',
    getTopicPartitionMetadataForPartition: () => metadata,
    getPartitionRecord: () => undefined,
    getBrokerRegistration: () => ({ brokerEpoch: 20n, fenced: false, inControlledShutdown: false }),
  };
  const updates = [];
  const tracker = new KafkaReplicaProgressTracker({
    nodeId: 1, replicaLagTimeMaxMs: 1_000, isClosing: () => false,
    submitInSyncReplicaChange: async (_topic, _id, _partition, _metadata, isr) => {updates.push(isr);},
  });
  const log = { logEndOffset: 10n, highWatermark: 5n, logStartOffset: 0n,
    endOffsetForLeaderEpoch: () => ({ endOffset: 4n }) };
  const key = tracker.partitionKey('orders', 0, manager);
  tracker.partitionLeaderEpochs.set(key, 2);
  tracker.replicaFetchOffsets.set(key, new Map([[2, 5n]]));
  tracker.replicaFetchBrokerEpochs.set(key, new Map([[2, 20n]]));
  tracker.replicaFetchContactTimes.set(key, new Map([[2, Date.now()]]));
  tracker.replicaLastCaughtUpTimes.set(key, new Map([[2, Date.now() - 10_000]]));
  const refresh = () => tracker.refreshInSyncReplicasNow('orders', 0, metadata, log, manager);
  tracker.replicaFetchOffsets.get(key).set(2, 4n);
  await refresh();
  tracker.replicaFetchOffsets.get(key).set(2, 5n);
  tracker.replicaFetchBrokerEpochs.get(key).set(2, 19n);
  await refresh();
  tracker.replicaFetchBrokerEpochs.get(key).set(2, 20n);
  tracker.replicaFetchContactTimes.get(key).set(2, Date.now() - 10_000);
  await refresh();
  tracker.replicaFetchContactTimes.get(key).set(2, Date.now());
  assert.deepEqual(updates, []);
  await refresh();
  assert.deepEqual(updates, [[1, 2]]);
});

test('queued ISR refreshes ignore partitions that changed leaders or were deleted', async () => {
  const metadata = { leaderId: 1, leaderEpoch: 2, replicas: [1, 2], isr: [1] };
  let currentMetadata = { ...metadata, leaderId: 2, leaderEpoch: 3 };
  let topicId = 'orders-id';
  const updates = [];
  const manager = {
    getTopicId: () => topicId,
    getTopicPartitionMetadataForPartition: () => currentMetadata,
    getPartitionRecord: () => ({ leaderRecoveryState: 1 }),
    getBrokerRegistration: () => ({ brokerEpoch: 10n }),
  };
  const tracker = new KafkaReplicaProgressTracker({
    nodeId: 1, replicaLagTimeMaxMs: 10_000, isClosing: () => false,
    submitInSyncReplicaChange: async (...args) => {updates.push(args);},
  });
  const refresh = () => tracker.refreshInSyncReplicas('orders', 0, metadata, {}, manager);
  await refresh();
  assert.equal(updates.length, 0);

  currentMetadata = metadata;
  topicId = undefined;
  await refresh();
  assert.equal(updates.length, 0);

  topicId = 'orders-id';
  await refresh();
  assert.equal(updates.length, 1);
  assert.equal(updates[0][1], topicId);
  assert.deepEqual(updates[0][4], [1]);
  await tracker.stop();
});

test('replica fetch logs persistent metadata errors and clears the warning after recovery', async (t) => {
  const metadata = { partition: 0, leaderId: 2, leaderEpoch: 1, replicas: [1, 2] };
  const target = { key: 'orders\0' + 0, topic: 'orders', partition: 0, leaderId: 2 };
  const warnings = [];
  const manager = createReplicaManager({
    nodeId: 1, brokers: [],
    logManager: { getTopicPartitionMetadata: () => [metadata] },
    onLog: (event) => warnings.push(event),
  });
  const worker = { leaderId: 2, controller: new AbortController(), partitionFailuresReported: new Set() };
  const candidate = { target, metadata, log: {}, topicKey: 'name:orders' };
  const retryAfter = new Map();
  const fetch = (errorCode) => manager.applyReplicaFetchCandidate(worker, candidate,
    new Map([['name:orders\0' + 0, { errorCode }]]), retryAfter, worker.controller.signal);
  for (const errorCode of [notLeaderOrFollower, unknownTopicId, kafkaStorageError]) {
    await fetch(errorCode);
  }
  assert.equal(warnings.length, 0);
  assert.ok(retryAfter.has(target.key));
  worker.partitionFailureSince.set(target.key, Date.now() - 11_000);
  await fetch(kafkaStorageError);
  await fetch(kafkaStorageError);
  assert.equal(warnings.length, 1);
  t.mock.method(manager, 'applySuccessfulReplicaFetch', async () => {});
  await fetch(0);
  assert.equal(worker.partitionFailureSince.has(target.key), false);
  assert.equal(worker.partitionFailuresReported.has(target.key), false);
  assert.equal(retryAfter.has(target.key), false);
});

test('replica manager starts once, skips unavailable or ineligible replicas, and closes idempotently', async () => {
  let topicListReads = 0;
  const partitions = [
    undefined,
    { leaderId: -1, replicas: [1] },
    { leaderId: 1, replicas: [1] },
    { leaderId: 2, replicas: [2] },
    { leaderId: 3, replicas: [1, 3] },
  ];
  const logManager = {
    listTopics: () => {
      topicListReads += 1;
      return [{ name: 'orders', partitions: [undefined, {}, {}, {}, {}] }];
    },
    getTopicPartitionMetadata: () => partitions.map((metadata, partition) => metadata && ({
      partition,
      ...metadata,
    })),
  };
  const manager = createReplicaManager({
    nodeId: 1,
    brokers: [],
    logManager,
    maxBatchBytes: 1_000_000,
  });

  manager.start();
  manager.start();
  await manager.close();
  await manager.close();
  manager.start();
  assert.equal(topicListReads, 1);
});

test('replica manager closes an in-flight follower connection when its leader is unavailable', async () => {
  const partitionLog = {};
  const metadata = { partition: 0, leaderId: 2, leaderEpoch: 0, replicas: [1, 2] };
  const logManager = {
    listTopics: () => [{ name: 'orders', partitions: [partitionLog] }],
    getTopicPartitionMetadata: () => [metadata],
    getTopic: () => [partitionLog],
    getBrokerRegistration,
    getTopicId: () => 'AQEBAQEBAQEBAQEBAQEBAQ',
  };
  const manager = createReplicaManager({
    nodeId: 1,
    brokers: [{ nodeId: 2, host: '127.0.0.1', port: 1 }],
    logManager,
    maxBatchBytes: 1_000_000,
  });
  manager.start();
  await manager.close();
});

test('replica worker rejects incomplete connection and Fetch responses', async () => {
  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const log = {
    logEndOffset: 0n,
    highWatermark: 0n,
    logStartOffset: 0n,
    latestLeaderEpoch: undefined,
  };
  const metadata = { partition: 0, leaderId: 2, leaderEpoch: 1, replicas: [1, 2] };
  let resolvedTopicId = topicId;
  const warnings = [];
  const logManager = {
    getTopicPartitionMetadata: () => [metadata],
    getTopic: () => [log],
    getBrokerRegistration,
    getTopicId: () => resolvedTopicId,
  };
  const manager = createReplicaManager({
    nodeId: 1,
    brokers: [{ nodeId: 2, host: '127.0.0.1', port: 9092 }],
    logManager,
    maxBatchBytes: 1_000_000,
    onLog: (event) => warnings.push(event),
  });

  const runWith = async (fetchApiVersion, response, topicIdForRun = topicId) => {
    resolvedTopicId = topicIdForRun === null ? undefined : topicIdForRun;
    const controller = new AbortController();
    const requests = [];
    const connection = {
      async request(request) {
        requests.push(request);
        return { body: response };
      },
      close() { controller.abort(); },
    };
    const worker = {
      topic: 'orders',
      partition: 0,
      leaderId: 2,
      controller,
      connection,
      fetchApiVersion,
    };
    const task = manager.runWorker(worker);
    const abortTimer = setTimeout(() => controller.abort(), 50);
    try {
      await task;
    } finally {
      clearTimeout(abortTimer);
    }
    assert.equal(controller.signal.aborted, true);
    assert.equal(worker.connection, undefined);
    return requests;
  };

  assert.deepEqual(await runWith(undefined, new Uint8Array()), []);
  assert.deepEqual(await runWith(13, new Uint8Array(), null), []);
  assert.equal((await runWith(16, encodeFetchResponse(16, []))).length, 1);
  assert.equal((await runWith(16, encodeFetchResponse(16, [{
    topicId,
    partitions: [{
      partitionIndex: 0,
      errorCode: 5,
      highWatermark: 0n,
      lastStableOffset: 0n,
      logStartOffset: 0n,
      abortedTransactions: [],
      preferredReadReplica: -1,
      records: null,
    }],
  }]))).length, 1);
  assert.equal(warnings.length, 4);
  assert.ok(warnings.every(({ level, component }) => level === 'warn' && component === 'replica'));
});

test('replica worker reports one warning during a continuous fetch failure period', async (t) => {
  let connectionAttempts = 0;
  const server = createServer((socket) => {
    connectionAttempts += 1;
    socket.destroy();
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  assert.ok(address && typeof address !== 'string');

  const warnings = [];
  const log = { logEndOffset: 0n, highWatermark: 0n, logStartOffset: 0n };
  const manager = createReplicaManager({
    nodeId: 1,
    brokers: [{ nodeId: 2, host: '127.0.0.1', port: address.port }],
    logManager: {
      getTopicPartitionMetadata: () => [{ partition: 0, leaderId: 2, leaderEpoch: 1, replicas: [1, 2] }],
      getTopic: () => [log],
      getBrokerRegistration,
      getTopicId: () => 'AQEBAQEBAQEBAQEBAQEBAQ',
    },
    maxBatchBytes: 1_000_000,
    onLog: (event) => warnings.push(event),
  });
  const worker = {
    topic: 'orders',
    partition: 0,
    leaderId: 2,
    controller: new AbortController(),
    connection: undefined,
    fetchApiVersion: undefined,
    failureReported: false,
  };
  const task = manager.runWorker(worker);
  t.after(async () => {
    worker.controller.abort();
    await task;
    await manager.close();
    await new Promise((resolve) => server.close(() => resolve()));
  });

  const deadline = Date.now() + 2_000;
  while (connectionAttempts < 2 && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  await new Promise((resolve) => setTimeout(resolve, 50));
  worker.controller.abort();
  await task;

  assert.ok(connectionAttempts >= 2);
  assert.equal(warnings.length, 1);
  assert.equal(warnings[0]?.component, 'replica');
});

test('replica worker exits when local partition metadata or its leader is unavailable', async () => {
  const localLog = { logEndOffset: 0n };
  const runWorker = async ({ metadata, log = localLog, brokers = [{ nodeId: 2, host: '127.0.0.1', port: 9092 }] }) => {
    const logManager = {
      getTopicPartitionMetadata: () => metadata === undefined ? [] : [metadata],
      getTopic: () => log === null ? [] : [log],
    };
    const manager = createReplicaManager({
      nodeId: 1,
      brokers,
      logManager,
      maxBatchBytes: 1_000_000,
    });
    const worker = {
      topic: 'orders',
      partition: 0,
      leaderId: 2,
      controller: new AbortController(),
      connection: undefined,
      fetchApiVersion: undefined,
    };
    await manager.runWorker(worker);
    assert.equal(worker.connection, undefined);
  };

  await runWorker({});
  await runWorker({ metadata: { leaderId: 2, replicas: [1, 2] }, log: null });
  await runWorker({ metadata: { leaderId: 3, replicas: [1, 2] } });
  await runWorker({ metadata: { leaderId: 2, replicas: [2] } });
  await runWorker({ metadata: { leaderId: 2, replicas: [1, 2] }, brokers: [] });
});

test('replica manager negotiates Fetch and applies follower records and watermarks', async (t) => {
  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const leaderFrames = [];
  const server = createServer((socket) => {
    const frames = new KafkaFrameDecoder();
    socket.on('data', (chunk) => {
      for (const frame of frames.push(chunk)) {
        const request = new KafkaDecoder(frame);
        const apiKey = request.readInt16();
        const apiVersion = request.readInt16();
        const correlationId = request.readInt32();
        leaderFrames.push({ apiKey, apiVersion });
        let body;
        if (apiKey === 18) {
          body = new KafkaEncoder().writeInt16(0).writeArray([{ apiKey: fetchApiKey, minVersion: 12, maxVersion: 16 }],
            (version, output) => output.writeInt16(version.apiKey).writeInt16(version.minVersion).writeInt16(version.maxVersion))
            .toUint8Array();
        } else {
          body = encodeFetchResponse(apiVersion, [{
            topicId,
            partitions: [{
              partitionIndex: 0,
              errorCode: 0,
              highWatermark: 1n,
              lastStableOffset: 1n,
              logStartOffset: 0n,
              abortedTransactions: [],
              preferredReadReplica: -1,
              records: leaderFrames.filter(({ apiKey: key }) => key === fetchApiKey).length === 1
                ? encodeRecordBatch([{ key: 'replicated', value: 'value' }], 1_000_000, {
                  baseTimestamp: 1,
                  partitionLeaderEpoch: 0,
                })
                : null,
            }],
          }], { throttleTimeMs: 0, errorCode: 0, sessionId: 0 });
        }
        const response = new KafkaEncoder().writeInt32(correlationId);
        if (apiKey === fetchApiKey && apiVersion >= 6) {
          response.writeTaggedFields();
        }
        socket.write(encodeFrame(response.writeRawBytes(body).toUint8Array()));
      }
    });
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  const partitionLog = {
    logEndOffset: 0n,
    highWatermark: 0n,
    logStartOffset: 0n,
    latestLeaderEpoch: undefined,
    async appendAsFollower(records, leaderEpoch) {
      assert.ok(records.byteLength > 0);
      this.logEndOffset = 1n;
      this.latestLeaderEpoch = leaderEpoch;
    },
    async advanceHighWatermark(offset) {
      this.highWatermark = offset;
    },
  };
  const metadata = { partition: 0, leaderId: 2, leaderEpoch: 1, replicas: [1, 2] };
  let notified = 0;
  const logManager = {
    listTopics: () => [{ name: 'orders', partitions: [partitionLog] }],
    getTopicPartitionMetadata: () => [metadata],
    getTopic: () => [partitionLog],
    getBrokerRegistration,
    getTopicId: () => topicId,
    notifyRecordsAppended: () => { notified += 1; },
  };
  const manager = createReplicaManager({
    nodeId: 1,
    brokers: [{ nodeId: 2, host: '127.0.0.1', port: address.port }],
    logManager,
    maxBatchBytes: 1_000_000,
  });
  t.after(async () => {
    await manager.close();
    await new Promise((resolve) => server.close(() => resolve()));
  });

  manager.start();
  const deadline = Date.now() + 2_000;
  while (partitionLog.highWatermark < 1n && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.equal(partitionLog.logEndOffset, 1n);
  assert.equal(partitionLog.highWatermark, 1n);
  assert.deepEqual(leaderFrames.slice(0, 2), [{ apiKey: 18, apiVersion: 0 }, { apiKey: 1, apiVersion: 16 }]);
  assert.ok(notified >= 2);
});

test('replica manager fetches multiple local partitions together from one leader', async (t) => {
  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  let connectionCount = 0;
  const fetchRequests = [];
  const replicaStates = [];
  const server = createServer((socket) => {
    connectionCount += 1;
    const frames = new KafkaFrameDecoder();
    socket.on('data', (chunk) => {
      for (const frame of frames.push(chunk)) {
        const request = new KafkaDecoder(frame);
        const apiKey = request.readInt16();
        const apiVersion = request.readInt16();
        const correlationId = request.readInt32();
        const headerVersion = requestHeaderVersionForApi(apiKey, apiVersion);
        request.readNullableString();
        if (headerVersion === 2) {
          request.readTaggedFields();
        }
        let body;
        if (apiKey === 18) {
          body = new KafkaEncoder().writeInt16(0).writeArray([
            { apiKey: fetchApiKey, minVersion: 12, maxVersion: 16 },
          ], (version, output) => output.writeInt16(version.apiKey)
            .writeInt16(version.minVersion)
            .writeInt16(version.maxVersion)).toUint8Array();
        } else {
          const decodedRequest = decodeFetchRequest(apiVersion, request.readRawBytes(request.remaining));
          replicaStates.push([decodedRequest.replicaId, decodedRequest.replicaEpoch]);
          const requestedPartitions = decodedRequest.topics.flatMap((topic) =>
            topic.partitions.map(({ partitionIndex }) => partitionIndex));
          fetchRequests.push(requestedPartitions);
          body = encodeFetchResponse(apiVersion, [{
            topicId,
            partitions: requestedPartitions.map((partitionIndex) => ({
              partitionIndex,
              errorCode: 0,
              highWatermark: 1n,
              lastStableOffset: 1n,
              logStartOffset: 0n,
              abortedTransactions: [],
              preferredReadReplica: -1,
              records: encodeRecordBatch([{ key: `key-${partitionIndex}`, value: 'value' }], 1_000_000, {
                baseOffset: 0n,
                baseTimestamp: 1,
                partitionLeaderEpoch: 0,
              }),
            })),
          }], { throttleTimeMs: 0, errorCode: 0, sessionId: 0 });
        }
        const response = new KafkaEncoder().writeInt32(correlationId);
        if (apiKey === fetchApiKey && apiVersion >= 6) {
          response.writeTaggedFields();
        }
        socket.write(encodeFrame(response.writeRawBytes(body).toUint8Array()));
      }
    });
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  const makeLog = (failFirstAppend = false) => {
    let appendAttempts = 0;
    return {
      logEndOffset: 0n,
      highWatermark: 0n,
      logStartOffset: 0n,
      latestLeaderEpoch: undefined,
      async appendAsFollower(records, leaderEpoch) {
        assert.ok(records.byteLength > 0);
        appendAttempts += 1;
        if (failFirstAppend && appendAttempts === 1) {
          throw new Error('partition disk failure');
        }
        this.logEndOffset = 1n;
        this.latestLeaderEpoch = leaderEpoch;
      },
      async advanceHighWatermark(offset) {
        this.highWatermark = offset;
      },
    };
  };
  const partitionLogs = [makeLog(true), makeLog()];
  const metadata = partitionLogs.map((_, partition) => ({
    partition,
    leaderId: 2,
    leaderEpoch: 1,
    replicas: [1, 2],
  }));
  const logManager = {
    listTopics: () => [{ name: 'orders', partitions: partitionLogs }],
    getTopicPartitionMetadata: () => metadata,
    getTopic: () => partitionLogs,
    getBrokerRegistration,
    getTopicId: () => topicId,
    notifyRecordsAppended() {},
  };
  const warnings = [];
  const manager = createReplicaManager({
    nodeId: 1,
    brokers: [{ nodeId: 2, host: '127.0.0.1', port: address.port }],
    logManager,
    maxBatchBytes: 1_000_000,
    getBrokerEpoch: () => 99n,
    onLog: (event) => warnings.push(event),
  });
  t.after(async () => {
    await manager.close();
    await new Promise((resolve) => server.close(() => resolve()));
  });

  manager.start();
  const deadline = Date.now() + 2_000;
  while (partitionLogs[1].highWatermark < 1n && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.deepEqual(fetchRequests[0], [0, 1]);
  assert.deepEqual(replicaStates[0], [1, 99n]);
  assert.equal(partitionLogs[0].logEndOffset, 0n);
  assert.equal(partitionLogs[0].highWatermark, 0n);
  assert.equal(partitionLogs[1].logEndOffset, 1n);
  assert.equal(partitionLogs[1].highWatermark, 1n);
  assert.equal(warnings.length, 1);
  assert.match(warnings[0].message, /orders-0/u);
  assert.equal(connectionCount, 1);
});

test('replica manager reconciles divergent epochs, out-of-range offsets, and failed fetch responses', async (t) => {
  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const requests = [];
  let fetchCount = 0;
  const server = createServer((socket) => {
    const frames = new KafkaFrameDecoder();
    socket.on('data', (chunk) => {
      for (const frame of frames.push(chunk)) {
        const request = new KafkaDecoder(frame);
        const apiKey = request.readInt16();
        const apiVersion = request.readInt16();
        const correlationId = request.readInt32();
        requests.push({ apiKey, apiVersion });
        let body;
        if (apiKey === 18) {
          body = new KafkaEncoder().writeInt16(0).writeArray([{ apiKey: fetchApiKey, minVersion: 12, maxVersion: 16 }],
            (version, output) => output.writeInt16(version.apiKey).writeInt16(version.minVersion).writeInt16(version.maxVersion))
            .toUint8Array();
        } else {
          fetchCount += 1;
          const partition = {
            partitionIndex: 0,
            errorCode: 0,
            highWatermark: 1n,
            lastStableOffset: 1n,
            logStartOffset: 0n,
            abortedTransactions: [],
            preferredReadReplica: -1,
            records: null,
          };
          if (fetchCount === 1) {
            partition.divergingEpoch = { epoch: 5, endOffset: 2n };
          } else if (fetchCount === 2) {
            partition.divergingEpoch = { epoch: 7, endOffset: 2n };
          } else if (fetchCount === 3) {
            partition.errorCode = 1;
            partition.highWatermark = 1n;
            partition.logStartOffset = 0n;
          } else if (fetchCount === 4) {
            partition.errorCode = 1;
            partition.highWatermark = 3n;
            partition.logStartOffset = 3n;
          }
          body = encodeFetchResponse(apiVersion, fetchCount === 5 ? [] : [{
            topicId,
            partitions: [partition],
          }], { throttleTimeMs: 0, errorCode: 0, sessionId: 0 });
        }
        const response = new KafkaEncoder().writeInt32(correlationId);
        if (apiKey === fetchApiKey && apiVersion >= 6) {
          response.writeTaggedFields();
        }
        socket.write(encodeFrame(response.writeRawBytes(body).toUint8Array()));
      }
    });
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  assert.ok(address && typeof address !== 'string');

  const partitionLog = {
    logEndOffset: 4n,
    highWatermark: 1n,
    logStartOffset: 0n,
    latestLeaderEpoch: 6,
    endOffsetForEpoch() { return { epoch: 5, endOffset: 3n }; },
    hasLeaderEpoch(epoch) { return epoch === 5; },
    async truncateTo(offset) {
      this.logEndOffset = offset;
      if (this.highWatermark > offset) {this.highWatermark = offset;}
    },
    async advanceHighWatermark(offset) { this.highWatermark = offset; },
    async advanceLogStartOffset(offset) { this.logStartOffset = offset; },
  };
  const metadata = { partition: 0, leaderId: 2, leaderEpoch: 1, replicas: [1, 2] };
  const fullTruncations = [];
  const notifications = [];
  const logManager = {
    listTopics: () => [{ name: 'orders', partitions: [partitionLog] }],
    getTopicPartitionMetadata: () => [metadata],
    getTopic: () => [partitionLog],
    getBrokerRegistration,
    getTopicId: () => topicId,
    async truncateReplicaFullyAndStartAt(topic, partition, offset) {
      fullTruncations.push({ topic, partition, offset });
      partitionLog.logEndOffset = offset;
      partitionLog.logStartOffset = offset;
      partitionLog.highWatermark = offset;
    },
    notifyRecordsAppended: () => notifications.push(fetchCount),
  };
  const manager = createReplicaManager({
    nodeId: 1,
    brokers: [{ nodeId: 2, host: '127.0.0.1', port: address.port }],
    logManager,
    maxBatchBytes: 1_000_000,
  });
  t.after(async () => {
    await manager.close();
    await new Promise((resolve) => server.close(() => resolve()));
  });

  manager.start();
  const deadline = Date.now() + 2_000;
  while (fetchCount < 5 && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.equal(fetchCount, 5);
  assert.deepEqual(partitionLog.logEndOffset, 3n);
  assert.deepEqual(partitionLog.logStartOffset, 3n);
  assert.deepEqual(fullTruncations, [{ topic: 'orders', partition: 0, offset: 3n }]);
  assert.ok(notifications.length >= 2);
  assert.deepEqual(requests.slice(0, 2), [{ apiKey: 18, apiVersion: 0 }, { apiKey: 1, apiVersion: 16 }]);
  metadata.leaderId = 3;
  manager.reconcileWorkers();
  assert.equal(manager.workers.size, 0);
  await manager.close();
});

test('replica worker repairs diverging offsets and advances follower log watermarks', async () => {
  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';

  const runWorker = async ({ log, response, afterResponse = () => {}, metadataAfterResponse }) => {
    const metadata = { partition: 0, leaderId: 2, leaderEpoch: 1, replicas: [1, 2] };
    let metadataReads = 0;
    const controller = new AbortController();
    let requests = 0;
    const logManager = {
      getTopicPartitionMetadata: () => {
        metadataReads += 1;
        if (metadataReads > 1 && metadataAfterResponse) {return [metadataAfterResponse];}
        return [metadata];
      },
      getTopic: () => [log],
      getBrokerRegistration,
      getTopicId: () => topicId,
      truncateReplicaFullyAndStartAt: async (...args) => afterResponse('truncate', args),
      notifyRecordsAppended: () => afterResponse('notify', []),
    };
    const manager = createReplicaManager({
      nodeId: 1,
      brokers: [{ nodeId: 2, host: '127.0.0.1', port: 9092 }],
      logManager,
      maxBatchBytes: 1_000_000,
    });
    const worker = {
      topic: 'orders',
      partition: 0,
      leaderId: 2,
      controller,
      connection: {
        async request() {
          requests += 1;
          if (requests > 1) {
            controller.abort();
            return { body: encodeFetchResponse(16, []) };
          }
          return { body: encodeFetchResponse(16, [{ topicId, partitions: [response] }]) };
        },
        close() { controller.abort(); },
      },
      fetchApiVersion: 16,
    };
    await manager.runWorker(worker);
    return { requests, metadataReads };
  };

  const divergentActions = [];
  const divergentLog = {
    logEndOffset: 4n,
    highWatermark: 3n,
    logStartOffset: 3n,
    latestLeaderEpoch: 6,
    endOffsetForEpoch: () => ({ epoch: 5, endOffset: 1n }),
    hasLeaderEpoch: () => true,
  };
  await runWorker({
    log: divergentLog,
    response: {
      partitionIndex: 0,
      errorCode: 0,
      highWatermark: 3n,
      lastStableOffset: 3n,
      logStartOffset: 2n,
      abortedTransactions: [],
      preferredReadReplica: -1,
      records: null,
      divergingEpoch: { epoch: 5, endOffset: 2n },
    },
    afterResponse: (kind, args) => divergentActions.push({ kind, args }),
  });
  assert.deepEqual(divergentActions, [{ kind: 'truncate', args: ['orders', 0, 2n] }]);

  const recoveredOffsets = [];
  const outOfRangeLog = {
    logEndOffset: 4n,
    highWatermark: 0n,
    logStartOffset: 0n,
    latestLeaderEpoch: undefined,
    async truncateTo(offset) { this.logEndOffset = offset; },
    async advanceHighWatermark(offset) { recoveredOffsets.push(['high-watermark', offset]); this.highWatermark = offset; },
    async advanceLogStartOffset(offset) { recoveredOffsets.push(['log-start', offset]); this.logStartOffset = offset; },
  };
  await runWorker({
    log: outOfRangeLog,
    response: {
      partitionIndex: 0,
      errorCode: 1,
      highWatermark: 3n,
      lastStableOffset: 3n,
      logStartOffset: 2n,
      abortedTransactions: [],
      preferredReadReplica: -1,
      records: null,
    },
  });
  assert.deepEqual(recoveredOffsets, [['high-watermark', 3n], ['log-start', 2n]]);

  const successfulOffsets = [];
  const successfulLog = {
    logEndOffset: 2n,
    highWatermark: 1n,
    logStartOffset: 0n,
    latestLeaderEpoch: undefined,
    async advanceHighWatermark(offset) { successfulOffsets.push(['high-watermark', offset]); this.highWatermark = offset; },
    async advanceLogStartOffset(offset) { successfulOffsets.push(['log-start', offset]); this.logStartOffset = offset; },
  };
  await runWorker({
    log: successfulLog,
    response: {
      partitionIndex: 0,
      errorCode: 0,
      highWatermark: 2n,
      lastStableOffset: 2n,
      logStartOffset: 1n,
      abortedTransactions: [],
      preferredReadReplica: -1,
      records: null,
    },
  });
  assert.deepEqual(successfulOffsets, [['high-watermark', 2n], ['log-start', 1n]]);

  const metadataChangeLog = {
    logEndOffset: 0n,
    highWatermark: 0n,
    logStartOffset: 0n,
    latestLeaderEpoch: undefined,
  };
  const changedMetadata = { partition: 0, leaderId: 2, leaderEpoch: 2, replicas: [1, 2] };
  const metadataChange = await runWorker({
    log: metadataChangeLog,
    metadataAfterResponse: changedMetadata,
    response: {
      partitionIndex: 0,
      errorCode: 0,
      highWatermark: 0n,
      lastStableOffset: 0n,
      logStartOffset: 0n,
      abortedTransactions: [],
      preferredReadReplica: -1,
      records: null,
    },
  });
  assert.equal(metadataChange.requests, 2);
});

test('continuous follower fetches let each completed ISR refresh release its own callers', async (t) => {
  const tracker = new KafkaReplicaProgressTracker({
    nodeId: 1, replicaLagTimeMaxMs: 10_000, isClosing: () => false, reportRefreshError: assert.fail,
  });
  const releases = [];
  t.mock.method(tracker, 'refreshInSyncReplicasNow', () => new Promise((resolve) => releases.push(resolve)));
  const completed = [];
  const refresh = (id) => tracker.refreshInSyncReplicas('orders', 0, { leaderId: 1 }, {}, { getTopicId: () => 'id' })
    .then(() => completed.push(id));
  const first = refresh(1);
  const second = refresh(2);
  releases[0]();
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(completed, [1]);
  const third = refresh(3);
  releases[1]();
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(completed, [1, 2]);
  releases[2]();
  await Promise.all([first, second, third]);
  await tracker.stop();
});
