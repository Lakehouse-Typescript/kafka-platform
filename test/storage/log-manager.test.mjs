import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdir, mkdtemp, readFile, rm, stat, unlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { encodeKafkaMetadataSnapshot } from '../../dist/storage/metadata-snapshot.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';
import { encodeLogTruncationMarker } from '../../dist/storage/partition-log-format.js';
import { formatKafkaStorage, loadKafkaStorageDirectoryIdentity } from '../../dist/storage/storage-format.js';

const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';

async function openManager(root, overrides = {}) {
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  return KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
    ...overrides,
  });
}

test('log manager validates remote copy lag against effective local retention', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-copy-lag-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  t.after(() => rm(root, { recursive: true, force: true }));
  const options = { logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000 };
  for (const settings of [
    { logRetentionMs: 100n, logLocalRetentionMs: -2n, logRemoteCopyLagMs: 101n },
    { logRetentionBytes: 100n, logLocalRetentionBytes: -2n, logRemoteCopyLagBytes: 101n },
    { logRetentionMs: 100n, logLocalRetentionMs: 50n, logRemoteCopyLagMs: 51n },
  ]) {
    await assert.rejects(KafkaLogManager.open({ ...options, ...settings }), /remote copy lag must fit/u);
  }
  const manager = await KafkaLogManager.open({ ...options, logRetentionMs: -1n,
    logLocalRetentionMs: -2n, logRemoteCopyLagMs: 101n });
  await manager.close();
});

test('log manager accounts for metadata-log bytes and rejects gaps in the offset sequence', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-metadata-bytes-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  const batch = encodeRecordBatch([{ key: null, value: Uint8Array.of(1), timestamp: 1 }], 1_000_000);
  const oneRecord = { fetch: async () => ({ records: batch }) };
  assert.equal(await manager.metadataLogBytesBetween(oneRecord, 0n, 1n), BigInt(batch.byteLength));
  await assert.rejects(manager.metadataLogBytesBetween({ fetch: async () => ({ records: null }) }, 0n, 1n),
    /metadata log ended before offset 1/u);

  const twoRecordBatch = encodeRecordBatch([
    { key: null, value: Uint8Array.of(1), timestamp: 1 },
    { key: null, value: Uint8Array.of(2), timestamp: 2 },
  ], 1_000_000);
  await assert.rejects(manager.metadataLogBytesBetween({ fetch: async () => ({ records: twoRecordBatch }) }, 0n, 1n),
    /invalid offset sequence/u);
});

test('log manager keeps healthy partitions available when one recovered log is damaged', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-partition-isolation-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const options = {
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logSegmentBytes: 1,
    logRetentionCheckIntervalMs: 60_000,
  };
  let manager = await KafkaLogManager.open(options);
  t.after(async () => {
    await manager.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });

  const topic = 'isolated-orders';
  await manager.createTopicIfAbsent(topic, 2, 100);
  const damagedPartition = manager.getTopic(topic)?.[0];
  assert.ok(damagedPartition);
  assert.ok(manager.getTopic(topic)?.[1]);
  await damagedPartition.append(encodeRecordBatch([{ key: 'first', value: 'one', timestamp: 1 }], 1_000_000));
  await damagedPartition.append(encodeRecordBatch([{ key: 'second', value: 'two', timestamp: 2 }], 1_000_000));
  assert.equal(damagedPartition.segments.length, 2);
  const damagedPath = damagedPartition.segments[0]?.path;
  assert.ok(damagedPath);
  await manager.close();

  const damagedBytes = await readFile(damagedPath);
  damagedBytes[damagedBytes.byteLength - 1] ^= 0xff;
  await writeFile(damagedPath, damagedBytes);

  const logEvents = [];
  manager = await KafkaLogManager.open({
    ...options,
    onLog(event) { logEvents.push(event); },
  });
  const recoveredPartitions = manager.getTopic(topic);
  assert.equal(recoveredPartitions?.length, 2);
  assert.equal(recoveredPartitions?.[0], undefined);
  assert.ok(recoveredPartitions?.[1]);
  assert.equal(logEvents.length, 1);
  assert.match(logEvents[0].message, /isolated-orders-0/u);
  assert.match(logEvents[0].cause.message, /failed CRC-32C validation/u);

  const healthyTopic = await manager.createTopicIfAbsent('healthy-orders', 1, 100);
  assert.equal(healthyTopic.committed, true);
  assert.equal(logEvents.length, 1);
});

test('log manager completes interrupted multi-segment truncations during storage reopen', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-truncate-recovery-'));
  let manager;
  t.after(async () => {
    await manager?.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });

  for (const scenario of [
    { topic: 'truncate-legacy-target', offset: 1n, targetBaseOffset: 0n, retainedRecords: 1 },
    { topic: 'truncate-segment-target', offset: 3n, targetBaseOffset: 2n, retainedRecords: 3 },
  ]) {
    const logDirectory = join(root, scenario.topic);
    await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
    const managerOptions = {
      logDirectory,
      nodeId: 1,
      maxBatchBytes: 1_000_000,
      defaultPartitions: 1,
      logSegmentBytes: 161,
      logRetentionCheckIntervalMs: 60_000,
    };
    manager = await KafkaLogManager.open(managerOptions);
    await manager.createTopicIfAbsent(scenario.topic, 1, 100);
    const partitionLog = manager.getTopic(scenario.topic)?.[0];
    assert.ok(partitionLog);
    const timestampBase = Date.now();
    const batches = Array.from({ length: 7 }, (_, index) => encodeRecordBatch([{
      key: `key-${index}`,
      value: `value-${index}`,
      timestamp: timestampBase + index,
    }], 1_000_000));
    for (const batch of batches) {
      await partitionLog.append(batch);
    }
    assert.deepEqual(partitionLog.segments.map(({ baseOffset }) => baseOffset), [0n, 2n, 4n, 6n]);

    const basePath = partitionLog.segments[0]?.path;
    const targetSegment = partitionLog.segments.find(({ baseOffset }) => baseOffset === scenario.targetBaseOffset);
    assert.ok(basePath);
    assert.ok(targetSegment);
    const firstRemovedSegment = partitionLog.segments.find(({ baseOffset }) => baseOffset === 4n);
    assert.ok(firstRemovedSegment);
    const batchInTarget = scenario.targetBaseOffset === 0n ? batches[0] : batches[2];
    await manager.close();
    manager = undefined;

    // Remove the clean-shutdown marker to model a process stopping during truncation.
    await unlink(`${basePath}.clean`);
    await writeFile(`${basePath}.truncate`, encodeLogTruncationMarker({
      offset: scenario.offset,
      segmentBaseOffset: scenario.targetBaseOffset,
      truncatePosition: batchInTarget.byteLength,
      legacySegment: scenario.targetBaseOffset === 0n,
    }));
    if (scenario.targetBaseOffset !== 0n) {
      const targetBytes = await readFile(targetSegment.path);
      await writeFile(targetSegment.path, targetBytes.subarray(0, batchInTarget.byteLength));
      await unlink(firstRemovedSegment.path);
    }
    manager = await KafkaLogManager.open(managerOptions);
    const recoveredLog = manager.getTopic(scenario.topic)?.[0];
    assert.ok(recoveredLog);
    assert.equal(recoveredLog.logEndOffset, scenario.offset);
    assert.equal(recoveredLog.highWatermark, scenario.offset);
    assert.equal(recoveredLog.logStartOffset, 0n);
    assert.deepEqual(
      recoveredLog.segments.map(({ baseOffset }) => baseOffset),
      scenario.targetBaseOffset === 0n ? [0n] : [0n, 2n],
    );
    const fetched = await recoveredLog.fetch(0n, 1_000_000);
    assert.deepEqual(
      decodeRecordSetWithPosition(fetched.records).records.map(({ key }) => Buffer.from(key ?? []).toString()),
      Array.from({ length: scenario.retainedRecords }, (_, index) => `key-${index}`),
    );
    await assert.rejects(readFile(`${basePath}.truncate`), { code: 'ENOENT' });
    await manager.close();
    manager = undefined;
  }
});

async function waitForDirectoryMove(manager, topic, path) {
  const deadline = Date.now() + 3_000;
  while (Date.now() < deadline) {
    const directory = manager.getLogDirectoryViews().find((entry) => entry.path === path);
    if (directory?.partitions.some((entry) => entry.topic === topic && !entry.isFuture)) {return;}
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  assert.fail(`replica log for ${topic} did not move to ${path}`);
}

test('log manager retries and stops a failed replica directory move worker', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-directory-worker-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  await manager.createTopicIfAbsent('worker-move', 1, 100);
  const topicId = manager.getTopicId('worker-move');
  const source = manager.getTopic('worker-move')?.[0];
  const directoryId = manager.storageDirectories[0]?.directoryId;
  assert.ok(topicId);
  assert.ok(source);
  assert.ok(directoryId);

  const key = `${topicId}\u00000`;
  const move = {
    topicId,
    topic: 'worker-move',
    partition: 0,
    sourceDirectoryId: directoryId,
    destinationDirectoryId: directoryId,
    pathSuffix: '',
  };
  manager.pendingDirectoryMoves.set(key, move);
  manager.futureLogs.set(key, source);
  const originalSyncFutureReplica = manager.syncFutureReplica;
  const originalWarn = console.warn;
  let resolveFirstAttempt;
  const firstAttempt = new Promise((resolve) => { resolveFirstAttempt = resolve; });
  let attempts = 0;
  let warnings = 0;
  manager.syncFutureReplica = async () => {
    attempts += 1;
    resolveFirstAttempt();
    throw new Error('replica copy temporarily failed');
  };
  console.warn = () => { warnings += 1; };
  try {
    manager.startDirectoryMove(key, move);
    const worker = manager.directoryMoveWorkers.get(key);
    assert.ok(worker);
    await firstAttempt;
    manager.startDirectoryMove(key, move);
    worker.controller.abort();
    await worker.task;
    assert.equal(attempts, 1);
    assert.equal(warnings, 1);
    assert.equal(manager.directoryMoveWorkers.has(key), false);
  } finally {
    console.warn = originalWarn;
    manager.syncFutureReplica = originalSyncFutureReplica;
    manager.pendingDirectoryMoves.delete(key);
    manager.futureLogs.delete(key);
  }
});

test('log manager commits topic lifecycle changes and exposes the committed metadata', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  assert.equal(manager.clusterId, clusterId);
  assert.equal(manager.metadataLogEndOffset, 0n);
  assert.equal(manager.metadataLogHighWatermark, 0n);
  assert.deepEqual(manager.getConfiguredBrokerIds(), [1]);
  assert.deepEqual(manager.listTopics(), []);
  assert.equal(manager.getTopic('orders'), undefined);
  assert.equal(manager.getTopicId('orders'), undefined);
  assert.deepEqual(manager.getTopicPartitionMetadata('orders'), []);

  const configs = new Map([['retention.ms', '10000']]);
  const created = await manager.createTopicIfAbsent('orders', 1, 100, 1, undefined, configs);
  assert.equal(created.created, true);
  assert.equal(created.committed, true);
  assert.equal(created.partitions.length, 1);
  assert.equal(manager.metadataLogHighWatermark, manager.metadataLogEndOffset);

  const topicId = manager.getTopicId('orders');
  assert.ok(topicId);
  assert.equal(manager.getTopicName(topicId), 'orders');
  assert.equal(manager.getTopic('orders')?.length, 1);
  assert.deepEqual(manager.getTopicPartitionMetadata('orders').map(({ partition }) => partition), [0]);
  assert.equal(manager.getCommittedPartitionRecords().length, 1);
  assert.equal(manager.getPartitionRecord(topicId, 0)?.partitionId, 0);
  assert.equal(manager.getTopicConfigSource('orders', 'retention.ms'), 1);
  assert.equal(manager.getTopicConfigSource('orders', 'segment.bytes'), 5);
  assert.equal(manager.getTopicConfigSource('orders', 'segment.ms'), 5);
  assert.equal(manager.getTopicConfigValues('orders').get('retention.ms'), '10000');
  assert.equal(manager.getTopicConfigValues('__consumer_offsets').get('cleanup.policy'), 'compact');
  assert.deepEqual(manager.listTopics().map(({ name }) => name), ['orders']);
  assert.equal(manager.getLogDirectoryViews()[0]?.partitions.length, 1);

  assert.throws(() => manager.createTopicIfAbsent('invalid-count', 0), /positive INT32/u);
  assert.throws(() => manager.createTopicIfAbsent('invalid-timeout', 1, -1), /commit timeout/u);
  assert.throws(() => manager.createTopicIfAbsent('invalid-replication', 1, 100, 2), /replication factor/u);
  assert.throws(() => manager.createTopicIfAbsent('invalid-assignment', 1, 100, 1, [[2]]), /replica assignments/u);
  assert.throws(() => manager.createPartitions('orders', 2, -1, null, false), /expansion timeout/u);
  assert.throws(() => manager.deleteTopic('orders', -1), /deletion timeout/u);

  manager.scheduleRetentionCleanup();
  const retentionTask = manager.retentionTask;
  assert.ok(retentionTask);
  manager.scheduleRetentionCleanup();
  await retentionTask;
  assert.equal(manager.retentionTask, undefined);

  const repeated = await manager.createTopicIfAbsent('orders', 1, 100);
  assert.equal(repeated.created, false);
  assert.equal(repeated.committed, true);
  await assert.rejects(manager.createTopic('orders', 2), /already exists with 1 partitions/u);

  const metadata = await manager.fetchMetadataLog(0n, 1_000_000);
  assert.ok(decodeRecordSetWithPosition(metadata.records).records.length > 0);
  assert.deepEqual(await manager.waitForMetadataHighWatermark(manager.metadataLogEndOffset, 1), true);

  assert.deepEqual(await manager.createPartitions('missing', 2, 100, null, false), { status: 'missing' });
  assert.deepEqual(await manager.createPartitions('orders', 1, 100, null, false), {
    status: 'invalid-count', currentCount: 1,
  });
  assert.deepEqual(await manager.createPartitions('orders', 10_002, 100, null, false), { status: 'too-many' });
  assert.equal((await manager.createPartitions('orders', 2, 100, [[9]], false)).status, 'invalid-assignment');
  assert.deepEqual(await manager.createPartitions('orders', 2, 100, null, true), {
    status: 'validated', partitionCount: 2, committed: true,
  });
  assert.deepEqual(await manager.createPartitions('orders', 2, 100, null, false), {
    status: 'expanded', partitionCount: 2, committed: true,
  });
  assert.equal(manager.getTopic('orders')?.length, 2);
  const firstPartition = manager.partitionMetadata.get('orders')?.get(0);
  assert.ok(firstPartition);
  manager.partitionMetadata.get('orders')?.set(0, { ...firstPartition, replicas: [1, 2] });
  assert.equal((await manager.createPartitions('orders', 3, 100, null, false)).status, 'invalid-assignment');
  manager.partitionMetadata.get('orders')?.set(0, firstPartition);
  const directCreated = await manager.createTopic('direct-created', 2);
  assert.equal(directCreated.length, 2);

  assert.deepEqual(await manager.deleteTopic(null, 100), { status: 'missing' });
  assert.deepEqual(await manager.deleteTopic('missing', 100), { status: 'missing' });
  assert.deepEqual(await manager.deleteTopic(null, 100, 'unknown-topic-id'), { status: 'unknown-topic-id' });
  assert.deepEqual(await manager.deleteTopic('orders', 100, 'unknown-topic-id'), { status: 'unknown-topic-id' });
  assert.equal((await manager.deleteTopic('direct-created', 100)).status, 'deleted');
  assert.deepEqual(await manager.deleteTopic(null, 100, topicId), { status: 'deleted', topicId });
  assert.equal(manager.getTopic('orders'), undefined);
  assert.deepEqual(manager.listTopics(), []);

  await manager.close();
  await manager.close();
  manager.scheduleRetentionCleanup();
  assert.equal(manager.retentionTask, undefined);
  await assert.rejects(manager.fetchMetadataLog(0n, 100), /not open/u);
  assert.throws(() => manager.createTopicIfAbsent('closed', 1), /closed/u);
});

test('log manager accepts Kafka topic names and rejects invalid names', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-topic-names-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  for (const name of [null, '', '.', '..', 'x'.repeat(250), '🌍', 'bad name', 'path/name']) {
    assert.throws(() => manager.createTopicIfAbsent(name, 1),
      /topic name must contain 1 to 249 ASCII/u);
  }
  const validName = await manager.createTopicIfAbsent('orders.v1_test-1', 1);
  assert.equal(validName.created, true);
});

test('log manager data waiters resolve on generation changes, aborts, timeouts, and close', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-data-waiters-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  const initialGeneration = manager.dataGeneration;
  const notified = manager.waitForDataAfter(initialGeneration, 30_000);
  manager.notifyRecordsAppended();
  await notified;
  assert.equal(manager.dataGeneration, initialGeneration + 1);
  await manager.waitForDataAfter(initialGeneration, 30_000);
  await manager.waitForDataAfter(manager.dataGeneration, 0);

  const abortController = new AbortController();
  const aborted = manager.waitForDataAfter(manager.dataGeneration, 30_000, abortController.signal);
  abortController.abort();
  await aborted;
  await manager.waitForDataAfter(manager.dataGeneration, 1);

  await manager.createTopicIfAbsent('waiter-watermark', 1, 100);
  const targetOffset = manager.metadataLogEndOffset;
  manager.metadataLogHighWatermarkValue = targetOffset - 1n;
  assert.equal(await manager.waitForMetadataHighWatermark(targetOffset, 5), false);
  assert.equal(await manager.waitForMetadataHighWatermark(targetOffset + 1n, 5), false);

  const closeWait = manager.waitForDataAfter(manager.dataGeneration, 30_000);
  await manager.close();
  await closeWait;
  await manager.waitForDataAfter(manager.dataGeneration, 30_000);
});

test('topic reconciliation runs when a commit arrives as the wait times out', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-topic-commit-race-'));
  const manager = await openManager(root);
  t.after(async () => {await manager.close(); await rm(root, {recursive: true, force: true});});

  const wait = manager.waitForMetadataHighWatermark;
  const openPartitions = manager.openLocalTopicPartitions;
  let opens = 0;
  manager.waitForMetadataHighWatermark = async function (offset, timeout) {
    assert.equal(await wait.call(this, offset, timeout), true);
    return false;
  };
  manager.openLocalTopicPartitions = async function () {
    opens += 1;
    return openPartitions.call(this);
  };
  try {
    const result = await manager.createTopicIfAbsent('orders', 1, 100);
    assert.equal(result.committed, false);
    await manager.topicCreationTail;
    assert.ok(manager.getTopic('orders')?.[0]);
    assert.equal(opens, 2);
  } finally {
    manager.waitForMetadataHighWatermark = wait;
    manager.openLocalTopicPartitions = openPartitions;
  }
});

test('closing releases metadata commit waiters before their deadline', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-metadata-close-wait-'));
  const manager = await openManager(root);
  t.after(async () => {await manager.close(); await rm(root, {recursive: true, force: true});});
  await manager.createTopicIfAbsent('orders', 1, 100);
  const offset = manager.metadataLogEndOffset;
  manager.metadataLogHighWatermarkValue = offset - 1n;
  const waiting = manager.waitForMetadataHighWatermark(offset, 30_000);
  await manager.close();
  assert.equal(await waiting, false);
});

test('log manager replays follower metadata batches and truncates uncommitted entries', async (t) => {
  const sourceRoot = await mkdtemp(join(tmpdir(), 'kafka-log-manager-follower-source-'));
  const followerRoot = await mkdtemp(join(tmpdir(), 'kafka-log-manager-follower-target-'));
  const source = await openManager(sourceRoot);
  const follower = await openManager(followerRoot);
  t.after(async () => {
    await Promise.all([source.close(), follower.close()]);
    await Promise.all([
      rm(sourceRoot, { recursive: true, force: true }),
      rm(followerRoot, { recursive: true, force: true }),
    ]);
  });

  await source.createTopicIfAbsent('follower-orders', 1, 100);
  const sourceBatch = await source.fetchMetadataLog(0n, 1_000_000);
  assert.ok(sourceBatch.records);
  const followerEndOffset = await follower.appendMetadataLogAsFollower(sourceBatch.records, 1);
  assert.equal(followerEndOffset, source.metadataLogEndOffset);
  assert.equal(follower.getTopic('follower-orders'), undefined);

  await follower.truncateMetadataLog(0n);
  assert.equal(follower.metadataLogEndOffset, 0n);
  assert.equal(follower.getTopic('follower-orders'), undefined);
  assert.deepEqual(follower.listTopics(), []);
});

test('queued partition and broker changes spend only their remaining time waiting for quorum', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-metadata-queue-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('orders', 1, 100);
  const topicId = manager.getTopicId('orders');
  const current = manager.getPartitionRecord(topicId, 0);
  const { brokerEpoch } = await manager.appendBrokerRegistrationRecord({
    type: 'broker-registration', brokerId: 1, brokerEpoch: 0n, incarnationId: 'AgICAgICAgICAgICAgICAg',
    endpoints: [{ name: 'PLAINTEXT', host: 'localhost', port: 9092, securityProtocol: 0 }],
    features: [], rack: null, fenced: false, inControlledShutdown: false,
    isMigratingZkBroker: false, logDirs: [], cordonedLogDirs: null,
  }, 1_000, true);
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const wait = t.mock.method(manager, 'waitForMetadataHighWatermark');
  const change = manager.commitPartitionChange({
    topicId, partitionId: 0, expectedLeaderEpoch: current.leaderEpoch,
    expectedPartitionEpoch: current.partitionEpoch, leaderRecoveryState: 1, timeoutMs: 1_000,
  });
  const fence = manager.appendBrokerRegistrationChangeRecord({
    type: 'broker-registration-change', brokerId: 1, brokerEpoch, fenced: 1,
  }, 500);
  now += 750;
  const [result] = await Promise.all([change, fence]);
  assert.equal(result.status, 'updated');
  assert.equal(manager.getBrokerRegistration(1).fenced, true);
  assert.deepEqual(wait.mock.calls.map(({ arguments: args }) => args[1]), [250, 0]);
});

test('log manager validates partition changes and reports missing, stale, updated, and timed out commits', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-partition-changes-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('partition-changes', 1, 100);
  const topicId = manager.getTopicId('partition-changes');
  assert.ok(topicId);
  const current = manager.getPartitionRecord(topicId, 0);
  assert.ok(current);
  const requestFor = (overrides = {}) => ({
    topicId,
    partitionId: 0,
    expectedLeaderEpoch: current.leaderEpoch,
    expectedPartitionEpoch: current.partitionEpoch,
    ...overrides,
  });

  await assert.rejects(manager.commitPartitionChanges([requestFor()]), /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ replicas: [1, 1] })]),
    /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ replicas: [] })]),
    /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ replicas: [-1] })]),
    /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ replicas: [1, 2], directories: ['only-one'] })]),
    /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ replicas: [1, 2], isr: [2] })]),
    /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ isr: [1, 1] })]),
    /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ addingReplicas: [1, 1] })]),
    /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ addingReplicas: [2] })]),
    /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ replicas: [1, 2], removingReplicas: [3] })]),
    /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ replicas: [1, 2],
    addingReplicas: [2], removingReplicas: [2] })]), /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ leader: 2 })]),
    /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ leader: -2 })]),
    /partition change request is invalid/u);
  await assert.rejects(manager.commitPartitionChanges([requestFor({ leaderRecoveryState: 2 })]),
    /partition change request is invalid/u);
  assert.throws(() => manager.commitPartitionChanges([requestFor()], { timeoutMs: -1 }),
    /partition change timeout/u);
  await assert.rejects(manager.commitPartitionChanges([
    requestFor({ leaderRecoveryState: 1 }),
    requestFor({ leaderRecoveryState: 1 }),
  ]), /duplicate partition/u);
  await assert.rejects(manager.commitPartitionChanges([undefined]), /request is missing/u);
  assert.throws(() => manager.commitPartitionChanges([], { timeoutMs: 0x8000_0000 }), /partition change timeout/u);

  assert.deepEqual(await manager.commitPartitionChanges([requestFor({
    topicId: 'AwMDAwMDAwMDAwMDAwMDAw',
    leaderRecoveryState: 1,
  })]), [{ status: 'missing' }]);
  assert.deepEqual(await manager.commitPartitionChanges([requestFor({ partitionId: 99, leaderRecoveryState: 1 })]), [
    { status: 'missing' },
  ]);
  assert.equal((await manager.commitPartitionChanges([requestFor({
    expectedLeaderEpoch: current.leaderEpoch - 1,
    leaderRecoveryState: 1,
  })]))[0]?.status, 'stale');
  assert.equal((await manager.commitPartitionChanges([requestFor({ leaderRecoveryState: 1 })]))[0]?.status, 'updated');

  const updated = manager.getPartitionRecord(topicId, 0);
  assert.equal(updated?.leaderRecoveryState, 1);
  const originalWait = manager.waitForMetadataHighWatermark;
  const originalAppendMetadataRecords = manager.appendMetadataRecords;
  const previousEndOffset = manager.metadataLogEndOffset;
  manager.waitForMetadataHighWatermark = async () => false;
  manager.appendMetadataRecords = async function appendWithoutQuorum(records) {
    await originalAppendMetadataRecords.call(this, records);
    this.metadataLogHighWatermarkValue = previousEndOffset;
    this.committedMetadataViewOffset = previousEndOffset;
  };
  try {
    const timedOut = await manager.commitPartitionChanges([{
      topicId,
      partitionId: 0,
      expectedLeaderEpoch: updated?.leaderEpoch ?? 0,
      expectedPartitionEpoch: updated?.partitionEpoch ?? 0,
      leaderRecoveryState: 0,
    }], { timeoutMs: 1 });
    assert.equal(timedOut[0]?.status, 'timeout');
  } finally {
    manager.waitForMetadataHighWatermark = originalWait;
    manager.appendMetadataRecords = originalAppendMetadataRecords;
  }

  const timedOutEndOffset = manager.metadataLogEndOffset;
  assert.ok(timedOutEndOffset > previousEndOffset);
  assert.equal(manager.getCommittedPartitionRecords().find(({ topicId: id, partitionId }) =>
    id === topicId && partitionId === 0)?.leaderRecoveryState, 1);
  manager.setMetadataLogHighWatermark(timedOutEndOffset);
  await manager.topicCreationTail;
  assert.equal(manager.getCommittedPartitionRecords().find(({ topicId: id, partitionId }) =>
    id === topicId && partitionId === 0)?.leaderRecoveryState, 0);
});

test('ISR-only partition commits skip local partition reconciliation', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-isr-partition-reconcile-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('isr-reconcile', 1, 100);
  const topicId = manager.getTopicId('isr-reconcile');
  assert.ok(topicId);
  const current = manager.getPartitionRecord(topicId, 0);
  assert.ok(current);
  const openPartitions = manager.openLocalTopicPartitions;
  let opens = 0;
  manager.openLocalTopicPartitions = async function () {
    opens += 1;
    return openPartitions.call(this);
  };
  try {
    const result = await manager.commitPartitionChange({
      topicId,
      partitionId: 0,
      expectedLeaderEpoch: current.leaderEpoch,
      expectedPartitionEpoch: current.partitionEpoch,
      isr: current.isr,
    });
    assert.equal(result.status, 'updated');
    assert.equal(opens, 0);
  } finally {
    manager.openLocalTopicPartitions = openPartitions;
  }
});

test('log manager resets replica logs and restores redirects after a rejected reset', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-replica-reset-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('replica-reset', 1, 100);
  const source = manager.getTopic('replica-reset')?.[0];
  assert.ok(source);
  await source.append(encodeRecordBatch([{ key: 'before', value: 'discard' }], 1_000_000, {
    baseTimestamp: 1,
    partitionLeaderEpoch: 0,
  }));
  assert.equal(source.logEndOffset, 1n);

  await assert.rejects(manager.truncateReplicaFullyAndStartAt('missing', 0, 0n), /is unavailable/u);
  await assert.rejects(manager.truncateReplicaFullyAndStartAt('replica-reset', 0, -1n), /reset offset/u);
  assert.equal(manager.getTopic('replica-reset')?.[0], source);

  await manager.truncateReplicaFullyAndStartAt('replica-reset', 0, 10n);
  const replacement = manager.getTopic('replica-reset')?.[0];
  assert.ok(replacement);
  assert.notEqual(replacement, source);
  assert.equal(replacement.logStartOffset, 10n);
  assert.equal(replacement.logEndOffset, 10n);
  assert.equal(replacement.highWatermark, 10n);
});

test('log manager removes a replica that closes while a reset is in progress', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-replica-reset-close-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('reset-close', 1, 100);
  const source = manager.getTopic('reset-close')?.[0];
  assert.ok(source);

  const waitForPendingOperations = source.waitForPendingOperations.bind(source);
  source.waitForPendingOperations = async () => {
    await waitForPendingOperations();
    await source.close();
  };
  await assert.rejects(manager.truncateReplicaFullyAndStartAt('reset-close', 0, 10n), /reset offset/u);
  assert.equal(manager.getTopic('reset-close')?.[0], undefined);
});

test('log manager applies delete retention to leaders and compaction to local committed partitions', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-cleanup-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  const policies = new Map([
    ['cleanup-delete', 'delete'],
    ['cleanup-compact', 'compact'],
    ['cleanup-both', 'delete,compact'],
    ['cleanup-empty', 'archive'],
    ['cleanup-uncommitted', 'delete,compact'],
    ['cleanup-nonleader', 'delete,compact'],
    ['cleanup-missing-log', 'delete,compact'],
    ['__consumer_offsets', 'delete,compact'],
  ]);
  const calls = [];
  for (const [name, cleanupPolicy] of policies) {
    await manager.createTopicIfAbsent(name, 1, 100, 1, undefined, new Map([['cleanup.policy', cleanupPolicy]]));
    const log = manager.getTopic(name)?.[0];
    assert.ok(log);
    log.cleanupExpiredSegments = async () => calls.push([name, 'delete']);
    log.compactSegments = async () => calls.push([name, 'compact']);
  }

  const originalMetadataCommitted = manager.isTopicMetadataCommitted;
  manager.isTopicMetadataCommitted = (name) => name !== 'cleanup-uncommitted' && originalMetadataCommitted.call(manager, name);
  const nonleaderRecord = manager.partitionMetadata.get('cleanup-nonleader')?.get(0);
  const missingLog = manager.topics.get('cleanup-missing-log')?.[0];
  assert.ok(nonleaderRecord);
  assert.ok(missingLog);
  manager.partitionMetadata.get('cleanup-nonleader').set(0, { ...nonleaderRecord, leader: 2 });
  manager.topics.set('cleanup-missing-log', [undefined]);
  await manager.cleanupRetentionOnce();
  manager.topics.set('cleanup-missing-log', [missingLog]);
  manager.isTopicMetadataCommitted = originalMetadataCommitted;

  assert.deepEqual(calls.sort((left, right) => left.join(':').localeCompare(right.join(':'))), [
    ['__consumer_offsets', 'compact'],
    ['cleanup-both', 'compact'],
    ['cleanup-both', 'delete'],
    ['cleanup-compact', 'compact'],
    ['cleanup-delete', 'delete'],
    ['cleanup-nonleader', 'compact'],
  ]);
});

test('log maintenance skips partitions closed during a pass', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-cleanup-close-'));
  const events = [];
  const manager = await openManager(root, { onLog: (event) => events.push(event) });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('closing', 1, 100, 1, undefined, new Map([['cleanup.policy', 'compact']]));
  const log = manager.getTopic('closing')[0];
  log.compactSegments = async () => {
    await log.close();
    throw new Error('Partition closed during maintenance');
  };
  await manager.cleanupRetentionOnce();
  await manager.cleanupRetentionOnce();
  assert.deepEqual(events, []);
});

test('log maintenance continues across partition failures and retries on later passes', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-cleanup-isolation-'));
  const events = [];
  const manager = await openManager(root, { onLog: (event) => events.push(event) });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('tiered', 2, 100, 1, undefined,
    new Map([['remote.storage.enable', 'true']]));
  await manager.createTopicIfAbsent('local', 1, 100);
  const calls = [];
  const failure = new Error('remote storage unavailable');
  let failing = true;
  manager.offloadRemoteLogSegments = async (name, partition) => {
    calls.push(['copy', name, partition]);
    if (partition === 0 && failing) {
      throw failure;
    }
  };
  manager.cleanupExpiredRemoteLogSegments = async (name, partition) => calls.push(['remote retention', name, partition]);
  manager.cleanupRemoteLocalSegments = async (name, partition) => calls.push(['local retention', name, partition]);
  manager.getTopic('local')[0].cleanupExpiredSegments = async () => calls.push(['delete', 'local', 0]);

  await manager.cleanupRetentionOnce();
  assert.deepEqual(calls, [
    ['copy', 'tiered', 0],
    ['copy', 'tiered', 1], ['remote retention', 'tiered', 1], ['local retention', 'tiered', 1],
    ['delete', 'local', 0],
  ]);
  assert.equal(events.length, 1);
  assert.equal(events[0].cause, failure);
  assert.match(events[0].message, /tiered-0/u);

  calls.length = 0;
  await manager.cleanupRetentionOnce();
  assert.equal(events.length, 1);
  failing = false;
  calls.length = 0;
  await manager.cleanupRetentionOnce();
  assert.deepEqual(calls.slice(0, 3), [
    ['copy', 'tiered', 0], ['remote retention', 'tiered', 0], ['local retention', 'tiered', 0],
  ]);
});

test('log manager validates proposed controller voter identities before appending', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-voter-set-'));
  const dataDirectory = join(root, 'data');
  await formatKafkaStorage({ logDirectory: dataDirectory, clusterId, nodeId: 1 });
  const dataDirectoryIdentity = await loadKafkaStorageDirectoryIdentity(dataDirectory);
  const manager = await openManager(root, { logDirectories: [dataDirectory] });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  const voters = [...manager.storageIdentity.controllerVoters, {
    nodeId: 2,
    directoryId: 'AgICAgICAgICAgICAgICAg',
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }],
    minSupportedKRaftVersion: 0,
    maxSupportedKRaftVersion: 1,
  }];
  assert.throws(() => manager.appendControllerVoterSet([voters[0], { ...voters[1], directoryId: voters[0].directoryId }]),
    /repeats a voter/u);
  assert.throws(() => manager.appendControllerVoterSet([]), /at least one controller voter/u);
  const endOffset = await manager.appendControllerVoterSet(voters);
  assert.equal(endOffset, manager.metadataLogEndOffset);
  assert.equal(manager.voterSetRecordOffset, endOffset - 1n);
  assert.equal(manager.controllerVoters.some(({ nodeId }) => nodeId === 2), true);
  assert.throws(() => manager.applyControllerVoterSet([
    voters[0], { ...voters[1], directoryId: dataDirectoryIdentity.directoryId },
  ], 11n), /conflict with local data directories/u);
});

test('log manager validates directory, broker, retention, and snapshot configuration', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-options-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  t.after(() => rm(root, { recursive: true, force: true }));

  const invalidOptions = [
    [{ logDirectories: 'not-a-list' }, /log directories must be a list of non-empty paths/u],
    [{ logDirectories: [''] }, /log directories must be a list of non-empty paths/u],
    [{ logDirectories: [1] }, /log directories must be a list of non-empty paths/u],
    [{ logDirectories: Array(1_000).fill(join(root, 'unused')) }, /log directories must be a list of non-empty paths/u],
    [{ logDirectories: [logDirectory] }, /listed more than once/u],
    [{ nodeId: 2 }, /does not match the formatted storage node ID/u],
    [{ brokerIds: [] }, /broker membership must contain unique IDs/u],
    [{ brokerIds: [2] }, /broker membership must contain unique IDs/u],
    [{ brokerIds: [1, 1] }, /broker membership must contain unique IDs/u],
    [{ defaultReplicationFactor: 0 }, /replication factor must fit/u],
    [{ producerIdExpirationMs: 0 }, /producer ID expiration must be a positive INT32/u],
    [{ logSegmentMs: 0n }, /segment and retention settings are invalid/u],
    [{ logRetentionMs: -2n }, /segment and retention settings are invalid/u],
    [{ logRetentionBytes: -2n }, /segment and retention settings are invalid/u],
    [{ logRetentionCheckIntervalMs: 0 }, /segment and retention settings are invalid/u],
    [{ logAppendSyncIntervalMs: -1 }, /segment and retention settings are invalid/u],
    [{ logAppendSyncIntervalMs: 1001 }, /segment and retention settings are invalid/u],
    [{ metadataSnapshotMaxRecordBytesBetweenSnapshots: 0n }, /segment and retention settings are invalid/u],
    [{ metadataSnapshotMaxIntervalMs: 0n }, /segment and retention settings are invalid/u],
  ];

  for (const [options, message] of invalidOptions) {
    await assert.rejects(KafkaLogManager.open({
      logDirectory,
      nodeId: 1,
      maxBatchBytes: 1_000_000,
      defaultPartitions: 1,
      logRetentionCheckIntervalMs: 60_000,
      ...options,
    }), message);
  }

  const mismatchedDirectory = join(root, 'mismatched-directory');
  await formatKafkaStorage({ logDirectory: mismatchedDirectory, clusterId, nodeId: 2 });
  await assert.rejects(KafkaLogManager.open({
    logDirectory,
    logDirectories: [mismatchedDirectory],
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
  }), /formatted for a different cluster or node/u);

  const duplicatePrimary = join(root, 'duplicate-primary');
  const duplicateSecondary = join(root, 'duplicate-secondary');
  const duplicateIdentity = await formatKafkaStorage({
    logDirectory: duplicatePrimary,
    logDirectories: [duplicateSecondary],
    clusterId,
    nodeId: 1,
  });
  const duplicateMetadataPath = join(duplicateSecondary, 'meta.properties');
  const duplicateMetadata = await readFile(duplicateMetadataPath, 'utf8');
  const secondaryIdentity = await loadKafkaStorageDirectoryIdentity(duplicateSecondary);
  await writeFile(duplicateMetadataPath,
    duplicateMetadata.replace(`directory.id=${secondaryIdentity.directoryId}`, `directory.id=${duplicateIdentity.directoryId}`));
  await assert.rejects(KafkaLogManager.open({
    logDirectory: duplicatePrimary,
    logDirectories: [duplicateSecondary],
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
  }), /directory ID .* is repeated/u);

  const voterPrimary = join(root, 'voter-primary');
  const voterSecondary = join(root, 'voter-secondary');
  const voterDirectoryId = 'AgICAgICAgICAgICAgICAg';
  const voterIdentity = await formatKafkaStorage({
    logDirectory: voterPrimary,
    logDirectories: [voterSecondary],
    clusterId,
    nodeId: 1,
    controllerVoters: [
      {
        nodeId: 1,
        directoryId: 'AQEBAQEBAQEBAQEBAQEBAQ',
        endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 9093 }],
        minSupportedKRaftVersion: 0,
        maxSupportedKRaftVersion: 1,
      },
      {
        nodeId: 2,
        directoryId: voterDirectoryId,
        endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 9094 }],
        minSupportedKRaftVersion: 0,
        maxSupportedKRaftVersion: 1,
      },
    ],
  });
  const voterMetadataPath = join(voterSecondary, 'meta.properties');
  const voterMetadata = await readFile(voterMetadataPath, 'utf8');
  const formattedSecondary = await loadKafkaStorageDirectoryIdentity(voterSecondary);
  await writeFile(voterMetadataPath,
    voterMetadata.replace(`directory.id=${formattedSecondary.directoryId}`, `directory.id=${voterDirectoryId}`));
  assert.notEqual(voterIdentity.directoryId, voterDirectoryId);
  await assert.rejects(KafkaLogManager.open({
    logDirectory: voterPrimary,
    logDirectories: [voterSecondary],
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
  }), /conflicts with a static controller voter/u);
});

test('topic config sources expose broker defaults and committed topic overrides', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-topic-config-source-'));
  const manager = await openManager(root, {
    logSegmentBytes: 10_000,
    logSegmentMs: 20_000n,
    logRetentionMs: 30_000n,
    logRetentionBytes: 40_000n,
    minInSyncReplicas: 2,
  });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('configured', 1, 100, 1, undefined, new Map([
    ['segment.ms', '25'],
    ['min.insync.replicas', '3'],
  ]));

  assert.equal(manager.getTopicConfigSource('missing', 'segment.bytes'), 4);
  assert.equal(manager.getTopicConfigSource('missing', 'segment.ms'), 4);
  assert.equal(manager.getTopicConfigSource('missing', 'retention.ms'), 4);
  assert.equal(manager.getTopicConfigSource('missing', 'retention.bytes'), 4);
  assert.equal(manager.getTopicConfigSource('missing', 'min.insync.replicas'), 4);
  assert.equal(manager.getTopicConfigSource('missing', 'cleanup.policy'), 5);
  assert.equal(manager.getTopicConfigSource('configured', 'segment.ms'), 1);
  assert.equal(manager.getTopicConfigSource('configured', 'min.insync.replicas'), 1);
  assert.equal(manager.getTopicConfigValues('missing').get('min.insync.replicas'), '2');
  assert.equal(manager.getTopicConfigValues('configured').get('min.insync.replicas'), '3');
  const values = manager.getTopicConfigValues('configured');
  const names = ['cleanup.policy', 'segment.bytes', 'segment.ms', 'retention.ms', 'retention.bytes'];
  assert.deepEqual(names.map((name) => [name, values.get(name)]), [
    ['cleanup.policy', 'delete'],
    ['segment.bytes', '10000'],
    ['segment.ms', '25'],
    ['retention.ms', '30000'],
    ['retention.bytes', '40000'],
  ]);
});

test('topic defaults resolve dynamic broker scopes once and preserve override precedence', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-topic-defaults-'));
  const manager = await openManager(root, { logRetentionMs: 30_000n });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  const created = await manager.createTopicIfAbsent('orders', 1, 100, 1, undefined,
    new Map([['retention.ms', '5000']]));
  assert.equal(created.committed, true);
  assert.equal((await manager.createTopicIfAbsent('events', 1, 100)).committed, true);
  assert.equal(await manager.alterDynamicConfigs(4, '', new Map([['log.retention.ms', '10000']])), 'updated');
  assert.equal(await manager.alterDynamicConfigs(4, '1', new Map([['log.retention.ms', '20000']])), 'updated');

  const calls = [];
  const getDynamicConfigs = manager.getDynamicConfigs.bind(manager);
  manager.getDynamicConfigs = (...args) => {
    calls.push(args);
    return getDynamicConfigs(...args);
  };
  try {
    assert.equal(manager.getTopicDefaultConfigValues('orders').get('retention.ms'), '20000');
    assert.deepEqual(calls, [[4, '1'], [4, '']]);
  } finally {
    manager.getDynamicConfigs = getDynamicConfigs;
  }
  assert.equal(manager.getTopicConfigValues('orders').get('retention.ms'), '5000');
  assert.equal(manager.getTopicConfigSource('orders', 'retention.ms'), 1);
  assert.equal(manager.getTopicConfigSource('events', 'retention.ms'), 2);
  assert.equal(await manager.alterDynamicConfigs(4, '1', new Map([['log.retention.ms', null]])), 'updated');
  assert.equal(manager.getTopicDefaultConfigValues('orders').get('retention.ms'), '10000');
  assert.equal(manager.getTopicConfigSource('events', 'retention.ms'), 3);
  assert.equal(await manager.alterDynamicConfigs(4, '', new Map([['log.retention.ms', null]])), 'updated');
  assert.equal(manager.getTopicDefaultConfigValues('orders').get('retention.ms'), '30000');
  assert.equal(manager.getTopicConfigSource('events', 'retention.ms'), 4);
  assert.equal(await manager.alterDynamicConfigs(4, '', new Map([['log.cleanup.policy', 'delete']])), 'updated');
  assert.equal(manager.getTopicConfigSource('events', 'cleanup.policy'), 3);
  assert.equal(manager.getTopicConfigSource('__consumer_offsets', 'cleanup.policy'), 5);
  assert.equal(manager.getTopicConfigValues('__consumer_offsets').get('cleanup.policy'), 'compact');
});

test('dynamic topic defaults report refresh failures and allow later updates', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-refresh-'));
  const events = [];
  const manager = await openManager(root, { onLog: (event) => events.push(event), logRetentionMs: 30_000n });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('inherited', 1, 100);
  await manager.createTopicIfAbsent('configured', 1, 100, 1, undefined, new Map([['retention.ms', '5000']]));

  const refresh = manager.updateLocalTopicRuntimeConfig.bind(manager);
  const calls = [];
  const failure = new Error('refresh failed');
  let fail = true;
  manager.updateLocalTopicRuntimeConfig = async (name) => {
    calls.push(name);
    if (fail) {throw failure;}
    await refresh(name);
  };
  try {
    await assert.rejects(manager.alterDynamicConfigs(4, '', new Map([['log.retention.ms', '10000']])),
      (error) => error === failure);
    assert.ok(events.some(({ cause }) => cause === failure));
    fail = false;
    assert.equal(await manager.alterDynamicConfigs(4, '', new Map([['log.retention.ms', '20000']])), 'updated');
    assert.deepEqual(calls, ['inherited', 'inherited']);
    assert.equal(manager.getTopic('inherited')[0].runtimeConfig.retentionMs, 20_000n);
    assert.equal(manager.getTopic('configured')[0].runtimeConfig.retentionMs, 5_000n);
  } finally {
    manager.updateLocalTopicRuntimeConfig = refresh;
  }
});

test('topic log runtime configuration rejects invalid integer and ratio values', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-topic-runtime-config-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  for (const [name, value] of [
    ['segment.bytes', '1024'],
    ['segment.bytes', '2147483648'],
    ['segment.ms', 'not-a-number'],
    ['segment.ms', '0'],
    ['retention.ms', '9223372036854775808'],
    ['retention.bytes', 'not-a-number'],
    ['min.cleanable.dirty.ratio', 'NaN'],
    ['min.cleanable.dirty.ratio', '1.1'],
    ['index.interval.bytes', '-1'],
    ['index.interval.bytes', '2147483648'],
    ['max.message.bytes', '1e3'],
    ['max.message.bytes', '2147483648'],
    ['min.compaction.lag.ms', '-1'],
    ['max.compaction.lag.ms', '0'],
  ]) {
    assert.throws(() => manager.topicLogRuntimeConfig('orders', new Map([[name, value]])), (cause) => {
      assert.match(cause.message, new RegExp(`topic config ${name} has an invalid value`, 'u'));
      return true;
    });
  }

  assert.equal(manager.topicLogRuntimeConfig('orders', new Map([
    ['segment.bytes', '1048576'],
    ['segment.ms', '1'],
    ['min.cleanable.dirty.ratio', '0'],
    ['index.interval.bytes', '0'],
    ['max.message.bytes', '2147483647'],
    ['min.compaction.lag.ms', '0'],
    ['max.compaction.lag.ms', '1'],
  ])).logSegmentBytes, 1_048_576);
});

test('log manager reports closed metadata-log operations and skips scheduled cleanup', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-closed-metadata-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  await manager.close();
  await assert.rejects(manager.fetchMetadataLog(0n, 1024), /metadata log is not open/u);
  await assert.rejects(manager.appendMetadataLogAsFollower(new Uint8Array(), 0), /metadata log is not open/u);
  await assert.rejects(manager.appendLeaderChangeRecord({ epoch: 1 }), /metadata log is not open/u);
  await assert.rejects(manager.truncateMetadataLog(0n), /metadata log is not open/u);
  await assert.rejects(manager.replayMetadataLogFrom(0n), /metadata log is not open/u);
  assert.throws(() => manager.validateMetadataFetchOffsetAndEpoch(0n, 0), /metadata log is not open/u);
  assert.throws(() => manager.setLeaderEpoch(-1), /non-negative INT32/u);
  await manager.queueCommittedTopicDeleteCleanup(true);
  assert.equal(manager.scheduleCommittedTopicDeleteCleanup(), undefined);
  assert.throws(() => manager.commitPartitionChanges([]), /closed/u);
});

test('log manager validates delete retention configuration during cleanup', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-cleanup-config-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('invalid-delete-retention', 1, 100, 1, undefined,
    new Map([['delete.retention.ms', '0']]));
  const configs = manager.topicConfigs.get('invalid-delete-retention');
  assert.ok(configs);
  const getTopicConfigValues = manager.getTopicConfigValues.bind(manager);
  manager.getTopicConfigValues = (name) => new Map([...getTopicConfigValues(name), ...configs]);
  for (const value of ['1.5', '-1', '9223372036854775808']) {
    configs.set('delete.retention.ms', value);
    await assert.rejects(manager.cleanupRetentionOnce(), /topic config delete\.retention\.ms has an invalid value/u);
  }
  configs.delete('delete.retention.ms');
  await manager.cleanupRetentionOnce();
});

test('log manager replays committed topics after reopening formatted storage', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-recovery-'));
  let manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  const created = await manager.createTopicIfAbsent('recovered', 2, 100);
  assert.equal(created.committed, true);
  const topicId = manager.getTopicId('recovered');
  assert.ok(topicId);
  await manager.close();

  manager = await KafkaLogManager.open({
    logDirectory: join(root, 'store'),
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  assert.deepEqual(manager.listTopics().map(({ name }) => name), ['recovered']);
  assert.equal(manager.getTopicId('recovered'), topicId);
  assert.equal(manager.getTopic('recovered')?.length, 2);
  assert.deepEqual(manager.getTopicPartitionMetadata('recovered').map(({ partition }) => partition), [0, 1]);
  assert.equal(manager.metadataLogHighWatermark, manager.metadataLogEndOffset);
});

test('log manager creates, streams, and installs committed metadata snapshots', async (t) => {
  const sourceRoot = await mkdtemp(join(tmpdir(), 'kafka-log-manager-snapshot-source-'));
  const targetRoot = await mkdtemp(join(tmpdir(), 'kafka-log-manager-snapshot-target-'));
  const source = await openManager(sourceRoot, { metadataSnapshotMaxRecordBytesBetweenSnapshots: 1n });
  let target = await openManager(targetRoot);
  t.after(async () => {
    await source.close();
    await target.close();
    await rm(sourceRoot, { recursive: true, force: true });
    await rm(targetRoot, { recursive: true, force: true });
  });

  assert.equal(await source.maybeCreateMetadataSnapshot(), false);
  const created = await source.createTopicIfAbsent('snapshot-orders', 2, 100, 1, undefined, new Map([
    ['retention.ms', '120000'],
  ]));
  assert.equal(created.committed, true);
  await assert.rejects(source.writeMetadataSnapshot(
    join(sourceRoot, 'store', 'invalid.checkpoint'), [new Uint8Array()],
  ), (error) => error.cause?.message.includes('invalid batch size') === true);
  const endpoint = { name: 'PLAINTEXT', host: '127.0.0.1', port: 9092, securityProtocol: 0 };
  const registration = {
    type: 'broker-registration',
    brokerId: 1,
    incarnationId: 'AgICAgICAgICAgICAgICAg',
    brokerEpoch: 0n,
    endpoints: [endpoint],
    features: [{ name: 'metadata.version', minSupportedVersion: 1, maxSupportedVersion: 3 }],
    rack: 'rack-a',
    fenced: false,
    inControlledShutdown: false,
    isMigratingZkBroker: false,
    logDirs: [],
    cordonedLogDirs: null,
  };
  const registered = await source.appendBrokerRegistrationRecord(registration, 100, true);
  await source.appendControllerRegistrationRecord({
    type: 'controller-registration',
    controllerId: 1,
    incarnationId: 'AwMDAwMDAwMDAwMDAwMDAw',
    zkMigrationReady: true,
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 9093, securityProtocol: 0 }],
    features: [{ name: 'kraft.version', minSupportedVersion: 0, maxSupportedVersion: 1 }],
  }, 100);
  await source.allocateProducerIdBlock(1, registered.brokerEpoch);
  await source.appendFeatureLevelRecords([
    { type: 'feature-level', name: 'transaction.version', featureLevel: 2 },
  ], 100);
  await source.alterClientMetricsConfigs('snapshot-resource', new Map([['sample', 'bytes-in']]));
  await source.alterClientQuotaRecords([{
    type: 'client-quota',
    entity: [{ entityType: 'user', entityName: 'snapshot-user' }],
    key: 'producer_byte_rate',
    value: 1000,
    remove: false,
  }], 100);
  await source.alterAclRecords([{
    type: 'access-control-entry',
    id: 'BAQEBAQEBAQEBAQEBAQEBA',
    resourceType: 2,
    resourceName: 'snapshot-orders',
    patternType: 3,
    principal: 'User:snapshot-user',
    host: '*',
    operation: 3,
    permissionType: 2,
  }]);
  const scramCredential = {
    type: 'user-scram-credential',
    name: 'snapshot-user',
    mechanism: 1,
    salt: Uint8Array.of(1),
    storedKey: new Uint8Array(32).fill(2),
    serverKey: new Uint8Array(32).fill(3),
    iterations: 4096,
  };
  await source.alterScramCredentialRecords([scramCredential, {
    ...scramCredential,
    mechanism: 2,
    storedKey: new Uint8Array(64).fill(4),
    serverKey: new Uint8Array(64).fill(5),
  }]);
  await source.alterDelegationTokenRecords([{
    type: 'delegation-token',
    owner: 'User:snapshot-user',
    requester: 'User:admin',
    renewers: [],
    issueTimestamp: 1n,
    maxTimestamp: 20n,
    expirationTimestamp: 10n,
    tokenId: 'snapshot-token',
  }], 100);
  assert.equal(await source.maybeCreateMetadataSnapshot(), true);
  const snapshot = source.latestMetadataSnapshot;
  assert.ok(snapshot);

  const snapshotState = source.metadataSnapshotValue;
  assert.ok(snapshotState);
  source.metadataSnapshotValue = { ...snapshotState, sizeBytes: snapshot.sizeBytes + 1n };
  await assert.rejects(source.readMetadataSnapshotChunk(
    { endOffset: snapshot.endOffset, epoch: snapshot.epoch }, snapshot.sizeBytes, 1,
  ), /snapshot ended before its recorded size/u);
  source.metadataSnapshotValue = snapshotState;

  const firstChunk = await source.readMetadataSnapshotChunk(snapshot, 0n, 32);
  assert.ok(firstChunk);
  assert.equal(firstChunk.position, 0n);
  assert.equal(firstChunk.size, snapshot.sizeBytes);
  assert.equal(firstChunk.records.byteLength, 32);
  assert.equal(await source.readMetadataSnapshotChunk({ ...snapshot, epoch: snapshot.epoch + 1 }, 0n, 32), undefined);
  assert.equal(await source.readMetadataSnapshotChunk(snapshot, -1n, 32), undefined);
  assert.equal(await source.readMetadataSnapshotChunk(snapshot, snapshot.sizeBytes, 32), undefined);
  await assert.rejects(source.readMetadataSnapshotChunk(snapshot, 0n, -1),
    /maxBytes must be a non-negative INT32/u);

  await assert.rejects(target.installMetadataSnapshot(
    { endOffset: 0n, epoch: 0 },
    async () => { throw new Error('reader should not be called'); },
    () => true,
  ), /snapshot ID cannot replace/u);

  let cancelledReadCount = 0;
  await target.installMetadataSnapshot(snapshot, async () => {
    cancelledReadCount += 1;
    throw new Error('reader should not be called');
  }, () => false);
  assert.equal(cancelledReadCount, 0);

  await assert.rejects(target.installMetadataSnapshot(snapshot, async (position) => ({
    size: BigInt(Number.MAX_SAFE_INTEGER) + 1n,
    position,
    records: Uint8Array.of(1),
  }), () => true), /snapshot exceeds the supported file size/u);
  await assert.rejects(target.installMetadataSnapshot(snapshot, async (position) => ({
    size: 1n,
    position: position + 1n,
    records: Uint8Array.of(1),
  }), () => true), /invalid chunk sequence/u);
  let sizeChecks = 0;
  await assert.rejects(target.installMetadataSnapshot(snapshot, async (position) => ({
    size: sizeChecks++ === 0 ? snapshot.sizeBytes : snapshot.sizeBytes + 1n,
    position,
    records: Uint8Array.of(1),
  }), () => true), /invalid chunk sequence/u);
  await assert.rejects(target.installMetadataSnapshot(snapshot, async (position) => ({
    size: snapshot.sizeBytes,
    position,
    records: null,
  }), () => true), /invalid chunk sequence/u);
  await assert.rejects(target.installMetadataSnapshot(snapshot, async (position) => ({
    size: snapshot.sizeBytes,
    position,
    records: new Uint8Array(),
  }), () => true), /invalid chunk sequence/u);
  await assert.rejects(target.installMetadataSnapshot(snapshot, async (position) => ({
    size: 1_000_001n,
    position,
    records: new Uint8Array(1_000_001),
  }), () => true), /invalid chunk sequence/u);
  await assert.rejects(target.installMetadataSnapshot(snapshot, async (position) => ({
    size: 1n,
    position,
    records: Uint8Array.of(1, 2),
  }), () => true), /invalid chunk sequence/u);
  await assert.rejects(target.installMetadataSnapshot(snapshot, async (position) => ({
    size: 0n,
    position,
    records: new Uint8Array(),
  }), () => true), /snapshot exceeds the supported file size/u);
  await assert.rejects(target.installMetadataSnapshot({ ...snapshot, epoch: snapshot.epoch + 1 },
    async (position) => {
      const chunk = await source.readMetadataSnapshotChunk(snapshot, position, 32);
      assert.ok(chunk);
      return chunk;
    }, () => true), /batches do not match the requested snapshot epoch/u);

  const writeChunk = target.writeMetadataSnapshotChunk.bind(target);
  const stalledWrite = t.mock.method(target, 'writeMetadataSnapshotChunk', (_file, records, position) =>
    writeChunk({ write: async () => ({ bytesWritten: 0 }) }, records, position));
  try {
    await assert.rejects(target.installMetadataSnapshot(snapshot, async (position) => {
      const chunk = await source.readMetadataSnapshotChunk(snapshot, position, 32);
      assert.ok(chunk);
      return chunk;
    }, () => true), /snapshot chunk could not be written completely/u);
    assert.equal(target.latestMetadataSnapshot, undefined);
  } finally {
    stalledWrite.mock.restore();
  }

  let installChecks = 0;
  await target.installMetadataSnapshot(snapshot, async (position) => {
    const chunk = await source.readMetadataSnapshotChunk(snapshot, position, 32);
    assert.ok(chunk);
    return chunk;
  }, () => {
    installChecks += 1;
    return installChecks === 1;
  });
  assert.equal(target.latestMetadataSnapshot, undefined);

  installChecks = 0;
  await target.installMetadataSnapshot(snapshot, async (position) => {
    const chunk = await source.readMetadataSnapshotChunk(snapshot, position, 32);
    assert.ok(chunk);
    return chunk;
  }, () => ++installChecks < 3);
  assert.equal(installChecks, 3);
  assert.equal(target.latestMetadataSnapshot, undefined);
  assert.equal(target.getTopicId('snapshot-orders'), undefined);

  await target.installMetadataSnapshot(snapshot, async (position) => {
    const chunk = await source.readMetadataSnapshotChunk(snapshot, position, 32);
    assert.ok(chunk);
    return chunk;
  }, () => true);
  assert.deepEqual(target.listTopics().map(({ name }) => name), ['snapshot-orders']);
  assert.equal(target.getTopic('snapshot-orders')?.length, 2);
  assert.equal(target.getTopicId('snapshot-orders'), source.getTopicId('snapshot-orders'));
  assert.equal(target.getBrokerRegistration(1)?.brokerId, 1);
  assert.equal(target.getControllerRegistration(1)?.controllerId, 1);
  assert.equal(target.getFinalizedFeatureLevels().get('transaction.version'), 2);
  assert.equal(target.getAcls()[0]?.resourceName, 'snapshot-orders');
  assert.deepEqual(target.getScramCredentials().map(({ mechanism }) => mechanism), [1, 2]);
  assert.equal(target.getDelegationToken('snapshot-token')?.owner, 'User:snapshot-user');
  assert.equal(target.getClientQuotaRecords()[0]?.key, 'producer_byte_rate');
  assert.deepEqual([...target.getClientMetricsConfigs('snapshot-resource')], [['sample', 'bytes-in']]);
  assert.deepEqual(target.latestMetadataSnapshot && {
    endOffset: target.latestMetadataSnapshot.endOffset,
    epoch: target.latestMetadataSnapshot.epoch,
    sizeBytes: target.latestMetadataSnapshot.sizeBytes,
  }, { endOffset: snapshot.endOffset, epoch: snapshot.epoch, sizeBytes: snapshot.sizeBytes });

  await target.close();
  target = await KafkaLogManager.open({
    logDirectory: join(targetRoot, 'store'),
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  assert.deepEqual(target.listTopics().map(({ name }) => name), ['snapshot-orders']);
  assert.equal(target.getTopic('snapshot-orders')?.length, 2);
  assert.equal(target.latestMetadataSnapshot?.endOffset, snapshot.endOffset);
  assert.equal(target.latestMetadataSnapshot?.epoch, snapshot.epoch);
  await rm(snapshot.path);
  assert.equal(await source.readMetadataSnapshotChunk(snapshot, 0n, 32), undefined);
});

test('log manager rejects metadata snapshots that do not match the retained metadata log', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-snapshot-recovery-'));
  const logDirectory = join(root, 'store');
  const options = {
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
    metadataSnapshotMaxRecordBytesBetweenSnapshots: 1n,
  };
  const manager = await openManager(root, { metadataSnapshotMaxRecordBytesBetweenSnapshots: 1n });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('snapshot-recovery-orders', 1, 100);
  assert.equal(await manager.maybeCreateMetadataSnapshot(), true);
  const snapshot = manager.latestMetadataSnapshot;
  assert.ok(snapshot);
  await manager.close();

  const snapshotBytes = await readFile(snapshot.path);
  await writeFile(snapshot.path, Buffer.from('incomplete snapshot'));
  await assert.rejects(KafkaLogManager.open(options), (error) =>
    /could not be loaded/u.test(error.message) && error.cause !== undefined);
  await writeFile(snapshot.path, encodeKafkaMetadataSnapshot({
    kraftVersion: 0, controllerVoters: [], records: [], featureLevels: new Map([['metadata.version', 33]]),
    leaderEpoch: snapshot.epoch, lastContainedLogTimestamp: 1, maxBatchBytes: 1_000_000,
  }));
  await assert.rejects(KafkaLogManager.open(options), /does not match formatted storage/u);
  await writeFile(snapshot.path, snapshotBytes);

  const mismatchedEpochPath = snapshot.path.replace(/-(\d{10})\.checkpoint$/u, (_match, epoch) =>
    `-${String(Number(epoch) + 1).padStart(10, '0')}.checkpoint`);
  await writeFile(mismatchedEpochPath, snapshotBytes);
  await assert.rejects(KafkaLogManager.open(options), /does not match its snapshot epoch/u);

  await rm(mismatchedEpochPath);
  await rm(snapshot.path);
  await assert.rejects(KafkaLogManager.open(options), /starts after zero and has no matching metadata snapshot/u);
});

test('log manager creates a metadata snapshot when the configured interval elapses', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-snapshot-interval-'));
  const manager = await openManager(root, {
    metadataSnapshotMaxRecordBytesBetweenSnapshots: 1_000_000_000n,
    metadataSnapshotMaxIntervalMs: 60_000n,
  });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  await manager.createTopicIfAbsent('interval-orders', 1, 100);
  assert.equal(await manager.maybeCreateMetadataSnapshot(), false);
  manager.metadataSnapshotCheckStartedAt = BigInt(Date.now() - 60_001);
  const failure = new Error('snapshot storage unavailable');
  const write = t.mock.method(manager, 'writeMetadataSnapshot', async () => {throw failure;});
  try {
    const first = manager.maybeCreateMetadataSnapshot();
    assert.equal(manager.maybeCreateMetadataSnapshot(), first);
    await assert.rejects(first, (error) => error === failure);
    assert.equal(write.mock.callCount(), 1);
    assert.equal(manager.latestMetadataSnapshot, undefined);
  } finally {
    write.mock.restore();
  }
  const snapshotResults = await Promise.all([
    manager.maybeCreateMetadataSnapshot(),
    manager.maybeCreateMetadataSnapshot(),
  ]);
  assert.deepEqual(snapshotResults, [true, true]);
  assert.equal(manager.latestMetadataSnapshot?.endOffset, manager.metadataLogEndOffset);
});

test('log manager ignores snapshot checkpoint names and offsets outside the retained metadata log', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-snapshot-candidates-'));
  const metadataSnapshotMaxRecordBytesBetweenSnapshots = 1_000_000_000n;
  const options = {
    logDirectory: join(root, 'store'),
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
    metadataSnapshotMaxRecordBytesBetweenSnapshots,
  };
  let manager = await openManager(root, { metadataSnapshotMaxRecordBytesBetweenSnapshots });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.close();
  const snapshotDirectory = join(options.logDirectory, '__cluster_metadata-0');
  for (const name of [
    'bad-name.checkpoint',
    `${'0'.repeat(20)}-${'0'.repeat(9)}1.checkpoint`,
    `${'0'.repeat(19)}1-2147483648.checkpoint`,
    `${'9'.repeat(20)}-${'9'.repeat(10)}.checkpoint`,
  ]) {
    await writeFile(join(snapshotDirectory, name), Buffer.from('not a snapshot'));
  }

  manager = await KafkaLogManager.open(options);
  assert.equal(manager.latestMetadataSnapshot, undefined);
  assert.deepEqual(manager.listTopics(), []);
});

test('log manager moves replica logs between configured directories and preserves records', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-directory-move-'));
  const primaryDirectory = join(root, 'primary');
  const secondaryDirectory = join(root, 'secondary');
  await formatKafkaStorage({
    logDirectory: primaryDirectory,
    logDirectories: [secondaryDirectory],
    clusterId,
    nodeId: 1,
  });
  const manager = await KafkaLogManager.open({
    logDirectory: primaryDirectory,
    logDirectories: [secondaryDirectory],
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  await manager.createTopicIfAbsent('moving-orders', 1, 100);
  const sourceLog = manager.getTopic('moving-orders')?.[0];
  assert.ok(sourceLog);
  const partitionRecord = manager.partitionMetadata.get('moving-orders')?.get(0);
  assert.ok(partitionRecord);
  const partitionKey = `${partitionRecord.topicId}\u00000`;
  await sourceLog.append(encodeRecordBatch([{ key: 'order-1', value: 'preserved', timestamp: 1 }], 1_000_000, {
    baseTimestamp: 1,
  }), 0);

  const currentPartitions = manager.topics.get('moving-orders');
  assert.ok(currentPartitions);
  manager.topics.set('moving-orders', [undefined]);
  assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 0, secondaryDirectory), 9);
  assert.equal(manager.localDirectoryAssignments.get(partitionKey)?.directoryId,
    manager.storageDirectories.find(({ path }) => path === secondaryDirectory)?.directoryId);
  const persistDirectoryState = manager.persistDirectoryState;
  manager.persistDirectoryState = async () => { throw new Error('directory state unavailable'); };
  try {
    assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 0, primaryDirectory), 56);
    assert.equal(manager.localDirectoryAssignments.get(partitionKey)?.directoryId,
      manager.storageDirectories.find(({ path }) => path === secondaryDirectory)?.directoryId);
  } finally {
    manager.persistDirectoryState = persistDirectoryState;
  }
  manager.localDirectoryAssignments.delete(partitionKey);
  await manager.persistDirectoryState();
  manager.topics.set('missing-topic-record', [undefined]);
  assert.doesNotThrow(() => manager.getLogDirectoryViews());
  manager.topics.set('moving-orders', currentPartitions);
  manager.topics.delete('missing-topic-record');

  const primary = manager.getLogDirectoryViews().find(({ path }) => path === primaryDirectory);
  assert.equal(primary?.partitions.find(({ topic }) => topic === 'moving-orders')?.isFuture, false);
  assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 0, primaryDirectory), 0);
  const secondaryDirectoryId = manager.storageDirectories.find(({ path }) => path === secondaryDirectory)?.directoryId;
  assert.ok(secondaryDirectoryId);
  const pendingCancellation = {
    topicId: partitionRecord.topicId,
    topic: 'moving-orders',
    partition: 0,
    destinationDirectoryId: secondaryDirectoryId,
    pathSuffix: `.dir-${secondaryDirectoryId}`,
  };
  manager.pendingDirectoryMoves.set(partitionKey, pendingCancellation);
  const cancelDirectoryMove = manager.cancelDirectoryMove;
  manager.cancelDirectoryMove = async () => { throw new Error('pending move could not be cancelled'); };
  try {
    assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 0, primaryDirectory), 56);
  } finally {
    manager.cancelDirectoryMove = cancelDirectoryMove;
    manager.pendingDirectoryMoves.delete(partitionKey);
  }
  assert.equal(await manager.alterReplicaLogDirectory('', 0, secondaryDirectory), 42);
  assert.equal(await manager.alterReplicaLogDirectory('moving-orders', -1, secondaryDirectory), 42);
  assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 0, 'relative-directory'), 42);
  assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 0, join(root, 'missing')), 56);
  const unconfiguredDirectory = join(root, 'unconfigured');
  await mkdir(unconfiguredDirectory);
  assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 0, unconfiguredDirectory), 56);
  assert.equal(await manager.alterReplicaLogDirectory('missing-topic', 0, secondaryDirectory), 3);
  assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 4, secondaryDirectory), 3);

  manager.localDirectoryAssignments.set(partitionKey, {
    topicId: partitionRecord.topicId,
    partition: 0,
    directoryId: 'missing-directory-id',
  });
  assert.throws(() => manager.getLogDirectoryViews(), /assigned to unavailable directory/u);
  manager.localDirectoryAssignments.delete(partitionKey);
  const pendingMove = {
    topicId: partitionRecord.topicId,
    topic: 'moving-orders',
    partition: 0,
    destinationDirectoryId: 'missing-directory-id',
  };
  manager.pendingDirectoryMoves.set(partitionKey, pendingMove);
  assert.doesNotThrow(() => manager.getLogDirectoryViews());
  manager.futureLogs.set(partitionKey, {});
  assert.throws(() => manager.getLogDirectoryViews(), /targets unavailable/u);
  manager.futureLogs.delete(partitionKey);
  manager.pendingDirectoryMoves.delete(partitionKey);

  const originalPartitionRecord = manager.partitionMetadata.get('moving-orders')?.get(0);
  assert.ok(originalPartitionRecord);
  manager.partitionMetadata.get('moving-orders')?.set(0, { ...originalPartitionRecord, replicas: [2] });
  assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 0, secondaryDirectory), 9);
  manager.partitionMetadata.get('moving-orders')?.set(0, originalPartitionRecord);

  assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 0, secondaryDirectory), 0);
  await waitForDirectoryMove(manager, 'moving-orders', secondaryDirectory);
  assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 0, secondaryDirectory), 0);

  const movedLog = manager.getTopic('moving-orders')?.[0];
  assert.ok(movedLog);
  assert.notEqual(movedLog, sourceLog);
  assert.deepEqual(decodeRecordSetWithPosition((await movedLog.fetch(0n, 1_000_000)).records)
    .records.map(({ key, value }) => [Buffer.from(key ?? []).toString(), Buffer.from(value ?? []).toString()]), [
    ['order-1', 'preserved'],
  ]);
  const secondary = manager.getLogDirectoryViews().find(({ path }) => path === secondaryDirectory);
  assert.equal(secondary?.partitions.find(({ topic }) => topic === 'moving-orders')?.isFuture, false);

  assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 0, primaryDirectory), 0);
  await waitForDirectoryMove(manager, 'moving-orders', primaryDirectory);
  assert.equal(manager.getLogDirectoryViews().find(({ path }) => path === primaryDirectory)
    ?.partitions.some(({ topic, isFuture }) => topic === 'moving-orders' && !isFuture), true);

  const assignedDirectory = manager.localDirectoryAssignments.get(partitionKey);
  const currentPartitionsAtDestination = manager.topics.get('moving-orders');
  assert.ok(currentPartitionsAtDestination);
  manager.topics.set('moving-orders', []);
  try {
    assert.equal(await manager.alterReplicaLogDirectory('moving-orders', 0, secondaryDirectory), 9);
  } finally {
    manager.topics.set('moving-orders', currentPartitionsAtDestination);
    if (assignedDirectory) {
      manager.localDirectoryAssignments.set(partitionKey, assignedDirectory);
      await manager.persistDirectoryState();
    }
  }
});

test('log manager cancels and recovers directory promotion failures around source closure', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-directory-promotion-recovery-'));
  const primaryDirectory = join(root, 'primary');
  const secondaryDirectory = join(root, 'secondary');
  await formatKafkaStorage({
    logDirectory: primaryDirectory,
    logDirectories: [secondaryDirectory],
    clusterId,
    nodeId: 1,
  });
  const manager = await KafkaLogManager.open({
    logDirectory: primaryDirectory,
    logDirectories: [secondaryDirectory],
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  await manager.createTopicIfAbsent('promotion-orders', 1, 100);
  const source = manager.getTopic('promotion-orders')?.[0];
  const topicId = manager.getTopicId('promotion-orders');
  const destination = manager.storageDirectories.find(({ path }) => path === secondaryDirectory);
  assert.ok(source);
  assert.ok(topicId);
  assert.ok(destination);

  const startDirectoryMove = manager.startDirectoryMove;
  manager.startDirectoryMove = () => {};
  assert.equal(await manager.alterReplicaLogDirectory('promotion-orders', 0, secondaryDirectory), 0);
  manager.startDirectoryMove = startDirectoryMove;

  const key = `${topicId}\u00000`;
  const move = manager.pendingDirectoryMoves.get(key);
  const future = manager.futureLogs.get(key);
  assert.ok(move);
  assert.ok(future);
  const synchronize = manager.syncFutureReplica.bind(manager);

  manager.syncFutureReplica = async () => { throw new Error('future replica is not ready'); };
  await assert.rejects(manager.promoteDirectoryMove(key, move, source, future), /future replica is not ready/u);
  assert.equal(source.redirectTransition, undefined);
  assert.equal(manager.getTopic('promotion-orders')?.[0], source);

  manager.syncFutureReplica = synchronize;
  let topicLookups = 0;
  const getTopicPartitions = manager.topics.get.bind(manager.topics);
  manager.topics.get = (topic) => {
    topicLookups += 1;
    if (topic === 'promotion-orders' && topicLookups === 2) {
      return undefined;
    }
    return getTopicPartitions(topic);
  };
  await assert.rejects(
    manager.promoteDirectoryMove(key, move, source, future),
    /topic promotion-orders disappeared during a log directory move/u,
  );
  manager.topics.get = getTopicPartitions;
  assert.equal(source.closed, true);
  assert.equal(manager.getTopic('promotion-orders')?.[0], future);
  assert.equal(manager.pendingDirectoryMoves.has(key), false);
  assert.equal(manager.localDirectoryAssignments.get(key)?.directoryId, destination.directoryId);
});

test('directory promotion keeps the old files when the assignment cannot be saved', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-directory-promotion-checkpoint-'));
  const primary = join(root, 'primary');
  const secondary = join(root, 'secondary');
  await formatKafkaStorage({ logDirectory: primary, logDirectories: [secondary], clusterId, nodeId: 1 });
  const logs = [];
  const manager = await KafkaLogManager.open({ logDirectory: primary, logDirectories: [secondary], nodeId: 1,
    maxBatchBytes: 1_000_000, defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000,
    onLog: (event) => logs.push(event) });
  t.after(async () => {await manager.close(); await rm(root, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('orders', 1, 100);
  const source = manager.getTopic('orders')[0];
  const oldFile = source.segments[0].path;
  await source.append(encodeRecordBatch([{ value: 'preserved', timestamp: 1 }], 1_000_000), 1);
  await source.advanceHighWatermark(1n);
  const startMove = manager.startDirectoryMove;
  manager.startDirectoryMove = () => {};
  try {
    assert.equal(await manager.alterReplicaLogDirectory('orders', 0, secondary), 0);
  } finally {
    manager.startDirectoryMove = startMove;
  }
  const key = `${manager.getTopicId('orders')}\u00000`;
  const move = manager.pendingDirectoryMoves.get(key);
  const future = manager.futureLogs.get(key);
  assert.ok(move && future);
  const persist = manager.persistDirectoryState;
  const failure = new Error('assignment storage unavailable');
  manager.persistDirectoryState = async () => {throw failure;};
  try {
    await manager.promoteDirectoryMove(key, move, source, future);
  } finally {
    manager.persistDirectoryState = persist;
  }
  assert.equal(manager.getTopic('orders')[0], future);
  assert.ok((await stat(oldFile)).isFile());
  assert.equal(logs.filter(({ cause }) => cause === failure).length, 1);
  assert.deepEqual(decodeRecordSetWithPosition((await source.fetch(0n, 1_000_000)).records)
    .records.map(({ value }) => Buffer.from(value).toString()), ['preserved']);
  await manager.persistDirectoryState();
});

test('log manager cancels a pending move when the replica is requested in its current directory', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-directory-move-cancel-'));
  const primaryDirectory = join(root, 'primary');
  const secondaryDirectory = join(root, 'secondary');
  await formatKafkaStorage({
    logDirectory: primaryDirectory,
    logDirectories: [secondaryDirectory],
    clusterId,
    nodeId: 1,
  });
  const manager = await KafkaLogManager.open({
    logDirectory: primaryDirectory,
    logDirectories: [secondaryDirectory],
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  await manager.createTopicIfAbsent('cancel-moving-orders', 1, 100);
  const originalReplicaLogsMatch = manager.replicaLogsMatch;
  manager.replicaLogsMatch = () => false;
  try {
    assert.equal(await manager.alterReplicaLogDirectory('cancel-moving-orders', 0, secondaryDirectory), 0);
    assert.equal(await manager.alterReplicaLogDirectory('cancel-moving-orders', 0, primaryDirectory), 0);
  } finally {
    manager.replicaLogsMatch = originalReplicaLogsMatch;
  }

  const directories = manager.getLogDirectoryViews();
  assert.equal(directories.find(({ path }) => path === primaryDirectory)
    ?.partitions.some(({ topic, isFuture }) => topic === 'cancel-moving-orders' && !isFuture), true);
  assert.equal(directories.find(({ path }) => path === secondaryDirectory)
    ?.partitions.some(({ topic }) => topic === 'cancel-moving-orders'), false);
});

test('log manager synchronizes future replicas across offsets, watermarks, and retained starts', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-sync-future-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('sync-future', 1, 1);
  const topicId = manager.getTopicId('sync-future');
  const directoryId = manager.storageDirectories[0]?.directoryId;
  assert.ok(topicId);
  assert.ok(directoryId);
  const move = {
    topicId,
    topic: 'sync-future',
    partition: 0,
    destinationDirectoryId: directoryId,
    pathSuffix: '',
  };

  const truncatedFuture = {
    logStartOffset: 0n,
    localLogStartOffset: 0n,
    logEndOffset: 4n,
    highWatermark: 4n,
    async truncateTo(offset) { this.logEndOffset = offset; },
    async resetHighWatermark(offset) { this.highWatermark = offset; },
    async advanceHighWatermark(offset) { this.highWatermark = offset; },
    async advanceLogStartOffset(offset) { this.logStartOffset = offset; },
    async advanceLocalLogStartOffset(offset) { this.localLogStartOffset = offset; },
  };
  let synchronizedTransactions = 0;
  const source = {
    logStartOffset: 1n,
    localLogStartOffset: 2n,
    logEndOffset: 3n,
    highWatermark: 2n,
    lastFetchedEpoch: 7,
    async synchronizeOngoingTransactionsTo() { synchronizedTransactions += 1; },
  };
  assert.equal(await manager.syncFutureReplica(move, source, truncatedFuture), truncatedFuture);
  assert.equal(truncatedFuture.logEndOffset, 3n);
  assert.equal(truncatedFuture.highWatermark, 2n);
  assert.equal(truncatedFuture.logStartOffset, 1n);
  assert.equal(truncatedFuture.localLogStartOffset, 2n);

  const appendedFuture = {
    logStartOffset: 0n,
    localLogStartOffset: 0n,
    logEndOffset: 1n,
    highWatermark: 0n,
    async appendAsFollower(records, leaderEpoch) {
      assert.deepEqual([...records], [1, 2, 3]);
      assert.equal(leaderEpoch, 7);
      this.logEndOffset = 4n;
    },
    async resetHighWatermark(offset) { this.highWatermark = offset; },
    async advanceHighWatermark(offset) { this.highWatermark = offset; },
    async advanceLogStartOffset(offset) { this.logStartOffset = offset; },
    async advanceLocalLogStartOffset(offset) { this.localLogStartOffset = offset; },
  };
  const copyingSource = {
    ...source,
    logEndOffset: 4n,
    highWatermark: 3n,
    async fetch(offset, maxBytes, allowOversizedFirstBatch, isolationLevel, maxOffset) {
      assert.equal(offset, 1n);
      assert.ok(maxBytes > 0);
      assert.equal(allowOversizedFirstBatch, true);
      assert.equal(isolationLevel, 0);
      assert.equal(maxOffset, 4n);
      return { records: Uint8Array.of(1, 2, 3) };
    },
  };
  assert.equal(await manager.syncFutureReplica(move, copyingSource, appendedFuture), appendedFuture);
  assert.equal(appendedFuture.logEndOffset, 4n);
  assert.equal(appendedFuture.highWatermark, 3n);
  assert.equal(appendedFuture.logStartOffset, 1n);
  assert.equal(appendedFuture.localLogStartOffset, 2n);
  assert.equal(synchronizedTransactions, 2);

  let closedInitialFuture = false;
  const initialFuture = {
    logStartOffset: 0n,
    logEndOffset: 1n,
    highWatermark: 1n,
    async close() { closedInitialFuture = true; },
  };
  const reopenedFuture = {
    logStartOffset: 0n,
    logEndOffset: 0n,
    highWatermark: 5n,
    async close() {},
    async resetHighWatermark(offset) { this.highWatermark = offset; },
  };
  const originalOpenFutureReplica = manager.openFutureReplica;
  manager.openFutureReplica = async () => reopenedFuture;
  let missingBatchFetches = 0;
  try {
    const reopened = await manager.syncFutureReplica(move, {
      ...source,
      logStartOffset: 3n,
      logEndOffset: 5n,
      highWatermark: 4n,
      async fetch(offset, maxBytes, allowOversizedFirstBatch, isolationLevel, maxOffset) {
        assert.equal(offset, 0n);
        assert.ok(maxBytes > 0);
        assert.equal(allowOversizedFirstBatch, true);
        assert.equal(isolationLevel, 0);
        assert.equal(maxOffset, 5n);
        missingBatchFetches += 1;
        return { records: null };
      },
    }, initialFuture);
    assert.equal(reopened, reopenedFuture);
  } finally {
    manager.openFutureReplica = originalOpenFutureReplica;
  }
  assert.equal(closedInitialFuture, true);
  assert.equal(missingBatchFetches, 1);
  assert.equal(reopenedFuture.highWatermark, 0n);

  const stalledFuture = {
    logStartOffset: 0n,
    logEndOffset: 0n,
    highWatermark: 0n,
    async appendAsFollower() {},
  };
  await manager.syncFutureReplica(move, {
    ...source,
    logStartOffset: 0n,
    logEndOffset: 1n,
    highWatermark: 1n,
    async fetch() { return { records: Uint8Array.of(1) }; },
  }, stalledFuture);
  assert.equal(stalledFuture.logEndOffset, 0n);
});

test('log manager records offline replica directories and rolls back failed assignments', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-offline-directory-'));
  const primaryDirectory = join(root, 'primary');
  const secondaryDirectory = join(root, 'secondary');
  await formatKafkaStorage({
    logDirectory: primaryDirectory,
    logDirectories: [secondaryDirectory],
    clusterId,
    nodeId: 1,
  });
  const manager = await KafkaLogManager.open({
    logDirectory: primaryDirectory,
    logDirectories: [secondaryDirectory],
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  t.after(async () => {
    if (originalPartitions) {
      manager.topics.set('offline-orders', originalPartitions);
    }
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  await manager.createTopicIfAbsent('offline-orders', 1, 100);
  const originalPartitions = manager.topics.get('offline-orders');
  assert.ok(originalPartitions?.[0]);
  manager.topics.set('offline-orders', [undefined]);
  const originalPersistDirectoryState = manager.persistDirectoryState;
  manager.persistDirectoryState = async () => { throw new Error('directory state unavailable'); };
  assert.equal(await manager.alterReplicaLogDirectory('offline-orders', 0, secondaryDirectory), 56);
  assert.equal(manager.localDirectoryAssignments.size, 0);

  manager.persistDirectoryState = originalPersistDirectoryState;
  assert.equal(await manager.alterReplicaLogDirectory('offline-orders', 0, secondaryDirectory), 9);
  assert.equal([...manager.localDirectoryAssignments.values()][0]?.directoryId,
    manager.storageDirectories.find(({ path }) => path === secondaryDirectory)?.directoryId);

  manager.persistDirectoryState = async () => { throw new Error('directory state unavailable'); };
  assert.equal(await manager.alterReplicaLogDirectory('offline-orders', 0, primaryDirectory), 56);
  assert.equal([...manager.localDirectoryAssignments.values()][0]?.directoryId,
    manager.storageDirectories.find(({ path }) => path === secondaryDirectory)?.directoryId);
  manager.persistDirectoryState = originalPersistDirectoryState;

  const records = manager.partitionMetadata.get('offline-orders');
  assert.ok(records?.get(0));
  records.set(0, { ...records.get(0), replicas: [2] });
  assert.equal(await manager.alterReplicaLogDirectory('offline-orders', 0, primaryDirectory), 9);
  manager.topics.set('offline-orders', originalPartitions);
  await manager.close();
  assert.equal(await manager.alterReplicaLogDirectory('offline-orders', 0, primaryDirectory), 56);
});

test('log manager stores and removes ACL, SCRAM, token, quota, and configuration metadata', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-metadata-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('orders', 1, 100);
  assert.equal(manager.getScramCredential('missing-user', 1), undefined);
  assert.equal(manager.getAcl('missing-acl'), undefined);
  assert.equal(manager.getDelegationToken('missing-token'), undefined);

  assert.equal(await manager.alterDelegationTokenRecords([]), 'updated');
  assert.equal(await manager.alterClientQuotaRecords([], 100), 'updated');
  assert.equal(await manager.alterAclRecords([]), 'updated');
  assert.equal(await manager.alterScramCredentialRecords([]), 'updated');
  assert.equal(await manager.alterTopicConfigs('orders', new Map()), 'updated');
  assert.equal(await manager.alterTopicConfigs('missing', new Map([['cleanup.policy', 'compact']])), 'missing');
  assert.equal(await manager.alterTopicConfigs('orders', new Map([['cleanup.policy', 'compact']]), true), 'validated');
  assert.equal(await manager.alterClientMetricsConfigs('resource-a', new Map(), true), 'validated');
  assert.equal(await manager.alterClientMetricsConfigs('resource-a', new Map()), 'updated');
  assert.throws(() => manager.alterDelegationTokenRecords([], -1), /invalid records or commit timeout/u);
  assert.throws(() => manager.alterDelegationTokenRecords([{ type: 'unknown' }]), /invalid records or commit timeout/u);
  assert.throws(() => manager.alterClientQuotaRecords([], -1), /invalid records or commit timeout/u);
  assert.throws(() => manager.alterClientQuotaRecords([{ type: 'unknown' }], 100), /invalid records or commit timeout/u);
  assert.throws(() => manager.alterClientMetricsConfigs('', new Map()), /must not be empty/u);
  assert.throws(() => manager.alterClientMetricsConfigs('resource-a', new Map([['', 'value']])), /must not be empty/u);

  assert.equal(await manager.alterTopicConfigs('orders', new Map([
    ['cleanup.policy', 'compact'],
    ['retention.ms', '120000'],
  ])), 'updated');
  assert.equal(manager.getTopicConfigs('orders').get('cleanup.policy'), 'compact');
  assert.equal(manager.getTopicConfigValues('orders').get('retention.ms'), '120000');
  assert.equal(await manager.alterTopicConfigs('orders', new Map([['cleanup.policy', null]])), 'updated');
  assert.equal(manager.getTopicConfigs('orders').has('cleanup.policy'), false);
  assert.equal(manager.getTopicConfigValues('orders').get('cleanup.policy'), 'delete');

  assert.equal(await manager.alterClientMetricsConfigs('resource-a', new Map([
    ['sample', 'bytes-in'],
    ['disabled', null],
  ])), 'updated');
  assert.deepEqual([...manager.getClientMetricsConfigs('resource-a')], [['sample', 'bytes-in']]);
  assert.deepEqual(manager.listClientMetricsConfigResources(), ['resource-a']);
  assert.equal(await manager.alterClientMetricsConfigs('resource-a', new Map([['sample', null]])), 'updated');
  assert.deepEqual(manager.listClientMetricsConfigResources(), []);

  const token = {
    type: 'delegation-token',
    owner: 'User:user03',
    requester: 'User:admin',
    renewers: ['User:renewal'],
    issueTimestamp: 1n,
    maxTimestamp: 20n,
    expirationTimestamp: 10n,
    tokenId: 'token-1',
  };
  assert.equal(await manager.alterDelegationTokenRecords([token], 100), 'updated');
  assert.deepEqual(manager.getDelegationToken('token-1'), token);
  assert.deepEqual(manager.getDelegationTokens(), [token]);
  assert.equal(await manager.alterDelegationTokenRecords([{ type: 'remove-delegation-token', tokenId: 'token-1' }], 100), 'updated');
  assert.equal(manager.getDelegationToken('token-1'), undefined);
  assert.deepEqual(manager.getDelegationTokens(), []);

  const acl = {
    type: 'access-control-entry',
    id: 'AQEBAQEBAQEBAQEBAQEBAQ',
    resourceType: 2,
    resourceName: 'orders',
    patternType: 3,
    principal: 'User:user03',
    host: '*',
    operation: 3,
    permissionType: 2,
  };
  assert.equal(await manager.alterAclRecords([acl]), 'updated');
  assert.deepEqual(manager.getAcl(acl.id), acl);
  assert.deepEqual(manager.getAcls(), [acl]);
  assert.equal(await manager.alterAclRecords([{ type: 'remove-access-control-entry', id: acl.id }]), 'updated');
  assert.equal(manager.getAcl(acl.id), undefined);
  assert.deepEqual(manager.getAcls(), []);

  const credential = {
    type: 'user-scram-credential',
    name: 'user03',
    mechanism: 1,
    salt: Uint8Array.of(1, 2, 3),
    storedKey: new Uint8Array(32).fill(4),
    serverKey: new Uint8Array(32).fill(5),
    iterations: 4096,
  };
  assert.equal(await manager.alterScramCredentialRecords([credential]), 'updated');
  assert.deepEqual(manager.getScramCredential('user03', 1), credential);
  assert.deepEqual(manager.getScramCredentials(), [credential]);
  assert.deepEqual(manager.getScramCredentials(['user06']), []);
  assert.equal(await manager.alterScramCredentialRecords([
    { type: 'remove-user-scram-credential', name: 'user03', mechanism: 1 },
  ]), 'updated');
  assert.equal(manager.getScramCredential('user03', 1), undefined);
  assert.deepEqual(manager.getScramCredentials(), []);

  const quota = {
    type: 'client-quota',
    entity: [{ entityType: 'user', entityName: 'user03' }],
    key: 'producer_byte_rate',
    value: 1000,
    remove: false,
  };
  assert.equal(await manager.alterClientQuotaRecords([quota], 100), 'updated');
  assert.deepEqual(manager.getClientQuotaRecords(), [quota]);
  assert.equal(await manager.alterClientQuotaRecords([{ ...quota, value: 0, remove: true }], 100), 'updated');
  assert.deepEqual(manager.getClientQuotaRecords(), []);

  const committedMetadataViewOffset = manager.committedMetadataViewOffset;
  manager.committedMetadataViewOffset = -1n;
  try {
    assert.equal(manager.getTopicId('orders'), undefined);
    assert.deepEqual(manager.getTopicConfigs('orders'), new Map());
    assert.equal(manager.getScramCredential('user03', 1), undefined);
    assert.deepEqual(manager.getScramCredentials(), []);
    assert.deepEqual(manager.getScramCredentials(['user03']), []);
    assert.equal(manager.getAcl(acl.id), undefined);
    assert.deepEqual(manager.getAcls(), []);
    assert.deepEqual(manager.getClientQuotaRecords(), []);
    assert.equal(manager.getDelegationToken('token-1'), undefined);
    assert.deepEqual(manager.getDelegationTokens(), []);
    assert.deepEqual(manager.getClientMetricsConfigs('resource-a'), new Map());
    assert.deepEqual(manager.listClientMetricsConfigResources(), []);
  } finally {
    manager.committedMetadataViewOffset = committedMetadataViewOffset;
  }
});

test('log manager commits broker, controller, and finalized feature metadata', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-registrations-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('orders', 1, 100);
  assert.equal(manager.getBrokerRegistration(2), undefined);
  assert.equal(manager.getBrokerRegistrationRecordOffset(2), undefined);
  assert.equal(manager.getControllerRegistration(2), undefined);
  const endpoint = { name: 'PLAINTEXT', host: '127.0.0.1', port: 9092, securityProtocol: 0 };
  const registration = {
    type: 'broker-registration',
    brokerId: 1,
    incarnationId: 'AgICAgICAgICAgICAgICAg',
    brokerEpoch: 0n,
    endpoints: [endpoint],
    features: [{ name: 'metadata.version', minSupportedVersion: 1, maxSupportedVersion: 3 }],
    rack: 'rack-a',
    fenced: false,
    inControlledShutdown: false,
    isMigratingZkBroker: false,
    logDirs: [],
    cordonedLogDirs: null,
  };
  assert.throws(() => manager.appendBrokerRegistrationRecord(registration, -1), /commit timeout/u);
  const registered = await manager.appendBrokerRegistrationRecord(registration, 100, true);
  assert.equal(registered.brokerEpoch, registered.endOffset - 1n);
  assert.equal(manager.getBrokerRegistrationRecordOffset(1), registered.endOffset - 1n);
  assert.deepEqual(manager.getBrokerRegistration(1)?.endpoints, [endpoint]);
  assert.equal(manager.getAppliedBrokerRegistration(1)?.brokerId, 1);
  assert.deepEqual(manager.getBrokerRegistrations().map(({ brokerId }) => brokerId), [1]);

  await manager.appendBrokerRegistrationChangeRecord({
    type: 'broker-registration-change',
    brokerId: 1,
    brokerEpoch: registered.brokerEpoch,
    fenced: 1,
    inControlledShutdown: 1,
    logDirs: ['AgICAgICAgICAgICAgICAg'],
  }, 100);
  assert.equal(manager.getBrokerRegistration(1)?.fenced, true);
  assert.equal(manager.getBrokerRegistration(1)?.inControlledShutdown, true);
  assert.deepEqual(manager.getBrokerRegistration(1)?.logDirs, ['AgICAgICAgICAgICAgICAg']);
  assert.deepEqual(await manager.allocateProducerIdBlock(1, registered.brokerEpoch), {
    producerIdStart: 0n,
    producerIdLen: 1000,
  });
  await assert.rejects(manager.allocateProducerIdBlock(2, 0n), /not in the configured broker set/u);
  await assert.rejects(manager.allocateProducerIdBlock(1, -2n), /invalid broker identity/u);
  await assert.rejects(manager.allocateProducerIdBlock(1, 99n), /stale epoch/u);
  const originalGetAppliedBrokerRegistration = manager.getAppliedBrokerRegistration;
  manager.getAppliedBrokerRegistration = () => undefined;
  try {
    await assert.rejects(manager.allocateProducerIdBlock(1, registered.brokerEpoch), /stale epoch/u);
  } finally {
    manager.getAppliedBrokerRegistration = originalGetAppliedBrokerRegistration;
  }
  const originalNextProducerId = manager.nextProducerIdValue;
  manager.nextProducerIdValue = 0x7fff_ffff_ffff_ffffn - 1000n + 1n;
  try {
    await assert.rejects(manager.allocateProducerIdBlock(1, registered.brokerEpoch), /space is exhausted/u);
  } finally {
    manager.nextProducerIdValue = originalNextProducerId;
  }
  const originalRangeCommitWait = manager.waitForMetadataHighWatermark;
  manager.waitForMetadataHighWatermark = async () => false;
  try {
    await assert.rejects(manager.allocateProducerIdBlock(1, registered.brokerEpoch),
      /Timed out waiting for Kafka topic __cluster_metadata metadata to commit/u);
  } finally {
    manager.waitForMetadataHighWatermark = originalRangeCommitWait;
  }
  assert.equal(await manager.unregisterBroker(2, 100), 'not-registered');
  const originalWaitForHighWatermark = manager.waitForMetadataHighWatermark;
  const originalAppendMetadataRecords = manager.appendMetadataRecords;
  const previousMetadataEndOffset = manager.metadataLogEndOffset;
  manager.waitForMetadataHighWatermark = async () => false;
  manager.appendMetadataRecords = async function appendWithoutQuorum(records) {
    await originalAppendMetadataRecords.call(this, records);
    this.metadataLogHighWatermarkValue = previousMetadataEndOffset;
    this.committedMetadataViewOffset = previousMetadataEndOffset;
  };
  let unregisterEndOffset;
  try {
    assert.equal(await manager.unregisterBroker(1, 100), 'timeout');
    unregisterEndOffset = manager.metadataLogEndOffset;
  } finally {
    manager.waitForMetadataHighWatermark = originalWaitForHighWatermark;
    manager.appendMetadataRecords = originalAppendMetadataRecords;
  }
  assert.ok(unregisterEndOffset > previousMetadataEndOffset);
  assert.equal(await manager.unregisterBroker(1, 100), 'timeout');
  assert.equal(manager.metadataLogEndOffset, unregisterEndOffset);
  manager.setMetadataLogHighWatermark(unregisterEndOffset);
  await manager.topicCreationTail;
  assert.equal(manager.getBrokerRegistration(1), undefined);
  assert.deepEqual(manager.getBrokerRegistrations(), []);
  assert.equal(manager.getTopicPartitionMetadata('orders')[0]?.leaderId, -1);
  assert.throws(() => manager.unregisterBroker(-1), /invalid broker ID or timeout/u);

  const controller = {
    type: 'controller-registration',
    controllerId: 1,
    incarnationId: 'AwMDAwMDAwMDAwMDAwMDAw',
    zkMigrationReady: true,
    endpoints: [{ name: 'CONTROLLER', host: 'localhost', port: 9093, securityProtocol: 0 }],
    features: [{ name: 'kraft.version', minSupportedVersion: 0, maxSupportedVersion: 1 }],
  };
  assert.equal(await manager.unregisterController(2, 100), 'not-registered');
  manager.waitForMetadataHighWatermark = async () => false;
  manager.appendMetadataRecords = async function appendWithoutQuorum(records) {
    await originalAppendMetadataRecords.call(this, records);
    this.metadataLogHighWatermarkValue = this.metadataLog.logEndOffset - 1n;
  };
  try {
    await assert.rejects(manager.appendControllerRegistrationRecord(controller, 100),
      /Timed out waiting for Kafka topic __cluster_metadata metadata to commit/u);
  } finally {
    manager.waitForMetadataHighWatermark = originalWaitForHighWatermark;
    manager.appendMetadataRecords = originalAppendMetadataRecords;
  }
  assert.equal(await manager.appendControllerRegistrationRecord(controller, 100), manager.metadataLogEndOffset);
  assert.deepEqual(manager.getControllerRegistration(1), controller);
  assert.deepEqual(manager.getControllerRegistrations(), [controller]);
  assert.equal(await manager.unregisterController(1, 100), 'unregistered');
  assert.equal(manager.getControllerRegistration(1), undefined);
  assert.deepEqual(manager.getControllerRegistrations(), []);
  await manager.appendControllerRegistrationRecord(controller, 100);
  const beforeControllerTimeout = manager.metadataLogEndOffset;
  manager.waitForMetadataHighWatermark = async () => false;
  manager.appendMetadataRecords = async function appendWithoutControllerQuorum(records) {
    await originalAppendMetadataRecords.call(this, records);
    this.metadataLogHighWatermarkValue = beforeControllerTimeout;
    this.committedMetadataViewOffset = beforeControllerTimeout;
  };
  try {
    assert.equal(await manager.unregisterController(1, 100), 'timeout');
  } finally {
    manager.waitForMetadataHighWatermark = originalWaitForHighWatermark;
    manager.appendMetadataRecords = originalAppendMetadataRecords;
  }
  assert.ok(manager.metadataLogEndOffset > beforeControllerTimeout);
  assert.equal(manager.getControllerRegistration(1)?.controllerId, 1);
  assert.throws(() => manager.appendControllerRegistrationRecord({ ...controller, type: 'wrong' }), /invalid records/u);
  assert.throws(() => manager.unregisterController(-1), /invalid controller ID or timeout/u);

  const featureEndOffset = await manager.appendFeatureLevelRecords([
    { type: 'feature-level', name: 'transaction.version', featureLevel: 2 },
    { type: 'feature-level', name: 'removed.feature', featureLevel: 0 },
    { type: 'feature-level', name: 'uncommitted.feature', featureLevel: 1 },
  ], 100);
  assert.equal(manager.getFeatureLevel('transaction.version'), 2);
  assert.equal(manager.getFeatureLevel('removed.feature'), 0);
  assert.equal(manager.getFinalizedFeatureLevels().get('transaction.version'), 2);
  assert.equal(manager.getFinalizedFeatureLevels().has('removed.feature'), false);
  assert.ok(manager.getApiVersionsFeatureState().finalizedFeatures.some(({ name }) => name === 'transaction.version'));
  assert.equal(await manager.appendFeatureLevelRecords([], 100), featureEndOffset);
  manager.waitForMetadataHighWatermark = async () => false;
  try {
    await assert.rejects(manager.appendFeatureLevelRecords([
      { type: 'feature-level', name: 'timeout.feature', featureLevel: 1 },
    ], 100), /Timed out waiting for Kafka topic __cluster_metadata metadata to commit/u);
  } finally {
    manager.waitForMetadataHighWatermark = originalWaitForHighWatermark;
  }
  assert.throws(() => manager.appendFeatureLevelRecords([], -1), /invalid records or commit timeout/u);
  assert.throws(() => manager.appendFeatureLevelRecords([
    { type: 'feature-level', name: '', featureLevel: 1 },
  ], 100), /invalid records or commit timeout/u);

  const committedMetadataViewOffset = manager.committedMetadataViewOffset;
  manager.committedMetadataViewOffset = -1n;
  try {
    assert.equal(manager.getBrokerRegistration(1), undefined);
    assert.equal(manager.getBrokerRegistrationRecordOffset(1), undefined);
    assert.deepEqual(manager.getBrokerRegistrations(), []);
    assert.equal(manager.getControllerRegistration(1), undefined);
    assert.deepEqual(manager.getControllerRegistrations(), []);
    assert.equal(manager.getFeatureLevel('uncommitted.feature'), 0);
    assert.equal(manager.getFinalizedFeatureLevels().has('uncommitted.feature'), false);
    assert.equal(manager.getApiVersionsFeatureState().finalizedFeatures.some(({ name }) => name === 'uncommitted.feature'), false);
    assert.equal(manager.getTopicName(manager.getTopicId('orders') ?? ''), undefined);
    assert.deepEqual(manager.getCommittedPartitionRecords(), []);
  } finally {
    manager.committedMetadataViewOffset = committedMetadataViewOffset;
  }

});

test('log manager imports legacy topic metadata and rejects invalid snapshots', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-legacy-metadata-'));
  const logDirectory = join(root, 'store');
  const managerOptions = {
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  };
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  await writeFile(join(logDirectory, 'metadata.json'), JSON.stringify({
    version: 1,
    topics: [{ name: 'legacy-orders', partitionCount: 2 }],
  }));
  let manager = await KafkaLogManager.open(managerOptions);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  assert.equal(manager.getTopic('legacy-orders')?.length, 2);
  assert.deepEqual(JSON.parse(await readFile(join(logDirectory, 'metadata.json.migrated'), 'utf8')), {
    version: 1,
    topics: [{ name: 'legacy-orders', partitionCount: 2 }],
  });
  await manager.close();
  manager = await KafkaLogManager.open(managerOptions);
  assert.equal(manager.getTopic('legacy-orders')?.length, 2);

  await manager.close();
  const invalidSnapshots = [
    ['{', /has invalid JSON/u],
    ['null', /unsupported format/u],
    ['[]', /unsupported format/u],
    [JSON.stringify({ version: 3, topics: [] }), /unsupported format/u],
    [JSON.stringify({ version: 1, topics: [null] }), /invalid topic/u],
    [JSON.stringify({ version: 1, topics: [{ name: 'orders', partitionCount: 0 }] }), /invalid topic/u],
    [JSON.stringify({ version: 1, topics: [{ name: '..', partitionCount: 1 }] }), /topic name/u],
    [JSON.stringify({ version: 1, topics: [
      { name: 'orders', partitionCount: 1 }, { name: 'orders', partitionCount: 2 },
    ] }), /repeats topic orders/u],
    [JSON.stringify({ version: 2, topics: [] }), /invalid cluster ID/u],
    [JSON.stringify({ version: 2, clusterId: 'bad', topics: [] }), /invalid cluster ID/u],
    [JSON.stringify({ version: 2, clusterId: 'AwMDAwMDAwMDAwMDAwMDAw', topics: [] }), /different cluster ID/u],
  ];
  for (const [contents, message] of invalidSnapshots) {
    await writeFile(join(logDirectory, 'metadata.json'), contents);
    await assert.rejects(KafkaLogManager.open(managerOptions), message);
  }
  await writeFile(join(logDirectory, 'metadata.json'), JSON.stringify({
    version: 1,
    topics: [{ name: 'legacy-archive-conflict', partitionCount: 1 }],
  }));
  await assert.rejects(KafkaLogManager.open(managerOptions), /metadata archive already exists/u);
});

test('log manager reports an unreadable legacy metadata path and can reopen after it is corrected', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-legacy-path-'));
  const logDirectory = join(root, 'store');
  const metadataPath = join(logDirectory, 'metadata.json');
  const options = { logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1 };
  t.after(() => rm(root, { recursive: true, force: true }));
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  await mkdir(metadataPath);

  await assert.rejects(KafkaLogManager.open(options), (error) => {
    assert.match(error.message, /metadata at .* could not be read/u);
    assert.equal(error.cause?.code, 'EISDIR');
    return true;
  });

  await rm(metadataPath, { recursive: true });
  const manager = await KafkaLogManager.open(options);
  try {
    assert.deepEqual(manager.listTopics(), []);
  } finally {
    await manager.close();
  }
});

test('log manager rejects malformed persisted replica directory state', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-directory-state-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const cases = [
    ['{', /invalid JSON/u],
    [JSON.stringify({ version: 2, assignments: [], moves: [] }), /invalid format/u],
    [JSON.stringify({ version: 1, assignments: [null], moves: [] }), /directory assignment .* invalid/u],
  ];

  for (let index = 0; index < 3; index += 1) {
    const caseRoot = join(root, `assignment-${index}`);
    const primary = join(caseRoot, 'primary');
    const secondary = join(caseRoot, 'secondary');
    const identity = await formatKafkaStorage({
      logDirectory: primary,
      logDirectories: [secondary],
      clusterId,
      nodeId: 1,
    });
    const secondaryIdentity = await loadKafkaStorageDirectoryIdentity(secondary);
    const assignment = {
      topicId: 'topic-a',
      partition: 0,
      directoryId: identity.directoryId,
      pathSuffix: '',
    };
    const move = {
      topicId: 'topic-a',
      topic: 'orders',
      partition: 0,
      sourceDirectoryId: identity.directoryId,
      destinationDirectoryId: secondaryIdentity.directoryId,
      pathSuffix: `.dir-${secondaryIdentity.directoryId}`,
    };
    const directoryStates = [
      cases[index],
      [JSON.stringify({ version: 1, assignments: [{ ...assignment, directoryId: 'unknown' }], moves: [] }),
        /directory assignment .* invalid/u],
      [JSON.stringify({ version: 1, assignments: [{ ...assignment, pathSuffix: '.wrong' }], moves: [] }),
        /directory assignment .* invalid/u],
      [JSON.stringify({ version: 1, assignments: [assignment, assignment], moves: [] }),
        /repeats topic-a-0/u],
      [JSON.stringify({ version: 1, assignments: [], moves: [null] }), /directory move .* invalid/u],
      [JSON.stringify({ version: 1, assignments: [], moves: [{ ...move, sourceDirectoryId: 'unknown' }] }),
        /directory move .* invalid/u],
      [JSON.stringify({ version: 1, assignments: [], moves: [{ ...move, destinationDirectoryId: 'unknown' }] }),
        /directory move .* invalid/u],
      [JSON.stringify({ version: 1, assignments: [], moves: [{ ...move, destinationDirectoryId: identity.directoryId }] }),
        /directory move .* invalid/u],
      [JSON.stringify({ version: 1, assignments: [], moves: [{ ...move, pathSuffix: '.wrong' }] }),
        /directory move .* invalid/u],
      [JSON.stringify({ version: 1, assignments: [], moves: [move, move] }), /repeats move topic-a-0/u],
    ];
    const statePath = join(primary, 'log-directory-state.json');
    for (const [contents, message] of directoryStates) {
      await writeFile(statePath, contents);
      await assert.rejects(KafkaLogManager.open({
        logDirectory: primary,
        logDirectories: [secondary],
        nodeId: 1,
        maxBatchBytes: 1_000_000,
        defaultPartitions: 1,
        logRetentionCheckIntervalMs: 60_000,
      }), message);
    }
  }
});

test('log manager discards pending directory moves for missing partitions during recovery', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-stale-directory-move-'));
  const primary = join(root, 'primary');
  const secondary = join(root, 'secondary');
  const identity = await formatKafkaStorage({
    logDirectory: primary,
    logDirectories: [secondary],
    clusterId,
    nodeId: 1,
  });
  const secondaryIdentity = await loadKafkaStorageDirectoryIdentity(secondary);
  const topic = 'removed-orders';
  const topicId = 'removed-topic-id';
  const pathSuffix = `.dir-${secondaryIdentity.directoryId}`;
  const move = {
    topicId,
    topic,
    partition: 0,
    sourceDirectoryId: identity.directoryId,
    destinationDirectoryId: secondaryIdentity.directoryId,
    pathSuffix,
  };
  const futurePath = join(secondary, 'topics', Buffer.from(topic).toString('hex'), `0.log${pathSuffix}`);
  await writeFile(join(primary, 'log-directory-state.json'), JSON.stringify({
    version: 1,
    assignments: [{ topicId, partition: 0, directoryId: secondaryIdentity.directoryId, pathSuffix }],
    moves: [move],
  }));
  await mkdir(join(futurePath, '..'), { recursive: true });
  await writeFile(futurePath, 'stale future replica');

  const manager = await KafkaLogManager.open({
    logDirectory: primary,
    logDirectories: [secondary],
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  assert.equal(manager.pendingDirectoryMoves.size, 0);
  assert.equal(manager.localDirectoryAssignments.size, 0);
  assert.deepEqual(JSON.parse(await readFile(join(primary, 'log-directory-state.json'), 'utf8')), {
    version: 1,
    assignments: [],
    moves: [],
  });
  await assert.rejects(readFile(futurePath), { code: 'ENOENT' });
});

test('log manager reconciles local partition logs with recovered metadata', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-local-recovery-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  const topic = 'recovered-orders';
  await manager.createTopicIfAbsent(topic, 2, 100);
  const topicId = manager.getTopicId(topic);
  assert.ok(topicId);
  const originalRecords = new Map(manager.partitionMetadata.get(topic));
  const originalLogs = manager.getTopic(topic);
  assert.ok(originalLogs?.[0]);
  assert.ok(originalLogs?.[1]);

  const changePartition = async (partitionId, changes) => {
    const current = manager.getPartitionRecord(topicId, partitionId);
    assert.ok(current);
    const results = await manager.commitPartitionChanges([{
      topicId,
      partitionId,
      expectedLeaderEpoch: current.leaderEpoch,
      expectedPartitionEpoch: current.partitionEpoch,
      ...changes,
    }]);
    assert.equal(results[0]?.status, 'updated');
  };

  await changePartition(0, { replicas: [2], isr: [2], leader: 2 });
  assert.equal(originalLogs[0].closed, true);
  assert.equal(manager.getTopic(topic)?.[0], undefined);
  await changePartition(0, { replicas: [1], isr: [1], leader: 1 });
  assert.ok(manager.getTopic(topic)?.[0]);
  assert.notEqual(manager.getTopic(topic)?.[0], originalLogs[0]);

  await changePartition(1, { replicas: [2], isr: [2], leader: 2 });
  assert.equal(originalLogs[1].closed, true);
  assert.equal(manager.getTopic(topic)?.[1], undefined);
  await changePartition(1, { replicas: [1], isr: [1], leader: 1 });
  assert.ok(manager.getTopic(topic)?.[1]);

  const firstRecord = originalRecords.get(0);
  assert.ok(firstRecord);
  const firstPartitionKey = `${topicId}\u00000`;
  manager.localDirectoryAssignments.set(firstPartitionKey, {
    topicId,
    partition: 0,
    directoryId: 'unavailable-directory',
    pathSuffix: '',
  });
  const reopenedFirstLog = manager.getTopic(topic)?.[0];
  assert.ok(reopenedFirstLog);
  await manager.openLocalTopicPartitions();
  assert.equal(reopenedFirstLog.closed, true);
  assert.equal(manager.getTopic(topic)?.[0], undefined);
  manager.localDirectoryAssignments.delete(firstPartitionKey);
  await manager.openLocalTopicPartitions();

  const currentLogs = manager.getTopic(topic);
  assert.ok(currentLogs?.[0]);
  assert.ok(currentLogs?.[1]);
  const removedTopicId = 'AgICAgICAgICAgICAgICAg';
  manager.pendingTopicDeletes.set(removedTopicId, {
    name: topic,
    offset: manager.metadataLogHighWatermark + 1n,
  });
  await manager.openLocalTopicPartitions();
  assert.equal(currentLogs[0].closed, true);
  assert.equal(currentLogs[1].closed, true);
  assert.equal(manager.getTopic(topic), undefined);
  assert.equal(manager.topicLogIds.has(topic), false);
  manager.pendingTopicDeletes.delete(removedTopicId);
  await manager.openLocalTopicPartitions();
  assert.ok(manager.getTopic(topic)?.[0]);
  assert.ok(manager.getTopic(topic)?.[1]);

  let cleanupRequested = false;
  const queueCleanup = manager.queueCommittedTopicDeleteCleanup;
  manager.queueCommittedTopicDeleteCleanup = (waitForCompletion) => {
    assert.equal(waitForCompletion, false);
    cleanupRequested = true;
    return Promise.resolve();
  };
  manager.pendingTopicDeletes.set(removedTopicId, {
    name: topic,
    offset: manager.metadataLogHighWatermark,
  });
  try {
    await manager.openLocalTopicPartitions();
  } finally {
    manager.queueCommittedTopicDeleteCleanup = queueCleanup;
    manager.pendingTopicDeletes.delete(removedTopicId);
  }
  assert.equal(cleanupRequested, true);

  const beforeStaleTopicId = manager.getTopic(topic)?.[0];
  assert.ok(beforeStaleTopicId);
  manager.topicLogIds.set(topic, 'stale-topic-id');
  await manager.openLocalTopicPartitions();
  assert.equal(beforeStaleTopicId.closed, true);
  assert.notEqual(manager.getTopic(topic)?.[0], beforeStaleTopicId);

  const partitionCount = manager.partitionCounts.get(topic);
  assert.ok(partitionCount);
  const committedFirstLog = manager.getTopic(topic)?.[0];
  assert.ok(committedFirstLog);
  manager.partitionCounts.set(topic, 0);
  await manager.openLocalTopicPartitions();
  assert.equal(manager.getTopic(topic)?.[0], committedFirstLog);
  manager.partitionCounts.set(topic, partitionCount);

  const mappedTopicId = manager.topicIds.get(topic);
  assert.equal(mappedTopicId, topicId);
  manager.topicIds.delete(topic);
  await manager.openLocalTopicPartitions();
  assert.equal(manager.getTopic(topic)?.[0], committedFirstLog);
  manager.topicIds.set(topic, topicId);
});

test('log manager recovers partition logs with bounded concurrency', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-parallel-recovery-'));
  let manager = await openManager(root);
  const topic = 'parallel-recovery';
  await manager.createTopicIfAbsent(topic, 8, 100);
  await manager.close();
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  const originalOpen = KafkaPartitionLog.open;
  let activeOpens = 0;
  let maximumConcurrentOpens = 0;
  KafkaPartitionLog.open = async (...args) => {
    const [options] = args;
    if (options.topic === topic) {
      activeOpens += 1;
      maximumConcurrentOpens = Math.max(maximumConcurrentOpens, activeOpens);
      await new Promise((resolve) => setTimeout(resolve, 10));
      try {
        return await originalOpen(...args);
      } finally {
        activeOpens -= 1;
      }
    }
    return originalOpen(...args);
  };
  try {
    manager = await KafkaLogManager.open({
      logDirectory: join(root, 'store'),
      nodeId: 1,
      maxBatchBytes: 1_000_000,
      defaultPartitions: 1,
      logRetentionCheckIntervalMs: 60_000,
    });
  } finally {
    KafkaPartitionLog.open = originalOpen;
  }

  assert.ok(maximumConcurrentOpens > 1);
  assert.ok(maximumConcurrentOpens <= 4);
  assert.equal(manager.getTopic(topic)?.filter(Boolean).length, 8);
});

test('log manager preserves eligible leader replicas when a broker unregisters', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-unregister-elr-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  const registration = (brokerId, incarnationId) => ({
    type: 'broker-registration',
    brokerId,
    incarnationId,
    brokerEpoch: 0n,
    endpoints: [{ name: 'PLAINTEXT', host: '127.0.0.1', port: 9092 + brokerId, securityProtocol: 0 }],
    features: [{ name: 'metadata.version', minSupportedVersion: 1, maxSupportedVersion: 3 }],
    rack: null,
    fenced: false,
    inControlledShutdown: false,
    isMigratingZkBroker: false,
    logDirs: [],
    cordonedLogDirs: null,
  });
  await manager.appendBrokerRegistrationRecord(registration(1, 'AQEBAQEBAQEBAQEBAQEBAQ'), 100, true);
  await manager.appendBrokerRegistrationRecord(registration(2, 'AgICAgICAgICAgICAgICAg'), 100, true);
  await manager.appendFeatureLevelRecords([{
    type: 'feature-level',
    name: 'eligible.leader.replicas.version',
    featureLevel: 1,
  }], 100);
  await manager.createTopicIfAbsent('elr-orders', 4, 100);
  const topicId = manager.getTopicId('elr-orders');
  assert.ok(topicId);
  const partitions = manager.partitionMetadata.get('elr-orders');
  assert.ok(partitions);
  const first = partitions.get(0);
  const second = partitions.get(1);
  const third = partitions.get(2);
  const fourth = partitions.get(3);
  assert.ok(first);
  assert.ok(second);
  assert.ok(third);
  assert.ok(fourth);
  partitions.set(0, {
    ...first,
    replicas: [1, 2],
    directories: [],
    isr: [1],
    eligibleLeaderReplicas: [2],
    lastKnownElr: [3],
  });
  partitions.set(1, {
    ...second,
    replicas: [1, 3],
    directories: [],
    isr: [1],
    eligibleLeaderReplicas: [3],
    lastKnownElr: [],
  });
  partitions.set(2, {
    ...third,
    replicas: [1, 2, 3],
    directories: [],
    isr: [1, 2],
    eligibleLeaderReplicas: [3],
    lastKnownElr: [4],
  });
  partitions.set(3, {
    ...fourth,
    replicas: [2],
    directories: [],
    leader: 2,
    isr: [2],
    eligibleLeaderReplicas: [],
    lastKnownElr: [],
  });

  assert.equal(await manager.unregisterBroker(1, 100), 'unregistered');
  const promoted = manager.getPartitionRecord(topicId, 0);
  assert.equal(promoted?.leader, 2);
  assert.deepEqual(promoted?.isr, [2]);
  assert.deepEqual(promoted?.eligibleLeaderReplicas, []);
  assert.deepEqual(promoted?.lastKnownElr, []);
  const offline = manager.getPartitionRecord(topicId, 1);
  assert.equal(offline?.leader, -1);
  assert.deepEqual(offline?.isr, []);
  assert.deepEqual(offline?.eligibleLeaderReplicas, [3]);
  assert.deepEqual(offline?.lastKnownElr, [1]);
  const inSync = manager.getPartitionRecord(topicId, 2);
  assert.equal(inSync?.leader, 2);
  assert.deepEqual(inSync?.isr, [2]);
  assert.deepEqual(inSync?.eligibleLeaderReplicas, []);
  assert.deepEqual(inSync?.lastKnownElr, []);
  const unaffected = manager.partitionMetadata.get('elr-orders').get(3);
  assert.equal(unaffected?.leader, 2);
  assert.deepEqual(unaffected?.isr, [2]);
});

test('log manager waits for pending topic deletion before recreating the topic', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-recreate-topic-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  const topic = 'recreated-orders';
  await manager.createTopicIfAbsent(topic, 1, 100);
  const originalTopicId = manager.getTopicId(topic);
  assert.ok(originalTopicId);

  const waitForMetadataHighWatermark = manager.waitForMetadataHighWatermark;
  const cleanupCommittedTopicDeletes = manager.cleanupCommittedTopicDeletes;
  manager.waitForMetadataHighWatermark = async () => false;
  manager.cleanupCommittedTopicDeletes = async () => {};
  try {
    assert.deepEqual(await manager.deleteTopic(topic, 100), {
      status: 'timeout',
      topicId: originalTopicId,
    });
  } finally {
    manager.waitForMetadataHighWatermark = waitForMetadataHighWatermark;
    manager.cleanupCommittedTopicDeletes = cleanupCommittedTopicDeletes;
  }

  manager.pendingTopicDeletes.set('unrelated-topic-id', {
    name: 'unrelated-topic',
    offset: manager.metadataLogHighWatermark,
    fileDeleteDelayMs: 0n,
  });
  assert.equal(manager.pendingTopicDeletes.has(originalTopicId), true);
  const recreated = await manager.createTopicIfAbsent(topic, 1, 100);
  assert.equal(recreated.created, true);
  assert.notEqual(manager.getTopicId(topic), originalTopicId);
  assert.equal(manager.pendingTopicDeletes.has(originalTopicId), false);
});

test('log manager rejects malformed replayed registration, topic, and partition records', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-manager-record-validation-'));
  const manager = await openManager(root);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });

  const malformedRecords = [
    [{ type: 'feature-level', name: '', featureLevel: 0 }, /invalid FeatureLevelRecord/u],
    [{ type: 'broker-registration', brokerId: -1, brokerEpoch: 0n, endpoints: [], features: [], logDirs: [] }, /invalid broker registration data/u],
    [{ type: 'unregister-broker', brokerId: 99, brokerEpoch: 0n }, /unregisters a missing or stale broker/u],
    [{ type: 'broker-registration-change', brokerId: 99, brokerEpoch: 0n }, /changes a missing or stale broker/u],
    [{ type: 'controller-registration', controllerId: -1, endpoints: [], features: [] }, /invalid controller registration data/u],
    [{ type: 'unregister-controller', controllerId: -1 }, /invalid controller unregistration/u],
    [{
      type: 'producer-ids', brokerId: 1, brokerEpoch: 0n, nextProducerId: manager.nextProducerIdValue,
    }, /non-monotonic ProducerIdsRecord/u],
    [{ type: 'remove-user-scram-credential', name: 'missing', mechanism: 1 }, /removes missing SCRAM credentials/u],
    [{ type: 'remove-access-control-entry', id: 'missing' }, /removes missing ACL/u],
    [{ type: 'remove-delegation-token', tokenId: 'missing' }, /removes missing delegation token/u],
  ];
  for (const [record, message] of malformedRecords) {
    assert.throws(() => manager.applyMetadataRecord(record), message);
  }

  const topic = 'record-validation';
  await manager.createTopicIfAbsent(topic, 1, 100);
  const topicId = manager.getTopicId(topic);
  assert.ok(topicId);
  const otherTopicId = 'AgICAgICAgICAgICAgICAg';
  assert.throws(() => manager.applyMetadataRecord({ type: 'topic', name: topic, topicId: otherTopicId }), /repeats topic/u);
  assert.throws(() => manager.applyMetadataRecord({ type: 'topic-config', topicName: 'missing', name: 'cleanup.policy', value: 'delete' }), /configures unknown topic/u);
  assert.throws(() => manager.applyMetadataRecord({ type: 'remove-topic', topicId: otherTopicId }), /removes unknown topic ID/u);
  assert.throws(() => manager.applyMetadataRecord({ type: 'partition-change', topicId: otherTopicId, partitionId: 0, isr: null, leader: -2 }), /references unknown topic ID/u);
  assert.throws(() => manager.applyMetadataRecord({
    type: 'partition', topicId: otherTopicId, partitionId: 0, replicas: [1], isr: [1],
    removingReplicas: [], addingReplicas: [], leader: 1, leaderRecoveryState: 0, leaderEpoch: 0,
    partitionEpoch: 0, directories: [], eligibleLeaderReplicas: null, lastKnownElr: null,
  }), /references unknown topic ID/u);

  const partition = {
    type: 'partition', topicId, partitionId: 1, replicas: [1], isr: [1],
    removingReplicas: [], addingReplicas: [], leader: 1, leaderRecoveryState: 0, leaderEpoch: 0,
    partitionEpoch: 0, directories: [], eligibleLeaderReplicas: null, lastKnownElr: null,
  };
  assert.throws(() => manager.applyMetadataRecord({ ...partition, partitionId: 2 }), /expected 1/u);
  assert.throws(() => manager.applyMetadataRecord({ ...partition, isr: [2] }), /invalid replica metadata/u);
  assert.throws(() => manager.applyMetadataRecord({ type: 'partition-change', topicId, partitionId: 99,
    isr: null, leader: -2 }), /changes unknown partition/u);
  manager.applyMetadataRecord(partition);
  manager.partitionCounts.set(topic, 1);
  assert.throws(() => manager.applyMetadataRecord(partition), /repeats partition/u);
});

test('replaying a controller removal without an earlier registration keeps it absent', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-controller-removal-replay-'));
  const manager = await openManager(root);
  t.after(async () => {await manager.close(); await rm(root, {recursive: true, force: true});});
  manager.applyMetadataRecord({ type: 'unregister-controller', controllerId: 7 });
  assert.equal(manager.getControllerRegistration(7), undefined);
  assert.deepEqual(manager.getControllerRegistrations(), []);
});

test('replaying a legacy kraft feature record keeps the storage identity authoritative', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-legacy-kraft-feature-'));
  const options = { logDirectory: join(root, 'store'), nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 };
  let manager = await openManager(root);
  t.after(async () => {await manager.close(); await rm(root, {recursive: true, force: true});});
  const kraftVersion = manager.getFinalizedFeatureLevels().get('kraft.version');
  assert.ok(kraftVersion === 0 || kraftVersion === 1);
  await manager.appendFeatureLevelRecords([
    { type: 'feature-level', name: 'kraft.version', featureLevel: 1 - kraftVersion },
    { type: 'feature-level', name: 'transaction.version', featureLevel: 2 },
  ], 100);
  await manager.close();
  manager = await KafkaLogManager.open(options);
  assert.equal(manager.getFinalizedFeatureLevels().get('kraft.version'), kraftVersion);
  assert.equal(manager.getFinalizedFeatureLevels().get('transaction.version'), 2);
});
