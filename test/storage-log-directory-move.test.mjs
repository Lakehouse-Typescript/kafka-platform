import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KafkaLogManager } from '../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';
import { decodeRecordSetWithPosition } from '../dist/protocol/record-batch.js';
import { KafkaFileSystemRemoteLogStorage } from '../dist/storage/remote-log-storage.js';

const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';

test('log manager moves a replica to a configured directory and keeps its records', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-directory-move-'));
  const primaryDirectory = join(root, 'primary');
  const secondaryDirectory = join(root, 'secondary');
  await formatKafkaStorage({
    logDirectory: primaryDirectory,
    logDirectories: [secondaryDirectory],
    clusterId,
    nodeId: 1,
  });
  const logManager = await KafkaLogManager.open({
    logDirectory: primaryDirectory,
    logDirectories: [secondaryDirectory],
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  t.after(async () => {
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });

  const created = await logManager.createTopicIfAbsent('orders', 2, 1);
  const source = created.partitions[0];
  assert.ok(source);
  assert.equal(await logManager.alterReplicaLogDirectory('', 0, secondaryDirectory), 42);
  assert.equal(await logManager.alterReplicaLogDirectory('orders', -1, secondaryDirectory), 42);
  assert.equal(await logManager.alterReplicaLogDirectory('orders', 0, join(root, 'unconfigured')), 56);
  assert.equal(await logManager.alterReplicaLogDirectory('missing-topic', 0, secondaryDirectory), 3);

  const partitions = logManager.topics.get('orders');
  const missingReplica = partitions?.[1];
  assert.ok(missingReplica);
  if (partitions) {
    partitions[1] = undefined;
  }
  try {
    assert.equal(await logManager.alterReplicaLogDirectory('orders', 1, secondaryDirectory), 9);
    const assignments = [...logManager.localDirectoryAssignments.values()];
    const originalPersistDirectoryState = logManager.persistDirectoryState;
    logManager.persistDirectoryState = async () => { throw new Error('directory state unavailable'); };
    try {
      assert.equal(await logManager.alterReplicaLogDirectory('orders', 1, primaryDirectory), 56);
      assert.deepEqual([...logManager.localDirectoryAssignments.values()], assignments);
    } finally {
      logManager.persistDirectoryState = originalPersistDirectoryState;
    }
    assert.equal(await logManager.alterReplicaLogDirectory('orders', 1, primaryDirectory), 9);
  } finally {
    if (partitions) {
      partitions[1] = missingReplica;
    }
  }

  const openFutureReplica = logManager.openFutureReplica;
  logManager.openFutureReplica = async () => {throw new Error('future replica unavailable');};
  try {
    assert.equal(await logManager.alterReplicaLogDirectory('orders', 0, secondaryDirectory), 56);
    assert.equal(logManager.pendingDirectoryMoves.size, 0);
    assert.equal(logManager.futureLogs.size, 0);
    assert.equal(logManager.getTopic('orders')[0], source);
  } finally {
    logManager.openFutureReplica = openFutureReplica;
  }

  await source.append(encodeRecordBatch([{ key: 'order-1', value: 'stored', timestamp: 100 }], 1_000_000));
  await source.advanceHighWatermark(1n);
  await source.advanceLogStartOffset(1n);
  await source.append(encodeRecordBatch([{ key: 'order-2', value: 'retained', timestamp: 200 }], 1_000_000));
  await source.advanceHighWatermark(2n);

  assert.deepEqual(await Promise.all([
    logManager.alterReplicaLogDirectory('orders', 0, secondaryDirectory),
    logManager.alterReplicaLogDirectory('orders', 0, secondaryDirectory),
  ]), [0, 0]);
  const deadline = Date.now() + 5_000;
  let moved = logManager.getTopic('orders')?.[0];
  while (moved === source && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
    moved = logManager.getTopic('orders')?.[0];
  }

  assert.ok(moved);
  assert.notEqual(moved, source);
  const secondaryView = logManager.getLogDirectoryViews().find(({ path }) => path === secondaryDirectory);
  assert.equal(secondaryView?.partitions[0]?.log, moved);
  assert.equal(secondaryView?.partitions[0]?.isFuture, false);
  assert.equal(moved.logStartOffset, 1n);
  assert.equal(moved.logEndOffset, 2n);
  assert.equal(moved.highWatermark, 2n);
  assert.ok((await moved.fetch(1n, 1_000_000)).records?.byteLength > 0);
  assert.equal(await logManager.alterReplicaLogDirectory('orders', 0, secondaryDirectory), 0);

  await logManager.close();
  assert.equal(await logManager.alterReplicaLogDirectory('orders', 0, secondaryDirectory), 56);
});

test('moving a tiered replica preserves its global and local log starts across restart', { timeout: 30_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-tiered-directory-move-'));
  const logDirectory = join(root, 'primary');
  const secondary = join(root, 'secondary');
  const remoteRoot = join(root, 'remote');
  await formatKafkaStorage({ logDirectory, logDirectories: [secondary], clusterId, nodeId: 1 });
  const options = { logDirectory, logDirectories: [secondary], nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logSegmentBytes: 1, logLocalRetentionMs: 0n, logRemoteCopyLagMs: 0n,
    logRetentionCheckIntervalMs: 60_000 };
  let manager;
  t.after(async () => {await manager?.close(); await rm(root, { recursive: true, force: true });});
  const open = async () => KafkaLogManager.open({ ...options,
    remoteLogStorageProvider: await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: remoteRoot }) });
  manager = await open();
  await manager.createTopicIfAbsent('tiered', 1, 100, 1, undefined,
    new Map([['remote.storage.enable', 'true'], ['retention.ms', '-1']]));
  const source = manager.getTopic('tiered')[0];
  for (const value of ['one', 'two', 'three', 'four']) {
    await source.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), 1);
  }
  await source.advanceHighWatermark(4n);
  await manager.offloadRemoteLogSegments('tiered', 0, source);
  await manager.cleanupRetentionOnce();
  const localStart = source.localLogStartOffset;
  assert.ok(localStart > 0n);
  assert.equal(source.logStartOffset, 0n);
  assert.equal(await manager.alterReplicaLogDirectory('tiered', 0, secondary), 0);
  const deadline = Date.now() + 10_000;
  while (manager.getTopic('tiered')[0] === source && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  const moved = manager.getTopic('tiered')[0];
  assert.notEqual(moved, source);
  assert.equal(moved.logStartOffset, 0n);
  assert.equal(moved.localLogStartOffset, localStart);
  assert.equal(moved.logEndOffset, 4n);
  assert.equal(manager.getLogDirectoryViews().find(({ path }) => path === secondary)?.partitions[0]?.log, moved);

  await manager.close();
  manager = undefined;
  manager = await open();
  const recovered = manager.getTopic('tiered')[0];
  assert.equal(recovered.logStartOffset, 0n);
  assert.equal(recovered.localLogStartOffset, localStart);
  const fetched = await manager.fetchRemotePartition('tiered', 0, { offset: 0n, maxOffset: 4n,
    maxBytes: 1_000_000, allowOversizedFirstBatch: true, isolationLevel: 0, maxFirstBatchBytes: 1_000_000,
    log: recovered });
  assert.deepEqual(decodeRecordSetWithPosition(fetched.records).records.map(({ value }) => Buffer.from(value).toString()),
    ['one', 'two', 'three'].slice(0, Number(localStart)));
});
