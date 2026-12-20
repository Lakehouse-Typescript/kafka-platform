import assert from 'node:assert/strict';
import { access, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';
import { decodeKafkaVotersRecord } from '../../dist/storage/bootstrap-snapshot.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

test('committing broker defaults refreshes inherited topic settings', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-quorum-defaults-'));
  const logDirectory = join(root, 'broker');
  const voters = [1, 2].map((nodeId) => ({ nodeId, directoryId: generateKafkaUuid(),
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 9092 + nodeId }],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1 }));
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1, controllerVoters: voters });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionMs: 30_000n, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await rm(root, { recursive: true, force: true });});

  const commit = async (operation) => {
    await manager.topicCreationTail;
    manager.setMetadataLogHighWatermark(manager.metadataLogEndOffset);
    const result = await operation;
    await manager.topicCreationTail;
    return result;
  };
  assert.equal((await commit(manager.createTopicIfAbsent('inherited', 1, 100))).committed, true);
  assert.equal((await commit(manager.createTopicIfAbsent('configured', 1, 100, 1, undefined,
    new Map([['retention.ms', '5000']])))).committed, true);
  const inherited = manager.getTopic('inherited')[0];
  const configured = manager.getTopic('configured')[0];
  const update = manager.alterDynamicConfigs(4, '', new Map([['log.retention.ms', '10000']]));
  await manager.topicCreationTail;
  assert.equal(inherited.runtimeConfig.retentionMs, 30_000n);
  assert.equal(await commit(update), 'updated');
  assert.equal(inherited.runtimeConfig.retentionMs, 10_000n);
  assert.equal(configured.runtimeConfig.retentionMs, 5_000n);
});

test('controller voter changes use the metadata control log and survive restart', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-voter-control-log-'));
  const logDirectory = join(root, 'broker');
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const options = { logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 };
  let manager = await KafkaLogManager.open(options);
  t.after(async () => {await manager.close(); await rm(root, { recursive: true, force: true });});

  const local = manager.controllerVoters[0];
  const remote = { nodeId: 2, directoryId: generateKafkaUuid(),
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 9094 }],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1 };
  const initialWatermark = manager.metadataLogHighWatermark;
  const added = await manager.appendControllerVoterSet([local, remote]);
  assert.equal(manager.voterSetRecordOffset, added - 1n);
  assert.equal(manager.metadataLogHighWatermark, initialWatermark);
  const fetched = await manager.fetchMetadataLog(added - 1n, 1_000_000);
  const { records } = decodeRecordSetWithPosition(fetched.records, { includeControlRecords: true });
  assert.deepEqual(decodeKafkaVotersRecord(records[0].value), [local, remote]);
  manager.setMetadataLogHighWatermark(added);

  const removed = await manager.appendControllerVoterSet([local]);
  assert.equal(manager.metadataLogHighWatermark, removed);
  assert.deepEqual(manager.controllerVoters, [local]);
  await manager.close();
  manager = await KafkaLogManager.open(options);
  assert.deepEqual(manager.controllerVoters, [local]);
  assert.equal(manager.metadataLogHighWatermark, removed);
});

test('metadata quorum preserves a topic when an uncommitted deletion is truncated', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-metadata-quorum-'));
  const logDirectory = join(root, 'broker');
  const voters = [1, 2].map((nodeId) => ({
    nodeId,
    directoryId: generateKafkaUuid(),
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 9092 + nodeId }],
    minSupportedKRaftVersion: 0,
    maxSupportedKRaftVersion: 1,
  }));
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1, controllerVoters: voters });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await rm(root, { recursive: true, force: true });});

  const created = await manager.createTopicIfAbsent('orders', 1, 0);
  assert.equal(created.committed, false);
  const creationOffset = manager.metadataLogEndOffset;
  assert.equal(await manager.waitForMetadataHighWatermark(creationOffset, 0), false);
  assert.equal(await manager.waitForMetadataHighWatermark(creationOffset + 1n, 0), false);
  assert.throws(() => manager.setMetadataLogHighWatermark(creationOffset + 1n), /within the log bounds/u);
  assert.throws(() => manager.resetMetadataLogHighWatermark(-1n), /within the log bounds/u);
  manager.setMetadataLogHighWatermark(creationOffset);
  await manager.topicCreationTail;
  const topicId = manager.getTopicId('orders');
  assert.ok(topicId);
  const log = manager.getTopic('orders')[0];
  await log.append(encodeRecordBatch([{ key: 'order', value: 'retained', timestamp: 1 }], 1_000_000));
  await log.advanceHighWatermark(log.logEndOffset);
  await log.checkpointHighWatermark();

  const deletion = await manager.deleteTopic('orders', 0);
  assert.deepEqual(deletion, { status: 'timeout', topicId });
  assert.ok(manager.metadataLogEndOffset > creationOffset);
  await assert.rejects(manager.truncateMetadataLog(creationOffset - 1n), /below its high watermark/u);
  await manager.truncateMetadataLog(creationOffset);
  assert.equal(manager.getTopicId('orders'), topicId);
  const recovered = await manager.getTopic('orders')[0].fetch(0n, 1_000_000);
  assert.equal(Buffer.from(decodeRecordSetWithPosition(recovered.records).records[0].value).toString(), 'retained');

  assert.deepEqual(await manager.deleteTopic('orders', 0), { status: 'timeout', topicId });
  manager.setMetadataLogHighWatermark(manager.metadataLogEndOffset);
  await manager.cleanupCommittedTopicDeletes();
  assert.equal(manager.getTopic('orders'), undefined);
  const topicPath = join(logDirectory, 'topics', Buffer.from('orders').toString('hex'));
  await assert.rejects(access(topicPath), { code: 'ENOENT' });
});

test('partition watermark waits observe progress, cancellation, truncation, and close', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-watermark-'));
  const logDirectory = join(root, 'broker');
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 });
  const log = await KafkaPartitionLog.open({ path: join(root, 'orders.log'), topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 });
  t.after(async () => {await Promise.all([manager.close(), log.close()]); await rm(root, { recursive: true, force: true });});
  await log.append(encodeRecordBatch([{ key: null, value: 'one', timestamp: 1 }], 1_000_000));
  assert.equal(await manager.waitForHighWatermark(log, 2n, 100), false);
  assert.equal(await manager.waitForHighWatermark(log, 1n, 0), false);
  const controller = new AbortController();
  const cancelled = manager.waitForHighWatermark(log, 1n, 10_000, controller.signal);
  controller.abort();
  assert.equal(await cancelled, false);
  const truncated = manager.waitForHighWatermark(log, 1n, 10_000);
  await log.truncateTo(0n);
  manager.notifyRecordsAppended();
  assert.equal(await truncated, false);
  await log.append(encodeRecordBatch([{ key: null, value: 'replacement', timestamp: 2 }], 1_000_000));
  const progress = manager.waitForHighWatermark(log, 1n, 10_000);
  await log.advanceHighWatermark(1n);
  manager.notifyRecordsAppended();
  assert.equal(await progress, true);
  assert.equal(await manager.waitForHighWatermark(log, 1n, 0), true);
  await log.append(encodeRecordBatch([{ key: null, value: 'two', timestamp: 2 }], 1_000_000));
  const closing = manager.waitForHighWatermark(log, 2n, 10_000);
  await manager.close();
  assert.equal(await closing, false);
});

test('timed-out partition expansion opens new partitions after the metadata commits', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-expansion-quorum-'));
  const logDirectory = join(root, 'broker');
  const voters = [1, 2].map((nodeId) => ({ nodeId, directoryId: generateKafkaUuid(),
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 9092 + nodeId }],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1 }));
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1, controllerVoters: voters });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await rm(root, { recursive: true, force: true });});
  assert.equal((await manager.createTopicIfAbsent('orders', 1, 0)).committed, false);
  manager.setMetadataLogHighWatermark(manager.metadataLogEndOffset);
  await manager.topicCreationTail;
  assert.equal(manager.getTopic('orders').filter(Boolean).length, 1);

  assert.deepEqual(await manager.createPartitions('orders', 3, 0, null, false),
    { status: 'timeout', partitionCount: 3 });
  assert.equal(manager.getTopic('orders').filter(Boolean).length, 1);
  manager.setMetadataLogHighWatermark(manager.metadataLogEndOffset);
  await manager.topicCreationTail;
  assert.equal(manager.getTopic('orders').filter(Boolean).length, 3);
  assert.deepEqual(manager.getTopicPartitionMetadata('orders').map(({ partition }) => partition), [0, 1, 2]);
});

test('truncating an uncommitted expansion discards its pending reconciliation', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-expansion-truncate-'));
  const logDirectory = join(root, 'broker');
  const voters = [1, 2].map((nodeId) => ({nodeId, directoryId: generateKafkaUuid(),
    endpoints: [{name: 'CONTROLLER', host: '127.0.0.1', port: 9092 + nodeId}],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1}));
  await formatKafkaStorage({logDirectory, clusterId: generateKafkaUuid(), nodeId: 1, controllerVoters: voters});
  const manager = await KafkaLogManager.open({logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000});
  t.after(async () => {await manager.close(); await rm(root, {recursive: true, force: true});});
  assert.equal((await manager.createTopicIfAbsent('orders', 1, 0)).committed, false);
  const committedOffset = manager.metadataLogEndOffset;
  manager.setMetadataLogHighWatermark(committedOffset);
  await manager.topicCreationTail;
  assert.deepEqual(await manager.createPartitions('orders', 3, 0, null, false),
    {status: 'timeout', partitionCount: 3});
  assert.ok(manager.pendingTopicReconciliationOffsets.has(manager.metadataLogEndOffset));
  await manager.truncateMetadataLog(committedOffset);
  assert.equal(manager.pendingTopicReconciliationOffsets.size, 0);
  assert.equal(manager.getTopic('orders').filter(Boolean).length, 1);
  assert.equal(manager.getTopicPartitionMetadata('orders').length, 1);

  assert.deepEqual(await manager.createPartitions('orders', 2, 0, null, false),
    {status: 'timeout', partitionCount: 2});
  manager.setMetadataLogHighWatermark(manager.metadataLogEndOffset);
  await manager.topicCreationTail;
  assert.equal(manager.getTopic('orders').filter(Boolean).length, 2);
});
