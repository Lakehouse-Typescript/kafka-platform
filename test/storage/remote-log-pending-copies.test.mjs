import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { KafkaFileSystemRemoteLogStorage } from '../../dist/storage/remote-log-storage.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

test('remote maintenance resumes matching copies and retires stale or deleting copies', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-pending-copies-'));
  const logDirectory = join(root, 'broker');
  const clusterId = generateKafkaUuid();
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const storage = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logSegmentBytes: 1, logRetentionCheckIntervalMs: 60_000, remoteLogStorageProvider: storage });
  t.after(async () => { await manager.close(); await storage.close(); await rm(root, { recursive: true, force: true }); });

  const prepare = async (name, lag) => {
    await manager.createTopicIfAbsent(name, 1, 1000, 1, undefined, new Map([
      ['remote.storage.enable', 'true'], ['remote.copy.lag.ms', lag], ['retention.ms', '-1'],
    ]));
    const log = manager.getTopic(name)[0];
    for (const value of ['one', 'two', 'three', 'four']) {
      await log.append(encodeRecordBatch([{ value, timestamp: Date.now() }], 1_000_000), 1);
    }
    await log.advanceHighWatermark(4n);
    const scope = { clusterId, topicId: manager.getTopicId(name), partition: 0 };
    const snapshots = [];
    await log.withCompletedRemoteLogSegments(async (segment) => { snapshots.push(segment); });
    assert.equal(snapshots.length, 3);
    const start = async (index, stale = false) => {
      const segment = snapshots[index];
      const metadata = { ...scope, segmentId: generateKafkaUuid(), startOffset: segment.baseOffset,
        endOffset: segment.endOffset, maxTimestampMs: segment.maxTimestampMs, brokerId: 1,
        eventTimestampMs: BigInt(Date.now()) + 1000n,
        segmentSizeBytes: segment.segmentSizeBytes + (stale ? 1 : 0),
        segmentLeaderEpochs: segment.segmentLeaderEpochs, transactionIndexEmpty: segment.transactionIndexEmpty,
        customMetadata: segment.customMetadata, state: 'COPY_SEGMENT_STARTED' };
      await manager.addRemoteLogSegmentMetadata(metadata);
      return metadata;
    };
    return { log, scope, start };
  };

  const delayed = await prepare('delayed', '60000');
  const matching = await delayed.start(0);
  const stale = await delayed.start(1, true);
  const deleting = await delayed.start(2);
  await manager.updateRemoteLogSegmentMetadata({ ...deleting, state: 'DELETE_SEGMENT_STARTED' });
  await manager.offloadRemoteLogSegments('delayed', 0, delayed.log);
  assert.equal((await manager.getRemoteLogSegmentMetadataById(matching)).state, 'COPY_SEGMENT_FINISHED');
  assert.equal((await manager.getRemoteLogSegmentMetadataById(stale)).state, 'DELETE_SEGMENT_FINISHED');
  assert.equal((await manager.getRemoteLogSegmentMetadataById(deleting)).state, 'DELETE_SEGMENT_FINISHED');
  assert.deepEqual((await manager.listRemoteLogSegments(delayed.scope)).map(({ segmentId }) => segmentId), [matching.segmentId]);

  const immediate = await prepare('immediate', '0');
  const old = await immediate.start(0, true);
  await manager.offloadRemoteLogSegments('immediate', 0, immediate.log);
  assert.equal((await manager.getRemoteLogSegmentMetadataById(old)).state, 'DELETE_SEGMENT_FINISHED');
  const copied = await manager.listRemoteLogSegments(immediate.scope);
  assert.equal(copied.length, 3);
  assert.ok(copied.every(({ state }) => state === 'COPY_SEGMENT_FINISHED'));
});

test('remote copies wait while topic deletion is uncommitted and resume after truncation', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-pending-delete-'));
  const logDirectory = join(root, 'broker');
  const clusterId = generateKafkaUuid();
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const storage = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logSegmentBytes: 1, logRetentionCheckIntervalMs: 60_000,
    remoteLogStorageProvider: storage, isMetadataLeader: () => true });
  t.after(async () => { await manager.close(); await storage.close(); await rm(root, { recursive: true, force: true }); });

  await manager.createTopicIfAbsent('orders', 1, 1000, 1, undefined,
    new Map([['remote.storage.enable', 'true'], ['retention.ms', '-1']]));
  const topicId = manager.getTopicId('orders');
  const scope = { clusterId, topicId, partition: 0 };
  const log = manager.getTopic('orders')[0];
  for (const value of ['one', 'two']) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(2n);

  const local = manager.controllerVoters[0];
  const remote = { nodeId: 2, directoryId: generateKafkaUuid(),
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 9094 }],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1 };
  manager.setMetadataLogHighWatermark(await manager.appendControllerVoterSet([local, remote]));
  const beforeDelete = manager.metadataLogEndOffset;
  assert.deepEqual(await manager.deleteTopic('orders', 0), { status: 'timeout', topicId });
  assert.equal(await manager.isReady(scope), false);
  await manager.offloadRemoteLogSegments('orders', 0, log);
  assert.deepEqual(await storage.listSegments(scope), []);

  await manager.truncateMetadataLog(beforeDelete);
  assert.equal(await manager.isReady(scope), true);
  await manager.appendControllerVoterSet([local]);
  await manager.offloadRemoteLogSegments('orders', 0, manager.getTopic('orders')[0]);
  assert.equal((await storage.listSegments(scope)).length, 1);
});
