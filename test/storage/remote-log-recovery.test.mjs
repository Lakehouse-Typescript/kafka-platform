import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { KafkaFileSystemRemoteLogStorage } from '../../dist/storage/remote-log-storage.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

test('failed remote copies and deletions resume during later maintenance', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-retry-'));
  const logDirectory = join(root, 'broker');
  const clusterId = generateKafkaUuid();
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const storage = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') });
  const events = [];
  const copyFailure = new Error('copy unavailable');
  const deleteFailure = new Error('delete unavailable');
  let failCopy = true;
  let failDelete = false;
  let failedSegment;
  const provider = {
    async storeSegment(descriptor, files) {
      if (failCopy) {
        failCopy = false;
        failedSegment = descriptor;
        throw copyFailure;
      }
      await storage.storeSegment(descriptor, files);
    },
    readSegmentFile: storage.readSegmentFile.bind(storage),
    listSegments: storage.listSegments.bind(storage),
    verifySegment: storage.verifySegment.bind(storage),
    async deleteSegment(identity) {
      if (failDelete) {throw deleteFailure;}
      await storage.deleteSegment(identity);
    },
  };
  const manager = await KafkaLogManager.open({
    logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1,
    logSegmentBytes: 1, logLocalRetentionMs: 0n, logRemoteCopyLagMs: 0n,
    logRetentionCheckIntervalMs: 60_000, remoteLogStorageProvider: provider,
    onLog: (event) => events.push(event),
  });
  t.after(async () => {
    await manager.close();
    await storage.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('orders', 1, 1000, 1, undefined,
    new Map([['remote.storage.enable', 'true'], ['remote.log.delete.on.disable', 'true'], ['retention.ms', '-1']]));
  const log = manager.getTopic('orders')[0];
  const scope = { clusterId, topicId: manager.getTopicId('orders'), partition: 0 };
  for (const value of ['one', 'two', 'three']) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(3n);

  await assert.rejects(manager.offloadRemoteLogSegments('orders', 0, log), (cause) => cause === copyFailure);
  assert.equal((await manager.getRemoteLogSegmentMetadataById(failedSegment)).state, 'DELETE_SEGMENT_FINISHED');
  assert.deepEqual(await manager.listRemoteLogSegments(scope), []);
  await manager.offloadRemoteLogSegments('orders', 0, log);
  const copied = await manager.listRemoteLogSegments(scope);
  assert.equal(copied.length, 2);

  assert.equal(await manager.alterTopicConfigs('orders', new Map([['remote.storage.enable', 'false']])), 'updated');
  failDelete = true;
  await manager.cleanupDeletedRemoteLogSegments();
  await manager.cleanupDeletedRemoteLogSegments();
  assert.ok((await manager.listRemoteLogSegments(scope)).every(({ state }) => state === 'DELETE_SEGMENT_STARTED'));
  assert.equal(events.filter(({ cause }) => cause === deleteFailure).length, 1);
  failDelete = false;
  await manager.cleanupDeletedRemoteLogSegments();
  assert.deepEqual(await manager.listRemoteLogSegments(scope), []);
  assert.deepEqual(await storage.listSegments(scope), []);
  for (const segment of copied) {
    assert.equal((await manager.getRemoteLogSegmentMetadataById(segment)).state, 'DELETE_SEGMENT_FINISHED');
  }

  await manager.createTopicIfAbsent('expired', 1, 1000, 1, undefined,
    new Map([['remote.storage.enable', 'true'], ['retention.ms', '-1']]));
  const expiredLog = manager.getTopic('expired')[0];
  const expiredScope = { clusterId, topicId: manager.getTopicId('expired'), partition: 0 };
  for (const value of ['one', 'two', 'three']) {
    await expiredLog.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), 1);
  }
  await expiredLog.advanceHighWatermark(3n);
  await manager.offloadRemoteLogSegments('expired', 0, expiredLog);
  const expired = await manager.listRemoteLogSegments(expiredScope);
  assert.equal(expired.length, 2);
  await manager.alterTopicConfigs('expired', new Map([['retention.ms', '0']]));
  failDelete = true;
  await manager.cleanupRetentionOnce();
  assert.equal(expiredLog.logStartOffset, 2n);
  assert.equal((await manager.getRemoteLogSegmentMetadataById(expired[0])).state, 'DELETE_SEGMENT_STARTED');
  failDelete = false;
  await manager.cleanupRetentionOnce();
  assert.deepEqual(await manager.listRemoteLogSegments(expiredScope), []);
  assert.deepEqual(await storage.listSegments(expiredScope), []);
  for (const segment of expired) {
    assert.equal((await manager.getRemoteLogSegmentMetadataById(segment)).state, 'DELETE_SEGMENT_FINISHED');
  }
});
