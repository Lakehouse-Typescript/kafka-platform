import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { KafkaFileSystemRemoteLogStorage } from '../../dist/storage/remote-log-storage.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

test('remote operations leave local logs alone when storage or the topic is unavailable', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-unavailable-'));
  const provider = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') });
  const managers = [];
  t.after(async () => {
    for (const manager of managers) {await manager.close();}
    await provider.close();
    await rm(root, { recursive: true, force: true });
  });
  for (const configured of [false, true]) {
    const logDirectory = join(root, configured ? 'tiered' : 'local');
    await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
    const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
      defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000,
      ...(configured ? { remoteLogStorageProvider: provider } : {}) });
    managers.push(manager);
    await manager.createTopicIfAbsent('orders', 1, 1000);
    const log = manager.getTopic('orders')[0];
    const options = { offset: 0n, maxOffset: 0n, maxBytes: 1000, allowOversizedFirstBatch: true,
      isolationLevel: 0, maxFirstBatchBytes: 1000, log };
    assert.equal(await manager.fetchRemotePartition(configured ? 'missing' : 'orders', 0, options), undefined);
    await manager.cleanupRemoteLocalSegments('missing', 0, log);
    await manager.cleanupExpiredRemoteLogSegments('missing', 0, log);
    await manager.offloadRemoteLogSegments('missing', 0, log);
    if (configured) {
      await manager.offloadRemoteLogSegments('orders', 1, log);
      assert.deepEqual(await provider.listSegments({ clusterId: manager.clusterId,
        topicId: manager.getTopicId('orders'), partition: 1 }), []);
    }
    assert.equal(log.logEndOffset, 0n);
  }
});

test('tiered retention reuses copies and removes expired and deleted topic segments', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-tiered-retention-'));
  const logDirectory = join(root, 'broker');
  const clusterId = generateKafkaUuid();
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const provider = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logSegmentBytes: 1, logLocalRetentionMs: 0n, logRemoteCopyLagMs: 0n,
    logRetentionCheckIntervalMs: 60_000, remoteLogStorageProvider: provider });
  t.after(async () => {
    await manager.close();
    await provider.close();
    await rm(root, { recursive: true, force: true });
  });

  const prepare = async (name) => {
    await manager.createTopicIfAbsent(name, 1, 1000, 1, undefined,
      new Map([['remote.storage.enable', 'true'], ['retention.ms', '-1'], ['retention.bytes', '-1']]));
    const log = manager.getTopic(name)[0];
    for (let index = 0; index < 4; index += 1) {
      await log.append(encodeRecordBatch([{ value: `record-${index}`, timestamp: 1 }], 1_000_000), 1);
    }
    await log.advanceHighWatermark(4n);
    return { log, scope: { clusterId, topicId: manager.getTopicId(name), partition: 0 } };
  };
  const orders = await prepare('orders');
  await manager.offloadRemoteLogSegments('orders', 0, orders.log);
  const copied = await manager.listRemoteLogSegments(orders.scope);
  assert.equal(copied.length, 3);
  assert.ok(copied.every(({ state }) => state === 'COPY_SEGMENT_FINISHED'));
  await manager.offloadRemoteLogSegments('orders', 0, orders.log);
  assert.deepEqual((await manager.listRemoteLogSegments(orders.scope)).map(({ segmentId }) => segmentId),
    copied.map(({ segmentId }) => segmentId));
  assert.equal(await manager.alterTopicConfigs('orders', new Map([['local.retention.ms', '9000000000000']])), 'updated');
  await manager.cleanupRetentionOnce();
  assert.equal(orders.log.localLogStartOffset, 0n);
  assert.deepEqual((await manager.listRemoteLogSegments(orders.scope)).map(({ segmentId }) => segmentId),
    copied.map(({ segmentId }) => segmentId));
  assert.equal(await manager.alterTopicConfigs('orders', new Map([['local.retention.ms', '0']])), 'updated');
  await manager.cleanupRetentionOnce();
  assert.equal(orders.log.localLogStartOffset, 3n);
  assert.equal(orders.log.logStartOffset, 0n);
  assert.equal(await manager.alterTopicConfigs('orders', new Map([['retention.ms', '0']])), 'updated');
  await manager.cleanupRetentionOnce();
  assert.equal(orders.log.logStartOffset, 3n);
  assert.deepEqual(await manager.listRemoteLogSegments(orders.scope), []);
  assert.deepEqual(await provider.listSegments(orders.scope), []);

  const deleted = await prepare('deleted');
  await manager.offloadRemoteLogSegments('deleted', 0, deleted.log);
  assert.equal((await provider.listSegments(deleted.scope)).length, 3);
  assert.equal((await manager.deleteTopic('deleted', 1000)).status, 'deleted');
  await manager.cleanupRetentionOnce();
  assert.deepEqual(await provider.listSegments(deleted.scope), []);
});
