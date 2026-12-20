import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

test('metadata replay removes deleted topics and retains unrelated topic data', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-metadata-replay-'));
  const logDirectory = join(root, 'broker');
  const options = { logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 };
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
  let manager = await KafkaLogManager.open(options);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('old-orders', 1, 100);
  const original = manager.getTopicId('old-orders');
  assert.ok(original);
  assert.equal((await manager.deleteTopic('old-orders', 100)).status, 'deleted');
  await manager.createTopicIfAbsent('orders', 1, 100);
  const replacement = manager.getTopicId('orders');
  assert.ok(replacement);
  assert.notEqual(replacement, original);
  const log = manager.getTopic('orders')[0];
  await log.append(encodeRecordBatch([{ key: 'new', value: 'replacement', timestamp: Date.now() }], 1_000_000));
  await log.advanceHighWatermark(log.logEndOffset);
  await log.checkpointHighWatermark();
  await manager.close();
  manager = await KafkaLogManager.open(options);
  assert.equal(manager.getTopicId('orders'), replacement);
  assert.equal(manager.getTopic('old-orders'), undefined);
  assert.equal(manager.getTopicName(original), undefined);
  const fetched = await manager.getTopic('orders')[0].fetch(0n, 1_000_000);
  assert.equal(Buffer.from(decodeRecordSetWithPosition(fetched.records).records[0].value).toString(), 'replacement');
});

test('metadata replay rejects keyed and missing values', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-metadata-record-'));
  const logDirectory = join(root, 'broker');
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await rm(root, { recursive: true, force: true });});
  for (const record of [
    { key: Uint8Array.of(1), value: Uint8Array.of(1), offset: 0n, isControlBatch: false },
    { key: null, value: null, offset: 0n, isControlBatch: false },
  ]) {
    assert.throws(() => manager.replayMetadataRecord(record, new Set()), /null key and a non-null value/u);
  }
});

test('metadata replay preserves the current topic after deleting and recreating the same name', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-recreated-topic-'));
  const logDirectory = join(root, 'broker');
  const options = { logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 };
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
  let manager = await KafkaLogManager.open(options);
  t.after(async () => {
    await manager?.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('orders', 1, 100);
  const original = manager.getTopicId('orders');
  assert.equal((await manager.deleteTopic('orders', 100)).status, 'deleted');
  await manager.createTopicIfAbsent('orders', 1, 100);
  const replacement = manager.getTopicId('orders');
  assert.ok(replacement);
  assert.notEqual(replacement, original);
  const log = manager.getTopic('orders')[0];
  await log.append(encodeRecordBatch([{ key: 'new', value: 'replacement', timestamp: Date.now() }], 1_000_000));
  await log.advanceHighWatermark(log.logEndOffset);
  await log.checkpointHighWatermark();
  await manager.close();
  manager = undefined;

  const topicDirectory = join(logDirectory, 'topics', Buffer.from('orders').toString('hex'));
  const marker = join(topicDirectory, '.topic-id');
  assert.equal(await readFile(marker, 'utf8'), replacement);
  await rm(marker);
  await assert.rejects(KafkaLogManager.open(options), /ambiguous topic ID; files were preserved/u);
  assert.ok((await readFile(join(topicDirectory, '0.log'))).length > 0);
  await writeFile(marker, replacement);
  manager = await KafkaLogManager.open(options);
  assert.equal(manager.getTopicId('orders'), replacement);
  assert.equal(manager.getTopicName(original), undefined);
  assert.equal(manager.getTopic('orders')[0].logEndOffset, 1n);
  const fetched = await manager.getTopic('orders')[0].fetch(0n, 1_000_000);
  assert.equal(Buffer.from(decodeRecordSetWithPosition(fetched.records).records[0].value).toString(), 'replacement');
});

test('existing topic directories without recreation history acquire their topic ID', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-legacy-topic-'));
  const logDirectory = join(root, 'broker');
  const options = { logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 };
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
  let manager = await KafkaLogManager.open(options);
  t.after(async () => {
    await manager?.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('orders', 1, 100);
  const topicId = manager.getTopicId('orders');
  await manager.close();
  manager = undefined;
  const marker = join(logDirectory, 'topics', Buffer.from('orders').toString('hex'), '.topic-id');
  await rm(marker);
  manager = await KafkaLogManager.open(options);
  assert.equal(manager.getTopicId('orders'), topicId);
  assert.equal(await readFile(marker, 'utf8'), topicId);
});
