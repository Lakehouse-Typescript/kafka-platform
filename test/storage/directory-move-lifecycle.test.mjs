import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../../dist/storage/storage-format.js';

test('closing while a replica directory is being resolved leaves the move unstarted', async (t) => {
  const root = await fs.mkdtemp(join(tmpdir(), 'kafka-directory-close-'));
  const primary = join(root, 'primary');
  const secondary = join(root, 'secondary');
  await formatKafkaStorage({
    logDirectory: primary, logDirectories: [secondary], clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1,
  });
  const manager = await KafkaLogManager.open({
    logDirectory: primary, logDirectories: [secondary], nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000,
  });
  const realpath = fs.realpath;
  let release;
  const gate = new Promise((resolve) => {release = resolve;});
  let started;
  const resolving = new Promise((resolve) => {started = resolve;});
  t.after(async () => {
    release();
    fs.realpath = realpath;
    syncBuiltinESMExports();
    await manager.close();
    await fs.rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('orders', 1, 100);
  fs.realpath = async (path, ...options) => {
    if (path === secondary) {
      started();
      await gate;
    }
    return realpath(path, ...options);
  };
  syncBuiltinESMExports();

  const move = manager.alterReplicaLogDirectory('orders', 0, secondary);
  await resolving;
  const closing = manager.close();
  release();
  assert.equal(await move, 56);
  await closing;
  assert.equal(manager.pendingDirectoryMoves.size, 0);
});

test('a replica move preserves a destination belonging to an older topic', async (t) => {
  const root = await fs.mkdtemp(join(tmpdir(), 'kafka-directory-topic-'));
  const primary = join(root, 'primary');
  const secondary = join(root, 'secondary');
  await formatKafkaStorage({ logDirectory: primary, logDirectories: [secondary],
    clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory: primary, logDirectories: [secondary],
    nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await fs.rm(root, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('orders', 1, 100);
  const original = manager.getTopic('orders')[0];
  const destination = join(secondary, 'topics', Buffer.from('orders').toString('hex'));
  const marker = join(destination, '.topic-id');
  const previousTopicId = Buffer.alloc(16, 2).toString('base64url');
  assert.notEqual(manager.getTopicId('orders'), previousTopicId);
  await fs.mkdir(destination, { recursive: true });
  await fs.writeFile(marker, previousTopicId);

  assert.equal(await manager.alterReplicaLogDirectory('orders', 0, secondary), 56);
  assert.equal(await fs.readFile(marker, 'utf8'), previousTopicId);
  assert.equal(manager.getTopic('orders')[0], original);
  assert.equal(manager.pendingDirectoryMoves.size, 0);
  await fs.rm(destination, { recursive: true });
  assert.equal(await manager.alterReplicaLogDirectory('orders', 0, secondary), 0);
});

test('deleting a topic cancels its pending move and removes its saved directory assignment', async (t) => {
  const root = await fs.mkdtemp(join(tmpdir(), 'kafka-directory-delete-'));
  const primary = join(root, 'primary');
  const secondary = join(root, 'secondary');
  await formatKafkaStorage({ logDirectory: primary, logDirectories: [secondary],
    clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1 });
  const options = { logDirectory: primary, logDirectories: [secondary],
    nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 };
  let manager = await KafkaLogManager.open(options);
  t.after(async () => {await manager.close(); await fs.rm(root, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('orders', 1, 100);
  const topicId = manager.getTopicId('orders');
  const key = topicId + '\u00000';
  assert.equal(await manager.alterReplicaLogDirectory('orders', 0, secondary), 0);
  const deadline = Date.now() + 10_000;
  while (manager.pendingDirectoryMoves.has(key) && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.equal(manager.pendingDirectoryMoves.has(key), false);
  assert.ok(manager.localDirectoryAssignments.has(key));

  t.mock.method(manager, 'startDirectoryMove', () => {});
  assert.equal(await manager.alterReplicaLogDirectory('orders', 0, primary), 0);
  assert.ok(manager.pendingDirectoryMoves.has(key));
  assert.ok(manager.futureLogs.has(key));
  assert.deepEqual(await manager.deleteTopic('orders', 100), { status: 'deleted', topicId });
  assert.equal(manager.pendingDirectoryMoves.has(key), false);
  assert.equal(manager.futureLogs.has(key), false);
  assert.equal(manager.localDirectoryAssignments.has(key), false);

  await manager.close();
  manager = await KafkaLogManager.open(options);
  assert.equal(manager.getTopicId('orders'), undefined);
  assert.equal(manager.pendingDirectoryMoves.has(key), false);
  assert.equal(manager.localDirectoryAssignments.has(key), false);
});
