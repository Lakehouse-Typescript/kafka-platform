import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaShareStateManager, shareGroupStateTopic } from '../dist/broker/share-state-manager.js';
import { KafkaLogManager } from '../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';

test('share state maintenance snapshots cold state and prunes only safe offsets', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'share-maintenance-'));
  const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  await formatKafkaStorage({ logDirectory: root, clusterId, nodeId: 1 });
  const logs = await KafkaLogManager.open({ logDirectory: root, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 });
  let manager;
  t.after(async () => {
    await manager?.close();
    await logs.close();
    await rm(root, { recursive: true, force: true });
  });
  await logs.createTopicIfAbsent('orders', 1, 100);
  await logs.createTopicIfAbsent(shareGroupStateTopic, 1, 100);
  manager = await KafkaShareStateManager.open(logs, 1, false, {
    coldPartitionSnapshotIntervalMs: 60_000, stateTopicPruneIntervalMs: 60_000,
  });
  const identity = { groupId: 'workers', topicId: logs.getTopicId('orders'), partition: 0 };
  const initial = { snapshotEpoch: 0, stateEpoch: 1, leaderEpoch: 1, startOffset: 0n,
    deliveryCompleteCount: 0, createTimestamp: 100n, writeTimestamp: 100n, stateBatches: [] };
  await manager.writeSnapshot(identity, initial);
  const log = logs.getTopic(shareGroupStateTopic)[0];
  await manager.runMaintenance();
  assert.equal(log.logStartOffset, 0n);
  manager.lastColdSnapshotAt = Date.now() - 60_001;
  manager.lastPruneAt = Date.now() - 60_001;
  const lastSnapshotAt = manager.lastColdSnapshotAt;
  const append = manager.appendRecord;
  manager.appendRecord = async () => 16;
  await manager.runMaintenance();
  assert.equal(manager.lastColdSnapshotAt, lastSnapshotAt);
  assert.equal(log.logStartOffset, 0n);
  manager.appendRecord = append;
  await manager.runMaintenance();
  const snapshot = await manager.readState(identity);
  assert.equal(snapshot.snapshotEpoch, 1);
  assert.ok(snapshot.writeTimestamp > initial.writeTimestamp);
  assert.ok(log.logStartOffset > 0n);
  assert.ok(log.logStartOffset <= log.highWatermark);
  await manager.deleteState(identity);
  assert.equal(await manager.readState(identity), undefined);
});
