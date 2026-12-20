import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../../dist/storage/storage-format.js';

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-directory-reconcile-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1 });
  const manager = await KafkaLogManager.open({
    logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('orders', 3, 100);
  return manager;
}

test('reconciliation closes partitions missing from the committed metadata', async (t) => {
  const manager = await fixture(t);
  const topicId = manager.getTopicId('orders');
  const missingLog = manager.getTopic('orders')[1];
  const key = `${topicId}\u00001`;
  const records = manager.committedPartitionRecordsForTopic.bind(manager);
  manager.committedPartitionRecordsForTopic = (name, id) => records(name, id)
    .filter(({ partitionId }) => name !== 'orders' || partitionId !== 1);
  manager.unavailablePartitionPaths.set(key, 'unavailable');
  try {
    await manager.openLocalTopicPartitions();
    assert.equal(missingLog.closed, true);
    assert.equal(manager.unavailablePartitionPaths.has(key), false);
    await manager.openLocalTopicPartitions();
    assert.equal(manager.topics.get('orders')[1], undefined);
  } finally {
    manager.committedPartitionRecordsForTopic = records;
  }
  await manager.openLocalTopicPartitions();
  assert.ok(manager.getTopic('orders')[1]);
});

test('concurrent reconciliation preserves the first failure and can be retried', async (t) => {
  const manager = await fixture(t);
  const logs = manager.getTopic('orders');
  const first = new Error('first partition failed');
  const second = new Error('second partition failed');
  const updates = logs.slice(0, 2).map((log) => log.updateRuntimeConfig);
  logs[0].updateRuntimeConfig = async () => {throw first;};
  logs[1].updateRuntimeConfig = async () => {throw second;};
  try {
    await assert.rejects(manager.openLocalTopicPartitions(), (cause) => cause === first);
  } finally {
    logs[0].updateRuntimeConfig = updates[0];
    logs[1].updateRuntimeConfig = updates[1];
  }
  await manager.openLocalTopicPartitions();
  assert.ok(manager.getTopic('orders').every(Boolean));
});

test('deleting a topic clears only its unavailable directory entries', async (t) => {
  const manager = await fixture(t);
  await manager.createTopicIfAbsent('returns', 1, 100);
  const ordersId = manager.getTopicId('orders');
  const returnsId = manager.getTopicId('returns');
  const ordersKeys = [`${ordersId}\u00000`, `${ordersId}\u00001`];
  const returnsKey = `${returnsId}\u00000`;
  for (const key of [...ordersKeys, returnsKey]) {manager.unavailablePartitionPaths.set(key, 'unavailable');}

  assert.deepEqual(await manager.deleteTopic('orders', 100), { status: 'deleted', topicId: ordersId });
  for (const key of ordersKeys) {assert.equal(manager.unavailablePartitionPaths.has(key), false);}
  assert.equal(manager.unavailablePartitionPaths.get(returnsKey), 'unavailable');
});
