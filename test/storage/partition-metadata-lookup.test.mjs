import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../../dist/storage/storage-format.js';

test('partition metadata lookup follows committed changes without enumerating the topic', async (t) => {
  const logDirectory = await mkdtemp(join(tmpdir(), 'kafka-partition-metadata-'));
  const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000 });
  t.after(async () => {
    await manager.close();
    await rm(logDirectory, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('orders', 3, 1_000);
  const expected = manager.getTopicPartitionMetadata('orders');
  const enumerate = t.mock.method(manager, 'committedPartitionRecordsForTopic', () => {
    throw new Error('Unexpected topic enumeration');
  });
  for (let partition = 0; partition < expected.length; partition += 1) {
    assert.deepEqual(manager.getTopicPartitionMetadataForPartition('orders', partition), expected[partition]);
  }
  assert.equal(manager.getTopicPartitionMetadataForPartition('orders', 3), undefined);
  assert.equal(manager.getTopicPartitionMetadataForPartition('missing', 0), undefined);
  enumerate.mock.restore();

  const topicId = manager.getTopicId('orders');
  const current = manager.getPartitionRecord(topicId, 1);
  const result = await manager.commitPartitionChanges([{
    topicId, partitionId: 1, expectedLeaderEpoch: current.leaderEpoch,
    expectedPartitionEpoch: current.partitionEpoch, leaderRecoveryState: 1,
  }]);
  assert.equal(result[0].status, 'updated');
  assert.deepEqual(manager.getTopicPartitionMetadataForPartition('orders', 1), manager.getTopicPartitionMetadata('orders')[1]);
  assert.equal((await manager.createPartitions('orders', 5, 1_000, null, false)).status, 'expanded');
  assert.deepEqual(manager.getTopicPartitionMetadataForPartition('orders', 4), manager.getTopicPartitionMetadata('orders')[4]);
  await manager.deleteTopic('orders', 1_000);
  assert.equal(manager.getTopicPartitionMetadataForPartition('orders', 1), undefined);
});
