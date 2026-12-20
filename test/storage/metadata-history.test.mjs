import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaTopicPartitionMetadataHistory } from '../../dist/storage/metadata-history.js';

function partitionRecord(topicId, partitionId, leaderEpoch = 0) {
  return {
    type: 'partition',
    topicId,
    partitionId,
    replicas: [1],
    isr: [1],
    removingReplicas: [],
    addingReplicas: [],
    leader: 1,
    leaderRecoveryState: 0,
    leaderEpoch,
    partitionEpoch: leaderEpoch,
    directories: [],
    eligibleLeaderReplicas: null,
    lastKnownElr: null,
  };
}

test('metadata history exposes topic state only through the requested commit offset', () => {
  const history = new KafkaTopicPartitionMetadataHistory();
  const originalConfigs = new Map([['cleanup.policy', 'compact']]);
  history.recordTopic('orders', 'topic-id-1', originalConfigs, 10n, 0n);
  originalConfigs.set('cleanup.policy', 'delete');

  assert.equal(history.getCommittedTopic('orders', 9n), undefined);
  assert.deepEqual(history.getCommittedTopic('orders', 10n), {
    topicId: 'topic-id-1',
    configs: new Map([['cleanup.policy', 'compact']]),
    endOffset: 10n,
  });

  history.recordTopic('orders', 'topic-id-1', new Map([['cleanup.policy', 'delete']]), 20n, 10n);
  history.recordTopic('orders', null, undefined, 30n, 10n);
  assert.equal(history.getCommittedTopic('orders', 19n)?.configs.get('cleanup.policy'), 'compact');
  assert.equal(history.getCommittedTopic('orders', 20n)?.configs.get('cleanup.policy'), 'delete');
  assert.equal(history.getCommittedTopic('orders', 30n), undefined);
});

test('metadata history returns committed partitions in order and isolates recreated topics', () => {
  const history = new KafkaTopicPartitionMetadataHistory();
  assert.deepEqual(history.getCommittedPartitions('missing', 'old-topic-id', 10n), []);
  const oldPartitionOne = partitionRecord('old-topic-id', 1);
  const oldPartitionZero = partitionRecord('old-topic-id', 0);
  const newPartitionZero = partitionRecord('new-topic-id', 0, 1);
  history.recordPartition('events', oldPartitionOne, 12n, 0n);
  history.recordPartition('events', oldPartitionZero, 11n, 0n);

  assert.deepEqual(history.getCommittedPartitions('events', 'old-topic-id', 10n), []);
  assert.deepEqual(history.getCommittedPartitions('events', 'old-topic-id', 12n), [oldPartitionZero, oldPartitionOne]);

  history.recordPartition('events', newPartitionZero, 20n, 12n);
  assert.equal(history.getCommittedPartition('events', 0, 'old-topic-id', 19n), oldPartitionZero);
  assert.equal(history.getCommittedPartition('events', 0, 'new-topic-id', 19n), undefined);
  assert.equal(history.getCommittedPartition('events', 0, 'new-topic-id', 20n), newPartitionZero);
  assert.deepEqual(history.getCommittedPartitions('events', 'new-topic-id', 20n), [newPartitionZero]);
  history.clear();
  assert.deepEqual(history.getCommittedPartitions('events', 'new-topic-id', 20n), []);
});

test('metadata history compaction preserves the latest committed and later uncommitted versions', () => {
  const history = new KafkaTopicPartitionMetadataHistory();
  history.recordTopic('orders', 'topic-id', new Map([['state', 'one']]), 10n, 0n);
  history.recordTopic('orders', 'topic-id', new Map([['state', 'two']]), 20n, 0n);
  history.recordTopic('orders', 'topic-id', new Map([['state', 'pending']]), 30n, 0n);

  history.compact(20n);

  assert.equal(history.getCommittedTopic('orders', 20n)?.configs.get('state'), 'two');
  assert.equal(history.getCommittedTopic('orders', 30n)?.configs.get('state'), 'pending');
});
