import assert from 'node:assert/strict';
import test from 'node:test';
import { initializeShareGroupStatePartitions } from '../dist/broker/share-group-state-initializer.js';
import { newShareGroupMemberState, newShareGroupState } from '../dist/broker/share-group-state.js';
import { coordinatorNotAvailable } from '../dist/protocol/error-codes.js';

const orders = Buffer.alloc(16, 1).toString('base64url');
const invoices = Buffer.alloc(16, 2).toString('base64url');

function fixture() {
  const group = newShareGroupState('workers');
  const member = newShareGroupMemberState('member');
  member.subscribedTopicNames = ['orders', 'invoices', 'missing'];
  group.members.set(member.memberId, member);
  group.groupEpoch = 4;
  group.initializedTopicPartitions.set(orders, { topicName: 'orders', partitions: new Set([0]) });
  group.initializedTopicPartitions.set(invoices, { topicName: 'invoices', partitions: new Set([0]) });
  const groups = new Map([[group.groupId, group]]);
  const writes = [];
  const context = {
    groups,
    logManager: {
      getTopicId: (name) => ({ orders, invoices })[name],
      getTopicPartitionMetadata: (name) => (name === 'orders' ? [0, 1] : [0])
        .map((partition) => ({ partition, leaderEpoch: 3 })),
    },
    initialize: undefined,
    async appendRecords(partition, records) {
      assert.equal(partition, 2);
      const [{ key, value }] = records;
      assert.equal(key.type, 'share-group-state-partition-metadata');
      writes.push(value);
      const current = groups.get(key.groupId);
      for (const [field, topics] of [
        ['initializingTopicPartitions', value.initializingTopics],
        ['initializedTopicPartitions', value.initializedTopics],
      ]) {
        current[field].clear();
        for (const { topicId, topicName, partitions } of topics) {
          current[field].set(topicId, { topicName, partitions: new Set(partitions) });
        }
      }
      current.deletingTopics.clear();
      for (const { topicId, topicName } of value.deletingTopics) {current.deletingTopics.set(topicId, topicName);}
      return true;
    },
  };
  return { context, group, groups, writes };
}

test('share initialization adds new partitions to known topics without reinitializing completed topics', async () => {
  const { context, group, writes } = fixture();
  group.deletingTopics.set(orders, 'orders');
  let pending;
  context.initialize = async (_groupId, partitions) => {
    pending = partitions;
    return partitions.map(({ topicId, partition }) => ({ topicId, partition, errorCode: 0 }));
  };
  assert.equal(await initializeShareGroupStatePartitions(context, 'workers', 2), 0);
  assert.deepEqual(pending, [{ topicId: orders, partition: 1, leaderEpoch: 3, stateEpoch: 4, startOffset: 0n }]);
  assert.equal(writes.length, 2);
  assert.deepEqual(writes[0].initializingTopics, [{ topicId: orders, topicName: 'orders', partitions: [1] }]);
  assert.deepEqual([...group.initializedTopicPartitions.get(orders).partitions], [0, 1]);
  assert.equal(group.initializingTopicPartitions.size, 0);
  assert.equal(group.deletingTopics.has(orders), false);
  assert.equal(await initializeShareGroupStatePartitions(context, 'workers', 2), 0);
  assert.equal(writes.length, 2);
});

test('share initialization rejects duplicate or unexpected results and cleans up persisted state', async () => {
  for (const result of [
    [{ topicId: orders, partition: 1, errorCode: 0 }, { topicId: orders, partition: 1, errorCode: 0 }],
    [{ topicId: invoices, partition: 0, errorCode: 0 }],
  ]) {
    const { context, group, writes } = fixture();
    context.initialize = async () => result;
    assert.equal(await initializeShareGroupStatePartitions(context, 'workers', 2), coordinatorNotAvailable);
    assert.equal(writes.length, 2);
    assert.equal(group.initializingTopicPartitions.size, 0);
    assert.deepEqual([...group.initializedTopicPartitions.get(orders).partitions], [0]);
  }
});

test('share initialization reports persistence failures and a group removed during initialization', async () => {
  for (const failAt of [1, 2]) {
    const { context } = fixture();
    const append = context.appendRecords;
    let count = 0;
    context.appendRecords = async (...args) => ++count === failAt ? false : append(...args);
    assert.equal(await initializeShareGroupStatePartitions(context, 'workers', 2), coordinatorNotAvailable);
    assert.equal(count, failAt);
  }
  for (const errorCode of [0, 56]) {
    const { context, groups, writes } = fixture();
    context.initialize = async (_groupId, partitions) => {
      groups.delete('workers');
      return partitions.map(({ topicId, partition }) => ({ topicId, partition, errorCode }));
    };
    assert.equal(await initializeShareGroupStatePartitions(context, 'workers', 2), coordinatorNotAvailable);
    assert.equal(writes.length, 1);
  }
});
