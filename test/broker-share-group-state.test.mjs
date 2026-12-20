import assert from 'node:assert/strict';
import test from 'node:test';
import {
  cloneShareGroupState,
  computeShareGroupTargetAssignments,
  newShareGroupMemberState,
  newShareGroupState,
  replaceShareGroupTargetAssignments,
  shareGroupTargetAssignmentsEqual,
} from '../dist/broker/share-group-state.js';

function fixture() {
  const topics = new Map(['orders', 'payments', 'retired'].map((name, index) => [name, {
    id: Buffer.alloc(16, index + 1).toString('base64url'), partitions: [0, 1, 2],
  }]));
  const logManager = {
    getTopicId: (name) => topics.get(name)?.id,
    getTopicPartitionMetadata: (name) => (topics.get(name)?.partitions ?? []).map((partition) => ({ partition })),
  };
  const group = newShareGroupState('workers');
  const subscribe = (memberId, names) => {
    const member = newShareGroupMemberState(memberId);
    member.subscribedTopicNames = names;
    group.members.set(memberId, member);
  };
  const initialize = (name, partitions) => group.initializedTopicPartitions.set(topics.get(name).id, {
    topicName: name, partitions: new Set(partitions),
  });
  return { group, logManager, topics, subscribe, initialize };
}

test('share assignments respect different subscriptions, initialized partitions and deletions', () => {
  const { group, logManager, topics, subscribe, initialize } = fixture();
  assert.deepEqual([...computeShareGroupTargetAssignments(group, logManager)], []);
  subscribe('a', ['orders', 'payments', 'missing', 'retired']);
  subscribe('b', ['orders']);
  subscribe('c', ['payments']);
  subscribe('d', ['orders']);
  initialize('orders', [0, 1]);
  initialize('payments', [1, 2]);
  initialize('retired', [0, 1, 2]);
  group.deletingTopics.set(topics.get('retired').id, 'retired');
  const orders = topics.get('orders').id;
  const payments = topics.get('payments').id;
  group.targetAssignments.set('a', [{ topicId: orders, partitions: [0, 1, 2] },
    { topicId: payments, partitions: [1] }]);
  group.targetAssignments.set('b', [{ topicId: orders, partitions: [0, 1] }]);
  group.targetAssignments.set('former', [{ topicId: orders, partitions: [0] }]);

  const assignments = computeShareGroupTargetAssignments(group, logManager);
  const owners = new Map();
  for (const [memberId, entries] of assignments) {
    for (const { topicId, partitions } of entries) {
      assert.ok(group.members.get(memberId).subscribedTopicNames.includes(
        [...topics].find(([, topic]) => topic.id === topicId)[0],
      ));
      for (const partition of partitions) {
        const key = `${topicId}:${partition}`;
        owners.set(key, (owners.get(key) ?? 0) + 1);
      }
    }
  }
  assert.deepEqual([...owners].sort(), [
    [`${orders}:0`, 2], [`${orders}:1`, 2], [`${payments}:1`, 1], [`${payments}:2`, 1],
  ].sort());
  replaceShareGroupTargetAssignments(group, assignments);
  assert.equal(group.targetAssignments.has('former'), false);
  assert.ok(shareGroupTargetAssignmentsEqual(group.targetAssignments, computeShareGroupTargetAssignments(group, logManager)));

  const clone = cloneShareGroupState(group, group.groupId);
  clone.initializedTopicPartitions.get(orders).partitions.add(2);
  clone.members.get('a').subscribedTopicNames.push('other');
  assert.equal(group.initializedTopicPartitions.get(orders).partitions.has(2), false);
  assert.equal(group.members.get('a').subscribedTopicNames.includes('other'), false);
});

test('share assignments stay balanced as members join and leave', () => {
  for (let partitionCount = 1; partitionCount <= 5; partitionCount += 1) {
    for (let memberCount = 1; memberCount <= 6; memberCount += 1) {
      const { group, logManager, topics, subscribe, initialize } = fixture();
      const partitions = Array.from({ length: partitionCount }, (_, index) => index);
      topics.get('orders').partitions = partitions;
      initialize('orders', partitions);
      for (let index = 0; index < memberCount; index += 1) {subscribe(`member-${index}`, ['orders']);}
      const verify = () => {
        const assignments = computeShareGroupTargetAssignments(group, logManager);
        const counts = [...assignments.values()].map((topicsForMember) =>
          topicsForMember.reduce((total, topic) => total + topic.partitions.length, 0));
        const sharing = Math.ceil(group.members.size / partitionCount);
        for (const partition of partitions) {
          const owners = [...assignments.values()].filter((entries) =>
            entries.some((entry) => entry.partitions.includes(partition)));
          assert.equal(owners.length, sharing);
        }
        assert.ok(Math.max(...counts) - Math.min(...counts) <= 1);
        replaceShareGroupTargetAssignments(group, assignments);
        assert.ok(shareGroupTargetAssignmentsEqual(assignments, computeShareGroupTargetAssignments(group, logManager)));
      };
      verify();
      subscribe('new-member', ['orders']);
      verify();
      group.members.delete('member-0');
      verify();
    }
  }
});

test('share assignments remain usable when a departing member leaves a partially shared partition', () => {
  const { group, logManager, topics, subscribe, initialize } = fixture();
  const topic = topics.get('orders');
  topic.partitions = [0, 1];
  initialize('orders', topic.partitions);
  for (const member of ['a', 'b', 'c', 'd']) {subscribe(member, ['orders']);}
  replaceShareGroupTargetAssignments(group, computeShareGroupTargetAssignments(group, logManager));
  group.members.delete('b');

  const assignments = computeShareGroupTargetAssignments(group, logManager);
  const counts = [...assignments.values()].map((entries) =>
    entries.reduce((count, { partitions }) => count + partitions.length, 0));
  assert.ok(Math.max(...counts) - Math.min(...counts) <= 1);
  for (const partition of topic.partitions) {
    const owners = [...assignments.values()].filter((entries) =>
      entries.some((entry) => entry.topicId === topic.id && entry.partitions.includes(partition)));
    assert.ok(owners.length >= 1 && owners.length <= 2);
  }
  replaceShareGroupTargetAssignments(group, assignments);
  assert.ok(shareGroupTargetAssignmentsEqual(assignments, computeShareGroupTargetAssignments(group, logManager)));
});
