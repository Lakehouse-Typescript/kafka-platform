import assert from 'node:assert/strict';
import test from 'node:test';
import {
  compareKafkaStrings, compareKafkaUuids, compileConsumerGroupRegex, computeConsumerGroupTargetAssignments,
} from '../dist/broker/consumer-group-assignor.js';

const topicId = (number) => `00000000-0000-0000-0000-${String(number).padStart(12, '0')}`;

function fixture(counts, subscriptions, racks = ['a', 'b', 'c']) {
  const topics = counts.map((count, index) => ({ name: `topic-${index}`, id: topicId(index + 1),
    partitions: Array.from({ length: count }, (_, partition) => ({ partition, replicas: [partition % 3 + 1] })) }));
  const members = new Map(subscriptions.map((names, index) => {
    const memberId = `member-${index}`;
    return [memberId, { metadata: { memberId, instanceId: null, rackId: racks[index] ?? null,
      subscribedTopicNames: names.map((number) => `topic-${number}`), subscribedTopicRegex: null } }];
  }));
  const manager = {
    listTopics: () => topics,
    getTopicId: (name) => topics.find((topic) => topic.name === name)?.id,
    getTopicPartitionMetadata: (name) => topics.find((topic) => topic.name === name)?.partitions ?? [],
    getBrokerRegistration: (id) => ({ rack: ['a', 'b', 'c'][id - 1] }),
  };
  return { topics, members, manager, group: { members, targetAssignments: new Map() } };
}

function verifyAssignments(result, topics, members) {
  assert.ok(result instanceof Map);
  assert.equal(result.size, members.size);
  const seen = new Set();
  for (const [memberId, assignments] of result) {
    const member = members.get(memberId);
    for (const { topicId: id, partitions } of assignments) {
      const topic = topics.find((candidate) => candidate.id === id);
      assert.ok(topic);
      assert.ok(member.metadata.subscribedTopicNames.includes(topic.name));
      assert.deepEqual(partitions, [...partitions].sort((a, b) => a - b));
      for (const partition of partitions) {
        assert.ok(partition >= 0 && partition < topic.partitions.length);
        const key = `${id}:${partition}`;
        assert.equal(seen.has(key), false, `duplicate ${key}`);
        seen.add(key);
      }
    }
  }
  for (const topic of topics) {
    const subscribed = [...members.values()].some(({ metadata }) => metadata.subscribedTopicNames.includes(topic.name));
    for (const { partition } of topic.partitions) {
      assert.equal(seen.has(`${topic.id}:${partition}`), subscribed);
    }
  }
}

test('range and uniform assignments cover subscribed partitions across changing groups', () => {
  for (const subscriptions of [
    [[0, 1, 2], [0, 1, 2], [0, 1, 2]], [[0, 1], [1, 2], [0, 2]],
    [[0], [0], [1, 2]], [[0, 2], [0], [0, 1, 2], [1]], [[], [0], [0, 1]],
  ]) {
    const { topics, members, manager, group } = fixture([7, 4, 5], subscriptions);
    for (const assignor of ['range', 'uniform']) {
      for (const rackAware of [false, true]) {
        group.targetAssignments = new Map();
        const first = computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, rackAware);
        verifyAssignments(first, topics, members);
        group.targetAssignments = first;
        const restored = computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, rackAware);
        verifyAssignments(restored, topics, members);
        if (assignor === 'uniform') {assert.deepEqual(restored, first);}
      }
    }
  }
});

test('uniform assignment balances homogeneous subscriptions and cleans stale ownership', () => {
  const { topics, members, manager, group } = fixture([5, 4, 2], [[0, 1, 2], [0, 1, 2], [0, 1, 2]]);
  group.targetAssignments.set('member-0', [
    { topicId: topics[0].id, partitions: [0, 1, 2, 3, 4, 99, -1] },
    { topicId: topicId(99), partitions: [0] },
  ]);
  group.targetAssignments.set('member-1', [{ topicId: topics[0].id, partitions: [0, 1] }]);
  const result = computeConsumerGroupTargetAssignments(group, manager, 'uniform');
  verifyAssignments(result, topics, members);
  const sizes = [...result.values()].map((assignments) => assignments.reduce((sum, item) => sum + item.partitions.length, 0));
  assert.ok(Math.max(...sizes) - Math.min(...sizes) <= 1);
});

test('regex subscriptions, static members and UUID ordering are deterministic', () => {
  const { manager, group, members, topics } = fixture([3, 2, 1], [[0], [], [2]]);
  members.get('member-0').metadata.instanceId = 'static-b';
  members.get('member-1').metadata.instanceId = 'static-a';
  members.get('member-1').metadata.subscribedTopicRegex = 'topic-[01]';
  assert.ok(compileConsumerGroupRegex('topic-[01]'));
  assert.equal(compileConsumerGroupRegex('['), null);
  const result = computeConsumerGroupTargetAssignments(group, manager, 'range');
  assert.deepEqual(result.get('member-1').find(({ topicId: id }) => id === topics[0].id).partitions, [0, 1]);
  members.get('member-1').metadata.subscribedTopicRegex = '[';
  assert.equal(computeConsumerGroupTargetAssignments(group, manager, 'uniform'), null);
  assert.ok(compareKafkaStrings('a', 'b') < 0);
  assert.ok(compareKafkaUuids(topicId(1), topicId(2)) < 0);
  assert.ok(compareKafkaUuids('not-a-uuid', 'other') < 0);
});

test('range and uniform assignments favor local replicas across matching topics', () => {
  const { topics, members, manager, group } = fixture([6, 6], [[0, 1], [0, 1]], ['a', 'b']);
  for (const topic of topics) {
    for (const partition of topic.partitions) {partition.replicas = [partition.partition < 3 ? 2 : 1];}
  }
  for (const assignor of ['range', 'uniform']) {
    const result = computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, true);
    verifyAssignments(result, topics, members);
    for (const [memberId, assignments] of result) {
      const rack = members.get(memberId).metadata.rackId;
      let count = 0;
      for (const { topicId: id, partitions } of assignments) {
        const topic = topics.find((entry) => entry.id === id);
        for (const partition of partitions) {
          count += 1;
          assert.equal(manager.getBrokerRegistration(topic.partitions[partition].replicas[0]).rack, rack);
        }
      }
      assert.equal(count, 6);
    }
  }
});

test('assignments remain complete through changing subscriptions and partition counts', () => {
  let seed = 17;
  const next = (limit) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed % limit;
  };
  for (let round = 0; round < 40; round += 1) {
    const counts = Array.from({ length: 4 }, () => 1 + next(6));
    const subscriptions = Array.from({ length: 2 + next(4) }, () =>
      counts.flatMap((_, topic) => next(3) === 0 ? [] : [topic]));
    const { topics, members, manager, group } = fixture(counts, subscriptions);
    for (const assignor of ['range', 'uniform']) {
      group.targetAssignments = new Map();
      const initial = computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, true);
      verifyAssignments(initial, topics, members);
      group.targetAssignments = initial;
      for (const member of members.values()) {
        member.metadata.subscribedTopicNames = member.metadata.subscribedTopicNames.filter(() => next(3) !== 0);
      }
      topics[0].partitions.push({ partition: topics[0].partitions.length, replicas: [1] });
      const changed = computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, true);
      verifyAssignments(changed, topics, members);
    }
  }
});
