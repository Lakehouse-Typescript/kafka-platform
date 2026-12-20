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

test('uniform assignment releases a whole topic when new members join', () => {
  const { topics, members, manager, group } = fixture([1, 1], [[0, 1]], ['a']);
  const original = members.get('member-0');
  members.delete('member-0');
  original.metadata.memberId = 'z';
  members.set('z', original);
  group.targetAssignments = computeConsumerGroupTargetAssignments(group, manager, 'uniform');
  for (const memberId of ['a', 'b']) {
    members.set(memberId, { metadata: { ...original.metadata, memberId } });
  }

  const reassigned = computeConsumerGroupTargetAssignments(group, manager, 'uniform');
  verifyAssignments(reassigned, topics, members);
  assert.equal(reassigned.get('z').length, 1);
  assert.deepEqual([...reassigned.values()].map((entries) =>
    entries.reduce((count, { partitions }) => count + partitions.length, 0)).sort(), [0, 1, 1]);
});

test('uniform assignment transfers shared partitions to balance a member with a private topic', () => {
  const { topics, members, manager, group } = fixture([6, 4], [[0, 1], [0]]);
  group.targetAssignments.set('member-0', [{ topicId: topics[1].id, partitions: [0, 1, 2, 3] }]);
  group.targetAssignments.set('member-1', [{ topicId: topics[0].id, partitions: [0, 1, 2, 3, 4, 5] }]);
  const result = computeConsumerGroupTargetAssignments(group, manager, 'uniform');
  verifyAssignments(result, topics, members);
  const partitionsFor = (memberId, id) => result.get(memberId).find(({ topicId: topic }) => topic === id)?.partitions ?? [];
  assert.equal(partitionsFor('member-0', topics[1].id).length, 4);
  assert.equal(partitionsFor('member-0', topics[0].id).length, 1);
  assert.equal(partitionsFor('member-1', topics[0].id).length, 5);
});

test('rack-aware assignments remain complete as members and subscriptions change', () => {
  let seed = 0x4b41464b;
  const next = (limit) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return (seed >>> 8) % limit;
  };
  for (let round = 0; round < 120; round += 1) {
    const counts = Array.from({ length: 4 }, () => 1 + next(7));
    const subscriptions = Array.from({ length: 3 + next(4) }, () =>
      counts.flatMap((_, topic) => next(4) === 0 ? [] : [topic]));
    const racks = subscriptions.map(() => ['a', 'b', 'c', null][next(4)]);
    const { topics, members, manager, group } = fixture(counts, subscriptions, racks);
    for (const topic of topics) {
      for (const partition of topic.partitions) {
        partition.replicas = Array.from({ length: 1 + next(3) }, () => 1 + next(3));
      }
    }
    for (const assignor of ['range', 'uniform']) {
      const initial = computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, true);
      verifyAssignments(initial, topics, members);
      group.targetAssignments = initial;
      const departed = [...members.entries()].at(-1);
      members.delete(departed[0]);
      const changed = [...members.values()][next(members.size)];
      const oldTopics = changed.metadata.subscribedTopicNames;
      changed.metadata.subscribedTopicNames = topics.filter(() => next(2) === 0).map(({ name }) => name);
      const result = computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, true);
      verifyAssignments(result, topics, members);
      assert.deepEqual(computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, true), result);
      changed.metadata.subscribedTopicNames = oldTopics;
      members.set(...departed);
      group.targetAssignments = new Map();
    }
  }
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

test('resolved regex topics and Kafka UUID ordering retain their supplied identities', () => {
  const { manager, group, members, topics } = fixture([2, 2, 2], [[], [2]]);
  members.get('member-0').metadata.subscribedTopicRegex = 'topic-[01]';
  const result = computeConsumerGroupTargetAssignments(group, manager, 'range', new Set(['topic-0']));
  assert.deepEqual(result.get('member-0'), [{ topicId: topics[0].id, partitions: [0, 1] }]);
  assert.deepEqual(result.get('member-1'), [{ topicId: topics[2].id, partitions: [0, 1] }]);
  const negative = '00000000-0000-0000-8000-000000000000';
  const positive = '00000000-0000-0000-7fff-ffffffffffff';
  const encoded = Buffer.from(negative.replaceAll('-', ''), 'hex').toString('base64url');
  assert.ok(compareKafkaUuids(negative, positive) < 0);
  assert.equal(compareKafkaUuids(negative, encoded), 0);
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

test('rack-aware assignments stay valid with uneven replicas and stale ownership', () => {
  let seed = 1249;
  const next = (limit) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return (seed >>> 8) % limit;
  };
  for (let round = 0; round < 60; round += 1) {
    const counts = Array.from({ length: 3 }, () => 1 + next(6));
    const subscriptions = Array.from({ length: 2 + next(4) }, () =>
      counts.flatMap((_, topic) => next(3) === 0 ? [] : [topic]));
    const racks = subscriptions.map(() => ['a', 'b', 'c', null][next(4)]);
    const { topics, members, manager, group } = fixture(counts, subscriptions, racks);
    for (const topic of topics) {
      for (const partition of topic.partitions) {
        partition.replicas = Array.from({ length: next(4) }, () => 1 + next(4));
      }
    }
    for (const memberId of members.keys()) {
      group.targetAssignments.set(memberId, topics.map(({ id, partitions }) => ({
        topicId: id, partitions: [0, partitions.length - 1, partitions.length, -1],
      })));
    }
    for (const assignor of ['range', 'uniform']) {
      const result = computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, true);
      verifyAssignments(result, topics, members);
      assert.deepEqual(computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, true), result);
    }
  }
});

test('uniform assignment swaps partitions to improve rack locality while preserving balance', () => {
  const { topics, members, manager, group } = fixture([2], [[0], [0]], ['a', 'b']);
  topics[0].partitions[0].replicas = [2];
  topics[0].partitions[1].replicas = [1];
  group.targetAssignments.set('member-0', [{ topicId: topics[0].id, partitions: [0, 1] }]);

  const ordinary = computeConsumerGroupTargetAssignments(group, manager, 'uniform');
  const rackAware = computeConsumerGroupTargetAssignments(group, manager, 'uniform', undefined, true);
  verifyAssignments(rackAware, topics, members);
  assert.deepEqual([...ordinary.values()].map((entries) => entries[0].partitions), [[0], [1]]);
  assert.deepEqual([...rackAware.values()].map((entries) => entries[0].partitions), [[1], [0]]);
});

function assignmentQuality(assignments, topics, members, manager) {
  let balance = 0;
  let local = 0;
  for (const [memberId, entries] of assignments) {
    const rack = members.get(memberId).metadata.rackId;
    const size = entries.reduce((total, { partitions }) => total + partitions.length, 0);
    balance += size * size;
    for (const { topicId: id, partitions } of entries) {
      const topic = topics.find((candidate) => candidate.id === id);
      for (const partition of partitions) {
        if (rack && topic.partitions[partition].replicas.some((broker) => manager.getBrokerRegistration(broker)?.rack === rack)) {
          local += 1;
        }
      }
    }
  }
  return { balance, local };
}

test('rack-aware uniform assignment balances consumers when a local transfer is available', () => {
  const { topics, members, manager, group } = fixture([1, 2, 3], [[1, 2], [2], [0, 1]]);
  for (const [index, topic] of topics.entries()) {
    for (const partition of topic.partitions) {
      partition.replicas = [[1, 2], [2, 3], [3, 1]][(index + partition.partition) % 3];
    }
  }
  const result = computeConsumerGroupTargetAssignments(group, manager, 'uniform', undefined, true);
  verifyAssignments(result, topics, members);
  assert.deepEqual(assignmentQuality(result, topics, members, manager), { balance: 12, local: 5 });
  assert.deepEqual([...result.values()].map((entries) =>
    entries.reduce((total, { partitions }) => total + partitions.length, 0)), [2, 2, 2]);
  group.targetAssignments = result;
  assert.deepEqual(computeConsumerGroupTargetAssignments(group, manager, 'uniform', undefined, true), result);
});

test('assignments remain stable across all three-member subscription combinations', () => {
  for (let mask = 0; mask < 512; mask += 1) {
    const subscriptions = Array.from({ length: 3 }, (_, member) =>
      [0, 1, 2].filter((topic) => (mask & (1 << (member * 3 + topic))) !== 0));
    const { topics, members, manager, group } = fixture([1, 2, 3], subscriptions);
    for (const [index, topic] of topics.entries()) {
      for (const partition of topic.partitions) {
        partition.replicas = [[1, 2], [2, 3], [3, 1]][(index + partition.partition) % 3];
      }
    }
    for (const assignor of ['range', 'uniform']) {
      for (const rackAware of [false, true]) {
        group.targetAssignments = new Map();
        const initial = computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, rackAware);
        verifyAssignments(initial, topics, members);
        const reordered = new Map([...members].reverse());
        assert.deepEqual(computeConsumerGroupTargetAssignments({ ...group, members: reordered }, manager,
          assignor, undefined, rackAware), initial, `mask ${mask}, ${assignor}, racks ${rackAware}`);
        group.targetAssignments = initial;
        const restored = computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, rackAware);
        verifyAssignments(restored, topics, members);
        if (assignor === 'uniform') {
          assert.deepEqual(restored, initial, `mask ${mask}, racks ${rackAware}`);
        }
      }
    }
  }
});

test('rack-aware recomputation retains assignments when quality cannot improve', () => {
  let seed = 0x783fe2;
  const next = (limit) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return Math.floor(seed / 0x1_0000_0000 * limit);
  };
  for (let round = 0; round < 300; round += 1) {
    const counts = Array.from({ length: 2 + next(7) }, () => 1 + next(9));
    const subscriptions = Array.from({ length: 2 + next(7) }, () =>
      counts.flatMap((_, index) => next(4) ? [index] : []));
    const { topics, members, manager, group } = fixture(counts, subscriptions,
      subscriptions.map(() => ['a', 'b', 'c', null][next(4)]));
    for (const topic of topics) {
      for (const partition of topic.partitions) {partition.replicas = [1 + next(3), 1 + next(3)];}
    }
    group.targetAssignments = computeConsumerGroupTargetAssignments(group, manager, 'uniform', undefined, true);
    for (const member of members.values()) {
      member.metadata.subscribedTopicNames = member.metadata.subscribedTopicNames.filter(() => next(5) !== 0);
    }
    const initial = computeConsumerGroupTargetAssignments(group, manager, 'uniform', undefined, true);
    verifyAssignments(initial, topics, members);
    group.targetAssignments = initial;
    const restored = computeConsumerGroupTargetAssignments(group, manager, 'uniform', undefined, true);
    verifyAssignments(restored, topics, members);
    const before = assignmentQuality(initial, topics, members, manager);
    const after = assignmentQuality(restored, topics, members, manager);
    assert.ok(after.balance < before.balance || (after.balance === before.balance && after.local >= before.local),
      `round ${round}`);
    if (after.balance === before.balance && after.local === before.local) {assert.deepEqual(restored, initial);}
  }
});

test('range assignment keeps matching topic partitions together across rack preferences', () => {
  const { topics, members, manager, group } = fixture([4, 4], [[0, 1], [0, 1]], ['a', 'b']);
  for (const [topicIndex, replicas] of [[0, [2, 2, 1, 1]], [1, [2, 1, 1, 2]]]) {
    topics[topicIndex].partitions.forEach((partition, index) => {partition.replicas = [replicas[index]];});
  }

  const result = computeConsumerGroupTargetAssignments(group, manager, 'range', undefined, true);
  verifyAssignments(result, topics, members);
  assert.deepEqual([...result.values()].map((entries) => entries.map(({ partitions }) => partitions)), [
    [[1, 2], [1, 2]], [[0, 3], [0, 3]],
  ]);
});

test('assignment remains complete through member churn and partition expansion', () => {
  let seed = 0x7214ab3;
  const next = (limit) => {
    seed ^= seed << 13;
    seed ^= seed >>> 17;
    seed ^= seed << 5;
    return (seed >>> 0) % limit;
  };
  for (let round = 0; round < 160; round += 1) {
    const counts = Array.from({ length: 2 + next(4) }, () => 1 + next(9));
    const allTopics = counts.map((_, index) => index);
    const homogeneous = round % 2 === 0;
    const subscriptions = Array.from({ length: 2 + next(5) }, () =>
      homogeneous ? allTopics : allTopics.filter(() => next(4) !== 0));
    const { topics, members, manager, group } = fixture(counts, subscriptions,
      subscriptions.map(() => ['a', 'b', 'c', null][next(4)]));
    for (const member of members.values()) {
      if (next(2) === 0) {member.metadata.instanceId = 'static-' + member.metadata.memberId;}
      member.metadata.subscribedTopicNames.push('not-created-yet');
    }
    for (const topic of topics) {
      for (const partition of topic.partitions) {
        partition.replicas = Array.from({ length: next(4) }, () => 1 + next(4));
      }
    }
    for (const assignor of ['uniform', 'range']) {
      group.targetAssignments = new Map();
      const initial = computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, true);
      verifyAssignments(initial, topics, members);
      group.targetAssignments = new Map(initial);
      const removed = members.get('member-0');
      members.delete('member-0');
      for (const member of members.values()) {
        member.metadata.subscribedTopicNames = member.metadata.subscribedTopicNames.filter(() => next(3) !== 0);
      }
      members.set('new-member', { metadata: { memberId: 'new-member', instanceId: null, rackId: 'b',
        subscribedTopicNames: ['topic-0'], subscribedTopicRegex: null } });
      for (const topic of topics) {
        if (next(2) === 0) {topic.partitions.push({ partition: topic.partitions.length, replicas: [1] });}
      }
      const changed = computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, true);
      verifyAssignments(changed, topics, members);
      const restored = computeConsumerGroupTargetAssignments(
        { ...group, targetAssignments: changed }, manager, assignor, undefined, true,
      );
      verifyAssignments(restored, topics, members);
      assert.deepEqual(computeConsumerGroupTargetAssignments(group, manager, assignor, undefined, true),
        changed, `round ${round} ${assignor}`);
      members.delete('new-member');
      members.set('member-0', removed);
    }
  }
});
