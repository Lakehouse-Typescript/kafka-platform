import assert from 'node:assert/strict';
import test from 'node:test';
import {
  consumerGroupPartitionKey, consumerGroupTargetAssignmentsEqual, newConsumerGroupMemberState, newConsumerGroupState,
  reconcileConsumerGroupMember, selectConsumerGroupAssignor, validateConsumerGroupOwnedPartitions,
} from '../dist/broker/consumer-group-state.js';
import {fencedMemberEpoch, invalidRequest, unknownTopicId, unknownTopicOrPartition} from '../dist/protocol/error-codes.js';

test('assignor selection counts a returning member once and includes new members', () => {
  const group = { members: new Map([
    ['a', { metadata: { serverAssignor: 'uniform' } }],
    ['b', { metadata: { serverAssignor: 'range' } }],
    ['c', { metadata: { serverAssignor: 'uniform' } }],
  ]) };
  const supported = ['uniform', 'range'];
  assert.equal(selectConsumerGroupAssignor(group, null, supported), 'uniform');
  assert.equal(selectConsumerGroupAssignor(group, 'range', supported, 'a'), 'range');
  assert.equal(selectConsumerGroupAssignor(group, 'range', supported, 'new'), 'uniform');
  assert.equal(selectConsumerGroupAssignor(group, 'range', ['range'], 'a'), 'range');
  assert.equal(selectConsumerGroupAssignor(group, 'other', supported, 'a'), null);
  assert.equal(selectConsumerGroupAssignor({ members: new Map() }, null, supported), 'uniform');
});

test('assignment reconciliation ignores members that have already left', () => {
  const group = { members: new Map(), targetAssignments: new Map() };
  assert.equal(reconcileConsumerGroupMember(group, 'departed', false), null);
  assert.equal(consumerGroupTargetAssignmentsEqual(new Map(), new Map([['departed', []]])), false);
  assert.equal(consumerGroupTargetAssignmentsEqual(new Map(), new Map()), true);
});

test('consumer partitions move only after the previous owner releases them', () => {
  const group = newConsumerGroupState('group');
  const first = newConsumerGroupMemberState('group', 'a');
  const second = newConsumerGroupMemberState('group', 'b');
  group.members.set('a', first);
  group.members.set('b', second);
  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const topic = (...partitions) => [{topicId, partitions}];
  group.assignmentEpoch = 1;
  group.targetAssignments.set('a', topic(0, 1));
  assert.deepEqual(reconcileConsumerGroupMember(group, 'a', true), {topicPartitions: topic(0, 1)});

  group.assignmentEpoch = 2;
  group.targetAssignments.set('a', topic(1));
  group.targetAssignments.set('b', topic(0));
  assert.deepEqual(reconcileConsumerGroupMember(group, 'a', false), {topicPartitions: topic(1)});
  assert.equal(first.currentAssignment.state, 1);
  assert.deepEqual(reconcileConsumerGroupMember(group, 'b', true), {topicPartitions: []});
  assert.equal(second.currentAssignment.state, 2);
  reconcileConsumerGroupMember(group, 'a', false, false, new Set([consumerGroupPartitionKey(topicId, 1)]));
  assert.equal(first.currentAssignment.state, 0);
  assert.deepEqual(reconcileConsumerGroupMember(group, 'b', false), {topicPartitions: topic(0)});
  assert.equal(second.currentAssignment.state, 0);
});

test('reported ownership is checked across topic entries', () => {
  const group = newConsumerGroupState('group');
  const member = newConsumerGroupMemberState('group', 'a');
  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  group.targetAssignments.set('a', [{topicId, partitions: [0, 1]}]);
  const logs = {
    getTopicName: (id) => id === topicId ? 'orders' : undefined,
    getTopicPartitionMetadata: () => [{partition: 0}, {partition: 1}, {partition: 2}],
  };
  const validate = (requested) => validateConsumerGroupOwnedPartitions(requested, member, group, logs);
  assert.deepEqual(validate([{topicId, partitions: [1, 0]}]), [{topicId, partitions: [0, 1], assignmentEpochs: [0, 0]}]);
  assert.equal(validate([{topicId: 'missing', partitions: [0]}]), unknownTopicId);
  assert.equal(validate([{topicId, partitions: [3]}]), unknownTopicOrPartition);
  assert.equal(validate([{topicId, partitions: [2]}]), fencedMemberEpoch);
  assert.equal(validate([{topicId, partitions: [0, 0]}]), invalidRequest);
  assert.equal(validate([{topicId, partitions: [0]}, {topicId, partitions: [0]}]), invalidRequest);
});
