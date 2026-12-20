import { KafkaProtocolError } from '../errors.js';
import {
  decodeConsumerGroupRecordValue,
  type KafkaConsumerGroupRecordKey,
} from '../protocol/consumer-group-record.js';
import {
  decodeShareGroupRecordValue,
  type KafkaShareGroupRecordKey,
} from '../protocol/share-group-record.js';
import {
  emptyConsumerGroupCurrentAssignment,
  newConsumerGroupMemberState,
  newConsumerGroupState,
} from './consumer-group-state.js';
import type { ConsumerGroupState } from './consumer-group-state.js';
import {
  cloneShareTopicPartitions,
  newShareGroupMemberState,
  newShareGroupState,
} from './share-group-state.js';
import type { ShareGroupState } from './share-group-state.js';

export function applyConsumerGroupRecord(
  groups: Map<string, ConsumerGroupState>,
  key: KafkaConsumerGroupRecordKey,
  bytes: Uint8Array | null,
): void {
  if (bytes === null) {
    if (key.type === 'group-metadata') {
      deleteConsumerGroup(groups, key.groupId);
      return;
    }
    const group = groups.get(key.groupId) ?? newConsumerGroupState(key.groupId);
    groups.set(key.groupId, group);
    applyConsumerGroupTombstone(group, key);
    return;
  }

  const group = groups.get(key.groupId) ?? newConsumerGroupState(key.groupId);
  groups.set(key.groupId, group);
  const value = decodeConsumerGroupRecordValue(key, bytes);
  switch (key.type) {
    case 'group-metadata':
      assertConsumerGroupValueType(key, value);
      group.groupEpoch = value.groupEpoch;
      group.metadataHash = value.metadataHash;
      break;
    case 'member-metadata': {
      assertConsumerGroupValueType(key, value);
      const member = group.members.get(value.memberId) ?? newConsumerGroupMemberState(value.groupId, value.memberId);
      member.metadata = value;
      group.members.set(value.memberId, member);
      break;
    }
    case 'current-assignment': {
      assertConsumerGroupValueType(key, value);
      const member = group.members.get(key.memberId) ?? newConsumerGroupMemberState(key.groupId, key.memberId);
      member.currentAssignment = value;
      group.members.set(key.memberId, member);
      break;
    }
    case 'target-assignment':
      assertConsumerGroupValueType(key, value);
      group.targetAssignments.set(key.memberId, value.partitions);
      break;
    case 'target-assignment-metadata':
      assertConsumerGroupValueType(key, value);
      group.assignmentEpoch = value.assignmentEpoch;
      group.assignmentTimestamp = value.assignmentTimestamp;
      break;
  }
}

function deleteConsumerGroup(groups: Map<string, ConsumerGroupState>, groupId: string): void {
  const group = groups.get(groupId);
  if (group) {
    for (const member of group.members.values()) {
      if (member.heartbeatTimer) {
        clearTimeout(member.heartbeatTimer);
      }
    }
  }
  groups.delete(groupId);
}

function applyConsumerGroupTombstone(
  group: ConsumerGroupState,
  key: Exclude<KafkaConsumerGroupRecordKey, { readonly type: 'group-metadata' }>,
): void {
  switch (key.type) {
    case 'member-metadata': {
      const member = group.members.get(key.memberId);
      if (member?.heartbeatTimer) {
        clearTimeout(member.heartbeatTimer);
      }
      group.members.delete(key.memberId);
      break;
    }
    case 'current-assignment': {
      const member = group.members.get(key.memberId);
      if (member) {
        member.currentAssignment = emptyConsumerGroupCurrentAssignment();
      }
      break;
    }
    case 'target-assignment':
      group.targetAssignments.delete(key.memberId);
      break;
    case 'target-assignment-metadata':
      group.assignmentEpoch = 0;
      group.assignmentTimestamp = 0n;
      break;
  }
}

function assertConsumerGroupValueType<T extends KafkaConsumerGroupRecordKey['type']>(
  key: { readonly type: T },
  value: ReturnType<typeof decodeConsumerGroupRecordValue>,
): asserts value is Extract<ReturnType<typeof decodeConsumerGroupRecordValue>, { readonly type: T }> {
  if (value.type !== key.type) {
    throw new KafkaProtocolError('Kafka consumer group record value type does not match its key');
  }
}

export function applyShareGroupRecord(
  groups: Map<string, ShareGroupState>,
  key: KafkaShareGroupRecordKey,
  bytes: Uint8Array | null,
): void {
  if (bytes === null) {
    if (key.type === 'share-group-metadata') {
      deleteShareGroup(groups, key.groupId);
      return;
    }
    const group = groups.get(key.groupId) ?? newShareGroupState(key.groupId);
    groups.set(key.groupId, group);
    applyShareGroupTombstone(group, key);
    return;
  }
  const group = groups.get(key.groupId) ?? newShareGroupState(key.groupId);
  groups.set(key.groupId, group);
  const value = decodeShareGroupRecordValue(key, bytes);
  applyShareGroupValue(group, key, value);
}

function deleteShareGroup(groups: Map<string, ShareGroupState>, groupId: string): void {
  const group = groups.get(groupId);
  if (group) {
    for (const member of group.members.values()) {
      if (member.heartbeatTimer) {
        clearTimeout(member.heartbeatTimer);
      }
    }
  }
  groups.delete(groupId);
}

function applyShareGroupTombstone(
  group: ShareGroupState,
  key: Exclude<KafkaShareGroupRecordKey, { readonly type: 'share-group-metadata' }>,
): void {
  switch (key.type) {
    case 'share-group-member-metadata': {
      const member = group.members.get(key.memberId);
      if (member?.heartbeatTimer) {
        clearTimeout(member.heartbeatTimer);
      }
      group.members.delete(key.memberId);
      break;
    }
    case 'share-group-current-assignment': {
      const member = group.members.get(key.memberId);
      if (member) {
        member.memberEpoch = 0;
        member.previousMemberEpoch = -1;
        member.state = 0;
        member.assignedPartitions = [];
      }
      break;
    }
    case 'share-group-target-assignment':
      group.targetAssignments.delete(key.memberId);
      break;
    case 'share-group-target-assignment-metadata':
      group.assignmentEpoch = 0;
      group.assignmentTimestamp = 0n;
      break;
    case 'share-group-state-partition-metadata':
      group.statePartitionMetadataExists = false;
      group.initializedTopicPartitions.clear();
      group.initializingTopicPartitions.clear();
      group.deletingTopics.clear();
      break;
  }
}

function applyShareGroupValue(
  group: ShareGroupState,
  key: KafkaShareGroupRecordKey,
  value: ReturnType<typeof decodeShareGroupRecordValue>,
): void {
  switch (key.type) {
    case 'share-group-member-metadata': {
      assertShareGroupValueType(key, value);
      const member = group.members.get(key.memberId) ?? newShareGroupMemberState(key.memberId);
      member.rackId = value.rackId;
      member.clientId = value.clientId;
      member.clientHost = value.clientHost;
      member.subscribedTopicNames = [...value.subscribedTopicNames];
      group.members.set(key.memberId, member);
      break;
    }
    case 'share-group-metadata':
      assertShareGroupValueType(key, value);
      group.groupEpoch = value.groupEpoch;
      group.metadataHash = value.metadataHash;
      break;
    case 'share-group-target-assignment-metadata':
      assertShareGroupValueType(key, value);
      group.assignmentEpoch = value.assignmentEpoch;
      group.assignmentTimestamp = value.assignmentTimestamp;
      break;
    case 'share-group-target-assignment':
      assertShareGroupValueType(key, value);
      group.targetAssignments.set(key.memberId, cloneShareTopicPartitions(value.partitions));
      break;
    case 'share-group-current-assignment': {
      assertShareGroupValueType(key, value);
      const member = group.members.get(key.memberId) ?? newShareGroupMemberState(key.memberId);
      member.memberEpoch = value.memberEpoch;
      member.previousMemberEpoch = value.previousMemberEpoch;
      member.state = value.state;
      member.assignedPartitions = cloneShareTopicPartitions(value.assignedPartitions);
      group.members.set(key.memberId, member);
      break;
    }
    case 'share-group-state-partition-metadata':
      assertShareGroupValueType(key, value);
      applyShareGroupPartitionMetadata(group, value);
      break;
  }
}

function applyShareGroupPartitionMetadata(
  group: ShareGroupState,
  value: Extract<ReturnType<typeof decodeShareGroupRecordValue>, { readonly type: 'share-group-state-partition-metadata' }>,
): void {
  group.statePartitionMetadataExists = true;
  group.initializedTopicPartitions.clear();
  for (const topic of value.initializedTopics) {
    group.initializedTopicPartitions.set(topic.topicId, {
      topicName: topic.topicName,
      partitions: new Set(topic.partitions),
    });
  }
  group.initializingTopicPartitions.clear();
  for (const topic of value.initializingTopics) {
    group.initializingTopicPartitions.set(topic.topicId, {
      topicName: topic.topicName,
      partitions: new Set(topic.partitions),
    });
  }
  group.deletingTopics.clear();
  for (const topic of value.deletingTopics) {
    group.deletingTopics.set(topic.topicId, topic.topicName);
  }
}

function assertShareGroupValueType<T extends KafkaShareGroupRecordKey['type']>(
  key: { readonly type: T },
  value: ReturnType<typeof decodeShareGroupRecordValue>,
): asserts value is Extract<ReturnType<typeof decodeShareGroupRecordValue>, { readonly type: T }> {
  if (value.type !== key.type) {
    throw new KafkaProtocolError('Kafka share group record value type does not match its key');
  }
}
