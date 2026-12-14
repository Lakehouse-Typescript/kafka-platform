import {
  decodeConsumerAssignmentDetails,
  decodeConsumerSubscriptionDetails,
  encodeConsumerAssignment,
  type KafkaTopicPartitions,
} from '../protocol/consumer.js';
import {
  decodeConsumerGroupClassicMemberMetadata,
  encodeConsumerGroupClassicMemberMetadata,
  type KafkaConsumerGroupRecordTopicPartitions,
} from '../protocol/consumer-group-record.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { compareKafkaUuids } from './consumer-group-assignor.js';
import { computeConsumerGroupMetadataHash } from './group-metadata-hash.js';
import type { ConsumerGroup, GroupMember } from './classic-group-coordinator.js';
import type {
  ConsumerGroupMemberState,
  ConsumerGroupRecordWrite,
  ConsumerGroupState,
} from './consumer-group-state.js';

export type KafkaConsumerGroupMigrationPolicy = 'bidirectional' | 'upgrade' | 'downgrade' | 'disabled';

export const kafkaConsumerGroupMigrationPolicies = [
  'bidirectional',
  'upgrade',
  'downgrade',
  'disabled',
] as const satisfies readonly KafkaConsumerGroupMigrationPolicy[];

export function isConsumerGroupUpgradeEnabled(policy: KafkaConsumerGroupMigrationPolicy): boolean {
  return policy === 'bidirectional' || policy === 'upgrade';
}

export function isConsumerGroupDowngradeEnabled(policy: KafkaConsumerGroupMigrationPolicy): boolean {
  return policy === 'bidirectional' || policy === 'downgrade';
}

export function convertClassicGroupToConsumerGroup(
  classicGroup: ConsumerGroup,
  logManager: KafkaLogManager,
  maxGroupSize: number,
  rackAwareAssignmentEnabled = false,
): { readonly state: ConsumerGroupState; readonly writes: readonly ConsumerGroupRecordWrite[] } | undefined {
  if (classicGroup.protocolType !== 'consumer' || classicGroup.members.size === 0 ||
    classicGroup.members.size > maxGroupSize) {
    return undefined;
  }
  const groupEpoch = classicGroup.generationId;
  const state: ConsumerGroupState = {
    groupId: classicGroup.groupId,
    groupEpoch,
    metadataHash: 0n,
    assignmentEpoch: groupEpoch,
    assignmentTimestamp: 0n,
    members: new Map(),
    targetAssignments: new Map(),
  };

  try {
    for (const classicMember of classicGroup.members.values()) {
      const metadata = classicMember.protocols.get(classicGroup.protocolName);
      if (!metadata) {
        return undefined;
      }
      const subscription = decodeConsumerSubscriptionDetails(metadata);
      let assignedTopics: readonly { readonly topic: string; readonly partitions: readonly number[] }[] = [];
      if (classicMember.assignment.length > 0) {
        const assignment = decodeConsumerAssignmentDetails(classicMember.assignment);
        if (assignment.userData !== null && assignment.userData.length > 0) {
          return undefined;
        }
        assignedTopics = assignment.topics;
      }
      const assignmentsByTopic = new Map<string, Set<number>>();
      for (const topic of assignedTopics) {
        const topicId = logManager.getTopicId(topic.topic);
        if (!topicId) {
          continue;
        }
        assignmentsByTopic.set(topicId, new Set(topic.partitions));
      }
      const assignedPartitions: KafkaConsumerGroupRecordTopicPartitions[] = [...assignmentsByTopic]
        .sort(([left], [right]) => compareKafkaUuids(left, right))
        .map(([topicId, partitions]) => {
          const sortedPartitions = [...partitions].sort((left, right) => left - right);
          return {
            topicId,
            partitions: sortedPartitions,
            assignmentEpochs: sortedPartitions.map(() => groupEpoch),
          };
        });
      const member: ConsumerGroupMemberState = {
        metadata: {
          type: 'member-metadata',
          groupId: classicGroup.groupId,
          memberId: classicMember.memberId,
          instanceId: classicMember.groupInstanceId,
          rackId: subscription.rackId,
          clientId: classicMember.clientId,
          clientHost: classicMember.clientHost,
          subscribedTopicNames: [...subscription.topics],
          subscribedTopicRegex: null,
          rebalanceTimeoutMs: classicMember.rebalanceTimeoutMs,
          serverAssignor: null,
          classicMemberMetadata: encodeConsumerGroupClassicMemberMetadata({
            sessionTimeoutMs: classicMember.sessionTimeoutMs,
            supportedProtocols: [...classicMember.protocols].map(([name, protocolMetadata]) => ({
              name,
              metadata: protocolMetadata,
            })),
          }),
        },
        currentAssignment: {
          type: 'current-assignment',
          memberEpoch: groupEpoch,
          previousMemberEpoch: groupEpoch,
          state: 0,
          assignedPartitions,
          partitionsPendingRevocation: [],
        },
        heartbeatTimer: undefined,
        lastHeartbeatAt: Date.now(),
      };
      state.members.set(classicMember.memberId, member);
      state.targetAssignments.set(classicMember.memberId, assignedPartitions.map(({ topicId, partitions }) => ({
        topicId,
        partitions: [...partitions],
      })));
    }
  } catch {
    return undefined;
  }
  state.metadataHash = computeConsumerGroupMetadataHash(state, logManager, undefined, rackAwareAssignmentEnabled);

  const writes: ConsumerGroupRecordWrite[] = [...state.members.values()].map((member) => ({
    key: {
      type: 'member-metadata',
      groupId: state.groupId,
      memberId: member.metadata.memberId,
    },
    value: member.metadata,
  }));
  writes.push({
    key: { type: 'group-metadata', groupId: state.groupId },
    value: { type: 'group-metadata', groupEpoch: state.groupEpoch, metadataHash: state.metadataHash },
  });
  for (const [memberId, partitions] of state.targetAssignments) {
    writes.push({
      key: { type: 'target-assignment', groupId: state.groupId, memberId },
      value: { type: 'target-assignment', partitions },
    });
  }
  writes.push({
    key: { type: 'target-assignment-metadata', groupId: state.groupId },
    value: {
      type: 'target-assignment-metadata',
      assignmentEpoch: state.assignmentEpoch,
      assignmentTimestamp: state.assignmentTimestamp,
    },
  });
  for (const [memberId, member] of state.members) {
    writes.push({
      key: { type: 'current-assignment', groupId: state.groupId, memberId },
      value: member.currentAssignment,
    });
  }
  return { state, writes };
}

export function convertConsumerGroupToClassicGroup(
  consumerGroup: ConsumerGroupState,
  leavingMemberIds: readonly string[],
  logManager: KafkaLogManager,
  maxGroupSize: number,
): { readonly group: ConsumerGroup; readonly assignments: ReadonlyMap<string, Uint8Array> } | undefined {
  const leaving = new Set(leavingMemberIds);
  const members = [...consumerGroup.members.values()]
    .filter((member) => !leaving.has(member.metadata.memberId));
  if (members.length === 0 || members.length > maxGroupSize) {
    return undefined;
  }
  const protocolsByMember = new Map<string, Map<string, Uint8Array>>();
  try {
    for (const member of members) {
      if (member.metadata.classicMemberMetadata === null) {
        return undefined;
      }
      const protocols = decodeConsumerGroupClassicMemberMetadata(member.metadata.classicMemberMetadata)
        .supportedProtocols;
      protocolsByMember.set(member.metadata.memberId, new Map(protocols.map(({ name, metadata }) => [name, metadata])));
    }
  } catch {
    return undefined;
  }
  const firstMember = members[0];
  if (!firstMember) {
    return undefined;
  }
  const firstProtocols = protocolsByMember.get(firstMember.metadata.memberId);
  const candidates = new Set(firstProtocols
    ? [...firstProtocols.keys()].filter((name) =>
      members.every((member) => protocolsByMember.get(member.metadata.memberId)?.has(name)))
    : []);
  const votes = new Map<string, number>();
  for (const member of members) {
    const memberProtocols = protocolsByMember.get(member.metadata.memberId);
    const vote = memberProtocols && [...memberProtocols.keys()].find((name) => candidates.has(name));
    if (vote === undefined) {
      return undefined;
    }
    votes.set(vote, (votes.get(vote) ?? 0) + 1);
  }
  let protocolName: string | undefined;
  let highestVoteCount = 0;
  for (const [candidate, voteCount] of votes) {
    if (voteCount > highestVoteCount) {
      protocolName = candidate;
      highestVoteCount = voteCount;
    }
  }
  if (!protocolName) {
    return undefined;
  }

  const group: ConsumerGroup = {
    groupId: consumerGroup.groupId,
    members: new Map(),
    joinWaiters: [],
    syncWaiters: [],
    assignments: new Map(),
    pendingSyncMemberIds: new Set(),
    syncTimer: undefined,
    state: 'stable',
    generationId: consumerGroup.groupEpoch,
    leaderId: firstMember.metadata.memberId,
    protocolType: 'consumer',
    protocolName,
    currentStateTimestamp: BigInt(Date.now()),
    persisted: false,
    rebalanceTimer: undefined,
    initialRebalanceDelay: false,
  };
  const assignments = new Map<string, Uint8Array>();
  try {
    for (const member of members) {
      const memberProtocols = protocolsByMember.get(member.metadata.memberId);
      const protocolMetadata = memberProtocols?.get(protocolName);
      if (!memberProtocols || protocolMetadata === undefined || member.metadata.classicMemberMetadata === null) {
        return undefined;
      }
      const classicMetadata = decodeConsumerGroupClassicMemberMetadata(member.metadata.classicMemberMetadata);
      const subscription = decodeConsumerSubscriptionDetails(protocolMetadata);
      const topicPartitions: KafkaTopicPartitions[] = [...(
        consumerGroup.targetAssignments.get(member.metadata.memberId) ?? []
      )]
        .sort((left, right) => compareKafkaUuids(left.topicId, right.topicId))
        .flatMap((topic) => {
          const topicName = logManager.getTopicName(topic.topicId);
          return topicName === undefined ? [] : [{ topic: topicName, partitions: [...topic.partitions] }];
        });
      const assignment = encodeConsumerAssignment(subscription.version, topicPartitions);
      const classicMember: GroupMember = {
        memberId: member.metadata.memberId,
        groupInstanceId: member.metadata.instanceId,
        clientId: member.metadata.clientId,
        clientHost: member.metadata.clientHost,
        protocolType: 'consumer',
        protocols: memberProtocols,
        sessionTimeoutMs: classicMetadata.sessionTimeoutMs,
        rebalanceTimeoutMs: member.metadata.rebalanceTimeoutMs,
        joined: true,
        assignment,
        heartbeatTimer: undefined,
      };
      group.members.set(classicMember.memberId, classicMember);
      group.assignments.set(classicMember.memberId, assignment);
      assignments.set(classicMember.memberId, assignment);
    }
  } catch {
    return undefined;
  }
  return { group, assignments };
}
