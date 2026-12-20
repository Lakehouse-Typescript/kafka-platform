import { RE2JS, RE2JSCompileException, RE2JSSyntaxException } from 're2js';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaConsumerGroupTopicPartitions } from '../protocol/consumer-group.js';
import { compareOrderedScalars } from '../utils/comparison.js';
import type { KafkaLogManager } from '../storage/log-manager.js';

interface ConsumerGroupAssignorMember {
  readonly metadata: {
    readonly memberId: string;
    readonly instanceId: string | null;
    readonly rackId: string | null;
    readonly subscribedTopicNames: readonly string[];
    readonly subscribedTopicRegex: string | null;
  };
}

interface ConsumerGroupAssignorState {
  readonly members: ReadonlyMap<string, ConsumerGroupAssignorMember>;
  readonly targetAssignments: ReadonlyMap<string, readonly KafkaConsumerGroupTopicPartitions[]>;
}

export function compileConsumerGroupRegex(pattern: string): RE2JS | null {
  try {
    return RE2JS.compile(pattern);
  } catch (error) {
    if (error instanceof RE2JSSyntaxException || error instanceof RE2JSCompileException) {
      return null;
    }
    throw error;
  }
}


interface ConsumerGroupAssignorTopic {
  readonly topicId: string;
  readonly name: string;
  readonly partitionCount: number;
  readonly subscribers: number[];
  readonly partitionRacks: ReadonlyMap<number, ReadonlySet<string>>;
}

type ConsumerGroupMutableAssignment = Map<string, Map<string, Set<number>>>;

interface UnassignedConsumerGroupPartition {
  readonly topicId: string;
  readonly partition: number;
}

export function computeConsumerGroupTargetAssignments(
  group: ConsumerGroupAssignorState,
  logManager: KafkaLogManager,
  assignor: 'uniform' | 'range',
  resolvedRegexTopicNames?: ReadonlySet<string>,
  rackAwareAssignmentEnabled = false,
): Map<string, readonly KafkaConsumerGroupTopicPartitions[]> | null {
  const members = [...group.members.values()].sort((left, right) =>
    compareKafkaStrings(left.metadata.memberId, right.metadata.memberId));
  const topicIndex = buildConsumerGroupTopicIndex(
    members,
    logManager,
    resolvedRegexTopicNames,
    rackAwareAssignmentEnabled,
  );
  if (topicIndex === null) {
    return null;
  }
  const topics = [...topicIndex.topicsById.values()]
    .sort((left, right) => compareKafkaUuids(left.topicId, right.topicId));
  const assignments = createEmptyConsumerGroupAssignments(members);
  if (members.length === 0) {
    return formatConsumerGroupAssignments(assignments);
  }
  if (assignor === 'range') {
    assignRangeConsumerGroupTargets(members, topics, assignments, rackAwareAssignmentEnabled);
    return formatConsumerGroupAssignments(assignments);
  }
  const partitionOwners = createConsumerGroupPartitionOwners(topics);
  restoreConsumerGroupTargetAssignments(
    group, members, topics, topicIndex.memberTopicIds, assignments, partitionOwners,
  );
  const previousQuality = rackAwareAssignmentEnabled && group.targetAssignments.size > 0
    ? uniformAssignmentQuality(members, topics, partitionOwners)
    : undefined;
  const previousAssignments = previousQuality ? formatConsumerGroupAssignments(assignments) : undefined;
  if (hasHomogeneousConsumerGroupSubscriptions(members, topicIndex.memberTopicIds)) {
    assignHomogeneousConsumerGroupTargets(members, topics, assignments, partitionOwners);
  } else {
    assignHeterogeneousConsumerGroupTargets(members, topics, assignments, partitionOwners);
  }
  if (rackAwareAssignmentEnabled) {
    improveUniformConsumerGroupRackAssignments(members, topics, assignments, partitionOwners);
  }
  // Prefer balance, then rack locality, and retain existing ownership on ties.
  if (previousQuality && previousAssignments) {
    const quality = uniformAssignmentQuality(members, topics, partitionOwners);
    if (quality && (previousQuality.balance < quality.balance ||
      (previousQuality.balance === quality.balance && previousQuality.localPartitions >= quality.localPartitions))) {
      return previousAssignments;
    }
  }
  return formatConsumerGroupAssignments(assignments);
}

function uniformAssignmentQuality(
  members: readonly ConsumerGroupAssignorMember[],
  topics: readonly ConsumerGroupAssignorTopic[],
  partitionOwners: ReadonlyMap<string, Int32Array>,
): { readonly balance: number; readonly localPartitions: number } | undefined {
  const sizes = members.map(() => 0);
  let localPartitions = 0;
  for (const topic of topics) {
    const owners = partitionOwners.get(topic.topicId);
    if (!owners) {
      return undefined;
    }
    for (let partition = 0; partition < topic.partitionCount; partition += 1) {
      const owner = owners[partition];
      if (owner === undefined || owner < 0) {
        return undefined;
      }
      sizes[owner] = (sizes[owner] ?? 0) + 1;
      const rack = members[owner]?.metadata.rackId;
      const racks = topic.partitionRacks.get(partition);
      if (racks && rackSetContains(racks, rack)) {
        localPartitions += 1;
      }
    }
  }
  return { balance: sizes.reduce((sum, size) => sum + size * size, 0), localPartitions };
}

interface ConsumerGroupTopicIndex {
  readonly memberTopicIds: Map<string, Set<string>>;
  readonly topicsById: Map<string, ConsumerGroupAssignorTopic>;
}

function buildConsumerGroupTopicIndex(
  members: readonly ConsumerGroupAssignorMember[],
  logManager: KafkaLogManager,
  resolvedRegexTopicNames: ReadonlySet<string> | undefined,
  rackAwareAssignmentEnabled: boolean,
): ConsumerGroupTopicIndex | null {
  const memberTopicIds = new Map<string, Set<string>>();
  const topicsById = new Map<string, ConsumerGroupAssignorTopic>();
  const availableTopics = resolvedRegexTopicNames === undefined
    ? logManager.listTopics()
    : [...resolvedRegexTopicNames].map((name) => ({ name }));
  for (let memberIndex = 0; memberIndex < members.length; memberIndex += 1) {
    const member = members[memberIndex];
    if (!member) {
      continue;
    }
    const topicNames = resolveConsumerGroupSubscribedTopicNames(member, availableTopics);
    if (topicNames === null) {
      return null;
    }
    const subscribedIds = indexMemberTopicSubscriptions(
      memberIndex,
      member,
      topicNames,
      topicsById,
      logManager,
      rackAwareAssignmentEnabled,
    );
    memberTopicIds.set(member.metadata.memberId, subscribedIds);
  }
  return { memberTopicIds, topicsById };
}

function resolveConsumerGroupSubscribedTopicNames(
  member: ConsumerGroupAssignorMember,
  availableTopics: readonly { readonly name: string }[],
): Set<string> | null {
  const topicNames = new Set(member.metadata.subscribedTopicNames);
  if (member.metadata.subscribedTopicRegex === null) {
    return topicNames;
  }
  const expression = compileConsumerGroupRegex(member.metadata.subscribedTopicRegex);
  if (expression === null) {
    return null;
  }
  for (const { name } of availableTopics) {
    if (expression.matches(name)) {
      topicNames.add(name);
    }
  }
  return topicNames;
}

function indexMemberTopicSubscriptions(
  memberIndex: number,
  member: ConsumerGroupAssignorMember,
  topicNames: ReadonlySet<string>,
  topicsById: Map<string, ConsumerGroupAssignorTopic>,
  logManager: KafkaLogManager,
  rackAwareAssignmentEnabled: boolean,
): Set<string> {
  const subscribedIds = new Set<string>();
  for (const name of topicNames) {
    const topicId = logManager.getTopicId(name);
    if (!topicId || subscribedIds.has(topicId)) {
      continue;
    }
    subscribedIds.add(topicId);
    let topic = topicsById.get(topicId);
    if (!topic) {
      const topicPartitions = logManager.getTopicPartitionMetadata(name);
      topic = {
        topicId,
        name,
        partitionCount: topicPartitions.length,
        subscribers: [],
        partitionRacks: rackAwareAssignmentEnabled
          ? new Map(topicPartitions.map((partition) => [
            partition.partition,
            new Set(partition.replicas.flatMap((brokerId) => {
              const rack = logManager.getBrokerRegistration(brokerId)?.rack;
              return rack === undefined || rack === null || rack.length === 0 ? [] : [rack];
            })),
          ]))
          : new Map(),
      };
      topicsById.set(topicId, topic);
    }
    topic.subscribers.push(memberIndex);
  }
  return subscribedIds;
}

function assignRangeConsumerGroupTargets(
  members: readonly ConsumerGroupAssignorMember[],
  topics: readonly ConsumerGroupAssignorTopic[],
  assignments: ConsumerGroupMutableAssignment,
  rackAwareAssignmentEnabled: boolean,
): void {
  const rackAssignedTopics = rackAwareAssignmentEnabled
    ? assignRackAwareRangeTopicGroups(members, topics, assignments)
    : new Set<string>();
  for (const topic of topics) {
    if (rackAssignedTopics.has(topic.topicId)) {
      continue;
    }
    const eligible = topic.subscribers
      .map((memberIndex) => members[memberIndex])
      .filter((member): member is ConsumerGroupAssignorMember => member !== undefined)
      .sort(compareConsumerGroupRangeMembers);
    assignRangeTopicPartitions(topic, eligible, assignments);
  }
}

function assignRackAwareRangeTopicGroups(
  members: readonly ConsumerGroupAssignorMember[],
  topics: readonly ConsumerGroupAssignorTopic[],
  assignments: ConsumerGroupMutableAssignment,
): Set<string> {
  const groups = new Map<string, ConsumerGroupAssignorTopic[]>();
  for (const topic of topics) {
    const subscribers = topic.subscribers
      .map((memberIndex) => members[memberIndex])
      .filter((member): member is ConsumerGroupAssignorMember => member !== undefined)
      .sort(compareConsumerGroupRangeMembers);
    if (subscribers.length === 0) {
      continue;
    }
    const groupKey = JSON.stringify([
      subscribers.map(({ metadata }) => metadata.memberId),
      topic.partitionCount,
    ]);
    const group = groups.get(groupKey) ?? [];
    group.push(topic);
    groups.set(groupKey, group);
  }
  const assignedTopics = new Set<string>();
  for (const group of groups.values()) {
    const consumers = group[0]?.subscribers
      .flatMap((memberIndex) => {
        const member = members[memberIndex];
        return member === undefined ? [] : [{ memberIndex, member }];
      })
      .sort((left, right) => compareConsumerGroupRangeMembers(left.member, right.member))
      .map(({ memberIndex }) => memberIndex) ?? [];
    if (!hasRackAssignmentBenefit(members, consumers, group)) {
      continue;
    }
    const owners = assignRackAwareRangeTopicGroup(members, consumers, group);
    for (const topic of group) {
      assignedTopics.add(topic.topicId);
      for (const [partition, memberIndex] of owners) {
        const member = members[memberIndex];
        if (member) {
          addConsumerGroupAssignmentPartition(assignments, member.metadata.memberId, topic.topicId, partition);
        }
      }
    }
  }
  return assignedTopics;
}

function hasRackAssignmentBenefit(
  members: readonly ConsumerGroupAssignorMember[],
  consumers: readonly number[],
  topics: readonly ConsumerGroupAssignorTopic[],
): boolean {
  const consumerRacks = new Set(consumers.flatMap((memberIndex) => {
    const rack = members[memberIndex]?.metadata.rackId;
    return rack ? [rack] : [];
  }));
  if (consumerRacks.size === 0) {
    return false;
  }
  let hasMatchingReplica = false;
  let hasUnavailableLocalRack = false;
  for (const topic of topics) {
    for (let partition = 0; partition < topic.partitionCount; partition += 1) {
      const racks = topic.partitionRacks.get(partition);
      if (!racks || racks.size === 0) {
        continue;
      }
      hasMatchingReplica ||= consumers.some((memberIndex) => {
        const rack = members[memberIndex]?.metadata.rackId;
        return rack !== null && rack !== undefined && racks.has(rack);
      });
      hasUnavailableLocalRack ||= consumers.some((memberIndex) => {
        const rack = members[memberIndex]?.metadata.rackId;
        return rack === null || rack === undefined || !racks.has(rack);
      });
    }
  }
  return hasMatchingReplica && hasUnavailableLocalRack;
}

function assignRackAwareRangeTopicGroup(
  members: readonly ConsumerGroupAssignorMember[],
  consumers: readonly number[],
  topics: readonly ConsumerGroupAssignorTopic[],
): Map<number, number> {
  const partitionCount = topics[0]?.partitionCount ?? 0;
  if (consumers.length === 0 || partitionCount === 0) {
    return new Map();
  }
  const baseQuota = Math.floor(partitionCount / consumers.length);
  const remainder = partitionCount % consumers.length;
  const remainingQuota = new Map(consumers.map((memberIndex, index) => [
    memberIndex,
    baseQuota + Number(index < remainder),
  ]));
  const defaultOwners = new Map<number, number>();
  for (let index = 0; index < consumers.length; index += 1) {
    const memberIndex = consumers[index];
    if (memberIndex === undefined) {
      continue;
    }
    const quota = baseQuota + Number(index < remainder);
    const start = index * baseQuota + Math.min(index, remainder);
    for (let partition = start; partition < start + quota; partition += 1) {
      defaultOwners.set(partition, memberIndex);
    }
  }
  const slots = Array.from({ length: partitionCount }, (_, partition) => {
    const scores = new Map(consumers.map((memberIndex) => [memberIndex, 0]));
    for (const topic of topics) {
      const racks = topic.partitionRacks.get(partition);
      if (!racks || racks.size === 0) {
        continue;
      }
      for (const memberIndex of consumers) {
        const rack = members[memberIndex]?.metadata.rackId;
        if (rack && racks.has(rack)) {
          scores.set(memberIndex, (scores.get(memberIndex) ?? 0) + 1);
        }
      }
    }
    const matchingMembers = consumers.filter((memberIndex) => (scores.get(memberIndex) ?? 0) > 0);
    return { partition, scores, matchingMembers };
  }).filter((slot) => slot.matchingMembers.length > 0)
    .sort((left, right) => left.matchingMembers.length - right.matchingMembers.length ||
      right.matchingMembers.reduce((sum, memberIndex) => sum + (right.scores.get(memberIndex) ?? 0), 0) -
      left.matchingMembers.reduce((sum, memberIndex) => sum + (left.scores.get(memberIndex) ?? 0), 0) ||
      left.partition - right.partition);
  const owners = new Map<number, number>();
  for (const slot of slots) {
    const available = slot.matchingMembers.filter((memberIndex) => (remainingQuota.get(memberIndex) ?? 0) > 0);
    available.sort((left, right) =>
      (slot.scores.get(right) ?? 0) - (slot.scores.get(left) ?? 0) ||
      Number(right === defaultOwners.get(slot.partition)) - Number(left === defaultOwners.get(slot.partition)) ||
      (remainingQuota.get(right) ?? 0) - (remainingQuota.get(left) ?? 0) ||
      compareConsumerGroupRangeMembers(members[left]!, members[right]!));
    const owner = available[0];
    if (owner !== undefined) {
      owners.set(slot.partition, owner);
      remainingQuota.set(owner, (remainingQuota.get(owner) ?? 0) - 1);
    }
  }
  for (let partition = 0; partition < partitionCount; partition += 1) {
    if (owners.has(partition)) {
      continue;
    }
    const defaultOwner = defaultOwners.get(partition);
    const owner = defaultOwner !== undefined && (remainingQuota.get(defaultOwner) ?? 0) > 0
      ? defaultOwner
      : [...consumers].sort((left, right) =>
        (remainingQuota.get(right) ?? 0) - (remainingQuota.get(left) ?? 0) ||
        compareConsumerGroupRangeMembers(members[left]!, members[right]!))
        .find((memberIndex) => (remainingQuota.get(memberIndex) ?? 0) > 0);
    if (owner !== undefined) {
      owners.set(partition, owner);
      remainingQuota.set(owner, (remainingQuota.get(owner) ?? 0) - 1);
    }
  }
  return owners;
}

function assignRangeTopicPartitions(
  topic: ConsumerGroupAssignorTopic,
  eligible: readonly ConsumerGroupAssignorMember[],
  assignments: ConsumerGroupMutableAssignment,
): void {
  if (eligible.length === 0) {
    return;
  }
  const baseCount = Math.floor(topic.partitionCount / eligible.length);
  let extra = topic.partitionCount % eligible.length;
  let start = 0;
  for (const member of eligible) {
    const count = baseCount + (extra > 0 ? 1 : 0);
    if (extra > 0) {
      extra -= 1;
    }
    for (let partition = start; partition < start + count; partition += 1) {
      addConsumerGroupAssignmentPartition(assignments, member.metadata.memberId, topic.topicId, partition);
    }
    start += count;
  }
}

function createConsumerGroupPartitionOwners(
  topics: readonly ConsumerGroupAssignorTopic[],
): Map<string, Int32Array> {
  const partitionOwners = new Map<string, Int32Array>();
  for (const topic of topics) {
    const owners = new Int32Array(topic.partitionCount);
    owners.fill(-1);
    partitionOwners.set(topic.topicId, owners);
  }
  return partitionOwners;
}

function restoreConsumerGroupTargetAssignments(
  group: ConsumerGroupAssignorState,
  members: readonly ConsumerGroupAssignorMember[],
  topics: readonly ConsumerGroupAssignorTopic[],
  memberTopicIds: ReadonlyMap<string, ReadonlySet<string>>,
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: Map<string, Int32Array>,
): void {
  const topicsById = new Map(topics.map((topic) => [topic.topicId, topic]));
  for (let memberIndex = 0; memberIndex < members.length; memberIndex += 1) {
    const member = members[memberIndex];
    if (!member) {
      continue;
    }
    restoreMemberTargetAssignments(
      group, member, memberIndex, memberTopicIds, topicsById, assignments, partitionOwners,
    );
  }
}

function restoreMemberTargetAssignments(
  group: ConsumerGroupAssignorState,
  member: ConsumerGroupAssignorMember,
  memberIndex: number,
  memberTopicIds: ReadonlyMap<string, ReadonlySet<string>>,
  topicsById: ReadonlyMap<string, ConsumerGroupAssignorTopic>,
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
): void {
  const subscriptions = memberTopicIds.get(member.metadata.memberId);
  for (const previousTopic of group.targetAssignments.get(member.metadata.memberId) ?? []) {
    const topic = topicsById.get(previousTopic.topicId);
    const owners = partitionOwners.get(previousTopic.topicId);
    if (!topic || !owners || !subscriptions?.has(previousTopic.topicId)) {
      continue;
    }
    for (const partition of previousTopic.partitions) {
      if (!Number.isInteger(partition) || partition < 0 || partition >= topic.partitionCount || owners[partition] !== -1) {
        continue;
      }
      owners[partition] = memberIndex;
      addConsumerGroupAssignmentPartition(assignments, member.metadata.memberId, previousTopic.topicId, partition);
    }
  }
}
function createEmptyConsumerGroupAssignments(
  members: readonly ConsumerGroupAssignorMember[],
): ConsumerGroupMutableAssignment {
  return new Map(members.map((member) => [member.metadata.memberId, new Map<string, Set<number>>()]));
}

function addConsumerGroupAssignmentPartition(
  assignments: ConsumerGroupMutableAssignment,
  memberId: string,
  topicId: string,
  partition: number,
): void {
  const assignment = assignments.get(memberId);
  if (!assignment) {
    return;
  }
  const partitions = assignment.get(topicId) ?? new Set<number>();
  partitions.add(partition);
  assignment.set(topicId, partitions);
}

function removeConsumerGroupAssignmentPartition(
  assignments: ConsumerGroupMutableAssignment,
  memberId: string,
  topicId: string,
  partition: number,
): void {
  const assignment = assignments.get(memberId);
  const partitions = assignment?.get(topicId);
  if (!assignment || !partitions) {
    return;
  }
  partitions.delete(partition);
  if (partitions.size === 0) {
    assignment.delete(topicId);
  }
}

function formatConsumerGroupAssignments(
  assignments: ConsumerGroupMutableAssignment,
): Map<string, readonly KafkaConsumerGroupTopicPartitions[]> {
  return new Map([...assignments].map(([memberId, memberTopics]) => [
    memberId,
    [...memberTopics]
      .filter(([, partitions]) => partitions.size > 0)
      .sort(([leftId], [rightId]) => compareKafkaUuids(leftId, rightId))
      .map(([topicId, partitions]) => ({
        topicId,
        partitions: [...partitions].sort((left, right) => left - right),
      })),
  ]));
}

function hasHomogeneousConsumerGroupSubscriptions(
  members: readonly ConsumerGroupAssignorMember[],
  memberTopicIds: ReadonlyMap<string, ReadonlySet<string>>,
): boolean {
  const firstMember = members[0];
  if (!firstMember) {
    return true;
  }
  const expected = memberTopicIds.get(firstMember.metadata.memberId) ?? new Set<string>();
  return members.every((member) => {
    const actual = memberTopicIds.get(member.metadata.memberId) ?? new Set<string>();
    return actual.size === expected.size && [...expected].every((topicId) => actual.has(topicId));
  });
}

function assignHomogeneousConsumerGroupTargets(
  members: readonly ConsumerGroupAssignorMember[],
  topics: readonly ConsumerGroupAssignorTopic[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
): void {
  const unassigned = collectUnassignedConsumerGroupPartitions(topics, partitionOwners);
  const minimumQuota = Math.floor(unassigned.totalPartitionCount / members.length);
  let membersWithExtraQuota = unassigned.totalPartitionCount % members.length;
  const unfilledMembers: Array<{ readonly memberIndex: number; readonly remainingQuota: number }> = [];

  for (let memberIndex = 0; memberIndex < members.length; memberIndex += 1) {
    const quota = rebalanceHomogeneousConsumerGroupMember(
      memberIndex,
      members,
      unassigned.topicsById,
      assignments,
      partitionOwners,
      unassigned.partitions,
      minimumQuota,
      membersWithExtraQuota,
    );
    membersWithExtraQuota = quota.membersWithExtraQuota;
    if (quota.remainingQuota > 0) {
      unfilledMembers.push({ memberIndex, remainingQuota: quota.remainingQuota });
    }
  }

  assignUnassignedHomogeneousPartitions(
    members,
    assignments,
    partitionOwners,
    unassigned.partitions,
    unfilledMembers,
  );
}

function collectUnassignedConsumerGroupPartitions(
  topics: readonly ConsumerGroupAssignorTopic[],
  partitionOwners: ReadonlyMap<string, Int32Array>,
): {
  readonly topicsById: ReadonlyMap<string, ConsumerGroupAssignorTopic>;
  readonly partitions: UnassignedConsumerGroupPartition[];
  readonly totalPartitionCount: number;
} {
  const topicsById = new Map(topics.map((topic) => [topic.topicId, topic]));
  const partitions: UnassignedConsumerGroupPartition[] = [];
  let totalPartitionCount = 0;
  for (const topic of topics) {
    const owners = partitionOwners.get(topic.topicId);
    if (!owners) {
      continue;
    }
    totalPartitionCount += topic.partitionCount;
    for (let partition = 0; partition < topic.partitionCount; partition += 1) {
      if (owners[partition] === -1) {
        partitions.push({ topicId: topic.topicId, partition });
      }
    }
  }
  return { topicsById, partitions, totalPartitionCount };
}

function rebalanceHomogeneousConsumerGroupMember(
  memberIndex: number,
  members: readonly ConsumerGroupAssignorMember[],
  topicsById: ReadonlyMap<string, ConsumerGroupAssignorTopic>,
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
  unassignedPartitions: UnassignedConsumerGroupPartition[],
  minimumQuota: number,
  membersWithExtraQuota: number,
): { readonly remainingQuota: number; readonly membersWithExtraQuota: number } {
  const member = members[memberIndex];
  if (!member) {
    return { remainingQuota: 0, membersWithExtraQuota };
  }
  const memberAssignment = assignments.get(member.metadata.memberId);
  if (!memberAssignment) {
    return { remainingQuota: 0, membersWithExtraQuota };
  }
  const hasExtraQuota = membersWithExtraQuota > 0;
  let quota = minimumQuota + Number(hasExtraQuota);
  quota = retainHomogeneousMemberPartitions(
    memberAssignment,
    topicsById,
    partitionOwners,
    unassignedPartitions,
    quota,
  );
  const retainExtraQuota = hasExtraQuota && !(quota > 0 &&
    members.length - memberIndex > membersWithExtraQuota);
  if (retainExtraQuota) {
    membersWithExtraQuota -= 1;
  } else if (quota > 0 && hasExtraQuota) {
    quota -= 1;
  }
  return { remainingQuota: quota, membersWithExtraQuota };
}

function retainHomogeneousMemberPartitions(
  memberAssignment: Map<string, Set<number>>,
  topicsById: ReadonlyMap<string, ConsumerGroupAssignorTopic>,
  partitionOwners: ReadonlyMap<string, Int32Array>,
  unassignedPartitions: UnassignedConsumerGroupPartition[],
  initialQuota: number,
): number {
  let quota = initialQuota;
  const oldTopics = [...memberAssignment]
    .sort(([leftId], [rightId]) => compareKafkaUuids(leftId, rightId));
  for (const [topicId, existingPartitions] of oldTopics) {
    if (!topicsById.has(topicId)) {
      memberAssignment.delete(topicId);
      continue;
    }
    const partitions = [...existingPartitions].sort((left, right) => left - right);
    if (partitions.length <= quota) {
      quota -= partitions.length;
      continue;
    }
    quota = retainTopicPartitionsWithinQuota(
      topicId,
      partitions,
      memberAssignment,
      partitionOwners.get(topicId),
      unassignedPartitions,
      quota,
    );
  }
  return quota;
}

function retainTopicPartitionsWithinQuota(
  topicId: string,
  partitions: readonly number[],
  memberAssignment: Map<string, Set<number>>,
  owners: Int32Array | undefined,
  unassignedPartitions: UnassignedConsumerGroupPartition[],
  initialQuota: number,
): number {
  let quota = initialQuota;
  const retainedPartitions = new Set<number>();
  for (const partition of partitions) {
    if (quota > 0) {
      quota -= 1;
      retainedPartitions.add(partition);
      continue;
    }
    if (owners) {
      owners[partition] = -1;
    }
    unassignedPartitions.push({ topicId, partition });
  }
  if (retainedPartitions.size === 0) {
    memberAssignment.delete(topicId);
  } else {
    memberAssignment.set(topicId, retainedPartitions);
  }
  return quota;
}

function assignUnassignedHomogeneousPartitions(
  members: readonly ConsumerGroupAssignorMember[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
  unassignedPartitions: readonly UnassignedConsumerGroupPartition[],
  unfilledMembers: readonly { readonly memberIndex: number; readonly remainingQuota: number }[],
): void {
  let unassignedIndex = 0;
  for (const unfilledMember of unfilledMembers) {
    const member = members[unfilledMember.memberIndex];
    if (!member) {
      continue;
    }
    const memberAssignment = assignments.get(member.metadata.memberId);
    if (!memberAssignment) {
      continue;
    }
    for (let count = 0; count < unfilledMember.remainingQuota &&
      unassignedIndex < unassignedPartitions.length; count += 1) {
      const partition = unassignedPartitions[unassignedIndex];
      unassignedIndex += 1;
      if (!partition) {
        continue;
      }
      assignUnassignedPartition(assignments, partitionOwners, member.metadata.memberId,
        unfilledMember.memberIndex, partition);
    }
  }
  if (unassignedIndex < unassignedPartitions.length) {
    throw new KafkaProtocolError('Kafka uniform assignor could not place every subscribed partition');
  }
}

function assignUnassignedPartition(
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
  memberId: string,
  memberIndex: number,
  partition: UnassignedConsumerGroupPartition,
): void {
  addConsumerGroupAssignmentPartition(assignments, memberId, partition.topicId, partition.partition);
  const owners = partitionOwners.get(partition.topicId);
  if (owners) {
    owners[partition.partition] = memberIndex;
  }
}

function assignHeterogeneousConsumerGroupTargets(
  members: readonly ConsumerGroupAssignorMember[],
  topics: readonly ConsumerGroupAssignorTopic[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
): void {
  const memberAssignmentSizes = members.map((member) =>
    [...(assignments.get(member.metadata.memberId)?.values() ?? [])]
      .reduce((total, partitions) => total + partitions.size, 0));
  const balancer = new ConsumerGroupAssignmentBalancer(memberAssignmentSizes);

  for (const topic of [...topics].sort(compareUniformConsumerGroupTopics)) {
    const owners = partitionOwners.get(topic.topicId);
    if (!owners) {
      continue;
    }
    const unassigned: number[] = [];
    for (let partition = 0; partition < topic.partitionCount; partition += 1) {
      if (owners[partition] === -1) {
        unassigned.push(partition);
      }
    }
    if (unassigned.length === 0) {
      continue;
    }
    balancer.initialize(topic.subscribers);
    for (const partition of unassigned) {
      const memberIndex = balancer.nextLeastLoadedMember();
      assignUniformConsumerGroupPartition(
        members,
        assignments,
        partitionOwners,
        memberAssignmentSizes,
        topic.topicId,
        partition,
        memberIndex,
      );
    }
  }

  const reassignableTopics = [...topics]
    .filter((topic) => topic.subscribers.length >= 2)
    .sort(compareUniformConsumerGroupTopics);
  if (reassignableTopics.length === 0) {
    return;
  }
  let lastRebalanceTopicIndex = -1;
  for (let iteration = 0; iteration < 16; iteration += 1) {
    for (let topicIndex = 0; topicIndex < reassignableTopics.length; topicIndex += 1) {
      if (topicIndex === lastRebalanceTopicIndex) {
        return;
      }
      const topic = reassignableTopics[topicIndex];
      if (!topic) {
        continue;
      }
      const reassigned = rebalanceUniformConsumerGroupTopic(
        topic,
        members,
        assignments,
        partitionOwners,
        memberAssignmentSizes,
        balancer,
      );
      if (reassigned > 0 || lastRebalanceTopicIndex === -1) {
        lastRebalanceTopicIndex = topicIndex;
      }
    }
  }
}

function improveUniformConsumerGroupRackAssignments(
  members: readonly ConsumerGroupAssignorMember[],
  topics: readonly ConsumerGroupAssignorTopic[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
): void {
  const memberAssignmentSizes = members.map((member) =>
    [...(assignments.get(member.metadata.memberId)?.values() ?? [])]
      .reduce((total, partitions) => total + partitions.size, 0));
  const partitionIndexesByTopic = new Map<string, UniformRackPartitionIndex>();
  for (const topic of topics) {
    const owners = partitionOwners.get(topic.topicId);
    if (owners) {
      partitionIndexesByTopic.set(topic.topicId, indexTopicPartitionsByOwnerRack(topic, owners));
    }
  }
  let changed = true;
  let hasRackBenefit = false;
  while (changed) {
    changed = false;
    for (const topic of topics) {
      const owners = partitionOwners.get(topic.topicId);
      if (!owners || !partitionIndexesByTopic.has(topic.topicId) ||
        !hasRackAssignmentBenefit(members, topic.subscribers, [topic])) {
        continue;
      }
      hasRackBenefit = true;
      for (let partition = 0; partition < topic.partitionCount; partition += 1) {
        if (improveUniformConsumerGroupPartitionRackLocality(
          topic,
          partition,
          members,
          assignments,
          partitionOwners,
          memberAssignmentSizes,
          topics,
          partitionIndexesByTopic,
        )) {
          changed = true;
        }
      }
    }
  }
  if (hasRackBenefit) {
    balanceUniformConsumerGroupRackAssignments(members, topics, assignments, partitionOwners, memberAssignmentSizes);
  }
}

function balanceUniformConsumerGroupRackAssignments(
  members: readonly ConsumerGroupAssignorMember[],
  topics: readonly ConsumerGroupAssignorTopic[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
  memberAssignmentSizes: number[],
): void {
  let changed = true;
  while (changed && loadImbalance(memberAssignmentSizes) > 1) {
    changed = false;
    for (const topic of topics) {
      const owners = partitionOwners.get(topic.topicId);
      if (!owners) {
        continue;
      }
      for (let partition = 0; partition < topic.partitionCount; partition += 1) {
        const owner = owners[partition];
        if (owner === undefined || owner < 0) {
          continue;
        }
        const racks = topic.partitionRacks.get(partition);
        const candidate = uniformBalanceCandidate(members, topic.subscribers, racks, owner, memberAssignmentSizes);
        if (candidate !== undefined) {
          // Each transfer reduces the sum of squared loads and preserves rack locality.
          assignUniformConsumerGroupPartition(
            members, assignments, partitionOwners, memberAssignmentSizes, topic.topicId, partition, candidate,
          );
          changed = true;
        }
      }
    }
  }
}

function uniformBalanceCandidate(
  members: readonly ConsumerGroupAssignorMember[],
  subscribers: readonly number[],
  racks: ReadonlySet<string> | undefined,
  owner: number,
  sizes: readonly number[],
): number | undefined {
  const ownerIsLocal = racks !== undefined && rackSetContains(racks, members[owner]?.metadata.rackId);
  const ownerSize = sizes[owner] ?? 0;
  let candidate: number | undefined;
  let candidateSize = ownerSize - 1;
  let candidateIsLocal = false;
  for (const subscriber of subscribers) {
    const size = sizes[subscriber] ?? 0;
    const local = racks !== undefined && rackSetContains(racks, members[subscriber]?.metadata.rackId);
    if (size >= ownerSize - 1 || (ownerIsLocal && !local)) {
      continue;
    }
    if (candidate === undefined || size < candidateSize || (size === candidateSize && local && !candidateIsLocal)) {
      candidate = subscriber;
      candidateSize = size;
      candidateIsLocal = local;
    }
  }
  return candidate;
}

function improveUniformConsumerGroupPartitionRackLocality(
  topic: ConsumerGroupAssignorTopic,
  partition: number,
  members: readonly ConsumerGroupAssignorMember[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
  memberAssignmentSizes: number[],
  topics: readonly ConsumerGroupAssignorTopic[],
  partitionIndexesByTopic: ReadonlyMap<string, UniformRackPartitionIndex>,
): boolean {
  const owners = partitionOwners.get(topic.topicId);
  const currentOwner = owners?.[partition];
  const racks = topic.partitionRacks.get(partition);
  const currentMember = currentOwner === undefined ? undefined : members[currentOwner];
  const currentRack = currentMember?.metadata.rackId;
  if (!owners || currentOwner === undefined || currentOwner < 0 || !racks || racks.size === 0 ||
    (currentRack !== null && currentRack !== undefined && racks.has(currentRack))) {
    return false;
  }
  const localCandidates = topic.subscribers.filter((memberIndex) => {
    const rack = members[memberIndex]?.metadata.rackId;
    return memberIndex !== currentOwner && rack !== null && rack !== undefined && racks.has(rack);
  }).sort((left, right) =>
    (memberAssignmentSizes[left] ?? 0) - (memberAssignmentSizes[right] ?? 0) ||
    compareKafkaStrings(members[left]?.metadata.memberId ?? '', members[right]?.metadata.memberId ?? ''));
  const topicPartitionIndex = partitionIndexesByTopic.get(topic.topicId);
  if (!topicPartitionIndex) {
    return false;
  }
  for (const candidate of localCandidates) {
    if (loadImbalanceAfterTransfer(memberAssignmentSizes, currentOwner, candidate) <=
      loadImbalance(memberAssignmentSizes)) {
      reassignUniformRackPartition(
        topic, partition, currentOwner, candidate, members, assignments, partitionOwners,
        memberAssignmentSizes, topicPartitionIndex,
      );
      return true;
    }
    const swap = findUniformRackSwapPartition(
      topic, partition, candidate, currentOwner, topics, members, partitionOwners, partitionIndexesByTopic,
    );
    const swapTopicPartitionIndex = swap === undefined
      ? undefined
      : partitionIndexesByTopic.get(swap.topic.topicId);
    if (swap && swapTopicPartitionIndex) {
      reassignUniformRackPartition(
        topic, partition, currentOwner, candidate, members, assignments, partitionOwners,
        memberAssignmentSizes, topicPartitionIndex,
      );
      reassignUniformRackPartition(
        swap.topic, swap.partition, candidate, currentOwner, members, assignments, partitionOwners,
        memberAssignmentSizes, swapTopicPartitionIndex,
      );
      return true;
    }
  }
  return false;
}

function findUniformRackSwapPartition(
  topic: ConsumerGroupAssignorTopic,
  partition: number,
  candidate: number,
  currentOwner: number,
  topics: readonly ConsumerGroupAssignorTopic[],
  members: readonly ConsumerGroupAssignorMember[],
  partitionOwners: ReadonlyMap<string, Int32Array>,
  partitionIndexesByTopic: ReadonlyMap<string, UniformRackPartitionIndex>,
): { readonly topic: ConsumerGroupAssignorTopic; readonly partition: number } | undefined {
  const currentRack = members[currentOwner]?.metadata.rackId;
  const candidateRack = members[candidate]?.metadata.rackId;
  const currentTopicId = topic.topicId;
  for (const topic of topics) {
    if (!topic.subscribers.includes(currentOwner)) {
      continue;
    }
    const candidatePartitions = partitionOwners.get(topic.topicId);
    const rackIndexedPartitions = currentRack === null || currentRack === undefined
      ? undefined
      : partitionIndexesByTopic.get(topic.topicId)?.get(candidate)?.get(currentRack);
    const partitions = rackIndexedPartitions ?? Array.from(
      { length: candidatePartitions?.length ?? 0 },
      (_, partition) => partition,
    ).filter((partition) => candidatePartitions?.[partition] === candidate);
    for (const otherPartition of partitions) {
      if (topic.topicId === currentTopicId && otherPartition === partition) {
        continue;
      }
      const otherRacks = topic.partitionRacks.get(otherPartition) ?? new Set<string>();
      if ((currentRack === null || currentRack === undefined || otherRacks.has(currentRack)) &&
        !rackSetContains(otherRacks, candidateRack)) {
        return { topic, partition: otherPartition };
      }
    }
  }
  return undefined;
}

type UniformRackPartitionIndex = Map<number, Map<string, Set<number>>>;

function indexTopicPartitionsByOwnerRack(
  topic: ConsumerGroupAssignorTopic,
  owners: Int32Array,
): UniformRackPartitionIndex {
  const index: UniformRackPartitionIndex = new Map();
  for (let partition = 0; partition < topic.partitionCount; partition += 1) {
    const owner = owners[partition];
    if (owner === undefined || owner < 0) {
      continue;
    }
    for (const rack of topic.partitionRacks.get(partition) ?? []) {
      const racks = index.get(owner) ?? new Map<string, Set<number>>();
      const partitions = racks.get(rack) ?? new Set<number>();
      partitions.add(partition);
      racks.set(rack, partitions);
      index.set(owner, racks);
    }
  }
  return index;
}

function reassignUniformRackPartition(
  topic: ConsumerGroupAssignorTopic,
  partition: number,
  fromMember: number,
  toMember: number,
  members: readonly ConsumerGroupAssignorMember[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
  memberAssignmentSizes: number[],
  partitionsByMemberAndRack: UniformRackPartitionIndex,
): void {
  const racks = topic.partitionRacks.get(partition) ?? new Set<string>();
  for (const rack of racks) {
    partitionsByMemberAndRack.get(fromMember)?.get(rack)?.delete(partition);
  }
  assignUniformConsumerGroupPartition(
    members, assignments, partitionOwners, memberAssignmentSizes, topic.topicId, partition, toMember,
  );
  for (const rack of racks) {
    const memberRacks = partitionsByMemberAndRack.get(toMember) ?? new Map<string, Set<number>>();
    const partitions = memberRacks.get(rack) ?? new Set<number>();
    partitions.add(partition);
    memberRacks.set(rack, partitions);
    partitionsByMemberAndRack.set(toMember, memberRacks);
  }
}

function loadImbalance(sizes: readonly number[]): number {
  if (sizes.length === 0) {
    return 0;
  }
  let minimum = Number.POSITIVE_INFINITY;
  let maximum = Number.NEGATIVE_INFINITY;
  for (const size of sizes) {
    minimum = Math.min(minimum, size);
    maximum = Math.max(maximum, size);
  }
  return maximum - minimum;
}

function loadImbalanceAfterTransfer(sizes: readonly number[], from: number, to: number): number {
  let minimum = Number.POSITIVE_INFINITY;
  let maximum = Number.NEGATIVE_INFINITY;
  for (let index = 0; index < sizes.length; index += 1) {
    const size = (sizes[index] ?? 0) + (index === from ? -1 : 0) + (index === to ? 1 : 0);
    minimum = Math.min(minimum, size);
    maximum = Math.max(maximum, size);
  }
  return maximum - minimum;
}

function rackSetContains(racks: ReadonlySet<string>, rack: string | null | undefined): boolean {
  return rack !== null && rack !== undefined && racks.has(rack);
}

function compareUniformConsumerGroupTopics(
  left: ConsumerGroupAssignorTopic,
  right: ConsumerGroupAssignorTopic,
): number {
  const leftSubscriberCount = left.subscribers.length;
  const rightSubscriberCount = right.subscribers.length;
  const order = right.partitionCount / rightSubscriberCount - left.partitionCount / leftSubscriberCount;
  return order || leftSubscriberCount - rightSubscriberCount || compareKafkaUuids(left.topicId, right.topicId);
}

function assignUniformConsumerGroupPartition(
  members: readonly ConsumerGroupAssignorMember[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
  memberAssignmentSizes: number[],
  topicId: string,
  partition: number,
  memberIndex: number,
): void {
  const owners = partitionOwners.get(topicId);
  if (!owners) {
    return;
  }
  const previousOwner = owners[partition];
  if (previousOwner === memberIndex) {
    return;
  }
  if (previousOwner !== undefined && previousOwner >= 0) {
    const previousMember = members[previousOwner];
    if (previousMember) {
      removeConsumerGroupAssignmentPartition(assignments, previousMember.metadata.memberId, topicId, partition);
      memberAssignmentSizes[previousOwner] = (memberAssignmentSizes[previousOwner] ?? 0) - 1;
    }
  }
  const member = members[memberIndex];
  if (!member) {
    return;
  }
  addConsumerGroupAssignmentPartition(assignments, member.metadata.memberId, topicId, partition);
  owners[partition] = memberIndex;
  memberAssignmentSizes[memberIndex] = (memberAssignmentSizes[memberIndex] ?? 0) + 1;
}

function rebalanceUniformConsumerGroupTopic(
  topic: ConsumerGroupAssignorTopic,
  members: readonly ConsumerGroupAssignorMember[],
  assignments: ConsumerGroupMutableAssignment,
  partitionOwners: ReadonlyMap<string, Int32Array>,
  memberAssignmentSizes: number[],
  balancer: ConsumerGroupAssignmentBalancer,
): number {
  const imbalance = balancer.initialize(topic.subscribers);
  if (imbalance <= 1) {
    return 0;
  }
  const owners = partitionOwners.get(topic.topicId);
  if (!owners) {
    return 0;
  }
  const partitionsByOwner = new Map<number, number[]>();
  for (let partition = 0; partition < topic.partitionCount; partition += 1) {
    const owner = owners[partition];
    if (owner === undefined || owner < 0) {
      continue;
    }
    const partitions = partitionsByOwner.get(owner) ?? [];
    partitions.push(partition);
    partitionsByOwner.set(owner, partitions);
  }

  let reassignedPartitionCount = 0;
  while (!balancer.isBalanced()) {
    let mostLoadedMemberIndex: number;
    while (true) {
      mostLoadedMemberIndex = balancer.nextMostLoadedMember();
      if (mostLoadedMemberIndex === -1) {
        break;
      }
      if ((partitionsByOwner.get(mostLoadedMemberIndex)?.length ?? 0) === 0) {
        balancer.excludeMostLoadedMember();
        continue;
      }
      break;
    }
    if (mostLoadedMemberIndex === -1) {
      break;
    }
    const ownedPartitions = partitionsByOwner.get(mostLoadedMemberIndex);
    const partition = ownedPartitions?.pop();
    if (partition === undefined) {
      break;
    }
    const leastLoadedMemberIndex = balancer.nextLeastLoadedMember();
    if (balancer.isBalanced()) {
      break;
    }
    assignUniformConsumerGroupPartition(
      members,
      assignments,
      partitionOwners,
      memberAssignmentSizes,
      topic.topicId,
      partition,
      leastLoadedMemberIndex,
    );
    reassignedPartitionCount += 1;
  }
  return reassignedPartitionCount;
}

class ConsumerGroupAssignmentBalancer {
  private sortedMembers: number[] = [];
  private leastLoadedRangeEnd = 0;
  private leastLoadedRangePartitionCount = -1;
  private nextLeastLoaded = 0;
  private mostLoadedRangeStart = 0;
  private mostLoadedRangeEnd = 0;
  private mostLoadedRangePartitionCount = 1;
  private nextMostLoaded = -1;

  constructor(private readonly memberAssignmentSizes: readonly number[]) {}

  initialize(members: readonly number[]): number {
    if (members.length === 0) {
      throw new KafkaProtocolError('Kafka uniform assignor has a topic without subscribers');
    }
    this.sortedMembers = [...members].sort((left, right) =>
      (this.memberAssignmentSizes[left] ?? 0) - (this.memberAssignmentSizes[right] ?? 0) || left - right);
    this.leastLoadedRangeEnd = 0;
    this.leastLoadedRangePartitionCount = (this.memberAssignmentSizes[this.sortedMembers[0] ?? 0] ?? 0) - 1;
    this.nextLeastLoaded = 0;
    this.mostLoadedRangeStart = this.sortedMembers.length;
    this.mostLoadedRangeEnd = this.sortedMembers.length;
    this.mostLoadedRangePartitionCount =
      (this.memberAssignmentSizes[this.sortedMembers[this.sortedMembers.length - 1] ?? 0] ?? 0) + 1;
    this.nextMostLoaded = this.sortedMembers.length - 1;
    return (this.memberAssignmentSizes[this.sortedMembers[this.sortedMembers.length - 1] ?? 0] ?? 0) -
      (this.memberAssignmentSizes[this.sortedMembers[0] ?? 0] ?? 0);
  }

  nextLeastLoadedMember(): number {
    if (this.nextLeastLoaded >= this.leastLoadedRangeEnd) {
      this.leastLoadedRangePartitionCount += 1;
      while (this.leastLoadedRangeEnd < this.sortedMembers.length &&
        this.memberAssignmentSizes[this.sortedMembers[this.leastLoadedRangeEnd] ?? 0] ===
          this.leastLoadedRangePartitionCount) {
        this.leastLoadedRangeEnd += 1;
      }
      this.nextLeastLoaded = 0;
    }
    const memberIndex = this.sortedMembers[this.nextLeastLoaded];
    if (memberIndex === undefined) {
      throw new KafkaProtocolError('Kafka uniform assignor could not select a subscribed member');
    }
    this.nextLeastLoaded += 1;
    return memberIndex;
  }

  nextMostLoadedMember(): number {
    if (this.nextMostLoaded < this.mostLoadedRangeStart) {
      if (this.mostLoadedRangeEnd <= this.mostLoadedRangeStart && this.mostLoadedRangeStart > 0) {
        this.mostLoadedRangePartitionCount =
          this.memberAssignmentSizes[this.sortedMembers[this.mostLoadedRangeStart - 1] ?? 0] ?? 0;
      } else {
        this.mostLoadedRangePartitionCount -= 1;
      }
      while (this.mostLoadedRangeStart > 0 &&
        this.memberAssignmentSizes[this.sortedMembers[this.mostLoadedRangeStart - 1] ?? 0] ===
          this.mostLoadedRangePartitionCount) {
        this.mostLoadedRangeStart -= 1;
      }
      this.nextMostLoaded = this.mostLoadedRangeEnd - 1;
    }
    if (this.nextMostLoaded < 0) {
      return -1;
    }
    const memberIndex = this.sortedMembers[this.nextMostLoaded];
    this.nextMostLoaded -= 1;
    return memberIndex ?? -1;
  }

  excludeMostLoadedMember(): void {
    const excludedIndex = this.sortedMembers[this.nextMostLoaded + 1];
    const lastIndex = this.sortedMembers[this.mostLoadedRangeEnd - 1];
    if (excludedIndex === undefined || lastIndex === undefined) {
      return;
    }
    this.sortedMembers[this.nextMostLoaded + 1] = lastIndex;
    this.sortedMembers[this.mostLoadedRangeEnd - 1] = excludedIndex;
    this.mostLoadedRangeEnd -= 1;
  }

  isBalanced(): boolean {
    return this.mostLoadedRangePartitionCount - this.leastLoadedRangePartitionCount <= 1;
  }
}

function compareConsumerGroupRangeMembers(
  left: ConsumerGroupAssignorMember,
  right: ConsumerGroupAssignorMember,
): number {
  const leftInstanceId = left.metadata.instanceId;
  const rightInstanceId = right.metadata.instanceId;
  if (leftInstanceId !== null && rightInstanceId !== null) {
    return compareKafkaStrings(leftInstanceId, rightInstanceId) ||
      compareKafkaStrings(left.metadata.memberId, right.metadata.memberId);
  }
  if (leftInstanceId !== null) {
    return -1;
  }
  if (rightInstanceId !== null) {
    return 1;
  }
  return compareKafkaStrings(left.metadata.memberId, right.metadata.memberId);
}

export function compareKafkaStrings(left: string, right: string): number {
  return compareOrderedScalars(left, right);
}

export function compareKafkaUuids(left: string, right: string): number {
  const leftBytes = kafkaUuidBytes(left);
  const rightBytes = kafkaUuidBytes(right);
  if (!leftBytes || !rightBytes) {
    return compareKafkaStrings(left, right);
  }
  const leftMostSignificant = leftBytes.readBigInt64BE(0);
  const rightMostSignificant = rightBytes.readBigInt64BE(0);
  if (leftMostSignificant !== rightMostSignificant) {
    return leftMostSignificant < rightMostSignificant ? -1 : 1;
  }
  const leftLeastSignificant = leftBytes.readBigInt64BE(8);
  const rightLeastSignificant = rightBytes.readBigInt64BE(8);
  return compareOrderedScalars(leftLeastSignificant, rightLeastSignificant);
}

function kafkaUuidBytes(value: string): Buffer | undefined {
  if (/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(value)) {
    return Buffer.from(value.replaceAll('-', ''), 'hex');
  }
  const bytes = Buffer.from(value, 'base64url');
  return bytes.byteLength === 16 && bytes.toString('base64url') === value ? bytes : undefined;
}
