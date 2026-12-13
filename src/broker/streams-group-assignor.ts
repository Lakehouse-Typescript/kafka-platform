import type { KafkaStreamsGroupTaskIds, KafkaStreamsGroupTaskOffset } from '../protocol/streams-group.js';
import type { KafkaStreamsGroupTopologyDescriptionPlugin } from './group-coordinator-types.js';

export interface KafkaStreamsGroupAssignmentSettings {
  readonly streamsGroupAssignors: readonly KafkaStreamsGroupTaskAssignor[];
  readonly streamsGroupNumStandbyReplicas: number;
  readonly streamsGroupMaxStandbyReplicas: number;
  readonly streamsGroupRackAwareAssignmentTags: readonly string[];
}

export interface KafkaStreamsGroupSettingsToValidate extends KafkaStreamsGroupAssignmentSettings {
  readonly streamsGroupHeartbeatIntervalMs: number;
  readonly streamsGroupSessionTimeoutMs: number;
  readonly streamsGroupMaxSize: number;
  readonly streamsGroupInternalTopicCreationTimeoutMs: number;
  readonly streamsGroupDefaultReplicationFactor: number;
  readonly streamsGroupTopologyDescriptionPlugin: KafkaStreamsGroupTopologyDescriptionPlugin | undefined;
}

export interface KafkaStreamsGroupAssignmentConfigs {
  readonly numStandbyReplicas: number;
  readonly rackAwareAssignmentTags: readonly string[];
}

export interface KafkaStreamsGroupMemberMetadata {
  readonly memberId: string;
  readonly instanceId: string | null;
  readonly rackId: string | null;
  readonly processId: string;
  readonly clientTags: readonly { readonly key: string; readonly value: string }[];
}

export interface KafkaStreamsGroupMemberAssignmentState {
  readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
  readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
  readonly taskOffsets: readonly KafkaStreamsGroupTaskOffset[];
  readonly taskEndOffsets: readonly KafkaStreamsGroupTaskOffset[];
}

export interface KafkaStreamsGroupSpec {
  memberIds(): readonly string[];
  memberMetadata(memberId: string): KafkaStreamsGroupMemberMetadata;
  memberAssignmentState(memberId: string): KafkaStreamsGroupMemberAssignmentState;
  configs(): KafkaStreamsGroupAssignmentConfigs;
}

export interface KafkaStreamsGroupTopologyDescriber {
  subtopologies(): readonly string[];
  maxNumInputPartitions(subtopologyId: string): number;
  isStateful(subtopologyId: string): boolean;
}

export interface KafkaStreamsGroupMemberAssignment {
  readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
  readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
}

export interface KafkaStreamsGroupAssignment {
  readonly members: ReadonlyMap<string, KafkaStreamsGroupMemberAssignment>;
}

/** Assigns Streams tasks for a broker-managed Streams group. */
export interface KafkaStreamsGroupTaskAssignor {
  readonly name: string;
  assign(
    groupSpec: KafkaStreamsGroupSpec,
    topologyDescriber: KafkaStreamsGroupTopologyDescriber,
  ): KafkaStreamsGroupAssignment;
}

const stickyTaskAssignorName = 'sticky';

export function createKafkaStreamsGroupAssignmentSettings(
  options: Partial<KafkaStreamsGroupAssignmentSettings>,
): KafkaStreamsGroupAssignmentSettings {
  return {
    streamsGroupAssignors: options.streamsGroupAssignors ?? [new KafkaStreamsStickyTaskAssignor()],
    streamsGroupNumStandbyReplicas: options.streamsGroupNumStandbyReplicas ?? 0,
    streamsGroupMaxStandbyReplicas: options.streamsGroupMaxStandbyReplicas ?? 2,
    streamsGroupRackAwareAssignmentTags: [...(options.streamsGroupRackAwareAssignmentTags ?? [])],
  };
}

export function hasInvalidKafkaStreamsGroupSettings(settings: KafkaStreamsGroupSettingsToValidate): boolean {
  const assignorNames = new Set<string>();
  const invalidAssignors = settings.streamsGroupAssignors.length === 0 ||
    settings.streamsGroupAssignors.some((assignor) => {
      if (!assignor || typeof assignor.name !== 'string' || assignor.name.trim().length === 0 ||
        typeof assignor.assign !== 'function' || assignorNames.has(assignor.name)) {
        return true;
      }
      assignorNames.add(assignor.name);
      return false;
    });
  const plugin = settings.streamsGroupTopologyDescriptionPlugin;
  const invalidPlugin = plugin !== undefined && (
    typeof plugin.setTopology !== 'function' ||
    typeof plugin.getTopology !== 'function' ||
    typeof plugin.deleteTopology !== 'function'
  );
  return !Number.isInteger(settings.streamsGroupHeartbeatIntervalMs) || settings.streamsGroupHeartbeatIntervalMs < 1 ||
    !Number.isInteger(settings.streamsGroupSessionTimeoutMs) || settings.streamsGroupSessionTimeoutMs < 1 ||
    !Number.isInteger(settings.streamsGroupMaxSize) || settings.streamsGroupMaxSize < 1 ||
    !Number.isInteger(settings.streamsGroupInternalTopicCreationTimeoutMs) ||
    settings.streamsGroupInternalTopicCreationTimeoutMs < 0 ||
    !Number.isInteger(settings.streamsGroupDefaultReplicationFactor) ||
    settings.streamsGroupDefaultReplicationFactor < 1 ||
    !Number.isInteger(settings.streamsGroupNumStandbyReplicas) || settings.streamsGroupNumStandbyReplicas < 0 ||
    !Number.isInteger(settings.streamsGroupMaxStandbyReplicas) || settings.streamsGroupMaxStandbyReplicas < 0 ||
    settings.streamsGroupNumStandbyReplicas > settings.streamsGroupMaxStandbyReplicas ||
    settings.streamsGroupRackAwareAssignmentTags.some((tag) => !tag || tag.trim() !== tag) ||
    new Set(settings.streamsGroupRackAwareAssignmentTags).size !== settings.streamsGroupRackAwareAssignmentTags.length ||
    invalidAssignors || invalidPlugin;
}

function compareStrings(left: string, right: string): number {
  if (left < right) {
    return -1;
  }
  return left > right ? 1 : 0;
}

function taskKey(subtopologyId: string, partition: number): string {
  return `${subtopologyId.length}:${subtopologyId}:${partition}`;
}

function taskIds(tasks: readonly KafkaStreamsGroupTaskIds[]): Iterable<string> {
  return tasks.flatMap(({ subtopologyId, partitions }) =>
    partitions.map((partition) => taskKey(subtopologyId, partition)));
}

type TaskAssignmentRole = 'activeTasks' | 'standbyTasks';

function currentTaskOwners(
  memberIds: readonly string[],
  memberStates: ReadonlyMap<string, KafkaStreamsGroupMemberAssignmentState>,
  role: TaskAssignmentRole,
): Map<string, string[]> {
  const ownersByTask = new Map<string, string[]>();
  for (const memberId of memberIds) {
    for (const key of taskIds(memberStates.get(memberId)?.[role] ?? [])) {
      const owners = ownersByTask.get(key) ?? [];
      owners.push(memberId);
      ownersByTask.set(key, owners);
    }
  }
  return ownersByTask;
}

function leastLoadedMember(memberIds: readonly string[], loads: ReadonlyMap<string, number>): string | undefined {
  let selected: string | undefined;
  for (const memberId of memberIds) {
    if (selected === undefined || (loads.get(memberId) ?? 0) < (loads.get(selected) ?? 0)) {
      selected = memberId;
    }
  }
  return selected;
}

function assignActiveTask(
  task: { readonly subtopologyId: string; readonly partition: number },
  memberId: string,
  processByMember: ReadonlyMap<string, string>,
  assignmentsByMember: ReadonlyMap<string, KafkaStreamsGroupTaskIds[]>,
  processLoads: Map<string, number>,
  memberLoads: Map<string, number>,
): void {
  const processId = processByMember.get(memberId);
  const assignments = assignmentsByMember.get(memberId);
  if (!processId || !assignments) {
    return;
  }
  assignments.push({ subtopologyId: task.subtopologyId, partitions: [task.partition] });
  processLoads.set(processId, (processLoads.get(processId) ?? 0) + 1);
  memberLoads.set(memberId, (memberLoads.get(memberId) ?? 0) + 1);
}

function assignStickyActiveTasks(
  tasks: readonly { readonly subtopologyId: string; readonly partition: number }[],
  currentOwners: ReadonlyMap<string, readonly string[]>,
  processMembers: ReadonlyMap<string, readonly string[]>,
  processByMember: ReadonlyMap<string, string>,
  assignmentsByMember: ReadonlyMap<string, KafkaStreamsGroupTaskIds[]>,
  processLoads: Map<string, number>,
  memberLoads: Map<string, number>,
): void {
  const maximumPerProcess = Math.ceil(tasks.length / processLoads.size);
  const retainedTasks = new Set<string>();
  for (const task of tasks) {
    const key = taskKey(task.subtopologyId, task.partition);
    const previousOwner = (currentOwners.get(key) ?? []).find((memberId) => {
      const processId = processByMember.get(memberId);
      return processId !== undefined && (processLoads.get(processId) ?? 0) < maximumPerProcess;
    });
    if (previousOwner === undefined) {
      continue;
    }
    assignActiveTask(task, previousOwner, processByMember, assignmentsByMember, processLoads, memberLoads);
    retainedTasks.add(key);
  }

  for (const task of tasks) {
    const key = taskKey(task.subtopologyId, task.partition);
    if (retainedTasks.has(key)) {
      continue;
    }
    const processId = leastLoadedMember([...processLoads.keys()], processLoads);
    if (processId === undefined) {
      continue;
    }
    const memberId = leastLoadedMember(processMembers.get(processId) ?? [], memberLoads);
    if (memberId !== undefined) {
      assignActiveTask(task, memberId, processByMember, assignmentsByMember, processLoads, memberLoads);
    }
  }
}

function offsetByMember(
  memberIds: readonly string[],
  memberStates: ReadonlyMap<string, KafkaStreamsGroupMemberAssignmentState>,
  field: 'taskOffsets' | 'taskEndOffsets',
): Map<string, Map<string, bigint>> {
  return new Map(memberIds.map((memberId) => [
    memberId,
    new Map((memberStates.get(memberId)?.[field] ?? []).map((offset) => [
      taskKey(offset.subtopologyId, offset.partition), offset.offset,
    ])),
  ]));
}

function clientTagValue(member: KafkaStreamsGroupMemberMetadata, tag: string): string | undefined {
  const plainTag = tag.startsWith('client.tag.') ? tag.slice('client.tag.'.length) : tag;
  return member.clientTags.find(({ key }) => key === tag || key === plainTag || key === `client.tag.${plainTag}`)?.value;
}

function rackTagConflicts(
  candidateId: string,
  ownerIds: ReadonlySet<string>,
  tags: readonly string[],
  metadataByMember: ReadonlyMap<string, KafkaStreamsGroupMemberMetadata>,
): number {
  let conflicts = 0;
  for (const tag of tags) {
    const candidate = metadataByMember.get(candidateId);
    const candidateValue = candidate ? clientTagValue(candidate, tag) : undefined;
    if (candidateValue === undefined) {
      continue;
    }
    for (const ownerId of ownerIds) {
      const owner = metadataByMember.get(ownerId);
      if (owner && clientTagValue(owner, tag) === candidateValue) {
        conflicts += 1;
        break;
      }
    }
  }
  return conflicts;
}

function assignedTaskOwners(
  assignmentsByMember: ReadonlyMap<string, KafkaStreamsGroupTaskIds[]>,
): Map<string, string> {
  const ownersByTask = new Map<string, string>();
  for (const [memberId, assignments] of assignmentsByMember) {
    for (const key of taskIds(assignments)) {
      ownersByTask.set(key, memberId);
    }
  }
  return ownersByTask;
}

function compareStandbyCandidates(
  left: string,
  right: string,
  taskKeyValue: string,
  previousOwners: ReadonlySet<string>,
  placementOwners: ReadonlySet<string>,
  rackTags: readonly string[],
  metadataByMember: ReadonlyMap<string, KafkaStreamsGroupMemberMetadata>,
  offsetsByMember: ReadonlyMap<string, ReadonlyMap<string, bigint>>,
  endOffsetsByMember: ReadonlyMap<string, ReadonlyMap<string, bigint>>,
  loads: ReadonlyMap<string, number>,
): number {
  const rackOrder = rackTagConflicts(left, placementOwners, rackTags, metadataByMember) -
    rackTagConflicts(right, placementOwners, rackTags, metadataByMember);
  if (rackOrder !== 0) {
    return rackOrder;
  }
  const previousOrder = Number(!previousOwners.has(left)) - Number(!previousOwners.has(right));
  if (previousOrder !== 0) {
    return previousOrder;
  }
  const leftEndOffset = endOffsetsByMember.get(left)?.get(taskKeyValue);
  const rightEndOffset = endOffsetsByMember.get(right)?.get(taskKeyValue);
  const leftOffset = offsetsByMember.get(left)?.get(taskKeyValue);
  const rightOffset = offsetsByMember.get(right)?.get(taskKeyValue);
  if (leftEndOffset !== undefined && rightEndOffset !== undefined && leftOffset !== undefined && rightOffset !== undefined) {
    const leftLag = leftEndOffset - leftOffset;
    const rightLag = rightEndOffset - rightOffset;
    if (leftLag !== rightLag) {
      return leftLag < rightLag ? -1 : 1;
    }
  } else if (leftOffset !== undefined || rightOffset !== undefined) {
    if (leftOffset === undefined) {
      return 1;
    }
    if (rightOffset === undefined) {
      return -1;
    }
    if (leftOffset !== rightOffset) {
      return leftOffset > rightOffset ? -1 : 1;
    }
  }
  return (loads.get(left) ?? 0) - (loads.get(right) ?? 0) || compareStrings(left, right);
}

function assignStickyStandbyTasks(
  tasks: readonly { readonly subtopologyId: string; readonly partition: number }[],
  activeOwners: ReadonlyMap<string, string>,
  topologyDescriber: KafkaStreamsGroupTopologyDescriber,
  configs: KafkaStreamsGroupAssignmentConfigs,
  memberIds: readonly string[],
  processIds: readonly string[],
  processByMember: ReadonlyMap<string, string>,
  metadataByMember: ReadonlyMap<string, KafkaStreamsGroupMemberMetadata>,
  currentOwners: ReadonlyMap<string, readonly string[]>,
  offsetsByMember: ReadonlyMap<string, ReadonlyMap<string, bigint>>,
  endOffsetsByMember: ReadonlyMap<string, ReadonlyMap<string, bigint>>,
  assignmentsByMember: ReadonlyMap<string, KafkaStreamsGroupTaskIds[]>,
  loads: Map<string, number>,
): void {
  const replicas = Math.min(configs.numStandbyReplicas, processIds.length - 1);
  if (replicas <= 0) {
    return;
  }
  for (const task of tasks) {
    if (!topologyDescriber.isStateful(task.subtopologyId)) {
      continue;
    }
    const key = taskKey(task.subtopologyId, task.partition);
    const activeOwnerId = activeOwners.get(key);
    const activeProcessId = activeOwnerId ? processByMember.get(activeOwnerId) : undefined;
    if (activeOwnerId === undefined || activeProcessId === undefined) {
      continue;
    }
    const candidates = memberIds.filter((memberId) => processByMember.get(memberId) !== activeProcessId);
    const selectedProcesses = new Set<string>();
    const placementOwners = new Set<string>([activeOwnerId]);
    const previousOwners = new Set(currentOwners.get(key) ?? []);
    for (let replica = 0; replica < replicas; replica += 1) {
      const candidateId = candidates.filter((memberId) => {
        const processId = processByMember.get(memberId);
        return processId !== undefined && !selectedProcesses.has(processId);
      }).sort((left, right) => compareStandbyCandidates(
        left,
        right,
        key,
        previousOwners,
        placementOwners,
        configs.rackAwareAssignmentTags,
        metadataByMember,
        offsetsByMember,
        endOffsetsByMember,
        loads,
      ))[0];
      if (candidateId === undefined) {
        break;
      }
      const processId = processByMember.get(candidateId);
      if (processId === undefined) {
        continue;
      }
      selectedProcesses.add(processId);
      placementOwners.add(candidateId);
      assignmentsByMember.get(candidateId)?.push({ subtopologyId: task.subtopologyId, partitions: [task.partition] });
      loads.set(candidateId, (loads.get(candidateId) ?? 0) + 1);
    }
  }
}

/** The Kafka-compatible built-in assignor name used by `group.streams.assignors`. */
export class KafkaStreamsStickyTaskAssignor implements KafkaStreamsGroupTaskAssignor {
  readonly name = stickyTaskAssignorName;

  assign(
    groupSpec: KafkaStreamsGroupSpec,
    topologyDescriber: KafkaStreamsGroupTopologyDescriber,
  ): KafkaStreamsGroupAssignment {
    const memberIds = [...groupSpec.memberIds()].sort(compareStrings);
    const activeTasksByMember = new Map(memberIds.map((memberId) => [memberId, [] as KafkaStreamsGroupTaskIds[]]));
    const standbyTasksByMember = new Map(memberIds.map((memberId) => [memberId, [] as KafkaStreamsGroupTaskIds[]]));
    if (memberIds.length === 0) {
      return { members: new Map() };
    }

    const metadataByMember = new Map(memberIds.map((memberId) => [memberId, groupSpec.memberMetadata(memberId)]));
    const memberAssignmentStates = new Map(memberIds.map((memberId) => [
      memberId,
      groupSpec.memberAssignmentState(memberId),
    ]));
    const processMembers = new Map<string, string[]>();
    for (const memberId of memberIds) {
      const processId = metadataByMember.get(memberId)?.processId || memberId;
      const process = processMembers.get(processId) ?? [];
      process.push(memberId);
      processMembers.set(processId, process);
    }
    const processes = [...processMembers.keys()].sort(compareStrings);
    const processByMember = new Map(memberIds.map((memberId) => [
      memberId,
      metadataByMember.get(memberId)?.processId || memberId,
    ]));
    const activeProcessLoads = new Map(processes.map((processId) => [processId, 0]));
    const activeMemberLoads = new Map(memberIds.map((memberId) => [memberId, 0]));
    const standbyMemberLoads = new Map(memberIds.map((memberId) => [memberId, 0]));
    const topologyIds = [...topologyDescriber.subtopologies()].sort(compareStrings);
    const activeTasks = topologyIds.flatMap((subtopologyId) => {
      const count = topologyDescriber.maxNumInputPartitions(subtopologyId);
      return Array.from({ length: count }, (_, partition) => ({ subtopologyId, partition }));
    }).sort((left, right) => left.partition - right.partition || compareStrings(left.subtopologyId, right.subtopologyId));
    const currentActiveTasks = currentTaskOwners(memberIds, memberAssignmentStates, 'activeTasks');
    const currentStandbyTasks = currentTaskOwners(memberIds, memberAssignmentStates, 'standbyTasks');
    assignStickyActiveTasks(
      activeTasks,
      currentActiveTasks,
      processMembers,
      processByMember,
      activeTasksByMember,
      activeProcessLoads,
      activeMemberLoads,
    );
    assignStickyStandbyTasks(
      activeTasks,
      assignedTaskOwners(activeTasksByMember),
      topologyDescriber,
      groupSpec.configs(),
      memberIds,
      processes,
      processByMember,
      metadataByMember,
      currentStandbyTasks,
      offsetByMember(memberIds, memberAssignmentStates, 'taskOffsets'),
      offsetByMember(memberIds, memberAssignmentStates, 'taskEndOffsets'),
      standbyTasksByMember,
      standbyMemberLoads,
    );

    return {
      members: new Map(memberIds.map((memberId) => [memberId, {
        activeTasks: compactTaskIds(activeTasksByMember.get(memberId) ?? []),
        standbyTasks: compactTaskIds(standbyTasksByMember.get(memberId) ?? []),
      }])),
    };
  }
}

function compactTaskIds(tasks: readonly KafkaStreamsGroupTaskIds[]): readonly KafkaStreamsGroupTaskIds[] {
  const partitionsBySubtopology = new Map<string, Set<number>>();
  for (const task of tasks) {
    const partitions = partitionsBySubtopology.get(task.subtopologyId) ?? new Set<number>();
    for (const partition of task.partitions) {
      partitions.add(partition);
    }
    partitionsBySubtopology.set(task.subtopologyId, partitions);
  }
  return [...partitionsBySubtopology]
    .sort(([left], [right]) => compareStrings(left, right))
    .map(([subtopologyId, partitions]) => ({
      subtopologyId,
      partitions: [...partitions].sort((left, right) => left - right),
    }));
}
