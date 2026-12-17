import { invalidGroupId, invalidRequest, unsupportedVersion } from '../protocol/error-codes.js';
import {
  compareKafkaStrings,
  compileConsumerGroupRegex,
} from './consumer-group-assignor.js';
import { computeGroupMetadataHash } from './group-metadata-hash.js';
import type {
  KafkaStreamsGroupHeartbeatRequest,
  KafkaStreamsGroupHeartbeatResponse,
  KafkaStreamsGroupEndpointPartitions,
  KafkaStreamsGroupKeyValue,
  KafkaStreamsGroupTaskIds,
  KafkaStreamsGroupTaskOffset,
  KafkaStreamsGroupStatus,
  KafkaStreamsGroupSubtopology,
  KafkaStreamsGroupTopology,
} from '../protocol/streams-group.js';
import type {
  KafkaStreamsGroupMemberMetadataRecord,
  KafkaStreamsGroupRecordKey,
  KafkaStreamsGroupRecordTaskIds,
  KafkaStreamsGroupRecordValue,
} from '../protocol/streams-group-record.js';
import type {
  KafkaStreamsGroupAssignment,
  KafkaStreamsGroupAssignmentConfigs,
  KafkaStreamsGroupSpec,
  KafkaStreamsGroupTaskAssignor,
  KafkaStreamsGroupTopologyDescriber,
} from './streams-group-assignor.js';
import type { KafkaLogManager } from '../storage/log-manager.js';

export type StreamsGroupMemberAssignment = Extract<
  KafkaStreamsGroupRecordValue,
  { readonly type: 'streams-group-current-assignment' }
>;
export type StreamsGroupTargetAssignment = Extract<
  KafkaStreamsGroupRecordValue,
  { readonly type: 'streams-group-target-assignment' }
>;

export interface StreamsGroupMemberState {
  metadata: KafkaStreamsGroupMemberMetadataRecord | null;
  currentAssignment: StreamsGroupMemberAssignment | null;
  taskOffsets: readonly KafkaStreamsGroupTaskOffset[];
  taskEndOffsets: readonly KafkaStreamsGroupTaskOffset[];
  heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
  lastHeartbeatAt: number;
}

export interface StreamsGroupState {
  readonly groupId: string;
  groupEpoch: number;
  metadataHash: bigint;
  validatedTopologyEpoch: number;
  lastAssignmentConfigs: readonly KafkaStreamsGroupKeyValue[] | null;
  storedDescriptionTopologyEpoch: number;
  failedDescriptionTopologyEpoch: number;
  assignmentEpoch: number;
  assignmentTimestamp: bigint;
  endpointInformationEpoch: number;
  shutdownRequestMemberId: string | undefined;
  topology: KafkaStreamsGroupTopology | null;
  readonly members: Map<string, StreamsGroupMemberState>;
  readonly targetAssignments: Map<string, StreamsGroupTargetAssignment>;
}

export interface StreamsGroupRecordWrite {
  readonly key: KafkaStreamsGroupRecordKey;
  readonly value: KafkaStreamsGroupRecordValue | null;
}

export function newStreamsGroupState(groupId: string): StreamsGroupState {
  return {
    groupId,
    groupEpoch: 0,
    metadataHash: 0n,
    validatedTopologyEpoch: -1,
    lastAssignmentConfigs: null,
    storedDescriptionTopologyEpoch: -1,
    failedDescriptionTopologyEpoch: -1,
    assignmentEpoch: 0,
    assignmentTimestamp: 0n,
    endpointInformationEpoch: 0,
    shutdownRequestMemberId: undefined,
    topology: null,
    members: new Map(),
    targetAssignments: new Map(),
  };
}

export function newStreamsGroupMemberState(): StreamsGroupMemberState {
  return {
    metadata: null,
    currentAssignment: null,
    taskOffsets: [],
    taskEndOffsets: [],
    heartbeatTimer: undefined,
    lastHeartbeatAt: 0,
  };
}

export function cloneStreamsGroupState(group: StreamsGroupState): StreamsGroupState {
  return {
    ...group,
    members: new Map([...group.members].map(([memberId, member]) => [memberId, {
      ...member,
      taskOffsets: [...member.taskOffsets],
      taskEndOffsets: [...member.taskEndOffsets],
    }])),
    targetAssignments: new Map([...group.targetAssignments].map(([memberId, assignment]) => [
      memberId,
      {
        ...assignment,
        activeTasks: assignment.activeTasks.map(cloneStreamsTaskIds),
        standbyTasks: assignment.standbyTasks.map(cloneStreamsTaskIds),
        warmupTasks: assignment.warmupTasks.map(cloneStreamsTaskIds),
      },
    ])),
    topology: group.topology ? cloneStreamsTopology(group.topology) : null,
  };
}

function cloneStreamsTopology(topology: KafkaStreamsGroupTopology): KafkaStreamsGroupTopology {
  return {
    epoch: topology.epoch,
    subtopologies: topology.subtopologies.map((subtopology) => ({
      ...subtopology,
      sourceTopics: [...subtopology.sourceTopics],
      sourceTopicRegex: [...subtopology.sourceTopicRegex],
      repartitionSinkTopics: [...subtopology.repartitionSinkTopics],
      stateChangelogTopics: subtopology.stateChangelogTopics.map((topic) => ({
        ...topic,
        topicConfigs: [...topic.topicConfigs],
      })),
      repartitionSourceTopics: subtopology.repartitionSourceTopics.map((topic) => ({
        ...topic,
        topicConfigs: [...topic.topicConfigs],
      })),
      copartitionGroups: subtopology.copartitionGroups.map((group) => ({
        sourceTopics: [...group.sourceTopics],
        sourceTopicRegex: [...group.sourceTopicRegex],
        repartitionSourceTopics: [...group.repartitionSourceTopics],
      })),
    })),
  };
}

function cloneStreamsTaskIds(tasks: KafkaStreamsGroupTaskIds): KafkaStreamsGroupTaskIds {
  return { subtopologyId: tasks.subtopologyId, partitions: [...tasks.partitions] };
}

export function streamsMemberMetadataEqual(
  left: KafkaStreamsGroupMemberMetadataRecord,
  right: KafkaStreamsGroupMemberMetadataRecord,
): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}

export function streamsTopologyEqual(
  left: KafkaStreamsGroupTopology | null | undefined,
  right: KafkaStreamsGroupTopology | null | undefined,
): boolean {
  return left === right || (left !== null && left !== undefined && right !== null && right !== undefined &&
    JSON.stringify(left) === JSON.stringify(right));
}

export function streamsTargetAssignmentsEqual(
  current: ReadonlyMap<string, StreamsGroupTargetAssignment>,
  next: ReadonlyMap<string, {
    readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
  }>,
): boolean {
  if (current.size !== next.size) {
    return false;
  }
  for (const [memberId, assignment] of next) {
    const existing = current.get(memberId);
    if (!existing || JSON.stringify({
      activeTasks: existing.activeTasks,
      standbyTasks: existing.standbyTasks,
      warmupTasks: existing.warmupTasks,
    }) !== JSON.stringify(assignment)) {
      return false;
    }
  }
  return true;
}

export function streamsCurrentAssignmentsEqual(
  left: StreamsGroupMemberAssignment | null | undefined,
  right: StreamsGroupMemberAssignment | null | undefined,
): boolean {
  if (!left || !right) {
    return left === right;
  }
  return JSON.stringify(left) === JSON.stringify(right);
}

type StreamsTaskPosition = { readonly subtopologyId: string; readonly partition: number };
type StreamsTaskEpochPosition = StreamsTaskPosition & { readonly assignmentEpoch: number };
type StreamsGroupTargetAssignmentData = {
  readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
  readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
  readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
};

function streamsTaskKey(subtopologyId: string, partition: number): string {
  return `${subtopologyId.length}:${subtopologyId}:${partition}`;
}

function flattenStreamsTasks(
  tasks: readonly KafkaStreamsGroupRecordTaskIds[],
  fallbackEpoch: number,
): Map<string, StreamsTaskEpochPosition> {
  const result = new Map<string, StreamsTaskEpochPosition>();
  for (const task of tasks) {
    for (const [index, partition] of task.partitions.entries()) {
      const assignmentEpoch = task.assignmentEpochs?.[index] ?? fallbackEpoch;
      result.set(streamsTaskKey(task.subtopologyId, partition), {
        subtopologyId: task.subtopologyId,
        partition,
        assignmentEpoch,
      });
    }
  }
  return result;
}

function flattenStreamsTargetTasks(tasks: readonly KafkaStreamsGroupTaskIds[]): Map<string, StreamsTaskPosition> {
  const result = new Map<string, StreamsTaskPosition>();
  for (const task of tasks) {
    for (const partition of task.partitions) {
      result.set(streamsTaskKey(task.subtopologyId, partition), {
        subtopologyId: task.subtopologyId,
        partition,
      });
    }
  }
  return result;
}

function groupStreamsTaskEpochs(tasks: ReadonlyMap<string, StreamsTaskEpochPosition>): KafkaStreamsGroupRecordTaskIds[] {
  const grouped = new Map<string, { partitions: number[]; epochs: number[] }>();
  for (const task of tasks.values()) {
    const group = grouped.get(task.subtopologyId) ?? { partitions: [], epochs: [] };
    group.partitions.push(task.partition);
    group.epochs.push(task.assignmentEpoch);
    grouped.set(task.subtopologyId, group);
  }
  return [...grouped]
    .sort(([left], [right]) => compareKafkaStrings(left, right))
    .map(([subtopologyId, group]) => {
      const ordered = group.partitions.map((partition, index) => ({ partition, epoch: group.epochs[index] ?? 0 }))
        .sort((left, right) => left.partition - right.partition);
      return {
        subtopologyId,
        partitions: ordered.map(({ partition }) => partition),
        assignmentEpochs: ordered.map(({ epoch }) => epoch),
      };
    });
}

function groupStreamsTasks(tasks: ReadonlyMap<string, StreamsTaskPosition>): KafkaStreamsGroupTaskIds[] {
  const grouped = new Map<string, number[]>();
  for (const task of tasks.values()) {
    const partitions = grouped.get(task.subtopologyId) ?? [];
    partitions.push(task.partition);
    grouped.set(task.subtopologyId, partitions);
  }
  return [...grouped]
    .sort(([left], [right]) => compareKafkaStrings(left, right))
    .map(([subtopologyId, partitions]) => ({
      subtopologyId,
      partitions: partitions.sort((left, right) => left - right),
    }));
}

export function emptyStreamsGroupTargetAssignment(): StreamsGroupTargetAssignmentData {
  return { activeTasks: [], standbyTasks: [], warmupTasks: [] };
}

export function streamsOwnedTasksFromHeartbeat(
  request: KafkaStreamsGroupHeartbeatRequest,
): ReadonlySet<string> | null {
  if (request.activeTasks === null || request.standbyTasks === null || request.warmupTasks === null) {
    return null;
  }
  const result = new Set<string>();
  const add = (role: string, tasks: readonly KafkaStreamsGroupTaskIds[]) => {
    for (const task of tasks) {
      for (const partition of task.partitions) {
        result.add(`${role}:${streamsTaskKey(task.subtopologyId, partition)}`);
      }
    }
  };
  add('active', request.activeTasks);
  add('standby', request.standbyTasks);
  add('warmup', request.warmupTasks);
  return result;
}

export function collectStreamsCurrentActiveTaskOwners(group: StreamsGroupState): ReadonlySet<string> {
  const owners = new Set<string>();
  for (const member of group.members.values()) {
    const assignment = member.currentAssignment;
    if (!assignment) {
      continue;
    }
    for (const tasks of [assignment.activeTasks, assignment.activeTasksPendingRevocation]) {
      for (const task of tasks) {
        for (const partition of task.partitions) {
          owners.add(streamsTaskKey(task.subtopologyId, partition));
        }
      }
    }
  }
  return owners;
}

export function reconcileStreamsCurrentAssignment(
  current: StreamsGroupMemberAssignment | null,
  target: StreamsGroupTargetAssignmentData,
  targetEpoch: number,
  activeTaskOwners: ReadonlySet<string>,
  ownedTasks: ReadonlySet<string> | null,
): StreamsGroupMemberAssignment | null {
  const currentEpoch = current?.memberEpoch ?? 0;
  const state = current?.state ?? 1;
  const decision = resolveStreamsReconcileEpoch(current, state, currentEpoch, targetEpoch, ownedTasks);
  if (decision.kind === 'return-null') {
    return null;
  }
  if (decision.kind === 'return-current') {
    return current;
  }
  const epochForReconcile = decision.epoch;
  const active = reconcileStreamsActiveTasks(current, target.activeTasks, targetEpoch, currentEpoch, activeTaskOwners);
  const standby = reconcileStreamsPassiveTasks(current?.standbyTasks ?? [], target.standbyTasks);
  const warmup = reconcileStreamsPassiveTasks(current?.warmupTasks ?? [], target.warmupTasks);
  const revocationUnacknowledged = streamsRevocationIsUnacknowledged(
    active.pendingRevocation,
    standby.pendingRevocation,
    warmup.pendingRevocation,
    ownedTasks,
  );
  const nextState = streamsAssignmentState(active.hasUnreleasedTasks, revocationUnacknowledged);
  const memberEpoch = revocationUnacknowledged ? epochForReconcile : targetEpoch;
  return {
    type: 'streams-group-current-assignment',
    memberEpoch,
    previousMemberEpoch: current?.memberEpoch ?? 0,
    state: nextState,
    activeTasks: groupStreamsTaskEpochs(new Map([...active.assigned, ...active.pendingAssignment])),
    standbyTasks: groupStreamsTasks(standby.assigned),
    warmupTasks: groupStreamsTasks(warmup.assigned),
    activeTasksPendingRevocation: groupStreamsTaskEpochs(active.pendingRevocation),
    standbyTasksPendingRevocation: groupStreamsTasks(standby.pendingRevocation),
    warmupTasksPendingRevocation: groupStreamsTasks(warmup.pendingRevocation),
  };
}

type StreamsReconcileDecision =
  | { readonly kind: 'return-null' }
  | { readonly kind: 'return-current' }
  | { readonly kind: 'reconcile'; readonly epoch: number };

function resolveStreamsReconcileEpoch(
  current: StreamsGroupMemberAssignment | null,
  state: number,
  currentEpoch: number,
  targetEpoch: number,
  ownedTasks: ReadonlySet<string> | null,
): StreamsReconcileDecision {
  if (state === 127 || (state !== 1 && state !== 2 && state !== 3)) {
    return { kind: 'return-null' };
  }
  if (state === 1 && currentEpoch === targetEpoch) {
    return { kind: 'return-current' };
  }
  if (state !== 2) {
    return { kind: 'reconcile', epoch: currentEpoch };
  }
  if (!current || ownedTasks === null || streamsRevocationHasOwnedTasks(current, ownedTasks)) {
    return { kind: 'return-current' };
  }
  return { kind: 'reconcile', epoch: currentEpoch + 1 };
}

interface StreamsActiveTaskReconciliation {
  readonly assigned: Map<string, StreamsTaskEpochPosition>;
  readonly pendingRevocation: Map<string, StreamsTaskEpochPosition>;
  readonly pendingAssignment: Map<string, StreamsTaskEpochPosition>;
  readonly hasUnreleasedTasks: boolean;
}

function reconcileStreamsActiveTasks(
  current: StreamsGroupMemberAssignment | null,
  targetTasks: readonly KafkaStreamsGroupTaskIds[],
  targetEpoch: number,
  currentEpoch: number,
  activeTaskOwners: ReadonlySet<string>,
): StreamsActiveTaskReconciliation {
  const currentTasks = flattenStreamsTasks(current?.activeTasks ?? [], currentEpoch);
  const target = flattenStreamsTargetTasks(targetTasks);
  const assigned = new Map<string, StreamsTaskEpochPosition>();
  const pendingRevocation = new Map<string, StreamsTaskEpochPosition>();
  const pendingAssignment = new Map<string, StreamsTaskEpochPosition>();
  for (const [key, task] of currentTasks) {
    (target.has(key) ? assigned : pendingRevocation).set(key, task);
  }
  let hasUnreleasedTasks = false;
  for (const [key, task] of target) {
    if (assigned.has(key)) {
      continue;
    }
    if (activeTaskOwners.has(key)) {
      hasUnreleasedTasks = true;
      continue;
    }
    pendingAssignment.set(key, { ...task, assignmentEpoch: targetEpoch });
  }
  return { assigned, pendingRevocation, pendingAssignment, hasUnreleasedTasks };
}

interface StreamsPassiveTaskReconciliation {
  readonly assigned: Map<string, StreamsTaskPosition>;
  readonly pendingRevocation: Map<string, StreamsTaskPosition>;
}

function reconcileStreamsPassiveTasks(
  currentTasks: readonly KafkaStreamsGroupRecordTaskIds[],
  targetTasks: readonly KafkaStreamsGroupTaskIds[],
): StreamsPassiveTaskReconciliation {
  const current = flattenStreamsTargetTasks(currentTasks);
  const target = flattenStreamsTargetTasks(targetTasks);
  const assigned = new Map<string, StreamsTaskPosition>();
  const pendingRevocation = new Map<string, StreamsTaskPosition>();
  for (const [key, task] of current) {
    (target.has(key) ? assigned : pendingRevocation).set(key, task);
  }
  for (const [key, task] of target) {
    if (!assigned.has(key)) {
      assigned.set(key, task);
    }
  }
  return { assigned, pendingRevocation };
}

function streamsRevocationIsUnacknowledged(
  active: ReadonlyMap<string, StreamsTaskEpochPosition>,
  standby: ReadonlyMap<string, StreamsTaskPosition>,
  warmup: ReadonlyMap<string, StreamsTaskPosition>,
  ownedTasks: ReadonlySet<string> | null,
): boolean {
  if (active.size + standby.size + warmup.size === 0) {
    return false;
  }
  if (ownedTasks === null) {
    return true;
  }
  return hasOwnedStreamsTasks('active', active, ownedTasks) ||
    hasOwnedStreamsTasks('standby', standby, ownedTasks) ||
    hasOwnedStreamsTasks('warmup', warmup, ownedTasks);
}

function hasOwnedStreamsTasks(
  role: 'active' | 'standby' | 'warmup',
  tasks: ReadonlyMap<string, unknown>,
  ownedTasks: ReadonlySet<string>,
): boolean {
  for (const key of tasks.keys()) {
    if (ownedTasks.has(`${role}:${key}`)) {
      return true;
    }
  }
  return false;
}

function streamsAssignmentState(hasUnreleasedTasks: boolean, revocationUnacknowledged: boolean): number {
  if (revocationUnacknowledged) {
    return 2;
  }
  return hasUnreleasedTasks ? 3 : 1;
}

function streamsRevocationHasOwnedTasks(
  current: StreamsGroupMemberAssignment,
  ownedTasks: ReadonlySet<string>,
): boolean {
  const check = (role: string, tasks: readonly KafkaStreamsGroupRecordTaskIds[]) => tasks.some((task) =>
    task.partitions.some((partition) => ownedTasks.has(`${role}:${streamsTaskKey(task.subtopologyId, partition)}`)));
  return check('active', current.activeTasksPendingRevocation) ||
    check('standby', current.standbyTasksPendingRevocation) ||
    check('warmup', current.warmupTasksPendingRevocation);
}

export function streamsOwnedTasksFitAssignment(
  request: KafkaStreamsGroupHeartbeatRequest,
  current: StreamsGroupMemberAssignment,
): boolean {
  if (request.activeTasks === null || request.standbyTasks === null || request.warmupTasks === null) {
    return false;
  }
  const contains = (
    owned: readonly KafkaStreamsGroupTaskIds[],
    assigned: readonly KafkaStreamsGroupRecordTaskIds[],
  ) => {
    const assignedTasks = flattenStreamsTasks(assigned, current.memberEpoch);
    return owned.every((task) => task.partitions.every((partition) =>
      assignedTasks.has(streamsTaskKey(task.subtopologyId, partition))));
  };
  return contains(request.activeTasks, current.activeTasks) &&
    contains(request.standbyTasks, current.standbyTasks) &&
    contains(request.warmupTasks, current.warmupTasks);
}

function cloneStreamsCurrentAssignment(
  assignment: StreamsGroupMemberAssignment,
): StreamsGroupMemberAssignment {
  const clone = (tasks: readonly KafkaStreamsGroupRecordTaskIds[]) => tasks.map((task) => ({
    subtopologyId: task.subtopologyId,
    partitions: [...task.partitions],
    ...(task.assignmentEpochs === undefined ? {} : {
      assignmentEpochs: task.assignmentEpochs === null ? null : [...task.assignmentEpochs],
    }),
  }));
  return {
    ...assignment,
    activeTasks: clone(assignment.activeTasks),
    standbyTasks: clone(assignment.standbyTasks),
    warmupTasks: clone(assignment.warmupTasks),
    activeTasksPendingRevocation: clone(assignment.activeTasksPendingRevocation),
    standbyTasksPendingRevocation: clone(assignment.standbyTasksPendingRevocation),
    warmupTasksPendingRevocation: clone(assignment.warmupTasksPendingRevocation),
  };
}

export function resetStreamsStaticMemberAssignment(
  assignment: StreamsGroupMemberAssignment,
): StreamsGroupMemberAssignment {
  return {
    ...cloneStreamsCurrentAssignment(assignment),
    memberEpoch: 0,
    previousMemberEpoch: 0,
    state: 1,
    activeTasks: resetStreamsAssignmentEpochs(assignment.activeTasks),
    activeTasksPendingRevocation: [],
    standbyTasksPendingRevocation: [],
    warmupTasksPendingRevocation: [],
  };
}

export function* targetAssignmentRecordWrites(
  groupId: string,
  assignments: ReadonlyMap<string, StreamsGroupTargetAssignmentData>,
): IterableIterator<StreamsGroupRecordWrite> {
  for (const [memberId, assignment] of assignments) {
    yield {
      key: { type: 'streams-group-target-assignment', groupId, memberId },
      value: { type: 'streams-group-target-assignment', ...assignment },
    };
  }
}

export function streamsGroupMetadataWrite(group: StreamsGroupState): StreamsGroupRecordWrite {
  return {
    key: { type: 'streams-group-metadata', groupId: group.groupId },
    value: {
      type: 'streams-group-metadata',
      groupEpoch: group.groupEpoch,
      metadataHash: group.metadataHash,
      validatedTopologyEpoch: group.validatedTopologyEpoch,
      lastAssignmentConfigs: group.lastAssignmentConfigs,
      storedDescriptionTopologyEpoch: group.storedDescriptionTopologyEpoch,
      failedDescriptionTopologyEpoch: group.failedDescriptionTopologyEpoch,
    },
  };
}

export function resetStreamsAssignmentEpochs(
  tasks: readonly KafkaStreamsGroupRecordTaskIds[],
): KafkaStreamsGroupRecordTaskIds[] {
  return tasks.map((task) => ({
    subtopologyId: task.subtopologyId,
    partitions: [...task.partitions],
    assignmentEpochs: task.partitions.map(() => 0),
  }));
}

export function streamsHeartbeatError(
  errorCode: number,
  memberId = '',
  memberEpoch = 0,
): KafkaStreamsGroupHeartbeatResponse {
  return {
    throttleTimeMs: 0,
    errorCode,
    errorMessage: null,
    memberId,
    memberEpoch,
    heartbeatIntervalMs: 0,
    acceptableRecoveryLagLegacy: 10,
    taskOffsetIntervalMs: 0,
    acceptableRecoveryLag: 10n,
    status: [],
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    topologyDescriptionRequired: false,
    endpointInformationEpoch: 0,
    partitionsByUserEndpoint: null,
  };
}

export function streamsHeartbeatSuccess(
  memberId: string,
  assignment: StreamsGroupMemberAssignment | null,
  heartbeatIntervalMs: number,
  apiVersion: number,
  includeAssignment: boolean,
  memberEpochOverride?: number,
  status: readonly KafkaStreamsGroupStatus[] = [],
  endpointInformationEpoch = 0,
  partitionsByUserEndpoint: readonly KafkaStreamsGroupEndpointPartitions[] | null = null,
): KafkaStreamsGroupHeartbeatResponse {
  const toTasks = (tasks: readonly KafkaStreamsGroupRecordTaskIds[]) => tasks.map(({ subtopologyId, partitions }) => ({
    subtopologyId,
    partitions: [...partitions],
  }));
  return {
    throttleTimeMs: 0,
    errorCode: 0,
    errorMessage: null,
    memberId,
    memberEpoch: memberEpochOverride ?? assignment?.memberEpoch ?? -1,
    heartbeatIntervalMs,
    ...(apiVersion === 0 ? { acceptableRecoveryLagLegacy: 10 } : { acceptableRecoveryLag: 10n }),
    taskOffsetIntervalMs: heartbeatIntervalMs > 0 ? 1_000 : 0,
    status: [...status],
    activeTasks: includeAssignment && assignment ? toTasks(assignment.activeTasks) : null,
    standbyTasks: includeAssignment && assignment ? toTasks(assignment.standbyTasks) : null,
    warmupTasks: includeAssignment && assignment ? toTasks(assignment.warmupTasks) : null,
    ...(apiVersion >= 1 ? { topologyDescriptionRequired: false } : {}),
    endpointInformationEpoch,
    partitionsByUserEndpoint,
  };
}

export function streamsGroupEndpointPartitions(
  group: StreamsGroupState,
  logManager: Pick<KafkaLogManager, 'listTopics' | 'getTopicPartitionMetadata'>,
): readonly KafkaStreamsGroupEndpointPartitions[] {
  interface EndpointAssignments {
    readonly userEndpoint: { readonly host: string; readonly port: number };
    readonly active: Map<string, Set<number>>;
    readonly standby: Map<string, Set<number>>;
  }

  const endpoints = new Map<string, EndpointAssignments>();
  const topicNames = logManager.listTopics().map(({ name }) => name);
  const sourceTopicsBySubtopology = new Map<string, readonly string[]>();
  for (const subtopology of group.topology?.subtopologies ?? []) {
    sourceTopicsBySubtopology.set(
      subtopology.subtopologyId,
      streamsGroupSubtopologySourceTopics(subtopology, topicNames),
    );
  }

  const partitionCounts = new Map<string, number>();
  const partitionCountForTopic = (topicName: string): number => {
    const cached = partitionCounts.get(topicName);
    if (cached !== undefined) {
      return cached;
    }
    const count = logManager.getTopicPartitionMetadata(topicName).length;
    partitionCounts.set(topicName, count);
    return count;
  };

  for (const member of group.members.values()) {
    const userEndpoint = member.metadata?.userEndpoint;
    if (userEndpoint === null || userEndpoint === undefined) {
      continue;
    }
    const endpointKey = `${userEndpoint.host}\u0000${userEndpoint.port}`;
    let assignments = endpoints.get(endpointKey);
    if (assignments === undefined) {
      assignments = {
        userEndpoint: { ...userEndpoint },
        active: new Map(),
        standby: new Map(),
      };
      endpoints.set(endpointKey, assignments);
    }
    const currentAssignment = member.currentAssignment;
    if (currentAssignment === null) {
      continue;
    }
    const addTasks = (
      tasks: readonly KafkaStreamsGroupRecordTaskIds[],
      target: Map<string, Set<number>>,
    ): void => {
      for (const task of tasks) {
        const sourceTopics = sourceTopicsBySubtopology.get(task.subtopologyId) ?? [];
        for (const partition of task.partitions) {
          for (const topicName of sourceTopics) {
            if (partition >= partitionCountForTopic(topicName)) {
              continue;
            }
            const partitions = target.get(topicName) ?? new Set<number>();
            partitions.add(partition);
            target.set(topicName, partitions);
          }
        }
      }
    };
    addTasks(currentAssignment.activeTasks, assignments.active);
    addTasks(currentAssignment.standbyTasks, assignments.standby);
    addTasks(currentAssignment.warmupTasks, assignments.standby);
  }

  const toTopicPartitions = (partitionsByTopic: ReadonlyMap<string, ReadonlySet<number>>) =>
    [...partitionsByTopic.entries()]
      .sort(([left], [right]) => compareKafkaStrings(left, right))
      .map(([topic, partitions]) => ({
        topic,
        partitions: [...partitions].sort((left, right) => left - right),
      }));

  return [...endpoints.values()]
    .sort((left, right) => compareKafkaStrings(left.userEndpoint.host, right.userEndpoint.host) ||
      left.userEndpoint.port - right.userEndpoint.port)
    .map(({ userEndpoint, active, standby }) => ({
      userEndpoint,
      activePartitions: toTopicPartitions(active),
      standbyPartitions: toTopicPartitions(standby),
    }));
}

function streamsGroupSubtopologySourceTopics(
  subtopology: KafkaStreamsGroupSubtopology,
  topicNames: readonly string[],
): readonly string[] {
  const sourceTopics = new Set(subtopology.sourceTopics);
  for (const pattern of subtopology.sourceTopicRegex) {
    const regex = compileConsumerGroupRegex(pattern);
    if (regex === null) {
      continue;
    }
    for (const topicName of topicNames) {
      if (regex.matches(topicName)) {
        sourceTopics.add(topicName);
      }
    }
  }
  for (const topic of subtopology.repartitionSourceTopics) {
    sourceTopics.add(topic.name);
  }
  return [...sourceTopics].sort(compareKafkaStrings);
}

export function streamsGroupHeartbeatUserEndpoint(
  request: KafkaStreamsGroupHeartbeatRequest,
  priorMetadata: KafkaStreamsGroupMemberMetadataRecord | null | undefined,
): KafkaStreamsGroupMemberMetadataRecord['userEndpoint'] {
  if (request.memberEpoch === 0) {
    return request.userEndpoint === null ? null : { ...request.userEndpoint };
  }
  if (request.userEndpoint !== null) {
    return { ...request.userEndpoint };
  }
  return priorMetadata?.userEndpoint ? { ...priorMetadata.userEndpoint } : null;
}

export function streamsGroupHeartbeatEndpointInformation(
  request: KafkaStreamsGroupHeartbeatRequest,
  group: StreamsGroupState | undefined,
  logManager: Pick<KafkaLogManager, 'listTopics' | 'getTopicPartitionMetadata'>,
): {
  readonly endpointInformationEpoch: number;
  readonly partitionsByUserEndpoint: readonly KafkaStreamsGroupEndpointPartitions[] | null;
} {
  const endpointInformationEpoch = group?.endpointInformationEpoch ?? 0;
  return {
    endpointInformationEpoch,
    partitionsByUserEndpoint: group !== undefined &&
      request.endpointInformationEpoch !== endpointInformationEpoch
      ? streamsGroupEndpointPartitions(group, logManager)
      : null,
  };
}

export function validateStreamsGroupHeartbeatRequest(
  apiVersion: number,
  request: KafkaStreamsGroupHeartbeatRequest,
): number {
  if (!isSupportedStreamsHeartbeatVersion(apiVersion)) {
    return unsupportedVersion;
  }
  if (!request.groupId || !request.memberId) {
    return invalidGroupId;
  }
  if (!hasValidStreamsHeartbeatFields(request) || !hasConsistentOwnedTasks(request) ||
    !hasValidStreamsHeartbeatOffsets(request)) {
    return invalidRequest;
  }
  return 0;
}

function isSupportedStreamsHeartbeatVersion(apiVersion: number): boolean {
  return Number.isInteger(apiVersion) && apiVersion >= 0 && apiVersion <= 1;
}

function hasValidStreamsHeartbeatFields(request: KafkaStreamsGroupHeartbeatRequest): boolean {
  if (request.memberEpoch < -2 || request.endpointInformationEpoch < -1 || request.instanceId === '' ||
    request.rackId === '' || request.rebalanceTimeoutMs < -1) {
    return false;
  }
  if (request.userEndpoint !== null && (!request.userEndpoint.host ||
    request.userEndpoint.host.trim() !== request.userEndpoint.host ||
    !Number.isInteger(request.userEndpoint.port) || request.userEndpoint.port < 1 ||
    request.userEndpoint.port > 65_535)) {
    return false;
  }
  if (request.memberEpoch === -2 && request.instanceId === null) {
    return false;
  }
  return request.memberEpoch !== 0 || hasValidInitialStreamsHeartbeat(request);
}

function hasValidInitialStreamsHeartbeat(request: KafkaStreamsGroupHeartbeatRequest): boolean {
  return request.topology !== null && request.topology !== undefined && request.rebalanceTimeoutMs > 0 &&
    (request.activeTasks?.length ?? 0) === 0 && (request.standbyTasks?.length ?? 0) === 0 &&
    (request.warmupTasks?.length ?? 0) === 0;
}

function hasConsistentOwnedTasks(request: KafkaStreamsGroupHeartbeatRequest): boolean {
  const ownedTasks = [request.activeTasks, request.standbyTasks, request.warmupTasks];
  const hasTasks = ownedTasks.some((tasks) => tasks !== null);
  const hasMissingTasks = ownedTasks.some((tasks) => tasks === null);
  return !hasTasks || !hasMissingTasks;
}

function hasValidStreamsHeartbeatOffsets(request: KafkaStreamsGroupHeartbeatRequest): boolean {
  return !request.taskOffsets?.some(({ subtopologyId, partition }) => !subtopologyId || partition < 0) &&
    !request.taskEndOffsets?.some(({ subtopologyId, partition }) => !subtopologyId || partition < 0);
}

export function validateStreamsGroupTopology(topology: KafkaStreamsGroupTopology): number {
  if (!Number.isInteger(topology.epoch) || topology.epoch < 0 ||
    topology.subtopologies.length === 0 ||
    new Set(topology.subtopologies.map(({ subtopologyId }) => subtopologyId)).size !== topology.subtopologies.length ||
    topology.subtopologies.some((subtopology) => !subtopology.subtopologyId ||
      subtopology.sourceTopics.some((topic) => !topic) || subtopology.sourceTopicRegex.some((pattern) =>
        !pattern || !compileConsumerGroupRegex(pattern)) ||
      subtopology.repartitionSinkTopics.some((topic) => !topic) ||
      subtopology.stateChangelogTopics.some((topic) => topic.partitions !== 0) ||
      [...subtopology.stateChangelogTopics, ...subtopology.repartitionSourceTopics].some((topic) =>
        !topic.name || !Number.isInteger(topic.partitions) || topic.partitions < 0 ||
        topic.replicationFactor < 0 || topic.topicConfigs.some(({ key }) => !key)))) {
    return invalidRequest;
  }
  return 0;
}

export function computeStreamsGroupTargetAssignments(
  group: StreamsGroupState,
  logManager: KafkaLogManager,
  assignor: KafkaStreamsGroupTaskAssignor,
  assignmentConfigs: KafkaStreamsGroupAssignmentConfigs,
  lastAssignmentConfigs: readonly KafkaStreamsGroupKeyValue[],
): {
  readonly assignments: Map<string, {
    readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
  }>;
  readonly validatedTopologyEpoch: number;
  readonly metadataHash: bigint;
  readonly assignorName: string;
  readonly lastAssignmentConfigs: readonly KafkaStreamsGroupKeyValue[];
} {
  const members = [...group.members.entries()]
    .filter(([, member]) => member.metadata !== null)
    .map(([memberId]) => memberId)
    .sort(compareKafkaStrings);
  const topology = group.topology;
  let ready = topology !== null;
  const metadataHash = computeGroupMetadataHash(topology?.subtopologies.flatMap((subtopology) => [
    ...subtopology.sourceTopics,
    ...subtopology.repartitionSourceTopics.map(({ name }) => name),
    ...subtopology.stateChangelogTopics.map(({ name }) => name),
  ]) ?? [], logManager);
  if (topology) {
    const topicNames = logManager.listTopics().map(({ name }) => name);
    ready = streamsInternalTopicsReady(topology, logManager);
    if (ready && members.length > 0) {
      const taskMetadata = describeStreamsGroupTasks(topology, topicNames, logManager);
      ready = taskMetadata !== null;
      if (taskMetadata) {
        const topologyDescriber = createStreamsGroupTopologyDescriber(taskMetadata);
        const memberIds = members;
        const groupSpec = createStreamsGroupSpec(group, memberIds, assignmentConfigs);
        const assignment = assignor.assign(groupSpec, topologyDescriber);
        validateStreamsGroupTaskAssignment(assignment, memberIds, taskMetadata, groupSpec);
        return {
          assignments: new Map(memberIds.map((memberId) => {
            const memberAssignment = assignment.members.get(memberId);
            if (!memberAssignment) {
              throw new Error(`Streams task assignor '${assignor.name}' omitted member '${memberId}'`);
            }
            return [memberId, {
              activeTasks: memberAssignment.activeTasks.map(cloneStreamsTaskIds),
              standbyTasks: memberAssignment.standbyTasks.map(cloneStreamsTaskIds),
              warmupTasks: [],
            }];
          })),
          validatedTopologyEpoch: topology.epoch,
          metadataHash,
          assignorName: assignor.name,
          lastAssignmentConfigs: lastAssignmentConfigs.map(({ key, value }) => ({ key, value })),
        };
      }
    }
  }
  const assignments = new Map<string, {
    readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
    readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
  }>();
  for (const memberId of members) {
    assignments.set(memberId, {
      activeTasks: [],
      standbyTasks: [],
      warmupTasks: [],
    });
  }
  return {
    assignments,
    validatedTopologyEpoch: ready && topology ? topology.epoch : -1,
    metadataHash,
    assignorName: assignor.name,
    lastAssignmentConfigs: lastAssignmentConfigs.map(({ key, value }) => ({ key, value })),
  };
}

interface StreamsGroupTaskMetadata {
  readonly subtopologyId: string;
  readonly partitionCount: number;
  readonly stateful: boolean;
}

function streamsInternalTopicsReady(
  topology: KafkaStreamsGroupTopology,
  logManager: KafkaLogManager,
): boolean {
  let ready = true;
  const internalTopics = topology.subtopologies.flatMap((subtopology) => [
    ...subtopology.stateChangelogTopics,
    ...subtopology.repartitionSourceTopics,
  ]);
  for (const topic of internalTopics) {
    if (logManager.getTopicPartitionMetadata(topic.name).length === 0) {
      ready = false;
    }
  }
  return ready;
}

function describeStreamsGroupTasks(
  topology: KafkaStreamsGroupTopology,
  topicNames: readonly string[],
  logManager: KafkaLogManager,
): readonly StreamsGroupTaskMetadata[] | null {
  const taskMetadata: StreamsGroupTaskMetadata[] = [];
  for (const subtopology of topology.subtopologies) {
    const sourceNames = new Set(subtopology.sourceTopics);
    let ready = true;
    for (const pattern of subtopology.sourceTopicRegex) {
      const regex = compileConsumerGroupRegex(pattern);
      if (!regex) {
        ready = false;
        break;
      }
      for (const topicName of topicNames) {
        if (regex.matches(topicName)) {
          sourceNames.add(topicName);
        }
      }
    }
    for (const topic of subtopology.repartitionSourceTopics) {
      sourceNames.add(topic.name);
    }
    let taskCount = 0;
    for (const topicName of sourceNames) {
      const count = logManager.getTopicPartitionMetadata(topicName).length;
      if (count === 0) {
        ready = false;
      }
      taskCount = Math.max(taskCount, count);
    }
    if (!ready) {
      return null;
    }
    taskMetadata.push({
      subtopologyId: subtopology.subtopologyId,
      partitionCount: taskCount,
      stateful: subtopology.stateChangelogTopics.length > 0,
    });
  }
  return taskMetadata;
}

function createStreamsGroupTopologyDescriber(
  metadata: readonly StreamsGroupTaskMetadata[],
): KafkaStreamsGroupTopologyDescriber {
  const subtopologies = new Map(metadata.map((entry) => [entry.subtopologyId, entry]));
  return {
    subtopologies: () => [...subtopologies.keys()].sort(compareKafkaStrings),
    maxNumInputPartitions: (subtopologyId) => subtopologies.get(subtopologyId)?.partitionCount ?? 0,
    isStateful: (subtopologyId) => subtopologies.get(subtopologyId)?.stateful ?? false,
  };
}

function createStreamsGroupSpec(
  group: StreamsGroupState,
  members: readonly string[],
  configs: KafkaStreamsGroupAssignmentConfigs,
): KafkaStreamsGroupSpec {
  const memberIds = new Set(members);
  return {
    memberIds: () => [...members],
    memberMetadata: (memberId) => {
      const metadata = group.members.get(memberId)?.metadata;
      if (!memberIds.has(memberId) || !metadata) {
        throw new Error(`Unknown Streams group member '${memberId}'`);
      }
      return {
        memberId,
        instanceId: metadata.instanceId,
        rackId: metadata.rackId,
        processId: metadata.processId,
        clientTags: metadata.clientTags.map(({ key, value }) => ({ key, value })),
      };
    },
    memberAssignmentState: (memberId) => {
      const member = group.members.get(memberId);
      if (!memberIds.has(memberId) || !member?.metadata) {
        throw new Error(`Unknown Streams group member '${memberId}'`);
      }
      const targetAssignment = group.targetAssignments.get(memberId);
      const currentAssignment = member.currentAssignment;
      const activeTasks = targetAssignment?.activeTasks ?? currentAssignment?.activeTasks ?? [];
      const standbyTasks = targetAssignment?.standbyTasks ?? currentAssignment?.standbyTasks ?? [];
      return {
        activeTasks: activeTasks.map(({ subtopologyId, partitions }) => ({ subtopologyId, partitions: [...partitions] })),
        standbyTasks: standbyTasks.map(({ subtopologyId, partitions }) => ({ subtopologyId, partitions: [...partitions] })),
        taskOffsets: member.taskOffsets.map((offset) => ({ ...offset })),
        taskEndOffsets: member.taskEndOffsets.map((offset) => ({ ...offset })),
      };
    },
    configs: () => ({
      numStandbyReplicas: configs.numStandbyReplicas,
      rackAwareAssignmentTags: [...configs.rackAwareAssignmentTags],
    }),
  };
}

function recordActiveTaskOwners(
  tasks: readonly KafkaStreamsGroupTaskIds[],
  memberId: string,
  metadataBySubtopology: ReadonlyMap<string, StreamsGroupTaskMetadata>,
  ownersByTask: Map<string, string>,
): void {
  for (const task of tasks) {
    validateStreamsAssignedTask(task, metadataBySubtopology);
    for (const partition of task.partitions) {
      const key = streamsAssignedTaskKey(task.subtopologyId, partition);
      if (ownersByTask.has(key)) {
        throw new Error(`Streams task assignor assigned active task '${key}' more than once`);
      }
      ownersByTask.set(key, memberId);
    }
  }
}

function recordStandbyTaskOwners(
  tasks: readonly KafkaStreamsGroupTaskIds[],
  memberId: string,
  metadataBySubtopology: ReadonlyMap<string, StreamsGroupTaskMetadata>,
  ownersByTask: Map<string, Set<string>>,
): void {
  for (const task of tasks) {
    const metadata = validateStreamsAssignedTask(task, metadataBySubtopology);
    if (!metadata.stateful) {
      throw new Error(`Streams task assignor assigned a stateless task as standby in '${task.subtopologyId}'`);
    }
    for (const partition of task.partitions) {
      const key = streamsAssignedTaskKey(task.subtopologyId, partition);
      const owners = ownersByTask.get(key) ?? new Set<string>();
      if (owners.has(memberId)) {
        throw new Error(`Streams task assignor assigned standby task '${key}' more than once to member '${memberId}'`);
      }
      owners.add(memberId);
      ownersByTask.set(key, owners);
    }
  }
}

function validateStreamsStandbyTaskOwners(
  taskKey: string,
  activeOwner: string,
  standbyOwners: ReadonlySet<string>,
  maxReplicas: number,
  groupSpec: KafkaStreamsGroupSpec,
): void {
  if (standbyOwners.size > maxReplicas) {
    throw new Error(`Streams task assignor returned invalid standby replicas for task '${taskKey}'`);
  }
  const processes = new Set<string>([
    groupSpec.memberMetadata(activeOwner).processId || activeOwner,
  ]);
  for (const memberId of standbyOwners) {
    const processId = groupSpec.memberMetadata(memberId).processId || memberId;
    if (processes.has(processId)) {
      throw new Error(`Streams task assignor assigned task '${taskKey}' to multiple members in one process`);
    }
    processes.add(processId);
  }
}

function validateStreamsGroupTaskCoverage(
  members: readonly string[],
  assignedMembers: ReadonlySet<string>,
  taskMetadata: readonly StreamsGroupTaskMetadata[],
  activeTaskOwners: ReadonlyMap<string, string>,
  standbyTaskOwners: ReadonlyMap<string, ReadonlySet<string>>,
  maxStandbyReplicas: number,
  groupSpec: KafkaStreamsGroupSpec,
): void {
  for (const memberId of members) {
    if (!assignedMembers.has(memberId)) {
      throw new Error(`Streams task assignor omitted member '${memberId}'`);
    }
  }
  for (const metadata of taskMetadata) {
    for (let partition = 0; partition < metadata.partitionCount; partition += 1) {
      const key = streamsAssignedTaskKey(metadata.subtopologyId, partition);
      const activeOwner = activeTaskOwners.get(key);
      if (activeOwner === undefined) {
        throw new Error(`Streams task assignor omitted active task '${key}'`);
      }
      validateStreamsStandbyTaskOwners(
        key,
        activeOwner,
        standbyTaskOwners.get(key) ?? new Set(),
        maxStandbyReplicas,
        groupSpec,
      );
    }
  }
}

function validateStreamsGroupTaskAssignment(
  assignment: KafkaStreamsGroupAssignment,
  members: readonly string[],
  taskMetadata: readonly StreamsGroupTaskMetadata[],
  groupSpec: KafkaStreamsGroupSpec,
): void {
  if (!assignment || !isStreamsGroupAssignmentMap(assignment.members)) {
    throw new Error('Streams task assignor must return a member assignment map');
  }
  const memberIds = new Set(members);
  const metadataBySubtopology = new Map(taskMetadata.map((entry) => [entry.subtopologyId, entry]));
  const activeTaskOwners = new Map<string, string>();
  const standbyTaskOwners = new Map<string, Set<string>>();
  for (const [memberId, memberAssignment] of assignment.members) {
    if (!memberIds.has(memberId)) {
      throw new Error(`Streams task assignor returned unknown member '${memberId}'`);
    }
    if (!memberAssignment || !Array.isArray(memberAssignment.activeTasks) ||
      !Array.isArray(memberAssignment.standbyTasks)) {
      throw new Error(`Streams task assignor returned invalid assignments for member '${memberId}'`);
    }
    recordActiveTaskOwners(memberAssignment.activeTasks, memberId, metadataBySubtopology, activeTaskOwners);
    recordStandbyTaskOwners(memberAssignment.standbyTasks, memberId, metadataBySubtopology, standbyTaskOwners);
  }
  validateStreamsGroupTaskCoverage(
    members,
    new Set(assignment.members.keys()),
    taskMetadata,
    activeTaskOwners,
    standbyTaskOwners,
    groupSpec.configs().numStandbyReplicas,
    groupSpec,
  );
}

function isStreamsGroupAssignmentMap(
  value: unknown,
): value is ReadonlyMap<string, { readonly activeTasks: readonly KafkaStreamsGroupTaskIds[]; readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[] }> {
  return typeof value === 'object' && value !== null &&
    typeof Reflect.get(value, 'has') === 'function' &&
    typeof Reflect.get(value, Symbol.iterator) === 'function';
}

function validateStreamsAssignedTask(
  task: KafkaStreamsGroupTaskIds,
  metadataBySubtopology: ReadonlyMap<string, StreamsGroupTaskMetadata>,
): StreamsGroupTaskMetadata {
  const metadata = metadataBySubtopology.get(task?.subtopologyId);
  if (!metadata || !Array.isArray(task.partitions) || task.partitions.length === 0 ||
    task.partitions.some((partition) => !Number.isInteger(partition) || partition < 0 ||
      partition >= metadata.partitionCount) || new Set(task.partitions).size !== task.partitions.length) {
    throw new Error('Streams task assignor returned an unknown or invalid task');
  }
  return metadata;
}

function streamsAssignedTaskKey(subtopologyId: string, partition: number): string {
  return `${subtopologyId.length}:${subtopologyId}:${partition}`;
}
