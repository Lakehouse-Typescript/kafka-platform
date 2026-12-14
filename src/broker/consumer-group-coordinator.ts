
import {
  coordinatorNotAvailable,
  fencedInstanceId,
  groupIdNotFound,
  illegalGeneration,
  inconsistentGroupProtocol,
  invalidGroupId,
  invalidRequest,
  rebalanceInProgress,
  unknownMemberId,
} from '../protocol/error-codes.js';
import { compileConsumerGroupRegex, computeConsumerGroupTargetAssignments } from './consumer-group-assignor.js';
import type { RE2JS } from 're2js';
import {
  cloneConsumerGroupState,
  consumerGroupPartitionKey,
  consumerGroupTargetAssignmentWrites,
  consumerHeartbeatError,
  consumerHeartbeatSuccess,
  flattenConsumerGroupPartitions,
  resetConsumerGroupAssignmentEpochsToZero,
  replaceConsumerGroupTargetAssignments,
  selectConsumerGroupAssignor,
  validateConsumerGroupHeartbeatRequest,
} from './consumer-group-state.js';
import type {
  ConsumerGroup,
  JoinGroupResponse,
  SyncGroupResponse,
} from './classic-group-coordinator.js';
import type { ShareGroupState } from './share-group-state.js';
import type { StreamsGroupState } from './streams-group-state.js';
import type {
  KafkaConsumerGroupHeartbeatRequest,
  KafkaConsumerGroupHeartbeatResponse,
} from '../protocol/consumer-group.js';
import {
  encodeConsumerAssignment,
  decodeConsumerSubscriptionDetails,
  type KafkaHeartbeatRequest,
  type KafkaJoinGroupRequest,
  type KafkaLeaveGroupMember,
  type KafkaLeaveGroupResponse,
  type KafkaTopicPartitions,
  type KafkaSyncGroupRequest,
} from '../protocol/consumer.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import {
  decodeConsumerGroupClassicMemberMetadata,
  type KafkaConsumerGroupClassicProtocol,
} from '../protocol/consumer-group-record.js';
import type { KafkaConsumerGroupMigrationPolicy } from './consumer-group-migration.js';
import {
  computeConsumerGroupMetadataHash,
} from './group-metadata-hash.js';
import {
  convertConsumerGroupToClassicGroup,
  isConsumerGroupDowngradeEnabled,
} from './consumer-group-migration.js';
import type {
  ConsumerGroupMemberState,
  ConsumerGroupRecordWrite,
  ConsumerGroupState,
} from './consumer-group-state.js';
import {
  ConsumerGroupCoordinatorMutations,
} from './consumer-group-coordinator-mutations.js';
import type { ConsumerGroupMutationRuntime } from './consumer-group-coordinator-mutations.js';

const consumerGroupAssignmentRetryBaseMs = 1_000;
const consumerGroupAssignmentRetryMaxMs = 30_000;

interface ConsumerGroupMetadataHashCacheEntry {
  readonly groupEpoch: number;
  readonly topicMetadataRevision: bigint;
  readonly refreshedAtMs: number;
}

interface ClassicTimeout {
  timer: ReturnType<typeof setTimeout> | undefined;
  retryDelayMs: number;
}

interface PendingConsumerGroupAssignment {
  timer: ReturnType<typeof setTimeout> | undefined;
  retryDelayMs: number;
  running: boolean;
}

export interface KafkaConsumerGroupCoordinatorContext {
  readonly brokerNodeId: number;
  readonly memberIdSequence: { value: number };
  createClassicMemberId(): string;
  reserveClassicMemberId(groupId: string, sessionTimeoutMs: number): string;
  claimClassicMemberIdReservation(groupId: string, memberId: string): void;
  readonly groups: ReadonlyMap<string, ConsumerGroup>;
  readonly consumerGroups: Map<string, ConsumerGroupState>;
  readonly consumerGroupMigrationPolicy: KafkaConsumerGroupMigrationPolicy;
  readonly shareGroups: ReadonlyMap<string, ShareGroupState>;
  readonly streamsGroups: ReadonlyMap<string, StreamsGroupState>;
  readonly logManager: KafkaLogManager;
  readonly consumerAssignors: readonly ('uniform' | 'range')[];
  readonly consumerRackAwareAssignmentEnabled: boolean;
  readonly consumerHeartbeatIntervalMs: number;
  readonly consumerSessionTimeoutMs: number;
  readonly consumerMaxGroupSize: number;
  readonly classicGroupMaxSize: number;
  isClosed(): boolean;
  isCoordinatorAvailable(groupId: string): boolean;
  partitionFor(groupId: string): number;
  withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T>;
  refreshOffsetLogPartition(partition: number): Promise<void>;
  appendConsumerGroupRecords(
    partition: number,
    writes: readonly ConsumerGroupRecordWrite[],
    classicGroupTombstoneGroupIds?: readonly string[],
  ): Promise<boolean>;
  completeConsumerGroupDowngrade(
    partition: number,
    previous: ConsumerGroupState,
    classicGroup: ConsumerGroup,
    rebalance?: boolean,
  ): Promise<boolean>;
  runMemberExpiration(
    member: ConsumerGroupMemberState,
    heartbeatAt: number,
    isCurrentMember: () => boolean,
    expire: () => Promise<void>,
    retryDelayMs?: number,
  ): void;
  joinConsumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): Promise<KafkaConsumerGroupHeartbeatResponse>;
  updateConsumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): Promise<KafkaConsumerGroupHeartbeatResponse>;
  leaveConsumerGroupHeartbeat(
    groupId: string,
    memberId: string,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse>;
  leaveStaticConsumerGroupHeartbeat(
    groupId: string,
    memberId: string,
    instanceId: string | null,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse>;
  touchConsumerGroupMember(groupId: string, memberId: string, member: ConsumerGroupMemberState): void;
  expireConsumerGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void>;
}

export class KafkaConsumerGroupCoordinator {
  private readonly metadataHashCache = new WeakMap<ConsumerGroupState, ConsumerGroupMetadataHashCacheEntry>();
  private readonly resolvedRegexTopicNames = new Map<string, ReadonlySet<string>>();
  private readonly classicJoinTimeouts = new Map<string, Map<string, ClassicTimeout>>();
  private readonly classicSyncTimeouts = new Map<string, Map<string, ClassicTimeout>>();
  private readonly pendingAssignments = new Map<string, PendingConsumerGroupAssignment>();
  private readonly mutations: ConsumerGroupCoordinatorMutations;

  constructor(private readonly context: KafkaConsumerGroupCoordinatorContext) {
    const mutationRuntime: ConsumerGroupMutationRuntime = {
      context,
      groups: context.groups,
      consumerGroups: context.consumerGroups,
      logManager: context.logManager,
      consumerAssignors: context.consumerAssignors,
      consumerRackAwareAssignmentEnabled: context.consumerRackAwareAssignmentEnabled,
      consumerHeartbeatIntervalMs: context.consumerHeartbeatIntervalMs,
      consumerMaxGroupSize: context.consumerMaxGroupSize,
      classicGroupMaxSize: context.classicGroupMaxSize,
      metadataHashCache: this.metadataHashCache,
      resolvedRegexTopicNames: this.resolvedRegexTopicNames,
      classicJoinError: (errorCode, memberId) => this.classicJoinError(errorCode, memberId),
      classicMemberProtocols: (member) => this.classicMemberProtocols(member),
      resolveConsumerGroupRegexTopicNames: (group, isTopicAuthorized) =>
        this.resolveConsumerGroupRegexTopicNames(group, isTopicAuthorized),
      rememberResolvedRegexTopicNames: (groupId, topicNames) =>
        this.rememberResolvedRegexTopicNames(groupId, topicNames),
      appendConsumerGroupRecords: (partition, writes, tombstones) =>
        this.appendConsumerGroupRecords(partition, writes, tombstones),
      partitionFor: (groupId) => this.partitionFor(groupId),
      schedulePendingConsumerGroupAssignment: (groupId) => this.schedulePendingConsumerGroupAssignment(groupId),
      cancelClassicSyncTimeout: (groupId, memberId) => this.cancelClassicSyncTimeout(groupId, memberId),
      cancelClassicJoinTimeout: (groupId, memberId) => this.cancelClassicJoinTimeout(groupId, memberId),
      scheduleClassicSyncTimeout: (groupId, memberId, timeoutMs) =>
        this.scheduleClassicSyncTimeout(groupId, memberId, timeoutMs),
      hasInvalidConsumerGroupRegex: (group) => this.hasInvalidConsumerGroupRegex(group),
    };
    this.mutations = new ConsumerGroupCoordinatorMutations(mutationRuntime);
  }

  private get broker(): { readonly nodeId: number } { return { nodeId: this.context.brokerNodeId }; }
  private get memberIdSequence(): { value: number } { return this.context.memberIdSequence; }
  private get groups(): ReadonlyMap<string, ConsumerGroup> { return this.context.groups; }
  private get consumerGroups(): Map<string, ConsumerGroupState> { return this.context.consumerGroups; }
  private get logManager(): KafkaLogManager { return this.context.logManager; }
  private get consumerAssignors(): readonly ('uniform' | 'range')[] { return this.context.consumerAssignors; }
  private get consumerHeartbeatIntervalMs(): number { return this.context.consumerHeartbeatIntervalMs; }
  private get consumerSessionTimeoutMs(): number { return this.context.consumerSessionTimeoutMs; }
  private get consumerMaxGroupSize(): number { return this.context.consumerMaxGroupSize; }
  private get classicGroupMaxSize(): number { return this.context.classicGroupMaxSize; }
  private get closed(): boolean { return this.context.isClosed(); }
  private isCoordinatorAvailable(groupId: string): boolean { return this.context.isCoordinatorAvailable(groupId); }
  private partitionFor(groupId: string): number { return this.context.partitionFor(groupId); }

  private resolveConsumerGroupRegexTopicNames(
    group: ConsumerGroupState,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): ReadonlySet<string> | undefined {
    const patterns = [...group.members.values()]
      .map(({ metadata }) => metadata.subscribedTopicRegex)
      .filter((regex): regex is string => regex !== null);
    if (patterns.length === 0) {
      return undefined;
    }
    const expressions = patterns
      .map((regex) => compileConsumerGroupRegex(regex))
      .filter((expression): expression is RE2JS => expression !== null);
    if (expressions.length !== patterns.length) {
      return new Set<string>();
    }

    const topicNames = new Set<string>();
    for (const { name } of this.logManager.listTopics()) {
      if (expressions.some((expression) => expression.matches(name)) &&
        (!isTopicAuthorized || isTopicAuthorized(name))) {
        topicNames.add(name);
      }
    }
    return topicNames;
  }

  private regexTopicNamesForGroup(group: ConsumerGroupState): ReadonlySet<string> | undefined {
    if (![...group.members.values()].some(({ metadata }) => metadata.subscribedTopicRegex !== null)) {
      return undefined;
    }
    return this.resolvedRegexTopicNames.get(group.groupId) ?? new Set<string>();
  }

  private hasInvalidConsumerGroupRegex(group: ConsumerGroupState): boolean {
    return [...group.members.values()].some(({ metadata }) =>
      metadata.subscribedTopicRegex !== null && compileConsumerGroupRegex(metadata.subscribedTopicRegex) === null);
  }

  private rememberResolvedRegexTopicNames(groupId: string, topicNames: ReadonlySet<string> | undefined): void {
    if (topicNames === undefined) {
      this.resolvedRegexTopicNames.delete(groupId);
    } else {
      this.resolvedRegexTopicNames.set(groupId, topicNames);
    }
  }
  private withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T> {
    return this.context.withOffsetPartitionMutation(partition, operation);
  }
  private refreshOffsetLogPartition(partition: number): Promise<void> {
    return this.context.refreshOffsetLogPartition(partition);
  }
  private appendConsumerGroupRecords(
    partition: number,
    writes: readonly ConsumerGroupRecordWrite[],
    classicGroupTombstoneGroupIds?: readonly string[],
  ): Promise<boolean> {
    return this.context.appendConsumerGroupRecords(partition, writes, classicGroupTombstoneGroupIds).then((appended) => {
      if (appended) {
        for (const groupId of new Set(writes.map(({ key }) => key.groupId))) {
          const group = this.consumerGroups.get(groupId);
          if (!group || ![...group.members.values()].some(({ metadata }) =>
            metadata.subscribedTopicRegex !== null)) {
            this.resolvedRegexTopicNames.delete(groupId);
          }
          this.schedulePendingConsumerGroupAssignment(groupId);
        }
      }
      return appended;
    });
  }
  private runMemberExpiration(
    member: ConsumerGroupMemberState,
    heartbeatAt: number,
    isCurrentMember: () => boolean,
    expire: () => Promise<void>,
    retryDelayMs?: number,
  ): void {
    this.context.runMemberExpiration(member, heartbeatAt, isCurrentMember, expire, retryDelayMs);
  }

async consumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    if (request.groupId.length === 0) {
      return consumerHeartbeatError(invalidGroupId);
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    const validationError = validateConsumerGroupHeartbeatRequest(apiVersion, request);
    if (validationError !== 0) {
      return consumerHeartbeatError(validationError);
    }

    let memberId = request.memberId;
    if (memberId.length === 0 && apiVersion === 0) {
      do {
        memberId = `consumer-${this.broker.nodeId}-${this.memberIdSequence.value}`;
        this.memberIdSequence.value += 1;
      } while (this.consumerGroups.get(request.groupId)?.members.has(memberId));
    }
    if (memberId.length === 0) {
      return consumerHeartbeatError(invalidRequest);
    }
    const partition = this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(partition, async () => {
      await this.refreshOffsetLogPartition(partition);
      if (!this.isCoordinatorAvailable(request.groupId)) {
        return consumerHeartbeatError(coordinatorNotAvailable);
      }
      const classicGroup = this.groups.get(request.groupId);
      if (classicGroup && classicGroup.members.size > 0) {
        if (request.memberEpoch !== 0) {
          return consumerHeartbeatError(groupIdNotFound);
        }
      }
      if (this.context.shareGroups.has(request.groupId) || this.context.streamsGroups.has(request.groupId)) {
        return consumerHeartbeatError(groupIdNotFound);
      }
      if (request.memberEpoch === -2) {
        return this.context.leaveStaticConsumerGroupHeartbeat(
          request.groupId,
          memberId,
          request.instanceId,
          partition,
        );
      }
      if (request.memberEpoch === -1) {
        if (request.instanceId !== null) {
          const staticMember = [...(this.consumerGroups.get(request.groupId)?.members.values() ?? [])]
            .find((member) => member.metadata.instanceId === request.instanceId);
          if (!staticMember) {
            return consumerHeartbeatError(unknownMemberId);
          }
          if (staticMember.metadata.memberId !== memberId) {
            return consumerHeartbeatError(fencedInstanceId);
          }
          return this.context.leaveConsumerGroupHeartbeat(request.groupId, staticMember.metadata.memberId, partition);
        }
        return this.context.leaveConsumerGroupHeartbeat(request.groupId, memberId, partition);
      }
      if (request.memberEpoch === 0) {
        return this.context.joinConsumerGroupHeartbeat(
          apiVersion,
          { ...request, memberId },
          clientId,
          clientHost,
          partition,
          isTopicAuthorized,
        );
      }
      return this.context.updateConsumerGroupHeartbeat(
        apiVersion,
        { ...request, memberId },
        clientId,
        clientHost,
        partition,
        isTopicAuthorized,
      );
    });
  }

async joinClassicGroup(
  request: KafkaJoinGroupRequest & {
    readonly apiVersion?: number;
    readonly clientId?: string;
    readonly clientHost?: string;
  },
  signal?: AbortSignal,
  isTopicAuthorized?: (topicName: string) => boolean,
): Promise<JoinGroupResponse> {
  if (request.groupId.length === 0) {
    return this.classicJoinError(invalidGroupId, request.memberId);
  }
  if (!this.isCoordinatorAvailable(request.groupId)) {
    return this.classicJoinError(coordinatorNotAvailable, request.memberId);
  }
  const partition = this.partitionFor(request.groupId);
  return this.withOffsetPartitionMutation(partition, async () => {
    try {
      await this.refreshOffsetLogPartition(partition);
    } catch {
      return this.classicJoinError(coordinatorNotAvailable, request.memberId);
    }
    if (this.closed || !this.isCoordinatorAvailable(request.groupId) || signal?.aborted) {
      return this.classicJoinError(coordinatorNotAvailable, request.memberId);
    }
    return this.joinClassicGroupWithinPartitionMutation(request, signal, isTopicAuthorized);
  });
}

async joinClassicGroupWithinPartitionMutation(
    request: KafkaJoinGroupRequest & {
      readonly apiVersion?: number;
      readonly clientId?: string;
      readonly clientHost?: string;
    },
    signal?: AbortSignal,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): Promise<JoinGroupResponse> {
    return this.mutations.joinClassicGroupWithinPartitionMutation(request, signal, isTopicAuthorized);
  }

private classicJoinError(errorCode: number, memberId: string): JoinGroupResponse {
  return {
    throttleTimeMs: 0,
    errorCode,
    generationId: -1,
    protocolType: null,
    protocolName: null,
    leader: '',
    skipAssignment: false,
    memberId,
    members: [],
  };
}

heartbeatClassicGroup(request: KafkaHeartbeatRequest): number {
  if (request.groupId.length === 0) {
    return invalidGroupId;
  }
  if (!this.isCoordinatorAvailable(request.groupId)) {
    return coordinatorNotAvailable;
  }
  const group = this.consumerGroups.get(request.groupId);
  if (!group) {
    return unknownMemberId;
  }
  const instanceId = request.groupInstanceId ?? null;
  const member = instanceId === null
    ? group.members.get(request.memberId)
    : [...group.members.values()].find((candidate) => candidate.metadata.instanceId === instanceId);
  if (!member || member.metadata.classicMemberMetadata === null) {
    return unknownMemberId;
  }
  if (instanceId !== null && member.metadata.memberId !== request.memberId) {
    return fencedInstanceId;
  }
  if (!this.classicMemberProtocols(member)) {
    return unknownMemberId;
  }
  if (member.currentAssignment.memberEpoch !== request.generationId) {
    return illegalGeneration;
  }
  this.context.touchConsumerGroupMember(request.groupId, member.metadata.memberId, member);
  const needsRejoin = member.currentAssignment.memberEpoch < group.assignmentEpoch ||
    member.currentAssignment.state === 1 ||
    (member.currentAssignment.state === 2 && !this.waitingOnUnreleasedPartition(group, member));
  if (needsRejoin) {
    this.scheduleClassicJoinTimeoutIfAbsent(
      request.groupId,
      member.metadata.memberId,
      this.memberRebalanceTimeoutMs(member),
    );
  }
  return needsRejoin ? rebalanceInProgress : 0;
}

async syncClassicGroup(request: KafkaSyncGroupRequest, signal?: AbortSignal): Promise<SyncGroupResponse> {
  if (request.groupId.length === 0) {
    return this.classicSyncError(invalidGroupId);
  }
  if (!this.isCoordinatorAvailable(request.groupId)) {
    return this.classicSyncError(coordinatorNotAvailable);
  }
  if (signal?.aborted) {
    return this.classicSyncError(coordinatorNotAvailable);
  }
  const partition = this.partitionFor(request.groupId);
  return this.withOffsetPartitionMutation(partition, async () => {
    try {
      await this.refreshOffsetLogPartition(partition);
    } catch {
      return this.classicSyncError(coordinatorNotAvailable);
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return this.classicSyncError(coordinatorNotAvailable);
    }
    if (signal?.aborted) {
      return this.classicSyncError(coordinatorNotAvailable);
    }
    const group = this.consumerGroups.get(request.groupId);
    const member = group?.members.get(request.memberId);
    if (!group || !member) {
      return this.classicSyncError(unknownMemberId);
    }
    const instanceId = request.groupInstanceId ?? null;
    if (instanceId !== null && member.metadata.instanceId !== instanceId) {
      return this.classicSyncError(fencedInstanceId);
    }
    const memberProtocols = this.classicMemberProtocols(member);
    if (!memberProtocols) {
      return this.classicSyncError(unknownMemberId);
    }
    if (member.currentAssignment.memberEpoch !== request.generationId) {
      return this.classicSyncError(illegalGeneration);
    }
    const selectedProtocol = memberProtocols[0];
    if ((request.protocolType !== undefined && request.protocolType !== null && request.protocolType !== 'consumer') ||
      !selectedProtocol ||
      (request.protocolName !== undefined && request.protocolName !== null &&
        request.protocolName !== selectedProtocol.name)) {
      return this.classicSyncError(inconsistentGroupProtocol);
    }
    if (group.assignmentEpoch > member.currentAssignment.memberEpoch && member.currentAssignment.state !== 1) {
      this.scheduleClassicJoinTimeoutIfAbsent(
        request.groupId,
        member.metadata.memberId,
        this.memberRebalanceTimeoutMs(member),
      );
      return this.classicSyncError(rebalanceInProgress);
    }
    let assignmentVersion: number;
    try {
      assignmentVersion = decodeConsumerSubscriptionDetails(selectedProtocol.metadata).version;
    } catch {
      return this.classicSyncError(inconsistentGroupProtocol);
    }
    const topics: KafkaTopicPartitions[] = member.currentAssignment.assignedPartitions.flatMap((topic) => {
      const name = this.logManager.getTopicName(topic.topicId);
      return name === undefined ? [] : [{ topic: name, partitions: [...topic.partitions] }];
    });
    const assignment = encodeConsumerAssignment(assignmentVersion, topics);
    this.cancelClassicSyncTimeout(request.groupId, member.metadata.memberId);
    this.context.touchConsumerGroupMember(request.groupId, member.metadata.memberId, member);
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      protocolType: 'consumer',
      protocolName: selectedProtocol.name,
      assignment,
    };
  });
}

async leaveClassicGroup(request: {
  readonly groupId: string;
  readonly members: readonly KafkaLeaveGroupMember[];
}): Promise<KafkaLeaveGroupResponse> {
  if (request.groupId.length === 0) {
    return { errorCode: invalidGroupId, throttleTimeMs: 0, members: [] };
  }
  if (!this.isCoordinatorAvailable(request.groupId)) {
    return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members: [] };
  }
  const partition = this.partitionFor(request.groupId);
  return this.withOffsetPartitionMutation(partition, async () => {
    try {
      await this.refreshOffsetLogPartition(partition);
    } catch {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members: [] };
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members: [] };
    }
    const previous = this.consumerGroups.get(request.groupId);
    if (!previous) {
      return {
        errorCode: 0,
        throttleTimeMs: 0,
        members: request.members.map((identity) => ({
          memberId: identity.memberId,
          groupInstanceId: identity.groupInstanceId ?? null,
          errorCode: unknownMemberId,
        })),
      };
    }
    const memberResponses: KafkaLeaveGroupResponse['members'][number][] = [];
    const leavingMemberIds = new Set<string>();
    for (const identity of request.members) {
      const instanceId = identity.groupInstanceId ?? null;
      const member = instanceId === null
        ? previous.members.get(identity.memberId)
        : [...previous.members.values()].find((candidate) => candidate.metadata.instanceId === instanceId);
      let errorCode = 0;
      if (!member) {
        errorCode = unknownMemberId;
      } else if (instanceId !== null && identity.memberId.length > 0 && member.metadata.memberId !== identity.memberId) {
        errorCode = fencedInstanceId;
      } else {
        leavingMemberIds.add(member.metadata.memberId);
      }
      memberResponses.push({
        memberId: identity.memberId,
        groupInstanceId: instanceId,
        errorCode,
      });
    }
    if (leavingMemberIds.size === 0) {
      return { errorCode: 0, throttleTimeMs: 0, members: memberResponses };
    }

    if (isConsumerGroupDowngradeEnabled(this.context.consumerGroupMigrationPolicy)) {
      const downgrade = convertConsumerGroupToClassicGroup(
        previous,
        [...leavingMemberIds],
        this.logManager,
        this.classicGroupMaxSize,
      );
      if (downgrade) {
        if (!await this.context.completeConsumerGroupDowngrade(partition, previous, downgrade.group)) {
          return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members: memberResponses };
        }
        this.resolvedRegexTopicNames.delete(request.groupId);
        return { errorCode: 0, throttleTimeMs: 0, members: memberResponses };
      }
    }

    const writes = this.consumerGroupMemberRemovalWrites(previous, [...leavingMemberIds]);
    if (!await this.appendConsumerGroupRecords(partition, writes)) {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members: memberResponses };
    }
    this.schedulePendingConsumerGroupAssignment(request.groupId);
    for (const memberId of leavingMemberIds) {
      this.cancelClassicSyncTimeout(request.groupId, memberId);
      this.cancelClassicJoinTimeout(request.groupId, memberId);
    }
    return { errorCode: 0, throttleTimeMs: 0, members: memberResponses };
  });
}

private consumerGroupMemberRemovalWrites(
  previous: ConsumerGroupState,
  memberIds: readonly string[],
): ConsumerGroupRecordWrite[] {
  const next: ConsumerGroupState = {
    ...previous,
    members: new Map(previous.members),
    targetAssignments: new Map(previous.targetAssignments),
  };
  const writes: ConsumerGroupRecordWrite[] = [];
  for (const memberId of memberIds) {
    next.members.delete(memberId);
    next.targetAssignments.delete(memberId);
    writes.push(
      { key: { type: 'current-assignment', groupId: previous.groupId, memberId }, value: null },
      { key: { type: 'target-assignment', groupId: previous.groupId, memberId }, value: null },
      { key: { type: 'member-metadata', groupId: previous.groupId, memberId }, value: null },
    );
  }
  next.metadataHash = computeConsumerGroupMetadataHash(
    next,
    this.logManager,
    this.regexTopicNamesForGroup(next),
    this.context.consumerRackAwareAssignmentEnabled,
  );
  next.groupEpoch = Math.max(0, next.groupEpoch) + 1;
  const assignor = selectConsumerGroupAssignor(next, null, this.consumerAssignors);
  const assignments = assignor === null
    ? null
    : computeConsumerGroupTargetAssignments(
      next,
      this.logManager,
      assignor,
      this.regexTopicNamesForGroup(next),
      this.context.consumerRackAwareAssignmentEnabled,
    );
  if (assignments) {
    replaceConsumerGroupTargetAssignments(next, assignments);
    next.assignmentEpoch = next.groupEpoch;
    next.assignmentTimestamp = BigInt(Date.now());
  } else if (next.members.size === 0) {
    next.assignmentEpoch = next.groupEpoch;
    next.assignmentTimestamp = 0n;
  }
  writes.push({
    key: { type: 'group-metadata', groupId: previous.groupId },
    value: { type: 'group-metadata', groupEpoch: next.groupEpoch, metadataHash: next.metadataHash },
  });
  if (assignments) {
    writes.push(...consumerGroupTargetAssignmentWrites(previous, next));
  }
  if (next.assignmentEpoch === next.groupEpoch) {
    writes.push({
      key: { type: 'target-assignment-metadata', groupId: previous.groupId },
      value: {
        type: 'target-assignment-metadata',
        assignmentEpoch: next.assignmentEpoch,
        assignmentTimestamp: next.assignmentTimestamp,
      },
    });
  }
  return writes;
}

private classicMemberProtocols(member: ConsumerGroupMemberState): readonly KafkaConsumerGroupClassicProtocol[] | null {
  if (member.metadata.classicMemberMetadata === null) {
    return null;
  }
  try {
    return decodeConsumerGroupClassicMemberMetadata(member.metadata.classicMemberMetadata).supportedProtocols;
  } catch {
    return null;
  }
}

private waitingOnUnreleasedPartition(group: ConsumerGroupState, member: ConsumerGroupMemberState): boolean {
  const targetKeys = new Set(flattenConsumerGroupPartitions(group.targetAssignments.get(member.metadata.memberId) ?? [])
    .map(({ topicId, partition }) => consumerGroupPartitionKey(topicId, partition)));
  const assignedKeys = new Set(flattenConsumerGroupPartitions(member.currentAssignment.assignedPartitions)
    .map(({ topicId, partition }) => consumerGroupPartitionKey(topicId, partition)));
  for (const [memberId, otherMember] of group.members) {
    if (memberId === member.metadata.memberId) {
      continue;
    }
    for (const partition of flattenConsumerGroupPartitions([
      ...otherMember.currentAssignment.assignedPartitions,
      ...otherMember.currentAssignment.partitionsPendingRevocation,
    ])) {
      const key = consumerGroupPartitionKey(partition.topicId, partition.partition);
      if (targetKeys.has(key) && !assignedKeys.has(key)) {
        return true;
      }
    }
  }
  return false;
}

private classicSyncError(errorCode: number): SyncGroupResponse {
  return {
    throttleTimeMs: 0,
    errorCode,
    protocolType: null,
    protocolName: null,
    assignment: new Uint8Array(),
  };
}

async joinConsumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    return this.mutations.joinConsumerGroupHeartbeat(
      apiVersion,
      request,
      clientId,
      clientHost,
      partition,
      isTopicAuthorized,
    );
  }

async updateConsumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    return this.mutations.updateConsumerGroupHeartbeat(
      apiVersion,
      request,
      clientId,
      clientHost,
      partition,
      isTopicAuthorized,
    );
  }

async leaveConsumerGroupHeartbeat(
    groupId: string,
    memberId: string,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    const previous = this.consumerGroups.get(groupId);
    if (!previous) {
      return consumerHeartbeatError(groupIdNotFound);
    }
    const member = previous.members.get(memberId);
    if (!member) {
      return consumerHeartbeatError(unknownMemberId);
    }
    if (isConsumerGroupDowngradeEnabled(this.context.consumerGroupMigrationPolicy)) {
      const downgrade = convertConsumerGroupToClassicGroup(
        previous,
        [memberId],
        this.logManager,
        this.classicGroupMaxSize,
      );
      if (downgrade) {
        if (!await this.context.completeConsumerGroupDowngrade(partition, previous, downgrade.group)) {
          return consumerHeartbeatError(coordinatorNotAvailable);
        }
        this.resolvedRegexTopicNames.delete(groupId);
        this.cancelClassicSyncTimeout(groupId, memberId);
        this.cancelClassicJoinTimeout(groupId, memberId);
        return consumerHeartbeatSuccess(member, null, 0, -1);
      }
    }
    const writes = this.consumerGroupMemberRemovalWrites(previous, [memberId]);
    if (!await this.appendConsumerGroupRecords(partition, writes)) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    this.schedulePendingConsumerGroupAssignment(groupId);
    this.cancelClassicSyncTimeout(groupId, memberId);
    this.cancelClassicJoinTimeout(groupId, memberId);
    return consumerHeartbeatSuccess(member, null, 0, -1);
  }

async leaveStaticConsumerGroupHeartbeat(
    groupId: string,
    memberId: string,
    instanceId: string | null,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    if (instanceId === null) {
      return consumerHeartbeatError(invalidRequest);
    }
    const previous = this.consumerGroups.get(groupId);
    if (!previous) {
      return consumerHeartbeatError(groupIdNotFound);
    }
    const member = [...(previous?.members.values() ?? [])]
      .find((candidate) => candidate.metadata.instanceId === instanceId);
    if (!member) {
      return consumerHeartbeatError(unknownMemberId);
    }
    if (member.metadata.memberId !== memberId) {
      return consumerHeartbeatError(fencedInstanceId);
    }
    const next = cloneConsumerGroupState(previous, groupId);
    const updatedMember = next.members.get(memberId);
    if (!updatedMember) {
      return consumerHeartbeatError(unknownMemberId);
    }
    updatedMember.currentAssignment = {
      ...updatedMember.currentAssignment,
      memberEpoch: -2,
      assignedPartitions: resetConsumerGroupAssignmentEpochsToZero(
        updatedMember.currentAssignment.assignedPartitions,
      ),
      partitionsPendingRevocation: [],
    };
    if (!await this.appendConsumerGroupRecords(partition, [{
      key: { type: 'current-assignment', groupId, memberId },
      value: updatedMember.currentAssignment,
    }])) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    this.cancelClassicSyncTimeout(groupId, memberId);
    this.cancelClassicJoinTimeout(groupId, memberId);
    const committed = this.consumerGroups.get(groupId)?.members.get(memberId);
    if (!committed) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    return consumerHeartbeatSuccess(committed, null, 0, -2);
  }

touchConsumerGroupMember(
    groupId: string,
    memberId: string,
    member: ConsumerGroupMemberState,
  ): void {
    if (member.heartbeatTimer) {
      clearTimeout(member.heartbeatTimer);
    }
    member.lastHeartbeatAt = Date.now();
    const heartbeatAt = member.lastHeartbeatAt;
    member.heartbeatTimer = setTimeout(() => {
      member.heartbeatTimer = undefined;
      this.runMemberExpiration(
        member,
        heartbeatAt,
        () => this.consumerGroups.get(groupId)?.members.get(memberId) === member,
        () => this.context.expireConsumerGroupMember(groupId, memberId, heartbeatAt),
      );
    }, this.memberSessionTimeoutMs(member));
    member.heartbeatTimer.unref?.();
  }

private scheduleClassicSyncTimeout(groupId: string, memberId: string, timeoutMs: number): void {
    this.cancelClassicSyncTimeout(groupId, memberId);
    let groupTimeouts = this.classicSyncTimeouts.get(groupId);
    if (!groupTimeouts) {
      groupTimeouts = new Map();
      this.classicSyncTimeouts.set(groupId, groupTimeouts);
    }
    const timeout: ClassicTimeout = {
      timer: undefined,
      retryDelayMs: 1_000,
    };
    groupTimeouts.set(memberId, timeout);
    this.armClassicSyncTimeout(groupId, memberId, timeout, timeoutMs);
}

private armClassicSyncTimeout(
  groupId: string,
  memberId: string,
  timeout: ClassicTimeout,
  delayMs: number,
): void {
    timeout.timer = setTimeout(() => {
      timeout.timer = undefined;
      void this.expireClassicSyncTimeout(groupId, memberId, timeout);
    }, delayMs);
    timeout.timer.unref?.();
}

private async expireClassicSyncTimeout(
  groupId: string,
  memberId: string,
  timeout: ClassicTimeout,
): Promise<void> {
    if (this.classicSyncTimeouts.get(groupId)?.get(memberId) !== timeout || this.closed) {
      return;
    }
    try {
      const partition = this.partitionFor(groupId);
      await this.withOffsetPartitionMutation(partition, async () => {
        if (this.classicSyncTimeouts.get(groupId)?.get(memberId) !== timeout || this.closed) {
          return;
        }
        await this.refreshOffsetLogPartition(partition);
        if (this.classicSyncTimeouts.get(groupId)?.get(memberId) !== timeout || this.closed) {
          return;
        }
        const member = this.consumerGroups.get(groupId)?.members.get(memberId);
        if (!member || member.metadata.classicMemberMetadata === null) {
          this.cancelClassicSyncTimeout(groupId, memberId);
          return;
        }
        if (!this.isCoordinatorAvailable(groupId)) {
          throw new Error('Consumer group coordinator is not available');
        }
        const response = await this.leaveConsumerGroupHeartbeat(groupId, memberId, partition);
        if (response.errorCode === coordinatorNotAvailable) {
          throw new Error('Consumer group coordinator is not available');
        }
        if (response.errorCode !== 0) {
          this.cancelClassicSyncTimeout(groupId, memberId);
        }
      });
    } catch {
      if (this.classicSyncTimeouts.get(groupId)?.get(memberId) === timeout && !this.closed) {
        const retryDelayMs = timeout.retryDelayMs;
        timeout.retryDelayMs = Math.min(retryDelayMs * 2, 30_000);
        this.armClassicSyncTimeout(groupId, memberId, timeout, retryDelayMs);
      }
    }
}

private scheduleClassicJoinTimeoutIfAbsent(groupId: string, memberId: string, timeoutMs: number): void {
    let groupTimeouts = this.classicJoinTimeouts.get(groupId);
    if (!groupTimeouts) {
      groupTimeouts = new Map();
      this.classicJoinTimeouts.set(groupId, groupTimeouts);
    }
    if (groupTimeouts.has(memberId)) {
      return;
    }
    const timeout: ClassicTimeout = {
      timer: undefined,
      retryDelayMs: 1_000,
    };
    groupTimeouts.set(memberId, timeout);
    this.armClassicJoinTimeout(groupId, memberId, timeout, timeoutMs);
}

private armClassicJoinTimeout(
  groupId: string,
  memberId: string,
  timeout: ClassicTimeout,
  delayMs: number,
): void {
    timeout.timer = setTimeout(() => {
      timeout.timer = undefined;
      void this.expireClassicJoinTimeout(groupId, memberId, timeout);
    }, delayMs);
    timeout.timer.unref?.();
}

private async expireClassicJoinTimeout(
  groupId: string,
  memberId: string,
  timeout: ClassicTimeout,
): Promise<void> {
    if (this.classicJoinTimeouts.get(groupId)?.get(memberId) !== timeout || this.closed) {
      return;
    }
    try {
      const partition = this.partitionFor(groupId);
      await this.withOffsetPartitionMutation(partition, async () => {
        if (this.classicJoinTimeouts.get(groupId)?.get(memberId) !== timeout || this.closed) {
          return;
        }
        await this.refreshOffsetLogPartition(partition);
        if (this.classicJoinTimeouts.get(groupId)?.get(memberId) !== timeout || this.closed) {
          return;
        }
        const member = this.consumerGroups.get(groupId)?.members.get(memberId);
        if (!member || member.metadata.classicMemberMetadata === null) {
          this.cancelClassicJoinTimeout(groupId, memberId);
          return;
        }
        if (!this.isCoordinatorAvailable(groupId)) {
          throw new Error('Consumer group coordinator is not available');
        }
        const response = await this.leaveConsumerGroupHeartbeat(groupId, memberId, partition);
        if (response.errorCode === coordinatorNotAvailable) {
          throw new Error('Consumer group coordinator is not available');
        }
        if (response.errorCode !== 0) {
          this.cancelClassicJoinTimeout(groupId, memberId);
        }
      });
    } catch {
      if (this.classicJoinTimeouts.get(groupId)?.get(memberId) === timeout && !this.closed) {
        const retryDelayMs = timeout.retryDelayMs;
        timeout.retryDelayMs = Math.min(retryDelayMs * 2, 30_000);
        this.armClassicJoinTimeout(groupId, memberId, timeout, retryDelayMs);
      }
    }
}

private cancelClassicJoinTimeout(groupId: string, memberId: string): void {
    const groupTimeouts = this.classicJoinTimeouts.get(groupId);
    const timeout = groupTimeouts?.get(memberId);
    if (timeout?.timer) {
      clearTimeout(timeout.timer);
      timeout.timer = undefined;
    }
    groupTimeouts?.delete(memberId);
    if (groupTimeouts?.size === 0) {
      this.classicJoinTimeouts.delete(groupId);
    }
}

private cancelClassicSyncTimeout(groupId: string, memberId: string): void {
    const groupTimeouts = this.classicSyncTimeouts.get(groupId);
    const timeout = groupTimeouts?.get(memberId);
    if (timeout?.timer) {
      clearTimeout(timeout.timer);
      timeout.timer = undefined;
    }
    groupTimeouts?.delete(memberId);
    if (groupTimeouts?.size === 0) {
      this.classicSyncTimeouts.delete(groupId);
    }
}

clearClassicSyncTimeouts(groupId: string): void {
    this.resolvedRegexTopicNames.delete(groupId);
    for (const timeouts of [this.classicJoinTimeouts, this.classicSyncTimeouts]) {
      const groupTimeouts = timeouts.get(groupId);
      if (!groupTimeouts) {
        continue;
      }
      for (const timeout of groupTimeouts.values()) {
        if (timeout.timer) {
          clearTimeout(timeout.timer);
        }
      }
      timeouts.delete(groupId);
    }
}

close(): void {
    for (const groupId of new Set([...this.classicJoinTimeouts.keys(), ...this.classicSyncTimeouts.keys()])) {
      this.clearClassicSyncTimeouts(groupId);
    }
    for (const groupId of this.pendingAssignments.keys()) {
      this.clearPendingConsumerGroupAssignment(groupId);
    }
    this.resolvedRegexTopicNames.clear();
}

  private memberSessionTimeoutMs(member: ConsumerGroupMemberState): number {
    const classicMemberMetadata = member.metadata.classicMemberMetadata;
    if (classicMemberMetadata === null) {
      return this.consumerSessionTimeoutMs;
    }
    try {
      const sessionTimeoutMs = decodeConsumerGroupClassicMemberMetadata(classicMemberMetadata).sessionTimeoutMs;
      return Number.isInteger(sessionTimeoutMs) && sessionTimeoutMs > 0
        ? sessionTimeoutMs
        : this.consumerSessionTimeoutMs;
    } catch {
      return this.consumerSessionTimeoutMs;
    }
  }

  private memberRebalanceTimeoutMs(member: ConsumerGroupMemberState): number {
    const rebalanceTimeoutMs = member.metadata.rebalanceTimeoutMs;
    return Number.isInteger(rebalanceTimeoutMs) && rebalanceTimeoutMs > 0
      ? rebalanceTimeoutMs
      : this.memberSessionTimeoutMs(member);
  }

activateRecoveredConsumerGroupMembers(): void {
    for (const [groupId, group] of this.consumerGroups) {
      if (group.groupEpoch > group.assignmentEpoch) {
        this.schedulePendingConsumerGroupAssignment(groupId);
      }
      for (const [memberId, member] of group.members) {
        this.context.touchConsumerGroupMember(groupId, memberId, member);
      }
    }
  }

  private schedulePendingConsumerGroupAssignment(groupId: string, delayMs = 0): void {
    const group = this.consumerGroups.get(groupId);
    if (this.closed || !group || group.groupEpoch <= group.assignmentEpoch) {
      this.clearPendingConsumerGroupAssignment(groupId);
      return;
    }
    const hasUnresolvedRegex = [...group.members.values()].some(({ metadata }) =>
      metadata.subscribedTopicRegex !== null) && !this.resolvedRegexTopicNames.has(groupId);
    if (hasUnresolvedRegex) {
      this.clearPendingConsumerGroupAssignment(groupId);
      return;
    }
    let pending = this.pendingAssignments.get(groupId);
    if (!pending) {
      pending = {
        timer: undefined,
        retryDelayMs: consumerGroupAssignmentRetryBaseMs,
        running: false,
      };
      this.pendingAssignments.set(groupId, pending);
    }
    if (pending.timer || pending.running) {
      return;
    }
    pending.timer = setTimeout(() => {
      pending!.timer = undefined;
      void this.completePendingConsumerGroupAssignment(groupId, pending!);
    }, delayMs);
    pending.timer.unref?.();
  }

  private async completePendingConsumerGroupAssignment(
    groupId: string,
    pending: PendingConsumerGroupAssignment,
  ): Promise<void> {
    if (this.closed || this.pendingAssignments.get(groupId) !== pending || pending.running) {
      return;
    }
    pending.running = true;
    try {
      const partition = this.partitionFor(groupId);
      await this.withOffsetPartitionMutation(partition, async () => {
        await this.refreshOffsetLogPartition(partition);
        if (this.closed || !this.isCoordinatorAvailable(groupId)) {
          throw new Error('Consumer group coordinator is not available');
        }
        const previous = this.consumerGroups.get(groupId);
        if (!previous || previous.groupEpoch <= previous.assignmentEpoch) {
          return;
        }
        const assignor = selectConsumerGroupAssignor(previous, null, this.consumerAssignors);
        if (assignor === null) {
          throw new Error('Consumer group has no available assignor');
        }
        const assignments = computeConsumerGroupTargetAssignments(
          previous,
          this.logManager,
          assignor,
          this.regexTopicNamesForGroup(previous),
          this.context.consumerRackAwareAssignmentEnabled,
        );
        if (!assignments) {
          throw new Error('Consumer group assignment could not be computed');
        }
        const next = cloneConsumerGroupState(previous, groupId);
        replaceConsumerGroupTargetAssignments(next, assignments);
        next.assignmentEpoch = next.groupEpoch;
        next.assignmentTimestamp = BigInt(Date.now());
        const writes: ConsumerGroupRecordWrite[] = [
          ...consumerGroupTargetAssignmentWrites(previous, next),
          {
            key: { type: 'target-assignment-metadata', groupId },
            value: {
              type: 'target-assignment-metadata',
              assignmentEpoch: next.assignmentEpoch,
              assignmentTimestamp: next.assignmentTimestamp,
            },
          },
        ];
        if (!await this.appendConsumerGroupRecords(partition, writes)) {
          throw new Error('Consumer group assignment records could not be appended');
        }
      });
    } catch {
      // Retry after the partition queue is released; another heartbeat or leader change may unblock the assignment.
    }
    pending.running = false;
    if (this.pendingAssignments.get(groupId) !== pending) {
      return;
    }
    const group = this.consumerGroups.get(groupId);
    if (this.closed || !group || group.groupEpoch <= group.assignmentEpoch) {
      this.clearPendingConsumerGroupAssignment(groupId);
      return;
    }
    const retryDelayMs = pending.retryDelayMs;
    pending.retryDelayMs = Math.min(retryDelayMs * 2, consumerGroupAssignmentRetryMaxMs);
    this.schedulePendingConsumerGroupAssignment(groupId, retryDelayMs);
  }

  private clearPendingConsumerGroupAssignment(groupId: string): void {
    const pending = this.pendingAssignments.get(groupId);
    if (pending?.timer) {
      clearTimeout(pending.timer);
      pending.timer = undefined;
    }
    this.pendingAssignments.delete(groupId);
  }

async expireConsumerGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> {
    if (this.closed) {
      return;
    }
    const partition = this.partitionFor(groupId);
    await this.withOffsetPartitionMutation(partition, async () => {
      await this.refreshOffsetLogPartition(partition);
      const member = this.consumerGroups.get(groupId)?.members.get(memberId);
      if (!member || member.lastHeartbeatAt !== heartbeatAt ||
        Date.now() - heartbeatAt < this.memberSessionTimeoutMs(member)) {
        return;
      }
      await this.context.leaveConsumerGroupHeartbeat(groupId, memberId, partition);
    });
  }
}
