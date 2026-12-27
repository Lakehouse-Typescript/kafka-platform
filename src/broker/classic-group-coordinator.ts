
import {
  coordinatorNotAvailable,
  fencedInstanceId,
  groupMaxSizeReached,
  inconsistentGroupProtocol,
  illegalGeneration,
  invalidGroupId,
  invalidRequest,
  invalidSessionTimeout,
  memberIdRequired,
  rebalanceInProgress,
  unknownMemberId,
} from '../protocol/error-codes.js';
import type {
  KafkaHeartbeatRequest,
  KafkaJoinGroupRequest,
  KafkaLeaveGroupMember,
  KafkaLeaveGroupResponse,
  KafkaSyncGroupRequest,
} from '../protocol/consumer.js';
import type { ConsumerGroupState } from './consumer-group-state.js';
import type { ShareGroupState } from './share-group-state.js';
import type { StreamsGroupState } from './streams-group-state.js';
import {
  buildClassicSyncAssignments,
  createClassicMemberJoinResponse,
  createInitialClassicGroup,
  prepareGroupForClassicJoin,
  registerClassicJoinWaiter,
  restartClassicGroupAfterSyncFailure,
  resolveClassicGroupSyncWaiters,
  restoreStaticMemberReplacement,
  updateExistingClassicGroupMember,
} from './classic-group-join-helpers.js';
import type {
  ClassicJoinRequest,
  JoinGroupMutationResult,
  SyncGroupMutationResult,
} from './classic-group-join-helpers.js';
import type { ConsumerGroup, GroupMember, JoinGroupResponse, JoinWaiter, SyncGroupResponse, SyncWaiter } from './classic-group-types.js';
export type { ConsumerGroup, GroupMember, JoinGroupResponse, JoinWaiter, SyncGroupResponse, SyncWaiter };

interface ClassicJoinMemberContext {
  readonly request: ClassicJoinRequest;
  readonly signal: AbortSignal | undefined;
  readonly offsetsPartition: number;
  readonly rebalanceTimeoutMs: number;
  readonly apiVersion: number;
  group: ConsumerGroup | undefined;
  readonly hasReservation: boolean;
  readonly requiresMemberId: boolean;
  readonly staticMember: GroupMember | undefined;
  readonly existingMember: GroupMember | undefined;
  readonly memberId: string;
  readonly protocols: Map<string, Uint8Array>;
}

interface ClassicJoinMemberIdentity {
  readonly group: ConsumerGroup | undefined;
  readonly hasReservation: boolean;
  readonly requiresMemberId: boolean;
  readonly staticMember: GroupMember | undefined;
  readonly existingMember: GroupMember | undefined;
  readonly memberId: string;
}








export interface KafkaClassicGroupCoordinatorContext {
  readonly brokerNodeId: number;
  readonly memberIdSequence: { value: number };
  readonly groups: Map<string, ConsumerGroup>;
  readonly pendingClassicMemberIds: Map<string, number>;
  readonly pendingClassicGroupTombstones: Map<string, Promise<boolean>>;
  readonly pendingGroupDeletions: ReadonlyMap<string, Promise<void>>;
  readonly consumerGroups: ReadonlyMap<string, ConsumerGroupState>;
  readonly classicGroupMaxSize: number;
  readonly shareGroups: ReadonlyMap<string, ShareGroupState>;
  readonly streamsGroups: ReadonlyMap<string, StreamsGroupState>;
  readonly offsetGroupEmptySince: Map<string, bigint>;
  isClosed(): boolean;
  isCoordinatorAvailable(groupId: string): boolean;
  partitionFor(groupId: string): number;
  offsetLogNeedsRecovery(partition: number): boolean;
  refreshOffsetLogPartition(partition: number): Promise<void>;
  withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T>;
  appendClassicGroupMetadata(group: ConsumerGroup, assignments: ReadonlyMap<string, Uint8Array>): Promise<boolean>;
  joinConsumerGroupClassicProtocol(
    request: KafkaJoinGroupRequest & {
      readonly apiVersion?: number;
      readonly clientId?: string;
      readonly clientHost?: string;
    },
    signal?: AbortSignal,
  ): Promise<JoinGroupResponse>;
  heartbeatConsumerGroupClassicProtocol(request: KafkaHeartbeatRequest): number;
  leaveConsumerGroupClassicProtocol(request: {
    readonly groupId: string;
    readonly members: readonly KafkaLeaveGroupMember[];
  }): Promise<KafkaLeaveGroupResponse>;
  convertEmptyConsumerGroupToClassicGroup(
    partition: number,
    group: ConsumerGroupState,
    protocolType: string,
  ): Promise<boolean>;
  convertEmptyStreamsGroupToClassicGroup(
    partition: number,
    group: StreamsGroupState,
    protocolType: string,
  ): Promise<boolean>;
  acquireStreamsTopologyDescriptionOperation(groupId: string): Promise<() => void>;
  syncConsumerGroupClassicProtocol(
    request: KafkaSyncGroupRequest,
    signal?: AbortSignal,
  ): Promise<SyncGroupResponse>;
  queueClassicGroupMetadataTombstone(groupId: string): void;
}

export class KafkaClassicGroupCoordinator {
  private pendingClassicMemberIdsExpiryTimer: ReturnType<typeof setTimeout> | undefined;
  private pendingClassicMemberIdsExpiryAt: number | undefined;

  constructor(
    private readonly context: KafkaClassicGroupCoordinatorContext,
    private readonly initialRebalanceDelayMs = 3000,
  ) {}

  private get broker(): { readonly nodeId: number } { return { nodeId: this.context.brokerNodeId }; }
  private get groups(): Map<string, ConsumerGroup> { return this.context.groups; }
  private get pendingClassicMemberIds(): Map<string, number> { return this.context.pendingClassicMemberIds; }
  private get pendingClassicGroupTombstones(): Map<string, Promise<boolean>> {
    return this.context.pendingClassicGroupTombstones;
  }
  private get pendingGroupDeletions(): ReadonlyMap<string, Promise<void>> { return this.context.pendingGroupDeletions; }
  private get consumerGroups(): ReadonlyMap<string, ConsumerGroupState> { return this.context.consumerGroups; }
  private get shareGroups(): ReadonlyMap<string, ShareGroupState> { return this.context.shareGroups; }
  private get streamsGroups(): ReadonlyMap<string, StreamsGroupState> { return this.context.streamsGroups; }
  private get offsetGroupEmptySince(): Map<string, bigint> { return this.context.offsetGroupEmptySince; }
  private get closed(): boolean { return this.context.isClosed(); }
  private isCoordinatorAvailable(groupId: string): boolean { return this.context.isCoordinatorAvailable(groupId); }
  private partitionFor(groupId: string): number { return this.context.partitionFor(groupId); }
  private offsetLogNeedsRecovery(partition: number): boolean { return this.context.offsetLogNeedsRecovery(partition); }
  private refreshOffsetLogPartition(partition: number): Promise<void> {
    return this.context.refreshOffsetLogPartition(partition);
  }
  private withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T> {
    return this.context.withOffsetPartitionMutation(partition, operation);
  }
  private appendClassicGroupMetadata(group: ConsumerGroup, assignments: ReadonlyMap<string, Uint8Array>): Promise<boolean> {
    return this.context.appendClassicGroupMetadata(group, assignments);
  }
  private queueClassicGroupMetadataTombstone(groupId: string): void {
    this.context.queueClassicGroupMetadataTombstone(groupId);
  }

async joinGroup(request: ClassicJoinRequest, signal?: AbortSignal): Promise<JoinGroupResponse> {
    const pendingClassicGroupTombstone = this.pendingClassicGroupTombstones.get(request.groupId);
    if (pendingClassicGroupTombstone) {
      return pendingClassicGroupTombstone.then(() => this.joinGroup(request, signal));
    }
    const pendingDeletion = this.pendingGroupDeletions.get(request.groupId);
    if (pendingDeletion) {
      return pendingDeletion.then(() => this.joinGroup(request, signal));
    }
    if (this.closed) {
      return this.joinError(coordinatorNotAvailable, request.memberId);
    }
    if (request.groupId.length === 0) {
      return this.joinError(invalidGroupId, request.memberId);
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return this.joinError(coordinatorNotAvailable, request.memberId);
    }

    const offsetsPartition = this.partitionFor(request.groupId);
    const releaseTopologyDescriptionOperation =
      await this.context.acquireStreamsTopologyDescriptionOperation(request.groupId);
    return this.withOffsetPartitionMutation(offsetsPartition, () =>
      this.processJoinGroupWithinPartition(request, signal, offsetsPartition))
      .finally(releaseTopologyDescriptionOperation)
      .then(({ response }) => response);
  }

  private async processJoinGroupWithinPartition(
    request: ClassicJoinRequest,
    signal: AbortSignal | undefined,
    offsetsPartition: number,
  ): Promise<JoinGroupMutationResult> {
    const preflight = await this.prepareJoinGroupPartition(request, signal, offsetsPartition);
    if ('response' in preflight) {
      return preflight;
    }
    const groupResult = await prepareGroupForClassicJoin(request, offsetsPartition, {
      consumerGroups: this.consumerGroups,
      shareGroups: this.shareGroups,
      streamsGroups: this.streamsGroups,
      joinConsumerGroupClassicProtocol: (joinRequest) =>
        this.context.joinConsumerGroupClassicProtocol(joinRequest, signal),
      convertEmptyConsumerGroupToClassicGroup: (partition, group, protocolType) =>
        this.context.convertEmptyConsumerGroupToClassicGroup(partition, group, protocolType),
      convertEmptyStreamsGroupToClassicGroup: (partition, group, protocolType) =>
        this.context.convertEmptyStreamsGroupToClassicGroup(partition, group, protocolType),
      joinError: (errorCode, memberId) => this.joinError(errorCode, memberId),
    });
    if (groupResult) {
      return groupResult;
    }
    const memberResult = await this.prepareClassicJoinMember(
      request,
      signal,
      offsetsPartition,
      preflight.rebalanceTimeoutMs,
    );
    if ('response' in memberResult) {
      return memberResult;
    }
    return this.registerClassicJoin(memberResult);
  }

  private async prepareJoinGroupPartition(
    request: ClassicJoinRequest,
    signal: AbortSignal | undefined,
    offsetsPartition: number,
  ): Promise<JoinGroupMutationResult | { readonly rebalanceTimeoutMs: number }> {
    if (this.closed || !this.isCoordinatorAvailable(request.groupId)) {
      return this.joinMutationError(coordinatorNotAvailable, request.memberId);
    }
    if (this.offsetLogNeedsRecovery(offsetsPartition)) {
      try {
        await this.refreshOffsetLogPartition(offsetsPartition);
      } catch {
        return this.joinMutationError(coordinatorNotAvailable, request.memberId);
      }
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return this.joinMutationError(coordinatorNotAvailable, request.memberId);
    }
    const pendingTombstone = this.pendingClassicGroupTombstones.get(request.groupId);
    if (pendingTombstone) {
      return this.joinMutationResponse(pendingTombstone.then(() => this.joinGroup(request, signal)));
    }
    const pendingDeletion = this.pendingGroupDeletions.get(request.groupId);
    if (pendingDeletion) {
      return this.joinMutationResponse(pendingDeletion.then(() => this.joinGroup(request, signal)));
    }
    if (signal?.aborted) {
      return this.joinMutationError(coordinatorNotAvailable, request.memberId);
    }
    const rebalanceTimeoutMs = request.rebalanceTimeoutMs ?? request.sessionTimeoutMs;
    if (request.sessionTimeoutMs <= 0 || rebalanceTimeoutMs <= 0) {
      return this.joinMutationError(invalidSessionTimeout, request.memberId);
    }
    if (request.protocolType.length === 0 || request.protocols.length === 0 ||
      request.protocols.some(({ name }) => name.length === 0)) {
      return this.joinMutationError(invalidRequest, request.memberId);
    }
    return { rebalanceTimeoutMs };
  }

  private async prepareClassicJoinMember(
    request: ClassicJoinRequest,
    signal: AbortSignal | undefined,
    offsetsPartition: number,
    rebalanceTimeoutMs: number,
  ): Promise<ClassicJoinMemberContext | JoinGroupMutationResult> {
    const context = this.resolveClassicJoinMemberContext(request, signal, offsetsPartition, rebalanceTimeoutMs);
    if ('response' in context) {
      return context;
    }
    if (context.requiresMemberId) {
      return this.reserveRequiredClassicMemberId(context);
    }
    if (this.shouldReturnExistingMemberJoin(context)) {
      return this.joinMutationResponse(createClassicMemberJoinResponse(
        context.group!,
        context.memberId,
        context.apiVersion,
        true,
        false,
      ));
    }
    if (this.shouldReplaceStaticMember(context)) {
      return this.joinMutationResponse(this.replaceStaticMember(context));
    }
    return context;
  }

  private resolveClassicJoinMemberContext(
    request: ClassicJoinRequest,
    signal: AbortSignal | undefined,
    offsetsPartition: number,
    rebalanceTimeoutMs: number,
  ): ClassicJoinMemberContext | JoinGroupMutationResult {
    const apiVersion = request.apiVersion ?? 1;
    const identity = this.resolveClassicJoinMemberIdentity(request, apiVersion);
    if ('response' in identity) {
      return identity;
    }
    const context: ClassicJoinMemberContext = {
      request,
      signal,
      offsetsPartition,
      rebalanceTimeoutMs,
      apiVersion,
      ...identity,
      protocols: new Map(request.protocols.map(({ name, metadata }) => [name, metadata])),
    };
    return this.validateClassicJoinMemberContext(context) ?? context;
  }

  private resolveClassicJoinMemberIdentity(
    request: ClassicJoinRequest,
    apiVersion: number,
  ): ClassicJoinMemberIdentity | JoinGroupMutationResult {
    this.prunePendingClassicMemberIds();
    const group = this.groups.get(request.groupId);
    const reservationKey = this.classicMemberReservationKey(request.groupId, request.memberId);
    const hasReservation = this.pendingClassicMemberIds.has(reservationKey);
    const staticMember = group && request.groupInstanceId != null
      ? [...group.members.values()].find((member) => member.groupInstanceId === request.groupInstanceId)
      : undefined;
    if (hasReservation && request.groupInstanceId != null) {
      return this.joinMutationError(unknownMemberId, request.memberId);
    }
    if (!group && request.memberId.length > 0 && !hasReservation) {
      return this.joinMutationError(unknownMemberId, request.memberId);
    }

    const requiresMemberId = apiVersion >= 4 && request.memberId.length === 0 && request.groupInstanceId == null;
    const memberId = request.memberId.length === 0 && !requiresMemberId
      ? this.createMemberId()
      : request.memberId;
    const requestedMember = group?.members.get(memberId);
    const existingMember = requestedMember ?? (staticMember?.memberId === memberId ? staticMember : undefined);
    return { group, hasReservation, requiresMemberId, staticMember, existingMember, memberId };
  }

  private validateClassicJoinMemberContext(
    context: ClassicJoinMemberContext,
  ): JoinGroupMutationResult | undefined {
    const { group, memberId, request, staticMember, hasReservation } = context;
    const awaitingMemberCount = new Set(group?.joinWaiters.map(({ memberId: waiterMemberId }) =>
      waiterMemberId)).size;
    const canAcceptMember = !group || group.state === 'empty' || group.members.has(memberId) ||
      (group.state === 'preparing'
        ? awaitingMemberCount < this.context.classicGroupMaxSize
        : group.members.size < this.context.classicGroupMaxSize);
    if (!canAcceptMember) {
      if (group) {
        this.removeMember(group, memberId);
      }
      return this.joinMutationError(groupMaxSizeReached, '');
    }

    if (!this.supportsCandidateProtocols(group, request.protocolType, context.protocols)) {
      return this.joinMutationError(inconsistentGroupProtocol, request.memberId);
    }
    const requestedMember = group?.members.get(memberId);
    if (requestedMember && request.groupInstanceId != null &&
      requestedMember.groupInstanceId !== request.groupInstanceId) {
      return this.joinMutationError(fencedInstanceId, memberId);
    }
    if (group && request.memberId.length > 0 && !requestedMember && !hasReservation) {
      return this.joinMutationError(staticMember ? fencedInstanceId : unknownMemberId, memberId);
    }
    return undefined;
  }

  private async reserveRequiredClassicMemberId(
    context: ClassicJoinMemberContext,
  ): Promise<JoinGroupMutationResult> {
    const { request } = context;
    if (!context.group) {
      const group = this.createEmptyClassicGroup(request.groupId);
      context.group = group;
      this.groups.set(request.groupId, group);
      if (!await this.appendClassicGroupMetadata(group, new Map())) {
        if (this.groups.get(request.groupId) === group) {
          this.removeGroup(group, false);
        }
        return this.joinMutationError(coordinatorNotAvailable, request.memberId);
      }
    }
    const group = context.group;
    if (this.closed || context.signal?.aborted || !this.isCoordinatorAvailable(request.groupId) ||
      this.groups.get(request.groupId) !== group) {
      return this.joinMutationError(coordinatorNotAvailable, request.memberId);
    }
    // The client needs its full session timeout to return with the assigned ID.
    const reservedMemberId = this.reserveMemberId(request.groupId, request.sessionTimeoutMs);
    group.pendingJoinMemberIds ??= new Set();
    group.pendingJoinMemberIds.add(reservedMemberId);
    return this.joinMutationError(memberIdRequired, reservedMemberId);
  }

  private shouldReturnExistingMemberJoin(context: ClassicJoinMemberContext): boolean {
    const { group, existingMember, memberId, protocols } = context;
    return Boolean(group && existingMember && this.memberProtocolsMatch(existingMember, protocols) &&
      (group.state === 'completing' || (group.state === 'stable' && memberId !== group.leaderId)));
  }

  private shouldReplaceStaticMember(context: ClassicJoinMemberContext): boolean {
    const { group, staticMember, memberId, protocols } = context;
    return Boolean(group && staticMember && staticMember.memberId !== memberId && group.state === 'stable' &&
      this.selectProtocol(group, protocols, staticMember.memberId) === group.protocolName);
  }

  private async replaceStaticMember(context: ClassicJoinMemberContext): Promise<JoinGroupResponse> {
    const group = context.group!;
    const staticMember = context.staticMember!;
    const previousMemberId = staticMember.memberId;
    const previousLeaderId = group.leaderId;
    const previousStateTimestamp = group.currentStateTimestamp;
    const previousPersisted = group.persisted;
    const previousMembers = [...group.members];
    const previousAssignments = new Map(group.assignments);
    const previousPendingSyncMemberIds = new Set(group.pendingSyncMemberIds ?? []);
    const replacement: GroupMember = {
      ...staticMember,
      memberId: context.memberId,
      clientId: context.request.clientId ?? '',
      clientHost: context.request.clientHost ?? '',
      protocolType: context.request.protocolType,
      protocols: context.protocols,
      sessionTimeoutMs: context.request.sessionTimeoutMs,
      rebalanceTimeoutMs: context.rebalanceTimeoutMs,
      joined: true,
      heartbeatTimer: undefined,
    };
    this.removeMember(group, previousMemberId);
    group.members.set(context.memberId, replacement);
    group.assignments.set(context.memberId, replacement.assignment);
    if (previousLeaderId === previousMemberId) {
      group.leaderId = context.memberId;
    }
    this.refreshMemberTimer(group, replacement);
    let persisted: boolean;
    try {
      persisted = await this.appendClassicGroupMetadata(group, group.assignments);
    } catch {
      persisted = false;
    }
    if (!persisted) {
      restoreStaticMemberReplacement(
        group,
        context.memberId,
        staticMember,
        previousMembers,
        previousAssignments,
        previousPendingSyncMemberIds,
        previousLeaderId,
        previousStateTimestamp,
        previousPersisted,
        {
          removeMember: (currentGroup, currentMemberId) => this.removeMember(currentGroup, currentMemberId),
          refreshMemberTimer: (currentGroup, member) => this.refreshMemberTimer(currentGroup, member),
        },
      );
      return this.joinError(coordinatorNotAvailable, context.memberId);
    }
    return createClassicMemberJoinResponse(group, context.memberId, context.apiVersion, false, true);
  }

  private async registerClassicJoin(context: ClassicJoinMemberContext): Promise<JoinGroupMutationResult> {
    const { request, memberId } = { request: context.request, memberId: context.memberId };
    if (context.hasReservation) {
      this.claimMemberIdReservation(request.groupId, request.memberId);
    }
    this.offsetGroupEmptySince.delete(request.groupId);
    if (context.group && context.group.members.size === 0) {
      context.group.simple = false;
      context.group.protocolType = request.protocolType;
      context.group.currentStateTimestamp = -1n;
    }
    if (context.group && context.staticMember && context.staticMember.memberId !== memberId) {
      this.removeMember(context.group, context.staticMember.memberId);
    }

    let group = context.group;
    if (!group) {
      group = await createInitialClassicGroup(
        request,
        memberId,
        context.protocols,
        context.rebalanceTimeoutMs,
        {
          setGroup: (groupId, currentGroup) => this.groups.set(groupId, currentGroup),
          createEmptyClassicGroup: (groupId) => this.createEmptyClassicGroup(groupId),
          appendClassicGroupMetadata: (currentGroup, assignments) =>
            this.appendClassicGroupMetadata(currentGroup, assignments),
          removeGroup: (currentGroup, persistTombstone) => this.removeGroup(currentGroup, persistTombstone),
          scheduleRebalance: (currentGroup, timeoutMs) => this.scheduleRebalance(currentGroup, timeoutMs),
        },
      );
      if (!group) {
        return this.joinMutationError(coordinatorNotAvailable, request.memberId);
      }
      context.group = group;
    } else {
      updateExistingClassicGroupMember(context, group, {
        beginRebalance: (currentGroup) => this.beginRebalance(currentGroup),
        scheduleRebalance: (currentGroup, timeoutMs) => this.scheduleRebalance(currentGroup, timeoutMs),
      });
    }
    return this.joinMutationResponse(registerClassicJoinWaiter(group, context.memberId, context.signal, {
      partitionFor: (groupId) => this.partitionFor(groupId),
      withOffsetPartitionMutation: (partition, operation) => this.withOffsetPartitionMutation(partition, operation),
      removeJoinWaiter: (currentGroup, waiter) => this.removeJoinWaiter(currentGroup, waiter),
      removeMemberAndRebalance: (currentGroup, currentMemberId) =>
        this.removeMemberAndRebalance(currentGroup, currentMemberId),
      joinError: (errorCode, currentMemberId) => this.joinError(errorCode, currentMemberId),
      refreshRebalanceTimerRef: (currentGroup) => this.refreshRebalanceTimerRef(currentGroup),
      maybeCompleteRebalance: (currentGroup) => this.maybeCompleteRebalance(currentGroup),
    }));
  }

  private joinMutationResponse(
    response: JoinGroupResponse | Promise<JoinGroupResponse>,
  ): JoinGroupMutationResult {
    return { response: Promise.resolve(response) };
  }

  private joinMutationError(errorCode: number, memberId: string): JoinGroupMutationResult {
    return this.joinMutationResponse(this.joinError(errorCode, memberId));
  }

heartbeat(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
  }): number {
    if (request.groupId.length === 0) {
      return invalidGroupId;
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return coordinatorNotAvailable;
    }
    if (this.consumerGroups.has(request.groupId)) {
      return this.context.heartbeatConsumerGroupClassicProtocol(request);
    }
    const group = this.groups.get(request.groupId);
    const member = group?.members.get(request.memberId);
    if (!group || !member) {
      return unknownMemberId;
    }
    if (request.groupInstanceId != null && member.groupInstanceId !== request.groupInstanceId) {
      return fencedInstanceId;
    }
    if (group.generationId !== request.generationId) {
      return illegalGeneration;
    }
    this.refreshMemberTimer(group, member);
    if (group.state === 'preparing') {
      return rebalanceInProgress;
    }
    return 0;
  }

async leaveGroup(request: {
    readonly groupId: string;
    readonly members: readonly KafkaLeaveGroupMember[];
  }): Promise<KafkaLeaveGroupResponse> {
    if (request.groupId.length === 0) {
      return { errorCode: invalidGroupId, throttleTimeMs: 0, members: [] };
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members: [] };
    }
    if (this.consumerGroups.has(request.groupId)) {
      return this.context.leaveConsumerGroupClassicProtocol(request);
    }
    const partition = this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(partition, async ():
      Promise<{ readonly response: Promise<KafkaLeaveGroupResponse> }> => {
      if (this.closed || !this.isCoordinatorAvailable(request.groupId)) {
        return { response: Promise.resolve({ errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members: [] }) };
      }
      if (this.offsetLogNeedsRecovery(partition)) {
        try {
          await this.refreshOffsetLogPartition(partition);
        } catch {
          return { response: Promise.resolve({ errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members: [] }) };
        }
      }
      if (!this.isCoordinatorAvailable(request.groupId)) {
        return { response: Promise.resolve({ errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members: [] }) };
      }
      const pendingTombstone = this.pendingClassicGroupTombstones.get(request.groupId);
      if (pendingTombstone) {
        return { response: pendingTombstone.then(() => this.leaveGroup(request)) };
      }
      const pendingDeletion = this.pendingGroupDeletions.get(request.groupId);
      if (pendingDeletion) {
        return { response: pendingDeletion.then(() => this.leaveGroup(request)) };
      }
      if (this.consumerGroups.has(request.groupId)) {
        return { response: Promise.resolve().then(() => this.context.leaveConsumerGroupClassicProtocol(request)) };
      }

      this.prunePendingClassicMemberIds();
      const group = this.groups.get(request.groupId);
      if (!group) {
        return {
          response: Promise.resolve({
            errorCode: 0,
            throttleTimeMs: 0,
            members: request.members.map((member) => {
              const removedPendingMember = member.memberId.length > 0 &&
                this.forgetMemberIdReservation(request.groupId, member.memberId);
              return {
                memberId: member.memberId,
                groupInstanceId: member.groupInstanceId ?? null,
                errorCode: removedPendingMember ? 0 : unknownMemberId,
              };
            }),
          }),
        };
      }
      let removedGroupMember = false;
      let removedPendingMemberIdReservation = false;
      const members = request.members.map((identity) => {
        if (identity.memberId.length > 0 && this.forgetMemberIdReservation(request.groupId, identity.memberId)) {
          removedPendingMemberIdReservation = true;
          return {
            memberId: identity.memberId,
            groupInstanceId: identity.groupInstanceId ?? null,
            errorCode: 0,
          };
        }
        let member: GroupMember | undefined;
        if (identity.groupInstanceId == null) {
          member = group.members.get(identity.memberId);
        } else {
          const staticMember = [...group.members.values()].find((candidate) =>
            candidate.groupInstanceId === identity.groupInstanceId);
          if (!staticMember) {
            return {
              memberId: identity.memberId,
              groupInstanceId: identity.groupInstanceId ?? null,
              errorCode: unknownMemberId,
            };
          }
          if (identity.memberId.length > 0 && staticMember.memberId !== identity.memberId) {
            return {
              memberId: identity.memberId,
              groupInstanceId: identity.groupInstanceId ?? null,
              errorCode: fencedInstanceId,
            };
          }
          member = staticMember;
        }
        if (!member) {
          return {
            memberId: identity.memberId,
            groupInstanceId: identity.groupInstanceId ?? null,
            errorCode: unknownMemberId,
          };
        }
        this.removeMember(group, member.memberId);
        removedGroupMember = true;
        return {
          memberId: identity.memberId,
          groupInstanceId: identity.groupInstanceId ?? null,
          errorCode: 0,
        };
      });
      if (removedGroupMember) {
        if (!await this.rebalanceAfterMemberRemoval(group)) {
          return {
            response: Promise.resolve({
              errorCode: coordinatorNotAvailable,
              throttleTimeMs: 0,
              members,
            }),
          };
        }
      } else if (removedPendingMemberIdReservation && group.state === 'preparing' &&
        (group.pendingJoinMemberIds?.size ?? 0) === 0) {
        if (group.members.size === 0) {
          if (!await this.completeEmptyGroup(group)) {
            return {
              response: Promise.resolve({
                errorCode: coordinatorNotAvailable,
                throttleTimeMs: 0,
                members,
              }),
            };
          }
        } else {
          this.maybeCompleteRebalance(group);
        }
      }
      const tombstone = removedGroupMember ? this.pendingClassicGroupTombstones.get(request.groupId) : undefined;
      if (tombstone) {
        return {
          response: tombstone.then((persisted) => persisted
            ? { errorCode: 0, throttleTimeMs: 0, members }
            : { errorCode: coordinatorNotAvailable, throttleTimeMs: 0, members }),
        };
      }
      return { response: Promise.resolve({ errorCode: 0, throttleTimeMs: 0, members }) };
    }).then(({ response }) => response);
  }

async syncGroup(request: KafkaSyncGroupRequest, signal?: AbortSignal): Promise<SyncGroupResponse> {
    if (request.groupId.length === 0) {
      return this.syncError(invalidGroupId);
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return this.syncError(coordinatorNotAvailable);
    }
    const offsetsPartition = this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(offsetsPartition, () =>
      this.processSyncGroupWithinPartition(request, signal, offsetsPartition))
      .then(({ response }) => response);
  }

  private async processSyncGroupWithinPartition(
    request: KafkaSyncGroupRequest,
    signal: AbortSignal | undefined,
    offsetsPartition: number,
  ): Promise<SyncGroupMutationResult> {
    const preparation = await this.prepareSyncGroupPartition(request, signal, offsetsPartition);
    if ('response' in preparation) {
      return preparation;
    }
    const member = this.prepareClassicGroupSyncMember(request, preparation.group);
    if ('response' in member) {
      return member;
    }
    if (request.memberId === member.group.leaderId) {
      return this.commitLeaderSyncGroup(request, member.group);
    }
    return this.enqueueSyncGroupWaiter(request, signal, offsetsPartition, member.group);
  }

  private async prepareSyncGroupPartition(
    request: KafkaSyncGroupRequest,
    signal: AbortSignal | undefined,
    offsetsPartition: number,
  ): Promise<SyncGroupMutationResult | { readonly group: ConsumerGroup }> {
    if (this.closed || !this.isCoordinatorAvailable(request.groupId)) {
      return this.syncMutationError(coordinatorNotAvailable);
    }
    if (this.offsetLogNeedsRecovery(offsetsPartition)) {
      try {
        await this.refreshOffsetLogPartition(offsetsPartition);
      } catch {
        return this.syncMutationError(coordinatorNotAvailable);
      }
    }
    if (!this.isCoordinatorAvailable(request.groupId) || signal?.aborted) {
      return this.syncMutationError(coordinatorNotAvailable);
    }
    const pendingTombstone = this.pendingClassicGroupTombstones.get(request.groupId);
    if (pendingTombstone) {
      return this.syncMutationResponse(pendingTombstone.then(() => this.syncGroup(request, signal)));
    }
    const pendingDeletion = this.pendingGroupDeletions.get(request.groupId);
    if (pendingDeletion) {
      return this.syncMutationResponse(pendingDeletion.then(() => this.syncGroup(request, signal)));
    }
    if (this.consumerGroups.has(request.groupId)) {
      return this.syncMutationResponse(Promise.resolve().then(() =>
        this.context.syncConsumerGroupClassicProtocol(request, signal)));
    }
    const group = this.groups.get(request.groupId);
    return group ? { group } : this.syncMutationError(unknownMemberId);
  }

  private prepareClassicGroupSyncMember(
    request: KafkaSyncGroupRequest,
    group: ConsumerGroup,
  ): { readonly group: ConsumerGroup } | SyncGroupMutationResult {
    const member = group.members.get(request.memberId);
    if (!member) {
      return this.syncMutationError(unknownMemberId);
    }
    if (request.groupInstanceId != null && member.groupInstanceId !== request.groupInstanceId) {
      return this.syncMutationError(fencedInstanceId);
    }
    if (request.protocolType !== undefined && (request.protocolType === null || request.protocolName === null ||
      request.protocolType !== group.protocolType || request.protocolName !== group.protocolName)) {
      return this.syncMutationError(inconsistentGroupProtocol);
    }
    if (group.generationId !== request.generationId) {
      return this.syncMutationError(illegalGeneration);
    }
    if (group.state === 'preparing') {
      return this.syncMutationError(rebalanceInProgress);
    }
    if (group.state === 'stable') {
      this.markSyncReceived(group, member.memberId);
      return this.syncMutationResponse(this.syncSuccess(group, member.assignment));
    }
    this.markSyncReceived(group, member.memberId);
    return { group };
  }

  private async commitLeaderSyncGroup(
    request: KafkaSyncGroupRequest,
    group: ConsumerGroup,
  ): Promise<SyncGroupMutationResult> {
    const assignments = buildClassicSyncAssignments(request, group);
    let persisted: boolean;
    try {
      persisted = await this.appendClassicGroupMetadata(group, assignments);
    } catch {
      persisted = false;
    }
    if (!persisted) {
      restartClassicGroupAfterSyncFailure(group, {
        isCurrentGroup: (currentGroup) => this.groups.get(currentGroup.groupId) === currentGroup,
        isGroupPreparing: (currentGroup) => this.isGroupPreparing(currentGroup),
        beginRebalance: (currentGroup) => this.beginRebalance(currentGroup),
        maxRebalanceTimeout: (currentGroup) => this.maxRebalanceTimeout(currentGroup),
        scheduleRebalance: (currentGroup, timeoutMs) => this.scheduleRebalance(currentGroup, timeoutMs),
      });
      return this.syncMutationError(coordinatorNotAvailable);
    }
    const stableGroup = this.groups.get(group.groupId);
    if (!stableGroup || stableGroup.generationId !== group.generationId || stableGroup.state !== 'stable') {
      return this.syncMutationError(coordinatorNotAvailable);
    }
    resolveClassicGroupSyncWaiters(stableGroup, request.memberId, {
      clearSyncWaiter: (waiter) => this.clearSyncWaiter(waiter),
      refreshMemberTimer: (currentGroup, member) => this.refreshMemberTimer(currentGroup, member),
      syncSuccess: (currentGroup, assignment) => this.syncSuccess(currentGroup, assignment),
    });
    return this.syncMutationResponse(this.syncSuccess(
      stableGroup,
      stableGroup.assignments.get(request.memberId) ?? new Uint8Array(),
    ));
  }

  private enqueueSyncGroupWaiter(
    request: KafkaSyncGroupRequest,
    signal: AbortSignal | undefined,
    offsetsPartition: number,
    group: ConsumerGroup,
  ): SyncGroupMutationResult {
    return this.syncMutationResponse(new Promise((resolve) => {
      const waiter: SyncWaiter = {
        memberId: request.memberId,
        resolve,
        signal,
        onAbort: signal
          ? (): void => {
            void this.withOffsetPartitionMutation(offsetsPartition, async () => {
              this.removeSyncWaiter(group, waiter);
            }).then(
              () => resolve(this.syncError(coordinatorNotAvailable)),
              () => resolve(this.syncError(coordinatorNotAvailable)),
            );
          }
          : undefined,
      };
      if (signal?.aborted) {
        resolve(this.syncError(coordinatorNotAvailable));
        return;
      }
      signal?.addEventListener('abort', waiter.onAbort as () => void, { once: true });
      group.syncWaiters.push(waiter);
      this.refreshRebalanceTimerRef(group);
    }));
  }

  private syncMutationResponse(
    response: SyncGroupResponse | Promise<SyncGroupResponse>,
  ): SyncGroupMutationResult {
    return { response: Promise.resolve(response) };
  }

  private syncMutationError(errorCode: number): SyncGroupMutationResult {
    return this.syncMutationResponse(this.syncError(errorCode));
  }

scheduleRebalance(group: ConsumerGroup, timeoutMs: number): void {
    if (group.rebalanceTimer) {
      return;
    }
    if (group.initialRebalanceDelay && group.initialRebalanceRemainingMs === undefined) {
      const initialDelayMs = Math.min(timeoutMs, this.initialRebalanceDelayMs);
      group.initialRebalanceCurrentDelayMs = initialDelayMs;
      group.initialRebalanceRemainingMs = Math.max(timeoutMs - initialDelayMs, 0);
    }
    const delayMs = group.initialRebalanceDelay
      ? (group.initialRebalanceCurrentDelayMs ?? Math.min(timeoutMs, this.initialRebalanceDelayMs))
      : Math.max(1, this.maxRebalanceTimeout(group));
    const partition = this.partitionFor(group.groupId);
    const timer = setTimeout(() => {
      void this.withOffsetPartitionMutation(partition, async () => {
        if (this.groups.get(group.groupId) !== group || group.rebalanceTimer !== timer) {
          return;
        }
        group.rebalanceTimer = undefined;
        const remainingMs = group.initialRebalanceRemainingMs ?? 0;
        if (group.initialRebalanceDelay && group.newMemberAdded && remainingMs > 0) {
          const elapsedDelayMs = group.initialRebalanceCurrentDelayMs ?? delayMs;
          const nextDelayMs = Math.min(this.initialRebalanceDelayMs, remainingMs);
          group.newMemberAdded = false;
          group.initialRebalanceCurrentDelayMs = nextDelayMs;
          group.initialRebalanceRemainingMs = Math.max(remainingMs - elapsedDelayMs, 0);
          this.scheduleRebalance(group, nextDelayMs);
          return;
        }
        group.initialRebalanceDelay = false;
        group.newMemberAdded = undefined;
        group.initialRebalanceRemainingMs = undefined;
        group.initialRebalanceCurrentDelayMs = undefined;
        const members = Array.from(group.members.values());
        for (const member of members) {
          if (!member.joined && member.groupInstanceId === null) {
            this.removeMember(group, member.memberId);
          }
        }
        if (group.members.size === 0) {
          await this.completeEmptyGroup(group);
          return;
        }
        if (![...group.members.values()].some((member) => member.joined)) {
          this.scheduleRebalance(group, this.maxRebalanceTimeout(group));
          return;
        }
        this.completeRebalance(group);
      }).catch(() => {
        if (this.groups.get(group.groupId) === group &&
          (group.rebalanceTimer === undefined || group.rebalanceTimer === timer)) {
          group.rebalanceTimer = undefined;
          this.scheduleRebalance(group, Math.max(1, delayMs));
        }
      });
    }, delayMs);
    group.rebalanceTimer = timer;
    this.refreshRebalanceTimerRef(group);
  }

scheduleSyncTimeout(group: ConsumerGroup): void {
  this.clearSyncExpiration(group);
  group.pendingSyncMemberIds ??= new Set();
  for (const memberId of group.members.keys()) {
    group.pendingSyncMemberIds.add(memberId);
  }
  if (group.pendingSyncMemberIds.size === 0) {
    return;
  }
  this.armSyncTimeout(group, group.generationId, this.maxRebalanceTimeout(group));
}

armSyncTimeout(group: ConsumerGroup, generationId: number, timeoutMs: number): void {
  const partition = this.partitionFor(group.groupId);
  const timer = setTimeout(() => {
    void this.withOffsetPartitionMutation(partition, async () => {
      if (this.groups.get(group.groupId) !== group || group.syncTimer !== timer ||
        group.generationId !== generationId || group.state === 'preparing') {
        return;
      }
      group.syncTimer = undefined;
      const pendingMemberIds = [...(group.pendingSyncMemberIds ?? [])]
        .filter((memberId) => group.members.has(memberId));
      if (pendingMemberIds.length === 0) {
        group.pendingSyncMemberIds?.clear();
        return;
      }
      for (const memberId of pendingMemberIds) {
        this.removeMember(group, memberId);
      }
      await this.rebalanceAfterMemberRemoval(group);
    }).catch(() => {
      if (this.groups.get(group.groupId) === group &&
        (group.syncTimer === undefined || group.syncTimer === timer) &&
        group.generationId === generationId && group.state !== 'preparing' &&
        (group.pendingSyncMemberIds?.size ?? 0) > 0) {
        group.syncTimer = undefined;
        this.armSyncTimeout(group, generationId, Math.min(1_000, this.maxRebalanceTimeout(group)));
      }
    });
  }, timeoutMs);
  group.syncTimer = timer;
  timer.unref();
}

markSyncReceived(group: ConsumerGroup, memberId: string): void {
  const pendingSyncMemberIds = group.pendingSyncMemberIds;
  if (!pendingSyncMemberIds) {
    return;
  }
  pendingSyncMemberIds.delete(memberId);
  if (pendingSyncMemberIds.size === 0) {
    this.clearSyncExpiration(group, false);
  }
}

clearSyncExpiration(group: ConsumerGroup, clearPendingMembers = true): void {
  if (group.syncTimer) {
    clearTimeout(group.syncTimer);
    group.syncTimer = undefined;
  }
  if (clearPendingMembers) {
    group.pendingSyncMemberIds?.clear();
  }
}

refreshRebalanceTimerRef(group: ConsumerGroup): void {
    if (!group.rebalanceTimer) {
      return;
    }
    if (group.joinWaiters.length > 0 || group.syncWaiters.length > 0) {
      group.rebalanceTimer.ref();
    } else {
      group.rebalanceTimer.unref();
    }
  }

maybeCompleteRebalance(group: ConsumerGroup): void {
    if (group.state !== 'preparing' || group.initialRebalanceDelay) {
      return;
    }
    if ((group.pendingJoinMemberIds?.size ?? 0) === 0 &&
      [...group.members.values()].every((member) => member.joined)) {
      if (group.rebalanceTimer) {
        clearTimeout(group.rebalanceTimer);
        group.rebalanceTimer = undefined;
      }
      this.completeRebalance(group);
    }
  }

beginRebalance(group: ConsumerGroup): void {
    this.clearSyncExpiration(group);
    for (const waiter of group.syncWaiters.splice(0)) {
      this.clearSyncWaiter(waiter);
      waiter.resolve(this.syncError(rebalanceInProgress));
    }
    group.state = 'preparing';
    group.assignments.clear();
    for (const member of group.members.values()) {
      member.joined = false;
    }
  }

completeRebalance(group: ConsumerGroup): void {
    const joinedMember = [...group.members.values()].find((member) => member.joined);
    if (!joinedMember) {
      this.scheduleRebalance(group, this.maxRebalanceTimeout(group));
      return;
    }
    if (!group.members.get(group.leaderId)?.joined) {
      group.leaderId = joinedMember.memberId;
    }
    const protocolName = this.selectProtocol(group);
    if (!protocolName) {
      for (const waiter of group.joinWaiters.splice(0)) {
        this.removeJoinAbortListener(waiter);
        waiter.resolve(this.joinError(inconsistentGroupProtocol, waiter.memberId));
      }
      this.removeGroup(group);
      return;
    }
    group.protocolName = protocolName;
    if (!group.members.has(group.leaderId)) {
      group.leaderId = group.members.keys().next().value as string;
    }
    group.generationId += 1;
    group.state = 'completing';
    group.pendingSyncMemberIds ??= new Set();
    group.pendingSyncMemberIds.clear();
    for (const member of group.members.values()) {
      group.pendingSyncMemberIds.add(member.memberId);
      this.refreshMemberTimer(group, member);
    }
    for (const waiter of group.joinWaiters.splice(0)) {
      this.removeJoinAbortListener(waiter);
      const isLeader = waiter.memberId === group.leaderId;
      waiter.resolve({
        throttleTimeMs: 0,
        errorCode: 0,
        generationId: group.generationId,
        protocolType: group.protocolType,
        protocolName,
        leader: group.leaderId,
        skipAssignment: false,
        memberId: waiter.memberId,
        members: isLeader
          ? [...group.members.values()].map((member) => ({
            memberId: member.memberId,
            groupInstanceId: member.groupInstanceId,
            metadata: member.protocols.get(protocolName) ?? new Uint8Array(),
          }))
          : [],
      });
    }
    this.scheduleSyncTimeout(group);
  }

selectProtocol(
    group: ConsumerGroup,
    candidate?: ReadonlyMap<string, Uint8Array>,
    replacingMemberId?: string,
  ): string | undefined {
    const members = [...group.members.values()].filter((member) => member.memberId !== replacingMemberId);
    if (candidate) {
      const candidateMember: GroupMember = {
        memberId: '',
        groupInstanceId: null,
        clientId: '',
        clientHost: '',
        protocolType: group.protocolType,
        protocols: new Map(candidate),
        sessionTimeoutMs: 1,
        rebalanceTimeoutMs: 1,
        joined: true,
        assignment: new Uint8Array(),
        heartbeatTimer: undefined,
      };
      members.push(candidateMember);
    }
    if (members.length === 0) {
      return undefined;
    }
    const candidates = new Set([...members[0]!.protocols.keys()]
      .filter((name) => members.every((member) => member.protocols.has(name))));
    const votes = new Map<string, number>();
    for (const member of members) {
      const vote = [...member.protocols.keys()].find((name) => candidates.has(name));
      if (vote === undefined) {
        return undefined;
      }
      votes.set(vote, (votes.get(vote) ?? 0) + 1);
    }
    let selectedProtocol: string | undefined;
    let highestVoteCount = 0;
    for (const [protocolName, voteCount] of votes) {
      if (voteCount > highestVoteCount) {
        selectedProtocol = protocolName;
        highestVoteCount = voteCount;
      }
    }
    return selectedProtocol;
  }

memberProtocolsMatch(member: GroupMember, protocols: ReadonlyMap<string, Uint8Array>): boolean {
    const existingProtocols = [...member.protocols.entries()];
    const requestedProtocols = [...protocols.entries()];
    if (existingProtocols.length !== requestedProtocols.length) {
      return false;
    }
    for (let index = 0; index < existingProtocols.length; index += 1) {
      const [existingName, existingMetadata] = existingProtocols[index]!;
      const [requestedName, requestedMetadata] = requestedProtocols[index]!;
      if (existingName !== requestedName || existingMetadata.length !== requestedMetadata.length ||
        requestedMetadata.some((byte, byteIndex) => byte !== existingMetadata[byteIndex])) {
        return false;
      }
    }
    return true;
  }

supportsCandidateProtocols(
  group: ConsumerGroup | undefined,
  protocolType: string,
  protocols: ReadonlyMap<string, Uint8Array>,
): boolean {
  if (protocolType.length === 0 || protocols.size === 0) {
    return false;
  }
  if (!group || group.members.size === 0) {
    return true;
  }
  if (group.protocolType !== protocolType) {
    return false;
  }
  const members = [...group.members.values()];
  const firstMember = members[0];
  if (!firstMember) {
    return false;
  }
  return [...protocols.keys()].some((name) => firstMember.protocols.has(name) &&
    members.every((member) => member.protocols.has(name)));
}

maxRebalanceTimeout(group: ConsumerGroup): number {
    let timeoutMs = 1;
    for (const member of group.members.values()) {
      timeoutMs = Math.max(timeoutMs, member.rebalanceTimeoutMs);
    }
    return timeoutMs;
  }

refreshMemberTimer(group: ConsumerGroup, member: GroupMember): void {
    if (member.heartbeatTimer) {
      clearTimeout(member.heartbeatTimer);
    }
    const expireMember = (timer: ReturnType<typeof setTimeout>): void => {
      void this.withOffsetPartitionMutation(this.partitionFor(group.groupId), async () => {
        if (this.groups.get(group.groupId) !== group || group.members.get(member.memberId) !== member ||
          member.heartbeatTimer !== timer) {
          return;
        }
        member.heartbeatTimer = undefined;
        this.removeMember(group, member.memberId);
        await this.rebalanceAfterMemberRemoval(group);
      }).catch(() => {
        if (this.groups.get(group.groupId) !== group || group.members.get(member.memberId) !== member ||
          (member.heartbeatTimer !== undefined && member.heartbeatTimer !== timer)) {
          return;
        }
        member.heartbeatTimer = undefined;
        const retryTimer: ReturnType<typeof setTimeout> = setTimeout(() => expireMember(retryTimer), Math.min(1_000, Math.max(1, member.sessionTimeoutMs)));
        member.heartbeatTimer = retryTimer;
        retryTimer.unref();
      });
    };
    const timer: ReturnType<typeof setTimeout> = setTimeout(() => expireMember(timer), member.sessionTimeoutMs);
    member.heartbeatTimer = timer;
    timer.unref();
  }

removeMember(group: ConsumerGroup, memberId: string): void {
    const joinWaiters = Array.from(group.joinWaiters);
    for (const waiter of joinWaiters) {
      if (waiter.memberId === memberId) {
        this.removeJoinWaiter(group, waiter);
        waiter.resolve(this.joinError(unknownMemberId, memberId));
      }
    }
    const member = group.members.get(memberId);
    if (!member) {
      return;
    }
    if (member.heartbeatTimer) {
      clearTimeout(member.heartbeatTimer);
      member.heartbeatTimer = undefined;
    }
    group.members.delete(memberId);
    group.assignments.delete(memberId);
    const pendingSyncMemberIds = group.pendingSyncMemberIds;
    if (pendingSyncMemberIds?.delete(memberId) && pendingSyncMemberIds.size === 0) {
      this.clearSyncExpiration(group, false);
    }
  }

async removeMemberAndRebalance(group: ConsumerGroup, memberId: string): Promise<void> {
    if (this.groups.get(group.groupId) !== group) {
      return;
    }
    this.removeMember(group, memberId);
    await this.rebalanceAfterMemberRemoval(group);
  }

async rebalanceAfterMemberRemoval(group: ConsumerGroup): Promise<boolean> {
    if (this.groups.get(group.groupId) !== group) {
      return false;
    }
    if (group.members.size === 0) {
      if ((group.pendingJoinMemberIds?.size ?? 0) > 0) {
        if (group.state !== 'preparing') {
          this.beginRebalance(group);
          this.scheduleRebalance(group, this.maxRebalanceTimeout(group));
        }
        return true;
      }
      return this.completeEmptyGroup(group);
    }
    if (!group.members.has(group.leaderId)) {
      group.leaderId = group.members.keys().next().value as string;
    }
    if (group.state === 'preparing') {
      this.maybeCompleteRebalance(group);
      return true;
    }
    this.beginRebalance(group);
    this.scheduleRebalance(group, this.maxRebalanceTimeout(group));
    return true;
  }

  private async completeEmptyGroup(group: ConsumerGroup): Promise<boolean> {
    if (this.closed || this.groups.get(group.groupId) !== group || group.members.size > 0) {
      return false;
    }
    if (group.rebalanceTimer) {
      clearTimeout(group.rebalanceTimer);
      group.rebalanceTimer = undefined;
    }
    this.clearSyncExpiration(group);
    for (const waiter of group.joinWaiters.splice(0)) {
      this.removeJoinAbortListener(waiter);
      waiter.resolve(this.joinError(unknownMemberId, waiter.memberId));
    }
    for (const waiter of group.syncWaiters.splice(0)) {
      this.clearSyncWaiter(waiter);
      waiter.resolve(this.syncError(unknownMemberId));
    }
    if (group.state !== 'empty') {
      group.state = 'empty';
      group.generationId += 1;
      group.leaderId = '';
      group.protocolName = '';
      group.currentStateTimestamp = -1n;
      group.initialRebalanceDelay = true;
      group.initialRebalanceRemainingMs = undefined;
      group.initialRebalanceCurrentDelayMs = undefined;
      group.newMemberAdded = undefined;
    }
    group.simple = group.protocolType.length === 0;
    group.assignments.clear();
    if (!this.offsetGroupEmptySince.has(group.groupId)) {
      this.offsetGroupEmptySince.set(group.groupId, BigInt(Date.now()));
    }
    return this.appendClassicGroupMetadata(group, new Map());
  }

removeGroupForMigration(groupId: string): void {
  const group = this.groups.get(groupId);
  if (!group) {
    return;
  }
  if (group.rebalanceTimer) {
    clearTimeout(group.rebalanceTimer);
    group.rebalanceTimer = undefined;
  }
  this.clearSyncExpiration(group);
  for (const member of group.members.values()) {
    if (member.heartbeatTimer) {
      clearTimeout(member.heartbeatTimer);
      member.heartbeatTimer = undefined;
    }
  }
  for (const waiter of group.joinWaiters.splice(0)) {
    this.removeJoinAbortListener(waiter);
    waiter.resolve(this.joinError(rebalanceInProgress, waiter.memberId));
  }
  for (const waiter of group.syncWaiters.splice(0)) {
    this.clearSyncWaiter(waiter);
    waiter.resolve(this.syncError(rebalanceInProgress));
  }
  this.offsetGroupEmptySince.delete(groupId);
  this.groups.delete(groupId);
}

removeGroup(group: ConsumerGroup, persistTombstone = true): void {
    if (group.rebalanceTimer) {
      clearTimeout(group.rebalanceTimer);
      group.rebalanceTimer = undefined;
    }
    this.clearSyncExpiration(group);
    for (const member of group.members.values()) {
      if (member.heartbeatTimer) {
        clearTimeout(member.heartbeatTimer);
        member.heartbeatTimer = undefined;
      }
    }
    for (const waiter of group.joinWaiters.splice(0)) {
      this.removeJoinAbortListener(waiter);
      waiter.resolve(this.joinError(unknownMemberId, waiter.memberId));
    }
    for (const waiter of group.syncWaiters.splice(0)) {
      this.clearSyncWaiter(waiter);
      waiter.resolve(this.syncError(unknownMemberId));
    }
    if (group.members.size === 0) {
      this.offsetGroupEmptySince.set(group.groupId, BigInt(Date.now()));
    }
    this.groups.delete(group.groupId);
    if (persistTombstone && group.persisted) {
      this.queueClassicGroupMetadataTombstone(group.groupId);
    }
  }

removeJoinWaiter(group: ConsumerGroup, waiter: JoinWaiter): void {
    const index = group.joinWaiters.indexOf(waiter);
    if (index >= 0) {
      group.joinWaiters.splice(index, 1);
    }
    this.removeJoinAbortListener(waiter);
    this.refreshRebalanceTimerRef(group);
  }

removeJoinAbortListener(waiter: JoinWaiter): void {
    if (waiter.signal && waiter.onAbort) {
      waiter.signal.removeEventListener('abort', waiter.onAbort);
    }
  }

removeSyncWaiter(group: ConsumerGroup, waiter: SyncWaiter): void {
    const index = group.syncWaiters.indexOf(waiter);
    if (index >= 0) {
      group.syncWaiters.splice(index, 1);
    }
    this.clearSyncWaiter(waiter);
    this.refreshRebalanceTimerRef(group);
  }

clearSyncWaiter(waiter: SyncWaiter): void {
    if (waiter.timer) {
      clearTimeout(waiter.timer);
    }
    if (waiter.signal && waiter.onAbort) {
      waiter.signal.removeEventListener('abort', waiter.onAbort);
    }
  }

joinError(errorCode: number, memberId: string): JoinGroupResponse {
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

syncError(errorCode: number): SyncGroupResponse {
    return {
      throttleTimeMs: 0,
      errorCode,
      protocolType: null,
      protocolName: null,
      assignment: new Uint8Array(),
    };
  }

syncSuccess(group: ConsumerGroup, assignment: Uint8Array): SyncGroupResponse {
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      protocolType: group.protocolType,
      protocolName: group.protocolName,
      assignment,
    };
  }

classicMemberReservationKey(groupId: string, memberId: string): string {
    return JSON.stringify([groupId, memberId]);
  }

prunePendingClassicMemberIds(): void {
    const now = Date.now();
    const expiredMemberIdsByGroup = new Map<string, string[]>();
    for (const [key, expiresAt] of this.pendingClassicMemberIds) {
      if (expiresAt <= now) {
        this.pendingClassicMemberIds.delete(key);
        const [groupId, memberId] = JSON.parse(key) as [string, string];
        const expiredMemberIds = expiredMemberIdsByGroup.get(groupId) ?? [];
        expiredMemberIds.push(memberId);
        expiredMemberIdsByGroup.set(groupId, expiredMemberIds);
      }
    }
    this.schedulePendingClassicMemberIdsExpiry();
    for (const [groupId, expiredMemberIds] of expiredMemberIdsByGroup) {
      void this.withOffsetPartitionMutation(this.partitionFor(groupId), async () => {
        if (this.closed) {
          return;
        }
        const group = this.groups.get(groupId);
        for (const memberId of expiredMemberIds) {
          group?.pendingJoinMemberIds?.delete(memberId);
        }
        if (group?.state === 'preparing' && (group.pendingJoinMemberIds?.size ?? 0) === 0) {
          if (group.members.size === 0) {
            await this.completeEmptyGroup(group);
          } else {
            this.maybeCompleteRebalance(group);
          }
        }
      }).catch(() => undefined);
    }
  }

  close(): void {
    if (this.pendingClassicMemberIdsExpiryTimer) {
      clearTimeout(this.pendingClassicMemberIdsExpiryTimer);
      this.pendingClassicMemberIdsExpiryTimer = undefined;
      this.pendingClassicMemberIdsExpiryAt = undefined;
    }
    this.pendingClassicMemberIds.clear();
  }

  private schedulePendingClassicMemberIdsExpiry(): void {
    if (this.closed || this.pendingClassicMemberIds.size === 0) {
      if (this.pendingClassicMemberIdsExpiryTimer) {
        clearTimeout(this.pendingClassicMemberIdsExpiryTimer);
        this.pendingClassicMemberIdsExpiryTimer = undefined;
        this.pendingClassicMemberIdsExpiryAt = undefined;
      }
      return;
    }

    let earliestExpiry = Number.POSITIVE_INFINITY;
    for (const expiresAt of this.pendingClassicMemberIds.values()) {
      earliestExpiry = Math.min(earliestExpiry, expiresAt);
    }
    if (this.pendingClassicMemberIdsExpiryTimer && this.pendingClassicMemberIdsExpiryAt === earliestExpiry) {
      return;
    }
    if (this.pendingClassicMemberIdsExpiryTimer) {
      clearTimeout(this.pendingClassicMemberIdsExpiryTimer);
    }
    this.pendingClassicMemberIdsExpiryAt = earliestExpiry;
    this.pendingClassicMemberIdsExpiryTimer = setTimeout(() => {
      this.pendingClassicMemberIdsExpiryTimer = undefined;
      this.pendingClassicMemberIdsExpiryAt = undefined;
      this.prunePendingClassicMemberIds();
    }, Math.max(0, earliestExpiry - Date.now()));
    this.pendingClassicMemberIdsExpiryTimer.unref();
  }

  private createEmptyClassicGroup(groupId: string): ConsumerGroup {
    return {
      groupId,
      members: new Map(),
      joinWaiters: [],
      syncWaiters: [],
      assignments: new Map(),
      pendingSyncMemberIds: new Set(),
      pendingJoinMemberIds: new Set(),
      syncTimer: undefined,
      state: 'empty',
      generationId: 0,
      leaderId: '',
      protocolType: '',
      protocolName: '',
      currentStateTimestamp: BigInt(Date.now()),
      persisted: false,
      simple: true,
      rebalanceTimer: undefined,
      initialRebalanceDelay: true,
    };
  }

  private isGroupPreparing(group: ConsumerGroup): boolean {
    return group.state === 'preparing';
  }

  createMemberId(): string {
    this.context.memberIdSequence.value += 1;
    return `${this.broker.nodeId}-${this.context.memberIdSequence.value.toString(16).padStart(8, '0')}`;
  }

reserveMemberId(groupId: string, sessionTimeoutMs: number): string {
  const memberId = this.createMemberId();
  this.pendingClassicMemberIds.set(
    this.classicMemberReservationKey(groupId, memberId),
    Date.now() + sessionTimeoutMs,
  );
  this.schedulePendingClassicMemberIdsExpiry();
  return memberId;
}

claimMemberIdReservation(groupId: string, memberId: string): void {
  this.pendingClassicMemberIds.delete(this.classicMemberReservationKey(groupId, memberId));
  this.groups.get(groupId)?.pendingJoinMemberIds?.delete(memberId);
  this.schedulePendingClassicMemberIdsExpiry();
}

  private forgetMemberIdReservation(groupId: string, memberId: string): boolean {
    const key = this.classicMemberReservationKey(groupId, memberId);
    if (!this.pendingClassicMemberIds.delete(key)) {
      return false;
    }
    this.groups.get(groupId)?.pendingJoinMemberIds?.delete(memberId);
    this.schedulePendingClassicMemberIdsExpiry();
    return true;
  }
}
