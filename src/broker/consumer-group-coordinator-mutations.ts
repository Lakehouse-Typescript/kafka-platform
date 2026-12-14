import {
  coordinatorNotAvailable,
  fencedInstanceId,
  fencedMemberEpoch,
  groupIdNotFound,
  groupMaxSizeReached,
  inconsistentGroupProtocol,
  invalidRegularExpression,
  invalidSessionTimeout,
  memberIdRequired,
  unknownMemberId,
  unreleasedInstanceId,
  unsupportedAssignor,
} from '../protocol/error-codes.js';
import {
  cloneConsumerGroupMemberState,
  cloneConsumerGroupState,
  consumerHeartbeatError,
  consumerHeartbeatSuccess,
  consumerGroupCurrentAssignmentEqual,
  consumerGroupMemberMetadataEqual,
  consumerGroupPartitionKey,
  consumerGroupTargetAssignmentWrites,
  consumerGroupTargetAssignmentsEqual,
  emptyConsumerGroupCurrentAssignment,
  flattenConsumerGroupPartitions,
  isConsumerGroupPartitionSubset,
  newConsumerGroupMemberState,
  reconcileConsumerGroupMember,
  resetConsumerGroupAssignmentEpochsToZero,
  replaceConsumerGroupTargetAssignments,
  sameStrings,
  selectConsumerGroupAssignor,
  updateConsumerGroupMemberMetadata,
  validateConsumerGroupOwnedPartitions,
} from './consumer-group-state.js';
import type {
  ConsumerGroup,
  JoinGroupResponse,
} from './classic-group-coordinator.js';
import type {
  KafkaConsumerGroupHeartbeatRequest,
  KafkaConsumerGroupHeartbeatResponse,
  KafkaConsumerGroupAssignment,
  KafkaConsumerGroupTopicPartitions,
} from '../protocol/consumer-group.js';
import {
  decodeConsumerSubscriptionDetails,
  type KafkaJoinGroupRequest,
} from '../protocol/consumer.js';
import { computeConsumerGroupTargetAssignments } from './consumer-group-assignor.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import {
  encodeConsumerGroupClassicMemberMetadata,
  type KafkaConsumerGroupClassicProtocol,
} from '../protocol/consumer-group-record.js';
import {
  computeConsumerGroupMetadataHash,
  consumerGroupMetadataHashRefreshIntervalMs,
} from './group-metadata-hash.js';
import {
  convertClassicGroupToConsumerGroup,
  convertConsumerGroupToClassicGroup,
  isConsumerGroupDowngradeEnabled,
  isConsumerGroupUpgradeEnabled,
} from './consumer-group-migration.js';
import type {
  ConsumerGroupMemberState,
  ConsumerGroupRecordWrite,
  ConsumerGroupState,
} from './consumer-group-state.js';
import type { KafkaConsumerGroupCoordinatorContext } from './consumer-group-coordinator.js';

interface ConsumerGroupMetadataHashCacheEntry {
  readonly groupEpoch: number;
  readonly topicMetadataRevision: bigint;
  readonly refreshedAtMs: number;
}

export interface ConsumerGroupMutationRuntime {
  readonly context: KafkaConsumerGroupCoordinatorContext;
  readonly groups: ReadonlyMap<string, ConsumerGroup>;
  readonly consumerGroups: Map<string, ConsumerGroupState>;
  readonly logManager: KafkaLogManager;
  readonly consumerAssignors: readonly ('uniform' | 'range')[];
  readonly consumerRackAwareAssignmentEnabled: boolean;
  readonly consumerHeartbeatIntervalMs: number;
  readonly consumerMaxGroupSize: number;
  readonly classicGroupMaxSize: number;
  readonly metadataHashCache: WeakMap<ConsumerGroupState, ConsumerGroupMetadataHashCacheEntry>;
  readonly resolvedRegexTopicNames: Map<string, ReadonlySet<string>>;
  classicJoinError(errorCode: number, memberId: string): JoinGroupResponse;
  classicMemberProtocols(member: ConsumerGroupMemberState): readonly KafkaConsumerGroupClassicProtocol[] | null;
  resolveConsumerGroupRegexTopicNames(
    group: ConsumerGroupState,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): ReadonlySet<string> | undefined;
  rememberResolvedRegexTopicNames(groupId: string, topicNames: ReadonlySet<string> | undefined): void;
  appendConsumerGroupRecords(
    partition: number,
    writes: readonly ConsumerGroupRecordWrite[],
    classicGroupTombstoneGroupIds?: readonly string[],
  ): Promise<boolean>;
  partitionFor(groupId: string): number;
  schedulePendingConsumerGroupAssignment(groupId: string): void;
  cancelClassicSyncTimeout(groupId: string, memberId: string): void;
  cancelClassicJoinTimeout(groupId: string, memberId: string): void;
  scheduleClassicSyncTimeout(groupId: string, memberId: string, timeoutMs: number): void;
  hasInvalidConsumerGroupRegex(group: ConsumerGroupState): boolean;
}

interface ClassicJoinValidatedRequest {
  readonly request: KafkaJoinGroupRequest & {
    readonly apiVersion?: number;
    readonly clientId?: string;
    readonly clientHost?: string;
  };
  readonly previous: ConsumerGroupState;
  readonly rebalanceTimeoutMs: number;
  readonly apiVersion: number;
  readonly instanceId: string | null;
}

interface ClassicJoinIdentity extends ClassicJoinValidatedRequest {
  readonly memberId: string;
  readonly previousMember: ConsumerGroupMemberState | undefined;
  readonly previousStaticMember: ConsumerGroupMemberState | undefined;
  readonly responseProtocol: KafkaConsumerGroupClassicProtocol;
  readonly subscription: ReturnType<typeof decodeConsumerSubscriptionDetails>;
}

interface ClassicJoinMutationState extends ClassicJoinIdentity {
  readonly next: ConsumerGroupState;
  readonly member: ConsumerGroupMemberState;
  readonly previousMetadata: ConsumerGroupMemberState['metadata'] | undefined;
  readonly previousCurrentAssignment: ConsumerGroupMemberState['currentAssignment'] | undefined;
  readonly previousTarget: readonly KafkaConsumerGroupTopicPartitions[] | undefined;
  readonly reportedOwnedPartitions: Set<string>;
  regexTopicNames: ReadonlySet<string> | undefined;
  groupChanged: boolean;
}

interface ConsumerHeartbeatJoinState {
  readonly apiVersion: number;
  readonly request: KafkaConsumerGroupHeartbeatRequest;
  readonly clientId: string;
  readonly clientHost: string;
  readonly partition: number;
  readonly previous: ConsumerGroupState | undefined;
  readonly next: ConsumerGroupState;
  readonly migrationWrites: readonly ConsumerGroupRecordWrite[];
  readonly migratedClassicGroupId: string | undefined;
  readonly previousStaticMember: ConsumerGroupMemberState | undefined;
  readonly previousStaticTarget: readonly KafkaConsumerGroupTopicPartitions[] | undefined;
  readonly previousMember: ConsumerGroupMemberState | undefined;
  readonly member: ConsumerGroupMemberState;
  readonly previousMetadata: ConsumerGroupMemberState['metadata'] | undefined;
  readonly previousCurrentAssignment: ConsumerGroupMemberState['currentAssignment'] | undefined;
  readonly assignor: 'uniform' | 'range';
  memberSubscriptionChanged: boolean;
  memberMetadataChanged: boolean;
  regexTopicNames: ReadonlySet<string> | undefined;
  groupChanged: boolean;
  responseAssignment: KafkaConsumerGroupAssignment | null;
}

interface ConsumerHeartbeatUpdateState {
  readonly request: KafkaConsumerGroupHeartbeatRequest;
  readonly partition: number;
  readonly previous: ConsumerGroupState;
  readonly previousMember: ConsumerGroupMemberState;
  readonly retryingPreviousEpoch: boolean;
  readonly normalizedReportedPartitions: readonly KafkaConsumerGroupTopicPartitions[] | null;
  readonly next: ConsumerGroupState;
  readonly member: ConsumerGroupMemberState;
  readonly previousAssignor: 'uniform' | 'range' | null;
  readonly memberMetadataChanged: boolean;
  readonly subscriptionChanged: boolean;
  regexTopicNames: ReadonlySet<string> | undefined;
  readonly assignor: 'uniform' | 'range';
  topicMetadataRevision: bigint;
  metadataHashRefreshedAtMs: number;
  groupChanged: boolean;
  responseAssignment: KafkaConsumerGroupAssignment | null;
}

export class ConsumerGroupCoordinatorMutations {
  constructor(private readonly runtime: ConsumerGroupMutationRuntime) {}

  private get context(): KafkaConsumerGroupCoordinatorContext { return this.runtime.context; }
  private get groups(): ReadonlyMap<string, ConsumerGroup> { return this.runtime.groups; }
  private get consumerGroups(): Map<string, ConsumerGroupState> { return this.runtime.consumerGroups; }
  private get logManager(): KafkaLogManager { return this.runtime.logManager; }
  private get consumerAssignors(): readonly ('uniform' | 'range')[] { return this.runtime.consumerAssignors; }
  private get consumerRackAwareAssignmentEnabled(): boolean {
    return this.runtime.consumerRackAwareAssignmentEnabled;
  }
  private get consumerHeartbeatIntervalMs(): number { return this.runtime.consumerHeartbeatIntervalMs; }
  private get consumerMaxGroupSize(): number { return this.runtime.consumerMaxGroupSize; }
  private get classicGroupMaxSize(): number { return this.runtime.classicGroupMaxSize; }
  private get metadataHashCache(): WeakMap<ConsumerGroupState, ConsumerGroupMetadataHashCacheEntry> {
    return this.runtime.metadataHashCache;
  }
  private get resolvedRegexTopicNames(): Map<string, ReadonlySet<string>> {
    return this.runtime.resolvedRegexTopicNames;
  }
  private classicJoinError(errorCode: number, memberId: string): JoinGroupResponse {
    return this.runtime.classicJoinError(errorCode, memberId);
  }
  private classicMemberProtocols(
    member: ConsumerGroupMemberState,
  ): readonly KafkaConsumerGroupClassicProtocol[] | null {
    return this.runtime.classicMemberProtocols(member);
  }
  private resolveConsumerGroupRegexTopicNames(
    group: ConsumerGroupState,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): ReadonlySet<string> | undefined {
    return this.runtime.resolveConsumerGroupRegexTopicNames(group, isTopicAuthorized);
  }
  private rememberResolvedRegexTopicNames(groupId: string, topicNames: ReadonlySet<string> | undefined): void {
    this.runtime.rememberResolvedRegexTopicNames(groupId, topicNames);
  }
  private appendConsumerGroupRecords(
    partition: number,
    writes: readonly ConsumerGroupRecordWrite[],
    classicGroupTombstoneGroupIds?: readonly string[],
  ): Promise<boolean> {
    return this.runtime.appendConsumerGroupRecords(partition, writes, classicGroupTombstoneGroupIds);
  }
  private partitionFor(groupId: string): number { return this.runtime.partitionFor(groupId); }
  private schedulePendingConsumerGroupAssignment(groupId: string): void {
    this.runtime.schedulePendingConsumerGroupAssignment(groupId);
  }
  private cancelClassicSyncTimeout(groupId: string, memberId: string): void {
    this.runtime.cancelClassicSyncTimeout(groupId, memberId);
  }
  private cancelClassicJoinTimeout(groupId: string, memberId: string): void {
    this.runtime.cancelClassicJoinTimeout(groupId, memberId);
  }
  private scheduleClassicSyncTimeout(groupId: string, memberId: string, timeoutMs: number): void {
    this.runtime.scheduleClassicSyncTimeout(groupId, memberId, timeoutMs);
  }
  private hasInvalidConsumerGroupRegex(group: ConsumerGroupState): boolean {
    return this.runtime.hasInvalidConsumerGroupRegex(group);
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
    const validated = this.validateClassicJoinRequest(request, signal);
    if ('error' in validated) {
      return validated.error;
    }
    const identity = this.resolveClassicJoinIdentity(validated);
    if ('error' in identity) {
      return identity.error;
    }
    const state = this.createClassicJoinMutationState(identity);
    const assignmentError = this.computeClassicJoinAssignments(state, isTopicAuthorized);
    if (assignmentError) {
      return assignmentError;
    }
    const downgradeResponse = await this.tryDowngradeClassicJoin(state);
    if (downgradeResponse) {
      return downgradeResponse;
    }
    return this.persistClassicJoin(state);
  }

  private validateClassicJoinRequest(
    request: KafkaJoinGroupRequest & {
      readonly apiVersion?: number;
      readonly clientId?: string;
      readonly clientHost?: string;
    },
    signal: AbortSignal | undefined,
  ): ClassicJoinValidatedRequest | { readonly error: JoinGroupResponse } {
    if (signal?.aborted) {
      return { error: this.classicJoinError(coordinatorNotAvailable, request.memberId) };
    }
    const previous = this.consumerGroups.get(request.groupId);
    if (!previous) {
      return { error: this.classicJoinError(unknownMemberId, request.memberId) };
    }
    if (this.context.consumerGroupMigrationPolicy === 'disabled') {
      return { error: this.classicJoinError(inconsistentGroupProtocol, request.memberId) };
    }
    const rebalanceTimeoutMs = request.rebalanceTimeoutMs ?? request.sessionTimeoutMs;
    if (request.sessionTimeoutMs <= 0 || rebalanceTimeoutMs <= 0) {
      return { error: this.classicJoinError(invalidSessionTimeout, request.memberId) };
    }
    if (request.protocolType !== 'consumer' || request.protocols.length === 0 ||
      request.protocols.some(({ name }) => name.length === 0)) {
      return { error: this.classicJoinError(inconsistentGroupProtocol, request.memberId) };
    }
    return {
      request,
      previous,
      rebalanceTimeoutMs,
      apiVersion: request.apiVersion ?? 1,
      instanceId: request.groupInstanceId ?? null,
    };
  }

  private resolveClassicJoinIdentity(
    validated: ClassicJoinValidatedRequest,
  ): ClassicJoinIdentity | { readonly error: JoinGroupResponse } {
    const { request, previous, instanceId, apiVersion } = validated;
    const memberId = request.memberId.length === 0
      ? this.context.createClassicMemberId()
      : request.memberId;
    if (request.memberId.length > 0) {
      this.context.claimClassicMemberIdReservation(request.groupId, memberId);
    }
    const previousMember = previous.members.get(memberId);
    const previousStaticMember = instanceId === null
      ? undefined
      : [...previous.members.values()].find((member) => member.metadata.instanceId === instanceId);
    if (previousMember && instanceId !== null && previousMember.metadata.instanceId !== instanceId) {
      return { error: this.classicJoinError(fencedInstanceId, memberId) };
    }
    if (previousStaticMember && previousMember && previousStaticMember.metadata.memberId !== memberId) {
      return { error: this.classicJoinError(fencedInstanceId, memberId) };
    }
    if (!previousMember && !previousStaticMember && previous.members.size >= this.consumerMaxGroupSize) {
      return { error: this.classicJoinError(groupMaxSizeReached, memberId) };
    }
    const hasCommonProtocol = this.hasClassicJoinProtocol(previous, request.protocols);
    const responseProtocol = request.protocols[0];
    if (!hasCommonProtocol || !responseProtocol) {
      return { error: this.classicJoinError(inconsistentGroupProtocol, memberId) };
    }
    if (request.memberId.length === 0 && instanceId === null && apiVersion >= 4) {
      const reservedMemberId = this.context.reserveClassicMemberId(request.groupId, request.sessionTimeoutMs);
      return { error: this.classicJoinError(memberIdRequired, reservedMemberId) };
    }
    let subscription: ReturnType<typeof decodeConsumerSubscriptionDetails>;
    try {
      subscription = decodeConsumerSubscriptionDetails(responseProtocol.metadata);
    } catch {
      return { error: this.classicJoinError(inconsistentGroupProtocol, memberId) };
    }
    return { ...validated, memberId, previousMember, previousStaticMember, responseProtocol, subscription };
  }

  private hasClassicJoinProtocol(
    previous: ConsumerGroupState,
    protocols: KafkaJoinGroupRequest['protocols'],
  ): boolean {
    const classicMembers = [...previous.members.values()].filter((member) =>
      member.metadata.classicMemberMetadata !== null);
    return protocols.some(({ name }) => classicMembers.every((member) =>
      this.classicMemberProtocols(member)?.some((protocol) => protocol.name === name) ?? false));
  }

  private createClassicJoinMutationState(identity: ClassicJoinIdentity): ClassicJoinMutationState {
    const { previous, request, previousStaticMember, previousMember, memberId, subscription } = identity;
    const next = cloneConsumerGroupState(previous, request.groupId);
    const previousTarget = previousStaticMember
      ? next.targetAssignments.get(previousStaticMember.metadata.memberId)
      : undefined;
    if (previousStaticMember && previousStaticMember.metadata.memberId !== memberId) {
      next.members.delete(previousStaticMember.metadata.memberId);
      next.targetAssignments.delete(previousStaticMember.metadata.memberId);
      if (previousTarget) {
        next.targetAssignments.set(memberId, previousTarget.map((topic) => ({
          topicId: topic.topicId,
          partitions: [...topic.partitions],
        })));
      }
    }
    const member = previousStaticMember
      ? cloneConsumerGroupMemberState(previousStaticMember, request.groupId, memberId)
      : next.members.get(memberId) ?? newConsumerGroupMemberState(request.groupId, memberId);
    const previousMetadata = previousStaticMember?.metadata ?? previousMember?.metadata;
    const previousCurrentAssignment = previousStaticMember?.currentAssignment ?? previousMember?.currentAssignment;
    member.metadata = {
      ...member.metadata,
      groupId: request.groupId,
      memberId,
      instanceId: identity.instanceId ?? previousMetadata?.instanceId ?? null,
      rackId: subscription.rackId ?? previousMetadata?.rackId ?? null,
      clientId: request.clientId ?? '',
      clientHost: request.clientHost ?? '',
      subscribedTopicNames: [...subscription.topics],
      subscribedTopicRegex: null,
      rebalanceTimeoutMs: identity.rebalanceTimeoutMs,
      serverAssignor: previousMetadata?.serverAssignor ?? null,
      classicMemberMetadata: encodeConsumerGroupClassicMemberMetadata({
        sessionTimeoutMs: request.sessionTimeoutMs,
        supportedProtocols: request.protocols.map(({ name, metadata }) => ({ name, metadata })),
      }),
    };
    this.resetClassicJoinMemberAssignment(identity, member, previousMember, previousStaticMember);
    member.lastHeartbeatAt = Date.now();
    next.members.set(memberId, member);
    const reportedOwnedPartitions = this.classicJoinOwnedPartitions(subscription.ownedPartitions);
    return {
      ...identity,
      next,
      member,
      previousMetadata,
      previousCurrentAssignment,
      previousTarget,
      reportedOwnedPartitions,
      regexTopicNames: undefined,
      groupChanged: false,
    };
  }

  private resetClassicJoinMemberAssignment(
    identity: ClassicJoinIdentity,
    member: ConsumerGroupMemberState,
    previousMember: ConsumerGroupMemberState | undefined,
    previousStaticMember: ConsumerGroupMemberState | undefined,
  ): void {
    if (previousStaticMember && previousStaticMember.metadata.memberId !== identity.memberId) {
      member.currentAssignment = {
        ...previousStaticMember.currentAssignment,
        memberEpoch: 0,
        previousMemberEpoch: 0,
        assignedPartitions: resetConsumerGroupAssignmentEpochsToZero(
          previousStaticMember.currentAssignment.assignedPartitions,
        ),
        partitionsPendingRevocation: [],
      };
    } else if (!previousMember && !previousStaticMember) {
      member.currentAssignment = {
        ...emptyConsumerGroupCurrentAssignment(),
        previousMemberEpoch: -1,
      };
    }
  }

  private classicJoinOwnedPartitions(
    ownedPartitions: ReturnType<typeof decodeConsumerSubscriptionDetails>['ownedPartitions'],
  ): Set<string> {
    const reportedOwnedPartitions = new Set<string>();
    for (const topic of ownedPartitions) {
      const topicId = this.logManager.getTopicId(topic.topic);
      if (topicId === undefined) {
        continue;
      }
      for (const partition of topic.partitions) {
        reportedOwnedPartitions.add(consumerGroupPartitionKey(topicId, partition));
      }
    }
    return reportedOwnedPartitions;
  }

  private computeClassicJoinAssignments(
    state: ClassicJoinMutationState,
    isTopicAuthorized: ((topicName: string) => boolean) | undefined,
  ): JoinGroupResponse | undefined {
    const subscriptionChanged = state.previousMetadata === undefined ||
      !sameStrings(state.previousMetadata.subscribedTopicNames, state.member.metadata.subscribedTopicNames) ||
      state.previousMetadata.subscribedTopicRegex !== state.member.metadata.subscribedTopicRegex ||
      state.previousMetadata.rackId !== state.member.metadata.rackId;
    state.regexTopicNames = this.resolveConsumerGroupRegexTopicNames(state.next, isTopicAuthorized);
    const assignor = selectConsumerGroupAssignor(state.next, null, this.consumerAssignors);
    if (assignor === null) {
      return this.classicJoinError(inconsistentGroupProtocol, state.memberId);
    }
    state.next.metadataHash = computeConsumerGroupMetadataHash(
      state.next, this.logManager, state.regexTopicNames, this.consumerRackAwareAssignmentEnabled,
    );
    const metadataHashChanged = state.next.metadataHash !== state.previous.metadataHash;
    const preserveStaticTarget = state.previousStaticMember !== undefined && state.previousTarget !== undefined &&
      !subscriptionChanged && !metadataHashChanged;
    const computedAssignments = preserveStaticTarget
      ? new Map(state.next.targetAssignments)
      : computeConsumerGroupTargetAssignments(
        state.next, this.logManager, assignor, state.regexTopicNames, this.consumerRackAwareAssignmentEnabled,
      );
    if (!computedAssignments) {
      return this.classicJoinError(invalidRegularExpression, state.memberId);
    }
    state.groupChanged = subscriptionChanged || metadataHashChanged ||
      !consumerGroupTargetAssignmentsEqual(state.next.targetAssignments, computedAssignments);
    if (state.groupChanged) {
      state.next.groupEpoch = Math.max(0, state.next.groupEpoch) + 1;
      state.next.assignmentEpoch = state.next.groupEpoch;
      state.next.assignmentTimestamp = BigInt(Date.now());
    }
    replaceConsumerGroupTargetAssignments(state.next, computedAssignments);
    reconcileConsumerGroupMember(state.next, state.memberId, true, false, state.reportedOwnedPartitions);
    return undefined;
  }

  private async tryDowngradeClassicJoin(state: ClassicJoinMutationState): Promise<JoinGroupResponse | undefined> {
    if (!this.shouldDowngradeClassicJoin(state)) {
      return undefined;
    }
    const downgrade = convertConsumerGroupToClassicGroup(
      state.next,
      [],
      this.logManager,
      this.classicGroupMaxSize,
    );
    if (!downgrade) {
      return undefined;
    }
    const rebalance = state.previous.assignmentEpoch < state.next.groupEpoch;
    if (!await this.context.completeConsumerGroupDowngrade(
      this.partitionFor(state.request.groupId),
      state.previous,
      downgrade.group,
      rebalance,
    )) {
      return this.classicJoinError(coordinatorNotAvailable, state.memberId);
    }
    this.resolvedRegexTopicNames.delete(state.request.groupId);
    return this.classicJoinSuccess(state.member, state.responseProtocol.name);
  }

  private shouldDowngradeClassicJoin(state: ClassicJoinMutationState): boolean {
    return state.previousStaticMember !== undefined &&
      state.previousStaticMember.metadata.memberId !== state.memberId &&
      isConsumerGroupDowngradeEnabled(this.context.consumerGroupMigrationPolicy);
  }

  private async persistClassicJoin(state: ClassicJoinMutationState): Promise<JoinGroupResponse> {
    const writes = this.buildClassicJoinWrites(state);
    const previousResolvedRegexTopicNames = this.resolvedRegexTopicNames.get(state.request.groupId);
    this.rememberResolvedRegexTopicNames(state.request.groupId, state.regexTopicNames);
    if (!await this.appendConsumerGroupRecords(this.partitionFor(state.request.groupId), writes)) {
      this.rememberResolvedRegexTopicNames(state.request.groupId, previousResolvedRegexTopicNames);
      return this.classicJoinError(coordinatorNotAvailable, state.memberId);
    }
    const committed = this.consumerGroups.get(state.request.groupId)?.members.get(state.memberId);
    if (!committed) {
      return this.classicJoinError(coordinatorNotAvailable, state.memberId);
    }
    this.schedulePendingConsumerGroupAssignment(state.request.groupId);
    this.finishClassicJoinMemberReplacement(state);
    this.cancelClassicJoinTimeout(state.request.groupId, state.memberId);
    this.context.touchConsumerGroupMember(state.request.groupId, state.memberId, committed);
    this.scheduleClassicSyncTimeout(state.request.groupId, state.memberId, state.rebalanceTimeoutMs);
    return this.classicJoinSuccess(committed, state.responseProtocol.name);
  }

  private buildClassicJoinWrites(state: ClassicJoinMutationState): ConsumerGroupRecordWrite[] {
    const writes: ConsumerGroupRecordWrite[] = [
      ...(state.groupChanged ? [{
        key: { type: 'group-metadata' as const, groupId: state.request.groupId },
        value: {
          type: 'group-metadata' as const,
          groupEpoch: state.next.groupEpoch,
          metadataHash: state.next.metadataHash,
        },
      }] : []),
      ...(!state.previousMetadata || !consumerGroupMemberMetadataEqual(
        state.previousMetadata,
        state.member.metadata,
      ) ? [{
        key: { type: 'member-metadata' as const, groupId: state.request.groupId, memberId: state.memberId },
        value: state.member.metadata,
      }] : []),
      ...consumerGroupTargetAssignmentWrites(state.previous, state.next),
      ...(state.groupChanged ? [{
        key: { type: 'target-assignment-metadata' as const, groupId: state.request.groupId },
        value: {
          type: 'target-assignment-metadata' as const,
          assignmentEpoch: state.next.assignmentEpoch,
          assignmentTimestamp: state.next.assignmentTimestamp,
        },
      }] : []),
      ...(!state.previousCurrentAssignment || !consumerGroupCurrentAssignmentEqual(
        state.previousCurrentAssignment,
        state.member.currentAssignment,
      ) ? [{
        key: { type: 'current-assignment' as const, groupId: state.request.groupId, memberId: state.memberId },
        value: state.member.currentAssignment,
      }] : []),
    ];
    this.appendClassicMemberTombstones(state, writes);
    return writes;
  }

  private appendClassicMemberTombstones(
    state: ClassicJoinMutationState,
    writes: ConsumerGroupRecordWrite[],
  ): void {
    const previousStaticMember = state.previousStaticMember;
    if (!previousStaticMember || previousStaticMember.metadata.memberId === state.memberId) {
      return;
    }
    const previousMemberId = previousStaticMember.metadata.memberId;
    writes.push(
      { key: { type: 'member-metadata', groupId: state.request.groupId, memberId: previousMemberId }, value: null },
      { key: { type: 'current-assignment', groupId: state.request.groupId, memberId: previousMemberId }, value: null },
    );
  }

  private finishClassicJoinMemberReplacement(state: ClassicJoinMutationState): void {
    const previousMemberId = state.previousStaticMember?.metadata.memberId;
    if (previousMemberId === undefined || previousMemberId === state.memberId) {
      return;
    }
    this.cancelClassicSyncTimeout(state.request.groupId, previousMemberId);
    this.cancelClassicJoinTimeout(state.request.groupId, previousMemberId);
  }

  private classicJoinSuccess(member: ConsumerGroupMemberState, protocolName: string): JoinGroupResponse {
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      generationId: member.currentAssignment.memberEpoch,
      protocolType: 'consumer',
      protocolName,
      leader: '',
      skipAssignment: false,
      memberId: member.metadata.memberId,
      members: [],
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
    const base = this.resolveHeartbeatJoinBase(request);
    if ('error' in base) {
      return base.error;
    }
    const state = this.prepareHeartbeatJoinMember(base, apiVersion, request, clientId, clientHost, partition);
    if ('error' in state) {
      return state.error;
    }
    const assignmentError = this.computeHeartbeatJoinAssignments(state, isTopicAuthorized);
    if (assignmentError) {
      return assignmentError;
    }
    return this.persistHeartbeatJoin(state);
  }

  private resolveHeartbeatJoinBase(
    request: KafkaConsumerGroupHeartbeatRequest,
  ): { readonly error: KafkaConsumerGroupHeartbeatResponse } | {
    readonly previous: ConsumerGroupState | undefined;
    readonly migrationWrites: readonly ConsumerGroupRecordWrite[];
    readonly migratedClassicGroupId: string | undefined;
  } {
    const classicGroup = this.groups.get(request.groupId);
    let previous = this.consumerGroups.get(request.groupId);
    let migrationWrites: readonly ConsumerGroupRecordWrite[] = [];
    let migratedClassicGroupId: string | undefined;
    if (classicGroup?.members.size) {
      if (previous || !isConsumerGroupUpgradeEnabled(this.context.consumerGroupMigrationPolicy) ||
        classicGroup.protocolType !== 'consumer' || classicGroup.members.size > this.consumerMaxGroupSize) {
        return { error: consumerHeartbeatError(groupIdNotFound) };
      }
      const conversion = convertClassicGroupToConsumerGroup(
        classicGroup,
        this.logManager,
        this.consumerMaxGroupSize,
        this.consumerRackAwareAssignmentEnabled,
      );
      if (!conversion) {
        return { error: consumerHeartbeatError(groupIdNotFound) };
      }
      previous = conversion.state;
      migrationWrites = conversion.writes;
      migratedClassicGroupId = classicGroup.groupId;
    }
    return { previous, migrationWrites, migratedClassicGroupId };
  }

  private prepareHeartbeatJoinMember(
    base: {
      readonly previous: ConsumerGroupState | undefined;
      readonly migrationWrites: readonly ConsumerGroupRecordWrite[];
      readonly migratedClassicGroupId: string | undefined;
    },
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): { readonly error: KafkaConsumerGroupHeartbeatResponse } | ConsumerHeartbeatJoinState {
    const previous = base.previous;
    const next = cloneConsumerGroupState(previous, request.groupId);
    const previousStaticMember = this.findHeartbeatStaticMember(next, request.instanceId);
    const previousStaticTarget = previousStaticMember
      ? next.targetAssignments.get(previousStaticMember.metadata.memberId)
      : undefined;
    const previousMember = next.members.get(request.memberId);
    const memberError = this.validateHeartbeatJoinMember(next, request, previousStaticMember, previousMember);
    if (memberError !== undefined) {
      return { error: consumerHeartbeatError(memberError) };
    }
    this.moveHeartbeatStaticTarget(next, request.memberId, previousStaticMember, previousStaticTarget);
    const requestedAssignor = request.serverAssignor ?? previousStaticMember?.metadata.serverAssignor ??
      previousMember?.metadata.serverAssignor ?? null;
    const assignor = selectConsumerGroupAssignor(next, requestedAssignor, this.consumerAssignors, request.memberId);
    if (assignor === null) {
      return { error: consumerHeartbeatError(unsupportedAssignor) };
    }
    const member = this.updateHeartbeatJoinMember(
      request,
      apiVersion,
      clientId,
      clientHost,
      next,
      previousMember,
      previousStaticMember,
    );
    const previousMetadata = previousStaticMember?.metadata ?? previousMember?.metadata;
    const previousCurrentAssignment = previousStaticMember?.currentAssignment ?? previousMember?.currentAssignment;
    const memberSubscriptionChanged = this.heartbeatJoinSubscriptionChanged(previousMetadata, member);
    return {
      apiVersion,
      request,
      clientId,
      clientHost,
      partition,
      previous,
      next,
      migrationWrites: base.migrationWrites,
      migratedClassicGroupId: base.migratedClassicGroupId,
      previousStaticMember,
      previousStaticTarget,
      previousMember,
      member,
      previousMetadata,
      previousCurrentAssignment,
      assignor,
      memberSubscriptionChanged,
      memberMetadataChanged: false,
      regexTopicNames: undefined,
      groupChanged: false,
      responseAssignment: null,
    };
  }

  private findHeartbeatStaticMember(
    group: ConsumerGroupState,
    instanceId: string | null,
  ): ConsumerGroupMemberState | undefined {
    return instanceId === null
      ? undefined
      : [...group.members.values()].find((member) => member.metadata.instanceId === instanceId);
  }

  private validateHeartbeatJoinMember(
    next: ConsumerGroupState,
    request: KafkaConsumerGroupHeartbeatRequest,
    previousStaticMember: ConsumerGroupMemberState | undefined,
    previousMember: ConsumerGroupMemberState | undefined,
  ): number | undefined {
    if (previousStaticMember && previousStaticMember.metadata.classicMemberMetadata === null &&
      previousStaticMember.currentAssignment.memberEpoch !== -2) {
      return unreleasedInstanceId;
    }
    if (previousStaticMember && previousStaticMember.metadata.memberId !== request.memberId &&
      next.members.has(request.memberId)) {
      return fencedInstanceId;
    }
    if (!previousMember && !previousStaticMember && next.members.size >= this.consumerMaxGroupSize) {
      return groupMaxSizeReached;
    }
    return undefined;
  }

  private moveHeartbeatStaticTarget(
    next: ConsumerGroupState,
    memberId: string,
    previousStaticMember: ConsumerGroupMemberState | undefined,
    previousStaticTarget: readonly KafkaConsumerGroupTopicPartitions[] | undefined,
  ): void {
    if (!previousStaticMember) {
      return;
    }
    next.members.delete(previousStaticMember.metadata.memberId);
    next.targetAssignments.delete(previousStaticMember.metadata.memberId);
    if (previousStaticTarget) {
      next.targetAssignments.set(memberId, previousStaticTarget.map((topic) => ({
        topicId: topic.topicId,
        partitions: [...topic.partitions],
      })));
    }
  }

  private updateHeartbeatJoinMember(
    request: KafkaConsumerGroupHeartbeatRequest,
    apiVersion: number,
    clientId: string,
    clientHost: string,
    next: ConsumerGroupState,
    previousMember: ConsumerGroupMemberState | undefined,
    previousStaticMember: ConsumerGroupMemberState | undefined,
  ): ConsumerGroupMemberState {
    const member = previousStaticMember
      ? cloneConsumerGroupMemberState(previousStaticMember, request.groupId, request.memberId)
      : previousMember ?? newConsumerGroupMemberState(request.groupId, request.memberId);
    const previousMetadata = previousStaticMember?.metadata ?? previousMember?.metadata;
    member.metadata = {
      ...updateConsumerGroupMemberMetadata(
        previousMetadata ?? member.metadata,
        request,
        apiVersion,
        clientId,
        clientHost,
      ),
      groupId: request.groupId,
      memberId: request.memberId,
      classicMemberMetadata: null,
    };
    this.resetHeartbeatJoinAssignment(member, previousMember, previousStaticMember);
    member.lastHeartbeatAt = Date.now();
    next.members.set(request.memberId, member);
    return member;
  }

  private resetHeartbeatJoinAssignment(
    member: ConsumerGroupMemberState,
    previousMember: ConsumerGroupMemberState | undefined,
    previousStaticMember: ConsumerGroupMemberState | undefined,
  ): void {
    if (previousStaticMember) {
      member.currentAssignment = {
        ...previousStaticMember.currentAssignment,
        memberEpoch: 0,
        previousMemberEpoch: 0,
        assignedPartitions: resetConsumerGroupAssignmentEpochsToZero(
          previousStaticMember.currentAssignment.assignedPartitions,
        ),
        partitionsPendingRevocation: [],
      };
    } else if (!previousMember) {
      member.currentAssignment = {
        ...emptyConsumerGroupCurrentAssignment(),
        previousMemberEpoch: -1,
      };
    }
  }

  private heartbeatJoinSubscriptionChanged(
    previousMetadata: ConsumerGroupMemberState['metadata'] | undefined,
    member: ConsumerGroupMemberState,
  ): boolean {
    return previousMetadata === undefined ||
      !sameStrings(previousMetadata.subscribedTopicNames, member.metadata.subscribedTopicNames) ||
      previousMetadata.subscribedTopicRegex !== member.metadata.subscribedTopicRegex ||
      previousMetadata.serverAssignor !== member.metadata.serverAssignor ||
      previousMetadata.rackId !== member.metadata.rackId;
  }

  private computeHeartbeatJoinAssignments(
    state: ConsumerHeartbeatJoinState,
    isTopicAuthorized: ((topicName: string) => boolean) | undefined,
  ): KafkaConsumerGroupHeartbeatResponse | undefined {
    state.regexTopicNames = this.resolveConsumerGroupRegexTopicNames(state.next, isTopicAuthorized);
    state.next.metadataHash = computeConsumerGroupMetadataHash(
      state.next, this.logManager, state.regexTopicNames, this.consumerRackAwareAssignmentEnabled,
    );
    const metadataHashChanged = state.next.metadataHash !== (state.previous?.metadataHash ?? 0n);
    const preserveStaticTarget = state.previousStaticMember !== undefined && state.previousStaticTarget !== undefined &&
      !state.memberSubscriptionChanged && !metadataHashChanged;
    const computedAssignments = preserveStaticTarget
      ? new Map(state.next.targetAssignments)
      : computeConsumerGroupTargetAssignments(
        state.next, this.logManager, state.assignor, state.regexTopicNames, this.consumerRackAwareAssignmentEnabled,
      );
    if (!computedAssignments) {
      return consumerHeartbeatError(invalidRegularExpression);
    }
    state.groupChanged = state.memberSubscriptionChanged || metadataHashChanged ||
      !consumerGroupTargetAssignmentsEqual(state.next.targetAssignments, computedAssignments);
    state.memberMetadataChanged = state.previousMetadata === undefined ||
      !consumerGroupMemberMetadataEqual(state.previousMetadata, state.member.metadata);
    if (state.groupChanged) {
      state.next.groupEpoch = Math.max(0, state.next.groupEpoch) + 1;
      state.next.assignmentEpoch = state.next.groupEpoch;
      state.next.assignmentTimestamp = BigInt(Date.now());
    }
    replaceConsumerGroupTargetAssignments(state.next, computedAssignments);
    const reportedOwnedPartitions = state.request.topicPartitions === null
      ? null
      : new Set(flattenConsumerGroupPartitions(state.request.topicPartitions)
        .map(({ topicId, partition }) => consumerGroupPartitionKey(topicId, partition)));
    state.responseAssignment = reconcileConsumerGroupMember(
      state.next,
      state.request.memberId,
      true,
      false,
      reportedOwnedPartitions,
    );
    return undefined;
  }

  private buildHeartbeatJoinWrites(state: ConsumerHeartbeatJoinState): ConsumerGroupRecordWrite[] {
    const { request, next, previous, member } = state;
    const writes: ConsumerGroupRecordWrite[] = [
      ...state.migrationWrites,
      ...(state.groupChanged ? [{
        key: { type: 'group-metadata' as const, groupId: request.groupId },
        value: { type: 'group-metadata' as const, groupEpoch: next.groupEpoch, metadataHash: next.metadataHash },
      }] : []),
      ...(state.memberMetadataChanged ? [{
        key: { type: 'member-metadata' as const, groupId: request.groupId, memberId: request.memberId },
        value: member.metadata,
      }] : []),
      ...consumerGroupTargetAssignmentWrites(previous, next),
      ...(state.groupChanged ? [{
        key: { type: 'target-assignment-metadata' as const, groupId: request.groupId },
        value: {
          type: 'target-assignment-metadata' as const,
          assignmentEpoch: next.assignmentEpoch,
          assignmentTimestamp: next.assignmentTimestamp,
        },
      }] : []),
      ...(!state.previousCurrentAssignment || !consumerGroupCurrentAssignmentEqual(
        state.previousCurrentAssignment,
        member.currentAssignment,
      ) ? [{
        key: { type: 'current-assignment' as const, groupId: request.groupId, memberId: request.memberId },
        value: member.currentAssignment,
      }] : []),
    ];
    this.appendHeartbeatJoinTombstones(state, writes);
    return writes;
  }

  private appendHeartbeatJoinTombstones(state: ConsumerHeartbeatJoinState, writes: ConsumerGroupRecordWrite[]): void {
    const previousMember = state.previousStaticMember;
    if (!previousMember || previousMember.metadata.memberId === state.request.memberId) {
      return;
    }
    const memberId = previousMember.metadata.memberId;
    writes.push(
      { key: { type: 'member-metadata', groupId: state.request.groupId, memberId }, value: null },
      { key: { type: 'current-assignment', groupId: state.request.groupId, memberId }, value: null },
    );
  }

  private async persistHeartbeatJoin(
    state: ConsumerHeartbeatJoinState,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    const previousResolvedRegexTopicNames = this.resolvedRegexTopicNames.get(state.request.groupId);
    this.rememberResolvedRegexTopicNames(state.request.groupId, state.regexTopicNames);
    if (!await this.appendConsumerGroupRecords(
      state.partition,
      this.buildHeartbeatJoinWrites(state),
      state.migratedClassicGroupId === undefined ? [] : [state.migratedClassicGroupId],
    )) {
      this.rememberResolvedRegexTopicNames(state.request.groupId, previousResolvedRegexTopicNames);
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    const committedGroup = this.consumerGroups.get(state.request.groupId);
    const committed = committedGroup?.members.get(state.request.memberId);
    if (!committed || !committedGroup) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    this.finishHeartbeatJoinTimers(state);
    for (const [memberId, member] of committedGroup.members) {
      if (state.migratedClassicGroupId !== undefined || memberId === state.request.memberId) {
        this.context.touchConsumerGroupMember(state.request.groupId, memberId, member);
      }
    }
    return consumerHeartbeatSuccess(committed, state.responseAssignment, this.consumerHeartbeatIntervalMs);
  }

  private finishHeartbeatJoinTimers(state: ConsumerHeartbeatJoinState): void {
    this.schedulePendingConsumerGroupAssignment(state.request.groupId);
    this.cancelClassicSyncTimeout(state.request.groupId, state.request.memberId);
    this.cancelClassicJoinTimeout(state.request.groupId, state.request.memberId);
    const previousMemberId = state.previousStaticMember?.metadata.memberId;
    if (previousMemberId !== undefined && previousMemberId !== state.request.memberId) {
      this.cancelClassicSyncTimeout(state.request.groupId, previousMemberId);
      this.cancelClassicJoinTimeout(state.request.groupId, previousMemberId);
    }
  }

  async updateConsumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    const validated = this.validateHeartbeatUpdateRequest(request);
    if ('error' in validated) {
      return validated.error;
    }
    const prepared = this.prepareHeartbeatUpdateState(
      validated,
      apiVersion,
      request,
      clientId,
      clientHost,
      partition,
      isTopicAuthorized,
    );
    if ('error' in prepared) {
      return prepared.error;
    }
    const assignmentError = this.computeHeartbeatUpdateAssignments(prepared);
    if (assignmentError) {
      return assignmentError;
    }
    return this.persistHeartbeatUpdate(prepared);
  }

  private validateHeartbeatUpdateRequest(
    request: KafkaConsumerGroupHeartbeatRequest,
  ): { readonly error: KafkaConsumerGroupHeartbeatResponse } | {
    readonly previous: ConsumerGroupState;
    readonly previousMember: ConsumerGroupMemberState;
    readonly retryingPreviousEpoch: boolean;
    readonly normalizedReportedPartitions: readonly KafkaConsumerGroupTopicPartitions[] | null;
  } {
    const previous = this.consumerGroups.get(request.groupId);
    if (!previous) {
      return { error: consumerHeartbeatError(groupIdNotFound) };
    }
    const previousMember = previous.members.get(request.memberId);
    if (!previousMember) {
      return { error: consumerHeartbeatError(unknownMemberId) };
    }
    const currentEpoch = previousMember.currentAssignment.memberEpoch;
    if (request.memberEpoch > currentEpoch) {
      return { error: consumerHeartbeatError(fencedMemberEpoch) };
    }
    const reportedPartitions = request.topicPartitions;
    const retryingPreviousEpoch = request.memberEpoch < currentEpoch;
    if (this.isInvalidHeartbeatEpochRetry(
      request.memberEpoch,
      previousMember,
      retryingPreviousEpoch,
      reportedPartitions,
    )) {
      return { error: consumerHeartbeatError(fencedMemberEpoch) };
    }
    const normalizedReportedPartitions = reportedPartitions === null
      ? null
      : validateConsumerGroupOwnedPartitions(reportedPartitions, previousMember, previous, this.logManager);
    if (typeof normalizedReportedPartitions === 'number') {
      return { error: consumerHeartbeatError(normalizedReportedPartitions) };
    }
    if (this.hasInvalidConsumerGroupRegex(previous)) {
      return { error: consumerHeartbeatError(invalidRegularExpression) };
    }
    return { previous, previousMember, retryingPreviousEpoch, normalizedReportedPartitions };
  }

  private isInvalidHeartbeatEpochRetry(
    memberEpoch: number,
    member: ConsumerGroupMemberState,
    retryingPreviousEpoch: boolean,
    reportedPartitions: KafkaConsumerGroupHeartbeatRequest['topicPartitions'],
  ): boolean {
    return retryingPreviousEpoch && (
      memberEpoch !== member.currentAssignment.previousMemberEpoch ||
      reportedPartitions === null ||
      !isConsumerGroupPartitionSubset(reportedPartitions, member.currentAssignment.assignedPartitions)
    );
  }

  private prepareHeartbeatUpdateState(
    validated: {
      readonly previous: ConsumerGroupState;
      readonly previousMember: ConsumerGroupMemberState;
      readonly retryingPreviousEpoch: boolean;
      readonly normalizedReportedPartitions: readonly KafkaConsumerGroupTopicPartitions[] | null;
    },
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
    isTopicAuthorized: ((topicName: string) => boolean) | undefined,
  ): { readonly error: KafkaConsumerGroupHeartbeatResponse } | ConsumerHeartbeatUpdateState {
    const { previous, previousMember, retryingPreviousEpoch, normalizedReportedPartitions } = validated;
    const next = cloneConsumerGroupState(previous, request.groupId);
    const member = next.members.get(request.memberId);
    if (!member) {
      return { error: consumerHeartbeatError(unknownMemberId) };
    }
    const previousAssignor = selectConsumerGroupAssignor(previous, null, this.consumerAssignors);
    const updatedMetadata = {
      ...updateConsumerGroupMemberMetadata(member.metadata, request, apiVersion, clientId, clientHost),
      classicMemberMetadata: null,
    };
    const memberMetadataChanged = !consumerGroupMemberMetadataEqual(member.metadata, updatedMetadata);
    const subscriptionChanged = !sameStrings(member.metadata.subscribedTopicNames, updatedMetadata.subscribedTopicNames) ||
      member.metadata.subscribedTopicRegex !== updatedMetadata.subscribedTopicRegex;
    member.metadata = updatedMetadata;
    const regexTopicNames = this.resolveConsumerGroupRegexTopicNames(next, isTopicAuthorized);
    const assignor = selectConsumerGroupAssignor(next, null, this.consumerAssignors);
    if (assignor === null) {
      return { error: consumerHeartbeatError(unsupportedAssignor) };
    }
    return {
      request,
      partition,
      previous,
      previousMember,
      retryingPreviousEpoch,
      normalizedReportedPartitions,
      next,
      member,
      previousAssignor,
      memberMetadataChanged,
      subscriptionChanged,
      regexTopicNames,
      assignor,
      topicMetadataRevision: 0n,
      metadataHashRefreshedAtMs: 0,
      groupChanged: false,
      responseAssignment: null,
    };
  }

  private computeHeartbeatUpdateAssignments(
    state: ConsumerHeartbeatUpdateState,
  ): KafkaConsumerGroupHeartbeatResponse | undefined {
    const metadataHashState = this.refreshHeartbeatUpdateMetadataHash(state);
    state.topicMetadataRevision = metadataHashState.topicMetadataRevision;
    state.metadataHashRefreshedAtMs = metadataHashState.refreshedAtMs;
    state.next.metadataHash = metadataHashState.hash;
    const assignorChanged = state.previousAssignor !== state.assignor;
    const assignmentsNeedRecompute = state.subscriptionChanged || assignorChanged || metadataHashState.changed;
    const candidateAssignments = assignmentsNeedRecompute
      ? computeConsumerGroupTargetAssignments(
        state.next, this.logManager, state.assignor, state.regexTopicNames, this.consumerRackAwareAssignmentEnabled,
      )
      : new Map(state.next.targetAssignments);
    if (!candidateAssignments) {
      return consumerHeartbeatError(invalidRegularExpression);
    }
    const targetChanged = !consumerGroupTargetAssignmentsEqual(state.next.targetAssignments, candidateAssignments);
    state.groupChanged = state.subscriptionChanged || assignorChanged || targetChanged || metadataHashState.changed;
    if (state.groupChanged) {
      state.next.groupEpoch += 1;
      state.next.assignmentEpoch = state.next.groupEpoch;
      state.next.assignmentTimestamp = BigInt(Date.now());
      replaceConsumerGroupTargetAssignments(state.next, candidateAssignments);
    }
    state.responseAssignment = this.reconcileHeartbeatUpdateMember(state);
    return undefined;
  }

  private refreshHeartbeatUpdateMetadataHash(
    state: ConsumerHeartbeatUpdateState,
  ): {
    readonly hash: bigint;
    readonly refreshedAtMs: number;
    readonly changed: boolean;
    readonly topicMetadataRevision: bigint;
  } {
    const now = Date.now();
    const cachedHash = this.metadataHashCache.get(state.previous);
    const topicMetadataRevision = this.logManager.topicMetadataRevision;
    const hasRegexSubscription = state.regexTopicNames !== undefined;
    const shouldRefresh = state.subscriptionChanged || hasRegexSubscription || !cachedHash ||
      cachedHash.groupEpoch !== state.previous.groupEpoch ||
      cachedHash.topicMetadataRevision !== topicMetadataRevision ||
      now - cachedHash.refreshedAtMs >= consumerGroupMetadataHashRefreshIntervalMs;
    const refreshedAtMs = shouldRefresh ? now : cachedHash.refreshedAtMs;
    const hash = shouldRefresh
      ? computeConsumerGroupMetadataHash(
        state.next, this.logManager, state.regexTopicNames, this.consumerRackAwareAssignmentEnabled,
      )
      : state.previous.metadataHash;
    return {
      hash,
      refreshedAtMs,
      changed: hash !== state.previous.metadataHash,
      topicMetadataRevision,
    };
  }

  private reconcileHeartbeatUpdateMember(state: ConsumerHeartbeatUpdateState): KafkaConsumerGroupAssignment | null {
    const reportedOwnedPartitions = state.normalizedReportedPartitions === null
      ? null
      : new Set(flattenConsumerGroupPartitions(state.normalizedReportedPartitions)
        .map(({ topicId, partition }) => consumerGroupPartitionKey(topicId, partition)));
    return reconcileConsumerGroupMember(
      state.next,
      state.request.memberId,
      false,
      state.retryingPreviousEpoch,
      reportedOwnedPartitions,
    );
  }

  private buildHeartbeatUpdateWrites(state: ConsumerHeartbeatUpdateState): ConsumerGroupRecordWrite[] {
    const writes: ConsumerGroupRecordWrite[] = [];
    if (state.memberMetadataChanged) {
      writes.push({
        key: { type: 'member-metadata', groupId: state.request.groupId, memberId: state.request.memberId },
        value: state.member.metadata,
      });
    }
    if (state.groupChanged) {
      this.appendHeartbeatUpdateGroupWrites(state, writes);
    }
    if (!consumerGroupCurrentAssignmentEqual(state.previousMember.currentAssignment, state.member.currentAssignment)) {
      writes.push({
        key: { type: 'current-assignment', groupId: state.request.groupId, memberId: state.request.memberId },
        value: state.member.currentAssignment,
      });
    }
    return writes;
  }

  private appendHeartbeatUpdateGroupWrites(
    state: ConsumerHeartbeatUpdateState,
    writes: ConsumerGroupRecordWrite[],
  ): void {
    writes.push({
      key: { type: 'group-metadata', groupId: state.request.groupId },
      value: { type: 'group-metadata', groupEpoch: state.next.groupEpoch, metadataHash: state.next.metadataHash },
    });
    for (const write of consumerGroupTargetAssignmentWrites(state.previous, state.next)) {
      writes.push(write);
    }
    writes.push({
      key: { type: 'target-assignment-metadata', groupId: state.request.groupId },
      value: {
        type: 'target-assignment-metadata',
        assignmentEpoch: state.next.assignmentEpoch,
        assignmentTimestamp: state.next.assignmentTimestamp,
      },
    });
  }

  private async persistHeartbeatUpdate(
    state: ConsumerHeartbeatUpdateState,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    const previousResolvedRegexTopicNames = this.resolvedRegexTopicNames.get(state.request.groupId);
    this.rememberResolvedRegexTopicNames(state.request.groupId, state.regexTopicNames);
    if (!await this.appendConsumerGroupRecords(state.partition, this.buildHeartbeatUpdateWrites(state))) {
      this.rememberResolvedRegexTopicNames(state.request.groupId, previousResolvedRegexTopicNames);
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    const committedGroup = this.consumerGroups.get(state.request.groupId);
    const committed = committedGroup?.members.get(state.request.memberId);
    if (!committed || !committedGroup) {
      return consumerHeartbeatError(coordinatorNotAvailable);
    }
    this.cancelClassicSyncTimeout(state.request.groupId, state.request.memberId);
    this.cancelClassicJoinTimeout(state.request.groupId, state.request.memberId);
    this.metadataHashCache.set(committedGroup, {
      groupEpoch: committedGroup.groupEpoch,
      topicMetadataRevision: state.topicMetadataRevision,
      refreshedAtMs: state.metadataHashRefreshedAtMs,
    });
    this.schedulePendingConsumerGroupAssignment(state.request.groupId);
    this.context.touchConsumerGroupMember(state.request.groupId, state.request.memberId, committed);
    return consumerHeartbeatSuccess(committed, state.responseAssignment, this.consumerHeartbeatIntervalMs);
  }

}
