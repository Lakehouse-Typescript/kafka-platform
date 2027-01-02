/// <reference lib="esnext.disposable" preserve="true" />
import { illegalGeneration, memberIdRequired, rebalanceInProgress, unknownMemberId } from '../protocol/error-codes.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import type { KafkaMetadata } from '../protocol/metadata.js';
import { consumerGroupHeartbeatApiKey, decodeConsumerGroupHeartbeatResponse, encodeConsumerGroupHeartbeatRequest, type KafkaConsumerGroupTopicPartitions, type KafkaConsumerGroupHeartbeatResponse } from '../protocol/consumer-group.js';
import { emitKafkaLog } from '../observability.js';
import { brokerError, decodeConsumerAssignmentDetails, decodeConsumerSubscriptionDetails, decodeHeartbeatResponse, decodeHeartbeatResponseV0, decodeJoinGroupResponse, decodeLeaveGroupResponse, decodeSyncGroupResponse, decodeSyncGroupResponseV0, encodeConsumerAssignment, encodeConsumerAssignmentV0, encodeConsumerSubscriptionV0, encodeConsumerSubscriptionV1, encodeConsumerSubscriptionV3, encodeHeartbeatRequest, encodeHeartbeatRequestV0, encodeJoinGroupRequest, encodeLeaveGroupRequest, encodeSyncGroupRequest, encodeSyncGroupRequestV0, heartbeatApiKey, joinGroupApiKey, leaveGroupApiKey, syncGroupApiKey, type KafkaCoordinator } from '../protocol/consumer.js';
import { KafkaDecoder, KafkaEncoder } from '../protocol/codec.js';
import { assignRangePartitions, assignRoundRobinPartitions, assignStickyPartitions, decodeStickyAssignorUserData, encodeStickyAssignorUserData, consumerAssignmentsEqual, consumerGroupAssignmentsEqual, coordinatorErrorCodes, defaultConsumerCloseTimeoutMs, deduplicateConsumerAssignments, isKafkaTransportFailure, mergeConsumerGroupAssignments, partitionDifference, partitionKey, throwIfAborted, waitForAbort } from './kafka-consumer-shared.js';
import type {
  KafkaConsumerCloseOptions,
  KafkaConsumerGroupMembershipOperation,
  KafkaConsumerPartition,
  KafkaConsumerRebalanceListener,
} from './kafka-consumer-shared.js';
import { KafkaConsumerBase } from './kafka-consumer-base.js';
import { performance } from 'node:perf_hooks';

type KafkaConsumerCloseOutcome = { readonly failed: false } | { readonly failed: true; readonly error: unknown };

function isRetryableClassicGroupSync(cause: unknown): boolean {
  return isKafkaTransportFailure(cause) ||
    (cause instanceof KafkaBrokerError && isRetryableClassicGroupError(cause.errorCode));
}

function isRetryableClassicGroupError(errorCode: number): boolean {
  return coordinatorErrorCodes.has(errorCode) ||
    [illegalGeneration, unknownMemberId, rebalanceInProgress].includes(errorCode);
}

interface KafkaConsumerCloseTimeout {
  pause(): void;
  resume(): void;
}

function resolveConsumerCloseOptions(
  options: KafkaConsumerCloseOptions,
): { readonly timeoutMs: number; readonly groupMembershipOperation: KafkaConsumerGroupMembershipOperation } {
  if (options === null || typeof options !== 'object' || Array.isArray(options)) {
    throw new KafkaProtocolError('Kafka consumer close options must be an object');
  }
  const groupMembershipOperation = options.groupMembershipOperation ?? 'DEFAULT';
  if (groupMembershipOperation !== 'DEFAULT' && groupMembershipOperation !== 'LEAVE_GROUP' &&
    groupMembershipOperation !== 'REMAIN_IN_GROUP') {
    throw new KafkaProtocolError(
      'Kafka consumer groupMembershipOperation must be DEFAULT, LEAVE_GROUP, or REMAIN_IN_GROUP',
    );
  }
  const timeoutMs = options.timeoutMs ?? defaultConsumerCloseTimeoutMs;
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka consumer close timeout must be a non-negative INT32');
  }
  return { timeoutMs, groupMembershipOperation };
}

function groupConsumerPartitions(partitions: readonly KafkaConsumerPartition[]) {
  const grouped = new Map<string, number[]>();
  for (const { topic, partition } of partitions) {
    const topicPartitions = grouped.get(topic) ?? [];
    topicPartitions.push(partition);
    grouped.set(topic, topicPartitions);
  }
  return [...grouped].map(([topic, topicPartitions]) => ({ topic, partitions: topicPartitions }));
}

function cooperativeStickyGeneration(userData: Uint8Array | null): number {
  if (userData === null || userData.byteLength !== 4) {
    return -1;
  }
  const generationId = new KafkaDecoder(userData).readInt32();
  return generationId < -1 ? -1 : generationId;
}

function deferCooperativeStickyTransfers(
  assignments: ReadonlyMap<string, readonly { readonly topic: string; readonly partitions: readonly number[] }[]>,
  previousAssignments: ReadonlyMap<string, ReturnType<typeof decodeStickyAssignorUserData>>,
): Map<string, { topic: string; partitions: number[] }[]> {
  const previousOwners = new Map<string, Set<string>>();
  for (const [memberId, assignment] of previousAssignments) {
    for (const partition of assignment.partitions) {
      const key = partitionKey(partition.topic, partition.partition);
      const owners = previousOwners.get(key) ?? new Set<string>();
      owners.add(memberId);
      previousOwners.set(key, owners);
    }
  }

  const targetOwners = new Map<string, string>();
  for (const [memberId, topics] of assignments) {
    for (const { topic, partitions } of topics) {
      for (const partition of partitions) {
        targetOwners.set(partitionKey(topic, partition), memberId);
      }
    }
  }

  const deferred = new Set<string>();
  for (const [key, targetOwner] of targetOwners) {
    const owners = previousOwners.get(key) ?? new Set<string>();
    const hasRevocation = [...owners].some((owner) => owner !== targetOwner);
    if (hasRevocation && !owners.has(targetOwner)) {
      deferred.add(key);
    }
  }

  return new Map([...assignments].map(([memberId, topics]) => [
    memberId,
    topics.map(({ topic, partitions }) => ({
      topic,
      partitions: partitions.filter((partition) => !deferred.has(partitionKey(topic, partition))),
    })),
  ]));
}

export abstract class KafkaConsumerGroup extends KafkaConsumerBase {
  protected readonly closeController = new AbortController();

  private closeOperation: Promise<void> | undefined;

  private unsubscribeOperation: Promise<void> | undefined;

  private closeTimeoutState: KafkaConsumerCloseTimeout | undefined;

  private pollTimeoutTimer: ReturnType<typeof setTimeout> | undefined;

  private pollTimeoutTask: Promise<void> | undefined;

  private pollActivityCount = 0;

  private lastPollAt = performance.now();

  private stickyAssignorUserData: Uint8Array | null = null;

  private cooperativeStickyGenerationId = -1;

  unsubscribe(): Promise<void> {
    this.assertOpen();
    if (this.rebalanceCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot unsubscribe while a rebalance callback is running');
    }
    if (this.unsubscribeOperation) {
      return this.unsubscribeOperation;
    }
    this.unsubscribePending = true;
    const operation = this.pollQueue.then(async () => {
      if (this.closed) {
        return;
      }
      this.stopHeartbeats();
      await this.heartbeatTask;
      await this.pollTimeoutTask;
      this.heartbeatTask = undefined;
      let callbackError: unknown;
      let leaveError: unknown;
      try {
        await this.drainPendingRebalanceCallbacks();
        if (!this.manualAssignmentActive && this.currentAssignment.length > 0) {
          await this.notifyRebalanceListener('onPartitionsRevoked', this.currentAssignment);
        }
      } catch (error) {
        callbackError = error;
      }
      try {
        await this.leaveGroup(false);
      } catch (error) {
        leaveError = error;
      }
      this.replaceConsumerGroupNameAssignment([]);
      this.subscribedTopics = [];
      this.subscribedTopicRegex = null;
      this.localTopicPattern = undefined;
      this.lastReportedConsumerGroupTopicRegex = undefined;
      this.manualAssignmentActive = false;
      this.consumerGroupAssignment = [];
      this.unresolvedConsumerGroupAssignment = [];
      this.pendingConsumerGroupAssignment = undefined;
      this.pendingLostPartitions = [];
      this.memberEpoch = 0;
      this.consumerGroupJoined = false;
      this.rejoinReason = null;
      if (this.groupProtocol === 'classic') {
        this.generationId = -1;
        this.memberId = '';
      }
      this.needsRejoin = true;
      this.heartbeatError = undefined;
      if (callbackError !== undefined) {
        throw callbackError;
      }
      if (leaveError !== undefined) {
        throw leaveError;
      }
    });
    const trackedOperation = operation.finally(() => {
      this.unsubscribePending = false;
      if (this.unsubscribeOperation === trackedOperation) {
        this.unsubscribeOperation = undefined;
      }
    });
    this.unsubscribeOperation = trackedOperation;
    this.pollQueue = trackedOperation.then(() => undefined, () => undefined);
    return trackedOperation;
  }

  private async joinCoordinator(retryDeadline: number, signal?: AbortSignal): Promise<KafkaCoordinator> {
    if (!this.currentCoordinator) {
      this.currentCoordinator = await this.findCoordinator(retryDeadline, signal);
    }
    const coordinator = this.currentCoordinator;
    if (!coordinator) {
      throw new KafkaTransportError('Kafka group coordinator is unavailable');
    }
    return coordinator;
  }

  protected async joinAndSync(signal?: AbortSignal): Promise<void> {
    const rebalanceStartedAt = performance.now();
    this.stopHeartbeats();
    await waitForAbort(this.heartbeatTask ?? Promise.resolve(), signal);
    throwIfAborted(signal);
    this.heartbeatTask = undefined;
    let callbackFailed = false;
    let callbackError: unknown;
    const cooperative = this.cooperativeClassicGroupProtocol;
    const previouslyAssigned = [...this.currentAssignment];
    const previousCallbacks = await this.prepareClassicGroupRebalance(
      cooperative,
      previouslyAssigned,
      signal,
    );
    callbackFailed = previousCallbacks.failed;
    callbackError = previousCallbacks.error;
    const retryDeadline = Date.now() + this.sessionTimeoutMs;
    let retryBackoffMs = 25;
    let lastCoordinatorError: Error | undefined;
    let joined: ReturnType<typeof decodeJoinGroupResponse> | undefined;
    let syncedAssignment: Uint8Array | undefined;
    let receivedMemberId = false;
    while (true) {
      const coordinator = await this.joinCoordinator(retryDeadline, signal);
      const requestJoinGroup = () => this.requestBrokerWithVersion(
        coordinator,
        joinGroupApiKey,
        { minimum: this.groupInstanceId === null ? 1 : 5, maximum: 8 },
        (apiVersion) => encodeJoinGroupRequest(apiVersion, {
          groupId: this.groupId,
          sessionTimeoutMs: this.sessionTimeoutMs,
          rebalanceTimeoutMs: this.rebalanceTimeoutMs,
          memberId: this.memberId,
          groupInstanceId: this.groupInstanceId,
          protocolType: 'consumer',
          protocols: this.classicGroupAssignor === undefined
            ? this.partitionAssignmentStrategies.map((strategy) => ({
              name: strategy,
              metadata: (() => {
                let userData: Uint8Array | null = null;
                if (strategy === 'cooperative-sticky') {
                  userData = new KafkaEncoder().writeInt32(this.cooperativeStickyGenerationId).toUint8Array();
                } else if (strategy === 'sticky') {
                  userData = this.stickyAssignorUserData;
                }
                const ownedPartitions = strategy === 'cooperative-sticky' && cooperative
                  ? groupConsumerPartitions(previouslyAssigned)
                  : [];
                if (this.rackId !== null) {
                  return encodeConsumerSubscriptionV3(
                    this.subscribedTopics,
                    userData,
                    ownedPartitions,
                    strategy === 'cooperative-sticky' ? this.cooperativeStickyGenerationId : this.generationId,
                    this.rackId,
                  );
                }
                return strategy === 'cooperative-sticky'
                  ? encodeConsumerSubscriptionV1(this.subscribedTopics, userData, ownedPartitions)
                  : encodeConsumerSubscriptionV0(this.subscribedTopics, userData);
              })(),
            }))
            : [{
              name: this.classicGroupAssignor.name,
              metadata: encodeConsumerSubscriptionV3(
                this.subscribedTopics,
                this.classicGroupAssignor.subscriptionUserData(),
                [],
                this.generationId,
                this.rackId,
              ),
            }],
          reason: this.rejoinReason,
        }),
        this.joinGroupMinimumTimeoutMs,
        signal,
      );
      let joinResult: Awaited<ReturnType<typeof requestJoinGroup>> | undefined;
      try {
        joinResult = await requestJoinGroup();
      } catch (cause) {
        throwIfAborted(signal);
        if (!isKafkaTransportFailure(cause)) {
          throw cause;
        }
        this.currentCoordinator = undefined;
        lastCoordinatorError = cause instanceof Error
          ? cause
          : new KafkaTransportError('Kafka JoinGroup request failed', { cause });
        const remainingMs = retryDeadline - Date.now();
        if (remainingMs <= 0) {
          break;
        }
        await waitForAbort(
          new Promise<void>((resolve) => setTimeout(resolve, Math.min(retryBackoffMs, remainingMs))),
          signal,
        );
        retryBackoffMs = Math.min(retryBackoffMs * 2, 1_000);
        continue;
      }
      if (!joinResult) {
        continue;
      }
      const { response: joinResponse, apiVersion: joinApiVersion } = joinResult;
      joined = decodeJoinGroupResponse(joinApiVersion, joinResponse.body);
      const assignedId = joined.errorCode === memberIdRequired && joined.memberId.length > 0;
      if (assignedId || isRetryableClassicGroupError(joined.errorCode)) {
        lastCoordinatorError = brokerError(joined.errorCode, 'JoinGroup');
        if (assignedId) {
          this.memberId = joined.memberId;
          if (!receivedMemberId && Date.now() < retryDeadline) {
            receivedMemberId = true;
            continue;
          }
        } else {
          await this.handleCoordinatorError(joined.errorCode);
        }
        joined = undefined;
        const remainingMs = retryDeadline - Date.now();
        if (remainingMs <= 0) {
          break;
        }
        await waitForAbort(
          new Promise<void>((resolve) => setTimeout(resolve, Math.min(retryBackoffMs, remainingMs))),
          signal,
        );
        retryBackoffMs = Math.min(retryBackoffMs * 2, 1_000);
        continue;
      }
      if (joined.errorCode === 0) {
        try {
          syncedAssignment = await this.syncJoinedConsumerGroup(joined, signal);
        } catch (cause) {
          await this.waitForClassicGroupSyncRetry(cause, retryDeadline, retryBackoffMs, signal);
          joined = undefined;
          retryBackoffMs = Math.min(retryBackoffMs * 2, 1_000);
          continue;
        }
      }
      break;
    }
    if (!joined) {
      if (lastCoordinatorError) {
        throw lastCoordinatorError;
      }
      throw new KafkaProtocolError('Kafka JoinGroup did not return a response');
    }
    if (joined.errorCode === 0) {
      this.rejoinReason = null;
    }
    const assignment = syncedAssignment ?? await this.syncJoinedConsumerGroup(joined, signal);
    const assignmentCallbacks = await this.applyClassicGroupAssignment(
      assignment,
      previouslyAssigned,
      signal,
    );
    if (!callbackFailed && assignmentCallbacks.failed) {
      callbackFailed = true;
      callbackError = assignmentCallbacks.error;
    }
    await this.loadPositions(true, signal);
    this.recordCompletedRebalance();
    this.client.observeConsumerRebalanceLatency(Math.max(0, performance.now() - rebalanceStartedAt));
    if (callbackFailed) {
      throw callbackError;
    }
  }

  private async waitForClassicGroupSyncRetry(
    cause: unknown, deadline: number, backoffMs: number, signal?: AbortSignal,
  ): Promise<void> {
    throwIfAborted(signal);
    const remainingMs = deadline - Date.now();
    if (!isRetryableClassicGroupSync(cause) || remainingMs <= 0) {throw cause;}
    if (isKafkaTransportFailure(cause)) {this.currentCoordinator = undefined;}
    this.needsRejoin = true;
    await waitForAbort(new Promise<void>((resolve) => setTimeout(resolve, Math.min(backoffMs, remainingMs))), signal);
  }

  protected async applyClassicGroupAssignment(
    assignment: Uint8Array,
    previouslyAssigned: readonly KafkaConsumerPartition[],
    signal?: AbortSignal,
  ): Promise<{ readonly failed: boolean; readonly error?: unknown }> {
    const cooperative = this.cooperativeClassicGroupProtocol;
    let callbackFailed = false;
    let callbackError: unknown;
    const assignmentDetails = decodeConsumerAssignmentDetails(assignment);
    const nextAssignment = assignmentDetails.topics
      .flatMap(({ topic, partitions }) => partitions.map((partition) => ({ topic, partition })));
    if (this.partitionAssignmentStrategy === 'sticky') {
      this.stickyAssignorUserData = encodeStickyAssignorUserData(nextAssignment, this.generationId);
    } else if (this.partitionAssignmentStrategy === 'cooperative-sticky') {
      this.cooperativeStickyGenerationId = this.generationId;
    }
    const addedPartitions = cooperative
      ? partitionDifference(nextAssignment, previouslyAssigned)
      : nextAssignment;
    if (cooperative) {
      const revokedPartitions = partitionDifference(previouslyAssigned, nextAssignment);
      if (revokedPartitions.length > 0) {
        try {
          await this.notifyRebalanceListener('onPartitionsRevoked', revokedPartitions);
          throwIfAborted(signal);
        } catch (error) {
          callbackFailed = true;
          callbackError = error;
        }
      }
      this.replaceConsumerGroupNameAssignment(nextAssignment);
      this.needsRejoin = revokedPartitions.length > 0;
      if (revokedPartitions.length > 0) {
        this.rejoinReason = 'cooperative assignment revoked partitions';
      }
    } else {
      this.currentAssignment = nextAssignment;
      this.assignmentRevision += 1;
      this.needsRejoin = false;
    }
    this.currentAssignmentUserData = assignmentDetails.userData?.slice() ?? null;
    this.startHeartbeats();
    if (!cooperative || addedPartitions.length > 0) {
      try {
        await this.notifyRebalanceListener(
          'onPartitionsAssigned',
          cooperative ? addedPartitions : this.currentAssignment,
        );
        throwIfAborted(signal);
      } catch (error) {
        if (!callbackFailed) {
          callbackFailed = true;
          callbackError = error;
        }
      }
    }
    return callbackFailed ? { failed: true, error: callbackError } : { failed: false };
  }

  protected async prepareClassicGroupRebalance(
    cooperative: boolean,
    previouslyAssigned: readonly KafkaConsumerPartition[],
    signal?: AbortSignal,
  ): Promise<{ readonly failed: boolean; readonly error?: unknown }> {
    if (cooperative) {
      return { failed: false };
    }
    let callbackFailed = false;
    let callbackError: unknown;
    if (previouslyAssigned.length > 0) {
      try {
        await this.notifyRebalanceListener('onPartitionsRevoked', previouslyAssigned);
        throwIfAborted(signal);
      } catch (error) {
        callbackFailed = true;
        callbackError = error;
      }
    }
    this.assignmentRevision += 1;
    this.currentAssignment = [];
    this.currentAssignmentUserData = null;
    this.clearPartitionState();
    return callbackFailed ? { failed: true, error: callbackError } : { failed: false };
  }

  protected async syncJoinedConsumerGroup(
    joined: ReturnType<typeof decodeJoinGroupResponse>,
    signal?: AbortSignal,
  ): Promise<Uint8Array> {
    if (joined.errorCode !== 0) {
      await this.handleCoordinatorError(joined.errorCode);
      throw brokerError(joined.errorCode, 'JoinGroup');
    }
    const customAssignorSelected = this.classicGroupAssignor?.name === joined.protocolName;
    const selectedStrategy = this.partitionAssignmentStrategies.find(
      (strategy) => strategy === joined.protocolName,
    );
    if (selectedStrategy === undefined && !customAssignorSelected) {
      throw new KafkaProtocolError(`Kafka selected unsupported consumer protocol ${joined.protocolName}`);
    }
    this.partitionAssignmentStrategy = selectedStrategy ?? 'range';
    this.memberId = joined.memberId;
    this.generationId = joined.generationId;
    const coordinator = this.currentCoordinator;
    if (!coordinator) {
      throw new KafkaTransportError('Kafka group coordinator is unavailable after JoinGroup');
    }
    const assignments = await this.assignClassicGroupPartitions(joined, signal);
    const synced = await this.requestClassicGroupSync(coordinator, assignments, signal);
    if (synced.errorCode !== 0) {
      await this.handleCoordinatorError(synced.errorCode);
      throw brokerError(synced.errorCode, 'SyncGroup');
    }
    return synced.assignment;
  }

  protected async assignClassicGroupPartitions(
    joined: ReturnType<typeof decodeJoinGroupResponse>,
    signal?: AbortSignal,
  ): Promise<Array<{ memberId: string; assignment: Uint8Array }>> {
    if (joined.leader !== joined.memberId) {
      return [];
    }
    const subscriptions = new Map<string, readonly string[]>();
    const memberSubscriptions = new Map<string, ReturnType<typeof decodeConsumerSubscriptionDetails>>();
    const previousAssignments = new Map<string, ReturnType<typeof decodeStickyAssignorUserData>>();
    const memberRackIds = new Map<string, string | null>();
    for (const member of joined.members) {
      const subscription = decodeConsumerSubscriptionDetails(member.metadata);
      subscriptions.set(member.memberId, subscription.topics);
      memberSubscriptions.set(member.memberId, subscription);
      memberRackIds.set(member.memberId, subscription.rackId);
      if (this.partitionAssignmentStrategy === 'sticky') {
        const previous = subscription.userData === null
          ? { partitions: [], generationId: -1 }
          : decodeStickyAssignorUserData(subscription.userData);
        previousAssignments.set(member.memberId, subscription.generationId === null
          ? previous
          : { ...previous, generationId: subscription.generationId });
      } else if (this.partitionAssignmentStrategy === 'cooperative-sticky') {
        previousAssignments.set(member.memberId, {
          partitions: subscription.ownedPartitions.flatMap(({ topic, partitions }) =>
            partitions.map((partition) => ({ topic, partition }))),
          generationId: subscription.generationId ?? cooperativeStickyGeneration(subscription.userData),
        });
      }
    }
    const topics = [...new Set([...subscriptions.values()].flat())];
    const metadata = await waitForAbort(this.client.fetchMetadata(topics), signal);
    if (this.classicGroupAssignor !== undefined && joined.protocolName === this.classicGroupAssignor.name) {
      const assignments = await this.classicGroupAssignor.assign({
        metadata,
        members: joined.members.map(({ memberId }) => {
          const subscription = memberSubscriptions.get(memberId);
          if (subscription === undefined) {
            throw new KafkaProtocolError(`Kafka classic group member ${memberId} has no decoded subscription`);
          }
          return { memberId, subscription };
        }),
        ...(signal === undefined ? {} : { signal }),
      });
      const assignmentByMember = new Map<string, (typeof assignments)[number]>();
      for (const assignment of assignments) {
        if (assignmentByMember.has(assignment.memberId) || !memberSubscriptions.has(assignment.memberId)) {
          throw new KafkaProtocolError('Kafka classic group assignor returned an unknown or duplicate member assignment');
        }
        assignmentByMember.set(assignment.memberId, assignment);
      }
      return joined.members.map(({ memberId }) => {
        const assignment = assignmentByMember.get(memberId);
        if (assignment === undefined) {
          throw new KafkaProtocolError(`Kafka classic group assignor omitted member ${memberId}`);
        }
        return {
          memberId,
          assignment: encodeConsumerAssignment(0, assignment.topics, assignment.userData ?? null),
        };
      });
    }
    let planned: ReturnType<typeof assignRangePartitions>;
    if (this.partitionAssignmentStrategy === 'roundrobin') {
      planned = assignRoundRobinPartitions(metadata, subscriptions);
    } else if (this.partitionAssignmentStrategy === 'sticky') {
      planned = assignStickyPartitions(metadata, subscriptions, previousAssignments, memberRackIds);
    } else if (this.partitionAssignmentStrategy === 'cooperative-sticky') {
      planned = deferCooperativeStickyTransfers(
        assignStickyPartitions(metadata, subscriptions, previousAssignments, memberRackIds),
        previousAssignments,
      );
    } else {
      planned = assignRangePartitions(metadata, subscriptions, memberRackIds);
    }
    return [...planned.entries()].map(([memberId, memberTopics]) => ({
      memberId,
      assignment: encodeConsumerAssignmentV0(memberTopics),
    }));
  }

  protected async requestClassicGroupSync(
    coordinator: KafkaCoordinator,
    assignments: readonly { readonly memberId: string; readonly assignment: Uint8Array }[],
    signal?: AbortSignal,
  ): Promise<{ readonly errorCode: number; readonly assignment: Uint8Array }> {
    if (this.groupInstanceId === null) {
      const response = await this.requestBroker(
        coordinator,
        syncGroupApiKey,
        { minimum: 0, maximum: 0 },
        encodeSyncGroupRequestV0({
          groupId: this.groupId,
          generationId: this.generationId,
          memberId: this.memberId,
          assignments,
        }),
        signal,
      );
      return decodeSyncGroupResponseV0(response.body);
    }
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      coordinator,
      syncGroupApiKey,
      { minimum: 3, maximum: 3 },
      (version) => encodeSyncGroupRequest(version, {
        groupId: this.groupId,
        generationId: this.generationId,
        memberId: this.memberId,
        groupInstanceId: this.groupInstanceId,
        assignments,
      }),
      undefined,
      signal,
    );
    const decoded = decodeSyncGroupResponse(apiVersion, response.body);
    return { errorCode: decoded.errorCode, assignment: decoded.assignment };
  }

  protected async runConsumerGroupHeartbeats(allowCallbacks = true): Promise<void> {
    if (!allowCallbacks && this.pendingConsumerGroupAssignment !== undefined) {
      return;
    }
    let rebalanceStartedAt = this.getRebalanceStartedAt();
    for (let attempt = 0; attempt < 5; attempt += 1) {
      if (allowCallbacks && this.unresolvedConsumerGroupAssignment.length > 0) {
        await this.refreshConsumerGroupAssignment();
      }
      const previouslyReportedAssignment = this.consumerGroupAssignment;
      const subscribedTopicNames = this.subscribedTopics;
      const subscribedTopicRegex = this.subscribedTopicRegex;
      const requestTopicRegex = subscribedTopicRegex ??
        (this.lastReportedConsumerGroupTopicRegex === null || this.lastReportedConsumerGroupTopicRegex === undefined
          ? null
          : '');
      let response: KafkaConsumerGroupHeartbeatResponse;
      try {
        response = await this.requestConsumerGroupHeartbeat({
          groupId: this.groupId,
          memberId: this.memberId,
          memberEpoch: this.memberEpoch,
          instanceId: this.groupInstanceId,
          rackId: this.rackId,
          rebalanceTimeoutMs: this.rebalanceTimeoutMs,
          subscribedTopicNames: subscribedTopicRegex === null ? subscribedTopicNames : [],
          subscribedTopicRegex: requestTopicRegex,
          serverAssignor: this.groupRemoteAssignor,
          topicPartitions: this.consumerGroupAssignment,
        });
      } catch (cause) {
        this.currentCoordinator = undefined;
        throw cause;
      }
      if (response.errorCode !== 0) {
        await this.handleConsumerGroupHeartbeatError(response, allowCallbacks, attempt);
        continue;
      }
      if (response.memberId === null || response.memberId.length === 0 || response.memberEpoch < 0) {
        throw new KafkaProtocolError('ConsumerGroupHeartbeat returned invalid member metadata');
      }
      if (response.heartbeatIntervalMs < 1) {
        throw new KafkaProtocolError('ConsumerGroupHeartbeat returned an invalid heartbeat interval');
      }
      this.memberId = response.memberId;
      this.memberEpoch = response.memberEpoch;
      this.consumerGroupJoined = true;
      this.lastReportedConsumerGroupTopicRegex = subscribedTopicRegex;
      if (response.assignment !== null) {
        rebalanceStartedAt = this.ensureRebalanceStartedAt(rebalanceStartedAt);
        if (!allowCallbacks) {
          this.pendingConsumerGroupAssignment = response.assignment.topicPartitions.map(({ topicId, partitions }) => ({
            topicId,
            partitions: [...partitions],
          }));
          this.needsRejoin = true;
          return;
        }
        await this.setConsumerGroupAssignment(response.assignment.topicPartitions);
      }
      const assignmentChanged = !consumerGroupAssignmentsEqual(
        previouslyReportedAssignment,
        this.consumerGroupAssignment,
      );
      this.needsRejoin = subscribedTopicNames !== this.subscribedTopics ||
        subscribedTopicRegex !== this.subscribedTopicRegex || assignmentChanged;
      if (this.consumerHeartbeatIntervalMs !== response.heartbeatIntervalMs || !this.heartbeatTimer) {
        this.consumerHeartbeatIntervalMs = response.heartbeatIntervalMs;
        this.startHeartbeats(this.consumerHeartbeatIntervalMs);
      }
      if (!this.needsRejoin) {
        this.recordRebalanceLatency(rebalanceStartedAt);
        return;
      }
    }
    throw new KafkaProtocolError('Consumer group assignment did not converge after five heartbeats');
  }

  private getRebalanceStartedAt(): number | undefined {
    return this.needsRejoin ? performance.now() : undefined;
  }

  private ensureRebalanceStartedAt(startedAt: number | undefined): number {
    return startedAt ?? performance.now();
  }

  private recordRebalanceLatency(startedAt: number | undefined): void {
    if (startedAt === undefined) {
      return;
    }
    this.recordCompletedRebalance();
    this.client.observeConsumerRebalanceLatency(Math.max(0, performance.now() - startedAt));
  }

  protected async handleConsumerGroupHeartbeatError(
    response: KafkaConsumerGroupHeartbeatResponse,
    allowCallbacks: boolean,
    attempt: number,
  ): Promise<void> {
    if (coordinatorErrorCodes.has(response.errorCode)) {
      this.currentCoordinator = undefined;
      return;
    }
    if ([25, 69, 110].includes(response.errorCode)) {
      await this.resetConsumerGroupMembership(allowCallbacks);
      return;
    }
    if (response.errorCode === 113 && attempt < 4) {
      this.needsRejoin = true;
      return;
    }
    if (response.errorCode === 113) {
      this.needsRejoin = true;
    }
    throw brokerError(
      response.errorCode,
      response.errorMessage ?? 'ConsumerGroupHeartbeat',
    );
  }

  protected async requestConsumerGroupHeartbeat(
    request: Parameters<typeof encodeConsumerGroupHeartbeatRequest>[1],
  ) {
    if (!this.currentCoordinator) {
      this.currentCoordinator = await this.findCoordinator();
    }
    const minimumVersion = request.subscribedTopicRegex === null ? 0 : 1;
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      this.currentCoordinator,
      consumerGroupHeartbeatApiKey,
      { minimum: minimumVersion, maximum: 1 },
      (version) => encodeConsumerGroupHeartbeatRequest(version, request),
    );
    return decodeConsumerGroupHeartbeatResponse(apiVersion, response.body);
  }

  protected async refreshConsumerGroupAssignment(): Promise<void> {
    if (this.unresolvedConsumerGroupAssignment.length === 0) {
      return;
    }
    const metadata = await this.fetchSubscriptionMetadata();
    const topicsById = new Map(metadata.topics.flatMap((topic) =>
      topic.name === null || topic.topicId === undefined ? [] : [[topic.topicId, topic.name] as const]));
    const resolvedTopics: KafkaConsumerGroupTopicPartitions[] = [];
    const unresolvedTopics: KafkaConsumerGroupTopicPartitions[] = [];
    const addedPartitions: KafkaConsumerPartition[] = [];
    for (const topic of this.unresolvedConsumerGroupAssignment) {
      const name = topicsById.get(topic.topicId);
      if (name === undefined) {
        unresolvedTopics.push(topic);
        continue;
      }
      resolvedTopics.push(topic);
      for (const partition of topic.partitions) {
        addedPartitions.push({ topic: name, partition });
      }
    }
    this.unresolvedConsumerGroupAssignment = unresolvedTopics;
    this.consumerGroupAssignment = mergeConsumerGroupAssignments([
      ...this.consumerGroupAssignment,
      ...resolvedTopics,
    ]);
    const previouslyAssigned = this.currentAssignment;
    const assignedPartitions = deduplicateConsumerAssignments([
      ...this.currentAssignment,
      ...addedPartitions,
    ]);
    this.replaceConsumerGroupNameAssignment(assignedPartitions);
    const newlyAssigned = partitionDifference(assignedPartitions, previouslyAssigned);
    if (newlyAssigned.length > 0) {
      await this.notifyRebalanceListener('onPartitionsAssigned', newlyAssigned);
    }
  }

  protected async setConsumerGroupAssignment(
    targetAssignment: readonly KafkaConsumerGroupTopicPartitions[],
  ): Promise<void> {
    if (targetAssignment.length === 0) {
      let callbackFailed = false;
      let callbackError: unknown;
      const previouslyAssigned = this.currentAssignment;
      if (previouslyAssigned.length > 0) {
        try {
          await this.notifyRebalanceListener('onPartitionsRevoked', previouslyAssigned);
        } catch (error) {
          callbackFailed = true;
          callbackError = error;
        }
      }
      this.consumerGroupAssignment = [];
      this.unresolvedConsumerGroupAssignment = [];
      this.replaceConsumerGroupNameAssignment([]);
      try {
        await this.notifyRebalanceListener('onPartitionsAssigned', []);
      } catch (error) {
        if (!callbackFailed) {
          callbackFailed = true;
          callbackError = error;
        }
      }
      if (callbackFailed) {
        throw callbackError;
      }
      return;
    }
    const metadata = await this.fetchSubscriptionMetadata();
    const topicsById = new Map(metadata.topics.flatMap((topic) =>
      topic.name === null || topic.topicId === undefined ? [] : [[topic.topicId, topic.name] as const]));
    const assignedPartitions: KafkaConsumerPartition[] = [];
    const resolvedTopics: KafkaConsumerGroupTopicPartitions[] = [];
    const unresolvedTopics: KafkaConsumerGroupTopicPartitions[] = [];
    for (const topic of targetAssignment) {
      const name = topicsById.get(topic.topicId);
      if (name === undefined) {
        unresolvedTopics.push({ topicId: topic.topicId, partitions: [...topic.partitions] });
        continue;
      }
      resolvedTopics.push({ topicId: topic.topicId, partitions: [...topic.partitions] });
      for (const partition of topic.partitions) {
        assignedPartitions.push({ topic: name, partition });
      }
    }
    const nextAssignment = deduplicateConsumerAssignments(assignedPartitions);
    const previouslyAssigned = this.currentAssignment;
    const revokedPartitions = partitionDifference(previouslyAssigned, nextAssignment);
    let callbackFailed = false;
    let callbackError: unknown;
    if (revokedPartitions.length > 0) {
      try {
        await this.notifyRebalanceListener('onPartitionsRevoked', revokedPartitions);
      } catch (error) {
        callbackFailed = true;
        callbackError = error;
      }
    }
    this.consumerGroupAssignment = mergeConsumerGroupAssignments(resolvedTopics);
    this.unresolvedConsumerGroupAssignment = unresolvedTopics;
    this.replaceConsumerGroupNameAssignment(nextAssignment);
    try {
      await this.notifyRebalanceListener(
        'onPartitionsAssigned',
        partitionDifference(nextAssignment, previouslyAssigned),
      );
    } catch (error) {
      if (!callbackFailed) {
        callbackFailed = true;
        callbackError = error;
      }
    }
    if (callbackFailed) {
      throw callbackError;
    }
  }

  protected async fetchSubscriptionMetadata(): Promise<KafkaMetadata> {
    if (this.subscribedTopicRegex !== null) {
      return this.client.fetchMetadata();
    }
    const topics = [...new Set([
      ...this.subscribedTopics,
      ...this.currentAssignment.map(({ topic }) => topic),
    ])];
    return this.client.fetchMetadata(topics);
  }

  /** @internal */
  protected clearPartitionState(): void {
    this.positions.clear();
    this.positionLeaderEpochs.clear();
    this.seekRevisions.clear();
    this.pausedPartitions.clear();
    this.abortedProducerOffsets.clear();
    this.endOffsetsByPartition.clear();
  }

  protected replaceConsumerGroupNameAssignment(assignment: readonly KafkaConsumerPartition[]): void {
    if (!consumerAssignmentsEqual(this.currentAssignment, assignment)) {
      this.assignmentRevision += 1;
    }
    this.currentAssignment = assignment;
    this.currentAssignmentUserData = null;
    if (assignment.length === 0) {
      this.clearPartitionState();
      return;
    }
    const assignedKeys = new Set(assignment.map(({ topic, partition }) => partitionKey(topic, partition)));
    for (const key of this.positions.keys()) {
      if (!assignedKeys.has(key)) {
        this.positions.delete(key);
        this.endOffsetsByPartition.delete(key);
        this.positionLeaderEpochs.delete(key);
        this.seekRevisions.delete(key);
        this.abortedProducerOffsets.delete(key);
      }
    }
    for (const key of this.pausedPartitions) {
      if (!assignedKeys.has(key)) {
        this.pausedPartitions.delete(key);
      }
    }
  }

  protected async drainPendingRebalanceCallbacks(): Promise<void> {
    const lostPartitions = this.pendingLostPartitions;
    this.pendingLostPartitions = [];
    if (lostPartitions.length > 0) {
      await this.notifyRebalanceListener('onPartitionsLost', lostPartitions);
    }
    const assignment = this.pendingConsumerGroupAssignment;
    this.pendingConsumerGroupAssignment = undefined;
    if (assignment !== undefined) {
      await this.setConsumerGroupAssignment(assignment);
      this.needsRejoin = true;
    }
  }

  protected async notifyRebalanceListener(
    event: keyof KafkaConsumerRebalanceListener,
    partitions: readonly KafkaConsumerPartition[],
  ): Promise<void> {
    const callback = this.rebalanceListener?.[event];
    if (!callback) {
      return;
    }
    const snapshot = Object.freeze(partitions.map(({ topic, partition }) =>
      Object.freeze({ topic, partition })));
    if (this.rebalanceCallbackDepth === 0) {
      this.closeTimeoutState?.pause();
    }
    this.rebalanceCallbackDepth += 1;
    if (event === 'onPartitionsLost') {
      this.lostCallbackDepth += 1;
    }
    try {
      await callback.call(this.rebalanceListener, snapshot);
    } finally {
      this.rebalanceCallbackDepth -= 1;
      if (this.rebalanceCallbackDepth === 0) {
        this.closeTimeoutState?.resume();
      }
      if (event === 'onPartitionsLost') {
        this.lostCallbackDepth -= 1;
      }
    }
  }

  protected async loseCurrentAssignment(allowCallbacks = true): Promise<void> {
    const previouslyAssigned = this.currentAssignment;
    let callbackFailed = false;
    let callbackError: unknown;
    if (previouslyAssigned.length > 0 && allowCallbacks) {
      try {
        await this.notifyRebalanceListener('onPartitionsLost', previouslyAssigned);
      } catch (error) {
        callbackFailed = true;
        callbackError = error;
      }
    } else if (previouslyAssigned.length > 0) {
      this.pendingLostPartitions = deduplicateConsumerAssignments([
        ...this.pendingLostPartitions,
        ...previouslyAssigned,
      ]);
    }
    this.assignmentRevision += 1;
    this.currentAssignment = [];
    this.currentAssignmentUserData = null;
    this.clearPartitionState();
    if (callbackFailed) {
      throw callbackError;
    }
  }

  protected async resetConsumerGroupMembership(allowCallbacks = true): Promise<void> {
    const previouslyAssigned = this.currentAssignment;
    let callbackFailed = false;
    let callbackError: unknown;
    if (previouslyAssigned.length > 0 && allowCallbacks) {
      try {
        await this.notifyRebalanceListener('onPartitionsLost', previouslyAssigned);
      } catch (error) {
        callbackFailed = true;
        callbackError = error;
      }
    } else if (previouslyAssigned.length > 0) {
      this.pendingLostPartitions = deduplicateConsumerAssignments([
        ...this.pendingLostPartitions,
        ...previouslyAssigned,
      ]);
    }
    this.memberEpoch = 0;
    this.consumerGroupAssignment = [];
    this.unresolvedConsumerGroupAssignment = [];
    this.replaceConsumerGroupNameAssignment([]);
    this.needsRejoin = true;
    if (callbackFailed) {
      throw callbackError;
    }
  }

  protected async leaveConsumerGroup(): Promise<void> {
    if (this.memberId.length === 0 || !this.consumerGroupJoined) {
      return;
    }
    const response = await this.requestConsumerGroupHeartbeat({
      groupId: this.groupId,
      memberId: this.memberId,
      memberEpoch: -1,
      instanceId: this.groupInstanceId,
      rackId: null,
      rebalanceTimeoutMs: -1,
      subscribedTopicNames: null,
      subscribedTopicRegex: null,
      serverAssignor: null,
      topicPartitions: null,
    });
    if (response.errorCode !== 0 && response.errorCode !== 25 && response.errorCode !== 69) {
      throw brokerError(response.errorCode, response.errorMessage ?? 'ConsumerGroupHeartbeat leave');
    }
    this.memberEpoch = 0;
    this.consumerGroupJoined = false;
  }

  protected async leaveGroup(retainsClassicStaticMembership = false): Promise<void> {
    if (retainsClassicStaticMembership && this.groupInstanceId !== null) {
      return;
    }
    if (this.groupProtocol === 'consumer') {
      await this.leaveConsumerGroup();
      return;
    }
    if (!this.currentCoordinator || this.memberId.length === 0 || this.generationId < 0) {
      return;
    }
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      this.currentCoordinator,
      leaveGroupApiKey,
      { minimum: this.groupInstanceId === null ? 0 : 3, maximum: 5 },
      (version) => encodeLeaveGroupRequest(version, {
        groupId: this.groupId,
        members: [{ memberId: this.memberId, groupInstanceId: this.groupInstanceId }],
      }),
    );
    const leaveGroupResponse = decodeLeaveGroupResponse(apiVersion, response.body);
    const errorCode = leaveGroupResponse.errorCode || leaveGroupResponse.members[0]?.errorCode || 0;
    if (errorCode !== 0 && errorCode !== 25) {
      throw brokerError(errorCode, 'LeaveGroup');
    }
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  async close(options: KafkaConsumerCloseOptions = {}): Promise<void> {
    const resolvedOptions = resolveConsumerCloseOptions(options);
    if (this.closed && !this.closeOperation) {
      return;
    }
    if (this.rebalanceCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot close the consumer while a rebalance callback is running');
    }
    if (this.closeOperation) {
      return this.closeOperation;
    }
    const operation = this.closeInternal(resolvedOptions);
    this.closeOperation = operation;
    try {
      await operation;
    } finally {
      if (this.closeOperation === operation) {
        this.closeOperation = undefined;
      }
    }
  }

  private async closeInternal({
    timeoutMs,
    groupMembershipOperation,
  }: ReturnType<typeof resolveConsumerCloseOptions>): Promise<void> {
    this.closing = true;
    this.closeController.abort(new KafkaTransportError('Kafka consumer is closed'));
    const retainsMembership = groupMembershipOperation === 'REMAIN_IN_GROUP' ||
      (groupMembershipOperation === 'DEFAULT' && this.groupInstanceId !== null);
    const leavesGroup = groupMembershipOperation === 'LEAVE_GROUP' ||
      (groupMembershipOperation === 'DEFAULT' && this.groupInstanceId === null);
    let operationOutcome: KafkaConsumerCloseOutcome = { failed: false };
    let callbackOutcome: KafkaConsumerCloseOutcome = { failed: false };
    let leaveOutcome: KafkaConsumerCloseOutcome = { failed: false };
    let commitOutcome: KafkaConsumerCloseOutcome = { failed: false };
    const closeTask = (async (): Promise<void> => {
      try {
        operationOutcome = await this.waitForCloseOperations();
        if (this.closed) {
          return;
        }
        if (!operationOutcome.failed) {
          callbackOutcome = await this.runCloseCallbacks(retainsMembership);
        }
        if (this.closed) {
          return;
        }
        if (!operationOutcome.failed && this.hasGroupId && this.autoCommitEnabled) {
          try {
            await this.commitOffsetsForClose();
          } catch (cause) {
            commitOutcome = { failed: true, error: cause };
            emitKafkaLog(this.logHandler, {
              level: 'warn',
              component: 'client',
              message: 'Kafka consumer auto-commit failed during close; group leave will continue',
              cause,
            });
          }
        }
        if (this.closed) {
          return;
        }
        leaveOutcome = await this.leaveGroupOnClose(leavesGroup, retainsMembership && this.groupInstanceId !== null);
        if (this.closed) {
          return;
        }
      } finally {
        this.finishClose();
      }
      for (const outcome of [operationOutcome, callbackOutcome, commitOutcome, leaveOutcome]) {
        if (outcome.failed) {
          throw outcome.error;
        }
      }
    })();
    await this.waitForCloseTimeout(closeTask, timeoutMs);
  }

  private async waitForCloseTimeout(closeTask: Promise<void>, timeoutMs: number): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    let remainingMs = timeoutMs;
    let timerStartedAt = 0;
    let timedOut = false;
    let resolveTimeout: (() => void) | undefined;
    const timeoutTask = new Promise<void>((resolve) => {
      resolveTimeout = resolve;
    });
    const timeoutState: KafkaConsumerCloseTimeout = {
      pause: () => {
        if (timer === undefined) {
          return;
        }
        clearTimeout(timer);
        timer = undefined;
        remainingMs = Math.max(0, remainingMs - (performance.now() - timerStartedAt));
      },
      resume: () => {
        if (timer !== undefined || timedOut || this.rebalanceCallbackDepth > 0) {
          return;
        }
        if (remainingMs <= 0) {
          timedOut = true;
          resolveTimeout?.();
          return;
        }
        timerStartedAt = performance.now();
        timer = setTimeout(() => {
          timer = undefined;
          remainingMs = 0;
          timedOut = true;
          resolveTimeout?.();
        }, remainingMs);
      },
    };
    this.closeTimeoutState = timeoutState;
    timeoutState.resume();
    try {
      const result = await Promise.race([
        closeTask.then(() => 'closed' as const),
        timeoutTask.then(() => 'timeout' as const),
      ]);
      if (result === 'timeout') {
        this.finishClose();
        emitKafkaLog(this.logHandler, {
          level: 'warn',
          component: 'client',
          message: `Kafka consumer close exceeded its ${timeoutMs}ms timeout; forcing close`,
          cause: undefined,
        });
      }
    } finally {
      timeoutState.pause();
      if (this.closeTimeoutState === timeoutState) {
        this.closeTimeoutState = undefined;
      }
    }
  }

  private async waitForCloseOperations(): Promise<KafkaConsumerCloseOutcome> {
    this.stopHeartbeats();
    try {
      await this.heartbeatTask;
      await this.pollTimeoutTask;
      await this.pollQueue;
      return { failed: false };
    } catch (error) {
      return { failed: true, error };
    }
  }

  private async runCloseCallbacks(retainsClassicStaticMembership: boolean): Promise<KafkaConsumerCloseOutcome> {
    try {
      await this.drainPendingRebalanceCallbacks();
      if (!this.manualAssignmentActive && !retainsClassicStaticMembership && this.currentAssignment.length > 0) {
        await this.notifyRebalanceListener('onPartitionsRevoked', this.currentAssignment);
      }
      return { failed: false };
    } catch (error) {
      return { failed: true, error };
    }
  }

  private async leaveGroupOnClose(
    leavesGroup: boolean,
    retainsClassicStaticMembership: boolean,
  ): Promise<KafkaConsumerCloseOutcome> {
    if (!leavesGroup) {
      return { failed: false };
    }
    try {
      await this.leaveGroup(retainsClassicStaticMembership);
      return { failed: false };
    } catch (error) {
      return { failed: true, error };
    }
  }

  private finishClose(): void {
    if (this.closed) {
      return;
    }
    this.closed = true;
    this.closing = false;
    this.releaseTelemetryMetrics();
    this.client.releaseConsumerConnections?.(this.connectionScope);
    this.currentAssignment = [];
    this.currentAssignmentUserData = null;
    this.consumerGroupAssignment = [];
    this.unresolvedConsumerGroupAssignment = [];
    this.pendingConsumerGroupAssignment = undefined;
    this.pendingLostPartitions = [];
    this.clearPartitionState();
    this.manualAssignmentActive = false;
    this.manualAssignmentPendingCount = 0;
    this.unsubscribePending = false;
  }

  protected startHeartbeats(intervalMs = this.heartbeatIntervalMs): void {
    this.stopHeartbeats();
    if (this.closed || this.closing) {
      return;
    }
    this.heartbeatTimer = setInterval(() => {
      if (this.closed || this.closing) {
        return;
      }
      if (this.pollActivityCount === 0 && performance.now() - this.lastPollAt >= this.maxPollIntervalMs) {
        this.expirePollTimedOutMembership();
        return;
      }
      if (!this.heartbeatTask && this.pendingConsumerGroupAssignment === undefined) {
        void this.runHeartbeatNow(false);
      }
    }, intervalMs);
    this.schedulePollTimeout();
  }

  protected runHeartbeatNow(allowCallbacks = true): Promise<void> {
    if (this.heartbeatTask) {
      return this.heartbeatTask;
    }
    const heartbeat = this.groupProtocol === 'consumer'
      ? this.runConsumerGroupHeartbeats(allowCallbacks)
      : this.sendHeartbeat(allowCallbacks);
    const task = heartbeat.catch((cause: unknown) => {
      this.heartbeatError = cause instanceof Error
        ? cause
        : new KafkaTransportError('Kafka consumer heartbeat failed', { cause });
      this.needsRejoin = true;
    }).finally(() => {
      if (this.heartbeatTask === task) {
        this.heartbeatTask = undefined;
      }
    });
    this.heartbeatTask = task;
    return task;
  }

  protected async synchronizeConsumerGroup(signal?: AbortSignal): Promise<void> {
    await waitForAbort(this.runHeartbeatNow(true), signal);
    throwIfAborted(signal);
    if (this.heartbeatError) {
      const error = this.heartbeatError;
      this.heartbeatError = undefined;
      throw error;
    }
  }

  protected stopHeartbeats(): void {
    if (this.heartbeatTimer !== undefined) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
    if (this.pollTimeoutTimer !== undefined) {
      clearTimeout(this.pollTimeoutTimer);
      this.pollTimeoutTimer = undefined;
    }
  }

  protected beginPollActivity(): void {
    this.pollActivityCount += 1;
    this.lastPollAt = performance.now();
    if (this.pollTimeoutTimer !== undefined) {
      clearTimeout(this.pollTimeoutTimer);
      this.pollTimeoutTimer = undefined;
    }
  }

  protected endPollActivity(): void {
    this.pollActivityCount = Math.max(0, this.pollActivityCount - 1);
    this.lastPollAt = performance.now();
    this.schedulePollTimeout();
  }

  protected waitForPollTimeout(): Promise<void> {
    return this.pollTimeoutTask ?? Promise.resolve();
  }

  private schedulePollTimeout(): void {
    if (this.pollTimeoutTimer !== undefined) {
      clearTimeout(this.pollTimeoutTimer);
      this.pollTimeoutTimer = undefined;
    }
    if (this.heartbeatTimer === undefined || this.pollActivityCount > 0 ||
      this.closed || this.closing || this.unsubscribePending) {
      return;
    }
    const remainingMs = Math.max(0, this.maxPollIntervalMs - (performance.now() - this.lastPollAt));
    this.pollTimeoutTimer = setTimeout(() => {
      this.pollTimeoutTimer = undefined;
      this.expirePollTimedOutMembership();
    }, remainingMs);
    this.pollTimeoutTimer.unref?.();
  }

  private expirePollTimedOutMembership(): void {
    if (this.pollTimeoutTask !== undefined || this.heartbeatTimer === undefined ||
      this.pollActivityCount > 0 || this.closed || this.closing || this.unsubscribePending ||
      performance.now() - this.lastPollAt < this.maxPollIntervalMs) {
      this.schedulePollTimeout();
      return;
    }
    const expiredPollAt = this.lastPollAt;
    this.stopHeartbeats();
    const operation = this.expirePollTimedOutMembershipAt(expiredPollAt).catch((cause: unknown) => {
      emitKafkaLog(this.logHandler, {
        level: 'warn',
        component: 'client',
        message: 'Kafka consumer poll interval expired; heartbeat shutdown will allow the group session to expire',
        cause,
      });
    });
    const trackedOperation = operation.finally(() => {
      if (this.pollTimeoutTask === trackedOperation) {
        this.pollTimeoutTask = undefined;
      }
    });
    this.pollTimeoutTask = trackedOperation;
  }

  private async expirePollTimedOutMembershipAt(expiredPollAt: number): Promise<void> {
    await this.heartbeatTask;
    if (this.closed || this.closing || this.unsubscribePending) {
      return;
    }
    if (this.pollActivityCount > 0 || this.lastPollAt !== expiredPollAt ||
      performance.now() - this.lastPollAt < this.maxPollIntervalMs) {
      this.startHeartbeats(this.groupProtocol === 'consumer'
        ? this.consumerHeartbeatIntervalMs
        : this.heartbeatIntervalMs);
      return;
    }
    this.needsRejoin = true;
    this.rejoinReason = 'consumer poll interval expired';
    if (this.groupInstanceId !== null) {
      if (this.groupProtocol === 'classic') {
        this.memberId = '';
        this.generationId = -1;
      }
      return;
    }
    try {
      await this.leaveGroup(false);
    } catch (cause) {
      emitKafkaLog(this.logHandler, {
        level: 'warn',
        component: 'client',
        message: 'Kafka consumer could not leave its group after the poll interval expired',
        cause,
      });
    }
    if (this.groupProtocol === 'consumer') {
      await this.resetConsumerGroupMembership(false);
      this.consumerGroupJoined = false;
    } else {
      this.memberId = '';
      this.generationId = -1;
      await this.loseCurrentAssignment(false);
    }
    this.needsRejoin = true;
    this.rejoinReason = 'consumer poll interval expired';
  }

  protected async sendHeartbeat(allowCallbacks = true): Promise<void> {
    if (!this.currentCoordinator || this.memberId.length === 0 || this.generationId < 0 || this.closed) {
      return;
    }
    let errorCode: number | undefined;
    try {
      if (this.groupInstanceId === null) {
        const response = await this.requestBroker(
          this.currentCoordinator,
          heartbeatApiKey,
          { minimum: 0, maximum: 0 },
          encodeHeartbeatRequestV0({
            groupId: this.groupId,
            generationId: this.generationId,
            memberId: this.memberId,
          }),
        );
        errorCode = decodeHeartbeatResponseV0(response.body);
      } else {
        const { response, apiVersion } = await this.requestBrokerWithVersion(
          this.currentCoordinator,
          heartbeatApiKey,
          { minimum: 3, maximum: 4 },
          (version) => encodeHeartbeatRequest(version, {
            groupId: this.groupId,
            generationId: this.generationId,
            memberId: this.memberId,
            groupInstanceId: this.groupInstanceId,
          }),
        );
        errorCode = decodeHeartbeatResponse(apiVersion, response.body).errorCode;
      }
      if (errorCode === 0) {
        return;
      }
      if (errorCode === 27) {
        this.needsRejoin = true;
        return;
      }
      if (errorCode === 22 || errorCode === 25) {
        await this.handleCoordinatorError(errorCode, allowCallbacks);
        return;
      }
      if (errorCode === 82 && this.groupInstanceId !== null) {
        this.memberId = '';
        this.generationId = -1;
        this.needsRejoin = false;
        await this.loseCurrentAssignment(allowCallbacks);
        this.heartbeatError = brokerError(errorCode, 'Heartbeat');
        return;
      }
      if (coordinatorErrorCodes.has(errorCode)) {
        this.currentCoordinator = undefined;
        this.needsRejoin = true;
        return;
      }
      this.heartbeatError = brokerError(errorCode, 'Heartbeat');
    } catch (cause) {
      if (errorCode === undefined && isKafkaTransportFailure(cause)) {
        this.currentCoordinator = undefined;
        this.needsRejoin = true;
        return;
      }
      this.heartbeatError = cause instanceof Error
        ? cause
        : new KafkaTransportError('Kafka consumer heartbeat failed', { cause });
      this.needsRejoin = true;
    }
  }

  protected async handleCoordinatorError(errorCode: number, allowCallbacks = true): Promise<void> {
    if (this.groupProtocol === 'consumer') {
      if (coordinatorErrorCodes.has(errorCode)) {
        this.currentCoordinator = undefined;
        this.needsRejoin = true;
      } else if ([25, 69, 110].includes(errorCode)) {
        await this.resetConsumerGroupMembership(allowCallbacks);
      } else if (errorCode === 113) {
        this.needsRejoin = true;
      }
      return;
    }
    if (coordinatorErrorCodes.has(errorCode)) {
      this.currentCoordinator = undefined;
      this.needsRejoin = true;
    } else if (errorCode === 22 || errorCode === 25) {
      this.memberId = '';
      this.generationId = -1;
      this.needsRejoin = true;
      await this.loseCurrentAssignment(allowCallbacks);
    } else if (errorCode === 82 && this.groupInstanceId !== null) {
      this.memberId = '';
      this.generationId = -1;
      this.needsRejoin = false;
      await this.loseCurrentAssignment(allowCallbacks);
    } else if (errorCode === 27) {
      this.needsRejoin = true;
    }
  }
}
