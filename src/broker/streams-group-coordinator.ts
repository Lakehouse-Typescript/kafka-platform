import {
  coordinatorNotAvailable,
  fencedInstanceId,
  fencedMemberEpoch,
  groupIdNotFound,
  groupMaxSizeReached,
  invalidGroupId,
  invalidRequest,
  policyViolation,
  streamsTopologyDescriptionUpdateFailed,
  unknownMemberId,
  unknownServerError,
  unreleasedInstanceId,
  unsupportedVersion,
} from '../protocol/error-codes.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import { KafkaProtocolError } from '../errors.js';
import { compareKafkaStrings, compileConsumerGroupRegex } from './consumer-group-assignor.js';
import {
  decodeStreamsGroupRecordValue,
  encodeStreamsGroupRecordKey,
  encodeStreamsGroupRecordValue,
  type KafkaStreamsGroupMemberMetadataRecord,
  type KafkaStreamsGroupRecordKey,
} from '../protocol/streams-group-record.js';
import { encodeRecordBatch } from '../protocol/produce.js';
import type {
  KafkaStreamsGroupAssignment,
  KafkaStreamsGroupDescribeResponse,
  KafkaStreamsGroupDescribeTopology,
  KafkaStreamsGroupDescribedGroup,
  KafkaStreamsGroupHeartbeatRequest,
  KafkaStreamsGroupHeartbeatResponse,
  KafkaStreamsGroupKeyValue,
  KafkaStreamsGroupTaskIds,
  KafkaStreamsGroupStatus,
  KafkaStreamsGroupTopology,
  KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  KafkaStreamsGroupTopologyDescriptionUpdateResponse,
} from '../protocol/streams-group.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { maxPartitionsPerRequest } from './resource-limits.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaStreamsGroupTopologyDescriptionPlugin } from './group-coordinator.js';
import type {
  KafkaStreamsGroupAssignmentConfigs,
  KafkaStreamsGroupAssignmentSettings,
  KafkaStreamsGroupTaskAssignor,
} from './streams-group-assignor.js';
import {
  cloneStreamsGroupState,
  collectStreamsCurrentActiveTaskOwners,
  computeStreamsGroupTargetAssignments,
  emptyStreamsGroupTargetAssignment,
  newStreamsGroupMemberState,
  newStreamsGroupState,
  reconcileStreamsCurrentAssignment,
  resetStreamsStaticMemberAssignment,
  streamsCurrentAssignmentsEqual,
  streamsGroupMetadataWrite,
  streamsHeartbeatError,
  streamsHeartbeatSuccess,
  streamsGroupHeartbeatEndpointInformation,
  streamsGroupHeartbeatUserEndpoint,
  streamsMemberMetadataEqual,
  streamsOwnedTasksFitAssignment,
  streamsOwnedTasksFromHeartbeat,
  streamsTargetAssignmentsEqual,
  streamsTopologyEqual,
  targetAssignmentRecordWrites,
  validateStreamsGroupHeartbeatRequest,
  validateStreamsGroupTopology,
  resetStreamsAssignmentEpochs,
} from './streams-group-state.js';
import {
  copyStreamsGroupShutdownRequest,
  kafkaStreamsGroupHeartbeatStatus,
  recordStreamsGroupShutdownRequest,
} from './streams-group-heartbeat-status.js';
import type {
  StreamsGroupMemberAssignment,
  StreamsGroupMemberState,
  StreamsGroupRecordWrite,
  StreamsGroupState,
} from './streams-group-state.js';

const storedDescriptionTopologyEpochUncertain = -2;
const topologyDescriptionInitialRetryMs = 30_000;
const topologyDescriptionMaxRetryMs = 60 * 60 * 1_000;

function parseStreamsGroupRackTags(value: string, fallback: readonly string[]): readonly string[] {
  if (value.length === 0) {
    return [];
  }
  const tags = value.split(',').map((tag) => tag.trim());
  return tags.some((tag) => tag.length === 0) || new Set(tags).size !== tags.length
    ? [...fallback]
    : tags;
}

function validateStreamsGroupMemberIdentity(
  request: KafkaStreamsGroupHeartbeatRequest,
  previous: StreamsGroupState | undefined,
  previousMember: StreamsGroupMemberState | undefined,
  staticReplacement: [string, StreamsGroupMemberState] | undefined,
  joining: boolean,
  maxSize: number,
): number | null {
  if (!joining && (!previousMember || !previousMember.metadata)) {
    return previous ? unknownMemberId : groupIdNotFound;
  }
  if (joining && previousMember?.metadata && previousMember.metadata.instanceId !== request.instanceId) {
    return fencedMemberEpoch;
  }
  if (joining && request.instanceId !== null && previousMember?.metadata?.instanceId === request.instanceId &&
    previousMember.currentAssignment?.memberEpoch !== -2) {
    return unreleasedInstanceId;
  }
  if (staticReplacement && staticReplacement[1].currentAssignment?.memberEpoch !== -2) {
    return unreleasedInstanceId;
  }
  if (!previousMember && !staticReplacement && (previous?.members.size ?? 0) >= maxSize) {
    return groupMaxSizeReached;
  }
  return null;
}

function validateStreamsGroupStaticInstance(
  request: KafkaStreamsGroupHeartbeatRequest,
  previous: StreamsGroupState | undefined,
  joining: boolean,
): number | null {
  if (request.instanceId === null) {
    return null;
  }
  const staticMember = [...(previous?.members.values() ?? [])]
    .find((member) => member.metadata?.instanceId === request.instanceId);
  if (staticMember && staticMember.metadata?.memberId !== request.memberId && !joining) {
    return fencedInstanceId;
  }
  return null;
}

function validateStreamsGroupMemberEpoch(
  request: KafkaStreamsGroupHeartbeatRequest,
  previousMember: StreamsGroupMemberState | undefined,
  joining: boolean,
): number | null {
  const previousEpoch = previousMember?.currentAssignment?.memberEpoch ?? 0;
  if (!joining && request.memberEpoch > previousEpoch) {
    return fencedMemberEpoch;
  }
  if (!joining && request.memberEpoch < previousEpoch &&
    (request.memberEpoch !== previousMember?.currentAssignment?.previousMemberEpoch ||
      !previousMember?.currentAssignment || !streamsOwnedTasksFitAssignment(request, previousMember.currentAssignment))) {
    return fencedMemberEpoch;
  }
  return null;
}

function validateExistingStreamsGroupMemberHeartbeat(
  request: KafkaStreamsGroupHeartbeatRequest,
  previous: StreamsGroupState | undefined,
  previousMember: StreamsGroupMemberState | undefined,
  joining: boolean,
  staticReplacement: [string, StreamsGroupMemberState] | undefined,
  maxSize: number,
): number | null {
  return validateStreamsGroupMemberIdentity(request, previous, previousMember, staticReplacement, joining, maxSize) ??
    validateStreamsGroupStaticInstance(request, previous, joining) ??
    validateStreamsGroupMemberEpoch(request, previousMember, joining);
}

type StreamsGroupHeartbeatTarget = ReturnType<typeof computeStreamsGroupTargetAssignments>;

function nextStreamsEndpointInformationEpoch(epoch: number): number {
  return epoch >= 0x7fff_ffff ? 0 : epoch + 1;
}

interface StreamsGroupAssignmentSelection {
  readonly assignor: KafkaStreamsGroupTaskAssignor;
  readonly configs: KafkaStreamsGroupAssignmentConfigs;
  readonly lastAssignmentConfigs: readonly KafkaStreamsGroupKeyValue[];
}
type StreamsGroupHeartbeatUpdatePlan =
  | { readonly errorCode: number; readonly writes?: never; readonly previousCurrentAssignment?: never }
  | {
    readonly errorCode: null;
    readonly writes: StreamsGroupRecordWrite[];
    readonly previousCurrentAssignment: StreamsGroupMemberAssignment | null | undefined;
    readonly endpointInformationEpoch: number;
  };

function applyStreamsGroupHeartbeatTopology(
  request: KafkaStreamsGroupHeartbeatRequest,
  joining: boolean,
  next: StreamsGroupState,
): number | null {
  const existingTopology = next.topology;
  if (request.topology) {
    const topologyError = validateStreamsGroupTopology(request.topology);
    if (topologyError !== 0) {
      return topologyError;
    }
    if (existingTopology && request.topology.epoch < existingTopology.epoch) {
      return fencedMemberEpoch;
    }
    if (existingTopology && request.topology.epoch === existingTopology.epoch &&
      !streamsTopologyEqual(existingTopology, request.topology)) {
      return invalidRequest;
    }
    next.topology = request.topology;
  } else if (joining && !existingTopology) {
    return invalidRequest;
  }
  return null;
}

function createStreamsGroupHeartbeatMemberMetadata(
  request: KafkaStreamsGroupHeartbeatRequest,
  clientId: string,
  clientHost: string,
  priorMetadata: KafkaStreamsGroupMemberMetadataRecord | null | undefined,
  existingTopology: StreamsGroupState['topology'],
): KafkaStreamsGroupMemberMetadataRecord {
  const userEndpoint = streamsGroupHeartbeatUserEndpoint(request, priorMetadata);
  return {
    type: 'streams-group-member-metadata',
    groupId: request.groupId,
    memberId: request.memberId,
    instanceId: request.instanceId ?? priorMetadata?.instanceId ?? null,
    rackId: request.rackId ?? priorMetadata?.rackId ?? null,
    clientId,
    clientHost,
    rebalanceTimeoutMs: request.rebalanceTimeoutMs === -1
      ? priorMetadata?.rebalanceTimeoutMs ?? -1
      : request.rebalanceTimeoutMs,
    topologyEpoch: request.topology?.epoch ?? priorMetadata?.topologyEpoch ?? existingTopology?.epoch ?? -1,
    processId: request.processId ?? priorMetadata?.processId ?? '',
    userEndpoint,
    clientTags: request.clientTags ? [...request.clientTags] : [...(priorMetadata?.clientTags ?? [])],
  };
}

function hasStreamsGroupHeartbeatChanges(
  next: StreamsGroupState,
  target: StreamsGroupHeartbeatTarget,
  memberAdded: boolean,
  metadataChanged: boolean,
  topologyChanged: boolean,
  assignmentsChanged: boolean,
): boolean {
  const assignmentConfigsChanged = JSON.stringify(next.lastAssignmentConfigs) !==
    JSON.stringify(target.lastAssignmentConfigs);
  return memberAdded || metadataChanged || topologyChanged || assignmentsChanged ||
    next.validatedTopologyEpoch !== target.validatedTopologyEpoch || next.metadataHash !== target.metadataHash ||
    next.groupEpoch > next.assignmentEpoch || assignmentConfigsChanged;
}

function applyStreamsGroupHeartbeatTarget(
  next: StreamsGroupState,
  previous: StreamsGroupState | undefined,
  target: StreamsGroupHeartbeatTarget,
  groupChanged: boolean,
): number {
  const targetAssignmentEpoch = groupChanged ? (previous?.groupEpoch ?? 0) + 1 : next.assignmentEpoch;
  if (!groupChanged) {
    return targetAssignmentEpoch;
  }
  next.groupEpoch = targetAssignmentEpoch;
  next.assignmentEpoch = targetAssignmentEpoch;
  next.assignmentTimestamp = BigInt(Date.now());
  next.metadataHash = target.metadataHash;
  next.validatedTopologyEpoch = target.validatedTopologyEpoch;
  next.lastAssignmentConfigs = target.lastAssignmentConfigs.map(({ key, value }) => ({ key, value }));
  next.targetAssignments.clear();
  for (const [memberId, assignment] of target.assignments) {
    next.targetAssignments.set(memberId, {
      type: 'streams-group-target-assignment',
      ...assignment,
    });
  }
  return targetAssignmentEpoch;
}

function createStreamsGroupHeartbeatRecordWrites(
  request: KafkaStreamsGroupHeartbeatRequest,
  next: StreamsGroupState,
  target: StreamsGroupHeartbeatTarget,
  memberMetadata: KafkaStreamsGroupMemberMetadataRecord,
  updatedCurrentAssignment: StreamsGroupMemberAssignment,
  staticReplacement: [string, StreamsGroupMemberState] | undefined,
  groupChanged: boolean,
  topologyChanged: boolean,
  memberMetadataChanged: boolean,
  currentAssignmentChanged: boolean,
): StreamsGroupRecordWrite[] {
  const writes: StreamsGroupRecordWrite[] = [];
  if (staticReplacement) {
    writes.push(
      { key: { type: 'streams-group-member-metadata', groupId: request.groupId, memberId: staticReplacement[0] }, value: null },
      { key: { type: 'streams-group-current-assignment', groupId: request.groupId, memberId: staticReplacement[0] }, value: null },
      { key: { type: 'streams-group-target-assignment', groupId: request.groupId, memberId: staticReplacement[0] }, value: null },
    );
  }
  if (groupChanged) {
    writes.push({
      key: { type: 'streams-group-metadata', groupId: request.groupId },
      value: {
        type: 'streams-group-metadata',
        groupEpoch: next.groupEpoch,
        metadataHash: next.metadataHash,
        validatedTopologyEpoch: next.validatedTopologyEpoch,
        lastAssignmentConfigs: next.lastAssignmentConfigs,
        storedDescriptionTopologyEpoch: next.storedDescriptionTopologyEpoch,
        failedDescriptionTopologyEpoch: next.failedDescriptionTopologyEpoch,
      },
    });
    if (topologyChanged && next.topology) {
      writes.push({
        key: { type: 'streams-group-topology', groupId: request.groupId },
        value: { type: 'streams-group-topology', topology: next.topology },
      });
    }
  }
  if (memberMetadataChanged) {
    writes.push({
      key: { type: 'streams-group-member-metadata', groupId: request.groupId, memberId: request.memberId },
      value: memberMetadata,
    });
  }
  if (groupChanged) {
    writes.push({
      key: { type: 'streams-group-target-assignment-metadata', groupId: request.groupId },
      value: {
        type: 'streams-group-target-assignment-metadata',
        assignmentEpoch: next.assignmentEpoch,
        assignmentTimestamp: next.assignmentTimestamp,
      },
    });
    writes.push(...targetAssignmentRecordWrites(request.groupId, target.assignments));
  }
  if (currentAssignmentChanged) {
    writes.push({
      key: { type: 'streams-group-current-assignment', groupId: request.groupId, memberId: request.memberId },
      value: updatedCurrentAssignment,
    });
  }
  return writes;
}

export interface KafkaStreamsGroupCoordinatorContext {
  readonly logManager: KafkaLogManager;
  readonly streamsGroups: Map<string, StreamsGroupState>;
  readonly streamsGroupHeartbeatIntervalMs: number;
  readonly streamsGroupSessionTimeoutMs: number;
  readonly streamsGroupMaxSize: number;
  readonly streamsGroupInternalTopicCreationTimeoutMs: number;
  readonly streamsGroupDefaultReplicationFactor: number;
  readonly streamsGroupAssignmentSettings: KafkaStreamsGroupAssignmentSettings;
  readonly streamsGroupTopologyDescriptionPlugin: KafkaStreamsGroupTopologyDescriptionPlugin | undefined;
  readonly offsetsPartitions: () => readonly (KafkaPartitionLog | undefined)[];
  readonly hasConflictingGroupProtocol: (groupId: string) => boolean;
  readonly emptyClassicGroupMetadataTombstone: (groupId: string) => Uint8Array | undefined;
  readonly isCoordinatorAvailable: (groupId: string) => boolean;
  readonly partitionFor: (groupId: string) => number;
  readonly withOffsetPartitionMutation: <T>(partition: number, operation: () => Promise<T>) => Promise<T>;
  readonly refreshOffsetLogPartition: (partition: number) => Promise<void>;
  readonly appendOffsetLogBatch: (partition: number, offsetLog: KafkaPartitionLog, batch: Uint8Array) => Promise<void>;
  readonly appendStreamsGroupRecords: (partition: number, writes: readonly StreamsGroupRecordWrite[]) => Promise<boolean>;
  readonly persistStreamsTopologyDescriptionState: (
    groupId: string,
    storedEpoch: number | undefined,
    failedEpoch: number | undefined,
  ) => Promise<boolean>;
  readonly isClosed: () => boolean;
  readonly runMemberExpiration: (
    member: { heartbeatTimer: ReturnType<typeof setTimeout> | undefined; lastHeartbeatAt: number },
    heartbeatAt: number,
    isCurrentMember: () => boolean,
    expire: () => Promise<void>,
    retryDelayMs?: number,
  ) => void;
  readonly isPermanentTopologyDescriptionFailure: (cause: unknown) => boolean;
}

function assertStreamsGroupRecordType<K extends KafkaStreamsGroupRecordKey['type']>(
  key: Extract<KafkaStreamsGroupRecordKey, { type: K }>,
  value: ReturnType<typeof decodeStreamsGroupRecordValue>,
): asserts value is Extract<ReturnType<typeof decodeStreamsGroupRecordValue>, { type: K }> {
  if (value.type !== key.type) {
    throw new KafkaProtocolError('Kafka streams group record value type does not match its key');
  }
}

function deleteStreamsGroupRecordValue(key: KafkaStreamsGroupRecordKey, group: StreamsGroupState): void {
  switch (key.type) {
    case 'streams-group-member-metadata': {
      const member = group.members.get(key.memberId);
      if (member?.heartbeatTimer) {
        clearTimeout(member.heartbeatTimer);
      }
      group.members.delete(key.memberId);
      return;
    }
    case 'streams-group-current-assignment': {
      const member = group.members.get(key.memberId);
      if (member) {
        member.currentAssignment = null;
      }
      return;
    }
    case 'streams-group-target-assignment':
      group.targetAssignments.delete(key.memberId);
      return;
    case 'streams-group-target-assignment-metadata':
      group.assignmentEpoch = 0;
      group.assignmentTimestamp = 0n;
      return;
    case 'streams-group-topology':
      group.topology = null;
      return;
    case 'streams-group-metadata':
      group.groupEpoch = 0;
      group.metadataHash = 0n;
      group.validatedTopologyEpoch = -1;
      group.lastAssignmentConfigs = null;
      group.storedDescriptionTopologyEpoch = -1;
      group.failedDescriptionTopologyEpoch = -1;
      return;
  }
}

function applyStreamsGroupRecordValue(
  key: KafkaStreamsGroupRecordKey,
  value: ReturnType<typeof decodeStreamsGroupRecordValue>,
  group: StreamsGroupState,
): void {
  switch (key.type) {
    case 'streams-group-metadata':
      assertStreamsGroupRecordType(key, value);
      group.groupEpoch = value.groupEpoch;
      group.metadataHash = value.metadataHash;
      group.validatedTopologyEpoch = value.validatedTopologyEpoch;
      group.lastAssignmentConfigs = value.lastAssignmentConfigs;
      group.storedDescriptionTopologyEpoch = value.storedDescriptionTopologyEpoch;
      group.failedDescriptionTopologyEpoch = value.failedDescriptionTopologyEpoch;
      return;
    case 'streams-group-member-metadata': {
      assertStreamsGroupRecordType(key, value);
      const member = group.members.get(key.memberId) ?? newStreamsGroupMemberState();
      member.metadata = value;
      group.members.set(key.memberId, member);
      return;
    }
    case 'streams-group-current-assignment': {
      assertStreamsGroupRecordType(key, value);
      const member = group.members.get(key.memberId) ?? newStreamsGroupMemberState();
      member.currentAssignment = value;
      group.members.set(key.memberId, member);
      return;
    }
    case 'streams-group-target-assignment':
      assertStreamsGroupRecordType(key, value);
      group.targetAssignments.set(key.memberId, value);
      return;
    case 'streams-group-target-assignment-metadata':
      assertStreamsGroupRecordType(key, value);
      group.assignmentEpoch = value.assignmentEpoch;
      group.assignmentTimestamp = value.assignmentTimestamp;
      return;
    case 'streams-group-topology':
      assertStreamsGroupRecordType(key, value);
      group.topology = value.topology;
      return;
  }
}

export class KafkaStreamsGroupCoordinator {
  private readonly streamsGroups: Map<string, StreamsGroupState>;
  private readonly streamsGroupHeartbeatIntervalMs: number;
  private readonly streamsGroupSessionTimeoutMs: number;
  private readonly streamsGroupMaxSize: number;
  private readonly streamsGroupInternalTopicCreationTimeoutMs: number;
  private readonly streamsGroupDefaultReplicationFactor: number;
  private readonly streamsGroupAssignmentSettings: KafkaStreamsGroupAssignmentSettings;
  private readonly streamsGroupTopologyDescriptionPlugin: KafkaStreamsGroupTopologyDescriptionPlugin | undefined;
  readonly streamsTopologyDescriptionBackoffs = new Map<string, {
    readonly topologyEpoch: number;
    readonly retryAtMs: number;
    readonly retryDelayMs: number;
  }>();
  private readonly streamsTopologyDescriptionOperationTails = new Map<string, Promise<void>>();

  constructor(private readonly context: KafkaStreamsGroupCoordinatorContext) {
    this.streamsGroups = context.streamsGroups;
    this.streamsGroupHeartbeatIntervalMs = context.streamsGroupHeartbeatIntervalMs;
    this.streamsGroupSessionTimeoutMs = context.streamsGroupSessionTimeoutMs;
    this.streamsGroupMaxSize = context.streamsGroupMaxSize;
    this.streamsGroupInternalTopicCreationTimeoutMs = context.streamsGroupInternalTopicCreationTimeoutMs;
    this.streamsGroupDefaultReplicationFactor = context.streamsGroupDefaultReplicationFactor;
    this.streamsGroupAssignmentSettings = context.streamsGroupAssignmentSettings;
    this.streamsGroupTopologyDescriptionPlugin = context.streamsGroupTopologyDescriptionPlugin;
  }

  private get logManager(): KafkaLogManager {
    return this.context.logManager;
  }

  private get offsetsPartitions(): readonly (KafkaPartitionLog | undefined)[] {
    return this.context.offsetsPartitions();
  }

  private get closed(): boolean {
    return this.context.isClosed();
  }

  private isCoordinatorAvailable(groupId: string): boolean {
    return this.context.isCoordinatorAvailable(groupId);
  }

  private partitionFor(groupId: string): number {
    return this.context.partitionFor(groupId);
  }

  private withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T> {
    return this.context.withOffsetPartitionMutation(partition, operation);
  }

  private refreshOffsetLogPartition(partition: number): Promise<void> {
    return this.context.refreshOffsetLogPartition(partition);
  }

  private appendOffsetLogBatch(partition: number, offsetLog: KafkaPartitionLog, batch: Uint8Array): Promise<void> {
    return this.context.appendOffsetLogBatch(partition, offsetLog, batch);
  }

  private runMemberExpiration(
    member: { heartbeatTimer: ReturnType<typeof setTimeout> | undefined; lastHeartbeatAt: number },
    heartbeatAt: number,
    isCurrentMember: () => boolean,
    expire: () => Promise<void>,
    retryDelayMs = 1_000,
  ): void {
    this.context.runMemberExpiration(member, heartbeatAt, isCurrentMember, expire, retryDelayMs);
  }

  close(): void {
    for (const group of this.streamsGroups.values()) {
      for (const member of group.members.values()) {
        if (member.heartbeatTimer) {
          clearTimeout(member.heartbeatTimer);
          member.heartbeatTimer = undefined;
        }
      }
    }
    this.streamsTopologyDescriptionBackoffs.clear();
    this.streamsTopologyDescriptionOperationTails.clear();
  }

  clearTopologyDescriptionBackoff(groupId: string): void {
    this.streamsTopologyDescriptionBackoffs.delete(groupId);
  }

  async streamsGroupHeartbeat(
    apiVersion: number,
    request: KafkaStreamsGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    if (request.groupId.length === 0) {
      return streamsHeartbeatError(invalidGroupId, request.memberId, request.memberEpoch);
    }
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
    }
    const validationError = validateStreamsGroupHeartbeatRequest(apiVersion, request);
    if (validationError !== 0) {
      return streamsHeartbeatError(validationError, request.memberId, request.memberEpoch);
    }
    const partition = this.partitionFor(request.groupId);
    const response = await this.withOffsetPartitionMutation(partition, async () => {
      try {
        await this.refreshOffsetLogPartition(partition);
      } catch {
        return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
      }
      if (!this.isCoordinatorAvailable(request.groupId)) {
        return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
      }
      if (this.context.hasConflictingGroupProtocol(request.groupId)) {
        return streamsHeartbeatError(groupIdNotFound, request.memberId, request.memberEpoch);
      }
      if (request.memberEpoch === -1 || request.memberEpoch === -2) {
        return this.leaveStreamsGroupHeartbeat(apiVersion, request, partition);
      }
      return this.updateStreamsGroupHeartbeat(apiVersion, request, clientId, clientHost, partition);
    });
    if (apiVersion < 1 || request.memberEpoch < 0 || response.errorCode !== 0) {
      return response;
    }
    return {
      ...response,
      topologyDescriptionRequired: this.isStreamsTopologyDescriptionRequired(request.groupId),
    };
  }

  async streamsGroupTopologyDescriptionUpdate(
    request: KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  ): Promise<KafkaStreamsGroupTopologyDescriptionUpdateResponse> {
    const errorResponse = (errorCode: number, errorMessage: string | null = null) => ({
      throttleTimeMs: 0,
      errorCode,
      errorMessage,
    });
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return errorResponse(coordinatorNotAvailable);
    }
    const plugin = this.streamsGroupTopologyDescriptionPlugin;
    if (!plugin) {
      return errorResponse(unsupportedVersion,
        'The broker has no Streams group topology description plugin configured.');
    }
    if (!request.groupId || !request.memberId || !request.topologyDescription ||
      !Number.isSafeInteger(request.topologyEpoch) || request.topologyEpoch < 0) {
      return errorResponse(invalidRequest, 'The Streams topology description update request is invalid.');
    }

    const release = await this.acquireStreamsTopologyDescriptionOperation(request.groupId);
    try {
      const partition = this.partitionFor(request.groupId);
      const validationError = await this.withOffsetPartitionMutation(partition, async () => {
        try {
          await this.refreshOffsetLogPartition(partition);
        } catch {
          return coordinatorNotAvailable;
        }
        const group = this.streamsGroups.get(request.groupId);
        if (!group) {
          return groupIdNotFound;
        }
        const member = group.members.get(request.memberId);
        if (!member?.metadata || !member.currentAssignment) {
          return unknownMemberId;
        }
        if (group.topology?.epoch !== request.topologyEpoch) {
          return invalidRequest;
        }
        if (group.storedDescriptionTopologyEpoch !== storedDescriptionTopologyEpochUncertain) {
          const next = cloneStreamsGroupState(group);
          next.storedDescriptionTopologyEpoch = storedDescriptionTopologyEpochUncertain;
          return await this.context.appendStreamsGroupRecords(partition, [streamsGroupMetadataWrite(next)])
            ? 0
            : coordinatorNotAvailable;
        }
        return 0;
      });
      if (validationError !== 0) {
        return errorResponse(validationError);
      }

      let pluginFailed = false;
      let pluginFailure: unknown;
      try {
        await plugin.setTopology(request.groupId, request.topologyEpoch, request.topologyDescription);
      } catch (cause) {
        pluginFailed = true;
        pluginFailure = cause;
      }
      if (pluginFailed) {
        if (this.context.isPermanentTopologyDescriptionFailure(pluginFailure)) {
          const persisted = await this.context.persistStreamsTopologyDescriptionState(
            request.groupId,
            undefined,
            request.topologyEpoch,
          );
          if (!persisted) {
            return errorResponse(coordinatorNotAvailable);
          }
          this.streamsTopologyDescriptionBackoffs.delete(request.groupId);
        } else {
          this.armStreamsTopologyDescriptionBackoff(request.groupId, request.topologyEpoch);
        }
        return errorResponse(
          streamsTopologyDescriptionUpdateFailed,
          pluginFailure instanceof Error ? pluginFailure.message : String(pluginFailure),
        );
      }

      const persisted = await this.context.persistStreamsTopologyDescriptionState(
        request.groupId,
        request.topologyEpoch,
        undefined,
      );
      if (!persisted) {
        try {
          await plugin.deleteTopology(request.groupId);
        } catch {
          // The durable uncertain epoch keeps the entry eligible for a later cleanup attempt.
        }
        return errorResponse(coordinatorNotAvailable);
      }
      this.streamsTopologyDescriptionBackoffs.delete(request.groupId);
      return errorResponse(0);
    } finally {
      release();
    }
  }

  isStreamsTopologyDescriptionRequired(groupId: string): boolean {
    if (!this.streamsGroupTopologyDescriptionPlugin) {
      return false;
    }
    const group = this.streamsGroups.get(groupId);
    const topologyEpoch = group?.topology?.epoch;
    if (!group || topologyEpoch === undefined) {
      return false;
    }
    const backoff = this.streamsTopologyDescriptionBackoffs.get(groupId);
    if (backoff?.topologyEpoch === topologyEpoch && backoff.retryAtMs > Date.now()) {
      return false;
    }
    if (backoff && backoff.topologyEpoch !== topologyEpoch) {
      this.streamsTopologyDescriptionBackoffs.delete(groupId);
    }
    return group.storedDescriptionTopologyEpoch !== topologyEpoch &&
      group.failedDescriptionTopologyEpoch !== topologyEpoch;
  }

  armStreamsTopologyDescriptionBackoff(groupId: string, topologyEpoch: number): void {
    const previous = this.streamsTopologyDescriptionBackoffs.get(groupId);
    const retryDelayMs = previous?.topologyEpoch === topologyEpoch
      ? Math.min(previous.retryDelayMs * 2, topologyDescriptionMaxRetryMs)
      : topologyDescriptionInitialRetryMs;
    this.streamsTopologyDescriptionBackoffs.set(groupId, {
      topologyEpoch,
      retryDelayMs,
      retryAtMs: Date.now() + retryDelayMs,
    });
  }

  async persistStreamsTopologyDescriptionState(
    groupId: string,
    storedEpoch: number | undefined,
    failedEpoch: number | undefined,
  ): Promise<boolean> {
    const partition = this.partitionFor(groupId);
    return this.withOffsetPartitionMutation(partition, async () => {
      try {
        await this.refreshOffsetLogPartition(partition);
      } catch {
        return false;
      }
      const group = this.streamsGroups.get(groupId);
      if (!group) {
        return false;
      }
      const next = cloneStreamsGroupState(group);
      if (storedEpoch !== undefined) {
        next.storedDescriptionTopologyEpoch = storedEpoch;
      }
      if (failedEpoch !== undefined) {
        next.failedDescriptionTopologyEpoch = Math.max(next.failedDescriptionTopologyEpoch, failedEpoch);
      }
      return await this.context.appendStreamsGroupRecords(partition, [streamsGroupMetadataWrite(next)]);
    });
  }

  async acquireStreamsTopologyDescriptionOperation(groupId: string): Promise<() => void> {
    const previous = this.streamsTopologyDescriptionOperationTails.get(groupId) ?? Promise.resolve();
    let release = (): void => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const tail = previous.then(() => gate);
    this.streamsTopologyDescriptionOperationTails.set(groupId, tail);
    await previous;
    return () => {
      release();
      if (this.streamsTopologyDescriptionOperationTails.get(groupId) === tail) {
        void tail.then(() => {
          if (this.streamsTopologyDescriptionOperationTails.get(groupId) === tail) {
            this.streamsTopologyDescriptionOperationTails.delete(groupId);
          }
        });
      }
    };
  }

  private async computeStreamsGroupHeartbeatTarget(
    next: StreamsGroupState,
  ): Promise<StreamsGroupHeartbeatTarget | number> {
    const internalTopicsResult = next.topology
      ? await this.configureStreamsInternalTopics(next.topology)
      : 'pending';
    if (internalTopicsResult === 'too-many') {
      return policyViolation;
    }
    let computedTarget: StreamsGroupHeartbeatTarget;
    try {
      const selection = this.streamsGroupAssignmentSelection(next.groupId);
      computedTarget = computeStreamsGroupTargetAssignments(
        next,
        this.logManager,
        selection.assignor,
        selection.configs,
        selection.lastAssignmentConfigs,
      );
    } catch {
      return unknownServerError;
    }
    if (internalTopicsResult === 'ready') {
      return computedTarget;
    }
    return {
      ...computedTarget,
      assignments: new Map([...next.members]
        .filter(([, streamMember]) => streamMember.metadata !== null)
        .map(([memberId]) => [memberId, { activeTasks: [], standbyTasks: [], warmupTasks: [] }])),
      validatedTopologyEpoch: -1,
    };
  }

  private streamsGroupAssignmentSelection(groupId: string): StreamsGroupAssignmentSelection {
    const dynamicConfigs = this.logManager.getDynamicConfigs(kafkaConfigResourceTypes.group, groupId);
    const configuredAssignorName = dynamicConfigs.get('streams.assignor.name');
    const assignor = this.streamsGroupAssignmentSettings.streamsGroupAssignors.find(({ name }) => name === configuredAssignorName) ??
      this.streamsGroupAssignmentSettings.streamsGroupAssignors[0];
    if (!assignor) {
      throw new Error('Kafka Streams group coordinator has no task assignor');
    }
    const configuredStandbyReplicas = dynamicConfigs.get('streams.num.standby.replicas');
    const parsedStandbyReplicas = configuredStandbyReplicas === undefined ? Number.NaN : Number(configuredStandbyReplicas);
    const numStandbyReplicas = Number.isInteger(parsedStandbyReplicas) && parsedStandbyReplicas >= 0 &&
      parsedStandbyReplicas <= this.streamsGroupAssignmentSettings.streamsGroupMaxStandbyReplicas
      ? parsedStandbyReplicas
      : this.streamsGroupAssignmentSettings.streamsGroupNumStandbyReplicas;
    const configuredRackTags = dynamicConfigs.get('streams.rack.aware.assignment.tags');
    const rackAwareAssignmentTags = configuredRackTags === undefined
      ? [...this.streamsGroupAssignmentSettings.streamsGroupRackAwareAssignmentTags]
      : parseStreamsGroupRackTags(
        configuredRackTags,
        this.streamsGroupAssignmentSettings.streamsGroupRackAwareAssignmentTags,
      );
    return {
      assignor,
      configs: { numStandbyReplicas, rackAwareAssignmentTags },
      lastAssignmentConfigs: [
        { key: 'streams.assignor.name', value: assignor.name },
        { key: 'streams.num.standby.replicas', value: String(numStandbyReplicas) },
        { key: 'streams.rack.aware.assignment.tags', value: rackAwareAssignmentTags.join(',') },
      ],
    };
  }

  private streamsGroupHeartbeatStatus(
    groupId: string,
    member: StreamsGroupMemberState | undefined,
    apiVersion: number,
  ): readonly KafkaStreamsGroupStatus[] {
    return kafkaStreamsGroupHeartbeatStatus({
      apiVersion,
      member,
      shutdownRequested: this.streamsGroups.get(groupId)?.shutdownRequestMemberId !== undefined,
      requiredRackAwareTags: () => this.streamsGroupAssignmentSelection(groupId).configs.rackAwareAssignmentTags,
    });
  }

  private async prepareStreamsGroupHeartbeatUpdate(
    request: KafkaStreamsGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    previous: StreamsGroupState | undefined,
    previousMember: StreamsGroupMemberState | undefined,
    staticReplacement: [string, StreamsGroupMemberState] | undefined,
    next: StreamsGroupState,
    existingTopology: StreamsGroupState['topology'],
  ): Promise<StreamsGroupHeartbeatUpdatePlan> {
    const priorMetadata = previousMember?.metadata ?? staticReplacement?.[1].metadata;
    const memberMetadata = createStreamsGroupHeartbeatMemberMetadata(
      request,
      clientId,
      clientHost,
      priorMetadata,
      existingTopology,
    );
    const member = next.members.get(request.memberId) ?? newStreamsGroupMemberState();
    const memberMetadataChanged = !member.metadata || !streamsMemberMetadataEqual(member.metadata, memberMetadata);
    member.metadata = memberMetadata;
    if (request.taskOffsets !== null) {
      member.taskOffsets = request.taskOffsets.map((offset) => ({ ...offset }));
    }
    if (request.taskEndOffsets !== null) {
      member.taskEndOffsets = request.taskEndOffsets.map((offset) => ({ ...offset }));
    }
    next.members.set(request.memberId, member);

    const targetResult = await this.computeStreamsGroupHeartbeatTarget(next);
    if (typeof targetResult === 'number') {
      return { errorCode: targetResult };
    }
    const target = targetResult;
    const assignmentsChanged = !streamsTargetAssignmentsEqual(next.targetAssignments, target.assignments);
    const topologyChanged = !streamsTopologyEqual(existingTopology, next.topology);
    const memberAdded = !previousMember?.metadata;
    const metadataChanged = memberMetadataChanged || memberAdded;
    const groupChanged = hasStreamsGroupHeartbeatChanges(
      next,
      target,
      memberAdded,
      metadataChanged,
      topologyChanged,
      assignmentsChanged,
    );
    const previousCurrentAssignment = previousMember?.currentAssignment ?? staticReplacement?.[1].currentAssignment;
    const targetAssignmentEpoch = applyStreamsGroupHeartbeatTarget(next, previous, target, groupChanged);
    const updatedCurrentAssignment = reconcileStreamsCurrentAssignment(
      next.members.get(request.memberId)?.currentAssignment ?? null,
      target.assignments.get(request.memberId) ?? emptyStreamsGroupTargetAssignment(),
      targetAssignmentEpoch,
      collectStreamsCurrentActiveTaskOwners(next),
      streamsOwnedTasksFromHeartbeat(request),
    );
    if (!updatedCurrentAssignment) {
      return { errorCode: fencedMemberEpoch };
    }
    const currentAssignmentChanged = !streamsCurrentAssignmentsEqual(
      next.members.get(request.memberId)?.currentAssignment,
      updatedCurrentAssignment,
    );
    if (groupChanged || currentAssignmentChanged) {
      next.endpointInformationEpoch = nextStreamsEndpointInformationEpoch(next.endpointInformationEpoch);
    }
    const writes = createStreamsGroupHeartbeatRecordWrites(
      request,
      next,
      target,
      memberMetadata,
      updatedCurrentAssignment,
      staticReplacement,
      groupChanged,
      topologyChanged,
      memberMetadataChanged,
      currentAssignmentChanged,
    );
    return {
      errorCode: null,
      writes,
      previousCurrentAssignment,
      endpointInformationEpoch: next.endpointInformationEpoch,
    };
  }

  async updateStreamsGroupHeartbeat(
    apiVersion: number,
    request: KafkaStreamsGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    const previous = this.streamsGroups.get(request.groupId);
    const previousMember = previous?.members.get(request.memberId);
    const joining = request.memberEpoch === 0;
    const staticReplacement = joining && request.instanceId !== null
      ? [...(previous?.members.entries() ?? [])].find(([memberId, member]) =>
        memberId !== request.memberId && member.metadata?.instanceId === request.instanceId)
      : undefined;
    const validationError = validateExistingStreamsGroupMemberHeartbeat(
      request,
      previous,
      previousMember,
      joining,
      staticReplacement,
      this.streamsGroupMaxSize,
    );
    if (validationError !== null) {
      return streamsHeartbeatError(validationError, request.memberId, request.memberEpoch);
    }

    const next = previous ? cloneStreamsGroupState(previous) : newStreamsGroupState(request.groupId);
    recordStreamsGroupShutdownRequest(next, request);
    if (staticReplacement) {
      next.members.delete(staticReplacement[0]);
      next.targetAssignments.delete(staticReplacement[0]);
      next.members.set(request.memberId, {
        ...staticReplacement[1],
        metadata: null,
        currentAssignment: staticReplacement[1].currentAssignment
          ? resetStreamsStaticMemberAssignment(staticReplacement[1].currentAssignment)
          : null,
      });
    }
    const existingTopology = next.topology;
    const topologyError = applyStreamsGroupHeartbeatTopology(request, joining, next);
    if (topologyError !== null) {
      return streamsHeartbeatError(topologyError, request.memberId, request.memberEpoch);
    }

    const updatePlan = await this.prepareStreamsGroupHeartbeatUpdate(
      request,
      clientId,
      clientHost,
      previous,
      previousMember,
      staticReplacement,
      next,
      existingTopology,
    );
    if (updatePlan.errorCode !== null) {
      return streamsHeartbeatError(updatePlan.errorCode, request.memberId, request.memberEpoch);
    }
    const { writes, previousCurrentAssignment } = updatePlan;
    if (writes.length === 0) {
      const existingGroup = this.streamsGroups.get(request.groupId);
      const existingMember = this.streamsGroups.get(request.groupId)?.members.get(request.memberId);
      if (existingMember) {
        this.touchStreamsGroupMember(request.groupId, request.memberId, existingMember);
      }
      copyStreamsGroupShutdownRequest(existingGroup, next);
      const endpointInformation = streamsGroupHeartbeatEndpointInformation(request, existingGroup, this.logManager);
      return streamsHeartbeatSuccess(
        request.memberId,
        existingMember?.currentAssignment ?? null,
        this.streamsGroupHeartbeatIntervalMs,
        apiVersion,
        joining || request.memberEpoch < (existingMember?.currentAssignment?.memberEpoch ?? 0),
        undefined,
        this.streamsGroupHeartbeatStatus(request.groupId, existingMember, apiVersion),
        endpointInformation.endpointInformationEpoch,
        endpointInformation.partitionsByUserEndpoint,
      );
    }
    if (!await this.context.appendStreamsGroupRecords(partition, writes)) {
      return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
    }
    const committedMember = this.streamsGroups.get(request.groupId)?.members.get(request.memberId);
    if (!committedMember) {
      return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
    }
    const committedGroup = this.streamsGroups.get(request.groupId)!;
    committedGroup.endpointInformationEpoch = updatePlan.endpointInformationEpoch;
    copyStreamsGroupShutdownRequest(committedGroup, next);
    this.touchStreamsGroupMember(request.groupId, request.memberId, committedMember);
    const endpointInformation = streamsGroupHeartbeatEndpointInformation(request, committedGroup, this.logManager);
    return streamsHeartbeatSuccess(
      request.memberId,
      committedMember.currentAssignment,
      this.streamsGroupHeartbeatIntervalMs,
      apiVersion,
      joining || !streamsCurrentAssignmentsEqual(previousCurrentAssignment, committedMember.currentAssignment),
      undefined,
      this.streamsGroupHeartbeatStatus(request.groupId, committedMember, apiVersion),
      endpointInformation.endpointInformationEpoch,
      endpointInformation.partitionsByUserEndpoint,
    );
  }

  async leaveStreamsGroupHeartbeat(
    apiVersion: number,
    request: KafkaStreamsGroupHeartbeatRequest,
    partition: number,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    const group = this.streamsGroups.get(request.groupId);
    const member = group?.members.get(request.memberId);
    if (!group || !member?.metadata || !member.currentAssignment) {
      return streamsHeartbeatError(group ? unknownMemberId : groupIdNotFound, request.memberId, request.memberEpoch);
    }
    if (request.instanceId !== null && member.metadata.instanceId !== request.instanceId) {
      return streamsHeartbeatError(fencedInstanceId, request.memberId, request.memberEpoch);
    }
    if (request.memberEpoch === -2) {
      if (request.instanceId === null) {
        return streamsHeartbeatError(invalidRequest, request.memberId, request.memberEpoch);
      }
      const current = member.currentAssignment;
      const leaving: StreamsGroupMemberAssignment = {
        ...current,
        memberEpoch: -2,
        previousMemberEpoch: current.memberEpoch,
        activeTasks: resetStreamsAssignmentEpochs(current.activeTasks),
        standbyTasks: resetStreamsAssignmentEpochs(current.standbyTasks),
        warmupTasks: resetStreamsAssignmentEpochs(current.warmupTasks),
        activeTasksPendingRevocation: resetStreamsAssignmentEpochs(current.activeTasksPendingRevocation),
        standbyTasksPendingRevocation: resetStreamsAssignmentEpochs(current.standbyTasksPendingRevocation),
        warmupTasksPendingRevocation: resetStreamsAssignmentEpochs(current.warmupTasksPendingRevocation),
      };
      const written = await this.context.appendStreamsGroupRecords(partition, [{
        key: { type: 'streams-group-current-assignment', groupId: request.groupId, memberId: request.memberId },
        value: leaving,
      }]);
      if (!written) {
        return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
      }
      this.touchStreamsGroupMember(request.groupId, request.memberId, member);
      return streamsHeartbeatSuccess(request.memberId, member.currentAssignment, 0, apiVersion, false, -2);
    }

    const next = cloneStreamsGroupState(group);
    const removed = next.members.get(request.memberId);
    if (!removed) {
      return streamsHeartbeatError(unknownMemberId, request.memberId, request.memberEpoch);
    }
    if (removed.heartbeatTimer) {
      clearTimeout(removed.heartbeatTimer);
    }
    next.members.delete(request.memberId);
    next.targetAssignments.delete(request.memberId);
    if (next.members.size === 0) {
      next.shutdownRequestMemberId = undefined;
    }
    next.endpointInformationEpoch = nextStreamsEndpointInformationEpoch(next.endpointInformationEpoch);
    let target: StreamsGroupHeartbeatTarget;
    try {
      const selection = this.streamsGroupAssignmentSelection(request.groupId);
      target = computeStreamsGroupTargetAssignments(
        next,
        this.logManager,
        selection.assignor,
        selection.configs,
        selection.lastAssignmentConfigs,
      );
    } catch {
      return streamsHeartbeatError(unknownServerError, request.memberId, request.memberEpoch);
    }
    next.groupEpoch += 1;
    next.assignmentEpoch = next.groupEpoch;
    next.assignmentTimestamp = BigInt(Date.now());
    next.metadataHash = target.metadataHash;
    next.validatedTopologyEpoch = target.validatedTopologyEpoch;
    next.lastAssignmentConfigs = target.lastAssignmentConfigs.map(({ key, value }) => ({ key, value }));
    next.targetAssignments.clear();
    for (const [memberId, assignment] of target.assignments) {
      next.targetAssignments.set(memberId, { type: 'streams-group-target-assignment', ...assignment });
    }
    const writes: StreamsGroupRecordWrite[] = [
      { key: { type: 'streams-group-member-metadata', groupId: request.groupId, memberId: request.memberId }, value: null },
      { key: { type: 'streams-group-current-assignment', groupId: request.groupId, memberId: request.memberId }, value: null },
      { key: { type: 'streams-group-target-assignment', groupId: request.groupId, memberId: request.memberId }, value: null },
      {
        key: { type: 'streams-group-metadata', groupId: request.groupId },
        value: {
          type: 'streams-group-metadata',
          groupEpoch: next.groupEpoch,
          metadataHash: next.metadataHash,
          validatedTopologyEpoch: next.validatedTopologyEpoch,
          lastAssignmentConfigs: next.lastAssignmentConfigs,
          storedDescriptionTopologyEpoch: next.storedDescriptionTopologyEpoch,
          failedDescriptionTopologyEpoch: next.failedDescriptionTopologyEpoch,
        },
      },
      {
        key: { type: 'streams-group-target-assignment-metadata', groupId: request.groupId },
        value: {
          type: 'streams-group-target-assignment-metadata',
          assignmentEpoch: next.assignmentEpoch,
          assignmentTimestamp: next.assignmentTimestamp,
        },
      },
    ];
    for (const write of targetAssignmentRecordWrites(request.groupId, target.assignments)) {
      writes.push(write);
    }
    if (!await this.context.appendStreamsGroupRecords(partition, writes)) {
      return streamsHeartbeatError(coordinatorNotAvailable, request.memberId, request.memberEpoch);
    }
    const committedGroup = this.streamsGroups.get(request.groupId);
    if (committedGroup) {
      committedGroup.endpointInformationEpoch = next.endpointInformationEpoch;
      committedGroup.shutdownRequestMemberId = next.shutdownRequestMemberId;
    }
    return streamsHeartbeatSuccess(request.memberId, null, 0, apiVersion, false, -1);
  }

  async appendStreamsGroupRecords(
    partition: number,
    writes: readonly StreamsGroupRecordWrite[],
  ): Promise<boolean> {
    if (writes.length === 0) {
      return true;
    }
    const offsetLog = this.offsetsPartitions[partition];
    if (!offsetLog) {
      return false;
    }
    try {
      const timestamp = Date.now();
      const joiningGroupIds = new Set(writes.flatMap(({ key, value }) =>
        key.type === 'streams-group-member-metadata' && value !== null ? [key.groupId] : []));
      const classicGroupTombstones = [...joiningGroupIds].flatMap((groupId) => {
        const key = this.context.emptyClassicGroupMetadataTombstone(groupId);
        return key ? [{ key, value: null, timestamp }] : [];
      });
      const batch = encodeRecordBatch([
        ...classicGroupTombstones,
        ...writes.map(({ key, value }) => ({
          key: encodeStreamsGroupRecordKey(key),
          value: value === null ? null : encodeStreamsGroupRecordValue(value),
          timestamp,
        })),
      ], this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, batch);
      await this.refreshOffsetLogPartition(partition);
      return true;
    } catch {
      return false;
    }
  }

  async configureStreamsInternalTopics(
    topology: KafkaStreamsGroupTopology,
  ): Promise<'ready' | 'pending' | 'too-many'> {
    const topicNames = this.logManager.listTopics().map(({ name }) => name);
    const topicSpecs = new Map<string, {
      partitions: number;
      replicationFactor: number;
      configs: Map<string, string>;
    }>();
    const describedRepartitionSinks = new Set(topology.subtopologies.flatMap(({ repartitionSinkTopics }) =>
      repartitionSinkTopics));
    const describedRepartitionSources = new Set(topology.subtopologies.flatMap(({ repartitionSourceTopics }) =>
      repartitionSourceTopics.map(({ name }) => name)));
    if ([...describedRepartitionSinks].some((name) => !describedRepartitionSources.has(name))) {
      return 'pending';
    }

    for (const subtopology of topology.subtopologies) {
      const sourceNames = new Set(subtopology.sourceTopics);
      for (const pattern of subtopology.sourceTopicRegex) {
        const regex = compileConsumerGroupRegex(pattern);
        if (!regex) {
          return 'pending';
        }
        for (const topicName of topicNames) {
          if (regex.matches(topicName)) {
            sourceNames.add(topicName);
          }
        }
      }
      let inferredPartitions = 0;
      for (const topicName of sourceNames) {
        inferredPartitions = Math.max(inferredPartitions, this.logManager.getTopicPartitionMetadata(topicName).length);
      }
      for (const topic of subtopology.repartitionSourceTopics) {
        inferredPartitions = Math.max(
          inferredPartitions,
          topic.partitions,
          this.logManager.getTopicPartitionMetadata(topic.name).length,
        );
      }
      for (const topic of [...subtopology.repartitionSourceTopics, ...subtopology.stateChangelogTopics]) {
        const partitionCount = topic.partitions > 0 ? topic.partitions : inferredPartitions;
        if (partitionCount < 1) {
          return 'pending';
        }
        const existing = topicSpecs.get(topic.name);
        const configs = new Map(existing?.configs ?? []);
        for (const config of topic.topicConfigs) {
          configs.set(config.key, config.value);
        }
        topicSpecs.set(topic.name, {
          partitions: Math.max(existing?.partitions ?? 0, partitionCount),
          replicationFactor: topic.replicationFactor > 0
            ? topic.replicationFactor
            : existing?.replicationFactor ?? this.streamsGroupDefaultReplicationFactor,
          configs,
        });
      }
    }

    let totalAdditionalPartitions = 0;
    for (const [name, spec] of topicSpecs) {
      const currentPartitions = this.logManager.getTopicPartitionMetadata(name).length;
      totalAdditionalPartitions = Math.min(
        maxPartitionsPerRequest + 1,
        totalAdditionalPartitions + Math.max(0, spec.partitions - currentPartitions),
      );
      if (totalAdditionalPartitions > maxPartitionsPerRequest) {
        return 'too-many';
      }
    }

    const results = await Promise.all([...topicSpecs].map(async ([name, spec]) => {
      try {
        const currentPartitions = this.logManager.getTopicPartitionMetadata(name).length;
        if (currentPartitions >= spec.partitions) {
          return true;
        }
        if (currentPartitions > 0) {
          const expansion = await this.logManager.createPartitions(
            name,
            spec.partitions,
            this.streamsGroupInternalTopicCreationTimeoutMs,
            null,
            false,
          );
          return expansion.status === 'expanded' ||
            (expansion.status === 'invalid-count' && expansion.currentCount >= spec.partitions);
        }
        const result = await this.logManager.createTopicIfAbsent(
          name,
          spec.partitions,
          this.streamsGroupInternalTopicCreationTimeoutMs,
          spec.replicationFactor,
          undefined,
          spec.configs,
        );
        return result.committed;
      } catch {
        return false;
      }
    }));
    return results.every(Boolean) ? 'ready' : 'pending';
  }

  touchStreamsGroupMember(groupId: string, memberId: string, member: StreamsGroupMemberState): void {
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
        () => this.streamsGroups.get(groupId)?.members.get(memberId) === member,
        () => this.expireStreamsGroupMember(groupId, memberId, heartbeatAt),
      );
    }, this.streamsGroupSessionTimeoutMs);
    member.heartbeatTimer.unref?.();
  }

  activateRecoveredStreamsGroupMembers(): void {
    for (const [groupId, group] of this.streamsGroups) {
      for (const [memberId, member] of group.members) {
        if (member.metadata) {
          this.touchStreamsGroupMember(groupId, memberId, member);
        }
      }
    }
  }

  async expireStreamsGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> {
    if (this.closed) {
      return;
    }
    const partition = this.partitionFor(groupId);
    await this.withOffsetPartitionMutation(partition, async () => {
      await this.refreshOffsetLogPartition(partition);
      const member = this.streamsGroups.get(groupId)?.members.get(memberId);
      if (!member || member.lastHeartbeatAt !== heartbeatAt ||
        Date.now() - heartbeatAt < this.streamsGroupSessionTimeoutMs) {
        return;
      }
      await this.removeExpiredStreamsGroupMember(groupId, memberId, partition);
    });
  }

  async removeExpiredStreamsGroupMember(groupId: string, memberId: string, partition: number): Promise<void> {
    await this.leaveStreamsGroupHeartbeat(1, {
      groupId,
      memberId,
      memberEpoch: -1,
      endpointInformationEpoch: 0,
      instanceId: null,
      rackId: null,
      rebalanceTimeoutMs: -1,
      topology: null,
      activeTasks: null,
      standbyTasks: null,
      warmupTasks: null,
      processId: null,
      userEndpoint: null,
      clientTags: null,
      taskOffsets: null,
      taskEndOffsets: null,
      shutdownApplication: false,
    }, partition);
  }

  describeStreamsGroups(
    groupIds: readonly string[],
    includeTopologyDescription = false,
  ): Promise<KafkaStreamsGroupDescribeResponse> {
    const topicNames = this.logManager.listTopics().map(({ name }) => name);
    const response: KafkaStreamsGroupDescribeResponse = {
      throttleTimeMs: 0,
      groups: groupIds.map((groupId): KafkaStreamsGroupDescribedGroup => {
        const group = this.streamsGroups.get(groupId);
        if (!group) {
          return {
            errorCode: groupId.length === 0 ? invalidGroupId : groupIdNotFound,
            errorMessage: groupId.length === 0 ? 'GroupId cannot be empty.' : 'Streams group ' + groupId + ' not found.',
            groupId,
            groupState: '',
            groupEpoch: 0,
            assignmentEpoch: 0,
            topology: null,
            members: [],
            authorizedOperations: -0x8000_0000,
            topologyDescription: null,
            topologyDescriptionStatus: 0,
            assignorName: null,
          };
        }

        const describeTasks = (tasks: {
          readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
          readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
          readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
        } | null | undefined): KafkaStreamsGroupAssignment => {
          const copyTasks = (items: readonly KafkaStreamsGroupTaskIds[]) => items
            .map(({ subtopologyId, partitions }) => ({
              subtopologyId,
              partitions: [...partitions].sort((left, right) => left - right),
            }))
            .sort((left, right) => compareKafkaStrings(left.subtopologyId, right.subtopologyId));
          return {
            activeTasks: copyTasks(tasks?.activeTasks ?? []),
            standbyTasks: copyTasks(tasks?.standbyTasks ?? []),
            warmupTasks: copyTasks(tasks?.warmupTasks ?? []),
          };
        };

        const describedTopology: KafkaStreamsGroupDescribeTopology | null = group.topology === null
          ? null
          : {
            epoch: group.topology.epoch,
            subtopologies: group.topology.subtopologies.map((subtopology) => {
              const sourceTopics = new Set(subtopology.sourceTopics);
              for (const pattern of subtopology.sourceTopicRegex) {
                const regex = compileConsumerGroupRegex(pattern);
                if (!regex) {
                  throw new KafkaProtocolError('Kafka streams group topology contains an invalid source topic regex');
                }
                for (const topicName of topicNames) {
                  if (regex.matches(topicName)) {
                    sourceTopics.add(topicName);
                  }
                }
              }
              return {
                subtopologyId: subtopology.subtopologyId,
                sourceTopics: [...sourceTopics].sort(compareKafkaStrings),
                repartitionSinkTopics: [...subtopology.repartitionSinkTopics].sort(compareKafkaStrings),
                stateChangelogTopics: subtopology.stateChangelogTopics.map((topic) => ({
                  ...topic,
                  topicConfigs: [...topic.topicConfigs],
                })),
                repartitionSourceTopics: subtopology.repartitionSourceTopics.map((topic) => ({
                  ...topic,
                  topicConfigs: [...topic.topicConfigs],
                })),
              };
            }),
          };
        const members = [...group.members.values()]
          .filter((member): member is StreamsGroupMemberState & { metadata: KafkaStreamsGroupMemberMetadataRecord } =>
            member.metadata !== null)
          .sort((left, right) => compareKafkaStrings(left.metadata.memberId, right.metadata.memberId));
        let groupState: string;
        if (members.length === 0) {
          groupState = 'Empty';
        } else if (group.topology === null || group.topology.epoch !== group.validatedTopologyEpoch) {
          groupState = 'NotReady';
        } else if (group.groupEpoch > group.assignmentEpoch) {
          groupState = 'Assigning';
        } else if (members.some((member) => member.currentAssignment?.state !== 1 ||
          member.currentAssignment.memberEpoch !== group.assignmentEpoch)) {
          groupState = 'Reconciling';
        } else {
          groupState = 'Stable';
        }
        const assignorName = group.lastAssignmentConfigs?.find(({ key }) => key === 'streams.assignor.name')?.value ??
          this.streamsGroupAssignmentSettings.streamsGroupAssignors[0]?.name ?? 'sticky';
        return {
          errorCode: 0,
          errorMessage: null,
          groupId,
          groupState,
          groupEpoch: group.groupEpoch,
          assignmentEpoch: group.assignmentEpoch,
          topology: describedTopology,
          members: members.map(({ metadata, currentAssignment }) => ({
            memberId: metadata.memberId,
            memberEpoch: currentAssignment?.memberEpoch ?? 0,
            instanceId: metadata.instanceId,
            rackId: metadata.rackId,
            clientId: metadata.clientId,
            clientHost: metadata.clientHost,
            topologyEpoch: metadata.topologyEpoch,
            processId: metadata.processId,
            userEndpoint: metadata.userEndpoint,
            clientTags: [...metadata.clientTags]
              .sort((left, right) => compareKafkaStrings(left.key, right.key)),
            taskOffsets: group.members.get(metadata.memberId)?.taskOffsets.map((offset) => ({ ...offset })) ?? [],
            taskEndOffsets: group.members.get(metadata.memberId)?.taskEndOffsets.map((offset) => ({ ...offset })) ?? [],
            assignment: describeTasks(currentAssignment),
            targetAssignment: describeTasks(group.targetAssignments.get(metadata.memberId)),
            isClassic: false,
          })),
          authorizedOperations: -0x8000_0000,
          topologyDescription: null,
          topologyDescriptionStatus: includeTopologyDescription ? 1 : 0,
          assignorName,
        };
      }),
    };
    const plugin = this.streamsGroupTopologyDescriptionPlugin;
    if (!includeTopologyDescription || !plugin) {
      return Promise.resolve(response);
    }
    return Promise.all(response.groups.map(async (describedGroup): Promise<KafkaStreamsGroupDescribedGroup> => {
      if (describedGroup.errorCode !== 0) {
        return describedGroup;
      }
      const group = this.streamsGroups.get(describedGroup.groupId);
      const topologyEpoch = group?.topology?.epoch;
      if (!group || topologyEpoch === undefined || group.storedDescriptionTopologyEpoch !== topologyEpoch) {
        return { ...describedGroup, topologyDescription: null, topologyDescriptionStatus: 1 };
      }
      try {
        const topologyDescription = await plugin.getTopology(describedGroup.groupId, topologyEpoch);
        return topologyDescription === null
          ? { ...describedGroup, topologyDescription: null, topologyDescriptionStatus: 1 }
          : { ...describedGroup, topologyDescription, topologyDescriptionStatus: 3 };
      } catch {
        return { ...describedGroup, topologyDescription: null, topologyDescriptionStatus: 2 };
      }
    })).then((groups) => ({ ...response, groups }));
  }

  applyStreamsGroupRecord(key: KafkaStreamsGroupRecordKey, bytes: Uint8Array | null): void {
    if (key.type === 'streams-group-metadata' && bytes === null) {
      const removed = this.streamsGroups.get(key.groupId);
      for (const member of removed?.members.values() ?? []) {
        if (member.heartbeatTimer) {
          clearTimeout(member.heartbeatTimer);
        }
      }
      this.streamsGroups.delete(key.groupId);
      return;
    }
    let group = this.streamsGroups.get(key.groupId);
    if (!group) {
      group = newStreamsGroupState(key.groupId);
      this.streamsGroups.set(key.groupId, group);
    }
    if (bytes === null) {
      deleteStreamsGroupRecordValue(key, group);
      return;
    }
    applyStreamsGroupRecordValue(key, decodeStreamsGroupRecordValue(key, bytes), group);
  }

  private hasConflictingGroupProtocol(groupId: string): boolean {
    return this.context.hasConflictingGroupProtocol(groupId);
  }

}
