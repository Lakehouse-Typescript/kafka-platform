import {
  coordinatorNotAvailable,
  groupIdNotFound,
  invalidGroupId,
} from '../protocol/error-codes.js';
import { KafkaShareGroupCoordinator } from './share-group-coordinator.js';
export type { KafkaShareGroupStateDeletion, KafkaShareGroupStateDeletionResult, KafkaShareGroupStateInitialization, KafkaShareGroupStateInitializationResult } from './share-group-coordinator.js';
import { KafkaClassicGroupCoordinator } from './classic-group-coordinator.js';
import { KafkaConsumerGroupCoordinator } from './consumer-group-coordinator.js';
import { KafkaOffsetCoordinator, offsetsTopic } from './offset-coordinator.js';
import type { KafkaOffsetCommitTopicRequest, KafkaOffsetFetchTopicRequest, KafkaTxnOffsetCommitRequestForCoordinator, OffsetCommitResponseTopic, OffsetValue, PendingOffsetKey } from './offset-coordinator.js';
export type { KafkaOffsetCommitPartitionRequest, KafkaOffsetCommitTopicRequest, KafkaOffsetFetchTopicRequest } from './offset-coordinator.js';
import type { ConsumerGroup, GroupMember, JoinGroupResponse, JoinWaiter, SyncGroupResponse, SyncWaiter } from './classic-group-coordinator.js';
import { KafkaProtocolError } from '../errors.js';
import { KafkaStreamsGroupCoordinator } from './streams-group-coordinator.js';
import { KafkaGroupDeletionCoordinator } from './group-deletion-coordinator.js';
import { KafkaGroupAdminCoordinator } from './group-admin-coordinator.js';
import { ensureKafkaOffsetsTopic } from './group-coordinator-bootstrap.js';
import {
  kafkaConsumerGroupMigrationPolicies,
  type KafkaConsumerGroupMigrationPolicy,
} from './consumer-group-migration.js';
export type { KafkaConsumerGroupMigrationPolicy } from './consumer-group-migration.js';
import {
  type KafkaJoinGroupRequest,
  type KafkaLeaveGroupMember,
  type KafkaLeaveGroupResponse,
  type KafkaSyncGroupRequest,
} from '../protocol/consumer.js';
import { encodeRecordBatch } from '../protocol/produce.js';
import {
  encodeKafkaClassicGroupMetadataKey,
  encodeKafkaClassicGroupMetadataValue,
  type KafkaClassicGroupMetadata,
  type KafkaClassicGroupMemberMetadata,
} from '../protocol/classic-group-record.js';
import {
  encodeConsumerGroupRecordKey,
  encodeConsumerGroupRecordValue,
  type KafkaConsumerGroupRecordKey,
} from '../protocol/consumer-group-record.js';
import type {
  KafkaConsumerGroupHeartbeatRequest,
  KafkaConsumerGroupHeartbeatResponse,
} from '../protocol/consumer-group.js';
import {
  encodeShareGroupRecordKey,
  encodeShareGroupRecordValue,
  type KafkaShareGroupRecordKey,
  type KafkaShareGroupStateTopicPartitions,
} from '../protocol/share-group-record.js';
import {
  encodeStreamsGroupRecordKey,
  type KafkaStreamsGroupRecordKey,
} from '../protocol/streams-group-record.js';
import type {
  KafkaStreamsGroupDescribeResponse,
  KafkaStreamsGroupHeartbeatRequest,
  KafkaStreamsGroupHeartbeatResponse,
  KafkaStreamsGroupTopology,
  KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  KafkaStreamsGroupTopologyDescriptionUpdateResponse,
} from '../protocol/streams-group.js';
import type {
  KafkaShareGroupDescribeResponse,
  KafkaShareGroupHeartbeatRequest,
  KafkaShareGroupHeartbeatResponse,
} from '../protocol/share.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaTransactionManager } from '../storage/transaction-manager.js';
import type {
  KafkaDescribedConsumerGroup,
} from '../protocol/consumer-group-admin.js';
import type {
  KafkaDeletedGroup,
  KafkaDescribedGroup,
  KafkaListedGroup,
} from '../protocol/group-admin.js';
import type {
  KafkaOffsetDeleteRequestOptions,
  KafkaOffsetDeleteResponse,
} from '../protocol/offset-admin.js';
import type {
  KafkaAlterShareGroupOffsetsRequest,
  KafkaAlterShareGroupOffsetsResponse,
  KafkaDeleteShareGroupOffsetsRequest,
  KafkaDeleteShareGroupOffsetsResponse,
} from '../protocol/share-offsets.js';

import type {
  StreamsGroupMemberState,
  StreamsGroupRecordWrite,
  StreamsGroupState,
} from './streams-group-state.js';
import { cloneStreamsGroupState, streamsGroupMetadataWrite } from './streams-group-state.js';

import {
  shareHeartbeatError,
  validateShareGroupHeartbeatRequest,
} from './share-group-state.js';
import type {
  ShareGroupMemberState,
  ShareGroupRecordWrite,
  ShareGroupState,
} from './share-group-state.js';

import type {
  ConsumerGroupMemberState,
  ConsumerGroupRecordWrite,
  ConsumerGroupState,
} from './consumer-group-state.js';
import {
  applyConsumerGroupRecord as applyConsumerGroupRecordState,
  applyShareGroupRecord as applyShareGroupRecordState,
} from './group-coordinator-record-state.js';
import {
  applyClassicGroupMetadata as applyClassicGroupMetadataRecord,
  createSimpleClassicGroup as createSimpleClassicGroupRecord,
} from './group-coordinator-classic-records.js';
import { initializeShareGroupStatePartitions, persistShareGroupStateMetadata } from './share-group-state-initializer.js';
import {
  appendCoordinatorOffsetLogBatch,
  KafkaGroupOffsetLogRecovery,
} from './group-coordinator-offset-log.js';
import type {
  KafkaCoordinatorAddress,
  KafkaGroupCoordinatorOptions,
  KafkaStreamsGroupTopologyDescriptionPlugin,
} from './group-coordinator-types.js';
import {
  createKafkaStreamsGroupAssignmentSettings,
  hasInvalidKafkaStreamsGroupSettings,
  type KafkaStreamsGroupAssignmentSettings,
  type KafkaStreamsGroupSettingsToValidate,
} from './streams-group-assignor.js';
export type {
  KafkaCoordinatorAddress,
  KafkaGroupCoordinatorOptions,
  KafkaStreamsGroupTopologyDescriptionPlugin,
} from './group-coordinator-types.js';
export type { KafkaStreamsGroupTaskAssignor } from './streams-group-assignor.js';

const memberExpirationRetryBaseMs = 1_000;
const memberExpirationRetryMaxMs = 30_000;

interface KafkaGroupCoordinatorSettingsToValidate {
  readonly initialRebalanceDelayMs: number;
  readonly consumerHeartbeatIntervalMs: number;
  readonly consumerSessionTimeoutMs: number;
  readonly consumerAssignors: readonly ('uniform' | 'range')[];
  readonly consumerRackAwareAssignmentEnabled: boolean;
  readonly consumerMaxGroupSize: number;
  readonly classicGroupMaxSize: number;
  readonly consumerGroupMigrationPolicy: KafkaConsumerGroupMigrationPolicy;
  readonly shareGroupHeartbeatIntervalMs: number;
  readonly shareGroupSessionTimeoutMs: number;
  readonly shareGroupMaxSize: number;
  readonly streamsGroupSettings: KafkaStreamsGroupSettingsToValidate;
}

function hasInvalidConsumerGroupSettings(settings: KafkaGroupCoordinatorSettingsToValidate): boolean {
  return !Number.isInteger(settings.consumerHeartbeatIntervalMs) || settings.consumerHeartbeatIntervalMs < 1 ||
    !Number.isInteger(settings.consumerSessionTimeoutMs) || settings.consumerSessionTimeoutMs < 1 ||
    !Number.isInteger(settings.initialRebalanceDelayMs) || settings.initialRebalanceDelayMs < 0 ||
    settings.initialRebalanceDelayMs > 0x7fff_ffff ||
    !Number.isInteger(settings.consumerMaxGroupSize) || settings.consumerMaxGroupSize < 1 ||
    typeof settings.consumerRackAwareAssignmentEnabled !== 'boolean' ||
    !Number.isInteger(settings.classicGroupMaxSize) || settings.classicGroupMaxSize < 1 ||
    !kafkaConsumerGroupMigrationPolicies.includes(settings.consumerGroupMigrationPolicy) ||
    settings.consumerAssignors.length === 0 || settings.consumerAssignors.some((assignor) =>
      assignor !== 'uniform' && assignor !== 'range');
}

function hasInvalidShareGroupSettings(settings: KafkaGroupCoordinatorSettingsToValidate): boolean {
  return !Number.isInteger(settings.shareGroupHeartbeatIntervalMs) || settings.shareGroupHeartbeatIntervalMs < 1 ||
    !Number.isInteger(settings.shareGroupSessionTimeoutMs) || settings.shareGroupSessionTimeoutMs < 1 ||
    !Number.isInteger(settings.shareGroupMaxSize) || settings.shareGroupMaxSize < 1;
}

function hasInvalidGroupCoordinatorSettings(settings: KafkaGroupCoordinatorSettingsToValidate): boolean {
  return hasInvalidConsumerGroupSettings(settings) || hasInvalidShareGroupSettings(settings) ||
    hasInvalidKafkaStreamsGroupSettings(settings.streamsGroupSettings);
}

export class KafkaStreamsTopologyDescriptionPermanentFailure extends Error {}

export class KafkaStreamsTopologyDescriptionTransientFailure extends Error {}

































export class KafkaGroupCoordinator {
  private readonly groups = new Map<string, ConsumerGroup>();
  private readonly pendingClassicMemberIds = new Map<string, number>();
  private readonly consumerGroups = new Map<string, ConsumerGroupState>();
  private readonly shareGroups = new Map<string, ShareGroupState>();
  private readonly streamsGroups = new Map<string, StreamsGroupState>();
  private readonly streamsGroupCoordinator: KafkaStreamsGroupCoordinator;
  private readonly streamsTopologyDescriptionBackoffs: KafkaStreamsGroupCoordinator['streamsTopologyDescriptionBackoffs'];
  private readonly offsets = new Map<string, Map<string, Map<number, OffsetValue>>>();
  private readonly offsetGroupEmptySince = new Map<string, bigint>();
  private readonly offsetLogCursors = new Map<number, bigint>();
  private readonly pendingOffsetLogCursors = new Map<number, bigint>();
  private readonly pendingTransactionalOffsets = new Map<string, Map<string, PendingOffsetKey>>();
  private readonly abortedOffsetTransactions = new Map<number, Map<string, bigint[]>>();
  private readonly offsetRecoveryTails = new Map<number, Promise<void>>();
  private readonly offsetMutationTails = new Map<number, Promise<void>>();
  private readonly pendingClassicGroupWrites = new Set<Promise<boolean>>();
  private readonly pendingClassicGroupTombstones = new Map<string, Promise<boolean>>();
  private readonly pendingGroupDeletions = new Map<string, Promise<void>>();
  private readonly consumerHeartbeatIntervalMs: number;
  private readonly consumerSessionTimeoutMs: number;
  private readonly consumerAssignors: readonly ('uniform' | 'range')[];
  private readonly consumerRackAwareAssignmentEnabled: boolean;
  private readonly consumerMaxGroupSize: number;
  private readonly classicGroupMaxSize: number;
  private readonly consumerGroupMigrationPolicy: KafkaConsumerGroupMigrationPolicy;
  private readonly shareGroupHeartbeatIntervalMs: number;
  private readonly shareGroupSessionTimeoutMs: number;
  private readonly shareGroupMaxSize: number;
  private readonly streamsGroupHeartbeatIntervalMs: number;
  private readonly streamsGroupSessionTimeoutMs: number;
  private readonly streamsGroupMaxSize: number;
  private readonly streamsGroupInternalTopicCreationTimeoutMs: number;
  private readonly streamsGroupDefaultReplicationFactor: number;
  private readonly streamsGroupAssignmentSettings: KafkaStreamsGroupAssignmentSettings;
  private readonly streamsGroupTopologyDescriptionPlugin: KafkaStreamsGroupTopologyDescriptionPlugin | undefined;
  private readonly classicGroupCoordinator: KafkaClassicGroupCoordinator;
  private readonly consumerGroupCoordinator: KafkaConsumerGroupCoordinator;
  private readonly shareGroupCoordinator: KafkaShareGroupCoordinator;
  private readonly offsetCoordinator: KafkaOffsetCoordinator;
  private readonly offsetLogRecovery: KafkaGroupOffsetLogRecovery;
  private readonly groupDeletionCoordinator: KafkaGroupDeletionCoordinator;
  private readonly groupAdminCoordinator: KafkaGroupAdminCoordinator;
  private readonly memberIdSequence = { value: 0 };
  private closed = false;

  private constructor(
    private readonly logManager: KafkaLogManager,
    private readonly broker: KafkaCoordinatorAddress,
    private readonly options: KafkaGroupCoordinatorOptions,
  ) {
    this.consumerHeartbeatIntervalMs = options.consumerHeartbeatIntervalMs ?? 5_000;
    this.consumerSessionTimeoutMs = options.consumerSessionTimeoutMs ?? 45_000;
    this.consumerAssignors = options.consumerAssignors ?? ['uniform', 'range'];
    this.consumerRackAwareAssignmentEnabled = options.consumerRackAwareAssignmentEnabled ?? false;
    this.consumerMaxGroupSize = options.consumerMaxGroupSize ?? 0x7fff_ffff;
    this.classicGroupMaxSize = options.classicGroupMaxSize ?? 0x7fff_ffff;
    this.consumerGroupMigrationPolicy = options.consumerGroupMigrationPolicy ?? 'bidirectional';
    this.shareGroupHeartbeatIntervalMs = options.shareGroupHeartbeatIntervalMs ?? 5_000;
    this.shareGroupSessionTimeoutMs = options.shareGroupSessionTimeoutMs ?? 45_000;
    this.shareGroupMaxSize = options.shareGroupMaxSize ?? 200;
    this.streamsGroupHeartbeatIntervalMs = options.streamsGroupHeartbeatIntervalMs ?? 5_000;
    this.streamsGroupSessionTimeoutMs = options.streamsGroupSessionTimeoutMs ?? 2_147_483_639;
    this.streamsGroupMaxSize = options.streamsGroupMaxSize ?? 0x7fff_ffff;
    this.streamsGroupInternalTopicCreationTimeoutMs = options.streamsGroupInternalTopicCreationTimeoutMs ?? 5_000;
    this.streamsGroupDefaultReplicationFactor = options.streamsGroupDefaultReplicationFactor ?? 1;
    this.streamsGroupAssignmentSettings = createKafkaStreamsGroupAssignmentSettings(options);
    this.streamsGroupTopologyDescriptionPlugin = options.streamsGroupTopologyDescriptionPlugin;
    const initialRebalanceDelayMs = options.initialRebalanceDelayMs ?? 3_000;
    const settingsToValidate: KafkaGroupCoordinatorSettingsToValidate = {
      initialRebalanceDelayMs,
      consumerHeartbeatIntervalMs: this.consumerHeartbeatIntervalMs,
      consumerSessionTimeoutMs: this.consumerSessionTimeoutMs,
      consumerAssignors: this.consumerAssignors,
      consumerRackAwareAssignmentEnabled: this.consumerRackAwareAssignmentEnabled,
      consumerMaxGroupSize: this.consumerMaxGroupSize,
      classicGroupMaxSize: this.classicGroupMaxSize,
      consumerGroupMigrationPolicy: this.consumerGroupMigrationPolicy,
      shareGroupHeartbeatIntervalMs: this.shareGroupHeartbeatIntervalMs,
      shareGroupSessionTimeoutMs: this.shareGroupSessionTimeoutMs,
      shareGroupMaxSize: this.shareGroupMaxSize,
      streamsGroupSettings: {
        ...this.streamsGroupAssignmentSettings,
        streamsGroupHeartbeatIntervalMs: this.streamsGroupHeartbeatIntervalMs,
        streamsGroupSessionTimeoutMs: this.streamsGroupSessionTimeoutMs,
        streamsGroupMaxSize: this.streamsGroupMaxSize,
        streamsGroupInternalTopicCreationTimeoutMs: this.streamsGroupInternalTopicCreationTimeoutMs,
        streamsGroupDefaultReplicationFactor: this.streamsGroupDefaultReplicationFactor,
        streamsGroupTopologyDescriptionPlugin: this.streamsGroupTopologyDescriptionPlugin,
      },
    };
    if (hasInvalidGroupCoordinatorSettings(settingsToValidate)) {
      throw new KafkaProtocolError('Kafka consumer group coordinator settings are invalid');
    }
    this.classicGroupCoordinator = this.createClassicGroupCoordinator(initialRebalanceDelayMs);
    this.shareGroupCoordinator = this.createShareGroupCoordinator();
    this.consumerGroupCoordinator = this.createConsumerGroupCoordinator();
    this.offsetCoordinator = this.createOffsetCoordinator();
    this.streamsGroupCoordinator = this.createStreamsGroupCoordinator();
    this.streamsTopologyDescriptionBackoffs = this.streamsGroupCoordinator.streamsTopologyDescriptionBackoffs;
    this.groupDeletionCoordinator = this.createGroupDeletionCoordinator();
    this.groupAdminCoordinator = this.createGroupAdminCoordinator();
    this.offsetLogRecovery = new KafkaGroupOffsetLogRecovery({
      logManager: this.logManager,
      offsetsPartitions: () => this.offsetsPartitions,
      offsetLogCursors: this.offsetLogCursors,
      pendingOffsetLogCursors: this.pendingOffsetLogCursors,
      offsetRecoveryTails: this.offsetRecoveryTails,
      abortedOffsetTransactions: this.abortedOffsetTransactions,
      groups: this.groups,
      clearPendingTransactionalOffsets: (producerId, partition) =>
        this.clearPendingTransactionalOffsets(producerId, partition),
      hasCommittedOffsets: (groupId) => this.hasCommittedOffsets(groupId),
      hasPendingTransactionalOffsets: (groupId) => this.hasPendingTransactionalOffsets(groupId),
      createSimpleClassicGroup: (groupId) => this.createSimpleClassicGroup(groupId),
      addPendingTransactionalOffset: (producerId, partition, offset) =>
        this.addPendingTransactionalOffset(producerId, partition, offset),
      applyClassicGroupMetadata: (groupId, value) => this.applyClassicGroupMetadata(groupId, value),
      applyConsumerGroupRecord: (key, bytes) => this.applyConsumerGroupRecord(key, bytes),
      applyShareGroupRecord: (key, bytes) => this.applyShareGroupRecord(key, bytes),
      applyStreamsGroupRecord: (key, bytes) => this.applyStreamsGroupRecord(key, bytes),
      updateOffsetGroupEmptySince: (groupId, wasActive, timestamp, memberRemoved) =>
        this.updateOffsetGroupEmptySince(groupId, wasActive, timestamp, memberRemoved),
      isOffsetGroupActive: (groupId) => this.isOffsetGroupActive(groupId),
      deleteOffset: (groupId, topic, partition) => this.deleteOffset(groupId, topic, partition),
      setOffset: (groupId, topic, partition, value) => this.setOffset(groupId, topic, partition, value),
    });
  }

    private createClassicGroupCoordinator(initialRebalanceDelayMs: number): KafkaClassicGroupCoordinator {
    return new KafkaClassicGroupCoordinator({
      brokerNodeId: this.broker.nodeId,
      memberIdSequence: this.memberIdSequence,
      groups: this.groups,
      pendingClassicMemberIds: this.pendingClassicMemberIds,
      pendingClassicGroupTombstones: this.pendingClassicGroupTombstones,
      pendingGroupDeletions: this.pendingGroupDeletions,
      consumerGroups: this.consumerGroups,
      classicGroupMaxSize: this.classicGroupMaxSize,
      shareGroups: this.shareGroups,
      streamsGroups: this.streamsGroups,
      offsetGroupEmptySince: this.offsetGroupEmptySince,
      isClosed: () => this.closed,
      isCoordinatorAvailable: (groupId) => this.isCoordinatorAvailable(groupId),
      partitionFor: (groupId) => this.partitionFor(groupId),
      offsetLogNeedsRecovery: (partition) => this.offsetLogNeedsRecovery(partition),
      refreshOffsetLogPartition: (partition) => this.refreshOffsetLogPartition(partition),
      withOffsetPartitionMutation: (partition, operation) => this.withOffsetPartitionMutation(partition, operation),
      appendClassicGroupMetadata: (group, assignments) => this.appendClassicGroupMetadata(group, assignments),
      joinConsumerGroupClassicProtocol: (request, signal) =>
        this.consumerGroupCoordinator.joinClassicGroupWithinPartitionMutation(request, signal),
      heartbeatConsumerGroupClassicProtocol: (request) =>
        this.consumerGroupCoordinator.heartbeatClassicGroup(request),
      leaveConsumerGroupClassicProtocol: (request) =>
        this.consumerGroupCoordinator.leaveClassicGroup(request),
      convertEmptyConsumerGroupToClassicGroup: (partition, group, protocolType) =>
        this.convertEmptyConsumerGroupToClassicGroup(partition, group, protocolType),
      convertEmptyStreamsGroupToClassicGroup: (partition, group, protocolType) =>
        this.convertEmptyStreamsGroupToClassicGroup(partition, group, protocolType),
      acquireStreamsTopologyDescriptionOperation: (groupId) =>
        this.streamsGroupCoordinator.acquireStreamsTopologyDescriptionOperation(groupId),
      syncConsumerGroupClassicProtocol: (request, signal) =>
        this.consumerGroupCoordinator.syncClassicGroup(request, signal),
      queueClassicGroupMetadataTombstone: (groupId) => this.queueClassicGroupMetadataTombstone(groupId),
    }, initialRebalanceDelayMs);
  }

  private createShareGroupCoordinator(): KafkaShareGroupCoordinator {
    return new KafkaShareGroupCoordinator({
      shareGroups: this.shareGroups,
      groups: this.groups,
      consumerGroups: this.consumerGroups,
      streamsGroups: this.streamsGroups,
      logManager: this.logManager,
      options: this.options,
      shareGroupHeartbeatIntervalMs: this.shareGroupHeartbeatIntervalMs,
      shareGroupSessionTimeoutMs: this.shareGroupSessionTimeoutMs,
      shareGroupMaxSize: this.shareGroupMaxSize,
      isClosed: () => this.closed,
      isCoordinatorAvailable: (groupId) => this.isCoordinatorAvailable(groupId),
      partitionFor: (groupId) => this.partitionFor(groupId),
      withOffsetPartitionMutation: (partition, operation) => this.withOffsetPartitionMutation(partition, operation),
      refreshOffsetLogPartition: (partition) => this.refreshOffsetLogPartition(partition),
      appendShareGroupRecords: (partition, writes) => this.appendShareGroupRecords(partition, writes),
      persistShareGroupStateMetadata: (partition, groupId, group) =>
        this.persistShareGroupStateMetadata(partition, groupId, group),
      initializeShareGroupStatePartitions: (groupId, partition) =>
        this.initializeShareGroupStatePartitions(groupId, partition),
      expireShareGroupMember: (groupId, memberId, heartbeatAt) =>
        this.expireShareGroupMember(groupId, memberId, heartbeatAt),
      runMemberExpiration: (member, heartbeatAt, isCurrentMember, expire, retryDelayMs) =>
        this.runMemberExpiration(member, heartbeatAt, isCurrentMember, expire, retryDelayMs),
    });
  }

  private createConsumerGroupCoordinator(): KafkaConsumerGroupCoordinator {
    return new KafkaConsumerGroupCoordinator({
      brokerNodeId: this.broker.nodeId,
      memberIdSequence: this.memberIdSequence,
      createClassicMemberId: () => this.classicGroupCoordinator.createMemberId(),
      reserveClassicMemberId: (groupId, sessionTimeoutMs) =>
        this.classicGroupCoordinator.reserveMemberId(groupId, sessionTimeoutMs),
      claimClassicMemberIdReservation: (groupId, memberId) =>
        this.classicGroupCoordinator.claimMemberIdReservation(groupId, memberId),
      groups: this.groups,
      consumerGroups: this.consumerGroups,
      shareGroups: this.shareGroups,
      streamsGroups: this.streamsGroups,
      logManager: this.logManager,
      consumerAssignors: this.consumerAssignors,
      consumerHeartbeatIntervalMs: this.consumerHeartbeatIntervalMs,
      consumerSessionTimeoutMs: this.consumerSessionTimeoutMs,
      consumerRackAwareAssignmentEnabled: this.consumerRackAwareAssignmentEnabled,
      consumerMaxGroupSize: this.consumerMaxGroupSize,
      classicGroupMaxSize: this.classicGroupMaxSize,
      consumerGroupMigrationPolicy: this.consumerGroupMigrationPolicy,
      isClosed: () => this.closed,
      isCoordinatorAvailable: (groupId) => this.isCoordinatorAvailable(groupId),
      partitionFor: (groupId) => this.partitionFor(groupId),
      withOffsetPartitionMutation: (partition, operation) => this.withOffsetPartitionMutation(partition, operation),
      refreshOffsetLogPartition: (partition) => this.refreshOffsetLogPartition(partition),
      appendConsumerGroupRecords: (partition, writes, classicGroupTombstoneGroupIds) =>
        this.appendConsumerGroupRecords(partition, writes, classicGroupTombstoneGroupIds),
      completeConsumerGroupDowngrade: (partition, previous, classicGroup, rebalance) =>
        this.completeConsumerGroupDowngrade(partition, previous, classicGroup, rebalance),
      runMemberExpiration: (member, heartbeatAt, isCurrentMember, expire, retryDelayMs) =>
        this.runMemberExpiration(member, heartbeatAt, isCurrentMember, expire, retryDelayMs),
      joinConsumerGroupHeartbeat: (apiVersion, request, clientId, clientHost, partition, isTopicAuthorized) =>
        this.joinConsumerGroupHeartbeat(apiVersion, request, clientId, clientHost, partition, isTopicAuthorized),
      updateConsumerGroupHeartbeat: (apiVersion, request, clientId, clientHost, partition, isTopicAuthorized) =>
        this.updateConsumerGroupHeartbeat(apiVersion, request, clientId, clientHost, partition, isTopicAuthorized),
      leaveConsumerGroupHeartbeat: (groupId, memberId, partition) =>
        this.leaveConsumerGroupHeartbeat(groupId, memberId, partition),
      leaveStaticConsumerGroupHeartbeat: (groupId, memberId, instanceId, partition) =>
        this.leaveStaticConsumerGroupHeartbeat(groupId, memberId, instanceId, partition),
      touchConsumerGroupMember: (groupId, memberId, member) =>
        this.touchConsumerGroupMember(groupId, memberId, member),
      expireConsumerGroupMember: (groupId, memberId, heartbeatAt) =>
        this.expireConsumerGroupMember(groupId, memberId, heartbeatAt),
    });
  }

  private createOffsetCoordinator(): KafkaOffsetCoordinator {
    return new KafkaOffsetCoordinator({
      offsetsTopic,
      offsetsPartitions: () => this.offsetsPartitions,
      offsets: this.offsets,
      offsetGroupEmptySince: this.offsetGroupEmptySince,
      pendingTransactionalOffsets: this.pendingTransactionalOffsets,
      abortedOffsetTransactions: this.abortedOffsetTransactions,
      groups: this.groups,
      consumerGroups: this.consumerGroups,
      shareGroups: this.shareGroups,
      streamsGroups: this.streamsGroups,
      logManager: this.logManager,
      partitionFor: (groupId) => this.partitionFor(groupId),
      isCoordinatorAvailable: (groupId) => this.isCoordinatorAvailable(groupId),
      withOffsetPartitionMutation: (partition, operation) => this.withOffsetPartitionMutation(partition, operation),
      refreshOffsetLogPartition: (partition) => this.refreshOffsetLogPartition(partition),
      appendOffsetLogBatch: (partition, offsetLog, batch) => this.appendOffsetLogBatch(partition, offsetLog, batch),
    });
  }

  private createStreamsGroupCoordinator(): KafkaStreamsGroupCoordinator {
    return new KafkaStreamsGroupCoordinator({
      logManager: this.logManager,
      streamsGroups: this.streamsGroups,
      streamsGroupHeartbeatIntervalMs: this.streamsGroupHeartbeatIntervalMs,
      streamsGroupSessionTimeoutMs: this.streamsGroupSessionTimeoutMs,
      streamsGroupMaxSize: this.streamsGroupMaxSize,
      streamsGroupInternalTopicCreationTimeoutMs: this.streamsGroupInternalTopicCreationTimeoutMs,
      streamsGroupDefaultReplicationFactor: this.streamsGroupDefaultReplicationFactor,
      streamsGroupAssignmentSettings: this.streamsGroupAssignmentSettings,
      streamsGroupTopologyDescriptionPlugin: this.streamsGroupTopologyDescriptionPlugin,
      offsetsPartitions: () => this.offsetsPartitions,
      hasConflictingGroupProtocol: (groupId) => {
        const classicGroup = this.groups.get(groupId);
        return (classicGroup !== undefined && classicGroup.members.size > 0) ||
          this.consumerGroups.has(groupId) || this.shareGroups.has(groupId);
      },
      emptyClassicGroupMetadataTombstone: (groupId) => {
        const classicGroup = this.groups.get(groupId);
        return classicGroup && classicGroup.members.size === 0
          ? encodeKafkaClassicGroupMetadataKey(groupId)
          : undefined;
      },
      isCoordinatorAvailable: (groupId) => this.isCoordinatorAvailable(groupId),
      partitionFor: (groupId) => this.partitionFor(groupId),
      withOffsetPartitionMutation: (partition, operation) => this.withOffsetPartitionMutation(partition, operation),
      refreshOffsetLogPartition: (partition) => this.refreshOffsetLogPartition(partition),
      appendOffsetLogBatch: (partition, offsetLog, batch) => this.appendOffsetLogBatch(partition, offsetLog, batch),
      appendStreamsGroupRecords: (partition, writes) => this.appendStreamsGroupRecords(partition, writes),
      persistStreamsTopologyDescriptionState: (groupId, storedEpoch, failedEpoch) =>
        this.persistStreamsTopologyDescriptionState(groupId, storedEpoch, failedEpoch),
      isClosed: () => this.closed,
      runMemberExpiration: (member, heartbeatAt, isCurrentMember, expire, retryDelayMs) =>
        this.runMemberExpiration(member, heartbeatAt, isCurrentMember, expire, retryDelayMs),
      isPermanentTopologyDescriptionFailure: (cause) =>
        cause instanceof KafkaStreamsTopologyDescriptionPermanentFailure,
    });
  }

  private createGroupDeletionCoordinator(): KafkaGroupDeletionCoordinator {
    return new KafkaGroupDeletionCoordinator({
      groups: this.groups,
      consumerGroups: this.consumerGroups,
      shareGroups: this.shareGroups,
      streamsGroups: this.streamsGroups,
      offsets: this.offsets,
      offsetGroupEmptySince: this.offsetGroupEmptySince,
      pendingGroupDeletions: this.pendingGroupDeletions,
      logManager: this.logManager,
      offsetsPartitions: () => this.offsetsPartitions,
      streamsGroupTopologyDescriptionPlugin: this.streamsGroupTopologyDescriptionPlugin,
      acquireStreamsTopologyDescriptionOperation: (groupId) =>
        this.streamsGroupCoordinator.acquireStreamsTopologyDescriptionOperation(groupId),
      clearTopologyDescriptionBackoff: (groupId) =>
        this.streamsGroupCoordinator.clearTopologyDescriptionBackoff(groupId),
      partitionFor: (groupId) => this.partitionFor(groupId),
      isCoordinatorAvailable: (groupId) => this.isCoordinatorAvailable(groupId),
      withOffsetPartitionMutation: (partition, operation) => this.withOffsetPartitionMutation(partition, operation),
      refreshOffsetLogPartition: (partition) => this.refreshOffsetLogPartition(partition),
      appendOffsetLogBatch: (partition, offsetLog, batch) =>
        this.appendOffsetLogBatch(partition, offsetLog, batch),
      appendStreamsGroupRecords: (partition, writes) => this.appendStreamsGroupRecords(partition, writes),
      persistShareGroupStateMetadata: (partition, groupId, group) =>
        this.persistShareGroupStateMetadata(partition, groupId, group),
      ...(this.options.deleteShareGroupOffsetsState === undefined ? {} : {
        deleteShareGroupOffsetsState: this.options.deleteShareGroupOffsetsState,
      }),
      hasCommittedOffsets: (groupId) => this.hasCommittedOffsets(groupId),
      hasPendingTransactionalOffsets: (groupId) => this.hasPendingTransactionalOffsets(groupId),
      pendingOffsetKeysForGroup: (groupId) => this.pendingOffsetKeysForGroup(groupId),
      removeGroup: (group) => this.removeGroup(group, false),
    });
  }

  private createGroupAdminCoordinator(): KafkaGroupAdminCoordinator {
    return new KafkaGroupAdminCoordinator({
      groups: this.groups,
      consumerGroups: this.consumerGroups,
      shareGroups: this.shareGroups,
      streamsGroups: this.streamsGroups,
      offsets: this.offsets,
      consumerAssignors: this.consumerAssignors,
      logManager: this.logManager,
      hasCommittedOffsets: (groupId) => this.hasCommittedOffsets(groupId),
      hasPendingTransactionalOffsets: (groupId) => this.hasPendingTransactionalOffsets(groupId),
      pendingOffsetGroupIds: () => this.pendingOffsetGroupIds(),
    });
  }

static async open(
    logManager: KafkaLogManager,
    broker: KafkaCoordinatorAddress,
    isControllerLeader: boolean,
    options: KafkaGroupCoordinatorOptions = {},
  ): Promise<KafkaGroupCoordinator> {
    if (!logManager.getTopic(offsetsTopic) && isControllerLeader) {
      await ensureKafkaOffsetsTopic(logManager, options.offsetsTopicReplicationFactor, options.offsetsTopicPartitions);
    }
    const coordinator = new KafkaGroupCoordinator(logManager, broker, options);
    await coordinator.recoverOffsets();
    coordinator.activateRecoveredClassicGroupMembers();
    coordinator.activateRecoveredConsumerGroupMembers();
    coordinator.activateRecoveredShareGroupMembers();
    coordinator.activateRecoveredStreamsGroupMembers();
    return coordinator;
  }

  private get offsetsPartitions(): readonly (KafkaPartitionLog | undefined)[] {
    return this.logManager.getTopic(offsetsTopic) ?? [];
  }

  private appendOffsetLogBatch(
    partition: number,
    offsetLog: KafkaPartitionLog,
    batch: Uint8Array,
  ): Promise<void> {
    return appendCoordinatorOffsetLogBatch(this.logManager, this.broker, partition, offsetLog, batch);
  }

  findCoordinator(groupId: string): { readonly errorCode: number; readonly broker: KafkaCoordinatorAddress } {
    let errorCode: number;
    if (groupId.length === 0) {
      errorCode = invalidGroupId;
    } else {
      errorCode = this.isCoordinatorAvailable(groupId) ? 0 : coordinatorNotAvailable;
    }
    return {
      errorCode,
      broker: this.broker,
    };
  }

  partitionForGroup(groupId: string): number {
    return this.partitionFor(groupId);
  }

  async consumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    return this.consumerGroupCoordinator.consumerGroupHeartbeat(
      apiVersion,
      request,
      clientId,
      clientHost,
      isTopicAuthorized,
    );
  }

  async shareGroupHeartbeat(
    apiVersion: number,
    request: KafkaShareGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
  ): Promise<KafkaShareGroupHeartbeatResponse> {
    if (!this.isCoordinatorAvailable(request.groupId)) {
      return shareHeartbeatError(coordinatorNotAvailable);
    }
    const validation = validateShareGroupHeartbeatRequest(apiVersion, request);
    if (validation.errorCode !== 0) {
      return shareHeartbeatError(validation.errorCode, validation.errorMessage);
    }
    const partition = this.partitionFor(request.groupId);
    return this.withOffsetPartitionMutation(partition, async () => {
      await this.refreshOffsetLogPartition(partition);
      if (!this.isCoordinatorAvailable(request.groupId)) {
        return shareHeartbeatError(coordinatorNotAvailable);
      }
      const classicGroup = this.groups.get(request.groupId);
      if (classicGroup || this.consumerGroups.has(request.groupId) || this.streamsGroups.has(request.groupId)) {
        return shareHeartbeatError(groupIdNotFound);
      }
      if (request.memberEpoch === -1) {
        return this.leaveShareGroupHeartbeat(request.groupId, request.memberId, partition);
      }
      return this.updateShareGroupHeartbeat(request, clientId, clientHost, partition);
    });
  }

  async streamsGroupHeartbeat(
    apiVersion: number,
    request: KafkaStreamsGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    return this.streamsGroupCoordinator.streamsGroupHeartbeat(apiVersion, request, clientId, clientHost);
  }

  async streamsGroupTopologyDescriptionUpdate(
    request: KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  ): Promise<KafkaStreamsGroupTopologyDescriptionUpdateResponse> {
    return this.streamsGroupCoordinator.streamsGroupTopologyDescriptionUpdate(request);
  }

  private isStreamsTopologyDescriptionRequired(groupId: string): boolean {
    return this.streamsGroupCoordinator.isStreamsTopologyDescriptionRequired(groupId);
  }

  private armStreamsTopologyDescriptionBackoff(groupId: string, topologyEpoch: number): void {
    this.streamsGroupCoordinator.armStreamsTopologyDescriptionBackoff(groupId, topologyEpoch);
  }

  private persistStreamsTopologyDescriptionState(
    groupId: string,
    storedEpoch: number | undefined,
    failedEpoch: number | undefined,
  ): Promise<boolean> {
    return this.streamsGroupCoordinator.persistStreamsTopologyDescriptionState(groupId, storedEpoch, failedEpoch);
  }

  private acquireStreamsTopologyDescriptionOperation(groupId: string): Promise<() => void> {
    return this.streamsGroupCoordinator.acquireStreamsTopologyDescriptionOperation(groupId);
  }

  private updateStreamsGroupHeartbeat(
    apiVersion: number,
    request: KafkaStreamsGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    return this.streamsGroupCoordinator.updateStreamsGroupHeartbeat(apiVersion, request, clientId, clientHost, partition);
  }

  private leaveStreamsGroupHeartbeat(
    apiVersion: number,
    request: KafkaStreamsGroupHeartbeatRequest,
    partition: number,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    return this.streamsGroupCoordinator.leaveStreamsGroupHeartbeat(apiVersion, request, partition);
  }

  private appendStreamsGroupRecords(
    partition: number,
    writes: readonly StreamsGroupRecordWrite[],
  ): Promise<boolean> {
    return this.streamsGroupCoordinator.appendStreamsGroupRecords(partition, writes);
  }

  private async configureStreamsInternalTopics(topology: KafkaStreamsGroupTopology): Promise<boolean> {
    return (await this.streamsGroupCoordinator.configureStreamsInternalTopics(topology)) === 'ready';
  }

  private touchStreamsGroupMember(groupId: string, memberId: string, member: StreamsGroupMemberState): void {
    this.streamsGroupCoordinator.touchStreamsGroupMember(groupId, memberId, member);
  }

  private runMemberExpiration(
    member: { heartbeatTimer: ReturnType<typeof setTimeout> | undefined; lastHeartbeatAt: number },
    heartbeatAt: number,
    isCurrentMember: () => boolean,
    expire: () => Promise<void>,
    retryDelayMs = memberExpirationRetryBaseMs,
  ): void {
    const retryAfterFailure = (cause: unknown): void => {
      if (this.closed || member.lastHeartbeatAt !== heartbeatAt || !isCurrentMember()) {
        return;
      }
      try {
        process.emitWarning(
          cause instanceof Error ? cause : new Error(String(cause)),
          { code: 'KAFKA_GROUP_MEMBER_EXPIRATION_RETRY' },
        );
      } catch {
        // Keep a warning handler failure from escaping the timer callback.
      }
      const timer = setTimeout(() => {
        if (member.heartbeatTimer === timer) {
          member.heartbeatTimer = undefined;
        }
        this.runMemberExpiration(
          member,
          heartbeatAt,
          isCurrentMember,
          expire,
          Math.min(retryDelayMs * 2, memberExpirationRetryMaxMs),
        );
      }, retryDelayMs);
      member.heartbeatTimer = timer;
      timer.unref?.();
    };
    let expiration: Promise<void>;
    try {
      expiration = expire();
    } catch (cause) {
      retryAfterFailure(cause);
      return;
    }
    void expiration.catch(retryAfterFailure);
  }

  private activateRecoveredStreamsGroupMembers(): void {
    this.streamsGroupCoordinator.activateRecoveredStreamsGroupMembers();
  }

  private expireStreamsGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> {
    return this.streamsGroupCoordinator.expireStreamsGroupMember(groupId, memberId, heartbeatAt);
  }

  private removeExpiredStreamsGroupMember(groupId: string, memberId: string, partition: number): Promise<void> {
    return this.streamsGroupCoordinator.removeExpiredStreamsGroupMember(groupId, memberId, partition);
  }

  describeShareGroups(
    groupIds: readonly string[],
    includeAuthorizedOperations = false,
  ): KafkaShareGroupDescribeResponse { return this.shareGroupCoordinator.describeShareGroups(groupIds, includeAuthorizedOperations); }

  describeStreamsGroups(
    groupIds: readonly string[],
    includeTopologyDescription = false,
  ): Promise<KafkaStreamsGroupDescribeResponse> {
    return this.streamsGroupCoordinator.describeStreamsGroups(groupIds, includeTopologyDescription);
  }

  shareGroupInitializedPartitions(groupId: string): readonly KafkaShareGroupStateTopicPartitions[] { return this.shareGroupCoordinator.shareGroupInitializedPartitions(groupId); }

  async alterShareGroupOffsets(
    request: KafkaAlterShareGroupOffsetsRequest,
  ): Promise<KafkaAlterShareGroupOffsetsResponse> { return this.shareGroupCoordinator.alterShareGroupOffsets(request); }

  async deleteShareGroupOffsets(
    request: KafkaDeleteShareGroupOffsetsRequest,
  ): Promise<KafkaDeleteShareGroupOffsetsResponse> { return this.shareGroupCoordinator.deleteShareGroupOffsets(request); }

  private async updateShareGroupHeartbeat(
    request: KafkaShareGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
  ): Promise<KafkaShareGroupHeartbeatResponse> { return this.shareGroupCoordinator.updateShareGroupHeartbeat(request, clientId, clientHost, partition); }

  private async persistShareGroupStateMetadata(
    partition: number,
    groupId: string,
    group: ShareGroupState,
  ): Promise<boolean> {
    return persistShareGroupStateMetadata(
      (targetPartition, writes) => this.appendShareGroupRecords(targetPartition, writes),
      partition,
      groupId,
      group,
    );
  }

  private async initializeShareGroupStatePartitions(groupId: string, offsetPartition: number): Promise<number> {
    return initializeShareGroupStatePartitions({
      groups: this.shareGroups,
      logManager: this.logManager,
      initialize: this.options.initializeShareGroupState,
      appendRecords: (partition, writes) => this.appendShareGroupRecords(partition, writes),
    }, groupId, offsetPartition);
  }

  private async leaveShareGroupHeartbeat(
    groupId: string,
    memberId: string,
    partition: number,
  ): Promise<KafkaShareGroupHeartbeatResponse> { return this.shareGroupCoordinator.leaveShareGroupHeartbeat(groupId, memberId, partition); }

  private async appendShareGroupRecords(
    partition: number,
    writes: readonly ShareGroupRecordWrite[],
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
      const batch = encodeRecordBatch(writes.map(({ key, value }) => ({
        key: encodeShareGroupRecordKey(key),
        value: value === null ? null : encodeShareGroupRecordValue(value),
        timestamp,
      })), this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, batch);
    } catch {
      return false;
    }
    await this.refreshOffsetLogPartition(partition);
    return true;
  }

  private async joinConsumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    return this.consumerGroupCoordinator.joinConsumerGroupHeartbeat(
      apiVersion,
      request,
      clientId,
      clientHost,
      partition,
      isTopicAuthorized,
    );
  }

  private async updateConsumerGroupHeartbeat(
    apiVersion: number,
    request: KafkaConsumerGroupHeartbeatRequest,
    clientId: string,
    clientHost: string,
    partition: number,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    return this.consumerGroupCoordinator.updateConsumerGroupHeartbeat(
      apiVersion,
      request,
      clientId,
      clientHost,
      partition,
      isTopicAuthorized,
    );
  }

  private async leaveConsumerGroupHeartbeat(
    groupId: string,
    memberId: string,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> { return this.consumerGroupCoordinator.leaveConsumerGroupHeartbeat(groupId, memberId, partition); }

  private async leaveStaticConsumerGroupHeartbeat(
    groupId: string,
    memberId: string,
    instanceId: string | null,
    partition: number,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> { return this.consumerGroupCoordinator.leaveStaticConsumerGroupHeartbeat(groupId, memberId, instanceId, partition); }

  private async appendConsumerGroupRecords(
    partition: number,
    writes: readonly ConsumerGroupRecordWrite[],
    classicGroupTombstoneGroupIds: readonly string[] = [],
  ): Promise<boolean> {
    if (writes.length === 0) {
      return true;
    }
    const offsetLog = this.offsetsPartitions[partition];
    if (!offsetLog) {
      return false;
    }
    const timestamp = Date.now();
    try {
      const joiningGroupIds = new Set(writes.flatMap(({ key, value }) =>
        key.type === 'member-metadata' && value !== null && !this.consumerGroups.has(key.groupId)
          ? [key.groupId]
          : []));
      const migrationTombstoneGroupIds = new Set(classicGroupTombstoneGroupIds);
      const classicGroupTombstones = [...new Set([...joiningGroupIds, ...migrationTombstoneGroupIds])].flatMap((groupId) => {
        const classicGroup = this.groups.get(groupId);
        return classicGroup && (classicGroup.members.size === 0 || migrationTombstoneGroupIds.has(groupId))
          ? [{ key: encodeKafkaClassicGroupMetadataKey(groupId), value: null, timestamp }]
          : [];
      });
      const batch = encodeRecordBatch([
        ...classicGroupTombstones,
        ...writes.map(({ key, value }) => ({
          key: encodeConsumerGroupRecordKey(key),
          value: value === null ? null : encodeConsumerGroupRecordValue(value),
          timestamp,
        })),
      ], this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, batch);
    } catch {
      return false;
    }
    for (const groupId of classicGroupTombstoneGroupIds) {
      this.classicGroupCoordinator.removeGroupForMigration(groupId);
    }
    await this.refreshOffsetLogPartition(partition);
    return true;
  }

  private async completeConsumerGroupDowngrade(
    partition: number,
    previous: ConsumerGroupState,
    classicGroup: ConsumerGroup,
    rebalance = true,
  ): Promise<boolean> {
    const offsetLog = this.offsetsPartitions[partition];
    if (!offsetLog || !this.isCoordinatorAvailable(classicGroup.groupId) ||
      this.partitionFor(classicGroup.groupId) !== partition || classicGroup.members.size === 0 ||
      classicGroup.members.size > this.classicGroupMaxSize || classicGroup.protocolType !== 'consumer' ||
      classicGroup.protocolName.length === 0) {
      return false;
    }
    const members: KafkaClassicGroupMemberMetadata[] = [];
    for (const member of classicGroup.members.values()) {
      const subscription = member.protocols.get(classicGroup.protocolName);
      const assignment = classicGroup.assignments.get(member.memberId);
      if (subscription === undefined || assignment === undefined) {
        return false;
      }
      members.push({
        memberId: member.memberId,
        groupInstanceId: member.groupInstanceId,
        clientId: member.clientId,
        clientHost: member.clientHost,
        rebalanceTimeoutMs: member.rebalanceTimeoutMs,
        sessionTimeoutMs: member.sessionTimeoutMs,
        subscription,
        assignment,
      });
    }
    const timestamp = Date.now();
    const groupMemberIds = new Set([...previous.members.keys(), ...previous.targetAssignments.keys()]);
    const writes = [
      ...[...groupMemberIds].flatMap((memberId) => [
        { key: encodeConsumerGroupRecordKey({ type: 'member-metadata', groupId: previous.groupId, memberId }), value: null, timestamp },
        { key: encodeConsumerGroupRecordKey({ type: 'current-assignment', groupId: previous.groupId, memberId }), value: null, timestamp },
        { key: encodeConsumerGroupRecordKey({ type: 'target-assignment', groupId: previous.groupId, memberId }), value: null, timestamp },
      ]),
      { key: encodeConsumerGroupRecordKey({ type: 'target-assignment-metadata', groupId: previous.groupId }), value: null, timestamp },
      { key: encodeConsumerGroupRecordKey({ type: 'group-metadata', groupId: previous.groupId }), value: null, timestamp },
      {
        key: encodeKafkaClassicGroupMetadataKey(classicGroup.groupId),
        value: encodeKafkaClassicGroupMetadataValue({
          protocolType: classicGroup.protocolType,
          generationId: classicGroup.generationId,
          protocolName: classicGroup.protocolName,
          leaderId: classicGroup.leaderId,
          currentStateTimestamp: BigInt(timestamp),
          members,
        }),
        timestamp,
      },
    ];
    try {
      const batch = encodeRecordBatch(writes, this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, batch);
      await this.refreshOffsetLogPartition(partition);
    } catch {
      return false;
    }
    const persistedGroup = this.groups.get(classicGroup.groupId);
    if (!persistedGroup) {
      return false;
    }
    if (rebalance) {
      this.classicGroupCoordinator.beginRebalance(persistedGroup);
      this.classicGroupCoordinator.scheduleRebalance(
        persistedGroup,
        this.classicGroupCoordinator.maxRebalanceTimeout(persistedGroup),
      );
    }
    this.consumerGroupCoordinator.clearClassicSyncTimeouts(classicGroup.groupId);
    return true;
  }

  private async convertEmptyConsumerGroupToClassicGroup(
    partition: number,
    group: ConsumerGroupState,
    protocolType: string,
  ): Promise<boolean> {
    const offsetLog = this.offsetsPartitions[partition];
    if (!offsetLog || !this.isCoordinatorAvailable(group.groupId) ||
      this.partitionFor(group.groupId) !== partition || group.members.size !== 0 || protocolType.length === 0) {
      return false;
    }
    const timestamp = Date.now();
    const writes = [
      ...[...new Set([...group.members.keys(), ...group.targetAssignments.keys()])].flatMap((memberId) => [
        { key: encodeConsumerGroupRecordKey({ type: 'member-metadata', groupId: group.groupId, memberId }), value: null, timestamp },
        { key: encodeConsumerGroupRecordKey({ type: 'current-assignment', groupId: group.groupId, memberId }), value: null, timestamp },
        { key: encodeConsumerGroupRecordKey({ type: 'target-assignment', groupId: group.groupId, memberId }), value: null, timestamp },
      ]),
      { key: encodeConsumerGroupRecordKey({ type: 'target-assignment-metadata', groupId: group.groupId }), value: null, timestamp },
      { key: encodeConsumerGroupRecordKey({ type: 'group-metadata', groupId: group.groupId }), value: null, timestamp },
      {
        key: encodeKafkaClassicGroupMetadataKey(group.groupId),
        value: encodeKafkaClassicGroupMetadataValue({
          protocolType: '',
          generationId: 0,
          protocolName: null,
          leaderId: null,
          currentStateTimestamp: BigInt(timestamp),
          members: [],
        }),
        timestamp,
      },
    ];
    try {
      const batch = encodeRecordBatch(writes, this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, batch);
      await this.refreshOffsetLogPartition(partition);
      return this.groups.has(group.groupId) && !this.consumerGroups.has(group.groupId);
    } catch {
      return false;
    }
  }

  private async convertEmptyStreamsGroupToClassicGroup(
    partition: number,
    group: StreamsGroupState,
    protocolType: string,
  ): Promise<boolean> {
    const offsetLog = this.offsetsPartitions[partition];
    if (!offsetLog || !this.isCoordinatorAvailable(group.groupId) ||
      this.partitionFor(group.groupId) !== partition || group.members.size !== 0 || protocolType.length === 0) {
      return false;
    }
    const plugin = this.streamsGroupTopologyDescriptionPlugin;
    if (plugin && group.storedDescriptionTopologyEpoch !== -1) {
      if (group.storedDescriptionTopologyEpoch !== -2) {
        const next = cloneStreamsGroupState(group);
        next.storedDescriptionTopologyEpoch = -2;
        if (!await this.streamsGroupCoordinator.appendStreamsGroupRecords(
          partition,
          [streamsGroupMetadataWrite(next)],
        )) {
          return false;
        }
      }
      try {
        await plugin.deleteTopology(group.groupId);
      } catch {
        return false;
      }
      this.streamsGroupCoordinator.clearTopologyDescriptionBackoff(group.groupId);
    }

    const timestamp = Date.now();
    const groupMemberIds = new Set([...group.members.keys(), ...group.targetAssignments.keys()]);
    const writes = [
      ...[...groupMemberIds].flatMap((memberId) => [
        { key: encodeStreamsGroupRecordKey({ type: 'streams-group-member-metadata', groupId: group.groupId, memberId }), value: null, timestamp },
        { key: encodeStreamsGroupRecordKey({ type: 'streams-group-current-assignment', groupId: group.groupId, memberId }), value: null, timestamp },
        { key: encodeStreamsGroupRecordKey({ type: 'streams-group-target-assignment', groupId: group.groupId, memberId }), value: null, timestamp },
      ]),
      { key: encodeStreamsGroupRecordKey({ type: 'streams-group-target-assignment-metadata', groupId: group.groupId }), value: null, timestamp },
      { key: encodeStreamsGroupRecordKey({ type: 'streams-group-topology', groupId: group.groupId }), value: null, timestamp },
      { key: encodeStreamsGroupRecordKey({ type: 'streams-group-metadata', groupId: group.groupId }), value: null, timestamp },
      {
        key: encodeKafkaClassicGroupMetadataKey(group.groupId),
        value: encodeKafkaClassicGroupMetadataValue({
          protocolType: '',
          generationId: 0,
          protocolName: null,
          leaderId: null,
          currentStateTimestamp: BigInt(timestamp),
          members: [],
        }),
        timestamp,
      },
    ];
    try {
      const batch = encodeRecordBatch(writes, this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, batch);
      await this.refreshOffsetLogPartition(partition);
      return this.groups.has(group.groupId) && !this.streamsGroups.has(group.groupId);
    } catch {
      return false;
    }
  }

  private async appendClassicGroupMetadata(
    group: ConsumerGroup,
    assignments: ReadonlyMap<string, Uint8Array>,
  ): Promise<boolean> {
    const partition = this.partitionFor(group.groupId);
    const offsetLog = this.offsetsPartitions[partition];
    if (!offsetLog || !this.isCoordinatorAvailable(group.groupId)) {
      return false;
    }
    const members: KafkaClassicGroupMemberMetadata[] = [];
    for (const member of group.members.values()) {
      const subscription = member.protocols.get(group.protocolName);
      const assignment = assignments.get(member.memberId);
      if (subscription === undefined || assignment === undefined) {
        return false;
      }
      members.push({
        memberId: member.memberId,
        groupInstanceId: member.groupInstanceId,
        clientId: member.clientId,
        clientHost: member.clientHost,
        rebalanceTimeoutMs: member.rebalanceTimeoutMs,
        sessionTimeoutMs: member.sessionTimeoutMs,
        subscription,
        assignment,
      });
    }
    const currentStateTimestamp = members.length === 0 && group.currentStateTimestamp >= 0n
      ? group.currentStateTimestamp
      : BigInt(Date.now());
    try {
      const record = encodeRecordBatch([{
        key: encodeKafkaClassicGroupMetadataKey(group.groupId),
        value: encodeKafkaClassicGroupMetadataValue({
          protocolType: group.protocolType,
          generationId: group.generationId,
          protocolName: members.length === 0 ? null : group.protocolName,
          leaderId: members.length === 0 ? null : group.leaderId,
          currentStateTimestamp,
          members,
        }),
        timestamp: Date.now(),
      }], this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, record);
    } catch {
      return false;
    }
    group.currentStateTimestamp = currentStateTimestamp;
    group.persisted = true;
    try {
      await this.refreshOffsetLogPartition(partition);
      return true;
    } catch {
      return false;
    }
  }

  private queueClassicGroupMetadataTombstone(groupId: string): void {
    const partition = this.partitionFor(groupId);
    const write = this.withOffsetPartitionMutation(partition, async () => {
      const offsetLog = this.offsetsPartitions[partition];
      if (!offsetLog) {
        return false;
      }
      const batch = encodeRecordBatch([{
        key: encodeKafkaClassicGroupMetadataKey(groupId),
        value: null,
        timestamp: Date.now(),
      }], this.logManager.maxBatchBytes);
      await this.appendOffsetLogBatch(partition, offsetLog, batch);
      await this.refreshOffsetLogPartition(partition);
      return true;
    }).then((persisted) => persisted, () => false);
    this.pendingClassicGroupWrites.add(write);
    this.pendingClassicGroupTombstones.set(groupId, write);
    void write.then(() => {
      this.pendingClassicGroupWrites.delete(write);
      if (this.pendingClassicGroupTombstones.get(groupId) === write) {
        this.pendingClassicGroupTombstones.delete(groupId);
      }
    });
  }

  private activateRecoveredClassicGroupMembers(): void {
    for (const [groupId, group] of this.groups) {
      for (const [memberId, member] of group.members) {
        if (!member.heartbeatTimer) {
          this.refreshMemberTimer(group, member);
        }
        if (memberId === group.leaderId) {
          this.offsetGroupEmptySince.delete(groupId);
        }
      }
      if (group.members.size > this.classicGroupMaxSize) {
        this.classicGroupCoordinator.beginRebalance(group);
        this.classicGroupCoordinator.scheduleRebalance(
          group,
          this.classicGroupCoordinator.maxRebalanceTimeout(group),
        );
      }
    }
  }

  private touchConsumerGroupMember(
    groupId: string,
    memberId: string,
    member: ConsumerGroupMemberState,
  ): void { this.consumerGroupCoordinator.touchConsumerGroupMember(groupId, memberId, member); }

  private activateRecoveredConsumerGroupMembers(): void { this.consumerGroupCoordinator.activateRecoveredConsumerGroupMembers(); }

  private touchShareGroupMember(
    groupId: string,
    memberId: string,
    member: ShareGroupMemberState,
  ): void { this.shareGroupCoordinator.touchShareGroupMember(groupId, memberId, member); }

  private activateRecoveredShareGroupMembers(): void { this.shareGroupCoordinator.activateRecoveredShareGroupMembers(); }

  private async expireShareGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> { return this.shareGroupCoordinator.expireShareGroupMember(groupId, memberId, heartbeatAt); }

  private async expireConsumerGroupMember(groupId: string, memberId: string, heartbeatAt: number): Promise<void> { return this.consumerGroupCoordinator.expireConsumerGroupMember(groupId, memberId, heartbeatAt); }

  listGroups(statesFilter: readonly string[], typesFilter: readonly string[]): readonly KafkaListedGroup[] {
    return this.groupAdminCoordinator.listGroups(statesFilter, typesFilter);
  }

  describeGroups(groupIds: readonly string[], apiVersion: number): readonly KafkaDescribedGroup[] {
    return this.groupAdminCoordinator.describeGroups(groupIds, apiVersion);
  }

  describeConsumerGroups(groupIds: readonly string[]): readonly KafkaDescribedConsumerGroup[] {
    return this.groupAdminCoordinator.describeConsumerGroups(groupIds);
  }



  async deleteGroups(groupIds: readonly string[]): Promise<readonly KafkaDeletedGroup[]> {
    const results = await this.groupDeletionCoordinator.deleteGroups(groupIds);
    for (const result of results) {
      if (result.errorCode === 0) {
        this.consumerGroupCoordinator.clearClassicSyncTimeouts(result.groupId);
      }
    }
    return results;
  }

  async joinGroup(
    request: KafkaJoinGroupRequest & {
      readonly apiVersion?: number;
      readonly clientId?: string;
      readonly clientHost?: string;
    },
    signal?: AbortSignal,
    isTopicAuthorized?: (topicName: string) => boolean,
  ): Promise<JoinGroupResponse> {
    const consumerGroup = this.consumerGroups.get(request.groupId);
    return consumerGroup && consumerGroup.members.size > 0
      ? this.consumerGroupCoordinator.joinClassicGroup(request, signal, isTopicAuthorized)
      : this.classicGroupCoordinator.joinGroup(request, signal);
  }

  heartbeat(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
  }): number {
    return this.consumerGroups.has(request.groupId)
      ? this.consumerGroupCoordinator.heartbeatClassicGroup(request)
      : this.classicGroupCoordinator.heartbeat(request);
  }

  async leaveGroup(request: {
    readonly groupId: string;
    readonly members: readonly KafkaLeaveGroupMember[];
  }): Promise<KafkaLeaveGroupResponse> {
    return this.consumerGroups.has(request.groupId)
      ? this.consumerGroupCoordinator.leaveClassicGroup(request)
      : this.classicGroupCoordinator.leaveGroup(request);
  }

  async syncGroup(
    request: KafkaSyncGroupRequest,
    signal?: AbortSignal,
  ): Promise<SyncGroupResponse> {
    return this.consumerGroups.has(request.groupId)
      ? this.consumerGroupCoordinator.syncClassicGroup(request, signal)
      : this.classicGroupCoordinator.syncGroup(request, signal);
  }

  async commitOffsets(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion: number;
    readonly retentionTimeMs?: bigint;
    readonly topics: readonly KafkaOffsetCommitTopicRequest[];
  }): Promise<readonly OffsetCommitResponseTopic[]> { return this.offsetCoordinator.commitOffsets(request); }

  private async commitOffsetsWithPartitionLock(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion: number;
    readonly retentionTimeMs?: bigint;
    readonly topics: readonly KafkaOffsetCommitTopicRequest[];
  }): Promise<readonly OffsetCommitResponseTopic[]> { return this.offsetCoordinator.commitOffsetsWithPartitionLock(request); }

  async commitTransactionalOffsets(
    request: KafkaTxnOffsetCommitRequestForCoordinator,
    transactionManager: KafkaTransactionManager,
  ): Promise<readonly OffsetCommitResponseTopic[]> { return this.offsetCoordinator.commitTransactionalOffsets(request, transactionManager); }

  private async commitTransactionalOffsetsWithPartitionLock(
    request: KafkaTxnOffsetCommitRequestForCoordinator,
    transactionManager: KafkaTransactionManager,
  ): Promise<readonly OffsetCommitResponseTopic[]> { return this.offsetCoordinator.commitTransactionalOffsetsWithPartitionLock(request, transactionManager); }

  async deleteOffsets(request: KafkaOffsetDeleteRequestOptions): Promise<KafkaOffsetDeleteResponse> { return this.offsetCoordinator.deleteOffsets(request); }

  private async deleteOffsetsWithPartitionLock(
    request: KafkaOffsetDeleteRequestOptions,
    offsetLogPartition: number,
  ): Promise<KafkaOffsetDeleteResponse> { return this.offsetCoordinator.deleteOffsetsWithPartitionLock(request, offsetLogPartition); }

  async fetchOffsets(groupId: string, topics: readonly KafkaOffsetFetchTopicRequest[]): Promise<readonly {
    readonly name: string;
    readonly partitions: readonly {
      readonly partitionIndex: number;
      readonly committedOffset: bigint;
      readonly committedLeaderEpoch: number;
      readonly metadata: string | null;
      readonly errorCode: number;
    }[];
  }[]> { return this.offsetCoordinator.fetchOffsets(groupId, topics); }

  async fetchOffsetsResult(
    groupId: string,
    topics: readonly KafkaOffsetFetchTopicRequest[] | null,
    options: {
      readonly apiVersion?: number;
      readonly memberId?: string | null;
      readonly memberEpoch?: number;
      readonly requireStable?: boolean;
    } = {},
  ): Promise<{
    readonly errorCode: number;
    readonly topics: readonly {
      readonly name: string;
      readonly partitions: readonly {
        readonly partitionIndex: number;
        readonly committedOffset: bigint;
        readonly committedLeaderEpoch: number;
        readonly metadata: string | null;
        readonly errorCode: number;
      }[];
    }[];
  }> { return this.offsetCoordinator.fetchOffsetsResult(groupId, topics, options); }

  async close(): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    this.classicGroupCoordinator.close();
    this.consumerGroupCoordinator.close();
    for (const group of this.groups.values()) {
      if (group.rebalanceTimer) {
        clearTimeout(group.rebalanceTimer);
        group.rebalanceTimer = undefined;
      }
      if (group.syncTimer) {
        clearTimeout(group.syncTimer);
        group.syncTimer = undefined;
      }
      for (const member of group.members.values()) {
        if (member.heartbeatTimer) {
          clearTimeout(member.heartbeatTimer);
          member.heartbeatTimer = undefined;
        }
      }
      for (const waiter of group.joinWaiters.splice(0)) {
        this.removeJoinAbortListener(waiter);
        waiter.resolve(this.joinError(coordinatorNotAvailable, waiter.memberId));
      }
      for (const waiter of group.syncWaiters.splice(0)) {
        this.clearSyncWaiter(waiter);
        waiter.resolve(this.syncError(coordinatorNotAvailable));
      }
    }
    for (const group of this.consumerGroups.values()) {
      for (const member of group.members.values()) {
        if (member.heartbeatTimer) {
          clearTimeout(member.heartbeatTimer);
          member.heartbeatTimer = undefined;
        }
      }
    }
    for (const group of this.shareGroups.values()) {
      for (const member of group.members.values()) {
        if (member.heartbeatTimer) {
          clearTimeout(member.heartbeatTimer);
          member.heartbeatTimer = undefined;
        }
      }
    }
    this.streamsGroupCoordinator.close();
    this.groups.clear();
    this.consumerGroups.clear();
    this.shareGroups.clear();
    this.streamsGroups.clear();
    await Promise.all([...this.offsetRecoveryTails.values(), ...this.pendingClassicGroupWrites]);
  }

  private async withOffsetPartitionMutation<T>(partition: number, operation: () => Promise<T>): Promise<T> {
    const previous = this.offsetMutationTails.get(partition) ?? Promise.resolve();
    let release = (): void => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const tail = previous.then(() => gate);
    this.offsetMutationTails.set(partition, tail);
    await previous;
    try {
      return await operation();
    } finally {
      release();
      if (this.offsetMutationTails.get(partition) === tail) {
        void tail.then(() => {
          if (this.offsetMutationTails.get(partition) === tail) {
            this.offsetMutationTails.delete(partition);
          }
        });
      }
    }
  }

  private validateOffsetCommitMember(request: {
    readonly groupId: string;
    readonly generationId: number;
    readonly memberId: string;
    readonly groupInstanceId?: string | null;
    readonly apiVersion?: number;
    readonly isTransactional?: boolean;
  }): number { return this.offsetCoordinator.validateOffsetCommitMember(request); }

  private validateModernOffsetCommitPartition(
    request: {
      readonly groupId: string;
      readonly generationId: number;
      readonly memberId: string;
      readonly apiVersion: number;
      readonly isTransactional?: boolean;
    },
    topicName: string,
    partitionIndex: number,
  ): number { return this.offsetCoordinator.validateModernOffsetCommitPartition(request, topicName, partitionIndex); }

  private validateOffsetFetchMember(request: {
    readonly groupId: string;
    readonly memberId: string | null;
    readonly memberEpoch: number;
  }): number { return this.offsetCoordinator.validateOffsetFetchMember(request); }

  private scheduleRebalance(group: ConsumerGroup, timeoutMs: number): void { this.classicGroupCoordinator.scheduleRebalance(group, timeoutMs); }

  private refreshRebalanceTimerRef(group: ConsumerGroup): void { this.classicGroupCoordinator.refreshRebalanceTimerRef(group); }

  private maybeCompleteRebalance(group: ConsumerGroup): void { this.classicGroupCoordinator.maybeCompleteRebalance(group); }

  private beginRebalance(group: ConsumerGroup): void { this.classicGroupCoordinator.beginRebalance(group); }

  private completeRebalance(group: ConsumerGroup): void { this.classicGroupCoordinator.completeRebalance(group); }

  private selectProtocol(
    group: ConsumerGroup,
    candidate?: ReadonlyMap<string, Uint8Array>,
    replacingMemberId?: string,
  ): string | undefined { return this.classicGroupCoordinator.selectProtocol(group, candidate, replacingMemberId); }

  private maxRebalanceTimeout(group: ConsumerGroup): number { return this.classicGroupCoordinator.maxRebalanceTimeout(group); }

  private refreshMemberTimer(group: ConsumerGroup, member: GroupMember): void { this.classicGroupCoordinator.refreshMemberTimer(group, member); }

  private removeMember(group: ConsumerGroup, memberId: string): void { this.classicGroupCoordinator.removeMember(group, memberId); }

  private removeMemberAndRebalance(group: ConsumerGroup, memberId: string): void { this.classicGroupCoordinator.removeMemberAndRebalance(group, memberId); }

  private removeGroup(group: ConsumerGroup, persistTombstone = true): void { this.classicGroupCoordinator.removeGroup(group, persistTombstone); }

  private removeJoinWaiter(group: ConsumerGroup, waiter: JoinWaiter): void { this.classicGroupCoordinator.removeJoinWaiter(group, waiter); }

  private removeJoinAbortListener(waiter: JoinWaiter): void { this.classicGroupCoordinator.removeJoinAbortListener(waiter); }

  private removeSyncWaiter(group: ConsumerGroup, waiter: SyncWaiter): void { this.classicGroupCoordinator.removeSyncWaiter(group, waiter); }

  private clearSyncWaiter(waiter: SyncWaiter): void { this.classicGroupCoordinator.clearSyncWaiter(waiter); }

  private joinError(errorCode: number, memberId: string): JoinGroupResponse { return this.classicGroupCoordinator.joinError(errorCode, memberId); }

  private syncError(errorCode: number): SyncGroupResponse { return this.classicGroupCoordinator.syncError(errorCode); }

  private syncSuccess(group: ConsumerGroup, assignment: Uint8Array): SyncGroupResponse { return this.classicGroupCoordinator.syncSuccess(group, assignment); }

  private classicMemberReservationKey(groupId: string, memberId: string): string { return this.classicGroupCoordinator.classicMemberReservationKey(groupId, memberId); }

  private prunePendingClassicMemberIds(): void { this.classicGroupCoordinator.prunePendingClassicMemberIds(); }

  private createMemberId(): string { return this.classicGroupCoordinator.createMemberId(); }

  private partitionFor(groupId: string): number {
    const partitionCount = this.offsetsPartitions.length ||
      this.logManager.getTopicPartitionMetadata(offsetsTopic).length;
    if (partitionCount === 0) {
      return -1;
    }
    let hash = 0;
    for (let index = 0; index < groupId.length; index += 1) {
      hash = (Math.imul(hash, 31) + groupId.charCodeAt(index)) | 0;
    }
    const positiveHash = hash === -0x8000_0000 ? 0 : Math.abs(hash);
    return positiveHash % partitionCount;
  }

  private isCoordinatorAvailable(groupId: string): boolean {
    if (this.closed) {
      return false;
    }
    const partition = this.partitionFor(groupId);
    if (partition < 0 || this.offsetsPartitions[partition] === undefined) {
      return false;
    }
    const leaderId = this.logManager.getTopicPartitionMetadata(offsetsTopic)[partition]?.leaderId;
    return leaderId === this.broker.nodeId;
  }

  private setOffset(groupId: string, topic: string, partition: number, value: OffsetValue): void { this.offsetCoordinator.setOffset(groupId, topic, partition, value); }

  private deleteOffset(groupId: string, topic: string, partition: number): void { this.offsetCoordinator.deleteOffset(groupId, topic, partition); }

  private getOffset(groupId: string, topic: string, partition: number): OffsetValue | undefined { return this.offsetCoordinator.getOffset(groupId, topic, partition); }

  private isOffsetGroupActive(groupId: string): boolean { return this.offsetCoordinator.isOffsetGroupActive(groupId); }

  private shouldRetainActiveGroupOffset(groupId: string, topic: string): boolean { return this.offsetCoordinator.shouldRetainActiveGroupOffset(groupId, topic); }

  private updateOffsetGroupEmptySince(
    groupId: string,
    wasActive: boolean,
    timestamp: bigint,
    memberRemoved: boolean,
  ): void { this.offsetCoordinator.updateOffsetGroupEmptySince(groupId, wasActive, timestamp, memberRemoved); }

  private hasCommittedOffsets(groupId: string): boolean { return this.offsetCoordinator.hasCommittedOffsets(groupId); }

  private hasPendingTransactionalOffsets(groupId: string): boolean { return this.offsetCoordinator.hasPendingTransactionalOffsets(groupId); }

  private hasPendingTransactionalOffset(groupId: string, topic: string, partitionIndex: number): boolean { return this.offsetCoordinator.hasPendingTransactionalOffset(groupId, topic, partitionIndex); }

  private pendingOffsetKeysForGroup(groupId: string): PendingOffsetKey[] { return this.offsetCoordinator.pendingOffsetKeysForGroup(groupId); }

  private pendingOffsetGroupIds(): Set<string> { return this.offsetCoordinator.pendingOffsetGroupIds(); }

  private addPendingTransactionalOffset(producerId: bigint, partition: number, offset: PendingOffsetKey): void {
    this.offsetCoordinator.addPendingTransactionalOffset(producerId, partition, offset);
  }

  private applyClassicGroupMetadata(groupId: string, value: KafkaClassicGroupMetadata | null): void {
    applyClassicGroupMetadataRecord(this.classicGroupRecordContext(), groupId, value);
  }

  private createSimpleClassicGroup(groupId: string): void {
    createSimpleClassicGroupRecord(this.classicGroupRecordContext(), groupId);
  }

  private classicGroupRecordContext() {
    return {
      groups: this.groups,
      consumerGroups: this.consumerGroups,
      shareGroups: this.shareGroups,
      streamsGroups: this.streamsGroups,
      offsetGroupEmptySince: this.offsetGroupEmptySince,
      removeGroup: (group: ConsumerGroup, persistTombstone: boolean) => this.removeGroup(group, persistTombstone),
      refreshMemberTimer: (group: ConsumerGroup, member: GroupMember) => this.refreshMemberTimer(group, member),
    };
  }

  private applyConsumerGroupRecord(key: KafkaConsumerGroupRecordKey, bytes: Uint8Array | null): void {
    applyConsumerGroupRecordState(this.consumerGroups, key, bytes);
  }

  private applyShareGroupRecord(key: KafkaShareGroupRecordKey, bytes: Uint8Array | null): void {
    applyShareGroupRecordState(this.shareGroups, key, bytes);
  }

  private applyStreamsGroupRecord(key: KafkaStreamsGroupRecordKey, bytes: Uint8Array | null): void {
    this.streamsGroupCoordinator.applyStreamsGroupRecord(key, bytes);
  }

  private clearPendingTransactionalOffsets(producerId: bigint, partition: number): string[] {
    return this.offsetCoordinator.clearPendingTransactionalOffsets(producerId, partition);
  }

  private recoverOffsets(): Promise<void> {
    return this.offsetLogRecovery.recoverOffsets();
  }

  private refreshOffsetLogPartition(partition: number): Promise<void> {
    return this.offsetLogRecovery.refreshOffsetLogPartition(partition);
  }

  private offsetLogNeedsRecovery(partition: number): boolean {
    return this.offsetLogRecovery.offsetLogNeedsRecovery(partition);
  }

}
