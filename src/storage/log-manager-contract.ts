import type {
  KafkaAccessControlEntryRecord,
  KafkaApiVersionsFeatureState,
  KafkaBootstrapVoter,
  KafkaBrokerRegistrationChangeRecord,
  KafkaBrokerRegistrationRecord,
  KafkaClientQuotaRecord,
  KafkaCommittedTopicMetadata,
  KafkaControllerRegistrationRecord,
  KafkaDelegationTokenRecord,
  KafkaFeatureLevelRecord,
  KafkaFetchedBatches,
  KafkaLogDirectoryView,
  KafkaMetadataRecord,
  KafkaMetadataSnapshotChunkReader,
  KafkaPartitionChangeRequest,
  KafkaPartitionChangeResult,
  KafkaPartitionLog,
  KafkaPartitionLogRuntimeConfig,
  KafkaPartitionRecord,
  KafkaPendingDirectoryMove,
  KafkaRemoveAccessControlEntryRecord,
  KafkaRemoveDelegationTokenRecord,
  KafkaRemoveUserScramCredentialRecord,
  KafkaStorageIdentity,
  KafkaTopicCreationResult,
  KafkaTopicDeletionResult,
  KafkaTopicPartitionExpansionResult,
  KafkaTopicPartitionMetadata,
  KafkaUserScramCredentialRecord,
  PersistedMetadata,
  PersistedMetadataV1,
} from './log-manager-internal.js';

export abstract class KafkaLogManagerContract {
  /** @internal */
  public abstract listTopics(): readonly { readonly name: string; readonly partitions: readonly (KafkaPartitionLog | undefined)[] }[];
  /** @internal */
  public abstract getTopic(name: string): readonly (KafkaPartitionLog | undefined)[] | undefined;
  /** @internal */
  public abstract truncateReplicaFullyAndStartAt(topic: string, partition: number, offset: bigint): Promise<void>;
  /** @internal */
  public abstract getTopicConfigs(name: string): ReadonlyMap<string, string>;
  /** @internal */
  public abstract getClientMetricsConfigs(resourceName: string): ReadonlyMap<string, string>;
  /** @internal */
  public abstract listClientMetricsConfigResources(): readonly string[];
  /** @internal */
  public abstract getDynamicConfigs(resourceType: 4 | 32, resourceName: string): ReadonlyMap<string, string>;
  /** @internal */
  public abstract listDynamicConfigResources(resourceType: 4 | 32): readonly string[];
  /** @internal */
  public abstract getTopicConfigSource(topicName: string, configName: string): number;
  /** @internal */
  public abstract getTopicDefaultConfigValues(topicName: string): ReadonlyMap<string, string>;
  /** @internal */
  public abstract getTopicConfigValues(topicName: string): ReadonlyMap<string, string>;
  /** @internal */
  public abstract getScramCredential(name: string, mechanism: 1 | 2): KafkaUserScramCredentialRecord | undefined;
  /** @internal */
  public abstract getScramCredentials(names?: readonly string[]): readonly KafkaUserScramCredentialRecord[];
  /** @internal */
  public abstract getAcl(id: string): KafkaAccessControlEntryRecord | undefined;
  /** @internal */
  public abstract getAcls(): readonly KafkaAccessControlEntryRecord[];
  /** @internal */
  public abstract getClientQuotaRecords(): readonly KafkaClientQuotaRecord[];
  /** @internal */
  public abstract getDelegationToken(tokenId: string): KafkaDelegationTokenRecord | undefined;
  /** @internal */
  public abstract getDelegationTokens(): readonly KafkaDelegationTokenRecord[];
  /** @internal */
  public abstract alterDelegationTokenRecords(records: readonly (KafkaDelegationTokenRecord | KafkaRemoveDelegationTokenRecord)[], timeoutMs?: any): Promise<'updated' | 'timeout'>;
  /** @internal */
  public abstract alterClientQuotaRecords(records: readonly KafkaClientQuotaRecord[], timeoutMs: number): Promise<'updated' | 'timeout'>;
  /** @internal */
  public abstract alterAclRecords(records: readonly (KafkaAccessControlEntryRecord | KafkaRemoveAccessControlEntryRecord)[]): Promise<'updated' | 'timeout'>;
  /** @internal */
  public abstract alterScramCredentialRecords(records: readonly (KafkaUserScramCredentialRecord | KafkaRemoveUserScramCredentialRecord)[]): Promise<'updated' | 'timeout'>;
  /** @internal */
  public abstract alterTopicConfigs(name: string, updates: ReadonlyMap<string, string | null>, validateOnly?: any): Promise<'updated' | 'validated' | 'missing' | 'timeout'>;
  /** @internal */
  public abstract alterClientMetricsConfigs(resourceName: string, updates: ReadonlyMap<string, string | null>, validateOnly?: any): Promise<'updated' | 'validated' | 'timeout'>;
  /** @internal */
  public abstract alterDynamicConfigs(resourceType: 4 | 32, resourceName: string, updates: ReadonlyMap<string, string | null>, validateOnly?: any): Promise<'updated' | 'validated' | 'timeout'>;
  /** @internal */
  public abstract getTopicPartitionMetadata(name: string): readonly KafkaTopicPartitionMetadata[];
  /** @internal */
  public abstract getTopicPartitionMetadataForPartition(name: string, partition: number): KafkaTopicPartitionMetadata | undefined;
  /** @internal */
  public abstract getConfiguredBrokerIds(): readonly number[];
  /** @internal */
  public abstract getBrokerRegistration(brokerId: number): KafkaBrokerRegistrationRecord | undefined;
  /** @internal */
  public abstract getBrokerRegistrationRecordOffset(brokerId: number): bigint | undefined;
  /** @internal */
  public abstract getAppliedBrokerRegistration(brokerId: number): KafkaBrokerRegistrationRecord | undefined;
  /** @internal */
  public abstract getBrokerRegistrations(): readonly KafkaBrokerRegistrationRecord[];
  /** @internal */
  public abstract getControllerRegistration(controllerId: number): KafkaControllerRegistrationRecord | undefined;
  /** @internal */
  public abstract getControllerRegistrations(): readonly KafkaControllerRegistrationRecord[];
  /** @internal */
  public abstract getFeatureLevel(name: string): number;
  /** @internal */
  public abstract getFinalizedFeatureLevels(): ReadonlyMap<string, number>;
  /** @internal */
  public abstract getApiVersionsFeatureState(): KafkaApiVersionsFeatureState;
  /** @internal */
  public abstract getTopicId(name: string): string | undefined;
  /** @internal */
  public abstract getTopicName(topicId: string): string | undefined;
  /** @internal */
  public abstract getCommittedPartitionRecords(): readonly KafkaPartitionRecord[];
  /** @internal */
  public abstract getPartitionRecord(topicId: string, partitionId: number): KafkaPartitionRecord | undefined;
  /** @internal */
  abstract get dataGeneration(): number;
  /** @internal */
  abstract get topicMetadataRevision(): bigint;
  /** @internal */
  abstract get clusterId(): string;
  /** @internal */
  abstract get storageIdentity(): KafkaStorageIdentity;
  /** @internal */
  abstract get controllerVoters(): readonly KafkaBootstrapVoter[];
  /** @internal */
  abstract get voterSetRecordOffset(): bigint;
  /** @internal */
  protected abstract configuredDirectoryForPartition(record: KafkaPartitionRecord, partition: number): string | undefined;
  /** @internal */
  public abstract getLogDirectoryViews(): readonly KafkaLogDirectoryView[];
  /** @internal */
  public abstract alterReplicaLogDirectory(topic: string, partition: number, logDirectory: string): Promise<number>;
  /** @internal */
  protected abstract alterReplicaLogDirectoryInOrder(topic: string, partition: number, logDirectory: string): Promise<number>;
  /** @internal */
  abstract get metadataLogEndOffset(): bigint;
  /** @internal */
  abstract get metadataLogLastFetchedEpoch(): number;
  /** @internal */
  abstract get metadataLogStartOffset(): bigint;
  /** @internal */
  abstract get metadataLogHighWatermark(): bigint;
  /** @internal */
  abstract get latestMetadataSnapshot(): {
    readonly endOffset: bigint;
    readonly epoch: number;
    readonly sizeBytes: bigint;
    readonly path: string;
  } | undefined;
  /** @internal */
  public abstract readMetadataSnapshotChunk(snapshotId: { readonly endOffset: bigint; readonly epoch: number }, position: bigint, maxBytes: number): Promise<{ readonly size: bigint; readonly position: bigint; readonly records: Uint8Array } | undefined>;
  /** @internal */
  public abstract installMetadataSnapshot(snapshotId: { readonly endOffset: bigint; readonly epoch: number }, readChunk: KafkaMetadataSnapshotChunkReader, canInstall: () => boolean): Promise<void>;
  /** @internal */
  public abstract maybeCreateMetadataSnapshot(): Promise<boolean>;
  /** @internal */
  public abstract appendBrokerRegistrationRecord(record: KafkaBrokerRegistrationRecord, timeoutMs?: any, assignBrokerEpoch?: any): Promise<{ readonly brokerEpoch: bigint; readonly endOffset: bigint }>;
  /** @internal */
  public abstract appendBrokerRegistrationChangeRecord(record: KafkaBrokerRegistrationChangeRecord, timeoutMs?: any): Promise<bigint>;
  /** @internal */
  public abstract unregisterBroker(brokerId: number, timeoutMs?: any): Promise<'unregistered' | 'not-registered' | 'timeout'>;
  /** @internal */
  public abstract appendFeatureLevelRecords(records: readonly KafkaFeatureLevelRecord[], timeoutMs: number): Promise<bigint>;
  /** @internal */
  public abstract appendControllerRegistrationRecord(record: KafkaControllerRegistrationRecord, timeoutMs?: any): Promise<bigint>;
  /** @internal */
  public abstract unregisterController(controllerId: number, timeoutMs?: any): Promise<'unregistered' | 'not-registered' | 'timeout'>;
  /** @internal */
  protected abstract appendBrokerMetadataRecord(record: KafkaBrokerRegistrationRecord | KafkaBrokerRegistrationChangeRecord, timeoutMs: number, assignBrokerEpoch: boolean): Promise<{ readonly brokerEpoch: bigint; readonly endOffset: bigint }>;
  /** @internal */
  public abstract allocateProducerIdBlock(brokerId: number, brokerEpoch: bigint): Promise<{
    readonly producerIdStart: bigint;
    readonly producerIdLen: number;
  }>;
  /** @internal */
  abstract get maxBatchBytes(): number;
  /** @internal */
  public abstract fetchMetadataLog(offset: bigint, maxBytes: number, maxFirstBatchBytes?: any): Promise<KafkaFetchedBatches>;
  /** @internal */
  public abstract appendMetadataLogAsFollower(
    recordSet: Uint8Array, leaderEpoch: number, isCurrent?: () => boolean,
  ): Promise<bigint>;
  /** @internal */
  public abstract appendControllerVoterSet(voters: readonly KafkaBootstrapVoter[]): Promise<bigint>;
  /** @internal */
  public abstract commitPartitionChange(request: KafkaPartitionChangeRequest & { readonly timeoutMs?: number }): Promise<KafkaPartitionChangeResult>;
  /** @internal */
  public abstract commitPartitionChanges(requests: readonly KafkaPartitionChangeRequest[], options?: { readonly timeoutMs?: number }): Promise<readonly KafkaPartitionChangeResult[]>;
  /** @internal */
  public abstract appendLeaderChangeRecord(options: {
    readonly leaderId: number;
    readonly voters: readonly { readonly nodeId: number }[];
    readonly grantingVoters: readonly number[];
    readonly epoch: number;
  }): Promise<bigint>;
  /** @internal */
  public abstract truncateMetadataLog(offset: bigint, isCurrent?: () => boolean): Promise<void>;
  /** @internal */
  public abstract validateMetadataFetchOffsetAndEpoch(offset: bigint, epoch: number): { readonly epoch: number; readonly endOffset: bigint } | undefined;
  /** @internal */
  public abstract setLeaderEpoch(epoch: number, isLeader?: boolean): void;
  /** @internal */
  public abstract resetMetadataLogHighWatermark(offset: bigint): void;
  /** @internal */
  public abstract setMetadataLogHighWatermark(offset: bigint): void;
  /** @internal */
  public abstract cleanupCommittedTopicDeletes(): Promise<void>;
  /** @internal */
  public abstract reconcileLocalTopicPartitions(): Promise<void>;
  /** @internal */
  protected abstract queueCommittedTopicDeleteCleanup(reopenLocalTopics: boolean): Promise<void>;
  /** @internal */
  protected abstract scheduleCommittedTopicDeleteCleanup(): void;
  /** @internal */
  protected abstract scheduleTopicReconciliationAtCommit(offset: bigint): void;
  /** @internal */
  protected abstract reconcileCommittedTopicChanges(offset: bigint): void;
  /** @internal */
  protected abstract queueTopicReconciliation(): void;
  /** @internal */
  protected abstract cleanupCommittedTopicDeletesInternal(): Promise<boolean>;
  /** @internal */
  public abstract notifyRecordsAppended(): void;
  /** @internal */
  public abstract waitForDataAfter(generation: number, timeoutMs: number, signal?: AbortSignal): Promise<void>;
  /** @internal */
  public abstract waitForHighWatermark(partitionLog: KafkaPartitionLog, offset: bigint, timeoutMs: number, signal?: AbortSignal): Promise<boolean>;
  /** @internal */
  public abstract waitForMetadataHighWatermark(offset: bigint, timeoutMs: number): Promise<boolean>;
  /** @internal */
  public abstract ensureTopic(name: string, partitions?: any, timeoutMs?: any): Promise<readonly (KafkaPartitionLog | undefined)[]>;
  /** @internal */
  public abstract createTopic(name: string, partitionCount: number): Promise<readonly KafkaPartitionLog[]>;
  /** @internal */
  public abstract createTopicIfAbsent(name: string, partitionCount: number, timeoutMs?: any, replicationFactor?: any, assignments?: readonly (readonly number[])[], topicConfigs?: ReadonlyMap<string, string>): Promise<KafkaTopicCreationResult>;
  /** @internal */
  public abstract createPartitions(name: string, targetCount: number, timeoutMs: number, assignments: readonly (readonly number[])[] | null, validateOnly: boolean): Promise<KafkaTopicPartitionExpansionResult>;
  /** @internal */
  public abstract deleteTopic(name: string | null, timeoutMs: number, expectedTopicId?: string): Promise<KafkaTopicDeletionResult>;
  /** @internal */
  protected abstract createTopicOperation(name: string, partitionCount: number, allowDifferentExistingCount: boolean, timeoutMs: number, replicationFactor?: any, assignments?: readonly (readonly number[])[], topicConfigs?: ReadonlyMap<string, string>): Promise<KafkaTopicCreationResult>;
  /** @internal */
  public abstract close(): Promise<void>;
  /** @internal */
  protected abstract recover(): Promise<void>;
  /** @internal */
  protected abstract replayMetadataLog(metadataLog: KafkaPartitionLog): Promise<void>;
  /** @internal */
  protected abstract createMetadataSnapshotIfNeeded(): Promise<boolean>;
  /** @internal */
  protected abstract metadataImageRecords(): Generator<KafkaMetadataRecord>;
  /** @internal */
  protected abstract loadLatestMetadataSnapshot(metadataLog: KafkaPartitionLog): Promise<bigint>;
  /** @internal */
  protected abstract metadataLogBytesBetween(metadataLog: KafkaPartitionLog, startOffset: bigint, endOffset: bigint): Promise<bigint>;
  /** @internal */
  protected abstract metadataSnapshotPath(endOffset: bigint, epoch: number): string;
  /** @internal */
  protected abstract writeMetadataSnapshot(path: string, batches: Iterable<Uint8Array>): Promise<bigint>;
  /** @internal */
  protected abstract removeSupersededMetadataSnapshots(endOffset: bigint, keepPath: string): Promise<void>;
  /** @internal */
  protected abstract removeMetadataSnapshotsAfter(endOffset: bigint): Promise<void>;
  /** @internal */
  protected abstract replayMetadataLogFrom(offset: bigint, metadataLog?: any): Promise<void>;
  /** @internal */
  protected abstract loadDirectoryState(): Promise<void>;
  /** @internal */
  protected abstract persistDirectoryState(): Promise<void>;
  /** @internal */
  protected abstract resumePendingDirectoryMoves(): Promise<void>;
  /** @internal */
  protected abstract openFutureReplica(move: KafkaPendingDirectoryMove, source: KafkaPartitionLog): Promise<KafkaPartitionLog>;
  /** @internal */
  protected abstract startDirectoryMove(key: string, move: KafkaPendingDirectoryMove): void;
  /** @internal */
  protected abstract runDirectoryMove(key: string, move: KafkaPendingDirectoryMove, signal: AbortSignal): Promise<void>;
  /** @internal */
  protected abstract syncFutureReplica(move: KafkaPendingDirectoryMove, source: KafkaPartitionLog, initialFuture: KafkaPartitionLog): Promise<KafkaPartitionLog>;
  /** @internal */
  protected abstract replicaLogsMatch(source: KafkaPartitionLog, future: KafkaPartitionLog): boolean;
  /** @internal */
  protected abstract promoteDirectoryMove(key: string, move: KafkaPendingDirectoryMove, source: KafkaPartitionLog, future: KafkaPartitionLog): Promise<void>;
  /** @internal */
  protected abstract cancelDirectoryMove(key: string, move: KafkaPendingDirectoryMove): Promise<void>;
  /** @internal */
  protected abstract directoryStatePath(): string;
  /** @internal */
  protected abstract openLocalTopicPartitions(): Promise<void>;
  /** @internal */
  protected abstract clearUnavailablePartitionPaths(topicId: string): void;
  /** @internal */
  protected abstract rebuildMetadataState(): Promise<void>;
  /** @internal */
  protected abstract currentMetadataSnapshotEndOffset(): bigint;
  /** @internal */
  protected abstract readLegacyMetadata(): Promise<PersistedMetadataV1 | PersistedMetadata | undefined>;
  /** @internal */
  protected abstract archiveLegacyMetadata(): Promise<void>;
  /** @internal */
  protected abstract buildTopicRecords(name: string, partitionCount: number, replicationFactor?: any, assignments?: readonly (readonly number[])[], topicConfigs?: ReadonlyMap<string, string>): KafkaMetadataRecord[];
  /** @internal */
  protected abstract buildPartitionRecords(topicId: string, startPartitionId: number, partitionCount: number, replicationFactor: number, assignments?: readonly (readonly number[])[]): KafkaPartitionRecord[];
  /** @internal */
  protected abstract appendMetadataRecords(records: readonly KafkaMetadataRecord[]): Promise<bigint>;
  /** @internal */
  protected abstract applyControllerVoterSet(voters: readonly KafkaBootstrapVoter[], recordOffset: bigint): void;
  /** @internal */
  protected abstract isLocalSingleVoter(voters: readonly KafkaBootstrapVoter[]): boolean;
  /** @internal */
  protected abstract validateControllerVoterDirectories(voters: readonly KafkaBootstrapVoter[]): void;
  /** @internal */
  protected abstract storeBrokerRegistration(record: KafkaBrokerRegistrationRecord, endOffset: bigint, isRegistrationRecord: boolean): void;
  /** @internal */
  protected abstract storeBrokerUnregistration(brokerId: number, endOffset: bigint): void;
  /** @internal */
  protected abstract storeControllerRegistration(record: KafkaControllerRegistrationRecord, endOffset: bigint): void;
  /** @internal */
  protected abstract storeControllerUnregistration(controllerId: number, endOffset: bigint): void;
  /** @internal */
  protected abstract applyMetadataRecord(record: KafkaMetadataRecord, endOffset?: any): void;
  /** @internal */
  protected abstract metadataLogPath(): string;
  /** @internal */
  protected abstract partitionPath(topic: string, partition: number, directoryId: string, pathSuffix?: any): string;
  /** @internal */
  protected abstract topicDirectoryPath(topic: string, directoryId: string): string;
  /** @internal */
  protected abstract waitForPendingTopicDelete(name: string, timeoutMs: number): Promise<void>;
  /** @internal */
  protected abstract topicLogRuntimeConfig(topicName: string, configs: ReadonlyMap<string, string> | undefined): KafkaPartitionLogRuntimeConfig;
  /** @internal */
  protected abstract updateLocalTopicRuntimeConfig(name: string): Promise<void>;
  /** @internal */
  protected abstract assertOpen(): void;
  /** @internal */
  protected abstract isTopicMetadataCommitted(name: string): boolean;
  /** @internal */
  protected abstract committedTopicMetadata(name: string): KafkaCommittedTopicMetadata | undefined;
  /** @internal */
  protected abstract committedPartitionRecord(name: string, partitionId: number, topicId: string): KafkaPartitionRecord | undefined;
  /** @internal */
  protected abstract committedPartitionRecordsForTopic(name: string, topicId: string): KafkaPartitionRecord[];
  /** @internal */
  protected abstract committedPartitionRecordsForTopicInOrder(name: string, topicId: string): Generator<KafkaPartitionRecord>;
  /** @internal */
  protected abstract recordTopicMetadata(name: string, endOffset: bigint, topicId?: any): void;
  /** @internal */
  protected abstract recordPartitionMetadata(record: KafkaPartitionRecord, endOffset: bigint): void;
  /** @internal */
  protected abstract compactCommittedMetadataHistories(): void;
  /** @internal */
  protected abstract startRetentionCleanup(): void;
  /** @internal */
  protected abstract scheduleRetentionCleanup(): void;
  /** @internal */
  protected abstract cleanupRetentionOnce(): Promise<void>;
}
