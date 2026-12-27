import { type KafkaAclHistoryEntry, KafkaAppendSyncCoordinator, type KafkaBootstrapVoter, type KafkaBrokerRegistrationHistoryEntry, type KafkaBrokerRegistrationRecord, type KafkaClientMetricsConfigHistoryEntry, type KafkaClientQuotaHistoryEntry, type KafkaClientQuotaRecord, type KafkaControllerRegistrationHistoryEntry, type KafkaDelegationTokenHistoryEntry, type KafkaDirectoryMoveWorker, type KafkaDynamicConfigHistoryEntry, type KafkaFeatureLevelHistoryEntry, type KafkaLocalDirectoryAssignment, type KafkaPartitionLog, type KafkaPartitionRecord, type KafkaPendingDirectoryMove, type KafkaScramCredentialHistoryEntry, KafkaTopicPartitionMetadataHistory, kafka44SnapshotFeatureLevels, type KafkaLogManagerOptions, type KafkaStorageIdentity, type KafkaStorageDirectoryIdentity } from './log-manager-internal.js';
import { KafkaLogManagerContract } from './log-manager-contract.js';
import type { KafkaRemoteLogSegmentMetadata } from './remote-log-metadata.js';
import { KafkaBrokerError } from '../errors.js';
import { notController } from '../protocol/error-codes.js';

export abstract class KafkaLogManagerState extends KafkaLogManagerContract {
  /** @internal */
  protected readonly appendSyncCoordinator: KafkaAppendSyncCoordinator;
  /** @internal */
  protected readonly topics = new Map<string, readonly (KafkaPartitionLog | undefined)[]>();
  /** @internal */
  protected readonly topicLogIds = new Map<string, string>();
  /** @internal */
  protected readonly topicIds = new Map<string, string>();
  /** @internal */
  protected readonly topicNamesById = new Map<string, string>();
  /** @internal */
  protected readonly partitionCounts = new Map<string, number>();
  /** @internal */
  protected readonly partitionMetadata = new Map<string, Map<number, KafkaPartitionRecord>>();
  /** @internal */
  protected readonly unavailablePartitionPaths = new Map<string, string>();
  /** @internal */
  protected readonly topicMetadataEndOffsets = new Map<string, bigint>();
  /** @internal */
  protected readonly topicConfigs = new Map<string, Map<string, string>>();
  /** @internal */
  protected readonly remoteLogSegmentHistory = new Map<
    string,
    Array<{ readonly metadata: KafkaRemoteLogSegmentMetadata; readonly endOffset: bigint }>
  >();
  /** @internal */
  protected readonly remoteLogSegmentKeysByPartition = new Map<string, Set<string>>();
  /** @internal */
  protected readonly topicPartitionMetadataHistory = new KafkaTopicPartitionMetadataHistory();
  /** @internal */
  protected readonly clientMetricsConfigHistory = new Map<
    string,
    Map<string, KafkaClientMetricsConfigHistoryEntry[]>
  >();
  /** @internal */
  protected readonly dynamicConfigHistory = new Map<
    4 | 32,
    Map<string, Map<string, KafkaDynamicConfigHistoryEntry[]>>
  >();
  /** @internal */
  protected readonly scramCredentialHistory = new Map<string, KafkaScramCredentialHistoryEntry[]>();
  /** @internal */
  protected readonly aclHistory = new Map<string, KafkaAclHistoryEntry[]>();
  /** @internal */
  protected readonly clientQuotaHistory = new Map<string, KafkaClientQuotaHistoryEntry[]>();
  /** @internal */
  protected clientQuotaRecordsCache: {
    readonly offset: bigint;
    readonly records: readonly KafkaClientQuotaRecord[];
  } | undefined;
  /** @internal */
  protected readonly delegationTokenHistory = new Map<string, KafkaDelegationTokenHistoryEntry[]>();
  /** @internal */
  protected readonly brokerRegistrationState = new Map<number, KafkaBrokerRegistrationRecord>();
  /** @internal */
  protected readonly brokerRegistrationHistory = new Map<number, KafkaBrokerRegistrationHistoryEntry[]>();
  /** @internal */
  protected readonly controllerRegistrationHistory = new Map<number, KafkaControllerRegistrationHistoryEntry[]>();
  /** @internal */
  protected readonly featureLevelsBaseValue: Map<string, number> = new Map<string, number>(kafka44SnapshotFeatureLevels);
  /** @internal */
  protected readonly featureLevelHistory = new Map<string, KafkaFeatureLevelHistoryEntry[]>();
  /** @internal */
  protected featureLevelsEpochBaseValue = 0n;
  /** @internal */
  protected readonly pendingTopicDeletes = new Map<string, {
    readonly name: string;
    readonly offset: bigint;
    readonly fileDeleteDelayMs: bigint;
  }>();
  /** @internal */
  protected readonly localDirectoryAssignments = new Map<string, KafkaLocalDirectoryAssignment>();
  /** @internal */
  protected readonly pendingDirectoryMoves = new Map<string, KafkaPendingDirectoryMove>();
  /** @internal */
  protected readonly futureLogs = new Map<string, KafkaPartitionLog>();
  /** @internal */
  protected readonly directoryMoveWorkers = new Map<string, KafkaDirectoryMoveWorker>();
  /** @internal */
  protected readonly directoryMoveRequestTails = new Map<string, Promise<void>>();
  /** @internal */
  protected readonly dataWaiters = new Set<() => void>();
  /** @internal */
  protected topicCreationTail: Promise<void> = Promise.resolve();
  /** @internal */
  protected producerIdAllocationTail: Promise<void> = Promise.resolve();
  /** @internal */
  protected remoteLogMetadataTail: Promise<void> = Promise.resolve();
  /** @internal */
  protected topicDeletionCleanupTail: Promise<void> = Promise.resolve();
  /** @internal */
  protected directoryStateTail: Promise<void> = Promise.resolve();
  /** @internal */
  protected metadataLog: KafkaPartitionLog | undefined;
  /** @internal */
  protected controllerVotersValue: readonly KafkaBootstrapVoter[];
  /** @internal */
  protected voterSetRecordOffsetValue = -1n;
  /** @internal */
  protected dataGenerationValue = 0;
  /** @internal */
  protected topicMetadataRevisionValue = 0n;
  /** @internal */
  protected leaderEpochValue = 0;
  /** @internal */
  protected metadataLeader = true;
  /** @internal */
  protected assertMetadataLeader(epoch = this.leaderEpochValue): void {
    if (!this.metadataLeader || epoch !== this.leaderEpochValue) {
      throw new KafkaBrokerError(notController, 'Kafka metadata leadership changed before the append');
    }
  }
  /** @internal */
  protected metadataLogHighWatermarkValue = 0n;
  /** @internal */
  protected committedMetadataViewOffset = 0n;
  /** @internal */
  protected readonly pendingTopicReconciliationOffsets = new Set<bigint>();
  /** @internal */
  protected nextProducerIdValue = 0n;
  /** @internal */
  protected closed = false;
  /** @internal */
  protected retentionTimer: NodeJS.Timeout | undefined;
  /** @internal */
  protected retentionTask: Promise<void> | undefined;
  /** @internal */
  protected retentionWarningAt = 0;
  /** @internal */
  protected logFlushTimer: NodeJS.Timeout | undefined;
  /** @internal */
  protected logFlushTargetAtMs: bigint | undefined;
  /** @internal */
  protected logFlushTask: Promise<void> | undefined;
  /** @internal */
  protected logFlushWarningAt = 0;
  /** @internal */
  protected highWatermarkCheckpointTimer: NodeJS.Timeout | undefined;
  /** @internal */
  protected highWatermarkCheckpointTask: Promise<void> | undefined;
  /** @internal */
  protected highWatermarkCheckpointWarningAt = 0;
  /** @internal */
  protected metadataSnapshotValue: {
    readonly endOffset: bigint;
    readonly epoch: number;
    readonly lastContainedLogTimestamp: bigint;
    readonly path: string;
    readonly sizeBytes: bigint;
    readonly bytesAtCreation: bigint;
  } | undefined;
  /** @internal */
  protected metadataSnapshotTask: Promise<boolean> | undefined;
  /** @internal */
  protected metadataSnapshotCheckStartedAt = BigInt(Date.now());
  /** @internal */
  protected metadataSnapshotRetryAfter = 0;
  /** @internal */
  protected readonly options: KafkaLogManagerOptions;
  /** @internal */
  protected readonly identity: KafkaStorageIdentity;
  /** @internal */
  protected readonly storageDirectories: readonly KafkaStorageDirectoryIdentity[];
  /** @internal */
  protected constructor(options: KafkaLogManagerOptions, identity: KafkaStorageIdentity, storageDirectories: readonly KafkaStorageDirectoryIdentity[]) {
    super();
    this.options = options;
    this.identity = identity;
    this.storageDirectories = storageDirectories;
    this.controllerVotersValue = identity.controllerVoters;
    this.appendSyncCoordinator = new KafkaAppendSyncCoordinator(options.logAppendSyncIntervalMs ?? 1);
  }
}
