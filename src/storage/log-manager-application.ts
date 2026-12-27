import { type KafkaBootstrapVoter, type KafkaBrokerRegistrationRecord, type KafkaCommittedTopicMetadata, type KafkaControllerRegistrationRecord, KafkaMetadataCommitTimeoutError, type KafkaMetadataRecord, type KafkaPartitionChangeRecord, type KafkaPartitionLog, type KafkaPartitionLogRuntimeConfig, type KafkaPartitionRecord, KafkaProtocolError, type PersistedMetadata, type PersistedMetadataV1, access, clientQuotaRecordKey, compactCommittedHistory, defaultLogDeleteRetentionMs, defaultLogFlushIntervalMessages, defaultLogFlushIntervalMs, defaultLogFlushSchedulerIntervalMs, defaultLogIndexIntervalBytes, defaultLogIndexSizeMaxBytes, defaultLogRetentionBytes, defaultLogRetentionMs, defaultLogSegmentBytes, defaultLogSegmentDeleteDelayMs, defaultLogSegmentJitterMs, defaultLogSegmentMs, defaultMaxCompactionLagMs, defaultMinCleanableDirtyRatio, defaultMinCompactionLagMs, defaultReplicaHighWatermarkCheckpointIntervalMs, defaultRetentionCheckIntervalMs, emitKafkaLog, encodeKafkaMetadataRecord, encodeRecordBatch, generateKafkaUuid, internalTopicsWithDefaultCompaction, internalTopicsWithoutDeleteRetention, join, kafka44SnapshotFeatureLevels, legacyMetadataFile, maxProducerId, open, parsePersistedMetadata, readFile, rename, scramCredentialKey, topicCleanupPolicies, topicConfigDouble, topicConfigInt32, topicConfigInt64, topicConfigNonNegativeInt32, unassignedDirectoryId, validateKafkaBootstrapVoters, validateTopicName } from './log-manager-internal.js';
import { KafkaLogManagerRemote } from './log-manager-remote.js';
import { defaultKafkaMaxDecompressedMessageBytes, maxKafkaDecompressedMessageBytes } from '../protocol/record-limits.js';
import {
  createUpdatedPartitionRecord,
  isValidNewPartition,
} from './log-manager-application-utils.js';

function topicIndexRuntimeConfig(
  configs: ReadonlyMap<string, string> | undefined,
  topicDefaults: ReadonlyMap<string, string>,
): Pick<KafkaPartitionLogRuntimeConfig, 'logIndexIntervalBytes' | 'logIndexSizeMaxBytes'> {
  return {
    logIndexIntervalBytes: topicConfigNonNegativeInt32(
      configs,
      'index.interval.bytes',
      Number(topicDefaults.get('index.interval.bytes') ?? defaultLogIndexIntervalBytes),
    ) ?? defaultLogIndexIntervalBytes,
    logIndexSizeMaxBytes: topicConfigInt32(
      configs,
      'segment.index.bytes',
      Number(topicDefaults.get('segment.index.bytes') ?? defaultLogIndexSizeMaxBytes),
      4,
    ) ?? defaultLogIndexSizeMaxBytes,
  };
}

function topicFileDeleteDelayMs(
  configs: ReadonlyMap<string, string> | undefined,
  topicDefaults: ReadonlyMap<string, string>,
): bigint {
  return topicConfigInt64(
    configs,
    'file.delete.delay.ms',
    BigInt(topicDefaults.get('file.delete.delay.ms') ?? defaultLogSegmentDeleteDelayMs),
  );
}

function topicRemoteStorageRuntimeConfig(
  configs: ReadonlyMap<string, string> | undefined,
  topicDefaults: ReadonlyMap<string, string>,
  retentionMs: bigint,
  retentionBytes: bigint,
): Pick<KafkaPartitionLogRuntimeConfig,
  'localRetentionMs' | 'localRetentionBytes' | 'remoteCopyLagMs' | 'remoteCopyLagBytes' | 'remoteStorageEnabled'> {
  const configuredLocalRetentionMs = topicConfigInt64(
    configs,
    'local.retention.ms',
    BigInt(topicDefaults.get('local.retention.ms') ?? '-2'),
  );
  const configuredLocalRetentionBytes = topicConfigInt64(
    configs,
    'local.retention.bytes',
    BigInt(topicDefaults.get('local.retention.bytes') ?? '-2'),
  );
  const remoteCopyLagMs = topicConfigInt64(
    configs,
    'remote.copy.lag.ms',
    BigInt(topicDefaults.get('remote.copy.lag.ms') ?? '0'),
  );
  const remoteCopyLagBytes = topicConfigInt64(
    configs,
    'remote.copy.lag.bytes',
    BigInt(topicDefaults.get('remote.copy.lag.bytes') ?? '-1'),
  );
  const remoteStorageEnabled = configs?.get('remote.storage.enable')?.trim().toLowerCase() === 'true';
  const remoteLogCopyDisabled = remoteStorageEnabled &&
    configs?.get('remote.log.copy.disable')?.trim().toLowerCase() === 'true';
  const localRetentionMs = remoteLogCopyDisabled || configuredLocalRetentionMs === -2n
    ? retentionMs
    : configuredLocalRetentionMs;
  const localRetentionBytes = remoteLogCopyDisabled || configuredLocalRetentionBytes === -2n
    ? retentionBytes
    : configuredLocalRetentionBytes;
  return {
    localRetentionMs,
    localRetentionBytes,
    remoteCopyLagMs: remoteLogCopyDisabled ? 0n : remoteCopyLagMs,
    remoteCopyLagBytes: remoteLogCopyDisabled ? -1n : remoteCopyLagBytes,
    remoteStorageEnabled,
  };
}

export abstract class KafkaLogManagerApplication extends KafkaLogManagerRemote {
  /** @internal */
  protected override async rebuildMetadataState(): Promise<void> {
    const currentLogs = [...this.topics.values()].flat()
      .filter((log): log is KafkaPartitionLog => log !== undefined);
    await Promise.all(currentLogs.map((log) => log.close()));
    this.topics.clear();
    this.topicLogIds.clear();
    this.topicIds.clear();
    this.topicNamesById.clear();
    this.partitionCounts.clear();
    this.partitionMetadata.clear();
    this.topicMetadataEndOffsets.clear();
    this.topicConfigs.clear();
    this.remoteLogSegmentHistory.clear();
    this.remoteLogSegmentKeysByPartition.clear();
    this.clientMetricsConfigHistory.clear();
    this.scramCredentialHistory.clear();
    this.aclHistory.clear();
    this.clientQuotaHistory.clear();
    this.clientQuotaRecordsCache = undefined;
    this.delegationTokenHistory.clear();
    this.brokerRegistrationState.clear();
    this.brokerRegistrationHistory.clear();
    this.controllerRegistrationHistory.clear();
    this.featureLevelsBaseValue.clear();
    for (const [name, featureLevel] of kafka44SnapshotFeatureLevels) {
      this.featureLevelsBaseValue.set(name, featureLevel);
    }
    this.featureLevelHistory.clear();
    this.featureLevelsEpochBaseValue = 0n;
    this.pendingTopicDeletes.clear();
    this.nextProducerIdValue = 0n;
    this.committedMetadataViewOffset = 0n;
    this.metadataSnapshotValue = undefined;
    await this.replayMetadataLog(this.metadataLog as KafkaPartitionLog);
    const snapshotOffset = this.currentMetadataSnapshotEndOffset();
    this.committedMetadataViewOffset = this.metadataLogHighWatermarkValue > snapshotOffset
      ? this.metadataLogHighWatermarkValue
      : snapshotOffset;
    this.compactCommittedMetadataHistories();
    await this.openLocalTopicPartitions();
  }

    /** @internal */
  protected override currentMetadataSnapshotEndOffset(): bigint {
    return this.metadataSnapshotValue?.endOffset ?? 0n;
  }

    /** @internal */
  protected override async readLegacyMetadata(): Promise<PersistedMetadataV1 | PersistedMetadata | undefined> {
    const metadataPath = join(this.options.logDirectory, legacyMetadataFile);
    let contents: string;
    try {
      contents = await readFile(metadataPath, 'utf8');
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return undefined;
      }
      throw new KafkaProtocolError(`Kafka metadata at ${metadataPath} could not be read`, { cause });
    }
    let rawMetadata: unknown;
    try {
      rawMetadata = JSON.parse(contents) as unknown;
    } catch (cause) {
      throw new KafkaProtocolError(`Kafka metadata at ${metadataPath} has invalid JSON`, { cause });
    }
    const metadata = parsePersistedMetadata(rawMetadata, metadataPath);
    if (metadata.version === 2 && metadata.clusterId !== this.identity.clusterId) {
      throw new KafkaProtocolError(`Kafka metadata at ${metadataPath} has a different cluster ID than meta.properties`);
    }
    return metadata;
  }

    /** @internal */
  protected override async archiveLegacyMetadata(): Promise<void> {
    const metadataPath = join(this.options.logDirectory, legacyMetadataFile);
    const archivePath = `${metadataPath}.migrated`;
    let archiveExists = false;
    try {
      await access(archivePath);
      archiveExists = true;
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw cause;
      }
    }
    if (archiveExists) {
      throw new KafkaProtocolError(`Kafka metadata archive already exists at ${archivePath}`);
    }
    await rename(metadataPath, archivePath);
    const directory = await open(this.options.logDirectory, 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  }

    /** @internal */
  protected override buildTopicRecords(
    name: string,
    partitionCount: number,
    replicationFactor = this.options.defaultReplicationFactor ?? 1,
    assignments?: readonly (readonly number[])[],
    topicConfigs?: ReadonlyMap<string, string>,
  ): KafkaMetadataRecord[] {
    const topicId = generateKafkaUuid();
    return [
      { type: 'topic', name, topicId },
      ...this.buildPartitionRecords(topicId, 0, partitionCount, replicationFactor, assignments),
      ...[...(topicConfigs ?? new Map())].map(([configName, value]) => ({
        type: 'topic-config' as const,
        topicName: name,
        name: configName,
        value,
      })),
    ];
  }

    /** @internal */
  protected override buildPartitionRecords(
    topicId: string,
    startPartitionId: number,
    partitionCount: number,
    replicationFactor: number,
    assignments?: readonly (readonly number[])[],
  ): KafkaPartitionRecord[] {
    const records: KafkaPartitionRecord[] = [];
    const brokerIds = this.options.brokerIds ?? [this.options.nodeId];
    for (let index = 0; index < partitionCount; index += 1) {
      const partitionId = startPartitionId + index;
      const startIndex = partitionId % brokerIds.length;
      const replicas = assignments?.[index] ?? Array.from({ length: replicationFactor }, (_, replicaIndex) =>
        brokerIds[(startIndex + replicaIndex) % brokerIds.length] as number);
      const directories = replicas.map((brokerId) => {
        if (brokerId === this.identity.nodeId) {
          const localDirectory = this.storageDirectories[partitionId % this.storageDirectories.length];
          if (!localDirectory) {
            throw new KafkaProtocolError('Kafka broker has no configured log directories');
          }
          return localDirectory.directoryId;
        }
        return unassignedDirectoryId;
      });
      records.push({
        type: 'partition',
        partitionId,
        topicId,
        replicas,
        isr: replicas,
        removingReplicas: [],
        addingReplicas: [],
        leader: replicas[0] as number,
        leaderRecoveryState: 0,
        leaderEpoch: this.leaderEpochValue,
        partitionEpoch: 0,
        directories,
        eligibleLeaderReplicas: null,
        lastKnownElr: null,
      });
    }
    return records;
  }

    /** @internal */
  protected override async appendMetadataRecords(records: readonly KafkaMetadataRecord[]): Promise<bigint> {
    this.assertMetadataLeader();
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    const batch = encodeRecordBatch(
      records.map((record) => ({ value: encodeKafkaMetadataRecord(record) })),
      this.options.maxBatchBytes,
      { partitionLeaderEpoch: this.leaderEpochValue },
    );
    const baseOffset = await metadataLog.append(batch);
    const endOffset = baseOffset + BigInt(records.length);
    if (this.isLocalSingleVoter(this.controllerVotersValue)) {
      this.setMetadataLogHighWatermark(endOffset);
    }
    return endOffset;
  }

    /** @internal */
  protected override applyControllerVoterSet(voters: readonly KafkaBootstrapVoter[], recordOffset: bigint): void {
    validateKafkaBootstrapVoters(voters);
    this.validateControllerVoterDirectories(voters);
    this.controllerVotersValue = voters.map((voter) => ({
      ...voter,
      endpoints: voter.endpoints.map((endpoint) => ({ ...endpoint })),
    }));
    this.voterSetRecordOffsetValue = recordOffset;
  }

    /** @internal */
  protected override isLocalSingleVoter(voters: readonly KafkaBootstrapVoter[]): boolean {
    return voters.length === 1 && voters[0]?.nodeId === this.identity.nodeId &&
      (this.identity.kraftVersion === 0 || voters[0].directoryId === this.identity.directoryId);
  }

    /** @internal */
  protected override validateControllerVoterDirectories(voters: readonly KafkaBootstrapVoter[]): void {
    const dataDirectoryIds = new Set(this.storageDirectories.slice(1).map(({ directoryId }) => directoryId));
    if (voters.some((voter) => voter.nodeId !== this.identity.nodeId &&
      (voter.directoryId === this.identity.directoryId || dataDirectoryIds.has(voter.directoryId)))) {
      throw new KafkaProtocolError('Kafka controller voter directory IDs conflict with local data directories');
    }
  }

    /** @internal */
  protected override storeBrokerRegistration(
    record: KafkaBrokerRegistrationRecord,
    endOffset: bigint,
    isRegistrationRecord: boolean,
  ): void {
    let history = this.brokerRegistrationHistory.get(record.brokerId);
    if (!history) {
      history = [];
      this.brokerRegistrationHistory.set(record.brokerId, history);
    }
    history.push({ record, endOffset, isRegistrationRecord });
    this.brokerRegistrationState.set(record.brokerId, record);
  }

    /** @internal */
  protected override storeBrokerUnregistration(brokerId: number, endOffset: bigint): void {
    let history = this.brokerRegistrationHistory.get(brokerId);
    if (!history) {
      history = [];
      this.brokerRegistrationHistory.set(brokerId, history);
    }
    history.push({ record: null, endOffset, isRegistrationRecord: false });
    this.brokerRegistrationState.delete(brokerId);
  }

    /** @internal */
  protected override storeControllerRegistration(record: KafkaControllerRegistrationRecord, endOffset: bigint): void {
    let history = this.controllerRegistrationHistory.get(record.controllerId);
    if (!history) {
      history = [];
      this.controllerRegistrationHistory.set(record.controllerId, history);
    }
    history.push({ record, endOffset });
  }

    /** @internal */
  protected override storeControllerUnregistration(controllerId: number, endOffset: bigint): void {
    let history = this.controllerRegistrationHistory.get(controllerId);
    if (!history) {
      history = [];
      this.controllerRegistrationHistory.set(controllerId, history);
    }
    history.push({ record: null, endOffset });
  }

    /** @internal */
  protected override applyMetadataRecord(record: KafkaMetadataRecord, endOffset = this.metadataLogEndOffset): void {
    this.topicMetadataRevisionValue += 1n;
        if (record.type === 'feature-level') {
      this.applyFeatureLevelMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'remote-log-segment' || record.type === 'remote-log-segment-update') {
      this.applyRemoteLogSegmentMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'broker-registration') {
      this.applyBrokerRegistrationMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'unregister-broker') {
      this.applyBrokerUnregistrationMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'broker-registration-change') {
      this.applyBrokerRegistrationChangeMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'controller-registration') {
      this.applyControllerRegistrationMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'unregister-controller') {
      this.applyControllerUnregistrationMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'producer-ids') {
      this.applyProducerIdsMetadataRecord(record);
      return;
    }
    if (record.type === 'user-scram-credential' || record.type === 'remove-user-scram-credential') {
      this.applyScramCredentialMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'access-control-entry' || record.type === 'remove-access-control-entry') {
      this.applyAccessControlEntryMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'client-quota') {
      this.applyClientQuotaMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'delegation-token' || record.type === 'remove-delegation-token') {
      this.applyDelegationTokenMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'topic') {
      this.applyTopicMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'topic-config') {
      this.applyTopicConfigMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'client-metrics-config') {
      this.applyClientMetricsConfigMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'dynamic-config') {
      this.applyDynamicConfigMetadataRecord(record, endOffset);
      return;
    }
    if (record.type === 'remove-topic') {
      this.applyTopicRemovalMetadataRecord(record, endOffset);
      return;
    }
    this.applyPartitionMetadataRecord(record, endOffset);
  }

    /** @internal */


  /** @internal */
  private applyFeatureLevelMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'feature-level' }>, endOffset: bigint): void {
      if (record.name.length === 0 || record.featureLevel < 0 || record.featureLevel > 0x7fff) {
        throw new KafkaProtocolError('Kafka metadata log contains an invalid FeatureLevelRecord');
      }
      if (record.name === 'kraft.version') {
        return;
      }
      let history = this.featureLevelHistory.get(record.name);
      if (!history) {
        history = [];
        this.featureLevelHistory.set(record.name, history);
      }
      history.push({ record, endOffset });
      this.featureLevelHistory.set(record.name, compactCommittedHistory(history, this.committedMetadataViewOffset));
      return;

  }

  /** @internal */
  private applyBrokerRegistrationMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'broker-registration' }>, endOffset: bigint): void {
      if (record.brokerId < 0 || record.brokerEpoch < 0n || record.endpoints.length === 0 ||
        new Set(record.endpoints.map(({ name }) => name)).size !== record.endpoints.length ||
        new Set(record.features.map(({ name }) => name)).size !== record.features.length ||
        new Set(record.logDirs).size !== record.logDirs.length) {
        throw new KafkaProtocolError('Kafka metadata log contains invalid broker registration data');
      }
      this.storeBrokerRegistration(record, endOffset, true);
      return;

  }

  /** @internal */
  private applyBrokerUnregistrationMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'unregister-broker' }>, endOffset: bigint): void {
      const current = this.brokerRegistrationState.get(record.brokerId);
      if (!current || current.brokerEpoch !== record.brokerEpoch) {
        throw new KafkaProtocolError('Kafka metadata log unregisters a missing or stale broker registration');
      }
      this.storeBrokerUnregistration(record.brokerId, endOffset);
      return;

  }

  /** @internal */
  private applyBrokerRegistrationChangeMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'broker-registration-change' }>, endOffset: bigint): void {
      const current = this.brokerRegistrationState.get(record.brokerId);
      if (!current || current.brokerEpoch !== record.brokerEpoch) {
        throw new KafkaProtocolError('Kafka metadata log changes a missing or stale broker registration');
      }
      const next: KafkaBrokerRegistrationRecord = {
        ...current,
        ...(record.fenced === undefined || record.fenced === 0 ? {} : { fenced: record.fenced === 1 }),
        ...(record.inControlledShutdown === undefined || record.inControlledShutdown === 0
          ? {}
          : { inControlledShutdown: record.inControlledShutdown === 1 }),
        ...(record.logDirs === undefined ? {} : { logDirs: record.logDirs }),
        ...(record.cordonedLogDirs === undefined || record.cordonedLogDirs === null
          ? {}
          : { cordonedLogDirs: record.cordonedLogDirs }),
      };
      this.storeBrokerRegistration(next, endOffset, false);
      return;

  }

  /** @internal */
  private applyControllerRegistrationMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'controller-registration' }>, endOffset: bigint): void {
      if (record.controllerId < 0 || record.endpoints.length === 0 ||
        new Set(record.endpoints.map(({ name }) => name)).size !== record.endpoints.length ||
        new Set(record.features.map(({ name }) => name)).size !== record.features.length ||
        record.endpoints.some(({ name, host, port, securityProtocol }) => name.length === 0 || host.length === 0 ||
          port < 1 || port > 0xffff || securityProtocol < 0 || securityProtocol > 3) ||
        record.features.some(({ name, minSupportedVersion, maxSupportedVersion }) => name.length === 0 ||
          minSupportedVersion < 0 || maxSupportedVersion < minSupportedVersion)) {
        throw new KafkaProtocolError('Kafka metadata log contains invalid controller registration data');
      }
      this.storeControllerRegistration(record, endOffset);
      return;

  }

  /** @internal */
  private applyControllerUnregistrationMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'unregister-controller' }>, endOffset: bigint): void {
      if (record.controllerId < 0) {
        throw new KafkaProtocolError('Kafka metadata log contains an invalid controller unregistration');
      }
      this.storeControllerUnregistration(record.controllerId, endOffset);
      return;

  }

  /** @internal */
  private applyProducerIdsMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'producer-ids' }>): void {
      const snapshotProducerId = record.brokerId === -1 && record.brokerEpoch === -1n;
      if (record.nextProducerId < this.nextProducerIdValue || record.nextProducerId > maxProducerId ||
        (record.nextProducerId === this.nextProducerIdValue && !snapshotProducerId)) {
        throw new KafkaProtocolError('Kafka metadata log contains a non-monotonic ProducerIdsRecord');
      }
      this.nextProducerIdValue = record.nextProducerId;
      return;

  }

  /** @internal */
  private applyScramCredentialMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'user-scram-credential' | 'remove-user-scram-credential' }>, endOffset: bigint): void {
      const key = scramCredentialKey(record.name, record.mechanism);
      let history = this.scramCredentialHistory.get(key);
      if (!history) {
        history = [];
        this.scramCredentialHistory.set(key, history);
      }
      if (record.type === 'remove-user-scram-credential' && history.at(-1)?.record == null) {
        throw new KafkaProtocolError(`Kafka metadata log removes missing SCRAM credentials for ${record.name}`);
      }
      history.push({ record: record.type === 'user-scram-credential' ? record : null, endOffset });
      return;

  }

  /** @internal */
  private applyAccessControlEntryMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'access-control-entry' | 'remove-access-control-entry' }>, endOffset: bigint): void {
      let history = this.aclHistory.get(record.id);
      if (!history) {
        history = [];
        this.aclHistory.set(record.id, history);
      }
      if (record.type === 'remove-access-control-entry' && history.at(-1)?.record == null) {
        throw new KafkaProtocolError(`Kafka metadata log removes missing ACL ${record.id}`);
      }
      history.push({ record: record.type === 'access-control-entry' ? record : null, endOffset });
      return;

  }

  /** @internal */
  private applyClientQuotaMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'client-quota' }>, endOffset: bigint): void {
      const key = clientQuotaRecordKey(record.entity, record.key);
      let history = this.clientQuotaHistory.get(key);
      if (!history) {
        history = [];
        this.clientQuotaHistory.set(key, history);
      }
      history.push({ record, endOffset });
      return;

  }

  /** @internal */
  private applyDelegationTokenMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'delegation-token' | 'remove-delegation-token' }>, endOffset: bigint): void {
      let history = this.delegationTokenHistory.get(record.tokenId);
      if (!history) {
        history = [];
        this.delegationTokenHistory.set(record.tokenId, history);
      }
      if (record.type === 'remove-delegation-token' && history.at(-1)?.record == null) {
        throw new KafkaProtocolError(`Kafka metadata log removes missing delegation token ${record.tokenId}`);
      }
      history.push({ record: record.type === 'delegation-token' ? record : null, endOffset });
      return;

  }

  /** @internal */
  private applyTopicMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'topic' }>, endOffset: bigint): void {
      validateTopicName(record.name);
      if (this.topicIds.has(record.name) || this.topicNamesById.has(record.topicId)) {
        throw new KafkaProtocolError(`Kafka metadata log repeats topic ${record.name} or topic ID ${record.topicId}`);
      }
      this.topicIds.set(record.name, record.topicId);
      this.topicNamesById.set(record.topicId, record.name);
      this.partitionCounts.set(record.name, 0);
      this.recordTopicMetadata(record.name, endOffset);
      return;

  }

  /** @internal */
  private applyTopicConfigMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'topic-config' }>, endOffset: bigint): void {
      if (!this.partitionCounts.has(record.topicName)) {
        throw new KafkaProtocolError(`Kafka metadata log configures unknown topic ${record.topicName}`);
      }
      let configs = this.topicConfigs.get(record.topicName);
      if (!configs) {
        configs = new Map();
        this.topicConfigs.set(record.topicName, configs);
      }
      if (record.value === null) {
        configs.delete(record.name);
        if (configs.size === 0) {
          this.topicConfigs.delete(record.topicName);
        }
      } else {
        configs.set(record.name, record.value);
      }
      this.recordTopicMetadata(record.topicName, endOffset);
      return;

  }

  /** @internal */
  private applyClientMetricsConfigMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'client-metrics-config' }>, endOffset: bigint): void {
      let resourceHistory = this.clientMetricsConfigHistory.get(record.resourceName);
      if (!resourceHistory) {
        resourceHistory = new Map();
        this.clientMetricsConfigHistory.set(record.resourceName, resourceHistory);
      }
      let history = resourceHistory.get(record.name);
      if (!history) {
        history = [];
        resourceHistory.set(record.name, history);
      }
      history.push({ record: record.value === null ? null : record, endOffset });
      return;

  }

  /** @internal */
  private applyDynamicConfigMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'dynamic-config' }>, endOffset: bigint): void {
      let resources = this.dynamicConfigHistory.get(record.resourceType);
      if (!resources) {
        resources = new Map();
        this.dynamicConfigHistory.set(record.resourceType, resources);
      }
      let configs = resources.get(record.resourceName);
      if (!configs) {
        configs = new Map();
        resources.set(record.resourceName, configs);
      }
      let history = configs.get(record.name);
      if (!history) {
        history = [];
        configs.set(record.name, history);
      }
      history.push({ record: record.value === null ? null : record, endOffset });
      return;

  }

  /** @internal */
  private applyTopicRemovalMetadataRecord(record: Extract<KafkaMetadataRecord, { type: 'remove-topic' }>, endOffset: bigint): void {
      const name = this.topicNamesById.get(record.topicId);
      if (name === undefined) {
        throw new KafkaProtocolError(`Kafka metadata log removes unknown topic ID ${record.topicId}`);
      }
      this.topicIds.delete(name);
      this.topicNamesById.delete(record.topicId);
      this.partitionCounts.delete(name);
      this.partitionMetadata.delete(name);
      this.topicMetadataEndOffsets.delete(name);
      this.topicConfigs.delete(name);
      this.recordTopicMetadata(name, endOffset, null);
      return;

  }

  /** @internal */
  private applyPartitionMetadataRecord(
    record: Extract<KafkaMetadataRecord, { type: 'partition' | 'partition-change' }>,
    endOffset: bigint,
  ): void {
    const name = this.topicNamesById.get(record.topicId);
    if (name === undefined) {
      throw new KafkaProtocolError(`Kafka metadata log references unknown topic ID ${record.topicId}`);
    }
    const partitions = this.getOrCreatePartitionMetadata(name);
    if (record.type === 'partition-change') {
      this.applyPartitionChangeMetadataRecord(record, name, partitions, endOffset);
      return;
    }
    this.applyNewPartitionMetadataRecord(record, name, partitions, endOffset);
  }

  /** @internal */
  private getOrCreatePartitionMetadata(name: string): Map<number, KafkaPartitionRecord> {
    let partitions = this.partitionMetadata.get(name);
    if (!partitions) {
      partitions = new Map();
      this.partitionMetadata.set(name, partitions);
    }
    return partitions;
  }

  /** @internal */
  private applyPartitionChangeMetadataRecord(
    record: KafkaPartitionChangeRecord,
    name: string,
    partitions: Map<number, KafkaPartitionRecord>,
    endOffset: bigint,
  ): void {
    const current = partitions.get(record.partitionId);
    if (!current) {
      throw new KafkaProtocolError(`Kafka metadata log changes unknown partition ${name}-${record.partitionId}`);
    }
    const updated = createUpdatedPartitionRecord(record, current, name);
    partitions.set(record.partitionId, updated);
    this.recordPartitionMetadata(updated, endOffset);
  }

  /** @internal */
  private applyNewPartitionMetadataRecord(
    record: KafkaPartitionRecord,
    name: string,
    partitions: Map<number, KafkaPartitionRecord>,
    endOffset: bigint,
  ): void {
    const expectedPartition = this.partitionCounts.get(name);
    if (expectedPartition !== record.partitionId) {
      throw new KafkaProtocolError(
        `Kafka metadata log has partition ${record.partitionId} for ${name}; expected ${expectedPartition}`,
      );
    }
    if (!isValidNewPartition(record)) {
      throw new KafkaProtocolError(`Kafka metadata log contains invalid replica metadata for ${name}-${record.partitionId}`);
    }
    validateTopicName(name);
    if (partitions.has(record.partitionId)) {
      throw new KafkaProtocolError(`Kafka metadata log repeats partition ${name}-${record.partitionId}`);
    }
    partitions.set(record.partitionId, record);
    this.partitionCounts.set(name, expectedPartition + 1);
    this.recordPartitionMetadata(record, endOffset);
  }

protected override metadataLogPath(): string {
    return join(this.options.logDirectory, '__cluster_metadata-0', '00000000000000000000.log');
  }

    /** @internal */
  protected override partitionPath(topic: string, partition: number, directoryId: string, pathSuffix = ''): string {
    return join(this.topicDirectoryPath(topic, directoryId), `${partition}.log${pathSuffix}`);
  }

    /** @internal */
  protected override topicDirectoryPath(topic: string, directoryId: string): string {
    const encodedTopic = Buffer.from(topic, 'utf8').toString('hex');
    const directory = this.storageDirectories.find((candidate) => candidate.directoryId === directoryId);
    if (!directory) {
      throw new KafkaProtocolError(`Kafka log directory ID ${directoryId} is not configured`);
    }
    return join(directory.path, 'topics', encodedTopic);
  }

    /** @internal */
  protected override async waitForPendingTopicDelete(name: string, timeoutMs: number): Promise<void> {
    for (const deletion of this.pendingTopicDeletes.values()) {
      if (deletion.name !== name) {
        continue;
      }
      if (!await this.waitForMetadataHighWatermark(deletion.offset, timeoutMs)) {
        throw new KafkaMetadataCommitTimeoutError(name);
      }
      await this.cleanupCommittedTopicDeletes();
    }
  }

    /** @internal */
  protected override topicLogRuntimeConfig(
    topicName: string,
    configs: ReadonlyMap<string, string> | undefined,
  ): KafkaPartitionLogRuntimeConfig {
    const topicDefaults = this.getTopicDefaultConfigValues(topicName);
    const cleanupPolicy = configs?.get('cleanup.policy') ??
      topicDefaults.get('cleanup.policy') ??
      (internalTopicsWithDefaultCompaction.has(topicName) ? 'compact' : 'delete');
    const retentionMs = topicConfigInt64(
      configs,
      'retention.ms',
      BigInt(topicDefaults.get('retention.ms') ?? defaultLogRetentionMs),
    );
    const retentionBytes = topicConfigInt64(
      configs,
      'retention.bytes',
      BigInt(topicDefaults.get('retention.bytes') ?? defaultLogRetentionBytes),
    );
    const messageMaxBytes = this.effectiveMessageMaxBytes();
    const maxDecompressedMessageBytes = topicConfigInt32(
      configs,
      'max.decompressed.message.bytes',
      Number(topicDefaults.get('max.decompressed.message.bytes') ?? defaultKafkaMaxDecompressedMessageBytes),
      1,
      maxKafkaDecompressedMessageBytes,
    ) ?? defaultKafkaMaxDecompressedMessageBytes;
    return {
      maxMessageBytes: topicConfigNonNegativeInt32(configs, 'max.message.bytes', messageMaxBytes) ?? messageMaxBytes,
      maxDecompressedMessageBytes,
      flushMessages: topicConfigInt64(
        configs,
        'flush.messages',
        BigInt(topicDefaults.get('flush.messages') ?? defaultLogFlushIntervalMessages),
      ),
      flushMs: topicConfigInt64(
        configs,
        'flush.ms',
        BigInt(topicDefaults.get('flush.ms') ?? this.options.logFlushSchedulerIntervalMs ?? defaultLogFlushIntervalMs),
      ),
      logSegmentBytes: topicConfigInt32(configs, 'segment.bytes', Number(topicDefaults.get('segment.bytes') ?? defaultLogSegmentBytes)) ??
        defaultLogSegmentBytes,
      ...topicIndexRuntimeConfig(configs, topicDefaults),
      logSegmentMs: topicConfigInt64(configs, 'segment.ms', BigInt(topicDefaults.get('segment.ms') ?? defaultLogSegmentMs)),
      logSegmentJitterMs: topicConfigInt64(configs, 'segment.jitter.ms', BigInt(topicDefaults.get('segment.jitter.ms') ?? defaultLogSegmentJitterMs)),
      fileDeleteDelayMs: topicFileDeleteDelayMs(configs, topicDefaults),
      retentionMs,
      retentionBytes,
      ...topicRemoteStorageRuntimeConfig(configs, topicDefaults, retentionMs, retentionBytes),
      compactionEnabled: topicCleanupPolicies(cleanupPolicy).has('compact'),
      minCleanableDirtyRatio: topicConfigDouble(
        configs,
        'min.cleanable.dirty.ratio',
        Number(topicDefaults.get('min.cleanable.dirty.ratio') ?? defaultMinCleanableDirtyRatio),
      ),
      minCompactionLagMs: topicConfigInt64(
        configs,
        'min.compaction.lag.ms',
        BigInt(topicDefaults.get('min.compaction.lag.ms') ?? defaultMinCompactionLagMs),
      ),
      maxCompactionLagMs: topicConfigInt64(
        configs,
        'max.compaction.lag.ms',
        BigInt(topicDefaults.get('max.compaction.lag.ms') ?? defaultMaxCompactionLagMs),
      ),
    };
  }

    /** @internal */
  protected override async updateLocalTopicRuntimeConfig(name: string): Promise<void> {
    const runtimeConfig = this.topicLogRuntimeConfig(name, this.topicConfigs.get(name));
    await Promise.all((this.topics.get(name) ?? []).map((partition) =>
      partition?.updateRuntimeConfig(runtimeConfig)));
  }

    /** @internal */
  protected override assertOpen(): void {
    if (this.closed) {
      throw new KafkaProtocolError('Kafka log manager is closed');
    }
  }

  /** @internal */
  protected override async cleanupCommittedTopicDeletesInternal(): Promise<boolean> {
    const cleaned = await super.cleanupCommittedTopicDeletesInternal();
    if (cleaned && this.retentionTimer) {
      this.scheduleRetentionCleanup();
    }
    return cleaned;
  }

    /** @internal */
  protected override isTopicMetadataCommitted(name: string): boolean {
    return this.committedTopicMetadata(name) !== undefined;
  }

    /** @internal */
  protected override committedTopicMetadata(name: string): KafkaCommittedTopicMetadata | undefined {
    if ([...this.pendingTopicDeletes.values()].some((deletion) =>
      deletion.name === name && deletion.offset > this.metadataLogHighWatermarkValue)) {
      return undefined;
    }
    return this.topicPartitionMetadataHistory.getCommittedTopic(name, this.committedMetadataViewOffset);
  }

    /** @internal */
  protected override committedPartitionRecord(
    name: string,
    partitionId: number,
    topicId: string,
  ): KafkaPartitionRecord | undefined {
    return this.topicPartitionMetadataHistory.getCommittedPartition(
      name,
      partitionId,
      topicId,
      this.committedMetadataViewOffset,
    );
  }

    /** @internal */
  protected override committedPartitionRecordsForTopic(name: string, topicId: string): KafkaPartitionRecord[] {
    return this.topicPartitionMetadataHistory.getCommittedPartitions(
      name,
      topicId,
      this.committedMetadataViewOffset,
    );
  }

    /** @internal */
  protected override *committedPartitionRecordsForTopicInOrder(name: string, topicId: string): Generator<KafkaPartitionRecord> {
    yield* this.committedPartitionRecordsForTopic(name, topicId);
  }

    /** @internal */
  protected override recordTopicMetadata(name: string, endOffset: bigint, topicId = this.topicIds.get(name) ?? null): void {
    this.topicPartitionMetadataHistory.recordTopic(
      name,
      topicId,
      this.topicConfigs.get(name),
      endOffset,
      this.committedMetadataViewOffset,
    );
  }

    /** @internal */
  protected override recordPartitionMetadata(record: KafkaPartitionRecord, endOffset: bigint): void {
    const name = this.topicNamesById.get(record.topicId);
    if (name === undefined) {
      throw new KafkaProtocolError(`Kafka partition metadata references unknown topic ID ${record.topicId}`);
    }
    this.topicPartitionMetadataHistory.recordPartition(
      name,
      record,
      endOffset,
      this.committedMetadataViewOffset,
    );
  }

    /** @internal */
  protected override compactCommittedMetadataHistories(): void {
    this.topicPartitionMetadataHistory.compact(this.committedMetadataViewOffset);
    for (const [key, history] of this.remoteLogSegmentHistory) {
      let lastCommittedIndex = -1;
      for (let index = 0; index < history.length; index += 1) {
        if ((history[index]?.endOffset ?? this.committedMetadataViewOffset + 1n) <= this.committedMetadataViewOffset) {
          lastCommittedIndex = index;
        }
      }
      if (lastCommittedIndex > 0) {
        history.splice(0, lastCommittedIndex);
      }
      if (history.length === 0) {
        this.remoteLogSegmentHistory.delete(key);
      }
    }
    for (const [name, history] of this.featureLevelHistory) {
      this.featureLevelHistory.set(name, compactCommittedHistory(history, this.committedMetadataViewOffset));
    }
    for (const [resourceName, resourceHistory] of this.clientMetricsConfigHistory) {
      for (const [name, history] of resourceHistory) {
        resourceHistory.set(name, compactCommittedHistory(history, this.committedMetadataViewOffset));
      }
      if ([...resourceHistory.values()].every((history) => history.length === 0)) {
        this.clientMetricsConfigHistory.delete(resourceName);
      }
    }
    for (const [controllerId, history] of this.controllerRegistrationHistory) {
      this.controllerRegistrationHistory.set(
        controllerId,
        compactCommittedHistory(history, this.committedMetadataViewOffset),
      );
    }
  }

    /** @internal */
  protected startLogFlushScheduler(): void {
    const intervalMs = this.options.logFlushSchedulerIntervalMs ?? defaultLogFlushSchedulerIntervalMs;
    if (intervalMs === defaultLogFlushSchedulerIntervalMs) {
      return;
    }
    this.scheduleLogFlushCheckAt(BigInt(Date.now()) + (intervalMs > 0n ? intervalMs : 1n));
  }

    /** @internal */
  protected scheduleLogFlushCheckAt(targetAtMs: bigint): void {
    if (this.closed) {
      return;
    }
    this.logFlushTargetAtMs = targetAtMs;
    const remainingMs = targetAtMs - BigInt(Date.now());
    const delayMs = remainingMs > 0x7fff_ffffn
      ? 0x7fff_ffff
      : Number(remainingMs > 0n ? remainingMs : 1n);
    this.logFlushTimer = setTimeout(() => {
      this.logFlushTimer = undefined;
      if (this.closed) {
        return;
      }
      if (BigInt(Date.now()) < targetAtMs) {
        this.scheduleLogFlushCheckAt(targetAtMs);
        return;
      }
      this.scheduleLogFlushCleanup();
      const intervalMs = this.options.logFlushSchedulerIntervalMs ?? defaultLogFlushSchedulerIntervalMs;
      this.scheduleLogFlushCheckAt(BigInt(Date.now()) + (intervalMs > 0n ? intervalMs : 1n));
    }, delayMs);
    this.logFlushTimer.unref();
  }

    /** @internal */
  protected scheduleLogFlushCleanup(): void {
    if (this.closed || this.logFlushTask) {
      return;
    }
    const logs = new Set([...this.topics.values()].flat()
      .filter((log): log is KafkaPartitionLog => log !== undefined));
    for (const log of this.futureLogs.values()) {
      logs.add(log);
    }
    if (this.metadataLog) {
      logs.add(this.metadataLog);
    }
    this.logFlushTask = Promise.allSettled([...logs].map((log) => log.flushIfDue()))
      .then((results) => {
        const failures = results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []);
        if (failures.length > 0) {
          throw new AggregateError(failures, 'Kafka scheduled log flush failed');
        }
      })
      .catch((cause: unknown) => {
        const now = Date.now();
        if (now - this.logFlushWarningAt >= 10_000) {
          emitKafkaLog(this.options.onLog, {
            level: 'warn',
            component: 'storage',
            message: 'Kafka scheduled log flush failed; it will retry on the next interval',
            cause,
          });
          this.logFlushWarningAt = now;
        }
      })
      .finally(() => {
        this.logFlushTask = undefined;
      });
  }

    /** @internal */
  protected startHighWatermarkCheckpointScheduler(): void {
    this.scheduleHighWatermarkCheckpointAt(BigInt(Date.now()));
  }

    /** @internal */
  protected scheduleHighWatermarkCheckpointAt(targetAtMs: bigint): void {
    if (this.closed) {
      return;
    }
    const remainingMs = targetAtMs - BigInt(Date.now());
    const delayMs = remainingMs > 0x7fff_ffffn
      ? 0x7fff_ffff
      : Number(remainingMs > 0n ? remainingMs : 0n);
    this.highWatermarkCheckpointTimer = setTimeout(() => {
      this.highWatermarkCheckpointTimer = undefined;
      if (this.closed) {
        return;
      }
      if (BigInt(Date.now()) < targetAtMs) {
        this.scheduleHighWatermarkCheckpointAt(targetAtMs);
        return;
      }
      this.scheduleHighWatermarkCheckpoint();
      const intervalMs = this.options.replicaHighWatermarkCheckpointIntervalMs ??
        defaultReplicaHighWatermarkCheckpointIntervalMs;
      if (intervalMs > 0) {
        this.scheduleHighWatermarkCheckpointAt(targetAtMs + BigInt(intervalMs));
      }
    }, delayMs);
    this.highWatermarkCheckpointTimer.unref();
  }

    /** @internal */
  protected scheduleHighWatermarkCheckpoint(): void {
    if (this.closed || this.highWatermarkCheckpointTask) {
      return;
    }
    const logs = new Set([...this.topics.values()].flat()
      .filter((log): log is KafkaPartitionLog => log !== undefined));
    for (const log of this.futureLogs.values()) {
      logs.add(log);
    }
    if (this.metadataLog) {
      logs.add(this.metadataLog);
    }
    const checkpoints = [...logs];
    this.highWatermarkCheckpointTask = (async () => {
      const failures: unknown[] = [];
      for (let index = 0; index < checkpoints.length; index += 32) {
        const results = await Promise.allSettled(
          checkpoints.slice(index, index + 32).map((log) => log.checkpointHighWatermark()),
        );
        failures.push(...results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []));
      }
      if (failures.length > 0) {
        throw new AggregateError(failures, 'Kafka high watermark checkpoints could not be saved');
      }
    })()
      .catch((cause: unknown) => {
        const now = Date.now();
        if (now - this.highWatermarkCheckpointWarningAt >= 10_000) {
          emitKafkaLog(this.options.onLog, {
            level: 'warn',
            component: 'storage',
            message: 'Kafka high watermark checkpoint failed; it will retry on the next interval',
            cause,
          });
          this.highWatermarkCheckpointWarningAt = now;
        }
      })
      .finally(() => {
        this.highWatermarkCheckpointTask = undefined;
      });
  }

  /** @internal */
  protected override startRetentionCleanup(): void {
    const intervalMs = this.options.logRetentionCheckIntervalMs ?? defaultRetentionCheckIntervalMs;
    this.retentionTimer = setInterval(() => this.scheduleRetentionCleanup(), intervalMs);
    this.retentionTimer.unref();
  }

    /** @internal */
  protected override scheduleRetentionCleanup(): void {
    if (this.closed || this.retentionTask) {
      return;
    }
    this.retentionTask = this.cleanupRetentionOnce()
      .catch((cause: unknown) => {
        const now = Date.now();
        if (now - this.retentionWarningAt >= 10_000) {
          emitKafkaLog(this.options.onLog, {
            level: 'warn',
            component: 'storage',
            message: 'Kafka log retention cleanup failed; it will retry on the next interval',
            cause,
          });
          this.retentionWarningAt = now;
        }
      })
      .finally(() => {
        this.retentionTask = undefined;
      });
  }

    /** @internal */
  protected override async cleanupRetentionOnce(): Promise<void> {
    await this.topicCreationTail;
    await this.topicDeletionCleanupTail;
    if (this.closed) {
      return;
    }
    await this.cleanupDeletedRemoteLogSegments();
    let partitionsVisited = 0;
    let failedPartitions = 0;
    let firstFailure: { readonly topic: string; readonly partition: number; readonly cause: unknown } | undefined;
    for (const [name, partitions] of this.topics) {
      if (!this.isTopicMetadataCommitted(name)) {
        continue;
      }
      const configValues = this.getTopicConfigValues(name);
      const cleanupPolicies = topicCleanupPolicies(configValues.get('cleanup.policy') ?? 'delete');
      const remoteStorageEnabled = configValues.get('remote.storage.enable')?.trim().toLowerCase() === 'true';
      const remoteLogCopyDisabled = configValues.get('remote.log.copy.disable')?.trim().toLowerCase() === 'true';
      const deleteRetentionMs = topicConfigInt64(
        configValues,
        'delete.retention.ms',
        defaultLogDeleteRetentionMs,
      );
      const partitionRecords = this.partitionMetadata.get(name);
      for (let partition = 0; partition < partitions.length; partition += 1) {
        if (this.closed) {
          return;
        }
        if (partitionsVisited > 0 && partitionsVisited % 64 === 0) {
          await new Promise<void>((resolve) => setImmediate(resolve));
        }
        partitionsVisited += 1;
        const log = partitions[partition];
        if (!log || log.closed) {
          continue;
        }
        try {
          await this.cleanupPartitionRetention(name, partition, log, {
            isLeader: partitionRecords?.get(partition)?.leader === this.options.nodeId,
            remoteStorageEnabled,
            remoteLogCopyDisabled,
            deleteEnabled: !internalTopicsWithoutDeleteRetention.has(name) && cleanupPolicies.has('delete'),
            compactEnabled: cleanupPolicies.has('compact'),
            deleteRetentionMs,
          });
        } catch (cause) {
          if (this.closed || log.closed) {
            continue;
          }
          failedPartitions += 1;
          firstFailure ??= { topic: name, partition, cause };
        }
      }
    }
    if (firstFailure && Date.now() - this.retentionWarningAt >= 10_000) {
      emitKafkaLog(this.options.onLog, {
        level: 'warn',
        component: 'storage',
        message: `Kafka log maintenance failed for ${failedPartitions} partition(s), starting with ${firstFailure.topic}-${firstFailure.partition}; retrying on the next interval`,
        cause: firstFailure.cause,
      });
      this.retentionWarningAt = Date.now();
    }
  }

  private async cleanupPartitionRetention(
    name: string,
    partition: number,
    log: KafkaPartitionLog,
    settings: {
      readonly isLeader: boolean;
      readonly remoteStorageEnabled: boolean;
      readonly remoteLogCopyDisabled: boolean;
      readonly deleteEnabled: boolean;
      readonly compactEnabled: boolean;
      readonly deleteRetentionMs: bigint;
    },
  ): Promise<void> {
    if (settings.isLeader && settings.remoteStorageEnabled) {
      if (!settings.remoteLogCopyDisabled) {
        await this.offloadRemoteLogSegments(name, partition, log);
      }
      await this.cleanupExpiredRemoteLogSegments(name, partition, log);
      if (!settings.remoteLogCopyDisabled) {
        await this.cleanupRemoteLocalSegments(name, partition, log);
      } else if (settings.deleteEnabled) {
        await log.cleanupExpiredSegments();
      }
    }
    if (settings.isLeader && !settings.remoteStorageEnabled && settings.deleteEnabled) {
      await log.cleanupExpiredSegments();
    }
    if (settings.compactEnabled) {
      await log.compactSegments(settings.deleteRetentionMs);
    }
  }
}
