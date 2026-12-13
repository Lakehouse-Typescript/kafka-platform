import { type KafkaAccessControlEntryRecord, type KafkaApiVersionsFeatureState, type KafkaBootstrapVoter, type KafkaBrokerRegistrationRecord, type KafkaClientQuotaRecord, type KafkaControllerRegistrationRecord, type KafkaDelegationTokenRecord, type KafkaLogDirectoryView, type KafkaMetadataRecord, type KafkaPartitionLog, type KafkaPartitionRecord, KafkaProtocolError, type KafkaRemoveAccessControlEntryRecord, type KafkaRemoveDelegationTokenRecord, type KafkaRemoveUserScramCredentialRecord, type KafkaStorageIdentity, type KafkaTopicPartitionMetadata, type KafkaUserScramCredentialRecord, clientQuotaRecordKey, defaultLogDeleteRetentionMs, defaultLogRetentionBytes, defaultLogRetentionMs, defaultLogSegmentBytes, defaultLogSegmentMs, defaultMaxCompactionLagMs, defaultMinCleanableDirtyRatio, defaultMinCompactionLagMs, internalTopicsWithDefaultCompaction, kafka44ApiVersionsFeatureState, partitionDirectoryId, partitionDirectoryStateKey, scramCredentialKey, unassignedDirectoryId, validateTopicName } from './log-manager-internal.js';
import { KafkaLogManagerState } from './log-manager-state.js';

export abstract class KafkaLogManagerApi extends KafkaLogManagerState {
  override listTopics(): readonly { readonly name: string; readonly partitions: readonly (KafkaPartitionLog | undefined)[] }[] {
    return [...this.topicPartitionMetadataHistory.topicNames()]
      .filter((name) => this.isTopicMetadataCommitted(name))
      .sort((left, right) => left.localeCompare(right))
      .map((name) => ({ name, partitions: this.getTopic(name) ?? [] }));
  }

  override getTopic(name: string): readonly (KafkaPartitionLog | undefined)[] | undefined {
    const topicMetadata = this.committedTopicMetadata(name);
    if (!topicMetadata) {
      return undefined;
    }
    const partitionRecords = this.committedPartitionRecordsForTopic(name, topicMetadata.topicId);
    const partitions = this.topics.get(name) ?? [];
    return Array.from({ length: partitionRecords.length }, (_, partition) => partitions[partition]);
  }

  override truncateReplicaFullyAndStartAt(topic: string, partition: number, offset: bigint): Promise<void> {
    this.assertOpen();
    const operation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      const currentPartitions = this.topics.get(topic);
      const source = currentPartitions?.[partition];
      if (!source || !Number.isSafeInteger(partition) || partition < 0) {
        throw new KafkaProtocolError(`Kafka replica log ${topic}-${partition} is unavailable`);
      }
      let redirectStarted = false;
      try {
        source.beginRedirect();
        redirectStarted = true;
        await source.waitForPendingOperations();
        const replacement = await source.truncateFullyAndStartAt(offset);
        const latestPartitions = this.topics.get(topic);
        if (!latestPartitions || latestPartitions[partition] !== source) {
          throw new KafkaProtocolError(`Kafka replica log ${topic}-${partition} changed during reset`);
        }
        const nextPartitions = [...latestPartitions];
        nextPartitions[partition] = replacement;
        this.topics.set(topic, nextPartitions);
        source.finishRedirect(replacement);
        this.notifyRecordsAppended();
      } catch (cause) {
        if (redirectStarted) {
          if (source.closed) {
            const latestPartitions = this.topics.get(topic);
            if (latestPartitions?.[partition] === source) {
              const nextPartitions = [...latestPartitions];
              nextPartitions[partition] = undefined;
              this.topics.set(topic, nextPartitions);
              this.notifyRecordsAppended();
            }
          }
          source.cancelRedirect();
        }
        throw cause;
      }
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  override getTopicConfigs(name: string): ReadonlyMap<string, string> {
    return new Map(this.committedTopicMetadata(name)?.configs);
  }

  override getClientMetricsConfigs(resourceName: string): ReadonlyMap<string, string> {
    const result = new Map<string, string>();
    for (const [name, history] of this.clientMetricsConfigHistory.get(resourceName) ?? []) {
      const entry = [...history].reverse().find(({ endOffset }) => endOffset <= this.committedMetadataViewOffset);
      if (entry?.record && entry.record.value !== null) {
        result.set(name, entry.record.value);
      }
    }
    return result;
  }

  override listClientMetricsConfigResources(): readonly string[] {
    return [...this.clientMetricsConfigHistory.keys()]
      .filter((resourceName) => this.getClientMetricsConfigs(resourceName).size > 0)
      .sort((left, right) => left.localeCompare(right));
  }

  override getDynamicConfigs(resourceType: 4 | 32, resourceName: string): ReadonlyMap<string, string> {
    const configs = this.dynamicConfigHistory.get(resourceType)?.get(resourceName);
    const result = new Map<string, string>();
    for (const [name, history] of configs ?? []) {
      const entry = [...history].reverse().find(({ endOffset }) => endOffset <= this.committedMetadataViewOffset);
      if (entry?.record && entry.record.value !== null) {
        result.set(name, entry.record.value);
      }
    }
    return result;
  }

  override listDynamicConfigResources(resourceType: 4 | 32): readonly string[] {
    return [...(this.dynamicConfigHistory.get(resourceType)?.keys() ?? [])]
      .filter((resourceName) => this.getDynamicConfigs(resourceType, resourceName).size > 0)
      .sort((left, right) => left.localeCompare(right));
  }

  override getTopicConfigSource(topicName: string, configName: string): number {
    if (this.committedTopicMetadata(topicName)?.configs.has(configName)) {
      return 1;
    }
    let brokerOptionIsSet = false;
    switch (configName) {
      case 'segment.bytes':
        brokerOptionIsSet = this.options.logSegmentBytes !== undefined;
        break;
      case 'segment.ms':
        brokerOptionIsSet = this.options.logSegmentMs !== undefined;
        break;
      case 'retention.ms':
        brokerOptionIsSet = this.options.logRetentionMs !== undefined;
        break;
      case 'retention.bytes':
        brokerOptionIsSet = this.options.logRetentionBytes !== undefined;
        break;
      case 'local.retention.ms':
        brokerOptionIsSet = this.options.logLocalRetentionMs !== undefined;
        break;
      case 'local.retention.bytes':
        brokerOptionIsSet = this.options.logLocalRetentionBytes !== undefined;
        break;
      case 'remote.copy.lag.ms':
        brokerOptionIsSet = this.options.logRemoteCopyLagMs !== undefined;
        break;
      case 'remote.copy.lag.bytes':
        brokerOptionIsSet = this.options.logRemoteCopyLagBytes !== undefined;
        break;
      case 'min.insync.replicas':
        brokerOptionIsSet = this.options.minInSyncReplicas !== undefined;
        break;
    }
    return brokerOptionIsSet ? 4 : 5;
  }

  override getTopicDefaultConfigValues(topicName: string): ReadonlyMap<string, string> {
    return new Map<string, string>([
      ['cleanup.policy', internalTopicsWithDefaultCompaction.has(topicName) ? 'compact' : 'delete'],
      ['segment.bytes', String(this.options.logSegmentBytes ?? defaultLogSegmentBytes)],
      ['segment.ms', String(this.options.logSegmentMs ?? defaultLogSegmentMs)],
      ['retention.ms', String(this.options.logRetentionMs ?? defaultLogRetentionMs)],
      ['retention.bytes', String(this.options.logRetentionBytes ?? defaultLogRetentionBytes)],
      ['local.retention.ms', String(this.options.logLocalRetentionMs ?? -2n)],
      ['local.retention.bytes', String(this.options.logLocalRetentionBytes ?? -2n)],
      ['remote.copy.lag.ms', String(this.options.logRemoteCopyLagMs ?? 0n)],
      ['remote.copy.lag.bytes', String(this.options.logRemoteCopyLagBytes ?? -1n)],
      ['remote.storage.enable', 'false'],
      ['errors.deadletterqueue.group.enable', 'false'],
      ['min.insync.replicas', String(this.options.minInSyncReplicas ?? 1)],
      ['delete.retention.ms', String(defaultLogDeleteRetentionMs)],
      ['min.cleanable.dirty.ratio', String(defaultMinCleanableDirtyRatio)],
      ['min.compaction.lag.ms', String(defaultMinCompactionLagMs)],
      ['max.compaction.lag.ms', String(defaultMaxCompactionLagMs)],
    ]);
  }

  override getTopicConfigValues(topicName: string): ReadonlyMap<string, string> {
    const values = new Map(this.getTopicDefaultConfigValues(topicName));
    for (const [configName, value] of this.committedTopicMetadata(topicName)?.configs ?? []) {
      values.set(configName, value);
    }
    return values;
  }

  override getScramCredential(name: string, mechanism: 1 | 2): KafkaUserScramCredentialRecord | undefined {
    const history = this.scramCredentialHistory.get(scramCredentialKey(name, mechanism));
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.record ?? undefined;
      }
    }
    return undefined;
  }

  override getScramCredentials(names?: readonly string[]): readonly KafkaUserScramCredentialRecord[] {
    const selectedNames = names === undefined ? undefined : new Set(names);
    const credentials: KafkaUserScramCredentialRecord[] = [];
    for (const history of this.scramCredentialHistory.values()) {
      for (let index = history.length - 1; index >= 0; index -= 1) {
        const entry = history[index];
        if (!entry || entry.endOffset > this.committedMetadataViewOffset) {
          continue;
        }
        if (entry.record && (selectedNames === undefined || selectedNames.has(entry.record.name))) {
          credentials.push(entry.record);
        }
        break;
      }
    }
    return credentials.sort((left, right) => left.name.localeCompare(right.name) || left.mechanism - right.mechanism);
  }

  override getAcl(id: string): KafkaAccessControlEntryRecord | undefined {
    const history = this.aclHistory.get(id);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.record ?? undefined;
      }
    }
    return undefined;
  }

  override getAcls(): readonly KafkaAccessControlEntryRecord[] {
    const acls: KafkaAccessControlEntryRecord[] = [];
    for (const history of this.aclHistory.values()) {
      for (let index = history.length - 1; index >= 0; index -= 1) {
        const entry = history[index];
        if (!entry || entry.endOffset > this.committedMetadataViewOffset) {
          continue;
        }
        if (entry.record) {
          acls.push(entry.record);
        }
        break;
      }
    }
    return acls;
  }

  override getClientQuotaRecords(): readonly KafkaClientQuotaRecord[] {
    const offset = this.committedMetadataViewOffset;
    if (this.clientQuotaRecordsCache?.offset === offset) {
      return this.clientQuotaRecordsCache.records;
    }
    const records: KafkaClientQuotaRecord[] = [];
    for (const history of this.clientQuotaHistory.values()) {
      for (let index = history.length - 1; index >= 0; index -= 1) {
        const entry = history[index];
        if (!entry || entry.endOffset > this.committedMetadataViewOffset) {
          continue;
        }
        if (!entry.record.remove) {
          records.push(entry.record);
        }
        break;
      }
    }
    records.sort((left, right) => clientQuotaRecordKey(left.entity, left.key)
      .localeCompare(clientQuotaRecordKey(right.entity, right.key)));
    this.clientQuotaRecordsCache = { offset, records };
    return records;
  }

  override getDelegationToken(tokenId: string): KafkaDelegationTokenRecord | undefined {
    const history = this.delegationTokenHistory.get(tokenId);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.record ?? undefined;
      }
    }
    return undefined;
  }

  override getDelegationTokens(): readonly KafkaDelegationTokenRecord[] {
    return [...this.delegationTokenHistory.keys()]
      .sort((left, right) => left.localeCompare(right))
      .flatMap((tokenId) => {
        const record = this.getDelegationToken(tokenId);
        return record === undefined ? [] : [record];
      });
  }

  override alterDelegationTokenRecords(
    records: readonly (KafkaDelegationTokenRecord | KafkaRemoveDelegationTokenRecord)[],
    timeoutMs = 30_000,
  ): Promise<'updated' | 'timeout'> {
    this.assertOpen();
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff ||
      records.some((record) => record.type !== 'delegation-token' && record.type !== 'remove-delegation-token')) {
      throw new KafkaProtocolError('Kafka delegation token update has invalid records or commit timeout');
    }
    if (records.length === 0) {
      return Promise.resolve('updated');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      await this.appendMetadataRecords(records);
      const endOffset = this.metadataLogEndOffset;
      for (const record of records) {
        this.applyMetadataRecord(record, endOffset);
      }
      return endOffset;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (endOffset) =>
      await this.waitForMetadataHighWatermark(endOffset, timeoutMs) ? 'updated' : 'timeout');
  }

  override alterClientQuotaRecords(
    records: readonly KafkaClientQuotaRecord[],
    timeoutMs: number,
  ): Promise<'updated' | 'timeout'> {
    this.assertOpen();
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff ||
      records.some((record) => record.type !== 'client-quota')) {
      throw new KafkaProtocolError('Kafka client quota update has invalid records or commit timeout');
    }
    if (records.length === 0) {
      return Promise.resolve('updated');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      const firstOffset = this.metadataLogEndOffset;
      await this.appendMetadataRecords(records);
      records.forEach((record, index) => this.applyMetadataRecord(record, firstOffset + BigInt(index + 1)));
      return this.metadataLogEndOffset;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (endOffset) =>
      await this.waitForMetadataHighWatermark(endOffset, timeoutMs) ? 'updated' : 'timeout');
  }

  override alterAclRecords(
    records: readonly (KafkaAccessControlEntryRecord | KafkaRemoveAccessControlEntryRecord)[],
  ): Promise<'updated' | 'timeout'> {
    this.assertOpen();
    if (records.length === 0) {
      return Promise.resolve('updated');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      await this.appendMetadataRecords(records);
      const endOffset = this.metadataLogEndOffset;
      for (const record of records) {
        this.applyMetadataRecord(record, endOffset);
      }
      return endOffset;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (endOffset) =>
      await this.waitForMetadataHighWatermark(endOffset, 30_000) ? 'updated' : 'timeout');
  }

  override alterScramCredentialRecords(
    records: readonly (KafkaUserScramCredentialRecord | KafkaRemoveUserScramCredentialRecord)[],
  ): Promise<'updated' | 'timeout'> {
    this.assertOpen();
    if (records.length === 0) {
      return Promise.resolve('updated');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      await this.appendMetadataRecords(records);
      const endOffset = this.metadataLogEndOffset;
      for (const record of records) {
        this.applyMetadataRecord(record, endOffset);
      }
      return endOffset;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (endOffset) =>
      await this.waitForMetadataHighWatermark(endOffset, 30_000) ? 'updated' : 'timeout');
  }

  override alterTopicConfigs(
    name: string,
    updates: ReadonlyMap<string, string | null>,
    validateOnly = false,
  ): Promise<'updated' | 'validated' | 'missing' | 'timeout'> {
    this.assertOpen();
    validateTopicName(name);
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      if (!this.isTopicMetadataCommitted(name)) {
        return { status: 'missing' } as const;
      }
      if (validateOnly) {
        return { status: 'validated' } as const;
      }
      if (updates.size === 0) {
        return { status: 'updated' } as const;
      }
      const records: KafkaMetadataRecord[] = [...updates].map(([configName, value]) => ({
        type: 'topic-config',
        topicName: name,
        name: configName,
        value,
      }));
      await this.appendMetadataRecords(records);
      for (const record of records) {
        this.applyMetadataRecord(record);
      }
      await this.updateLocalTopicRuntimeConfig(name);
      return { status: 'pending', offset: this.metadataLogEndOffset } as const;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (result) => {
      if (result.status !== 'pending') {
        return result.status;
      }
      return await this.waitForMetadataHighWatermark(result.offset, 30_000) ? 'updated' : 'timeout';
    });
  }

  override alterClientMetricsConfigs(
    resourceName: string,
    updates: ReadonlyMap<string, string | null>,
    validateOnly = false,
  ): Promise<'updated' | 'validated' | 'timeout'> {
    this.assertOpen();
    if (resourceName.length === 0 || [...updates.keys()].some((name) => name.length === 0)) {
      throw new KafkaProtocolError('Kafka client metrics configuration names must not be empty');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      if (validateOnly) {
        return { status: 'validated' } as const;
      }
      if (updates.size === 0) {
        return { status: 'updated' } as const;
      }
      const records: KafkaMetadataRecord[] = [...updates].map(([name, value]) => ({
        type: 'client-metrics-config',
        resourceName,
        name,
        value,
      }));
      await this.appendMetadataRecords(records);
      for (const record of records) {
        this.applyMetadataRecord(record);
      }
      return { status: 'pending', offset: this.metadataLogEndOffset } as const;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (result) => {
      if (result.status !== 'pending') {
        return result.status;
      }
      return await this.waitForMetadataHighWatermark(result.offset, 30_000) ? 'updated' : 'timeout';
    });
  }

  override alterDynamicConfigs(
    resourceType: 4 | 32,
    resourceName: string,
    updates: ReadonlyMap<string, string | null>,
    validateOnly = false,
  ): Promise<'updated' | 'validated' | 'timeout'> {
    this.assertOpen();
    if ((resourceType !== 4 && resourceType !== 32) ||
      (resourceType === 32 && resourceName.length === 0) ||
      [...updates.keys()].some((name) => name.length === 0)) {
      throw new KafkaProtocolError('Kafka dynamic configuration contains an invalid resource or empty name');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      if (validateOnly) {
        return { status: 'validated' } as const;
      }
      if (updates.size === 0) {
        return { status: 'updated' } as const;
      }
      const records: KafkaMetadataRecord[] = [...updates].map(([name, value]) => ({
        type: 'dynamic-config',
        resourceType,
        resourceName,
        name,
        value,
      }));
      await this.appendMetadataRecords(records);
      for (const record of records) {
        this.applyMetadataRecord(record);
      }
      return { status: 'pending', offset: this.metadataLogEndOffset } as const;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (result) => {
      if (result.status !== 'pending') {
        return result.status;
      }
      return await this.waitForMetadataHighWatermark(result.offset, 30_000) ? 'updated' : 'timeout';
    });
  }

  override getTopicPartitionMetadata(name: string): readonly KafkaTopicPartitionMetadata[] {
    const topicMetadata = this.committedTopicMetadata(name);
    if (!topicMetadata) {
      return [];
    }
    return this.committedPartitionRecordsForTopic(name, topicMetadata.topicId)
      .map((partition) => ({
        partition: partition.partitionId,
        leaderId: partition.leader,
        leaderEpoch: partition.leaderEpoch,
        replicas: partition.replicas,
        isr: partition.isr,
        addingReplicas: partition.addingReplicas,
        removingReplicas: partition.removingReplicas,
      }));
  }

  override getConfiguredBrokerIds(): readonly number[] {
    return this.options.brokerIds ?? [this.identity.nodeId];
  }

  override getBrokerRegistration(brokerId: number): KafkaBrokerRegistrationRecord | undefined {
    const history = this.brokerRegistrationHistory.get(brokerId);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.record ?? undefined;
      }
    }
    return undefined;
  }

  override getBrokerRegistrationRecordOffset(brokerId: number): bigint | undefined {
    const history = this.brokerRegistrationHistory.get(brokerId);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry?.isRegistrationRecord && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.endOffset - 1n;
      }
    }
    return undefined;
  }

  override getAppliedBrokerRegistration(brokerId: number): KafkaBrokerRegistrationRecord | undefined {
    return this.brokerRegistrationState.get(brokerId);
  }

  override getBrokerRegistrations(): readonly KafkaBrokerRegistrationRecord[] {
    return [...this.brokerRegistrationHistory.keys()]
      .map((brokerId) => this.getBrokerRegistration(brokerId))
      .filter((record): record is KafkaBrokerRegistrationRecord => record !== undefined)
      .sort((left, right) => left.brokerId - right.brokerId);
  }

  override getControllerRegistration(controllerId: number): KafkaControllerRegistrationRecord | undefined {
    const history = this.controllerRegistrationHistory.get(controllerId);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.record ?? undefined;
      }
    }
    return undefined;
  }

  override getControllerRegistrations(): readonly KafkaControllerRegistrationRecord[] {
    return [...this.controllerRegistrationHistory.keys()]
      .map((controllerId) => this.getControllerRegistration(controllerId))
      .filter((record): record is KafkaControllerRegistrationRecord => record !== undefined)
      .sort((left, right) => left.controllerId - right.controllerId);
  }

  override getFeatureLevel(name: string): number {
    const history = this.featureLevelHistory.get(name);
    if (history) {
      for (let index = history.length - 1; index >= 0; index -= 1) {
        const entry = history[index];
        if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
          return entry.record.featureLevel;
        }
      }
    }
    return this.featureLevelsBaseValue.get(name) ?? 0;
  }

  override getFinalizedFeatureLevels(): ReadonlyMap<string, number> {
    const featureLevels = new Map(this.featureLevelsBaseValue);
    for (const name of this.featureLevelHistory.keys()) {
      const featureLevel = this.getFeatureLevel(name);
      if (featureLevel === 0) {
        featureLevels.delete(name);
      } else {
        featureLevels.set(name, featureLevel);
      }
    }
    featureLevels.set('kraft.version', this.identity.kraftVersion ?? 1);
    return featureLevels;
  }

  override getApiVersionsFeatureState(): KafkaApiVersionsFeatureState {
    const finalizedFeatures = [...this.getFinalizedFeatureLevels()]
      .map(([name, versionLevel]) => ({ name, minVersionLevel: versionLevel, maxVersionLevel: versionLevel }));
    const finalizedFeaturesEpoch = [...this.featureLevelHistory.values()]
      .flat()
      .reduce((epoch, entry) => entry.endOffset <= this.committedMetadataViewOffset && entry.endOffset > epoch
        ? entry.endOffset
        : epoch, this.featureLevelsEpochBaseValue);
    return { ...kafka44ApiVersionsFeatureState, finalizedFeatures, finalizedFeaturesEpoch };
  }

  override getTopicId(name: string): string | undefined {
    return this.committedTopicMetadata(name)?.topicId ?? undefined;
  }

  override getTopicName(topicId: string): string | undefined {
    for (const name of this.topicPartitionMetadataHistory.topicNames()) {
      if (this.committedTopicMetadata(name)?.topicId === topicId) {
        return name;
      }
    }
    return undefined;
  }

  override getCommittedPartitionRecords(): readonly KafkaPartitionRecord[] {
    const records: KafkaPartitionRecord[] = [];
    for (const name of this.topicPartitionMetadataHistory.topicNames()) {
      const topicMetadata = this.committedTopicMetadata(name);
      if (topicMetadata) {
        for (const record of this.committedPartitionRecordsForTopic(name, topicMetadata.topicId)) {
          records.push(record);
        }
      }
    }
    return records;
  }

  override getPartitionRecord(topicId: string, partitionId: number): KafkaPartitionRecord | undefined {
    const name = this.getTopicName(topicId);
    return name === undefined ? undefined : this.committedPartitionRecord(name, partitionId, topicId);
  }

  override get dataGeneration(): number {
    return this.dataGenerationValue;
  }

  override get topicMetadataRevision(): bigint {
    return this.topicMetadataRevisionValue;
  }

  override get clusterId(): string {
    return this.identity.clusterId;
  }

  override get storageIdentity(): KafkaStorageIdentity {
    return { ...this.identity, controllerVoters: this.controllerVotersValue };
  }

  override get controllerVoters(): readonly KafkaBootstrapVoter[] {
    return this.controllerVotersValue;
  }

  override get voterSetRecordOffset(): bigint {
    return this.voterSetRecordOffsetValue;
  }

    /** @internal */
  protected override configuredDirectoryForPartition(record: KafkaPartitionRecord, partition: number): string | undefined {
    const directoryId = partitionDirectoryId(record, this.identity.nodeId, this.identity.directoryId);
    if (directoryId !== unassignedDirectoryId) {
      return directoryId;
    }
    return this.storageDirectories[partition % this.storageDirectories.length]?.directoryId;
  }

  override getLogDirectoryViews(): readonly KafkaLogDirectoryView[] {
    const partitionsByDirectory = new Map<string, Array<{
      readonly topic: string;
      readonly partition: number;
      readonly log: KafkaPartitionLog;
      readonly isFuture: boolean;
    }>>();
    for (const directory of this.storageDirectories) {
      partitionsByDirectory.set(directory.directoryId, []);
    }
    for (const [topic, partitions] of this.topics) {
      const records = this.partitionMetadata.get(topic);
      for (let partition = 0; partition < partitions.length; partition += 1) {
        const log = partitions[partition];
        const record = records?.get(partition);
        if (!log || !record) {
          continue;
        }
        const key = partitionDirectoryStateKey(record.topicId, partition);
        const directoryId = this.localDirectoryAssignments.get(key)?.directoryId ??
          this.configuredDirectoryForPartition(record, partition);
        if (!directoryId) {
          continue;
        }
        const directoryPartitions = partitionsByDirectory.get(directoryId);
        if (!directoryPartitions) {
          throw new KafkaProtocolError(
            `Kafka partition ${topic}-${partition} is assigned to unavailable directory ${directoryId}`,
          );
        }
        directoryPartitions.push({ topic, partition, log, isFuture: false });
      }
    }
    for (const [key, move] of this.pendingDirectoryMoves) {
      const log = this.futureLogs.get(key);
      if (!log) {
        continue;
      }
      const directoryPartitions = partitionsByDirectory.get(move.destinationDirectoryId);
      if (!directoryPartitions) {
        throw new KafkaProtocolError(
          `Kafka future partition ${move.topic}-${move.partition} targets unavailable directory ${move.destinationDirectoryId}`,
        );
      }
      directoryPartitions.push({ topic: move.topic, partition: move.partition, log, isFuture: true });
    }
    return this.storageDirectories.map((directory) => ({
      path: directory.path,
      directoryId: directory.directoryId,
      partitions: partitionsByDirectory.get(directory.directoryId) ?? [],
    }));
  }
}
