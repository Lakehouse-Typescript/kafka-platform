import { type FileHandle, type KafkaMetadataRecord, KafkaPartitionLog, KafkaProtocolError, compareOrderedScalars, compareScramCredentialKeys, decodeKafkaMetadataRecord, decodeKafkaMetadataSnapshotFile, decodeKafkaVotersRecord, decodeRecordSetWithPosition, defaultLogSegmentDeleteDelayMs, defaultLogSegmentJitterMs, defaultLogSegmentMs, defaultMetadataSnapshotMaxIntervalMs, defaultMetadataSnapshotMaxRecordBytesBetweenSnapshots, defaultReplicaHighWatermarkCheckpointIntervalMs, dirname, encodeKafkaMetadataSnapshotBatches, join, kafkaVotersControlRecordType, legacyMetadataFile, open, randomBytes, readKafkaControlRecordType, readdir, rename, unlink } from './log-manager-internal.js';
import type { KafkaDecodedRecord } from '../protocol/record-batch.js';
import { emitKafkaLog } from '../observability.js';
import { KafkaLogManagerTopic } from './log-manager-topic.js';

function isSnapshotSpaceError(cause: unknown): boolean {
  const error = cause instanceof Error && cause.cause !== undefined ? cause.cause : cause;
  return typeof error === 'object' && error !== null && 'code' in error &&
    (error.code === 'ENOSPC' || error.code === 'EDQUOT');
}

export abstract class KafkaLogManagerRecovery extends KafkaLogManagerTopic {
    /** @internal */
  protected override async recover(): Promise<void> {
    const metadataLog = await KafkaPartitionLog.open({
      path: this.metadataLogPath(),
      topic: '__cluster_metadata',
      partition: 0,
      maxBatchBytes: this.options.maxBatchBytes,
      ...(this.options.producerIdExpirationMs === undefined ? {} : {
        producerIdExpirationMs: this.options.producerIdExpirationMs,
      }),
      ...(this.options.logSegmentBytes === undefined ? {} : { logSegmentBytes: this.options.logSegmentBytes }),
      ...(this.options.logIndexIntervalBytes === undefined ? {} : {
        logIndexIntervalBytes: this.options.logIndexIntervalBytes,
      }),
      ...(this.options.logIndexSizeMaxBytes === undefined ? {} : {
        logIndexSizeMaxBytes: this.options.logIndexSizeMaxBytes,
      }),
      logSegmentMs: this.options.logSegmentMs ?? defaultLogSegmentMs,
      logSegmentJitterMs: this.options.logSegmentJitterMs ?? defaultLogSegmentJitterMs,
      replicaHighWatermarkCheckpointIntervalMs: this.options.replicaHighWatermarkCheckpointIntervalMs ??
        defaultReplicaHighWatermarkCheckpointIntervalMs,
      appendBatchWindowMs: this.options.logAppendSyncIntervalMs ?? 1,
    }, (files, appendWindowElapsed) => this.appendSyncCoordinator.sync(files, appendWindowElapsed));
    this.metadataLog = metadataLog;
    await this.replayMetadataLog(metadataLog);

    const legacy = await this.readLegacyMetadata();
    if (legacy) {
      for (const topic of legacy.topics) {
        const existingPartitionCount = this.partitionCounts.get(topic.name);
        if (existingPartitionCount !== undefined) {
          if (existingPartitionCount !== topic.partitionCount) {
            throw new KafkaProtocolError(
              `Kafka metadata log and ${legacyMetadataFile} disagree about the partition count for ${topic.name}`,
            );
          }
          continue;
        }
        const records = this.buildTopicRecords(
          topic.name,
          topic.partitionCount,
          1,
          Array.from({ length: topic.partitionCount }, () => [this.identity.nodeId]),
        );
        await this.appendMetadataRecords(records);
        for (const record of records) {
          this.applyMetadataRecord(record);
        }
        this.topicMetadataEndOffsets.set(topic.name, this.metadataLogEndOffset);
      }
      await this.archiveLegacyMetadata();
    }

    this.metadataLogHighWatermarkValue = this.isLocalSingleVoter(this.controllerVotersValue)
      ? metadataLog.logEndOffset
      : 0n;
    const snapshotOffset = this.metadataSnapshotValue?.endOffset ?? 0n;
    this.committedMetadataViewOffset = this.metadataLogHighWatermarkValue > snapshotOffset
      ? this.metadataLogHighWatermarkValue
      : snapshotOffset;
    this.compactCommittedMetadataHistories();
    await this.openLocalTopicPartitions();
    if (this.isLocalSingleVoter(this.controllerVotersValue)) {
      await this.cleanupCommittedTopicDeletes();
    }
  }

    /** @internal */
  protected override async replayMetadataLog(metadataLog: KafkaPartitionLog): Promise<void> {
    this.controllerVotersValue = this.identity.controllerVoters;
    this.voterSetRecordOffsetValue = -1n;
    const snapshotOffset = await this.loadLatestMetadataSnapshot(metadataLog);
    await this.replayMetadataLogFrom(snapshotOffset, metadataLog);
  }

    /** @internal */
  protected override async createMetadataSnapshotIfNeeded(): Promise<boolean> {
    this.assertOpen();
    if (Date.now() < this.metadataSnapshotRetryAfter) {
      return false;
    }
    const metadataLog = this.metadataLog;
    if (!metadataLog || metadataLog.logEndOffset === 0n ||
      metadataLog.logEndOffset !== this.metadataLogHighWatermarkValue ||
      metadataLog.logEndOffset <= (this.metadataSnapshotValue?.endOffset ?? 0n)) {
      return false;
    }
    const maxBytes = this.options.metadataSnapshotMaxRecordBytesBetweenSnapshots ??
      defaultMetadataSnapshotMaxRecordBytesBetweenSnapshots;
    const maxIntervalMs = this.options.metadataSnapshotMaxIntervalMs ?? defaultMetadataSnapshotMaxIntervalMs;
    const currentLogBytes = metadataLog.sizeBytes;
    const bytesAtSnapshot = this.metadataSnapshotValue?.bytesAtCreation ?? 0n;
    const bytesSinceSnapshot = currentLogBytes > bytesAtSnapshot ? currentLogBytes - bytesAtSnapshot : 0n;
    const lastSnapshotTimestamp = this.metadataSnapshotValue?.lastContainedLogTimestamp ??
      this.metadataSnapshotCheckStartedAt;
    const elapsedMs = BigInt(Date.now()) - lastSnapshotTimestamp;
    if (bytesSinceSnapshot < maxBytes && elapsedMs < maxIntervalMs) {
      return false;
    }

    const endOffset = metadataLog.logEndOffset;
    const epoch = metadataLog.lastFetchedEpoch;
    const lastContainedLogTimestamp = metadataLog.lastContainedLogTimestamp || BigInt(Date.now());
    if (lastContainedLogTimestamp > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new KafkaProtocolError('Kafka metadata snapshot timestamp exceeds the supported safe integer range');
    }
    const batches = encodeKafkaMetadataSnapshotBatches({
      controllerVoters: this.controllerVotersValue,
      kraftVersion: this.identity.kraftVersion ?? 1,
      records: this.metadataImageRecords(),
      featureLevels: new Map([...this.getFinalizedFeatureLevels()].filter(([name]) => name !== 'kraft.version')),
      leaderEpoch: epoch,
      lastContainedLogTimestamp: Number(lastContainedLogTimestamp),
      maxBatchBytes: this.options.maxBatchBytes,
    });
    const path = this.metadataSnapshotPath(endOffset, epoch);
    let sizeBytes: bigint;
    try {
      sizeBytes = await this.writeMetadataSnapshot(path, batches);
    } catch (cause) {
      if (!isSnapshotSpaceError(cause)) {
        throw cause;
      }
      this.metadataSnapshotRetryAfter = Date.now() + 30_000;
      emitKafkaLog(this.options.onLog, {
        level: 'warn',
        component: 'storage',
        message: 'Kafka metadata snapshot ran out of disk space and will be retried',
        cause,
      });
      return false;
    }
    this.metadataSnapshotRetryAfter = 0;
    this.metadataSnapshotValue = {
      endOffset,
      epoch,
      lastContainedLogTimestamp,
      path,
      sizeBytes,
      bytesAtCreation: 0n,
    };
    await this.removeSupersededMetadataSnapshots(endOffset, path);
    await metadataLog.advanceHighWatermark(endOffset);
    await metadataLog.advanceLogStartOffset(endOffset);
    return true;
  }

    /** @internal */
  protected override *metadataImageRecords(): Generator<KafkaMetadataRecord> {
    for (const brokerId of [...this.brokerRegistrationHistory.keys()].sort((left, right) => left - right)) {
      const registration = this.getBrokerRegistration(brokerId);
      if (registration) {
        yield registration;
      }
    }
    for (const controllerId of [...this.controllerRegistrationHistory.keys()].sort((left, right) => left - right)) {
      const registration = this.getControllerRegistration(controllerId);
      if (registration) {
        yield registration;
      }
    }
    for (const name of [...this.topicPartitionMetadataHistory.topicNames()]
      .sort((left, right) => left.localeCompare(right))) {
      const metadata = this.committedTopicMetadata(name);
      if (!metadata) {
        continue;
      }
      yield { type: 'topic', name, topicId: metadata.topicId };
      yield* this.committedPartitionRecordsForTopicInOrder(name, metadata.topicId);
      for (const configName of [...metadata.configs.keys()].sort((left, right) => left.localeCompare(right))) {
        const value = metadata.configs.get(configName);
        if (value !== undefined) {
          yield { type: 'topic-config', topicName: name, name: configName, value };
        }
      }
    }
    for (const resourceName of this.listClientMetricsConfigResources()) {
      for (const [name, value] of [...this.getClientMetricsConfigs(resourceName)].sort(([left], [right]) =>
        left.localeCompare(right))) {
        yield { type: 'client-metrics-config', resourceName, name, value };
      }
    }
    if (this.nextProducerIdValue > 0n) {
      yield {
        type: 'producer-ids',
        brokerId: -1,
        brokerEpoch: -1n,
        nextProducerId: this.nextProducerIdValue,
      };
    }
    for (const id of [...this.aclHistory.keys()].sort((left, right) => left.localeCompare(right))) {
      const acl = this.getAcl(id);
      if (acl) {
        yield acl;
      }
    }
    yield* this.getClientQuotaRecords();
    yield* this.getDelegationTokens();
    const credentialKeys = [...this.scramCredentialHistory.keys()].sort(compareScramCredentialKeys);
    for (const key of credentialKeys) {
      const separator = key.lastIndexOf('\u0000');
      const mechanism = Number(key.slice(separator + 1));
      if (separator < 0 || (mechanism !== 1 && mechanism !== 2)) {
        throw new KafkaProtocolError('Kafka SCRAM credential history has an invalid key');
      }
      const credential = this.getScramCredential(key.slice(0, separator), mechanism);
      if (credential) {
        yield credential;
      }
    }
  }

    /** @internal */
  protected override async loadLatestMetadataSnapshot(metadataLog: KafkaPartitionLog): Promise<bigint> {
    const directory = dirname(this.metadataLogPath());
    const names = await readdir(directory);
    const candidates = names.flatMap((name) => {
      const match = /^(\d{20})-(\d{10})\.checkpoint$/.exec(name);
      if (!match) {
        return [];
      }
      const endOffset = BigInt(match[1] as string);
      const epoch = Number(match[2]);
      if (!Number.isSafeInteger(epoch) || epoch < 0 || epoch > 0x7fff_ffff || endOffset === 0n ||
        endOffset < metadataLog.logStartOffset || endOffset > metadataLog.logEndOffset) {
        return [];
      }
      return [{ endOffset, epoch, path: join(directory, name) }];
    }).sort((left, right) => compareOrderedScalars(right.endOffset, left.endOffset) || right.epoch - left.epoch);
    const candidate = candidates[0];
    if (!candidate) {
      if (metadataLog.logStartOffset > 0n) {
        throw new KafkaProtocolError('Kafka metadata log starts after zero and has no matching metadata snapshot');
      }
      this.metadataSnapshotValue = undefined;
      this.metadataSnapshotCheckStartedAt = BigInt(Date.now());
      return 0n;
    }

    let snapshot: Awaited<ReturnType<typeof decodeKafkaMetadataSnapshotFile>>['snapshot'];
    let sizeBytes: bigint;
    try {
      ({ snapshot, sizeBytes } = await decodeKafkaMetadataSnapshotFile(candidate.path));
    } catch (cause) {
      throw new KafkaProtocolError(`Kafka metadata snapshot at ${candidate.path} could not be loaded`, { cause });
    }
    if (snapshot.leaderEpoch !== candidate.epoch) {
      throw new KafkaProtocolError(`Kafka metadata snapshot at ${candidate.path} does not match its snapshot epoch`);
    }
    if (snapshot.kraftVersion !== (this.identity.kraftVersion ?? 1)) {
      throw new KafkaProtocolError(`Kafka metadata snapshot KRaft version ${snapshot.kraftVersion} does not match formatted storage`);
    }
    if (snapshot.kraftVersion === 1) {
      this.controllerVotersValue = snapshot.controllerVoters;
      this.voterSetRecordOffsetValue = candidate.endOffset;
    }
    this.committedMetadataViewOffset = candidate.endOffset;
    this.featureLevelsBaseValue.clear();
    for (const [name, featureLevel] of snapshot.featureLevels) {
      this.featureLevelsBaseValue.set(name, featureLevel);
    }
    this.featureLevelHistory.clear();
    this.featureLevelsEpochBaseValue = candidate.endOffset;
    for (const record of snapshot.records) {
      this.applyMetadataRecord(record, candidate.endOffset);
    }
    for (const name of this.topicPartitionMetadataHistory.topicNames()) {
      if (this.committedTopicMetadata(name)) {
        this.topicMetadataEndOffsets.set(name, candidate.endOffset);
      }
    }
    const bytesAfterSnapshot = await this.metadataLogBytesBetween(
      metadataLog,
      candidate.endOffset,
      metadataLog.logEndOffset,
    );
    const bytesAtCreation = metadataLog.sizeBytes > bytesAfterSnapshot
      ? metadataLog.sizeBytes - bytesAfterSnapshot
      : 0n;
    this.metadataSnapshotValue = {
      endOffset: candidate.endOffset,
      epoch: candidate.epoch,
      lastContainedLogTimestamp: snapshot.lastContainedLogTimestamp,
      path: candidate.path,
      sizeBytes,
      bytesAtCreation,
    };
    return candidate.endOffset;
  }

    /** @internal */
  protected override async metadataLogBytesBetween(
    metadataLog: KafkaPartitionLog,
    startOffset: bigint,
    endOffset: bigint,
  ): Promise<bigint> {
    let offset = startOffset;
    let bytes = 0n;
    while (offset < endOffset) {
      const fetched = await metadataLog.fetch(offset, this.options.maxBatchBytes, true, 0, endOffset);
      if (!fetched.records) {
        throw new KafkaProtocolError(`Kafka metadata log ended before offset ${endOffset}`);
      }
      const decoded = decodeRecordSetWithPosition(fetched.records, { includeControlRecords: true });
      if (decoded.nextOffset === null || decoded.nextOffset <= offset || decoded.nextOffset > endOffset) {
        throw new KafkaProtocolError('Kafka metadata log has an invalid offset sequence');
      }
      bytes += BigInt(fetched.records.byteLength);
      offset = decoded.nextOffset;
    }
    return bytes;
  }

    /** @internal */
  protected override metadataSnapshotPath(endOffset: bigint, epoch: number): string {
    return join(dirname(this.metadataLogPath()),
      `${endOffset.toString().padStart(20, '0')}-${String(epoch).padStart(10, '0')}.checkpoint`);
  }

    /** @internal */
  protected override async writeMetadataSnapshot(path: string, batches: Iterable<Uint8Array>): Promise<bigint> {
    const temporaryPath = `${path}.${process.pid}.${randomBytes(8).toString('hex')}.tmp`;
    let file: FileHandle | undefined;
    let position = 0;
    try {
      file = await open(temporaryPath, 'wx');
      for (const batch of batches) {
        if (batch.byteLength === 0 || !Number.isSafeInteger(position + batch.byteLength)) {
          throw new KafkaProtocolError('Kafka metadata snapshot contains an invalid batch size');
        }
        let bytesWritten = 0;
        while (bytesWritten < batch.byteLength) {
          const result = await file.write(
            batch,
            bytesWritten,
            batch.byteLength - bytesWritten,
            position + bytesWritten,
          );
          if (result.bytesWritten <= 0) {
            throw new KafkaProtocolError('Kafka metadata snapshot batch could not be written completely');
          }
          bytesWritten += result.bytesWritten;
        }
        position += batch.byteLength;
      }
      await file.sync();
      await file.close();
      file = undefined;
      await rename(temporaryPath, path);
      const directory = await open(dirname(path), 'r');
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
      return BigInt(position);
    } catch (cause) {
      await file?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      throw new KafkaProtocolError('Kafka metadata snapshot could not be written', { cause });
    }
  }

    /** @internal */
  protected override async removeSupersededMetadataSnapshots(endOffset: bigint, keepPath: string): Promise<void> {
    const directory = dirname(this.metadataLogPath());
    const names = await readdir(directory);
    const removals = names.flatMap((name) => {
      const match = /^(\d{20})-(\d{10})\.checkpoint$/.exec(name);
      if (!match || join(directory, name) === keepPath || match[1] === '00000000000000000000' ||
        BigInt(match[1] as string) >= endOffset) {
        return [];
      }
      return [unlink(join(directory, name)).catch(() => undefined)];
    });
    await Promise.all(removals);
  }

    /** @internal */
  protected override async removeMetadataSnapshotsAfter(endOffset: bigint): Promise<void> {
    const directory = dirname(this.metadataLogPath());
    const names = await readdir(directory);
    const removals = names.flatMap((name) => {
      const match = /^(\d{20})-(\d{10})\.checkpoint$/.exec(name);
      if (!match || BigInt(match[1] as string) <= endOffset) {
        return [];
      }
      return [unlink(join(directory, name)).catch(() => undefined)];
    });
    await Promise.all(removals);
    if (this.metadataSnapshotValue && this.metadataSnapshotValue.endOffset > endOffset) {
      this.metadataSnapshotValue = undefined;
    }
  }

    /** @internal */
  protected override async replayMetadataLogFrom(
    offset: bigint,
    metadataLog = this.metadataLog,
  ): Promise<void> {
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    const logEndOffset = metadataLog.logEndOffset;
    while (offset < logEndOffset) {
      const fetched = await metadataLog.fetch(offset, this.options.maxBatchBytes);
      if (!fetched.records) {
        throw new KafkaProtocolError(`Kafka metadata log ended before offset ${logEndOffset}`);
      }
      const decoded = decodeRecordSetWithPosition(fetched.records, { includeControlRecords: true });
      if (decoded.nextOffset === null || decoded.nextOffset <= offset || decoded.nextOffset > logEndOffset) {
        throw new KafkaProtocolError('Kafka metadata log has an invalid offset sequence');
      }
      const touchedTopics = new Set<string>();
      for (const record of decoded.records) {
        this.replayMetadataRecord(record, touchedTopics);
      }
      for (const name of touchedTopics) {
        this.topicMetadataEndOffsets.set(name, decoded.nextOffset);
      }
      offset = decoded.nextOffset;
    }
  }

  /** @internal */
  private replayMetadataRecord(record: KafkaDecodedRecord, touchedTopics: Set<string>): void {
    if (record.isControlBatch) {
      const controlRecordType = readKafkaControlRecordType(record.key);
      if (controlRecordType === kafkaVotersControlRecordType) {
        this.applyControllerVoterSet(decodeKafkaVotersRecord(record.value), record.offset);
      }
      return;
    }
    if (record.key !== null || record.value === null) {
      throw new KafkaProtocolError('Kafka metadata log records must have a null key and a non-null value');
    }
    const metadataRecord = decodeKafkaMetadataRecord(record.value);
    const name = this.metadataRecordTopicName(metadataRecord);
    const fileDeleteDelayMs = metadataRecord.type === 'remove-topic' && name !== undefined
      ? this.topicLogRuntimeConfig(name, this.topicConfigs.get(name)).fileDeleteDelayMs
      : undefined;
    this.applyMetadataRecord(metadataRecord, record.offset + 1n);
    if (metadataRecord.type === 'remove-topic') {
      if (name === undefined) {
        throw new KafkaProtocolError(`Kafka metadata log removes an unknown topic ID ${metadataRecord.topicId}`);
      }
      this.pendingTopicDeletes.set(metadataRecord.topicId, {
        name,
        offset: record.offset + 1n,
        fileDeleteDelayMs: fileDeleteDelayMs ?? defaultLogSegmentDeleteDelayMs,
      });
    }
    if (name !== undefined && metadataRecord.type !== 'remove-topic') {
      touchedTopics.add(name);
    }
  }

  /** @internal */
  private metadataRecordTopicName(record: KafkaMetadataRecord): string | undefined {
    switch (record.type) {
      case 'topic':
        return record.name;
      case 'topic-config':
        return record.topicName;
      case 'client-metrics-config':
      case 'producer-ids':
      case 'user-scram-credential':
      case 'remove-user-scram-credential':
      case 'access-control-entry':
      case 'remove-access-control-entry':
      case 'client-quota':
      case 'delegation-token':
      case 'remove-delegation-token':
      case 'feature-level':
      case 'broker-registration':
      case 'broker-registration-change':
      case 'unregister-broker':
      case 'controller-registration':
      case 'unregister-controller':
      case 'remote-log-segment':
      case 'remote-log-segment-update':
        return undefined;
      case 'partition':
      case 'partition-change':
      case 'remove-topic':
        return this.topicNamesById.get(record.topicId);
    }
  }
}
