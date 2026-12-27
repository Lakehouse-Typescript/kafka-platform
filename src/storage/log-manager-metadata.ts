import { debuglog } from 'node:util';
import { type FileHandle, KafkaBrokerError, type KafkaBrokerRegistrationChangeRecord, type KafkaBrokerRegistrationRecord, type KafkaControllerRegistrationRecord, type KafkaFeatureLevelRecord, KafkaMetadataCommitTimeoutError, type KafkaMetadataRecord, type KafkaMetadataSnapshotChunkReader, type KafkaPartitionRecord, KafkaProtocolError, type KafkaUnregisterControllerRecord, decodeKafkaMetadataSnapshotFile, dirname, maxProducerId, open, producerIdBlockSize, randomBytes, rename, staleBrokerEpoch, unlink } from './log-manager-internal.js';
import { KafkaLogManagerDirectory } from './log-manager-directory.js';

const producerIdDebug = debuglog('kafka:producer-id');

function brokerPartitionUnregistrationChange(
  partition: KafkaPartitionRecord,
  brokerId: number,
  activeBrokerIds: ReadonlySet<number>,
  elrEnabled: boolean,
): KafkaMetadataRecord | undefined {
  const currentElr = partition.eligibleLeaderReplicas ?? [];
  const currentLastKnownElr = partition.lastKnownElr ?? [];
  if (!partition.isr.includes(brokerId) && !currentElr.includes(brokerId)) {
    return undefined;
  }
  let nextIsr = partition.isr.filter((replica) => replica !== brokerId);
  let nextElr: readonly number[];
  let nextLastKnownElr: readonly number[];
  if (!elrEnabled || nextIsr.length >= 1) {
    nextElr = [];
    nextLastKnownElr = [];
  } else {
    const elrCandidates = new Set([...currentElr, ...partition.isr]);
    nextElr = [...elrCandidates].filter((replica) => replica !== brokerId && !nextIsr.includes(replica));
    const lastKnownCandidates = new Set([...elrCandidates, ...currentLastKnownElr]);
    nextLastKnownElr = [...lastKnownCandidates].filter((replica) =>
      replica !== brokerId && !nextIsr.includes(replica) && !nextElr.includes(replica));
  }
  const isValidLeader = (replica: number): boolean => activeBrokerIds.has(replica) &&
    (nextIsr.includes(replica) || (nextIsr.length === 0 && nextElr.includes(replica)));
  let nextLeader = partition.leader;
  const candidateLeader = isValidLeader(partition.leader)
    ? partition.leader
    : partition.replicas.find(isValidLeader) ?? -1;
  if (candidateLeader !== partition.leader) {
    nextLeader = candidateLeader;
    if (candidateLeader >= 0 && nextIsr.length === 0 && nextElr.includes(candidateLeader)) {
      nextIsr = [candidateLeader];
      nextElr = nextElr.filter((replica) => replica !== candidateLeader);
    }
  }
  if (nextLeader === -1 && partition.leader >= 0 && currentLastKnownElr.length === 0 && elrEnabled) {
    nextLastKnownElr = [partition.leader];
  } else if (nextLeader >= 0 && currentLastKnownElr.length > 0) {
    nextLastKnownElr = [];
  }
  const isrChanged = numberListsDiffer(nextIsr, partition.isr);
  const elrChanged = numberListsDiffer(nextElr, currentElr);
  const lastKnownElrChanged = numberListsDiffer(nextLastKnownElr, currentLastKnownElr);
  return {
    type: 'partition-change',
    topicId: partition.topicId,
    partitionId: partition.partitionId,
    isr: isrChanged ? nextIsr : null,
    leader: nextLeader === partition.leader ? -2 : nextLeader,
    ...(elrChanged ? { eligibleLeaderReplicas: nextElr } : {}),
    ...(lastKnownElrChanged ? { lastKnownElr: nextLastKnownElr } : {}),
  };
}

function numberListsDiffer(left: readonly number[], right: readonly number[]): boolean {
  return left.length !== right.length || left.some((value, index) => value !== right[index]);
}

export abstract class KafkaLogManagerMetadata extends KafkaLogManagerDirectory {
  override get metadataLogEndOffset(): bigint {
    return this.metadataLog?.logEndOffset ?? 0n;
  }

  override get metadataLogLastFetchedEpoch(): number {
    return this.metadataLog?.lastFetchedEpoch ?? 0;
  }

  override get metadataLogStartOffset(): bigint {
    return this.metadataLog?.logStartOffset ?? 0n;
  }

  override get metadataLogHighWatermark(): bigint {
    return this.metadataLogHighWatermarkValue;
  }

  override get latestMetadataSnapshot(): {
    readonly endOffset: bigint;
    readonly epoch: number;
    readonly sizeBytes: bigint;
    readonly path: string;
  } | undefined {
    const snapshot = this.metadataSnapshotValue;
    if (!snapshot) {
      return undefined;
    }
    return {
      endOffset: snapshot.endOffset,
      epoch: snapshot.epoch,
      sizeBytes: snapshot.sizeBytes,
      path: snapshot.path,
    };
  }

  override async readMetadataSnapshotChunk(
    snapshotId: { readonly endOffset: bigint; readonly epoch: number },
    position: bigint,
    maxBytes: number,
  ): Promise<{ readonly size: bigint; readonly position: bigint; readonly records: Uint8Array } | undefined> {
    this.assertOpen();
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 0) {
      throw new KafkaProtocolError('Kafka metadata snapshot maxBytes must be a non-negative INT32');
    }
    const snapshot = this.metadataSnapshotValue;
    if (!snapshot || snapshot.endOffset !== snapshotId.endOffset || snapshot.epoch !== snapshotId.epoch ||
      position < 0n || position >= snapshot.sizeBytes || position > BigInt(Number.MAX_SAFE_INTEGER)) {
      return undefined;
    }
    const remainingBytes = snapshot.sizeBytes - position;
    const length = remainingBytes > BigInt(maxBytes) ? maxBytes : Number(remainingBytes);
    const buffer = Buffer.alloc(length);
    let file: FileHandle | undefined;
    try {
      file = await open(snapshot.path, 'r');
      const result = await file.read(buffer, 0, length, Number(position));
      if (result.bytesRead !== length) {
        throw new KafkaProtocolError('Kafka metadata snapshot ended before its recorded size');
      }
      return { size: snapshot.sizeBytes, position, records: buffer };
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return undefined;
      }
      throw cause;
    } finally {
      await file?.close();
    }
  }

  override installMetadataSnapshot(
    snapshotId: { readonly endOffset: bigint; readonly epoch: number },
    readChunk: KafkaMetadataSnapshotChunkReader,
    canInstall: () => boolean,
  ): Promise<void> {
    this.assertOpen();
    const operation = this.topicCreationTail.then(() =>
      this.installMetadataSnapshotInOrder(snapshotId, readChunk, canInstall));
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  /** @internal */
  private async installMetadataSnapshotInOrder(
    snapshotId: { readonly endOffset: bigint; readonly epoch: number },
    readChunk: KafkaMetadataSnapshotChunkReader,
    canInstall: () => boolean,
  ): Promise<void> {
    this.assertOpen();
    await this.metadataSnapshotTask?.catch(() => false);
    const metadataLog = this.metadataLog;
    if (!metadataLog || snapshotId.endOffset <= metadataLog.logEndOffset ||
      snapshotId.endOffset < this.metadataLogHighWatermarkValue ||
      snapshotId.endOffset > 0x7fff_ffff_ffff_ffffn ||
      !Number.isSafeInteger(snapshotId.epoch) || snapshotId.epoch < 0 || snapshotId.epoch > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka metadata snapshot ID cannot replace this metadata log');
    }
    if (!canInstall()) {
      return;
    }
    const finalPath = this.metadataSnapshotPath(snapshotId.endOffset, snapshotId.epoch);
    const downloadPath = `${finalPath}.${process.pid}.${randomBytes(8).toString('hex')}.download.tmp`;
    let downloadInstalled = false;
    try {
      const downloaded = await this.downloadMetadataSnapshot(downloadPath, snapshotId.epoch, readChunk, canInstall);
      if (!downloaded) {
        return;
      }
      await rename(downloadPath, finalPath);
      downloadInstalled = true;
      await this.syncSnapshotDirectory(finalPath);
      if (!canInstall()) {
        return;
      }
      this.metadataLog = await metadataLog.installSnapshotBase(snapshotId.endOffset, snapshotId.epoch);
      this.metadataSnapshotValue = {
        endOffset: snapshotId.endOffset,
        epoch: snapshotId.epoch,
        lastContainedLogTimestamp: downloaded.snapshot.lastContainedLogTimestamp,
        path: finalPath,
        sizeBytes: downloaded.sizeBytes,
        bytesAtCreation: 0n,
      };
      this.metadataSnapshotCheckStartedAt = BigInt(Date.now());
      this.resetMetadataLogHighWatermark(snapshotId.endOffset);
      await this.rebuildMetadataState();
      this.notifyRecordsAppended();
    } finally {
      if (!downloadInstalled) {
        await unlink(downloadPath).catch(() => undefined);
      }
    }
  }

  /** @internal */
  private async downloadMetadataSnapshot(
    downloadPath: string,
    expectedEpoch: number,
    readChunk: KafkaMetadataSnapshotChunkReader,
    canInstall: () => boolean,
  ): Promise<Awaited<ReturnType<typeof decodeKafkaMetadataSnapshotFile>> | undefined> {
    const downloadFile = await open(downloadPath, 'wx', 0o600);
    let snapshotSize: bigint | undefined;
    try {
      const maxChunkBytes = Math.min(8 * 1024 * 1024, this.options.maxBatchBytes);
      const finalPosition = await this.writeMetadataSnapshotChunks(downloadFile, readChunk, maxChunkBytes);
      snapshotSize = finalPosition.size;
      if (snapshotSize === undefined || finalPosition.position !== snapshotSize || !canInstall()) {
        return undefined;
      }
      await downloadFile.sync();
    } finally {
      await downloadFile.close();
    }
    const decoded = await decodeKafkaMetadataSnapshotFile(downloadPath);
    if (decoded.sizeBytes !== snapshotSize) {
      throw new KafkaProtocolError('Kafka metadata snapshot file size changed during validation');
    }
    if (decoded.snapshot.leaderEpoch !== expectedEpoch) {
      throw new KafkaProtocolError('Kafka metadata snapshot batches do not match the requested snapshot epoch');
    }
    if (decoded.snapshot.lastContainedLogTimestamp > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new KafkaProtocolError('Kafka metadata snapshot timestamp exceeds the supported safe integer range');
    }
    return decoded;
  }

  /** @internal */
  private async writeMetadataSnapshotChunks(
    file: FileHandle,
    readChunk: KafkaMetadataSnapshotChunkReader,
    maxChunkBytes: number,
  ): Promise<{ readonly size: bigint | undefined; readonly position: bigint }> {
    let snapshotSize: bigint | undefined;
    let position = 0n;
    while (snapshotSize === undefined || position < snapshotSize) {
      const chunk = await readChunk(position, maxChunkBytes);
      if (snapshotSize === undefined) {
        snapshotSize = chunk.size;
        if (snapshotSize < 1n || snapshotSize > BigInt(Number.MAX_SAFE_INTEGER)) {
          throw new KafkaProtocolError('Kafka metadata snapshot exceeds the supported file size');
        }
      }
      const records = chunk.records;
      if (chunk.size !== snapshotSize || chunk.position !== position || records === null ||
        records.byteLength === 0 || records.byteLength > maxChunkBytes ||
        BigInt(records.byteLength) > snapshotSize - position || position > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new KafkaProtocolError('Kafka metadata snapshot contains an invalid chunk sequence');
      }
      await this.writeMetadataSnapshotChunk(file, records, position);
      position += BigInt(records.byteLength);
    }
    return { size: snapshotSize, position };
  }

  /** @internal */
  private async writeMetadataSnapshotChunk(file: FileHandle, records: Uint8Array, position: bigint): Promise<void> {
    let bytesWritten = 0;
    while (bytesWritten < records.byteLength) {
      const result = await file.write(
        records,
        bytesWritten,
        records.byteLength - bytesWritten,
        Number(position) + bytesWritten,
      );
      if (result.bytesWritten <= 0) {
        throw new KafkaProtocolError('Kafka metadata snapshot chunk could not be written completely');
      }
      bytesWritten += result.bytesWritten;
    }
  }

  /** @internal */
  private async syncSnapshotDirectory(finalPath: string): Promise<void> {
    const directory = await open(dirname(finalPath), 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  }

  override maybeCreateMetadataSnapshot(): Promise<boolean> {
    if (this.metadataSnapshotTask) {
      return this.metadataSnapshotTask;
    }
    const task = this.topicCreationTail.then(() => this.createMetadataSnapshotIfNeeded());
    this.metadataSnapshotTask = task;
    this.topicCreationTail = task.then(() => undefined, () => undefined);
    void task.then(() => {
      if (this.metadataSnapshotTask === task) {
        this.metadataSnapshotTask = undefined;
      }
    }, () => {
      if (this.metadataSnapshotTask === task) {
        this.metadataSnapshotTask = undefined;
      }
    });
    return task;
  }

  override appendBrokerRegistrationRecord(
    record: KafkaBrokerRegistrationRecord,
    timeoutMs = 30_000,
    assignBrokerEpoch = false,
  ): Promise<{ readonly brokerEpoch: bigint; readonly endOffset: bigint }> {
    return this.appendBrokerMetadataRecord(record, timeoutMs, assignBrokerEpoch);
  }

  override appendBrokerRegistrationChangeRecord(
    record: KafkaBrokerRegistrationChangeRecord,
    timeoutMs = 30_000,
  ): Promise<bigint> {
    return this.appendBrokerMetadataRecord(record, timeoutMs, false).then(({ endOffset }) => endOffset);
  }

  override unregisterBroker(
    brokerId: number,
    timeoutMs = 30_000,
  ): Promise<'unregistered' | 'not-registered' | 'timeout'> {
    this.assertOpen();
    if (!Number.isSafeInteger(brokerId) || brokerId < 0 || brokerId > 0x7fff_ffff ||
      !Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka broker unregistration has an invalid broker ID or timeout');
    }
    const operation = this.topicCreationTail.then(() => this.unregisterBrokerInOrder(brokerId, timeoutMs));
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  /** @internal */
  private async unregisterBrokerInOrder(
    brokerId: number,
    timeoutMs: number,
  ): Promise<'unregistered' | 'not-registered' | 'timeout'> {
    this.assertOpen();
    const registration = this.brokerRegistrationState.get(brokerId);
    if (!registration) {
      return this.getBrokerRegistration(brokerId) ? 'timeout' : 'not-registered';
    }
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    const activeBrokerIds = new Set([...this.brokerRegistrationState.values()]
      .filter(({ fenced, inControlledShutdown }) => !fenced && !inControlledShutdown)
      .map(({ brokerId: activeBrokerId }) => activeBrokerId));
    activeBrokerIds.delete(brokerId);
    const elrEnabled = this.getFeatureLevel('eligible.leader.replicas.version') > 0;
    const records: KafkaMetadataRecord[] = [];
    const changedTopics = new Set<string>();
    for (const [topicName, partitions] of this.partitionMetadata) {
      for (const partition of partitions.values()) {
        const change = brokerPartitionUnregistrationChange(partition, brokerId, activeBrokerIds, elrEnabled);
        if (change) {
          records.push(change);
          changedTopics.add(topicName);
        }
      }
    }
      records.push({ type: 'unregister-broker', brokerId, brokerEpoch: registration.brokerEpoch });
      const previousEndOffset = metadataLog.logEndOffset;
      await this.appendMetadataRecords(records);
      const endOffset = metadataLog.logEndOffset;
      records.forEach((record, index) => this.applyMetadataRecord(record, previousEndOffset + BigInt(index + 1)));
      for (const topicName of changedTopics) {
        this.topicMetadataEndOffsets.set(topicName, endOffset);
      }
      this.notifyRecordsAppended();
      if (!await this.waitForMetadataHighWatermark(endOffset, timeoutMs)) {
        this.scheduleTopicReconciliationAtCommit(endOffset);
        return 'timeout';
      }
      await this.openLocalTopicPartitions();
      this.notifyRecordsAppended();
      return 'unregistered';
  }

  override appendFeatureLevelRecords(records: readonly KafkaFeatureLevelRecord[], timeoutMs: number): Promise<bigint> {
    this.assertOpen();
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff ||
      records.some((record) => record.type !== 'feature-level' || record.name.length === 0 ||
        record.featureLevel < 0 || record.featureLevel > 0x7fff)) {
      throw new KafkaProtocolError('Kafka feature update has invalid records or commit timeout');
    }
    if (records.length === 0) {
      return Promise.resolve(this.metadataLogEndOffset);
    }
    const operation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      const firstOffset = this.metadataLogEndOffset;
      await this.appendMetadataRecords(records);
      records.forEach((record, index) => this.applyMetadataRecord(record, firstOffset + BigInt(index + 1)));
      return this.metadataLogEndOffset;
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation.then(async (endOffset) => {
      if (!await this.waitForMetadataHighWatermark(endOffset, timeoutMs)) {
        throw new KafkaMetadataCommitTimeoutError('__cluster_metadata');
      }
      return endOffset;
    });
  }

  override appendControllerRegistrationRecord(
    record: KafkaControllerRegistrationRecord,
    timeoutMs = 30_000,
  ): Promise<bigint> {
    this.assertOpen();
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff ||
      record.type !== 'controller-registration') {
      throw new KafkaProtocolError('Kafka controller registration has invalid records or commit timeout');
    }
    const operation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      const endOffset = this.metadataLogEndOffset + 1n;
      await this.appendMetadataRecords([record]);
      this.applyMetadataRecord(record, endOffset);
      this.notifyRecordsAppended();
      return this.metadataLogEndOffset;
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation.then(async (endOffset) => {
      if (!await this.waitForMetadataHighWatermark(endOffset, timeoutMs)) {
        throw new KafkaMetadataCommitTimeoutError('__cluster_metadata');
      }
      return endOffset;
    });
  }

  override unregisterController(
    controllerId: number,
    timeoutMs = 30_000,
  ): Promise<'unregistered' | 'not-registered' | 'timeout'> {
    this.assertOpen();
    if (!Number.isSafeInteger(controllerId) || controllerId < 0 || controllerId > 0x7fff_ffff ||
      !Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka controller unregistration has an invalid controller ID or timeout');
    }
    const operation = this.topicCreationTail.then(async (): Promise<'unregistered' | 'not-registered' | 'timeout'> => {
      this.assertOpen();
      if (!this.getControllerRegistration(controllerId)) {
        return 'not-registered';
      }
      const metadataLog = this.metadataLog;
      if (!metadataLog) {
        throw new KafkaProtocolError('Kafka metadata log is not open');
      }
      const record: KafkaUnregisterControllerRecord = { type: 'unregister-controller', controllerId };
      await this.appendMetadataRecords([record]);
      const endOffset = metadataLog.logEndOffset;
      this.applyMetadataRecord(record, endOffset);
      this.notifyRecordsAppended();
      if (!await this.waitForMetadataHighWatermark(endOffset, timeoutMs)) {
        return 'timeout';
      }
      this.notifyRecordsAppended();
      return 'unregistered';
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

    /** @internal */
  protected override appendBrokerMetadataRecord(
    record: KafkaBrokerRegistrationRecord | KafkaBrokerRegistrationChangeRecord,
    timeoutMs: number,
    assignBrokerEpoch: boolean,
  ): Promise<{ readonly brokerEpoch: bigint; readonly endOffset: bigint }> {
    this.assertOpen();
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka broker registration commit timeout must be a non-negative INT32');
    }
    const deadlineMs = Date.now() + timeoutMs;
    const epoch = this.leaderEpochValue;
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      this.assertMetadataLeader(epoch);
      if (record.type === 'broker-registration-change' &&
        this.getAppliedBrokerRegistration(record.brokerId)?.brokerEpoch !== record.brokerEpoch) {
        throw new KafkaProtocolError('Kafka metadata log cannot change a missing or stale broker registration');
      }
      const appendedRecord: KafkaBrokerRegistrationRecord | KafkaBrokerRegistrationChangeRecord =
        record.type === 'broker-registration' && assignBrokerEpoch
          ? { ...record, brokerEpoch: this.metadataLogEndOffset }
          : record;
      await this.appendMetadataRecords([appendedRecord]);
      const endOffset = this.metadataLogEndOffset;
      this.applyMetadataRecord(appendedRecord, endOffset);
      return {
        brokerEpoch: appendedRecord.brokerEpoch,
        endOffset,
      };
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (result) => {
      if (!await this.waitForMetadataHighWatermark(result.endOffset, Math.max(0, deadlineMs - Date.now()))) {
        throw new KafkaMetadataCommitTimeoutError('__cluster_metadata');
      }
      return result;
    });
  }

  override allocateProducerIdBlock(brokerId: number, brokerEpoch: bigint): Promise<{
    readonly producerIdStart: bigint;
    readonly producerIdLen: number;
  }> {
    this.assertOpen();
    const operation = this.producerIdAllocationTail.then(async () => {
      this.assertOpen();
      if (!this.getConfiguredBrokerIds().includes(brokerId)) {
        throw new KafkaProtocolError(`Kafka broker ID ${brokerId} is not in the configured broker set`);
      }
      if (!Number.isSafeInteger(brokerId) || brokerId < 0 || brokerEpoch < -1n || brokerEpoch > maxProducerId) {
        throw new KafkaProtocolError('Kafka producer ID range request has an invalid broker identity');
      }
      const registration = this.getBrokerRegistration(brokerId);
      if (!registration || registration.brokerEpoch !== brokerEpoch) {
        throw new KafkaBrokerError(
          staleBrokerEpoch,
          `Kafka producer ID range request used a stale epoch for broker ${brokerId}`,
        );
      }
      const start = this.nextProducerIdValue;
      producerIdDebug('Allocating producer ID range of %d IDs for broker %d from %s', producerIdBlockSize, brokerId, start);
      if (start > maxProducerId - BigInt(producerIdBlockSize)) {
        throw new KafkaProtocolError('Kafka producer ID space is exhausted');
      }
      const nextProducerId = start + BigInt(producerIdBlockSize);
      const record: KafkaMetadataRecord = {
        type: 'producer-ids',
        brokerId,
        brokerEpoch,
        nextProducerId,
      };
      const preparation = this.topicCreationTail.then(async () => {
        this.assertOpen();
        const appliedRegistration = this.getAppliedBrokerRegistration(brokerId);
        if (!appliedRegistration || appliedRegistration.brokerEpoch !== brokerEpoch) {
          throw new KafkaBrokerError(
            staleBrokerEpoch,
            `Kafka producer ID range request used a stale epoch for broker ${brokerId}`,
          );
        }
        await this.appendMetadataRecords([record]);
        this.applyMetadataRecord(record);
        this.notifyRecordsAppended();
        producerIdDebug('Appended producer ID range ending at %s in the metadata log for broker %d', nextProducerId, brokerId);
        return this.metadataLogEndOffset;
      });
      this.topicCreationTail = preparation.then(() => undefined, () => undefined);
      const endOffset = await preparation;
      if (!await this.waitForMetadataHighWatermark(endOffset, 30_000)) {
        producerIdDebug(
          'Producer ID range for broker %d at metadata offset %s did not commit before timeout; high watermark is %s',
          brokerId,
          endOffset,
          this.metadataLogHighWatermarkValue,
        );
        throw new KafkaMetadataCommitTimeoutError('__cluster_metadata');
      }
      producerIdDebug('Producer ID range %s..%s committed for broker %d', start, nextProducerId - 1n, brokerId);
      return { producerIdStart: start, producerIdLen: producerIdBlockSize };
    });
    this.producerIdAllocationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }
}
