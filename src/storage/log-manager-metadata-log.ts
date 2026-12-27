import { type KafkaBootstrapVoter, type KafkaFetchedBatches, KafkaMetadataCommitTimeoutError, type KafkaPartitionChangeRecord, type KafkaPartitionChangeRequest, type KafkaPartitionChangeResult, type KafkaPartitionLog, type KafkaPartitionRecord, KafkaProtocolError, type KafkaTopicCreationResult, type KafkaTopicPartitionExpansionResult, encodeKafkaControlRecordKey, encodeKafkaLeaderChangeControlRecord, encodeKafkaVotersRecord, encodeRecordBatch, dirname, join, kafkaVotersControlRecordType, syncDirectory, validateKafkaBootstrapVoters, validateTopicName } from './log-manager-internal.js';
import { KafkaLogManagerMetadata } from './log-manager-metadata.js';
import { moveToDelayedDeletion, scheduleDelayedDeletion } from './delayed-file-deletion.js';
import { inspectTopicDirectory } from './topic-directory-id.js';
import { emitKafkaLog } from '../observability.js';

interface PreparedPartitionChange {
  readonly resultIndex: number;
  readonly topicName: string;
  readonly request: KafkaPartitionChangeRequest;
  readonly change: KafkaPartitionChangeRecord;
}

function hasPartitionChange(request: KafkaPartitionChangeRequest): boolean {
  return request.isr !== undefined || request.leader !== undefined || request.replicas !== undefined ||
    request.addingReplicas !== undefined || request.removingReplicas !== undefined ||
    request.directories !== undefined || request.leaderRecoveryState !== undefined;
}

function hasValidReplicaSets(
  request: KafkaPartitionChangeRequest,
  current: KafkaPartitionRecord,
): boolean {
  const replicas = request.replicas ?? current.replicas;
  const directories = request.directories ?? current.directories;
  const isr = request.isr ?? current.isr;
  const addingReplicas = request.addingReplicas ?? current.addingReplicas;
  const removingReplicas = request.removingReplicas ?? current.removingReplicas;
  return new Set(replicas).size === replicas.length && replicas.length > 0 &&
    replicas.every((replica) => Number.isSafeInteger(replica) && replica >= 0) &&
    (directories.length === 0 || directories.length === replicas.length) &&
    new Set(isr).size === isr.length && isr.length <= replicas.length &&
    isr.every((replica) => replicas.includes(replica)) &&
    new Set(addingReplicas).size === addingReplicas.length &&
    addingReplicas.every((replica) => replicas.includes(replica)) &&
    new Set(removingReplicas).size === removingReplicas.length &&
    removingReplicas.every((replica) => replicas.includes(replica)) &&
    addingReplicas.every((replica) => !removingReplicas.includes(replica));
}

function createPartitionChangeRecord(
  request: KafkaPartitionChangeRequest,
  current: KafkaPartitionRecord,
  topicName: string,
): KafkaPartitionChangeRecord {
  const nextIsr = request.isr ?? current.isr;
  const nextLeader = request.leader ?? current.leader;
  if (!hasPartitionChange(request) || !hasValidReplicaSets(request, current) ||
    (nextLeader !== -1 && !nextIsr.includes(nextLeader)) || nextLeader < -1 ||
    current.partitionEpoch === 0x7fff_ffff ||
    (request.leader !== undefined && current.leaderEpoch === 0x7fff_ffff) ||
    (request.leaderRecoveryState !== undefined && request.leaderRecoveryState !== 0 &&
      request.leaderRecoveryState !== 1)) {
    throw new KafkaProtocolError(`Kafka partition change request is invalid for ${topicName}-${request.partitionId}`);
  }
  return {
    type: 'partition-change',
    partitionId: request.partitionId,
    topicId: request.topicId,
    isr: request.isr ?? null,
    leader: request.leader ?? -2,
    ...(request.replicas === undefined ? {} : { replicas: request.replicas }),
    ...(request.directories === undefined ? {} : { directories: request.directories }),
    ...(request.removingReplicas === undefined ? {} : { removingReplicas: request.removingReplicas }),
    ...(request.addingReplicas === undefined ? {} : { addingReplicas: request.addingReplicas }),
    ...(request.leaderRecoveryState === undefined ? {} : { leaderRecoveryState: request.leaderRecoveryState }),
  };
}

function completePartitionChangeResults(
  results: readonly (KafkaPartitionChangeResult | undefined)[],
): readonly KafkaPartitionChangeResult[] {
  return results.map((result, index) => {
    if (!result) {
      throw new KafkaProtocolError(`Kafka partition change ${index} did not return a result`);
    }
    return result;
  });
}

export abstract class KafkaLogManagerMetadataLog extends KafkaLogManagerMetadata {
  private topicDeleteCleanupRetry: ReturnType<typeof setTimeout> | undefined;

  override get maxBatchBytes(): number {
    return this.options.maxBatchBytes;
  }

  override fetchMetadataLog(
    offset: bigint,
    maxBytes: number,
    maxFirstBatchBytes = Number.MAX_SAFE_INTEGER,
  ): Promise<KafkaFetchedBatches> {
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      return Promise.reject(new KafkaProtocolError('Kafka metadata log is not open'));
    }
    return metadataLog.fetch(offset, maxBytes, true, 0, undefined, maxFirstBatchBytes);
  }

  override async appendMetadataLogAsFollower(
    recordSet: Uint8Array, leaderEpoch: number, isCurrent?: () => boolean,
  ): Promise<bigint> {
    await this.topicCreationTail;
    if (isCurrent && !isCurrent()) {
      return this.metadataLogEndOffset;
    }
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    const previousEndOffset = metadataLog.logEndOffset;
    await metadataLog.appendAsFollower(recordSet, leaderEpoch);
    await this.replayMetadataLogFrom(previousEndOffset);
    await this.openLocalTopicPartitions();
    if (metadataLog.logEndOffset !== previousEndOffset) {
      this.notifyRecordsAppended();
    }
    return metadataLog.logEndOffset;
  }

  override appendControllerVoterSet(voters: readonly KafkaBootstrapVoter[]): Promise<bigint> {
    this.assertOpen();
    const nextVoters = voters.map((voter) => ({
      ...voter,
      endpoints: voter.endpoints.map((endpoint) => ({ ...endpoint })),
    }));
    validateKafkaBootstrapVoters(nextVoters);
    this.validateControllerVoterDirectories(nextVoters);
    const epoch = this.leaderEpochValue;
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      this.assertMetadataLeader(epoch);
      const metadataLog = this.metadataLog;
      if (!metadataLog) {
        throw new KafkaProtocolError('Kafka metadata log is not open');
      }
      const recordOffset = metadataLog.logEndOffset;
      const batch = encodeRecordBatch([{
        key: encodeKafkaControlRecordKey(kafkaVotersControlRecordType),
        value: encodeKafkaVotersRecord(nextVoters),
      }], this.options.maxBatchBytes, {
        partitionLeaderEpoch: this.leaderEpochValue,
        isControlBatch: true,
      });
      await metadataLog.appendInternalControlBatch(batch, this.leaderEpochValue);
      this.applyControllerVoterSet(nextVoters, recordOffset);
      if (this.isLocalSingleVoter(nextVoters)) {
        this.setMetadataLogHighWatermark(metadataLog.logEndOffset);
      } else {
        this.notifyRecordsAppended();
      }
      return metadataLog.logEndOffset;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation;
  }

  override commitPartitionChange(request: KafkaPartitionChangeRequest & { readonly timeoutMs?: number }): Promise<KafkaPartitionChangeResult> {
    const options = request.timeoutMs === undefined ? {} : { timeoutMs: request.timeoutMs };
    return this.commitPartitionChanges([request], options).then((results) => {
      const result = results[0];
      if (!result) {
        throw new KafkaProtocolError('Kafka partition change did not return a result');
      }
      return result;
    });
  }

  override commitPartitionChanges(
    requests: readonly KafkaPartitionChangeRequest[],
    options: { readonly timeoutMs?: number } = {},
  ): Promise<readonly KafkaPartitionChangeResult[]> {
    this.assertOpen();
    const timeoutMs = options.timeoutMs ?? 5_000;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka partition change timeout must be a non-negative INT32');
    }
    // Pending ISR updates share the metadata queue during a quorum outage.
    const deadlineMs = Date.now() + timeoutMs;
    const epoch = this.leaderEpochValue;
    const operation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      if (!this.metadataLeader || this.leaderEpochValue !== epoch) {
        return requests.map(({ topicId, partitionId }): KafkaPartitionChangeResult => {
          const record = this.getPartitionRecord(topicId, partitionId);
          return record ? { status: 'stale', record } : { status: 'missing' };
        });
      }
      return this.commitPartitionChangesInOrder(requests, deadlineMs);
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  /** @internal */
  private async commitPartitionChangesInOrder(
    requests: readonly KafkaPartitionChangeRequest[],
    deadlineMs: number,
  ): Promise<readonly KafkaPartitionChangeResult[]> {
    const { results, changes } = this.preparePartitionChanges(requests);
    if (changes.length === 0) {
      return completePartitionChangeResults(results);
    }
    const reconcileLocalPartitions = changes.some(({ request }) =>
      request.replicas !== undefined || request.directories !== undefined);
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    await this.appendMetadataRecords(changes.map(({ change }) => change));
    const changeEndOffset = metadataLog.logEndOffset;
    for (const { topicName, change } of changes) {
      this.applyMetadataRecord(change);
      this.topicMetadataEndOffsets.set(topicName, changeEndOffset);
    }
    this.notifyRecordsAppended();
    if (!await this.waitForMetadataHighWatermark(changeEndOffset, Math.max(0, deadlineMs - Date.now()))) {
      if (reconcileLocalPartitions) {
        this.scheduleTopicReconciliationAtCommit(changeEndOffset);
      }
      for (const { resultIndex, topicName, request } of changes) {
        const record = this.partitionMetadata.get(topicName)?.get(request.partitionId);
        results[resultIndex] = record ? { status: 'timeout', record } : { status: 'missing' };
      }
      return completePartitionChangeResults(results);
    }
    if (reconcileLocalPartitions) {
      await this.openLocalTopicPartitions();
    }
    this.notifyRecordsAppended();
    for (const { resultIndex, topicName, request } of changes) {
      const updated = this.partitionMetadata.get(topicName)?.get(request.partitionId);
      if (!updated) {
        throw new KafkaProtocolError(`Kafka partition change did not update ${topicName}-${request.partitionId}`);
      }
      results[resultIndex] = { status: 'updated', record: updated };
    }
    return completePartitionChangeResults(results);
  }

  /** @internal */
  private preparePartitionChanges(requests: readonly KafkaPartitionChangeRequest[]): {
    readonly results: Array<KafkaPartitionChangeResult | undefined>;
    readonly changes: PreparedPartitionChange[];
  } {
    const results: Array<KafkaPartitionChangeResult | undefined> = Array(requests.length);
    const changes: PreparedPartitionChange[] = [];
    const seenPartitions = new Set<string>();
    for (const [resultIndex, request] of requests.entries()) {
      const change = this.preparePartitionChange(request, resultIndex, seenPartitions, results);
      if (change) {
        changes.push(change);
      }
    }
    return { results, changes };
  }

  /** @internal */
  private preparePartitionChange(
    request: KafkaPartitionChangeRequest,
    resultIndex: number,
    seenPartitions: Set<string>,
    results: Array<KafkaPartitionChangeResult | undefined>,
  ): PreparedPartitionChange | undefined {
    if (!request) {
      throw new KafkaProtocolError('Kafka partition change request is missing');
    }
    const key = `${request.topicId}:${request.partitionId}`;
    if (seenPartitions.has(key)) {
      throw new KafkaProtocolError(`Kafka partition change request contains duplicate partition ${key}`);
    }
    seenPartitions.add(key);
    const name = this.topicNamesById.get(request.topicId);
    if (name === undefined || !this.isTopicMetadataCommitted(name)) {
      results[resultIndex] = { status: 'missing' };
      return undefined;
    }
    const current = this.partitionMetadata.get(name)?.get(request.partitionId);
    if (!current) {
      results[resultIndex] = { status: 'missing' };
      return undefined;
    }
    if (current.leaderEpoch !== request.expectedLeaderEpoch ||
      current.partitionEpoch !== request.expectedPartitionEpoch) {
      results[resultIndex] = { status: 'stale', record: current };
      return undefined;
    }
    return {
      resultIndex,
      topicName: name,
      request,
      change: createPartitionChangeRecord(request, current, name),
    };
  }

  override async appendLeaderChangeRecord(options: {
    readonly leaderId: number;
    readonly voters: readonly { readonly nodeId: number }[];
    readonly grantingVoters: readonly number[];
    readonly epoch: number;
  }): Promise<bigint> {
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    this.setLeaderEpoch(options.epoch);
    const controlRecord = encodeKafkaLeaderChangeControlRecord(options);
    const batch = encodeRecordBatch(
      [{ ...controlRecord, timestamp: Date.now() }],
      this.options.maxBatchBytes,
      { partitionLeaderEpoch: options.epoch, isControlBatch: true },
    );
    await metadataLog.appendInternalControlBatch(batch, options.epoch);
    if (this.isLocalSingleVoter(this.controllerVotersValue)) {
      this.setMetadataLogHighWatermark(metadataLog.logEndOffset);
    } else {
      this.notifyRecordsAppended();
    }
    return metadataLog.logEndOffset;
  }

  override async truncateMetadataLog(offset: bigint, isCurrent?: () => boolean): Promise<void> {
    await this.topicCreationTail;
    if (isCurrent && !isCurrent()) {
      return;
    }
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    if (offset < this.committedMetadataViewOffset) {
      throw new KafkaProtocolError('Kafka metadata log cannot truncate below its high watermark');
    }
    const previousEndOffset = metadataLog.logEndOffset;
    await metadataLog.truncateTo(offset);
    for (const pendingOffset of this.pendingTopicReconciliationOffsets) {
      if (pendingOffset > offset) {
        this.pendingTopicReconciliationOffsets.delete(pendingOffset);
      }
    }
    if (metadataLog.logEndOffset !== previousEndOffset) {
      await this.removeMetadataSnapshotsAfter(offset);
      await this.rebuildMetadataState();
    }
    if (metadataLog.logEndOffset !== previousEndOffset) {
      this.notifyRecordsAppended();
    }
  }

  override validateMetadataFetchOffsetAndEpoch(
    offset: bigint,
    epoch: number,
  ): { readonly epoch: number; readonly endOffset: bigint } | undefined {
    const metadataLog = this.metadataLog;
    if (!metadataLog) {
      throw new KafkaProtocolError('Kafka metadata log is not open');
    }
    return metadataLog.validateOffsetAndEpoch(offset, epoch);
  }

  override setLeaderEpoch(epoch: number, isLeader = true): void {
    if (!Number.isSafeInteger(epoch) || epoch < 0 || epoch > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka controller leader epoch must be a non-negative INT32');
    }
    this.leaderEpochValue = epoch;
    this.metadataLeader = isLeader;
  }

  override resetMetadataLogHighWatermark(offset: bigint): void {
    if (offset < 0n || offset > this.metadataLogEndOffset) {
      throw new KafkaProtocolError('Kafka metadata log high watermark must be within the log bounds');
    }
    this.metadataLogHighWatermarkValue = offset;
    this.topicMetadataRevisionValue += 1n;
    this.notifyRecordsAppended();
  }

  override setMetadataLogHighWatermark(offset: bigint): void {
    const previousTopicDefaults = this.topicDefaultConfigValuesSnapshot();
    if (offset < this.metadataLogHighWatermarkValue || offset > this.metadataLogEndOffset) {
      throw new KafkaProtocolError('Kafka metadata log high watermark must advance within the log bounds');
    }
    if (offset !== this.metadataLogHighWatermarkValue) {
      this.metadataLogHighWatermarkValue = offset;
      this.topicMetadataRevisionValue += 1n;
      if (offset > this.committedMetadataViewOffset) {
        this.committedMetadataViewOffset = offset;
        this.compactCommittedMetadataHistories();
      }
      this.reconcileCommittedTopicChanges(offset);
      this.notifyRecordsAppended();
      this.scheduleCommittedTopicDeleteCleanup();
    }
    const changedTopicConfigs = this.changedTopicDefaultConfigNames(
      previousTopicDefaults,
      this.topicDefaultConfigValuesSnapshot(),
    );
    if (changedTopicConfigs.size > 0) {
      void this.queueTopicDefaultRuntimeRefresh(changedTopicConfigs).catch(() => undefined);
    }
  }

  override async cleanupCommittedTopicDeletes(): Promise<void> {
    return this.queueCommittedTopicDeleteCleanup(true);
  }

  override reconcileLocalTopicPartitions(): Promise<void> {
    this.assertOpen();
    const operation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      await this.openLocalTopicPartitions();
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

    /** @internal */
  protected override queueCommittedTopicDeleteCleanup(reopenLocalTopics: boolean): Promise<void> {
    if (this.closed) {
      return Promise.resolve();
    }
    const cleanup = this.topicDeletionCleanupTail.then(async () => {
      if (!this.closed && await this.cleanupCommittedTopicDeletesInternal()) {
        if (!reopenLocalTopics || this.closed) {
          return;
        }
        await this.openLocalTopicPartitions();
      }
    });
    this.topicDeletionCleanupTail = cleanup.then(() => undefined, () => undefined);
    return cleanup;
  }

    /** @internal */
  protected override scheduleCommittedTopicDeleteCleanup(): void {
    if (this.closed) {
      return;
    }
    void this.cleanupCommittedTopicDeletes().catch((cause: unknown) => {
      if (this.closed || this.topicDeleteCleanupRetry !== undefined) {return;}
      emitKafkaLog(this.options.onLog, {
        level: 'warn',
        component: 'storage',
        message: 'Kafka topic cleanup failed; retrying',
        cause,
      });
      this.topicDeleteCleanupRetry = setTimeout(() => {
        this.topicDeleteCleanupRetry = undefined;
        this.scheduleCommittedTopicDeleteCleanup();
      }, 1_000);
      this.topicDeleteCleanupRetry.unref();
    });
  }

    /** @internal */
  protected override scheduleTopicReconciliationAtCommit(offset: bigint): void {
    if (offset <= this.metadataLogHighWatermarkValue) {
      this.queueTopicReconciliation();
      return;
    }
    this.pendingTopicReconciliationOffsets.add(offset);
  }

    /** @internal */
  protected override reconcileCommittedTopicChanges(offset: bigint): void {
    let hasCommittedChanges = false;
    for (const pendingOffset of this.pendingTopicReconciliationOffsets) {
      if (pendingOffset <= offset) {
        this.pendingTopicReconciliationOffsets.delete(pendingOffset);
        hasCommittedChanges = true;
      }
    }
    if (hasCommittedChanges) {
      this.queueTopicReconciliation();
    }
  }

    /** @internal */
  protected override queueTopicReconciliation(): void {
    if (this.closed) {
      return;
    }
    const operation = this.topicCreationTail.then(async () => {
      if (!this.closed) {
        await this.openLocalTopicPartitions();
      }
    });
    this.topicCreationTail = operation.then(() => undefined, () => undefined);
    void operation.catch(() => undefined);
  }

    /** @internal */
  protected override async cleanupCommittedTopicDeletesInternal(): Promise<boolean> {
    let cleaned = false;
    for (const [topicId, deletion] of this.pendingTopicDeletes) {
      if (deletion.offset > this.metadataLogHighWatermarkValue) {
        continue;
      }
      const openedTopicId = this.topicLogIds.get(deletion.name);
      const currentTopicId = this.topicIds.get(deletion.name);
      const directoriesToRemove: string[] = [];
      for (const directory of this.storageDirectories) {
        const path = join(directory.path, 'topics', Buffer.from(deletion.name, 'utf8').toString('hex'));
        const owner = await inspectTopicDirectory(path);
        if (!owner.exists) {
          continue;
        }
        if (owner.topicId === topicId || (owner.topicId === undefined && currentTopicId === undefined)) {
          directoriesToRemove.push(path);
        } else if (owner.topicId !== undefined && (owner.topicId === currentTopicId ||
          this.pendingTopicDeletes.get(owner.topicId)?.name === deletion.name)) {
          continue;
        } else {
          throw new KafkaProtocolError(`Kafka topic directory ${path} has an ambiguous topic ID; files were preserved`);
        }
      }
      if (openedTopicId !== undefined && openedTopicId !== topicId && openedTopicId !== currentTopicId) {
        throw new KafkaProtocolError(`Kafka topic ${deletion.name} has an unexpected open topic ID`);
      }
      let directoryStateChanged = false;
      const pendingMovesSnapshot = Array.from(this.pendingDirectoryMoves);
      for (const [key, move] of pendingMovesSnapshot) {
        if (move.topicId === topicId) {
          await this.cancelDirectoryMove(key, move);
          directoryStateChanged = true;
        }
      }
      for (const [key, assignment] of this.localDirectoryAssignments) {
        if (assignment.topicId === topicId) {
          this.localDirectoryAssignments.delete(key);
          directoryStateChanged = true;
        }
      }
      if (openedTopicId === topicId) {
        const partitions = this.topics.get(deletion.name) ?? [];
        await Promise.all(partitions.map((partition) => partition?.close()));
        this.topics.delete(deletion.name);
        this.topicLogIds.delete(deletion.name);
      }
      await Promise.all(directoriesToRemove.map(async (topicPath) => {
        const pendingDeletion = await moveToDelayedDeletion(topicPath, deletion.fileDeleteDelayMs);
        if (pendingDeletion) {
          await syncDirectory(dirname(topicPath));
          scheduleDelayedDeletion(pendingDeletion.path, pendingDeletion.deleteAfterMs);
        }
      }));
      this.clearUnavailablePartitionPaths(topicId);
      this.pendingTopicDeletes.delete(topicId);
      if (directoryStateChanged) {
        await this.persistDirectoryState();
      }
      cleaned = true;
      if (!this.partitionCounts.has(deletion.name)) {
        this.topicMetadataEndOffsets.delete(deletion.name);
      }
    }
    return cleaned;
  }

  override notifyRecordsAppended(): void {
    this.dataGenerationValue += 1;
    for (const resolve of this.dataWaiters) {
      resolve();
    }
    this.dataWaiters.clear();
  }

  override waitForDataAfter(generation: number, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    if (generation !== this.dataGenerationValue || this.closed || timeoutMs <= 0 || signal?.aborted) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const finish = (): void => {
        if (timer !== undefined) {
          clearTimeout(timer);
          timer = undefined;
        }
        this.dataWaiters.delete(finish);
        signal?.removeEventListener('abort', finish);
        resolve();
      };
      this.dataWaiters.add(finish);
      signal?.addEventListener('abort', finish, { once: true });
      timer = setTimeout(finish, timeoutMs);
      if (generation !== this.dataGenerationValue || this.closed) {
        finish();
      }
    });
  }

  override async waitForHighWatermark(
    partitionLog: KafkaPartitionLog,
    offset: bigint,
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (partitionLog.highWatermark >= offset) {
      return true;
    }
    if (partitionLog.logEndOffset < offset) {
      return false;
    }
    const deadline = Date.now() + timeoutMs;
    while (partitionLog.highWatermark < offset) {
      if (signal?.aborted || this.closed || partitionLog.logEndOffset < offset) {
        return false;
      }
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        return false;
      }
      const generation = this.dataGenerationValue;
      if (partitionLog.highWatermark >= offset) {
        return true;
      }
      await this.waitForDataAfter(generation, remainingMs, signal);
    }
    return true;
  }

  override async waitForMetadataHighWatermark(offset: bigint, timeoutMs: number): Promise<boolean> {
    const deadline = Date.now() + timeoutMs;
    while (!this.closed) {
      const generation = this.dataGenerationValue;
      if (this.metadataLogHighWatermarkValue >= offset) {
        return true;
      }
      if (this.metadataLogEndOffset < offset) {
        return false;
      }
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        return false;
      }
      await this.waitForDataAfter(generation, remainingMs);
    }
    return this.metadataLogHighWatermarkValue >= offset;
  }

  override async ensureTopic(
    name: string,
    partitions = this.options.defaultPartitions,
    timeoutMs = 30_000,
  ): Promise<readonly (KafkaPartitionLog | undefined)[]> {
    const result = await this.createTopicOperation(name, partitions, true, timeoutMs);
    if (!result.committed) {
      throw new KafkaMetadataCommitTimeoutError(name);
    }
    return this.topics.get(name) ?? [];
  }

  override createTopic(name: string, partitionCount: number): Promise<readonly KafkaPartitionLog[]> {
    return this.createTopicOperation(name, partitionCount, false, 30_000).then(({ partitions, committed }) => {
      if (!committed) {
        throw new KafkaMetadataCommitTimeoutError(name);
      }
      return partitions;
    });
  }

  override createTopicIfAbsent(
    name: string,
    partitionCount: number,
    timeoutMs = 30_000,
    replicationFactor = this.options.defaultReplicationFactor ?? 1,
    assignments?: readonly (readonly number[])[],
    topicConfigs?: ReadonlyMap<string, string>,
  ): Promise<KafkaTopicCreationResult> {
    return this.createTopicOperation(name, partitionCount, true, timeoutMs, replicationFactor, assignments, topicConfigs);
  }

  override createPartitions(
    name: string,
    targetCount: number,
    timeoutMs: number,
    assignments: readonly (readonly number[])[] | null,
    validateOnly: boolean,
  ): Promise<KafkaTopicPartitionExpansionResult> {
    this.assertOpen();
    validateTopicName(name);
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka partition expansion timeout must be a non-negative INT32');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      const currentCount = this.partitionCounts.get(name);
      if (currentCount === undefined || !this.isTopicMetadataCommitted(name)) {
        return { status: 'missing' } as const;
      }
      if (!Number.isSafeInteger(targetCount) || targetCount < 1 || targetCount > 0x7fff_ffff ||
        targetCount <= currentCount) {
        return { status: 'invalid-count', currentCount } as const;
      }

      const additional = targetCount - currentCount;
      if (additional > 10_000) {
        return { status: 'too-many' } as const;
      }
      const topicId = this.topicIds.get(name);
      const firstPartition = this.partitionMetadata.get(name)?.get(0);
      if (!topicId || !firstPartition || firstPartition.replicas.length < 1) {
        throw new KafkaProtocolError(`Kafka topic metadata for ${name} has no partition assignments`);
      }
      const replicationFactor = firstPartition.replicas.length;
      if (replicationFactor > (this.options.brokerIds ?? [this.options.nodeId]).length) {
        return {
          status: 'invalid-assignment',
          message: `Topic ${name} has a replication factor larger than the configured broker set.`,
        } as const;
      }
      if (assignments !== null && (assignments.length !== additional || assignments.some((replicas) =>
        replicas.length !== replicationFactor || new Set(replicas).size !== replicas.length ||
        replicas.some((brokerId) => !(this.options.brokerIds ?? [this.options.nodeId]).includes(brokerId))))) {
        return {
          status: 'invalid-assignment',
          message: `Partition assignments must specify ${additional} partitions with ${replicationFactor} unique configured brokers each.`,
        } as const;
      }

      if (validateOnly) {
        return { status: 'validated', partitionCount: targetCount, committed: true } as const;
      }

      const records = this.buildPartitionRecords(topicId, currentCount, additional, replicationFactor, assignments ?? undefined);
      await this.appendMetadataRecords(records);
      for (const record of records) {
        this.applyMetadataRecord(record);
      }
      const metadataEndOffset = this.metadataLogEndOffset;
      this.topicMetadataEndOffsets.set(name, metadataEndOffset);
      await this.openLocalTopicPartitions();
      this.notifyRecordsAppended();
      return { status: 'pending', partitionCount: targetCount, metadataEndOffset } as const;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (result): Promise<KafkaTopicPartitionExpansionResult> => {
      if (result.status !== 'pending') {
        return result;
      }
      const committed = await this.waitForMetadataHighWatermark(result.metadataEndOffset, timeoutMs);
      if (committed) {
        await this.reconcileLocalTopicPartitions();
        return { status: 'expanded', partitionCount: result.partitionCount, committed: true };
      }
      this.scheduleTopicReconciliationAtCommit(result.metadataEndOffset);
      return { status: 'timeout', partitionCount: result.partitionCount };
    });
  }
}
