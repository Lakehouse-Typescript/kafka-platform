/// <reference lib="esnext.disposable" preserve="true" />
import { type KafkaPartitionLog, KafkaProtocolError, type KafkaRemoveTopicRecord, type KafkaTopicCreationResult, type KafkaTopicDeletionResult, validateTopicName } from './log-manager-internal.js';
import { KafkaLogManagerMetadataLog } from './log-manager-metadata-log.js';
import { isKafkaTopicName } from '../utils/topic-name.js';
import { emitKafkaLog } from '../observability.js';

export abstract class KafkaLogManagerTopic extends KafkaLogManagerMetadataLog {
  override deleteTopic(
    name: string | null,
    timeoutMs: number,
    expectedTopicId?: string,
  ): Promise<KafkaTopicDeletionResult> {
    this.assertOpen();
    if (name !== null) {
      validateTopicName(name);
    }
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka topic deletion timeout must be a non-negative INT32');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      let topicName = name;
      if (expectedTopicId !== undefined) {
        const idName = this.topicNamesById.get(expectedTopicId);
        if (idName === undefined || !this.partitionCounts.has(idName) || !this.isTopicMetadataCommitted(idName)) {
          return { status: 'unknown-topic-id' } as const;
        }
        topicName = idName;
      }
      if (topicName === null) {
        return { status: 'missing' } as const;
      }
      const topicId = this.topicIds.get(topicName);
      if (!topicId || !this.partitionCounts.has(topicName) || !this.isTopicMetadataCommitted(topicName)) {
        return expectedTopicId === undefined
          ? { status: 'missing' } as const
          : { status: 'unknown-topic-id' } as const;
      }
      if (expectedTopicId !== undefined && topicId !== expectedTopicId) {
        return { status: 'unknown-topic-id' } as const;
      }

      const record: KafkaRemoveTopicRecord = { type: 'remove-topic', topicId };
      const fileDeleteDelayMs = this.topicLogRuntimeConfig(topicName, this.topicConfigs.get(topicName)).fileDeleteDelayMs;
      await this.appendMetadataRecords([record]);
      this.applyMetadataRecord(record);
      const metadataEndOffset = this.metadataLogEndOffset;
      this.topicMetadataEndOffsets.set(topicName, metadataEndOffset);
      this.pendingTopicDeletes.set(topicId, { name: topicName, offset: metadataEndOffset, fileDeleteDelayMs });
      this.notifyRecordsAppended();
      this.scheduleCommittedTopicDeleteCleanup();
      return { status: 'pending', topicId, metadataEndOffset } as const;
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async (result): Promise<KafkaTopicDeletionResult> => {
      if (result.status !== 'pending') {
        return result;
      }
      if (!await this.waitForMetadataHighWatermark(result.metadataEndOffset, timeoutMs)) {
        return { status: 'timeout', topicId: result.topicId };
      }
      try {
        await this.cleanupCommittedTopicDeletes();
      } catch (cause) {
        emitKafkaLog(this.options.onLog, {
          level: 'warn',
          component: 'storage',
          message: 'Kafka topic deletion committed, but local cleanup needs a retry',
          cause,
        });
        this.scheduleCommittedTopicDeleteCleanup();
      }
      this.scheduleRetentionCleanup();
      return { status: 'deleted', topicId: result.topicId };
    });
  }

    /** @internal */
  protected override createTopicOperation(
    name: string,
    partitionCount: number,
    allowDifferentExistingCount: boolean,
    timeoutMs: number,
    replicationFactor = this.options.defaultReplicationFactor ?? 1,
    assignments?: readonly (readonly number[])[],
    topicConfigs?: ReadonlyMap<string, string>,
  ): Promise<KafkaTopicCreationResult> {
    this.assertOpen();
    if (!isKafkaTopicName(name)) {
      throw new KafkaProtocolError('Kafka topic name must contain 1 to 249 ASCII letters, digits, dots, underscores, or hyphens and cannot be . or ..');
    }
    if (!Number.isSafeInteger(partitionCount) || partitionCount < 1 || partitionCount > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka topic partition count must be a positive INT32');
    }
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka topic metadata commit timeout must be a non-negative INT32');
    }
    const brokerIds = this.options.brokerIds ?? [this.options.nodeId];
    if (!Number.isSafeInteger(replicationFactor) || replicationFactor < 1 || replicationFactor > brokerIds.length) {
      throw new KafkaProtocolError('Kafka topic replication factor must fit the configured broker set');
    }
    if (assignments && (assignments.length !== partitionCount || assignments.some((assignment) =>
      assignment.length !== replicationFactor || new Set(assignment).size !== assignment.length ||
      assignment.some((brokerId) => !brokerIds.includes(brokerId))))) {
      throw new KafkaProtocolError('Kafka topic replica assignments do not match the configured brokers');
    }
    const preparation = this.topicCreationTail.then(async () => {
      this.assertOpen();
      await this.waitForPendingTopicDelete(name, timeoutMs);
      const existing = this.partitionCounts.has(name);
      if (existing) {
        const existingPartitions = this.topics.get(name) ?? [];
        if (allowDifferentExistingCount || this.partitionCounts.get(name) === partitionCount) {
          const metadataEndOffset = this.topicMetadataEndOffsets.get(name);
          if (metadataEndOffset === undefined) {
            throw new KafkaProtocolError(`Kafka metadata log has no commit offset for topic ${name}`);
          }
          return {
            partitions: existingPartitions.filter((partition): partition is KafkaPartitionLog => partition !== undefined),
            created: false,
            metadataEndOffset,
          };
        }
        throw new KafkaProtocolError(
          `Kafka topic ${name} already exists with ${this.partitionCounts.get(name) ?? 0} partitions`,
        );
      }
      const records = this.buildTopicRecords(name, partitionCount, replicationFactor, assignments, topicConfigs);
      await this.appendMetadataRecords(records);
      for (const record of records) {
        this.applyMetadataRecord(record);
      }
      const metadataEndOffset = this.metadataLogEndOffset;
      this.topicMetadataEndOffsets.set(name, metadataEndOffset);
      await this.openLocalTopicPartitions();
      const partitions = (this.topics.get(name) ?? [])
        .filter((partition): partition is KafkaPartitionLog => partition !== undefined);
      this.notifyRecordsAppended();
      return { partitions, created: true, metadataEndOffset };
    });
    this.topicCreationTail = preparation.then(() => undefined, () => undefined);
    return preparation.then(async ({ partitions, created, metadataEndOffset }) => {
      const committed = await this.waitForMetadataHighWatermark(metadataEndOffset, timeoutMs);
      if (committed) {
        await this.reconcileLocalTopicPartitions();
      } else {
        this.scheduleTopicReconciliationAtCommit(metadataEndOffset);
      }
      const reconciledPartitions = (this.topics.get(name) ?? [])
        .filter((partition): partition is KafkaPartitionLog => partition !== undefined);
      return {
        partitions: reconciledPartitions.length > 0 ? reconciledPartitions : partitions,
        created,
        committed,
      };
    });
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  override async close(): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    if (this.retentionTimer) {
      clearInterval(this.retentionTimer);
      this.retentionTimer = undefined;
    }
    if (this.logFlushTimer) {
      clearTimeout(this.logFlushTimer);
      this.logFlushTimer = undefined;
    }
    if (this.highWatermarkCheckpointTimer) {
      clearTimeout(this.highWatermarkCheckpointTimer);
      this.highWatermarkCheckpointTimer = undefined;
    }
    this.logFlushTargetAtMs = undefined;
    await Promise.all(this.directoryMoveRequestTails.values());
    const moveWorkers = [...this.directoryMoveWorkers.values()];
    for (const worker of moveWorkers) {
      worker.controller.abort();
    }
    for (const resolve of this.dataWaiters) {
      resolve();
    }
    this.dataWaiters.clear();
    await this.topicCreationTail;
    await this.remoteLogMetadataTail;
    await this.topicDeletionCleanupTail;
    await this.retentionTask;
    await this.logFlushTask;
    await this.highWatermarkCheckpointTask;
    await this.metadataSnapshotTask?.catch(() => undefined);
    await Promise.all(moveWorkers.map((worker) => worker.task));
    await this.directoryStateTail;
    const logs = [...this.topics.values()].flat().filter((log): log is KafkaPartitionLog => log !== undefined);
    for (const log of this.futureLogs.values()) {
      logs.push(log);
    }
    if (this.metadataLog) {
      logs.push(this.metadataLog);
    }
    await Promise.all(logs.map((log) => log.close()));
    await this.appendSyncCoordinator.close();
    await this.options.remoteLogStorageProvider?.close?.();
    this.topics.clear();
    this.topicLogIds.clear();
    this.topicMetadataEndOffsets.clear();
    this.topicConfigs.clear();
    this.unavailablePartitionPaths.clear();
    this.topicPartitionMetadataHistory.clear();
    this.clientMetricsConfigHistory.clear();
    this.pendingTopicDeletes.clear();
    this.pendingDirectoryMoves.clear();
    this.futureLogs.clear();
    this.localDirectoryAssignments.clear();
    this.directoryMoveWorkers.clear();
    this.directoryMoveRequestTails.clear();
    this.metadataLog = undefined;
  }
}
