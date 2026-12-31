import { coordinatorNotAvailable, fencedLeaderEpoch, fencedStateEpoch, invalidRequest, notController, notCoordinator, requestTimedOut, unknownTopicOrPartition } from '../protocol/error-codes.js';
import { debuglog } from 'node:util';
import { KafkaBrokerError, KafkaMetadataCommitTimeoutError, KafkaProduceError, KafkaProtocolError } from '../errors.js';
import {
  decodeKafkaShareStateRecord,
  encodeKafkaShareStateKey,
  encodeKafkaShareStateValue,
  type KafkaShareSnapshotValue,
  type KafkaShareStateBatch,
  type KafkaShareStateKey,
  type KafkaShareUpdateValue,
} from '../protocol/share-state-record.js';
import type {
  KafkaShareStateRpcBatch as KafkaShareStateApiBatch,
  KafkaShareStateWritePartition,
} from '../protocol/share-state.js';
import { encodeRecordBatch } from '../protocol/produce.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';
import { encodeKafkaUuid } from '../protocol/uuid.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';

export const shareGroupStateTopic = '__share_group_state';
export const defaultShareGroupStatePartitions = 50;
export const defaultShareStateSnapshotUpdateRecordsPerSnapshot = 500;
export const defaultShareStateTopicPruneIntervalMs = 300_000;
export const defaultShareStateColdPartitionSnapshotIntervalMs = 300_000;
export const defaultShareStateWriteTimeoutMs = 5_000;

async function ensureShareStateTopic(logManager: KafkaLogManager): Promise<void> {
  const configs = new Map([['cleanup.policy', 'delete'], ['retention.ms', '-1']]);
  const result = await logManager.createTopicIfAbsent(
    shareGroupStateTopic, defaultShareGroupStatePartitions, undefined, undefined, undefined, configs,
  );
  if (!result.committed) {
    throw new KafkaMetadataCommitTimeoutError(shareGroupStateTopic);
  }
  if (result.created) {
    return;
  }
  const effective = logManager.getTopicConfigValues(shareGroupStateTopic);
  const updates = new Map([...configs].filter(([key, value]) => effective.get(key) !== value));
  if (updates.size > 0) {
    const status = await logManager.alterTopicConfigs(shareGroupStateTopic, updates);
    if (status === 'timeout') {
      throw new KafkaMetadataCommitTimeoutError(shareGroupStateTopic);
    }
    if (status !== 'updated') {
      throw new KafkaProtocolError('Kafka share state topic configuration could not be committed');
    }
  }
}

const shareStateDebug = debuglog('kafka:share-state');

export interface KafkaShareStateManagerOptions {
  readonly snapshotUpdateRecordsPerSnapshot?: number;
  readonly stateTopicPruneIntervalMs?: number;
  readonly coldPartitionSnapshotIntervalMs?: number;
  readonly writeTimeoutMs?: number;
}

interface ShareStateCheckpoint {
  readonly statePartition: number;
  readonly kind: 'snapshot' | 'deleted';
  readonly recordOffset: bigint;
  readonly recordEndOffset: bigint;
  readonly safeStartOffset: bigint;
}

export interface KafkaShareCoordinatorAddress {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
}

export interface KafkaSharePartitionIdentity {
  readonly groupId: string;
  readonly topicId: string;
  readonly partition: number;
}

export class KafkaShareStateManager {
  private readonly states = new Map<string, KafkaShareSnapshotValue>();
  private readonly stateKeysByPartition = new Map<number, Set<string>>();
  private readonly stateIdentities = new Map<string, KafkaSharePartitionIdentity>();
  private readonly updateCounts = new Map<string, number>();
  private readonly committedCheckpoints = new Map<string, ShareStateCheckpoint>();
  private readonly pendingCheckpoints = new Map<string, ShareStateCheckpoint>();
  private readonly cursors = new Map<number, bigint>();
  private readonly partitionTails = new Map<number, Promise<void>>();
  private readonly lastPrunedOffsets = new Map<number, bigint>();
  private readonly snapshotUpdateRecordsPerSnapshot: number;
  private readonly stateTopicPruneIntervalMs: number;
  private readonly coldPartitionSnapshotIntervalMs: number;
  private readonly writeTimeoutMs: number;
  private lastPruneAt: number;
  private lastColdSnapshotAt: number;
  private maintenanceTimer: ReturnType<typeof setTimeout> | undefined;
  private maintenanceTask: Promise<void> | undefined;
  private closed = false;

  private constructor(
    private readonly logManager: KafkaLogManager,
    private readonly nodeId: number,
    private readonly statePartitions: readonly (KafkaPartitionLog | undefined)[],
    options: KafkaShareStateManagerOptions,
  ) {
    this.snapshotUpdateRecordsPerSnapshot = options.snapshotUpdateRecordsPerSnapshot ??
      defaultShareStateSnapshotUpdateRecordsPerSnapshot;
    this.stateTopicPruneIntervalMs = options.stateTopicPruneIntervalMs ?? defaultShareStateTopicPruneIntervalMs;
    this.coldPartitionSnapshotIntervalMs = options.coldPartitionSnapshotIntervalMs ??
      defaultShareStateColdPartitionSnapshotIntervalMs;
    this.writeTimeoutMs = options.writeTimeoutMs ?? defaultShareStateWriteTimeoutMs;
    this.lastPruneAt = Date.now();
    this.lastColdSnapshotAt = Date.now();
    if (!Number.isSafeInteger(this.snapshotUpdateRecordsPerSnapshot) ||
      this.snapshotUpdateRecordsPerSnapshot < 0 || this.snapshotUpdateRecordsPerSnapshot > 500 ||
      !Number.isSafeInteger(this.stateTopicPruneIntervalMs) || this.stateTopicPruneIntervalMs < 1 ||
      this.stateTopicPruneIntervalMs > 0x7fff_ffff ||
      !Number.isSafeInteger(this.coldPartitionSnapshotIntervalMs) || this.coldPartitionSnapshotIntervalMs < 1 ||
      this.coldPartitionSnapshotIntervalMs > 0x7fff_ffff ||
      !Number.isSafeInteger(this.writeTimeoutMs) || this.writeTimeoutMs < 1 || this.writeTimeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka share-state snapshot, prune, and write limits are invalid');
    }
  }

  static async open(
    logManager: KafkaLogManager,
    nodeId: number,
    isControllerLeader: boolean,
    options: KafkaShareStateManagerOptions = {},
  ): Promise<KafkaShareStateManager> {
    if (isControllerLeader) {
      try {
        await ensureShareStateTopic(logManager);
      } catch (cause) {
        // Leadership can change while the metadata commit is in flight.
        if (!(cause instanceof KafkaBrokerError) || cause.errorCode !== notController) {
          throw cause;
        }
      }
    }
    const statePartitions = logManager.getTopic(shareGroupStateTopic);
    const manager = new KafkaShareStateManager(logManager, nodeId, statePartitions ?? [], options);
    try {
      for (let partition = 0; partition < manager.statePartitions.length; partition += 1) {
        const log = manager.statePartitions[partition];
        if (!log) {
          continue;
        }
        if (log.highWatermark > log.logEndOffset) {
          throw new KafkaProtocolError('Kafka share state high watermark exceeds its log end offset');
        }
        await manager.replayPartition(partition, log, log.logStartOffset, log.highWatermark);
        manager.cursors.set(partition, log.highWatermark);
      }
      manager.scheduleMaintenance();
    } catch (cause) {
      await manager.close();
      throw cause;
    }
    return manager;
  }

  findCoordinator(
    identity: KafkaSharePartitionIdentity,
    brokers: readonly KafkaShareCoordinatorAddress[],
    fallback: KafkaShareCoordinatorAddress,
  ): { readonly errorCode: number; readonly broker: KafkaShareCoordinatorAddress } {
    const partitions = this.logManager.getTopicPartitionMetadata(shareGroupStateTopic);
    if (partitions.length === 0) {
      return { errorCode: coordinatorNotAvailable, broker: fallback };
    }
    const statePartition = shareCoordinatorPartition(
      identity.groupId,
      identity.topicId,
      identity.partition,
      partitions.length,
    );
    const metadata = partitions[statePartition];
    const broker = metadata && brokers.find((candidate) => candidate.nodeId === metadata.leaderId);
    if (!metadata || !broker || metadata.leaderId < 0 || broker.port < 1 || broker.port > 65535) {
      return { errorCode: coordinatorNotAvailable, broker: fallback };
    }
    return { errorCode: 0, broker };
  }

  async readState(identity: KafkaSharePartitionIdentity): Promise<KafkaShareSnapshotValue | undefined> {
    const statePartition = this.requireStatePartition(identity);
    return this.enqueue(statePartition, async () => {
      await this.refreshPartition(statePartition);
      const state = this.states.get(stateKey(identity));
      return state ? cloneSnapshot(state) : undefined;
    });
  }

  initializeCoordinatorState(
    identity: KafkaSharePartitionIdentity,
    stateEpoch: number,
    startOffset: bigint,
  ): Promise<number> {
    const statePartition = this.requireStatePartition(identity);
    return this.enqueue(statePartition, async () => {
      const errorCode = this.validateCoordinatorOperation(identity, statePartition);
      if (errorCode !== 0) {
        return errorCode;
      }
      if (!Number.isInteger(stateEpoch) || stateEpoch < 0 || startOffset < -1n) {
        return invalidRequest;
      }
      await this.refreshPartition(statePartition);
      const previous = this.states.get(stateKey(identity));
      if (previous && stateEpoch < previous.stateEpoch) {
        return fencedStateEpoch;
      }
      const now = BigInt(Date.now());
      const state: KafkaShareSnapshotValue = {
        snapshotEpoch: previous ? previous.snapshotEpoch + 1 : 0,
        stateEpoch,
        leaderEpoch: -1,
        startOffset,
        deliveryCompleteCount: startOffset === -1n ? -1 : 0,
        createTimestamp: now,
        writeTimestamp: now,
        stateBatches: [],
      };
      return this.appendRecord(statePartition, { ...identity, type: 'snapshot' }, state);
    });
  }

  readCoordinatorState(
    identity: KafkaSharePartitionIdentity,
    leaderEpoch: number,
  ): Promise<{ readonly errorCode: number; readonly state?: KafkaShareSnapshotValue }> {
    const statePartition = this.requireStatePartition(identity);
    return this.enqueue(statePartition, async () => {
      const errorCode = this.validateCoordinatorOperation(identity, statePartition);
      if (errorCode !== 0) {
        return { errorCode };
      }
      if (!Number.isInteger(leaderEpoch) || leaderEpoch < 0) {
        return { errorCode: invalidRequest };
      }
      await this.refreshPartition(statePartition);
      let state = this.states.get(stateKey(identity));
      if (!state) {
        return { errorCode: invalidRequest };
      }
      if (state.leaderEpoch > leaderEpoch) {
        return { errorCode: fencedLeaderEpoch };
      }
      if (state.leaderEpoch < leaderEpoch) {
        if ((this.updateCounts.get(stateKey(identity)) ?? 0) >= this.snapshotUpdateRecordsPerSnapshot) {
          const now = BigInt(Date.now());
          const snapshot: KafkaShareSnapshotValue = {
            ...state,
            snapshotEpoch: state.snapshotEpoch + 1,
            leaderEpoch,
            writeTimestamp: now,
          };
          const errorCode = await this.appendRecord(statePartition, { ...identity, type: 'snapshot' }, snapshot);
          if (errorCode !== 0) {
            return { errorCode };
          }
        } else {
          const update: KafkaShareUpdateValue = {
            snapshotEpoch: state.snapshotEpoch,
            leaderEpoch,
            startOffset: state.startOffset,
            deliveryCompleteCount: state.deliveryCompleteCount,
            stateBatches: [],
          };
          const errorCode = await this.appendRecord(statePartition, { ...identity, type: 'update' }, update);
          if (errorCode !== 0) {
            return { errorCode };
          }
        }
        state = this.states.get(stateKey(identity));
      }
      return state ? { errorCode: 0, state: cloneSnapshot(state) } : { errorCode: invalidRequest };
    });
  }

  writeCoordinatorState(
    identity: KafkaSharePartitionIdentity,
    partition: KafkaShareStateWritePartition,
  ): Promise<number> {
    const statePartition = this.requireStatePartition(identity);
    return this.enqueue(statePartition, async () => {
      const errorCode = this.validateCoordinatorOperation(identity, statePartition);
      if (errorCode !== 0) {
        return errorCode;
      }
      if (!Number.isInteger(partition.stateEpoch) || partition.stateEpoch < 0 ||
        !Number.isInteger(partition.leaderEpoch) || partition.leaderEpoch < 0 ||
        partition.startOffset < -1n || !Number.isInteger(partition.deliveryCompleteCount) ||
        partition.deliveryCompleteCount < -1) {
        return invalidRequest;
      }
      await this.refreshPartition(statePartition);
      const current = this.states.get(stateKey(identity));
      if (!current) {
        return invalidRequest;
      }
      if (current.leaderEpoch > partition.leaderEpoch) {
        return fencedLeaderEpoch;
      }
      if (current.stateEpoch > partition.stateEpoch) {
        return fencedStateEpoch;
      }
      let startOffset = current.startOffset;
      if (partition.startOffset !== -1n && current.startOffset < partition.startOffset) {
        startOffset = partition.startOffset;
      }
      let deliveryCompleteCount = partition.deliveryCompleteCount;
      if (partition.startOffset === current.startOffset) {
        deliveryCompleteCount = Math.max(deliveryCompleteCount, current.deliveryCompleteCount);
      } else if (partition.startOffset < current.startOffset) {
        deliveryCompleteCount = current.deliveryCompleteCount;
      }
      const update: KafkaShareUpdateValue = {
        snapshotEpoch: current.snapshotEpoch,
        leaderEpoch: current.leaderEpoch < 0 ? partition.leaderEpoch : current.leaderEpoch,
        startOffset,
        deliveryCompleteCount,
        stateBatches: partition.stateBatches as readonly KafkaShareStateApiBatch[],
      };
      if (partition.stateEpoch > current.stateEpoch ||
        (this.updateCounts.get(stateKey(identity)) ?? 0) >= this.snapshotUpdateRecordsPerSnapshot) {
        const now = BigInt(Date.now());
        const snapshot: KafkaShareSnapshotValue = {
          ...current,
          snapshotEpoch: current.snapshotEpoch + 1,
          stateEpoch: Math.max(current.stateEpoch, partition.stateEpoch),
          leaderEpoch: update.leaderEpoch,
          startOffset,
          deliveryCompleteCount,
          writeTimestamp: now,
          stateBatches: mergeStateBatches(
            current.stateBatches,
            update.stateBatches,
            startOffset,
          ),
        };
        return this.appendRecord(statePartition, { ...identity, type: 'snapshot' }, snapshot);
      } else {
        return this.appendRecord(statePartition, { ...identity, type: 'update' }, update);
      }
    });
  }

  deleteCoordinatorState(identity: KafkaSharePartitionIdentity): Promise<number> {
    const statePartition = this.requireStatePartition(identity);
    return this.enqueue(statePartition, async () => {
      const errorCode = this.validateCoordinatorOperation(identity, statePartition);
      if (errorCode !== 0) {
        return errorCode;
      }
      await this.refreshPartition(statePartition);
      return this.appendRecord(statePartition, { ...identity, type: 'snapshot' }, null);
    });
  }

  writeSnapshot(identity: KafkaSharePartitionIdentity, value: KafkaShareSnapshotValue): Promise<void> {
    const statePartition = this.requireStatePartition(identity);
    return this.enqueue(statePartition, async () => {
      await this.refreshPartition(statePartition);
      const errorCode = await this.appendRecord(statePartition, { ...identity, type: 'snapshot' }, value);
      if (errorCode !== 0) {
        throw new KafkaProduceError(errorCode, 'Kafka share state snapshot could not be committed');
      }
    });
  }

  writeUpdate(identity: KafkaSharePartitionIdentity, value: KafkaShareUpdateValue): Promise<void> {
    const statePartition = this.requireStatePartition(identity);
    return this.enqueue(statePartition, async () => {
      await this.refreshPartition(statePartition);
      const errorCode = await this.appendRecord(statePartition, { ...identity, type: 'update' }, value);
      if (errorCode !== 0) {
        throw new KafkaProduceError(errorCode, 'Kafka share state update could not be committed');
      }
    });
  }

  deleteState(identity: KafkaSharePartitionIdentity): Promise<void> {
    const statePartition = this.requireStatePartition(identity);
    return this.enqueue(statePartition, async () => {
      await this.refreshPartition(statePartition);
      const errorCode = await this.appendRecord(statePartition, { ...identity, type: 'snapshot' }, null);
      if (errorCode !== 0) {
        throw new KafkaProduceError(errorCode, 'Kafka share state deletion could not be committed');
      }
    });
  }

  async close(): Promise<void> {
    this.closed = true;
    if (this.maintenanceTimer) {
      clearTimeout(this.maintenanceTimer);
      this.maintenanceTimer = undefined;
    }
    await this.maintenanceTask;
    await Promise.all(this.partitionTails.values());
  }

  private async appendRecord(
    statePartition: number,
    key: KafkaShareStateKey,
    value: KafkaShareSnapshotValue | KafkaShareUpdateValue | null,
    waitForCommit = true,
  ): Promise<number> {
    const metadata = this.logManager.getTopicPartitionMetadata(shareGroupStateTopic)[statePartition];
    const log = this.statePartitions[statePartition] ?? this.logManager.getTopic(shareGroupStateTopic)?.[statePartition];
    if (!metadata || metadata.leaderId !== this.nodeId || !log) {
      return notCoordinator;
    }
    if (log.logEndOffset > log.highWatermark) {
      const pendingEndOffset = log.logEndOffset;
      const pendingRecordsReplicated = await this.logManager.waitForHighWatermark(
        log,
        pendingEndOffset,
        this.writeTimeoutMs,
      );
      if (!pendingRecordsReplicated) {
        shareStateDebug(
          'write for %s is waiting on prior records through offset %d',
          stateKey(key),
          pendingEndOffset,
        );
        return requestTimedOut;
      }
      const currentMetadata = this.logManager.getTopicPartitionMetadata(shareGroupStateTopic)[statePartition];
      if (currentMetadata?.leaderId !== this.nodeId || currentMetadata.leaderEpoch !== metadata.leaderEpoch) {
        return notCoordinator;
      }
      await this.refreshPartition(statePartition);
      return requestTimedOut;
    }
    const recordSet = encodeRecordBatch([{
      key: encodeKafkaShareStateKey(key),
      value: value === null ? null : encodeKafkaShareStateValue(key.type, value),
    }], this.logManager.maxBatchBytes, { partitionLeaderEpoch: metadata.leaderEpoch });
    const appendOffset = await log.append(recordSet, metadata.leaderEpoch);
    this.logManager.notifyRecordsAppended();
    const currentMetadata = this.logManager.getTopicPartitionMetadata(shareGroupStateTopic)[statePartition];
    if (currentMetadata?.leaderId !== this.nodeId || currentMetadata.leaderEpoch !== metadata.leaderEpoch) {
      return notCoordinator;
    }
    if (!waitForCommit) {
      return 0;
    }
    const replicated = await this.logManager.waitForHighWatermark(log, appendOffset + 1n, this.writeTimeoutMs);
    if (!replicated) {
      shareStateDebug('write for %s timed out at offset %d after %d ms', stateKey(key), appendOffset, this.writeTimeoutMs);
      return requestTimedOut;
    }
    const committedMetadata = this.logManager.getTopicPartitionMetadata(shareGroupStateTopic)[statePartition];
    if (committedMetadata?.leaderId !== this.nodeId || committedMetadata.leaderEpoch !== metadata.leaderEpoch) {
      return notCoordinator;
    }
    await this.refreshPartition(statePartition);
    return 0;
  }

  private async refreshPartition(statePartition: number): Promise<void> {
    const log = this.statePartitions[statePartition] ?? this.logManager.getTopic(shareGroupStateTopic)?.[statePartition];
    if (!log) {
      throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka share state partition is not available');
    }
    let offset = this.cursors.get(statePartition) ?? log.logStartOffset;
    if (offset < log.logStartOffset) {
      this.resetPartitionState(statePartition);
      offset = log.logStartOffset;
    }
    const endOffset = log.highWatermark;
    if (endOffset > log.logEndOffset) {
      throw new KafkaProtocolError('Kafka share state high watermark exceeds its log end offset');
    }
    if (offset > endOffset) {
      this.resetPartitionState(statePartition);
      offset = log.logStartOffset;
    }
    while (offset < endOffset) {
      const fetched = await log.fetch(offset, this.logManager.maxBatchBytes);
      if (!fetched.records) {
        throw new KafkaProtocolError('Kafka share state log ended before its log end offset');
      }
      const decoded = decodeRecordSetWithPosition(fetched.records);
      if (decoded.nextOffset === null || decoded.nextOffset <= offset || decoded.nextOffset > endOffset) {
        throw new KafkaProtocolError('Kafka share state log has an invalid offset sequence');
      }
      for (const record of decoded.records) {
        if (record.key === null) {
          throw new KafkaProtocolError('Kafka share state log contains a null key');
        }
        this.applyRecord(statePartition, record.offset, decodeKafkaShareStateRecord(record.key, record.value));
      }
      offset = decoded.nextOffset;
    }
    this.cursors.set(statePartition, offset);
    this.advanceCommittedCheckpoints(statePartition, endOffset);
  }

  private async replayPartition(
    statePartition: number,
    log: KafkaPartitionLog,
    startOffset: bigint,
    endOffset: bigint,
  ): Promise<void> {
    let offset = startOffset;
    while (offset < endOffset) {
      const fetched = await log.fetch(offset, this.logManager.maxBatchBytes);
      if (!fetched.records) {
        throw new KafkaProtocolError('Kafka share state log ended before its log end offset');
      }
      const decoded = decodeRecordSetWithPosition(fetched.records);
      if (decoded.nextOffset === null || decoded.nextOffset <= offset || decoded.nextOffset > endOffset) {
        throw new KafkaProtocolError('Kafka share state log has an invalid offset sequence');
      }
      for (const record of decoded.records) {
        if (record.key === null) {
          throw new KafkaProtocolError('Kafka share state log contains a null key');
        }
        this.applyRecord(statePartition, record.offset, decodeKafkaShareStateRecord(record.key, record.value));
      }
      offset = decoded.nextOffset;
    }
    this.advanceCommittedCheckpoints(statePartition, endOffset);
    this.cursors.set(statePartition, endOffset);
  }

  private applyRecord(
    statePartition: number,
    recordOffset: bigint,
    record: ReturnType<typeof decodeKafkaShareStateRecord>,
  ): void {
    const key = stateKey(record.key);
    const recordEndOffset = recordOffset + 1n;
    if (record.value === null) {
      this.states.delete(key);
      this.removeStateKeyFromPartition(key, statePartition);
      this.stateIdentities.delete(key);
      this.updateCounts.delete(key);
      this.pendingCheckpoints.set(key, {
        statePartition,
        kind: 'deleted',
        recordOffset,
        recordEndOffset,
        safeStartOffset: recordEndOffset,
      });
      return;
    }
    if (record.key.type === 'snapshot') {
      this.states.set(key, cloneSnapshot(record.value as KafkaShareSnapshotValue));
      this.stateKeysForPartition(statePartition).add(key);
      this.stateIdentities.set(key, {
        groupId: record.key.groupId,
        topicId: record.key.topicId,
        partition: record.key.partition,
      });
      this.updateCounts.set(key, 0);
      this.pendingCheckpoints.set(key, {
        statePartition,
        kind: 'snapshot',
        recordOffset,
        recordEndOffset,
        safeStartOffset: recordOffset,
      });
      return;
    }
    const current = this.states.get(key);
    const update = record.value as KafkaShareUpdateValue;
    if (!current || current.snapshotEpoch !== update.snapshotEpoch) {
      return;
    }
    this.states.set(key, mergeUpdate(current, update));
    this.updateCounts.set(key, Math.min(
      this.snapshotUpdateRecordsPerSnapshot,
      (this.updateCounts.get(key) ?? 0) + 1,
    ));
  }

  private stateKeysForPartition(statePartition: number): Set<string> {
    const keys = this.stateKeysByPartition.get(statePartition) ?? new Set<string>();
    this.stateKeysByPartition.set(statePartition, keys);
    return keys;
  }

  private removeStateKeyFromPartition(key: string, statePartition: number): void {
    const keys = this.stateKeysByPartition.get(statePartition);
    keys?.delete(key);
    if (keys?.size === 0) {
      this.stateKeysByPartition.delete(statePartition);
    }
  }

  private resetPartitionState(statePartition: number): void {
    for (const key of this.stateKeysByPartition.get(statePartition) ?? []) {
      this.states.delete(key);
      this.stateIdentities.delete(key);
      this.updateCounts.delete(key);
    }
    this.stateKeysByPartition.delete(statePartition);
    this.lastPrunedOffsets.delete(statePartition);
    for (const [key, checkpoint] of this.committedCheckpoints) {
      if (checkpoint.statePartition === statePartition) {
        this.committedCheckpoints.delete(key);
      }
    }
    for (const [key, checkpoint] of this.pendingCheckpoints) {
      if (checkpoint.statePartition === statePartition) {
        this.pendingCheckpoints.delete(key);
      }
    }
  }

  private advanceCommittedCheckpoints(statePartition: number, highWatermark: bigint): void {
    for (const [key, checkpoint] of this.pendingCheckpoints) {
      if (checkpoint.statePartition === statePartition && checkpoint.recordEndOffset <= highWatermark) {
        if (checkpoint.kind === 'deleted') {
          this.committedCheckpoints.delete(key);
        } else {
          this.committedCheckpoints.set(key, checkpoint);
        }
        this.pendingCheckpoints.delete(key);
      }
    }
  }

  private scheduleMaintenance(): void {
    if (this.closed || this.maintenanceTimer) {
      return;
    }
    const intervalMs = Math.min(this.stateTopicPruneIntervalMs, this.coldPartitionSnapshotIntervalMs);
    this.maintenanceTimer = setTimeout(() => {
      this.maintenanceTimer = undefined;
      const task = this.runMaintenance().catch((cause: unknown) => {
        shareStateDebug('periodic maintenance failed: %O', cause);
      }).finally(() => {
        this.maintenanceTask = undefined;
        this.scheduleMaintenance();
      });
      this.maintenanceTask = task;
    }, intervalMs);
    this.maintenanceTimer.unref();
  }

  private async runMaintenance(): Promise<void> {
    if (this.closed) {
      return;
    }
    const nowMs = Date.now();
    const snapshotDue = nowMs - this.lastColdSnapshotAt >= this.coldPartitionSnapshotIntervalMs;
    const pruneDue = nowMs - this.lastPruneAt >= this.stateTopicPruneIntervalMs;
    if (!snapshotDue && !pruneDue) {
      return;
    }
    let snapshotsSucceeded = true;
    let pruningSucceeded = true;
    const partitions = this.logManager.getTopicPartitionMetadata(shareGroupStateTopic);
    for (let statePartition = 0; statePartition < partitions.length; statePartition += 1) {
      if (partitions[statePartition]?.leaderId !== this.nodeId) {
        continue;
      }
      try {
        await this.enqueue(statePartition, async () => {
          await this.refreshPartition(statePartition);
          if (snapshotDue) {
            await this.snapshotColdPartitions(statePartition, nowMs);
            await this.refreshPartition(statePartition);
          }
          if (pruneDue) {
            await this.pruneStatePartition(statePartition);
          }
        });
      } catch (cause) {
        if (snapshotDue) {
          snapshotsSucceeded = false;
        }
        if (pruneDue) {
          pruningSucceeded = false;
        }
        shareStateDebug('maintenance failed for state partition %d: %O', statePartition, cause);
      }
    }
    if (snapshotDue && snapshotsSucceeded) {
      this.lastColdSnapshotAt = nowMs;
    }
    if (pruneDue && pruningSucceeded) {
      this.lastPruneAt = nowMs;
    }
  }

  private async snapshotColdPartitions(statePartition: number, nowMs: number): Promise<void> {
    const snapshotTimestamp = BigInt(nowMs);
    const coldThreshold = BigInt(this.coldPartitionSnapshotIntervalMs);
    for (const key of this.stateKeysByPartition.get(statePartition) ?? []) {
      const state = this.states.get(key);
      const identity = this.stateIdentities.get(key);
      if (!state || !identity || snapshotTimestamp - state.writeTimestamp < coldThreshold) {
        continue;
      }
      const snapshot: KafkaShareSnapshotValue = {
        ...state,
        snapshotEpoch: state.snapshotEpoch + 1,
        writeTimestamp: snapshotTimestamp,
      };
      const errorCode = await this.appendRecord(
        statePartition,
        { ...identity, type: 'snapshot' },
        snapshot,
        false,
      );
      if (errorCode !== 0) {
        throw new KafkaProduceError(errorCode, 'Kafka cold share-state snapshot could not be written');
      }
      shareStateDebug('wrote cold snapshot for %s in state partition %d', key, statePartition);
    }
  }

  private async pruneStatePartition(statePartition: number): Promise<void> {
    const metadata = this.logManager.getTopicPartitionMetadata(shareGroupStateTopic)[statePartition];
    const log = this.statePartitions[statePartition] ?? this.logManager.getTopic(shareGroupStateTopic)?.[statePartition];
    if (!metadata || metadata.leaderId !== this.nodeId || !log) {
      return;
    }
    const highWatermark = log.highWatermark;
    this.advanceCommittedCheckpoints(statePartition, highWatermark);
    let safeStartOffset = highWatermark;
    for (const checkpoint of this.committedCheckpoints.values()) {
      if (checkpoint.statePartition !== statePartition) {
        continue;
      }
      safeStartOffset = minOffset(safeStartOffset, checkpoint.safeStartOffset);
    }
    for (const key of this.stateKeysByPartition.get(statePartition) ?? []) {
      if (this.committedCheckpoints.get(key)?.kind !== 'snapshot') {
        safeStartOffset = log.logStartOffset;
        break;
      }
    }
    if (safeStartOffset > highWatermark) {
      safeStartOffset = highWatermark;
    }
    if (safeStartOffset <= log.logStartOffset || this.lastPrunedOffsets.get(statePartition) === safeStartOffset) {
      return;
    }
    const previousLogStartOffset = log.logStartOffset;
    await log.advanceLogStartOffset(safeStartOffset);
    this.logManager.notifyRecordsAppended();
    this.lastPrunedOffsets.set(statePartition, safeStartOffset);
    shareStateDebug(
      'pruned share state partition %d from log start %d to %d',
      statePartition,
      previousLogStartOffset,
      safeStartOffset,
    );
  }

  private requireStatePartition(identity: KafkaSharePartitionIdentity): number {
    if (this.closed) {
      throw new KafkaProtocolError('Kafka share state manager is closed');
    }
    const metadata = this.logManager.getTopicPartitionMetadata(shareGroupStateTopic);
    const statePartition = shareCoordinatorPartition(
      identity.groupId,
      identity.topicId,
      identity.partition,
      metadata.length,
    );
    if (statePartition < 0) {
      throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka share state topic is not available');
    }
    return statePartition;
  }

  private validateCoordinatorOperation(
    identity: KafkaSharePartitionIdentity,
    statePartition: number,
  ): number {
    const stateMetadata = this.logManager.getTopicPartitionMetadata(shareGroupStateTopic)[statePartition];
    if (!stateMetadata || stateMetadata.leaderId !== this.nodeId) {
      return notCoordinator;
    }
    if (identity.groupId.trim().length === 0 || identity.partition < 0) {
      return invalidRequest;
    }
    const topicName = this.logManager.getTopicName(identity.topicId);
    if (!topicName || !this.logManager.getTopicPartitionMetadata(topicName)[identity.partition]) {
      return unknownTopicOrPartition;
    }
    return 0;
  }

  private enqueue<Value>(statePartition: number, action: () => Promise<Value>): Promise<Value> {
    const previous = this.partitionTails.get(statePartition) ?? Promise.resolve();
    const result = previous.then(async () => {
      if (this.closed) {
        throw new KafkaProtocolError('Kafka share state manager is closed');
      }
      return action();
    });
    this.partitionTails.set(statePartition, result.then(() => undefined, () => undefined));
    return result;
  }
}

export function shareCoordinatorPartition(
  groupId: string,
  topicId: string,
  partition: number,
  partitionCount: number,
): number {
  if (!Number.isSafeInteger(partitionCount) || partitionCount < 1 || groupId.trim().length === 0 ||
    !Number.isSafeInteger(partition) || partition < 0 || partition > 0x7fff_ffff) {
    return -1;
  }
  try {
    encodeKafkaUuid(topicId, 'Kafka share coordinator topic ID');
  } catch {
    return -1;
  }
  const key = `${groupId}:${topicId}:${partition}`;
  let hash = 0;
  for (let index = 0; index < key.length; index += 1) {
    hash = (Math.imul(hash, 31) + key.charCodeAt(index)) | 0;
  }
  const positiveHash = hash === -0x8000_0000 ? 0 : Math.abs(hash);
  return positiveHash % partitionCount;
}

function stateKey(identity: KafkaSharePartitionIdentity): string {
  return `${identity.groupId}\u0000${identity.topicId}\u0000${identity.partition}`;
}

function minOffset(left: bigint, right: bigint): bigint {
  return left < right ? left : right;
}

function cloneSnapshot(value: KafkaShareSnapshotValue): KafkaShareSnapshotValue {
  return { ...value, stateBatches: value.stateBatches.map((batch) => ({ ...batch })) };
}

function mergeUpdate(
  current: KafkaShareSnapshotValue,
  update: KafkaShareUpdateValue,
): KafkaShareSnapshotValue {
  const startOffset = update.startOffset === -1n ? current.startOffset : update.startOffset;
  const leaderEpoch = update.leaderEpoch === -1 ? current.leaderEpoch : update.leaderEpoch;
  return {
    ...current,
    leaderEpoch,
    startOffset,
    deliveryCompleteCount: update.deliveryCompleteCount,
    stateBatches: mergeStateBatches(current.stateBatches, update.stateBatches, startOffset),
  };
}

function mergeStateBatches(
  existing: readonly KafkaShareStateBatch[],
  updates: readonly KafkaShareStateBatch[],
  startOffset: bigint,
): KafkaShareStateBatch[] {
  let result = clipStateBatches(existing, startOffset);
  for (const update of updates) {
    const firstOffset = startOffset !== -1n && update.firstOffset < startOffset
      ? startOffset
      : update.firstOffset;
    if (firstOffset > update.lastOffset) {
      continue;
    }
    result = replaceStateBatchRange(result, {
      ...update,
      firstOffset,
    });
  }
  return result;
}

function clipStateBatches(
  batches: readonly KafkaShareStateBatch[],
  startOffset: bigint,
): KafkaShareStateBatch[] {
  return batches.flatMap((batch) => {
    if (startOffset !== -1n && batch.lastOffset < startOffset) {
      return [];
    }
    return startOffset !== -1n && batch.firstOffset < startOffset
      ? [{ ...batch, firstOffset: startOffset }]
      : [{ ...batch }];
  });
}

function replaceStateBatchRange(
  batches: readonly KafkaShareStateBatch[],
  update: KafkaShareStateBatch,
): KafkaShareStateBatch[] {
  const result: KafkaShareStateBatch[] = [];
  let inserted = false;
  for (const batch of batches) {
    if (batch.lastOffset < update.firstOffset) {
      result.push(batch);
      continue;
    }
    if (batch.firstOffset > update.lastOffset) {
      if (!inserted) {
        appendCoalescedStateBatch(result, update);
        inserted = true;
      }
      appendCoalescedStateBatch(result, batch);
      continue;
    }
    if (batch.firstOffset < update.firstOffset) {
      appendCoalescedStateBatch(result, {
        ...batch,
        lastOffset: update.firstOffset - 1n,
      });
    }
    if (!inserted) {
      appendCoalescedStateBatch(result, update);
      inserted = true;
    }
    if (batch.lastOffset > update.lastOffset) {
      appendCoalescedStateBatch(result, {
        ...batch,
        firstOffset: update.lastOffset + 1n,
      });
    }
  }
  if (!inserted) {
    appendCoalescedStateBatch(result, update);
  }
  return result;
}

function appendCoalescedStateBatch(result: KafkaShareStateBatch[], batch: KafkaShareStateBatch): void {
  const previous = result.at(-1);
  if (previous && previous.lastOffset + 1n === batch.firstOffset &&
    previous.deliveryState === batch.deliveryState && previous.deliveryCount === batch.deliveryCount) {
    result[result.length - 1] = { ...previous, lastOffset: batch.lastOffset };
    return;
  }
  result.push(batch);
}
