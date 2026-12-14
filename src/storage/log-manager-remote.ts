import { KafkaLogManagerRecovery } from './log-manager-recovery.js';
import {
  type KafkaMetadataRecord,
  KafkaMetadataCommitTimeoutError,
  type KafkaPartitionLog,
  KafkaProtocolError,
  defaultLogRetentionBytes,
  defaultLogRetentionMs,
  emitKafkaLog,
  generateKafkaUuid,
  topicConfigInt64,
} from './log-manager-internal.js';
import {
  cloneRemoteLogSegmentMetadata,
  remoteLogPartitionKey,
  remoteLogSegmentKey,
  remoteLogSegmentMetadataFromRecord,
  remoteLogSegmentMetadataRecord,
  remoteLogSegmentMetadataSnapshotRecords,
  remoteSegmentRangeKey,
  remoteSegmentRetentionDeleteCount,
  remoteSegmentUploadEligible,
  sameRemoteLogSegmentContents,
  sameRemoteSegmentVersion,
} from './log-manager-application-utils.js';
import {
  isValidKafkaRemoteLogSegmentStateTransition,
  kafkaRemoteLogSegmentContainsOffsetForEpoch,
  validateKafkaRemoteLogSegmentMetadata,
  validateKafkaRemoteLogSegmentMetadataUpdate,
  validateKafkaRemoteLogSegmentIdentity,
  validateKafkaRemoteLogSegmentScope,
  type KafkaRemoteLogSegmentMetadata,
  type KafkaRemoteLogSegmentMetadataUpdate,
} from './remote-log-metadata.js';
import type { KafkaRemoteLogSegmentScope } from './remote-log-storage.js';
import type {
  KafkaRemoteLogSegmentRecord,
  KafkaRemoteLogSegmentUpdateRecord,
} from '../protocol/metadata-record.js';
import { KafkaRemoteLogSegmentTransferManager } from './remote-log-transfer.js';
import { fetchKafkaRemoteLogSegments, type KafkaRemoteLogFetchResult } from './remote-log-fetch.js';
import { compareOrderedScalars } from '../utils/comparison.js';

export abstract class KafkaLogManagerRemote extends KafkaLogManagerRecovery {
  private remoteLogSegmentTransferManagerValue: KafkaRemoteLogSegmentTransferManager | undefined;
  private remoteTopicDeleteWarningAt = 0;

  async fetchRemotePartition(
    topicName: string,
    partition: number,
    options: {
      readonly offset: bigint;
      readonly maxOffset: bigint;
      readonly maxBytes: number;
      readonly allowOversizedFirstBatch: boolean;
      readonly isolationLevel: 0 | 1;
      readonly maxFirstBatchBytes: number;
      readonly log: KafkaPartitionLog;
    },
  ): Promise<KafkaRemoteLogFetchResult | undefined> {
    const provider = this.options.remoteLogStorageProvider;
    if (!provider) {
      return undefined;
    }
    const topicId = this.topicIds.get(topicName);
    if (!topicId) {
      return undefined;
    }
    const scope: KafkaRemoteLogSegmentScope = {
      clusterId: this.clusterId,
      topicId,
      partition,
    };
    const [metadata, storedSegments] = await Promise.all([
      this.listRemoteLogSegments(scope),
      provider.listSegments(scope),
    ]);
    return fetchKafkaRemoteLogSegments({
      provider,
      scope,
      metadata,
      storedSegments,
      offset: options.offset,
      localLogStartOffset: options.log.localLogStartOffset,
      maxOffset: options.maxOffset,
      maxBytes: options.maxBytes,
      allowOversizedFirstBatch: options.allowOversizedFirstBatch,
      isolationLevel: options.isolationLevel,
      maxFirstBatchBytes: options.maxFirstBatchBytes,
      highWatermark: options.log.highWatermark,
      lastStableOffset: options.log.lastStableOffset,
      logStartOffset: options.log.logStartOffset,
    });
  }

  protected getRemoteLogSegmentTransferManager(): KafkaRemoteLogSegmentTransferManager | undefined {
    const storage = this.options.remoteLogStorageProvider;
    if (!storage) {
      return undefined;
    }
    this.remoteLogSegmentTransferManagerValue ??= new KafkaRemoteLogSegmentTransferManager(storage, this);
    return this.remoteLogSegmentTransferManagerValue;
  }

  private canCommitRemoteLogMetadata(): boolean {
    return this.isLocalSingleVoter(this.controllerVotersValue) || this.options.isMetadataLeader?.() === true;
  }

  protected async cleanupRemoteLocalSegments(
    topicName: string,
    partition: number,
    log: KafkaPartitionLog,
  ): Promise<void> {
    const provider = this.options.remoteLogStorageProvider;
    const topicId = this.topicIds.get(topicName);
    if (!provider || !topicId) {
      return;
    }
    const scope: KafkaRemoteLogSegmentScope = {
      clusterId: this.clusterId,
      topicId,
      partition,
    };
    const [metadata, storedSegments] = await Promise.all([
      this.listRemoteLogSegments(scope),
      provider.listSegments(scope),
    ]);
    const storedKeys = new Set(storedSegments.map((segment) =>
      JSON.stringify([segment.clusterId, segment.topicId, segment.partition, segment.segmentId,
        segment.baseOffset.toString(), segment.endOffset.toString()])));
    const remoteSegments = metadata
      .filter((segment) => segment.clusterId === scope.clusterId && segment.topicId === scope.topicId &&
        segment.partition === scope.partition && segment.state === 'COPY_SEGMENT_FINISHED' &&
        storedKeys.has(JSON.stringify([segment.clusterId, segment.topicId, segment.partition, segment.segmentId,
          segment.startOffset.toString(), segment.endOffset.toString()])))
      .map((segment) => ({ baseOffset: segment.startOffset, endOffset: segment.endOffset }));
    await log.cleanupLocalSegments(remoteSegments);
  }

  protected async cleanupExpiredRemoteLogSegments(
    topicName: string,
    partition: number,
    log: KafkaPartitionLog,
  ): Promise<void> {
    const provider = this.options.remoteLogStorageProvider;
    const transferManager = this.getRemoteLogSegmentTransferManager();
    const topicId = this.topicIds.get(topicName);
    if (!provider || !transferManager || !topicId || !this.canCommitRemoteLogMetadata()) {
      return;
    }
    const scope: KafkaRemoteLogSegmentScope = {
      clusterId: this.clusterId,
      topicId,
      partition,
    };
    let metadata = await this.listRemoteLogSegments(scope);
    for (const segment of metadata) {
      const retiredByLogStart = segment.state === 'COPY_SEGMENT_FINISHED' &&
        segment.endOffset < log.logStartOffset;
      const retryingDelete = segment.state === 'DELETE_SEGMENT_STARTED';
      if (!retiredByLogStart && !retryingDelete) {
        continue;
      }
      await transferManager.deleteSegment({
        ...scope,
        segmentId: segment.segmentId,
        baseOffset: segment.startOffset,
      }, this.options.nodeId);
    }
    const [currentMetadata, storedSegments] = await Promise.all([
      this.listRemoteLogSegments(scope),
      provider.listSegments(scope),
    ]);
    metadata = currentMetadata;
    const storedKeys = new Set(storedSegments.map((segment) => JSON.stringify([
      segment.clusterId,
      segment.topicId,
      segment.partition,
      segment.segmentId,
      segment.baseOffset.toString(),
      segment.endOffset.toString(),
    ])));
    const sorted = metadata
      .filter((segment) => segment.clusterId === scope.clusterId && segment.topicId === scope.topicId &&
        segment.partition === scope.partition && segment.state === 'COPY_SEGMENT_FINISHED' &&
        segment.endOffset >= segment.startOffset && segment.endOffset < log.lastStableOffset &&
        storedKeys.has(JSON.stringify([
          segment.clusterId,
          segment.topicId,
          segment.partition,
          segment.segmentId,
          segment.startOffset.toString(),
          segment.endOffset.toString(),
        ])))
      .sort((left, right) => compareOrderedScalars(left.startOffset, right.startOffset));
    const candidates: typeof sorted = [];
    let nextOffset = log.logStartOffset;
    for (const segment of sorted) {
      if (segment.endOffset < nextOffset) {
        continue;
      }
      if (segment.startOffset > nextOffset) {
        break;
      }
      candidates.push(segment);
      nextOffset = segment.endOffset + 1n;
    }
    if (candidates.length === 0) {
      return;
    }

    const configs = this.getTopicConfigValues(topicName);
    const retentionMs = topicConfigInt64(
      configs,
      'retention.ms',
      this.options.logRetentionMs ?? defaultLogRetentionMs,
    );
    const retentionBytes = topicConfigInt64(
      configs,
      'retention.bytes',
      this.options.logRetentionBytes ?? defaultLogRetentionBytes,
    );
    const deleteCount = remoteSegmentRetentionDeleteCount(
      candidates,
      log,
      retentionMs,
      retentionBytes,
      BigInt(Date.now()),
    );
    if (deleteCount === 0) {
      return;
    }
    const expired = candidates.slice(0, deleteCount);
    const targetOffset = expired.at(-1)?.endOffset;
    if (targetOffset === undefined || targetOffset + 1n <= log.logStartOffset) {
      return;
    }
    await log.advanceLogStartOffset(targetOffset + 1n);
    for (const segment of expired) {
      await transferManager.deleteSegment({
        ...scope,
        segmentId: segment.segmentId,
        baseOffset: segment.startOffset,
      }, this.options.nodeId);
    }
  }

  protected async cleanupDeletedRemoteLogSegments(): Promise<void> {
    const transferManager = this.getRemoteLogSegmentTransferManager();
    if (!transferManager || !this.canCommitRemoteLogMetadata()) {
      return;
    }
    const activeTopicIds = new Set(this.topicNamesById.keys());
    const deleteDisabledRemoteTopicIds = new Set([...this.topicNamesById]
      .filter(([, topicName]) => {
        if (!this.isTopicMetadataCommitted(topicName)) {
          return false;
        }
        const configs = this.getTopicConfigValues(topicName);
        return configs.get('remote.storage.enable')?.trim().toLowerCase() !== 'true' &&
          configs.get('remote.log.delete.on.disable')?.trim().toLowerCase() === 'true';
      })
      .map(([topicId]) => topicId));
    const uncommittedDeleteIds = new Set([...this.pendingTopicDeletes]
      .filter(([, deletion]) => deletion.offset > this.metadataLogHighWatermarkValue)
      .map(([topicId]) => topicId));
    let segmentsVisited = 0;
    for (const history of this.remoteLogSegmentHistory.values()) {
      const metadata = this.committedRemoteLogSegmentMetadata(history);
      if (!metadata || (activeTopicIds.has(metadata.topicId) &&
        !deleteDisabledRemoteTopicIds.has(metadata.topicId)) || uncommittedDeleteIds.has(metadata.topicId) ||
        metadata.state === 'DELETE_SEGMENT_FINISHED') {
        continue;
      }
      if (segmentsVisited > 0 && segmentsVisited % 64 === 0) {
        await new Promise<void>((resolve) => setImmediate(resolve));
      }
      segmentsVisited += 1;
      try {
        await transferManager.deleteSegment({
          clusterId: metadata.clusterId,
          topicId: metadata.topicId,
          partition: metadata.partition,
          segmentId: metadata.segmentId,
          baseOffset: metadata.startOffset,
        }, this.options.nodeId);
      } catch (cause) {
        const now = Date.now();
        if (now - this.remoteTopicDeleteWarningAt >= 10_000) {
          emitKafkaLog(this.options.onLog, {
            level: 'warn',
            component: 'storage',
            message: 'Kafka remote topic cleanup failed; it will retry on the next storage pass',
            cause,
          });
          this.remoteTopicDeleteWarningAt = now;
        }
      }
    }
  }

  protected async offloadRemoteLogSegments(
    topicName: string,
    partition: number,
    log: KafkaPartitionLog,
  ): Promise<void> {
    const topicId = this.topicIds.get(topicName);
    const transferManager = this.getRemoteLogSegmentTransferManager();
    if (!topicId || !transferManager || !this.canCommitRemoteLogMetadata()) {
      return;
    }
    const scope: KafkaRemoteLogSegmentScope = {
      clusterId: this.clusterId,
      topicId,
      partition,
    };
    const storage = this.options.remoteLogStorageProvider;
    if (!storage) {
      return;
    }
    if (!await this.isReady(scope)) {
      return;
    }

    const initialMetadata = await this.listRemoteLogSegments(scope);
    const storedSegments = await storage.listSegments(scope);
    const desiredSegments: Array<{
      readonly baseOffset: bigint;
      readonly endOffset: bigint;
      readonly segmentSizeBytes: number;
      readonly customMetadata: Uint8Array;
      readonly segmentId?: string;
    }> = [];
    const runtimeConfig = this.topicLogRuntimeConfig(topicName, this.topicConfigs.get(topicName));
    let canStartNewCopies = true;
    await log.withCompletedRemoteLogSegments(async (segment) => {
      const matchingRange = initialMetadata.filter((metadata) =>
        metadata.startOffset === segment.baseOffset && metadata.endOffset === segment.endOffset);
      for (const metadata of matchingRange) {
        if (metadata.state === 'DELETE_SEGMENT_STARTED') {
          await transferManager.deleteSegment({ ...scope, segmentId: metadata.segmentId, baseOffset: metadata.startOffset }, this.options.nodeId);
        }
      }

      const alreadyCopied = matchingRange.find((metadata) =>
        metadata.state === 'COPY_SEGMENT_FINISHED' && sameRemoteSegmentVersion(metadata, segment) &&
        storedSegments.some((stored) => stored.segmentId === metadata.segmentId &&
          stored.baseOffset === metadata.startOffset && stored.endOffset === metadata.endOffset));
      if (alreadyCopied) {
        desiredSegments.push({
          baseOffset: segment.baseOffset,
          endOffset: segment.endOffset,
          segmentSizeBytes: segment.segmentSizeBytes,
          customMetadata: Uint8Array.from(segment.customMetadata),
          segmentId: alreadyCopied.segmentId,
        });
        return;
      }

      const pendingCopy = matchingRange.find((metadata) =>
        metadata.state === 'COPY_SEGMENT_STARTED' && sameRemoteSegmentVersion(metadata, segment));
      const lagSatisfied = remoteSegmentUploadEligible(segment, runtimeConfig, BigInt(Date.now()));
      if (canStartNewCopies && !lagSatisfied) {
        canStartNewCopies = false;
      }
      if (!canStartNewCopies && !pendingCopy) {
        for (const metadata of matchingRange) {
          if (metadata.state === 'COPY_SEGMENT_STARTED') {
            await transferManager.deleteSegment({
              ...scope,
              segmentId: metadata.segmentId,
              baseOffset: metadata.startOffset,
            }, this.options.nodeId);
          }
        }
        desiredSegments.push({
          baseOffset: segment.baseOffset,
          endOffset: segment.endOffset,
          segmentSizeBytes: segment.segmentSizeBytes,
          customMetadata: Uint8Array.from(segment.customMetadata),
        });
        return;
      }

      for (const metadata of matchingRange) {
        if (metadata.state === 'COPY_SEGMENT_STARTED' && metadata !== pendingCopy) {
          await transferManager.deleteSegment({
            ...scope,
            segmentId: metadata.segmentId,
            baseOffset: metadata.startOffset,
          }, this.options.nodeId);
        }
      }
      const now = BigInt(Date.now());
      const latestEventTimestamp = matchingRange.reduce<bigint | undefined>((latest, metadata) =>
        latest === undefined || metadata.eventTimestampMs > latest ? metadata.eventTimestampMs : latest, undefined);
      const copyStarted: KafkaRemoteLogSegmentMetadata = pendingCopy ?? {
        ...scope,
        segmentId: generateKafkaUuid(),
        startOffset: segment.baseOffset,
        endOffset: segment.endOffset,
        maxTimestampMs: segment.maxTimestampMs,
        brokerId: this.options.nodeId,
        eventTimestampMs: latestEventTimestamp !== undefined && latestEventTimestamp >= now
          ? latestEventTimestamp + 1n
          : now,
        segmentSizeBytes: segment.segmentSizeBytes,
        segmentLeaderEpochs: segment.segmentLeaderEpochs,
        transactionIndexEmpty: segment.transactionIndexEmpty,
        customMetadata: Uint8Array.from(segment.customMetadata),
        state: 'COPY_SEGMENT_STARTED',
      };
      const copied = await transferManager.copySegment({
        ...scope,
        segmentId: copyStarted.segmentId,
        baseOffset: segment.baseOffset,
        endOffset: segment.endOffset,
      }, copyStarted, segment.files);
      desiredSegments.push({
        baseOffset: segment.baseOffset,
        endOffset: segment.endOffset,
        segmentSizeBytes: segment.segmentSizeBytes,
        customMetadata: Uint8Array.from(segment.customMetadata),
        segmentId: copied.segmentId,
      });
    });

    const committedMetadata = await this.listRemoteLogSegments(scope);
    const desiredByRange = new Map(desiredSegments.map((segment) => [
      remoteSegmentRangeKey(segment.baseOffset, segment.endOffset),
      segment,
    ]));
    for (const metadata of committedMetadata) {
      if (metadata.state === 'DELETE_SEGMENT_STARTED') {
        await transferManager.deleteSegment({
          ...scope,
          segmentId: metadata.segmentId,
          baseOffset: metadata.startOffset,
        }, this.options.nodeId);
        continue;
      }
      const desired = desiredByRange.get(remoteSegmentRangeKey(metadata.startOffset, metadata.endOffset));
      const matchesDesired = desired !== undefined && desired.segmentId === metadata.segmentId &&
        sameRemoteSegmentVersion(metadata, desired);
      const overlapsDesired = desiredSegments.some((segment) =>
        segment.baseOffset <= metadata.endOffset && metadata.startOffset <= segment.endOffset);
      const outsideLogBounds = metadata.endOffset < log.logStartOffset || metadata.startOffset >= log.logEndOffset;
      if (metadata.state !== 'DELETE_SEGMENT_FINISHED' && !matchesDesired && (overlapsDesired || outsideLogBounds)) {
        await transferManager.deleteSegment({
          ...scope,
          segmentId: metadata.segmentId,
          baseOffset: metadata.startOffset,
        }, this.options.nodeId);
      }
    }
  }

  async addRemoteLogSegmentMetadata(metadata: KafkaRemoteLogSegmentMetadata): Promise<void> {
    validateKafkaRemoteLogSegmentMetadata(metadata);
    if (metadata.clusterId !== this.clusterId || metadata.state !== 'COPY_SEGMENT_STARTED') {
      throw new KafkaProtocolError('Kafka remote log segment metadata must match this cluster and begin with a copy');
    }
    const topicName = this.topicNamesById.get(metadata.topicId);
    if (topicName === undefined || !this.isTopicMetadataCommitted(topicName)) {
      throw new KafkaProtocolError('Kafka remote log segment metadata requires a committed topic');
    }
    await this.enqueueRemoteLogMetadataMutation(async () => {
      const key = remoteLogSegmentKey(metadata);
      const current = this.latestRemoteLogSegmentEntry(key, false);
      if (current) {
        if (!sameRemoteLogSegmentContents(current.metadata, metadata)) {
          throw new KafkaProtocolError('Kafka remote log segment metadata already exists with different contents');
        }
        if (!await this.waitForMetadataHighWatermark(current.endOffset, 30_000)) {
          throw new KafkaMetadataCommitTimeoutError('__remote_log_metadata');
        }
        return;
      }
      await this.appendAndCommitRemoteLogMetadata(remoteLogSegmentMetadataRecord(metadata));
    });
  }

  async updateRemoteLogSegmentMetadata(update: KafkaRemoteLogSegmentMetadataUpdate): Promise<void> {
    validateKafkaRemoteLogSegmentMetadataUpdate(update);
    if (update.clusterId !== this.clusterId) {
      throw new KafkaProtocolError('Kafka remote log segment metadata update belongs to a different cluster');
    }
    await this.enqueueRemoteLogMetadataMutation(async () => {
      const current = this.latestRemoteLogSegmentMetadata(remoteLogSegmentKey(update), false);
      if (!current || update.eventTimestampMs < current.eventTimestampMs ||
        !isValidKafkaRemoteLogSegmentStateTransition(current.state, update.state)) {
        throw new KafkaProtocolError('Kafka remote log segment metadata update has no valid lifecycle transition');
      }
      const record: KafkaRemoteLogSegmentUpdateRecord = {
        type: 'remote-log-segment-update',
        clusterId: update.clusterId,
        topicId: update.topicId,
        partition: update.partition,
        segmentId: update.segmentId,
        eventTimestampMs: update.eventTimestampMs,
        brokerId: update.brokerId,
        ...(update.customMetadata === undefined ? {} : {
          customMetadata: update.customMetadata === null ? null : Uint8Array.from(update.customMetadata),
        }),
        state: update.state,
      };
      await this.appendAndCommitRemoteLogMetadata(record);
    });
  }

  async getRemoteLogSegmentMetadata(
    scope: KafkaRemoteLogSegmentScope,
    leaderEpoch: number,
    offset: bigint,
  ): Promise<KafkaRemoteLogSegmentMetadata | undefined> {
    this.assertOpen();
    this.validateRemoteLogScope(scope);
    if (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < 0 || leaderEpoch > 0x7fff_ffff ||
      typeof offset !== 'bigint' || offset < 0n || offset > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError('Kafka remote log segment lookup offset or leader epoch is invalid');
    }
    const matches = (await this.listRemoteLogSegments(scope, leaderEpoch))
      .filter((metadata) => kafkaRemoteLogSegmentContainsOffsetForEpoch(metadata, leaderEpoch, offset));
    matches.sort((left, right) => compareOrderedScalars(right.startOffset, left.startOffset) ||
      compareOrderedScalars(right.eventTimestampMs, left.eventTimestampMs) ||
      left.segmentId.localeCompare(right.segmentId));
    return matches[0] && cloneRemoteLogSegmentMetadata(matches[0]);
  }

  async getRemoteLogSegmentMetadataById(
    identity: Pick<KafkaRemoteLogSegmentMetadata, 'clusterId' | 'topicId' | 'partition' | 'segmentId'>,
  ): Promise<KafkaRemoteLogSegmentMetadata | undefined> {
    this.assertOpen();
    validateKafkaRemoteLogSegmentIdentity(identity);
    this.validateRemoteLogScope(identity);
    const metadata = this.latestRemoteLogSegmentMetadata(remoteLogSegmentKey(identity), true);
    return metadata && cloneRemoteLogSegmentMetadata(metadata);
  }

  async listRemoteLogSegments(
    scope: KafkaRemoteLogSegmentScope,
    leaderEpoch?: number,
  ): Promise<readonly KafkaRemoteLogSegmentMetadata[]> {
    this.assertOpen();
    this.validateRemoteLogScope(scope);
    if (leaderEpoch !== undefined && (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < 0 ||
      leaderEpoch > 0x7fff_ffff)) {
      throw new KafkaProtocolError('Kafka remote log segment leader epoch is invalid');
    }
    const segments: KafkaRemoteLogSegmentMetadata[] = [];
    const keys = this.remoteLogSegmentKeysByPartition.get(remoteLogPartitionKey(scope));
    for (const key of keys ?? []) {
      const history = this.remoteLogSegmentHistory.get(key);
      if (!history) {
        continue;
      }
      const metadata = this.committedRemoteLogSegmentMetadata(history);
      if (!metadata || metadata.clusterId !== scope.clusterId || metadata.topicId !== scope.topicId ||
        metadata.partition !== scope.partition || metadata.state === 'DELETE_SEGMENT_FINISHED' ||
        (leaderEpoch !== undefined && !metadata.segmentLeaderEpochs.some((entry) => entry.epoch === leaderEpoch))) {
        continue;
      }
      segments.push(cloneRemoteLogSegmentMetadata(metadata));
    }
    segments.sort((left, right) => compareOrderedScalars(left.startOffset, right.startOffset) ||
      left.segmentId.localeCompare(right.segmentId));
    return segments;
  }

  async isReady(scope: KafkaRemoteLogSegmentScope): Promise<boolean> {
    this.assertOpen();
    this.validateRemoteLogScope(scope);
    const topicName = this.topicNamesById.get(scope.topicId);
    return topicName !== undefined && this.isTopicMetadataCommitted(topicName) &&
      this.partitionMetadata.get(topicName)?.has(scope.partition) === true;
  }

  async nextSegmentWithTxnIndex(
    scope: KafkaRemoteLogSegmentScope,
    leaderEpoch: number,
    offset: bigint,
  ): Promise<KafkaRemoteLogSegmentMetadata | undefined> {
    return this.getRemoteLogSegmentMetadata(scope, leaderEpoch, offset);
  }

  async remoteLogSize(scope: KafkaRemoteLogSegmentScope, leaderEpoch: number): Promise<bigint> {
    const segments = await this.listRemoteLogSegments(scope, leaderEpoch);
    const newestFinished = new Map<string, KafkaRemoteLogSegmentMetadata>();
    for (const metadata of segments) {
      if (metadata.state !== 'COPY_SEGMENT_FINISHED') {
        continue;
      }
      const key = remoteSegmentRangeKey(metadata.startOffset, metadata.endOffset);
      const current = newestFinished.get(key);
      if (!current || metadata.eventTimestampMs > current.eventTimestampMs ||
        (metadata.eventTimestampMs === current.eventTimestampMs && metadata.segmentId > current.segmentId)) {
        newestFinished.set(key, metadata);
      }
    }
    return [...newestFinished.values()].reduce((total, metadata) =>
      total + BigInt(metadata.segmentSizeBytes), 0n);
  }

  async highestOffsetForEpoch(scope: KafkaRemoteLogSegmentScope, leaderEpoch: number): Promise<bigint | undefined> {
    const segments = await this.listRemoteLogSegments(scope, leaderEpoch);
    let highestOffset: bigint | undefined;
    for (const metadata of segments) {
      if (metadata.state !== 'COPY_SEGMENT_FINISHED') {
        continue;
      }
      const epochIndex = metadata.segmentLeaderEpochs.findIndex((entry) => entry.epoch === leaderEpoch);
      if (epochIndex < 0) {
        continue;
      }
      const epochStartOffset = metadata.segmentLeaderEpochs[epochIndex]?.startOffset;
      if (epochStartOffset === undefined) {
        continue;
      }
      const nextEpochStart = metadata.segmentLeaderEpochs[epochIndex + 1]?.startOffset;
      const epochEndOffset = nextEpochStart === undefined || nextEpochStart > metadata.endOffset
        ? metadata.endOffset
        : nextEpochStart - 1n;
      if (epochEndOffset >= epochStartOffset &&
        (highestOffset === undefined || epochEndOffset > highestOffset)) {
        highestOffset = epochEndOffset;
      }
    }
    return highestOffset;
  }

  private validateRemoteLogScope(scope: KafkaRemoteLogSegmentScope): void {
    validateKafkaRemoteLogSegmentScope(scope);
    if (scope.clusterId !== this.clusterId) {
      throw new KafkaProtocolError('Kafka remote log segment scope belongs to a different cluster');
    }
  }

  private latestRemoteLogSegmentMetadata(key: string, committedOnly: boolean): KafkaRemoteLogSegmentMetadata | undefined {
    return this.latestRemoteLogSegmentEntry(key, committedOnly)?.metadata;
  }

  private latestRemoteLogSegmentEntry(
    key: string,
    committedOnly: boolean,
  ): { readonly metadata: KafkaRemoteLogSegmentMetadata; readonly endOffset: bigint } | undefined {
    const history = this.remoteLogSegmentHistory.get(key);
    if (!history) {
      return undefined;
    }
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && (!committedOnly || entry.endOffset <= this.committedMetadataViewOffset)) {
        return entry;
      }
    }
    return undefined;
  }

  private committedRemoteLogSegmentMetadata(
    history: readonly { readonly metadata: KafkaRemoteLogSegmentMetadata; readonly endOffset: bigint }[],
  ): KafkaRemoteLogSegmentMetadata | undefined {
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const entry = history[index];
      if (entry && entry.endOffset <= this.committedMetadataViewOffset) {
        return entry.metadata;
      }
    }
    return undefined;
  }

  private enqueueRemoteLogMetadataMutation<T>(operation: () => Promise<T>): Promise<T> {
    const next = this.remoteLogMetadataTail.then(operation);
    this.remoteLogMetadataTail = next.then(() => undefined, () => undefined);
    return next;
  }

  private async appendAndCommitRemoteLogMetadata(record: KafkaMetadataRecord): Promise<void> {
    this.assertOpen();
    if (!this.isLocalSingleVoter(this.controllerVotersValue) && this.options.isMetadataLeader?.() !== true) {
      throw new KafkaProtocolError('Kafka remote log metadata updates require the active metadata leader');
    }
    const endOffset = await this.appendMetadataRecords([record]);
    this.applyMetadataRecord(record, endOffset);
    if (!await this.waitForMetadataHighWatermark(endOffset, 30_000)) {
      throw new KafkaMetadataCommitTimeoutError('__remote_log_metadata');
    }
  }

  protected applyRemoteLogSegmentMetadataRecord(
    record: KafkaRemoteLogSegmentRecord | KafkaRemoteLogSegmentUpdateRecord,
    endOffset: bigint,
  ): void {
    const key = remoteLogSegmentKey(record);
    const history = this.remoteLogSegmentHistory.get(key) ?? [];
    const current = history.at(-1)?.metadata;
    if (record.type === 'remote-log-segment') {
      const metadata = remoteLogSegmentMetadataFromRecord(record);
      validateKafkaRemoteLogSegmentMetadata(metadata);
      if (metadata.clusterId !== this.clusterId || metadata.state !== 'COPY_SEGMENT_STARTED' || current) {
        throw new KafkaProtocolError('Kafka metadata log contains an invalid remote segment creation');
      }
      history.push({ metadata, endOffset });
      let partitionKeys = this.remoteLogSegmentKeysByPartition.get(remoteLogPartitionKey(metadata));
      if (!partitionKeys) {
        partitionKeys = new Set();
        this.remoteLogSegmentKeysByPartition.set(remoteLogPartitionKey(metadata), partitionKeys);
      }
      partitionKeys.add(key);
    } else {
      const update: KafkaRemoteLogSegmentMetadataUpdate = {
        clusterId: record.clusterId,
        topicId: record.topicId,
        partition: record.partition,
        segmentId: record.segmentId,
        eventTimestampMs: record.eventTimestampMs,
        brokerId: record.brokerId,
        ...(record.customMetadata === undefined ? {} : { customMetadata: record.customMetadata }),
        state: record.state as KafkaRemoteLogSegmentMetadataUpdate['state'],
      };
      validateKafkaRemoteLogSegmentMetadataUpdate(update);
      if (!current || current.clusterId !== this.clusterId ||
        update.eventTimestampMs < current.eventTimestampMs ||
        !isValidKafkaRemoteLogSegmentStateTransition(current.state, update.state)) {
        throw new KafkaProtocolError('Kafka metadata log contains an invalid remote segment state update');
      }
      let customMetadata = current.customMetadata;
      if (update.customMetadata === null) {
        customMetadata = undefined;
      } else if (update.customMetadata !== undefined) {
        customMetadata = Uint8Array.from(update.customMetadata);
      }
      const metadata: KafkaRemoteLogSegmentMetadata = {
        clusterId: current.clusterId,
        topicId: current.topicId,
        partition: current.partition,
        segmentId: current.segmentId,
        startOffset: current.startOffset,
        endOffset: current.endOffset,
        maxTimestampMs: current.maxTimestampMs,
        brokerId: update.brokerId,
        eventTimestampMs: update.eventTimestampMs,
        segmentSizeBytes: current.segmentSizeBytes,
        segmentLeaderEpochs: current.segmentLeaderEpochs,
        transactionIndexEmpty: current.transactionIndexEmpty,
        ...(customMetadata === undefined ? {} : { customMetadata }),
        state: update.state,
      };
      validateKafkaRemoteLogSegmentMetadata(metadata);
      history.push({ metadata, endOffset });
    }
    this.remoteLogSegmentHistory.set(key, history);
  }

  protected override *metadataImageRecords(): Generator<KafkaMetadataRecord> {
    yield* super.metadataImageRecords();
    const remoteSegments = [...this.remoteLogSegmentHistory.values()]
      .map((history) => this.committedRemoteLogSegmentMetadata(history))
      .filter((metadata): metadata is KafkaRemoteLogSegmentMetadata => metadata !== undefined)
      .sort((left, right) => {
        const clusterOrder = left.clusterId.localeCompare(right.clusterId);
        if (clusterOrder !== 0) {
          return clusterOrder;
        }
        const topicOrder = left.topicId.localeCompare(right.topicId);
        if (topicOrder !== 0) {
          return topicOrder;
        }
        if (left.partition !== right.partition) {
          return left.partition - right.partition;
        }
        if (left.startOffset !== right.startOffset) {
          return left.startOffset < right.startOffset ? -1 : 1;
        }
        return left.segmentId.localeCompare(right.segmentId);
      });
    for (const metadata of remoteSegments) {
      yield* remoteLogSegmentMetadataSnapshotRecords(metadata);
    }
  }

}
