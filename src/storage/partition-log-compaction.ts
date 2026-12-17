import { type AbortedTransaction, type CleanableCompactionPlan, type CleanableCompactionSegment, type CompactedSegmentRemovals, KafkaProtocolError, type LatestCompactedRecord, type LogSegment, type StableCompactionSegment, type StoredBatch, compareBigIntOffsets, createLogSegment, decodeRecordSetWithPosition, dirname, firstBigIntOffsetAtOrAfter, open } from './partition-log-internal.js';
import { PartitionLogAppend } from './partition-log-append.js';

interface KafkaLocalRemoteSegment {
  readonly baseOffset: bigint;
  readonly endOffset: bigint;
  readonly customMetadata?: Uint8Array;
}

export class PartitionLogCompaction extends PartitionLogAppend {
  advanceLogStartOffset(offset: bigint): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.advanceLogStartOffset(offset));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (offset < 0n) {
      return Promise.reject(new KafkaProtocolError('Kafka log start offset must be non-negative'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(() => this.advanceLogStartOffsetInOrder(offset));
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  /** @internal */
  advanceLocalLogStartOffset(offset: bigint): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.advanceLocalLogStartOffset(offset));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (typeof offset !== 'bigint' || offset < 0n) {
      return Promise.reject(new KafkaProtocolError('Kafka local log start offset must be non-negative'));
    }
    if (!this.runtimeConfig.remoteStorageEnabled) {
      return Promise.reject(new KafkaProtocolError('Kafka local log start offset requires remote storage'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(() => this.advanceLocalLogStartOffsetInOrder(offset));
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  cleanupExpiredSegments(nowMs = Date.now()): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.cleanupExpiredSegments(nowMs));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (!Number.isSafeInteger(nowMs) || nowMs < 0) {
      return Promise.reject(new KafkaProtocolError('Kafka retention check time must be a non-negative safe integer'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(() => this.cleanupExpiredSegmentsInOrder(nowMs));
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  cleanupLocalSegments(
    remoteSegments: readonly KafkaLocalRemoteSegment[],
    nowMs = Date.now(),
  ): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.cleanupLocalSegments(remoteSegments, nowMs));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (!Number.isSafeInteger(nowMs) || nowMs < 0 || !Array.isArray(remoteSegments) ||
      remoteSegments.some((segment) => !segment || typeof segment.baseOffset !== 'bigint' ||
        typeof segment.endOffset !== 'bigint' || segment.baseOffset < 0n || segment.endOffset < segment.baseOffset ||
        (segment.customMetadata !== undefined && !(segment.customMetadata instanceof Uint8Array)))) {
      return Promise.reject(new KafkaProtocolError('Kafka local retention input is invalid'));
    }
    if (!this.runtimeConfig.remoteStorageEnabled) {
      return Promise.resolve();
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(() => this.cleanupLocalSegmentsInOrder(remoteSegments, nowMs));
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  /** @internal */
  protected async cleanupExpiredSegmentsInOrder(nowMs: number): Promise<void> {
    await this.highWatermarkTail;
    const candidates = await this.collectRetainableSegments();
    if (candidates.length === 0) {
      return;
    }
    const timeExpiredCount = this.countTimeExpiredSegments(candidates, nowMs);
    const sizeExpiredCount = this.countSizeExpiredSegments(candidates);
    const deleteCount = Math.max(timeExpiredCount, sizeExpiredCount);
    const targetOffset = candidates[deleteCount - 1]?.endOffset;
    if (targetOffset !== undefined && targetOffset >= this.logStartOffsetValue) {
      await this.advanceLogStartOffsetInOrder(targetOffset);
    }
  }

  /** @internal */
  protected async collectRetainableSegments(): Promise<Array<{ readonly segment: LogSegment; readonly endOffset: bigint }>> {
    const inactiveSegments = this.segments.slice(0, -1);
    const candidates: Array<{ readonly segment: LogSegment; readonly endOffset: bigint }> = [];
    const openTransactionOffsets = Array.from(
      this.ongoingTransactions.values(),
      ({ firstOffset }) => firstOffset,
    ).sort(compareBigIntOffsets);
    let nextOpenTransactionIndex = 0;
    const batchIterator = this.batches[Symbol.iterator]();
    let nextBatch = batchIterator.next();
    for (let segmentIndex = 0; segmentIndex < inactiveSegments.length; segmentIndex += 1) {
      const segment = inactiveSegments[segmentIndex];
      if (!segment) {
        continue;
      }
      if (segmentIndex > 0 && segmentIndex % 64 === 0) {
        await new Promise<void>((resolve) => setImmediate(resolve));
      }
      let lastBatch: StoredBatch | undefined;
      while (!nextBatch.done && nextBatch.value.segmentBaseOffset < segment.baseOffset) {
        nextBatch = batchIterator.next();
      }
      while (!nextBatch.done && nextBatch.value.segmentBaseOffset === segment.baseOffset) {
        lastBatch = nextBatch.value;
        nextBatch = batchIterator.next();
      }
      if (!lastBatch || lastBatch.endOffset > this.highWatermarkValue) {
        break;
      }
      nextOpenTransactionIndex = firstBigIntOffsetAtOrAfter(
        openTransactionOffsets,
        nextOpenTransactionIndex,
        segment.baseOffset,
      );
      const nextOpenTransactionOffset = openTransactionOffsets[nextOpenTransactionIndex];
      if (nextOpenTransactionOffset !== undefined && nextOpenTransactionOffset < lastBatch.endOffset) {
        break;
      }
      candidates.push({ segment, endOffset: lastBatch.endOffset });
    }
    return candidates;
  }

  /** @internal */
  protected countTimeExpiredSegments(
    candidates: readonly { readonly segment: LogSegment; readonly endOffset: bigint }[],
    nowMs: number,
    retentionMs = this.runtimeConfig.retentionMs,
  ): number {
    if (retentionMs < 0n) {
      return 0;
    }
    const timeThreshold = BigInt(nowMs) - retentionMs;
    let count = 0;
    for (const { segment } of candidates) {
      const segmentTimestamp = segment.maxTimestampSoFar >= 0n
        ? segment.maxTimestampSoFar
        : BigInt(segment.createdAtMs);
      if (segmentTimestamp >= timeThreshold) {
        break;
      }
      count += 1;
    }
    return count;
  }

  /** @internal */
  protected countSizeExpiredSegments(
    candidates: readonly { readonly segment: LogSegment; readonly endOffset: bigint }[],
    retentionBytes = this.runtimeConfig.retentionBytes,
  ): number {
    if (retentionBytes < 0n) {
      return 0;
    }
    let excessBytes = this.segments.reduce((total, segment) => total + BigInt(segment.size), 0n) -
      retentionBytes;
    let count = 0;
    for (const { segment } of candidates) {
      if (excessBytes < BigInt(segment.size)) {
        break;
      }
      excessBytes -= BigInt(segment.size);
      count += 1;
    }
    return count;
  }

  /** @internal */
  protected async cleanupLocalSegmentsInOrder(
    remoteSegments: readonly KafkaLocalRemoteSegment[],
    nowMs: number,
  ): Promise<void> {
    await this.highWatermarkTail;
    const remoteRanges = new Map(remoteSegments.map((segment) =>
      [`${segment.baseOffset}:${segment.endOffset}`, segment]));
    const remotelyStoredCandidates: Array<{ readonly segment: LogSegment; readonly endOffset: bigint }> = [];
    for (const candidate of await this.collectRetainableSegments()) {
      const remote = remoteRanges.get(`${candidate.segment.baseOffset}:${candidate.endOffset - 1n}`);
      if (!remote) {
        break;
      }
      if (remote.customMetadata) {
        const stat = await candidate.segment.file.stat({ bigint: true });
        if (!this.remoteSegmentFingerprint(candidate.segment, stat).equals(Buffer.from(remote.customMetadata))) {
          break;
        }
      }
      remotelyStoredCandidates.push(candidate);
    }
    if (remotelyStoredCandidates.length === 0) {
      return;
    }
    const timeExpiredCount = this.countTimeExpiredSegments(
      remotelyStoredCandidates,
      nowMs,
      this.runtimeConfig.localRetentionMs,
    );
    const sizeExpiredCount = this.countSizeExpiredSegments(
      remotelyStoredCandidates,
      this.runtimeConfig.localRetentionBytes,
    );
    const deleteCount = Math.max(timeExpiredCount, sizeExpiredCount);
    const targetOffset = remotelyStoredCandidates[deleteCount - 1]?.endOffset;
    if (targetOffset === undefined || targetOffset <= this.localLogStartOffsetValue) {
      return;
    }
    if (!this.localLogStartOffsetCheckpointLoaded && this.localLogStartOffsetValue > this.logStartOffsetValue) {
      await this.writeLogStartOffset(this.logStartOffsetValue);
    }
    if (targetOffset > this.stateSnapshotOffset) {
      await this.advanceStateSnapshot(targetOffset, true);
    }
    await this.writeLocalLogStartOffset(targetOffset);
    this.localLogStartOffsetValue = targetOffset;
    await Promise.allSettled(this.readOperations);
    await this.pruneSegmentsBeforeLogStart(targetOffset);
  }

  /** @internal */
  protected async advanceLocalLogStartOffsetInOrder(offset: bigint): Promise<void> {
    await this.highWatermarkTail;
    if (offset <= this.localLogStartOffset) {
      return;
    }
    if (offset > this.highWatermarkValue || offset > this.nextOffsetValue) {
      throw new KafkaProtocolError('Kafka local log start offset must be within the stable log bounds');
    }
    if (offset > this.stateSnapshotOffset) {
      await this.advanceStateSnapshot(offset, true);
    }
    await this.writeLocalLogStartOffset(offset);
    this.localLogStartOffsetValue = offset;
    await Promise.allSettled(this.readOperations);
    await this.pruneSegmentsBeforeLogStart(offset);
  }

  compactSegments(deleteRetentionMs: bigint, nowMs = Date.now()): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.compactSegments(deleteRetentionMs, nowMs));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (deleteRetentionMs < 0n || deleteRetentionMs > 0x7fff_ffff_ffff_ffffn ||
      !Number.isSafeInteger(nowMs) || nowMs < 0) {
      return Promise.reject(new KafkaProtocolError('Kafka compaction limits must be non-negative and within range'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(() => this.compactSegmentsInOrder(deleteRetentionMs, nowMs));
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  /** @internal */
  protected async compactSegmentsInOrder(deleteRetentionMs: bigint, nowMs: number): Promise<void> {
    await this.highWatermarkTail;
    await this.rollActiveSegmentWhenCompactionLagExpired(nowMs);
    const stableOffset = this.lastStableOffset < this.highWatermarkValue
      ? this.lastStableOffset
      : this.highWatermarkValue;
    const completedSegments = this.completedSegmentsAt(stableOffset);
    if (completedSegments.length === 0) {
      return;
    }
    await this.reconcileCleanerOffset();
    const plan = this.createCleanableCompactionPlan(completedSegments, nowMs);
    if (!plan.shouldCompact || plan.segments.length === 0 || plan.cleanableBytes === 0n) {
      return;
    }
    const cleanThroughOffset = plan.segments.at(-1)?.batches.at(-1)?.endOffset;
    if (cleanThroughOffset === undefined) {
      throw new KafkaProtocolError(`Kafka log ${this.options.path} has an empty cleanable segment`);
    }
    // New updates can make records in the previously cleaned prefix obsolete.
    const cleanPrefix = completedSegments.filter(({ endOffset }) => endOffset <= cleanThroughOffset);
    await Promise.allSettled(this.readOperations);
    const latestByKey = await this.latestStableRecordByKey(cleanThroughOffset);
    const deleteHorizonMs = this.deleteHorizonFor(nowMs, deleteRetentionMs);
    const changedSegments = await this.rewriteCleanableSegments(cleanPrefix, latestByKey, nowMs, deleteHorizonMs);
    if (changedSegments.length > 0) {
      this.rebuildSegmentIndexes();
      await this.persistIndexesBestEffort(changedSegments, this.runtimeConfig.fileDeleteDelayMs);
    }
    await this.advanceCleanerOffset(plan.segments);
  }

  /** @internal */
  protected async rollActiveSegmentWhenCompactionLagExpired(nowMs: number): Promise<void> {
    const activeSegment = this.activeSegment;
    if (!this.runtimeConfig.compactionEnabled || !activeSegment || activeSegment.size === 0) {
      return;
    }
    const firstBatchTimestamp = activeSegment.firstBatchTimestamp ?? BigInt(activeSegment.createdAtMs);
    if (BigInt(nowMs) - firstBatchTimestamp >= this.runtimeConfig.maxCompactionLagMs) {
      await this.rollActiveSegmentForCompaction();
    }
  }

  /** @internal */
  protected completedSegmentsAt(stableOffset: bigint): StableCompactionSegment[] {
    const batchesBySegment = new Map<bigint, StoredBatch[]>();
    for (const batch of this.batches) {
      const segmentBatches = batchesBySegment.get(batch.segmentBaseOffset) ?? [];
      segmentBatches.push(batch);
      batchesBySegment.set(batch.segmentBaseOffset, segmentBatches);
    }
    const completedSegments: StableCompactionSegment[] = [];
    for (const segment of this.segments.slice(0, -1)) {
      const batches = batchesBySegment.get(segment.baseOffset) ?? [];
      const lastBatch = batches[batches.length - 1];
      if (!lastBatch || lastBatch.endOffset > stableOffset) {
        break;
      }
      completedSegments.push({ segment, batches, endOffset: lastBatch.endOffset });
    }
    return completedSegments;
  }

  /** @internal */
  protected async reconcileCleanerOffset(): Promise<void> {
    if (this.cleanerOffsetValue >= this.logStartOffsetValue && this.cleanerOffsetValue <= this.nextOffsetValue) {
      return;
    }
    await this.writeCleanerOffset(this.logStartOffsetValue);
    this.cleanerOffsetValue = this.logStartOffsetValue;
  }

  /** @internal */
  protected createCleanableCompactionPlan(
    completedSegments: readonly StableCompactionSegment[],
    nowMs: number,
  ): CleanableCompactionPlan {
    const segments: CleanableCompactionSegment[] = [];
    let cleanBytes = 0n;
    let cleanableBytes = 0n;
    const minimumLagCutoff = BigInt(nowMs) - this.runtimeConfig.minCompactionLagMs;
    for (const completed of completedSegments) {
      if (completed.endOffset <= this.cleanerOffsetValue) {
        cleanBytes += BigInt(completed.segment.size);
        continue;
      }
      const timestamp = completed.segment.maxTimestampSoFar >= 0n
        ? completed.segment.maxTimestampSoFar
        : BigInt(completed.segment.createdAtMs);
      if (timestamp > minimumLagCutoff) {
        break;
      }
      segments.push({ segment: completed.segment, batches: completed.batches });
      cleanableBytes += BigInt(completed.segment.size);
    }
    if (segments.length === 0 || cleanableBytes === 0n) {
      return { segments, cleanBytes, cleanableBytes, shouldCompact: false };
    }
    const oldestDirty = completedSegments.find((completed) => completed.endOffset > this.cleanerOffsetValue);
    const oldestDirtyTimestamp = oldestDirty
      ? oldestDirty.segment.firstBatchTimestamp ?? BigInt(oldestDirty.segment.createdAtMs)
      : null;
    const maxLagExpired = oldestDirtyTimestamp !== null &&
      BigInt(nowMs) - oldestDirtyTimestamp >= this.runtimeConfig.maxCompactionLagMs;
    const totalBytes = this.segments.reduce((total, segment) => total + BigInt(segment.size), 0n);
    const dirtyBytes = totalBytes > cleanBytes ? totalBytes - cleanBytes : 0n;
    const cleanableRatio = totalBytes === 0n ? 0 : Number(dirtyBytes) / Number(totalBytes);
    return {
      segments,
      cleanBytes,
      cleanableBytes,
      shouldCompact: maxLagExpired || cleanableRatio > this.runtimeConfig.minCleanableDirtyRatio,
    };
  }

  /** @internal */
  protected async latestStableRecordByKey(stableOffset: bigint): Promise<Map<string, LatestCompactedRecord>> {
    const latestByKey = new Map<string, LatestCompactedRecord>();
    const abortedByProducer = this.abortedTransactionsByProducer();
    const segmentsByOffset = new Map(this.segments.map((segment) => [segment.baseOffset, segment]));
    for (const batch of this.batches) {
      if (batch.baseOffset >= stableOffset) {
        break;
      }
      if (batch.endOffset <= this.logStartOffsetValue) {
        continue;
      }
      const segment = segmentsByOffset.get(batch.segmentBaseOffset);
      if (!segment) {
        throw new KafkaProtocolError(`Kafka log ${this.options.path} has no segment at offset ${batch.segmentBaseOffset}`);
      }
      const bytes = await this.readAt(segment, batch.position, batch.byteLength);
      const decoded = decodeRecordSetWithPosition(bytes, {
        maxDecompressedMessageBytes: this.runtimeConfig.maxDecompressedMessageBytes,
      });
      const decodedBatch = decoded.batches[0];
      if (!decodedBatch) {
        throw new KafkaProtocolError(`Kafka log ${this.options.path} has an invalid indexed batch`);
      }
      for (const record of decoded.records) {
        if (record.offset < this.logStartOffsetValue || record.offset >= stableOffset || record.key === null ||
          (record.isTransactional && this.isAbortedRecord(abortedByProducer, record.producerId, record.offset))) {
          continue;
        }
        latestByKey.set(Buffer.from(record.key).toString('hex'), {
          offset: record.offset,
          value: record.value,
          deleteHorizonMs: decodedBatch.deleteHorizonMs,
        });
      }
    }
    return latestByKey;
  }

  /** @internal */
  protected abortedTransactionsByProducer(): Map<bigint, AbortedTransaction[]> {
    const abortedByProducer = new Map<bigint, AbortedTransaction[]>();
    for (const segment of this.segments) {
      for (const aborted of segment.transactionIndexEntries) {
        const transactions = abortedByProducer.get(aborted.producerId) ?? [];
        transactions.push(aborted);
        abortedByProducer.set(aborted.producerId, transactions);
      }
    }
    return abortedByProducer;
  }

  /** @internal */
  protected isAbortedRecord(
    abortedByProducer: ReadonlyMap<bigint, readonly AbortedTransaction[]>,
    producerId: bigint,
    offset: bigint,
  ): boolean {
    return abortedByProducer.get(producerId)?.some((transaction) =>
      transaction.firstOffset <= offset && offset < transaction.markerOffset) ?? false;
  }

  /** @internal */
  protected deleteHorizonFor(nowMs: number, deleteRetentionMs: bigint): bigint {
    const requestedHorizonMs = BigInt(nowMs) + deleteRetentionMs;
    const maximumHorizonMs = 0x7fff_ffff_ffff_ffffn;
    return requestedHorizonMs > maximumHorizonMs ? maximumHorizonMs : requestedHorizonMs;
  }

  /** @internal */
  protected async rewriteCleanableSegments(
    segments: readonly CleanableCompactionSegment[],
    latestByKey: ReadonlyMap<string, LatestCompactedRecord>,
    nowMs: number,
    deleteHorizonMs: bigint,
  ): Promise<LogSegment[]> {
    const changedSegments: LogSegment[] = [];
    for (const { segment, batches } of segments) {
      const removals = await this.compactedSegmentRemovals(segment, batches, latestByKey, nowMs);
      if (removals.offsets.size === 0 && !removals.needsDeleteHorizon) {
        continue;
      }
      await this.rewriteCompactedSegment(segment, batches, removals.offsets, deleteHorizonMs);
      changedSegments.push(segment);
    }
    return changedSegments;
  }

  /** @internal */
  protected async compactedSegmentRemovals(
    segment: LogSegment,
    batches: readonly StoredBatch[],
    latestByKey: ReadonlyMap<string, LatestCompactedRecord>,
    nowMs: number,
  ): Promise<CompactedSegmentRemovals> {
    const offsets = new Set<bigint>();
    let needsDeleteHorizon = false;
    const abortedByProducer = this.abortedTransactionsByProducer();
    for (const batch of batches) {
      const bytes = await this.readAt(segment, batch.position, batch.byteLength);
      const decoded = decodeRecordSetWithPosition(bytes, {
        maxDecompressedMessageBytes: this.runtimeConfig.maxDecompressedMessageBytes,
      });
      const decodedBatch = decoded.batches[0];
      if (!decodedBatch) {
        throw new KafkaProtocolError(`Kafka compacted log segment ${segment.path} has an invalid batch`);
      }
      for (const record of decoded.records) {
        this.collectRemovedCompactionRecord(offsets, record, latestByKey, abortedByProducer, nowMs);
      }
      if (decodedBatch.deleteHorizonMs === null && decoded.records.some((record) =>
        record.key !== null && record.value === null && !offsets.has(record.offset))) {
        needsDeleteHorizon = true;
      }
    }
    return { offsets, needsDeleteHorizon };
  }

  /** @internal */
  protected collectRemovedCompactionRecord(
    offsets: Set<bigint>,
    record: ReturnType<typeof decodeRecordSetWithPosition>['records'][number],
    latestByKey: ReadonlyMap<string, LatestCompactedRecord>,
    abortedByProducer: ReadonlyMap<bigint, readonly AbortedTransaction[]>,
    nowMs: number,
  ): void {
    if (record.offset < this.logStartOffsetValue) {
      return;
    }
    if (record.key === null || (record.isTransactional && this.isAbortedRecord(abortedByProducer, record.producerId, record.offset))) {
      offsets.add(record.offset);
      return;
    }
    const latest = latestByKey.get(Buffer.from(record.key).toString('hex'));
    if (!latest) {
      return;
    }
    const expiredTombstone = record.offset === latest.offset && latest.value === null &&
      latest.deleteHorizonMs !== null && BigInt(nowMs) >= latest.deleteHorizonMs;
    if (record.offset < latest.offset || expiredTombstone) {
      offsets.add(record.offset);
    }
  }

  /** @internal */
  protected async advanceCleanerOffset(segments: readonly CleanableCompactionSegment[]): Promise<void> {
    const lastCleanedSegment = segments[segments.length - 1];
    const cleanedThroughOffset = lastCleanedSegment?.batches[lastCleanedSegment.batches.length - 1]?.endOffset;
    if (cleanedThroughOffset !== undefined && cleanedThroughOffset > this.cleanerOffsetValue) {
      await this.writeCleanerOffset(cleanedThroughOffset);
      this.cleanerOffsetValue = cleanedThroughOffset;
    }
  }

  /** @internal */
  protected async rollActiveSegmentForCompaction(): Promise<void> {
    const previousActiveSegment = this.activeSegment;
    const baseOffset = this.nextOffsetValue;
    const path = `${this.options.path}.segment.${baseOffset.toString().padStart(20, '0')}`;
    const file = await open(path, 'ax+');
    const segment = createLogSegment(baseOffset, path, file, 0);
    this.segments.push(segment);
    this.activeSegment = segment;
    const directory = await open(dirname(this.options.path), 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
    if (previousActiveSegment?.indexDirty) {
      this.finalizeTimeIndex(previousActiveSegment);
      await this.persistIndexesBestEffort([previousActiveSegment]);
    }
  }

  /** @internal */
  protected async advanceLogStartOffsetInOrder(offset: bigint): Promise<void> {
    await this.highWatermarkTail;
    if (offset < this.logStartOffsetValue) {
      return;
    }
    if (offset === this.logStartOffsetValue) {
      if (offset > this.stateSnapshotOffset) {
        await this.advanceStateSnapshot(
          offset,
          this.runtimeConfig.remoteStorageEnabled && offset < this.localLogStartOffset,
        );
      }
      if (offset === this.nextOffsetValue && (this.activeSegment?.size ?? 0) > 0) {
        await this.rollActiveSegmentForCompaction();
      }
      await Promise.allSettled(this.readOperations);
      await this.pruneSegmentsBeforeLogStart(offset);
      return;
    }
    const firstStoredOffset = this.batches.get(0)?.baseOffset ?? this.nextOffsetValue;
    if ((offset < firstStoredOffset &&
        (!this.localLogStartOffsetCheckpointLoaded || this.localLogStartOffsetValue <= offset)) ||
      offset > this.highWatermarkValue || offset > this.nextOffsetValue) {
      throw new KafkaProtocolError('Kafka partition log start offset must be monotonic and within the stable log bounds');
    }
    await this.writeLogStartOffset(offset);
    this.logStartOffsetValue = offset;
    if (offset > this.stateSnapshotOffset) {
      await this.advanceStateSnapshot(
        offset,
        this.runtimeConfig.remoteStorageEnabled && offset < this.localLogStartOffset,
      );
    }
    if (offset === this.nextOffsetValue && (this.activeSegment?.size ?? 0) > 0) {
      await this.rollActiveSegmentForCompaction();
    }
    await Promise.allSettled(this.readOperations);
    await this.pruneSegmentsBeforeLogStart(offset);
  }
}
