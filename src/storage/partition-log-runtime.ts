/// <reference lib="esnext.disposable" preserve="true" />
import { type FileHandle, KafkaProtocolError } from './partition-log-internal.js';
import { PartitionLogStateBase } from './partition-log-state.js';
import type { KafkaPartitionLog } from './partition-log.js';

export class PartitionLogRuntime extends PartitionLogStateBase {
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  async close(): Promise<void> {
    if (this.isClosed) {
      return;
    }
    this.closeRequested = true;
    this.isClosed = true;
    this.sealPendingAppendGroup();
    await this.appendTail;
    await Promise.allSettled(this.readOperations);
    const failures: unknown[] = [];
    await this.syncDirtyAppendFiles(true).catch((cause: unknown) => failures.push(cause));
    const segments = [...this.segments];
    const activeSegment = this.activeSegment;
    if (activeSegment) {
      try {
        this.finalizeTimeIndex(activeSegment);
        await this.persistSegmentIndexes(activeSegment);
        activeSegment.indexDirty = false;
        activeSegment.indexFailed = false;
      } catch (cause) {
        activeSegment.indexDirty = true;
        activeSegment.indexFailed = true;
        failures.push(cause);
      }
    }
    if (this.indexPersistenceFailed || this.segments.some((segment) => segment !== activeSegment && segment.indexDirty)) {
      for (const segment of this.segments) {
        if (segment !== activeSegment && (this.indexPersistenceFailed || segment.indexDirty)) {
          try {
            await this.persistSegmentIndexes(segment);
            segment.indexDirty = false;
            segment.indexFailed = false;
          } catch (cause) {
            segment.indexDirty = true;
            segment.indexFailed = true;
            failures.push(cause);
          }
        }
      }
    }
    this.indexPersistenceFailed = this.segments.some((segment) => segment.indexFailed);
    await this.closeSegments().catch((cause: unknown) => failures.push(cause));
    await this.highWatermarkTail;
    if (this.highWatermarkCheckpointDirty) {
      try {
        await this.writeHighWatermark(this.highWatermarkValue);
        this.highWatermarkCheckpointDirty = false;
      } catch (cause) {
        failures.push(cause);
      }
    }
    if (failures.length > 0) {
      throw new AggregateError(failures, 'Kafka log ' + this.options.path + ' could not close cleanly');
    }
    if (segments.every((segment) =>
      !segment.indexDirty && !segment.indexFailed && segment.batchIndexChecksum !== undefined)) {
      await this.writeCleanShutdownMarker(segments);
    }
  }

  get logEndOffset(): bigint {
    return this.redirectTarget?.logEndOffset ?? this.nextOffsetValue;
  }

  /** @internal */
  async flushIfDue(nowMs = Date.now()): Promise<boolean> {
    if (!Number.isSafeInteger(nowMs) || nowMs < 0) {
      throw new RangeError('Kafka log flush check time must be a non-negative safe integer');
    }
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return (await redirect).flushIfDue(nowMs);
    }
    const dirtySince = this.dirtyAppendStartedAtMs;
    if (this.isClosed || dirtySince === undefined || this.dirtyAppendFiles.size === 0 ||
      BigInt(nowMs - dirtySince) < this.runtimeConfig.flushMs) {
      return false;
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(() => this.syncDirtyAppendFiles());
    this.appendTail = operation.then(() => undefined, () => undefined);
    await operation;
    return true;
  }

  /** @internal */
  protected async recordAppendFilesForFlush(
    files: ReadonlyMap<FileHandle, bigint>,
    appendWindowElapsed: boolean,
  ): Promise<void> {
    const messageCount = [...files.values()].reduce((total, count) => total + count, 0n);
    const pendingMessages = this.dirtyAppendMessages + messageCount;
    if (pendingMessages >= this.runtimeConfig.flushMessages) {
      const allFiles = new Set(this.dirtyAppendFiles.keys());
      for (const file of files.keys()) {
        allFiles.add(file);
      }
      await this.syncAppendFiles([...allFiles], appendWindowElapsed);
      this.clearDirtyAppendFiles();
      return;
    }
    if (this.dirtyAppendFiles.size === 0) {
      this.dirtyAppendStartedAtMs = Date.now();
    }
    for (const [file, count] of files) {
      this.dirtyAppendFiles.set(file, (this.dirtyAppendFiles.get(file) ?? 0n) + count);
    }
    this.dirtyAppendMessages = pendingMessages;
  }

  /** @internal */
  protected async syncDirtyAppendFiles(appendWindowElapsed = false): Promise<void> {
    if (this.dirtyAppendFiles.size === 0) {
      return;
    }
    await this.syncAppendFiles([...this.dirtyAppendFiles.keys()], appendWindowElapsed);
    this.clearDirtyAppendFiles();
  }

  /** @internal */
  protected clearDirtyAppendFiles(): void {
    this.dirtyAppendFiles.clear();
    this.dirtyAppendMessages = 0n;
    this.dirtyAppendStartedAtMs = undefined;
  }

  get logStartOffset(): bigint {
    return this.redirectTarget?.logStartOffset ?? this.logStartOffsetValue;
  }

  get localLogStartOffset(): bigint {
    if (this.redirectTarget) {
      return this.redirectTarget.localLogStartOffset;
    }
    const firstStoredOffset = this.batches.get(0)?.baseOffset ?? this.nextOffsetValue;
    const localStartOffset = this.localLogStartOffsetValue > firstStoredOffset
      ? this.localLogStartOffsetValue
      : firstStoredOffset;
    return localStartOffset > this.logStartOffsetValue ? localStartOffset : this.logStartOffsetValue;
  }

  get localLogSizeBytes(): bigint {
    if (this.redirectTarget) {
      return this.redirectTarget.localLogSizeBytes;
    }
    return this.segments.reduce((total, segment) => total + BigInt(segment.size), 0n);
  }

  /** @internal */
  localLogSizeBytesNotInRemoteSegments(
    remoteSegments: readonly { readonly baseOffset: bigint; readonly endOffset: bigint }[],
  ): bigint {
    if (this.redirectTarget) {
      return this.redirectTarget.localLogSizeBytesNotInRemoteSegments(remoteSegments);
    }
    const remoteRanges = new Set(remoteSegments.map(({ baseOffset, endOffset }) =>
      `${baseOffset.toString()}:${endOffset.toString()}`));
    const segmentEndOffsets = new Map<bigint, bigint>();
    for (const batch of this.batches) {
      segmentEndOffsets.set(batch.segmentBaseOffset, batch.endOffset - 1n);
    }
    return this.segments.reduce((total, segment) => {
      const endOffset = segmentEndOffsets.get(segment.baseOffset);
      return endOffset !== undefined &&
        remoteRanges.has(`${segment.baseOffset.toString()}:${endOffset.toString()}`)
        ? total
        : total + BigInt(segment.size);
    }, 0n);
  }

  get lastStableOffset(): bigint {
    if (this.redirectTarget) {
      return this.redirectTarget.lastStableOffset;
    }
    let lastStableOffset = this.highWatermarkValue < this.nextOffsetValue
      ? this.highWatermarkValue
      : this.nextOffsetValue;
    for (const transaction of this.ongoingTransactions.values()) {
      if (transaction.firstOffset < lastStableOffset) {
        lastStableOffset = transaction.firstOffset;
      }
    }
    return lastStableOffset < this.logStartOffsetValue ? this.logStartOffsetValue : lastStableOffset;
  }

  async resetHighWatermark(offset: bigint): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      await redirect.then((log) => log.resetHighWatermark(offset));
      return;
    }
    if (offset < this.logStartOffset || offset > this.nextOffsetValue) {
      throw new KafkaProtocolError('Kafka partition log high watermark must be within the log bounds');
    }
    await this.persistHighWatermark(offset, true);
  }

  /** @internal */
  protected redirectTargetOrWait(): Promise<KafkaPartitionLog> | undefined {
    if (this.redirectTarget) {
      return Promise.resolve(this.redirectTarget);
    }
    return this.redirectTransition;
  }

  /** @internal */
  protected sealPendingAppendGroup(): void {
    const group = this.pendingAppendGroup;
    if (group) {
      group.sealed = true;
      this.pendingAppendGroup = undefined;
    }
  }

}
