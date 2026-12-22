import { createHash } from 'node:crypto';
import type { BigIntStats } from 'node:fs';
import { advanceProducerState, type FetchBatchSelection, type FileHandle, type KafkaFetchedBatches, type KafkaPartitionLogRemoteSegmentSnapshot, KafkaProtocolError, type LeaderEpochEndOffset, type OversizedFetchSelection, type SelectedFetchBatch, type StoredBatch, decodeRecordSetWithPosition, encodeOffsetIndex, encodePartitionStateSnapshot, encodeTimeIndex, encodeTransactionIndex, filterRecordBatchFromOffset, open } from './partition-log-internal.js';
import { PartitionLogRecovery } from './partition-log-recovery.js';
import type { KafkaRemoteLogSegmentFileSource } from './remote-log-storage.js';

function remoteLogBufferSource(contents: Uint8Array): KafkaRemoteLogSegmentFileSource {
  const bytes = Buffer.from(contents);
  const sizeBytes = BigInt(bytes.byteLength);
  return {
    sizeBytes,
    async read(position, length) {
      if (typeof position !== 'bigint' || position < 0n || !Number.isSafeInteger(length) || length < 0 ||
        position + BigInt(length) > sizeBytes) {
        throw new KafkaProtocolError('Kafka remote log index read range is invalid');
      }
      const start = Number(position);
      return bytes.subarray(start, start + length);
    },
  };
}

function remoteLogFileHandleSource(file: FileHandle, sizeBytes: bigint): KafkaRemoteLogSegmentFileSource {
  return {
    sizeBytes,
    async read(position, length) {
      if (typeof position !== 'bigint' || position < 0n || !Number.isSafeInteger(length) || length < 0 ||
        position + BigInt(length) > sizeBytes) {
        throw new KafkaProtocolError('Kafka remote log file read range is invalid');
      }
      const buffer = Buffer.allocUnsafe(length);
      let bytesRead = 0;
      while (bytesRead < length) {
        const result = await file.read(buffer, bytesRead, length - bytesRead, Number(position) + bytesRead);
        if (result.bytesRead === 0) {
          throw new KafkaProtocolError('Kafka remote log file ended before the requested range');
        }
        bytesRead += result.bytesRead;
      }
      return buffer;
    },
  };
}

export class PartitionLogFetch extends PartitionLogRecovery {
  protected remoteSegmentFingerprint(segment: import('./partition-log-internal.js').LogSegment, fileStat: BigIntStats): Buffer {
    if (!fileStat.isFile() || fileStat.size !== BigInt(segment.size) || segment.batchIndexChecksum === undefined) {
      throw new KafkaProtocolError(`Kafka log segment ${segment.path} is not ready for remote storage`);
    }
    return createHash('sha256').update([
      segment.baseOffset.toString(),
      fileStat.dev.toString(),
      fileStat.ino.toString(),
      fileStat.size.toString(),
      fileStat.mtimeNs.toString(),
      fileStat.ctimeNs.toString(),
      segment.batchIndexChecksum.toString(),
    ].join('\0')).digest();
  }

  fetch(
    offset: bigint,
    maxBytes: number,
    allowOversizedFirstBatch = true,
    isolationLevel: 0 | 1 = 0,
    maxOffset = this.logEndOffset,
    maxFirstBatchBytes = Number.MAX_SAFE_INTEGER,
  ): Promise<KafkaFetchedBatches> {
    if (this.redirectTarget) {
      return this.redirectTarget.fetch(
        offset,
        maxBytes,
        allowOversizedFirstBatch,
        isolationLevel,
        maxOffset,
        maxFirstBatchBytes,
      );
    }
    if (this.isClosed && this.redirectTransition) {
      return this.redirectTransition.then((log) =>
        log.fetch(offset, maxBytes, allowOversizedFirstBatch, isolationLevel, maxOffset, maxFirstBatchBytes));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (isolationLevel !== 0 && isolationLevel !== 1) {
      return Promise.reject(new KafkaProtocolError('Kafka fetch isolation level must be 0 or 1'));
    }
    if (!Number.isSafeInteger(maxFirstBatchBytes) || maxFirstBatchBytes < 0) {
      return Promise.reject(new KafkaProtocolError('Kafka fetch first-batch size limit must be non-negative'));
    }
    return this.trackReadAfterAppend(() => this.fetchBatches(
      offset,
      maxBytes,
      allowOversizedFirstBatch,
      isolationLevel,
      maxOffset,
      maxFirstBatchBytes,
    ));
  }

  findOffsetByTimestamp(
    timestamp: bigint,
    maxOffset = this.logEndOffset,
  ): Promise<{ readonly timestamp: bigint; readonly offset: bigint; readonly leaderEpoch?: number } | null> {
    if (this.redirectTarget) {
      return this.redirectTarget.findOffsetByTimestamp(timestamp, maxOffset);
    }
    if (this.isClosed && this.redirectTransition) {
      return this.redirectTransition.then((log) => log.findOffsetByTimestamp(timestamp, maxOffset));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    return this.trackReadAfterAppend(() => this.searchOffsetByTimestamp(timestamp, maxOffset));
  }

  findOffsetByMaxTimestamp(
    maxOffset = this.logEndOffset,
  ): Promise<{ readonly timestamp: bigint; readonly offset: bigint; readonly leaderEpoch?: number } | null> {
    if (this.redirectTarget) {
      return this.redirectTarget.findOffsetByMaxTimestamp(maxOffset);
    }
    if (this.isClosed && this.redirectTransition) {
      return this.redirectTransition.then((log) => log.findOffsetByMaxTimestamp(maxOffset));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    return this.trackReadAfterAppend(() => this.searchOffsetByMaxTimestamp(maxOffset));
  }

  /** @internal */
  withCompletedRemoteLogSegments(
    callback: (segment: KafkaPartitionLogRemoteSegmentSnapshot) => Promise<void>,
  ): Promise<number> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.withCompletedRemoteLogSegments(callback));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (typeof callback !== 'function') {
      return Promise.reject(new KafkaProtocolError('Kafka remote log segment callback must be a function'));
    }
    return this.trackReadAfterAppend(() => this.withCompletedRemoteLogSegmentsInOrder(callback));
  }

  /** @internal */
  private async withCompletedRemoteLogSegmentsInOrder(
    callback: (segment: KafkaPartitionLogRemoteSegmentSnapshot) => Promise<void>,
  ): Promise<number> {
    await this.highWatermarkTail;
    if (this.isClosed) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }

    const stableOffset = this.lastStableOffset;
    const inactiveSegments = this.segments.slice(0, -1);
    const newerLogSizeBytesBySegment = this.newerLogSizeBytesBySegment();
    let exportedSegments = 0;
    for (let segmentIndex = 0; segmentIndex < inactiveSegments.length; segmentIndex += 1) {
      if (segmentIndex > 0 && segmentIndex % 64 === 0) {
        await new Promise<void>((resolve) => setImmediate(resolve));
      }
      const result = await this.exportCompletedRemoteLogSegment(
        segmentIndex,
        stableOffset,
        newerLogSizeBytesBySegment,
        callback,
      );
      if (result === 'blocked') {
        break;
      }
      if (result === 'exported') {
        exportedSegments += 1;
      }
    }
    return exportedSegments;
  }

  private newerLogSizeBytesBySegment(): bigint[] {
    const sizes = new Array<bigint>(this.segments.length);
    let newerLogSizeBytes = 0n;
    for (let index = this.segments.length - 1; index >= 0; index -= 1) {
      sizes[index] = newerLogSizeBytes;
      const segment = this.segments[index];
      if (segment) {
        newerLogSizeBytes += BigInt(segment.size);
      }
    }
    return sizes;
  }

  private remoteSegmentLeaderEpochs(
    segmentIndex: number,
  ): Array<{ readonly epoch: number; readonly startOffset: bigint }> | null {
    const segment = this.segments[segmentIndex];
    if (!segment) {
      return null;
    }
    const range = this.findBatchRangeForSegment(segment.baseOffset);
    const leaderEpochs: Array<{ readonly epoch: number; readonly startOffset: bigint }> = [];
    for (let batchIndex = range.start; batchIndex < range.end; batchIndex += 1) {
      const batch = this.batches.get(batchIndex);
      if (!batch) {
        throw new KafkaProtocolError(`Kafka log segment ${segment.path} has an incomplete batch index`);
      }
      const leaderEpoch = batch.leaderEpoch >= 0
        ? batch.leaderEpoch
        : this.leaderEpochForOffset(batch.baseOffset) ?? -1;
      if (leaderEpoch < 0) {
        continue;
      }
      const previous = leaderEpochs.at(-1);
      if (!previous) {
        leaderEpochs.push({ epoch: leaderEpoch, startOffset: segment.baseOffset });
      } else if (leaderEpoch === previous.epoch) {
        continue;
      } else if (leaderEpoch > previous.epoch && batch.baseOffset >= previous.startOffset) {
        leaderEpochs.push({ epoch: leaderEpoch, startOffset: batch.baseOffset });
      } else {
        return null;
      }
    }
    return leaderEpochs.length === 0 ? null : leaderEpochs;
  }

  private remotePartitionStateSnapshots(
    range: { readonly start: number; readonly end: number },
    lastOffset: bigint,
  ): { readonly producerSnapshot: Buffer; readonly leaderEpochIndex: Buffer } {
    const producerStates = new Map(this.producerStateBase);
    const leaderEpochSnapshot: LeaderEpochEndOffset[] = this.leaderEpochBaseEntries.map((entry) => ({ ...entry }));
    for (let batchIndex = range.start; batchIndex < range.end; batchIndex += 1) {
      const batch = this.batches.get(batchIndex);
      if (!batch || batch.endOffset <= this.stateSnapshotOffset || batch.endOffset > lastOffset) {
        continue;
      }
      if (batch.producerId >= 0n) {
        producerStates.set(batch.producerId, advanceProducerState(
          producerStates.get(batch.producerId),
          batch.producerEpoch,
          batch.baseSequence,
          batch.lastOffsetDelta,
          batch.baseOffset,
          batch.maxTimestamp,
          batch.coordinatorEpoch,
        ));
      }
      this.recordLeaderEpoch(leaderEpochSnapshot, batch);
    }
    return {
      producerSnapshot: encodePartitionStateSnapshot(lastOffset, producerStates, leaderEpochSnapshot),
      leaderEpochIndex: encodePartitionStateSnapshot(lastOffset, new Map(), leaderEpochSnapshot),
    };
  }

  private async exportCompletedRemoteLogSegment(
    segmentIndex: number,
    stableOffset: bigint,
    newerLogSizeBytesBySegment: readonly bigint[],
    callback: (segment: KafkaPartitionLogRemoteSegmentSnapshot) => Promise<void>,
  ): Promise<'blocked' | 'skipped' | 'exported'> {
    const segment = this.segments[segmentIndex];
    if (!segment) {
      return 'skipped';
    }
    const range = this.findBatchRangeForSegment(segment.baseOffset);
    const lastBatch = this.batches.get(range.end - 1);
    if (!lastBatch || lastBatch.endOffset > stableOffset) {
      return 'blocked';
    }
    if (segment.size === 0 || lastBatch.endOffset <= segment.baseOffset || segment.size > 0x7fff_ffff) {
      return 'skipped';
    }
    if (segment.indexDirty || segment.indexFailed) {
      await this.persistSegmentIndexes(segment);
      segment.indexDirty = false;
      segment.indexFailed = false;
    }
    const fileStat = await segment.file.stat({ bigint: true });
    if (!fileStat.isFile() || fileStat.size !== BigInt(segment.size) || segment.batchIndexChecksum === undefined) {
      throw new KafkaProtocolError(`Kafka log segment ${segment.path} is not ready for remote storage`);
    }
    const segmentLeaderEpochs = this.remoteSegmentLeaderEpochs(segmentIndex);
    if (!segmentLeaderEpochs) {
      return 'skipped';
    }
    const { producerSnapshot, leaderEpochIndex } = this.remotePartitionStateSnapshots(range, lastBatch.endOffset);
    const fileFingerprint = this.remoteSegmentFingerprint(segment, fileStat);
    const batchIndexFile = await open(this.batchIndexPath(segment), 'r');
    try {
      const batchIndexStat = await batchIndexFile.stat({ bigint: true });
      if (!batchIndexStat.isFile() || batchIndexStat.size > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new KafkaProtocolError(`Kafka batch index for ${segment.path} is not ready for remote storage`);
      }
      const offsetIndex = encodeOffsetIndex(segment);
      const timeIndex = encodeTimeIndex(segment);
      const transactionIndex = encodeTransactionIndex(segment);
      const totalSegmentSize = BigInt(segment.size) + BigInt(offsetIndex.byteLength) +
        BigInt(timeIndex.byteLength) + BigInt(transactionIndex.byteLength) + batchIndexStat.size +
        BigInt(producerSnapshot.byteLength) + BigInt(leaderEpochIndex.byteLength);
      if (totalSegmentSize > 0x7fff_ffffn) {
        return 'skipped';
      }
      const sizeBytes = BigInt(segment.size);
      const files = {
        log: {
          sizeBytes,
          read: async (position: bigint, length: number): Promise<Uint8Array> => {
            if (typeof position !== 'bigint' || position < 0n || !Number.isSafeInteger(length) || length < 0 ||
              position + BigInt(length) > sizeBytes) {
              throw new KafkaProtocolError('Kafka remote log segment read range is invalid');
            }
            return this.readAt(segment, Number(position), length);
          },
        },
        'offset-index': remoteLogBufferSource(offsetIndex),
        'time-index': remoteLogBufferSource(timeIndex),
        'transaction-index': remoteLogBufferSource(transactionIndex),
        'batch-index': remoteLogFileHandleSource(batchIndexFile, batchIndexStat.size),
        'producer-snapshot': remoteLogBufferSource(producerSnapshot),
        'leader-epoch-index': remoteLogBufferSource(leaderEpochIndex),
      } as const;
      await callback({
        baseOffset: segment.baseOffset,
        endOffset: lastBatch.endOffset - 1n,
        maxTimestampMs: segment.maxTimestampSoFar,
        lastModifiedMs: fileStat.mtimeMs,
        newerLogSizeBytes: newerLogSizeBytesBySegment[segmentIndex] ?? 0n,
        segmentSizeBytes: Number(totalSegmentSize),
        segmentLeaderEpochs,
        transactionIndexEmpty: segment.transactionIndexEntries.length === 0,
        customMetadata: fileFingerprint,
        files,
      });
      return 'exported';
    } finally {
      await batchIndexFile.close();
    }
  }

  leaderEpochForOffset(offset: bigint): number | undefined {
    if (this.redirectTarget) {
      return this.redirectTarget.leaderEpochForOffset(offset);
    }
    const entry = this.leaderEpochEndOffsets.find(({ endOffset }) => endOffset > offset);
    return entry && entry.epoch >= 0 ? entry.epoch : undefined;
  }

  /** @internal */
  protected async fetchBatches(
    offset: bigint,
    maxBytes: number,
    allowOversizedFirstBatch: boolean,
    isolationLevel: 0 | 1,
    maxOffset: bigint,
    maxFirstBatchBytes: number,
  ): Promise<KafkaFetchedBatches> {
    if (this.isClosed) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    const lastStableOffset = this.lastStableOffset;
    const visibleOffset = isolationLevel === 1 && lastStableOffset < maxOffset ? lastStableOffset : maxOffset;
    const firstVisibleOffset = offset < this.logStartOffsetValue ? this.logStartOffsetValue : offset;
    const selection = await this.selectVisibleBatches(
      firstVisibleOffset,
      visibleOffset,
      maxBytes,
      allowOversizedFirstBatch,
      maxFirstBatchBytes,
      lastStableOffset,
      isolationLevel,
    );
    if ('oversized' in selection) {
      return selection.oversized;
    }
    await this.readSelectedBatchBytes(selection.batches);
    const fetchedEndOffset = selection.batches[selection.batches.length - 1]?.batch.endOffset ?? firstVisibleOffset;
    return {
      records: selection.batches.length === 0
        ? null
        : Buffer.concat(selection.batches.map(({ bytes }) => {
          if (bytes === undefined) {
            throw new KafkaProtocolError('Kafka fetch selected a record batch without reading its bytes');
          }
          return bytes;
        }), selection.size),
      highWatermark: this.highWatermarkValue,
      lastStableOffset,
      logStartOffset: this.logStartOffset,
      abortedTransactions: isolationLevel === 1
        ? this.getAbortedTransactions(offset, fetchedEndOffset)
        : null,
    };
  }

  /** @internal */
  protected async selectVisibleBatches(
    firstVisibleOffset: bigint,
    visibleOffset: bigint,
    maxBytes: number,
    allowOversizedFirstBatch: boolean,
    maxFirstBatchBytes: number,
    lastStableOffset: bigint,
    isolationLevel: 0 | 1,
  ): Promise<FetchBatchSelection | OversizedFetchSelection> {
    const selection: FetchBatchSelection = { batches: [], size: 0 };
    const firstBatchIndex = this.firstBatchIndexEndingAfter(firstVisibleOffset);
    for (let batchIndex = firstBatchIndex; batchIndex < this.batches.length; batchIndex += 1) {
      const batch = this.batches.get(batchIndex);
      if (!batch) {
        continue;
      }
      const decision = await this.selectFetchBatch(
        batch,
        firstVisibleOffset,
        visibleOffset,
        maxBytes,
        allowOversizedFirstBatch,
        maxFirstBatchBytes,
        selection,
      );
      if (decision === 'oversized') {
        return { oversized: this.oversizedBatchResult(isolationLevel, lastStableOffset) };
      }
      if (decision === 'done') {
        break;
      }
      if (selection.size >= maxBytes) {
        break;
      }
    }
    return selection;
  }

  /** @internal */
  protected async selectFetchBatch(
    batch: StoredBatch,
    firstVisibleOffset: bigint,
    visibleOffset: bigint,
    maxBytes: number,
    allowOversizedFirstBatch: boolean,
    maxFirstBatchBytes: number,
    selection: FetchBatchSelection,
  ): Promise<'continue' | 'done' | 'oversized'> {
    if (batch.endOffset <= firstVisibleOffset) {
      return 'continue';
    }
    if (batch.baseOffset >= visibleOffset || batch.endOffset > visibleOffset) {
      return 'done';
    }
    const partialBatch = batch.baseOffset < firstVisibleOffset;
    if (batch.byteLength > maxFirstBatchBytes && (selection.batches.length === 0 || partialBatch)) {
      return 'oversized';
    }
    if (!partialBatch && selection.size + batch.byteLength > maxBytes &&
      (selection.batches.length > 0 || !allowOversizedFirstBatch)) {
      return 'done';
    }
    if (partialBatch) {
      return this.selectPartialFetchBatch(
        batch,
        firstVisibleOffset,
        maxBytes,
        allowOversizedFirstBatch,
        maxFirstBatchBytes,
        selection,
      );
    }
    selection.batches.push({ batch, bytes: undefined });
    selection.size += batch.byteLength;
    return 'continue';
  }

  /** @internal */
  protected async selectPartialFetchBatch(
    batch: StoredBatch,
    firstVisibleOffset: bigint,
    maxBytes: number,
    allowOversizedFirstBatch: boolean,
    maxFirstBatchBytes: number,
    selection: FetchBatchSelection,
  ): Promise<'continue' | 'done' | 'oversized'> {
    const segment = this.segmentFor(batch.segmentBaseOffset);
    const originalBytes = await this.readAt(segment, batch.position, batch.byteLength);
    const bytes = filterRecordBatchFromOffset(originalBytes, firstVisibleOffset);
    if (!bytes) {
      return 'continue';
    }
    if (selection.size + bytes.byteLength > maxBytes &&
      (selection.batches.length > 0 || !allowOversizedFirstBatch)) {
      return 'done';
    }
    if (selection.batches.length === 0 && allowOversizedFirstBatch && bytes.byteLength > maxFirstBatchBytes) {
      return 'oversized';
    }
    selection.batches.push({ batch, bytes });
    selection.size += bytes.byteLength;
    return 'continue';
  }

  /** @internal */
  protected oversizedBatchResult(
    isolationLevel: 0 | 1,
    lastStableOffset: bigint,
  ): KafkaFetchedBatches {
    return {
      records: null,
      oversizedBatch: true,
      highWatermark: this.highWatermarkValue,
      lastStableOffset,
      logStartOffset: this.logStartOffset,
      abortedTransactions: isolationLevel === 1 ? [] : null,
    };
  }

  /** @internal */
  protected async readSelectedBatchBytes(selected: SelectedFetchBatch[]): Promise<void> {
    for (let batchIndex = 0; batchIndex < selected.length;) {
      const first = selected[batchIndex];
      if (!first || first.bytes !== undefined) {
        batchIndex += 1;
        continue;
      }
      const segment = this.segmentFor(first.batch.segmentBaseOffset);
      const firstPosition = first.batch.position;
      let byteLength = first.batch.byteLength;
      let endBatchIndex = batchIndex + 1;
      while (endBatchIndex < selected.length) {
        const next = selected[endBatchIndex];
        if (!next || next.bytes !== undefined ||
          next.batch.segmentBaseOffset !== first.batch.segmentBaseOffset ||
          next.batch.position !== firstPosition + byteLength) {
          break;
        }
        byteLength += next.batch.byteLength;
        endBatchIndex += 1;
      }
      const bytes = await this.readAt(segment, firstPosition, byteLength);
      let position = 0;
      for (let index = batchIndex; index < endBatchIndex; index += 1) {
        const entry = selected[index];
        if (!entry) {
          continue;
        }
        const entryLength = entry.batch.byteLength;
        entry.bytes = bytes.subarray(position, position + entryLength);
        position += entryLength;
      }
      batchIndex = endBatchIndex;
    }
  }

  /** @internal */
  protected async searchOffsetByTimestamp(
    timestamp: bigint,
    maxOffset: bigint,
  ): Promise<{ readonly timestamp: bigint; readonly offset: bigint; readonly leaderEpoch?: number } | null> {
    if (timestamp < 0n) {
      throw new KafkaProtocolError('Kafka timestamp lookup requires a non-negative timestamp');
    }
    this.sealPendingAppendGroup();
    await this.appendTail;
    if (this.isClosed) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    if (maxOffset <= this.logStartOffsetValue) {
      return null;
    }
    for (const segment of this.segments) {
      if (segment.maxTimestampSoFar < timestamp) {
        continue;
      }
      let lower = 0;
      let upper = segment.timeIndexEntries.length;
      while (lower < upper) {
        const middle = lower + Math.floor((upper - lower) / 2);
        const entry = segment.timeIndexEntries[middle];
        if (entry && entry.timestamp <= timestamp) {
          lower = middle + 1;
        } else {
          upper = middle;
        }
      }
      const candidate = segment.timeIndexEntries[lower - 1];
      let batchIndex = maxOffset < this.nextOffsetValue
        ? this.firstBatchIndexAtPosition(segment.baseOffset, 0)
        : this.firstBatchIndexAtPosition(segment.baseOffset, candidate?.position ?? 0);
      while (batchIndex < this.batches.length) {
        const batch = this.batches.get(batchIndex);
        if (!batch || batch.segmentBaseOffset !== segment.baseOffset) {
          break;
        }
        batchIndex += 1;
        if (batch.baseOffset >= maxOffset) {
          break;
        }
        if (batch.endOffset <= this.logStartOffsetValue || batch.maxTimestamp < timestamp) {
          continue;
        }
        const bytes = await this.readAt(segment, batch.position, batch.byteLength);
        const record = decodeRecordSetWithPosition(bytes, {
          maxDecompressedMessageBytes: this.runtimeConfig.maxDecompressedMessageBytes,
        }).records.find((entry) =>
          entry.offset >= this.logStartOffsetValue && entry.offset < maxOffset && entry.timestamp >= timestamp);
        if (record) {
          return {
            timestamp: record.timestamp,
            offset: record.offset,
            ...(batch.leaderEpoch < 0 ? {} : { leaderEpoch: batch.leaderEpoch }),
          };
        }
      }
    }
    return null;
  }

  /** @internal */
  protected async searchOffsetByMaxTimestamp(
    maxOffset: bigint,
  ): Promise<{ readonly timestamp: bigint; readonly offset: bigint; readonly leaderEpoch?: number } | null> {
    this.sealPendingAppendGroup();
    await this.appendTail;
    if (this.isClosed) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    if (maxOffset <= this.logStartOffsetValue) {
      return null;
    }
    let maximum: { readonly timestamp: bigint; readonly offset: bigint } | null = null;
    for (const batch of this.batches) {
      if (batch.baseOffset >= maxOffset) {
        break;
      }
      if (batch.endOffset <= this.logStartOffsetValue || batch.maxTimestamp < 0n ||
        (maximum !== null && batch.maxTimestamp < maximum.timestamp)) {
        continue;
      }
      const segment = this.segmentFor(batch.segmentBaseOffset);
      const bytes = await this.readAt(segment, batch.position, batch.byteLength);
      for (const record of decodeRecordSetWithPosition(bytes, {
        maxDecompressedMessageBytes: this.runtimeConfig.maxDecompressedMessageBytes,
      }).records) {
        if (record.offset < this.logStartOffsetValue || record.offset >= maxOffset || record.timestamp < 0n) {
          continue;
        }
        if (maximum === null || record.timestamp > maximum.timestamp) {
          maximum = {
            timestamp: record.timestamp,
            offset: record.offset,
            ...(batch.leaderEpoch < 0 ? {} : { leaderEpoch: batch.leaderEpoch }),
          };
        }
      }
    }
    return maximum;
  }

  /** @internal */
  protected trackRead<Value>(operation: Promise<Value>): Promise<Value> {
    this.readOperations.add(operation);
    void operation.then(
      () => this.readOperations.delete(operation),
      () => this.readOperations.delete(operation),
    );
    return operation;
  }

  protected trackReadAfterAppend<Value>(startRead: () => Promise<Value>): Promise<Value> {
    this.sealPendingAppendGroup();
    const appendTail = this.appendTail;
    return appendTail.then(() => {
      if (this.isClosed) {
        throw new KafkaProtocolError('Kafka partition log is closed');
      }
      return this.trackRead(startRead());
    });
  }
}
