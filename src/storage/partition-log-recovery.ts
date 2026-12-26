import { debuglog } from 'node:util';
import { type AbortedTransaction, KafkaProduceError, KafkaProtocolError, type LogSegment, type LogTruncationPlan, type ProducerState, type StoredBatch, advanceProducerState, batchHeaderBytes, compareOrderedScalars, createLogSegment, decodeRecordSetWithPosition, dirname, duplicateSequenceNumber, invalidRecord, invalidTransactionState, maxRecordBatchBytes, minimumBatchLength, offsetIndexEntryBytes, open, outOfOrderSequenceNumber, randomSegmentRollJitter, recoveryReadBufferBytes, replaceArrayContents, sparseIndexMaxEntries, timeIndexEntryBytes, unlink, writeBufferVectors } from './partition-log-internal.js';
import { PartitionLogRuntime } from './partition-log-runtime.js';

const producerIdDebug = debuglog('kafka:producer-id');

interface RecoveryReadCache {
  readonly buffer: Buffer;
  segment: LogSegment | undefined;
  position: number;
  bytes: number;
}
type RecoveryReader = (segment: LogSegment, position: number, byteLength: number) => Promise<Buffer>;
interface RecoveryScanResult {
  readonly firstBatchOffset: bigint | undefined;
  readonly truncateAt: number | undefined;
}
interface ParsedAppendBatch {
  readonly bytes: Buffer;
  readonly view: DataView;
  readonly byteLength: number;
  readonly lastOffsetDelta: number;
  readonly recordBatch: NonNullable<ReturnType<typeof decodeRecordSetWithPosition>['batches'][number]>;
}
interface AppendSegmentPlanningState {
  baseOffset: bigint;
  size: number;
  createdAtMs: number;
  rollJitterMs: bigint;
  firstBatchTimestamp: bigint | null | undefined;
  offsetIndexEntryCount: number;
  timeIndexEntryCount: number;
  lastOffsetIndexOffset: bigint | undefined;
  lastTimeIndexTimestamp: bigint | undefined;
  lastTimeIndexOffset: bigint | undefined;
  bytesSinceLastIndexEntry: number;
  maxTimestampSoFar: bigint;
  maxTimestampOffset: bigint;
}
type PreparedAppendBatch = StoredBatch & { readonly bytes: Buffer; readonly rollJitterMs: bigint };
interface AppendBatchPlan {
  readonly prepared: PreparedAppendBatch[];
  readonly plannedProducerStates: Map<bigint, ProducerState>;
  readonly nextOffset: bigint;
}

export class PartitionLogRecovery extends PartitionLogRuntime {
  /** @internal */
  protected async recover(): Promise<void> {
    this.invalidateProducerStateExpirationIndex();
    if (this.segments.length === 0) {
      throw new KafkaProtocolError('Kafka partition log failed to open');
    }
    await this.removeEmptyRecoverySegments();
    const readRecoveryAt = this.createRecoveryReader();
    for (let segmentIndex = 0; segmentIndex < this.segments.length; segmentIndex += 1) {
      const segment = this.segments[segmentIndex];
      if (!segment) {
        throw new KafkaProtocolError('Kafka log ' + this.options.path + ' has a missing segment');
      }
      this.advanceRecoveryOffset(segment);
      await this.recoverSegment(segment, segmentIndex, readRecoveryAt);
    }
    this.activeSegment = this.segments[this.segments.length - 1];
    for (const segment of this.segments) {
      this.finalizeTimeIndex(segment);
    }
    await this.removeOrphanIndexFiles();
    for (const segment of this.segments) {
      await this.persistSegmentIndexes(segment);
    }
  }

  /** @internal */
  protected async removeEmptyRecoverySegments(): Promise<void> {
    while (this.segments.length > 1 && this.segments.at(-1)?.size === 0) {
      const empty = this.segments.pop();
      if (empty) {
        await empty.file.close();
        await unlink(empty.path);
      }
    }
    const emptyLegacy = this.segments.length > 1 && this.segments[0]?.size === 0 &&
      this.segments[0].baseOffset === 0n;
    if (emptyLegacy) {
      const removed = this.segments.shift();
      if (removed) {
        await removed.file.close();
        await unlink(removed.path);
        this.nextOffsetValue = this.segments[0]?.baseOffset ?? 0n;
      }
    }
  }

  /** @internal */
  protected createRecoveryReader(): RecoveryReader {
    const cache: RecoveryReadCache = {
      buffer: Buffer.allocUnsafe(recoveryReadBufferBytes),
      segment: undefined,
      position: -1,
      bytes: 0,
    };
    return (segment, position, byteLength) => this.readRecoveryBytes(cache, segment, position, byteLength);
  }

  /** @internal */
  protected async readRecoveryBytes(
    cache: RecoveryReadCache,
    segment: LogSegment,
    position: number,
    byteLength: number,
  ): Promise<Buffer> {
    if (byteLength > cache.buffer.byteLength) {
      return this.readAt(segment, position, byteLength);
    }
    const cacheEnd = cache.position + cache.bytes;
    if (cache.segment === segment && position >= cache.position && position + byteLength <= cacheEnd) {
      const offset = position - cache.position;
      return cache.buffer.subarray(offset, offset + byteLength);
    }
    const bytesRead = await this.readRecoveryBuffer(cache.buffer, segment, position);
    if (bytesRead < byteLength) {
      throw new KafkaProtocolError('Kafka log segment ' + segment.path + ' ended while reading a record batch');
    }
    cache.segment = segment;
    cache.position = position;
    cache.bytes = bytesRead;
    return cache.buffer.subarray(0, byteLength);
  }

  /** @internal */
  protected async readRecoveryBuffer(buffer: Buffer, segment: LogSegment, position: number): Promise<number> {
    let bytesRead = 0;
    const bytesToRead = Math.min(buffer.byteLength, segment.size - position);
    while (bytesRead < bytesToRead) {
      const result = await segment.file.read(buffer, bytesRead, bytesToRead - bytesRead, position + bytesRead);
      if (result.bytesRead === 0) {
        throw new KafkaProtocolError('Kafka log segment ' + segment.path + ' ended while reading a record batch');
      }
      bytesRead += result.bytesRead;
    }
    return bytesRead;
  }

  /** @internal */
  protected advanceRecoveryOffset(segment: LogSegment): void {
    if (segment.baseOffset === this.nextOffsetValue) {
      return;
    }
    const snapshotCoversGap = segment.baseOffset > this.nextOffsetValue && segment.baseOffset <= this.stateSnapshotOffset;
    if (!snapshotCoversGap) {
      throw new KafkaProtocolError('Kafka log ' + this.options.path + ' has a discontinuous segment sequence');
    }
    this.nextOffsetValue = segment.baseOffset;
  }

  /** @internal */
  protected async recoverSegment(segment: LogSegment, segmentIndex: number, readAt: RecoveryReader): Promise<void> {
    const isLastSegment = segmentIndex === this.segments.length - 1;
    const result = await this.scanRecoverySegment(segment, readAt);
    if (segment.size > 0 && result.firstBatchOffset === undefined && result.truncateAt === undefined) {
      throw new KafkaProtocolError('Kafka log segment ' + segment.path + ' contains no complete record batches');
    }
    if (result.truncateAt !== undefined) {
      await this.truncateRecoveryTail(segment, result.truncateAt, isLastSegment);
    }
    if (!isLastSegment && segment.size === 0) {
      throw new KafkaProtocolError('Kafka log ' + this.options.path + ' contains an empty non-final segment');
    }
  }

  /** @internal */
  protected async scanRecoverySegment(
    segment: LogSegment,
    readAt: RecoveryReader,
  ): Promise<RecoveryScanResult> {
    let position = 0;
    let firstBatchOffset: bigint | undefined;
    while (position < segment.size) {
      const batch = await this.recoverBatchAt(segment, position, firstBatchOffset === undefined, readAt);
      if (!batch) {
        return { firstBatchOffset, truncateAt: position };
      }
      if (firstBatchOffset === undefined) {
        firstBatchOffset = batch.baseOffset;
      }
      this.applyRecoveredBatch(batch);
      position += batch.byteLength;
    }
    return { firstBatchOffset, truncateAt: undefined };
  }

  /** @internal */
  protected async recoverBatchAt(
    segment: LogSegment,
    position: number,
    isFirstBatch: boolean,
    readAt: RecoveryReader,
  ): Promise<StoredBatch | undefined> {
    const remainingBytes = segment.size - position;
    // A torn header may contain an arbitrary length. Only treat it as a
    // short tail when even the smallest encoded batch could not fit.
    // truncateRecoveryTail still checks the segment and saved watermark.
    if (remainingBytes < batchHeaderBytes + minimumBatchLength) {
      return undefined;
    }
    const header = await readAt(segment, position, batchHeaderBytes);
    const headerView = new DataView(header.buffer, header.byteOffset, header.byteLength);
    const baseOffset = headerView.getBigInt64(0, false);
    const batchLength = headerView.getInt32(8, false);
    this.validateRecoveryBatchLength(batchLength, segment);
    const batchBytesLength = batchHeaderBytes + batchLength;
    if (batchBytesLength > remainingBytes) {
      return undefined;
    }
    const batchBytes = await readAt(segment, position, batchBytesLength);
    const batchView = new DataView(batchBytes.buffer, batchBytes.byteOffset, batchBytes.byteLength);
    const lastOffsetDelta = batchView.getInt32(23, false);
    const decoded = decodeRecordSetWithPosition(batchBytes, {
      includeControlRecords: true,
      skipOrdinaryRecordParsing: true,
    });
    const recordBatch = this.validateRecoveryRecordBatch(decoded, lastOffsetDelta, baseOffset, segment, isFirstBatch);
    const endOffset = baseOffset + BigInt(lastOffsetDelta) + 1n;
    return {
      baseOffset,
      endOffset,
      leaderEpoch: batchView.getInt32(12, false),
      maxTimestamp: batchView.getBigInt64(35, false),
      producerId: recordBatch.producerId,
      producerEpoch: recordBatch.producerEpoch,
      baseSequence: recordBatch.baseSequence,
      lastOffsetDelta: recordBatch.lastOffsetDelta,
      isTransactional: recordBatch.isTransactional,
      isControlBatch: recordBatch.isControlBatch,
      ...(recordBatch.controlRecordType === undefined ? {} : { controlRecordType: recordBatch.controlRecordType }),
      ...(recordBatch.coordinatorEpoch === undefined ? {} : { coordinatorEpoch: recordBatch.coordinatorEpoch }),
      segmentBaseOffset: segment.baseOffset,
      position,
      byteLength: batchBytesLength,
    };
  }

  /** @internal */
  protected validateRecoveryBatchLength(batchLength: number, segment: LogSegment): void {
    const isValid = batchLength >= minimumBatchLength && batchLength <= maxRecordBatchBytes - batchHeaderBytes;
    if (isValid) {
      return;
    }
    throw new KafkaProtocolError('Kafka log segment ' + segment.path + ' contains invalid batch length ' + batchLength);
  }

  /** @internal */
  protected validateRecoveryRecordBatch(
    decoded: ReturnType<typeof decodeRecordSetWithPosition>,
    lastOffsetDelta: number,
    baseOffset: bigint,
    segment: LogSegment,
    isFirstBatch: boolean,
  ): ReturnType<typeof decodeRecordSetWithPosition>['batches'][number] {
    if (lastOffsetDelta < 0 || baseOffset !== this.nextOffsetValue ||
      decoded.nextOffset !== baseOffset + BigInt(lastOffsetDelta) + 1n) {
      throw new KafkaProtocolError('Kafka log ' + this.options.path + ' has a discontinuous offset sequence');
    }
    const recordBatch = decoded.batches[0];
    if (!recordBatch) {
      throw new KafkaProtocolError('Kafka log segment ' + segment.path + ' has an empty record batch');
    }
    if (isFirstBatch && baseOffset !== segment.baseOffset) {
      throw new KafkaProtocolError('Kafka log segment ' + segment.path + ' has an invalid base offset');
    }
    return recordBatch;
  }

  /** @internal */
  protected applyRecoveredBatch(batch: StoredBatch): void {
    this.batches.push(batch);
    this.indexBatch(this.segmentFor(batch.segmentBaseOffset), batch);
    if (batch.endOffset > this.stateSnapshotOffset && batch.producerId >= 0n) {
      const state = advanceProducerState(
        this.producerStates.get(batch.producerId),
        batch.producerEpoch,
        batch.baseSequence,
        batch.lastOffsetDelta,
        batch.baseOffset,
        batch.maxTimestamp,
        batch.coordinatorEpoch,
      );
      this.producerStates.set(batch.producerId, state);
      this.recordProducerAppend(batch.producerId, batch.endOffset);
    }
    if (batch.endOffset > this.stateSnapshotOffset) {
      this.recordLeaderEpoch(this.leaderEpochEndOffsets, batch);
    }
    this.applyTransactionBatch(batch);
    this.nextOffsetValue = batch.endOffset;
  }

  /** @internal */
  protected async truncateRecoveryTail(segment: LogSegment, truncateAt: number, isLastSegment: boolean): Promise<void> {
    if (!isLastSegment) {
      throw new KafkaProtocolError('Kafka log segment ' + segment.path + ' has an incomplete non-final tail');
    }
    // Validate the persisted watermark before discarding any bytes.
    await this.loadHighWatermark();
    process.emitWarning('Discarding incomplete tail of ' + segment.path + ' at byte ' + truncateAt +
      ' (' + (segment.size - truncateAt) + ' bytes)', { code: 'KAFKA_INCOMPLETE_LOG_TAIL' });
    await segment.file.truncate(truncateAt);
    await segment.file.sync();
    segment.size = truncateAt;
  }

  /** @internal */
  protected async appendBatches(
    recordSet: Uint8Array,
    rejectTransactions = false,
    leaderEpoch?: number,
    allowSequenceLessProducerBatches = false,
    appendWindowElapsed = false,
  ): Promise<bigint> {
    const activeSegment = this.validateAppendRequest(recordSet, leaderEpoch);
    await this.expireProducerStates(Date.now());
    const plan = this.prepareAppendBatchPlan(
      recordSet,
      activeSegment,
      rejectTransactions,
      leaderEpoch,
      allowSequenceLessProducerBatches,
    );
    await this.writePreparedAppendBatches(plan.prepared, appendWindowElapsed);
    const appendedBatches = await this.commitPreparedAppendBatches(plan);
    await this.persistAppendBatchIndexes(appendedBatches);
    if (this.options.singleReplica) {
      await this.advanceHighWatermarkInMemory(plan.nextOffset);
    }
    return plan.prepared[0]?.baseOffset ?? plan.nextOffset;
  }

  /** @internal */
  protected validateAppendRequest(recordSet: Uint8Array, leaderEpoch: number | undefined): LogSegment {
    if (recordSet.byteLength === 0) {
      throw new KafkaProtocolError('Kafka Produce request contains an empty record set');
    }
    const activeSegment = this.activeSegment;
    if (!activeSegment || (this.isClosed && !this.closeRequested)) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    if (leaderEpoch !== undefined &&
      (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < 0 || leaderEpoch > 0x7fff_ffff)) {
      throw new KafkaProtocolError('Kafka leader epoch must be a non-negative INT32');
    }
    return activeSegment;
  }

  /** @internal */
  protected prepareAppendBatchPlan(
    recordSet: Uint8Array,
    activeSegment: LogSegment,
    rejectTransactions: boolean,
    leaderEpoch: number | undefined,
    allowSequenceLessProducerBatches: boolean,
  ): AppendBatchPlan {
    const prepared: PreparedAppendBatch[] = [];
    const plannedProducerStates = new Map<bigint, ProducerState>();
    const segmentState: AppendSegmentPlanningState = {
      baseOffset: activeSegment.baseOffset,
      size: activeSegment.size,
      createdAtMs: activeSegment.createdAtMs,
      rollJitterMs: activeSegment.rollJitterMs,
      firstBatchTimestamp: activeSegment.firstBatchTimestamp,
      offsetIndexEntryCount: activeSegment.offsetIndexEntries.length,
      timeIndexEntryCount: activeSegment.timeIndexEntries.length,
      lastOffsetIndexOffset: activeSegment.offsetIndexEntries.at(-1)?.offset,
      lastTimeIndexTimestamp: activeSegment.timeIndexEntries.at(-1)?.timestamp,
      lastTimeIndexOffset: activeSegment.timeIndexEntries.at(-1)?.offset,
      bytesSinceLastIndexEntry: activeSegment.bytesSinceLastIndexEntry,
      maxTimestampSoFar: activeSegment.maxTimestampSoFar,
      maxTimestampOffset: activeSegment.maxTimestampOffset,
    };
    let nextOffset = this.nextOffsetValue;
    let position = 0;
    while (position < recordSet.byteLength) {
      const parsed = this.parseAppendBatch(recordSet, position, leaderEpoch);
      this.validateAppendBatchPolicy(parsed, rejectTransactions, allowSequenceLessProducerBatches);
      const baseOffset = nextOffset;
      this.planAppendProducerState(parsed, baseOffset, plannedProducerStates);
      parsed.view.setBigInt64(0, baseOffset, false);
      this.updateAppendSegmentState(parsed, baseOffset, segmentState);
      prepared.push(this.createPreparedAppendBatch(parsed, baseOffset, segmentState));
      this.updateAppendSegmentIndexState(parsed, baseOffset, segmentState);
      nextOffset = baseOffset + BigInt(parsed.lastOffsetDelta) + 1n;
      segmentState.size += parsed.byteLength;
      position += parsed.byteLength;
    }
    return { prepared, plannedProducerStates, nextOffset };
  }

  /** @internal */
  protected parseAppendBatch(recordSet: Uint8Array, position: number, leaderEpoch: number | undefined): ParsedAppendBatch {
    if (recordSet.byteLength - position < batchHeaderBytes) {
      throw new KafkaProtocolError('Kafka Produce request ends with an incomplete record batch');
    }
    const view = new DataView(recordSet.buffer, recordSet.byteOffset + position, recordSet.byteLength - position);
    const batchLength = view.getInt32(8, false);
    if (batchLength < minimumBatchLength) {
      throw new KafkaProtocolError('Kafka Produce record batch has invalid length ' + batchLength);
    }
    if (batchLength > maxRecordBatchBytes - batchHeaderBytes) {
      throw new KafkaProtocolError('Kafka Produce record batch exceeds the supported INT32 size');
    }
    const byteLength = batchHeaderBytes + batchLength;
    if (byteLength > recordSet.byteLength - position) {
      throw new KafkaProtocolError('Kafka Produce request contains an incomplete record batch');
    }
    const bytes = Buffer.from(recordSet.subarray(position, position + byteLength));
    const batchView = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    if (leaderEpoch !== undefined) {
      batchView.setInt32(12, leaderEpoch, false);
    }
    const sourceBaseOffset = batchView.getBigInt64(0, false);
    const lastOffsetDelta = batchView.getInt32(23, false);
    const decoded = decodeRecordSetWithPosition(bytes, {
      validateOnly: {},
    });
    if (lastOffsetDelta < 0 || decoded.nextOffset === null ||
      decoded.nextOffset !== sourceBaseOffset + BigInt(lastOffsetDelta) + 1n) {
      throw new KafkaProtocolError('Kafka Produce record batch has an invalid offset range');
    }
    const recordBatch = decoded.batches[0];
    if (!recordBatch || decoded.batches.length !== 1) {
      throw new KafkaProtocolError('Kafka Produce record batch metadata is missing or ambiguous');
    }
    return { bytes, view: batchView, byteLength, lastOffsetDelta, recordBatch };
  }

  /** @internal */
  protected validateAppendBatchPolicy(
    parsed: ParsedAppendBatch,
    rejectTransactions: boolean,
    allowSequenceLessProducerBatches: boolean,
  ): void {
    const batch = parsed.recordBatch;
    if (batch.producerId >= 0n && !batch.isControlBatch && batch.baseSequence < 0 &&
      !allowSequenceLessProducerBatches) {
      throw new KafkaProduceError(invalidRecord,
        'Kafka client producer batches must include a non-negative sequence number');
    }
    if (rejectTransactions && batch.isTransactional) {
      throw new KafkaProduceError(invalidTransactionState,
        'Kafka transactions are not enabled on this broker');
    }
    if (rejectTransactions && batch.isControlBatch) {
      throw new KafkaProduceError(invalidRecord, 'Kafka clients cannot append control batches');
    }
    if (batch.isTransactional && !batch.isControlBatch) {
      const activeTransaction = this.ongoingTransactions.get(batch.producerId);
      if (activeTransaction && activeTransaction.producerEpoch !== batch.producerEpoch) {
        throw new KafkaProduceError(invalidTransactionState,
          'Kafka producer epoch changed during an open transaction');
      }
    }
  }

  /** @internal */
  protected planAppendProducerState(
    parsed: ParsedAppendBatch,
    baseOffset: bigint,
    plannedProducerStates: Map<bigint, ProducerState>,
  ): void {
    const batch = parsed.recordBatch;
    if (batch.producerId < 0n) {
      return;
    }
    const wasPlannedInRequest = plannedProducerStates.has(batch.producerId);
    const previousState = plannedProducerStates.get(batch.producerId) ?? this.producerStates.get(batch.producerId);
    try {
      const state = advanceProducerState(
        previousState,
        batch.producerEpoch,
        batch.baseSequence,
        batch.lastOffsetDelta,
        baseOffset,
        parsed.view.getBigInt64(35, false),
        batch.coordinatorEpoch,
      );
      plannedProducerStates.set(batch.producerId, state);
      producerIdDebug(
        'Produce producer ID %s epoch %d sequence %d records %d assigned base offset %s',
        batch.producerId,
        batch.producerEpoch,
        batch.baseSequence,
        batch.recordCount,
        baseOffset,
      );
    } catch (cause) {
      producerIdDebug(
        'Produce producer ID %s epoch %d sequence %d records %d after epoch %d sequence %d failed: %O',
        batch.producerId,
        batch.producerEpoch,
        batch.baseSequence,
        batch.recordCount,
        previousState?.epoch ?? -1,
        previousState?.lastSequence ?? -1,
        cause,
      );
      if (wasPlannedInRequest && cause instanceof KafkaProduceError && cause.errorCode === duplicateSequenceNumber) {
        throw new KafkaProduceError(
          outOfOrderSequenceNumber,
          'Kafka Produce request repeats a producer sequence within the same request',
        );
      }
      throw cause;
    }
  }

  /** @internal */
  protected updateAppendSegmentState(
    parsed: ParsedAppendBatch,
    baseOffset: bigint,
    state: AppendSegmentPlanningState,
  ): void {
    const batchTimestamp = parsed.view.getBigInt64(35, false);
    if (this.shouldRollAppendSegment(parsed.byteLength, batchTimestamp, state)) {
      state.baseOffset = baseOffset;
      state.size = 0;
      state.createdAtMs = Date.now();
      state.rollJitterMs = randomSegmentRollJitter(this.runtimeConfig.logSegmentJitterMs);
      state.firstBatchTimestamp = undefined;
      state.offsetIndexEntryCount = 0;
      state.timeIndexEntryCount = 0;
      state.lastOffsetIndexOffset = undefined;
      state.lastTimeIndexTimestamp = undefined;
      state.lastTimeIndexOffset = undefined;
      state.bytesSinceLastIndexEntry = 0;
      state.maxTimestampSoFar = -1n;
      state.maxTimestampOffset = -1n;
    }
    if (state.size === 0) {
      state.firstBatchTimestamp = batchTimestamp >= 0n ? batchTimestamp : null;
    }
  }

  /** @internal */
  protected updateAppendSegmentIndexState(
    parsed: ParsedAppendBatch,
    baseOffset: bigint,
    state: AppendSegmentPlanningState,
  ): void {
    const maxTimestamp = parsed.view.getBigInt64(35, false);
    const endOffset = baseOffset + BigInt(parsed.lastOffsetDelta) + 1n;
    if (maxTimestamp > state.maxTimestampSoFar) {
      state.maxTimestampSoFar = maxTimestamp;
      state.maxTimestampOffset = endOffset - 1n;
    }
    if (state.bytesSinceLastIndexEntry > this.runtimeConfig.logIndexIntervalBytes) {
      const offset = endOffset - 1n;
      if (state.offsetIndexEntryCount <
        sparseIndexMaxEntries(this.runtimeConfig.logIndexSizeMaxBytes, offsetIndexEntryBytes) &&
        (state.lastOffsetIndexOffset === undefined || offset > state.lastOffsetIndexOffset)) {
        state.offsetIndexEntryCount += 1;
        state.lastOffsetIndexOffset = offset;
      }
      if (state.timeIndexEntryCount <
        sparseIndexMaxEntries(this.runtimeConfig.logIndexSizeMaxBytes, timeIndexEntryBytes) &&
        state.maxTimestampSoFar >= 0n &&
        (state.lastTimeIndexTimestamp === undefined ||
          (state.maxTimestampSoFar > state.lastTimeIndexTimestamp &&
            state.maxTimestampOffset > (state.lastTimeIndexOffset ?? -1n)))) {
        state.timeIndexEntryCount += 1;
        state.lastTimeIndexTimestamp = state.maxTimestampSoFar;
        state.lastTimeIndexOffset = state.maxTimestampOffset;
      }
      state.bytesSinceLastIndexEntry = 0;
    }
    state.bytesSinceLastIndexEntry += parsed.byteLength;
  }

  /** @internal */
  protected shouldRollAppendSegment(
    batchBytesLength: number,
    batchTimestamp: bigint,
    state: AppendSegmentPlanningState,
  ): boolean {
    let timeSinceSegmentStarted = 0n;
    if (state.firstBatchTimestamp === null) {
      timeSinceSegmentStarted = BigInt(Date.now() - state.createdAtMs);
    } else if (state.firstBatchTimestamp !== undefined) {
      timeSinceSegmentStarted = batchTimestamp - state.firstBatchTimestamp;
    }
    const retentionMs = this.runtimeConfig.retentionMs;
    const retentionBytes = this.runtimeConfig.retentionBytes;
    const shouldRollForRetentionTime = retentionMs >= 0n && timeSinceSegmentStarted >= retentionMs;
    const shouldRollForZeroByteRetention = retentionBytes === 0n;
    const currentSegmentCompactionTimestamp = state.firstBatchTimestamp !== undefined &&
      state.firstBatchTimestamp !== null
      ? state.firstBatchTimestamp
      : BigInt(state.createdAtMs);
    const shouldRollForCompactionLag = this.runtimeConfig.compactionEnabled &&
      BigInt(Date.now()) - currentSegmentCompactionTimestamp >= this.runtimeConfig.maxCompactionLagMs;
    const segmentRollMs = this.runtimeConfig.logSegmentMs - state.rollJitterMs;
    const shouldRollForIndexSize = state.offsetIndexEntryCount >=
      sparseIndexMaxEntries(this.runtimeConfig.logIndexSizeMaxBytes, offsetIndexEntryBytes) ||
      state.timeIndexEntryCount >=
      sparseIndexMaxEntries(this.runtimeConfig.logIndexSizeMaxBytes, timeIndexEntryBytes);
    return state.size > 0 && (state.size + batchBytesLength > this.runtimeConfig.logSegmentBytes ||
      timeSinceSegmentStarted >= segmentRollMs || shouldRollForRetentionTime ||
      shouldRollForZeroByteRetention || shouldRollForCompactionLag || shouldRollForIndexSize);
  }

  /** @internal */
  protected createPreparedAppendBatch(
    parsed: ParsedAppendBatch,
    baseOffset: bigint,
    state: AppendSegmentPlanningState,
  ): PreparedAppendBatch {
    const batch = parsed.recordBatch;
    return {
      baseOffset,
      endOffset: baseOffset + BigInt(parsed.lastOffsetDelta) + 1n,
      leaderEpoch: parsed.view.getInt32(12, false),
      maxTimestamp: parsed.view.getBigInt64(35, false),
      producerId: batch.producerId,
      producerEpoch: batch.producerEpoch,
      baseSequence: batch.baseSequence,
      lastOffsetDelta: batch.lastOffsetDelta,
      isTransactional: batch.isTransactional,
      isControlBatch: batch.isControlBatch,
      ...(batch.controlRecordType === undefined ? {} : { controlRecordType: batch.controlRecordType }),
      ...(batch.coordinatorEpoch === undefined ? {} : { coordinatorEpoch: batch.coordinatorEpoch }),
      segmentBaseOffset: state.baseOffset,
      rollJitterMs: state.rollJitterMs,
      position: state.size,
      byteLength: parsed.byteLength,
      bytes: parsed.bytes,
    };
  }

  /** @internal */
  protected async writePreparedAppendBatches(
    prepared: readonly PreparedAppendBatch[],
    appendWindowElapsed: boolean,
  ): Promise<void> {
    const outputBySegment = this.groupAppendBatchesBySegment(prepared);
    const rollJitterBySegment = new Map(prepared.map(({ segmentBaseOffset, rollJitterMs }) =>
      [segmentBaseOffset, rollJitterMs] as const));
    const createdSegments: LogSegment[] = [];
    const initialSegmentSizes = new Map<LogSegment, number>();
    const writtenBytesBySegment = new Map<LogSegment, number>();
    const messageCountsBySegment = new Map<bigint, bigint>();
    for (const batch of prepared) {
      const previousCount = messageCountsBySegment.get(batch.segmentBaseOffset) ?? 0n;
      messageCountsBySegment.set(batch.segmentBaseOffset, previousCount + BigInt(batch.lastOffsetDelta + 1));
    }
    try {
      await this.createAppendOutputSegments(outputBySegment, rollJitterBySegment, createdSegments);
      this.segments.sort((left, right) => compareOrderedScalars(left.baseOffset, right.baseOffset));
      this.activeSegment = this.segments[this.segments.length - 1];
      await this.writeAppendOutputSegments(outputBySegment, initialSegmentSizes, writtenBytesBySegment);
      this.updateAppendSegmentSizes(writtenBytesBySegment);
      await this.syncAppendSegmentDirectory(createdSegments);
      const messageCountsByFile = new Map([...writtenBytesBySegment.keys()].map((segment) => [
        segment.file,
        messageCountsBySegment.get(segment.baseOffset) ?? 0n,
      ]));
      await this.recordAppendFilesForFlush(messageCountsByFile, appendWindowElapsed);
    } catch (cause) {
      await this.rollbackAppendWrite(cause, createdSegments, initialSegmentSizes);
    }
  }

  /** @internal */
  protected groupAppendBatchesBySegment(
    prepared: readonly PreparedAppendBatch[],
  ): Map<bigint, Buffer[]> {
    const outputBySegment = new Map<bigint, Buffer[]>();
    for (const batch of prepared) {
      const output = outputBySegment.get(batch.segmentBaseOffset) ?? [];
      output.push(batch.bytes);
      outputBySegment.set(batch.segmentBaseOffset, output);
    }
    return outputBySegment;
  }

  /** @internal */
  protected async createAppendOutputSegments(
    outputBySegment: ReadonlyMap<bigint, readonly Buffer[]>,
    rollJitterBySegment: ReadonlyMap<bigint, bigint>,
    createdSegments: LogSegment[],
  ): Promise<void> {
    for (const baseOffset of outputBySegment.keys()) {
      if (this.segments.some((segment) => segment.baseOffset === baseOffset)) {
        continue;
      }
      const path = this.options.path + '.segment.' + baseOffset.toString().padStart(20, '0');
      const file = await open(path, 'ax+');
      const segment = createLogSegment(baseOffset, path, file, 0, Date.now(),
        rollJitterBySegment.get(baseOffset) ?? this.runtimeConfig.logSegmentJitterMs);
      this.segments.push(segment);
      createdSegments.push(segment);
    }
  }

  /** @internal */
  protected async writeAppendOutputSegments(
    outputBySegment: ReadonlyMap<bigint, readonly Buffer[]>,
    initialSegmentSizes: Map<LogSegment, number>,
    writtenBytesBySegment: Map<LogSegment, number>,
  ): Promise<void> {
    for (const [baseOffset, batches] of outputBySegment) {
      const segment = this.segmentFor(baseOffset);
      initialSegmentSizes.set(segment, segment.size);
      const outputBytes = await writeBufferVectors(segment.file, batches);
      writtenBytesBySegment.set(segment, outputBytes);
    }
  }

  /** @internal */
  protected updateAppendSegmentSizes(writtenBytesBySegment: ReadonlyMap<LogSegment, number>): void {
    for (const [segment, outputBytes] of writtenBytesBySegment) {
      segment.size += outputBytes;
    }
  }

  /** @internal */
  protected async syncAppendSegmentDirectory(createdSegments: readonly LogSegment[]): Promise<void> {
    if (createdSegments.length === 0) {
      return;
    }
    const directory = await open(dirname(this.options.path), 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  }

  /** @internal */
  protected async rollbackAppendWrite(
    cause: unknown,
    createdSegments: LogSegment[],
    initialSegmentSizes: ReadonlyMap<LogSegment, number>,
  ): Promise<never> {
    const rollbackFailures: unknown[] = [];
    for (const [segment, initialSize] of initialSegmentSizes) {
      try {
        await segment.file.truncate(initialSize);
        await segment.file.sync();
        segment.size = initialSize;
      } catch (rollbackCause) {
        rollbackFailures.push(rollbackCause);
      }
    }
    for (const segment of createdSegments.reverse()) {
      this.removeAppendSegmentFromIndex(segment);
      await this.closeAndUnlinkAppendSegment(segment, rollbackFailures);
    }
    this.activeSegment = this.segments[this.segments.length - 1];
    if (rollbackFailures.length > 0) {
      this.isClosed = true;
      await this.closeSegments().catch((closeCause: unknown) => rollbackFailures.push(closeCause));
      throw new AggregateError(
        [cause, ...rollbackFailures],
        'Kafka log ' + this.options.path + ' could not append or roll back record batches',
        { cause },
      );
    }
    await this.syncAppendDirectoryBestEffort();
    throw cause;
  }

  /** @internal */
  protected removeAppendSegmentFromIndex(segment: LogSegment): void {
    const index = this.segments.indexOf(segment);
    if (index >= 0) {
      this.segments.splice(index, 1);
    }
  }

  /** @internal */
  protected async closeAndUnlinkAppendSegment(segment: LogSegment, failures: unknown[]): Promise<void> {
    this.forgetDirtyAppendFile(segment.file);
    try {
      await segment.file.close();
    } catch (cause) {
      failures.push(cause);
    }
    try {
      await unlink(segment.path);
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        failures.push(cause);
      }
    }
  }

  /** @internal */
  protected async syncAppendDirectoryBestEffort(): Promise<void> {
    const directory = await open(dirname(this.options.path), 'r').catch(() => undefined);
    await directory?.sync().catch(() => undefined);
    await directory?.close().catch(() => undefined);
  }

  /** @internal */
  protected async commitPreparedAppendBatches(plan: AppendBatchPlan): Promise<StoredBatch[]> {
    const appendedBatches = plan.prepared.map((batch) => this.storedBatchFromPrepared(batch));
    this.batches.pushMany(appendedBatches);
    this.applyPlannedProducerStates(plan.plannedProducerStates);
    const previousTransactionCount = this.ongoingTransactions.size;
    const appendTimeMs = BigInt(Date.now());
    for (const batch of appendedBatches) {
      this.applyTransactionBatch(batch);
      this.recordLeaderEpoch(this.leaderEpochEndOffsets, batch);
      if (batch.producerId >= 0n) {
        this.recordProducerAppend(batch.producerId, batch.endOffset, appendTimeMs);
      }
    }
    this.notePlannedProducerExpirations(plan.plannedProducerStates);
    this.nextOffsetValue = plan.nextOffset;
    if (this.logStartOffsetValue > 0n && this.ongoingTransactions.size < previousTransactionCount) {
      const retainedOffset = this.localLogStartOffsetValue > this.logStartOffsetValue
        ? this.localLogStartOffsetValue
        : this.logStartOffsetValue;
      await this.advanceStateSnapshot(
        retainedOffset,
        this.runtimeConfig.remoteStorageEnabled && this.localLogStartOffsetValue > this.logStartOffsetValue,
      );
      await this.pruneSegmentsBeforeLogStart(retainedOffset);
    }
    return appendedBatches;
  }

  /** @internal */
  protected storedBatchFromPrepared(batch: PreparedAppendBatch): StoredBatch {
    const { bytes: _bytes, ...storedBatch } = batch;
    return storedBatch;
  }

  /** @internal */
  protected applyPlannedProducerStates(plannedProducerStates: ReadonlyMap<bigint, ProducerState>): void {
    for (const [producerId, state] of plannedProducerStates) {
      this.producerStates.set(producerId, state);
    }
  }

  /** @internal */
  protected notePlannedProducerExpirations(plannedProducerStates: ReadonlyMap<bigint, ProducerState>): void {
    for (const producerId of plannedProducerStates.keys()) {
      const state = this.producerStates.get(producerId);
      if (state) {
        this.noteProducerStateExpiration(producerId);
      }
    }
  }

  /** @internal */
  protected async persistAppendBatchIndexes(appendedBatches: readonly StoredBatch[]): Promise<void> {
    for (const batch of appendedBatches) {
      const segment = this.segmentFor(batch.segmentBaseOffset);
      this.indexBatch(segment, batch);
      segment.indexDirty = true;
    }
    for (const segment of this.segments) {
      if (segment !== this.activeSegment && segment.indexDirty) {
        this.finalizeTimeIndex(segment);
      }
    }
    const segmentsToPersist = this.indexPersistenceFailed
      ? this.segments.filter((segment) => segment !== this.activeSegment)
      : this.segments.filter((segment) => segment !== this.activeSegment && segment.indexDirty);
    await this.persistIndexesBestEffort(segmentsToPersist);
  }

  /** @internal */
  protected async appendFollowerBatches(recordSet: Uint8Array, leaderEpoch: number): Promise<bigint> {
    if (recordSet.byteLength === 0) {
      throw new KafkaProtocolError('Kafka replicated record set must not be empty');
    }
    let position = 0;
    let expectedOffset = this.nextOffsetValue;
    let appendLength = 0;
    while (position < recordSet.byteLength) {
      if (recordSet.byteLength - position < batchHeaderBytes) {
        throw new KafkaProtocolError('Kafka replicated record set ends with an incomplete record batch');
      }
      const view = new DataView(recordSet.buffer, recordSet.byteOffset + position, recordSet.byteLength - position);
      const baseOffset = view.getBigInt64(0, false);
      const batchLength = view.getInt32(8, false);
      if (batchLength < minimumBatchLength || batchLength > maxRecordBatchBytes - batchHeaderBytes) {
        throw new KafkaProtocolError(`Kafka replicated record batch has invalid length ${batchLength}`);
      }
      const batchBytesLength = batchHeaderBytes + batchLength;
      if (batchBytesLength > recordSet.byteLength - position) {
        throw new KafkaProtocolError('Kafka replicated record set contains an incomplete record batch');
      }
      const batchBytes = recordSet.subarray(position, position + batchBytesLength);
      const batchView = new DataView(batchBytes.buffer, batchBytes.byteOffset, batchBytes.byteLength);
      const lastOffsetDelta = batchView.getInt32(23, false);
      const batchLeaderEpoch = batchView.getInt32(12, false);
      const decoded = decodeRecordSetWithPosition(batchBytes);
      if (lastOffsetDelta < 0 || decoded.nextOffset !== baseOffset + BigInt(lastOffsetDelta) + 1n ||
        baseOffset !== expectedOffset) {
        throw new KafkaProtocolError('Kafka replicated record batches do not continue the local log');
      }
      if (batchLeaderEpoch > leaderEpoch) {
        break;
      }
      expectedOffset = baseOffset + BigInt(lastOffsetDelta) + 1n;
      appendLength = position + batchBytesLength;
      position += batchBytesLength;
    }
    if (appendLength === 0) {
      return this.nextOffsetValue;
    }
    return this.appendBatches(recordSet.subarray(0, appendLength), false, undefined, true);
  }

  /** @internal */
  protected planTruncation(offset: bigint): LogTruncationPlan | undefined {
    if (this.isClosed) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    if (offset > this.nextOffsetValue || offset < this.logStartOffset) {
      throw new KafkaProtocolError('Kafka log truncation offset is outside the local log range');
    }
    if (offset === this.nextOffsetValue) {
      return undefined;
    }

    let keepBatchCount = 0;
    let keepSegmentCount = 1;
    let targetSegment = this.segments[0];
    let truncatePosition = 0;
    const firstStoredOffset = this.batches.get(0)?.baseOffset ?? this.nextOffsetValue;
    if (offset !== 0n && offset === firstStoredOffset) {
      keepBatchCount = 0;
      keepSegmentCount = 1;
      truncatePosition = 0;
    } else if (offset !== 0n) {
      const boundaryIndex = this.batches.findIndex((batch) => batch.endOffset === offset);
      if (boundaryIndex < 0) {
        throw new KafkaProtocolError('Kafka log truncation offset must end at a record batch boundary');
      }
      keepBatchCount = boundaryIndex + 1;
      const lastKeptBatch = this.batches.get(boundaryIndex);
      if (!lastKeptBatch) {
        throw new KafkaProtocolError('Kafka log truncation boundary is missing its record batch');
      }
      targetSegment = this.segmentFor(lastKeptBatch.segmentBaseOffset);
      keepSegmentCount = this.segments.indexOf(targetSegment) + 1;
      if (keepSegmentCount < 1) {
        throw new KafkaProtocolError('Kafka log truncation target segment is missing');
      }
      truncatePosition = lastKeptBatch.position + lastKeptBatch.byteLength;
    }
    if (!targetSegment || (offset === 0n && targetSegment.baseOffset !== 0n)) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    return {
      offset,
      targetSegment,
      keepBatchCount,
      keepSegmentCount,
      truncatePosition,
    };
  }

  /** @internal */
  protected async truncateBatches(plan: LogTruncationPlan): Promise<void> {
    const { offset, targetSegment, keepBatchCount, keepSegmentCount, truncatePosition } = plan;
    try {
      await targetSegment.file.truncate(truncatePosition);
      await targetSegment.file.sync();
      this.forgetDirtyAppendFile(targetSegment.file);
      for (const segment of this.segments.slice(keepSegmentCount)) {
        this.forgetDirtyAppendFile(segment.file);
        await segment.file.close();
        await unlink(segment.path);
        await this.deleteSegmentIndexes(segment);
      }
      const directory = await open(dirname(this.options.path), 'r');
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
    } catch (cause) {
      this.isClosed = true;
      await this.closeSegments().catch(() => undefined);
      throw new KafkaProtocolError(`Kafka log ${this.options.path} could not be truncated`, { cause });
    }
    targetSegment.size = truncatePosition;
    this.segments.splice(keepSegmentCount);
    this.activeSegment = targetSegment;
    this.batches.truncate(keepBatchCount);
    this.nextOffsetValue = offset;
    this.rebuildProducerStates();
    this.rebuildSegmentIndexes();
    await this.removeOrphanIndexFiles();
    await this.persistIndexesBestEffort(this.segments);
  }

  /** @internal */
  protected rebuildProducerStates(): void {
    this.invalidateProducerStateExpirationIndex();
    this.resetProducerAppendTimes();
    this.producerStates.clear();
    for (const [producerId, state] of this.producerStateBase) {
      this.producerStates.set(producerId, state);
    }
    replaceArrayContents(this.leaderEpochEndOffsets, this.leaderEpochBaseEntries);
    this.ongoingTransactions.clear();
    for (const segment of this.segments) {
      segment.transactionIndexEntries.length = 0;
    }
    for (const batch of this.batches) {
      if (batch.endOffset > this.stateSnapshotOffset && batch.producerId >= 0n) {
        const state = advanceProducerState(
          this.producerStates.get(batch.producerId),
          batch.producerEpoch,
          batch.baseSequence,
          batch.lastOffsetDelta,
          batch.baseOffset,
          batch.maxTimestamp,
          batch.coordinatorEpoch,
        );
        this.producerStates.set(batch.producerId, state);
        this.recordProducerAppend(batch.producerId, batch.endOffset);
      }
      if (batch.endOffset > this.stateSnapshotOffset) {
        this.recordLeaderEpoch(this.leaderEpochEndOffsets, batch);
      }
      this.applyTransactionBatch(batch);
    }
    this.rebuildProducerStateExpirationIndex();
  }

  /** @internal */
  protected applyTransactionBatch(batch: StoredBatch | undefined): void {
    if (!batch?.isTransactional || batch.producerId < 0n) {
      return;
    }
    const wasOngoing = this.ongoingTransactions.has(batch.producerId);
    if (batch.isControlBatch) {
      const transaction = this.ongoingTransactions.get(batch.producerId);
      if (transaction && batch.controlRecordType === 0) {
        const abortedTransaction: AbortedTransaction = {
          producerId: batch.producerId,
          firstOffset: transaction.firstOffset,
          markerOffset: batch.baseOffset,
        };
        this.segmentFor(batch.segmentBaseOffset).transactionIndexEntries.push(abortedTransaction);
      }
      if (transaction && (batch.controlRecordType === 0 || batch.controlRecordType === 1)) {
        this.ongoingTransactions.delete(batch.producerId);
      }
      if (wasOngoing !== this.ongoingTransactions.has(batch.producerId)) {
        this.invalidateProducerStateExpirationIndex();
      }
      return;
    }
    if (!this.ongoingTransactions.has(batch.producerId)) {
      this.ongoingTransactions.set(batch.producerId, {
        firstOffset: batch.baseOffset,
        producerEpoch: batch.producerEpoch,
      });
      this.invalidateProducerStateExpirationIndex();
    }
  }

  /** @internal */
  protected getAbortedTransactions(offset: bigint, fetchedEndOffset: bigint): readonly {
    readonly producerId: bigint;
    readonly firstOffset: bigint;
    readonly markerOffset: bigint;
  }[] {
    const result: Array<{ readonly producerId: bigint; readonly firstOffset: bigint; readonly markerOffset: bigint }> = [];
    for (const segment of this.segments) {
      const transactions = segment.transactionIndexEntries;
      let lower = 0;
      let upper = transactions.length;
      while (lower < upper) {
        const middle = lower + Math.floor((upper - lower) / 2);
        const transaction = transactions[middle];
        if (transaction && transaction.markerOffset < offset) {
          lower = middle + 1;
        } else {
          upper = middle;
        }
      }
      for (let index = lower; index < transactions.length; index += 1) {
        const transaction = transactions[index];
        if (transaction && transaction.firstOffset < fetchedEndOffset) {
          result.push({
            producerId: transaction.producerId,
            firstOffset: transaction.firstOffset,
            markerOffset: transaction.markerOffset,
          });
        }
      }
    }
    return result;
  }
}
