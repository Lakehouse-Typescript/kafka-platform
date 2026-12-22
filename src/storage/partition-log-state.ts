import { parsePartitionStateSnapshot } from './partition-log-snapshot.js';
import { defaultKafkaMaxDecompressedMessageBytes } from '../protocol/record-limits.js';
import { type CleanShutdownSegment, type FileHandle, type KafkaPartitionLogOptions, type KafkaPartitionLogResolvedRuntimeConfig, KafkaProtocolError, type LeaderEpochEndOffset, type LogSegment, type OngoingTransaction, type PendingAppendGroup, type ProducerState, type StoredBatch, StoredBatchIndex, advanceProducerState, basename, batchIndexEntryBytes, batchIndexHeaderBytes, batchIndexMagic, cleanShutdownEntryBytes, cleanShutdownHeaderBytes, cleanShutdownMaximumBytes, cleanShutdownPath, cleanerOffsetBytes, cleanerOffsetMagic, compareBigIntOffsets, crc32c, decodeBatchIndexEntry, decodeCleanShutdownMarker, decodeRecordSetWithPosition, defaultIndexIntervalBytes, defaultIndexSizeMaxBytes, defaultMaxCompactionLagMs, defaultMinCleanableDirtyRatio, defaultMinCompactionLagMs, defaultProducerIdExpirationMs, defaultSegmentBytes, defaultSegmentDeleteDelayMs, defaultSegmentJitterMs, defaultSegmentMs, dirname, encodeBatchIndexEntry, encodeCleanShutdownMarker, encodeOffsetIndex, encodePartitionStateSnapshot, encodeTimeIndex, encodeTransactionIndex, filterRecordBatchByRemovedOffsets, firstBigIntOffsetAtOrAfter, highWatermarkBytes, highWatermarkMagic, indexChecksumBytes, join, legacyHighWatermarkBytes, legacyHighWatermarkMagic, logStartOffsetBytes, logStartOffsetMagic, maxRecordBatchBytes, offsetIndexEntryBytes, open, randomBytes, readFile, readdir, rename, replaceArrayContents, sparseIndexMaxEntries, stat, syncDirectory, timeIndexEntryBytes, unlink, writeDurableFile } from './partition-log-internal.js';
import { type KafkaDelayedFileDeletion, linkToDelayedDeletion, moveToDelayedDeletion, scheduleDelayedDeletion } from './delayed-file-deletion.js';
import type { KafkaPartitionLog } from './partition-log.js';

export class PartitionLogStateBase {
  /** @internal */
  protected readonly batches = new StoredBatchIndex();
  /** @internal */
  protected readonly producerStates = new Map<bigint, ProducerState>();
  /** @internal */
  protected readonly producerStateBase = new Map<bigint, ProducerState>();
  /** @internal */
  protected readonly producerAppendTimes = new Map<bigint, { readonly timeMs: bigint; readonly endOffset: bigint }>();
  /** @internal */
  protected producerStateExpirationIndexInitialized = false;
  /** @internal */
  protected nextProducerStateExpirationAt: bigint | undefined;
  /** @internal */
  protected readonly leaderEpochBaseEntries: LeaderEpochEndOffset[] = [];
  /** @internal */
  protected readonly leaderEpochEndOffsets: LeaderEpochEndOffset[] = [];
  /** @internal */
  protected readonly ongoingTransactions = new Map<bigint, OngoingTransaction>();
  /** @internal */
  protected readonly segments: LogSegment[] = [];
  /** @internal */
  protected activeSegment: LogSegment | undefined;
  /** @internal */
  protected nextOffsetValue = 0n;
  /** @internal */
  protected highWatermarkValue = 0n;
  /** @internal */
  protected highWatermarkCheckpointDirty = false;
  /** @internal */
  protected logStartOffsetValue = 0n;
  /** @internal */
  protected localLogStartOffsetValue = 0n;
  /** @internal */
  protected localLogStartOffsetCheckpointLoaded = false;
  /** @internal */
  protected cleanerOffsetValue = 0n;
  /** @internal */
  protected stateSnapshotOffset = 0n;
  /** @internal */
  protected highWatermarkTail: Promise<void> = Promise.resolve();
  /** @internal */
  protected appendTail: Promise<void> = Promise.resolve();
  /** @internal */
  protected readonly dirtyAppendFiles = new Map<FileHandle, bigint>();
  /** @internal */
  protected dirtyAppendMessages = 0n;
  /** @internal */
  protected dirtyAppendStartedAtMs: number | undefined;
  /** @internal */
  protected pendingAppendGroup: PendingAppendGroup | undefined;
  /** @internal */
  protected readonly readOperations = new Set<Promise<unknown>>();
  /** @internal */
  protected indexPersistenceFailed = false;
  /** @internal */
  protected recoveredDamagedTail = false;
  /** @internal */
  protected isClosed = false;
  /** @internal */
  protected closeRequested = false;
  /** @internal */
  protected runtimeConfig: KafkaPartitionLogResolvedRuntimeConfig;
  /** @internal */
  protected redirectTransition: Promise<KafkaPartitionLog> | undefined;
  /** @internal */
  protected completeRedirectTransition: ((log: KafkaPartitionLog) => void) | undefined;
  /** @internal */
  protected redirectTarget: KafkaPartitionLog | undefined;
  /** @internal */
  protected readonly options: KafkaPartitionLogOptions;
  /** @internal */
  protected readonly syncAppendFiles: (files: readonly FileHandle[], appendWindowElapsed?: boolean) => Promise<void>;
  /** @internal */
  protected constructor(
    options: KafkaPartitionLogOptions,
    syncAppendFiles: (files: readonly FileHandle[], appendWindowElapsed?: boolean) => Promise<void>,
  ) {
    this.options = options;
    this.syncAppendFiles = syncAppendFiles;
    this.runtimeConfig = {
      maxMessageBytes: options.maxMessageBytes ?? options.maxBatchBytes,
      maxDecompressedMessageBytes: options.maxDecompressedMessageBytes ?? defaultKafkaMaxDecompressedMessageBytes,
      logSegmentBytes: options.logSegmentBytes ?? defaultSegmentBytes,
      logIndexIntervalBytes: options.logIndexIntervalBytes ?? defaultIndexIntervalBytes,
      logIndexSizeMaxBytes: options.logIndexSizeMaxBytes ?? defaultIndexSizeMaxBytes,
      logSegmentMs: options.logSegmentMs ?? defaultSegmentMs,
      logSegmentJitterMs: options.logSegmentJitterMs ?? defaultSegmentJitterMs,
      fileDeleteDelayMs: options.fileDeleteDelayMs ?? defaultSegmentDeleteDelayMs,
      retentionMs: options.retentionMs ?? -1n,
      retentionBytes: options.retentionBytes ?? -1n,
      localRetentionMs: options.localRetentionMs ?? options.retentionMs ?? -1n,
      localRetentionBytes: options.localRetentionBytes ?? options.retentionBytes ?? -1n,
      remoteCopyLagMs: options.remoteCopyLagMs ?? 0n,
      remoteCopyLagBytes: options.remoteCopyLagBytes ?? -1n,
      remoteStorageEnabled: options.remoteStorageEnabled ?? false,
      compactionEnabled: options.compactionEnabled ?? false,
      minCleanableDirtyRatio: options.minCleanableDirtyRatio ?? defaultMinCleanableDirtyRatio,
      minCompactionLagMs: options.minCompactionLagMs ?? defaultMinCompactionLagMs,
      maxCompactionLagMs: options.maxCompactionLagMs ?? defaultMaxCompactionLagMs,
      flushMessages: options.flushMessages ?? 1n,
      flushMs: options.flushMs ?? 0x7fff_ffff_ffff_ffffn,
    };
  }

  /** @internal */
  protected forgetDirtyAppendFile(file: FileHandle): void {
    const messageCount = this.dirtyAppendFiles.get(file);
    if (messageCount === undefined) {
      return;
    }
    this.dirtyAppendFiles.delete(file);
    this.dirtyAppendMessages -= messageCount;
    if (this.dirtyAppendFiles.size === 0) {
      this.dirtyAppendMessages = 0n;
      this.dirtyAppendStartedAtMs = undefined;
    }
  }

  /** @internal */
  protected async closeSegments(): Promise<void> {
    const segments = this.segments.splice(0);
    this.activeSegment = undefined;
    const failures: unknown[] = [];
    for (const segment of segments) {
      this.forgetDirtyAppendFile(segment.file);
      try {
        await segment.file.sync();
      } catch (cause) {
        failures.push(cause);
      }
      try {
        await segment.file.close();
      } catch (cause) {
        failures.push(cause);
      }
    }
    if (failures.length > 0) {
      throw new AggregateError(failures, `Kafka log ${this.options.path} could not close its segments`);
    }
  }

  /** @internal */
  protected async loadHighWatermark(): Promise<void> {
    let checkpoint: Buffer;
    try {
      checkpoint = await readFile(this.highWatermarkPath());
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw new KafkaProtocolError(`Kafka high watermark for ${this.options.topic}-${this.options.partition} could not be read`, { cause });
      }
      const initialOffset = this.options.singleReplica ? this.nextOffsetValue : 0n;
      if (initialOffset > 0n) {
        await this.persistHighWatermark(initialOffset, true);
      } else {
        this.highWatermarkValue = 0n;
      }
      return;
    }
    const isLegacyCheckpoint = checkpoint.byteLength === legacyHighWatermarkBytes &&
      checkpoint.subarray(0, legacyHighWatermarkMagic.byteLength).equals(legacyHighWatermarkMagic);
    const isCurrentCheckpoint = checkpoint.byteLength === highWatermarkBytes &&
      checkpoint.subarray(0, highWatermarkMagic.byteLength).equals(highWatermarkMagic) &&
      checkpoint.readUInt32BE(12) === crc32c(checkpoint.subarray(0, 12));
    if (!isLegacyCheckpoint && !isCurrentCheckpoint) {
      throw new KafkaProtocolError(`Kafka high watermark for ${this.options.topic}-${this.options.partition} has an invalid format`);
    }
    const offset = checkpoint.readBigInt64BE(highWatermarkMagic.byteLength);
    if (offset < 0n) {
      throw new KafkaProtocolError(`Kafka high watermark for ${this.options.topic}-${this.options.partition} is outside the log bounds`);
    }
    if (offset > this.nextOffsetValue) {
      if (!this.recoveredDamagedTail) {
        throw new KafkaProtocolError(`Kafka high watermark for ${this.options.topic}-${this.options.partition} is outside the log bounds`);
      }
      await this.persistHighWatermark(this.nextOffsetValue, true);
      return;
    }
    this.highWatermarkValue = offset;
    if (isLegacyCheckpoint) {
      await this.persistHighWatermark(offset, true);
    }
    if (this.options.singleReplica && offset < this.nextOffsetValue) {
      await this.persistHighWatermark(this.nextOffsetValue, true);
    }
  }

  /** @internal */
  protected async loadLogStartOffset(): Promise<void> {
    const firstStoredOffset = this.batches.get(0)?.baseOffset ?? this.nextOffsetValue;
    let checkpoint: Buffer;
    try {
      checkpoint = await readFile(this.logStartOffsetPath());
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw new KafkaProtocolError(
          `Kafka log start offset for ${this.options.topic}-${this.options.partition} could not be read`,
          { cause },
        );
      }
      const inferredOffset = this.stateSnapshotOffset > firstStoredOffset
        ? this.stateSnapshotOffset
        : firstStoredOffset;
      if (inferredOffset > this.highWatermarkValue || inferredOffset > this.nextOffsetValue) {
        throw new KafkaProtocolError(
          `Kafka log start offset for ${this.options.topic}-${this.options.partition} exceeds its high watermark`,
        );
      }
      this.logStartOffsetValue = inferredOffset;
      await this.writeLogStartOffset(inferredOffset);
      return;
    }
    if (checkpoint.byteLength !== logStartOffsetBytes ||
      !checkpoint.subarray(0, logStartOffsetMagic.byteLength).equals(logStartOffsetMagic) ||
      checkpoint.readUInt32BE(12) !== crc32c(checkpoint.subarray(0, 12))) {
      throw new KafkaProtocolError(
        `Kafka log start offset for ${this.options.topic}-${this.options.partition} has an invalid format`,
      );
    }
    const offset = checkpoint.readBigInt64BE(logStartOffsetMagic.byteLength);
    if (offset < 0n || (offset < firstStoredOffset &&
        (!this.localLogStartOffsetCheckpointLoaded || this.localLogStartOffsetValue <= offset)) ||
      offset > this.nextOffsetValue || offset > this.highWatermarkValue) {
      throw new KafkaProtocolError(
        `Kafka log start offset for ${this.options.topic}-${this.options.partition} is outside the stable log bounds`,
      );
    }
    this.logStartOffsetValue = offset;
  }

  /** @internal */
  protected async loadLocalLogStartOffset(): Promise<void> {
    const firstStoredOffset = this.batches.get(0)?.baseOffset ?? this.nextOffsetValue;
    let checkpoint: Buffer;
    try {
      checkpoint = await readFile(this.localLogStartOffsetPath());
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw new KafkaProtocolError(
          `Kafka local log start offset for ${this.options.topic}-${this.options.partition} could not be read`,
          { cause },
        );
      }
      this.localLogStartOffsetValue = this.stateSnapshotOffset > firstStoredOffset
        ? this.stateSnapshotOffset
        : firstStoredOffset;
      return;
    }
    if (checkpoint.byteLength !== logStartOffsetBytes ||
      !checkpoint.subarray(0, logStartOffsetMagic.byteLength).equals(logStartOffsetMagic) ||
      checkpoint.readUInt32BE(12) !== crc32c(checkpoint.subarray(0, 12))) {
      throw new KafkaProtocolError(
        `Kafka local log start offset for ${this.options.topic}-${this.options.partition} has an invalid format`,
      );
    }
    const offset = checkpoint.readBigInt64BE(logStartOffsetMagic.byteLength);
    if (offset < 0n || offset > this.nextOffsetValue || offset > this.highWatermarkValue) {
      throw new KafkaProtocolError(
        `Kafka local log start offset for ${this.options.topic}-${this.options.partition} is outside the stable log bounds`,
      );
    }
    this.localLogStartOffsetCheckpointLoaded = true;
    this.localLogStartOffsetValue = offset > firstStoredOffset ? offset : firstStoredOffset;
    if (this.stateSnapshotOffset > this.localLogStartOffsetValue) {
      this.localLogStartOffsetValue = this.stateSnapshotOffset;
    }
  }

  /** @internal */
  protected async loadCleanerOffset(): Promise<void> {
    let checkpoint: Buffer;
    try {
      checkpoint = await readFile(this.cleanerOffsetPath());
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw new KafkaProtocolError(
          `Kafka cleaner offset for ${this.options.topic}-${this.options.partition} could not be read`,
          { cause },
        );
      }
      this.cleanerOffsetValue = this.logStartOffsetValue;
      return;
    }
    if (checkpoint.byteLength !== cleanerOffsetBytes ||
      !checkpoint.subarray(0, cleanerOffsetMagic.byteLength).equals(cleanerOffsetMagic) ||
      checkpoint.readUInt32BE(12) !== crc32c(checkpoint.subarray(0, 12))) {
      throw new KafkaProtocolError(
        `Kafka cleaner offset for ${this.options.topic}-${this.options.partition} has an invalid format`,
      );
    }
    const offset = checkpoint.readBigInt64BE(cleanerOffsetMagic.byteLength);
    if (offset < 0n) {
      throw new KafkaProtocolError(
        `Kafka cleaner offset for ${this.options.topic}-${this.options.partition} is negative`,
      );
    }
    if (offset < this.logStartOffsetValue || offset > this.nextOffsetValue || offset > this.highWatermarkValue) {
      this.cleanerOffsetValue = this.logStartOffsetValue;
      await this.writeCleanerOffset(this.cleanerOffsetValue);
      return;
    }
    this.cleanerOffsetValue = offset;
  }

  /** @internal */
  protected async writeCleanerOffset(offset: bigint): Promise<void> {
    if (offset < 0n || offset > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError('Kafka cleaner offset is outside the supported range');
    }
    const checkpoint = Buffer.alloc(cleanerOffsetBytes);
    cleanerOffsetMagic.copy(checkpoint);
    checkpoint.writeBigInt64BE(offset, cleanerOffsetMagic.byteLength);
    checkpoint.writeUInt32BE(crc32c(checkpoint.subarray(0, 12)), 12);
    const path = this.cleanerOffsetPath();
    await this.replaceAtomicFile(path, checkpoint, 'Kafka cleaner offset checkpoint');
    const directory = await open(dirname(path), 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  }

  /** @internal */
  protected validatePartitionStateBounds(firstStoredOffset: bigint, retainedOffset: bigint): void {
    if (this.stateSnapshotOffset > retainedOffset ||
      (firstStoredOffset > 0n && this.stateSnapshotOffset < firstStoredOffset)) {
      throw new KafkaProtocolError(
        `Kafka producer state for ${this.options.topic}-${this.options.partition} does not cover its retained log`,
      );
    }
  }

  /** @internal */
  protected persistHighWatermark(offset: bigint, allowDecrease = false): Promise<void> {
    const operation = this.highWatermarkTail.then(async () => {
      if (!allowDecrease && offset <= this.highWatermarkValue) {
        return;
      }
      await this.writeHighWatermark(offset);
      this.highWatermarkValue = offset;
      this.highWatermarkCheckpointDirty = false;
    });
    this.highWatermarkTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  /** @internal */
  protected advanceHighWatermarkInMemory(offset: bigint): Promise<void> {
    const operation = this.highWatermarkTail.then(() => {
      if (offset > this.highWatermarkValue) {
        this.highWatermarkValue = offset;
        this.highWatermarkCheckpointDirty = true;
      }
    });
    this.highWatermarkTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  /** @internal */
  protected checkpointHighWatermark(): Promise<void> {
    if (this.isClosed || !this.highWatermarkCheckpointDirty) {
      return Promise.resolve();
    }
    const operation = this.highWatermarkTail.then(async () => {
      if (this.isClosed || !this.highWatermarkCheckpointDirty) {
        return;
      }
      await this.writeHighWatermark(this.highWatermarkValue);
      this.highWatermarkCheckpointDirty = false;
    });
    this.highWatermarkTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  /** @internal */
  protected async writeHighWatermark(offset: bigint): Promise<void> {
    const checkpoint = Buffer.alloc(highWatermarkBytes);
    highWatermarkMagic.copy(checkpoint);
    checkpoint.writeBigInt64BE(offset, highWatermarkMagic.byteLength);
    checkpoint.writeUInt32BE(crc32c(checkpoint.subarray(0, 12)), 12);
    const path = this.highWatermarkPath();
    const temporaryPath = `${path}.${process.pid}.${randomBytes(8).toString('hex')}.tmp`;
    let file: FileHandle | undefined;
    try {
      file = await open(temporaryPath, 'wx', 0o600);
      await file.writeFile(checkpoint);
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
    } catch (cause) {
      await file?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      throw new KafkaProtocolError(
        `Kafka high watermark for ${this.options.topic}-${this.options.partition} could not be persisted`,
        { cause },
      );
    }
  }

  /** @internal */
  protected async writeLogStartOffset(offset: bigint): Promise<void> {
    await this.writeStartOffsetCheckpoint(this.logStartOffsetPath(), offset, 'Kafka log start offset');
  }

  /** @internal */
  protected async writeLocalLogStartOffset(offset: bigint): Promise<void> {
    await this.writeStartOffsetCheckpoint(this.localLogStartOffsetPath(), offset, 'Kafka local log start offset');
    this.localLogStartOffsetCheckpointLoaded = true;
  }

  /** @internal */
  protected async writeStartOffsetCheckpoint(path: string, offset: bigint, description: string): Promise<void> {
    const checkpoint = Buffer.alloc(logStartOffsetBytes);
    logStartOffsetMagic.copy(checkpoint);
    checkpoint.writeBigInt64BE(offset, logStartOffsetMagic.byteLength);
    checkpoint.writeUInt32BE(crc32c(checkpoint.subarray(0, 12)), 12);
    const temporaryPath = `${path}.${process.pid}.${randomBytes(8).toString('hex')}.tmp`;
    let file: FileHandle | undefined;
    try {
      file = await open(temporaryPath, 'wx', 0o600);
      await file.writeFile(checkpoint);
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
    } catch (cause) {
      await file?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      throw new KafkaProtocolError(
        `${description} for ${this.options.topic}-${this.options.partition} could not be persisted`,
        { cause },
      );
    }
  }

  /** @internal */
  protected highWatermarkPath(): string {
    return `${this.options.path}.highwatermark`;
  }

  /** @internal */
  protected logStartOffsetPath(): string {
    return `${this.options.path}.logstart`;
  }

  /** @internal */
  protected localLogStartOffsetPath(): string {
    return `${this.options.path}.localstart`;
  }

  /** @internal */
  protected cleanerOffsetPath(): string {
    return `${this.options.path}.cleaner-offset-checkpoint`;
  }

  /** @internal */
  protected offsetIndexPath(segment: LogSegment): string {
    return `${segment.path}.offset-index`;
  }

  /** @internal */
  protected timeIndexPath(segment: LogSegment): string {
    return `${segment.path}.time-index`;
  }

  /** @internal */
  protected transactionIndexPath(segment: LogSegment): string {
    return `${segment.path}.transaction-index`;
  }

  /** @internal */
  protected partitionStatePath(): string {
    return `${this.options.path}.producer-state`;
  }

  /** @internal */
  protected batchIndexPath(segment: LogSegment): string {
    return segment.path + '.batch-index';
  }

  /** @internal */
  protected findBatchRangeForSegment(segmentBaseOffset: bigint): { readonly start: number; readonly end: number } {
    let lower = 0;
    let upper = this.batches.length;
    while (lower < upper) {
      const middle = lower + Math.floor((upper - lower) / 2);
      const batch = this.batches.get(middle);
      if (batch && batch.segmentBaseOffset < segmentBaseOffset) {
        lower = middle + 1;
      } else {
        upper = middle;
      }
    }
    const start = lower;
    upper = this.batches.length;
    while (lower < upper) {
      const middle = lower + Math.floor((upper - lower) / 2);
      const batch = this.batches.get(middle);
      if (batch && batch.segmentBaseOffset <= segmentBaseOffset) {
        lower = middle + 1;
      } else {
        upper = middle;
      }
    }
    return { start, end: lower };
  }

  /** @internal */
  protected async loadCleanShutdownBatchIndex(): Promise<boolean> {
    const markerPath = cleanShutdownPath(this.options.path);
    let markerSegments: CleanShutdownSegment[];
    try {
      const markerStat = await stat(markerPath, { bigint: true });
      const maximumExpectedBytes = cleanShutdownHeaderBytes +
        this.segments.length * cleanShutdownEntryBytes + indexChecksumBytes;
      if (markerStat.size > BigInt(cleanShutdownMaximumBytes) ||
        markerStat.size > BigInt(maximumExpectedBytes)) {
        return false;
      }
      markerSegments = decodeCleanShutdownMarker(await readFile(markerPath));
    } catch {
      return false;
    }
    if (markerSegments.length !== this.segments.length) {
      return false;
    }

    this.batches.clear();
    let expectedOffset = this.segments[0]?.baseOffset ?? 0n;
    try {
      for (let segmentIndex = 0; segmentIndex < this.segments.length; segmentIndex += 1) {
        const segment = this.segments[segmentIndex];
        const markerSegment = markerSegments[segmentIndex];
        if (!segment || !markerSegment || markerSegment.baseOffset !== segment.baseOffset) {
          throw new KafkaProtocolError('Kafka clean shutdown marker does not match the log segments');
        }
        const segmentStat = await stat(segment.path, { bigint: true });
        if (segmentStat.size !== BigInt(markerSegment.dataSize) ||
          segmentStat.mtimeNs !== markerSegment.mtimeNs || segmentStat.ctimeNs !== markerSegment.ctimeNs ||
          segment.size !== markerSegment.dataSize) {
          throw new KafkaProtocolError('Kafka clean shutdown marker does not match a log segment');
        }
        if (segment.baseOffset !== expectedOffset) {
          if (segment.baseOffset <= expectedOffset || segment.baseOffset > this.stateSnapshotOffset) {
            throw new KafkaProtocolError('Kafka clean log index has a discontinuous segment sequence');
          }
          expectedOffset = segment.baseOffset;
        }
        if (segment.size === 0 && this.segments.length !== 1) {
          throw new KafkaProtocolError('Kafka clean log index contains an unexpected empty segment');
        }
        expectedOffset = await this.loadBatchIndexForSegment(segment, markerSegment, expectedOffset);
      }
    } catch {
      this.batches.clear();
      for (const segment of this.segments) {
        segment.batchIndexChecksum = undefined;
      }
      return false;
    }
    this.nextOffsetValue = expectedOffset;
    this.activeSegment = this.segments[this.segments.length - 1];
    return true;
  }

  /** @internal */
  protected async loadBatchIndexForSegment(
    segment: LogSegment,
    markerSegment: CleanShutdownSegment,
    initialOffset: bigint,
  ): Promise<bigint> {
    const path = this.batchIndexPath(segment);
    const file = await open(path, 'r');
    try {
      const fileStat = await file.stat({ bigint: true });
      const expectedFileSize = BigInt(batchIndexHeaderBytes) +
        BigInt(markerSegment.batchCount) * BigInt(batchIndexEntryBytes) + BigInt(indexChecksumBytes);
      if (fileStat.size !== expectedFileSize || expectedFileSize > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new KafkaProtocolError('Kafka partition batch index has an invalid length');
      }
      const header = Buffer.alloc(batchIndexHeaderBytes);
      await this.readExactFileRegion(file, header, 0);
      const dataSize = header.readBigUInt64BE(20);
      if (!header.subarray(0, batchIndexMagic.byteLength).equals(batchIndexMagic) ||
        header.readUInt16BE(4) !== 2 || header.readUInt16BE(6) !== 0 ||
        header.readUInt32BE(8) !== markerSegment.batchCount ||
        header.readBigInt64BE(12) !== segment.baseOffset ||
        dataSize !== BigInt(markerSegment.dataSize)) {
        throw new KafkaProtocolError('Kafka partition batch index has an invalid header');
      }
      let checksum = crc32c(header);
      let expectedPosition = 0;
      let expectedOffset = initialOffset;
      const rowsPerChunk = 512;
      let remainingRows = markerSegment.batchCount;
      let readPosition = batchIndexHeaderBytes;
      while (remainingRows > 0) {
        const rowCount = Math.min(remainingRows, rowsPerChunk);
        const rowBytes = Buffer.allocUnsafe(rowCount * batchIndexEntryBytes);
        await this.readExactFileRegion(file, rowBytes, readPosition);
        checksum = crc32c(rowBytes, checksum);
        for (let rowIndex = 0; rowIndex < rowCount; rowIndex += 1) {
          const start = rowIndex * batchIndexEntryBytes;
          const batch = decodeBatchIndexEntry(
            rowBytes.subarray(start, start + batchIndexEntryBytes),
            segment.baseOffset,
            expectedPosition,
          );
          if (batch.baseOffset !== expectedOffset ||
            batch.byteLength > maxRecordBatchBytes ||
            batch.byteLength > segment.size - expectedPosition ||
            (expectedPosition === 0 && batch.baseOffset !== segment.baseOffset)) {
            throw new KafkaProtocolError('Kafka partition batch index has invalid batch boundaries');
          }
          this.batches.push(batch);
          expectedPosition += batch.byteLength;
          expectedOffset = batch.endOffset;
        }
        remainingRows -= rowCount;
        readPosition += rowBytes.byteLength;
      }
      if (expectedPosition !== segment.size || (segment.size > 0 && markerSegment.batchCount === 0)) {
        throw new KafkaProtocolError('Kafka partition batch index does not cover its log segment');
      }
      const trailer = Buffer.alloc(indexChecksumBytes);
      await this.readExactFileRegion(file, trailer, readPosition);
      const storedChecksum = trailer.readUInt32BE(0);
      if (storedChecksum !== checksum || storedChecksum !== markerSegment.batchIndexChecksum) {
        throw new KafkaProtocolError('Kafka partition batch index has an invalid checksum');
      }
      segment.batchIndexChecksum = storedChecksum;
      return expectedOffset;
    } finally {
      await file.close();
    }
  }

  /** @internal */
  protected async readExactFileRegion(file: FileHandle, target: Buffer, position: number): Promise<void> {
    let bytesRead = 0;
    while (bytesRead < target.byteLength) {
      const result = await file.read(target, bytesRead, target.byteLength - bytesRead, position + bytesRead);
      if (result.bytesRead === 0) {
        throw new KafkaProtocolError('Kafka partition batch index ended unexpectedly');
      }
      bytesRead += result.bytesRead;
    }
  }

  /** @internal */
  protected async invalidateCleanShutdownMarker(): Promise<void> {
    const markerPath = cleanShutdownPath(this.options.path);
    try {
      await unlink(markerPath);
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return;
      }
      throw new KafkaProtocolError('Kafka clean shutdown marker could not be invalidated', { cause });
    }
    await syncDirectory(dirname(markerPath));
  }

  /** @internal */
  protected async writeCleanShutdownMarker(segments: readonly LogSegment[]): Promise<boolean> {
    const checkpoint: CleanShutdownSegment[] = [];
    if (segments.length === 0 || (segments.some((segment) => segment.size === 0) && segments.length > 1)) {
      return false;
    }
    for (const segment of segments) {
      const checksum = segment.batchIndexChecksum;
      if (checksum === undefined) {
        return false;
      }
      let segmentStat;
      try {
        segmentStat = await stat(segment.path, { bigint: true });
      } catch {
        return false;
      }
      if (segmentStat.size !== BigInt(segment.size) ||
        segmentStat.size > BigInt(Number.MAX_SAFE_INTEGER)) {
        return false;
      }
      const batchRange = this.findBatchRangeForSegment(segment.baseOffset);
      checkpoint.push({
        baseOffset: segment.baseOffset,
        dataSize: Number(segmentStat.size),
        mtimeNs: segmentStat.mtimeNs,
        ctimeNs: segmentStat.ctimeNs,
        batchCount: batchRange.end - batchRange.start,
        batchIndexChecksum: checksum,
      });
    }
    const marker = encodeCleanShutdownMarker(checkpoint);
    if (marker.byteLength > cleanShutdownMaximumBytes) {
      return false;
    }
    try {
      await writeDurableFile(cleanShutdownPath(this.options.path), marker);
      return true;
    } catch {
      return false;
    }
  }

  /** @internal */
  protected async loadPartitionStateSnapshot(): Promise<void> {
    if (this.segments[0]?.baseOffset === 0n) {
      return;
    }
    let checkpoint: Buffer;
    try {
      checkpoint = await readFile(this.partitionStatePath());
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return;
      }
      throw new KafkaProtocolError(
        'Kafka producer state for ' + this.options.topic + '-' + this.options.partition + ' could not be read',
        { cause },
      );
    }
    const snapshot = parsePartitionStateSnapshot(checkpoint, this.options.topic, this.options.partition);
    this.stateSnapshotOffset = snapshot.snapshotOffset;
    this.producerStateBase.clear();
    this.producerStates.clear();
    for (const [producerId, state] of snapshot.producers) {
      this.producerStateBase.set(producerId, state);
      this.producerStates.set(producerId, state);
    }
    this.resetProducerAppendTimes();
    this.rebuildProducerStateExpirationIndex();
    replaceArrayContents(this.leaderEpochBaseEntries, snapshot.leaderEpochs);
    replaceArrayContents(this.leaderEpochEndOffsets, snapshot.leaderEpochs);
  }

  /** @internal */
  protected recordLeaderEpoch(entries: LeaderEpochEndOffset[], batch: StoredBatch): void {
    if (batch.leaderEpoch < 0) {
      return;
    }
    const lastEntry = entries[entries.length - 1];
    if (lastEntry?.epoch === batch.leaderEpoch && batch.endOffset > lastEntry.endOffset) {
      entries[entries.length - 1] = { epoch: batch.leaderEpoch, endOffset: batch.endOffset };
      return;
    }
    while (entries.length > 0) {
      const last = entries[entries.length - 1];
      if (!last || (last.epoch < batch.leaderEpoch && last.endOffset <= batch.baseOffset)) {
        break;
      }
      entries.pop();
    }
    entries.push({ epoch: batch.leaderEpoch, endOffset: batch.endOffset });
  }

  /** @internal */
  protected async advanceStateSnapshot(offset: bigint, preserveRemoteLeaderEpochs = false): Promise<void> {
    if (offset < this.stateSnapshotOffset) {
      throw new KafkaProtocolError('Kafka partition state snapshot offset cannot move backwards');
    }
    if (offset === this.stateSnapshotOffset) {
      return;
    }
    const producers = new Map(this.producerStateBase);
    const leaderEpochs = [...this.leaderEpochBaseEntries];
    for (const batch of this.batches) {
      if (batch.endOffset <= this.stateSnapshotOffset || batch.endOffset > offset) {
        continue;
      }
      if (batch.producerId >= 0n) {
        const state = advanceProducerState(
          producers.get(batch.producerId),
          batch.producerEpoch,
          batch.baseSequence,
          batch.lastOffsetDelta,
          batch.baseOffset,
          batch.maxTimestamp,
          batch.coordinatorEpoch,
        );
        producers.set(batch.producerId, state);
      }
      this.recordLeaderEpoch(leaderEpochs, batch);
    }
    if (!preserveRemoteLeaderEpochs) {
      const firstEpochAfterStart = leaderEpochs.findIndex((entry) => entry.endOffset > offset);
      if (firstEpochAfterStart > 0) {
        leaderEpochs.splice(0, firstEpochAfterStart);
      } else if (firstEpochAfterStart < 0 && leaderEpochs.length > 0) {
        leaderEpochs.splice(0, leaderEpochs.length - 1);
        const lastEpoch = leaderEpochs[0];
        if (lastEpoch && lastEpoch.endOffset < offset) {
          leaderEpochs[0] = { epoch: lastEpoch.epoch, endOffset: offset };
        }
      }
    }
    await this.writePartitionStateSnapshot(offset, producers, leaderEpochs);
    this.producerStateBase.clear();
    for (const [producerId, state] of producers) {
      this.producerStateBase.set(producerId, state);
    }
    this.rebuildProducerStateExpirationIndex();
    replaceArrayContents(this.leaderEpochBaseEntries, leaderEpochs);
    this.stateSnapshotOffset = offset;
  }

  /** @internal */
  protected async writePartitionStateSnapshot(
    offset: bigint,
    producers: ReadonlyMap<bigint, ProducerState>,
    leaderEpochs: readonly LeaderEpochEndOffset[],
  ): Promise<void> {
    const checkpoint = encodePartitionStateSnapshot(offset, producers, leaderEpochs);
    const path = this.partitionStatePath();
    await this.replaceAtomicFile(path, checkpoint, 'Kafka partition state snapshot');
    const directory = await open(dirname(path), 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  }

  /** @internal */
  protected async expireProducerStates(currentTimeMs: number): Promise<void> {
    const now = BigInt(currentTimeMs);
    const expirationMs = BigInt(this.options.producerIdExpirationMs ?? defaultProducerIdExpirationMs);
    if (this.producerStateExpirationIndexInitialized &&
      (this.nextProducerStateExpirationAt === undefined || now < this.nextProducerStateExpirationAt)) {
      return;
    }

    let hasExpiredState = false;
    for (const states of [this.producerStates, this.producerStateBase]) {
      for (const [producerId, state] of states) {
        if ((states === this.producerStateBase || this.canDiscardProducerState(producerId)) &&
          this.isProducerStateExpired(producerId, state, now, expirationMs)) {
          hasExpiredState = true;
          break;
        }
      }
      if (hasExpiredState) {
        break;
      }
    }
    if (!hasExpiredState) {
      this.rebuildProducerStateExpirationIndex();
      return;
    }

    const retainedOffset = this.localLogStartOffsetValue > this.logStartOffsetValue
      ? this.localLogStartOffsetValue
      : this.logStartOffsetValue;
    await this.advanceStateSnapshot(
      retainedOffset,
      this.runtimeConfig.remoteStorageEnabled && this.localLogStartOffsetValue > this.logStartOffsetValue,
    );
    let baseChanged = false;
    for (const states of [this.producerStates, this.producerStateBase]) {
      for (const [producerId, state] of states) {
        if ((states !== this.producerStateBase && !this.canDiscardProducerState(producerId)) ||
          !this.isProducerStateExpired(producerId, state, now, expirationMs)) {
          continue;
        }
        states.delete(producerId);
        if (states === this.producerStateBase) {
          baseChanged = true;
        }
      }
    }
    for (const producerId of this.producerAppendTimes.keys()) {
      if (!this.producerStates.has(producerId) && !this.producerStateBase.has(producerId)) {
        this.producerAppendTimes.delete(producerId);
      }
    }
    if (baseChanged) {
      await this.writePartitionStateSnapshot(
        this.stateSnapshotOffset,
        this.producerStateBase,
        this.leaderEpochBaseEntries,
      );
    }
    this.rebuildProducerStateExpirationIndex();
  }

  /** @internal */
  protected canDiscardProducerState(producerId: bigint): boolean {
    const append = this.producerAppendTimes.get(producerId);
    // Retained batches still need their sequence history for validation and replay.
    return append !== undefined && append.endOffset <= this.stateSnapshotOffset;
  }

  /** @internal */
  protected recordProducerAppend(producerId: bigint, endOffset: bigint, timeMs = BigInt(Date.now())): void {
    this.producerAppendTimes.set(producerId, { timeMs, endOffset });
  }

  /** @internal */
  protected resetProducerAppendTimes(): void {
    this.producerAppendTimes.clear();
    const now = BigInt(Date.now());
    for (const producerId of this.producerStateBase.keys()) {
      this.recordProducerAppend(producerId, this.stateSnapshotOffset, now);
    }
  }

  /** @internal */
  protected noteProducerStateExpiration(producerId: bigint): void {
    const append = this.producerAppendTimes.get(producerId);
    if (!this.producerStateExpirationIndexInitialized || this.ongoingTransactions.has(producerId) ||
      append === undefined || !this.canDiscardProducerState(producerId) && !this.producerStateBase.has(producerId)) {
      return;
    }
    const expirationAt = append.timeMs +
      BigInt(this.options.producerIdExpirationMs ?? defaultProducerIdExpirationMs);
    if (this.nextProducerStateExpirationAt === undefined || expirationAt < this.nextProducerStateExpirationAt) {
      this.nextProducerStateExpirationAt = expirationAt;
    }
  }

  /** @internal */
  protected rebuildProducerStateExpirationIndex(): void {
    const expirationMs = BigInt(this.options.producerIdExpirationMs ?? defaultProducerIdExpirationMs);
    let nextExpirationAt: bigint | undefined;
    const producerIds = new Set([...this.producerStates.keys(), ...this.producerStateBase.keys()]);
    for (const producerId of producerIds) {
      const append = this.producerAppendTimes.get(producerId);
      if (this.ongoingTransactions.has(producerId) || append === undefined ||
        (!this.canDiscardProducerState(producerId) && !this.producerStateBase.has(producerId))) {
        continue;
      }
      const expirationAt = append.timeMs + expirationMs;
      if (nextExpirationAt === undefined || expirationAt < nextExpirationAt) {
        nextExpirationAt = expirationAt;
      }
    }
    this.nextProducerStateExpirationAt = nextExpirationAt;
    this.producerStateExpirationIndexInitialized = true;
  }

  /** @internal */
  protected invalidateProducerStateExpirationIndex(): void {
    this.nextProducerStateExpirationAt = undefined;
    this.producerStateExpirationIndexInitialized = false;
  }

  /** @internal */
  protected isProducerStateExpired(
    producerId: bigint,
    _state: ProducerState,
    currentTimeMs: bigint,
    expirationMs: bigint,
  ): boolean {
    const append = this.producerAppendTimes.get(producerId);
    return !this.ongoingTransactions.has(producerId) && append !== undefined &&
      currentTimeMs - append.timeMs >= expirationMs;
  }

  /** @internal */
  protected async rewriteCompactedSegment(
    segment: LogSegment,
    batches: readonly StoredBatch[],
    removedOffsets: ReadonlySet<bigint>,
    deleteHorizonMs: bigint,
  ): Promise<void> {
    const output: Buffer[] = [];
    const rewrittenBatches: StoredBatch[] = [];
    let position = 0;
    for (const batch of batches) {
      const original = await this.readAt(segment, batch.position, batch.byteLength);
      const rewritten = Buffer.from(filterRecordBatchByRemovedOffsets(original, removedOffsets, {
        deleteHorizonMs,
        maxDecompressedMessageBytes: this.runtimeConfig.maxDecompressedMessageBytes,
      }));
      const decoded = decodeRecordSetWithPosition(rewritten, {
        includeControlRecords: true,
        maxDecompressedMessageBytes: this.runtimeConfig.maxDecompressedMessageBytes,
      });
      const rewrittenBatch = decoded.batches[0];
      if (decoded.batches.length !== 1 || !rewrittenBatch) {
        throw new KafkaProtocolError(`Kafka compacted log segment ${segment.path} has an invalid batch`);
      }
      rewrittenBatches.push({
        ...batch,
        maxTimestamp: rewrittenBatch.maxTimestamp,
        position,
        byteLength: rewritten.byteLength,
      });
      output.push(rewritten);
      position += rewritten.byteLength;
    }
    const contents = Buffer.concat(output, position);
    await this.replaceCompactedSegmentFile(segment, contents);

    const firstBatchIndex = this.batches.findIndex((batch) => batch.segmentBaseOffset === segment.baseOffset);
    if (firstBatchIndex < 0) {
      this.isClosed = true;
      await this.closeSegments().catch(() => undefined);
      throw new KafkaProtocolError(`Kafka compacted log segment ${segment.path} has no indexed batches`);
    }
    const oldBatchCount = batches.length;
    this.batches.replaceRange(firstBatchIndex, oldBatchCount, rewrittenBatches);
  }

  /** @internal */
  protected async replaceCompactedSegmentFile(segment: LogSegment, contents: Buffer): Promise<void> {
    const temporaryPath = `${segment.path}.cleaning.${randomBytes(8).toString('hex')}`;
    let temporaryFile: FileHandle | undefined;
    let replacementFile: FileHandle | undefined;
    let renamed = false;
    let previousFileDeletion: KafkaDelayedFileDeletion | undefined;
    try {
      temporaryFile = await open(temporaryPath, 'wx', 0o600);
      await temporaryFile.writeFile(contents);
      await temporaryFile.sync();
      await temporaryFile.close();
      temporaryFile = undefined;
      if (this.runtimeConfig.fileDeleteDelayMs > 0n) {
        previousFileDeletion = await linkToDelayedDeletion(segment.path, this.runtimeConfig.fileDeleteDelayMs);
      }
      await rename(temporaryPath, segment.path);
      renamed = true;
      const directory = await open(dirname(this.options.path), 'r');
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
      replacementFile = await open(segment.path, 'a+');
      const previousFile = segment.file;
      segment.file = replacementFile;
      replacementFile = undefined;
      segment.size = contents.byteLength;
      this.forgetDirtyAppendFile(previousFile);
      await previousFile.close();
      if (previousFileDeletion) {
        scheduleDelayedDeletion(previousFileDeletion.path, previousFileDeletion.deleteAfterMs);
      }
    } catch (cause) {
      await temporaryFile?.close().catch(() => undefined);
      await replacementFile?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      if (previousFileDeletion) {
        scheduleDelayedDeletion(previousFileDeletion.path, previousFileDeletion.deleteAfterMs);
      }
      if (renamed) {
        this.isClosed = true;
        await this.closeSegments().catch(() => undefined);
      }
      throw new KafkaProtocolError(`Kafka log segment ${segment.path} could not be compacted`, { cause });
    }
  }

  /** @internal */
  protected async pruneSegmentsBeforeLogStart(offset: bigint): Promise<void> {
    const candidates = await this.collectPrunableSegments(offset);
    if (candidates.length === 0) {
      return;
    }
    await Promise.allSettled(this.readOperations);

    const removed: Array<{ readonly segment: LogSegment }> = [];
    const delayedDeletions: Array<{ readonly path: string; readonly deleteAfterMs: bigint }> = [];
    for (const segment of candidates) {
      try {
        const deletion = await moveToDelayedDeletion(segment.path, this.runtimeConfig.fileDeleteDelayMs);
        if (deletion) {
          delayedDeletions.push(deletion);
        }
      } catch (cause) {
        if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
          break;
        }
      }
      this.forgetDirtyAppendFile(segment.file);
      await segment.file.close().catch(() => undefined);
      for (const path of [
        this.offsetIndexPath(segment),
        this.timeIndexPath(segment),
        this.transactionIndexPath(segment),
        this.batchIndexPath(segment),
      ]) {
        try {
          const deletion = await moveToDelayedDeletion(path, this.runtimeConfig.fileDeleteDelayMs);
          if (deletion) {
            delayedDeletions.push(deletion);
          }
        } catch {
          // Keep pruning the already-removed segment; startup recovery cleans any orphan index files.
        }
      }
      removed.push({ segment });
    }
    if (removed.length === 0) {
      return;
    }

    const removedBases = new Set(removed.map(({ segment }) => segment.baseOffset));
    this.segments.splice(0, removed.length);
    let removedBatchCount = 0;
    while (removedBatchCount < this.batches.length) {
      const batch = this.batches.get(removedBatchCount);
      if (!batch || !removedBases.has(batch.segmentBaseOffset)) {
        break;
      }
      removedBatchCount += 1;
    }
    this.batches.removePrefix(removedBatchCount);

    const directoryPath = dirname(this.options.path);
    const directory = await open(directoryPath, 'r').catch(() => undefined);
    await directory?.sync().catch(() => undefined);
    await directory?.close().catch(() => undefined);
    await this.removeOrphanIndexFiles().catch(() => undefined);
    for (const deletion of delayedDeletions) {
      scheduleDelayedDeletion(deletion.path, deletion.deleteAfterMs);
    }
    const cleanupDirectory = await open(directoryPath, 'r').catch(() => undefined);
    await cleanupDirectory?.sync().catch(() => undefined);
    await cleanupDirectory?.close().catch(() => undefined);
  }

  /** @internal */
  protected async collectPrunableSegments(offset: bigint): Promise<LogSegment[]> {
    const inactiveSegments = this.segments.slice(0, -1);
    const candidates: LogSegment[] = [];
    if (inactiveSegments.length === 0) {
      return candidates;
    }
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
      if (!lastBatch || lastBatch.endOffset > offset) {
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
      candidates.push(segment);
    }
    return candidates;
  }

  /** @internal */
  protected async replaceAtomicFile(
    path: string,
    contents: Buffer,
    description: string,
    deleteDelayMs = 0n,
  ): Promise<KafkaDelayedFileDeletion | undefined> {
    const temporaryPath = `${path}.tmp.${randomBytes(8).toString('hex')}`;
    let file: FileHandle | undefined;
    let previousFileDeletion: KafkaDelayedFileDeletion | undefined;
    try {
      file = await open(temporaryPath, 'wx', 0o600);
      await file.writeFile(contents);
      await file.sync();
      await file.close();
      file = undefined;
      if (deleteDelayMs > 0n) {
        previousFileDeletion = await moveToDelayedDeletion(path, deleteDelayMs);
      }
      await rename(temporaryPath, path);
      return previousFileDeletion;
    } catch (cause) {
      await file?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      if (previousFileDeletion) {
        try {
          await rename(previousFileDeletion.path, path);
        } catch {
          scheduleDelayedDeletion(previousFileDeletion.path, previousFileDeletion.deleteAfterMs);
        }
      }
      throw new KafkaProtocolError(`${description} ${path} could not be persisted`, { cause });
    }
  }

  /** @internal */
  protected async persistBatchIndex(
    segment: LogSegment,
    deleteDelayMs = 0n,
  ): Promise<KafkaDelayedFileDeletion | undefined> {
    const range = this.findBatchRangeForSegment(segment.baseOffset);
    const batchCount = range.end - range.start;
    const header = Buffer.alloc(batchIndexHeaderBytes);
    batchIndexMagic.copy(header);
    header.writeUInt16BE(2, 4);
    header.writeUInt32BE(batchCount, 8);
    header.writeBigInt64BE(segment.baseOffset, 12);
    header.writeBigUInt64BE(BigInt(segment.size), 20);

    const path = this.batchIndexPath(segment);
    const temporaryPath = path + '.tmp.' + randomBytes(8).toString('hex');
    let file: FileHandle | undefined;
    let previousFileDeletion: KafkaDelayedFileDeletion | undefined;
    let checksum = crc32c(header);
    try {
      file = await open(temporaryPath, 'wx', 0o600);
      await file.writeFile(header);
      const rowsPerChunk = 512;
      for (let first = range.start; first < range.end; first += rowsPerChunk) {
        const rowCount = Math.min(rowsPerChunk, range.end - first);
        const rows = Buffer.allocUnsafe(rowCount * batchIndexEntryBytes);
        for (let rowIndex = 0; rowIndex < rowCount; rowIndex += 1) {
          const batch = this.batches.get(first + rowIndex);
          if (!batch || batch.segmentBaseOffset !== segment.baseOffset) {
            throw new KafkaProtocolError('Kafka partition batch index contains an invalid batch range');
          }
          encodeBatchIndexEntry(batch).copy(rows, rowIndex * batchIndexEntryBytes);
        }
        checksum = crc32c(rows, checksum);
        await file.writeFile(rows);
      }
      const trailer = Buffer.alloc(indexChecksumBytes);
      trailer.writeUInt32BE(checksum, 0);
      await file.writeFile(trailer);
      await file.sync();
      await file.close();
      file = undefined;
      if (deleteDelayMs > 0n) {
        previousFileDeletion = await moveToDelayedDeletion(path, deleteDelayMs);
      }
      await rename(temporaryPath, path);
      segment.batchIndexChecksum = checksum;
      return previousFileDeletion;
    } catch (cause) {
      await file?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      if (previousFileDeletion) {
        try {
          await rename(previousFileDeletion.path, path);
        } catch {
          scheduleDelayedDeletion(previousFileDeletion.path, previousFileDeletion.deleteAfterMs);
        }
      }
      throw new KafkaProtocolError('Kafka partition batch index could not be persisted', { cause });
    }
  }

  /** @internal */
  protected async persistSegmentIndexes(segment: LogSegment, deleteDelayMs = 0n): Promise<void> {
    const delayedDeletions: KafkaDelayedFileDeletion[] = [];
    try {
      const offsetIndexDeletion = await this.replaceAtomicFile(
        this.offsetIndexPath(segment),
        encodeOffsetIndex(segment),
        'Kafka segment index',
        deleteDelayMs,
      );
      if (offsetIndexDeletion) {
        delayedDeletions.push(offsetIndexDeletion);
      }
      const timeIndexDeletion = await this.replaceAtomicFile(
        this.timeIndexPath(segment),
        encodeTimeIndex(segment),
        'Kafka segment index',
        deleteDelayMs,
      );
      if (timeIndexDeletion) {
        delayedDeletions.push(timeIndexDeletion);
      }
      const transactionIndexDeletion = await this.replaceAtomicFile(
        this.transactionIndexPath(segment),
        encodeTransactionIndex(segment),
        'Kafka segment index',
      deleteDelayMs,
      );
      if (transactionIndexDeletion) {
        delayedDeletions.push(transactionIndexDeletion);
      }
      const batchIndexDeletion = await this.persistBatchIndex(segment, deleteDelayMs);
      if (batchIndexDeletion) {
        delayedDeletions.push(batchIndexDeletion);
      }
      const directory = await open(dirname(this.options.path), 'r');
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
    } finally {
      for (const deletion of delayedDeletions) {
        scheduleDelayedDeletion(deletion.path, deletion.deleteAfterMs);
      }
    }
  }

  /** @internal */
  protected async deleteSegmentIndexes(segment: LogSegment): Promise<void> {
    for (const path of [
      this.offsetIndexPath(segment),
      this.timeIndexPath(segment),
      this.transactionIndexPath(segment),
      this.batchIndexPath(segment),
    ]) {
      try {
        await unlink(path);
      } catch (cause) {
        if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
          throw cause;
        }
      }
    }
  }

  /** @internal */
  protected async removeOrphanIndexFiles(): Promise<void> {
    const directory = dirname(this.options.path);
    const legacyName = basename(this.options.path);
    const segmentPrefix = `${legacyName}.segment.`;
    const knownSegments = new Set(this.segments.map((segment) => basename(segment.path)));
    for (const entry of await readdir(directory)) {
      let segmentName: string | undefined;
      let isTemporary = false;
      for (const suffix of ['.offset-index', '.time-index', '.transaction-index', '.batch-index']) {
        const temporaryStart = entry.indexOf(`${suffix}.tmp.`);
        if (temporaryStart >= 0) {
          segmentName = entry.slice(0, temporaryStart);
          isTemporary = true;
          break;
        }
        if (entry.endsWith(suffix)) {
          segmentName = entry.slice(0, -suffix.length);
          break;
        }
      }
      if (!segmentName || (!isTemporary && knownSegments.has(segmentName))) {
        continue;
      }
      const isOwnedSegment = segmentName === legacyName ||
        (segmentName.startsWith(segmentPrefix) && /^\d{20}$/u.test(segmentName.slice(segmentPrefix.length)));
      if (isOwnedSegment) {
        await unlink(join(directory, entry)).catch((cause: unknown) => {
          if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
            throw cause;
          }
        });
      }
    }
  }

  /** @internal */
  protected indexBatch(segment: LogSegment, batch: StoredBatch): void {
    if (segment.firstBatchTimestamp === undefined) {
      segment.firstBatchTimestamp = batch.maxTimestamp >= 0n ? batch.maxTimestamp : null;
    }
    if (batch.maxTimestamp > segment.maxTimestampSoFar) {
      segment.maxTimestampSoFar = batch.maxTimestamp;
      segment.maxTimestampOffset = batch.endOffset - 1n;
      segment.maxTimestampPosition = batch.position;
    }
    if (segment.bytesSinceLastIndexEntry > this.runtimeConfig.logIndexIntervalBytes) {
      const offset = batch.endOffset - 1n;
      const lastOffsetEntry = segment.offsetIndexEntries[segment.offsetIndexEntries.length - 1];
      if (segment.offsetIndexEntries.length <
        sparseIndexMaxEntries(this.runtimeConfig.logIndexSizeMaxBytes, offsetIndexEntryBytes) &&
        (!lastOffsetEntry || offset > lastOffsetEntry.offset)) {
        segment.offsetIndexEntries.push({ offset, position: batch.position });
      }
      const lastTimeEntry = segment.timeIndexEntries[segment.timeIndexEntries.length - 1];
      if (segment.timeIndexEntries.length <
        sparseIndexMaxEntries(this.runtimeConfig.logIndexSizeMaxBytes, timeIndexEntryBytes) &&
        segment.maxTimestampSoFar >= 0n &&
        (!lastTimeEntry || (segment.maxTimestampSoFar > lastTimeEntry.timestamp &&
          segment.maxTimestampOffset > lastTimeEntry.offset))) {
        segment.timeIndexEntries.push({
          timestamp: segment.maxTimestampSoFar,
          offset: segment.maxTimestampOffset,
          position: segment.maxTimestampPosition,
        });
      }
      segment.bytesSinceLastIndexEntry = 0;
    }
    segment.bytesSinceLastIndexEntry += batch.byteLength;
  }

  /** @internal */
  protected finalizeTimeIndex(segment: LogSegment): void {
    if (segment.maxTimestampSoFar < 0n || segment.timeIndexEntries.length >=
      sparseIndexMaxEntries(this.runtimeConfig.logIndexSizeMaxBytes, timeIndexEntryBytes)) {
      return;
    }
    const lastEntry = segment.timeIndexEntries[segment.timeIndexEntries.length - 1];
    if (!lastEntry || segment.maxTimestampSoFar > lastEntry.timestamp) {
      segment.timeIndexEntries.push({
        timestamp: segment.maxTimestampSoFar,
        offset: segment.maxTimestampOffset,
        position: segment.maxTimestampPosition,
      });
    }
  }

  /** @internal */
  protected resetSegmentIndexes(segment: LogSegment): void {
    segment.offsetIndexEntries.length = 0;
    segment.timeIndexEntries.length = 0;
    segment.firstBatchTimestamp = undefined;
    segment.bytesSinceLastIndexEntry = 0;
    segment.maxTimestampSoFar = -1n;
    segment.maxTimestampOffset = -1n;
    segment.maxTimestampPosition = 0;
  }

  /** @internal */
  protected firstBatchIndexEndingAfter(offset: bigint): number {
    let lower = 0;
    let upper = this.segments.length;
    while (lower < upper) {
      const middle = lower + Math.floor((upper - lower) / 2);
      const segment = this.segments[middle];
      if (segment && segment.baseOffset <= offset) {
        lower = middle + 1;
      } else {
        upper = middle;
      }
    }
    const segment = this.segments[Math.max(0, lower - 1)];
    if (!segment) {
      return 0;
    }
    lower = 0;
    upper = segment.offsetIndexEntries.length;
    while (lower < upper) {
      const middle = lower + Math.floor((upper - lower) / 2);
      const entry = segment.offsetIndexEntries[middle];
      if (entry && entry.offset <= offset) {
        lower = middle + 1;
      } else {
        upper = middle;
      }
    }
    const candidate = segment.offsetIndexEntries[lower - 1];
    return this.firstBatchIndexAtPosition(segment.baseOffset, candidate?.position ?? 0);
  }

  /** @internal */
  protected firstBatchIndexAtPosition(segmentBaseOffset: bigint, position: number): number {
    let lower = 0;
    let upper = this.batches.length;
    while (lower < upper) {
      const middle = lower + Math.floor((upper - lower) / 2);
      const batch = this.batches.get(middle);
      if (batch && (batch.segmentBaseOffset < segmentBaseOffset ||
        (batch.segmentBaseOffset === segmentBaseOffset && batch.position < position))) {
        lower = middle + 1;
      } else {
        upper = middle;
      }
    }
    return lower;
  }

  /** @internal */
  protected rebuildSegmentIndexes(): void {
    for (const segment of this.segments) {
      this.resetSegmentIndexes(segment);
    }
    for (const batch of this.batches) {
      this.indexBatch(this.segmentFor(batch.segmentBaseOffset), batch);
    }
    for (const segment of this.segments) {
      if (segment !== this.activeSegment) {
        this.finalizeTimeIndex(segment);
      }
    }
  }

  /** @internal */
  protected async persistIndexesBestEffort(segments: readonly LogSegment[], deleteDelayMs = 0n): Promise<void> {
    for (const segment of segments) {
      try {
        await this.persistSegmentIndexes(segment, deleteDelayMs);
        segment.indexDirty = false;
        segment.indexFailed = false;
      } catch {
        segment.indexDirty = true;
        segment.indexFailed = true;
        this.indexPersistenceFailed = true;
        return;
      }
    }
    this.indexPersistenceFailed = this.segments.some((segment) => segment.indexFailed);
  }

  /** @internal */
  protected segmentFor(baseOffset: bigint): LogSegment {
    let lower = 0;
    let upper = this.segments.length;
    while (lower < upper) {
      const middle = lower + Math.floor((upper - lower) / 2);
      const segment = this.segments[middle];
      if (segment && segment.baseOffset < baseOffset) {
        lower = middle + 1;
      } else {
        upper = middle;
      }
    }
    const segment = this.segments[lower];
    if (!segment || segment.baseOffset !== baseOffset) {
      throw new KafkaProtocolError(`Kafka log ${this.options.path} has no segment at offset ${baseOffset}`);
    }
    return segment;
  }

  /** @internal */
  protected async readAt(segment: LogSegment, position: number, byteLength: number): Promise<Buffer> {
    const bytes = Buffer.allocUnsafe(byteLength);
    let bytesRead = 0;
    while (bytesRead < byteLength) {
      const result = await segment.file.read(bytes, bytesRead, byteLength - bytesRead, position + bytesRead);
      if (result.bytesRead === 0) {
        throw new KafkaProtocolError(`Kafka log segment ${segment.path} ended while reading a record batch`);
      }
      bytesRead += result.bytesRead;
    }
    return bytes;
  }
}
