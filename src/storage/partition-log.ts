export type { KafkaPartitionLogOptions, KafkaPartitionLogRuntimeConfig, KafkaFetchedBatches, KafkaActiveProducerState } from './partition-log-internal.js';
import { type FileHandle, type KafkaActiveProducerState, type KafkaPartitionLogOptions, type KafkaPartitionLogResolvedRuntimeConfig, type KafkaPartitionLogRuntimeConfig, KafkaProtocolError, basename, compareOrderedScalars, completeLogTruncation, completeMetadataSnapshotInstall, createLogSegment, defaultProducerIdExpirationMs, dirname, encodeMetadataSnapshotInstallMarker, hasChangedRuntimeConfig, hasInvalidRuntimeConfig, join, metadataSnapshotInstallMarkerPath, metadataSnapshotInstallStagingPath, mkdir, open, randomSegmentRollJitter, readdir, syncDirectory, unlink, validatePartitionLogOptions, writeDurableFile } from './partition-log-internal.js';
import { PartitionLogCompaction } from './partition-log-compaction.js';
import { delayedDeletionDeadline, scheduleDelayedDeletion } from './delayed-file-deletion.js';

export class KafkaPartitionLog extends PartitionLogCompaction {
  private constructor(options: KafkaPartitionLogOptions, syncAppendFiles: (files: readonly FileHandle[], appendWindowElapsed?: boolean) => Promise<void>) {
    super(options, syncAppendFiles);
  }
  static async open(
    options: KafkaPartitionLogOptions,
    syncAppendFiles: (
      files: readonly FileHandle[],
      appendWindowElapsed?: boolean,
    ) => Promise<void> = async (files) => {
      for (const file of files) {
        await file.datasync();
      }
    },
  ): Promise<KafkaPartitionLog> {
    validatePartitionLogOptions(options);
    await mkdir(dirname(options.path), { recursive: true });
    await completeMetadataSnapshotInstall(options);
    await completeLogTruncation(options);
    const log = new KafkaPartitionLog(options, syncAppendFiles);
    try {
      await log.initializeOnOpen();
    } catch (cause) {
      await log.closeSegments().catch(() => undefined);
      throw cause;
    }
    return log;
  }
  /** @internal */
  protected async initializeOnOpen(): Promise<void> {
    await this.openSegments();
    await this.loadPartitionStateSnapshot();
    const recoveredFromCleanIndex = await this.loadCleanShutdownBatchIndex();
    await this.invalidateCleanShutdownMarker();
    if (recoveredFromCleanIndex) {
      this.rebuildSegmentIndexes();
      this.rebuildProducerStates();
    } else {
      await this.recover();
    }
    await this.loadHighWatermark();
    await this.loadLocalLogStartOffset();
    const initialOffset = this.options.initialLogStartOffset;
    if (initialOffset !== undefined && initialOffset > this.stateSnapshotOffset &&
      initialOffset === this.nextOffsetValue && this.batches.length === 0) {
      await this.advanceStateSnapshot(initialOffset);
    }
    await this.loadLogStartOffset();
    const retainedOffset = this.localLogStartOffsetValue > this.logStartOffsetValue
      ? this.localLogStartOffsetValue
      : this.logStartOffsetValue;
    this.validatePartitionStateBounds(this.batches.get(0)?.baseOffset ?? this.nextOffsetValue, retainedOffset);
    await this.loadCleanerOffset();
    await this.advanceStateSnapshot(
      retainedOffset,
      this.runtimeConfig.remoteStorageEnabled && this.localLogStartOffsetValue > this.logStartOffsetValue,
    );
    if (this.logStartOffsetValue === this.nextOffsetValue && (this.activeSegment?.size ?? 0) > 0) {
      await this.rollActiveSegmentForCompaction();
    }
    await this.expireProducerStates(Date.now());
    await this.pruneSegmentsBeforeLogStart(retainedOffset);
  }

  /** @internal */
  protected async openSegments(): Promise<void> {
    const directory = dirname(this.options.path);
    const legacyName = basename(this.options.path);
    const segmentPrefix = `${legacyName}.segment.`;
    let entries = await readdir(directory);
    const deletedEntries = entries.filter((entry) => this.isDeletedSegmentFile(entry, legacyName));
    for (const entry of deletedEntries) {
      scheduleDelayedDeletion(join(directory, entry), delayedDeletionDeadline(entry) ?? 0n);
    }
    const cleaningEntries = entries.filter((entry) => this.isCleaningSegmentFile(entry, legacyName));
    if (cleaningEntries.length > 0) {
      for (const entry of cleaningEntries) {
        await unlink(join(directory, entry)).catch((cause: unknown) => {
          if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
            throw cause;
          }
        });
      }
      const directoryFile = await open(directory, 'r');
      try {
        await directoryFile.sync();
      } finally {
        await directoryFile.close();
      }
      entries = await readdir(directory);
    }
    const descriptors: Array<{ readonly baseOffset: bigint; readonly path: string }> = [];
    if (entries.includes(legacyName)) {
      descriptors.push({ baseOffset: 0n, path: this.options.path });
    }
    for (const entry of entries) {
      if (!entry.startsWith(segmentPrefix)) {
        continue;
      }
      const suffix = entry.slice(segmentPrefix.length);
      if (!/^\d{20}$/u.test(suffix)) {
        continue;
      }
      descriptors.push({
        baseOffset: BigInt(suffix),
        path: `${this.options.path}.segment.${suffix}`,
      });
    }
    if (descriptors.length === 0) {
      descriptors.push({ baseOffset: 0n, path: this.options.path });
    }
    descriptors.sort((left, right) => compareOrderedScalars(left.baseOffset, right.baseOffset));
    for (let index = 1; index < descriptors.length; index += 1) {
      if (descriptors[index - 1]?.baseOffset === descriptors[index]?.baseOffset) {
        throw new KafkaProtocolError(`Kafka log ${this.options.path} repeats a segment base offset`);
      }
    }
    try {
    for (const [index, descriptor] of descriptors.entries()) {
        const file = await open(descriptor.path, 'a+');
        const stat = await file.stat({ bigint: true });
        if (stat.size > BigInt(Number.MAX_SAFE_INTEGER)) {
          await file.close();
          throw new KafkaProtocolError(`Kafka log segment ${descriptor.path} exceeds the supported file size`);
        }
        const createdAtMs = Number(stat.birthtimeMs > 0n ? stat.birthtimeMs : stat.mtimeMs);
        const rollJitterMs = index === descriptors.length - 1
          ? randomSegmentRollJitter(this.runtimeConfig.logSegmentJitterMs)
          : 0n;
        this.segments.push(createLogSegment(
          descriptor.baseOffset,
          descriptor.path,
          file,
          Number(stat.size),
          Number.isSafeInteger(createdAtMs) ? createdAtMs : Date.now(),
          rollJitterMs,
        ));
      }
    } catch (cause) {
      await this.closeSegments();
      throw cause;
    }
    this.activeSegment = this.segments[this.segments.length - 1];
    this.nextOffsetValue = this.segments[0]?.baseOffset ?? 0n;
  }

  /** @internal */
  protected isDeletedSegmentFile(entry: string, legacyName: string): boolean {
    const legacyPrefix = `${legacyName}.`;
    if (entry.startsWith(legacyPrefix) && delayedDeletionDeadline(entry) !== undefined) {
      const suffix = entry.slice(legacyPrefix.length);
      if (/^(?:deleted|(?:offset-index|time-index|transaction-index|batch-index)\.deleted)\.(?:\d+\.)?[0-9a-f]{16}$/u.test(suffix)) {
        return true;
      }
    }
    const segmentPrefix = `${legacyName}.segment.`;
    if (!entry.startsWith(segmentPrefix)) {
      return false;
    }
    return /^\d{20}(?:\.(?:offset-index|time-index|transaction-index|batch-index))?\.deleted\.(?:\d+\.)?[0-9a-f]{16}$/u.test(
      entry.slice(segmentPrefix.length),
    );
  }

  /** @internal */
  protected isCleaningSegmentFile(entry: string, legacyName: string): boolean {
    const legacyPrefix = `${legacyName}.cleaning.`;
    if (entry.startsWith(legacyPrefix)) {
      return /^[0-9a-f]{16}$/u.test(entry.slice(legacyPrefix.length));
    }
    const segmentPrefix = `${legacyName}.segment.`;
    if (!entry.startsWith(segmentPrefix)) {
      return false;
    }
    return /^\d{20}\.cleaning\.[0-9a-f]{16}$/u.test(entry.slice(segmentPrefix.length));
  }

  get topic(): string {
    return this.options.topic;
  }

  get partition(): number {
    return this.options.partition;
  }

  beginRedirect(): void {
    if (this.isClosed || this.redirectTarget || this.redirectTransition) {
      throw new KafkaProtocolError('Kafka partition log cannot start another redirect');
    }
    this.redirectTransition = new Promise((resolve) => {
      this.completeRedirectTransition = resolve;
    });
  }

  finishRedirect(log: KafkaPartitionLog): void {
    if (!this.redirectTransition || log.topic !== this.topic || log.partition !== this.partition) {
      throw new KafkaProtocolError('Kafka partition log redirect target does not match');
    }
    this.redirectTarget = log;
    this.completeRedirectTransition?.(log);
    this.completeRedirectTransition = undefined;
  }

  cancelRedirect(): void {
    if (!this.redirectTransition) {
      return;
    }
    const complete = this.completeRedirectTransition;
    this.redirectTransition = undefined;
    this.completeRedirectTransition = undefined;
    complete?.(this);
  }

  async waitForPendingOperations(): Promise<void> {
    this.sealPendingAppendGroup();
    await Promise.all([this.appendTail, this.highWatermarkTail]);
  }


  async updateRuntimeConfig(config: KafkaPartitionLogRuntimeConfig): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      await redirect.then((log) => log.updateRuntimeConfig(config));
      return;
    }
    if (this.isClosed) {
      throw new KafkaProtocolError('Kafka partition log is closed');
    }
    const nextConfig: KafkaPartitionLogResolvedRuntimeConfig = {
      ...config,
      maxMessageBytes: config.maxMessageBytes ?? this.runtimeConfig.maxMessageBytes,
      maxDecompressedMessageBytes: config.maxDecompressedMessageBytes ?? this.runtimeConfig.maxDecompressedMessageBytes,
      logIndexIntervalBytes: config.logIndexIntervalBytes ?? this.runtimeConfig.logIndexIntervalBytes,
      logIndexSizeMaxBytes: config.logIndexSizeMaxBytes ?? this.runtimeConfig.logIndexSizeMaxBytes,
      logSegmentJitterMs: config.logSegmentJitterMs === undefined ? this.runtimeConfig.logSegmentJitterMs : config.logSegmentJitterMs,
      fileDeleteDelayMs: config.fileDeleteDelayMs === undefined ? this.runtimeConfig.fileDeleteDelayMs : config.fileDeleteDelayMs,
      localRetentionMs: config.localRetentionMs === undefined ? config.retentionMs : config.localRetentionMs,
      localRetentionBytes: config.localRetentionBytes === undefined ? config.retentionBytes : config.localRetentionBytes,
      remoteCopyLagMs: config.remoteCopyLagMs === undefined ? this.runtimeConfig.remoteCopyLagMs : config.remoteCopyLagMs,
      remoteCopyLagBytes: config.remoteCopyLagBytes === undefined ? this.runtimeConfig.remoteCopyLagBytes : config.remoteCopyLagBytes,
      flushMessages: config.flushMessages === undefined ? this.runtimeConfig.flushMessages : config.flushMessages,
      flushMs: config.flushMs === undefined ? this.runtimeConfig.flushMs : config.flushMs,
      remoteStorageEnabled: config.remoteStorageEnabled ?? this.runtimeConfig.remoteStorageEnabled,
    };
    if (hasInvalidRuntimeConfig(nextConfig)) {
      throw new KafkaProtocolError('Kafka log segment and retention limits are invalid');
    }
    this.sealPendingAppendGroup();
    await this.appendTail;
    const changed = hasChangedRuntimeConfig(nextConfig, this.runtimeConfig);
    this.runtimeConfig = { ...nextConfig };
    if (this.dirtyAppendFiles.size > 0 && this.dirtyAppendMessages >= this.runtimeConfig.flushMessages) {
      await this.syncDirtyAppendFiles(true);
    }
    if (changed) {
      await this.cleanupExpiredSegments();
    }
  }


  get closed(): boolean {
    return this.isClosed;
  }

  async installSnapshotBase(offset: bigint, epoch: number): Promise<KafkaPartitionLog> {
    if (this.isClosed || offset <= this.nextOffsetValue || offset > 0x7fff_ffff_ffff_ffffn ||
      !Number.isSafeInteger(epoch) || epoch < 0 || epoch > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka metadata snapshot ID cannot replace this log');
    }
    return this.replaceLogBase(offset, epoch);
  }

  async truncateFullyAndStartAt(offset: bigint): Promise<KafkaPartitionLog> {
    if (this.isClosed || offset < 0n || offset > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError('Kafka follower reset offset is outside the supported range');
    }
    return this.replaceLogBase(offset, -1);
  }

  /** @internal */
  protected async replaceLogBase(offset: bigint, epoch: number): Promise<KafkaPartitionLog> {
    await this.waitForPendingOperations();
    await Promise.allSettled(this.readOperations);
    const directory = dirname(this.options.path);
    const stagingPath = metadataSnapshotInstallStagingPath(this.options.path, offset);
    await unlink(stagingPath).catch((cause: unknown) => {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw cause;
      }
    });
    let stagingFile: FileHandle | undefined;
    try {
      stagingFile = await open(stagingPath, 'wx', 0o600);
      await stagingFile.sync();
      await stagingFile.close();
      stagingFile = undefined;
      await syncDirectory(directory);
    } catch (cause) {
      await stagingFile?.close().catch(() => undefined);
      await unlink(stagingPath).catch(() => undefined);
      throw new KafkaProtocolError('Kafka metadata snapshot staging segment could not be written', { cause });
    }
    await writeDurableFile(
      metadataSnapshotInstallMarkerPath(this.options.path),
      encodeMetadataSnapshotInstallMarker(offset, epoch),
    );
    let closeFailure: unknown;
    await this.close().catch((cause: unknown) => {
      closeFailure = cause;
    });
    try {
      return await KafkaPartitionLog.open(this.options, this.syncAppendFiles);
    } catch (cause) {
      if (closeFailure !== undefined) {
        throw new AggregateError(
          [closeFailure, cause],
          `Kafka log ${this.options.path} could not reopen after replacing its base`,
          { cause },
        );
      }
      throw cause;
    }
  }

  get lastContainedLogTimestamp(): bigint {
    if (this.redirectTarget) {
      return this.redirectTarget.lastContainedLogTimestamp;
    }
    return this.batches.at(-1)?.maxTimestamp ?? 0n;
  }

  get sizeBytes(): bigint {
    return this.redirectTarget?.sizeBytes ??
      this.segments.reduce((total, segment) => total + BigInt(segment.size), 0n);
  }

  get highWatermark(): bigint {
    return this.redirectTarget?.highWatermark ?? this.highWatermarkValue;
  }


  advanceHighWatermark(offset: bigint): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.advanceHighWatermark(offset));
    }
    if (offset < this.logStartOffsetValue || offset > this.nextOffsetValue) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log high watermark must be within the log bounds'));
    }
    if (this.options.singleReplica || this.options.replicaHighWatermarkCheckpointIntervalMs !== undefined) {
      return this.advanceHighWatermarkInMemory(offset);
    }
    return this.persistHighWatermark(offset);
  }

  /** @internal */
  override async checkpointHighWatermark(): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      await (await redirect).checkpointHighWatermark();
      return;
    }
    await super.checkpointHighWatermark();
  }



  getActiveProducerStates(): readonly KafkaActiveProducerState[] {
    if (this.redirectTarget) {
      return this.redirectTarget.getActiveProducerStates();
    }
    const now = BigInt(Date.now());
    const expirationMs = BigInt(this.options.producerIdExpirationMs ?? defaultProducerIdExpirationMs);
    return [...this.producerStates.entries()]
      .filter(([producerId, state]) => !this.isProducerStateExpired(producerId, state, now, expirationMs))
      .sort(([left], [right]) => compareOrderedScalars(left, right))
      .map(([producerId, state]) => ({
        producerId,
        producerEpoch: state.epoch,
        lastSequence: state.lastSequence,
        lastTimestamp: state.lastTimestamp,
        coordinatorEpoch: state.coordinatorEpoch,
        currentTxnStartOffset: this.ongoingTransactions.get(producerId)?.firstOffset ?? -1n,
      }));
  }
}
