import type { KafkaPartitionLog } from './partition-log.js';
import { KafkaProduceError, KafkaProtocolError, type PendingAppendGroup, appendBatchWindowBypassBytes, batchHeaderBytes, decodeRecordSetWithPosition, dirname, encodeLogTruncationMarker, invalidProducerEpoch, invalidRecord, invalidTransactionState, logTruncationMarkerPath, maxBatchedAppendBytes, maxBatchedAppendRequests, messageTooLarge, minimumBatchLength, replaceArrayContents, syncDirectory, transactionCoordinatorFenced, unlink, writeDurableFile } from './partition-log-internal.js';
import { PartitionLogFetch } from './partition-log-fetch.js';

export class PartitionLogAppend extends PartitionLogFetch {
  private transactionMarkerRevision = 0;

  get lastFetchedEpoch(): number {
    if (this.redirectTarget) {
      return this.redirectTarget.lastFetchedEpoch;
    }
    return this.leaderEpochEndOffsets.reduce((epoch, entry) => Math.max(epoch, entry.epoch), 0);
  }

  get latestLeaderEpoch(): number | undefined {
    if (this.redirectTarget) {
      return this.redirectTarget.latestLeaderEpoch;
    }
    return this.leaderEpochEndOffsets.at(-1)?.epoch;
  }

  hasLeaderEpoch(epoch: number): boolean {
    if (this.redirectTarget) {
      return this.redirectTarget.hasLeaderEpoch(epoch);
    }
    return this.leaderEpochEndOffsets.some((entry) => entry.epoch === epoch);
  }

  endOffsetForEpoch(epoch: number): { readonly epoch: number; readonly endOffset: bigint } {
    if (this.redirectTarget) {
      return this.redirectTarget.endOffsetForEpoch(epoch);
    }
    for (let index = this.leaderEpochEndOffsets.length - 1; index >= 0; index -= 1) {
      const entry = this.leaderEpochEndOffsets[index];
      if (entry && entry.epoch <= epoch) {
        return { epoch: entry.epoch, endOffset: entry.endOffset };
      }
    }
    return { epoch: 0, endOffset: 0n };
  }

  endOffsetForLeaderEpoch(
    epoch: number,
    currentLeaderEpoch: number,
  ): { readonly epoch: number; readonly endOffset: bigint } | undefined {
    if (this.redirectTarget) {
      return this.redirectTarget.endOffsetForLeaderEpoch(epoch, currentLeaderEpoch);
    }
    if (epoch === -1 || epoch > currentLeaderEpoch) {
      return undefined;
    }
    if (epoch === currentLeaderEpoch) {
      return { epoch, endOffset: this.logEndOffset };
    }
    const firstEntry = this.leaderEpochEndOffsets[0];
    if (!firstEntry || epoch < firstEntry.epoch) {
      return { epoch, endOffset: this.logStartOffset };
    }
    return this.endOffsetForEpoch(epoch);
  }

  validateOffsetAndEpoch(
    offset: bigint,
    epoch: number,
  ): { readonly epoch: number; readonly endOffset: bigint } | undefined {
    if (this.redirectTarget) {
      return this.redirectTarget.validateOffsetAndEpoch(offset, epoch);
    }
    if (this.logStartOffset === 0n && offset === 0n) {
      return undefined;
    }
    const endOffsetAndEpoch = this.endOffsetForEpoch(epoch);
    if (endOffsetAndEpoch.epoch !== epoch || endOffsetAndEpoch.endOffset < offset) {
      return endOffsetAndEpoch;
    }
    return undefined;
  }

  append(recordSet: Uint8Array, leaderEpoch?: number): Promise<bigint> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.append(recordSet, leaderEpoch));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    try {
      this.validateClientRecordSet(recordSet);
    } catch (cause) {
      return Promise.reject(cause);
    }
    const offsetSpan = this.batchableAppendOffsetSpan(recordSet, leaderEpoch);
    if (offsetSpan !== undefined) {
      if (recordSet.byteLength >= appendBatchWindowBypassBytes &&
        (this.options.appendBatchWindowMs ?? 0) <= 1) {
        if (this.pendingAppendGroup?.windowMs !== 0) {
          this.sealPendingAppendGroup();
        }
        return this.enqueueBatchedAppend(recordSet, leaderEpoch, offsetSpan, 0);
      }
      return this.enqueueBatchedAppend(recordSet, leaderEpoch, offsetSpan);
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(() => {
      this.validateClientRecordSet(recordSet);
      return this.appendBatches(recordSet, true, leaderEpoch);
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  /** @internal */
  protected batchableAppendOffsetSpan(recordSet: Uint8Array, leaderEpoch: number | undefined): bigint | undefined {
    if (recordSet.byteLength === 0 || recordSet.byteLength > maxBatchedAppendBytes ||
      (leaderEpoch !== undefined && (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < 0 ||
        leaderEpoch > 0x7fff_ffff))) {
      return undefined;
    }
    let position = 0;
    let offsetSpan = 0n;
    let batchCount = 0;
    try {
      while (position < recordSet.byteLength) {
        if (recordSet.byteLength - position < batchHeaderBytes) {
          return undefined;
        }
        const view = new DataView(
          recordSet.buffer,
          recordSet.byteOffset + position,
          recordSet.byteLength - position,
        );
        const batchLength = view.getInt32(8, false);
        if (batchLength < minimumBatchLength ||
          batchLength > this.runtimeConfig.maxMessageBytes - batchHeaderBytes) {
          return undefined;
        }
        const batchBytesLength = batchHeaderBytes + batchLength;
        if (batchBytesLength > recordSet.byteLength - position) {
          return undefined;
        }
        const attributes = view.getInt16(21, false);
        const producerId = view.getBigInt64(43, false);
        const lastOffsetDelta = view.getInt32(23, false);
        if (producerId !== -1n || (attributes & 0x10) !== 0 || (attributes & 0x20) !== 0 ||
          lastOffsetDelta < 0) {
          return undefined;
        }
        offsetSpan += BigInt(lastOffsetDelta) + 1n;
        batchCount += 1;
        position += batchBytesLength;
      }
    } catch {
      return undefined;
    }
    return batchCount > 0 && position === recordSet.byteLength ? offsetSpan : undefined;
  }

  /** @internal */
  protected validateClientRecordSet(recordSet: Uint8Array): void {
    if (recordSet.byteLength === 0) {
      throw new KafkaProtocolError('Kafka Produce request contains an empty record set');
    }
    let position = 0;
    while (position < recordSet.byteLength) {
      const remainingBytes = recordSet.byteLength - position;
      if (remainingBytes < batchHeaderBytes) {
        throw new KafkaProtocolError('Kafka Produce request ends with an incomplete record batch header');
      }
      const view = new DataView(
        recordSet.buffer,
        recordSet.byteOffset + position,
        remainingBytes,
      );
      const batchLength = view.getInt32(8, false);
      if (batchLength < minimumBatchLength) {
        throw new KafkaProtocolError(`Kafka Produce record batch has invalid length ${batchLength}`);
      }
      if (batchLength > this.runtimeConfig.maxMessageBytes - batchHeaderBytes) {
        throw new KafkaProduceError(messageTooLarge,
          `Kafka Produce record batch size exceeds the configured limit of ${this.runtimeConfig.maxMessageBytes} bytes`);
      }
      const batchBytesLength = batchHeaderBytes + batchLength;
      if (batchBytesLength > remainingBytes) {
        throw new KafkaProtocolError('Kafka Produce request contains an incomplete record batch');
      }
      const lastOffsetDelta = view.getInt32(23, false);
      const recordCount = view.getInt32(57, false);
      if (lastOffsetDelta < 0 || recordCount <= 0 || recordCount !== lastOffsetDelta + 1) {
        throw new KafkaProduceError(invalidRecord,
          'Kafka client record batch count does not match its offset range');
      }
      position += batchBytesLength;
    }
  }

  /** @internal */
  protected enqueueBatchedAppend(
    recordSet: Uint8Array,
    leaderEpoch: number | undefined,
    offsetSpan: bigint,
    windowMs = this.options.appendBatchWindowMs ?? 0,
  ): Promise<bigint> {
    let group = this.pendingAppendGroup;
    if (!group || group.sealed || group.leaderEpoch !== leaderEpoch ||
      group.requests.length >= maxBatchedAppendRequests ||
      group.byteLength + recordSet.byteLength > maxBatchedAppendBytes) {
      this.sealPendingAppendGroup();
      group = {
        leaderEpoch,
        windowMs,
        requests: [],
        byteLength: 0,
        sealed: false,
      };
      const createdGroup = group;
      this.pendingAppendGroup = createdGroup;
      const operation = this.appendTail.then(async () => {
        await new Promise<void>((resolve) => {
          if (createdGroup.windowMs === 0) {
            setImmediate(resolve);
          } else {
            setTimeout(resolve, createdGroup.windowMs);
          }
        });
        createdGroup.sealed = true;
        if (this.pendingAppendGroup === createdGroup) {
          this.pendingAppendGroup = undefined;
        }
        await this.flushBatchedAppends(createdGroup);
      });
      this.appendTail = operation.then(() => undefined, () => undefined);
    }

    const activeGroup = group;
    if (!activeGroup) {
      throw new KafkaProtocolError('Kafka append batch could not be queued');
    }
    return new Promise<bigint>((resolve, reject) => {
      activeGroup.requests.push({ recordSet, offsetSpan, resolve, reject });
      activeGroup.byteLength += recordSet.byteLength;
    });
  }

  /** @internal */

  /** @internal */
  protected async flushBatchedAppends(group: PendingAppendGroup): Promise<void> {
    if (group.requests.length === 0) {
      return;
    }
    const validRequests: typeof group.requests = [];
    for (const request of group.requests) {
      try {
        this.validateClientRecordSet(request.recordSet);
        validRequests.push(request);
      } catch (cause) {
        request.reject(cause);
      }
    }
    if (validRequests.length === 0) {
      return;
    }
    if (validRequests.length > 1 && validRequests.some(({ recordSet }) =>
      !this.isValidBatchedAppendRequest(recordSet))) {
      for (const request of validRequests) {
        try {
          request.resolve(await this.appendBatches(request.recordSet, true, group.leaderEpoch,
            false, true));
        } catch (cause) {
          request.reject(cause);
        }
      }
      return;
    }
    try {
      const firstRequest = validRequests[0];
      const byteLength = validRequests.reduce((total, request) => total + request.recordSet.byteLength, 0);
      const recordSet = validRequests.length === 1 && firstRequest
        ? firstRequest.recordSet
        : Buffer.concat(validRequests.map(({ recordSet: bytes }) => Buffer.from(bytes)), byteLength);
      let nextOffset = await this.appendBatches(recordSet, true, group.leaderEpoch, false, true);
      for (const request of validRequests) {
        request.resolve(nextOffset);
        nextOffset += request.offsetSpan;
      }
    } catch (cause) {
      for (const request of validRequests) {
        request.reject(cause);
      }
    }
  }

  /** @internal */
  protected isValidBatchedAppendRequest(recordSet: Uint8Array): boolean {
    try {
      const decoded = decodeRecordSetWithPosition(recordSet, {
        includeControlRecords: true,
        borrowRecordPayloads: true,
      });
      return decoded.batches.length > 0 && decoded.nextOffset !== null && decoded.batches.every((batch) =>
        batch.producerId === -1n && !batch.isTransactional && !batch.isControlBatch);
    } catch {
      return false;
    }
  }

  appendInternalControlBatch(recordSet: Uint8Array, leaderEpoch?: number): Promise<bigint> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.appendInternalControlBatch(recordSet, leaderEpoch));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      const { batches } = decodeRecordSetWithPosition(recordSet, { includeControlRecords: true });
      if (batches.length === 0 || batches.some((batch) =>
        !batch.isControlBatch || batch.isTransactional || batch.producerId !== -1n)) {
        throw new KafkaProtocolError('Kafka internal append requires non-transactional control batches');
      }
      return this.appendBatches(recordSet, false, leaderEpoch);
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  appendTransactional(
    recordSet: Uint8Array,
    producerId: bigint,
    producerEpoch: number,
    leaderEpoch?: number,
    ensureTransactionPartition?: (producerId: bigint, producerEpoch: number) => Promise<void>,
  ): Promise<bigint> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.appendTransactional(
        recordSet,
        producerId,
        producerEpoch,
        leaderEpoch,
        ensureTransactionPartition,
      ));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    try {
      this.validateClientRecordSet(recordSet);
    } catch (cause) {
      return Promise.reject(cause);
    }
    const enqueueAppend = (verifiedRevision?: number): Promise<bigint | undefined> => {
      const redirect = this.redirectTargetOrWait();
      if (redirect) {
        return redirect.then((log) => log.appendTransactional(
          recordSet, producerId, producerEpoch, leaderEpoch, ensureTransactionPartition,
        ));
      }
      if (this.isClosed) {
        return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
      }
      this.sealPendingAppendGroup();
      const operation = this.appendTail.then(() => {
        this.validateClientRecordSet(recordSet);
        const decoded = decodeRecordSetWithPosition(recordSet);
        if (decoded.batches.length === 0 || decoded.batches.some((batch) =>
          !batch.isTransactional || batch.isControlBatch || batch.producerId !== producerId ||
          batch.producerEpoch !== producerEpoch)) {
          throw new KafkaProduceError(invalidTransactionState, 'Kafka transactional Produce batch metadata is invalid');
        }
        const ongoingTransaction = this.ongoingTransactions.get(producerId);
        if (ensureTransactionPartition && ongoingTransaction?.producerEpoch !== producerEpoch &&
          verifiedRevision !== this.transactionMarkerRevision) {
          return undefined;
        }
        return this.appendBatches(recordSet, false, leaderEpoch);
      });
      this.appendTail = operation.then(() => undefined, () => undefined);
      return operation;
    };
    const append = async (): Promise<bigint> => {
      let offset = await enqueueAppend();
      while (offset === undefined && ensureTransactionPartition) {
        // Coordinator operations can themselves wait for a marker on this log.
        const revision = this.transactionMarkerRevision;
        await ensureTransactionPartition(producerId, producerEpoch);
        offset = await enqueueAppend(revision);
      }
      if (offset === undefined) {
        throw new KafkaProtocolError('Kafka transaction partition verification is unavailable');
      }
      return offset;
    };
    return append();
  }

  appendCoordinatorGeneratedTransactionalBatch(
    recordSet: Uint8Array,
    producerId: bigint,
    producerEpoch: number,
    leaderEpoch?: number,
  ): Promise<bigint> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.appendCoordinatorGeneratedTransactionalBatch(
        recordSet,
        producerId,
        producerEpoch,
        leaderEpoch,
      ));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      const decoded = decodeRecordSetWithPosition(recordSet);
      if (decoded.batches.length === 0 || decoded.batches.some((batch) =>
        !batch.isTransactional || batch.isControlBatch || batch.baseSequence !== -1 ||
        batch.producerId !== producerId || batch.producerEpoch !== producerEpoch)) {
        throw new KafkaProduceError(invalidTransactionState,
          'Kafka coordinator-generated transaction batch metadata is invalid');
      }
      return this.appendBatches(recordSet, false, leaderEpoch, true);
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  appendTransactionMarker(
    recordSet: Uint8Array,
    producerId: bigint,
    producerEpoch: number,
    committed: boolean,
    leaderEpoch?: number,
    transactionVersion = 0,
  ): Promise<bigint> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.appendTransactionMarker(
        recordSet,
        producerId,
        producerEpoch,
        committed,
        leaderEpoch,
        transactionVersion,
      ));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      const decoded = decodeRecordSetWithPosition(recordSet, { includeControlRecords: true });
      const marker = decoded.batches[0];
      const expectedControlType = committed ? 1 : 0;
      if (decoded.batches.length !== 1 || !marker?.isTransactional || !marker.isControlBatch ||
        marker.producerId !== producerId || marker.producerEpoch !== producerEpoch ||
        marker.controlRecordType !== expectedControlType) {
        throw new KafkaProtocolError('Kafka transaction marker batch metadata is invalid');
      }
      if (transactionVersion < 0 || !Number.isSafeInteger(transactionVersion)) {
        throw new KafkaProtocolError('Kafka transaction marker version is invalid');
      }
      if (marker.coordinatorEpoch === undefined) {
        throw new KafkaProtocolError('Kafka transaction marker coordinator epoch is missing');
      }
      const producerState = this.producerStates.get(producerId);
      const currentProducerEpoch = producerState?.epoch ?? -1;
      const currentCoordinatorEpoch = producerState?.coordinatorEpoch ?? -1;
      const isTv2MarkerRetry = transactionVersion >= 2 && producerEpoch === currentProducerEpoch &&
        (!this.ongoingTransactions.has(producerId) || producerEpoch === 0x7fff);
      const hasInvalidProducerEpoch = transactionVersion >= 2
        ? producerEpoch <= currentProducerEpoch && !isTv2MarkerRetry
        : producerEpoch < currentProducerEpoch;
      if (hasInvalidProducerEpoch) {
        throw new KafkaProduceError(invalidProducerEpoch, 'Kafka transaction marker producer epoch is stale');
      }
      if (marker.coordinatorEpoch < currentCoordinatorEpoch) {
        throw new KafkaProduceError(
          transactionCoordinatorFenced,
          'Kafka transaction marker coordinator epoch is stale',
        );
      }
      const offset = await this.appendBatches(recordSet, false, leaderEpoch);
      this.transactionMarkerRevision += 1;
      return offset;
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  appendAsFollower(recordSet: Uint8Array, leaderEpoch: number): Promise<bigint> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.appendAsFollower(recordSet, leaderEpoch));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < 0 || leaderEpoch > 0x7fff_ffff) {
      return Promise.reject(new KafkaProtocolError('Kafka leader epoch must be a non-negative INT32'));
    }
    this.sealPendingAppendGroup();
    const operation = this.appendTail.then(() => this.appendFollowerBatches(recordSet, leaderEpoch));
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  copyRetainedStateTo(target: KafkaPartitionLog): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.copyRetainedStateTo(target));
    }
    this.sealPendingAppendGroup();
    target.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      await target.appendTail;
      const localStartOffset = this.localLogStartOffset;
      if (target.isClosed || target.batches.length > 0 ||
        target.logStartOffsetValue !== localStartOffset ||
        target.nextOffsetValue !== localStartOffset ||
        target.stateSnapshotOffset !== this.stateSnapshotOffset ||
        this.stateSnapshotOffset !== localStartOffset) {
        return;
      }
      const producers = new Map(this.producerStateBase);
      const leaderEpochs = [...this.leaderEpochBaseEntries];
      await target.writePartitionStateSnapshot(this.stateSnapshotOffset, producers, leaderEpochs);
      await target.writeLocalLogStartOffset(localStartOffset);
      await target.writeLogStartOffset(this.logStartOffsetValue);
      target.producerStateBase.clear();
      target.producerStates.clear();
      for (const [producerId, state] of producers) {
        target.producerStateBase.set(producerId, state);
        target.producerStates.set(producerId, state);
      }
      target.stateSnapshotOffset = this.stateSnapshotOffset;
      target.resetProducerAppendTimes();
      target.rebuildProducerStateExpirationIndex();
      replaceArrayContents(target.leaderEpochBaseEntries, leaderEpochs);
      replaceArrayContents(target.leaderEpochEndOffsets, leaderEpochs);
      target.logStartOffsetValue = this.logStartOffsetValue;
      target.localLogStartOffsetValue = localStartOffset;
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  synchronizeOngoingTransactionsTo(target: KafkaPartitionLog): Promise<boolean> {
    this.sealPendingAppendGroup();
    target.sealPendingAppendGroup();
    const operation = this.appendTail.then(async () => {
      await target.appendTail;
      if (target.isClosed || target.nextOffsetValue !== this.nextOffsetValue ||
        target.logStartOffsetValue !== this.logStartOffsetValue) {
        return false;
      }
      target.ongoingTransactions.clear();
      for (const [producerId, transaction] of this.ongoingTransactions) {
        target.ongoingTransactions.set(producerId, transaction);
      }
      return true;
    });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  truncateTo(offset: bigint): Promise<void> {
    const redirect = this.redirectTargetOrWait();
    if (redirect) {
      return redirect.then((log) => log.truncateTo(offset));
    }
    if (this.isClosed) {
      return Promise.reject(new KafkaProtocolError('Kafka partition log is closed'));
    }
    if (offset < 0n) {
      return Promise.reject(new KafkaProtocolError('Kafka log truncation offset must be non-negative'));
    }
    this.sealPendingAppendGroup();
    const priorReads = [...this.readOperations];
    const operation = Promise.allSettled([this.appendTail, this.highWatermarkTail, ...priorReads])
      .then(async () => {
        const plan = this.planTruncation(offset);
        if (!plan) {
          return;
        }
        const markerPath = logTruncationMarkerPath(this.options.path);
        try {
          await writeDurableFile(markerPath, encodeLogTruncationMarker({
            offset: plan.offset,
            segmentBaseOffset: plan.targetSegment.baseOffset,
            truncatePosition: plan.truncatePosition,
            legacySegment: plan.targetSegment.path === this.options.path,
          }));
          if (offset < this.highWatermarkValue) {
            await this.resetHighWatermark(offset);
          }
          await this.truncateBatches(plan);
          if (this.cleanerOffsetValue > offset) {
            await this.writeCleanerOffset(offset);
            this.cleanerOffsetValue = offset;
          }
          await unlink(markerPath);
          await syncDirectory(dirname(this.options.path));
        } catch (cause) {
          this.isClosed = true;
          await this.closeSegments().catch(() => undefined);
          throw cause;
        }
      });
    this.appendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }
}
