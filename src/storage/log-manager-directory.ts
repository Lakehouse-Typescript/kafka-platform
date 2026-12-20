import { type KafkaDirectoryMoveWorker, KafkaPartitionLog, type KafkaPartitionRecord, type KafkaPendingDirectoryMove, KafkaProtocolError, type KafkaStorageDirectoryIdentity, defaultReplicaHighWatermarkCheckpointIntervalMs, delay, directoryMoveCheckIntervalMs, directoryMoveStateFilename, dirname, emitKafkaLog, hasLogFiles, invalidRequest, isAbsolute, join, kafkaStorageError, loadKafkaDirectoryState, logDirectoryPathSuffix, maxConcurrentPartitionLogRecoveries, open, partitionDirectoryStateKey, realpath, removeLogFiles, replicaNotAvailable, saveKafkaDirectoryState, syncDirectory, unknownTopicOrPartition, validateTopicName } from './log-manager-internal.js';
import { KafkaLogManagerApi } from './log-manager-api.js';
import { ensureTopicDirectoryId, inspectTopicDirectory } from './topic-directory-id.js';

interface ReplicaDirectoryTarget {
  readonly topic: string;
  readonly partition: number;
  readonly record: KafkaPartitionRecord;
  readonly destination: KafkaStorageDirectoryIdentity;
  readonly currentLog: KafkaPartitionLog | undefined;
  readonly key: string;
}

export abstract class KafkaLogManagerDirectory extends KafkaLogManagerApi {
  override async alterReplicaLogDirectory(topic: string, partition: number, logDirectory: string): Promise<number> {
    const requestKey = JSON.stringify([topic, partition]);
    const previous = this.directoryMoveRequestTails.get(requestKey) ?? Promise.resolve();
    const operation = previous.then(() => this.alterReplicaLogDirectoryInOrder(topic, partition, logDirectory));
    const tail = operation.then(() => undefined, () => undefined);
    this.directoryMoveRequestTails.set(requestKey, tail);
    return operation.finally(() => {
      if (this.directoryMoveRequestTails.get(requestKey) === tail) {
        this.directoryMoveRequestTails.delete(requestKey);
      }
    });
  }

    /** @internal */
  protected override async alterReplicaLogDirectoryInOrder(
    topic: string,
    partition: number,
    logDirectory: string,
  ): Promise<number> {
    const target = await this.resolveReplicaDirectoryTarget(topic, partition, logDirectory);
    if ('result' in target) {
      return target.result;
    }
    if (!target.currentLog) {
      return this.assignUnavailableReplicaDirectory(target);
    }
    return this.beginReplicaDirectoryMove(target);
  }

  /** @internal */
  private async resolveReplicaDirectoryTarget(
    topic: string,
    partition: number,
    logDirectory: string,
  ): Promise<ReplicaDirectoryTarget | { readonly result: number }> {
    if (this.closed) {
      return { result: kafkaStorageError };
    }
    try {
      validateTopicName(topic);
    } catch {
      return { result: invalidRequest };
    }
    if (!Number.isSafeInteger(partition) || partition < 0 || partition > 0x7fff_ffff ||
      typeof logDirectory !== 'string' || !isAbsolute(logDirectory)) {
      return { result: invalidRequest };
    }
    let destinationPath: string;
    try {
      destinationPath = await realpath(logDirectory);
    } catch {
      return { result: kafkaStorageError };
    }
    if (this.closed) {
      return { result: kafkaStorageError };
    }
    const destination = this.storageDirectories.find((directory) => directory.path === destinationPath);
    if (!destination) {
      return { result: kafkaStorageError };
    }
    const record = this.partitionMetadata.get(topic)?.get(partition);
    if (!record || !this.isTopicMetadataCommitted(topic)) {
      return { result: unknownTopicOrPartition };
    }
    const replicaIndex = record.replicas.indexOf(this.identity.nodeId);
    const currentLog = this.topics.get(topic)?.[partition];
    if (replicaIndex < 0) {
      return { result: replicaNotAvailable };
    }
    return {
      topic,
      partition,
      record,
      destination,
      currentLog,
      key: partitionDirectoryStateKey(record.topicId, partition),
    };
  }

  /** @internal */
  private async assignUnavailableReplicaDirectory(target: ReplicaDirectoryTarget): Promise<number> {
    if (this.closed) {
      return kafkaStorageError;
    }
    const previousAssignment = this.localDirectoryAssignments.get(target.key);
    this.localDirectoryAssignments.set(target.key, {
      topicId: target.record.topicId,
      partition: target.partition,
      directoryId: target.destination.directoryId,
      pathSuffix: previousAssignment?.directoryId === target.destination.directoryId
        ? previousAssignment.pathSuffix
        : '',
    });
    try {
      await this.persistDirectoryState();
    } catch {
      if (previousAssignment) {
        this.localDirectoryAssignments.set(target.key, previousAssignment);
      } else {
        this.localDirectoryAssignments.delete(target.key);
      }
      return kafkaStorageError;
    }
    return replicaNotAvailable;
  }

  /** @internal */
  private async beginReplicaDirectoryMove(target: ReplicaDirectoryTarget): Promise<number> {
    const currentLog = target.currentLog;
    if (!currentLog) {
      return kafkaStorageError;
    }
    const pendingMove = this.pendingDirectoryMoves.get(target.key);
    if (pendingMove?.destinationDirectoryId === target.destination.directoryId) {
      return 0;
    }
    if (pendingMove) {
      try {
        await this.cancelDirectoryMove(target.key, pendingMove);
      } catch {
        return kafkaStorageError;
      }
    }
    const currentAssignment = this.localDirectoryAssignments.get(target.key);
    const sourceDirectoryId = currentAssignment?.directoryId ??
      this.configuredDirectoryForPartition(target.record, target.partition);
    if (!sourceDirectoryId) {
      return replicaNotAvailable;
    }
    if (sourceDirectoryId === target.destination.directoryId) {
      return 0;
    }
    if (this.closed) {
      return kafkaStorageError;
    }
    const move: KafkaPendingDirectoryMove = {
      topicId: target.record.topicId,
      topic: target.topic,
      partition: target.partition,
      sourceDirectoryId,
      destinationDirectoryId: target.destination.directoryId,
      pathSuffix: logDirectoryPathSuffix(target.destination.directoryId),
    };
    const futurePath = this.partitionPath(target.topic, target.partition, target.destination.directoryId, move.pathSuffix);
    try {
      await ensureTopicDirectoryId(dirname(futurePath), target.record.topicId);
      await removeLogFiles(futurePath);
    } catch {
      return kafkaStorageError;
    }
    this.pendingDirectoryMoves.set(target.key, move);
    try {
      await this.persistDirectoryState();
      const futureLog = await this.openFutureReplica(move, currentLog);
      this.futureLogs.set(target.key, futureLog);
      this.startDirectoryMove(target.key, move);
      this.notifyRecordsAppended();
      return 0;
    } catch {
      this.pendingDirectoryMoves.delete(target.key);
      this.futureLogs.delete(target.key);
      await this.persistDirectoryState().catch(() => undefined);
      await removeLogFiles(futurePath).catch(() => undefined);
      return kafkaStorageError;
    }
  }

    /** @internal */
  protected override async loadDirectoryState(): Promise<void> {
    const state = await loadKafkaDirectoryState(
      this.directoryStatePath(),
      new Set(this.storageDirectories.map((directory) => directory.directoryId)),
    );
    for (const assignment of state.assignments) {
      const key = partitionDirectoryStateKey(assignment.topicId, assignment.partition);
      this.localDirectoryAssignments.set(key, assignment);
    }
    for (const move of state.moves) {
      const key = partitionDirectoryStateKey(move.topicId, move.partition);
      this.pendingDirectoryMoves.set(key, move);
    }
  }

    /** @internal */
  protected override persistDirectoryState(): Promise<void> {
    const operation = this.directoryStateTail.then(() => saveKafkaDirectoryState(
      this.directoryStatePath(),
      [...this.localDirectoryAssignments.values()],
      [...this.pendingDirectoryMoves.values()],
    ));
    this.directoryStateTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

    /** @internal */
  protected override async resumePendingDirectoryMoves(): Promise<void> {
    let changed = false;
    for (const [key, move] of this.pendingDirectoryMoves) {
      const topicId = this.topicIds.get(move.topic);
      const sourceLog = this.topics.get(move.topic)?.[move.partition];
      if (topicId !== move.topicId || !sourceLog) {
        this.pendingDirectoryMoves.delete(key);
        this.localDirectoryAssignments.delete(key);
        await this.removeOwnedMoveFiles(move).catch(() => undefined);
        changed = true;
        continue;
      }
      const futureLog = await this.openFutureReplica(move, sourceLog);
      this.futureLogs.set(key, futureLog);
      this.startDirectoryMove(key, move);
    }
    if (changed) {
      await this.persistDirectoryState();
    }
  }

  private async removeOwnedMoveFiles(move: KafkaPendingDirectoryMove): Promise<void> {
    const path = this.partitionPath(move.topic, move.partition, move.destinationDirectoryId, move.pathSuffix);
    const owner = await inspectTopicDirectory(dirname(path));
    const currentTopicId = this.topicIds.get(move.topic);
    if (owner.topicId === move.topicId ||
      (owner.topicId === undefined && (currentTopicId === undefined || currentTopicId === move.topicId))) {
      await removeLogFiles(path);
    }
  }

    /** @internal */
  protected override async openFutureReplica(
    move: KafkaPendingDirectoryMove,
    source: KafkaPartitionLog,
  ): Promise<KafkaPartitionLog> {
    const destinationPath = this.partitionPath(
      move.topic,
      move.partition,
      move.destinationDirectoryId,
      move.pathSuffix,
    );
    await ensureTopicDirectoryId(dirname(destinationPath), move.topicId);
    if (!await hasLogFiles(destinationPath) && source.localLogStartOffset > 0n) {
      const firstSegmentPath = `${destinationPath}.segment.${source.localLogStartOffset.toString().padStart(20, '0')}`;
      const firstSegment = await open(firstSegmentPath, 'wx');
      await firstSegment.close();
      await syncDirectory(dirname(destinationPath));
    }
    const future = await KafkaPartitionLog.open({
      path: destinationPath,
      topic: move.topic,
      partition: move.partition,
      maxBatchBytes: this.options.maxBatchBytes,
      ...(this.options.producerIdExpirationMs === undefined ? {} : {
        producerIdExpirationMs: this.options.producerIdExpirationMs,
      }),
      ...this.topicLogRuntimeConfig(move.topic, this.topicConfigs.get(move.topic)),
      singleReplica: true,
      replicaHighWatermarkCheckpointIntervalMs: this.options.replicaHighWatermarkCheckpointIntervalMs ??
        defaultReplicaHighWatermarkCheckpointIntervalMs,
      initialLogStartOffset: source.localLogStartOffset,
      appendBatchWindowMs: this.options.logAppendSyncIntervalMs ?? 1,
    }, (files, appendWindowElapsed) => this.appendSyncCoordinator.sync(files, appendWindowElapsed));
    await source.copyRetainedStateTo(future);
    return future;
  }

    /** @internal */
  protected override startDirectoryMove(key: string, move: KafkaPendingDirectoryMove): void {
    if (this.directoryMoveWorkers.has(key)) {
      return;
    }
    const worker: KafkaDirectoryMoveWorker = {
      controller: new AbortController(),
      task: Promise.resolve(),
    };
    worker.task = Promise.resolve().then(() => this.runDirectoryMove(key, move, worker.controller.signal))
      .finally(() => {
        if (this.directoryMoveWorkers.get(key) === worker) {
          this.directoryMoveWorkers.delete(key);
        }
      });
    this.directoryMoveWorkers.set(key, worker);
  }

    /** @internal */
  protected override async runDirectoryMove(key: string, move: KafkaPendingDirectoryMove, signal: AbortSignal): Promise<void> {
    let lastRetryWarningAt = 0;
    while (!this.closed && !signal.aborted && this.pendingDirectoryMoves.get(key) === move) {
      const source = this.topics.get(move.topic)?.[move.partition];
      let future = this.futureLogs.get(key);
      if (!source || !future) {
        return;
      }
      try {
        future = await this.syncFutureReplica(move, source, future);
        this.futureLogs.set(key, future);
        if (this.replicaLogsMatch(source, future)) {
          await this.promoteDirectoryMove(key, move, source, future);
          return;
        }
      } catch (cause) {
        const now = Date.now();
        if (now - lastRetryWarningAt >= 10_000) {
          emitKafkaLog(this.options.onLog, {
            level: 'warn',
            component: 'storage',
            message: `Kafka replica directory move for ${move.topic}-${move.partition} will retry`,
            cause,
          });
          lastRetryWarningAt = now;
        }
      }
      await delay(directoryMoveCheckIntervalMs, signal);
    }
  }

    /** @internal */
  protected override async syncFutureReplica(
    move: KafkaPendingDirectoryMove,
    source: KafkaPartitionLog,
    initialFuture: KafkaPartitionLog,
  ): Promise<KafkaPartitionLog> {
    let future = initialFuture;
    const futurePath = this.partitionPath(
      move.topic,
      move.partition,
      move.destinationDirectoryId,
      move.pathSuffix,
    );
    if (future.logEndOffset < source.logStartOffset || source.logEndOffset < future.logStartOffset) {
      await future.close();
      await removeLogFiles(futurePath);
      future = await this.openFutureReplica(move, source);
      this.futureLogs.set(partitionDirectoryStateKey(move.topicId, move.partition), future);
    } else if (future.logEndOffset > source.logEndOffset) {
      await future.truncateTo(source.logEndOffset);
    }

    const sourceEndOffset = source.logEndOffset;
    let cursor = future.logEndOffset;
    while (cursor < sourceEndOffset) {
      const fetched = await source.fetch(cursor, this.options.maxBatchBytes, true, 0, sourceEndOffset);
      if (!fetched.records) {
        break;
      }
      await future.appendAsFollower(fetched.records, source.lastFetchedEpoch);
      if (future.logEndOffset <= cursor) {
        break;
      }
      cursor = future.logEndOffset;
    }

    const targetHighWatermark = source.highWatermark < future.logEndOffset
      ? source.highWatermark
      : future.logEndOffset;
    if (targetHighWatermark < future.highWatermark) {
      await future.resetHighWatermark(targetHighWatermark);
    } else if (targetHighWatermark > future.highWatermark) {
      await future.advanceHighWatermark(targetHighWatermark);
    }
    if (source.logStartOffset > future.logStartOffset && source.logStartOffset <= future.highWatermark) {
      await future.advanceLogStartOffset(source.logStartOffset);
    }
    if (source.localLogStartOffset > future.localLogStartOffset &&
      source.localLogStartOffset <= future.highWatermark) {
      await future.advanceLocalLogStartOffset(source.localLogStartOffset);
    }
    await source.synchronizeOngoingTransactionsTo(future);
    return future;
  }

    /** @internal */
  protected override replicaLogsMatch(source: KafkaPartitionLog, future: KafkaPartitionLog): boolean {
    return source.logEndOffset === future.logEndOffset &&
      source.logStartOffset === future.logStartOffset &&
      source.localLogStartOffset === future.localLogStartOffset &&
      source.highWatermark === future.highWatermark;
  }

    /** @internal */
  protected override async promoteDirectoryMove(
    key: string,
    move: KafkaPendingDirectoryMove,
    source: KafkaPartitionLog,
    future: KafkaPartitionLog,
  ): Promise<void> {
    if (this.pendingDirectoryMoves.get(key) !== move || this.topics.get(move.topic)?.[move.partition] !== source) {
      return;
    }
    const sourcePathSuffix = this.localDirectoryAssignments.get(key)?.pathSuffix ?? '';
    source.beginRedirect();
    let sourceCloseStarted = false;
    try {
      await source.waitForPendingOperations();
      future = await this.syncFutureReplica(move, source, future);
      if (!this.replicaLogsMatch(source, future)) {
        throw new KafkaProtocolError(`Kafka future replica ${move.topic}-${move.partition} is not caught up`);
      }
      sourceCloseStarted = true;
      await source.close().catch((cause: unknown) => {
        emitKafkaLog(this.options.onLog, {
          level: 'warn',
          component: 'storage',
          message: `Kafka source log for ${move.topic}-${move.partition} closed with an error`,
          cause,
        });
      });

      const currentPartitions = this.topics.get(move.topic);
      if (!currentPartitions) {
        throw new KafkaProtocolError(`Kafka topic ${move.topic} disappeared during a log directory move`);
      }
      const nextPartitions = [...currentPartitions];
      nextPartitions[move.partition] = future;
      this.topics.set(move.topic, nextPartitions);
      this.localDirectoryAssignments.set(key, {
        topicId: move.topicId,
        partition: move.partition,
        directoryId: move.destinationDirectoryId,
        pathSuffix: move.pathSuffix,
      });
      this.pendingDirectoryMoves.delete(key);
      this.futureLogs.delete(key);
      source.finishRedirect(future);
      this.notifyRecordsAppended();

      let stateCommitted = false;
      try {
        await this.persistDirectoryState();
        stateCommitted = true;
      } catch (cause) {
        emitKafkaLog(this.options.onLog, {
          level: 'warn',
          component: 'storage',
          message: `Kafka log directory assignment for ${move.topic}-${move.partition} could not be saved`,
          cause,
        });
      }
      if (stateCommitted) {
        const sourcePath = this.partitionPath(
          move.topic,
          move.partition,
          move.sourceDirectoryId,
          sourcePathSuffix,
        );
        await removeLogFiles(sourcePath).catch((cause: unknown) => {
          emitKafkaLog(this.options.onLog, {
            level: 'warn',
            component: 'storage',
            message: `Kafka old log files for ${move.topic}-${move.partition} could not be removed`,
            cause,
          });
        });
      }
    } catch (cause) {
      if (sourceCloseStarted) {
        const currentPartitions = this.topics.get(move.topic);
        if (currentPartitions && currentPartitions[move.partition] === source) {
          const nextPartitions = [...currentPartitions];
          nextPartitions[move.partition] = future;
          this.topics.set(move.topic, nextPartitions);
          this.localDirectoryAssignments.set(key, {
            topicId: move.topicId,
            partition: move.partition,
            directoryId: move.destinationDirectoryId,
            pathSuffix: move.pathSuffix,
          });
          this.pendingDirectoryMoves.delete(key);
          this.futureLogs.delete(key);
          source.finishRedirect(future);
          this.notifyRecordsAppended();
          await this.persistDirectoryState().catch(() => undefined);
        }
      } else {
        source.cancelRedirect();
      }
      throw cause;
    }
  }

    /** @internal */
  protected override async cancelDirectoryMove(key: string, move: KafkaPendingDirectoryMove): Promise<void> {
    const worker = this.directoryMoveWorkers.get(key);
    worker?.controller.abort();
    await worker?.task;
    if (this.pendingDirectoryMoves.get(key) !== move) {
      return;
    }
    const future = this.futureLogs.get(key);
    await future?.close();
    this.futureLogs.delete(key);
    this.pendingDirectoryMoves.delete(key);
    await this.persistDirectoryState();
    await this.removeOwnedMoveFiles(move);
    this.notifyRecordsAppended();
  }

    /** @internal */
  protected override directoryStatePath(): string {
    return join(this.options.logDirectory, directoryMoveStateFilename);
  }

    /** @internal */
  protected override async openLocalTopicPartitions(): Promise<void> {
    const topicNames = new Set([...this.topicPartitionMetadataHistory.topicNames(), ...this.topics.keys()]);
    for (const name of topicNames) {
      const topicMetadata = this.committedTopicMetadata(name);
      let current = this.topics.get(name) ?? [];
      if (!topicMetadata) {
        const previousTopicId = this.topicLogIds.get(name);
        if (previousTopicId) {
          this.clearUnavailablePartitionPaths(previousTopicId);
        }
        await Promise.all(current.map((partition) => partition?.close()));
        this.topics.delete(name);
        this.topicLogIds.delete(name);
        continue;
      }
      const topicId = topicMetadata.topicId;
      const records = new Map(this.committedPartitionRecordsForTopic(name, topicId)
        .map((record) => [record.partitionId, record] as const));
      let maximumPartitionId = -1;
      for (const partitionId of records.keys()) {
        if (partitionId > maximumPartitionId) {
          maximumPartitionId = partitionId;
        }
      }
      const partitionCount = maximumPartitionId + 1;
      if (partitionCount < 1) {
        throw new KafkaProtocolError(`Kafka metadata log contains topic ${name} without partitions`);
      }
      const pendingDeletion = [...this.pendingTopicDeletes.entries()]
        .find(([deletedTopicId, deletion]) => deletion.name === name && deletedTopicId !== topicId);
      if (pendingDeletion && pendingDeletion[1].offset > this.metadataLogHighWatermarkValue) {
        const staleLogs = (this.topics.get(name) ?? [])
          .filter((partition): partition is KafkaPartitionLog => partition !== undefined);
        await Promise.all(staleLogs.map((partition) => partition.close()));
        this.topics.delete(name);
        this.topicLogIds.delete(name);
        continue;
      }
      if (pendingDeletion) {
        await this.queueCommittedTopicDeleteCleanup(false);
      }

      if (this.topicLogIds.has(name) && this.topicLogIds.get(name) !== topicId) {
        const previousTopicId = this.topicLogIds.get(name);
        if (previousTopicId) {
          this.clearUnavailablePartitionPaths(previousTopicId);
        }
        const staleLogs = (this.topics.get(name) ?? [])
          .filter((partition): partition is KafkaPartitionLog => partition !== undefined);
        await Promise.all(staleLogs.map((partition) => partition.close()));
        this.topics.delete(name);
        this.topicLogIds.delete(name);
        current = [];
      }
      const partitions: (KafkaPartitionLog | undefined)[] = Array.from(
        { length: partitionCount },
        (_, index) => current[index],
      );
      const runtimeConfig = this.topicLogRuntimeConfig(name, topicMetadata.configs);
      const topicDirectories = new Map<string, Promise<void>>();
      const opened: KafkaPartitionLog[] = [];
      const noLongerLocal: KafkaPartitionLog[] = [];
      const reconcilePartition = async (partition: number): Promise<void> => {
        const record = records.get(partition);
        if (!record) {
          this.unavailablePartitionPaths.delete(partitionDirectoryStateKey(topicId, partition));
          const existing = partitions[partition];
          if (existing) {
            noLongerLocal.push(existing);
            partitions[partition] = undefined;
          }
          return;
        }
        const directoryKey = partitionDirectoryStateKey(record.topicId, partition);
        const directoryAssignment = this.localDirectoryAssignments.get(directoryKey);
        const directoryId = directoryAssignment?.directoryId ??
          this.configuredDirectoryForPartition(record, partition);
        if (directoryId === undefined ||
          !this.storageDirectories.some((directory) => directory.directoryId === directoryId)) {
          this.unavailablePartitionPaths.delete(directoryKey);
          const existing = partitions[partition];
          if (existing) {
            noLongerLocal.push(existing);
            partitions[partition] = undefined;
          }
          return;
        }
        const existing = partitions[partition];
        if (existing) {
          await existing.updateRuntimeConfig(runtimeConfig);
          return;
        }
        const path = this.partitionPath(name, partition, directoryId, directoryAssignment?.pathSuffix ?? '');
        if (this.unavailablePartitionPaths.get(directoryKey) === path) {
          partitions[partition] = undefined;
          return;
        }
        let log: KafkaPartitionLog;
        try {
          const directory = dirname(path);
          let ready = topicDirectories.get(directory);
          if (!ready) {
            ready = ensureTopicDirectoryId(directory, topicId);
            topicDirectories.set(directory, ready);
          }
          await ready;
          log = await KafkaPartitionLog.open({
            path,
            topic: name,
            partition,
            maxBatchBytes: this.options.maxBatchBytes,
            ...(this.options.producerIdExpirationMs === undefined ? {} : {
              producerIdExpirationMs: this.options.producerIdExpirationMs,
            }),
            ...runtimeConfig,
            singleReplica: record.replicas.length === 1,
            replicaHighWatermarkCheckpointIntervalMs: this.options.replicaHighWatermarkCheckpointIntervalMs ??
              defaultReplicaHighWatermarkCheckpointIntervalMs,
            appendBatchWindowMs: this.options.logAppendSyncIntervalMs ?? 1,
          }, (files, appendWindowElapsed) => this.appendSyncCoordinator.sync(files, appendWindowElapsed));
        } catch (cause) {
          this.unavailablePartitionPaths.set(directoryKey, path);
          partitions[partition] = undefined;
          emitKafkaLog(this.options.onLog, {
            level: 'warn',
            component: 'storage',
            message: `Kafka partition log ${name}-${partition} could not be opened; the partition will remain unavailable`,
            cause,
          });
          return;
        }
        this.unavailablePartitionPaths.delete(directoryKey);
        partitions[partition] = log;
        opened.push(log);
      };
      try {
        let nextPartition = 0;
        let hasFailure = false;
        let firstFailure: unknown;
        const recoverNextPartition = async (): Promise<void> => {
          while (!hasFailure) {
            const partition = nextPartition;
            nextPartition += 1;
            if (partition >= partitionCount) {
              return;
            }
            try {
              await reconcilePartition(partition);
            } catch (cause) {
              if (!hasFailure) {
                hasFailure = true;
                firstFailure = cause;
              }
            }
          }
        };
        const recoveryWorkers = Array.from(
          { length: Math.min(partitionCount, maxConcurrentPartitionLogRecoveries) },
          () => recoverNextPartition(),
        );
        await Promise.all(recoveryWorkers);
        if (hasFailure) {
          throw firstFailure;
        }
      } catch (cause) {
        await Promise.all(opened.map((partition) => partition.close()));
        throw cause;
      }
      this.topics.set(name, partitions);
      this.topicLogIds.set(name, topicId);
      await Promise.all(noLongerLocal.map((partition) => partition.close()));
      await Promise.all(current.slice(partitionCount).map((partition) => partition?.close()));
    }
  }

    /** @internal */
  protected override clearUnavailablePartitionPaths(topicId: string): void {
    const prefix = `${topicId}\u0000`;
    for (const key of this.unavailablePartitionPaths.keys()) {
      if (key.startsWith(prefix)) {
        this.unavailablePartitionPaths.delete(key);
      }
    }
  }
}
