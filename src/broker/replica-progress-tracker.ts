import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaAlterPartitionBrokerState } from '../raft/alter-partition-protocol.js';

type InSyncReplicaChange = (
  topic: string,
  topicId: string,
  partition: number,
  metadata: KafkaTopicPartitionMetadata,
  newIsr: readonly number[],
  newIsrWithEpochs: readonly KafkaAlterPartitionBrokerState[],
  logManager: KafkaLogManager,
) => Promise<void>;

type RefreshInSyncReplicas = (
  topic: string,
  partition: number,
  metadata: KafkaTopicPartitionMetadata,
  partitionLog: KafkaPartitionLog,
  logManager: KafkaLogManager,
) => Promise<void>;

type LogStartOffsetLowWatermark = (
  topic: string,
  partition: number,
  metadata: KafkaTopicPartitionMetadata,
  partitionLog: KafkaPartitionLog,
  logManager: KafkaLogManager,
) => bigint;

const MAX_CONCURRENT_IN_SYNC_REPLICA_REFRESHES = 32;

function refreshCompletion() {
  let resolve!: () => void;
  let reject!: (cause: unknown) => void;
  const promise = new Promise<void>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

interface PendingInSyncReplicaRefresh {
  readonly key: string;
  topic: string;
  partition: number;
  metadata: KafkaTopicPartitionMetadata;
  partitionLog: KafkaPartitionLog;
  logManager: KafkaLogManager;
  queued: boolean;
  running: boolean;
  current: ReturnType<typeof refreshCompletion>;
  next: ReturnType<typeof refreshCompletion> | undefined;
}

export interface KafkaReplicaProgressTrackerOptions {
  readonly nodeId: number;
  readonly getBrokerEpoch?: () => bigint | undefined;
  readonly minInSyncReplicas: number;
  readonly replicaLagTimeMaxMs: number;
  readonly isClosing: () => boolean;
  readonly reportRefreshError: (cause: unknown) => void;
  readonly logStartOffsetLowWatermark: LogStartOffsetLowWatermark;
  readonly refreshInSyncReplicas: RefreshInSyncReplicas;
  readonly submitInSyncReplicaChange: InSyncReplicaChange;
}

function mapForPartition<T>(map: Map<string, Map<number, T>>, key: string): Map<number, T> {
  const existing = map.get(key);
  if (existing) {
    return existing;
  }
  const created = new Map<number, T>();
  map.set(key, created);
  return created;
}

export class KafkaReplicaProgressTracker {
  readonly replicaFetchOffsets = new Map<string, Map<number, bigint>>();
  readonly replicaLogStartOffsets = new Map<string, Map<number, bigint>>();
  readonly replicaFetchContactTimes = new Map<string, Map<number, number>>();
  readonly replicaFetchLeaderEndOffsets = new Map<string, Map<number, bigint>>();
  readonly replicaFetchBrokerEpochs = new Map<string, Map<number, bigint>>();
  readonly replicaLastCaughtUpTimes = new Map<string, Map<number, number>>();
  readonly partitionLeaderEpochs = new Map<string, number>();
  readonly partitionFirstSeenAt = new Map<string, number>();
  readonly partitionIsrUpdateTasks = new Map<string, Promise<void>>();

  private replicaIsrRefreshTimer: ReturnType<typeof setInterval> | undefined;
  private replicaIsrRefreshTask: Promise<void> | undefined;
  private readonly pendingInSyncReplicaRefreshes = new Map<string, PendingInSyncReplicaRefresh>();
  private readonly inSyncReplicaRefreshQueue: string[] = [];
  private activeInSyncReplicaRefreshes = 0;

  constructor(private readonly options: KafkaReplicaProgressTrackerOptions) {}

  get refreshTask(): Promise<void> | undefined {
    return this.replicaIsrRefreshTask;
  }

  start(logManager: KafkaLogManager): void {
    if (this.options.isClosing() || this.replicaIsrRefreshTimer) {
      return;
    }
    const refresh = (): void => {
      if (this.options.isClosing() || this.replicaIsrRefreshTask) {
        return;
      }
      const task = this.refreshAllInSyncReplicas(logManager)
        .catch(this.options.reportRefreshError)
        .finally(() => {
          if (this.replicaIsrRefreshTask === task) {
            this.replicaIsrRefreshTask = undefined;
          }
        });
      this.replicaIsrRefreshTask = task;
    };
    refresh();
    const intervalMs = Math.max(1, Math.min(0x7fff_ffff, Math.floor(this.options.replicaLagTimeMaxMs / 2)));
    this.replicaIsrRefreshTimer = setInterval(refresh, intervalMs);
  }

  async stop(): Promise<void> {
    if (this.replicaIsrRefreshTimer) {
      clearInterval(this.replicaIsrRefreshTimer);
      this.replicaIsrRefreshTimer = undefined;
    }
    await this.replicaIsrRefreshTask;
    await Promise.allSettled([...this.pendingInSyncReplicaRefreshes.values()].map(({ current, next }) => (next ?? current).promise));
  }

  logStartOffsetLowWatermark(
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): bigint {
    const key = this.partitionKey(topic, partition, logManager);
    const replicaOffsets = this.replicaLogStartOffsets.get(key);
    const offsets = metadata.isr.map((replicaId) => replicaId === this.options.nodeId
      ? partitionLog.logStartOffset
      : replicaOffsets?.get(replicaId) ?? 0n);
    return offsets.reduce((minimum, offset) => offset < minimum ? offset : minimum,
      partitionLog.logStartOffset);
  }

  partitionKey(topic: string, partition: number, logManager: KafkaLogManager): string {
    return `${logManager.getTopicId(topic) ?? topic}\u0000${partition}`;
  }

  canServePreferredReadReplica(
    topic: string,
    partition: number,
    replicaId: number,
    fetchOffset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    logManager: KafkaLogManager,
  ): boolean {
    if (metadata.leaderId !== this.options.nodeId || replicaId === metadata.leaderId ||
      !metadata.isr.includes(replicaId)) {
      return false;
    }
    const key = this.partitionKey(topic, partition, logManager);
    const startOffset = this.replicaLogStartOffsets.get(key)?.get(replicaId);
    const endOffset = this.replicaFetchOffsets.get(key)?.get(replicaId);
    const lastContactAt = this.replicaFetchContactTimes.get(key)?.get(replicaId);
    const registration = logManager.getBrokerRegistration(replicaId);
    return this.partitionLeaderEpochs.get(key) === metadata.leaderEpoch &&
      registration !== undefined && !registration.fenced && !registration.inControlledShutdown &&
      this.replicaFetchEpochMatches(replicaId, key, logManager) &&
      lastContactAt !== undefined && Date.now() - lastContactAt <= this.options.replicaLagTimeMaxMs &&
      startOffset !== undefined && endOffset !== undefined && startOffset <= fetchOffset && fetchOffset <= endOffset;
  }

  async waitForLogStartOffset(
    topic: string,
    partition: number,
    offset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
    deadline: number,
    signal: AbortSignal,
  ): Promise<boolean> {
    const currentMetadata = (): KafkaTopicPartitionMetadata =>
      logManager.getTopicPartitionMetadataForPartition(topic, partition) ?? metadata;
    while (this.options.logStartOffsetLowWatermark(
      topic, partition, currentMetadata(), partitionLog, logManager,
    ) < offset) {
      if (signal.aborted) {
        return false;
      }
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        return false;
      }
      const generation = logManager.dataGeneration;
      if (this.options.logStartOffsetLowWatermark(
        topic, partition, currentMetadata(), partitionLog, logManager,
      ) >= offset) {
        return true;
      }
      await logManager.waitForDataAfter(generation, remainingMs, signal);
    }
    return true;
  }

  async refreshAllInSyncReplicas(logManager: KafkaLogManager): Promise<void> {
    const refreshes: Promise<void>[] = [];
    for (const topic of logManager.listTopics()) {
      const topicLogs = logManager.getTopic(topic.name) ?? [];
      const topicMetadata = logManager.getTopicPartitionMetadata(topic.name);
      for (let partition = 0; partition < topicLogs.length; partition += 1) {
        const log = topicLogs[partition];
        const metadata = topicMetadata[partition];
        if (log && metadata?.leaderId === this.options.nodeId) {
          refreshes.push(this.options.refreshInSyncReplicas(topic.name, partition, metadata, log, logManager));
        }
      }
    }
    await Promise.allSettled(refreshes);
  }

  async recordFollowerFetch(
    topic: string,
    partition: number,
    replicaId: number,
    replicaEpoch: bigint,
    fetchOffset: bigint,
    logStartOffset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): Promise<void> {
    if (replicaId === this.options.nodeId || !metadata.replicas.includes(replicaId)) {
      return;
    }
    const key = this.partitionKey(topic, partition, logManager);
    const fetchedAt = Date.now();
    const leaderEndOffset = partitionLog.logEndOffset;
    this.resetForLeaderEpoch(key, metadata.leaderEpoch, metadata.isr, fetchedAt);
    mapForPartition(this.replicaFetchBrokerEpochs, key).set(replicaId, replicaEpoch);
    if (!this.isReplicaFetchEpochCurrent(replicaId, replicaEpoch, logManager)) {
      this.discardStaleReplicaFetch(topic, partition, replicaId, key, metadata, partitionLog, logManager);
      return;
    }
    const previousFetchAt = this.replicaFetchContactTimes.get(key)?.get(replicaId) ?? 0;
    const previousLeaderEndOffset = this.replicaFetchLeaderEndOffsets.get(key)?.get(replicaId);
    const caughtUpTimes = this.replicaLastCaughtUpTimes.get(key) ?? new Map<number, number>();
    const previousCaughtUpAt = caughtUpTimes.get(replicaId) ?? 0;
    let caughtUpAt = previousCaughtUpAt;
    if (fetchOffset >= leaderEndOffset) {
      caughtUpAt = Math.max(previousCaughtUpAt, fetchedAt);
    } else if (previousLeaderEndOffset !== undefined && fetchOffset >= previousLeaderEndOffset) {
      caughtUpAt = Math.max(previousCaughtUpAt, previousFetchAt);
    }
    const replicaOffsets = mapForPartition(this.replicaFetchOffsets, key);
    replicaOffsets.set(replicaId, fetchOffset > leaderEndOffset ? leaderEndOffset : fetchOffset);
    caughtUpTimes.set(replicaId, caughtUpAt);
    this.replicaLastCaughtUpTimes.set(key, caughtUpTimes);
    const previousLeaderEndOffsets = mapForPartition(this.replicaFetchLeaderEndOffsets, key);
    previousLeaderEndOffsets.set(replicaId, leaderEndOffset);
    if (logStartOffset >= 0n && logStartOffset <= fetchOffset) {
      const replicaStartOffsets = mapForPartition(this.replicaLogStartOffsets, key);
      const previousLogStartOffset = replicaStartOffsets.get(replicaId);
      if (previousLogStartOffset === undefined || logStartOffset > previousLogStartOffset) {
        replicaStartOffsets.set(replicaId, logStartOffset);
        logManager.notifyRecordsAppended();
      }
    }
    const replicaContactTimes = mapForPartition(this.replicaFetchContactTimes, key);
    replicaContactTimes.set(replicaId, fetchedAt);
    await this.advanceFollowerHighWatermark(topic, key, metadata, partitionLog, logManager, replicaOffsets);
    void this.refreshInSyncReplicas(topic, partition, metadata, partitionLog, logManager).catch(() => undefined);
  }

  private async advanceFollowerHighWatermark(
    topic: string,
    key: string,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
    replicaOffsets: Map<number, bigint>,
  ): Promise<void> {
    if (partitionLog.logEndOffset <= partitionLog.highWatermark) {
      return;
    }
    const offsets = metadata.isr.map((brokerId) => brokerId === this.options.nodeId
      ? partitionLog.logEndOffset
      : replicaOffsets.get(brokerId) ?? 0n);
    const now = Date.now();
    for (const candidateReplicaId of metadata.replicas) {
      if (metadata.isr.includes(candidateReplicaId) ||
        !this.canReplicaRejoinIsr(candidateReplicaId, key, metadata, partitionLog, logManager, now)) {
        continue;
      }
      const candidateFetchOffset = replicaOffsets.get(candidateReplicaId);
      if (candidateFetchOffset !== undefined) {
        offsets.push(candidateFetchOffset);
      }
    }
    const highWatermark = offsets.reduce((minimum, offset) => offset < minimum ? offset : minimum);
    if (highWatermark <= partitionLog.highWatermark) {
      return;
    }
    const configuredMinimumIsr = Number(logManager.getTopicConfigValues(topic)
      .get('min.insync.replicas') ?? this.options.minInSyncReplicas);
    const minimumIsr = Math.min(configuredMinimumIsr, metadata.replicas.length);
    if (metadata.isr.length >= minimumIsr) {
      await partitionLog.advanceHighWatermark(highWatermark);
      logManager.notifyRecordsAppended();
    }
  }

  private isReplicaFetchEpochCurrent(
    replicaId: number,
    replicaEpoch: bigint,
    logManager: KafkaLogManager,
  ): boolean {
    return replicaEpoch === -1n || logManager.getBrokerRegistration(replicaId)?.brokerEpoch === replicaEpoch;
  }

  private discardStaleReplicaFetch(
    topic: string,
    partition: number,
    replicaId: number,
    key: string,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): void {
    this.replicaFetchOffsets.get(key)?.delete(replicaId);
    this.replicaLogStartOffsets.get(key)?.delete(replicaId);
    this.replicaFetchContactTimes.get(key)?.delete(replicaId);
    this.replicaFetchLeaderEndOffsets.get(key)?.delete(replicaId);
    this.replicaLastCaughtUpTimes.get(key)?.delete(replicaId);
    void this.refreshInSyncReplicas(topic, partition, metadata, partitionLog, logManager).catch(() => undefined);
  }

  async refreshInSyncReplicas(
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): Promise<void> {
    if (metadata.leaderId !== this.options.nodeId || this.options.isClosing()) {
      return;
    }
    const key = this.partitionKey(topic, partition, logManager);
    let pending = this.pendingInSyncReplicaRefreshes.get(key);
    if (!pending) {
      pending = {
        key,
        topic,
        partition,
        metadata,
        partitionLog,
        logManager,
        queued: false,
        running: false,
        current: refreshCompletion(),
        next: undefined,
      };
      this.pendingInSyncReplicaRefreshes.set(key, pending);
    }
    pending.topic = topic;
    pending.partition = partition;
    pending.metadata = metadata;
    pending.partitionLog = partitionLog;
    pending.logManager = logManager;
    if (pending.running) {
      // Later follower fetches must not extend the wait for an earlier Produce request.
      pending.next ??= refreshCompletion();
      return pending.next.promise;
    }
    if (!pending.queued) {
      pending.queued = true;
      this.inSyncReplicaRefreshQueue.push(key);
    }
    this.startQueuedInSyncReplicaRefreshes();
    return pending.current.promise;
  }

  private async refreshInSyncReplicasNow(
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): Promise<void> {
    metadata = logManager.getTopicPartitionMetadataForPartition(topic, partition) ?? metadata;
    if (metadata.leaderId !== this.options.nodeId) {
      return;
    }
    const key = this.partitionKey(topic, partition, logManager);
    const topicId = logManager.getTopicId(topic);
    if (!topicId) {
      return;
    }
    const recovering = logManager.getPartitionRecord(topicId, partition)?.leaderRecoveryState === 1;
    const now = Date.now();
    this.resetForLeaderEpoch(key, metadata.leaderEpoch, metadata.isr, now);
    const currentTask = this.partitionIsrUpdateTasks.get(key);
    if (currentTask) {
      await currentTask;
      return;
    }
    const firstSeenAt = this.partitionFirstSeenAt.get(key) ?? now;
    this.partitionFirstSeenAt.set(key, firstSeenAt);
    const newIsr = recovering
      ? [this.options.nodeId]
      : this.desiredInSyncReplicas(key, metadata, partitionLog, logManager, now, firstSeenAt);
    if (newIsr.length === 0 ||
      !recovering && newIsr.length === metadata.isr.length &&
      newIsr.every((replicaId) => metadata.isr.includes(replicaId))) {
      return;
    }
    const newIsrWithEpochs = newIsr.map((replicaId) => {
      const registration = logManager.getBrokerRegistration(replicaId);
      const fetchedEpoch = this.replicaFetchBrokerEpochs.get(key)?.get(replicaId);
      return {
        brokerId: replicaId,
        brokerEpoch: replicaId === this.options.nodeId
          ? this.localBrokerEpoch(logManager)
          : fetchedEpoch ?? registration?.brokerEpoch ?? -1n,
      };
    });
    const task = this.options.submitInSyncReplicaChange(
      topic, topicId, partition, metadata, newIsr, newIsrWithEpochs, logManager,
    ).catch(() => undefined);
    this.partitionIsrUpdateTasks.set(key, task);
    try {
      await task;
    } finally {
      if (this.partitionIsrUpdateTasks.get(key) === task) {
        this.partitionIsrUpdateTasks.delete(key);
      }
    }
  }

  private localBrokerEpoch(logManager: KafkaLogManager): bigint {
    if (this.options.getBrokerEpoch) {
      return this.options.getBrokerEpoch() ?? -1n;
    }
    return logManager.getBrokerRegistration(this.options.nodeId)?.brokerEpoch ?? -1n;
  }

  private desiredInSyncReplicas(
    key: string,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
    now: number,
    firstSeenAt: number,
  ): number[] {
    const offsets = this.replicaFetchOffsets.get(key);
    const caughtUpTimes = this.replicaLastCaughtUpTimes.get(key);
    const desired = new Set<number>([this.options.nodeId]);
    for (const replicaId of metadata.isr) {
      if (replicaId === this.options.nodeId) {
        continue;
      }
      const fetchOffset = offsets?.get(replicaId);
      const currentlyCaughtUp = fetchOffset !== undefined && fetchOffset >= partitionLog.logEndOffset;
      const lastCaughtUpAt = caughtUpTimes?.get(replicaId) ?? firstSeenAt;
      if (!this.replicaFetchEpochMatches(replicaId, key, logManager)) {
        continue;
      }
      if (currentlyCaughtUp || now - lastCaughtUpAt <= this.options.replicaLagTimeMaxMs) {
        desired.add(replicaId);
      }
    }
    for (const replicaId of metadata.replicas) {
      if (desired.has(replicaId)) {
        continue;
      }
      const fetchOffset = offsets?.get(replicaId);
      if (fetchOffset !== undefined && fetchOffset >= partitionLog.highWatermark &&
        this.canReplicaRejoinIsr(replicaId, key, metadata, partitionLog, logManager, now)) {
        desired.add(replicaId);
      }
    }
    return metadata.replicas.filter((replicaId) => desired.has(replicaId));
  }

  private startQueuedInSyncReplicaRefreshes(): void {
    while (this.activeInSyncReplicaRefreshes < MAX_CONCURRENT_IN_SYNC_REPLICA_REFRESHES &&
      this.inSyncReplicaRefreshQueue.length > 0) {
      const key = this.inSyncReplicaRefreshQueue.shift();
      if (!key) {
        continue;
      }
      const pending = this.pendingInSyncReplicaRefreshes.get(key);
      if (!pending || !pending.queued || pending.running) {
        continue;
      }
      pending.queued = false;
      pending.running = true;
      this.activeInSyncReplicaRefreshes += 1;
      void this.refreshInSyncReplicasNow(
        pending.topic,
        pending.partition,
        pending.metadata,
        pending.partitionLog,
        pending.logManager,
      ).then(
        () => this.finishInSyncReplicaRefresh(pending),
        (cause: unknown) => {
          let reportedCause = cause;
          try {
            this.options.reportRefreshError(cause);
          } catch (reportingCause: unknown) {
            reportedCause = reportingCause;
          }
          this.finishInSyncReplicaRefresh(pending, reportedCause);
        },
      );
    }
  }

  private finishInSyncReplicaRefresh(pending: PendingInSyncReplicaRefresh, cause?: unknown): void {
    pending.running = false;
    this.activeInSyncReplicaRefreshes -= 1;
    const { current, next } = pending;
    if (next && !this.options.isClosing()) {
      pending.current = next;
      pending.next = undefined;
      pending.queued = true;
      this.inSyncReplicaRefreshQueue.push(pending.key);
    } else {
      this.pendingInSyncReplicaRefreshes.delete(pending.key);
      if (cause === undefined) {
        next?.resolve();
      } else {
        next?.reject(cause);
      }
    }
    if (cause === undefined) {
      current.resolve();
    } else {
      current.reject(cause);
    }
    this.startQueuedInSyncReplicaRefreshes();
  }

  private resetForLeaderEpoch(
    key: string,
    leaderEpoch: number,
    isr: readonly number[],
    now: number,
  ): void {
    if (this.partitionLeaderEpochs.get(key) === leaderEpoch) {
      return;
    }
    this.partitionLeaderEpochs.set(key, leaderEpoch);
    this.partitionFirstSeenAt.set(key, now);
    this.replicaFetchOffsets.delete(key);
    this.replicaFetchBrokerEpochs.delete(key);
    this.replicaFetchContactTimes.delete(key);
    this.replicaFetchLeaderEndOffsets.delete(key);
    const caughtUpTimes = new Map<number, number>();
    for (const replicaId of isr) {
      if (replicaId !== this.options.nodeId) {
        caughtUpTimes.set(replicaId, now);
      }
    }
    this.replicaLastCaughtUpTimes.set(key, caughtUpTimes);
  }

  private canReplicaRejoinIsr(
    replicaId: number,
    key: string,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
    now: number,
  ): boolean {
    if (metadata.isr.includes(replicaId) || metadata.removingReplicas?.includes(replicaId)) {
      return false;
    }
    const registration = logManager.getBrokerRegistration(replicaId);
    if (!registration || registration.fenced || registration.inControlledShutdown) {
      return false;
    }
    if (!this.replicaFetchEpochMatches(replicaId, key, logManager)) {
      return false;
    }
    const fetchOffset = this.replicaFetchOffsets.get(key)?.get(replicaId);
    const lastContactAt = this.replicaFetchContactTimes.get(key)?.get(replicaId);
    if (fetchOffset === undefined || fetchOffset < partitionLog.highWatermark || lastContactAt === undefined ||
      now - lastContactAt > this.options.replicaLagTimeMaxMs) {
      return false;
    }
    const currentLeaderEpochStartOffset = metadata.leaderEpoch > 0
      ? partitionLog.endOffsetForLeaderEpoch(metadata.leaderEpoch - 1, metadata.leaderEpoch)?.endOffset
      : undefined;
    return fetchOffset >= (currentLeaderEpochStartOffset ?? partitionLog.logStartOffset);
  }

  private replicaFetchEpochMatches(
    replicaId: number,
    key: string,
    logManager: KafkaLogManager,
  ): boolean {
    const fetchedEpoch = this.replicaFetchBrokerEpochs.get(key)?.get(replicaId);
    return fetchedEpoch === undefined || fetchedEpoch === -1n ||
      logManager.getBrokerRegistration(replicaId)?.brokerEpoch === fetchedEpoch;
  }
}
