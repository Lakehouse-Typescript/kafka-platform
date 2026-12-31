import { debuglog } from 'node:util';
import { KafkaConnection } from '../network/kafka-connection.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import { authenticateKafkaConnection, type KafkaSASLOptions } from '../client/sasl.js';
import {
  apiVersionsKey,
  decodeApiVersionsBody,
  negotiateApiVersion,
  type KafkaApiVersion,
} from '../protocol/api-versions.js';
import {
  fetchApiKey,
  fetchApiMaxVersion,
  fetchApiMinVersion,
  decodeFetchResponse,
  encodeFetchRequest,
} from '../protocol/fetch.js';
import { requestHeaderVersionForApi, responseHeaderVersionForApi } from '../protocol/frame.js';
import { kafkaStorageError, notLeaderOrFollower, unknownTopicId } from '../protocol/error-codes.js';
import { saslAuthenticateApiKey, saslHandshakeApiKey } from '../protocol/sasl.js';
import { emitKafkaLog, type KafkaLogHandler } from '../observability.js';
import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import {
  defaultNumReplicaFetchers,
  defaultReplicaFetchBackoffMs,
  defaultReplicaFetchMaxBytes,
  defaultReplicaFetchMinBytes,
  defaultReplicaFetchResponseMaxBytes,
  defaultReplicaFetchWaitMaxMs,
  defaultReplicaSocketTimeoutMs,
} from './server-api-constants.js';

export interface KafkaReplicaBroker {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
}

export interface KafkaReplicaManagerOptions {
  readonly nodeId: number;
  readonly getBrokerEpoch?: () => bigint | undefined;
  readonly brokers: readonly KafkaReplicaBroker[];
  readonly logManager: KafkaLogManager;
  readonly numReplicaFetchers?: number;
  readonly replicaFetchMaxBytes?: number;
  readonly replicaFetchResponseMaxBytes?: number;
  readonly replicaFetchMinBytes?: number;
  readonly replicaFetchWaitMaxMs?: number;
  readonly replicaFetchBackoffMs?: number;
  readonly replicaSocketTimeoutMs?: number;
  readonly onLog?: KafkaLogHandler;
  readonly tls?: KafkaTLSOptions;
  readonly sasl?: KafkaSASLOptions;
}

interface ReplicaPartitionTarget {
  readonly key: string;
  readonly topic: string;
  readonly partition: number;
  readonly leaderId: number;
}

interface ReplicaWorker {
  readonly key: string;
  readonly leaderId: number;
  readonly topic?: string;
  readonly partition?: number;
  readonly controller: AbortController;
  partitions?: Map<string, ReplicaPartitionTarget>;
  task: Promise<void>;
  connection: KafkaConnection | undefined;
  fetchApiVersion: number | undefined;
  failureReported: boolean;
  partitionFailuresReported: Set<string>;
  partitionFailureSince?: Map<string, number>;
  nextFetchStart: number;
}

interface ReplicaFetchCandidate {
  readonly target: ReplicaPartitionTarget;
  readonly metadata: KafkaTopicPartitionMetadata;
  readonly log: KafkaPartitionLog;
  readonly topicId: string | undefined;
  readonly topicKey: string;
}

interface EligibleReplicaTarget {
  readonly target: ReplicaPartitionTarget;
  readonly metadata: KafkaTopicPartitionMetadata;
  readonly log: KafkaPartitionLog;
}

interface ReplicaFetchBatch {
  readonly topics: Map<string, ReplicaFetchTopic>;
  readonly candidates: ReplicaFetchCandidate[];
}

interface ReplicaFetchTopic {
  readonly name: string | null;
  readonly topicId?: string;
  readonly partitions: Array<{
    readonly partitionIndex: number;
    readonly currentLeaderEpoch: number;
    readonly fetchOffset: bigint;
    readonly lastFetchedEpoch: number;
    readonly logStartOffset: bigint;
    readonly maxBytes: number;
  }>;
}

const reconcileIntervalMs = 200;
const maxFetchPartitionsPerRequest = 1_000;
const replicaMetadataGracePeriodMs = 10_000;
const replicaDebug = debuglog('kafka:replica');

class KafkaReplicaFetchError extends Error {
  constructor(readonly errorCode: number) {
    super(`Kafka replica Fetch failed with error code ${errorCode}`);
  }
}
const interBrokerSaslApiVersions: readonly KafkaApiVersion[] = [
  { apiKey: saslHandshakeApiKey, minVersion: 0, maxVersion: 1 },
  { apiKey: saslAuthenticateApiKey, minVersion: 0, maxVersion: 2 },
];

export class KafkaReplicaManager {
  private readonly brokersById: ReadonlyMap<number, KafkaReplicaBroker>;
  private readonly workers = new Map<string, ReplicaWorker>();
  private closing = false;
  private inControlledShutdown = false;
  private runTask: Promise<void> | undefined;

  constructor(private readonly options: KafkaReplicaManagerOptions) {
    this.brokersById = new Map(options.brokers.map((broker) => [broker.nodeId, broker]));
  }

  private get replicaFetcherCount(): number {
    return this.options.numReplicaFetchers ?? defaultNumReplicaFetchers;
  }

  private get replicaFetchMaxBytes(): number {
    return this.options.replicaFetchMaxBytes ?? defaultReplicaFetchMaxBytes;
  }

  private get replicaFetchResponseMaxBytes(): number {
    return this.options.replicaFetchResponseMaxBytes ?? defaultReplicaFetchResponseMaxBytes;
  }

  private get replicaFetchMinBytes(): number {
    return this.options.replicaFetchMinBytes ?? defaultReplicaFetchMinBytes;
  }

  private get replicaFetchWaitMaxMs(): number {
    return this.options.replicaFetchWaitMaxMs ?? defaultReplicaFetchWaitMaxMs;
  }

  private get replicaFetchBackoffMs(): number {
    return this.options.replicaFetchBackoffMs ?? defaultReplicaFetchBackoffMs;
  }

  private get replicaSocketTimeoutMs(): number {
    return this.options.replicaSocketTimeoutMs ?? defaultReplicaSocketTimeoutMs;
  }

  start(): void {
    if (this.runTask || this.closing) {
      return;
    }
    this.runTask = this.run();
  }

  beginControlledShutdown(): void {
    this.inControlledShutdown = true;
    this.reconcileWorkers();
  }

  async close(): Promise<void> {
    if (this.closing) {
      await this.runTask;
      await Promise.all([...this.workers.values()].map((worker) => worker.task));
      return;
    }
    this.closing = true;
    const workers = [...this.workers.values()];
    for (const worker of workers) {
      worker.controller.abort();
      worker.connection?.close();
    }
    await this.runTask;
    await Promise.all(workers.map((worker) => worker.task));
    this.workers.clear();
  }

  private async run(): Promise<void> {
    while (!this.closing) {
      this.reconcileWorkers();
      await delay(reconcileIntervalMs);
    }
  }

  private reconcileWorkers(): void {
    const partitionsByLeader = new Map<number, Map<string, ReplicaPartitionTarget>>();
    for (const topic of this.options.logManager.listTopics()) {
      const metadata = this.options.logManager.getTopicPartitionMetadata(topic.name);
      for (let partition = 0; partition < topic.partitions.length; partition += 1) {
        const localLog = topic.partitions[partition];
        const partitionMetadata = metadata[partition];
        if (!localLog || !partitionMetadata || partitionMetadata.leaderId < 0 ||
          (this.inControlledShutdown && !partitionMetadata.isr.includes(this.options.nodeId)) ||
          partitionMetadata.leaderId === this.options.nodeId ||
          !partitionMetadata.replicas.includes(this.options.nodeId) ||
          !this.brokersById.has(partitionMetadata.leaderId)) {
          continue;
        }
        const key = `${topic.name}\u0000${partition}`;
        const partitions = partitionsByLeader.get(partitionMetadata.leaderId) ?? new Map<string, ReplicaPartitionTarget>();
        partitions.set(key, { key, topic: topic.name, partition, leaderId: partitionMetadata.leaderId });
        partitionsByLeader.set(partitionMetadata.leaderId, partitions);
      }
    }

    const desired = new Map<string, {
      readonly leaderId: number;
      readonly partitions: Map<string, ReplicaPartitionTarget>;
    }>();
    for (const [leaderId, partitions] of partitionsByLeader) {
      const fetcherCount = Math.min(this.replicaFetcherCount, partitions.size);
      const assignments = Array.from({ length: fetcherCount }, () => new Map<string, ReplicaPartitionTarget>());
      const targets = [...partitions.values()].sort((left, right) => {
        if (left.topic !== right.topic) {
          return left.topic < right.topic ? -1 : 1;
        }
        return left.partition - right.partition;
      });
      for (let index = 0; index < targets.length; index += 1) {
        const target = targets[index];
        const assignment = assignments[index % fetcherCount];
        if (target && assignment) {
          assignment.set(target.key, target);
        }
      }
      for (let fetcher = 0; fetcher < fetcherCount; fetcher += 1) {
        const assignment = assignments[fetcher];
        if (assignment) {
          desired.set(leaderId + ':' + fetcher, { leaderId, partitions: assignment });
        }
      }
    }

    for (const [key, worker] of this.workers) {
      const assignment = desired.get(key);
      if (assignment) {
        worker.partitions?.clear();
        if (worker.partitions) {
          for (const [partitionKey, target] of assignment.partitions) {
            worker.partitions.set(partitionKey, target);
          }
        }
        pruneReplicaFailures(worker, assignment.partitions);
        desired.delete(key);
        continue;
      }
      worker.controller.abort();
      worker.connection?.close();
      this.workers.delete(key);
    }

    for (const [key, assignment] of desired) {
      const { leaderId, partitions } = assignment;
      const worker: ReplicaWorker = {
        key,
        leaderId,
        controller: new AbortController(),
        partitions,
        task: Promise.resolve(),
        connection: undefined,
        fetchApiVersion: undefined,
        failureReported: false,
        partitionFailuresReported: new Set(),
        nextFetchStart: 0,
      };
      worker.task = this.runWorker(worker).finally(() => {
        if (this.workers.get(worker.key) === worker) {
          this.workers.delete(worker.key);
        }
      });
      this.workers.set(key, worker);
    }
  }

  private runWorker(worker: ReplicaWorker): Promise<void> {
    if (worker.partitions) {
      return this.runBrokerWorker(worker);
    }
    if (worker.topic === undefined || worker.partition === undefined) {
      return Promise.resolve();
    }
    const metadata = this.options.logManager.getTopicPartitionMetadataForPartition(worker.topic, worker.partition);
    const log = this.options.logManager.getTopic(worker.topic)?.[worker.partition];
    if (!metadata || !log || metadata.leaderId !== worker.leaderId ||
      !metadata.replicas.includes(this.options.nodeId) || !this.brokersById.has(worker.leaderId)) {
      return Promise.resolve();
    }
    return this.runSinglePartitionWorker(worker as ReplicaWorker & {
      readonly topic: string;
      readonly partition: number;
    });
  }

  private runSinglePartitionWorker(
    worker: ReplicaWorker & { readonly topic: string; readonly partition: number },
  ): Promise<void> {
    worker.partitions = new Map([[`${worker.topic}\u0000${worker.partition}`, {
      key: `${worker.topic}\u0000${worker.partition}`,
      topic: worker.topic,
      partition: worker.partition,
      leaderId: worker.leaderId,
    }]]);
    worker.partitionFailuresReported ??= new Set();
    worker.nextFetchStart ??= 0;
    return this.runBrokerWorker(worker);
  }

  private async runBrokerWorker(worker: ReplicaWorker): Promise<void> {
    const signal = worker.controller.signal;
    const retryAfter = new Map<string, number>();
    worker.partitionFailuresReported ??= new Set();
    worker.nextFetchStart ??= 0;
    try {
      while (!signal.aborted && !this.closing) {
        const broker = this.brokersById.get(worker.leaderId);
        if (!broker) {
          return;
        }
        try {
          const { connection, fetchApiVersion } = await this.ensureReplicaFetchConnection(worker, broker);
          const now = Date.now();
          const eligible = this.collectEligibleReplicaTargets(worker, retryAfter, now);
          this.removeInactiveReplicaRetries(retryAfter, eligible.activeTargetKeys);
          if (eligible.targets.length === 0) {
            await delay(this.replicaIdleWaitMs(retryAfter, now), signal);
            continue;
          }

          const selected = this.selectReplicaTargets(worker, eligible.targets);
          const batch = this.buildReplicaFetchBatch(worker, fetchApiVersion, selected, retryAfter);
          if (batch.candidates.length === 0) {
            await delay(this.replicaFetchBackoffMs, signal);
            continue;
          }

          const decoded = await this.requestReplicaFetch(connection, fetchApiVersion, batch.topics);
          worker.failureReported = false;
          await this.applyReplicaFetchResponse(
            worker,
            batch.candidates,
            fetchApiVersion,
            decoded,
            retryAfter,
            signal,
          );
        } catch (cause) {
          this.handleReplicaFetchFailure(worker, cause);
          await delay(this.replicaFetchBackoffMs, signal);
        }
      }
    } finally {
      worker.connection?.close();
      worker.connection = undefined;
    }
  }

  private async ensureReplicaFetchConnection(
    worker: ReplicaWorker,
    broker: KafkaReplicaBroker,
  ): Promise<{ readonly connection: KafkaConnection; readonly fetchApiVersion: number }> {
    let connection = worker.connection;
    if (!connection) {
      connection = new KafkaConnection({
        host: broker.host,
        port: broker.port,
        clientId: `kafka-platform-replica-${this.options.nodeId}`,
        connectionTimeoutMs: 1_000,
        requestTimeoutMs: this.replicaSocketTimeoutMs,
        ...(this.options.tls === undefined ? {} : { tls: this.options.tls }),
      });
      worker.connection = connection;
      await connection.connect();
      await authenticateKafkaConnection(connection, interBrokerSaslApiVersions, this.options.sasl);
      const apiVersionsResponse = await connection.request({
        apiKey: apiVersionsKey,
        apiVersion: 0,
        body: new Uint8Array(0),
        requestHeaderVersion: 1,
        responseHeaderVersion: 0,
      });
      worker.fetchApiVersion = negotiateApiVersion(
        decodeApiVersionsBody(apiVersionsResponse.body),
        fetchApiKey,
        { minimum: fetchApiMinVersion, maximum: fetchApiMaxVersion },
      );
      replicaDebug(
        'replica %d connected to leader %d with Fetch v%d',
        this.options.nodeId,
        worker.leaderId,
        worker.fetchApiVersion,
      );
    }
    const fetchApiVersion = worker.fetchApiVersion;
    if (fetchApiVersion === undefined) {
      throw new Error('Kafka replica connection has no negotiated Fetch API version');
    }
    return { connection, fetchApiVersion };
  }

  private collectEligibleReplicaTargets(
    worker: ReplicaWorker,
    retryAfter: ReadonlyMap<string, number>,
    now: number,
  ): { readonly targets: EligibleReplicaTarget[]; readonly activeTargetKeys: Set<string> } {
    const targets: EligibleReplicaTarget[] = [];
    const activeTargetKeys = new Set<string>();
    // getTopic builds a committed log snapshot. Reuse it only within this
    // synchronous pass so a log replacement is visible on the next fetch.
    const logsByTopic = new Map<string, readonly (KafkaPartitionLog | undefined)[]>();
    const { logManager, nodeId } = this.options;
    for (const target of worker.partitions?.values() ?? []) {
      activeTargetKeys.add(target.key);
      if ((retryAfter.get(target.key) ?? 0) > now) {
        continue;
      }
      const metadata = logManager.getTopicPartitionMetadataForPartition(target.topic, target.partition);
      if (!metadata || metadata.leaderId !== worker.leaderId || !metadata.replicas.includes(nodeId)) {
        continue;
      }
      let logs = logsByTopic.get(target.topic);
      if (!logs) {
        logs = logManager.getTopic(target.topic) ?? [];
        logsByTopic.set(target.topic, logs);
      }
      const log = logs[target.partition];
      if (log) {
        targets.push({ target, metadata, log });
      }
    }
    return { targets, activeTargetKeys };
  }

  private removeInactiveReplicaRetries(
    retryAfter: Map<string, number>,
    activeTargetKeys: ReadonlySet<string>,
  ): void {
    for (const key of retryAfter.keys()) {
      if (!activeTargetKeys.has(key)) {
        retryAfter.delete(key);
      }
    }
  }

  private replicaIdleWaitMs(retryAfter: ReadonlyMap<string, number>, now: number): number {
    let waitMs = reconcileIntervalMs;
    for (const deadline of retryAfter.values()) {
      if (deadline > now) {
        waitMs = Math.min(waitMs, deadline - now);
      }
    }
    return Math.max(1, waitMs);
  }

  private selectReplicaTargets(
    worker: ReplicaWorker,
    targets: readonly EligibleReplicaTarget[],
  ): EligibleReplicaTarget[] {
    const firstIndex = worker.nextFetchStart % targets.length;
    const selected: EligibleReplicaTarget[] = [];
    for (let index = 0; index < Math.min(targets.length, maxFetchPartitionsPerRequest); index += 1) {
      const candidate = targets[(firstIndex + index) % targets.length];
      if (candidate) {
        selected.push(candidate);
      }
    }
    worker.nextFetchStart = (firstIndex + selected.length) % targets.length;
    return selected;
  }

  private buildReplicaFetchBatch(
    worker: ReplicaWorker,
    fetchApiVersion: number,
    selected: readonly EligibleReplicaTarget[],
    retryAfter: Map<string, number>,
  ): ReplicaFetchBatch {
    const batch: ReplicaFetchBatch = { topics: new Map(), candidates: [] };
    for (const eligible of selected) {
      const candidate = this.addReplicaFetchCandidate(worker, fetchApiVersion, eligible, batch.topics, retryAfter);
      if (candidate) {
        batch.candidates.push(candidate);
      }
    }
    return batch;
  }

  private addReplicaFetchCandidate(
    worker: ReplicaWorker,
    fetchApiVersion: number,
    eligible: EligibleReplicaTarget,
    topics: Map<string, ReplicaFetchTopic>,
    retryAfter: Map<string, number>,
  ): ReplicaFetchCandidate | undefined {
    const { target, metadata, log } = eligible;
    const topicId = this.options.logManager.getTopicId(target.topic);
    if (fetchApiVersion >= 13 && topicId === undefined) {
      this.reportPartitionFailure(worker, target, new Error(`Kafka replica topic ${target.topic} has no topic ID`));
      retryAfter.set(target.key, Date.now() + this.replicaFetchBackoffMs);
      return undefined;
    }
    const topicKey = fetchApiVersion >= 13 ? `id:${topicId}` : `name:${target.topic}`;
    const topic = topics.get(topicKey) ?? {
      name: fetchApiVersion >= 13 ? null : target.topic,
      ...(topicId === undefined ? {} : { topicId }),
      partitions: [],
    };
    topic.partitions.push({
      partitionIndex: target.partition,
      currentLeaderEpoch: metadata.leaderEpoch,
      fetchOffset: log.logEndOffset,
      lastFetchedEpoch: log.latestLeaderEpoch ?? -1,
      logStartOffset: log.logStartOffset,
      maxBytes: this.replicaFetchMaxBytes,
    });
    topics.set(topicKey, topic);
    return { target, metadata, log, topicId, topicKey };
  }

  private async requestReplicaFetch(
    connection: KafkaConnection,
    fetchApiVersion: number,
    topics: ReadonlyMap<string, ReplicaFetchTopic>,
  ): Promise<ReturnType<typeof decodeFetchResponse>> {
    const response = await connection.request({
      apiKey: fetchApiKey,
      apiVersion: fetchApiVersion,
      body: encodeFetchRequest(fetchApiVersion, {
        replicaId: this.options.nodeId,
        replicaEpoch: this.options.getBrokerEpoch === undefined
          ? this.options.logManager.getBrokerRegistration(this.options.nodeId)?.brokerEpoch ?? -1n
          : this.options.getBrokerEpoch() ?? -1n,
        maxWaitMs: this.replicaFetchWaitMaxMs,
        minBytes: this.replicaFetchMinBytes,
        maxBytes: this.replicaFetchResponseMaxBytes,
        rackId: '',
        clusterId: null,
        topics: [...topics.values()],
      }),
      requestHeaderVersion: requestHeaderVersionForApi(fetchApiKey, fetchApiVersion),
      responseHeaderVersion: responseHeaderVersionForApi(fetchApiKey, fetchApiVersion),
    });
    const decoded = decodeFetchResponse(fetchApiVersion, response.body);
    if (decoded.errorCode !== 0) {
      throw new Error(`Kafka replica Fetch failed with error code ${decoded.errorCode}`);
    }
    return decoded;
  }

  private async applyReplicaFetchResponse(
    worker: ReplicaWorker,
    candidates: readonly ReplicaFetchCandidate[],
    fetchApiVersion: number,
    decoded: ReturnType<typeof decodeFetchResponse>,
    retryAfter: Map<string, number>,
    signal: AbortSignal,
  ): Promise<void> {
    const fetchedByPartition = new Map<
      string,
      ReturnType<typeof decodeFetchResponse>['topics'][number]['partitions'][number]
    >();
    for (const topic of decoded.topics) {
      const topicKey = this.replicaFetchResponseTopicKey(fetchApiVersion, topic.topicId, topic.name);
      for (const partition of topic.partitions) {
        fetchedByPartition.set(`${topicKey}\u0000${partition.partitionIndex}`, partition);
      }
    }
    await Promise.all(candidates.map((candidate) =>
      this.applyReplicaFetchCandidate(worker, candidate, fetchedByPartition, retryAfter, signal)));
  }

  private replicaFetchResponseTopicKey(fetchApiVersion: number, topicId: string | undefined, name: string | null): string {
    if (fetchApiVersion < 13) {
      return `name:${name}`;
    }
    return topicId === undefined ? '' : `id:${topicId}`;
  }

  private async applyReplicaFetchCandidate(
    worker: ReplicaWorker,
    candidate: ReplicaFetchCandidate,
    fetchedByPartition: ReadonlyMap<string, ReturnType<typeof decodeFetchResponse>['topics'][number]['partitions'][number]>,
    retryAfter: Map<string, number>,
    signal: AbortSignal,
  ): Promise<void> {
    if (signal.aborted || this.closing) {
      return;
    }
    const fetched = fetchedByPartition.get(`${candidate.topicKey}\u0000${candidate.target.partition}`);
    if (!fetched) {
      const cause = new Error(
        `Kafka replica Fetch response omitted ${candidate.target.topic}-${candidate.target.partition}`,
      );
      this.reportPartitionFailure(worker, candidate.target, cause);
      retryAfter.set(candidate.target.key, Date.now() + this.replicaFetchBackoffMs);
      return;
    }
    try {
      await this.applyFetchedPartition(worker, candidate, fetched);
      worker.partitionFailuresReported.delete(candidate.target.key);
      worker.partitionFailureSince?.delete(candidate.target.key);
      retryAfter.delete(candidate.target.key);
    } catch (cause) {
      this.reportPartitionFailure(worker, candidate.target, cause);
      retryAfter.set(candidate.target.key, Date.now() + this.replicaFetchBackoffMs);
    }
  }

  private handleReplicaFetchFailure(worker: ReplicaWorker, cause: unknown): void {
    if (!worker.controller.signal.aborted && !this.closing) {
      replicaDebug('replica %d fetch from leader %d failed: %O', this.options.nodeId, worker.leaderId, cause);
      if (!worker.failureReported) {
        emitKafkaLog(this.options.onLog, {
          level: 'warn',
          component: 'replica',
          message: `Kafka replicas could not fetch from leader ${worker.leaderId}; retrying`,
          cause,
        });
        worker.failureReported = true;
      }
    }
    worker.connection?.close();
    worker.connection = undefined;
    worker.fetchApiVersion = undefined;
  }

  private async applyFetchedPartition(
    worker: ReplicaWorker,
    candidate: ReplicaFetchCandidate,
    fetched: ReturnType<typeof decodeFetchResponse>['topics'][number]['partitions'][number],
  ): Promise<void> {
    const { target, metadata } = candidate;
    const currentMetadata = this.options.logManager.getTopicPartitionMetadataForPartition(target.topic, target.partition);
    if (worker.controller.signal.aborted || this.closing || !currentMetadata ||
      currentMetadata.leaderId !== worker.leaderId ||
      currentMetadata.leaderEpoch !== metadata.leaderEpoch ||
      !currentMetadata.replicas.includes(this.options.nodeId)) {
      return;
    }
    if (fetched.divergingEpoch !== undefined) {
      await this.applyDivergingReplicaFetch(candidate, fetched.divergingEpoch, fetched.logStartOffset);
      return;
    }
    if (fetched.errorCode === 1) {
      await this.applyOutOfRangeReplicaFetch(candidate, fetched);
      return;
    }
    if (fetched.errorCode !== 0) {
      throw new KafkaReplicaFetchError(fetched.errorCode);
    }
    await this.applySuccessfulReplicaFetch(candidate, fetched);
  }

  private async applyDivergingReplicaFetch(
    candidate: ReplicaFetchCandidate,
    divergingEpoch: { readonly epoch: number; readonly endOffset: bigint },
    fetchedLogStartOffset: bigint,
  ): Promise<void> {
    const { target, log } = candidate;
    const truncationOffset = this.replicaDivergenceTruncationOffset(log, divergingEpoch);
    if (truncationOffset < log.logStartOffset) {
      await this.options.logManager.truncateReplicaFullyAndStartAt(
        target.topic,
        target.partition,
        fetchedLogStartOffset,
      );
      return;
    }
    if (truncationOffset < log.logEndOffset) {
      await log.truncateTo(truncationOffset);
      this.options.logManager.notifyRecordsAppended();
    }
  }

  private replicaDivergenceTruncationOffset(
    log: KafkaPartitionLog,
    divergingEpoch: { readonly epoch: number; readonly endOffset: bigint },
  ): bigint {
    const { epoch, endOffset } = divergingEpoch;
    const localEndOffsetForEpoch = log.endOffsetForEpoch(epoch);
    if (log.hasLeaderEpoch(epoch)) {
      return [localEndOffsetForEpoch.endOffset, endOffset, log.logEndOffset]
        .reduce((minimum, offset) => offset < minimum ? offset : minimum);
    }
    if (log.latestLeaderEpoch !== undefined && localEndOffsetForEpoch.epoch < epoch) {
      return localEndOffsetForEpoch.endOffset < log.logEndOffset
        ? localEndOffsetForEpoch.endOffset
        : log.logEndOffset;
    }
    return endOffset < log.logEndOffset ? endOffset : log.logEndOffset;
  }

  private async applyOutOfRangeReplicaFetch(
    candidate: ReplicaFetchCandidate,
    fetched: ReturnType<typeof decodeFetchResponse>['topics'][number]['partitions'][number],
  ): Promise<void> {
    const { target, log } = candidate;
    if (fetched.logStartOffset >= 0n &&
      (fetched.logStartOffset > log.logEndOffset || fetched.highWatermark < log.logStartOffset)) {
      await this.options.logManager.truncateReplicaFullyAndStartAt(
        target.topic,
        target.partition,
        fetched.logStartOffset,
      );
      return;
    }
    const changed = await this.truncateReplicaToLeaderOffsets(log, fetched);
    if (changed) {
      this.options.logManager.notifyRecordsAppended();
    }
  }

  private async truncateReplicaToLeaderOffsets(
    log: KafkaPartitionLog,
    fetched: ReturnType<typeof decodeFetchResponse>['topics'][number]['partitions'][number],
  ): Promise<boolean> {
    let changed = false;
    if (fetched.highWatermark >= log.logStartOffset && fetched.highWatermark <= log.logEndOffset) {
      await log.truncateTo(fetched.highWatermark);
      changed = true;
      if (fetched.highWatermark > log.highWatermark) {
        await log.advanceHighWatermark(fetched.highWatermark);
      }
    }
    if (fetched.logStartOffset > log.logStartOffset && fetched.logStartOffset <= log.highWatermark) {
      await log.advanceLogStartOffset(fetched.logStartOffset);
      changed = true;
    }
    return changed;
  }

  private async applySuccessfulReplicaFetch(
    candidate: ReplicaFetchCandidate,
    fetched: ReturnType<typeof decodeFetchResponse>['topics'][number]['partitions'][number],
  ): Promise<void> {
    const { metadata, log } = candidate;
    if (fetched.records?.byteLength) {
      await log.appendAsFollower(fetched.records, metadata.leaderEpoch);
      this.options.logManager.notifyRecordsAppended();
    }
    const highWatermark = fetched.highWatermark > log.logEndOffset
      ? log.logEndOffset
      : fetched.highWatermark;
    if (highWatermark > log.highWatermark) {
      await log.advanceHighWatermark(highWatermark);
      this.options.logManager.notifyRecordsAppended();
    }
    if (fetched.logStartOffset > log.logStartOffset &&
      fetched.logStartOffset <= log.highWatermark) {
      await log.advanceLogStartOffset(fetched.logStartOffset);
      this.options.logManager.notifyRecordsAppended();
    }
  }

  private reportPartitionFailure(
    worker: ReplicaWorker,
    target: ReplicaPartitionTarget,
    cause: unknown,
  ): void {
    if (worker.partitionFailuresReported.has(target.key)) {
      return;
    }
    if (cause instanceof KafkaReplicaFetchError &&
      [notLeaderOrFollower, unknownTopicId, kafkaStorageError].includes(cause.errorCode)) {
      const failures = worker.partitionFailureSince ??= new Map();
      const now = Date.now();
      const since = failures.get(target.key) ?? now;
      failures.set(target.key, since);
      if (now - since < Math.max(replicaMetadataGracePeriodMs, this.replicaFetchBackoffMs * 3)) {
        replicaDebug('replica %d waiting for %s-%d from leader %d: %O',
          this.options.nodeId, target.topic, target.partition, worker.leaderId, cause);
        return;
      }
    }
    emitKafkaLog(this.options.onLog, {
      level: 'warn',
      component: 'replica',
      message: `Kafka replica ${target.topic}-${target.partition} could not fetch from leader ${worker.leaderId}; retrying`,
      cause,
    });
    worker.partitionFailuresReported.add(target.key);
  }
}

function pruneReplicaFailures(worker: ReplicaWorker, partitions: ReadonlyMap<string, ReplicaPartitionTarget>): void {
  worker.partitionFailuresReported = new Set(
    [...worker.partitionFailuresReported].filter((key) => partitions.has(key)),
  );
  for (const key of worker.partitionFailureSince?.keys() ?? []) {
    if (!partitions.has(key)) {
      worker.partitionFailureSince?.delete(key);
    }
  }
}

function delay(timeoutMs: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', finish);
      resolve();
    };
    const timer = setTimeout(finish, timeoutMs);
    signal?.addEventListener('abort', finish, { once: true });
  });
}
