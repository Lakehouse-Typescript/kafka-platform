import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import type { KafkaBroker, KafkaMetadata, KafkaPartitionMetadata } from '../protocol/metadata.js';
import { offsetOutOfRange } from '../protocol/error-codes.js';
import { brokerError, decodeFetchResponse, encodeFetchRequest, fetchApiKey } from '../protocol/consumer.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';
import { appendFetchedBatchRecords, compareKafkaConsumerRecords, groupAssignedFetchPartitions, isKafkaTransportFailure, partitionKey, retriableFetchErrorCodes, throwIfAborted, waitForAbort } from './kafka-consumer-shared.js';
import type { AssignedFetchPartition, KafkaConsumerBrokerFetchResult, KafkaConsumerFetchRecordCursor, KafkaConsumerPartition, KafkaConsumerPollOptions, KafkaConsumerRecord, KafkaDecodedFetchPartitionResponse, KafkaDecodedFetchResponse, KafkaDecodedRecordSet, NamedKafkaMetadataTopic } from './kafka-consumer-shared.js';
import { KafkaConsumerOffsets } from './kafka-consumer-offsets.js';
import { performance } from 'node:perf_hooks';
import { setImmediate as yieldToEventLoop, setTimeout as waitForTimer } from 'node:timers/promises';

interface KafkaConsumerFetchBatch extends KafkaConsumerBrokerFetchResult {
  readonly assignmentRevision: number;
  readonly seekRevisionsAtFetch: ReadonlyMap<string, number>;
}

interface BufferedKafkaConsumerPartitionFetch {
  records: Array<KafkaConsumerRecord | undefined>;
  nextRecordIndex: number;
  readonly nextOffset: bigint | undefined;
  readonly nextLeaderEpoch: number | undefined;
  readonly assignmentRevision: number;
  readonly seekRevision: number;
}

type PollPartition = readonly [key: string, cursor: BufferedKafkaConsumerPartitionFetch];

function emptyFetchResult(): KafkaConsumerBrokerFetchResult {
  return {
    recordsByPartition: new Map(),
    nextOffsets: new Map(),
    nextLeaderEpochs: new Map(),
    resetPartitions: [],
  };
}

function takeTimestampOrderedRecords(
  partitions: readonly PollPartition[],
  limit: number,
  endOffsets: ReadonlyMap<string, bigint>,
): KafkaConsumerRecord[] {
  type Partition = (typeof partitions)[number];
  const heap: Partition[] = [];
  const head = ([, partition]: Partition): KafkaConsumerRecord => partition.records[partition.nextRecordIndex]!;
  const compare = (left: Partition, right: Partition): number => {
    const a = head(left);
    const b = head(right);
    if (a.timestamp !== b.timestamp) {
      return a.timestamp < b.timestamp ? -1 : 1;
    }
    return compareKafkaConsumerRecords(a, b);
  };
  const push = (partition: Partition): void => {
    let index = heap.length;
    heap.push(partition);
    while (index > 0) {
      const parent = (index - 1) >>> 1;
      if (compare(heap[parent]!, partition) <= 0) {
        break;
      }
      heap[index] = heap[parent]!;
      index = parent;
    }
    heap[index] = partition;
  };
  const pop = (): Partition => {
    const first = heap[0]!;
    const last = heap.pop()!;
    if (heap.length > 0) {
      let index = 0;
      while (index * 2 + 1 < heap.length) {
        let child = index * 2 + 1;
        if (child + 1 < heap.length && compare(heap[child + 1]!, heap[child]!) < 0) {
          child += 1;
        }
        if (compare(last, heap[child]!) <= 0) {
          break;
        }
        heap[index] = heap[child]!;
        index = child;
      }
      heap[index] = last;
    }
    return first;
  };
  for (const partition of partitions) {
    push(partition);
  }
  const records: KafkaConsumerRecord[] = [];
  while (heap.length > 0 && records.length < limit) {
    const partition = pop();
    const buffered = partition[1];
    const record = head(partition);
    records.push(record);
    buffered.nextRecordIndex += 1;
    if (buffered.nextRecordIndex < buffered.records.length) {
      push(partition);
    } else if (heap.length > 0) {
      const endOffset = endOffsets.get(partition[0]);
      if (endOffset === undefined || (buffered.nextOffset ?? record.offset + 1n) < endOffset) {
        // Fetch the next batch before comparing this partition with the other heads.
        break;
      }
    }
  }
  return records;
}

const minimumBufferedRecordsBeforeCompaction = 1024;
const maxUnassignedPollWaitMs = 100;

interface PreferredReadReplica {
  readonly nodeId: number;
  readonly expiresAt: number;
}

function indexPartitions<Partition extends { readonly partitionIndex: number }>(
  partitions: readonly Partition[],
): Map<number, Partition> {
  const index = new Map<number, Partition>();
  for (const partition of partitions) {
    if (!index.has(partition.partitionIndex)) {
      index.set(partition.partitionIndex, partition);
    }
  }
  return index;
}

function indexFetchTopics(
  topics: KafkaDecodedFetchResponse['topics'],
): Map<string, readonly KafkaDecodedFetchPartitionResponse[]> {
  const index = new Map<string, readonly KafkaDecodedFetchPartitionResponse[]>();
  for (const topic of topics) {
    const key = topic.name ?? topic.topicId;
    if (key !== undefined && !index.has(key)) {
      index.set(key, topic.partitions);
    }
  }
  return index;
}

export abstract class KafkaConsumerFetch extends KafkaConsumerOffsets {
  private readonly pendingPartitionFetches = new Map<string, BufferedKafkaConsumerPartitionFetch>();
  private readonly preferredReadReplicas = new Map<string, PreferredReadReplica>();
  private readonly fetchOrder = new Map<string, KafkaConsumerPartition>();
  private fetchOrderRevision = -1;

  private nextPollPartitionKey: string | undefined;

  private lastPollStartedAt: number | undefined;
  private pollIdleObservations = 0;
  private pollIdleRatioAverage = 0;

  constructor(...args: ConstructorParameters<typeof KafkaConsumerOffsets>) {
    super(...args);
    this.registerTelemetryMetric({
      name: 'org.apache.kafka.consumer.poll.idle.ratio.avg',
      type: 'gauge',
      description: 'Average fraction of each poll cycle spent inside poll() rather than waiting for application code between calls.',
      value: () => this.pollIdleRatioAverage,
    });
  }

  poll(options: KafkaConsumerPollOptions = {}): Promise<readonly KafkaConsumerRecord[]> {
    return this.pollBatch(options, false);
  }

  private pollBatch(options: KafkaConsumerPollOptions, iterating: boolean): Promise<readonly KafkaConsumerRecord[]> {
    const { signal } = options;
    this.assertOpen();
    if (this.rebalanceCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot poll while a rebalance callback is running');
    }
    this.beginPollActivity();
    return this.serializeConsumerOperation(async () => {
      await this.waitForPollTimeout();
      const startedAt = performance.now();
      const previousPollStartedAt = this.lastPollStartedAt;
      this.lastPollStartedAt = startedAt;
      try {
        throwIfAborted(signal);
        this.assertOpen();
        await waitForAbort(this.client.connectWithRole('consumer'), signal);
        throwIfAborted(signal);
        await this.refreshLocalTopicPattern(signal);
        if (!this.manualAssignmentActive && this.subscribedTopics.length === 0 &&
          this.subscribedTopicRegex === null && this.localTopicPattern === undefined) {
          throw new KafkaProtocolError('Subscribe to Kafka topics or assign partitions before polling');
        }
        await this.ensureGroupAssignment(signal);
        while (this.currentAssignment.some(({ topic, partition }) =>
          !this.positions.has(partitionKey(topic, partition)))) {
          const assignmentRevision = this.assignmentRevision;
          await this.loadPositions(true, signal);
          if (assignmentRevision === this.assignmentRevision && this.currentAssignment.some(({ topic, partition }) =>
            !this.positions.has(partitionKey(topic, partition)))) {
            throw new KafkaTransportError('Kafka consumer could not load positions for its assigned partitions');
          }
        }
        await this.maybeAutoCommit(signal);
        return await this.fetchAssignedPartitions(signal, options.timestampOrder === true, iterating);
      } finally {
        const finishedAt = performance.now();
        const pollTimeMs = Math.max(0, finishedAt - startedAt);
        const timeSinceLastPollMs = previousPollStartedAt === undefined
          ? 0
          : Math.max(0, startedAt - previousPollStartedAt);
        const pollCycleTimeMs = pollTimeMs + timeSinceLastPollMs;
        const ratio = pollCycleTimeMs === 0 ? 0 : pollTimeMs / pollCycleTimeMs;
        this.pollIdleObservations += 1;
        this.pollIdleRatioAverage += (ratio - this.pollIdleRatioAverage) / this.pollIdleObservations;
      }
    }, signal).finally(() => this.endPollActivity());
  }

  async *records(options: KafkaConsumerPollOptions = {}): AsyncGenerator<KafkaConsumerRecord> {
    while (!this.closed && !this.closing) {
      let polled: readonly KafkaConsumerRecord[];
      try {
        polled = await this.pollBatch(options, true);
      } catch (cause) {
        if (this.closed || this.closing) {
          return;
        }
        throw cause;
      }
      for (const [index, record] of polled.entries()) {
        if (index > 0 && !await this.continueIteration(record)) {
          break;
        }
        yield record;
      }
    }
  }

  [Symbol.asyncIterator](): AsyncGenerator<KafkaConsumerRecord> {
    return this.records();
  }

  private continueIteration(record: KafkaConsumerRecord): Promise<boolean> {
    if (this.rebalanceCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot poll while a rebalance callback is running');
    }
    const operation = this.pollQueue.then(() => {
      if (this.closed || this.closing || this.needsRejoin || this.pendingConsumerGroupAssignment !== undefined) {
        return false;
      }
      const key = partitionKey(record.topic, record.partition);
      const buffered = this.pendingPartitionFetches.get(key);
      if (!buffered || this.pausedPartitions.has(key) || buffered.assignmentRevision !== this.assignmentRevision ||
        buffered.seekRevision !== (this.seekRevisions.get(key) ?? 0) ||
        buffered.records[buffered.nextRecordIndex] !== record) {
        return false;
      }
      this.advancePartition(key, buffered, buffered.nextRecordIndex + 1);
      this.recordsDeliveredCount += 1;
      return true;
    });
    this.pollQueue = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private rebalancePending(): boolean {
    // Background heartbeats defer callbacks to poll, so the assignment revision can still look current.
    return !this.manualAssignmentActive && (this.needsRejoin || this.pendingConsumerGroupAssignment !== undefined);
  }

  private async retryFetch(failure: unknown, signal?: AbortSignal): Promise<KafkaConsumerFetchBatch | undefined> {
    throwIfAborted(signal);
    if (this.fetchRetryTimeoutMs === 0) {
      throw failure;
    }
    const deadline = new AbortController();
    const signals = [deadline.signal, this.closeController.signal];
    if (signal) {signals.push(signal);}
    if (this.client.disconnectSignal) {signals.push(this.client.disconnectSignal);}
    const retrySignal = AbortSignal.any(signals);
    const timer = setTimeout(() => deadline.abort(failure), this.fetchRetryTimeoutMs);
    let delayMs = 0;
    try {
      while (isKafkaTransportFailure(failure) ||
        (failure instanceof KafkaBrokerError && retriableFetchErrorCodes.has(failure.errorCode))) {
        throwIfAborted(retrySignal);
        try {
          if (delayMs > 0) {
            await waitForTimer(delayMs, undefined, { signal: retrySignal });
          }
          if (this.rebalancePending()) {
            return undefined;
          }
          await waitForAbort(
            this.client.fetchMetadata([...new Set(this.currentAssignment.map(({ topic }) => topic))]),
            retrySignal,
          );
          throwIfAborted(retrySignal);
          return await this.fetchAssignedPartitionsWithCurrentMetadata(retrySignal);
        } catch (cause) {
          throwIfAborted(retrySignal);
          failure = cause;
          delayMs = Math.min(delayMs * 2 || 50, 500);
        }
      }
      throw failure;
    } finally {
      clearTimeout(timer);
    }
  }

  protected async fetchAssignedPartitions(
    signal?: AbortSignal,
    timestampOrder = false,
    iterating = false,
  ): Promise<readonly KafkaConsumerRecord[]> {
    this.discardStalePartitionFetches();
    let batch: KafkaConsumerFetchBatch | undefined;
    try {
      batch = await this.fetchAssignedPartitionsWithCurrentMetadata(signal);
    } catch (cause) {
      batch = await this.retryFetch(cause, signal);
    }
    let records: readonly KafkaConsumerRecord[];
    if (!batch || this.rebalancePending()) {
      records = [];
    } else {
      for (const fetched of batch.recordsByPartition.values()) {
        this.recordsFetchedCount += fetched.length;
      }
      this.bufferFetchedPartitions(batch);
      records = this.collectPolledRecords(timestampOrder, iterating);
      this.recordsDeliveredCount += iterating ? Math.min(1, records.length) : records.length;
    }
    if (records.length === 0 && this.currentAssignment.every(({ topic, partition }) =>
      this.pausedPartitions.has(partitionKey(topic, partition)))) {
      try {
        const waitMs = Math.min(this.fetchMaxWaitMs, maxUnassignedPollWaitMs);
        if (waitMs === 0) {
          await yieldToEventLoop(undefined, { signal });
        } else {
          await waitForTimer(waitMs, undefined, { signal });
        }
      } catch (cause) {
        throwIfAborted(signal);
        throw cause;
      }
    }
    return records;
  }

  protected groupAssignedFetchPartitionsByBroker(
    activeAssignment: readonly KafkaConsumerPartition[],
    metadata: KafkaMetadata,
    metadataTopics: ReadonlyMap<string, NamedKafkaMetadataTopic>,
  ): {
    readonly partitionsByBroker: Map<number, { broker: KafkaBroker; partitions: AssignedFetchPartition[] }>;
    readonly seekRevisionsAtFetch: Map<string, number>;
  } {
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const partitionsByBroker = new Map<number, { broker: KafkaBroker; partitions: AssignedFetchPartition[] }>();
    const partitionIndexes = new Map<string, ReadonlyMap<number, KafkaPartitionMetadata>>();
    const seekRevisionsAtFetch = new Map<string, number>();
    for (const partition of activeAssignment) {
      const metadataTopic = metadataTopics.get(partition.topic);
      let partitionMetadata: KafkaPartitionMetadata | undefined;
      if (activeAssignment.length === 1) {
        partitionMetadata = metadataTopic?.partitions.find(({ partitionIndex }) => partitionIndex === partition.partition);
      } else if (metadataTopic) {
        let index = partitionIndexes.get(partition.topic);
        if (!index) {
          index = indexPartitions(metadataTopic.partitions);
          partitionIndexes.set(partition.topic, index);
        }
        partitionMetadata = index.get(partition.partition);
      }
      if (!partitionMetadata || partitionMetadata.leaderId < 0) {
        throw new KafkaBrokerError(5, `Kafka topic ${partition.topic} partition ${partition.partition} has no leader`, {
          topic: partition.topic,
          partition: partition.partition,
        });
      }
      const leaderBroker = brokers.get(partitionMetadata.leaderId);
      if (!leaderBroker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partitionMetadata.leaderId}`);
      }
      const key = partitionKey(partition.topic, partition.partition);
      const broker = this.preferredReadReplicaBroker(key, partitionMetadata.leaderId, brokers) ?? leaderBroker;
      const fetchOffset = this.positions.get(key);
      if (fetchOffset === undefined) {
        throw new KafkaProtocolError(`Kafka consumer has no position for ${partition.topic} partition ${partition.partition}`);
      }
      seekRevisionsAtFetch.set(key, this.seekRevisions.get(key) ?? 0);
      const entry = partitionsByBroker.get(broker.nodeId) ?? { broker, partitions: [] };
      entry.partitions.push({
        topic: partition.topic,
        partition: partition.partition,
        fetchOffset,
        currentLeaderId: partitionMetadata.leaderId,
        currentLeaderEpoch: partitionMetadata.leaderEpoch ?? -1,
        lastFetchedEpoch: this.positionLeaderEpochs.get(key) ?? -1,
      });
      partitionsByBroker.set(broker.nodeId, entry);
    }
    return { partitionsByBroker, seekRevisionsAtFetch };
  }

  private preferredReadReplicaBroker(
    key: string,
    leaderId: number,
    brokers: ReadonlyMap<number, KafkaBroker>,
  ): KafkaBroker | undefined {
    const preferred = this.preferredReadReplicas.get(key);
    if (!preferred) {
      return undefined;
    }
    if (preferred.expiresAt <= performance.now() || preferred.nodeId === leaderId) {
      this.preferredReadReplicas.delete(key);
      return undefined;
    }
    const broker = brokers.get(preferred.nodeId);
    if (!broker) {
      this.preferredReadReplicas.delete(key);
      return undefined;
    }
    return broker;
  }

  private clearPreferredReadReplicaForResponse(
    requested: AssignedFetchPartition,
    fetchBrokerId: number,
  ): boolean {
    if (fetchBrokerId === requested.currentLeaderId) {
      return false;
    }
    const key = partitionKey(requested.topic, requested.partition);
    if (this.preferredReadReplicas.get(key)?.nodeId === fetchBrokerId) {
      this.preferredReadReplicas.delete(key);
    }
    return true;
  }

  private clearPreferredReadReplicasForBroker(
    brokerId: number,
    partitions: readonly AssignedFetchPartition[],
  ): void {
    for (const partition of partitions) {
      if (partition.currentLeaderId === brokerId) {
        continue;
      }
      const key = partitionKey(partition.topic, partition.partition);
      if (this.preferredReadReplicas.get(key)?.nodeId === brokerId) {
        this.preferredReadReplicas.delete(key);
      }
    }
  }

  protected async applyBrokerFetchResults(
    results: readonly KafkaConsumerBrokerFetchResult[],
    seekRevisionsAtFetch: ReadonlyMap<string, number>,
    assignmentRevision: number,
    signal?: AbortSignal,
  ): Promise<KafkaConsumerBrokerFetchResult> {
    if (assignmentRevision !== this.assignmentRevision || this.rebalancePending()) {
      return emptyFetchResult();
    }
    const resetPartitions = results.flatMap(({ resetPartitions: reset }) => reset);
    const resetOffsets = resetPartitions.length > 0
      ? await this.fetchResetPositions(resetPartitions, signal)
      : new Map<string, bigint>();
    if (assignmentRevision !== this.assignmentRevision || this.rebalancePending()) {
      return emptyFetchResult();
    }
    const assignedKeys = this.assignedFetchPartitions();
    for (const [key, offset] of resetOffsets) {
      if (assignedKeys.has(key) &&
        (this.seekRevisions.get(key) ?? 0) === seekRevisionsAtFetch.get(key)) {
        this.positions.set(key, offset);
        this.positionLeaderEpochs.set(key, -1);
      }
    }
    const applied = emptyFetchResult();
    const isCurrent = (key: string) => assignedKeys.has(key) &&
      (this.seekRevisions.get(key) ?? 0) === seekRevisionsAtFetch.get(key);
    for (const result of results) {
      for (const [key, offset] of result.nextOffsets) {
        if (isCurrent(key)) {
          applied.nextOffsets.set(key, offset);
        }
      }
      for (const [key, leaderEpoch] of result.nextLeaderEpochs) {
        if (isCurrent(key)) {
          applied.nextLeaderEpochs.set(key, leaderEpoch);
        }
      }
      // Each partition is fetched from one broker. Keep its array intact through buffering.
      for (const [key, records] of result.recordsByPartition) {
        if (isCurrent(key)) {
          applied.recordsByPartition.set(key, records);
        }
      }
    }
    return applied;
  }

  protected async fetchPartitionsFromBroker(
    broker: KafkaBroker,
    partitions: readonly AssignedFetchPartition[],
    metadata: KafkaMetadata,
    metadataTopics: ReadonlyMap<string, NamedKafkaMetadataTopic>,
    seekRevisionsAtFetch: ReadonlyMap<string, number>,
    assignmentRevision: number,
    signal?: AbortSignal,
  ): Promise<KafkaConsumerBrokerFetchResult> {
    const topics = groupAssignedFetchPartitions(partitions);
    let responseBody: Uint8Array;
    let apiVersion: number;
    try {
      const fetched = await this.requestBrokerWithVersion(
        broker,
        fetchApiKey,
        { minimum: 4, maximum: 18 },
        (version) => encodeFetchRequest(version, {
          maxWaitMs: this.hasBufferedRecords() ? 0 : this.fetchMaxWaitMs,
          minBytes: this.fetchMinBytes,
          maxBytes: this.fetchMaxBytes,
          isolationLevel: this.isolationLevel === 'read_committed' ? 1 : 0,
          clusterId: metadata.clusterId ?? null,
          rackId: this.rackId ?? '',
          topics: topics.map((topic) => {
            const topicMetadata = metadataTopics.get(topic.topic);
            return {
              name: topic.topic,
              ...(topicMetadata?.topicId === undefined ? {} : { topicId: topicMetadata.topicId }),
              partitions: topic.partitions.map((partition) => ({
                partitionIndex: partition.partition,
                currentLeaderEpoch: partition.currentLeaderEpoch,
                fetchOffset: partition.fetchOffset,
                lastFetchedEpoch: partition.lastFetchedEpoch,
                maxBytes: this.partitionFetchMaxBytes,
              })),
            };
          }),
        }),
        undefined,
        signal,
      );
      responseBody = fetched.response.body;
      apiVersion = fetched.apiVersion;
    } catch (cause) {
      this.clearPreferredReadReplicasForBroker(broker.nodeId, partitions);
      throw cause;
    }
    const decoded = decodeFetchResponse(apiVersion, responseBody, { borrowRecordSets: true });
    if (decoded.errorCode !== 0) {
      this.clearPreferredReadReplicasForBroker(broker.nodeId, partitions);
      throw brokerError(decoded.errorCode, 'Fetch');
    }
    const result = emptyFetchResult();
    const retryOnLeaders = new Map<number, AssignedFetchPartition[]>();
    // Fetch v13+ identifies topics by ID. Older responses carry names instead.
    const usesTopicIds = decoded.topics[0]?.topicId !== undefined;
    const responseTopics = indexFetchTopics(decoded.topics);
    for (const { topic, partitions: requestedPartitions } of topics) {
      const key = usesTopicIds ? metadataTopics.get(topic)?.topicId : topic;
      const responses = key === undefined ? undefined : responseTopics.get(key);
      const index = responses && requestedPartitions.length > 1 ? indexPartitions(responses) : undefined;
      for (const requested of requestedPartitions) {
        const partitionResponse = index
          ? index.get(requested.partition)
          : responses?.find(({ partitionIndex }) => partitionIndex === requested.partition);
        if (!partitionResponse) {
          throw new KafkaProtocolError(`Fetch response omitted ${requested.topic} partition ${requested.partition}`);
        }
        const retryOnLeader = this.processFetchPartitionResponse(
          requested,
          partitionResponse,
          broker.nodeId,
          assignmentRevision,
          seekRevisionsAtFetch,
          result,
        );
        if (retryOnLeader) {
          const leaderPartitions = retryOnLeaders.get(requested.currentLeaderId) ?? [];
          leaderPartitions.push(requested);
          retryOnLeaders.set(requested.currentLeaderId, leaderPartitions);
        }
      }
    }
    if (retryOnLeaders.size > 0 && !this.rebalancePending()) {
      const brokers = new Map(metadata.brokers.map((candidate) => [candidate.nodeId, candidate]));
      const leaderResults = await Promise.all([...retryOnLeaders].map(([leaderId, leaderPartitions]) => {
        const leader = brokers.get(leaderId);
        if (!leader) {
          throw new KafkaProtocolError(`Kafka metadata has no address for leader ${leaderId}`);
        }
        return this.fetchPartitionsFromBroker(
          leader,
          leaderPartitions,
          metadata,
          metadataTopics,
          seekRevisionsAtFetch,
          assignmentRevision,
          signal,
        );
      }));
      for (const leaderResult of leaderResults) {
        for (const [key, records] of leaderResult.recordsByPartition) {
          result.recordsByPartition.set(key, records);
        }
        for (const [key, offset] of leaderResult.nextOffsets) {
          result.nextOffsets.set(key, offset);
        }
        for (const [key, epoch] of leaderResult.nextLeaderEpochs) {
          result.nextLeaderEpochs.set(key, epoch);
        }
        for (const partition of leaderResult.resetPartitions) {
          result.resetPartitions.push(partition);
        }
      }
    }
    return result;
  }

  protected processFetchPartitionResponse(
    requested: AssignedFetchPartition,
    partitionResponse: KafkaDecodedFetchPartitionResponse,
    fetchBrokerId: number,
    assignmentRevision: number,
    seekRevisionsAtFetch: ReadonlyMap<string, number>,
    result: KafkaConsumerBrokerFetchResult,
  ): boolean {
    const requestedKey = partitionKey(requested.topic, requested.partition);
    if (assignmentRevision !== this.assignmentRevision ||
      (this.seekRevisions.get(requestedKey) ?? 0) !== seekRevisionsAtFetch.get(requestedKey)) {
      return false;
    }
    if (partitionResponse.errorCode === offsetOutOfRange) {
      if (this.clearPreferredReadReplicaForResponse(requested, fetchBrokerId)) {
        return true;
      }
      result.resetPartitions.push({ topic: requested.topic, partition: requested.partition });
      return false;
    }
    if (partitionResponse.errorCode !== 0) {
      this.clearPreferredReadReplicaForResponse(requested, fetchBrokerId);
      throw brokerError(
        partitionResponse.errorCode,
        `Fetch for ${requested.topic} partition ${requested.partition}`,
      );
    }
    if (this.rebalancePending()) {
      return false;
    }
    if (partitionResponse.preferredReadReplica >= 0) {
      const refreshIntervalMs = this.client.getMetadataRefreshIntervalMs();
      this.preferredReadReplicas.set(requestedKey, {
        nodeId: partitionResponse.preferredReadReplica,
        expiresAt: refreshIntervalMs === 0
          ? Number.POSITIVE_INFINITY
          : performance.now() + refreshIntervalMs,
      });
    }
    const endOffset = this.isolationLevel === 'read_committed'
      ? partitionResponse.lastStableOffset
      : partitionResponse.highWatermark;
    if (endOffset >= 0n) {
      this.endOffsetsByPartition.set(requestedKey, endOffset);
    }
    if (partitionResponse.divergingEpoch) {
      result.nextOffsets.set(requestedKey, partitionResponse.divergingEpoch.endOffset);
      result.nextLeaderEpochs.set(requestedKey, partitionResponse.divergingEpoch.epoch);
      return false;
    }
    const records = partitionResponse.records;
    if (!records) {
      return false;
    }
    this.collectPartitionFetchRecords(requested, records, partitionResponse, result);
    return false;
  }

  protected collectPartitionFetchRecords(
    requested: AssignedFetchPartition,
    recordSet: Uint8Array,
    partitionResponse: KafkaDecodedFetchPartitionResponse,
    result: KafkaConsumerBrokerFetchResult,
  ): void {
    const decodedRecords = decodeRecordSetWithPosition(recordSet, { allowIncompleteLastBatch: true });
    const partitionKeyValue = partitionKey(requested.topic, requested.partition);
    const pendingAborted = [...(partitionResponse.abortedTransactions ?? [])]
      .sort((left, right) => {
        if (left.firstOffset < right.firstOffset) {
          return -1;
        }
        if (left.firstOffset > right.firstOffset) {
          return 1;
        }
        return 0;
      });
    const abortedProducerOffsets = this.abortedProducerOffsets.get(partitionKeyValue) ?? new Map<bigint, bigint>();
    const records: KafkaConsumerRecord[] = [];
    const cursor: KafkaConsumerFetchRecordCursor = { nextAborted: 0, nextRecord: 0 };
    for (const batch of decodedRecords.batches) {
      appendFetchedBatchRecords(
        requested,
        batch,
        decodedRecords.records,
        pendingAborted,
        abortedProducerOffsets,
        cursor,
        this.isolationLevel,
        records,
      );
    }
    if (records.length > 0) {
      // Kafka normally delivers ascending offsets. Preserve ordering for unusual batches too.
      for (let index = 1; index < records.length; index += 1) {
        if (records[index]!.offset < records[index - 1]!.offset) {
          records.sort(compareKafkaConsumerRecords);
          break;
        }
      }
      result.recordsByPartition.set(partitionKeyValue, records);
    }
    while (cursor.nextAborted < pendingAborted.length) {
      const aborted = pendingAborted[cursor.nextAborted];
      if (aborted) {
        abortedProducerOffsets.set(aborted.producerId, aborted.firstOffset);
      }
      cursor.nextAborted += 1;
    }
    if (abortedProducerOffsets.size > 0) {
      this.abortedProducerOffsets.set(partitionKeyValue, abortedProducerOffsets);
    } else {
      this.abortedProducerOffsets.delete(partitionKeyValue);
    }
    const nextOffset = decodedRecords.nextOffset ?? requested.fetchOffset;
    if (nextOffset <= requested.fetchOffset) {
      return;
    }
    result.nextOffsets.set(partitionKeyValue, nextOffset);
    let latestBatch: KafkaDecodedRecordSet['batches'][number] | undefined;
    let latestBatchEndOffset = requested.fetchOffset;
    for (const batch of decodedRecords.batches) {
      const batchEndOffset = batch.baseOffset + BigInt(batch.lastOffsetDelta) + 1n;
      if (batchEndOffset > latestBatchEndOffset) {
        latestBatch = batch;
        latestBatchEndOffset = batchEndOffset;
      }
    }
    if (latestBatch) {
      result.nextLeaderEpochs.set(partitionKeyValue, latestBatch.leaderEpoch);
    }
  }

  protected async fetchAssignedPartitionsWithCurrentMetadata(signal?: AbortSignal): Promise<KafkaConsumerFetchBatch> {
    const assignmentRevision = this.assignmentRevision;
    const activeAssignment: KafkaConsumerPartition[] = [];
    for (const [key, partition] of this.assignedFetchPartitions()) {
      if (!this.pausedPartitions.has(key) && !this.pendingPartitionFetches.has(key)) {
        activeAssignment.push(partition);
      }
    }
    if (activeAssignment.length === 0 || this.rebalancePending()) {
      return {
        ...emptyFetchResult(),
        assignmentRevision,
        seekRevisionsAtFetch: new Map(),
      };
    }
    const metadata = this.client.metadataSnapshot;
    if (!metadata) {
      throw new KafkaTransportError('Kafka metadata is unavailable to the consumer');
    }
    const metadataTopics = new Map(metadata.topics
      .filter((topic): topic is NamedKafkaMetadataTopic => topic.name !== null)
      .map((topic) => [topic.name, topic]));
    const { partitionsByBroker, seekRevisionsAtFetch } = this.groupAssignedFetchPartitionsByBroker(
      activeAssignment,
      metadata,
      metadataTopics,
    );

    const results = await Promise.all([...partitionsByBroker.values()].map(({ broker, partitions }) =>
      this.fetchPartitionsFromBroker(
        broker,
        partitions,
        metadata,
        metadataTopics,
        seekRevisionsAtFetch,
        assignmentRevision,
        signal,
      )));
    const applied = await this.applyBrokerFetchResults(results, seekRevisionsAtFetch, assignmentRevision, signal);
    if (assignmentRevision === this.assignmentRevision && applied.nextOffsets.size > 0 &&
      applied.nextOffsets.size < activeAssignment.length) {
      for (const { partitions } of partitionsByBroker.values()) {
        this.rotateFetchOrder(partitions, applied.nextOffsets);
      }
    }
    return { ...applied, assignmentRevision, seekRevisionsAtFetch };
  }

  private assignedFetchPartitions(): ReadonlyMap<string, KafkaConsumerPartition> {
    if (this.fetchOrderRevision !== this.assignmentRevision || this.fetchOrder.size !== this.currentAssignment.length) {
      this.fetchOrder.clear();
      for (const partition of this.currentAssignment) {
        this.fetchOrder.set(partitionKey(partition.topic, partition.partition), partition);
      }
      this.fetchOrderRevision = this.assignmentRevision;
    }
    return this.fetchOrder;
  }

  private rotateFetchOrder(partitions: readonly AssignedFetchPartition[], nextOffsets: ReadonlyMap<string, bigint>): void {
    // A broker can spend its entire Fetch budget on the first nonempty partition.
    // Rotate the head even if it's idle. Grouping by topic can otherwise keep
    // putting a busy sibling ahead of a waiting partition on another topic.
    for (const requested of partitions) {
      const key = partitionKey(requested.topic, requested.partition);
      if (requested !== partitions[0] && !nextOffsets.has(key) &&
        this.endOffsetsByPartition.get(key) !== requested.fetchOffset) {
        continue;
      }
      const assigned = this.fetchOrder.get(key)!;
      this.fetchOrder.delete(key);
      this.fetchOrder.set(key, assigned);
    }
  }

  /** @internal */
  protected override clearPartitionState(): void {
    super.clearPartitionState();
    this.fetchOrder.clear();
    this.fetchOrderRevision = -1;
    this.pendingPartitionFetches.clear();
    this.preferredReadReplicas.clear();
    this.nextPollPartitionKey = undefined;
  }

  private discardStalePartitionFetches(): void {
    const assignedKeys = this.assignedFetchPartitions();
    for (const [key, buffered] of this.pendingPartitionFetches) {
      if (buffered.assignmentRevision !== this.assignmentRevision || !assignedKeys.has(key) ||
        buffered.seekRevision !== (this.seekRevisions.get(key) ?? 0)) {
        this.pendingPartitionFetches.delete(key);
      }
    }
    for (const key of this.preferredReadReplicas.keys()) {
      if (!assignedKeys.has(key)) {
        this.preferredReadReplicas.delete(key);
      }
    }
  }

  private bufferFetchedPartitions(batch: KafkaConsumerFetchBatch): void {
    if (batch.assignmentRevision !== this.assignmentRevision) {
      return;
    }
    const { recordsByPartition } = batch;
    const keys = new Set([
      ...recordsByPartition.keys(),
      ...batch.nextOffsets.keys(),
      ...batch.nextLeaderEpochs.keys(),
    ]);
    const assignedKeys = this.assignedFetchPartitions();
    for (const key of keys) {
      const seekRevision = batch.seekRevisionsAtFetch.get(key);
      if (!assignedKeys.has(key) || seekRevision === undefined ||
        seekRevision !== (this.seekRevisions.get(key) ?? 0) || this.pendingPartitionFetches.has(key)) {
        continue;
      }
      const records = recordsByPartition.get(key) ?? [];
      const nextOffset = batch.nextOffsets.get(key);
      const nextLeaderEpoch = batch.nextLeaderEpochs.get(key);
      if (records.length === 0 && nextOffset === undefined && nextLeaderEpoch === undefined) {
        continue;
      }
      this.pendingPartitionFetches.set(key, {
        records,
        nextRecordIndex: 0,
        nextOffset,
        nextLeaderEpoch,
        assignmentRevision: batch.assignmentRevision,
        seekRevision,
      });
    }
  }

  // Fetch idle partitions too, but let the caller drain ready records immediately.
  private hasBufferedRecords(): boolean {
    for (const [key, buffered] of this.pendingPartitionFetches) {
      if (!this.pausedPartitions.has(key) && buffered.nextRecordIndex < buffered.records.length) {
        return true;
      }
    }
    return false;
  }

  private takeRoundRobinRecords(partitions: readonly PollPartition[], initialIndex: number): KafkaConsumerRecord[] {
    const partitionCount = partitions.length;
    if (partitionCount === 1) {
      const [, cursor] = partitions[0]!;
      const end = Math.min(cursor.nextRecordIndex + this.maxPollRecords, cursor.records.length);
      // Only the prefix before nextRecordIndex can contain released entries.
      const records = cursor.records.slice(cursor.nextRecordIndex, end) as KafkaConsumerRecord[];
      cursor.nextRecordIndex = end;
      return records;
    }
    if (partitionCount === 2) {
      const [firstKey, first] = partitions[initialIndex]!;
      const [secondKey, second] = partitions[1 - initialIndex]!;
      const firstAvailable = first.records.length - first.nextRecordIndex;
      const secondAvailable = second.records.length - second.nextRecordIndex;
      const count = Math.min(this.maxPollRecords, firstAvailable + secondAvailable);
      // Alternate starting with first, then give any unused turns to the other partition.
      const firstCount = Math.min(firstAvailable, Math.max(Math.ceil(count / 2), count - secondAvailable));
      const secondCount = count - firstCount;
      this.nextPollPartitionKey = firstCount > secondCount ? secondKey : firstKey;

      // Preserve the same output ordering as the general range sort below.
      const firstBeforeSecond = compareKafkaConsumerRecords(
        first.records[first.nextRecordIndex]!,
        second.records[second.nextRecordIndex]!,
      ) <= 0;
      const records = new Array<KafkaConsumerRecord>(count);
      const firstStart = firstBeforeSecond ? 0 : secondCount;
      const secondStart = firstBeforeSecond ? firstCount : 0;
      for (let i = 0; i < firstCount; i += 1) {
        records[firstStart + i] = first.records[first.nextRecordIndex + i]!;
      }
      for (let i = 0; i < secondCount; i += 1) {
        records[secondStart + i] = second.records[second.nextRecordIndex + i]!;
      }
      first.nextRecordIndex += firstCount;
      second.nextRecordIndex += secondCount;
      return records;
    }
    const nextActive = new Uint32Array(partitionCount);
    for (let index = 0; index < partitionCount; index += 1) {
      nextActive[index] = (index + 1) % partitionCount;
    }
    // Count each partition's share of this poll before copying any records.
    const selected: { cursor: BufferedKafkaConsumerPartitionFetch; start: number }[] = [];
    let count = 0;
    let activeCount = partitionCount;
    let index = initialIndex;
    let previous = initialIndex === 0 ? partitionCount - 1 : initialIndex - 1;
    let last = initialIndex;
    while (count < this.maxPollRecords && activeCount > 0) {
      const [, cursor] = partitions[index]!;
      // Every nonempty partition gets one turn before any gets a second.
      if (count < partitionCount) {
        selected.push({ cursor, start: cursor.nextRecordIndex });
      }
      cursor.nextRecordIndex += 1;
      count += 1;
      last = index;
      if (cursor.nextRecordIndex === cursor.records.length) {
        nextActive[previous] = nextActive[index]!;
        activeCount -= 1;
      } else {
        previous = index;
      }
      index = nextActive[index]!;
    }
    this.nextPollPartitionKey = partitions[(last + 1) % partitionCount]![0];
    // Each partition is already in offset order. Sort only the selected ranges.
    selected.sort((a, b) => compareKafkaConsumerRecords(a.cursor.records[a.start]!, b.cursor.records[b.start]!));
    const records = new Array<KafkaConsumerRecord>(count);
    let output = 0;
    for (const { cursor, start } of selected) {
      for (let i = start; i < cursor.nextRecordIndex; i += 1) {
        records[output++] = cursor.records[i]!;
      }
    }
    return records;
  }

  private collectPolledRecords(timestampOrder = false, iterating = false): readonly KafkaConsumerRecord[] {
    // Select the batch with independent cursors. An iterator consumes only its first
    // record here, leaving the rest in the shared buffers until each next() call.
    const availablePartitions: PollPartition[] = [];
    for (const [key, buffered] of this.pendingPartitionFetches) {
      if (buffered.nextRecordIndex === buffered.records.length) {
        this.advancePartition(key, buffered, buffered.nextRecordIndex);
      } else if (!this.pausedPartitions.has(key)) {
        availablePartitions.push([key, { ...buffered }]);
      }
    }
    if (availablePartitions.length === 0) {
      return [];
    }
    availablePartitions.sort(([left], [right]) => left.localeCompare(right));
    const initialIndex = this.nextPollPartitionKey === undefined
      ? 0
      : Math.max(0, availablePartitions.findIndex(([key]) => key === this.nextPollPartitionKey));
    this.nextPollPartitionKey = availablePartitions[initialIndex]![0];
    let polledRecords: KafkaConsumerRecord[];
    if (timestampOrder) {
      if (this.hasUnfetchedTimestampHead()) {
        return [];
      }
      polledRecords = takeTimestampOrderedRecords(availablePartitions, this.maxPollRecords, this.endOffsetsByPartition);
    } else {
      polledRecords = this.takeRoundRobinRecords(availablePartitions, initialIndex);
    }
    if (iterating) {
      const first = polledRecords[0];
      if (first) {
        const key = partitionKey(first.topic, first.partition);
        const buffered = this.pendingPartitionFetches.get(key)!;
        this.advancePartition(key, buffered, buffered.nextRecordIndex + 1);
      }
    } else {
      for (const [key, cursor] of availablePartitions) {
        const buffered = this.pendingPartitionFetches.get(key)!;
        if (cursor.nextRecordIndex > buffered.nextRecordIndex) {
          this.advancePartition(key, buffered, cursor.nextRecordIndex);
        }
      }
    }
    return polledRecords;
  }

  private advancePartition(key: string, buffered: BufferedKafkaConsumerPartitionFetch, end: number): void {
    const lastReturned = buffered.records[end - 1];
    buffered.records.fill(undefined, buffered.nextRecordIndex, end);
    buffered.nextRecordIndex = end;
    const exhausted = end === buffered.records.length;
    if (exhausted && buffered.nextOffset !== undefined) {
      this.positions.set(key, buffered.nextOffset);
    } else if (lastReturned) {
      this.positions.set(key, lastReturned.offset + 1n);
    }
    if (exhausted && buffered.nextLeaderEpoch !== undefined) {
      this.positionLeaderEpochs.set(key, buffered.nextLeaderEpoch);
    } else if (lastReturned) {
      this.positionLeaderEpochs.set(key, lastReturned.leaderEpoch);
    }
    if (exhausted) {
      this.pendingPartitionFetches.delete(key);
    } else if (end >= minimumBufferedRecordsBeforeCompaction && end * 2 >= buffered.records.length) {
      buffered.records = buffered.records.slice(end);
      buffered.nextRecordIndex = 0;
    }
  }

  private hasUnfetchedTimestampHead(): boolean {
    return this.currentAssignment.some(({ topic, partition }) => {
      const key = partitionKey(topic, partition);
      if (this.pausedPartitions.has(key)) {
        return false;
      }
      const buffered = this.pendingPartitionFetches.get(key);
      if (buffered && buffered.nextRecordIndex < buffered.records.length) {
        return false;
      }
      const nextOffset = buffered?.nextOffset ?? this.positions.get(key);
      const endOffset = this.endOffsetsByPartition.get(key);
      // Fetch a lagging partition's head before comparing it with other partitions.
      return nextOffset !== undefined && endOffset !== undefined && nextOffset < endOffset;
    });
  }
}
