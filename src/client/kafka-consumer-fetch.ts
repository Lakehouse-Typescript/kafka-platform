import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import type { KafkaBroker, KafkaMetadata } from '../protocol/metadata.js';
import { brokerError, decodeFetchResponse, encodeFetchRequest, fetchApiKey } from '../protocol/consumer.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';
import { appendFetchedBatchRecords, compareKafkaConsumerRecords, groupAssignedFetchPartitions, partitionKey, retriableFetchErrorCodes, throwIfAborted, waitForAbort } from './kafka-consumer-shared.js';
import type { AssignedFetchPartition, KafkaConsumerBrokerFetchResult, KafkaConsumerFetchRecordCursor, KafkaConsumerPartition, KafkaConsumerPollOptions, KafkaConsumerRecord, KafkaDecodedFetchPartitionResponse, KafkaDecodedRecordSet, NamedKafkaMetadataTopic } from './kafka-consumer-shared.js';
import { KafkaConsumerOffsets } from './kafka-consumer-offsets.js';
import { performance } from 'node:perf_hooks';

export abstract class KafkaConsumerFetch extends KafkaConsumerOffsets {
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
    const { signal } = options;
    this.assertOpen();
    if (this.rebalanceCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot poll while a rebalance callback is running');
    }
    const operation = this.pollQueue.then(async () => {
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
        return await this.fetchAssignedPartitions(signal);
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
    });
    this.pollQueue = operation.then(() => undefined, () => undefined);
    return operation;
  }

  async *records(options: KafkaConsumerPollOptions = {}): AsyncGenerator<KafkaConsumerRecord> {
    while (!this.closed && !this.closing) {
      let polled: readonly KafkaConsumerRecord[];
      try {
        polled = await this.poll(options);
      } catch (cause) {
        if (this.closed || this.closing) {
          return;
        }
        throw cause;
      }
      for (const record of polled) {
        yield record;
      }
    }
  }

  [Symbol.asyncIterator](): AsyncGenerator<KafkaConsumerRecord> {
    return this.records();
  }

  protected async fetchAssignedPartitions(signal?: AbortSignal): Promise<readonly KafkaConsumerRecord[]> {
    try {
      return await this.fetchAssignedPartitionsWithCurrentMetadata(signal);
    } catch (cause) {
      throwIfAborted(signal);
      if (!(cause instanceof KafkaTransportError) &&
        (!(cause instanceof KafkaBrokerError) || !retriableFetchErrorCodes.has(cause.errorCode))) {
        throw cause;
      }
      await waitForAbort(
        this.client.fetchMetadata([...new Set(this.currentAssignment.map(({ topic }) => topic))]),
        signal,
      );
      return this.fetchAssignedPartitionsWithCurrentMetadata(signal);
    }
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
    const seekRevisionsAtFetch = new Map<string, number>();
    for (const partition of activeAssignment) {
      const metadataTopic = metadataTopics.get(partition.topic);
      const partitionMetadata = metadataTopic?.partitions.find(({ partitionIndex }) =>
        partitionIndex === partition.partition);
      if (!partitionMetadata || partitionMetadata.leaderId < 0) {
        throw new KafkaBrokerError(5, `Kafka topic ${partition.topic} partition ${partition.partition} has no leader`, {
          topic: partition.topic,
          partition: partition.partition,
        });
      }
      const broker = brokers.get(partitionMetadata.leaderId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partitionMetadata.leaderId}`);
      }
      const key = partitionKey(partition.topic, partition.partition);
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
        currentLeaderEpoch: partitionMetadata.leaderEpoch ?? -1,
        lastFetchedEpoch: this.positionLeaderEpochs.get(key) ?? -1,
      });
      partitionsByBroker.set(broker.nodeId, entry);
    }
    return { partitionsByBroker, seekRevisionsAtFetch };
  }

  protected async applyBrokerFetchResults(
    results: readonly KafkaConsumerBrokerFetchResult[],
    seekRevisionsAtFetch: ReadonlyMap<string, number>,
    assignmentRevision: number,
    signal?: AbortSignal,
  ): Promise<readonly KafkaConsumerRecord[]> {
    if (assignmentRevision !== this.assignmentRevision) {
      return [];
    }
    const resetPartitions = results.flatMap(({ resetPartitions: reset }) => reset);
    const resetOffsets = resetPartitions.length > 0
      ? await this.fetchResetPositions(resetPartitions, signal)
      : new Map<string, bigint>();
    if (assignmentRevision !== this.assignmentRevision) {
      return [];
    }
    const assignedKeys = new Set(this.currentAssignment.map(({ topic, partition }) =>
      partitionKey(topic, partition)));
    for (const [key, offset] of resetOffsets) {
      if (assignedKeys.has(key) &&
        (this.seekRevisions.get(key) ?? 0) === seekRevisionsAtFetch.get(key)) {
        this.positions.set(key, offset);
        this.positionLeaderEpochs.set(key, -1);
      }
    }
    for (const result of results) {
      for (const [key, offset] of result.nextOffsets) {
        if (assignedKeys.has(key) &&
          (this.seekRevisions.get(key) ?? 0) === seekRevisionsAtFetch.get(key)) {
          this.positions.set(key, offset);
        }
      }
      for (const [key, leaderEpoch] of result.nextLeaderEpochs) {
        if (assignedKeys.has(key) &&
          (this.seekRevisions.get(key) ?? 0) === seekRevisionsAtFetch.get(key)) {
          this.positionLeaderEpochs.set(key, leaderEpoch);
        }
      }
    }
    return results.flatMap(({ records }) => records)
      .filter(({ topic, partition }) => {
        const key = partitionKey(topic, partition);
        return assignedKeys.has(key) &&
          (this.seekRevisions.get(key) ?? 0) === seekRevisionsAtFetch.get(key);
      })
      .sort(compareKafkaConsumerRecords);
  }

  protected async fetchPartitionsFromBroker(
    broker: KafkaBroker,
    partitions: readonly AssignedFetchPartition[],
    metadata: KafkaMetadata,
    metadataTopics: ReadonlyMap<string, NamedKafkaMetadataTopic>,
    seekRevisionsAtFetch: ReadonlyMap<string, number>,
    signal?: AbortSignal,
  ): Promise<KafkaConsumerBrokerFetchResult> {
    const topics = groupAssignedFetchPartitions(partitions);
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      broker,
      fetchApiKey,
      { minimum: 4, maximum: 18 },
      (version) => encodeFetchRequest(version, {
        maxWaitMs: this.fetchMaxWaitMs,
        minBytes: this.fetchMinBytes,
        maxBytes: this.fetchMaxBytes,
        isolationLevel: this.isolationLevel === 'read_committed' ? 1 : 0,
        clusterId: metadata.clusterId ?? null,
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
    const decoded = decodeFetchResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      throw brokerError(decoded.errorCode, 'Fetch');
    }
    const result: KafkaConsumerBrokerFetchResult = {
      records: [],
      nextOffsets: new Map(),
      nextLeaderEpochs: new Map(),
      resetPartitions: [],
    };
    for (const requested of partitions) {
      const topicId = metadataTopics.get(requested.topic)?.topicId;
      const topicResponse = decoded.topics.find(({ name, topicId: responseTopicId }) =>
        name === requested.topic || (topicId !== undefined && responseTopicId === topicId));
      const partitionResponse = topicResponse?.partitions.find(({ partitionIndex }) =>
        partitionIndex === requested.partition);
      if (!partitionResponse) {
        throw new KafkaProtocolError(`Fetch response omitted ${requested.topic} partition ${requested.partition}`);
      }
      this.processFetchPartitionResponse(requested, partitionResponse, seekRevisionsAtFetch, result);
    }
    return result;
  }

  protected processFetchPartitionResponse(
    requested: AssignedFetchPartition,
    partitionResponse: KafkaDecodedFetchPartitionResponse,
    seekRevisionsAtFetch: ReadonlyMap<string, number>,
    result: KafkaConsumerBrokerFetchResult,
  ): void {
    const requestedKey = partitionKey(requested.topic, requested.partition);
    if ((this.seekRevisions.get(requestedKey) ?? 0) !== seekRevisionsAtFetch.get(requestedKey)) {
      return;
    }
    if (partitionResponse.errorCode === 1) {
      result.resetPartitions.push({ topic: requested.topic, partition: requested.partition });
      return;
    }
    if (partitionResponse.errorCode !== 0) {
      throw brokerError(
        partitionResponse.errorCode,
        `Fetch for ${requested.topic} partition ${requested.partition}`,
      );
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
      return;
    }
    const records = partitionResponse.records;
    if (!records) {
      return;
    }
    this.collectPartitionFetchRecords(requested, records, partitionResponse, result);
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
        result.records,
      );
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

  protected async fetchAssignedPartitionsWithCurrentMetadata(signal?: AbortSignal): Promise<readonly KafkaConsumerRecord[]> {
    const activeAssignment = this.currentAssignment.filter(({ topic, partition }) =>
      !this.pausedPartitions.has(partitionKey(topic, partition)));
    if (activeAssignment.length === 0) {
      return [];
    }
    const assignmentRevision = this.assignmentRevision;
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
        signal,
      )));
    return this.applyBrokerFetchResults(results, seekRevisionsAtFetch, assignmentRevision, signal);
  }
}
