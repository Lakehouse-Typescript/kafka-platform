import { brokerNotAvailable, duplicateSequenceNumber, kafkaErrorNames as brokerErrorNames, leaderNotAvailable, notController, requestTimedOut, unknownTopicOrPartition } from '../protocol/error-codes.js';
import { KafkaBrokerError, KafkaDeliveryTimeoutError, KafkaProducerBufferFullError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { negotiateApiVersion } from '../protocol/api-versions.js';
import { type KafkaBroker, type KafkaMetadata, type KafkaPartitionMetadata } from '../protocol/metadata.js';
import type { KafkaResponse } from '../network/kafka-connection.js';
import { decodeProduceResponse, encodeProduceRequest, encodeRecordBatch, produceApiKey, produceApiMaxVersion, produceApiMaxVersionBeforeTransactionV2, produceApiVersion, type KafkaProduceMessage, type KafkaProducePartitionResponse } from '../protocol/produce.js';
import { decodeInitProducerIdResponse, encodeInitProducerIdRequest, initProducerIdApiKey, initProducerIdApiMaxVersion, initProducerIdApiMinVersion } from '../protocol/producer-id.js';
import { KafkaBrokerConnectionError, estimateProduceMessagePayloadBytes, estimatedProduceBatchHeaderBytes, estimatedProduceRecordOverheadBytes, estimatedProduceRequestOverheadBytes, isKafkaCoordinatorError, isRetriableIdempotentError, retryableProduceErrors, snapshotProduceMessages, topicMetadataRetryIntervalMs } from './kafka-client-shared.js';
import type { BufferedProduceCall, KafkaRecordMetadata, KafkaSendOptions, PendingIdempotentBatch } from './kafka-client-shared.js';
import { KafkaClientConnection } from './kafka-client-connection.js';
import { performance } from 'node:perf_hooks';

type ProduceTopicMetadata = KafkaMetadata['topics'][number];

const maxConcurrentIdempotentBrokers = 5;
const estimatedBufferedRecordOverheadBytes = 64;

interface ProducePartitionBatch {
  readonly partition: number;
  readonly messages: readonly KafkaProduceMessage[];
}

interface ProduceBrokerBatch {
  readonly broker: KafkaBroker;
  readonly partitions: ProducePartitionBatch[];
}

interface ProducePartitionResult {
  readonly partition: number;
  readonly errorCode: number;
  readonly baseOffset: bigint | null;
}

interface ProduceBrokerResult {
  readonly partitions: readonly ProducePartitionBatch[];
  readonly results: readonly ProducePartitionResult[];
  readonly retry: Error | undefined;
}

interface ProduceRetryState {
  currentMetadata: KafkaMetadata;
  pendingPartitions: Map<number, KafkaProduceMessage[]>;
  readonly resultsByPartition: Map<number, KafkaRecordMetadata>;
  lastRetriableError: Error | undefined;
}

interface ProduceRequestPlan {
  readonly requestsByBroker: Map<number, ProduceBrokerBatch>;
  readonly retryPartitions: Map<number, KafkaProduceMessage[]>;
  readonly lastRetriableError: Error | undefined;
}

interface IdempotentBrokerQueue {
  readonly entries: [number, KafkaProduceMessage[]][];
  next: number;
}

export abstract class KafkaClientProducer extends KafkaClientConnection {
  private readonly unavailableProduceLeaders = new WeakMap<readonly KafkaPartitionMetadata[], boolean>();
  private readonly producerPreparationTails = new Map<string, Promise<void>>();
  private producerBufferedBytes = 0;

  async send(options: KafkaSendOptions): Promise<readonly KafkaRecordMetadata[]> {
    this.closeController.signal.throwIfAborted();
    const deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs;
    const timeoutMs = this.validateSendOptions(options);
    const { bufferedBytes, binaryBytes } = this.reserveProducerBuffer(options.messages);
    let snapshot: KafkaSendOptions;
    try {
      snapshot = { ...options, messages: snapshotProduceMessages(options.messages, binaryBytes) };
    } catch (cause) {
      this.producerBufferedBytes -= bufferedBytes;
      throw cause;
    }
    const preparation = this.reserveProducerPreparation(options.topic);
    const operation = this.lingerMs > 0
      ? this.sendBuffered(snapshot, timeoutMs, deliveryDeadlineMs, preparation)
      : this.sendUnbuffered(snapshot, timeoutMs, deliveryDeadlineMs, preparation);
    const completion = operation.then(() => undefined, (cause: unknown) => {
      if (this.transactionalId !== undefined && this.transactionActive) {
        this.transactionFailure ??= cause instanceof Error ? cause : new Error(String(cause));
      }
    });
    this.pendingSends.add(completion);
    void completion.then(() => {
      this.producerBufferedBytes -= bufferedBytes;
      this.pendingSends.delete(completion);
    });
    try {
      return await operation;
    } catch (cause) {
      throw this.deliveryFailure(cause, deliveryDeadlineMs);
    }
  }

  private deliveryFailure(cause: unknown, deadlineMs: number): unknown {
    // Keep the original errors inside the retry and transaction state machines.
    if (cause instanceof KafkaDeliveryTimeoutError || this.closeController.signal.aborted ||
        Date.now() < deadlineMs || !(cause instanceof Error)) return cause;
    return isRetriableIdempotentError(cause) ||
      (cause instanceof KafkaBrokerError && retryableProduceErrors.has(cause.errorCode))
      ? new KafkaDeliveryTimeoutError(this.deliveryTimeoutMs, cause)
      : cause;
  }

  private reserveProducerBuffer(messages: readonly KafkaProduceMessage[]) {
    const reservation = { bufferedBytes: estimatedProduceRequestOverheadBytes, binaryBytes: 0 };
    for (const message of messages) {
      reservation.bufferedBytes += estimatedBufferedRecordOverheadBytes +
        estimateProduceMessagePayloadBytes(message, reservation);
    }
    const available = this.bufferMemoryBytes - this.producerBufferedBytes;
    if (reservation.bufferedBytes > available) {
      throw new KafkaProducerBufferFullError(reservation.bufferedBytes, available);
    }
    this.producerBufferedBytes += reservation.bufferedBytes;
    return reservation;
  }

  private reserveProducerPreparation(topic: string): { readonly previous: Promise<void>; readonly release: () => void } {
    const previous = this.producerPreparationTails.get(topic) ?? Promise.resolve();
    let release!: () => void;
    const current = new Promise<void>((resolve) => { release = resolve; });
    this.producerPreparationTails.set(topic, current);
    void current.then(() => {
      if (this.producerPreparationTails.get(topic) === current) {
        this.producerPreparationTails.delete(topic);
      }
    });
    return { previous, release };
  }

  private async sendUnbuffered(
    options: KafkaSendOptions,
    timeoutMs: number,
    deliveryDeadlineMs: number,
    preparation: { readonly previous: Promise<void>; readonly release: () => void },
  ): Promise<readonly KafkaRecordMetadata[]> {
    try {
      await preparation.previous;
      await this.connectForDeliveryDeadline(deliveryDeadlineMs);
      this.onProducerQueueTime(0);
      if (this.usesIdempotentProduce(options)) {
        const operation = this.sendImmediately(options, timeoutMs, false, deliveryDeadlineMs, true);
        preparation.release();
        return await operation;
      }
      const { recordsByPartition, metadata } = await this.preparePartitionedProduce(options, deliveryDeadlineMs);
      const operation = this.retryNonIdempotentProduce(
        options, timeoutMs, options.acks ?? -1, recordsByPartition, metadata, deliveryDeadlineMs,
      );
      preparation.release();
      return await operation;
    } finally {
      preparation.release();
    }
  }

  async flush(): Promise<void> {
    const sends = [...this.pendingSends];
    const sendTail = this.idempotentSendTail;
    await Promise.all(this.bufferedSendPreparations);
    try {
      await this.flushPendingBufferedProduceBatch();
    } finally {
      await Promise.all(sends);
      await sendTail;
    }
  }

  protected validateSendOptions(options: KafkaSendOptions): number {
    if (!options.topic || options.topic.length > 249) {
      throw new KafkaProtocolError('Kafka topic name must contain between 1 and 249 characters');
    }
    if (options.messages.length === 0) {
      throw new KafkaProtocolError('At least one Kafka record is required');
    }
    const acks = options.acks ?? -1;
    if (acks !== 0 && acks !== 1 && acks !== -1) {
      throw new KafkaProtocolError('Kafka producer acknowledgements must be 0, 1, or -1');
    }
    const timeoutMs = options.timeoutMs ?? this.requestTimeoutMs;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Produce timeout must be a non-negative INT32');
    }
    if (this.usesIdempotentProduce(options)) {
      if (acks !== -1) {
        throw new KafkaProtocolError('Idempotent Kafka produce requires acks=-1');
      }
      if (this.transactionalId !== undefined && !this.transactionActive) {
        throw new KafkaProtocolError('Begin a Kafka transaction before sending transactional records');
      }
      if (this.transactionPreparing) {
        throw new KafkaProtocolError('A Kafka transaction is being prepared');
      }
      if (this.transactionEnding) {
        throw new KafkaProtocolError('A Kafka transaction is being completed');
      }
      if (this.transactionPrepared) {
        throw new KafkaProtocolError('A prepared Kafka transaction only allows commit, abort, or completion');
      }
      if (this.transactionFailure) {
        throw this.transactionFailure;
      }
    }
    return timeoutMs;
  }

  private usesIdempotentProduce(options: KafkaSendOptions): boolean {
    if (this.transactionalId !== undefined) {
      return true;
    }
    const acks = options.acks ?? -1;
    return this.idempotent && (acks === -1 || this.idempotentExplicitlyEnabled);
  }

  protected async sendIdempotentImmediately(
    options: KafkaSendOptions,
    timeoutMs: number,
    alreadySerialized: boolean,
    deliveryDeadlineMs: number,
  ): Promise<readonly KafkaRecordMetadata[]> {
    const acks = options.acks ?? -1;
    if (acks !== -1) {
      throw new KafkaProtocolError('Idempotent Kafka produce requires acks=-1');
    }
    if (this.transactionalId !== undefined && !this.transactionActive) {
      throw new KafkaProtocolError('Begin a Kafka transaction before sending transactional records');
    }
    if (this.transactionPrepared) {
      throw new KafkaProtocolError('A prepared Kafka transaction only allows commit, abort, or completion');
    }
    if (this.transactionFailure) {
      throw this.transactionFailure;
    }
    if (alreadySerialized) {
      return this.sendIdempotently(options, timeoutMs, deliveryDeadlineMs);
    }
    const operation = this.idempotentSendTail.then(async () => {
      try {
        return await this.sendIdempotently(options, timeoutMs, deliveryDeadlineMs);
      } catch (cause) {
        if (this.transactionalId !== undefined) {
          this.transactionFailure = cause instanceof Error ? cause : new Error(String(cause));
        }
        throw cause;
      }
    });
    this.idempotentSendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  protected groupProduceMessagesByPartition(
    options: KafkaSendOptions,
    partitions: readonly KafkaPartitionMetadata[],
  ): Map<number, KafkaProduceMessage[]> {
    const recordsByPartition = new Map<number, KafkaProduceMessage[]>();
    const selectPartition = this.createPartitionSelector(partitions, options.topic);
    for (const message of options.messages) {
      const partition = selectPartition(message);
      const records = recordsByPartition.get(partition.partitionIndex) ?? [];
      records.push(message);
      recordsByPartition.set(partition.partitionIndex, records);
    }
    return recordsByPartition;
  }

  protected async topicMetadataForProduce(options: KafkaSendOptions, deliveryDeadlineMs: number) {
    let metadata = await this.topicMetadata(options.topic, deliveryDeadlineMs);
    let partitionIndices: Set<number> | undefined;
    for (const { partition } of options.messages) {
      if (partition === undefined || !Number.isSafeInteger(partition) || partition < 0 ||
        metadata.partitions[partition]?.partitionIndex === partition) {
        continue;
      }
      partitionIndices ??= new Set(metadata.partitions.map(({ partitionIndex }) => partitionIndex));
      if (!partitionIndices.has(partition)) {
        // A topic can expand after the producer cached its metadata.
        metadata = await this.topicMetadata(options.topic, deliveryDeadlineMs, partition);
        break;
      }
    }
    const deadline = Math.min(deliveryDeadlineMs, Date.now() + this.requestTimeoutMs);
    while (this.hasUnavailableProduceLeader(metadata.partitions)) {
      const partitions = this.orderedPartitions(metadata.partitions);
      const hasLeader = partitions.some(({ errorCode, leaderId }) => errorCode === 0 && leaderId >= 0);
      const selectPartition = this.createPartitionSelector(partitions, options.topic);
      const needsLeader = options.messages.some((message) => {
        if (message.partition === undefined && message.key == null) {
          return !hasLeader;
        }
        try {
          return selectPartition(message).leaderId < 0;
        } catch (cause) {
          if (cause instanceof KafkaBrokerError && cause.errorCode === leaderNotAvailable) {
            return true;
          }
          throw cause;
        }
      });
      if (!needsLeader) {
        break;
      }
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        throw this.produceError(leaderNotAvailable, options.topic);
      }
      await this.waitForRetry(Math.min(topicMetadataRetryIntervalMs, remainingMs));
      const refreshTimeoutMs = deadline - Date.now();
      if (refreshTimeoutMs <= 0) {
        throw this.produceError(leaderNotAvailable, options.topic);
      }
      await this.refreshTopicMetadata(options.topic, deadline);
      metadata = await this.topicMetadata(options.topic, deliveryDeadlineMs);
    }
    return metadata;
  }

  private hasUnavailableProduceLeader(partitions: readonly KafkaPartitionMetadata[]): boolean {
    let unavailable = this.unavailableProduceLeaders.get(partitions);
    if (unavailable === undefined) {
      unavailable = partitions.some((partition) => partition.errorCode === leaderNotAvailable ||
        (partition.errorCode === 0 && partition.leaderId < 0));
      this.unavailableProduceLeaders.set(partitions, unavailable);
    }
    return unavailable;
  }

  protected createProduceMetadataInPartitionOrder(
    topic: string,
    partitionIndices: Iterable<number>,
    resultsByPartition: ReadonlyMap<number, KafkaRecordMetadata>,
  ): readonly KafkaRecordMetadata[] {
    return [...partitionIndices].map((partition) => {
      const result = resultsByPartition.get(partition);
      if (!result) {
        throw new KafkaProtocolError(`Kafka Produce response omitted ${topic} partition ${partition}`);
      }
      return result;
    });
  }

  protected async preparePartitionedProduce(
    options: KafkaSendOptions,
    deliveryDeadlineMs: number,
  ): Promise<{ readonly recordsByPartition: Map<number, KafkaProduceMessage[]>; readonly metadata: KafkaMetadata }> {
    const metadata = await this.topicMetadataForProduce(options, deliveryDeadlineMs);
    const partitions = this.orderedPartitions(metadata.partitions);
    if (partitions.length === 0) {
      throw new KafkaBrokerError(3, `Kafka topic ${options.topic} has no partitions`, { topic: options.topic });
    }
    const recordsByPartition = this.groupProduceMessagesByPartition(options, partitions);
    const currentMetadata = this.metadataValue;
    if (!currentMetadata) {
      throw new KafkaTransportError('Kafka metadata is unavailable for Produce');
    }
    return { recordsByPartition, metadata: currentMetadata };
  }

  protected async sendImmediately(
    options: KafkaSendOptions,
    timeoutMs: number,
    alreadySerialized = false,
    deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs,
    allowTransactionPreparing = false,
  ): Promise<readonly KafkaRecordMetadata[]> {
    this.closeController.signal.throwIfAborted();
    if (this.transactionPreparing && !allowTransactionPreparing) {
      throw new KafkaProtocolError('A Kafka transaction is being prepared');
    }
    if (this.usesIdempotentProduce(options)) {
      return this.sendIdempotentImmediately(options, timeoutMs, alreadySerialized, deliveryDeadlineMs);
    }
    const acks = options.acks ?? -1;
    const { recordsByPartition, metadata } = await this.preparePartitionedProduce(options, deliveryDeadlineMs);
    return this.retryNonIdempotentProduce(options, timeoutMs, acks, recordsByPartition, metadata, deliveryDeadlineMs);
  }

  private async retryNonIdempotentProduce(
    options: KafkaSendOptions,
    timeoutMs: number,
    acks: 0 | 1 | -1,
    recordsByPartition: ReadonlyMap<number, KafkaProduceMessage[]>,
    metadata: KafkaMetadata,
    deliveryDeadlineMs: number,
  ): Promise<readonly KafkaRecordMetadata[]> {
    const state: ProduceRetryState = {
      currentMetadata: metadata,
      pendingPartitions: new Map(recordsByPartition),
      resultsByPartition: new Map(),
      lastRetriableError: undefined,
    };
    for (let attempt = 0; state.pendingPartitions.size > 0; attempt += 1) {
      if (Date.now() >= deliveryDeadlineMs ||
        !await this.runNonIdempotentProduceAttempt(options, timeoutMs, acks, deliveryDeadlineMs, attempt, state)) {
        break;
      }
    }
    if (state.pendingPartitions.size > 0) {
      throw state.lastRetriableError ?? new KafkaTransportError('Kafka Produce delivery deadline expired');
    }
    return this.createProduceMetadataInPartitionOrder(options.topic, recordsByPartition.keys(), state.resultsByPartition);
  }

  private async runNonIdempotentProduceAttempt(
    options: KafkaSendOptions,
    timeoutMs: number,
    acks: 0 | 1 | -1,
    deliveryDeadlineMs: number,
    attempt: number,
    state: ProduceRetryState,
  ): Promise<boolean> {
    if (!await this.refreshProduceMetadataForRetry(options.topic, deliveryDeadlineMs, attempt, state)) {
      return false;
    }
    const topic = state.currentMetadata.topics.find((candidate) => candidate.name === options.topic);
    if (!topic) {
      state.lastRetriableError = this.produceError(unknownTopicOrPartition, options.topic);
      return this.waitBeforeProduceRetry(attempt, deliveryDeadlineMs);
    }
    if (topic.errorCode !== 0) {
      const cause = this.produceError(topic.errorCode, options.topic);
      if (!retryableProduceErrors.has(topic.errorCode)) {
        throw cause;
      }
      state.lastRetriableError = cause;
      return this.waitBeforeProduceRetry(attempt, deliveryDeadlineMs);
    }
    const plan = this.planProduceRequests(options, topic, state.currentMetadata, state.pendingPartitions);
    state.lastRetriableError = plan.lastRetriableError ?? state.lastRetriableError;
    const brokerResults = await Promise.all([...plan.requestsByBroker.values()].map((request) =>
      this.sendProduceBrokerBatch(options, topic, request, timeoutMs, acks, deliveryDeadlineMs)));
    this.collectProduceBrokerResults(options, acks, state.pendingPartitions, plan.retryPartitions,
      state.resultsByPartition, brokerResults, state);
    state.pendingPartitions = plan.retryPartitions;
    return state.pendingPartitions.size === 0 || this.waitBeforeProduceRetry(attempt, deliveryDeadlineMs);
  }

  private async refreshProduceMetadataForRetry(
    topic: string,
    deliveryDeadlineMs: number,
    attempt: number,
    state: ProduceRetryState,
  ): Promise<boolean> {
    if (attempt === 0) {
      return true;
    }
    const remainingMs = deliveryDeadlineMs - Date.now();
    if (remainingMs <= 0) {
      return false;
    }
    try {
      state.currentMetadata = await this.fetchMetadata([topic], Math.min(this.requestTimeoutMs, remainingMs));
      return true;
    } catch (cause) {
      state.lastRetriableError = cause instanceof Error
        ? cause
        : new KafkaTransportError('Kafka metadata refresh failed', { cause });
      return this.waitBeforeProduceRetry(attempt, deliveryDeadlineMs);
    }
  }

  private async waitBeforeProduceRetry(attempt: number, deliveryDeadlineMs: number): Promise<boolean> {
    const remainingMs = deliveryDeadlineMs - Date.now();
    if (remainingMs <= 0) {
      return false;
    }
    await this.waitForRetry(Math.min(25 * (attempt + 1), 250, remainingMs));
    return true;
  }

  private planProduceRequests(
    options: KafkaSendOptions,
    topic: ProduceTopicMetadata,
    metadata: KafkaMetadata,
    pendingPartitions: ReadonlyMap<number, readonly KafkaProduceMessage[]>,
  ): ProduceRequestPlan {
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const retryPartitions = new Map<number, KafkaProduceMessage[]>();
    const requestsByBroker = new Map<number, ProduceBrokerBatch>();
    let lastRetriableError: Error | undefined;
    for (const [partitionIndex, messages] of pendingPartitions) {
      const partition = this.partitionMetadata(topic.partitions, partitionIndex);
      if (!partition) {
        throw new KafkaProtocolError(`Kafka metadata omitted partition ${partitionIndex}`);
      }
      if (partition.errorCode !== 0) {
        const cause = this.produceError(partition.errorCode, options.topic, partitionIndex);
        if (!retryableProduceErrors.has(partition.errorCode)) {
          throw cause;
        }
        retryPartitions.set(partitionIndex, [...messages]);
        lastRetriableError = cause;
        continue;
      }
      if (partition.leaderId < 0) {
        retryPartitions.set(partitionIndex, [...messages]);
        lastRetriableError = this.produceError(5, options.topic, partitionIndex);
        continue;
      }
      const broker = brokers.get(partition.leaderId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partition.leaderId}`);
      }
      const request = requestsByBroker.get(broker.nodeId) ?? { broker, partitions: [] };
      request.partitions.push({ partition: partitionIndex, messages });
      requestsByBroker.set(broker.nodeId, request);
    }
    return { requestsByBroker, retryPartitions, lastRetriableError };
  }

  private requestProduce(
    broker: KafkaBroker,
    maximumVersion: number,
    bodyForVersion: (version: number) => Uint8Array,
    expectResponse: boolean,
    deliveryDeadlineMs: number,
  ) {
    return this.withProducerDeadline(deliveryDeadlineMs, (options) => this.requestToBrokerWithVersion(
      broker,
      produceApiKey,
      { minimum: produceApiVersion, maximum: maximumVersion },
      bodyForVersion,
      expectResponse,
      options,
    ));
  }

  private async sendProduceBrokerBatch(
    options: KafkaSendOptions,
    topic: ProduceTopicMetadata,
    request: ProduceBrokerBatch,
    timeoutMs: number,
    acks: 0 | 1 | -1,
    deliveryDeadlineMs: number,
  ): Promise<ProduceBrokerResult> {
    const { broker, partitions } = request;
    const remainingMs = deliveryDeadlineMs - Date.now();
    if (remainingMs <= 0) {
      return {
        partitions,
        results: [],
        retry: new KafkaTransportError('Kafka Produce delivery deadline expired'),
      };
    }
    try {
      const { response, apiVersion } = await this.requestProduce(
        broker,
        produceApiMaxVersion,
        (version) => encodeProduceRequest(version, {
          acks,
          timeoutMs,
          topics: [{
            name: options.topic,
            ...(topic.topicId === undefined ? {} : { topicId: topic.topicId }),
            partitions: partitions.map(({ partition, messages }) => ({
              partitionIndex: partition,
              records: messages,
              batchOptions: {
                compression: this.compression,
                compressionGzipLevel: this.compressionGzipLevel,
                compressionLz4Level: this.compressionLz4Level,
                compressionZstdLevel: this.compressionZstdLevel,
              },
            })),
          }],
        }, this.maxFrameBytes),
        acks !== 0,
        deliveryDeadlineMs,
      );
      if (acks === 0) {
        return {
          partitions,
          results: partitions.map(({ partition }) => ({ partition, errorCode: 0, baseOffset: null })),
          retry: undefined,
        };
      }
      if (!response) {
        throw new KafkaProtocolError('Kafka broker returned no Produce response');
      }
      return {
        partitions,
        results: this.decodeProducePartitionResults(options.topic, topic, partitions, apiVersion, response.body),
        retry: undefined,
      };
    } catch (cause) {
      if (cause instanceof KafkaBrokerConnectionError) {
        return { partitions, results: [], retry: cause };
      }
      throw cause;
    }
  }

  private decodeProducePartitionResults(
    topicName: string,
    topic: ProduceTopicMetadata,
    partitions: readonly ProducePartitionBatch[],
    apiVersion: number,
    responseBody: Uint8Array,
  ): ProducePartitionResult[] {
    const decoded = decodeProduceResponse(apiVersion, responseBody);
    this.onProducerThrottleTime(decoded.throttleTimeMs);
    const topicResponse = decoded.topics.find(({ name, topicId }) =>
      topic.topicId !== undefined && topicId !== undefined
        ? topicId === topic.topicId
        : name === topicName);
    const responsesByPartition = partitions.length > 1 && topicResponse
      ? new Map<number, KafkaProducePartitionResponse>(topicResponse.partitions.map((entry) => [entry.partitionIndex, entry]))
      : undefined;
    return partitions.map(({ partition }) => {
      const result = responsesByPartition === undefined
        ? topicResponse?.partitions.find(({ partitionIndex }) => partitionIndex === partition)
        : responsesByPartition.get(partition);
      if (!result) {
        throw new KafkaProtocolError(`Kafka Produce response omitted ${topicName} partition ${partition}`);
      }
      return { partition, errorCode: result.errorCode, baseOffset: result.baseOffset };
    });
  }

  private collectProduceBrokerResults(
    options: KafkaSendOptions,
    acks: 0 | 1 | -1,
    pendingPartitions: ReadonlyMap<number, readonly KafkaProduceMessage[]>,
    retryPartitions: Map<number, KafkaProduceMessage[]>,
    resultsByPartition: Map<number, KafkaRecordMetadata>,
    brokerResults: readonly ProduceBrokerResult[],
    state: ProduceRetryState,
  ): void {
    for (const brokerResult of brokerResults) {
      if (brokerResult.retry) {
        for (const { partition, messages } of brokerResult.partitions) {
          retryPartitions.set(partition, [...messages]);
        }
        state.lastRetriableError = brokerResult.retry;
        continue;
      }
      this.collectProducePartitionResults(options, acks, pendingPartitions, retryPartitions,
        resultsByPartition, brokerResult.results, state);
    }
  }

  private collectProducePartitionResults(
    options: KafkaSendOptions,
    acks: 0 | 1 | -1,
    pendingPartitions: ReadonlyMap<number, readonly KafkaProduceMessage[]>,
    retryPartitions: Map<number, KafkaProduceMessage[]>,
    resultsByPartition: Map<number, KafkaRecordMetadata>,
    results: readonly ProducePartitionResult[],
    state: ProduceRetryState,
  ): void {
    for (const result of results) {
      if (result.errorCode === 0) {
        resultsByPartition.set(result.partition, {
          topic: options.topic,
          partition: result.partition,
          baseOffset: result.baseOffset,
        });
        continue;
      }
      if (acks !== 0 && retryableProduceErrors.has(result.errorCode)) {
        retryPartitions.set(result.partition, [...(pendingPartitions.get(result.partition) ?? [])]);
        state.lastRetriableError = this.produceError(result.errorCode, options.topic, result.partition);
        continue;
      }
      throw this.produceError(result.errorCode, options.topic, result.partition);
    }
  }

  protected async enqueueBufferedSend(
    options: KafkaSendOptions,
    timeoutMs: number,
    deliveryDeadlineMs: number,
    onEnqueued: () => void,
  ): Promise<readonly KafkaRecordMetadata[]> {
    const metadata = await this.topicMetadataForProduce(options, deliveryDeadlineMs);
    this.closeController.signal.throwIfAborted();
    const partitions = this.orderedPartitions(metadata.partitions);
    if (partitions.length === 0) {
      throw new KafkaBrokerError(3, `Kafka topic ${options.topic} has no partitions`, {
        topic: options.topic,
      });
    }

    const selectPartition = this.createPartitionSelector(partitions, options.topic);
    const messages = options.messages.map((message) => {
      const selectedPartition = selectPartition(message);
      return { ...message, partition: selectedPartition.partitionIndex };
    });
    const enqueuedAt = performance.now();
    const estimatedBytesByPartition = new Map<number, number>();
    let estimatedBytes = 0;
    for (const message of messages) {
      const partition = message.partition;
      if (partition === undefined) {
        throw new KafkaProtocolError('Buffered Kafka record is missing its selected partition');
      }
      const payloadBytes = estimateProduceMessagePayloadBytes(message);
      estimatedBytes += estimatedProduceRequestOverheadBytes + payloadBytes;
      estimatedBytesByPartition.set(
        partition,
        (estimatedBytesByPartition.get(partition) ?? 0) + estimatedProduceRecordOverheadBytes + payloadBytes,
      );
    }
    const now = Date.now();
    if (now >= deliveryDeadlineMs) {
      throw new KafkaTransportError('Kafka Produce delivery deadline expired');
    }
    const acks = options.acks ?? -1;
    let batch = this.pendingBufferedProduceBatches.get(options.topic);
    if (batch && (batch.deliveryDeadlineMs <= now || batch.acks !== acks || batch.timeoutMs !== timeoutMs ||
      batch.estimatedBytes + estimatedBytes > this.maxFrameBytes)) {
      void this.flushPendingBufferedProduceBatch(options.topic).catch(() => undefined);
      batch = undefined;
    }

    let resolveCall!: (result: readonly KafkaRecordMetadata[]) => void;
    let rejectCall!: (cause: unknown) => void;
    const result = new Promise<readonly KafkaRecordMetadata[]>((resolve, reject) => {
      resolveCall = resolve;
      rejectCall = reject;
    });
    const call: BufferedProduceCall = { messages, enqueuedAt, resolve: resolveCall, reject: rejectCall };

    if (!batch) {
      let release!: () => void;
      const ready = new Promise<void>((resolve) => { release = resolve; });
      batch = {
        topic: options.topic,
        acks,
        timeoutMs,
        deliveryDeadlineMs,
        calls: [],
        ready,
        release,
        operation: Promise.resolve(),
        estimatedBytes: 0,
        estimatedBytesByPartition: new Map(),
        timer: undefined,
        cancelled: undefined,
      };
      const scheduledBatch = batch;
      const operation = this.idempotentSendTail.then(async () => {
        await scheduledBatch.ready;
        try {
          if (scheduledBatch.cancelled) {
            throw scheduledBatch.cancelled;
          }
          const calls = [...scheduledBatch.calls];
          const combinedMessages = calls.flatMap((pendingCall) => pendingCall.messages);
          const sendStartedAt = performance.now();
          for (const pendingCall of calls) {
            this.onProducerQueueTime(Math.max(0, sendStartedAt - pendingCall.enqueuedAt));
          }
          const produced = await this.sendImmediately({
            topic: scheduledBatch.topic,
            acks: scheduledBatch.acks,
            messages: combinedMessages,
          }, scheduledBatch.timeoutMs, true, scheduledBatch.deliveryDeadlineMs, true);
          const producedByPartition = new Map(produced.map((entry) => [entry.partition, entry]));
          const recordsBeforeCall = new Map<number, number>();
          for (const pendingCall of calls) {
            const recordsByPartition = new Map<number, number>();
            for (const message of pendingCall.messages) {
              if (message.partition === undefined) {
                throw new KafkaProtocolError('Buffered Kafka record is missing its selected partition');
              }
              recordsByPartition.set(
                message.partition,
                (recordsByPartition.get(message.partition) ?? 0) + 1,
              );
            }
            const callMetadata: KafkaRecordMetadata[] = [];
            for (const partition of recordsByPartition.keys()) {
              const baseMetadata = producedByPartition.get(partition);
              if (!baseMetadata) {
                throw new KafkaProtocolError(
                  `Kafka Produce response omitted ${scheduledBatch.topic} partition ${partition}`,
                );
              }
              const recordsBefore = recordsBeforeCall.get(partition) ?? 0;
              callMetadata.push({
                ...baseMetadata,
                baseOffset: baseMetadata.baseOffset === null
                  ? null
                  : baseMetadata.baseOffset + BigInt(recordsBefore),
              });
            }
            pendingCall.resolve(callMetadata);
            for (const [partition, count] of recordsByPartition) {
              recordsBeforeCall.set(partition, (recordsBeforeCall.get(partition) ?? 0) + count);
            }
          }
        } catch (cause) {
          if (this.transactionalId !== undefined) {
            this.transactionFailure = cause instanceof Error ? cause : new Error(String(cause));
          }
          const failure = this.deliveryFailure(cause, scheduledBatch.deliveryDeadlineMs);
          for (const pendingCall of scheduledBatch.calls) {
            pendingCall.reject(failure);
          }
          throw failure;
        } finally {
          if (scheduledBatch.timer !== undefined) {
            clearTimeout(scheduledBatch.timer);
            scheduledBatch.timer = undefined;
          }
        }
      });
      scheduledBatch.operation = operation;
      this.idempotentSendTail = operation.then(() => undefined, () => undefined);
      scheduledBatch.timer = setTimeout(() => {
        void this.flushPendingBufferedProduceBatch(scheduledBatch.topic).catch(() => undefined);
      }, Math.min(this.lingerMs, deliveryDeadlineMs - now));
      this.pendingBufferedProduceBatches.set(scheduledBatch.topic, scheduledBatch);
      batch = scheduledBatch;
    }

    batch.calls.push(call);
    batch.deliveryDeadlineMs = Math.min(batch.deliveryDeadlineMs, deliveryDeadlineMs);
    batch.estimatedBytes += estimatedBytes;
    let partitionLimitReached = false;
    for (const [partition, partitionBytes] of estimatedBytesByPartition) {
      const totalBytes = (batch.estimatedBytesByPartition.get(partition) ?? estimatedProduceBatchHeaderBytes) + partitionBytes;
      batch.estimatedBytesByPartition.set(partition, totalBytes);
      partitionLimitReached ||= totalBytes >= this.batchSizeBytes;
    }
    onEnqueued();
    if (batch.estimatedBytes >= this.maxFrameBytes || partitionLimitReached) {
      void this.flushPendingBufferedProduceBatch(options.topic).catch(() => undefined);
    }
    return result;
  }

  protected async sendBuffered(
    options: KafkaSendOptions,
    timeoutMs: number,
    deliveryDeadlineMs: number,
    turn: { readonly previous: Promise<void>; readonly release: () => void },
  ): Promise<readonly KafkaRecordMetadata[]> {
    let markPrepared!: () => void;
    const preparation = new Promise<void>((resolve) => { markPrepared = resolve; });
    this.bufferedSendPreparations.add(preparation);
    try {
      await turn.previous;
      await this.connectForDeliveryDeadline(deliveryDeadlineMs);
      return await this.enqueueBufferedSend(options, timeoutMs, deliveryDeadlineMs, () => {
        markPrepared();
        turn.release();
        this.bufferedSendPreparations.delete(preparation);
      });
    } finally {
      markPrepared();
      turn.release();
      this.bufferedSendPreparations.delete(preparation);
    }
  }

  protected flushPendingBufferedProduceBatch(topic?: string): Promise<void> {
    const target = topic === undefined ? undefined : this.pendingBufferedProduceBatches.get(topic);
    if (topic !== undefined && target === undefined) {
      return Promise.resolve();
    }
    const operations: Promise<void>[] = [];
    for (const [name, batch] of this.pendingBufferedProduceBatches) {
      this.pendingBufferedProduceBatches.delete(name);
      if (batch.timer !== undefined) {
        clearTimeout(batch.timer);
        batch.timer = undefined;
      }
      batch.release();
      operations.push(batch.operation);
      if (batch === target) {
        break;
      }
    }
    return topic === undefined
      ? Promise.all(operations).then(() => undefined)
      : target!.operation;
  }

  protected async sendIdempotently(
    options: KafkaSendOptions,
    timeoutMs: number,
    deliveryDeadlineMs: number,
  ): Promise<readonly KafkaRecordMetadata[]> {
    if (Date.now() >= deliveryDeadlineMs) {
      throw new KafkaTransportError('Idempotent Kafka produce delivery deadline expired');
    }
    await this.ensureProducerIdentity(deliveryDeadlineMs);
    await this.flushPendingIdempotentBatches();
    const metadata = await this.topicMetadataForProduce(options, deliveryDeadlineMs);
    const partitions = this.orderedPartitions(metadata.partitions);
    if (partitions.length === 0) {
      throw new KafkaBrokerError(3, `Kafka topic ${options.topic} has no partitions`, {
        topic: options.topic,
      });
    }
    const recordsByPartition = new Map<number, KafkaProduceMessage[]>();
    const selectPartition = this.createPartitionSelector(partitions, options.topic);
    for (const message of options.messages) {
      const partition = selectPartition(message);
      const records = recordsByPartition.get(partition.partitionIndex) ?? [];
      records.push(message);
      recordsByPartition.set(partition.partitionIndex, records);
    }

    const results: KafkaRecordMetadata[] = [];
    if (this.transactionalId === undefined && recordsByPartition.size > 1 &&
      partitions.some(({ leaderId }) => leaderId !== partitions[0]!.leaderId) &&
      this.produceIdempotentPartition === KafkaClientProducer.prototype.produceIdempotentPartition &&
      this.flushIdempotentBatch === KafkaClientProducer.prototype.flushIdempotentBatch) {
      // Keep one partition in flight per broker to reduce connection contention.
      const leaders = new Map(partitions.map(({ partitionIndex, leaderId }) => [partitionIndex, leaderId]));
      const queues = new Map<number, IdempotentBrokerQueue>();
      for (const entry of recordsByPartition) {
        const leader = leaders.get(entry[0]) ?? -1;
        const queue = queues.get(leader) ?? { entries: [], next: 0 };
        queue.entries.push(entry);
        queues.set(leader, queue);
      }
      if (queues.size > 1) {
        return this.produceIdempotentAcrossBrokers(options.topic, queues, recordsByPartition, timeoutMs, deliveryDeadlineMs);
      }
    }
    for (const [partition, messages] of recordsByPartition) {
      if (Date.now() >= deliveryDeadlineMs) {
        throw new KafkaTransportError('Idempotent Kafka produce delivery deadline expired');
      }
      results.push(await this.produceIdempotentPartition(
        options.topic,
        partition,
        messages,
        timeoutMs,
        deliveryDeadlineMs,
      ));
    }
    return results;
  }

  private async produceIdempotentAcrossBrokers(
    topic: string,
    queues: Map<number, IdempotentBrokerQueue>,
    recordsByPartition: ReadonlyMap<number, KafkaProduceMessage[]>,
    timeoutMs: number,
    deliveryDeadlineMs: number,
  ): Promise<readonly KafkaRecordMetadata[]> {
    const resultsByPartition = new Map<number, KafkaRecordMetadata>();
    while (queues.size > 0) {
      if (Date.now() >= deliveryDeadlineMs) {
        throw new KafkaTransportError('Idempotent Kafka produce delivery deadline expired');
      }
      const batch: [number, KafkaProduceMessage[]][] = [];
      const count = Math.min(maxConcurrentIdempotentBrokers, queues.size);
      for (let index = 0; index < count; index += 1) {
        const [leader, queue] = queues.entries().next().value!;
        queues.delete(leader);
        batch.push(queue.entries[queue.next++]!);
        if (queue.next < queue.entries.length) {
          queues.set(leader, queue);
        }
      }
      const settled = await Promise.allSettled(batch.map(([partition, messages]) => this.produceIdempotentPartition(
        topic, partition, messages, timeoutMs, deliveryDeadlineMs, true,
      )));
      const failure = settled.find((result) => result.status === 'rejected');
      if (failure?.status === 'rejected') {
        this.resetIdempotentProducer();
        throw failure.reason;
      }
      for (const result of settled) {
        if (result.status === 'fulfilled') {
          resultsByPartition.set(result.value.partition, result.value);
        }
      }
    }
    return [...recordsByPartition.keys()].map((partition) => resultsByPartition.get(partition)!);
  }

  protected async ensureProducerIdentity(deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs): Promise<void> {
    if (this.producerId !== undefined) {
      if (this.transactionActive && this.transactionProducerIdentity === undefined) {
        this.transactionProducerIdentity = { producerId: this.producerId, producerEpoch: this.producerEpoch };
      }
      await this.prepareTransactionProtocol(deliveryDeadlineMs);
      return;
    }
    if (this.transactionActive && this.transactionProducerIdentity !== undefined) {
      throw this.transactionFailure ?? new KafkaProtocolError(
        'Kafka transaction producer identity was reset and cannot be reinitialized while the transaction is active',
      );
    }
    const supportedVersions = {
      minimum: this.enable2Pc ? 6 : initProducerIdApiMinVersion,
      maximum: initProducerIdApiMaxVersion,
    };
    const requestBody = (requestApiVersion: number) => encodeInitProducerIdRequest(requestApiVersion, {
        transactionalId: this.transactionalId ?? null,
        transactionTimeoutMs: this.transactionTimeoutMs,
        enable2Pc: this.enable2Pc,
      });
    let response: Awaited<ReturnType<KafkaClientProducer['requestBootstrapBroker']>>;
    let responseApiVersion: number;
    if (this.transactionalId === undefined) {
      responseApiVersion = negotiateApiVersion(this.apiVersionList, initProducerIdApiKey, supportedVersions);
      response = await this.requestIdempotentProducerIdentity(
        responseApiVersion,
        requestBody(responseApiVersion),
        deliveryDeadlineMs,
      );
    } else {
      ({ response, apiVersion: responseApiVersion } = await this.requestTransactionCoordinator(
        this.transactionalId,
        initProducerIdApiKey,
        supportedVersions,
        requestBody,
        (body, responseApiVersion) => decodeInitProducerIdResponse(responseApiVersion, body).errorCode,
        deliveryDeadlineMs,
      ));
    }
    const result = decodeInitProducerIdResponse(responseApiVersion, response.body);
    if (result.errorCode !== 0 || result.producerId < 0n || result.producerEpoch < 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(
        result.errorCode,
        `Kafka broker could not initialize an idempotent producer: ${errorName}`,
      );
    }
    this.producerId = result.producerId;
    this.producerEpoch = result.producerEpoch;
    if (this.transactionActive && this.transactionProducerIdentity === undefined) {
      this.transactionProducerIdentity = { producerId: result.producerId, producerEpoch: result.producerEpoch };
      this.transactionV2Enabled = this.isTransactionV2Finalized();
      this.transactionV2ForCurrentTransaction = this.transactionV2Enabled;
      this.transactionV2UpgradePending = false;
    }
    await this.prepareTransactionProtocol(deliveryDeadlineMs);
  }

  protected async waitForCoordinatorRetry(attempt: number, deliveryDeadlineMs: number): Promise<void> {
    const remainingMs = deliveryDeadlineMs - Date.now();
    if (remainingMs > 0) {
      await this.waitForRetry(Math.min(25 * 2 ** Math.min(attempt, 6), 1_000, remainingMs));
    }
  }

  private async requestIdempotentProducerIdentity(
    apiVersion: number,
    requestBody: Uint8Array,
    deliveryDeadlineMs: number,
  ): Promise<KafkaResponse> {
    let lastRetryableError: Error | undefined;
    for (let attempt = 0; Date.now() < deliveryDeadlineMs; attempt += 1) {
      let response: KafkaResponse;
      try {
        response = await this.withProducerDeadline(deliveryDeadlineMs, (options) => this.requestBootstrapBroker(
          initProducerIdApiKey,
          { minimum: apiVersion, maximum: apiVersion },
          requestBody,
          options,
        ));
      } catch (cause) {
        if (!(cause instanceof KafkaTransportError)) {
          throw cause;
        }
        lastRetryableError = cause;
        await this.waitForCoordinatorRetry(attempt, deliveryDeadlineMs);
        continue;
      }
      const errorCode = decodeInitProducerIdResponse(apiVersion, response.body).errorCode;
      if (!isKafkaCoordinatorError(errorCode) && errorCode !== notController &&
        errorCode !== brokerNotAvailable && errorCode !== requestTimedOut) {
        return response;
      }
      const errorName = brokerErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
      lastRetryableError = new KafkaBrokerError(
        errorCode,
        `Kafka broker could not initialize an idempotent producer: ${errorName}`,
      );
      await this.waitForCoordinatorRetry(attempt, deliveryDeadlineMs);
    }
    throw lastRetryableError ?? new KafkaTransportError(
      'Kafka idempotent producer identity delivery deadline expired',
    );
  }

  protected async prepareTransactionProtocol(deliveryDeadlineMs: number): Promise<void> {
    if (!this.transactionActive) {
      return;
    }
    if (this.transactionV2ForCurrentTransaction && !this.isTransactionV2Finalized()) {
      const error = new KafkaProtocolError(
        'Kafka transaction.version was downgraded during an active transaction; abort the transaction',
      );
      this.transactionFailure ??= error;
      throw this.transactionFailure;
    }
    if (!this.transactionV2ForCurrentTransaction && !this.transactionHasOperations &&
      this.isTransactionV2Finalized()) {
      this.transactionV2UpgradePending = true;
    }
    if (!this.transactionV2UpgradePending) {
      return;
    }
    await this.bumpTransactionalProducerEpoch(deliveryDeadlineMs);
    this.transactionV2Enabled = true;
    this.transactionV2ForCurrentTransaction = true;
    this.transactionV2UpgradePending = false;
  }

  protected async bumpTransactionalProducerEpoch(
    deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs,
  ): Promise<void> {
    const transactionalId = this.transactionalId;
    if (transactionalId === undefined || this.producerId === undefined || this.producerEpoch < 0) {
      throw new KafkaProtocolError('Kafka transaction producer identity is not initialized for an epoch bump');
    }
    const producerId = this.producerId;
    const producerEpoch = this.producerEpoch;
    try {
      const { response, apiVersion: responseApiVersion } = await this.requestTransactionCoordinator(
        transactionalId,
        initProducerIdApiKey,
        { minimum: 3, maximum: initProducerIdApiMaxVersion },
        (requestApiVersion) => encodeInitProducerIdRequest(requestApiVersion, {
          transactionalId,
          transactionTimeoutMs: this.transactionTimeoutMs,
          producerId,
          producerEpoch,
        }),
        (body, requestApiVersion) => decodeInitProducerIdResponse(requestApiVersion, body).errorCode,
        deliveryDeadlineMs,
      );
      const result = decodeInitProducerIdResponse(responseApiVersion, response.body);
      if (result.errorCode !== 0 || result.producerId < 0n || result.producerEpoch < 0) {
        const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
        throw new KafkaBrokerError(
          result.errorCode,
          `Kafka could not bump the transaction producer epoch: ${errorName}`,
        );
      }
      this.producerId = result.producerId;
      this.producerEpoch = result.producerEpoch;
      if (this.transactionActive) {
        this.transactionProducerIdentity = { producerId: result.producerId, producerEpoch: result.producerEpoch };
      }
      this.producerSequences.clear();
    } catch (cause) {
      this.producerId = undefined;
      this.producerEpoch = -1;
      this.producerSequences.clear();
      if (this.transactionActive) {
        this.transactionFailure = cause instanceof Error ? cause : new Error(String(cause));
      }
      throw cause;
    }
  }

  protected async produceIdempotentPartition(
    topic: string,
    partition: number,
    messages: readonly KafkaProduceMessage[],
    timeoutMs: number,
    deliveryDeadlineMs: number,
    deferProducerReset = false,
  ): Promise<KafkaRecordMetadata> {
    await this.ensureProducerIdentity(deliveryDeadlineMs);
    const transactionalId = this.transactionalId ?? null;
    if (transactionalId !== null) {
      await this.addTransactionalPartition(topic, partition, deliveryDeadlineMs);
    }
    const key = JSON.stringify([topic, partition]);
    const baseSequence = this.producerSequences.get(key) ?? 0;
    const recordSet = encodeRecordBatch(messages, this.maxFrameBytes, {
      producerId: this.producerId!,
      producerEpoch: this.producerEpoch,
      baseSequence,
      compression: this.compression,
      compressionGzipLevel: this.compressionGzipLevel,
      compressionLz4Level: this.compressionLz4Level,
      compressionZstdLevel: this.compressionZstdLevel,
      ...(transactionalId === null ? {} : { isTransactional: true }),
    });
    const pending: PendingIdempotentBatch = {
      key,
      topic,
      partition,
      recordSet,
      baseSequence,
      recordCount: messages.length,
      timeoutMs,
      deliveryDeadlineMs,
      transactionalId,
    };
    this.pendingIdempotentBatches.set(key, pending);
    return this.flushIdempotentBatch(pending, deferProducerReset);
  }

  protected async flushPendingIdempotentBatches(): Promise<void> {
    const pendingBatches = Array.from(this.pendingIdempotentBatches.values());
    for (const pending of pendingBatches) {
      await this.flushIdempotentBatch(pending);
    }
  }

  private maxProduceApiVersion(transactionalId: string | null): number {
    return transactionalId !== null && !this.transactionV2ForCurrentTransaction
      ? produceApiMaxVersionBeforeTransactionV2
      : produceApiMaxVersion;
  }

  protected async flushIdempotentBatch(
    pending: PendingIdempotentBatch,
    deferProducerReset = false,
  ): Promise<KafkaRecordMetadata> {
    try {
      return await this.deliverIdempotentBatch(pending);
    } catch (cause) {
      this.pendingIdempotentBatches.delete(pending.key);
      if (!deferProducerReset) {
        this.resetIdempotentProducer();
      }
      throw cause;
    }
  }

  private async deliverIdempotentBatch(pending: PendingIdempotentBatch): Promise<KafkaRecordMetadata> {
    let lastError: Error | undefined;
    const deliveryDeadlineMs = Number.isSafeInteger(pending.deliveryDeadlineMs)
      ? pending.deliveryDeadlineMs
      : Date.now() + this.deliveryTimeoutMs;
    for (let attempt = 0; Date.now() < deliveryDeadlineMs; attempt += 1) {
      try {
        const metadata = await this.topicMetadata(pending.topic, deliveryDeadlineMs, pending.partition);
        const partitionMetadata = this.partitionMetadata(metadata.partitions, pending.partition);
        if (!partitionMetadata) {
          throw new KafkaBrokerError(3, `Kafka topic ${pending.topic} has no partition ${pending.partition}`, {
            topic: pending.topic,
            partition: pending.partition,
          });
        }
        if (partitionMetadata.errorCode !== 0) {
          throw this.produceError(partitionMetadata.errorCode, pending.topic, pending.partition);
        }
        const broker = this.metadataValue?.brokers.find((entry) =>
          entry.nodeId === partitionMetadata.leaderId);
        if (!broker) {
          throw new KafkaBrokerError(5, `Kafka topic ${pending.topic} partition ${pending.partition} has no leader`, {
            topic: pending.topic,
            partition: pending.partition,
          });
        }
        const maxProduceVersion = this.maxProduceApiVersion(pending.transactionalId);
        const remainingMs = deliveryDeadlineMs - Date.now();
        if (remainingMs <= 0) {
          break;
        }
        const { response, apiVersion } = await this.requestProduce(
          broker,
          maxProduceVersion,
          (version) => encodeProduceRequest(version, {
            acks: -1,
            timeoutMs: pending.timeoutMs,
            transactionalId: pending.transactionalId,
            topics: [{
              name: pending.topic,
              ...(metadata.topicId === undefined ? {} : { topicId: metadata.topicId }),
              partitions: [{
                partitionIndex: pending.partition,
                records: [],
                recordSet: pending.recordSet,
              }],
            }],
          }, this.maxFrameBytes),
          true,
          deliveryDeadlineMs,
        );
        if (!response) {
          throw new KafkaProtocolError('Kafka broker returned no Produce response');
        }
        const decoded = decodeProduceResponse(apiVersion, response.body);
        this.onProducerThrottleTime(decoded.throttleTimeMs);
        const partitionResponse = decoded.topics
          .find((entry) => metadata.topicId !== undefined && entry.topicId !== undefined
            ? entry.topicId === metadata.topicId
            : entry.name === pending.topic)?.partitions
          .find((entry) => entry.partitionIndex === pending.partition);
        if (!partitionResponse) {
          throw new KafkaProtocolError(
            `Kafka Produce response omitted ${pending.topic} partition ${pending.partition}`,
          );
        }
        if (partitionResponse.errorCode === 0 || partitionResponse.errorCode === duplicateSequenceNumber) {
          this.pendingIdempotentBatches.delete(pending.key);
          this.producerSequences.set(
            pending.key,
            (pending.baseSequence + pending.recordCount) % 0x8000_0000,
          );
          return {
            topic: pending.topic,
            partition: pending.partition,
            baseOffset: partitionResponse.errorCode === duplicateSequenceNumber
              ? null
              : partitionResponse.baseOffset,
          };
        }
        const error = this.produceError(partitionResponse.errorCode, pending.topic, pending.partition);
        if (!isRetriableIdempotentError(error)) {
          throw error;
        }
        lastError = error;
      } catch (cause) {
        const error = cause instanceof Error ? cause : new Error(String(cause));
        if (!isRetriableIdempotentError(error)) {
          throw error;
        }
        lastError = error;
      }
      this.closeController.signal.throwIfAborted();
      const remainingMs = deliveryDeadlineMs - Date.now();
      if (remainingMs > 0) {
        try {
          await this.fetchMetadata([pending.topic], Math.min(this.requestTimeoutMs, remainingMs));
        } catch (cause) {
          lastError ??= cause instanceof Error ? cause : new Error(String(cause));
        }
        const retryDelayMs = Math.min(25 * (2 ** Math.min(attempt, 5)), 800, deliveryDeadlineMs - Date.now());
        if (retryDelayMs > 0) {
          await this.waitForRetry(retryDelayMs);
        }
      }
    }
    throw lastError ?? new KafkaTransportError('Idempotent Kafka produce delivery deadline expired');
  }

  protected resetIdempotentProducer(): void {
    this.producerId = undefined;
    this.producerEpoch = -1;
    this.producerSequences.clear();
    this.pendingIdempotentBatches.clear();
    this.transactionPartitions.clear();
    this.transactionCoordinator = undefined;
  }

  disconnect(): void {
    if (this.state === 'closed') {
      return;
    }
    this.state = 'closed';
    this.closeController.abort(new KafkaTransportError('Kafka client is closed'));
    if (this.metadataRefreshTimer !== undefined) {
      clearInterval(this.metadataRefreshTimer);
      this.metadataRefreshTimer = undefined;
    }
    for (const pendingBatch of this.pendingBufferedProduceBatches.values()) {
      pendingBatch.cancelled = new KafkaTransportError(
        'Kafka client disconnected before buffered Produce was sent',
      );
      if (pendingBatch.timer !== undefined) {
        clearTimeout(pendingBatch.timer);
        pendingBatch.timer = undefined;
      }
      for (const call of pendingBatch.calls) {
        call.reject(pendingBatch.cancelled);
      }
      pendingBatch.release();
    }
    this.pendingBufferedProduceBatches.clear();
    this.connection?.close();
    this.connection = undefined;
    this.controllerBootstrapConnection?.connection.close();
    this.controllerBootstrapConnection = undefined;
    for (const connection of this.openingNodeConnections) {
      connection.close();
    }
    this.openingNodeConnections.clear();
    for (const { connection } of this.nodeConnections.values()) {
      connection.close();
    }
    this.nodeConnections.clear();
    for (const connections of this.scopedNodeConnections.values()) {
      for (const { connection } of connections.values()) {
        connection.close();
      }
    }
    this.scopedNodeConnections.clear();
    this.pendingScopedNodeConnections.clear();
  }

  /** @internal */
  releaseConsumerConnections(connectionScope: object): void {
    for (const { connection } of this.scopedNodeConnections.get(connectionScope)?.values() ?? []) {
      connection.close();
    }
    this.scopedNodeConnections.delete(connectionScope);
    this.pendingScopedNodeConnections.delete(connectionScope);
  }
}
