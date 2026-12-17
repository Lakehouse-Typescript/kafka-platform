import { brokerNotAvailable, concurrentTransactions, kafkaErrorNames as brokerErrorNames, requestTimedOut, unknownTopicId } from '../protocol/error-codes.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { decodeDescribeTransactionsResponse, describeTransactionsApiKey, describeTransactionsMaxVersion, describeTransactionsMinVersion, encodeDescribeTransactionsRequest, type KafkaDescribeTransactionsResponse } from '../protocol/transaction-admin.js';
import { decodeAddOffsetsToTxnResponse, decodeAddPartitionsToTxnResponse, decodeEndTxnResponse, decodeTxnOffsetCommitResponse, decodeWriteTxnMarkersResponse, encodeAddOffsetsToTxnRequest, encodeAddPartitionsToTxnRequest, encodeEndTxnRequest, encodeTxnOffsetCommitRequest, encodeWriteTxnMarkersRequest, addOffsetsToTxnApiKey, addOffsetsToTxnApiMaxVersion, addPartitionsToTxnApiKey, addPartitionsToTxnClientApiMaxVersion, endTxnApiKey, endTxnApiMaxVersion, endTxnApiMaxVersionBeforeTransactionV2, txnOffsetCommitApiKey, txnOffsetCommitApiMaxVersion, txnOffsetCommitApiMaxVersionBeforeTransactionV2, writeTxnMarkersApiKey, writeTxnMarkersApiMaxVersion, writeTxnMarkersApiMinVersion, type KafkaTxnOffsetCommitTopic, type KafkaTxnOffsetCommitTopicV0 } from '../protocol/transaction.js';
import { decodeInitProducerIdResponse, encodeInitProducerIdRequest, initProducerIdApiKey, initProducerIdApiMaxVersion, initProducerIdApiMinVersion } from '../protocol/producer-id.js';
import { decodeFindCoordinatorResponseV1, encodeFindCoordinatorRequestV1, findCoordinatorApiKey, type KafkaCoordinator } from '../protocol/consumer.js';
import { type KafkaResponse } from '../network/kafka-connection.js';
import { emptyTransactionDescription, groupTransactionalOffsetTopics, isKafkaCoordinatorError, minimumTxnOffsetCommitVersion, throwOnTransactionalOffsetError, validateTransactionalGroupMetadata, waitForKafkaCoordinatorRetry } from './kafka-client-shared.js';
import type { KafkaDescribeTransactionsOptions, KafkaTransactionalGroupMetadata, KafkaTransactionalOffset } from './kafka-client-shared.js';
import { KafkaClientAdmin } from './kafka-client-admin.js';
import { KafkaPreparedTxnState } from './prepared-txn-state.js';
import { validateOffsetCommitResponse } from './offset-commit-response.js';

class KafkaTxnOffsetCommitTopicIdUnavailableError extends Error {
  constructor() {
    super('Kafka metadata did not provide topic IDs for transactional offsets');
    this.name = 'KafkaTxnOffsetCommitTopicIdUnavailableError';
  }
}

export abstract class KafkaClientTransactions extends KafkaClientAdmin {
  private preparedTransactionState: KafkaPreparedTxnState | undefined;

  async initTransactions(keepPreparedTxn = false): Promise<void> {
    if (this.transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to initialize Kafka transactions');
    }
    if (typeof keepPreparedTxn !== 'boolean') {
      throw new KafkaProtocolError('keepPreparedTxn must be a boolean');
    }
    if (this.transactionActive || this.transactionPreparing || this.transactionEnding || this.transactionPrepared) {
      throw new KafkaProtocolError('Complete the active Kafka transaction before initializing it again');
    }
    const transactionalId = this.transactionalId;
    const minimumVersion = keepPreparedTxn || this.enable2Pc ? 6 : initProducerIdApiMinVersion;
    const { response, apiVersion } = await this.requestTransactionCoordinator(
      transactionalId,
      initProducerIdApiKey,
      { minimum: minimumVersion, maximum: initProducerIdApiMaxVersion },
      (version) => encodeInitProducerIdRequest(version, {
        transactionalId,
        transactionTimeoutMs: this.transactionTimeoutMs,
        producerId: -1n,
        producerEpoch: -1,
        enable2Pc: this.enable2Pc,
        keepPreparedTxn,
      }),
      (body, version) => decodeInitProducerIdResponse(version, body).errorCode,
      Date.now() + this.deliveryTimeoutMs,
      (errorCode) => errorCode === concurrentTransactions,
    );
    const result = decodeInitProducerIdResponse(apiVersion, response.body);
    if (result.errorCode !== 0 || result.producerId < 0n || result.producerEpoch < 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(result.errorCode, `Kafka could not initialize transactions: ${errorName}`);
    }
    const identityChanged = this.producerId !== result.producerId || this.producerEpoch !== result.producerEpoch;
    this.producerId = result.producerId;
    this.producerEpoch = result.producerEpoch;
    if (identityChanged) {
      this.producerSequences.clear();
    }
    this.transactionFailure = undefined;
    this.transactionPartitions.clear();
    this.transactionV2Enabled = this.isTransactionV2Finalized();
    this.transactionV2ForCurrentTransaction = this.transactionV2Enabled;
    this.transactionV2UpgradePending = false;
    this.transactionHasOperations = keepPreparedTxn && (result.ongoingTxnProducerId ?? -1n) >= 0n;
    if (keepPreparedTxn) {
      const ongoingProducerId = result.ongoingTxnProducerId ?? -1n;
      const ongoingProducerEpoch = result.ongoingTxnProducerEpoch ?? -1;
      this.preparedTransactionState = ongoingProducerId === -1n && ongoingProducerEpoch === -1
        ? new KafkaPreparedTxnState()
        : new KafkaPreparedTxnState(ongoingProducerId, ongoingProducerEpoch);
      this.transactionProducerIdentity = { producerId: result.producerId, producerEpoch: result.producerEpoch };
      this.transactionActive = true;
      this.transactionPrepared = true;
    } else {
      this.preparedTransactionState = undefined;
      this.transactionProducerIdentity = undefined;
      this.transactionActive = false;
      this.transactionPrepared = false;
    }
  }

  async prepareTransaction(): Promise<KafkaPreparedTxnState> {
    if (this.transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to prepare Kafka transactions');
    }
    if (!this.enable2Pc) {
      throw new KafkaProtocolError('Enable two-phase commit to prepare Kafka transactions');
    }
    if (!this.transactionActive || this.transactionPrepared) {
      throw new KafkaProtocolError('Begin an active Kafka transaction before preparing it');
    }
    if (this.transactionPreparing) {
      throw new KafkaProtocolError('A Kafka transaction is already being prepared');
    }
    if (this.transactionEnding) {
      throw new KafkaProtocolError('A Kafka transaction is being completed');
    }
    if (this.transactionFailure) {
      throw this.transactionFailure;
    }
    this.transactionPreparing = true;
    try {
      await this.flush();
      if (this.transactionFailure) {
        throw this.transactionFailure;
      }
      await this.ensureProducerIdentity();
      if (this.transactionProducerIdentity === undefined || this.producerId === undefined) {
        throw new KafkaProtocolError('Kafka transaction producer identity is not initialized');
      }
      this.preparedTransactionState = new KafkaPreparedTxnState(
        this.transactionProducerIdentity.producerId,
        this.transactionProducerIdentity.producerEpoch,
      );
      this.transactionPrepared = true;
      return this.preparedTransactionState;
    } finally {
      this.transactionPreparing = false;
    }
  }

  async completeTransaction(preparedTxnState: KafkaPreparedTxnState | string): Promise<void> {
    if (this.transactionEnding) {
      throw new KafkaProtocolError('A Kafka transaction is being completed');
    }
    if (this.transactionPreparing) {
      throw new KafkaProtocolError('Wait for Kafka transaction preparation to finish before completing it');
    }
    if (!(preparedTxnState instanceof KafkaPreparedTxnState)) {
      preparedTxnState = new KafkaPreparedTxnState(preparedTxnState);
    }
    const currentPreparedState = this.preparedTransactionState;
    if (!this.transactionPrepared || currentPreparedState === undefined) {
      throw new KafkaProtocolError('Prepare or retain a Kafka transaction before completing it');
    }
    if (currentPreparedState.equals(preparedTxnState)) {
      if (!currentPreparedState.hasTransaction()) {
        this.clearPreparedTransactionState();
        return;
      }
      await this.commitTransaction();
      return;
    }
    await this.abortTransaction();
  }

  /** @internal */
  async describeTransactions(
    request: KafkaDescribeTransactionsOptions,
  ): Promise<KafkaDescribeTransactionsResponse> {
    const results = await Promise.all(request.transactionalIds.map(async (transactionalId) => {
      if (transactionalId.length === 0) {
        return {
          throttleTimeMs: 0,
          state: emptyTransactionDescription(transactionalId, 42),
        };
      }
      try {
        const { response } = await this.requestTransactionCoordinator(
          transactionalId,
          describeTransactionsApiKey,
          { minimum: describeTransactionsMinVersion, maximum: describeTransactionsMaxVersion },
          () => encodeDescribeTransactionsRequest({ transactionalIds: [transactionalId] }),
          (body) => decodeDescribeTransactionsResponse(body).transactionStates[0]?.errorCode ?? 0,
        );
        const decoded = decodeDescribeTransactionsResponse(response.body);
        const state = decoded.transactionStates.find((candidate) => candidate.transactionalId === transactionalId);
        if (!state) {
          throw new KafkaProtocolError(`DescribeTransactions response omitted ${transactionalId}`);
        }
        return { throttleTimeMs: decoded.throttleTimeMs, state };
      } catch (cause) {
        if (!(cause instanceof KafkaBrokerError)) {
          throw cause;
        }
        return {
          throttleTimeMs: 0,
          state: emptyTransactionDescription(transactionalId, cause.errorCode),
        };
      }
    }));
    return {
      throttleTimeMs: results.reduce((maximum, result) => Math.max(maximum, result.throttleTimeMs), 0),
      transactionStates: results.map(({ state }) => state),
    };
  }

  /** @internal */
  async forceTerminateTransaction(transactionalId: string): Promise<void> {
    if (transactionalId.length === 0) {
      throw new KafkaProtocolError('Kafka transactional ID must not be empty');
    }
    const { response, apiVersion } = await this.requestTransactionCoordinator(
      transactionalId,
      initProducerIdApiKey,
      { minimum: initProducerIdApiMinVersion, maximum: initProducerIdApiMaxVersion },
      (version) => encodeInitProducerIdRequest(version, {
        transactionalId,
        transactionTimeoutMs: this.transactionTimeoutMs,
        producerId: -1n,
        producerEpoch: -1,
      }),
      (body, version) => decodeInitProducerIdResponse(version, body).errorCode,
      Date.now() + this.deliveryTimeoutMs,
    );
    const result = decodeInitProducerIdResponse(apiVersion, response.body);
    if (result.errorCode !== 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(result.errorCode, `Kafka ForceTerminateTransaction failed: ${errorName}`);
    }
  }

  /** @internal */
  async abortAdminTransaction(options: {
    readonly topic: string;
    readonly partition: number;
    readonly producerId: bigint;
    readonly producerEpoch: number;
    readonly coordinatorEpoch: number;
  }): Promise<void> {
    validateAbortAdminTransactionOptions(options);
    const broker = await this.abortTransactionPartitionLeader(options.topic, options.partition);
    const { response, apiVersion } = await this.requestToBrokerWithVersion(
      broker,
      writeTxnMarkersApiKey,
      { minimum: writeTxnMarkersApiMinVersion, maximum: writeTxnMarkersApiMaxVersion },
      (version) => encodeWriteTxnMarkersRequest(version, {
        markers: [{
          producerId: options.producerId,
          producerEpoch: options.producerEpoch,
          committed: false,
          topics: [{ name: options.topic, partitions: [options.partition] }],
          coordinatorEpoch: options.coordinatorEpoch,
        }],
      }),
    );
    if (!response) {
      throw new KafkaProtocolError('Kafka broker did not return a WriteTxnMarkers response');
    }
    this.validateAbortMarkerResponse(options, apiVersion, response.body);
  }

  private async abortTransactionPartitionLeader(topicName: string, partitionIndex: number) {
    const metadata = await this.fetchMetadata([topicName]);
    const topicMetadata = metadata.topics.find(({ name }) => name === topicName);
    if (!topicMetadata || topicMetadata.errorCode !== 0) {
      throw this.produceError(topicMetadata?.errorCode ?? 3, topicName);
    }
    const partitionMetadata = topicMetadata.partitions.find((partition) =>
      partition.partitionIndex === partitionIndex);
    if (!partitionMetadata || partitionMetadata.errorCode !== 0 || partitionMetadata.leaderId < 0) {
      throw this.produceError(partitionMetadata?.errorCode ?? 3, topicName, partitionIndex);
    }
    const broker = metadata.brokers.find(({ nodeId }) => nodeId === partitionMetadata.leaderId);
    if (!broker) {
      throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partitionMetadata.leaderId}`);
    }
    return broker;
  }

  private validateAbortMarkerResponse(
    options: { readonly topic: string; readonly partition: number; readonly producerId: bigint },
    apiVersion: number,
    body: Uint8Array,
  ): void {
    const marker = decodeWriteTxnMarkersResponse(apiVersion, body).markers
      .find(({ producerId }) => producerId === options.producerId);
    const topic = marker?.topics.find(({ name }) => name === options.topic);
    const partition = topic?.partitions.find(({ partitionIndex }) => partitionIndex === options.partition);
    if (!partition) {
      throw new KafkaProtocolError(`WriteTxnMarkers response omitted ${options.topic} partition ${options.partition}`);
    }
    if (partition.errorCode !== 0) {
      const errorName = brokerErrorNames.get(partition.errorCode) ?? `Kafka error ${partition.errorCode}`;
      throw new KafkaBrokerError(partition.errorCode, `Kafka could not abort transaction: ${errorName}`, {
        topic: options.topic,
        partition: options.partition,
      });
    }
  }

  beginTransaction(): void {
    if (this.transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to use Kafka transactions');
    }
    if (this.transactionActive || this.transactionEnding) {
      throw new KafkaProtocolError('A Kafka transaction is already active');
    }
    this.transactionFailure = undefined;
    this.transactionPartitions.clear();
    this.transactionActive = true;
    this.transactionPreparing = false;
    this.transactionPrepared = false;
    this.preparedTransactionState = undefined;
    const finalizedTransactionV2 = this.isTransactionV2Finalized();
    if (this.producerId === undefined) {
      this.transactionV2Enabled = finalizedTransactionV2;
    } else if (this.transactionV2Enabled && !finalizedTransactionV2) {
      this.transactionV2Enabled = false;
    }
    this.transactionV2UpgradePending = this.producerId !== undefined &&
      !this.transactionV2Enabled && finalizedTransactionV2;
    this.transactionV2ForCurrentTransaction = this.transactionV2Enabled;
    this.transactionHasOperations = false;
    this.transactionProducerIdentity = this.producerId === undefined
      ? undefined
      : { producerId: this.producerId, producerEpoch: this.producerEpoch };
  }

  sendOffsetsToTransaction(
    groupId: string,
    offsets: readonly KafkaTransactionalOffset[],
    groupMetadata?: KafkaTransactionalGroupMetadata,
  ): Promise<void> {
    if (this.transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to use Kafka transactions');
    }
    if (!this.transactionActive) {
      throw new KafkaProtocolError('Begin a Kafka transaction before sending offsets');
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
    if (!groupId || offsets.length === 0) {
      throw new KafkaProtocolError('Transactional offset commit requires a group ID and at least one offset');
    }
    validateTransactionalGroupMetadata(groupMetadata);
    const topics = groupTransactionalOffsetTopics(offsets);
    const deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs;
    void this.flushPendingBufferedProduceBatch().catch(() => undefined);
    const operation = this.idempotentSendTail.then(() =>
      this.sendTransactionalOffsetsInQueue(groupId, topics, groupMetadata, offsets, deliveryDeadlineMs));
    this.idempotentSendTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  protected async sendTransactionalOffsetsInQueue(
    groupId: string,
    topics: readonly KafkaTxnOffsetCommitTopicV0[],
    groupMetadata: KafkaTransactionalGroupMetadata | undefined,
    offsets: readonly KafkaTransactionalOffset[],
    deliveryDeadlineMs: number,
  ): Promise<void> {
    if (!this.transactionActive) {
      throw new KafkaProtocolError('No Kafka transaction is active');
    }
    if (this.transactionFailure) {
      throw this.transactionFailure;
    }
    try {
      await this.ensureProducerIdentity(deliveryDeadlineMs);
      const transactionalId = this.transactionalId;
      if (transactionalId === undefined || this.producerId === undefined || this.producerEpoch < 0) {
        throw new KafkaProtocolError('Kafka transaction producer identity is not initialized');
      }
      const producerId = this.producerId;
      const producerEpoch = this.producerEpoch;
      if (!this.transactionV2ForCurrentTransaction) {
        this.transactionHasOperations = true;
        await this.addOffsetsToTransaction(
          transactionalId,
          groupId,
          producerId,
          producerEpoch,
          deliveryDeadlineMs,
        );
      }
      const minimumVersion = minimumTxnOffsetCommitVersion(groupMetadata, offsets);
      await this.commitTransactionalOffsets(
        transactionalId,
        groupId,
        groupMetadata,
        minimumVersion,
        this.transactionV2ForCurrentTransaction
          ? txnOffsetCommitApiMaxVersion
          : txnOffsetCommitApiMaxVersionBeforeTransactionV2,
        topics,
        producerId,
        producerEpoch,
        deliveryDeadlineMs,
      );
    } catch (cause) {
      this.transactionFailure = cause instanceof Error ? cause : new Error(String(cause));
      throw cause;
    }
  }

  protected async addOffsetsToTransaction(
    transactionalId: string,
    groupId: string,
    producerId: bigint,
    producerEpoch: number,
    deliveryDeadlineMs: number,
  ): Promise<void> {
    const { response, apiVersion } = await this.requestTransactionCoordinator(
      transactionalId,
      addOffsetsToTxnApiKey,
      { minimum: 0, maximum: addOffsetsToTxnApiMaxVersion },
      (version) => encodeAddOffsetsToTxnRequest(version, {
        transactionalId,
        producerId,
        producerEpoch,
        groupId,
      }),
      (body, version) => decodeAddOffsetsToTxnResponse(version, body).errorCode,
      deliveryDeadlineMs,
    );
    const result = decodeAddOffsetsToTxnResponse(apiVersion, response.body);
    throwOnTransactionalOffsetError(result.errorCode, 'Kafka AddOffsetsToTxn failed');
  }

  protected async findBootstrapGroupCoordinator(
    groupId: string,
    timeoutMs = this.requestTimeoutMs,
  ): Promise<KafkaCoordinator> {
    const response = await this.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(groupId, 0),
      { connectionRole: 'producer', timeoutMs },
    );
    const result = decodeFindCoordinatorResponseV1(response.body);
    throwOnTransactionalOffsetError(result.errorCode, 'Kafka group coordinator lookup failed');
    return result.coordinator;
  }

  protected async transactionOffsetCommitTopics(
    topics: readonly KafkaTxnOffsetCommitTopicV0[],
    apiVersion: number,
    deliveryDeadlineMs: number,
  ): Promise<{
    readonly topics: readonly KafkaTxnOffsetCommitTopic[];
    readonly topicNamesById: ReadonlyMap<string, string>;
  }> {
    const topicNamesById = new Map<string, string>();
    if (apiVersion < 6) {
      return { topics, topicNamesById };
    }
    const remainingMs = deliveryDeadlineMs - Date.now();
    if (remainingMs <= 0) {
      throw new KafkaTransportError('Kafka group coordinator delivery deadline expired');
    }
    const metadata = await this.fetchMetadata(
      topics.map(({ name }) => name),
      Math.min(this.requestTimeoutMs, remainingMs),
    );
    const metadataByName = new Map(metadata.topics
      .filter((topic) => topic.name !== null)
      .map((topic) => [topic.name!, topic]));
    const transactionTopics = topics.map(({ name, partitions }) => {
      const topicMetadata = metadataByName.get(name);
      const topicId = topicMetadata?.topicId;
      if (!topicId || topicId === 'AAAAAAAAAAAAAAAAAAAAAA') {
        throw new KafkaTxnOffsetCommitTopicIdUnavailableError();
      }
      if (topicMetadata?.errorCode) {
        throwOnTransactionalOffsetError(
          topicMetadata.errorCode,
          `Kafka Metadata failed for transactional offset topic ${name}`,
        );
      }
      topicNamesById.set(topicId, name);
      return { topicId, partitions };
    });
    return { topics: transactionTopics, topicNamesById };
  }

  protected async commitTransactionalOffsets(
    transactionalId: string,
    groupId: string,
    groupMetadata: KafkaTransactionalGroupMetadata | undefined,
    minimumVersion: number,
    maximumVersion: number,
    topics: readonly KafkaTxnOffsetCommitTopicV0[],
    producerId: bigint,
    producerEpoch: number,
    deliveryDeadlineMs: number,
  ): Promise<void> {
    let lastRetryableError: Error | undefined;
    for (let attempt = 0; Date.now() < deliveryDeadlineMs; attempt += 1) {
      const remainingTimeoutMs = Math.max(1, Math.floor(deliveryDeadlineMs - Date.now()));
      try {
        const coordinator = await this.findBootstrapGroupCoordinator(
          groupId,
          Math.min(this.requestTimeoutMs, remainingTimeoutMs),
        );
        const topicNamesById = new Map<string, string>();
        const client = this;
        const requestOptions = {
          connectionRole: 'producer' as const,
          connectionTimeoutMs: Math.min(this.connectionTimeoutMs, remainingTimeoutMs),
          get timeoutMs() {
            return Math.max(1, Math.min(client.requestTimeoutMs, deliveryDeadlineMs - Date.now()));
          },
        };
        const encodeRequestForVersion = async (requestApiVersion: number): Promise<Uint8Array> => {
          const convertedTopics = await this.transactionOffsetCommitTopics(
            topics,
            requestApiVersion,
            deliveryDeadlineMs,
          );
          for (const [topicId, name] of convertedTopics.topicNamesById) {
            topicNamesById.set(topicId, name);
          }
          if (Date.now() >= deliveryDeadlineMs) {
            throw new KafkaTransportError('Kafka group coordinator delivery deadline expired');
          }
          this.transactionHasOperations = true;
          return encodeTxnOffsetCommitRequest(requestApiVersion, {
            transactionalId,
            groupId,
            producerId,
            producerEpoch,
            ...(groupMetadata === undefined ? {} : {
              generationIdOrMemberEpoch: groupMetadata.generationIdOrMemberEpoch,
              memberId: groupMetadata.memberId,
              groupInstanceId: groupMetadata.groupInstanceId ?? null,
            }),
            topics: convertedTopics.topics,
          });
        };
        let response: KafkaResponse;
        let apiVersion: number;
        try {
          const result = await this.requestBrokerWithVersion(
            coordinator,
            txnOffsetCommitApiKey,
            { minimum: minimumVersion, maximum: maximumVersion },
            encodeRequestForVersion,
            requestOptions,
          );
          response = result.response;
          apiVersion = result.apiVersion;
        } catch (cause) {
          if (!(cause instanceof KafkaTxnOffsetCommitTopicIdUnavailableError) ||
            maximumVersion < 6 || minimumVersion > 5) {
            throw cause;
          }
          topicNamesById.clear();
          const result = await this.requestBrokerWithVersion(
            coordinator,
            txnOffsetCommitApiKey,
            { minimum: minimumVersion, maximum: Math.min(maximumVersion, 5) },
            encodeRequestForVersion,
            requestOptions,
          );
          response = result.response;
          apiVersion = result.apiVersion;
        }
        this.throwOnTransactionalOffsetCommitErrors(apiVersion, response.body, topics, topicNamesById);
        return;
      } catch (cause) {
        if (!this.isRetryableCoordinatorFailure(cause)) {
          throw cause;
        }
        lastRetryableError = cause;
        await this.waitForCoordinatorRetry(attempt, deliveryDeadlineMs);
      }
    }
    throw lastRetryableError ?? new KafkaTransportError('Kafka group coordinator delivery deadline expired');
  }

  protected throwOnTransactionalOffsetCommitErrors(
    apiVersion: number,
    body: Uint8Array,
    requestedTopics: readonly KafkaTxnOffsetCommitTopicV0[],
    topicNamesById: ReadonlyMap<string, string>,
  ): void {
    const result = decodeTxnOffsetCommitResponse(apiVersion, body);
    validateOffsetCommitResponse(
      'TxnOffsetCommit',
      new Map(requestedTopics.map(({ name, partitions }) => [name, partitions])),
      result.topics,
      topicNamesById,
    );
    const partitionResults = result.topics.flatMap((topic) =>
      topic.partitions.map((partition) => ({ topic, partition })));
    const failed = partitionResults.find(({ partition }) => partition.errorCode === unknownTopicId) ??
      partitionResults.find(({ partition }) => partition.errorCode !== 0);
    if (!failed) {
      return;
    }
    const { topic, partition } = failed;
    const topicName = 'name' in topic ? topic.name : topicNamesById.get(topic.topicId) ?? topic.topicId;
    const errorName = brokerErrorNames.get(partition.errorCode) ?? `Kafka error ${partition.errorCode}`;
    throw new KafkaBrokerError(
      partition.errorCode,
      `Kafka TxnOffsetCommit failed for ${topicName} partition ${partition.partitionIndex}: ${errorName}`,
      { topic: topicName, partition: partition.partitionIndex },
    );
  }

  protected isRetryableCoordinatorFailure(cause: unknown): cause is Error {
    return cause instanceof KafkaTransportError || (cause instanceof KafkaBrokerError &&
      (this.isCoordinatorError(cause.errorCode) || cause.errorCode === unknownTopicId));
  }

  commitTransaction(): Promise<void> {
    return this.endTransaction(true);
  }

  abortTransaction(): Promise<void> {
    return this.endTransaction(false);
  }

  protected async endTransaction(committed: boolean): Promise<void> {
    if (this.transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to use Kafka transactions');
    }
    const transactionalId = this.transactionalId;
    if (!this.transactionActive) {
      throw new KafkaProtocolError('No Kafka transaction is active');
    }
    if (this.transactionPreparing || this.transactionEnding) {
      throw new KafkaProtocolError('Wait for the Kafka transaction operation to finish');
    }
    this.transactionEnding = true;
    try {
      await this.flush().catch(() => undefined);
      this.validateTransactionEnd(committed);
      if (!this.transactionHasOperations) {
        await this.endEmptyTransaction();
        return;
      }
      const identity = await this.transactionProducerIdentityForEnd(committed);
      const maximum = this.transactionV2ForCurrentTransaction
        ? endTxnApiMaxVersion
        : endTxnApiMaxVersionBeforeTransactionV2;
      const { apiVersion, result } = await this.sendEndTransaction(
        transactionalId,
        identity,
        committed,
        maximum,
      );
      this.updateProducerIdentityAfterEnd(apiVersion, result);
      await this.finishTransactionProtocolAfterEnd(apiVersion);
    } finally {
      this.transactionEnding = false;
    }
  }

  private validateTransactionEnd(committed: boolean): void {
    if (this.transactionHasOperations && this.transactionV2ForCurrentTransaction &&
      !this.isTransactionV2Finalized()) {
      this.transactionFailure ??= new KafkaProtocolError(
        'Kafka transaction.version was downgraded during an active transaction; abort the transaction',
      );
    }
    if (committed && this.transactionFailure) {
      throw this.transactionFailure;
    }
  }

  private async endEmptyTransaction(): Promise<void> {
    const finalizedTransactionV2 = this.isTransactionV2Finalized();
    const needsEpochBump = this.producerId !== undefined && !this.transactionV2Enabled && finalizedTransactionV2;
    this.clearCompletedTransactionState(needsEpochBump ? false : finalizedTransactionV2);
    if (needsEpochBump) {
      await this.bumpTransactionalProducerEpoch();
      this.transactionV2Enabled = true;
    }
  }

  private async transactionProducerIdentityForEnd(committed: boolean): Promise<{
    readonly producerId: bigint;
    readonly producerEpoch: number;
  }> {
    if (committed && this.producerId === undefined && this.transactionProducerIdentity !== undefined) {
      throw this.transactionFailure ?? new KafkaProtocolError(
        'Cannot commit a Kafka transaction after its producer identity was reset; abort the transaction',
      );
    }
    if (this.transactionProducerIdentity !== undefined) {
      return this.transactionProducerIdentity;
    }
    await this.ensureProducerIdentity();
    if (this.producerId === undefined) {
      throw new KafkaProtocolError('Kafka transaction producer identity is not initialized');
    }
    const identity = { producerId: this.producerId, producerEpoch: this.producerEpoch };
    this.transactionProducerIdentity = identity;
    return identity;
  }

  private async sendEndTransaction(
    transactionalId: string,
    identity: { readonly producerId: bigint; readonly producerEpoch: number },
    committed: boolean,
    maximumApiVersion: number,
  ): Promise<{ readonly apiVersion: number; readonly result: ReturnType<typeof decodeEndTxnResponse> }> {
    const { response, apiVersion: responseApiVersion } = await this.requestTransactionCoordinator(
      transactionalId,
      endTxnApiKey,
      { minimum: 0, maximum: maximumApiVersion },
      (requestApiVersion) => encodeEndTxnRequest(requestApiVersion, {
        transactionalId,
        producerId: identity.producerId,
        producerEpoch: identity.producerEpoch,
        committed,
      }),
      (body, requestApiVersion) => decodeEndTxnResponse(requestApiVersion, body).errorCode,
      Date.now() + this.deliveryTimeoutMs,
      (errorCode) => [brokerNotAvailable, concurrentTransactions, requestTimedOut].includes(errorCode),
    );
    const result = decodeEndTxnResponse(responseApiVersion, response.body);
    if (result.errorCode !== 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(result.errorCode, `Kafka EndTxn failed: ${errorName}`);
    }
    return { apiVersion: responseApiVersion, result };
  }

  private updateProducerIdentityAfterEnd(
    apiVersion: number,
    result: ReturnType<typeof decodeEndTxnResponse>,
  ): void {
    if (apiVersion >= 5) {
      const identityChanged = this.producerId !== result.producerId || this.producerEpoch !== result.producerEpoch;
      this.producerId = result.producerId;
      this.producerEpoch = result.producerEpoch;
      if (identityChanged) {
        this.producerSequences.clear();
      }
    }
  }

  private async finishTransactionProtocolAfterEnd(apiVersion: number): Promise<void> {
    const finalizedTransactionV2 = this.isTransactionV2Finalized();
    const needsEpochBump = apiVersion < 5 && !this.transactionV2ForCurrentTransaction &&
      finalizedTransactionV2 && this.producerId !== undefined;
    this.clearCompletedTransactionState(needsEpochBump ? false : finalizedTransactionV2);
    if (needsEpochBump) {
      await this.bumpTransactionalProducerEpoch();
      this.transactionV2Enabled = true;
    }
  }

  private clearCompletedTransactionState(finalizedTransactionV2: boolean): void {
    this.transactionActive = false;
    this.transactionPreparing = false;
    this.transactionPrepared = false;
    this.preparedTransactionState = undefined;
    this.transactionFailure = undefined;
    this.transactionPartitions.clear();
    this.transactionProducerIdentity = undefined;
    this.transactionHasOperations = false;
    this.transactionV2Enabled = finalizedTransactionV2;
    this.transactionV2ForCurrentTransaction = false;
    this.transactionV2UpgradePending = false;
  }

  private clearPreparedTransactionState(): void {
    this.transactionActive = false;
    this.transactionPreparing = false;
    this.transactionPrepared = false;
    this.preparedTransactionState = undefined;
    this.transactionProducerIdentity = undefined;
    this.transactionFailure = undefined;
    this.transactionPartitions.clear();
    this.transactionV2ForCurrentTransaction = false;
    this.transactionV2UpgradePending = false;
    this.transactionHasOperations = false;
  }

  protected async findTransactionCoordinator(forceRefresh = false): Promise<KafkaCoordinator> {
    return this.lookupTransactionCoordinator(this.transactionalId, forceRefresh);
  }

  protected async lookupTransactionCoordinator(
    transactionalId: string | undefined,
    forceRefresh = false,
    timeoutMs = this.requestTimeoutMs,
  ): Promise<KafkaCoordinator> {
    const canUseCache = transactionalId !== undefined && transactionalId === this.transactionalId;
    if (forceRefresh && canUseCache) {
      this.refreshTransactionCoordinator(transactionalId);
    }
    if (canUseCache && this.transactionCoordinator) {
      return this.transactionCoordinator;
    }
    if (transactionalId === undefined) {
      throw new KafkaProtocolError('Configure transactionalId to use Kafka transactions');
    }
    const response = await this.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(transactionalId, 1),
      { connectionRole: 'producer', timeoutMs },
    );
    const result = decodeFindCoordinatorResponseV1(response.body);
    if (result.errorCode !== 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(result.errorCode, `Kafka transaction coordinator lookup failed: ${errorName}`);
    }
    if (canUseCache) {
      this.transactionCoordinator = result.coordinator;
    }
    return result.coordinator;
  }

  protected override async requestTransactionCoordinator(
    transactionalId: string,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    coordinatorErrorCode: (body: Uint8Array, apiVersion: number) => number,
    deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs,
    retryableResponseError?: (errorCode: number) => boolean,
  ): Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }> {
    let lastRetryableError: Error | undefined;
    for (let attempt = 0; Date.now() < deliveryDeadlineMs; attempt += 1) {
      const remainingTimeoutMs = Math.max(1, Math.floor(deliveryDeadlineMs - Date.now()));
      let coordinator: KafkaCoordinator;
      try {
        coordinator = await this.lookupTransactionCoordinator(
          transactionalId,
          false,
          Math.min(this.requestTimeoutMs, remainingTimeoutMs),
        );
      } catch (cause) {
        if (!this.isRetryableCoordinatorFailure(cause)) {
          throw cause;
        }
        lastRetryableError = cause;
        await this.waitForCoordinatorRetry(attempt, deliveryDeadlineMs);
        continue;
      }
      let response: KafkaResponse;
      let apiVersion: number;
      try {
        const result = await this.requestBrokerWithVersion(
          coordinator,
          apiKey,
          supportedVersions,
          bodyForVersion,
          {
            connectionRole: 'producer',
            timeoutMs: Math.min(this.requestTimeoutMs, remainingTimeoutMs),
          },
        );
        response = result.response;
        apiVersion = result.apiVersion;
      } catch (cause) {
        if (!(cause instanceof KafkaTransportError)) {
          throw cause;
        }
        lastRetryableError = cause;
        this.refreshTransactionCoordinator(transactionalId);
        await this.waitForCoordinatorRetry(attempt, deliveryDeadlineMs);
        continue;
      }
      const errorCode = coordinatorErrorCode(response.body, apiVersion);
      const isCoordinatorError = this.isCoordinatorError(errorCode);
      if (!isCoordinatorError && retryableResponseError?.(errorCode) !== true) {
        return { response, apiVersion };
      }
      lastRetryableError = new KafkaBrokerError(errorCode,
        `Kafka transaction coordinator returned ${brokerErrorNames.get(errorCode) ?? `error ${errorCode}`}`);
      if (isCoordinatorError) {
        this.refreshTransactionCoordinator(transactionalId);
      }
      await this.waitForCoordinatorRetry(attempt, deliveryDeadlineMs);
    }
    throw lastRetryableError ?? new KafkaTransportError('Kafka transaction coordinator delivery deadline expired');
  }

  protected async waitForCoordinatorRetry(attempt: number, deliveryDeadlineMs: number): Promise<void> {
    await waitForKafkaCoordinatorRetry(attempt, deliveryDeadlineMs);
  }

  protected isCoordinatorError(errorCode: number): boolean {
    return isKafkaCoordinatorError(errorCode);
  }

  protected refreshTransactionCoordinator(transactionalId?: string): void {
    if (transactionalId === undefined || transactionalId === this.transactionalId) {
      this.transactionCoordinator = undefined;
    }
  }

  protected override async addTransactionalPartition(
    topic: string,
    partition: number,
    deliveryDeadlineMs = Date.now() + this.deliveryTimeoutMs,
  ): Promise<void> {
    const key = JSON.stringify([topic, partition]);
    if (this.transactionPartitions.has(key)) {
      return;
    }
    if (this.transactionV2ForCurrentTransaction) {
      this.transactionPartitions.add(key);
      this.transactionHasOperations = true;
      return;
    }
    const transactionalId = this.transactionalId;
    if (transactionalId === undefined || this.producerId === undefined || this.producerEpoch < 0) {
      throw new KafkaProtocolError('Kafka transaction producer identity is not initialized');
    }
    const producerId = this.producerId;
    const producerEpoch = this.producerEpoch;
    this.transactionHasOperations = true;
    const { response, apiVersion } = await this.requestTransactionCoordinator(
      transactionalId,
      addPartitionsToTxnApiKey,
      { minimum: 0, maximum: addPartitionsToTxnClientApiMaxVersion },
      (requestApiVersion) => encodeAddPartitionsToTxnRequest(requestApiVersion, {
        transactionalId,
        producerId,
        producerEpoch,
        topics: [{ name: topic, partitions: [partition] }],
      }),
      (body, responseApiVersion) => decodeAddPartitionsToTxnResponse(responseApiVersion, body).topics
        .find((entry) => entry.name === topic)?.partitions
        .find((entry) => entry.partitionIndex === partition)?.errorCode ?? 0,
      deliveryDeadlineMs,
      (errorCode) => errorCode === concurrentTransactions,
    );
    const result = decodeAddPartitionsToTxnResponse(apiVersion, response.body);
    const partitionResult = result.topics
      .find((entry) => entry.name === topic)?.partitions
      .find((entry) => entry.partitionIndex === partition);
    if (!partitionResult) {
      throw new KafkaProtocolError(`AddPartitionsToTxn response omitted ${topic} partition ${partition}`);
    }
    if (partitionResult.errorCode !== 0) {
      throw this.produceError(partitionResult.errorCode, topic, partition);
    }
    this.transactionPartitions.add(key);
    this.transactionHasOperations = true;
  }
}

function validateAbortAdminTransactionOptions(options: {
  readonly topic: string;
  readonly partition: number;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly coordinatorEpoch: number;
}): void {
  if (!options.topic || !Number.isSafeInteger(options.partition) || options.partition < 0 ||
    options.producerId < 0n || !Number.isSafeInteger(options.producerEpoch) || options.producerEpoch < 0 ||
    options.producerEpoch > 0x7fff || !Number.isSafeInteger(options.coordinatorEpoch) ||
    options.coordinatorEpoch < 0 || options.coordinatorEpoch > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka transaction abort requires a valid topic, partition, producer, and coordinator identity');
  }
}
