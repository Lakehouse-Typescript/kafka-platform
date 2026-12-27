import { KafkaProtocolError } from '../errors.js';
import { defaultKafkaGzipCompressionLevel, defaultKafkaLz4CompressionLevel, defaultKafkaZstdCompressionLevel, isKafkaGzipCompressionLevel, isKafkaLz4CompressionLevel, isKafkaZstdCompressionLevel } from '../protocol/compression.js';
import { type KafkaDescribeTopicPartitionsRequest } from '../protocol/topic-partitions.js';
import { type KafkaDescribeClusterRequest } from '../protocol/describe-cluster.js';
import type { KafkaAbortAdminTransactionOptions, KafkaDescribeProducersOptions } from './kafka-client-public-types.js';
import type {
  KafkaAdminClient,
  KafkaAdminCluster,
  KafkaAdminConfigs,
  KafkaAdminGroups,
  KafkaAdminQuotas,
  KafkaAdminSecurity,
  KafkaAdminTelemetry,
  KafkaAdminTopics,
  KafkaAdminTransactions,
} from './kafka-client-admin-types.js';
import { type KafkaUpdateFeaturesOptions } from '../protocol/update-features.js';
import { type KafkaControllerRegistrationRequest } from '../protocol/controller-lifecycle.js';
import { type KafkaCreateDelegationTokenRequest, type KafkaDescribeDelegationTokenRequest, type KafkaExpireDelegationTokenRequest, type KafkaRenewDelegationTokenRequest } from '../protocol/delegation-token.js';
import { type KafkaAddRaftVoterRequest, type KafkaRemoveRaftVoterRequest } from '../protocol/raft-voters.js';
import { type KafkaConsumerGroupHeartbeatRequest } from '../protocol/consumer-group.js';
import { type KafkaShareGroupDescribeRequest, type KafkaShareGroupHeartbeatRequest } from '../protocol/share.js';
import { type KafkaStreamsGroupHeartbeatRequest, type KafkaStreamsGroupTopologyDescriptionUpdateRequest } from '../protocol/streams-group.js';
import { type KafkaAlterShareGroupOffsetsRequest, type KafkaDeleteShareGroupOffsetsRequest, type KafkaDescribeShareGroupOffsetsRequest } from '../protocol/share-offsets.js';
import { type KafkaListConfigResourcesRequest } from '../protocol/config-resources.js';
import { type KafkaGetTelemetrySubscriptionsRequest, type KafkaPushTelemetryRequest } from '../protocol/telemetry.js';
import { type KafkaAclFilter } from '../protocol/acl.js';
import { type KafkaAlterClientQuotasRequest, type KafkaDescribeClientQuotasRequest } from '../protocol/client-quotas.js';
import { KafkaConsumer, type KafkaConsumerOptions } from './kafka-consumer.js';
import { KafkaShareConsumer, type KafkaShareConsumerOptions } from './kafka-share-consumer.js';
import { KafkaAdminApi } from './kafka-admin-api.js';
import { kafkaErrorNames as brokerErrorNames } from '../protocol/error-codes.js';
import { defaultConnectionTimeoutMs, defaultDeliveryTimeoutMs, defaultMaxFrameBytes, defaultMetadataRefreshIntervalMs, defaultProducerBatchSizeBytes, defaultProducerBufferMemoryBytes, defaultProducerLingerMs, defaultRequestTimeoutMs, defaultTransactionTimeoutMs, deriveScramSaltedPassword, metadataApiKey, metadataRequestBody, parseBrokerAddress, positiveInteger, scramMechanismId, validateScramCredentialInput } from './kafka-client-shared.js';
import type { KafkaAlterConfigsOptions, KafkaAlterGroupOffsetsOptions, KafkaAlterPartitionReassignmentsOptions, KafkaAlterReplicaLogDirsOptions, KafkaAlterUserScramCredentialsOptions, KafkaClientConnectionRole, KafkaClientOptions, KafkaCreateAclsOptions, KafkaCreatePartitionsOptions, KafkaCreateTopicsOptions, KafkaDeleteAclsOptions, KafkaDeleteGroupsOptions, KafkaDeleteOffsetsOptions, KafkaDeleteRecordsOptions, KafkaDeleteTopicsOptions, KafkaDescribeConfigsOptions, KafkaDescribeConsumerGroupsOptions, KafkaDescribeFeaturesOptions, KafkaDescribeGroupsOptions, KafkaDescribeLogDirsOptions, KafkaDescribeStreamsGroupsOptions, KafkaDescribeTransactionsOptions, KafkaElectLeadersOptions, KafkaFetchGroupOffsetsOptions, KafkaIncrementalAlterConfigsOptions, KafkaListGroupsOptions, KafkaListOffsetsOptions, KafkaListPartitionReassignmentsOptions, KafkaListTransactionsOptions, KafkaRemoveGroupMembersOptions } from './kafka-client-shared.js';
import { KafkaClientTransactions } from './kafka-client-transactions.js';
import { KafkaClientTelemetryReporter, type KafkaClientTelemetryMetric } from './kafka-client-telemetry.js';
import { getTelemetrySubscriptionsApiKey, pushTelemetryApiKey } from '../protocol/telemetry.js';
export { parseBrokerAddress } from './kafka-client-shared.js';
export type { KafkaAdminClient } from './kafka-client-admin-types.js';
export type { KafkaBrokerAddress, KafkaClientOptions, KafkaSendOptions, KafkaDeleteRecordsOptions, KafkaDescribeFeaturesOptions, KafkaDescribeLogDirsOptions, KafkaDescribeLogDirsBrokerResponse, KafkaAlterReplicaLogDirsOptions, KafkaAlterReplicaLogDirsBrokerResponse, KafkaElectLeadersOptions, KafkaAlterPartitionReassignmentsOptions, KafkaListPartitionReassignmentsOptions, KafkaDescribeTransactionsOptions, KafkaListTransactionsOptions, KafkaCreateTopicsOptions, KafkaCreatePartitionsOptions, KafkaDeleteTopicsOptions, KafkaCreateAclsOptions, KafkaDeleteAclsOptions, KafkaListGroupsOptions, KafkaDescribeGroupsOptions, KafkaDescribeConsumerGroupsOptions, KafkaDescribeStreamsGroupsOptions, KafkaDeleteGroupsOptions, KafkaRemoveGroupMembersOptions, KafkaDeleteOffsetsOptions, KafkaFetchGroupOffsetsOptions, KafkaFetchGroupOffsetsResponse, KafkaAlterGroupOffsetsOptions, KafkaAlterGroupOffsetsResponse, KafkaDescribeConfigsOptions, KafkaIncrementalAlterConfigsOptions, KafkaAlterConfigsOptions, KafkaAlterUserScramCredentialsOptions, KafkaTransactionalOffset, KafkaTransactionalGroupMetadata, KafkaRecordMetadata, KafkaDeleteRecordsResult, KafkaOffsetAtTimestamp, KafkaOffsetBounds, KafkaListOffsetsOptions, KafkaListOffsetsResult } from './kafka-client-shared.js';
export type { KafkaApiVersionsResponse } from '../protocol/api-versions.js';
export type { KafkaDescribeShareGroupOffsetsRequest, KafkaDescribeShareGroupOffsetsResponse } from '../protocol/share-offsets.js';
export type { KafkaClientTelemetryMetric } from './kafka-client-telemetry.js';

function normalizeBootstrapOptions(options: KafkaClientOptions) {
  const brokerAddresses = options.brokers ?? [];
  const controllerAddresses = options.controllers ?? [];
  if (brokerAddresses.length === 0 && controllerAddresses.length === 0) {
    throw new KafkaProtocolError('At least one Kafka bootstrap broker or controller is required');
  }
  const brokers = brokerAddresses.map(parseBrokerAddress);
  const controllers = controllerAddresses.map(parseBrokerAddress);
  const clientId = options.clientId ?? 'kafka-platform';
  const onLog = options.onLog;
  const onRequest = options.onRequest;
  if (clientId.length === 0) {
    throw new KafkaProtocolError('Kafka client ID must not be empty');
  }
  return { brokers, controllers, clientId, onLog, onRequest };
}

function normalizeTimeoutOptions(options: KafkaClientOptions) {
  const bootstrapResolveTimeoutMs = options.bootstrapResolveTimeoutMs ?? 0;
  if (!Number.isSafeInteger(bootstrapResolveTimeoutMs) || bootstrapResolveTimeoutMs < 0) {
    throw new KafkaProtocolError('bootstrapResolveTimeoutMs must be a non-negative safe integer');
  }
  const connectionTimeoutMs = positiveInteger(
    options.connectionTimeoutMs ?? defaultConnectionTimeoutMs,
    'connectionTimeoutMs',
  );
  const requestTimeoutMs = positiveInteger(
    options.requestTimeoutMs ?? defaultRequestTimeoutMs,
    'requestTimeoutMs',
  );
  const deliveryTimeoutMs = positiveInteger(
    options.deliveryTimeoutMs ?? defaultDeliveryTimeoutMs,
    'deliveryTimeoutMs',
  );
  const metadataRefreshIntervalMs = options.metadataRefreshIntervalMs ?? defaultMetadataRefreshIntervalMs;
  if (!Number.isSafeInteger(metadataRefreshIntervalMs) || metadataRefreshIntervalMs < 0 ||
    metadataRefreshIntervalMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('metadataRefreshIntervalMs must be a non-negative INT32');
  }
  const maxFrameBytes = positiveInteger(options.maxFrameBytes ?? defaultMaxFrameBytes, 'maxFrameBytes');
  const enableMetricsPush = options.enableMetricsPush ?? true;
  if (typeof enableMetricsPush !== 'boolean') {
    throw new KafkaProtocolError('enableMetricsPush must be a boolean');
  }
  const batchSizeBytes = positiveInteger(
    options.batchSizeBytes ?? defaultProducerBatchSizeBytes,
    'batchSizeBytes',
  );
  const bufferMemoryBytes = positiveInteger(
    options.bufferMemoryBytes ?? defaultProducerBufferMemoryBytes,
    'bufferMemoryBytes',
  );
  return {
    bootstrapResolveTimeoutMs,
    connectionTimeoutMs,
    requestTimeoutMs,
    deliveryTimeoutMs,
    metadataRefreshIntervalMs,
    maxFrameBytes,
    batchSizeBytes,
    bufferMemoryBytes,
    enableMetricsPush,
  };
}

function normalizeProducerOptions(options: KafkaClientOptions) {
  const compression = options.compression ?? 'none';
  if (!(compression === 'none' || compression === 'gzip' || compression === 'snappy' ||
    compression === 'lz4' || compression === 'zstd')) {
    throw new KafkaProtocolError('Kafka producer compression codec must be none, gzip, snappy, lz4, or zstd');
  }
  const compressionLevels = normalizeCompressionLevels(options);
  const lingerMs = options.lingerMs ?? defaultProducerLingerMs;
  if (!Number.isSafeInteger(lingerMs) || lingerMs < 0 || lingerMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka producer linger time must be a non-negative INT32');
  }
  const idempotentOption = options.idempotent;
  if (idempotentOption !== undefined && typeof idempotentOption !== 'boolean') {
    throw new KafkaProtocolError('Kafka producer idempotence setting must be a boolean');
  }
  const idempotent = idempotentOption ?? true;
  const idempotentExplicitlyEnabled = idempotentOption === true;
  const transactionalId = options.transactionalId;
  const transactionTimeoutMs = options.transactionTimeoutMs ?? defaultTransactionTimeoutMs;
  const enable2Pc = options.enable2Pc ?? false;
  if (!Number.isSafeInteger(transactionTimeoutMs) || transactionTimeoutMs < 1 ||
    transactionTimeoutMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('transactionTimeoutMs must be a positive INT32');
  }
  if (transactionalId !== undefined && transactionalId.length === 0) {
    throw new KafkaProtocolError('Kafka transactional ID must not be empty');
  }
  if (transactionalId !== undefined && idempotentOption === false) {
    throw new KafkaProtocolError('Kafka transactions require producer idempotence');
  }
  if (enable2Pc && transactionalId === undefined) {
    throw new KafkaProtocolError('Kafka two-phase commit requires a transactional ID');
  }
  const tlsOptions = normalizeTlsOptions(options.tls);
  const saslOptions = options.sasl;
  return {
    compression,
    ...compressionLevels,
    lingerMs,
    idempotent,
    idempotentExplicitlyEnabled,
    transactionalId,
    transactionTimeoutMs,
    enable2Pc,
    tlsOptions,
    saslOptions,
  };
}

function normalizeCompressionLevels(options: KafkaClientOptions): Required<Pick<
  KafkaClientOptions,
  'compressionGzipLevel' | 'compressionLz4Level' | 'compressionZstdLevel'
>> {
  const gzip = options.compressionGzipLevel ?? defaultKafkaGzipCompressionLevel;
  const lz4 = options.compressionLz4Level ?? defaultKafkaLz4CompressionLevel;
  const zstd = options.compressionZstdLevel ?? defaultKafkaZstdCompressionLevel;
  if (!isKafkaGzipCompressionLevel(gzip)) {
    throw new KafkaProtocolError('compressionGzipLevel must be -1 or between 1 and 9');
  }
  if (!isKafkaLz4CompressionLevel(lz4)) {
    throw new KafkaProtocolError('compressionLz4Level must be between 1 and 17');
  }
  if (!isKafkaZstdCompressionLevel(zstd)) {
    throw new KafkaProtocolError('compressionZstdLevel must be between -131072 and 22');
  }
  return { compressionGzipLevel: gzip, compressionLz4Level: lz4, compressionZstdLevel: zstd };
}

function normalizeTlsOptions(tls: KafkaClientOptions['tls']) {
  if (tls === true) {
    return {};
  }
  if (tls === false || tls === undefined) {
    return undefined;
  }
  return tls;
}

function normalizeKafkaClientOptions(options: KafkaClientOptions) {
  return {
    ...normalizeBootstrapOptions(options),
    ...normalizeTimeoutOptions(options),
    ...normalizeProducerOptions(options),
  };
}

export class KafkaClient extends KafkaClientTransactions {
  private telemetryReporter!: KafkaClientTelemetryReporter;

  readonly telemetry = Object.freeze({
    clientInstanceId: (timeoutMs?: number) => this.getClientTelemetryInstanceId(timeoutMs),
    registerMetric: (metric: KafkaClientTelemetryMetric) => this.telemetryReporter.registerMetric(metric),
  });

  readonly admin: KafkaAdminClient = Object.freeze({
    topics: Object.freeze({
      fetchOffsetBounds: (topic: string) => this.fetchOffsetBounds(topic),
      fetchOffsetsAtTimestamp: (topic: string, timestamp: bigint) =>
        this.fetchOffsetsAtTimestamp(topic, timestamp),
      listOffsets: (options: KafkaListOffsetsOptions) => this.listOffsets(options),
      describeTopicPartitions: (request?: KafkaDescribeTopicPartitionsRequest) =>
        this.describeTopicPartitions(request),
      describeProducers: (request: KafkaDescribeProducersOptions) => this.describeProducers(request),
      describeLogDirs: (request?: KafkaDescribeLogDirsOptions) => this.describeLogDirs(request),
      alterReplicaLogDirs: (request: KafkaAlterReplicaLogDirsOptions) => this.alterReplicaLogDirs(request),
      electLeaders: (request?: KafkaElectLeadersOptions) => this.electLeaders(request),
      alterPartitionReassignments: (request: KafkaAlterPartitionReassignmentsOptions) =>
        this.alterPartitionReassignments(request),
      listPartitionReassignments: (request?: KafkaListPartitionReassignmentsOptions) =>
        this.listPartitionReassignments(request),
      deleteRecords: (options: KafkaDeleteRecordsOptions) => this.deleteRecords(options),
      createTopics: (options: KafkaCreateTopicsOptions) => this.createTopics(options),
      createPartitions: (options: KafkaCreatePartitionsOptions) => this.createPartitions(options),
      deleteTopics: (options: KafkaDeleteTopicsOptions) => this.deleteTopics(options),
    } satisfies KafkaAdminTopics),
    transactions: Object.freeze({
      describeTransactions: (request: KafkaDescribeTransactionsOptions) => this.describeTransactions(request),
      listTransactions: (request?: KafkaListTransactionsOptions) => this.listTransactions(request),
      abortTransaction: (options: KafkaAbortAdminTransactionOptions) => this.abortAdminTransaction(options),
      forceTerminateTransaction: (transactionalId: string) => this.forceTerminateTransaction(transactionalId),
    } satisfies KafkaAdminTransactions),
    cluster: Object.freeze({
      describeMetadataQuorum: () => this.describeMetadataQuorum(),
      describeFeatures: (options?: KafkaDescribeFeaturesOptions) => this.describeFeatures(options),
      addRaftVoter: (request: KafkaAddRaftVoterRequest) => this.addRaftVoter(request),
      removeRaftVoter: (request: KafkaRemoveRaftVoterRequest) => this.removeRaftVoter(request),
      unregisterBroker: (brokerId: number) => this.unregisterBroker(brokerId),
      registerController: (request: KafkaControllerRegistrationRequest) => this.registerController(request),
      unregisterController: (controllerId: number) => this.unregisterController(controllerId),
      describeCluster: (request?: KafkaDescribeClusterRequest) => this.describeCluster(request),
      updateFeatures: (options: KafkaUpdateFeaturesOptions) => this.updateFeatures(options),
      updateFeaturesWithResults: (options: KafkaUpdateFeaturesOptions) => this.updateFeaturesWithResults(options),
    } satisfies KafkaAdminCluster),
    security: Object.freeze({
      describeAcls: (filter: KafkaAclFilter) => this.describeAcls(filter),
      createAcls: (options: KafkaCreateAclsOptions) => this.createAcls(options),
      deleteAcls: (options: KafkaDeleteAclsOptions) => this.deleteAcls(options),
      describeUserScramCredentials: (users?: readonly string[]) => this.describeUserScramCredentials(users),
      alterUserScramCredentials: (options: KafkaAlterUserScramCredentialsOptions) =>
        this.alterUserScramCredentials(options),
      createDelegationToken: (request: KafkaCreateDelegationTokenRequest) => this.createDelegationToken(request),
      renewDelegationToken: (request: KafkaRenewDelegationTokenRequest) => this.renewDelegationToken(request),
      expireDelegationToken: (request: KafkaExpireDelegationTokenRequest) => this.expireDelegationToken(request),
      describeDelegationTokens: (request?: KafkaDescribeDelegationTokenRequest) =>
        this.describeDelegationTokens(request),
    } satisfies KafkaAdminSecurity),
    quotas: Object.freeze({
      describeClientQuotas: (request: KafkaDescribeClientQuotasRequest) => this.describeClientQuotas(request),
      alterClientQuotas: (request: KafkaAlterClientQuotasRequest) => this.alterClientQuotas(request),
    } satisfies KafkaAdminQuotas),
    groups: Object.freeze({
      listGroups: (options: KafkaListGroupsOptions = {}) => this.listGroups(options),
      consumerGroupHeartbeat: (request: KafkaConsumerGroupHeartbeatRequest) =>
        this.consumerGroupHeartbeat(request),
      shareGroupHeartbeat: (request: KafkaShareGroupHeartbeatRequest) => this.shareGroupHeartbeat(request),
      streamsGroupHeartbeat: (request: KafkaStreamsGroupHeartbeatRequest) => this.streamsGroupHeartbeat(request),
      streamsGroupTopologyDescriptionUpdate: (request: KafkaStreamsGroupTopologyDescriptionUpdateRequest) =>
        this.streamsGroupTopologyDescriptionUpdate(request),
      describeShareGroups: (options: KafkaShareGroupDescribeRequest) => this.describeShareGroups(options),
      describeShareGroupOffsets: (request: KafkaDescribeShareGroupOffsetsRequest) =>
        this.describeShareGroupOffsets(request),
      alterShareGroupOffsets: (request: KafkaAlterShareGroupOffsetsRequest) => this.alterShareGroupOffsets(request),
      deleteShareGroupOffsets: (request: KafkaDeleteShareGroupOffsetsRequest) =>
        this.deleteShareGroupOffsets(request),
      describeGroups: (options: KafkaDescribeGroupsOptions) => this.describeGroups(options),
      describeConsumerGroups: (options: KafkaDescribeConsumerGroupsOptions) => this.describeConsumerGroups(options),
      describeStreamsGroups: (options: KafkaDescribeStreamsGroupsOptions) => this.describeStreamsGroups(options),
      deleteGroups: (options: KafkaDeleteGroupsOptions) => this.deleteGroups(options),
      removeMembersFromConsumerGroup: (options: KafkaRemoveGroupMembersOptions) =>
        this.removeMembersFromConsumerGroup(options),
      deleteShareGroups: (options: KafkaDeleteGroupsOptions) => this.deleteShareGroups(options),
      deleteOffsets: (options: KafkaDeleteOffsetsOptions) => this.deleteOffsets(options),
      fetchOffsets: (options: KafkaFetchGroupOffsetsOptions) => this.fetchGroupOffsets(options),
      alterOffsets: (options: KafkaAlterGroupOffsetsOptions) => this.alterGroupOffsets(options),
    } satisfies KafkaAdminGroups),
    configs: Object.freeze({
      listConfigResources: (request?: KafkaListConfigResourcesRequest) => this.listConfigResources(request),
      describeConfigs: (options: KafkaDescribeConfigsOptions) => this.describeConfigs(options),
      incrementalAlterConfigs: (options: KafkaIncrementalAlterConfigsOptions) =>
        this.incrementalAlterConfigs(options),
      alterConfigs: (options: KafkaAlterConfigsOptions) => this.alterConfigs(options),
    } satisfies KafkaAdminConfigs),
    telemetry: Object.freeze({
      getSubscriptions: (request: KafkaGetTelemetrySubscriptionsRequest) => this.getTelemetrySubscriptions(request),
      push: (request: KafkaPushTelemetryRequest) => this.pushTelemetry(request),
    } satisfies KafkaAdminTelemetry),
  } satisfies KafkaAdminClient);

  constructor(options: KafkaClientOptions) {
    super();
    Object.assign(this, normalizeKafkaClientOptions(options));
    this.telemetryReporter = new KafkaClientTelemetryReporter({
      getSubscriptions: (clientInstanceId) => this.getTelemetrySubscriptions({ clientInstanceId }),
      push: (request) => this.pushTelemetry(request),
      ...(this.onLog === undefined ? {} : { onLog: this.onLog }),
    });
    this.onProducerQueueTime = (durationMs) => this.telemetryReporter.observeProducerQueueTime(durationMs);
    this.onProducerThrottleTime = (durationMs) => this.telemetryReporter.observeProducerThrottleTime(durationMs);
    this.onConnectionCreation = (role) => this.telemetryReporter.observeConnectionCreation(role);
    const requestObserver = this.onRequest;
    if (this.enableMetricsPush || requestObserver) {
      this.onRequest = (event) => {
        if (this.enableMetricsPush) {
          this.telemetryReporter.observeRequest(event);
        }
        return requestObserver?.(event);
      };
    }
    this.adminApi = new KafkaAdminApi({
      requestTimeoutMs: this.requestTimeoutMs,
      metadataApiKey,
      brokerErrorNames,
      metadataRequestBody: (topics, apiVersion) => metadataRequestBody(topics, apiVersion),
      scramMechanismId: (mechanism) => scramMechanismId(mechanism),
      validateScramCredentialInput: (input) => validateScramCredentialInput(input),
      deriveScramSaltedPassword: (password, salt, iterations, mechanism) =>
        deriveScramSaltedPassword(password, salt, iterations, mechanism),
      fetchMetadata: (topics, requestTimeoutMs) => this.fetchMetadata(topics, requestTimeoutMs),
      produceError: (errorCode, topic, partition) => this.produceError(errorCode, topic, partition),
      requestToBroker: (broker, apiKey, versions, body, expectResponse, requestOptions) =>
        this.requestToBroker(broker, apiKey, versions, body, expectResponse, requestOptions),
      requestBootstrapBroker: (apiKey, versions, body, requestOptions) =>
        this.requestBootstrapBroker(apiKey, versions, body, requestOptions),
      requestBroker: (broker, apiKey, versions, body, requestOptions) =>
        this.requestBroker(broker, apiKey, versions, body, requestOptions),
      requestBrokerWithVersion: (broker, apiKey, versions, bodyForVersion, requestOptions) =>
        this.requestBrokerWithVersion(broker, apiKey, versions, bodyForVersion, requestOptions),
      requestAdminBroker: (apiKey, versions, body) => this.requestAdminBroker(apiKey, versions, body),
      requestAdminBrokerWithVersion: (apiKey, versions, bodyForVersion, minimumTimeoutMs) =>
        this.requestAdminBrokerWithVersion(apiKey, versions, bodyForVersion, minimumTimeoutMs),
    });
  }

  override async connect(): Promise<void> {
    await super.connect();
    this.startTelemetry();
  }

  /** @internal */
  async connectWithRole(role: KafkaClientConnectionRole): Promise<void> {
    await this.connectInternal(undefined, role);
    this.startTelemetry();
  }

  private startTelemetry(): void {
    if (this.enableMetricsPush && this.supportsClientTelemetry()) {
      this.telemetryReporter.start();
    }
  }

  /** Calls `disconnectAsync()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.disconnectAsync();
  }

  override disconnect(): void {
    this.telemetryReporter.stop();
    super.disconnect();
  }

  async disconnectAsync(): Promise<void> {
    await this.telemetryReporter.terminate();
    this.disconnect();
  }

  /** @internal */
  registerBuiltinTelemetryMetric(metric: KafkaClientTelemetryMetric): () => void {
    return this.telemetryReporter.registerBuiltinMetric(metric);
  }

  /** @internal */
  observeConsumerRebalanceLatency(durationMs: number): void {
    this.telemetryReporter.observeConsumerRebalanceLatency(durationMs);
  }

  private async getClientTelemetryInstanceId(timeoutMs = this.requestTimeoutMs): Promise<string | null> {
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka client telemetry timeout must be a non-negative INT32');
    }
    if (!this.enableMetricsPush) {
      return null;
    }
    await this.connect();
    if (!this.supportsClientTelemetry()) {
      return null;
    }
    return this.telemetryReporter.clientInstanceId(timeoutMs);
  }

  private supportsClientTelemetry(): boolean {
    const supportedApiKeys = new Set(this.apiVersionList.map(({ apiKey }) => apiKey));
    return supportedApiKeys.has(getTelemetrySubscriptionsApiKey) &&
      supportedApiKeys.has(pushTelemetryApiKey);
  }

  consumer(options: KafkaConsumerOptions): KafkaConsumer {
    return new KafkaConsumer(this, options, this.onLog);
  }

  shareConsumer(options: KafkaShareConsumerOptions): KafkaShareConsumer {
    return new KafkaShareConsumer(this, options);
  }
}
