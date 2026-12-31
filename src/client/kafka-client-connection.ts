import { kafkaErrorNames as brokerErrorNames, rebootstrapRequired, unknownTopicOrPartition } from '../protocol/error-codes.js';
import { lookup } from 'node:dns/promises';
import { isIP } from 'node:net';
import { KafkaBootstrapResolutionError, KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { requestHeaderVersionForApi as requestHeaderVersion, responseHeaderVersionForApi as responseHeaderVersion } from '../protocol/frame.js';
import { apiVersionsKey, negotiateApiVersion, type KafkaApiVersion, type KafkaApiVersionsResponse, type KafkaFinalizedFeature } from '../protocol/api-versions.js';
import { decodeMetadataResponse, decodeMetadataResponseV1, type KafkaBroker, type KafkaMetadata, type KafkaMetadataTopicInput, type KafkaPartitionMetadata } from '../protocol/metadata.js';
import { type KafkaProduceMessage } from '../protocol/produce.js';
import { KafkaConnection, type KafkaResponse } from '../network/kafka-connection.js';
import { emitKafkaLog } from '../observability.js';
import { authenticateKafkaConnection } from './sasl.js';
import { KafkaBrokerConnectionError, assertMetadataSuccess, canRefreshMetadataFromAnotherBroker, isRetryableBootstrapConnectionFailure, isRetryableMetadataRefreshFailure, kafkaClientDebug, mergeKafkaMetadata, metadataApiKey, metadataRequestBody, positiveInteger, positiveMurmur2, requestApiVersions, requestKafkaAdminOnController, topicMetadataRetryIntervalMs, waitForAbort, waitForKafkaRetry } from './kafka-client-shared.js';
import type { KafkaBrokerAddress, KafkaBrokerConnection, KafkaBrokerRequestOptions } from './kafka-client-shared.js';
import { KafkaClientBase } from './kafka-client-base.js';

const partitionKeyEncoder = new TextEncoder();

interface KafkaBootstrapConnectionTarget {
  readonly bootstrapAddress: KafkaBrokerAddress;
  readonly connectHost: string;
  readonly tlsServername?: string;
}

interface KafkaBootstrapLookupResult {
  readonly bootstrapAddress: KafkaBrokerAddress;
  readonly results: readonly { readonly address: string; readonly family: number }[];
  readonly error: unknown | undefined;
}

interface KafkaPartitionRouting {
  readonly byIndex: ReadonlyMap<number, KafkaPartitionMetadata>;
  available?: readonly KafkaPartitionMetadata[];
}

function isRebootstrapRequired(cause: unknown): cause is KafkaBrokerError {
  return cause instanceof KafkaBrokerError && cause.errorCode === rebootstrapRequired;
}

function requestTiming(options: KafkaBrokerRequestOptions) {
  const { deliveryDeadlineMs, minimumTimeoutMs, signal } = options;
  let { timeoutMs } = options;
  if (deliveryDeadlineMs !== undefined) {
    // Connection setup and encoding can consume the budget before timers run.
    const remainingMs = deliveryDeadlineMs - Date.now();
    if (remainingMs <= 0) {
      throw new KafkaTransportError('Kafka Produce delivery deadline expired');
    }
    timeoutMs = Math.min(timeoutMs ?? remainingMs, remainingMs);
  }
  return {
    ...(deliveryDeadlineMs === undefined ? {} : { deliveryDeadlineMs }),
    ...(minimumTimeoutMs === undefined ? {} : { minimumTimeoutMs }),
    ...(timeoutMs === undefined ? {} : { timeoutMs }),
    ...(signal === undefined ? {} : { signal }),
  };
}

function mergeApiVersionsResponses(
  preferred: KafkaApiVersionsResponse,
  fallback: KafkaApiVersionsResponse,
): KafkaApiVersionsResponse {
  const featureInfo = preferred.finalizedFeaturesEpoch >= fallback.finalizedFeaturesEpoch
    ? preferred
    : fallback;
  return {
    ...preferred,
    supportedFeatures: preferred.supportedFeatures.length > 0
      ? preferred.supportedFeatures
      : fallback.supportedFeatures,
    finalizedFeaturesEpoch: featureInfo.finalizedFeaturesEpoch,
    finalizedFeatures: featureInfo.finalizedFeatures,
    zkMigrationReady: preferred.zkMigrationReady || fallback.zkMigrationReady,
  };
}

export abstract class KafkaClientConnection extends KafkaClientBase {
  private readonly orderedPartitionCache = new WeakMap<
    readonly KafkaPartitionMetadata[], readonly KafkaPartitionMetadata[]
  >();

  private readonly partitionRoutingCache = new WeakMap<readonly KafkaPartitionMetadata[], KafkaPartitionRouting>();

  private bootstrapResolutionError: KafkaBootstrapResolutionError | undefined;

  private apiVersionsResponse: KafkaApiVersionsResponse | undefined;

  private finalizedFeaturesEpoch = -1n;

  private finalizedFeatures: readonly KafkaFinalizedFeature[] = [];

  private readonly connectionCreationObserved = new WeakSet<KafkaConnection>();

  protected readonly closeController = new AbortController();

  /** @internal */
  get disconnectSignal(): AbortSignal {
    return this.closeController.signal;
  }

  get connected(): boolean {
    return (this.state === 'connected' && this.connection?.connected === true) ||
      this.controllerBootstrapConnection?.connection.connected === true ||
      [...this.nodeConnections.values()].some(({ connection }) => connection.connected);
  }

  get apiVersions(): readonly KafkaApiVersion[] {
    return this.apiVersionList.length > 0
      ? this.apiVersionList
      : this.controllerBootstrapConnection?.apiVersions ??
        [...this.nodeConnections.values()][0]?.apiVersions ?? [];
  }

  get metadataSnapshot(): KafkaMetadata | undefined {
    return this.metadataValue;
  }

  protected isTransactionV2Finalized(): boolean {
    return (this.finalizedFeatures.find(({ name }) => name === 'transaction.version')?.maxVersionLevel ?? 0) >= 2;
  }

  private observeFinalizedFeatures(apiVersionsResponse: KafkaApiVersionsResponse): void {
    if (apiVersionsResponse.finalizedFeaturesEpoch > this.finalizedFeaturesEpoch) {
      this.finalizedFeaturesEpoch = apiVersionsResponse.finalizedFeaturesEpoch;
      this.finalizedFeatures = apiVersionsResponse.finalizedFeatures;
    }
  }

  protected isClosed(): boolean {
    return this.state === 'closed';
  }

  protected waitForRetry(delayMs: number): Promise<void> {
    return waitForKafkaRetry(delayMs, this.closeController.signal);
  }

  private async withRequestTimeout<T>(
    timeoutMs: number,
    message: string,
    operation: (signal: AbortSignal) => Promise<T>,
  ): Promise<T> {
    this.closeController.signal.throwIfAborted();
    if (timeoutMs <= 0) {
      throw new KafkaTransportError(message);
    }
    // A broker connection can be shared by requests with different deadlines.
    // Cancel this request's wait while allowing the connection to finish opening.
    const controller = new AbortController();
    const signal = AbortSignal.any([this.closeController.signal, controller.signal]);
    const timer = setTimeout(() => controller.abort(new KafkaTransportError(message)), timeoutMs);
    try {
      return await waitForAbort(operation(signal), signal);
    } finally {
      clearTimeout(timer);
    }
  }

  protected withProducerDeadline<T>(
    deliveryDeadlineMs: number,
    operation: (options: KafkaBrokerRequestOptions) => Promise<T>,
    previousFailure?: Error,
  ): Promise<T> {
    const remainingMs = deliveryDeadlineMs - Date.now();
    // If a retry never started, the previous response is still the last failure.
    if (remainingMs <= 0 && previousFailure && !this.closeController.signal.aborted) {
      return Promise.reject(previousFailure);
    }
    return this.withRequestTimeout(remainingMs, 'Kafka Produce delivery deadline expired', (signal) => operation({
      connectionRole: 'producer',
      connectionTimeoutMs: Math.min(this.connectionTimeoutMs, remainingMs),
      timeoutMs: Math.min(this.requestTimeoutMs, remainingMs),
      deliveryDeadlineMs,
      signal,
    }));
  }

  protected startMetadataRefreshTimer(): void {
    if (this.metadataRefreshIntervalMs === 0 || this.metadataRefreshTimer !== undefined || this.isClosed()) {
      return;
    }
    this.metadataRefreshTimer = setInterval(() => {
      if (this.metadataRequestsInFlight > 0 || this.metadataRefreshTask !== undefined || this.isClosed()) {
        return;
      }
      const task = this.fetchMetadata().then(() => {
        this.metadataRefreshFailureReported = false;
      }).catch((cause: unknown) => {
        if (!this.onLog) {
          kafkaClientDebug('periodic metadata refresh failed: %O', cause);
          return;
        }
        if (this.metadataRefreshFailureReported) {
          return;
        }
        this.metadataRefreshFailureReported = true;
        emitKafkaLog(this.onLog, {
          level: 'warn',
          component: 'client',
          message: 'Kafka client metadata refresh failed; retries will continue',
          cause,
        });
      }).finally(() => {
        if (this.metadataRefreshTask === task) {
          this.metadataRefreshTask = undefined;
        }
      });
      this.metadataRefreshTask = task;
    }, this.metadataRefreshIntervalMs);
    this.metadataRefreshTimer.unref?.();
  }

  async connect(): Promise<void> {
    return this.connectInternal();
  }

  protected async connectInternal(
    deadlineMs?: number,
    connectionRole?: KafkaBrokerRequestOptions['connectionRole'],
  ): Promise<void> {
    if (this.isClosed()) {
      throw new KafkaTransportError('Kafka client is closed');
    }
    this.throwBootstrapResolutionError();
    if (this.brokers.length === 0) {
      throw new KafkaProtocolError('Kafka broker bootstrap addresses are required for broker APIs');
    }
    if (this.state === 'connected' && this.connection?.connected) {
      this.observeConnectionCreation(this.connection, connectionRole);
      return;
    }
    if (this.connectionTask) {
      await waitForAbort(this.connectionTask, this.closeController.signal);
      this.observeConnectionCreation(this.connection, connectionRole);
      return;
    }
    this.connection?.close();
    this.connection = undefined;
    const opening = this.connectToBootstrapBroker(deadlineMs);
    this.connectionTask = opening;
    try {
      await opening;
      this.observeConnectionCreation(this.connection, connectionRole);
    } finally {
      if (this.connectionTask === opening) {
        this.connectionTask = undefined;
      }
    }
  }

  protected async connectToBootstrapBroker(deadlineMs?: number): Promise<void> {
    this.state = 'connecting';
    let targets: readonly KafkaBootstrapConnectionTarget[];
    try {
      targets = await this.resolveBootstrapTargets(this.brokers, deadlineMs);
    } catch (cause) {
      if (!this.isClosed()) {
        this.state = 'new';
      }
      throw cause;
    }
    if (this.isClosed()) {
      throw new KafkaTransportError('Kafka client closed during connection setup');
    }
    const failures: Error[] = [];
    for (let brokerIndex = 0; brokerIndex < targets.length; brokerIndex += 1) {
      const target = targets[brokerIndex];
      if (!target) {
        continue;
      }
      const remainingMs = deadlineMs === undefined ? undefined : deadlineMs - Date.now();
      if (remainingMs !== undefined && remainingMs <= 0) {
        failures.push(new KafkaTransportError('Kafka Produce delivery deadline expired'));
        break;
      }
      const brokerAttemptTimeoutMs = remainingMs === undefined
        ? undefined
        : Math.max(1, Math.floor(remainingMs / (targets.length - brokerIndex)));
      const result = await this.connectToBootstrapTarget(target, brokerAttemptTimeoutMs, deadlineMs);
      if (result.connected) {
        return;
      }
      failures.push(result.failure);
      if (result.deadlineExpired) {
        break;
      }
    }
    this.state = 'new';
    throw new AggregateError(failures, 'Unable to connect to any Kafka bootstrap broker');
  }

  private async connectToBootstrapTarget(
    target: KafkaBootstrapConnectionTarget,
    brokerAttemptTimeoutMs: number | undefined,
    deadlineMs: number | undefined,
  ): Promise<{ readonly connected: true } | {
    readonly connected: false;
    readonly failure: Error;
    readonly deadlineExpired: boolean;
  }> {
    const broker = target.bootstrapAddress;
    const connection = new KafkaConnection({
        host: target.connectHost,
        port: broker.port,
        clientId: this.clientId,
        connectionTimeoutMs: brokerAttemptTimeoutMs === undefined
          ? this.connectionTimeoutMs
          : Math.max(1, Math.min(this.connectionTimeoutMs, brokerAttemptTimeoutMs)),
        requestTimeoutMs: brokerAttemptTimeoutMs === undefined
          ? this.requestTimeoutMs
          : Math.max(1, Math.min(this.requestTimeoutMs, brokerAttemptTimeoutMs)),
        maxFrameBytes: this.maxFrameBytes,
        ...(target.tlsServername === undefined ? {} : { tlsServername: target.tlsServername }),
        ...(this.onRequest ? { onRequest: this.onRequest } : {}),
        ...(this.tlsOptions ? { tls: this.tlsOptions } : {}),
      });
    this.connection = connection;
    const deadlineTimer = brokerAttemptTimeoutMs === undefined
      ? undefined
      : setTimeout(() => connection.close(), brokerAttemptTimeoutMs);
    try {
      await connection.connect();
      const bootstrapApiVersionsResponse = await requestApiVersions(connection, undefined, Boolean(this.saslOptions));
      const apiVersions = bootstrapApiVersionsResponse.versions;
      negotiateApiVersion(apiVersions, apiVersionsKey, { minimum: 0, maximum: 0 });
      await waitForAbort(authenticateKafkaConnection(connection, apiVersions, this.saslOptions), this.closeController.signal);
      const metadataVersion = negotiateApiVersion(apiVersions, metadataApiKey, { minimum: 0, maximum: 13 });
      const metadataResponse = await connection.request({
        apiKey: metadataApiKey,
        apiVersion: metadataVersion,
        body: metadataRequestBody(undefined, metadataVersion),
        requestHeaderVersion: requestHeaderVersion(metadataApiKey, metadataVersion),
        responseHeaderVersion: responseHeaderVersion(metadataApiKey, metadataVersion),
      });
      const metadata = decodeMetadataResponse(metadataVersion, metadataResponse.body);
      assertMetadataSuccess(metadata);
      const matchingBroker = metadata.brokers.find((candidate) =>
        candidate.port === broker.port && candidate.host.toLowerCase() === broker.host.toLowerCase());
      let verifiedApiVersionsResponse = bootstrapApiVersionsResponse;
      if (matchingBroker && metadata.clusterId) {
        verifiedApiVersionsResponse = await requestApiVersions(connection, {
          clusterId: metadata.clusterId, nodeId: matchingBroker.nodeId,
        });
      } else if (this.saslOptions) {
        verifiedApiVersionsResponse = await requestApiVersions(connection);
      }
      const apiVersionsResponse = mergeApiVersionsResponses(
        verifiedApiVersionsResponse,
        bootstrapApiVersionsResponse,
      );
      if (deadlineMs !== undefined && Date.now() >= deadlineMs) {
        throw new KafkaTransportError('Kafka Produce delivery deadline expired');
      }
      if (this.state !== 'connecting') {
        throw new KafkaTransportError('Kafka client closed during connection setup');
      }
      this.connection = connection;
      this.apiVersionsResponse = apiVersionsResponse;
      this.observeFinalizedFeatures(apiVersionsResponse);
      this.apiVersionList = apiVersionsResponse.versions;
      this.metadataValue = mergeKafkaMetadata(this.metadataValue, metadata, undefined);
      this.cacheMatchingBrokerConnections(connection, apiVersionsResponse, this.metadataValue, broker);
      this.state = 'connected';
      this.startMetadataRefreshTimer();
      return { connected: true };
    } catch (cause) {
      connection.close();
      if (this.connection === connection) {
        this.connection = undefined;
      }
      if (this.isClosed()) {
        throw new KafkaTransportError('Kafka client closed during connection setup', { cause });
      }
      return {
        connected: false,
        failure: cause instanceof Error ? cause : new Error(String(cause)),
        deadlineExpired: deadlineMs !== undefined && Date.now() >= deadlineMs,
      };
    } finally {
      if (deadlineTimer !== undefined) {
        clearTimeout(deadlineTimer);
      }
    }
  }

  protected async connectForDeliveryDeadline(deadlineMs: number): Promise<void> {
    let lastFailure: Error | undefined;
    for (let attempt = 0; Date.now() < deadlineMs; attempt += 1) {
      const remainingMs = deadlineMs - Date.now();
      if (remainingMs <= 0) {
        break;
      }
      let deadlineTimer: ReturnType<typeof setTimeout> | undefined;
      try {
        const deadline = new Promise<void>((_resolve, reject) => {
          deadlineTimer = setTimeout(() => {
            reject(new KafkaTransportError('Kafka Produce delivery deadline expired'));
          }, remainingMs);
        });
        await Promise.race([this.connectInternal(deadlineMs, 'producer'), deadline]);
        this.closeController.signal.throwIfAborted();
        if (Date.now() >= deadlineMs) {
          throw new KafkaTransportError('Kafka Produce delivery deadline expired');
        }
        return;
      } catch (cause) {
        if (this.isClosed() || !isRetryableBootstrapConnectionFailure(cause)) {
          throw cause;
        }
        lastFailure = cause instanceof Error
          ? cause
          : new KafkaTransportError('Kafka bootstrap connection failed', { cause });
        const retryRemainingMs = deadlineMs - Date.now();
        if (retryRemainingMs <= 0) {
          break;
        }
        await this.waitForRetry(Math.min(25 * (attempt + 1), 250, retryRemainingMs));
      } finally {
        if (deadlineTimer !== undefined) {
          clearTimeout(deadlineTimer);
        }
      }
    }
    throw lastFailure ?? new KafkaTransportError('Kafka Produce delivery deadline expired');
  }

  async fetchMetadata(
    topics?: readonly KafkaMetadataTopicInput[],
    requestTimeoutMs?: number,
    allowAutoTopicCreation = true,
  ): Promise<KafkaMetadata> {
    if (typeof allowAutoTopicCreation !== 'boolean') {
      throw new KafkaProtocolError('allowAutoTopicCreation must be a boolean');
    }
    const timeoutMs = requestTimeoutMs === undefined
      ? undefined
      : positiveInteger(requestTimeoutMs, 'requestTimeoutMs');
    const deadlineMs = timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
    this.metadataRequestsInFlight += 1;
    try {
      let bootstrapError: unknown;
      try {
        const { connection, version, response } = await this.metadataAttempt(
          deadlineMs,
          (this.metadataValue?.brokers.length ?? 0) > 0 ? 2 : 1,
          async (attemptTimeoutMs, signal) => {
            if (attemptTimeoutMs === undefined) {
              await this.connect();
            } else {
              await this.connectInternal(Date.now() + attemptTimeoutMs);
            }
            if (signal?.aborted) {
              throw signal.reason;
            }
            const connection = this.connection;
            if (!connection) {
              throw new KafkaTransportError('Kafka bootstrap connection is unavailable');
            }
            const version = negotiateApiVersion(
              this.apiVersionList,
              metadataApiKey,
              { minimum: allowAutoTopicCreation ? 0 : 4, maximum: 13 },
            );
            const response = await connection.request({
              apiKey: metadataApiKey,
              apiVersion: version,
              body: metadataRequestBody(topics, version, allowAutoTopicCreation),
              requestHeaderVersion: requestHeaderVersion(metadataApiKey, version),
              responseHeaderVersion: responseHeaderVersion(metadataApiKey, version),
              ...(attemptTimeoutMs === undefined ? {} : { timeoutMs: attemptTimeoutMs }),
              ...(signal === undefined ? {} : { signal }),
            });
            return { connection, version, response };
          },
        );
        const metadata = decodeMetadataResponse(version, response.body);
        assertMetadataSuccess(metadata);
        const merged = mergeKafkaMetadata(this.metadataValue, metadata, topics);
        this.metadataValue = merged;
        if (this.apiVersionsResponse) {
          this.cacheMatchingBrokerConnections(connection, this.apiVersionsResponse, merged);
        }
        return merged;
      } catch (cause) {
        if (this.isClosed() || !canRefreshMetadataFromAnotherBroker(cause)) {
          throw cause;
        }
        bootstrapError = cause;
      }

      const knownBrokers = this.metadataValue?.brokers ?? [];
      if (knownBrokers.length === 0) {
        throw bootstrapError;
      }
      const failures: unknown[] = [bootstrapError];
      for (const [index, broker] of knownBrokers.entries()) {
        try {
          const { response, apiVersion } = await this.metadataAttempt(
            deadlineMs,
            knownBrokers.length - index,
            (attemptTimeoutMs, signal) => this.requestToBrokerWithVersion(
              broker,
              metadataApiKey,
              { minimum: allowAutoTopicCreation ? 0 : 4, maximum: 13 },
              (version) => metadataRequestBody(topics, version, allowAutoTopicCreation),
              true,
              attemptTimeoutMs === undefined ? {} : {
                timeoutMs: attemptTimeoutMs,
                connectionTimeoutMs: Math.min(this.connectionTimeoutMs, attemptTimeoutMs),
                ...(signal === undefined ? {} : { signal }),
              },
            ),
          );
          if (!response) {
            throw new KafkaProtocolError('Kafka broker returned no Metadata response');
          }
          const metadata = decodeMetadataResponse(apiVersion, response.body);
          assertMetadataSuccess(metadata);
          const merged = mergeKafkaMetadata(this.metadataValue, metadata, topics);
          this.metadataValue = merged;
          const brokerConnection = this.nodeConnections.get(broker.nodeId);
          if (brokerConnection) {
            this.cacheMatchingBrokerConnections(
              brokerConnection.connection,
              brokerConnection.apiVersionsResponse,
              merged,
            );
          }
          return merged;
        } catch (cause) {
          if (this.isClosed() || !canRefreshMetadataFromAnotherBroker(cause)) {
            throw cause;
          }
          failures.push(cause);
        }
      }
      if (deadlineMs !== undefined && Date.now() >= deadlineMs) {
        throw new KafkaTransportError('Kafka Metadata request timed out', {
          cause: new AggregateError(failures, 'Kafka Metadata failed on the bootstrap and known brokers'),
        });
      }
      throw new AggregateError(failures, 'Kafka Metadata failed on the bootstrap and known brokers');
    } finally {
      this.metadataRequestsInFlight -= 1;
    }
  }

  private async metadataAttempt<T>(
    deadlineMs: number | undefined,
    remainingAttempts: number,
    operation: (timeoutMs?: number, signal?: AbortSignal) => Promise<T>,
  ): Promise<T> {
    if (deadlineMs === undefined) {
      return operation();
    }
    const remainingMs = deadlineMs - Date.now();
    if (remainingMs <= 0) {
      throw new KafkaTransportError('Kafka Metadata request timed out');
    }
    const timeoutMs = Math.max(1, Math.floor(remainingMs / remainingAttempts));
    return this.withRequestTimeout(timeoutMs, 'Kafka Metadata request timed out', (signal) =>
      operation(timeoutMs, signal));
  }

  /** @internal */
  async requestBootstrapBroker(
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<KafkaResponse> {
    await waitForAbort(this.connect(), requestOptions.signal);
    this.observeConnectionCreation(this.connection, requestOptions.connectionRole);
    const connection = this.connection;
    if (!connection) {
      throw new KafkaTransportError('Kafka bootstrap connection is unavailable');
    }
    const apiVersion = negotiateApiVersion(this.apiVersionList, apiKey, supportedVersions);
    return connection.request({
      apiKey,
      apiVersion,
      body,
      requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
      ...requestTiming(requestOptions),
    });
  }

  /** @internal */
  async requestBroker(
    broker: KafkaBroker,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<KafkaResponse> {
    await waitForAbort(this.connect(), requestOptions.signal);
    const response = await this.requestToBroker(broker, apiKey, supportedVersions, body, true, requestOptions);
    if (!response) {
      throw new KafkaProtocolError('Kafka broker did not return a response');
    }
    return response;
  }

  /** @internal */
  async requestBrokerWithVersion(
    broker: KafkaBroker,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array | Promise<Uint8Array>,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }> {
    await waitForAbort(this.connect(), requestOptions.signal);
    this.observeConnectionCreation(this.connection, requestOptions.connectionRole);
    const brokerConnection = await waitForAbort(this.connectionForBroker(
      broker,
      requestOptions.connectionScope,
      requestOptions.connectionTimeoutMs,
    ), requestOptions.signal);
    this.observeConnectionCreation(brokerConnection.connection, requestOptions.connectionRole);
    const apiVersion = negotiateApiVersion(brokerConnection.apiVersions, apiKey, supportedVersions);
    try {
      const body = await bodyForVersion(apiVersion);
      const response = await brokerConnection.connection.request({
        apiKey,
        apiVersion,
        body,
        requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
        responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
        ...requestTiming(requestOptions),
      });
      return { response, apiVersion };
    } catch (cause) {
      if (!brokerConnection.connection.connected) {
        this.removeBrokerConnection(broker.nodeId, brokerConnection.connection, requestOptions.connectionScope);
      }
      throw cause;
    }
  }

  protected async requestAdminBroker(
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
  ): Promise<KafkaResponse> {
    return (await this.requestAdminBrokerWithVersion(apiKey, supportedVersions, () => body)).response;
  }
  protected async requestAdminBrokerWithVersion(
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    minimumTimeoutMs?: number,
  ): Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }> {
    if (this.brokers.length === 0) {
      const controllerConnection = await this.connectionForControllerBootstrap();
      return requestKafkaAdminOnController(
        controllerConnection.connection,
        controllerConnection.apiVersions,
        apiKey,
        supportedVersions,
        bodyForVersion,
        minimumTimeoutMs,
      );
    }
    const metadataResponse = await this.requestBootstrapBroker(
      metadataApiKey,
      { minimum: 1, maximum: 1 },
      metadataRequestBody([], 1),
    );
    const metadata = decodeMetadataResponseV1(metadataResponse.body);
    const controller = metadata.brokers.find(({ nodeId }) => nodeId === metadata.controllerId);
    if (controller) {
      const brokerConnection = await this.connectionForBroker(controller);
      const apiVersion = negotiateApiVersion(brokerConnection.apiVersions, apiKey, supportedVersions);
      const response = await brokerConnection.connection.request({
        apiKey,
        apiVersion,
        body: bodyForVersion(apiVersion),
        requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
        responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
        ...(minimumTimeoutMs === undefined ? {} : { minimumTimeoutMs }),
      });
      return { response, apiVersion };
    }
    const apiVersion = negotiateApiVersion(this.apiVersionList, apiKey, supportedVersions);
    const response = await this.requestBootstrapBroker(
      apiKey,
      { minimum: apiVersion, maximum: apiVersion },
      bodyForVersion(apiVersion),
      minimumTimeoutMs === undefined ? {} : { minimumTimeoutMs },
    );
    return { response, apiVersion };
  }

  protected async topicMetadata(topic: string, deliveryDeadlineMs?: number, requiredPartition?: number) {
    let metadata = this.metadataValue?.topics.find((candidate) => candidate.name === topic);
    if (metadata?.errorCode === 0 && (requiredPartition === undefined ||
      metadata.partitions[requiredPartition]?.partitionIndex === requiredPartition ||
      metadata.partitions.some(({ partitionIndex }) => partitionIndex === requiredPartition))) {
      return metadata;
    }

    const deadline = Math.min(
      Date.now() + this.requestTimeoutMs,
      deliveryDeadlineMs ?? Number.POSITIVE_INFINITY,
    );
    while (true) {
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        throw this.produceError(unknownTopicOrPartition, topic);
      }
      await this.refreshTopicMetadata(topic, deadline);
      metadata = this.metadataValue?.topics.find((candidate) => candidate.name === topic);
      if (metadata?.errorCode === 0) {
        return metadata;
      }
      if (metadata && metadata.errorCode !== unknownTopicOrPartition) {
        throw this.produceError(metadata.errorCode, topic);
      }
      const retryWaitMs = deadline - Date.now();
      if (retryWaitMs <= 0) {
        throw this.produceError(unknownTopicOrPartition, topic);
      }
      await this.waitForRetry(Math.min(topicMetadataRetryIntervalMs, retryWaitMs));
    }
  }

  protected async refreshTopicMetadata(topic: string, deadlineMs: number): Promise<KafkaMetadata> {
    let lastError: unknown;
    while (!this.isClosed()) {
      const remainingMs = deadlineMs - Date.now();
      if (remainingMs <= 0) {
        break;
      }
      try {
        return await this.fetchMetadata([topic], Math.min(this.requestTimeoutMs, remainingMs));
      } catch (cause) {
        if (!isRetryableMetadataRefreshFailure(cause)) {
          throw cause;
        }
        lastError = cause;
      }
      const delayMs = Math.min(topicMetadataRetryIntervalMs, deadlineMs - Date.now());
      if (delayMs > 0) {
        await this.waitForRetry(delayMs);
      }
    }
    throw lastError ?? new KafkaTransportError('Kafka Metadata request timed out');
  }

  protected selectPartition(
    message: KafkaProduceMessage,
    partitions: readonly KafkaPartitionMetadata[],
    topic: string,
  ): KafkaPartitionMetadata {
    return this.buildPartitionSelector(partitions, topic)(message);
  }

  protected createPartitionSelector(
    partitions: readonly KafkaPartitionMetadata[],
    topic: string,
  ): (message: KafkaProduceMessage) => KafkaPartitionMetadata {
    if (this.selectPartition !== KafkaClientConnection.prototype.selectPartition) {
      return (message) => this.selectPartition(message, partitions, topic);
    }
    return this.buildPartitionSelector(partitions, topic);
  }

  protected orderedPartitions(partitions: readonly KafkaPartitionMetadata[]): readonly KafkaPartitionMetadata[] {
    let ordered = this.orderedPartitionCache.get(partitions);
    if (ordered === undefined) {
      ordered = [...partitions].sort((left, right) => left.partitionIndex - right.partitionIndex);
      this.orderedPartitionCache.set(partitions, ordered);
    }
    return ordered;
  }

  protected partitionMetadata(
    partitions: readonly KafkaPartitionMetadata[],
    partitionIndex: number,
  ): KafkaPartitionMetadata | undefined {
    return this.partitionRouting(partitions).byIndex.get(partitionIndex);
  }

  private partitionRouting(partitions: readonly KafkaPartitionMetadata[]): KafkaPartitionRouting {
    let routing = this.partitionRoutingCache.get(partitions);
    if (routing === undefined) {
      const byIndex = new Map<number, KafkaPartitionMetadata>();
      for (const partition of partitions) {
        if (!byIndex.has(partition.partitionIndex)) {
          byIndex.set(partition.partitionIndex, partition);
        }
      }
      routing = { byIndex };
      this.partitionRoutingCache.set(partitions, routing);
    }
    return routing;
  }

  private buildPartitionSelector(
    partitions: readonly KafkaPartitionMetadata[],
    topic: string,
  ): (message: KafkaProduceMessage) => KafkaPartitionMetadata {
    const routing = this.partitionRouting(partitions);
    return (message) => {
      let partitionIndex: number;
      if (message.partition !== undefined) {
        if (!Number.isSafeInteger(message.partition) || message.partition < 0) {
          throw new KafkaProtocolError('Kafka record partition must be a non-negative safe integer');
        }
        partitionIndex = message.partition;
      } else {
        const key = typeof message.key === 'string'
          ? partitionKeyEncoder.encode(message.key)
          : message.key;
        if (key !== undefined && key !== null) {
          partitionIndex = positiveMurmur2(key) % partitions.length;
        } else {
          const available = routing.available ??= partitions.filter((candidate) =>
            candidate.errorCode === 0 && candidate.leaderId >= 0);
          if (available.length === 0) {
            throw new KafkaBrokerError(5, `Kafka topic ${topic} has no available partition leaders`, {
              topic,
            });
          }
          partitionIndex = available[this.nextPartition % available.length]?.partitionIndex ?? 0;
          this.nextPartition += 1;
        }
      }
      const partition = routing.byIndex.get(partitionIndex);
      if (!partition) {
        throw new KafkaProtocolError(`Kafka topic ${topic} has no partition ${partitionIndex}`);
      }
      if (partition.errorCode !== 0) {
        throw this.produceError(partition.errorCode, topic, partitionIndex);
      }
      return partition;
    };
  }

  protected produceError(errorCode: number, topic: string, partition?: number): KafkaBrokerError {
    const errorName = brokerErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
    const destination = partition === undefined ? `topic ${topic}` : `${topic} partition ${partition}`;
    const options = partition === undefined ? { topic } : { topic, partition };
    return new KafkaBrokerError(errorCode, `Kafka broker returned ${errorName} for ${destination}`, {
      ...options,
    });
  }

  protected async requestToBrokerWithVersion(
    broker: KafkaMetadata['brokers'][number],
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array | Promise<Uint8Array>,
    expectResponse = true,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<{ readonly response: KafkaResponse | undefined; readonly apiVersion: number }> {
    let brokerConnection: KafkaBrokerConnection;
    try {
      brokerConnection = await waitForAbort(this.connectionForBroker(
        broker,
        requestOptions.connectionScope,
        requestOptions.connectionTimeoutMs,
      ), requestOptions.signal);
      this.observeConnectionCreation(this.connection, requestOptions.connectionRole);
      this.observeConnectionCreation(brokerConnection.connection, requestOptions.connectionRole);
    } catch (cause) {
      if (requestOptions.signal?.aborted) {
        throw requestOptions.signal.reason ?? cause;
      }
      if (cause instanceof KafkaTransportError) {
        throw new KafkaBrokerConnectionError(broker.nodeId, cause);
      }
      throw cause;
    }
    const apiVersion = negotiateApiVersion(
      brokerConnection.apiVersions,
      apiKey,
      supportedVersions,
    );
    const request = {
      apiKey,
      apiVersion,
      body: await bodyForVersion(apiVersion),
      requestHeaderVersion: requestHeaderVersion(apiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(apiKey, apiVersion),
      ...requestTiming(requestOptions),
    };
    try {
      if (!expectResponse) {
        await brokerConnection.connection.send(request);
        return { response: undefined, apiVersion };
      }
      return { response: await brokerConnection.connection.request(request), apiVersion };
    } catch (cause) {
      if (!brokerConnection.connection.connected) {
        this.removeBrokerConnection(broker.nodeId, brokerConnection.connection, requestOptions.connectionScope);
      }
      throw cause;
    }
  }

  protected async requestToBroker(
    broker: KafkaMetadata['brokers'][number],
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
    expectResponse = true,
    requestOptions: KafkaBrokerRequestOptions = {},
  ): Promise<KafkaResponse | undefined> {
    return (await this.requestToBrokerWithVersion(
      broker,
      apiKey,
      supportedVersions,
      () => body,
      expectResponse,
      requestOptions,
    )).response;
  }

  protected observeConnectionCreation(
    connection: KafkaConnection | undefined,
    connectionRole: KafkaBrokerRequestOptions['connectionRole'],
  ): void {
    if (!connection || connectionRole === undefined || this.connectionCreationObserved.has(connection)) {
      return;
    }
    this.connectionCreationObserved.add(connection);
    this.onConnectionCreation(connectionRole);
  }

  protected async connectionForBroker(
    broker: KafkaMetadata['brokers'][number],
    connectionScope?: object,
    connectionTimeoutMs = this.connectionTimeoutMs,
    allowRebootstrap = true,
  ): Promise<KafkaBrokerConnection> {
    if (this.isClosed()) {
      throw new KafkaTransportError('Kafka client is closed');
    }
    this.throwBootstrapResolutionError();
    let connections = this.nodeConnections;
    let pendingConnections = this.pendingNodeConnections;
    if (connectionScope !== undefined) {
      connections = this.scopedNodeConnections.get(connectionScope) ?? new Map<number, KafkaBrokerConnection>();
      this.scopedNodeConnections.set(connectionScope, connections);
      pendingConnections = this.pendingScopedNodeConnections.get(connectionScope) ??
        new Map<number, Promise<KafkaBrokerConnection>>();
      this.pendingScopedNodeConnections.set(connectionScope, pendingConnections);
    }
    const cached = connections.get(broker.nodeId);
    if (cached?.connection.connected) {
      return cached;
    }
    if (cached) {
      cached.connection.close();
      connections.delete(broker.nodeId);
    }
    const pending = pendingConnections.get(broker.nodeId);
    if (pending) {
      return pending;
    }
    const opening = (async () => {
      const connection = new KafkaConnection({
        host: broker.host,
        port: broker.port,
        brokerId: broker.nodeId,
        clientId: this.clientId,
        connectionTimeoutMs: positiveInteger(connectionTimeoutMs, 'connectionTimeoutMs'),
        requestTimeoutMs: this.requestTimeoutMs,
        maxFrameBytes: this.maxFrameBytes,
        ...(this.onRequest ? { onRequest: this.onRequest } : {}),
        ...(this.tlsOptions ? { tls: this.tlsOptions } : {}),
      });
      this.openingNodeConnections.add(connection);
      try {
        await connection.connect();
        const expectedClusterId = this.metadataValue?.clusterId;
        const identity = expectedClusterId ? { clusterId: expectedClusterId, nodeId: broker.nodeId } : undefined;
        let apiVersionsResponse = await requestApiVersions(connection, identity, Boolean(this.saslOptions));
        let apiVersions = apiVersionsResponse.versions;
        if (this.state === 'closed') {
          throw new KafkaTransportError('Kafka client closed while opening a broker connection');
        }
        if (this.metadataValue?.clusterId !== expectedClusterId) {
          throw new KafkaTransportError('Kafka cluster metadata changed while opening a broker connection');
        }
        await authenticateKafkaConnection(connection, apiVersions, this.saslOptions);
        if (this.saslOptions) {
          apiVersionsResponse = await requestApiVersions(connection, identity);
          apiVersions = apiVersionsResponse.versions;
        }
        if (this.isClosed()) {
          throw new KafkaTransportError('Kafka client closed while authenticating a broker connection');
        }
        if (connectionScope !== undefined && this.scopedNodeConnections.get(connectionScope) !== connections) {
          throw new KafkaTransportError('Kafka consumer closed while opening a broker connection');
        }
        this.observeFinalizedFeatures(apiVersionsResponse);
        const brokerConnection = { connection, apiVersions, apiVersionsResponse };
        connections.set(broker.nodeId, brokerConnection);
        return brokerConnection;
      } catch (cause) {
        connection.close();
        throw cause;
      } finally {
        this.openingNodeConnections.delete(connection);
      }
    })();
    pendingConnections.set(broker.nodeId, opening);
    try {
      return await opening;
    } catch (cause) {
      if (!allowRebootstrap || !isRebootstrapRequired(cause) || this.metadataRequestsInFlight > 0) {
        throw cause;
      }
      if (pendingConnections.get(broker.nodeId) === opening) {
        pendingConnections.delete(broker.nodeId);
      }
      if (connectionScope !== undefined && !this.scopedNodeConnections.has(connectionScope)) {
        throw new KafkaTransportError('Kafka consumer closed while rebootstrap was in progress', { cause });
      }
      this.closeBrokerConnectionsForRebootstrap(connectionScope);
      this.metadataValue = undefined;
      const refreshedMetadata = await this.fetchMetadata();
      if (connectionScope !== undefined && !this.scopedNodeConnections.has(connectionScope)) {
        throw new KafkaTransportError('Kafka consumer closed while metadata was refreshed', { cause });
      }
      const refreshedBroker = refreshedMetadata.brokers.find(({ nodeId }) => nodeId === broker.nodeId);
      if (!refreshedBroker) {
        throw cause;
      }
      return await this.connectionForBroker(refreshedBroker, connectionScope, connectionTimeoutMs, false);
    } finally {
      if (pendingConnections.get(broker.nodeId) === opening) {
        pendingConnections.delete(broker.nodeId);
      }
      if (connectionScope !== undefined && pendingConnections.size === 0 &&
        this.pendingScopedNodeConnections.get(connectionScope) === pendingConnections) {
        this.pendingScopedNodeConnections.delete(connectionScope);
      }
    }
  }

  private closeBrokerConnectionsForRebootstrap(preserveScope?: object): void {
    for (const { connection } of this.nodeConnections.values()) {
      if (connection !== this.connection) {
        connection.close();
      }
    }
    for (const connections of this.scopedNodeConnections.values()) {
      for (const { connection } of connections.values()) {
        if (connection !== this.connection) {
          connection.close();
        }
      }
    }
    for (const connection of this.openingNodeConnections) {
      if (connection !== this.connection) {
        connection.close();
      }
    }
    this.controllerBootstrapConnection?.connection.close();
    this.controllerBootstrapConnection = undefined;
    this.nodeConnections.clear();
    this.pendingNodeConnections.clear();
    this.scopedNodeConnections.clear();
    if (preserveScope !== undefined) {
      this.scopedNodeConnections.set(preserveScope, new Map());
    }
    this.pendingScopedNodeConnections.clear();
  }

  private throwBootstrapResolutionError(): void {
    if (this.bootstrapResolutionError) {
      throw this.bootstrapResolutionError;
    }
  }

  private async resolveBootstrapTargets(
    addresses: readonly KafkaBrokerAddress[],
    deliveryDeadlineMs?: number,
  ): Promise<readonly KafkaBootstrapConnectionTarget[]> {
    this.throwBootstrapResolutionError();
    if (this.bootstrapResolveTimeoutMs === 0) {
      return addresses.map((bootstrapAddress) => ({
        bootstrapAddress,
        connectHost: bootstrapAddress.host,
      }));
    }

    const resolutionDeadlineMs = Math.min(
      Number.MAX_SAFE_INTEGER,
      Date.now() + this.bootstrapResolveTimeoutMs,
    );
    const deadlineMs = deliveryDeadlineMs === undefined
      ? resolutionDeadlineMs
      : Math.min(resolutionDeadlineMs, deliveryDeadlineMs);
    let lastFailure: unknown;
    while (Date.now() < deadlineMs) {
      if (this.isClosed()) {
        throw new KafkaTransportError('Kafka client closed during bootstrap address resolution');
      }
      const remainingMs = deadlineMs - Date.now();
      let timeout: ReturnType<typeof setTimeout> | undefined;
      let cancelLookupCollection: (() => void) | undefined;
      let successfulResolution = false;
      const resolving = new Promise<{
        readonly timedOut: false;
        readonly results: readonly KafkaBootstrapLookupResult[];
      }>((resolve) => {
        const results: KafkaBootstrapLookupResult[] = [];
        let completed = 0;
        let finished = false;
        let successGraceTimer: ReturnType<typeof setTimeout> | undefined;
        const finish = () => {
          if (finished) {
            return;
          }
          finished = true;
          if (successGraceTimer !== undefined) {
            clearTimeout(successGraceTimer);
          }
          resolve({ timedOut: false, results: [...results] });
        };
        cancelLookupCollection = () => {
          finished = true;
          if (successGraceTimer !== undefined) {
            clearTimeout(successGraceTimer);
          }
        };
        for (const bootstrapAddress of addresses) {
          void lookup(bootstrapAddress.host, { all: true, verbatim: true }).then(
            (resolved) => ({ bootstrapAddress, results: resolved, error: undefined }),
            (cause: unknown) => ({ bootstrapAddress, results: [], error: cause }),
          ).then((result) => {
            if (finished) {
              return;
            }
            results.push(result);
            completed += 1;
            if (result.error === undefined && result.results.length > 0 && successGraceTimer === undefined) {
              if (Date.now() < deadlineMs) {
                successfulResolution = true;
                if (timeout !== undefined) {
                  clearTimeout(timeout);
                  timeout = undefined;
                }
              }
              successGraceTimer = setTimeout(finish, Math.min(25, Math.max(0, deadlineMs - Date.now())));
            }
            if (completed === addresses.length) {
              finish();
            }
          });
        }
        if (addresses.length === 0) {
          finish();
        }
      });
      const outcome = await waitForAbort(Promise.race([
        resolving,
        new Promise<{ readonly timedOut: true }>((resolve) => {
          timeout = setTimeout(() => resolve({ timedOut: true }), Math.min(remainingMs, 0x7fff_ffff));
        }),
      ]), this.closeController.signal).finally(() => {
        if (timeout !== undefined) {
          clearTimeout(timeout);
        }
        cancelLookupCollection?.();
      });
      if (outcome.timedOut) {
        lastFailure = new KafkaTransportError('Kafka bootstrap DNS lookup did not complete before its timer');
        if (Date.now() < deadlineMs) {
          continue;
        }
        break;
      }
      if (deliveryDeadlineMs !== undefined && Date.now() >= deliveryDeadlineMs) {
        throw new KafkaTransportError('Kafka Produce delivery deadline expired');
      }
      if (!successfulResolution && Date.now() >= resolutionDeadlineMs &&
        outcome.results.some(({ error, results }) => error === undefined && results.length > 0)) {
        lastFailure = new KafkaTransportError('Kafka bootstrap DNS resolution did not succeed before its timer');
        break;
      }

      const targets: KafkaBootstrapConnectionTarget[] = [];
      const failures: unknown[] = [];
      for (const result of outcome.results) {
        if (result.error !== undefined) {
          failures.push(result.error);
          continue;
        }
        for (const resolved of result.results) {
          targets.push({
            bootstrapAddress: result.bootstrapAddress,
            connectHost: resolved.address,
            ...(isIP(result.bootstrapAddress.host) === 0
              ? { tlsServername: result.bootstrapAddress.host }
              : {}),
          });
        }
      }
      if (targets.length > 0) {
        return targets;
      }
      lastFailure = new AggregateError(
        failures.length > 0 ? failures : [new KafkaProtocolError('DNS lookup returned no addresses')],
        'DNS resolution did not return an address for any Kafka bootstrap server',
      );
      const retryDelayMs = Math.min(100, deadlineMs - Date.now());
      if (retryDelayMs > 0) {
        await this.waitForRetry(retryDelayMs);
      }
    }

    if (deliveryDeadlineMs !== undefined && deliveryDeadlineMs <= resolutionDeadlineMs &&
      Date.now() >= deliveryDeadlineMs) {
      throw new KafkaTransportError('Kafka Produce delivery deadline expired');
    }
    const error = new KafkaBootstrapResolutionError(
      addresses.map(({ host, port }) => `${host.includes(':') ? `[${host}]` : host}:${port}`),
      this.bootstrapResolveTimeoutMs,
      lastFailure,
    );
    this.bootstrapResolutionError = error;
    if (this.onLog) {
      emitKafkaLog(this.onLog, {
        level: 'warn',
        component: 'client',
        message: 'Kafka bootstrap DNS resolution timed out',
        cause: error,
      });
    } else {
      kafkaClientDebug('Kafka bootstrap DNS resolution timed out: %O', error);
    }
    throw error;
  }

  protected removeBrokerConnection(brokerId: number, failed: KafkaConnection, connectionScope?: object): void {
    const connections = connectionScope === undefined
      ? this.nodeConnections
      : this.scopedNodeConnections.get(connectionScope);
    if (connections?.get(brokerId)?.connection === failed) {
      connections.delete(brokerId);
    }
  }

  protected async connectionForControllerBootstrap(): Promise<KafkaBrokerConnection> {
    if (this.isClosed()) {
      throw new KafkaTransportError('Kafka client is closed');
    }
    this.throwBootstrapResolutionError();
    if (this.controllers.length === 0) {
      throw new KafkaProtocolError('Controller bootstrap addresses are required for controller APIs');
    }
    const cached = this.controllerBootstrapConnection;
    if (cached?.connection.connected) {
      return cached;
    }
    cached?.connection.close();
    this.controllerBootstrapConnection = undefined;
    if (this.controllerBootstrapTask) {
      return this.controllerBootstrapTask;
    }
    const opening = (async () => {
      const failures: Error[] = [];
      const targets = await this.resolveBootstrapTargets(this.controllers);
      if (this.isClosed()) {
        throw new KafkaTransportError('Kafka client closed while opening a controller connection');
      }
      for (const target of targets) {
        const controller = target.bootstrapAddress;
        const connection = new KafkaConnection({
          host: target.connectHost,
          port: controller.port,
          clientId: this.clientId,
          connectionTimeoutMs: this.connectionTimeoutMs,
          requestTimeoutMs: this.requestTimeoutMs,
          maxFrameBytes: this.maxFrameBytes,
          ...(target.tlsServername === undefined ? {} : { tlsServername: target.tlsServername }),
          ...(this.onRequest ? { onRequest: this.onRequest } : {}),
          ...(this.tlsOptions ? { tls: this.tlsOptions } : {}),
        });
        this.openingNodeConnections.add(connection);
        try {
          await connection.connect();
          let apiVersionsResponse = await requestApiVersions(connection, undefined, Boolean(this.saslOptions));
          let apiVersions = apiVersionsResponse.versions;
          negotiateApiVersion(apiVersions, apiVersionsKey, { minimum: 0, maximum: 0 });
          await authenticateKafkaConnection(connection, apiVersions, this.saslOptions);
          if (this.saslOptions) {
            apiVersionsResponse = await requestApiVersions(connection);
            apiVersions = apiVersionsResponse.versions;
          }
          if (this.isClosed()) {
            throw new KafkaTransportError('Kafka client closed while opening a controller connection');
          }
          this.observeFinalizedFeatures(apiVersionsResponse);
          const controllerConnection = { connection, apiVersions, apiVersionsResponse };
          this.controllerBootstrapConnection = controllerConnection;
          return controllerConnection;
        } catch (cause) {
          connection.close();
          if (this.isClosed()) {
            throw cause instanceof Error ? cause : new KafkaTransportError(String(cause));
          }
          failures.push(cause instanceof Error ? cause : new Error(String(cause)));
        } finally {
          this.openingNodeConnections.delete(connection);
        }
      }
      throw new AggregateError(failures, 'Unable to connect to any Kafka controller bootstrap address');
    })();
    this.controllerBootstrapTask = opening;
    try {
      return await opening;
    } finally {
      if (this.controllerBootstrapTask === opening) {
        this.controllerBootstrapTask = undefined;
      }
    }
  }

  protected cacheMatchingBrokerConnections(
    connection: KafkaConnection,
    apiVersionsResponse: KafkaApiVersionsResponse,
    metadata: KafkaMetadata,
    bootstrapAddress?: KafkaBrokerAddress,
  ): void {
    for (const broker of metadata.brokers) {
      const matchesBootstrap = bootstrapAddress && broker.port === bootstrapAddress.port &&
        broker.host.toLowerCase() === bootstrapAddress.host.toLowerCase();
      // A metadata fallback may already own a live socket for this broker.
      // Keep tracking it independently of the new bootstrap connection.
      const cached = this.nodeConnections.get(broker.nodeId)?.connection;
      if (cached === connection || (matchesBootstrap && !cached?.connected)) {
        this.nodeConnections.set(broker.nodeId, {
          connection,
          apiVersions: apiVersionsResponse.versions,
          apiVersionsResponse,
        });
      }
    }
  }
}
