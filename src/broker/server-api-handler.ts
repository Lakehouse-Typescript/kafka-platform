import { brokerNotAvailable, clusterAuthorizationFailed, coordinatorNotAvailable, featureUpdateFailed, groupAuthorizationFailed, invalidConfig, invalidRequest, invalidTopic, kafkaStorageError, notController, rebootstrapRequired, requestTimedOut, resourceNotFound, topicAuthorizationFailed, unknownTopicId, unknownTopicOrPartition, unsupportedVersion } from '../protocol/error-codes.js';






import { KafkaConnection } from '../network/kafka-connection.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import type { KafkaSecurityApiHandler } from './security-api-handler.js';
import { clusterResourceName } from './security-constants.js';
import { requestHeaderVersionForApi, responseHeaderVersionForApi } from '../protocol/frame.js';
import { apiVersionsKey } from '../protocol/api-versions.js';


import { decodeEnvelopeEmbeddedResponse, decodeEnvelopeResponse, encodeEnvelopeClientHostAddress, encodeEnvelopeEmbeddedRequest, encodeEnvelopePrincipal, encodeEnvelopeRequest, envelopeApiKey } from '../protocol/envelope.js';
import { decodeUpdateFeaturesRequest, encodeUpdateFeaturesResponse, updateFeaturesApiKey } from '../protocol/update-features.js';



import { type KafkaAuthorizer, kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import { withKafkaAuthorizerRequestContext } from './authorizer-request-context.js';
import { alterConfigsApiResponse, describeConfigsApiResponse, incrementalAlterConfigsApiResponse } from './config-api-handler.js';
import { dispatchClusterManagementApiRequest as dispatchKafkaClusterManagementApiRequest } from './cluster-management-api-handler.js';
import { dispatchRecordAndOffsetApiRequest as dispatchKafkaRecordAndOffsetApiRequest } from './record-offset-api-handler.js';
import { dispatchTopicAdministrationApiRequest as dispatchKafkaTopicAdministrationApiRequest } from './topic-administration-api-handler.js';
import type { KafkaTopicAdminResponseHandler } from './topic-admin-response-handler.js';
import type { KafkaDescribeApiHandler } from './describe-api-handler.js';
import { produceApiResponse, type KafkaProduceApiHandlerContext } from './produce-api-handler.js';


import { metadataApiResponse as handleMetadataApiResponse } from './metadata-api-handler.js';

import { alterUserScramCredentialsApiKey } from '../protocol/scram-admin.js';


import type { KafkaLogManager } from '../storage/log-manager.js';


import type { KafkaTLSOptions } from '../network/kafka-connection.js';






import { dispatchShareGroupApiRequest as dispatchKafkaShareGroupApiRequest, type KafkaShareGroupApiContext } from './share-group-api-handler.js';
import { dispatchConsumerGroupApiRequest as dispatchKafkaConsumerGroupApiRequest, type KafkaConsumerGroupApiContext } from './consumer-group-api-handler.js';
import { dispatchClassicGroupApiRequest as dispatchKafkaClassicGroupApiRequest, type KafkaClassicGroupApiContext } from './classic-group-api-handler.js';
import { dispatchTransactionApiRequest as dispatchKafkaTransactionApiRequest, type KafkaTransactionApiContext } from './transaction-api-handler.js';


import type { KafkaClientQuotaManager } from './client-quota-manager.js';
import type { KafkaRequestQuotaContext } from './connection-manager.js';
import type { KafkaClientTelemetryManager, KafkaClientMetricsSubscription, KafkaClientTelemetryClientContext } from './client-telemetry-manager.js';
import { unregisterBrokerApiKey, encodeUnregisterBrokerResponse } from '../protocol/broker-lifecycle.js';

import { decodeListConfigResourcesRequest, encodeListConfigResourcesResponse, kafkaConfigResourceTypes, type KafkaListConfigResource } from '../protocol/config-resources.js';
import { decodeGetTelemetrySubscriptionsRequest, decodePushTelemetryRequest, encodeGetTelemetrySubscriptionsResponse, encodePushTelemetryResponse, getTelemetrySubscriptionsApiKey, getTelemetrySubscriptionsMaxVersion, getTelemetrySubscriptionsMinVersion, pushTelemetryApiKey, pushTelemetryMaxVersion, pushTelemetryMinVersion } from '../protocol/telemetry.js';















import type { KafkaRaftController } from '../raft/controller.js';

import type { KafkaGroupCoordinator } from './group-coordinator.js';



import type { KafkaSaslSession } from './scram-authenticator.js';
import { authenticateKafkaConnection } from '../client/sasl.js';
import type { KafkaAccessControlEntryRecord, KafkaDelegationTokenRecord } from '../protocol/metadata-record.js';
import { saslAuthenticateApiKey, saslHandshakeApiKey } from '../protocol/sasl.js';















import { type decodeBrokerRequest, decodeApiVersionsRequest, brokerApiVersions, controllerApiVersions, encodeApiVersionsResponse } from './protocol.js';
import type { KafkaBrokerServerAddress, KafkaBrokerServerOptions } from './server.js';
import type { KafkaBrokerServerRuntime } from './server-runtime.js';
import type { KafkaBrokerLoggerManager } from './runtime-logger-manager.js';
import { apiRequestCategories, classicGroupApiKeys, consumerGroupApiKeys, defaultEncodedResponseBytes, internalTopicNames, isApiKeySupportedOnListener, shareGroupApiKeys, ZERO_TOPIC_ID, isValidTopicName } from './server-api-constants.js';

interface KafkaControllerForwardContext {
  readonly clientId: string | null;
  readonly clientHost: string;
  readonly principal: string;
  readonly tokenAuthenticated: boolean;
}

interface KafkaBrokerServerApiHost extends KafkaBrokerServerRuntime {
  readonly brokerLoggerManager: KafkaBrokerLoggerManager;
  readonly aclAuthorizer: KafkaAuthorizer | undefined;
  readonly autoCreateTopics: boolean;
  securityProtocolForListener(listener: 'broker' | 'controller', listenerName: string): string | undefined;
  brokerAddresses(listenerName?: string): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  brokerMetadata(listenerName?: string): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  readonly brokerTls: KafkaTLSOptions | undefined;
  readonly brokers: readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  readonly classicGroupApiContext: KafkaClassicGroupApiContext;
  readonly clientQuotaManager: KafkaClientQuotaManager;
  readonly clientTelemetryManager: KafkaClientTelemetryManager;
  readonly consumerGroupApiContext: KafkaConsumerGroupApiContext;
  controller: KafkaRaftController | undefined;
  controllerForwardCorrelationId: number;
  readonly controllerTls: KafkaTLSOptions | undefined;
  readonly defaultPartitions: number;
  readonly defaultReplicationFactor: number;
  readonly offsetsTopicReplicationFactor: number;
    readonly offsetsTopicPartitions: number;
    readonly transactionStateTopicPartitions: number;
  readonly describeApiHandler: KafkaDescribeApiHandler;
  fetchResponse(body: Uint8Array, signal: AbortSignal, apiVersion: number, principal: string, clientHost: string, clientId: string | null, quotaContext: KafkaRequestQuotaContext, listenerName?: string): Promise<Uint8Array | null>;
  fetchResponseReservationBytes(): number;
  isAuthorized(principal: string, clientHost: string, resourceType: number, resourceName: string, operation: number): boolean;
  listOffsetsResponse(apiVersion: number, body: Uint8Array, principal: string, clientHost: string): Promise<Uint8Array>;
  readonly logAppendSyncIntervalMs: number;
  readonly logDirectories: readonly string[];
  readonly logRetentionBytes: bigint;
  readonly logRetentionCheckIntervalMs: number;
  readonly logRetentionMs: bigint;
  readonly logLocalRetentionBytes: bigint;
  readonly logLocalRetentionMs: bigint;
  readonly logRemoteCopyLagBytes: bigint;
  readonly logRemoteCopyLagMs: bigint;
  readonly logSegmentBytes: number;
  readonly logSegmentMs: bigint;
  readonly maxBatchBytes: number;
  readonly messageMaxBytes: number;
  readonly maxDecompressedMessageBytes: number;
  readonly maxRequestBytes: number;
  readonly maxResponseBytes: number;
  readonly minInSyncReplicas: number;
  readonly nodeId: number;
  offsetForLeaderEpochResponse(apiVersion: number, body: Uint8Array, principal: string, clientHost: string): Uint8Array;
  readonly options: KafkaBrokerServerOptions;
  readonly produceApiContext: KafkaProduceApiHandlerContext;
  readonly maxTransactionTimeoutMs: number;
  readonly producerIdExpirationMs: number;
  readonly replicaLagTimeMaxMs: number;
  requireController(): KafkaRaftController;
  requireGroupCoordinator(): KafkaGroupCoordinator;
  requireLogManager(): KafkaLogManager;
  readonly securityApiHandler: KafkaSecurityApiHandler;
  readonly shareGroupApiContext: KafkaShareGroupApiContext;
  readonly topicAdminResponseHandler: KafkaTopicAdminResponseHandler;
  readonly transactionApiContext: KafkaTransactionApiContext;
}

function streamsGroupAssignorNames(options: KafkaBrokerServerOptions): readonly string[] {
  return options.groupStreamsAssignors?.map(({ name }) => name) ?? ['sticky'];
}

class KafkaBrokerServerApiHandler {
  private readonly host: KafkaBrokerServerApiHost;

  constructor(host: KafkaBrokerServerApiHost) {
    this.host = host;
  }

async dispatchRecordAndOffsetApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    listenerName: string,
    clientHost: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    return dispatchKafkaRecordAndOffsetApiRequest({
      clusterResourceName,
      defaultEncodedResponseBytes,
      maxResponseBytes: this.host.maxResponseBytes,
      errors: {
        clusterAuthorizationFailed,
        coordinatorNotAvailable,
        groupAuthorizationFailed,
        topicAuthorizationFailed,
        unknownTopicId,
      },
      fetchResponse: (body, requestSignal, apiVersion, principal, requestClientHost, clientId, quota) =>
        this.host.fetchResponse(
          body, requestSignal, apiVersion, principal, requestClientHost, clientId, quota, listenerName,
        ),
      fetchResponseReservationBytes: () => this.host.fetchResponseReservationBytes(),
      isAuthorized: (principal, requestClientHost, resourceType, resourceName, operation) =>
        this.host.isAuthorized(principal, requestClientHost, resourceType, resourceName, operation),
      listOffsetsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.host.listOffsetsResponse(apiVersion, body, principal, requestClientHost),
      offsetForLeaderEpochResponse: (apiVersion, body, principal, requestClientHost) =>
        this.host.offsetForLeaderEpochResponse(apiVersion, body, principal, requestClientHost),
      produceResponse: (apiVersion, body, requestSignal, principal, requestClientHost, clientId, quota) =>
        this.produceResponse(
          apiVersion, body, requestSignal, principal, requestClientHost, clientId, quota, listenerName,
        ),
      requireController: () => this.host.requireController(),
      requireGroupCoordinator: () => this.host.requireGroupCoordinator(),
      requireLogManager: () => this.host.requireLogManager(),
    }, request, signal, listener, clientHost, saslSession, quotaContext);
  }

async dispatchTopicAdministrationApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listenerName: string,
    clientHost: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    return dispatchKafkaTopicAdministrationApiRequest({
      createTopicsResponse: (apiVersion, body, principal, requestClientHost, clientId, quota) =>
        this.createTopicsResponse(apiVersion, body, principal, requestClientHost, clientId, quota),
      deleteTopicsResponse: (apiVersion, body, principal, requestClientHost, clientId, quota) =>
        this.deleteTopicsResponse(apiVersion, body, principal, requestClientHost, clientId, quota),
      deleteRecordsResponse: (apiVersion, body, requestSignal, principal, requestClientHost) =>
        this.deleteRecordsResponse(apiVersion, body, requestSignal, principal, requestClientHost),
      describeConfigsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.describeConfigsResponse(apiVersion, body, principal, requestClientHost),
      listConfigResourcesResponse: (apiVersion, body, principal, requestClientHost) =>
        this.listConfigResourcesResponse(apiVersion, body, principal, requestClientHost),
      alterConfigsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.alterConfigsResponse(apiVersion, body, principal, requestClientHost),
      incrementalAlterConfigsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.incrementalAlterConfigsResponse(apiVersion, body, principal, requestClientHost),
      createPartitionsResponse: (apiVersion, body, principal, requestClientHost, clientId, quota) =>
        this.createPartitionsResponse(apiVersion, body, principal, requestClientHost, clientId, quota),
      metadataResponse: (apiVersion, body, principal, requestClientHost, clientId, quota) =>
        this.metadataResponse(apiVersion, body, principal, requestClientHost, clientId, quota, listenerName),
      describeTopicPartitionsResponse: (body, principal, requestClientHost) =>
        this.describeTopicPartitionsResponse(body, principal, requestClientHost),
    }, request, signal, clientHost, saslSession, quotaContext);
  }

async dispatchProtocolTelemetryApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    listener: 'broker' | 'controller',
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
  ): Promise<Uint8Array | null> {
    switch (request.apiKey) {
      case apiVersionsKey: {
        if (request.apiVersion < 0 || request.apiVersion > 5) {
          const versions = this.apiVersionsForListener(listener);
          return encodeApiVersionsResponse(
            0,
            unsupportedVersion,
            versions.filter(({ apiKey }) => apiKey === apiVersionsKey),
          );
        }
        const identity = decodeApiVersionsRequest(request.apiVersion, request.body);
        if (!identity.valid) {
          return encodeApiVersionsResponse(request.apiVersion, invalidRequest, []);
        }
        saslSession.clientSoftwareName = identity.clientSoftwareName;
        saslSession.clientSoftwareVersion = identity.clientSoftwareVersion;
        if (request.apiVersion >= 5 && identity.clusterId !== null) {
          const logManager = this.host.requireLogManager();
          if (identity.clusterId !== logManager.clusterId || identity.nodeId !== this.host.nodeId) {
            return encodeApiVersionsResponse(request.apiVersion, rebootstrapRequired, []);
          }
        }
        const logManager = this.host.requireLogManager();
        return encodeApiVersionsResponse(
          request.apiVersion,
          0,
          this.apiVersionsForListener(listener),
          logManager.getApiVersionsFeatureState(),
        );
      }
      case getTelemetrySubscriptionsApiKey: {
        if (request.apiVersion < getTelemetrySubscriptionsMinVersion ||
          request.apiVersion > getTelemetrySubscriptionsMaxVersion) {
          throw new KafkaProtocolError(`GetTelemetrySubscriptions API version ${request.apiVersion} is not supported`);
        }
        const telemetryRequest = decodeGetTelemetrySubscriptionsRequest(request.apiVersion, request.body);
        const response = this.host.clientTelemetryManager.enabled
          ? this.getClientTelemetrySubscriptions(telemetryRequest, request.clientId, clientHost, connectionId, saslSession)
          : {
            throttleTimeMs: 0,
            errorCode: unsupportedVersion,
            clientInstanceId: telemetryRequest.clientInstanceId,
            subscriptionId: 0,
            acceptedCompressionTypes: [],
            pushIntervalMs: 0,
            telemetryMaxBytes: 0,
            deltaTemporality: true,
            requestedMetrics: [],
          };
        return encodeGetTelemetrySubscriptionsResponse(request.apiVersion, response);
      }
      case pushTelemetryApiKey: {
        if (request.apiVersion < pushTelemetryMinVersion || request.apiVersion > pushTelemetryMaxVersion) {
          throw new KafkaProtocolError(`PushTelemetry API version ${request.apiVersion} is not supported`);
        }
        const telemetryRequest = decodePushTelemetryRequest(request.apiVersion, request.body);
        const response = this.host.clientTelemetryManager.enabled
          ? await this.host.clientTelemetryManager.pushTelemetry(
            telemetryRequest,
            this.clientTelemetryContext(
              telemetryRequest.clientInstanceId,
              request.clientId,
              clientHost,
              connectionId,
              saslSession,
            ),
          )
          : { throttleTimeMs: 0, errorCode: unsupportedVersion };
        return encodePushTelemetryResponse(request.apiVersion, response);
      }
      default:
        throw new KafkaProtocolError('Kafka protocol and telemetry API handler did not match the request');
    }
  }

async dispatchSecurityApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    listenerName: string,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    return this.host.securityApiHandler.dispatchSecurityApiRequest(
      request, signal, listener, listenerName, clientHost, connectionId, saslSession, quotaContext,
    );
  }

async dispatchClusterManagementApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    listener: 'broker' | 'controller',
    listenerName: string,
    clientHost: string,
    saslSession: KafkaSaslSession,
  ): Promise<Uint8Array | null> {
    return dispatchKafkaClusterManagementApiRequest({
      controller: this.host.controller,
      requireController: () => this.host.requireController(),
      clusterResourceName,
      errors: { brokerNotAvailable, clusterAuthorizationFailed },
      isAuthorized: (principal, requestClientHost, resourceType, resourceName, operation) =>
        this.host.isAuthorized(principal, requestClientHost, resourceType, resourceName, operation),
      updateFeaturesResponse: (apiVersion, body, requestListener, principal, requestClientHost) =>
        this.updateFeaturesResponse(apiVersion, body, requestListener, principal, requestClientHost),
      describeClusterResponse: (apiVersion, body, requestListener, principal, requestClientHost) =>
        this.describeClusterResponse(
          apiVersion, body, requestListener, principal, requestClientHost, listenerName,
        ),
      describeProducersResponse: (apiVersion, body, principal, requestClientHost) =>
        this.describeProducersResponse(apiVersion, body, principal, requestClientHost),
      describeLogDirsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.describeLogDirsResponse(apiVersion, body, principal, requestClientHost),
      alterReplicaLogDirsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.alterReplicaLogDirsResponse(apiVersion, body, principal, requestClientHost),
      unregisterBrokerResponse: (apiVersion, body, requestListener, principal, requestClientHost) =>
        this.unregisterBrokerResponse(apiVersion, body, requestListener, principal, requestClientHost),
    }, request, listener, clientHost, saslSession);
  }

async dispatchTransactionApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    clientHost: string,
    saslSession: KafkaSaslSession,
  ): Promise<Uint8Array | null> {
    return dispatchKafkaTransactionApiRequest(
      this.host.transactionApiContext,
      request,
      signal,
      listener,
      clientHost,
      saslSession,
    );
  }

async dispatchGroupApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listenerName: string,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    if (classicGroupApiKeys.has(request.apiKey)) {
      return this.dispatchClassicGroupApiRequest(request, signal, clientHost, saslSession, listenerName);
    }
    if (consumerGroupApiKeys.has(request.apiKey)) {
      return this.dispatchConsumerGroupApiRequest(request, clientHost, saslSession);
    }
    if (shareGroupApiKeys.has(request.apiKey)) {
      return this.dispatchShareGroupApiRequest(
        request,
        signal,
        listenerName,
        clientHost,
        connectionId,
        saslSession,
        quotaContext,
      );
    }
    throw new KafkaProtocolError('Kafka group API handler did not match the request');
  }

async dispatchClassicGroupApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    clientHost: string,
    saslSession: KafkaSaslSession,
    listenerName: string,
  ): Promise<Uint8Array | null> {
    const context: KafkaClassicGroupApiContext = {
      ...this.host.classicGroupApiContext,
      brokerAddresses: () => this.host.brokerAddresses(listenerName),
      findGroupCoordinator: (groupId) => this.host.findGroupCoordinator(groupId, listenerName),
      findTransactionCoordinator: (transactionalId) =>
        this.host.findTransactionCoordinator(transactionalId, listenerName),
    };
    return dispatchKafkaClassicGroupApiRequest(
      context,
      request,
      signal,
      clientHost,
      saslSession,
    );
  }

async dispatchConsumerGroupApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    clientHost: string,
    saslSession: KafkaSaslSession,
  ): Promise<Uint8Array | null> {
    return dispatchKafkaConsumerGroupApiRequest(
      this.host.consumerGroupApiContext,
      request,
      clientHost,
      saslSession,
    );
  }

async dispatchShareGroupApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listenerName: string,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    const context: KafkaShareGroupApiContext = {
      ...this.host.shareGroupApiContext,
      alterShareGroupOffsetsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.host.alterShareGroupOffsetsResponse(
          apiVersion, body, principal, requestClientHost, listenerName,
        ),
      deleteShareGroupOffsetsResponse: (apiVersion, body, principal, requestClientHost) =>
        this.host.deleteShareGroupOffsetsResponse(
          apiVersion, body, principal, requestClientHost, listenerName,
        ),
      describeShareGroupOffsetsResponse: (apiVersion, groups, principal, requestClientHost) =>
        this.host.describeShareGroupOffsetsResponse(
          apiVersion, groups, principal, requestClientHost, listenerName,
        ),
    };
    return dispatchKafkaShareGroupApiRequest(
      context,
      request,
      signal,
      clientHost,
      connectionId,
      saslSession,
      quotaContext,
      listenerName,
    );
  }

async dispatch(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    listenerName: string,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    if (this.host.aclAuthorizer === undefined) {
      return this.dispatchRequest(
        request, signal, listener, listenerName, clientHost, connectionId, saslSession, quotaContext,
      );
    }
    return withKafkaAuthorizerRequestContext({
      apiKey: request.apiKey,
      apiVersion: request.apiVersion,
      clientId: request.clientId,
      connectionId,
      listener,
      listenerName,
      securityProtocol: this.host.securityProtocolForListener(listener, listenerName),
    }, () => this.dispatchRequest(
      request, signal, listener, listenerName, clientHost, connectionId, saslSession, quotaContext,
    ));
  }

  private dispatchRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    listenerName: string,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    if (!apiRequestCategories.has(request.apiKey) || !isApiKeySupportedOnListener(request.apiKey, listener)) {
      throw new KafkaProtocolError(`Kafka API key ${request.apiKey} is not supported on the ${listener} listener`);
    }
    if (saslSession.required && !saslSession.authenticated &&
      request.apiKey !== apiVersionsKey && request.apiKey !== saslHandshakeApiKey &&
      request.apiKey !== saslAuthenticateApiKey) {
      throw new KafkaProtocolError(`Kafka SASL authentication is required before using ${listener} APIs`);
    }
    switch (apiRequestCategories.get(request.apiKey)) {
      case 'security':
        return this.dispatchSecurityApiRequest(
          request, signal, listener, listenerName, clientHost, connectionId, saslSession, quotaContext,
        );
      case 'protocol':
        return this.dispatchProtocolTelemetryApiRequest(request, listener, clientHost, connectionId, saslSession);
      case 'cluster':
        return this.dispatchClusterManagementApiRequest(request, listener, listenerName, clientHost, saslSession);
      case 'topic':
        return this.dispatchTopicAdministrationApiRequest(
          request, signal, listenerName, clientHost, saslSession, quotaContext,
        );
      case 'record-offset':
        return this.dispatchRecordAndOffsetApiRequest(
          request, signal, listener, listenerName, clientHost, saslSession, quotaContext,
        );
      case 'transaction':
        return this.dispatchTransactionApiRequest(request, signal, listener, clientHost, saslSession);
      case 'group':
        return this.dispatchGroupApiRequest(
          request, signal, listenerName, clientHost, connectionId, saslSession, quotaContext,
        );
      default:
        throw new KafkaProtocolError('Kafka broker API handler did not match the request');
    }
  }

async metadataResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
    listenerName: string,
  ): Promise<Uint8Array> {
    return handleMetadataApiResponse({
      autoCreateTopics: this.host.autoCreateTopics,
      clusterResourceName,
      defaultPartitions: this.host.defaultPartitions,
      internalTopicNames,
      zeroTopicId: ZERO_TOPIC_ID,
      brokerMetadata: () => this.host.brokerMetadata(listenerName),
      isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
        this.host.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      recordControllerMutation: (requestPrincipal, requestClientId, partitionMutations) =>
        this.host.clientQuotaManager.recordControllerMutation(
          requestPrincipal,
          requestClientId,
          partitionMutations,
          false,
        ),
      requireController: () => this.host.requireController(),
      requireLogManager: () => this.host.requireLogManager(),
    }, apiVersion, body, principal, clientHost, clientId, quotaContext);
  }

groupAuthorizedOperations(principal: string, clientHost: string, groupId: string): number {
    const authorizer = this.host.aclAuthorizer;
    if (!authorizer) {
      return -0x8000_0000;
    }
    const acls = this.host.requireLogManager().getAcls();
    let authorizedOperations = 0;
    for (const operation of Object.values(kafkaAclOperations)) {
      if (operation <= kafkaAclOperations.all || !authorizer.authorize(
        acls,
        principal,
        clientHost,
        kafkaAclResourceTypes.group,
        groupId,
        operation,
      )) {
        continue;
      }
      authorizedOperations |= 1 << operation;
    }
    return authorizedOperations;
  }

async describeLogDirsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    return this.host.describeApiHandler.describeLogDirsResponse(apiVersion, body, principal, clientHost);
  }

async alterReplicaLogDirsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    return this.host.describeApiHandler.alterReplicaLogDirsResponse(apiVersion, body, principal, clientHost);
  }

describeClusterResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    principal: string,
    clientHost: string,
    listenerName: string,
  ): Uint8Array {
    return this.host.describeApiHandler.describeClusterResponse(
      apiVersion, body, listener, principal, clientHost, listenerName,
    );
  }

describeTopicPartitionsResponse(
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Uint8Array {
    return this.host.describeApiHandler.describeTopicPartitionsResponse(body, principal, clientHost);
  }

describeProducersResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Uint8Array {
    return this.host.describeApiHandler.describeProducersResponse(apiVersion, body, principal, clientHost);
  }

clusterAuthorizedOperations(principal: string, clientHost: string): number {
    return this.host.describeApiHandler.clusterAuthorizedOperations(principal, clientHost);
  }

topicAuthorizedOperations(
    principal: string,
    clientHost: string,
    topicName: string,
    acls: readonly KafkaAccessControlEntryRecord[],
  ): number {
    return this.host.describeApiHandler.topicAuthorizedOperations(principal, clientHost, topicName, acls);
  }

describeAclsResponse(apiVersion: number, body: Uint8Array, authorized: boolean): Uint8Array {
    return this.host.securityApiHandler.describeAclsResponse(apiVersion, body, authorized);
  }

describeClientQuotasResponse(apiVersion: number, body: Uint8Array, authorized: boolean): Uint8Array {
    return this.host.securityApiHandler.describeClientQuotasResponse(apiVersion, body, authorized);
  }

alterClientQuotasResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.host.securityApiHandler.alterClientQuotasResponse(apiVersion, body, listener, authorized, forwardContext);
  }

async performAlterClientQuotasResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.host.securityApiHandler.performAlterClientQuotasResponse(apiVersion, body, listener, authorized, forwardContext);
  }

async createAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.host.securityApiHandler.createAclsResponse(apiVersion, body, listener, authorized, forwardContext);
  }

async performCreateAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.host.securityApiHandler.performCreateAclsResponse(apiVersion, body, listener, authorized, forwardContext);
  }

async deleteAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.host.securityApiHandler.deleteAclsResponse(apiVersion, body, listener, authorized, forwardContext);
  }

async performDeleteAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.host.securityApiHandler.performDeleteAclsResponse(apiVersion, body, listener, authorized, forwardContext);
  }

async forwardControllerRequest(
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
    endpoint: { readonly host: string; readonly port: number },
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    const correlationId = this.host.controllerForwardCorrelationId;
    this.host.controllerForwardCorrelationId = (this.host.controllerForwardCorrelationId + 1) | 0;
    const envelopeBody = encodeEnvelopeRequest({
      requestData: encodeEnvelopeEmbeddedRequest(
        apiKey,
        apiVersion,
        correlationId,
        forwardContext.clientId,
        body,
      ),
      requestPrincipal: encodeEnvelopePrincipal(forwardContext.principal, forwardContext.tokenAuthenticated),
      clientHostAddress: encodeEnvelopeClientHostAddress(forwardContext.clientHost),
    });
    const connection = new KafkaConnection({
      host: endpoint.host,
      port: endpoint.port,
      clientId: `kafka-platform-controller-forward-${this.host.nodeId}`,
      connectionTimeoutMs: 1_000,
      requestTimeoutMs: 35_000,
      maxFrameBytes: this.host.maxResponseBytes,
      ...(this.host.controllerTls === undefined ? {} : { tls: this.host.controllerTls }),
    });
    try {
      await connection.connect();
      const envelopeResponseBody = (await connection.request({
        apiKey: envelopeApiKey,
        apiVersion: 0,
        body: envelopeBody,
        requestHeaderVersion: 2,
        responseHeaderVersion: 1,
      })).body;
      const envelopeResponse = decodeEnvelopeResponse(envelopeResponseBody);
      if (envelopeResponse.errorCode !== 0) {
        throw new KafkaBrokerError(
          envelopeResponse.errorCode,
          `Kafka controller rejected the forwarded request with error ${envelopeResponse.errorCode}`,
        );
      }
      if (envelopeResponse.responseData === null) {
        throw new KafkaProtocolError('Kafka controller returned no forwarded response data');
      }
      return decodeEnvelopeEmbeddedResponse(apiKey, apiVersion, correlationId, envelopeResponse.responseData);
    } finally {
      connection.close();
    }
  }

async forwardBrokerRequest(
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    const connection = new KafkaConnection({
      host: broker.host,
      port: broker.port,
      clientId: `kafka-platform-controller-forward-${this.host.nodeId}`,
      connectionTimeoutMs: 1_000,
      requestTimeoutMs: 35_000,
      maxFrameBytes: this.host.maxResponseBytes,
      ...(this.host.brokerTls === undefined ? {} : { tls: this.host.brokerTls }),
    });
    try {
      await connection.connect();
      await authenticateKafkaConnection(connection, brokerApiVersions, this.host.options.interBrokerSasl);
      return (await connection.request({
        apiKey,
        apiVersion,
        body,
        requestHeaderVersion: requestHeaderVersionForApi(apiKey, apiVersion),
        responseHeaderVersion: responseHeaderVersionForApi(apiKey, apiVersion),
      })).body;
    } finally {
      connection.close();
    }
  }

async updateFeaturesResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    try {
      decodeUpdateFeaturesRequest(apiVersion, body);
    } catch {
      return encodeUpdateFeaturesResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: 'UpdateFeatures request is malformed.',
        results: [],
      });
    }
    const authorized = this.host.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      kafkaAclOperations.alter,
    );
    if (!authorized) {
      return encodeUpdateFeaturesResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: clusterAuthorizationFailed,
        errorMessage: 'The authenticated principal is not authorized to update cluster features.',
        results: [],
      });
    }
    const controller = this.host.requireController();
    if (listener === 'broker' && !controller.isLeader && controller.leaderId >= 0) {
      const leader = this.host.brokerAddresses().find(({ nodeId }) => nodeId === controller.leaderId);
      if (leader) {
        try {
          return await this.forwardUpdateFeaturesRequest(apiVersion, body, leader);
        } catch (cause) {
          return encodeUpdateFeaturesResponse(apiVersion, {
            throttleTimeMs: 0,
            errorCode: featureUpdateFailed,
            errorMessage: cause instanceof Error ? cause.message : 'The feature update could not reach the controller.',
            results: [],
          });
        }
      }
    }
    return controller.handleUpdateFeaturesRequest(apiVersion, body, authorized);
  }

async forwardUpdateFeaturesRequest(
    apiVersion: number,
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    const connection = new KafkaConnection({
      host: broker.host,
      port: broker.port,
      clientId: `kafka-platform-feature-forward-${this.host.nodeId}`,
      connectionTimeoutMs: 1_000,
      requestTimeoutMs: 35_000,
      maxFrameBytes: this.host.maxResponseBytes,
      ...(this.host.brokerTls === undefined ? {} : { tls: this.host.brokerTls }),
    });
    try {
      await connection.connect();
      await authenticateKafkaConnection(connection, brokerApiVersions, this.host.options.interBrokerSasl);
      return (await connection.request({
        apiKey: updateFeaturesApiKey,
        apiVersion,
        body,
        requestHeaderVersion: 2,
        responseHeaderVersion: 1,
      })).body;
    } finally {
      connection.close();
    }
  }

async unregisterBrokerResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    const authorized = this.host.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      kafkaAclOperations.alter,
    );
    const controller = this.host.requireController();
    if (authorized && listener === 'broker' && !controller.isLeader && controller.leaderId >= 0) {
      const leader = this.host.brokerAddresses().find(({ nodeId }) => nodeId === controller.leaderId);
      if (leader) {
        try {
          return await this.forwardUnregisterBrokerRequest(apiVersion, body, leader);
        } catch (cause) {
          return encodeUnregisterBrokerResponse({
            throttleTimeMs: 0,
            errorCode: brokerNotAvailable,
            errorMessage: cause instanceof Error
              ? cause.message
              : 'The broker unregistration request could not reach the active controller.',
          });
        }
      }
    }
    return controller.handleUnregisterBrokerRequest(apiVersion, body, authorized);
  }

async forwardUnregisterBrokerRequest(
    apiVersion: number,
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    const connection = new KafkaConnection({
      host: broker.host,
      port: broker.port,
      clientId: `kafka-platform-unregister-forward-${this.host.nodeId}`,
      connectionTimeoutMs: 1_000,
      requestTimeoutMs: 35_000,
      maxFrameBytes: this.host.maxResponseBytes,
      ...(this.host.brokerTls === undefined ? {} : { tls: this.host.brokerTls }),
    });
    try {
      await connection.connect();
      await authenticateKafkaConnection(connection, brokerApiVersions, this.host.options.interBrokerSasl);
      return (await connection.request({
        apiKey: unregisterBrokerApiKey,
        apiVersion,
        body,
        requestHeaderVersion: 2,
        responseHeaderVersion: 1,
      })).body;
    } finally {
      connection.close();
    }
  }

serializeDelegationTokenMutation<Response>(operation: () => Promise<Response>): Promise<Response> {
    return this.host.securityApiHandler.serializeDelegationTokenMutation(operation);
  }

delegationTokenChannelAllowed(session: KafkaSaslSession): boolean {
    return this.host.securityApiHandler.delegationTokenChannelAllowed(session);
  }

delegationTokenHmac(tokenId: string): Buffer | undefined {
    return this.host.securityApiHandler.delegationTokenHmac(tokenId);
  }

delegationTokenForHmac(hmac: Uint8Array): KafkaDelegationTokenRecord | undefined {
    return this.host.securityApiHandler.delegationTokenForHmac(hmac);
  }

async createDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
    clientHost: string,
  ): Promise<Uint8Array> {
    return this.host.securityApiHandler.createDelegationTokenResponse(apiVersion, body, session, clientHost);
  }

async renewDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
  ): Promise<Uint8Array> {
    return this.host.securityApiHandler.renewDelegationTokenResponse(apiVersion, body, session);
  }

async expireDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
  ): Promise<Uint8Array> {
    return this.host.securityApiHandler.expireDelegationTokenResponse(apiVersion, body, session);
  }

describeDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
    clientHost: string,
  ): Uint8Array {
    return this.host.securityApiHandler.describeDelegationTokenResponse(apiVersion, body, session, clientHost);
  }

describeUserScramCredentialsResponse(body: Uint8Array, authorized: boolean): Uint8Array {
    return this.host.securityApiHandler.describeUserScramCredentialsResponse(body, authorized);
  }

async alterUserScramCredentialsResponse(body: Uint8Array, authorized: boolean): Promise<Uint8Array> {
    return this.host.securityApiHandler.alterUserScramCredentialsResponse(body, authorized);
  }

async performAlterUserScramCredentialsResponse(body: Uint8Array, authorized: boolean): Promise<Uint8Array> {
    return this.host.securityApiHandler.performAlterUserScramCredentialsResponse(body, authorized);
  }

async forwardScramAlterRequest(
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    const connection = new KafkaConnection({
      host: broker.host,
      port: broker.port,
      clientId: `kafka-platform-admin-forward-${this.host.nodeId}`,
      connectionTimeoutMs: 1_000,
      requestTimeoutMs: 35_000,
      maxFrameBytes: this.host.maxResponseBytes,
      ...(this.host.brokerTls === undefined ? {} : { tls: this.host.brokerTls }),
    });
    try {
      await connection.connect();
      await authenticateKafkaConnection(connection, brokerApiVersions, this.host.options.interBrokerSasl);
      return (await connection.request({
        apiKey: alterUserScramCredentialsApiKey,
        apiVersion: 0,
        body,
        requestHeaderVersion: 2,
        responseHeaderVersion: 1,
      })).body;
    } finally {
      connection.close();
    }
  }

listConfigResourcesResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Uint8Array {
    const request = decodeListConfigResourcesRequest(apiVersion, body);
    const response = (errorCode: number, resources: readonly KafkaListConfigResource[] = []): Uint8Array =>
      encodeListConfigResourcesResponse(apiVersion, { throttleTimeMs: 0, errorCode, resources });
    if (!this.host.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      kafkaAclOperations.describeConfigs,
    )) {
      return response(clusterAuthorizationFailed);
    }

    const supportedResourceTypes: readonly number[] = apiVersion === 0
      ? [kafkaConfigResourceTypes.clientMetrics]
      : [
        kafkaConfigResourceTypes.topic,
        kafkaConfigResourceTypes.broker,
        kafkaConfigResourceTypes.brokerLogger,
        kafkaConfigResourceTypes.clientMetrics,
        kafkaConfigResourceTypes.group,
      ];
    const requestedResourceTypes = request.resourceTypes ?? [];
    const resourceTypes = requestedResourceTypes.length === 0
      ? supportedResourceTypes
      : requestedResourceTypes;
    if (resourceTypes.some((resourceType) => !supportedResourceTypes.includes(resourceType))) {
      return response(unsupportedVersion);
    }

    const resources: KafkaListConfigResource[] = [];
    if (resourceTypes.includes(kafkaConfigResourceTypes.topic)) {
      for (const { name } of this.host.requireLogManager().listTopics()) {
        resources.push({ resourceName: name, resourceType: kafkaConfigResourceTypes.topic });
      }
    }
    if (resourceTypes.includes(kafkaConfigResourceTypes.clientMetrics)) {
      for (const resourceName of this.host.requireLogManager().listClientMetricsConfigResources()) {
        resources.push({ resourceName, resourceType: kafkaConfigResourceTypes.clientMetrics });
      }
    }
    for (const resourceType of [kafkaConfigResourceTypes.broker, kafkaConfigResourceTypes.brokerLogger]) {
      if (resourceTypes.includes(resourceType)) {
        for (const broker of this.host.brokers) {
          resources.push({ resourceName: String(broker.nodeId), resourceType });
        }
      }
    }
    if (resourceTypes.includes(kafkaConfigResourceTypes.group)) {
      const logManager = this.host.requireLogManager();
      for (const resourceName of logManager.listDynamicConfigResources(kafkaConfigResourceTypes.group)) {
        resources.push({ resourceName, resourceType: kafkaConfigResourceTypes.group });
      }
    }
    resources.sort((left, right) => left.resourceType - right.resourceType ||
      left.resourceName.localeCompare(right.resourceName));
    return response(0, resources);
  }

describeConfigsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Uint8Array {
    const host = this.host;
    return describeConfigsApiResponse({
      clusterResourceName,
      errors: {
        invalidRequest,
        resourceNotFound,
        clusterAuthorizationFailed,
        brokerNotAvailable,
        invalidTopic,
        unknownTopicOrPartition,
        topicAuthorizationFailed,
        groupAuthorizationFailed,
      },
      get logManager() { return host.requireLogManager(); },
      brokerLoggerManager: this.host.brokerLoggerManager,
      isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
        this.host.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      isValidTopicName,
      broker: {
        nodeId: this.host.nodeId,
        logDirectories: this.host.logDirectories,
        autoCreateTopics: this.host.autoCreateTopics,
        defaultPartitions: this.host.defaultPartitions,
        defaultReplicationFactor: this.host.defaultReplicationFactor,
        offsetsTopicReplicationFactor: this.host.offsetsTopicReplicationFactor,
        offsetsTopicPartitions: this.host.offsetsTopicPartitions,
        transactionStateTopicPartitions: this.host.transactionStateTopicPartitions,
        minInSyncReplicas: this.host.minInSyncReplicas,
        replicaLagTimeMaxMs: this.host.replicaLagTimeMaxMs,
        maxRequestBytes: this.host.maxRequestBytes,
        maxBatchBytes: this.host.maxBatchBytes,
        messageMaxBytes: this.host.messageMaxBytes,
        maxDecompressedMessageBytes: this.host.maxDecompressedMessageBytes,
        producerIdExpirationMs: this.host.producerIdExpirationMs,
        maxTransactionTimeoutMs: this.host.maxTransactionTimeoutMs,
        transaction2PcEnabled: this.host.options.transaction2PcEnabled ?? false,
        transactionPartitionVerificationEnabled: this.host.options.transactionPartitionVerificationEnabled ?? true,
        clientTelemetryMaxBytes: this.host.options.clientTelemetryMaxBytes ?? 1_048_576,
        logSegmentBytes: this.host.logSegmentBytes,
        logSegmentMs: this.host.logSegmentMs,
        logRetentionMs: this.host.logRetentionMs,
        logRetentionBytes: this.host.logRetentionBytes,
        logLocalRetentionMs: this.host.logLocalRetentionMs,
        logLocalRetentionBytes: this.host.logLocalRetentionBytes,
        logRemoteCopyLagMs: this.host.logRemoteCopyLagMs,
        logRemoteCopyLagBytes: this.host.logRemoteCopyLagBytes,
        logRetentionCheckIntervalMs: this.host.logRetentionCheckIntervalMs,
        logAppendSyncIntervalMs: this.host.logAppendSyncIntervalMs,
        logFlushSchedulerIntervalMs: this.host.options.logFlushSchedulerIntervalMs ?? 0x7fff_ffff_ffff_ffffn,
        logFlushIntervalMessages: this.host.options.logFlushIntervalMessages ?? 0x7fff_ffff_ffff_ffffn,
        logFlushIntervalMs: this.host.options.logFlushIntervalMs ??
          this.host.options.logFlushSchedulerIntervalMs ?? 0x7fff_ffff_ffff_ffffn,
        groupStreamsAssignorNames: streamsGroupAssignorNames(this.host.options),
        groupShareDeliveryCountLimit: this.host.options.groupShareDeliveryCountLimit ?? 5,
        groupShareRecordLockDurationMs: this.host.options.groupShareRecordLockDurationMs ?? 30_000,
        groupSharePartitionMaxRecordLocks: this.host.options.groupSharePartitionMaxRecordLocks ?? 2_000,
        groupShareMaxSessions: this.host.options.groupShareMaxSessions ?? 2_000,
        groupStreamsNumStandbyReplicas: this.host.options.groupStreamsNumStandbyReplicas ?? 0,
        groupStreamsMaxStandbyReplicas: this.host.options.groupStreamsMaxStandbyReplicas ?? 2,
        groupStreamsRackAwareAssignmentTags: this.host.options.groupStreamsRackAwareAssignmentTags ?? [],
        options: this.host.options,
      },
    }, apiVersion, body, principal, clientHost);
  }

apiVersionsForListener(listener: 'broker' | 'controller') {
    if (listener === 'controller') {
      return controllerApiVersions;
    }
    return this.host.clientTelemetryManager.enabled
      ? brokerApiVersions
      : brokerApiVersions.filter(({ apiKey }) =>
        apiKey !== getTelemetrySubscriptionsApiKey && apiKey !== pushTelemetryApiKey);
  }

getClientTelemetrySubscriptions(
    request: ReturnType<typeof decodeGetTelemetrySubscriptionsRequest>,
    clientId: string | null,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
  ) {
    const logManager = this.host.requireLogManager();
    const subscriptions: KafkaClientMetricsSubscription[] = logManager.listClientMetricsConfigResources().map(
      (name) => ({ name, configs: logManager.getClientMetricsConfigs(name) }),
    );
    this.host.clientTelemetryManager.updateSubscriptions(subscriptions);
    return this.host.clientTelemetryManager.getSubscriptions(
      request,
      this.clientTelemetryContext(request.clientInstanceId, clientId, clientHost, connectionId, saslSession),
    );
  }

clientTelemetryContext(
    clientInstanceId: string,
    clientId: string | null,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
  ): KafkaClientTelemetryClientContext {
    const portText = connectionId.slice(connectionId.lastIndexOf(':') + 1);
    const port = Number(portText);
    return {
      clientInstanceId,
      clientId,
      clientSoftwareName: saslSession.clientSoftwareName,
      clientSoftwareVersion: saslSession.clientSoftwareVersion,
      clientAddress: clientHost.length > 0 ? clientHost : null,
      clientPort: Number.isSafeInteger(port) && port > 0 && port <= 0xffff ? port : null,
      connectionId,
    };
  }

async alterConfigsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    return alterConfigsApiResponse({
      clusterResourceName,
      errors: {
        invalidRequest,
        invalidTopic,
        unknownTopicOrPartition,
        notController,
        brokerNotAvailable,
        invalidConfig,
        kafkaStorageError,
        requestTimedOut,
        clusterAuthorizationFailed,
        topicAuthorizationFailed,
        groupAuthorizationFailed,
      },
      requireLogManager: () => this.host.requireLogManager(),
      requireControllerIsLeader: () => this.host.requireController().isLeader,
      streamsGroupAssignorNames: streamsGroupAssignorNames(this.host.options),
      streamsGroupMaxStandbyReplicas: this.host.options.groupStreamsMaxStandbyReplicas ?? 2,
      brokerNodeId: this.host.nodeId,
      brokerLoggerManager: this.host.brokerLoggerManager,
      isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
        this.host.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      isValidTopicName,
    }, apiVersion, body, principal, clientHost);
  }

async incrementalAlterConfigsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    return incrementalAlterConfigsApiResponse({
      clusterResourceName,
      errors: {
        invalidRequest,
        invalidTopic,
        unknownTopicOrPartition,
        notController,
        brokerNotAvailable,
        invalidConfig,
        kafkaStorageError,
        requestTimedOut,
        clusterAuthorizationFailed,
        topicAuthorizationFailed,
        groupAuthorizationFailed,
      },
      requireLogManager: () => this.host.requireLogManager(),
      requireControllerIsLeader: () => this.host.requireController().isLeader,
      streamsGroupAssignorNames: streamsGroupAssignorNames(this.host.options),
      streamsGroupMaxStandbyReplicas: this.host.options.groupStreamsMaxStandbyReplicas ?? 2,
      brokerNodeId: this.host.nodeId,
      brokerLoggerManager: this.host.brokerLoggerManager,
      isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
        this.host.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      isValidTopicName,
    }, apiVersion, body, principal, clientHost);
  }

createTopicsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    return this.host.topicAdminResponseHandler.createTopicsResponse(
      apiVersion, body, principal, clientHost, clientId, quotaContext,
    );
  }

deleteTopicsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    return this.host.topicAdminResponseHandler.deleteTopicsResponse(
      apiVersion, body, principal, clientHost, clientId, quotaContext,
    );
  }

deleteRecordsResponse(
    apiVersion: number,
    body: Uint8Array,
    signal: AbortSignal,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array | null> {
    return this.host.topicAdminResponseHandler.deleteRecordsResponse(
      apiVersion, body, signal, principal, clientHost,
    );
  }

createPartitionsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    return this.host.topicAdminResponseHandler.createPartitionsResponse(
      apiVersion, body, principal, clientHost, clientId, quotaContext,
    );
  }

produceResponse(
    apiVersion: number,
    body: Uint8Array,
    signal: AbortSignal,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
    listenerName: string,
  ): Promise<Uint8Array | null> {
    return produceApiResponse(
      {
        ...this.host.produceApiContext,
        brokerMetadata: () => this.host.brokerMetadata(listenerName),
      },
      apiVersion,
      body,
      signal,
      principal,
      clientHost,
      clientId,
      quotaContext,
    );
  }
}

export interface KafkaBrokerApiDispatcher {
  dispatch(request: ReturnType<typeof decodeBrokerRequest>, signal: AbortSignal, listener: 'broker' | 'controller', listenerName: string, clientHost: string, connectionId: string, saslSession: KafkaSaslSession, quotaContext: KafkaRequestQuotaContext): Promise<Uint8Array | null>;
  groupAuthorizedOperations(principal: string, clientHost: string, groupId: string): number;
  forwardControllerRequest(apiKey: number, apiVersion: number, body: Uint8Array, endpoint: { readonly host: string; readonly port: number }, forwardContext: KafkaControllerForwardContext): Promise<Uint8Array>;
  forwardBrokerRequest(apiKey: number, apiVersion: number, body: Uint8Array, broker: KafkaBrokerServerAddress & { readonly nodeId: number }): Promise<Uint8Array>;
  forwardScramAlterRequest(body: Uint8Array, broker: KafkaBrokerServerAddress & { readonly nodeId: number }): Promise<Uint8Array>;
}

export function createKafkaBrokerApiDispatcher(serverHost: object, runtime: KafkaBrokerServerRuntime): KafkaBrokerApiDispatcher {
  const host = new Proxy(runtime, {
    get(current, property) {
      const operation = Reflect.get(current, property, runtime);
      if (typeof operation === 'function') { return operation.bind(runtime); }
      const value = Reflect.get(serverHost, property, serverHost);
      return typeof value === 'function' ? value.bind(serverHost) : value;
    },
    set(current, property, value) {
      if (Reflect.has(current, property)) { return false; }
      return Reflect.set(serverHost, property, value, serverHost);
    },
  }) as unknown as KafkaBrokerServerApiHost;
  return new KafkaBrokerServerApiHandler(host);
}
