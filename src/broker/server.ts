import { brokerMetrics } from './prometheus.js';
import { clusterAuthorizationFailed, coordinatorNotAvailable, groupAuthorizationFailed, inconsistentGroupProtocol, invalidRequest, leaderNotAvailable, requestTimedOut, topicAuthorizationFailed, transactionalIdAuthorizationFailed, unknownTopicId, unknownTopicOrPartition } from '../protocol/error-codes.js';
import type { KafkaCompressionType } from '../protocol/compression.js';
import { createServer, type Server, type Socket } from 'node:net';

import { createServer as createTlsServer, TLSSocket, type PeerCertificate, type TlsOptions } from 'node:tls';




import { KafkaProtocolError } from '../errors.js';
import { closeListeningServer, listen } from './server-listeners.js';
import { closeResourcesInOrder, waitForAllClosures } from './server-resources.js';
import { createKafkaRemoteLogMetadataForwarder } from './remote-log-metadata-client.js';
import {
  createKafkaGssapiServerProvider,
  type KafkaGssapiAuthenticator,
  type KafkaGssapiServerOptions,
  type KafkaGssapiServerProvider,
} from '../security/gssapi.js';
import { KafkaSecurityApiHandler } from './security-api-handler.js';
import type { KafkaConsumerGroupMigrationPolicy } from './consumer-group-migration.js';
import { clusterResourceName } from './security-constants.js';









import {
  KafkaAclAuthorizer,
  type KafkaAclAuthorizerOptions,
  type KafkaAuthorizer,
} from './acl-authorizer.js';




import { KafkaTopicAdminResponseHandler } from './topic-admin-response-handler.js';
import { KafkaDescribeApiHandler } from './describe-api-handler.js';
import type { KafkaProduceApiHandlerContext } from './produce-api-handler.js';
import { runKafkaProduceFailureHooks } from './produce-failure-hooks.js';
import type { KafkaFetchApiHandlerContext } from './fetch-api-handler.js';






import { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaRemoteLogStorageProvider } from '../storage/remote-log-storage.js';
import type { KafkaControllerEndpoint, KafkaStaticControllerVoter } from '../storage/bootstrap-snapshot.js';

import { emitKafkaLog, type KafkaBrokerMetricObserver, type KafkaLogHandler } from '../observability.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import { isWildcardNetworkHost } from '../utils/network-address.js';

import { KafkaProducerIdManager } from '../storage/producer-id-manager.js';
import { KafkaTransactionManager } from '../storage/transaction-manager.js';

import { KafkaShareStateManager } from './share-state-manager.js';
import { KafkaShareFetchManager } from './share-fetch-manager.js';
import { initializeShareGroupWithOffsetReset } from './share-group-offset-reset.js';
import { KafkaShareDeadLetterQueue } from './share-dead-letter-queue.js';
import { KafkaLinuxIoMetricsReporter } from './linux-io-metrics.js';
import { KafkaBrokerLoggerManager } from './runtime-logger-manager.js';
import type { KafkaShareGroupApiContext } from './share-group-api-handler.js';
import type { KafkaConsumerGroupApiContext } from './consumer-group-api-handler.js';
import type { KafkaClassicGroupApiContext } from './classic-group-api-handler.js';
import type { KafkaTransactionApiContext } from './transaction-api-handler.js';

import { KafkaTransactionMarkerManager } from './transaction-marker-manager.js';
import { KafkaClientQuotaManager } from './client-quota-manager.js';
import { KafkaBrokerConnectionManager, type KafkaBrokerListener, type KafkaBrokerRequestEvent } from './connection-manager.js';
import { KafkaClientTelemetryManager, type KafkaClientTelemetryExporter } from './client-telemetry-manager.js';



















import { KafkaRaftController } from '../raft/controller.js';

import { KafkaGroupCoordinator, type KafkaGroupCoordinatorOptions, type KafkaStreamsGroupTaskAssignor, type KafkaStreamsGroupTopologyDescriptionPlugin } from './group-coordinator.js';
import { KafkaReplicaManager } from './replica-manager.js';
import { KafkaReplicaProgressTracker } from './replica-progress-tracker.js';
import { KafkaBrokerLifecycleManager } from './broker-lifecycle-manager.js';
import type { KafkaOAuthBearerAuthenticator, KafkaPlainSaslAuthenticator, KafkaSaslMechanismName, KafkaSaslSession } from './scram-authenticator.js';
import type { KafkaSASLOptions } from '../client/sasl.js';


















import { brokerStartupDebug, internalTopicNames, ZERO_TOPIC_ID, isValidTopicName, isValidKafkaTopicName, compareTopicNames } from './server-api-constants.js';
import { createKafkaBrokerApiDispatcher, type KafkaBrokerApiDispatcher } from './server-api-handler.js';
import { createKafkaBrokerServerRuntime, type KafkaBrokerServerRuntime, type BrokerServerRuntimeHost } from './server-runtime.js';
import { createKafkaBrokerServerSettings, kafkaLeaderRebalanceControllerOptions, kafkaLogFlushManagerOptions, kafkaReplicaFetchManagerOptions, validateKafkaBrokerAddress, validateKafkaTransactionSettings, validateKafkaSaslAuthenticators, validateKafkaListenerSecurity, validateKafkaInterBrokerSettings, validateKafkaRequestBudgets, validateKafkaResponseBudgets, validateKafkaStorageAndConnectionSettings, type KafkaBrokerLogFlushOptions, type KafkaBrokerServerSettings } from './server-settings.js';




















































































export interface KafkaBrokerServerOptions extends KafkaBrokerLogFlushOptions {
  readonly processRoles?: readonly ('broker' | 'controller')[];
  readonly listeners?: readonly KafkaBrokerListenerOptions[];
  readonly controllerListeners?: readonly KafkaBrokerListenerOptions[];
  readonly interBrokerListenerName?: string;
  readonly host?: string;
  readonly port?: number;
  readonly controllerBindHost?: string;
  readonly advertisedHost?: string;
  readonly advertisedPort?: number;
  readonly nodeId?: number;
  readonly brokerRack?: string | null;
  readonly replicaSelector?: 'leader' | 'rack-aware';
  readonly numReplicaFetchers?: number; readonly replicaFetchMaxBytes?: number; readonly replicaFetchResponseMaxBytes?: number; readonly replicaFetchMinBytes?: number; readonly replicaFetchWaitMaxMs?: number; readonly replicaFetchBackoffMs?: number; readonly replicaSocketTimeoutMs?: number; readonly replicaHighWatermarkCheckpointIntervalMs?: number;
  readonly logDirectory: string;
  readonly logDirectories?: readonly string[];
  readonly staticControllerVoters?: readonly KafkaStaticControllerVoter[];
  readonly bootstrapControllerEndpoints?: readonly KafkaControllerEndpoint[];
  readonly controllerQuorumAutoJoinEnabled?: boolean;
  readonly controllerQuorumElectionTimeoutMs?: number;
  readonly controllerQuorumFetchTimeoutMs?: number;
  readonly controllerQuorumRequestTimeoutMs?: number;
  readonly autoCreateTopics?: boolean; readonly autoLeaderRebalanceEnable?: boolean;
  readonly leaderImbalanceCheckIntervalSeconds?: number; readonly controlledShutdownEnable?: boolean;
  readonly defaultPartitions?: number; readonly defaultReplicationFactor?: number; readonly offsetsTopicReplicationFactor?: number;
  readonly offsetsTopicPartitions?: number; readonly transactionStateTopicPartitions?: number;
  readonly minInSyncReplicas?: number; readonly uncleanLeaderElectionEnable?: boolean | undefined;
  readonly replicaLagTimeMaxMs?: number;
  readonly brokers?: readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  readonly maxRequestBytes?: number;
  readonly maxUnauthenticatedRequestBytes?: number;
  readonly maxBufferedRequestBytes?: number;
  readonly maxBufferedRequestBytesPerIp?: number;
  readonly maxBufferedResponseBytes?: number;
  readonly maxBufferedResponseBytesPerIp?: number;
  readonly maxResponseBytes?: number;
  readonly maxBatchBytes?: number;
  readonly maxDecompressedMessageBytes?: number;
  readonly maxConnections?: number;
  readonly maxConnectionsPerIp?: number;
  readonly connectionsMaxIdleMs?: number;
  readonly connectionsMaxReauthMs?: number;
  readonly requestReceiveTimeoutMs?: number;
  readonly responseWriteTimeoutMs?: number;
  readonly producerIdExpirationMs?: number;
  readonly maxTransactionTimeoutMs?: number;
  readonly transaction2PcEnabled?: boolean;
  readonly transactionPartitionVerificationEnabled?: boolean;
  readonly logSegmentBytes?: number;
  readonly logIndexIntervalBytes?: number;
  readonly logIndexSizeMaxBytes?: number;
  readonly logSegmentMs?: bigint;
  readonly logSegmentJitterMs?: bigint; readonly logSegmentDeleteDelayMs?: bigint;
  readonly logRetentionMs?: bigint;
  readonly logRetentionBytes?: bigint;
  readonly logLocalRetentionMs?: bigint;
  readonly logLocalRetentionBytes?: bigint;
  readonly logRemoteCopyLagMs?: bigint;
  readonly logRemoteCopyLagBytes?: bigint;
  readonly compressionType?: KafkaCompressionType;
  readonly compressionGzipLevel?: number;
  readonly compressionLz4Level?: number;
  readonly compressionZstdLevel?: number;
  readonly logMessageTimestampType?: 'CreateTime' | 'LogAppendTime';
  readonly logMessageTimestampBeforeMaxMs?: bigint;
  readonly logMessageTimestampAfterMaxMs?: bigint;
  readonly logRetentionCheckIntervalMs?: number;
  readonly logAppendSyncIntervalMs?: number;
  readonly remoteLogStorageProvider?: KafkaRemoteLogStorageProvider;
  readonly metadataSnapshotMaxRecordBytesBetweenSnapshots?: bigint;
  readonly metadataSnapshotMaxIntervalMs?: bigint;
  readonly shareCoordinatorSnapshotUpdateRecordsPerSnapshot?: number;
  readonly shareCoordinatorStateTopicPruneIntervalMs?: number;
  readonly shareCoordinatorColdPartitionSnapshotIntervalMs?: number;
  readonly shareCoordinatorWriteTimeoutMs?: number;
  readonly groupInitialRebalanceDelayMs?: number;
  readonly groupConsumerHeartbeatIntervalMs?: number;
  readonly groupConsumerSessionTimeoutMs?: number;
  readonly groupConsumerAssignors?: readonly ('uniform' | 'range')[];
  readonly groupConsumerRackAwareAssignmentEnabled?: boolean;
  readonly groupConsumerMigrationPolicy?: KafkaConsumerGroupMigrationPolicy;
  readonly groupConsumerMaxSize?: number;
  readonly groupClassicMaxSize?: number;
  readonly groupShareHeartbeatIntervalMs?: number;
  readonly groupShareSessionTimeoutMs?: number;
  readonly groupShareMaxSize?: number;
  readonly groupShareDeliveryCountLimit?: number;
  readonly groupShareRecordLockDurationMs?: number;
  readonly groupSharePartitionMaxRecordLocks?: number;
  readonly groupShareMaxSessions?: number;
  readonly groupStreamsHeartbeatIntervalMs?: number;
  readonly groupStreamsSessionTimeoutMs?: number;
  readonly groupStreamsMaxSize?: number;
  readonly groupStreamsInternalTopicCreationTimeoutMs?: number;
  readonly groupStreamsAssignors?: readonly KafkaStreamsGroupTaskAssignor[];
  readonly groupStreamsNumStandbyReplicas?: number;
  readonly groupStreamsMaxStandbyReplicas?: number;
  readonly groupStreamsRackAwareAssignmentTags?: readonly string[];
  readonly streamsGroupTopologyDescriptionPlugin?: KafkaStreamsGroupTopologyDescriptionPlugin;
  readonly clientTelemetryMaxBytes?: number;
  readonly clientTelemetryExporter?: KafkaClientTelemetryExporter;
  readonly onRequest?: (event: KafkaBrokerRequestEvent) => void;
  readonly onLog?: KafkaLogHandler;
  readonly metricsPort?: number;
  readonly onMetric?: KafkaBrokerMetricObserver;
  readonly tls?: KafkaBrokerTlsOptions;
  readonly controllerTls?: KafkaBrokerTlsOptions;
  readonly controllerSasl?: KafkaSASLOptions;
  readonly tlsClientPrincipalMapper?: KafkaTlsClientPrincipalMapper;
  readonly controllerTlsClientPrincipalMapper?: KafkaTlsClientPrincipalMapper;
  readonly saslMechanisms?: readonly KafkaSaslMechanismName[];
  readonly saslGssapi?: KafkaGssapiServerOptions;
  readonly gssapiAuthenticator?: KafkaGssapiAuthenticator;
  readonly plainSaslAuthenticator?: KafkaPlainSaslAuthenticator;
  readonly oauthBearerAuthenticator?: KafkaOAuthBearerAuthenticator;
  readonly interBrokerSasl?: KafkaSASLOptions;
  readonly interBrokerPrincipal?: string;
  readonly aclAuthorizer?: KafkaAclAuthorizerOptions;
  readonly authorizer?: KafkaAuthorizer;
  readonly delegationTokenSecretKey?: string;
  readonly delegationTokenMaxLifetimeMs?: number;
  readonly delegationTokenExpiryTimeMs?: number;
  readonly delegationTokenExpiryCheckIntervalMs?: number;
}
export type KafkaBrokerTlsOptions = TlsOptions;

export type KafkaBrokerListenerSecurityProtocol = 'PLAINTEXT' | 'SSL' | 'SASL_PLAINTEXT' | 'SASL_SSL';

export interface KafkaBrokerListenerOptions {
  readonly name: string;
  readonly host?: string;
  readonly port?: number;
  readonly advertisedHost?: string;
  readonly advertisedPort?: number;
  readonly securityProtocol?: KafkaBrokerListenerSecurityProtocol;
  readonly tls?: KafkaBrokerTlsOptions;
  readonly saslMechanisms?: readonly KafkaSaslMechanismName[];
  readonly tlsClientPrincipalMapper?: KafkaTlsClientPrincipalMapper;
}

export interface KafkaBrokerListenerEndpoint {
  readonly name: string;
  readonly host: string;
  readonly port: number;
  readonly securityProtocol: number;
}

export type KafkaControllerListenerEndpoint = KafkaBrokerListenerEndpoint;

export interface KafkaBrokerListenerSettings {
  readonly name: string;
  readonly bindHost: string;
  readonly bindPort: number;
  readonly advertisedHost: string;
  readonly advertisedPort?: number;
  readonly securityProtocolName: KafkaBrokerListenerSecurityProtocol;
  readonly securityProtocol: number;
  readonly tls?: KafkaBrokerTlsOptions;
  readonly saslMechanisms: readonly KafkaSaslMechanismName[];
  readonly tlsClientPrincipalMapper?: KafkaTlsClientPrincipalMapper;
}

export type { KafkaBrokerRequestEvent } from './connection-manager.js';

export type KafkaTlsClientPrincipalMapper = (
  certificate: PeerCertificate,
  clientHost: string,
) => string | null | undefined | Promise<string | null | undefined>;

export interface KafkaBrokerServerAddress {
  readonly host: string;
  readonly port: number;
  readonly rack?: string | null;
  readonly listeners?: readonly KafkaBrokerListenerEndpoint[];
}


interface BrokerStartupResources {
  controller?: KafkaRaftController;
  producerIdManager?: KafkaProducerIdManager;
  transactionManager?: KafkaTransactionManager;
  shareStateManager?: KafkaShareStateManager;
  groupCoordinator?: KafkaGroupCoordinator;
  replicaManager?: KafkaReplicaManager;
}

export class KafkaBrokerServer {
  private metricsServer: Server | undefined;
  private requests = 0;
  get metricsPort(): number | undefined {
    const address = this.metricsServer?.address();
    return address && typeof address !== 'string' ? address.port : undefined;
  }
  private readonly brokerLoggerManager = new KafkaBrokerLoggerManager();
  private readonly options: KafkaBrokerServerOptions;
  private readonly runtime: KafkaBrokerServerRuntime;
  private readonly settings: KafkaBrokerServerSettings;
  private readonly apiDispatcher: KafkaBrokerApiDispatcher;

  private readonly connectionManager: KafkaBrokerConnectionManager;
  private server: Server | undefined;
  private readonly brokerServers = new Map<string, Server>();
  private readonly controllerServers = new Map<string, Server>();
  private controllerListenerSettings: readonly KafkaBrokerListenerSettings[] = [];
  private gssapiServerProvider: KafkaGssapiServerProvider | undefined;
  private logManager: KafkaLogManager | undefined;
  private readonly clientQuotaManager = new KafkaClientQuotaManager(() =>
    this.logManager?.getClientQuotaRecords() ?? []);
  private readonly clientTelemetryManager: KafkaClientTelemetryManager;
  private producerIdManager: KafkaProducerIdManager | undefined;
  private transactionManager: KafkaTransactionManager | undefined;
  private shareStateManager: KafkaShareStateManager | undefined;
  private shareFetchManager: KafkaShareFetchManager | undefined;
  private controller: KafkaRaftController | undefined;
  private groupCoordinator: KafkaGroupCoordinator | undefined;
  private readonly produceApiContext: KafkaProduceApiHandlerContext = {
    nodeId: () => this.nodeId,
    autoCreateTopics: () => this.autoCreateTopics,
    defaultPartitions: () => this.defaultPartitions,
    minInSyncReplicas: () => this.minInSyncReplicas,
    clusterResourceName,
    clientQuotaManager: this.clientQuotaManager,
    brokerMetadata: () => this.runtime.brokerMetadata(),
    hasCurrentMetadataLeader: () => this.runtime.requireController().hasCurrentMetadataLeader,
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireLogManager: () => this.runtime.requireLogManager(),
    requireTransactionManager: () => this.runtime.requireTransactionManager(),
    transactionPartitionVerificationEnabled: () => this.transactionPartitionVerificationEnabled,
    ensureTransactionPartition: (transactionalId, producerId, producerEpoch, topic, partition, verifyOnly) =>
      this.runtime.ensureTransactionPartition(
        transactionalId, producerId, producerEpoch, topic, partition, verifyOnly,
      ),
    refreshInSyncReplicas: (topic, partition, metadata, partitionLog, logManager) =>
      this.runtime.refreshInSyncReplicas(topic, partition, metadata, partitionLog, logManager),
    waitForHighWatermark: (logManager, partitionLog, offset, timeoutMs, signal) =>
      this.runtime.waitForHighWatermark(logManager, partitionLog, offset, timeoutMs, signal),
    afterProduceHighWatermark: (point) => runKafkaProduceFailureHooks(this, point),
  };
  private readonly topicAdminResponseHandler: KafkaTopicAdminResponseHandler;
  private readonly describeApiHandler: KafkaDescribeApiHandler;
  private readonly securityApiHandler: KafkaSecurityApiHandler;
  private readonly transactionMarkerManager: KafkaTransactionMarkerManager;
  private readonly fetchApiContext: KafkaFetchApiHandlerContext = {
    nodeId: () => this.nodeId,
    maxResponseBytes: () => this.maxResponseBytes,
    clusterResourceName,
    clientQuotaManager: this.clientQuotaManager,
    brokerMetadata: () => this.runtime.brokerMetadata(),
    replicaSelector: () => this.settings.replicaSelector,
    canServePreferredReadReplica: (topic, partition, replicaId, fetchOffset, metadata, logManager) =>
      this.replicaProgressTracker.canServePreferredReadReplica(
        topic, partition, replicaId, fetchOffset, metadata, logManager,
      ),
    hasCurrentMetadataLeader: () => this.runtime.requireController().hasCurrentMetadataLeader,
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireLogManager: () => this.runtime.requireLogManager(),
    fetchResponseDataBytesLimit: () => this.runtime.fetchResponseDataBytesLimit(),
    fetchResponseReservationBytes: () => this.runtime.fetchResponseReservationBytes(),
    recordFollowerFetch: (topic, partition, replicaId, replicaEpoch, fetchOffset, logStartOffset, metadata, partitionLog, logManager) =>
      this.runtime.recordFollowerFetch(
        topic, partition, replicaId, replicaEpoch, fetchOffset, logStartOffset, metadata, partitionLog, logManager,
      ),
  };
  private readonly transactionApiContext: KafkaTransactionApiContext = {
    internalTopicNames,
    errors: {
      clusterAuthorizationFailed,
      clusterResourceName,
      coordinatorNotAvailable,
      groupAuthorizationFailed,
      leaderNotAvailable,
      requestTimedOut,
      topicAuthorizationFailed,
      transactionalIdAuthorizationFailed,
      unknownTopicId,
      unknownTopicOrPartition,
    },
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    isAuthorizedByResourceType: (principal, clientHost, resourceType, operation) =>
      this.runtime.isAuthorizedByResourceType(principal, clientHost, resourceType, operation),
    requireGroupCoordinator: () => this.runtime.requireGroupCoordinator(),
    requireLogManager: () => this.runtime.requireLogManager(),
    requireProducerIdManager: () => this.runtime.requireProducerIdManager(),
    requireTransactionManager: () => this.runtime.requireTransactionManager(),
    ensureTransactionPartition: (transactionalId, producerId, producerEpoch, topic, partition) =>
      this.runtime.ensureTransactionPartition(transactionalId, producerId, producerEpoch, topic, partition),
    appendTransactionMarkerPartitions: (logManager, marker, signal) =>
      this.runtime.appendTransactionMarkerPartitions(logManager, marker, signal),
  };
  private readonly classicGroupApiContext: KafkaClassicGroupApiContext = {
    errors: {
      clusterAuthorizationFailed,
      clusterResourceName,
      coordinatorNotAvailable,
      groupAuthorizationFailed,
      inconsistentGroupProtocol,
      invalidRequest,
      topicAuthorizationFailed,
      transactionalIdAuthorizationFailed,
      unknownTopicOrPartition,
    },
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireGroupCoordinator: () => this.runtime.requireGroupCoordinator(),
    requestCoordinatorTopic: (kind) => this.runtime.requestCoordinatorTopic(kind),
    isTopicPartitionKnown: (topicName, partitionIndex) =>
      this.runtime.requireLogManager().getTopicPartitionMetadata(topicName)
        .some(({ partition }) => partition === partitionIndex),
    findGroupCoordinator: (groupId) => this.runtime.findGroupCoordinator(groupId),
    findTransactionCoordinator: (transactionalId) => this.runtime.findTransactionCoordinator(transactionalId),
    requireShareStateManager: () => this.runtime.requireShareStateManager(),
    brokerAddresses: () => this.runtime.brokerAddresses(),
  };
  private readonly consumerGroupApiContext: KafkaConsumerGroupApiContext = {
    errors: {
      groupAuthorizationFailed,
      invalidRequest,
      topicAuthorizationFailed,
    },
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    requireGroupCoordinator: () => this.runtime.requireGroupCoordinator(),
    listTopics: () => this.logManager?.listTopics() ?? [],
    groupAuthorizedOperations: (principal, clientHost, groupId) =>
      this.apiDispatcher.groupAuthorizedOperations(principal, clientHost, groupId),
  };
  private readonly shareGroupApiContext: KafkaShareGroupApiContext = {
    errors: {
      clusterAuthorizationFailed,
      clusterResourceName,
      groupAuthorizationFailed,
      topicAuthorizationFailed,
    },
    isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
      this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
    groupAuthorizedOperations: (principal, clientHost, groupId) =>
      this.apiDispatcher.groupAuthorizedOperations(principal, clientHost, groupId),
    requireGroupCoordinator: () => this.runtime.requireGroupCoordinator(),
    requireLogManager: () => this.runtime.requireLogManager(),
    requireShareFetchManager: () => this.runtime.requireShareFetchManager(),
    requireShareStateManager: () => this.runtime.requireShareStateManager(),
    fetchResponseDataBytesLimit: () => this.runtime.fetchResponseDataBytesLimit(),
    fetchResponseReservationBytes: () => this.runtime.fetchResponseReservationBytes(),
    alterShareGroupOffsetsResponse: (apiVersion, body, principal, clientHost, listenerName) =>
      this.runtime.alterShareGroupOffsetsResponse(apiVersion, body, principal, clientHost, listenerName),
    deleteShareGroupOffsetsResponse: (apiVersion, body, principal, clientHost, listenerName) =>
      this.runtime.deleteShareGroupOffsetsResponse(apiVersion, body, principal, clientHost, listenerName),
    describeShareGroupOffsetsResponse: (apiVersion, groups, principal, clientHost, listenerName) =>
      this.runtime.describeShareGroupOffsetsResponse(apiVersion, groups, principal, clientHost, listenerName),
  };
  private replicaManager: KafkaReplicaManager | undefined;
  private readonly replicaProgressTracker: KafkaReplicaProgressTracker;
  private startTask: Promise<void> | undefined;
  private started = false;
  private controllerForwardCorrelationId = 0;
  private get host(): string { return this.settings.host; }
  private get port(): number { return this.settings.port; }
  private get controllerBindHost(): string { return this.settings.controllerBindHost; }
  private get advertisedHost(): string { return this.settings.advertisedHost; }
  get brokerListeners(): readonly KafkaBrokerListenerSettings[] { return this.settings.brokerListeners; }
  get controllerListeners(): readonly KafkaBrokerListenerSettings[] { return this.settings.controllerListeners; }
  get interBrokerListenerName(): string { return this.settings.interBrokerListenerName; }

  brokerServerForListener(name: string): Server | undefined {
    return this.brokerServers.get(name);
  }
  private get nodeId(): number { return this.settings.nodeId; }
  private get processRoles(): readonly ('broker' | 'controller')[] { return this.settings.processRoles; }
  private get hasBrokerRole(): boolean { return this.processRoles.includes('broker'); }
  private get hasControllerRole(): boolean { return this.processRoles.includes('controller'); }
  private get logDirectories(): readonly string[] { return this.settings.logDirectories; }
  private get autoCreateTopics(): boolean { return this.settings.autoCreateTopics; }
  private get defaultPartitions(): number { return this.settings.defaultPartitions; }
  private get defaultReplicationFactor(): number { return this.settings.defaultReplicationFactor; }
  private get offsetsTopicReplicationFactor(): number { return this.settings.offsetsTopicReplicationFactor; }
  private get offsetsTopicPartitions(): number { return this.settings.offsetsTopicPartitions; }
  private get transactionStateTopicPartitions(): number { return this.settings.transactionStateTopicPartitions; }
  private get minInSyncReplicas(): number { return this.settings.minInSyncReplicas; }
  private get replicaLagTimeMaxMs(): number { return this.settings.replicaLagTimeMaxMs; }
  private get brokers(): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[] { return this.settings.brokers; }
  private get maxRequestBytes(): number { return this.settings.maxRequestBytes; }
  private get maxUnauthenticatedRequestBytes(): number { return this.settings.maxUnauthenticatedRequestBytes; }
  private get maxBufferedRequestBytes(): number { return this.settings.maxBufferedRequestBytes; }
  private get maxBufferedRequestBytesPerIp(): number { return this.settings.maxBufferedRequestBytesPerIp; }
  private get maxBufferedResponseBytes(): number { return this.settings.maxBufferedResponseBytes; }
  private get maxBufferedResponseBytesPerIp(): number { return this.settings.maxBufferedResponseBytesPerIp; }
  private get maxResponseBytes(): number { return this.settings.maxResponseBytes; }
  private get maxBatchBytes(): number { return this.settings.maxBatchBytes; }
  private get maxDecompressedMessageBytes(): number { return this.settings.maxDecompressedMessageBytes; }
  private get messageMaxBytes(): number { return this.settings.messageMaxBytes; }
  private get maxConnections(): number { return this.settings.maxConnections; }
  private get maxConnectionsPerIp(): number { return this.settings.maxConnectionsPerIp; }
  private get connectionsMaxIdleMs(): number { return this.settings.connectionsMaxIdleMs; }
  private get connectionsMaxReauthMs(): number { return this.settings.connectionsMaxReauthMs; }
  private get requestReceiveTimeoutMs(): number { return this.settings.requestReceiveTimeoutMs; }
  private get responseWriteTimeoutMs(): number { return this.settings.responseWriteTimeoutMs; }
  private get producerIdExpirationMs(): number { return this.settings.producerIdExpirationMs; }
  private get maxTransactionTimeoutMs(): number { return this.settings.maxTransactionTimeoutMs; }
  private get transaction2PcEnabled(): boolean { return this.settings.transaction2PcEnabled; }
  private get transactionPartitionVerificationEnabled(): boolean {
    return this.settings.transactionPartitionVerificationEnabled;
  }
  private get logSegmentBytes(): number { return this.settings.logSegmentBytes; }
  private get logSegmentMs(): bigint { return this.settings.logSegmentMs; }
  private get logRetentionMs(): bigint { return this.settings.logRetentionMs; }
  private get logRetentionBytes(): bigint { return this.settings.logRetentionBytes; }
  private get logLocalRetentionMs(): bigint { return this.settings.logLocalRetentionMs; }
  private get logLocalRetentionBytes(): bigint { return this.settings.logLocalRetentionBytes; }
  private get logRemoteCopyLagMs(): bigint { return this.settings.logRemoteCopyLagMs; }
  private get logRemoteCopyLagBytes(): bigint { return this.settings.logRemoteCopyLagBytes; }
  private get logRetentionCheckIntervalMs(): number { return this.settings.logRetentionCheckIntervalMs; }
  private get logAppendSyncIntervalMs(): number { return this.settings.logAppendSyncIntervalMs; }
  private get shareCoordinatorSnapshotUpdateRecordsPerSnapshot(): number { return this.settings.shareCoordinatorSnapshotUpdateRecordsPerSnapshot; }
  private get shareCoordinatorStateTopicPruneIntervalMs(): number { return this.settings.shareCoordinatorStateTopicPruneIntervalMs; }
  private get shareCoordinatorColdPartitionSnapshotIntervalMs(): number { return this.settings.shareCoordinatorColdPartitionSnapshotIntervalMs; }
  private get shareCoordinatorWriteTimeoutMs(): number { return this.settings.shareCoordinatorWriteTimeoutMs; }
  private get brokerTls(): KafkaTLSOptions | undefined { return this.settings.brokerTls; }
  private get controllerTls(): KafkaTLSOptions | undefined { return this.settings.controllerTls; }
  private get controllerSasl(): KafkaSASLOptions | undefined { return this.options.controllerSasl; }
  private get saslMechanisms(): readonly KafkaSaslMechanismName[] { return this.settings.saslMechanisms; }
  private readonly aclAuthorizer: KafkaAuthorizer | undefined;
  private get delegationTokenSecretKey(): string | undefined { return this.settings.delegationTokenSecretKey; }
  private get delegationTokenMaxLifetimeMs(): number { return this.settings.delegationTokenMaxLifetimeMs; }
  private get delegationTokenExpiryTimeMs(): number { return this.settings.delegationTokenExpiryTimeMs; }
  private get delegationTokenExpiryCheckIntervalMs(): number { return this.settings.delegationTokenExpiryCheckIntervalMs; }
  private delegationTokenExpiryTimer: ReturnType<typeof setInterval> | undefined;
  private delegationTokenExpiryTask: Promise<void> | undefined;
  private linuxIoMetricsReporter: KafkaLinuxIoMetricsReporter | undefined;
  private closing = false;
  private drainingController = false;
  private closeTask: Promise<void> | undefined;
  private readonly brokerLifecycle: KafkaBrokerLifecycleManager;

  private get brokerEpochValue(): bigint | undefined { return this.brokerLifecycle.brokerEpochValue; }
  private set brokerEpochValue(value: bigint | undefined) { this.brokerLifecycle.brokerEpochValue = value; }
  private get brokerLastSuccessfulHeartbeatAt(): number { return this.brokerLifecycle.brokerLastSuccessfulHeartbeatAt; }
  private set brokerLastSuccessfulHeartbeatAt(value: number) { this.brokerLifecycle.brokerLastSuccessfulHeartbeatAt = value; }
  private get brokerHeartbeatTask(): Promise<void> | undefined { return this.brokerLifecycle.brokerHeartbeatTask; }
  private set brokerHeartbeatTask(value: Promise<void> | undefined) { this.brokerLifecycle.brokerHeartbeatTask = value; }
  private get brokerHeartbeatStopRequested(): boolean { return this.brokerLifecycle.brokerHeartbeatStopRequested; }
  private set brokerHeartbeatStopRequested(value: boolean) { this.brokerLifecycle.brokerHeartbeatStopRequested = value; }
  private get brokerHeartbeatStopWake(): (() => void) | undefined { return this.brokerLifecycle.brokerHeartbeatStopWake; }
  private set brokerHeartbeatStopWake(value: (() => void) | undefined) { this.brokerLifecycle.brokerHeartbeatStopWake = value; }
  private get brokerReadyToUnfence(): boolean { return this.brokerLifecycle.brokerReadyToUnfence; }
  private set brokerReadyToUnfence(value: boolean) { this.brokerLifecycle.brokerReadyToUnfence = value; }
  private get brokerFenced(): boolean { return this.brokerLifecycle.brokerFenced; }
  private set brokerFenced(value: boolean) { this.brokerLifecycle.brokerFenced = value; }
  private get replicaFetchOffsets(): Map<string, Map<number, bigint>> {
    return this.replicaProgressTracker.replicaFetchOffsets;
  }
  private get replicaLogStartOffsets(): Map<string, Map<number, bigint>> {
    return this.replicaProgressTracker.replicaLogStartOffsets;
  }
  private get replicaFetchContactTimes(): Map<string, Map<number, number>> {
    return this.replicaProgressTracker.replicaFetchContactTimes;
  }
  private get replicaFetchLeaderEndOffsets(): Map<string, Map<number, bigint>> {
    return this.replicaProgressTracker.replicaFetchLeaderEndOffsets;
  }
  private get replicaLastCaughtUpTimes(): Map<string, Map<number, number>> {
    return this.replicaProgressTracker.replicaLastCaughtUpTimes;
  }
  private get partitionLeaderEpochs(): Map<string, number> {
    return this.replicaProgressTracker.partitionLeaderEpochs;
  }
  private get partitionFirstSeenAt(): Map<string, number> {
    return this.replicaProgressTracker.partitionFirstSeenAt;
  }
  private get partitionIsrUpdateTasks(): Map<string, Promise<void>> {
    return this.replicaProgressTracker.partitionIsrUpdateTasks;
  }
  private get replicaIsrRefreshTask(): Promise<void> | undefined {
    return this.replicaProgressTracker.refreshTask;
  }

  constructor(options: KafkaBrokerServerOptions) {
    this.options = {
      ...options,
      onLog: (event) => {
        const loggerName = this.brokerLoggerManager.eventLoggerName(event);
        const normalizedEvent = { ...event, loggerName };
        if (this.brokerLoggerManager.shouldLog(normalizedEvent)) {
          emitKafkaLog(options.onLog, normalizedEvent);
        }
      },
    };
    this.runtime = createKafkaBrokerServerRuntime(this as unknown as BrokerServerRuntimeHost);
    this.clientTelemetryManager = new KafkaClientTelemetryManager({
      ...(this.options.clientTelemetryMaxBytes === undefined ? {} : { maxBytes: this.options.clientTelemetryMaxBytes }),
      ...(this.options.clientTelemetryExporter === undefined ? {} : { exporter: this.options.clientTelemetryExporter }),
    });
    this.settings = createKafkaBrokerServerSettings(options);















































    this.brokerLifecycle = new KafkaBrokerLifecycleManager({
      nodeId: () => this.nodeId,
      address: () => this.address,
      brokers: () => this.brokers,
      listeners: () => this.brokerListenerAddresses,
      controllerTls: () => this.controllerTls,
      controllerSasl: () => this.controllerSasl,
      isClosing: () => this.closing,
      getControllerEndpoints: (controller, logManager) => this.runtime.brokerLifecycleEndpoints(controller, logManager),
      sendHeartbeat: (logManager, controller, wantFence, wantShutDown) =>
        this.runtime.sendBrokerHeartbeat(logManager, controller, wantFence, wantShutDown),
      onFenced: (fenced, previous) => {
        if (fenced && !previous) {
          for (const socket of this.brokerSockets) {
            socket.destroy();
          }
        }
      },
    });
    if (options.tlsClientPrincipalMapper !== undefined && typeof options.tlsClientPrincipalMapper !== 'function') {
      throw new KafkaProtocolError('Kafka TLS client principal mapper must be a function');
    }
    if (options.controllerTlsClientPrincipalMapper !== undefined &&
      typeof options.controllerTlsClientPrincipalMapper !== 'function') {
      throw new KafkaProtocolError('Kafka controller TLS client principal mapper must be a function');
    }




    this.aclAuthorizer = resolveKafkaBrokerAuthorizer(options);
    this.describeApiHandler = new KafkaDescribeApiHandler({
      clusterResourceName,
      internalTopicNames,
      zeroTopicId: ZERO_TOPIC_ID,
      requireLogManager: () => this.runtime.requireLogManager(),
      controllerLeaderId: () => this.runtime.requireController().leaderId,
      brokerAddresses: (listenerName) => this.runtime.brokerAddresses(listenerName),
      getAclAuthorizer: () => this.aclAuthorizer,
      isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
        this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
      isValidTopicName,
      isValidKafkaTopicName,
      compareTopicNames,
    });
        validateKafkaBrokerAddress(options, this.settings);
    validateKafkaTransactionSettings(options, this.settings);
    validateKafkaSaslAuthenticators(options, this.settings);
    validateKafkaListenerSecurity(options, this.settings);
    validateKafkaInterBrokerSettings(options, this.settings);
    validateKafkaRequestBudgets(options, this.settings);
    validateKafkaResponseBudgets(options, this.settings);
    validateKafkaStorageAndConnectionSettings(options, this.settings);
    if (options.controllerQuorumAutoJoinEnabled === true && !this.hasControllerRole) {
      throw new KafkaProtocolError(
        'controller.quorum.auto.join.enable is only supported when process.roles contains the controller role',
      );
    }
    this.topicAdminResponseHandler = new KafkaTopicAdminResponseHandler({
      clusterResourceName,
      defaultPartitions: () => this.defaultPartitions,
      defaultReplicationFactor: () => this.defaultReplicationFactor,
      brokers: () => this.brokers,
      nodeId: () => this.nodeId,
      isValidTopicName,
      isInternalTopic: (name) => internalTopicNames.has(name),
      clientQuotaManager: this.clientQuotaManager,
      requireLogManager: () => this.runtime.requireLogManager(),
      requireController: () => this.runtime.requireController(),
      isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
        this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
      logStartOffsetLowWatermark: (topic, partition, metadata, partitionLog, logManager) =>
        this.runtime.logStartOffsetLowWatermark(topic, partition, metadata, partitionLog, logManager),
      waitForLogStartOffset: (topic, partition, offset, metadata, partitionLog, logManager, deadline, signal) =>
        this.runtime.waitForLogStartOffset(topic, partition, offset, metadata, partitionLog, logManager, deadline, signal),
    });
    this.connectionManager = new KafkaBrokerConnectionManager({
      maxRequestBytes: this.maxRequestBytes,
      maxUnauthenticatedRequestBytes: this.maxUnauthenticatedRequestBytes,
      maxBufferedRequestBytes: this.maxBufferedRequestBytes,
      maxBufferedRequestBytesPerIp: this.maxBufferedRequestBytesPerIp,
      maxBufferedResponseBytes: this.maxBufferedResponseBytes,
      maxBufferedResponseBytesPerIp: this.maxBufferedResponseBytesPerIp,
      maxResponseBytes: this.maxResponseBytes,
      maxConnections: this.maxConnections,
      maxConnectionsPerIp: this.maxConnectionsPerIp,
      connectionsMaxIdleMs: this.connectionsMaxIdleMs,
      requestReceiveTimeoutMs: this.requestReceiveTimeoutMs,
      responseWriteTimeoutMs: this.responseWriteTimeoutMs,
      saslMechanismsForListener: (listener, listenerName) => (listener === 'controller'
        ? this.controllerListeners
        : this.brokerListeners).find(({ name }) => name === listenerName)?.saslMechanisms ?? [],
      clientQuotaManager: this.clientQuotaManager,
      clientTelemetryManager: this.clientTelemetryManager,
      ...(options.onRequest === undefined && options.metricsPort === undefined ? {} : {
        onRequest: (event: KafkaBrokerRequestEvent) => {
          if (event.listener === 'broker') {this.requests++;}
          return options.onRequest?.(event);
        },
      }),
      shouldLogRequest: () => this.brokerLoggerManager.isLevelEnabled('kafka.request.logger', 'debug'),
      onRequestLog: (event) => emitKafkaLog(this.options.onLog, {
        level: 'debug',
        component: 'broker',
        loggerName: 'kafka.request.logger',
        message: 'Kafka request client=' + (event.clientId ?? '<unknown>') + ' correlation=' +
          event.correlationId + ' API ' + event.apiKey + ' v' + event.apiVersion + ' on ' + event.listener +
          ' listener ' + event.listenerName + ' ' + (event.succeeded ? 'completed' : 'failed') + ' in ' +
          Math.round(event.durationMs) + ' ms; request ' + event.requestBytes + ' B, response ' +
          event.responseBytes + ' B, throttle ' + event.throttleTimeMs + ' ms',
        cause: event.failure,
      }),
      canAcceptConnection: (listener) => Boolean(
        this.controller && this.logManager &&
        (listener === 'controller' || (this.groupCoordinator && !this.brokerFenced)),
      ),
      isClosing: (listener) => this.closing && (listener !== 'controller' || !this.drainingController),
      applyTlsClientPrincipal: (socket, saslSession, listener, listenerName) =>
        this.applyTlsClientPrincipal(socket, saslSession, listener, listenerName),
      getShareFetchManager: () => this.shareFetchManager,
      dispatch: (request, signal, listener, listenerName, clientHost, connectionId, saslSession, quotaContext) =>
        this.apiDispatcher.dispatch(
          request, signal, listener, listenerName, clientHost, connectionId, saslSession, quotaContext,
        ),
      acceptWithQuota: (socket, listener, listenerName) => this.acceptWithQuota(socket, listener, listenerName),
    });
    this.securityApiHandler = new KafkaSecurityApiHandler({
      plainSaslAuthenticator: options.plainSaslAuthenticator,
      oauthBearerAuthenticator: options.oauthBearerAuthenticator,
      gssapiAuthenticator: options.gssapiAuthenticator,
      gssapiServerProvider: () => this.gssapiServerProvider,
      connectionsMaxReauthMs: this.connectionsMaxReauthMs,
      delegationTokenSecretKey: () => this.delegationTokenSecretKey,
      delegationTokenMaxLifetimeMs: this.delegationTokenMaxLifetimeMs,
      delegationTokenExpiryTimeMs: this.delegationTokenExpiryTimeMs,
      requireLogManager: () => this.runtime.requireLogManager(),
      requireController: () => this.runtime.requireController(),
      isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
        this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
      forwardControllerRequest: (apiKey, apiVersion, body, endpoint, forwardContext) =>
        this.apiDispatcher.forwardControllerRequest(apiKey, apiVersion, body, endpoint, forwardContext),
      forwardScramAlterRequest: (body, broker) => this.apiDispatcher.forwardScramAlterRequest(body, broker),
      brokerAddresses: (listenerName) => this.runtime.brokerAddresses(listenerName),
      dispatch: (request, signal, listener, listenerName, clientHost, connectionId, saslSession, quotaContext) =>
        this.apiDispatcher.dispatch(
          request, signal, listener, listenerName, clientHost, connectionId, saslSession, quotaContext,
        ),
    });
    this.transactionMarkerManager = new KafkaTransactionMarkerManager({
      nodeId: this.nodeId,
      clusterResourceName,
      maxBatchBytes: this.maxBatchBytes,
      brokerTls: this.brokerTls,
      interBrokerSasl: options.interBrokerSasl,
      interBrokerPrincipal: options.interBrokerPrincipal,
      brokerAddresses: () => this.runtime.brokerAddresses(),
      isAuthorized: (principal, clientHost, resourceType, resourceName, operation) =>
        this.runtime.isAuthorized(principal, clientHost, resourceType, resourceName, operation),
      waitForHighWatermark: (logManager, partitionLog, offset, timeoutMs, signal) =>
        this.runtime.waitForHighWatermark(logManager, partitionLog, offset, timeoutMs, signal),
    });
    this.replicaProgressTracker = new KafkaReplicaProgressTracker({
      nodeId: this.nodeId,
      getBrokerEpoch: () => this.brokerEpochValue,
      minInSyncReplicas: this.minInSyncReplicas,
      replicaLagTimeMaxMs: this.replicaLagTimeMaxMs,
      isClosing: () => this.closing,
      reportRefreshError: (cause) => emitKafkaLog(this.options.onLog, {
        level: 'warn',
        component: 'replica',
        message: 'Kafka in-sync replica refresh failed; it will be retried',
        cause,
      }),
      logStartOffsetLowWatermark: (topic, partition, metadata, partitionLog, logManager) =>
        this.runtime.logStartOffsetLowWatermark(topic, partition, metadata, partitionLog, logManager),
      refreshInSyncReplicas: (topic, partition, metadata, partitionLog, logManager) =>
        this.runtime.refreshInSyncReplicas(topic, partition, metadata, partitionLog, logManager),
      submitInSyncReplicaChange: (topic, topicId, partition, metadata, newIsr, newIsrWithEpochs, logManager) =>
        this.runtime.submitInSyncReplicaChange(
          topic,
          topicId,
          partition,
          metadata,
          newIsr,
          newIsrWithEpochs,
          logManager,
        ),
    });

    this.apiDispatcher = createKafkaBrokerApiDispatcher(this, this.runtime);
  }

  get address(): KafkaBrokerServerAddress | undefined {
    const listener = this.brokerListeners.find(({ name }) => name === this.interBrokerListenerName);
    const address = this.brokerServers.get(this.interBrokerListenerName)?.address() ?? this.server?.address();
    if (!address || typeof address === 'string') {
      return undefined;
    }
    return {
      host: listener?.advertisedHost ?? this.advertisedHost,
      port: listener?.advertisedPort ?? address.port,
    };
  }

  get brokerListenerAddresses(): readonly KafkaBrokerListenerEndpoint[] {
    return this.brokerListeners.flatMap((listener) => {
      const address = this.brokerServers.get(listener.name)?.address();
      if (!address || typeof address === 'string') {
        return [];
      }
      return [{
        name: listener.name,
        host: listener.advertisedHost,
        port: listener.advertisedPort ?? address.port,
        securityProtocol: listener.securityProtocol,
      }];
    });
  }

  securityProtocolForListener(listener: 'broker' | 'controller', listenerName: string): string | undefined {
    const listenerSettings = listener === 'broker' ? this.brokerListeners : this.controllerListenerSettings;
    return listenerSettings.find(({ name }) => name.toUpperCase() === listenerName.toUpperCase())?.securityProtocolName;
  }

  get controllerListenerAddresses(): readonly KafkaControllerListenerEndpoint[] {
    return this.controllerListenerSettings.flatMap((listener) => {
      const address = this.controllerServers.get(listener.name)?.address();
      if (!address || typeof address === 'string') {
        return [];
      }
      return [{
        name: listener.name,
        host: listener.advertisedHost,
        port: listener.advertisedPort ?? address.port,
        securityProtocol: listener.securityProtocol,
      }];
    });
  }

  get controllerAddress(): KafkaBrokerServerAddress | undefined {
    const [endpoint] = this.controllerListenerAddresses;
    return endpoint ? { host: endpoint.host, port: endpoint.port } : undefined;
  }

  controllerServerForListener(name: string): Server | undefined {
    return this.controllerServers.get(name.toUpperCase());
  }

  start(): Promise<KafkaBrokerServerAddress> {
    if (this.started || this.server || this.brokerServers.size > 0 || this.startTask || this.closing) {
      return Promise.reject(new KafkaProtocolError('Kafka broker server is already started or starting'));
    }
    const operation = this.startServer().then((address) => {
      this.started = true;
      return address;
    }).catch((cause: unknown) => {
      emitKafkaLog(this.options.onLog, {
        level: 'error',
        component: 'broker',
        loggerName: 'kafka.server',
        message: 'Kafka node ' + this.nodeId + ' failed to start',
        cause,
      });
      throw cause;
    });
    const startTask = operation.then(() => undefined, () => undefined);
    this.startTask = startTask;
    void startTask.then(() => {
      if (this.startTask === startTask) {
        this.startTask = undefined;
      }
    });
    return operation;
  }

  private async startServer(): Promise<KafkaBrokerServerAddress> {
    const startupStartedAt = Date.now();
    if (this.closing) {
      throw new KafkaProtocolError('Kafka broker server is already started');
    }
    this.brokerLifecycle.reset();
    const logManager = await this.openLogManagerForStartup();
    const resources: BrokerStartupResources = {};
    let server: Server | undefined;
    this.logManager = logManager;
    try {
      for (const listener of this.brokerListeners) {
        const listenerServer = this.createBrokerListener(listener);
        if (listenerServer) {
          this.brokerServers.set(listener.name, listenerServer);
        }
      }
      server = this.brokerServers.get(this.interBrokerListenerName);
      this.server = server;
      this.controllerListenerSettings = this.controllerListenerSettingsFor(
        logManager.storageIdentity.controllerEndpoint,
      );
      for (const listener of this.controllerListenerSettings) {
        const listenerServer = this.createControllerListener(listener);
        if (listenerServer) {
          this.controllerServers.set(listener.name, listenerServer);
        }
      }
      const hasGssapiListener = this.brokerListeners.some(({ saslMechanisms }) => saslMechanisms.includes('GSSAPI')) ||
        (this.hasControllerRole && this.controllerListenerSettings.some(({ saslMechanisms }) =>
          saslMechanisms.includes('GSSAPI')));
      if (hasGssapiListener) {
        this.gssapiServerProvider = await createKafkaGssapiServerProvider({
          ...this.options.saslGssapi,
          serviceHost: this.options.saslGssapi?.serviceHost ??
            this.controllerListenerSettings[0]?.advertisedHost ?? this.advertisedHost,
        });
      }
      const listenersStartedAt = Date.now();
      for (const listener of this.brokerListeners) {
        const listenerServer = this.brokerServers.get(listener.name);
        if (listenerServer) {
          await listen(listenerServer, listener.bindPort, listener.bindHost);
        }
      }
      for (const listener of this.controllerListenerSettings) {
        const listenerServer = this.controllerServers.get(listener.name);
        if (listenerServer) {
          await listen(listenerServer, listener.bindPort, listener.bindHost);
        }
      }
      brokerStartupDebug('listeners opened in %d ms', Date.now() - listenersStartedAt);
      const controller = await this.openAndRegisterController(logManager, resources);
      this.runtime.startDelegationTokenExpirySweep(logManager, controller);
      if (this.hasBrokerRole) {
        await this.startBrokerServices(logManager, controller, resources);
      }
      brokerStartupDebug('broker %d startup completed in %d ms', this.nodeId, Date.now() - startupStartedAt);
      const address = this.address ?? this.controllerAddress;
      if (!address) {
        throw new KafkaProtocolError('Kafka server failed to acquire a listening address');
      }
      if (this.options.metricsPort !== undefined) {
        this.metricsServer = brokerMetrics(logManager, this.groupCoordinator, () => this.requests);
        await listen(this.metricsServer, this.options.metricsPort, '127.0.0.1');
      }
      emitKafkaLog(this.options.onLog, {
        level: 'info',
        component: 'broker',
        loggerName: 'kafka.server',
        message: 'Kafka node ' + this.nodeId + ' started at ' + address.host + ':' + address.port,
        cause: undefined,
      });
      return address;
    } catch (cause) {
      brokerStartupDebug('broker %d startup failed after %d ms: %O', this.nodeId, Date.now() - startupStartedAt, cause);
      await closeListeningServer(this.metricsServer);
      this.linuxIoMetricsReporter?.stop();
      this.linuxIoMetricsReporter = undefined;
      await this.runtime.stopReplicaIsrRefresh();
      await this.runtime.stopDelegationTokenExpirySweep();
      await this.runtime.stopBrokerLifecycle(false).catch(() => undefined);
      const brokerListenerServers = [...this.brokerServers.values()];
      const controllerListenerServers = [...this.controllerServers.values()];
      this.server = undefined;
      this.brokerServers.clear();
      this.controllerServers.clear();
      this.controllerListenerSettings = [];
      this.controller = undefined;
      this.groupCoordinator = undefined;
      const shareFetchManager = this.shareFetchManager;
      const gssapiServerProvider = this.gssapiServerProvider;
      this.gssapiServerProvider = undefined;
      this.shareStateManager = undefined;
      this.shareFetchManager = undefined;
      this.replicaManager = undefined;
      this.producerIdManager = undefined;
      this.transactionManager = undefined;
      this.logManager = undefined;
      this.connectionManager.closeConnections();
      await Promise.all([
        ...brokerListenerServers.map((listenerServer) => closeListeningServer(listenerServer)),
        ...controllerListenerServers.map((listenerServer) => closeListeningServer(listenerServer)),
      ]);
      await closeResourcesInOrder([
        () => gssapiServerProvider?.close(),
        () => resources.groupCoordinator?.close(),
        () => shareFetchManager?.close(),
        () => resources.shareStateManager?.close(),
        () => resources.replicaManager?.close(),
        () => resources.transactionManager?.close(),
        () => resources.producerIdManager?.close(),
        () => resources.controller?.close(),
        () => logManager.close(),
      ]);
      throw cause;
    }
  }

  private createBrokerListener(listener: KafkaBrokerListenerSettings): Server | undefined {
    if (!this.hasBrokerRole) {
      return undefined;
    }
    const principalMapper = listener.tlsClientPrincipalMapper ?? this.options.tlsClientPrincipalMapper;
    const verifiedClientCertificateRequired = principalMapper !== undefined ||
      (listener.tls?.requestCert === true && listener.tls.rejectUnauthorized !== false);
    const tls = listener.tls === undefined || !verifiedClientCertificateRequired
      ? listener.tls
      : { ...listener.tls, rejectUnauthorized: true };
    return tls
      ? createTlsServer(tls, (socket) => this.accept(socket, 'broker', listener.name))
      : createServer((socket) => this.accept(socket, 'broker', listener.name));
  }

  private createControllerListener(listener: KafkaBrokerListenerSettings): Server | undefined {
    if (!this.hasControllerRole) {
      return undefined;
    }
    const name = listener.name;
    const configuredTls = listener.tls;
    const tls = configuredTls?.requestCert === true
      ? { ...configuredTls, rejectUnauthorized: configuredTls.rejectUnauthorized ?? true }
      : configuredTls;
    return tls
      ? createTlsServer(tls, (socket) => this.accept(socket, 'controller', name))
      : createServer((socket) => this.accept(socket, 'controller', name));
  }

  private controllerListenerSettingsFor(
    endpoint: KafkaControllerEndpoint,
  ): readonly KafkaBrokerListenerSettings[] {
    if (!this.hasControllerRole) {
      return [];
    }
    if (this.controllerListeners.length === 0) {
      const tls = this.options.controllerTls ?? this.options.tls;
      return [{
        name: endpoint.name,
        bindHost: this.controllerBindHost,
        bindPort: endpoint.port,
        advertisedHost: endpoint.host,
        advertisedPort: endpoint.port,
        securityProtocolName: tls ? 'SSL' : 'PLAINTEXT',
        securityProtocol: tls ? 1 : 0,
        ...(tls === undefined ? {} : { tls }),
        saslMechanisms: [],
      }];
    }
    const [primary] = this.controllerListeners;
    if (!primary || primary.name !== endpoint.name) {
      throw new KafkaProtocolError(
        `The first controller listener ${primary?.name ?? '<missing>'} must match the stored quorum listener ${endpoint.name}`,
      );
    }
    return this.controllerListeners.map((listener, index) => {
      return {
        ...listener,
        bindPort: index === 0 && listener.bindPort === 0 ? endpoint.port : listener.bindPort,
        advertisedHost: index === 0 || isWildcardNetworkHost(listener.bindHost)
          ? endpoint.host
          : listener.advertisedHost,
        ...(listener.advertisedPort === undefined && index === 0 ? { advertisedPort: endpoint.port } : {}),
      };
    });
  }

  private async startBrokerServices(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
    resources: BrokerStartupResources,
  ): Promise<void> {
    await this.openTransactionAndShareStateManagers(logManager, controller, resources);
    const address = this.address;
    if (!address) {
      throw new KafkaProtocolError('Kafka broker failed to acquire a listening address');
    }
    await this.openGroupCoordinator(logManager, controller, address, resources);
    const shareDeadLetterQueue = new KafkaShareDeadLetterQueue({
      logManager,
      brokers: this.runtime.brokerAddresses(),
      clientId: `kafka-platform-share-dlq-${this.nodeId}`,
      defaultPartitions: this.defaultPartitions,
      defaultReplicationFactor: this.defaultReplicationFactor,
      ...(this.brokerTls === undefined ? {} : { tls: this.brokerTls }),
      ...(this.options.interBrokerSasl === undefined ? {} : { sasl: this.options.interBrokerSasl }),
      ...(this.options.onLog === undefined ? {} : { onLog: this.options.onLog }),
      ...(this.options.onMetric === undefined ? {} : { onMetric: this.options.onMetric }),
    });
    this.shareFetchManager = new KafkaShareFetchManager(
      this.nodeId,
      logManager,
      () => this.runtime.createShareStateClient(),
      (listenerName) => this.runtime.brokerAddresses(listenerName),
      this.settings.groupShareRecordLockDurationMs,
      this.settings.groupShareDeliveryCountLimit,
      this.settings.groupSharePartitionMaxRecordLocks,
      shareDeadLetterQueue,
      this.settings.groupShareMaxSessions,
    );
    this.createAndStartReplicaManager(logManager, resources);
    await this.activateBroker(logManager, controller);
    if (this.options.onMetric !== undefined) {
      this.linuxIoMetricsReporter = new KafkaLinuxIoMetricsReporter(this.options.onMetric, this.nodeId);
      this.linuxIoMetricsReporter.start();
    }
  }

  private async openLogManagerForStartup(): Promise<KafkaLogManager> {
    const startedAt = Date.now();
    brokerStartupDebug('opening log manager for broker %d', this.nodeId);
    try {
      const logManager = await KafkaLogManager.open(this.logManagerOptions());
      brokerStartupDebug('log manager opened in %d ms', Date.now() - startedAt);
      return logManager;
    } catch (cause) {
      brokerStartupDebug('log manager open failed after %d ms: %O', Date.now() - startedAt, cause);
      throw cause;
    }
  }

  private logManagerOptions(): Parameters<typeof KafkaLogManager.open>[0] {
    return {
      logDirectory: this.options.logDirectory,
      logDirectories: this.logDirectories.slice(1),
      nodeId: this.nodeId,
      ...(this.options.staticControllerVoters === undefined ? {} : {
        staticControllerVoters: this.options.staticControllerVoters,
      }),
      maxBatchBytes: this.maxBatchBytes,
      maxBatchBytesConfigured: this.options.maxBatchBytes !== undefined,
      messageMaxBytes: this.messageMaxBytes,
      ...(this.options.maxDecompressedMessageBytes === undefined ? {} : { maxDecompressedMessageBytes: this.settings.maxDecompressedMessageBytes }),
      messageMaxBytesConfigured: this.options.maxBatchBytes !== undefined,
      producerIdExpirationMs: this.producerIdExpirationMs,
      logSegmentBytes: this.logSegmentBytes,
      logSegmentMs: this.logSegmentMs, logSegmentDeleteDelayMs: this.options.logSegmentDeleteDelayMs ?? 60_000n,
      ...(this.options.logIndexIntervalBytes === undefined ? {} : {
        logIndexIntervalBytes: this.options.logIndexIntervalBytes,
      }),
      ...(this.options.logIndexSizeMaxBytes === undefined ? {} : {
        logIndexSizeMaxBytes: this.options.logIndexSizeMaxBytes,
      }),
      ...(this.options.logSegmentJitterMs === undefined ? {} : {
        logSegmentJitterMs: this.options.logSegmentJitterMs,
      }),
      logRetentionMs: this.logRetentionMs,
      logRetentionBytes: this.logRetentionBytes,
      ...(this.options.logLocalRetentionMs === undefined ? {} : {
        logLocalRetentionMs: this.options.logLocalRetentionMs,
      }),
      ...(this.options.logLocalRetentionBytes === undefined ? {} : {
        logLocalRetentionBytes: this.options.logLocalRetentionBytes,
      }),
      ...(this.options.logRemoteCopyLagMs === undefined ? {} : {
        logRemoteCopyLagMs: this.options.logRemoteCopyLagMs,
      }),
      ...(this.options.logRemoteCopyLagBytes === undefined ? {} : {
        logRemoteCopyLagBytes: this.options.logRemoteCopyLagBytes,
      }),
      ...(this.options.compressionType === undefined ? {} : {
        compressionType: this.options.compressionType,
      }),
      ...(this.options.compressionGzipLevel === undefined ? {} : {
        compressionGzipLevel: this.options.compressionGzipLevel,
      }),
      ...(this.options.compressionLz4Level === undefined ? {} : {
        compressionLz4Level: this.options.compressionLz4Level,
      }),
      ...(this.options.compressionZstdLevel === undefined ? {} : {
        compressionZstdLevel: this.options.compressionZstdLevel,
      }),
      ...(this.options.logMessageTimestampType === undefined ? {} : {
        logMessageTimestampType: this.options.logMessageTimestampType,
      }),
      ...(this.options.logMessageTimestampBeforeMaxMs === undefined ? {} : {
        logMessageTimestampBeforeMaxMs: this.options.logMessageTimestampBeforeMaxMs,
      }),
      ...(this.options.logMessageTimestampAfterMaxMs === undefined ? {} : {
        logMessageTimestampAfterMaxMs: this.options.logMessageTimestampAfterMaxMs,
      }),
      minInSyncReplicas: this.minInSyncReplicas, uncleanLeaderElectionEnable: this.options.uncleanLeaderElectionEnable,
      logRetentionCheckIntervalMs: this.logRetentionCheckIntervalMs,
      replicaHighWatermarkCheckpointIntervalMs: this.settings.replicaHighWatermarkCheckpointIntervalMs, logAppendSyncIntervalMs: this.logAppendSyncIntervalMs, ...kafkaLogFlushManagerOptions(this.options, this.settings),
      ...(this.options.remoteLogStorageProvider === undefined ? {} : {
        remoteLogStorageProvider: this.options.remoteLogStorageProvider,
        forwardRemoteLogMetadata: createKafkaRemoteLogMetadataForwarder(() => ({ endpoint: this.controller?.leaderEndpoint,
          brokerEpoch: this.brokerEpochValue, tls: this.controllerTls, sasl: this.controllerSasl,
        })),
      }),
      isMetadataLeader: () => this.controller?.isLeader === true && this.controller.hasCurrentMetadataLeader,
      ...(this.options.metadataSnapshotMaxRecordBytesBetweenSnapshots === undefined ? {} : {
        metadataSnapshotMaxRecordBytesBetweenSnapshots:
          this.options.metadataSnapshotMaxRecordBytesBetweenSnapshots,
      }),
      ...(this.options.metadataSnapshotMaxIntervalMs === undefined ? {} : {
        metadataSnapshotMaxIntervalMs: this.options.metadataSnapshotMaxIntervalMs,
      }),
      ...(this.options.onLog === undefined ? {} : { onLog: this.options.onLog }),
      brokerIds: this.hasBrokerRole ? this.brokers.map(({ nodeId }) => nodeId) : [this.nodeId],
      defaultReplicationFactor: this.hasBrokerRole ? this.defaultReplicationFactor : 1, defaultPartitions: this.defaultPartitions,
    };
  }

  private async openAndRegisterController(
    logManager: KafkaLogManager,
    resources: BrokerStartupResources,
  ): Promise<KafkaRaftController> {
    const startedAt = Date.now();
    const controller = await KafkaRaftController.open({
      logDirectory: this.options.logDirectory,
      identity: logManager.storageIdentity,
      ...(this.options.bootstrapControllerEndpoints === undefined ? {} : {
        bootstrapEndpoints: this.options.bootstrapControllerEndpoints,
      }),
      localControllerEndpoints: this.controllerListenerAddresses.map(({ name, host, port }) => ({ name, host, port })),
      autoJoinEnabled: this.options.controllerQuorumAutoJoinEnabled ?? false,
      ...kafkaLeaderRebalanceControllerOptions(this.settings),
      ...(this.options.controllerQuorumElectionTimeoutMs === undefined ? {} : {
        electionTimeoutMs: this.options.controllerQuorumElectionTimeoutMs,
      }),
      ...(this.options.controllerQuorumFetchTimeoutMs === undefined ? {} : {
        fetchTimeoutMs: this.options.controllerQuorumFetchTimeoutMs,
      }),
      ...(this.options.controllerQuorumRequestTimeoutMs === undefined ? {} : {
        requestTimeoutMs: this.options.controllerQuorumRequestTimeoutMs,
      }),
      ...(this.controllerTls === undefined ? {} : { tls: this.controllerTls }),
      ...(this.controllerSasl === undefined ? {} : { sasl: this.controllerSasl }),
    });
    resources.controller = controller;
    await controller.start(logManager);
    brokerStartupDebug('controller started in %d ms', Date.now() - startedAt);
    this.controller = controller;
    if (!this.hasBrokerRole) {
      return controller;
    }
    const registrationStartedAt = Date.now();
    brokerStartupDebug('registering broker %d with the controller', this.nodeId);
    const registration = await this.runtime.registerBrokerWithController(logManager, controller);
    this.brokerEpochValue = registration.brokerEpoch;
    brokerStartupDebug('broker %d registered in %d ms', this.nodeId, Date.now() - registrationStartedAt);
    this.runtime.startBrokerHeartbeats(logManager, controller);
    return controller;
  }

  private async openTransactionAndShareStateManagers(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
    resources: BrokerStartupResources,
  ): Promise<void> {
    const producerIdManagerStartedAt = Date.now();
    brokerStartupDebug('opening producer ID manager for broker %d', this.nodeId);
    const producerIdManager = KafkaProducerIdManager.open(() => this.runtime.allocateProducerIdRange());
    resources.producerIdManager = producerIdManager;
    this.producerIdManager = producerIdManager;
    brokerStartupDebug('producer ID manager opened in %d ms', Date.now() - producerIdManagerStartedAt);
    const transactionManagerStartedAt = Date.now();
    brokerStartupDebug('opening transaction manager for broker %d', this.nodeId);
    resources.transactionManager = await KafkaTransactionManager.open(
      this.options.logDirectory,
      logManager,
      producerIdManager,
      controller.isLeader,
      {
        brokerId: this.nodeId,
        stateTopicPartitions: this.transactionStateTopicPartitions,
        maxTransactionTimeoutMs: this.maxTransactionTimeoutMs,
        transaction2PcEnabled: this.transaction2PcEnabled,
        writeTransactionMarkers: (request) => this.runtime.writeTransactionMarkers(logManager, request),
      },
    );
    this.transactionManager = resources.transactionManager;
    brokerStartupDebug('transaction manager opened in %d ms', Date.now() - transactionManagerStartedAt);
    const shareStateManagerStartedAt = Date.now();
    brokerStartupDebug('opening share state manager for broker %d', this.nodeId);
    resources.shareStateManager = await KafkaShareStateManager.open(logManager, this.nodeId, controller.isLeader, {
      snapshotUpdateRecordsPerSnapshot: this.shareCoordinatorSnapshotUpdateRecordsPerSnapshot,
      stateTopicPruneIntervalMs: this.shareCoordinatorStateTopicPruneIntervalMs,
      coldPartitionSnapshotIntervalMs: this.shareCoordinatorColdPartitionSnapshotIntervalMs,
      writeTimeoutMs: this.shareCoordinatorWriteTimeoutMs,
    });
    this.shareStateManager = resources.shareStateManager;
    brokerStartupDebug('share state manager opened in %d ms', Date.now() - shareStateManagerStartedAt);
  }

  private async openGroupCoordinator(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
    address: KafkaBrokerServerAddress,
    resources: BrokerStartupResources,
  ): Promise<void> {
    const startedAt = Date.now();
    brokerStartupDebug('opening group coordinator for broker %d', this.nodeId);
    const groupCoordinator = await KafkaGroupCoordinator.open(logManager, {
      nodeId: this.nodeId,
      host: address.host,
      port: address.port,
    }, controller.isLeader, {
      ...(this.options.groupInitialRebalanceDelayMs === undefined ? {} : {
        initialRebalanceDelayMs: this.options.groupInitialRebalanceDelayMs,
      }),
      ...(this.options.groupConsumerHeartbeatIntervalMs === undefined ? {} : {
        consumerHeartbeatIntervalMs: this.options.groupConsumerHeartbeatIntervalMs,
      }),
      ...(this.options.groupConsumerSessionTimeoutMs === undefined ? {} : {
        consumerSessionTimeoutMs: this.options.groupConsumerSessionTimeoutMs,
      }),
      ...(this.options.groupConsumerAssignors === undefined ? {} : {
        consumerAssignors: this.options.groupConsumerAssignors,
      }),
      consumerRackAwareAssignmentEnabled: this.options.groupConsumerRackAwareAssignmentEnabled ?? false,
      ...(this.options.groupConsumerMigrationPolicy === undefined ? {} : {
        consumerGroupMigrationPolicy: this.options.groupConsumerMigrationPolicy,
      }),
      ...(this.options.groupConsumerMaxSize === undefined ? {} : {
        consumerMaxGroupSize: this.options.groupConsumerMaxSize,
      }),
      ...(this.options.groupClassicMaxSize === undefined ? {} : {
        classicGroupMaxSize: this.options.groupClassicMaxSize,
      }),
      ...(this.options.groupShareHeartbeatIntervalMs === undefined ? {} : {
        shareGroupHeartbeatIntervalMs: this.options.groupShareHeartbeatIntervalMs,
      }),
      ...(this.options.groupShareSessionTimeoutMs === undefined ? {} : {
        shareGroupSessionTimeoutMs: this.options.groupShareSessionTimeoutMs,
      }),
      ...(this.options.groupShareMaxSize === undefined ? {} : {
        shareGroupMaxSize: this.options.groupShareMaxSize,
      }),
      ...(this.options.groupStreamsHeartbeatIntervalMs === undefined ? {} : {
        streamsGroupHeartbeatIntervalMs: this.options.groupStreamsHeartbeatIntervalMs,
      }),
      ...(this.options.groupStreamsSessionTimeoutMs === undefined ? {} : {
        streamsGroupSessionTimeoutMs: this.options.groupStreamsSessionTimeoutMs,
      }),
      ...(this.options.groupStreamsMaxSize === undefined ? {} : {
        streamsGroupMaxSize: this.options.groupStreamsMaxSize,
      }),
      ...(this.options.groupStreamsInternalTopicCreationTimeoutMs === undefined ? {} : {
        streamsGroupInternalTopicCreationTimeoutMs: this.options.groupStreamsInternalTopicCreationTimeoutMs,
      }),
      ...(this.options.groupStreamsAssignors === undefined ? {} : {
        streamsGroupAssignors: this.options.groupStreamsAssignors,
      }),
      ...(this.options.groupStreamsNumStandbyReplicas === undefined ? {} : {
        streamsGroupNumStandbyReplicas: this.options.groupStreamsNumStandbyReplicas,
      }),
      ...(this.options.groupStreamsMaxStandbyReplicas === undefined ? {} : {
        streamsGroupMaxStandbyReplicas: this.options.groupStreamsMaxStandbyReplicas,
      }),
      ...(this.options.groupStreamsRackAwareAssignmentTags === undefined ? {} : {
        streamsGroupRackAwareAssignmentTags: this.options.groupStreamsRackAwareAssignmentTags,
      }),
      streamsGroupDefaultReplicationFactor: this.options.defaultReplicationFactor ?? 1,
      offsetsTopicReplicationFactor: this.offsetsTopicReplicationFactor,
      offsetsTopicPartitions: this.offsetsTopicPartitions,
      ...(this.options.streamsGroupTopologyDescriptionPlugin === undefined ? {} : {
        streamsGroupTopologyDescriptionPlugin: this.options.streamsGroupTopologyDescriptionPlugin,
      }),
      initializeShareGroupState: (groupId, partitions) => initializeShareGroupWithOffsetReset({
        strategy: logManager.getDynamicConfigs(32, groupId).get('share.auto.offset.reset') ?? 'latest',
        topicName: (topicId) => logManager.getTopicName(topicId),
        offsetsAt: (requests, timestamp) => this.runtime.latestShareGroupPartitionOffsets(requests, undefined, timestamp),
        initialize: (id, pending) => this.runtime.createShareStateClient().initializeStates(id, pending),
      }, groupId, partitions),
      alterShareGroupOffsetsState: (groupId, partitions) =>
        this.runtime.createShareStateClient().alterStates(groupId, partitions),
      deleteShareGroupOffsetsState: (groupId, partitions) =>
        this.runtime.createShareStateClient().deleteStates(groupId, partitions),
    } satisfies KafkaGroupCoordinatorOptions);
    resources.groupCoordinator = groupCoordinator;
    this.groupCoordinator = groupCoordinator;
    brokerStartupDebug('group coordinator opened in %d ms', Date.now() - startedAt);
  }

  private createAndStartReplicaManager(
    logManager: KafkaLogManager,
    resources: BrokerStartupResources,
  ): KafkaReplicaManager {
    const replicaManager = new KafkaReplicaManager({
      nodeId: this.nodeId, brokers: this.runtime.brokerAddresses(),
      logManager,
      getBrokerEpoch: () => this.brokerEpochValue,
      ...kafkaReplicaFetchManagerOptions(this.settings),
      ...(this.options.onLog === undefined ? {} : { onLog: this.options.onLog }),
      ...(this.brokerTls === undefined ? {} : { tls: this.brokerTls }),
      ...(this.options.interBrokerSasl === undefined ? {} : { sasl: this.options.interBrokerSasl }),
    });
    resources.replicaManager = replicaManager;
    this.replicaManager = replicaManager;
    const startedAt = Date.now();
    brokerStartupDebug('starting replica manager for broker %d', this.nodeId);
    replicaManager.start();
    brokerStartupDebug('replica manager started in %d ms', Date.now() - startedAt);
    return replicaManager;
  }

  private async activateBroker(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
  ): Promise<void> {
    const heartbeatStopStartedAt = Date.now();
    brokerStartupDebug('stopping broker heartbeats before activating broker %d', this.nodeId);
    await this.runtime.stopBrokerHeartbeats();
    brokerStartupDebug('broker heartbeats stopped in %d ms', Date.now() - heartbeatStopStartedAt);
    const unfenceStartedAt = Date.now();
    brokerStartupDebug('waiting for broker %d to become active', this.nodeId);
    await this.runtime.waitForBrokerUnfenced(logManager, controller);
    brokerStartupDebug('broker %d became active in %d ms', this.nodeId, Date.now() - unfenceStartedAt);
    this.runtime.startBrokerHeartbeats(logManager, controller);
    this.runtime.startReplicaIsrRefresh(logManager);
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    if (this.closeTask) {return this.closeTask;}
    this.closing = true;
    // Keep quorum traffic flowing while the broker drains.
    this.drainingController = true;
    this.closeTask = this.closeServer();
    return this.closeTask;
  }

  private async closeServer(): Promise<void> {
    if (this.startTask) {await this.startTask;}
    await closeResourcesInOrder([
      () => closeListeningServer(this.metricsServer),
      () => {
        try {
          this.linuxIoMetricsReporter?.stop();
        } finally {
          this.linuxIoMetricsReporter = undefined;
        }
      },
      async () => {
        try {
          await this.runtime.stopBrokerLifecycle(this.settings.controlledShutdownEnable, () => this.replicaManager?.beginControlledShutdown());
        } catch (cause) {
          await this.runtime.stopBrokerHeartbeats().catch(() => undefined);
          throw cause;
        } finally {
          this.drainingController = false;
        }
      },
      () => this.runtime.stopReplicaIsrRefresh(),
      () => this.runtime.stopDelegationTokenExpirySweep(),
      async () => {
        const server = this.server;
        const brokerListenerServers = [...this.brokerServers.values()];
        const controllerListenerServers = [...this.controllerServers.values()];
        const replicaManager = this.replicaManager;
        this.replicaManager = undefined;
        await closeResourcesInOrder([
          () => replicaManager?.close(),
          () => {
            this.server = undefined;
            this.brokerServers.clear();
            this.controllerServers.clear();
            this.controllerListenerSettings = [];
            this.connectionManager.closeConnections();
          },
          () => waitForAllClosures([
            ...brokerListenerServers.map((listenerServer) => closeListeningServer(listenerServer)),
            ...(!brokerListenerServers.includes(server as Server) ? [closeListeningServer(server)] : []),
            ...controllerListenerServers.map((listenerServer) => closeListeningServer(listenerServer)),
          ]),
          () => waitForAllClosures(this.requestTasks),
        ]);
      },
      async () => {
        const logManager = this.logManager;
        const producerIdManager = this.producerIdManager;
        const transactionManager = this.transactionManager;
        const shareStateManager = this.shareStateManager;
        const shareFetchManager = this.shareFetchManager;
        const controller = this.controller;
        const groupCoordinator = this.groupCoordinator;
        const gssapiServerProvider = this.gssapiServerProvider;
        this.gssapiServerProvider = undefined;
        this.controller = undefined;
        this.groupCoordinator = undefined;
        this.shareStateManager = undefined;
        this.shareFetchManager = undefined;
        this.producerIdManager = undefined;
        this.transactionManager = undefined;
        this.logManager = undefined;
        await closeResourcesInOrder([
          () => this.aclAuthorizer?.close?.(),
          () => gssapiServerProvider?.close(),
          () => groupCoordinator?.close(),
          () => shareFetchManager?.close(),
          () => shareStateManager?.close(),
          () => transactionManager?.close(),
          () => producerIdManager?.close(),
          () => controller?.close(),
          () => logManager?.close(),
          () => {
            this.started = false;
            this.closing = false;
            this.closeTask = undefined;
          },
        ]);
      },
    ]);
  }

  private accept(socket: Socket, listener: 'broker' | 'controller', listenerName: string): void {
    this.connectionManager.accept(socket, listener, listenerName);
  }

  private acceptWithQuota(socket: Socket, listener: 'broker' | 'controller', listenerName: string): Promise<void> {
    return this.connectionManager.acceptWithQuota(socket, listener, listenerName);
  }

  private get requestTasks(): Set<Promise<void>> {
    return this.connectionManager.requestTasks;
  }

  private get brokerSockets(): Set<Socket> {
    return this.connectionManager.brokerSockets;
  }

  private writeResponse(socket: Socket, frame: Uint8Array): Promise<void> {
    return this.connectionManager.writeResponse(socket, frame);
  }

  private tlsClientPrincipalConfiguration(listener: KafkaBrokerListener, listenerName: string) {
    const isController = listener === 'controller';
    const controllerListenerOptions = this.controllerListenerSettings.find(({ name }) => name === listenerName);
    const brokerListener = this.brokerListeners.find(({ name }) => name === listenerName);
    return {
      tlsOptions: isController
        ? controllerListenerOptions?.tls ?? this.options.controllerTls ?? this.options.tls
        : brokerListener?.tls,
      mapper: isController
        ? controllerListenerOptions?.tlsClientPrincipalMapper ?? this.options.controllerTlsClientPrincipalMapper
        : brokerListener?.tlsClientPrincipalMapper ?? this.options.tlsClientPrincipalMapper,
    };
  }

  private async applyTlsClientPrincipal(
    socket: Socket,
    saslSession: KafkaSaslSession,
    listener: KafkaBrokerListener,
    listenerName: string,
  ): Promise<boolean> {
    const { tlsOptions, mapper } = this.tlsClientPrincipalConfiguration(listener, listenerName);
    if (mapper === undefined && tlsOptions?.requestCert !== true) {
      return true;
    }
    const optionalCertificate = mapper === undefined && tlsOptions?.rejectUnauthorized === false;
    if (!(socket instanceof TLSSocket)) {
      return false;
    }
    if (!socket.authorized) {
      return optionalCertificate;
    }
    const certificate = socket.getPeerCertificate();
    if (Object.keys(certificate).length === 0) {
      return optionalCertificate;
    }
    const commonName = certificate.subject?.CN;
    let principal: string | null | undefined;
    if (mapper === undefined) {
      if (typeof commonName === 'string' && commonName.length > 0) {
        principal = `User:${commonName}`;
      }
    } else {
      principal = await mapper(certificate, socket.remoteAddress ?? '');
    }
    if (optionalCertificate && principal === undefined) {
      return true;
    }
    if (typeof principal !== 'string' || principal.length === 0) {
      return false;
    }
    saslSession.principal = principal;
    saslSession.tlsAuthenticated = true;
    return true;
  }





































































  private serializeDelegationTokenMutation<Response>(operation: () => Promise<Response>): Promise<Response> {
    return this.securityApiHandler.serializeDelegationTokenMutation(operation);
  }

  private forwardBrokerRequest(
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    return this.apiDispatcher.forwardBrokerRequest(apiKey, apiVersion, body, broker);
  }




















































































































































}

function resolveKafkaBrokerAuthorizer(
  options: Pick<KafkaBrokerServerOptions, 'authorizer' | 'aclAuthorizer'>,
): KafkaAuthorizer | undefined {
  const configuredAuthorizer: unknown = options.authorizer;
  if (configuredAuthorizer !== undefined &&
    (typeof configuredAuthorizer !== 'object' || configuredAuthorizer === null)) {
    throw new KafkaProtocolError('A Kafka authorizer must be an object');
  }
  if (configuredAuthorizer !== undefined && options.aclAuthorizer !== undefined) {
    throw new KafkaProtocolError('Configure either a custom Kafka authorizer or the built-in ACL authorizer');
  }
  const authorizer: KafkaAuthorizer | undefined = (configuredAuthorizer as KafkaAuthorizer | undefined) ??
    (options.aclAuthorizer === undefined ? undefined : new KafkaAclAuthorizer(options.aclAuthorizer));
  if (authorizer !== undefined && (typeof authorizer !== 'object' || authorizer === null ||
    typeof authorizer.authorize !== 'function' || typeof authorizer.authorizeByResourceType !== 'function' ||
    (authorizer.close !== undefined && typeof authorizer.close !== 'function'))) {
    throw new KafkaProtocolError(
      'A Kafka authorizer must provide authorize() and authorizeByResourceType() functions and an optional close() function',
    );
  }
  return authorizer;
}
