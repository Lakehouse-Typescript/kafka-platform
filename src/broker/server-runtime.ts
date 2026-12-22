import { brokerNotAvailable, coordinatorNotAvailable, invalidGroupId, invalidRequest, notController, requestTimedOut, transactionAbortable, unsupportedVersion } from '../protocol/error-codes.js';
import type { Server } from 'node:net';
import { debuglog } from 'node:util';






import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';

import { clusterResourceName } from './security-constants.js';
import type { KafkaAlterPartitionBrokerState } from '../raft/alter-partition-protocol.js';









import type { KafkaAuthorizer } from './acl-authorizer.js';
import { currentKafkaAuthorizerRequestContext } from './authorizer-request-context.js';


import { offsetForLeaderEpochApiResponse } from './record-offset-api-handler.js';




import { fetchApiResponse, type KafkaFetchApiHandlerContext } from './fetch-api-handler.js';
import { listOffsetsApiResponse } from './list-offsets-api-handler.js';

import { alterShareGroupOffsetsApiResponse, deleteShareGroupOffsetsApiResponse, describeShareGroupOffsetsApiResponse, latestShareGroupPartitionOffsets as getLatestShareGroupPartitionOffsets, type KafkaShareGroupPartitionOffsetRequest } from './share-group-offsets-api-handler.js';
import { listOffsetsLatestTimestamp } from '../protocol/list-offsets.js';



import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import { emitKafkaLog } from '../observability.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import type { KafkaSASLOptions } from '../client/sasl.js';

import type { KafkaProducerIdManager } from '../storage/producer-id-manager.js';
import type { KafkaTransactionManager, KafkaTransactionMarkerDispatch } from '../storage/transaction-manager.js';
import { transactionStatePartition } from '../protocol/transaction-state.js';
import type { KafkaShareStateManager } from './share-state-manager.js';
import type { KafkaShareFetchManager } from './share-fetch-manager.js';




import { KafkaShareStateClient } from './share-state-client.js';
import type { KafkaTransactionMarkerManager } from './transaction-marker-manager.js';

import type { KafkaRequestQuotaContext } from './connection-manager.js';

import type { KafkaBrokerHeartbeatResponse } from '../protocol/broker-lifecycle.js';





import type { KafkaDescribeShareGroupOffsetsRequestGroup } from '../protocol/share-offsets.js';

const producerIdDebug = debuglog('kafka:producer-id');












import type { KafkaRaftController } from '../raft/controller.js';
import { KafkaRaftPeerClient } from '../raft/peer-client.js';
import type { KafkaGroupCoordinator } from './group-coordinator.js';

import type { KafkaReplicaProgressTracker } from './replica-progress-tracker.js';
import { getBrokerLifecycleEndpoints, type KafkaBrokerLifecycleManager } from './broker-lifecycle-manager.js';
import { KafkaCoordinatorTopicInitializer, type KafkaCoordinatorTopicKind } from './coordinator-topic-initializer.js';











import { addPartitionsToTxnApiKey, addPartitionsToTxnApiMaxVersion, decodeAddPartitionsToTxnResponse, encodeAddPartitionsToTxnRequest, type KafkaWriteTxnMarkersMarker, type KafkaWriteTxnMarkersResultTopic } from '../protocol/transaction.js';








import type {
  KafkaBrokerListenerSettings,
  KafkaBrokerServerAddress,
  KafkaBrokerServerOptions,
} from './server.js';
import { brokerRequestDebug, defaultEncodedResponseBytes, fetchResponseHeadroomBytes, ZERO_TOPIC_ID } from './server-api-constants.js';

export interface KafkaBrokerServerRuntime {
  requestCoordinatorTopic(kind: KafkaCoordinatorTopicKind): void;
  waitForHighWatermark(logManager: KafkaLogManager, partitionLog: KafkaPartitionLog, offset: bigint, timeoutMs: number, signal: AbortSignal): Promise<boolean>;
  logStartOffsetLowWatermark(topic: string, partition: number, metadata: KafkaTopicPartitionMetadata, partitionLog: KafkaPartitionLog, logManager: KafkaLogManager): bigint;
  replicaPartitionKey(topic: string, partition: number, logManager: KafkaLogManager): string;
  waitForLogStartOffset(topic: string, partition: number, offset: bigint, metadata: KafkaTopicPartitionMetadata, partitionLog: KafkaPartitionLog, logManager: KafkaLogManager, deadline: number, signal: AbortSignal): Promise<boolean>;
  startReplicaIsrRefresh(logManager: KafkaLogManager): void;
  stopReplicaIsrRefresh(): Promise<void>;
  refreshAllInSyncReplicas(logManager: KafkaLogManager): Promise<void>;
  startDelegationTokenExpirySweep(logManager: KafkaLogManager, controller: KafkaRaftController): void;
  sweepExpiredDelegationTokens(logManager: KafkaLogManager, controller: KafkaRaftController): Promise<void>;
  stopDelegationTokenExpirySweep(): Promise<void>;
  recordFollowerFetch(topic: string, partition: number, replicaId: number, replicaEpoch: bigint, fetchOffset: bigint, logStartOffset: bigint, metadata: KafkaTopicPartitionMetadata, partitionLog: KafkaPartitionLog, logManager: KafkaLogManager): Promise<void>;
  refreshInSyncReplicas(topic: string, partition: number, metadata: KafkaTopicPartitionMetadata, partitionLog: KafkaPartitionLog, logManager: KafkaLogManager): Promise<void>;
  brokerLifecycleEndpoints(controller: KafkaRaftController, logManager: KafkaLogManager): readonly { readonly name: string; readonly host: string; readonly port: number }[];
  registerBrokerWithController(logManager: KafkaLogManager, controller: KafkaRaftController): Promise<{ readonly brokerEpoch: bigint }>;
  sendBrokerHeartbeat(logManager: KafkaLogManager, controller: KafkaRaftController, wantFence?: boolean, wantShutDown?: boolean): Promise<KafkaBrokerHeartbeatResponse | undefined>;
  waitForBrokerUnfenced(logManager: KafkaLogManager, controller: KafkaRaftController): Promise<void>;
  startBrokerHeartbeats(logManager: KafkaLogManager, controller: KafkaRaftController): void;
  runBrokerHeartbeats(logManager: KafkaLogManager, controller: KafkaRaftController): Promise<void>;
  stopBrokerLifecycle(controlledShutdownEnable: boolean, beginControlledShutdown?: () => void): Promise<void>;
  stopBrokerHeartbeats(): Promise<void>;
  setBrokerFenced(fenced: boolean): void;
  allocateProducerIdRange(): Promise<{ readonly producerIdStart: bigint; readonly producerIdLen: number }>;
  submitInSyncReplicaChange(topic: string, topicId: string, partition: number, metadata: KafkaTopicPartitionMetadata, newIsr: readonly number[], newIsrWithEpochs: readonly KafkaAlterPartitionBrokerState[], logManager: KafkaLogManager): Promise<void>;
  fetchResponse(body: Uint8Array, signal: AbortSignal, apiVersion: number, principal: string, clientHost: string, clientId: string | null, quotaContext: KafkaRequestQuotaContext, listenerName?: string): Promise<Uint8Array | null>;
  fetchResponseDataBytesLimit(): number;
  fetchResponseReservationBytes(): number;
  offsetForLeaderEpochResponse(apiVersion: number, body: Uint8Array, principal: string, clientHost: string): Uint8Array;
  alterShareGroupOffsetsResponse(apiVersion: number, body: Uint8Array, principal: string, clientHost: string, listenerName?: string): Promise<Uint8Array>;
  deleteShareGroupOffsetsResponse(apiVersion: number, body: Uint8Array, principal: string, clientHost: string, listenerName?: string): Promise<Uint8Array>;
  describeShareGroupOffsetsResponse(apiVersion: number, groups: readonly KafkaDescribeShareGroupOffsetsRequestGroup[], principal: string, clientHost: string, listenerName?: string): Promise<Uint8Array>;
  latestShareGroupPartitionOffsets(requests: readonly KafkaShareGroupPartitionOffsetRequest[], listenerName?: string, timestamp?: bigint): Promise<Map<string, { readonly errorCode: number; readonly offset: bigint }>>;
  listOffsetsResponse(apiVersion: number, body: Uint8Array, principal: string, clientHost: string): Promise<Uint8Array>;
  brokerAddresses(listenerName?: string): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  findGroupCoordinator(groupId: string, listenerName?: string): { readonly errorCode: number; readonly broker: KafkaBrokerServerAddress & { readonly nodeId: number } };
  ensureTransactionPartition(transactionalId: string, producerId: bigint, producerEpoch: number, topic: string, partition: number, verifyOnly?: boolean): Promise<number>;
  findTransactionCoordinator(transactionalId: string, listenerName?: string): { readonly errorCode: number; readonly broker: KafkaBrokerServerAddress & { readonly nodeId: number } };
  brokerMetadata(listenerName?: string): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  isAuthorized(principal: string, clientHost: string, resourceType: number, resourceName: string, operation: number): boolean;
  isAuthorizedByResourceType(principal: string, clientHost: string, resourceType: number, operation: number): boolean;
  writeTransactionMarkers(logManager: KafkaLogManager, request: KafkaTransactionMarkerDispatch): Promise<void>;
  appendTransactionMarkerPartitions(logManager: KafkaLogManager, marker: KafkaWriteTxnMarkersMarker, signal: AbortSignal): Promise<readonly KafkaWriteTxnMarkersResultTopic[]>;
  assertTransactionMarkerResults(marker: KafkaWriteTxnMarkersMarker, results: readonly KafkaWriteTxnMarkersResultTopic[]): void;
  sendTransactionMarkersToBroker(broker: KafkaBrokerServerAddress & { readonly nodeId: number }, marker: KafkaWriteTxnMarkersMarker): Promise<void>;
  requireLogManager(): KafkaLogManager;
  requireProducerIdManager(): KafkaProducerIdManager;
  requireTransactionManager(): KafkaTransactionManager;
  requireShareStateManager(): KafkaShareStateManager;
  requireShareFetchManager(): KafkaShareFetchManager;
  createShareStateClient(): KafkaShareStateClient;
  requireController(): KafkaRaftController;
  requireGroupCoordinator(): KafkaGroupCoordinator;
}

export interface BrokerServerRuntimeHost {
  readonly aclAuthorizer: KafkaAuthorizer | undefined;
  brokerEpochValue: bigint | undefined;
  readonly brokerLifecycle: KafkaBrokerLifecycleManager;
  readonly brokerTls: KafkaTLSOptions | undefined;
  readonly brokerListeners: readonly KafkaBrokerListenerSettings[];
  readonly brokers: readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  closing: boolean;
  controller: KafkaRaftController | undefined;
  readonly controllerTls: KafkaTLSOptions | undefined;
  readonly controllerSasl: KafkaSASLOptions | undefined;
  readonly defaultReplicationFactor: number;
  readonly offsetsTopicPartitions: number;
  readonly offsetsTopicReplicationFactor: number;
  readonly transactionStateTopicPartitions: number;
  readonly delegationTokenExpiryCheckIntervalMs: number;
  delegationTokenExpiryTask: Promise<void> | undefined;
  delegationTokenExpiryTimer: ReturnType<typeof setInterval> | undefined;
  readonly delegationTokenSecretKey: string | undefined;
  readonly fetchApiContext: KafkaFetchApiHandlerContext;
  forwardBrokerRequest(apiKey: number, apiVersion: number, body: Uint8Array, broker: KafkaBrokerServerAddress & { readonly nodeId: number }): Promise<Uint8Array>;
  groupCoordinator: KafkaGroupCoordinator | undefined;
  logManager: KafkaLogManager | undefined;
  readonly maxResponseBytes: number;
  readonly nodeId: number;
  readonly options: KafkaBrokerServerOptions;
  readonly port: number;
  readonly interBrokerListenerName: string;
  brokerServerForListener(name: string): Server | undefined;
  producerIdManager: KafkaProducerIdManager | undefined;
  readonly replicaProgressTracker: KafkaReplicaProgressTracker;
  serializeDelegationTokenMutation<Response>(operation: () => Promise<Response>): Promise<Response>;
  server: Server | undefined;
  shareFetchManager: KafkaShareFetchManager | undefined;
  shareStateManager: KafkaShareStateManager | undefined;
  transactionManager: KafkaTransactionManager | undefined;
  readonly transactionMarkerManager: KafkaTransactionMarkerManager;
}

class BrokerServerRuntime implements KafkaBrokerServerRuntime {
  private readonly host: BrokerServerRuntimeHost;
  private readonly coordinatorTopics = new KafkaCoordinatorTopicInitializer(() => ({
    logManager: this.host.logManager,
    controller: this.host.controller,
    tls: this.host.controllerTls,
    sasl: this.host.controllerSasl,
    closing: this.host.closing,
    offsetsPartitions: this.host.offsetsTopicPartitions,
    offsetsReplicationFactor: this.host.offsetsTopicReplicationFactor,
    transactionPartitions: this.host.transactionStateTopicPartitions,
    defaultReplicationFactor: this.host.defaultReplicationFactor,
  }));

  constructor(host: BrokerServerRuntimeHost) {
    this.host = host;
  }

  requestCoordinatorTopic(kind: KafkaCoordinatorTopicKind): void {
    void this.coordinatorTopics.request(kind);
  }

async waitForHighWatermark(
    logManager: KafkaLogManager,
    partitionLog: KafkaPartitionLog,
    offset: bigint,
    timeoutMs: number,
    signal: AbortSignal,
  ): Promise<boolean> {
    return logManager.waitForHighWatermark(partitionLog, offset, timeoutMs, signal);
  }

logStartOffsetLowWatermark(
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): bigint {
    return this.host.replicaProgressTracker.logStartOffsetLowWatermark(topic, partition, metadata, partitionLog, logManager);
  }

replicaPartitionKey(topic: string, partition: number, logManager: KafkaLogManager): string {
    return this.host.replicaProgressTracker.partitionKey(topic, partition, logManager);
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
    return this.host.replicaProgressTracker.waitForLogStartOffset(
      topic, partition, offset, metadata, partitionLog, logManager, deadline, signal,
    );
  }

startReplicaIsrRefresh(logManager: KafkaLogManager): void {
    this.host.replicaProgressTracker.start(logManager);
  }

async stopReplicaIsrRefresh(): Promise<void> {
    await this.host.replicaProgressTracker.stop();
  }

async refreshAllInSyncReplicas(logManager: KafkaLogManager): Promise<void> {
    await this.host.replicaProgressTracker.refreshAllInSyncReplicas(logManager);
  }

startDelegationTokenExpirySweep(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
  ): void {
    if (this.host.delegationTokenSecretKey === undefined || this.host.closing || this.host.delegationTokenExpiryTimer) {
      return;
    }
    const sweep = (): void => {
      if (this.host.closing || !controller.isLeader || this.host.delegationTokenExpiryTask) {
        return;
      }
      const task = this.sweepExpiredDelegationTokens(logManager, controller).catch((cause: unknown) => {
        emitKafkaLog(this.host.options.onLog, {
          level: 'warn',
          component: 'broker',
          message: 'Kafka delegation token expiry sweep failed; it will retry at the next interval',
          cause,
        });
      }).finally(() => {
        if (this.host.delegationTokenExpiryTask === task) {
          this.host.delegationTokenExpiryTask = undefined;
        }
      });
      this.host.delegationTokenExpiryTask = task;
    };
    sweep();
    this.host.delegationTokenExpiryTimer = setInterval(sweep, this.host.delegationTokenExpiryCheckIntervalMs);
    this.host.delegationTokenExpiryTimer.unref();
  }

async sweepExpiredDelegationTokens(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
  ): Promise<void> {
    while (!this.host.closing && controller.isLeader) {
      const batch = await this.host.serializeDelegationTokenMutation(async () => {
        if (this.host.closing || !controller.isLeader) {
          return { status: 'updated' as const, count: 0 };
        }
        const now = BigInt(Date.now());
        const expiredTokens = logManager.getDelegationTokens()
          .filter((token) => token.maxTimestamp < now || token.expirationTimestamp < now)
          .slice(0, 1_000);
        if (expiredTokens.length === 0) {
          return { status: 'updated' as const, count: 0 };
        }
        const status = await logManager.alterDelegationTokenRecords(expiredTokens.map(({ tokenId }) => ({
          type: 'remove-delegation-token' as const,
          tokenId,
        })));
        return { status, count: expiredTokens.length };
      });
      if (batch.status === 'timeout') {
        throw new KafkaProtocolError('Timed out committing expired delegation token records');
      }
      if (batch.count === 0) {
        return;
      }
    }
  }

async stopDelegationTokenExpirySweep(): Promise<void> {
    if (this.host.delegationTokenExpiryTimer) {
      clearInterval(this.host.delegationTokenExpiryTimer);
      this.host.delegationTokenExpiryTimer = undefined;
    }
    await this.host.delegationTokenExpiryTask;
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
    await this.host.replicaProgressTracker.recordFollowerFetch(
      topic, partition, replicaId, replicaEpoch, fetchOffset, logStartOffset, metadata, partitionLog, logManager,
    );
  }

async refreshInSyncReplicas(
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): Promise<void> {
    await this.host.replicaProgressTracker.refreshInSyncReplicas(topic, partition, metadata, partitionLog, logManager);
  }

brokerLifecycleEndpoints(
    controller: KafkaRaftController,
    logManager: KafkaLogManager,
  ): readonly { readonly name: string; readonly host: string; readonly port: number }[] {
    return getBrokerLifecycleEndpoints(controller, logManager);
  }

registerBrokerWithController(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
  ): Promise<{ readonly brokerEpoch: bigint }> {
    return this.host.brokerLifecycle.registerBrokerWithController(logManager, controller);
  }

sendBrokerHeartbeat(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
    wantFence?: boolean,
    wantShutDown?: boolean,
  ): Promise<KafkaBrokerHeartbeatResponse | undefined> {
    return this.host.brokerLifecycle.sendBrokerHeartbeat(logManager, controller, wantFence, wantShutDown);
  }

waitForBrokerUnfenced(logManager: KafkaLogManager, controller: KafkaRaftController): Promise<void> {
    return this.host.brokerLifecycle.waitForBrokerUnfenced(logManager, controller);
  }

startBrokerHeartbeats(logManager: KafkaLogManager, controller: KafkaRaftController): void {
    this.host.brokerLifecycle.startBrokerHeartbeats(logManager, controller);
  }

runBrokerHeartbeats(logManager: KafkaLogManager, controller: KafkaRaftController): Promise<void> {
    return this.host.brokerLifecycle.runBrokerHeartbeats(logManager, controller);
  }

stopBrokerLifecycle(controlledShutdownEnable: boolean, beginControlledShutdown?: () => void): Promise<void> {
    return this.host.brokerLifecycle.stopBrokerLifecycle(
      this.host.logManager, this.host.controller, controlledShutdownEnable, beginControlledShutdown,
    );
  }

stopBrokerHeartbeats(): Promise<void> {
    return this.host.brokerLifecycle.stopBrokerHeartbeats();
  }

setBrokerFenced(fenced: boolean): void {
    this.host.brokerLifecycle.setBrokerFenced(fenced);
  }

async allocateProducerIdRange(): Promise<{ readonly producerIdStart: bigint; readonly producerIdLen: number }> {
    const controller = this.requireController();
    const brokerEpoch = this.host.brokerEpochValue;
    if (brokerEpoch === undefined) {
      throw new KafkaProtocolError('Kafka controller or registered broker epoch is not available');
    }
    const endpoints = getBrokerLifecycleEndpoints(controller, this.requireLogManager());
    if (endpoints.length === 0) {
      throw new KafkaProtocolError('Kafka controller endpoint is not available');
    }
    let lastError: Error | undefined;
    for (const endpoint of endpoints) {
      producerIdDebug(
        'Requesting a producer ID range from controller %s:%d for broker %d epoch %s',
        endpoint.host,
        endpoint.port,
        this.host.nodeId,
        brokerEpoch,
      );
      try {
        const response = await new KafkaRaftPeerClient({
          endpoint,
          requestTimeoutMs: 35_000,
          ...(this.host.controllerTls === undefined ? {} : { tls: this.host.controllerTls }),
          ...(this.host.controllerSasl === undefined ? {} : { sasl: this.host.controllerSasl }),
        }).allocateProducerIds(this.host.nodeId, brokerEpoch);
        if (response.errorCode === 0) {
          producerIdDebug(
            'Controller allocated producer ID range %s..%s for broker %d',
            response.producerIdStart,
            response.producerIdStart + BigInt(response.producerIdLen) - 1n,
            this.host.nodeId,
          );
          return { producerIdStart: response.producerIdStart, producerIdLen: response.producerIdLen };
        }
        const error = new KafkaBrokerError(
          response.errorCode,
          `Kafka controller could not allocate producer IDs for broker ${this.host.nodeId}`,
        );
        if (response.errorCode !== notController && response.errorCode !== brokerNotAvailable &&
          response.errorCode !== requestTimedOut) {
          throw error;
        }
        lastError = error;
      } catch (cause) {
        if (!(cause instanceof KafkaTransportError)) {
          throw cause;
        }
        lastError = cause;
      }
    }
    throw lastError ?? new KafkaProtocolError('Kafka controller endpoint is not available');
  }

async submitInSyncReplicaChange(
    topic: string,
    topicId: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    newIsr: readonly number[],
    newIsrWithEpochs: readonly KafkaAlterPartitionBrokerState[],
    logManager: KafkaLogManager,
  ): Promise<void> {
    const controller = this.requireController();
    const identity = logManager.storageIdentity;
    const leader = identity.controllerVoters.find((voter) => voter.nodeId === controller.leaderId);
    const endpoint = leader?.endpoints.find(({ name }) => name === identity.controllerEndpoint.name);
    if (!endpoint) {
      return;
    }
    const currentRecord = logManager.getPartitionRecord(topicId, partition);
    if (!currentRecord) {
      return;
    }
    const response = await new KafkaRaftPeerClient({
      endpoint,
      requestTimeoutMs: 5_000,
      ...(this.host.controllerTls === undefined ? {} : { tls: this.host.controllerTls }),
      ...(this.host.controllerSasl === undefined ? {} : { sasl: this.host.controllerSasl }),
    }).alterPartition({
      brokerId: this.host.nodeId,
      brokerEpoch: this.host.brokerEpochValue ?? -1n,
      topics: [{
        topicId,
        partitions: [{
          partitionIndex: partition,
          leaderEpoch: metadata.leaderEpoch,
          newIsr,
          newIsrWithEpochs,
          leaderRecoveryState: 0,
          partitionEpoch: currentRecord.partitionEpoch,
        }],
      }],
    });
    const result = response.topics.find((topic) => topic.topicId === topicId)?.partitions
      .find((current) => current.partitionIndex === partition);
    if (response.errorCode !== 0 || result?.errorCode !== 0) {
      return;
    }
    const deadline = Date.now() + 5_000;
    while (Date.now() < deadline) {
      const current = logManager.getTopicPartitionMetadataForPartition(topic, partition);
      if (current && current.isr.length === result.isr.length &&
        current.isr.every((replicaId, index) => replicaId === result.isr[index]) &&
        current.leaderEpoch === result.leaderEpoch) {
        return;
      }
      const generation = logManager.dataGeneration;
      await logManager.waitForDataAfter(generation, Math.max(0, deadline - Date.now()));
    }
  }

fetchResponse(
    body: Uint8Array,
    signal: AbortSignal,
    apiVersion: number,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
    listenerName = this.host.interBrokerListenerName,
  ): Promise<Uint8Array | null> {
    return fetchApiResponse(
      {
        ...this.host.fetchApiContext,
        brokerMetadata: () => this.brokerMetadata(listenerName),
      },
      body,
      signal,
      apiVersion,
      principal,
      clientHost,
      clientId,
      quotaContext,
    );
  }

fetchResponseDataBytesLimit(): number {
    return Math.max(0, Math.min(this.host.maxResponseBytes, defaultEncodedResponseBytes) - fetchResponseHeadroomBytes);
  }

fetchResponseReservationBytes(): number {
    return Math.min(this.host.maxResponseBytes, defaultEncodedResponseBytes) * 2;
  }

offsetForLeaderEpochResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Uint8Array {
    return offsetForLeaderEpochApiResponse({
      nodeId: this.host.nodeId,
      clusterResourceName,
      isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
        this.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      requireLogManager: () => this.requireLogManager(),
    }, apiVersion, body, principal, clientHost);
  }

async alterShareGroupOffsetsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    _listenerName?: string,
  ): Promise<Uint8Array> {
    return alterShareGroupOffsetsApiResponse({
      zeroTopicId: ZERO_TOPIC_ID,
      requireLogManager: () => this.requireLogManager(),
      isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
        this.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      alterShareGroupOffsets: (request) => this.requireGroupCoordinator().alterShareGroupOffsets(request),
      deleteShareGroupOffsets: (request) => this.requireGroupCoordinator().deleteShareGroupOffsets(request),
    }, apiVersion, body, principal, clientHost);
  }

async deleteShareGroupOffsetsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    _listenerName?: string,
  ): Promise<Uint8Array> {
    return deleteShareGroupOffsetsApiResponse({
      zeroTopicId: ZERO_TOPIC_ID,
      requireLogManager: () => this.requireLogManager(),
      isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
        this.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      alterShareGroupOffsets: (request) => this.requireGroupCoordinator().alterShareGroupOffsets(request),
      deleteShareGroupOffsets: (request) => this.requireGroupCoordinator().deleteShareGroupOffsets(request),
    }, apiVersion, body, principal, clientHost);
  }

describeShareGroupOffsetsResponse(
    apiVersion: number,
    groups: readonly KafkaDescribeShareGroupOffsetsRequestGroup[],
    principal: string,
    clientHost: string,
    listenerName = this.host.interBrokerListenerName,
  ): Promise<Uint8Array> {
    const logManager = this.requireLogManager();
    const coordinator = this.requireGroupCoordinator();
    return describeShareGroupOffsetsApiResponse({
      zeroTopicId: ZERO_TOPIC_ID,
      logManager,
      isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
        this.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      shareGroupInitializedPartitions: (groupId) => coordinator.shareGroupInitializedPartitions(groupId),
      readStateSummary: (groupId, topics) => this.createShareStateClient().readStateSummary(groupId, topics),
      latestShareGroupPartitionOffsets: (requests, selectedListenerName) =>
        this.latestShareGroupPartitionOffsets(requests, selectedListenerName),
    }, apiVersion, groups, principal, clientHost, listenerName);
  }

async latestShareGroupPartitionOffsets(
    requests: readonly KafkaShareGroupPartitionOffsetRequest[],
    listenerName = this.host.interBrokerListenerName,
    timestamp = listOffsetsLatestTimestamp,
  ): Promise<Map<string, { readonly errorCode: number; readonly offset: bigint }>> {
    return getLatestShareGroupPartitionOffsets({
      zeroTopicId: ZERO_TOPIC_ID,
      nodeId: this.host.nodeId,
      logManager: this.requireLogManager(),
      brokerAddresses: () => this.brokerAddresses(listenerName),
      forwardBrokerRequest: (apiKey, apiVersion, body, broker) =>
        this.host.forwardBrokerRequest(apiKey, apiVersion, body, broker),
    }, requests, timestamp);
  }

listOffsetsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    return listOffsetsApiResponse(
      {
        nodeId: this.host.nodeId,
        logManager: this.requireLogManager(),
        isAuthorized: (requestPrincipal, requestClientHost, resourceType, resourceName, operation) =>
          this.isAuthorized(requestPrincipal, requestClientHost, resourceType, resourceName, operation),
      },
      apiVersion,
      body,
      principal,
      clientHost,
    );
  }

brokerAddresses(
    listenerName = this.host.interBrokerListenerName,
  ): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[] {
    const normalizedListenerName = listenerName.trim().toUpperCase();
    const localListener = this.host.brokerListeners.find(({ name }) => name === normalizedListenerName);
    if (!localListener) {
      throw new KafkaProtocolError(`Kafka broker listener ${normalizedListenerName} is not configured`);
    }
    return this.host.brokers.flatMap((broker) => {
      if (broker.nodeId === this.host.nodeId) {
        const address = this.host.brokerServerForListener(localListener.name)?.address();
        const localPort = address && typeof address !== 'string' ? address.port : localListener.bindPort;
        return [{
          nodeId: broker.nodeId,
          host: localListener.advertisedHost,
          port: localListener.advertisedPort ?? localPort,
          ...(broker.rack === undefined ? {} : { rack: broker.rack }),
        }];
      }
      const registration = this.host.logManager?.getBrokerRegistration(broker.nodeId);
      const rack = broker.rack ?? registration?.rack;
      const registeredEndpoint = registration?.endpoints.find(({ name }) =>
        name.toUpperCase() === normalizedListenerName);
      const configuredEndpoint = broker.listeners?.find(({ name }) =>
        name.toUpperCase() === normalizedListenerName);
      const endpoint = registeredEndpoint ?? configuredEndpoint;
      if (endpoint) {
        return [{
          nodeId: broker.nodeId,
          host: endpoint.host,
          port: endpoint.port,
          ...(rack === undefined ? {} : { rack }),
        }];
      }
      if (normalizedListenerName === this.host.interBrokerListenerName) {
        return [{
          nodeId: broker.nodeId,
          host: broker.host,
          port: broker.port,
          ...(rack === undefined ? {} : { rack }),
        }];
      }
      return [];
    });
  }

findGroupCoordinator(
    groupId: string,
    listenerName = this.host.interBrokerListenerName,
  ): { readonly errorCode: number; readonly broker: KafkaBrokerServerAddress & { readonly nodeId: number } } {
    const brokers = this.brokerAddresses(listenerName);
    const fallbackBroker = brokers.find(({ nodeId }) => nodeId === this.host.nodeId) ?? brokers[0];
    if (!fallbackBroker) {
      throw new KafkaProtocolError('Kafka group coordinator has no configured broker address');
    }
    if (groupId.length === 0) {
      return { errorCode: invalidGroupId, broker: fallbackBroker };
    }
    const groupCoordinator = this.requireGroupCoordinator();
    const partitionIndex = groupCoordinator.partitionForGroup(groupId);
    const partition = this.requireLogManager()
      .getTopicPartitionMetadata('__consumer_offsets')[partitionIndex];
    if (!partition || partition.leaderId < 0) {
      return { errorCode: coordinatorNotAvailable, broker: fallbackBroker };
    }
    const broker = brokers.find(({ nodeId }) => nodeId === partition.leaderId);
    if (!broker) {
      return { errorCode: coordinatorNotAvailable, broker: fallbackBroker };
    }
    return { errorCode: 0, broker };
  }

async ensureTransactionPartition(
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    topic: string,
    partition: number,
    verifyOnly = false,
  ): Promise<number> {
    const coordinator = this.findTransactionCoordinator(transactionalId);
    if (coordinator.errorCode !== 0) {
      return coordinator.errorCode;
    }
    if (coordinator.broker.nodeId === this.host.nodeId) {
      return this.ensureLocalTransactionPartition(
        transactionalId, producerId, producerEpoch, topic, partition, verifyOnly,
      );
    }
    return this.ensureRemoteTransactionPartition(
      coordinator.broker, transactionalId, producerId, producerEpoch, topic, partition, verifyOnly,
    );
  }

  private async ensureLocalTransactionPartition(
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    topic: string,
    partition: number,
    verifyOnly: boolean,
  ): Promise<number> {
    const transactionManager = this.requireTransactionManager();
    const partitions = [{ topic, partition }];
    if (!verifyOnly) {
      return transactionManager.addPartitions(transactionalId, producerId, producerEpoch, partitions);
    }
    const errors = await transactionManager.verifyPartitions(
      transactionalId,
      producerId,
      producerEpoch,
      partitions,
      transactionAbortable,
    );
    return errors[0] ?? coordinatorNotAvailable;
  }

  private async ensureRemoteTransactionPartition(
    coordinator: KafkaBrokerServerAddress & { readonly nodeId: number },
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    topic: string,
    partition: number,
    verifyOnly: boolean,
  ): Promise<number> {
    let legacyVerificationUnsupported = false;
    for (const apiVersion of [addPartitionsToTxnApiMaxVersion, 4, 3]) {
      if (apiVersion < 4 && verifyOnly) {
        return legacyVerificationUnsupported ? 0 : coordinatorNotAvailable;
      }
      const result = await this.sendAddPartitionsToTxnRequest(
        coordinator, apiVersion, transactionalId, producerId, producerEpoch, topic, partition, verifyOnly,
      );
      if (result.kind === 'result') {
        return result.errorCode;
      }
      if (apiVersion === 4) {
        legacyVerificationUnsupported = result.explicitlyUnsupported;
      }
    }
    return coordinatorNotAvailable;
  }

  private async sendAddPartitionsToTxnRequest(
    coordinator: KafkaBrokerServerAddress & { readonly nodeId: number },
    apiVersion: number,
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    topic: string,
    partition: number,
    verifyOnly: boolean,
  ): Promise<{ readonly kind: 'retry-version'; readonly explicitlyUnsupported: boolean } |
    { readonly kind: 'result'; readonly errorCode: number }> {
    try {
      const request = apiVersion >= 4
        ? {
          transactions: [{
            transactionalId,
            producerId,
            producerEpoch,
            verifyOnly,
            topics: [{ name: topic, partitions: [partition] }],
          }],
        }
        : {
          transactionalId,
          producerId,
          producerEpoch,
          topics: [{ name: topic, partitions: [partition] }],
        };
      const body = encodeAddPartitionsToTxnRequest(apiVersion, request);
      const responseBody = await this.host.forwardBrokerRequest(
        addPartitionsToTxnApiKey,
        apiVersion,
        body,
        coordinator,
      );
      const response = decodeAddPartitionsToTxnResponse(apiVersion, responseBody);
      if (apiVersion >= 4) {
        if (response.errorCode === unsupportedVersion) {
          return { kind: 'retry-version', explicitlyUnsupported: true };
        }
        const partitionResult = response.transactions
          .find((result) => result.transactionalId === transactionalId)?.topics
          .find((result) => result.name === topic)?.partitions
          .find((result) => result.partitionIndex === partition);
        return partitionResult
          ? { kind: 'result', errorCode: response.errorCode || partitionResult.errorCode }
          : { kind: 'retry-version', explicitlyUnsupported: false };
      }
      return {
        kind: 'result',
        errorCode: response.topics.find((result) => result.name === topic)?.partitions
          .find((result) => result.partitionIndex === partition)?.errorCode ?? coordinatorNotAvailable,
      };
    } catch (cause) {
      if (apiVersion >= 4 && cause instanceof KafkaBrokerError && cause.errorCode === unsupportedVersion) {
        return { kind: 'retry-version', explicitlyUnsupported: true };
      }
      if (apiVersion >= 4 && cause instanceof KafkaProtocolError) {
        return { kind: 'retry-version', explicitlyUnsupported: false };
      }
      if (cause instanceof KafkaBrokerError) {
        return { kind: 'result', errorCode: cause.errorCode };
      }
      brokerRequestDebug('transaction partition request failed: %O', cause);
      return { kind: 'result', errorCode: coordinatorNotAvailable };
    }
  }

findTransactionCoordinator(
    transactionalId: string,
    listenerName = this.host.interBrokerListenerName,
  ): { readonly errorCode: number; readonly broker: KafkaBrokerServerAddress & { readonly nodeId: number } } {
    const brokers = this.brokerAddresses(listenerName);
    const fallbackBroker = brokers.find(({ nodeId }) => nodeId === this.host.nodeId) ?? brokers[0];
    if (!fallbackBroker) {
      throw new KafkaProtocolError('Kafka transaction coordinator has no configured broker address');
    }
    if (transactionalId.length === 0) {
      return { errorCode: invalidRequest, broker: fallbackBroker };
    }
    const partitions = this.requireLogManager().getTopicPartitionMetadata('__transaction_state');
    if (partitions.length === 0) {
      return { errorCode: coordinatorNotAvailable, broker: fallbackBroker };
    }
    const partitionIndex = transactionStatePartition(transactionalId, partitions.length);
    const partition = partitions.find(({ partition }) => partition === partitionIndex);
    if (!partition || partition.leaderId < 0 || partition.leaderEpoch === undefined) {
      return { errorCode: coordinatorNotAvailable, broker: fallbackBroker };
    }
    const broker = brokers.find(({ nodeId }) => nodeId === partition.leaderId);
    if (!broker) {
      return { errorCode: coordinatorNotAvailable, broker: fallbackBroker };
    }
    return { errorCode: 0, broker };
  }

brokerMetadata(listenerName = this.host.interBrokerListenerName): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[] {
    return this.brokerAddresses(listenerName);
  }

isAuthorized(
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ): boolean {
    if (!this.host.aclAuthorizer) {
      return true;
    }
    const authorized: unknown = this.host.aclAuthorizer.authorize(
      this.requireLogManager().getAcls(),
      principal,
      clientHost,
      resourceType,
      resourceName,
      operation,
      currentKafkaAuthorizerRequestContext(),
    );
    if (typeof authorized !== 'boolean') {
      if (authorized instanceof Promise) {
        void authorized.catch(() => undefined);
      }
      throw new KafkaProtocolError('Kafka authorizer authorize() must return a boolean synchronously');
    }
    return authorized;
  }

isAuthorizedByResourceType(
    principal: string,
    clientHost: string,
    resourceType: number,
    operation: number,
  ): boolean {
    if (!this.host.aclAuthorizer) {
      return true;
    }
    const authorized: unknown = this.host.aclAuthorizer.authorizeByResourceType(
      this.requireLogManager().getAcls(),
      principal,
      clientHost,
      resourceType,
      operation,
      currentKafkaAuthorizerRequestContext(),
    );
    if (typeof authorized !== 'boolean') {
      if (authorized instanceof Promise) {
        void authorized.catch(() => undefined);
      }
      throw new KafkaProtocolError('Kafka authorizer authorizeByResourceType() must return a boolean synchronously');
    }
    return authorized;
  }

async writeTransactionMarkers(
    logManager: KafkaLogManager,
    request: KafkaTransactionMarkerDispatch,
  ): Promise<void> {
    return this.host.transactionMarkerManager.writeTransactionMarkers(logManager, request, {
      appendTransactionMarkerPartitions: (manager, marker) =>
        this.appendTransactionMarkerPartitions(manager, marker),
      sendTransactionMarkersToBroker: (broker, marker) => this.sendTransactionMarkersToBroker(broker, marker),
    });
  }

async appendTransactionMarkerPartitions(
    logManager: KafkaLogManager,
    marker: KafkaWriteTxnMarkersMarker,
    signal = AbortSignal.timeout(30_000),
  ): Promise<readonly KafkaWriteTxnMarkersResultTopic[]> {
    return this.host.transactionMarkerManager.appendTransactionMarkerPartitions(logManager, marker, signal);
  }

assertTransactionMarkerResults(
    marker: KafkaWriteTxnMarkersMarker,
    results: readonly KafkaWriteTxnMarkersResultTopic[],
  ): void {
    this.host.transactionMarkerManager.assertTransactionMarkerResults(marker, results);
  }

async sendTransactionMarkersToBroker(
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
    marker: KafkaWriteTxnMarkersMarker,
  ): Promise<void> {
    return this.host.transactionMarkerManager.sendTransactionMarkersToBroker(broker, marker);
  }

requireLogManager(): KafkaLogManager {
    if (!this.host.logManager) {
      throw new KafkaProtocolError('Kafka broker is not started');
    }
    return this.host.logManager;
  }

requireProducerIdManager(): KafkaProducerIdManager {
    if (!this.host.producerIdManager) {
      throw new KafkaProtocolError('Kafka producer ID manager is not available');
    }
    return this.host.producerIdManager;
  }

requireTransactionManager(): KafkaTransactionManager {
    if (!this.host.transactionManager) {
      throw new KafkaProtocolError('Kafka transaction manager is not available');
    }
    return this.host.transactionManager;
  }

requireShareStateManager(): KafkaShareStateManager {
    if (!this.host.shareStateManager) {
      throw new KafkaProtocolError('Kafka share state manager is not available');
    }
    return this.host.shareStateManager;
  }

requireShareFetchManager(): KafkaShareFetchManager {
    if (!this.host.shareFetchManager) {
      throw new KafkaProtocolError('Kafka share fetch manager is not available');
    }
    return this.host.shareFetchManager;
  }

createShareStateClient(): KafkaShareStateClient {
    const groupCoordinator = this.requireGroupCoordinator();
    return new KafkaShareStateClient(
      this.host.nodeId,
      this.requireShareStateManager(),
      () => this.brokerAddresses(),
      () => groupCoordinator.findCoordinator('').broker,
      this.host.brokerTls,
      this.host.options.interBrokerSasl,
    );
  }

requireController(): KafkaRaftController {
    if (!this.host.controller) {
      throw new KafkaProtocolError('Kafka controller is not started');
    }
    return this.host.controller;
  }

requireGroupCoordinator(): KafkaGroupCoordinator {
    if (!this.host.groupCoordinator) {
      throw new KafkaProtocolError('Kafka group coordinator is not started');
    }
    return this.host.groupCoordinator;
  }
}

export function createKafkaBrokerServerRuntime(host: BrokerServerRuntimeHost): KafkaBrokerServerRuntime {
  return new BrokerServerRuntime(host);
}
