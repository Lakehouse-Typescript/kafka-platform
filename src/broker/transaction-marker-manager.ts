import { KafkaConnection } from '../network/kafka-connection.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import { KafkaProduceError } from '../errors.js';
import {
  brokerNotAvailable,
  clusterAuthorizationFailed,
  coordinatorNotAvailable,
  kafkaStorageError,
  leaderNotAvailable,
  notLeaderOrFollower,
  requestTimedOut,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import { requestHeaderVersionForApi, responseHeaderVersionForApi } from '../protocol/frame.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import { authenticateKafkaConnection, type KafkaSASLOptions } from '../client/sasl.js';
import { brokerApiVersions } from './protocol.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaTransactionMarkerDispatch } from '../storage/transaction-manager.js';
import { transactionStatePartition } from '../protocol/transaction-state.js';
import {
  decodeWriteTxnMarkersResponse,
  encodeKafkaTransactionMarkerBatch,
  encodeWriteTxnMarkersRequest,
  writeTxnMarkersApiKey,
  writeTxnMarkersApiMaxVersion,
  type KafkaWriteTxnMarkersMarker,
  type KafkaWriteTxnMarkersResultTopic,
} from '../protocol/transaction.js';

export interface KafkaTransactionMarkerBrokerAddress {
  readonly host: string;
  readonly port: number;
  readonly nodeId: number;
}

export interface KafkaTransactionMarkerManagerOptions {
  readonly nodeId: number;
  readonly clusterResourceName: string;
  readonly maxBatchBytes: number;
  readonly brokerTls: KafkaTLSOptions | undefined;
  readonly interBrokerSasl: KafkaSASLOptions | undefined;
  readonly interBrokerPrincipal: string | undefined;
  readonly brokerAddresses: () => readonly KafkaTransactionMarkerBrokerAddress[];
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly waitForHighWatermark: (
    logManager: KafkaLogManager,
    partitionLog: KafkaPartitionLog,
    offset: bigint,
    timeoutMs: number,
    signal: AbortSignal,
  ) => Promise<boolean>;
}

export interface KafkaTransactionMarkerRouteCallbacks {
  readonly appendTransactionMarkerPartitions: (
    logManager: KafkaLogManager,
    marker: KafkaWriteTxnMarkersMarker,
  ) => Promise<readonly KafkaWriteTxnMarkersResultTopic[]>;
  readonly sendTransactionMarkersToBroker: (
    broker: KafkaTransactionMarkerBrokerAddress,
    marker: KafkaWriteTxnMarkersMarker,
  ) => Promise<void>;
}

export class KafkaTransactionMarkerManager {
  constructor(private readonly options: KafkaTransactionMarkerManagerOptions) {}

  async writeTransactionMarkers(
    logManager: KafkaLogManager,
    request: KafkaTransactionMarkerDispatch,
    routes: KafkaTransactionMarkerRouteCallbacks,
  ): Promise<void> {
    const transactionState = logManager.getTopic('__transaction_state');
    if (!transactionState || transactionState.length === 0) {
      throw new KafkaProduceError(coordinatorNotAvailable,
        'Kafka transaction state coordinator is not available');
    }
    const statePartition = transactionStatePartition(request.transactionalId, transactionState.length);
    const coordinator = logManager.getTopicPartitionMetadata('__transaction_state')[statePartition];
    if (!coordinator || coordinator.leaderId !== this.options.nodeId ||
      coordinator.leaderEpoch !== request.coordinatorEpoch) {
      throw new KafkaProduceError(coordinatorNotAvailable,
        'Kafka transaction coordinator leadership changed before marker delivery');
    }

    const partitionsByLeader = new Map<number, Map<string, Set<number>>>();
    for (const partition of request.partitions) {
      const metadata = logManager.getTopicPartitionMetadata(partition.topic)[partition.partition];
      if (!metadata) {
        if (logManager.getTopic(partition.topic) === undefined) {
          // A deleted topic no longer needs a transaction marker.
          continue;
        }
        throw new KafkaProduceError(unknownTopicOrPartition,
          `Kafka transaction partition ${partition.topic}-${partition.partition} does not exist`);
      }
      if (metadata.leaderId < 0) {
        throw new KafkaProduceError(leaderNotAvailable,
          `Kafka transaction partition ${partition.topic}-${partition.partition} has no leader`);
      }
      let topics = partitionsByLeader.get(metadata.leaderId);
      if (!topics) {
        topics = new Map();
        partitionsByLeader.set(metadata.leaderId, topics);
      }
      let partitions = topics.get(partition.topic);
      if (!partitions) {
        partitions = new Set();
        topics.set(partition.topic, partitions);
      }
      partitions.add(partition.partition);
    }

    const brokerById = new Map(this.options.brokerAddresses().map((broker) => [broker.nodeId, broker]));
    const routeResults = await Promise.allSettled([...partitionsByLeader].map(async ([leaderId, groupedTopics]) => {
      const marker: KafkaWriteTxnMarkersMarker = {
        producerId: request.producerId,
        producerEpoch: request.producerEpoch,
        committed: request.committed,
        coordinatorEpoch: request.coordinatorEpoch,
        transactionVersion: request.transactionVersion,
        topics: [...groupedTopics].map(([name, partitions]) => ({ name, partitions: [...partitions] })),
      };
      if (leaderId === this.options.nodeId) {
        const brokerPrincipal = this.options.interBrokerPrincipal ??
          (this.options.interBrokerSasl && 'username' in this.options.interBrokerSasl
            ? `User:${this.options.interBrokerSasl.username}`
            : 'User:ANONYMOUS');
        const clusterActionAuthorized = this.options.isAuthorized(
          brokerPrincipal,
          '127.0.0.1',
          kafkaAclResourceTypes.cluster,
          this.options.clusterResourceName,
          kafkaAclOperations.alter,
        ) || this.options.isAuthorized(
          brokerPrincipal,
          '127.0.0.1',
          kafkaAclResourceTypes.cluster,
          this.options.clusterResourceName,
          kafkaAclOperations.clusterAction,
        );
        if (!clusterActionAuthorized) {
          throw new KafkaProduceError(clusterAuthorizationFailed,
            'Kafka broker is not authorized to write transaction markers');
        }
        const results = await routes.appendTransactionMarkerPartitions(logManager, marker);
        this.assertTransactionMarkerResults(marker, results);
        return;
      }
      const broker = brokerById.get(leaderId);
      if (!broker) {
        throw new KafkaProduceError(brokerNotAvailable,
          `Kafka transaction partition leader ${leaderId} is not available`);
      }
      await routes.sendTransactionMarkersToBroker(broker, marker);
    }));
    const failedRoute = routeResults.find((result) => result.status === 'rejected');
    if (failedRoute?.status === 'rejected') {
      const cause = failedRoute.reason;
      if (cause instanceof KafkaProduceError) {
        throw cause;
      }
      throw new KafkaProduceError(coordinatorNotAvailable,
        'Kafka transaction markers could not be delivered', undefined, undefined);
    }
  }

  async appendTransactionMarkerPartitions(
    logManager: KafkaLogManager,
    marker: KafkaWriteTxnMarkersMarker,
    signal = AbortSignal.timeout(30_000),
  ): Promise<readonly KafkaWriteTxnMarkersResultTopic[]> {
    return Promise.all(marker.topics.map(async (topic) => ({
      name: topic.name,
      partitions: await Promise.all(topic.partitions.map(async (partitionIndex) => {
        const metadata = logManager.getTopicPartitionMetadata(topic.name)[partitionIndex];
        if (!metadata) {
          return { partitionIndex, errorCode: unknownTopicOrPartition };
        }
        if (metadata.leaderId < 0 || metadata.leaderEpoch === undefined) {
          return { partitionIndex, errorCode: leaderNotAvailable };
        }
        if (metadata.leaderId !== this.options.nodeId) {
          return { partitionIndex, errorCode: notLeaderOrFollower };
        }
        const log = logManager.getTopic(topic.name)?.[partitionIndex];
        if (!log) {
          return { partitionIndex, errorCode: unknownTopicOrPartition };
        }
        try {
          const recordSet = encodeKafkaTransactionMarkerBatch({
            producerId: marker.producerId,
            producerEpoch: marker.producerEpoch,
            committed: marker.committed,
            coordinatorEpoch: marker.coordinatorEpoch,
            partitionLeaderEpoch: metadata.leaderEpoch,
            maxBytes: this.options.maxBatchBytes,
          });
          const markerEndOffset = (await log.appendTransactionMarker(
            recordSet,
            marker.producerId,
            marker.producerEpoch,
            marker.committed,
            metadata.leaderEpoch,
            marker.transactionVersion ?? 0,
          )) + 1n;
          logManager.notifyRecordsAppended();
          const replicated = await this.options.waitForHighWatermark(
            logManager,
            log,
            markerEndOffset,
            30_000,
            signal,
          );
          return { partitionIndex, errorCode: replicated ? 0 : requestTimedOut };
        } catch (cause) {
          return {
            partitionIndex,
            errorCode: cause instanceof KafkaProduceError ? cause.errorCode : kafkaStorageError,
          };
        }
      })),
    })));
  }

  assertTransactionMarkerResults(
    marker: KafkaWriteTxnMarkersMarker,
    results: readonly KafkaWriteTxnMarkersResultTopic[],
  ): void {
    for (const topic of marker.topics) {
      const resultTopic = results.find(({ name }) => name === topic.name);
      for (const partitionIndex of topic.partitions) {
        const resultPartition = resultTopic?.partitions.find((partition) =>
          partition.partitionIndex === partitionIndex);
        if (!resultPartition) {
          throw new KafkaProduceError(coordinatorNotAvailable,
            `Kafka transaction marker response omitted ${topic.name}-${partitionIndex}`);
        }
        if (resultPartition.errorCode !== 0) {
          throw new KafkaProduceError(resultPartition.errorCode,
            `Kafka transaction marker append failed for ${topic.name}-${partitionIndex}`);
        }
      }
    }
  }

  async sendTransactionMarkersToBroker(
    broker: KafkaTransactionMarkerBrokerAddress,
    marker: KafkaWriteTxnMarkersMarker,
  ): Promise<void> {
    const connection = new KafkaConnection({
      host: broker.host,
      port: broker.port,
      clientId: `kafka-platform-txn-marker-${this.options.nodeId}`,
      connectionTimeoutMs: 1_000,
      requestTimeoutMs: 35_000,
      ...(this.options.brokerTls === undefined ? {} : { tls: this.options.brokerTls }),
    });
    try {
      await connection.connect();
      await authenticateKafkaConnection(connection, brokerApiVersions, this.options.interBrokerSasl);
      const response = await connection.request({
        apiKey: writeTxnMarkersApiKey,
        apiVersion: writeTxnMarkersApiMaxVersion,
        body: encodeWriteTxnMarkersRequest(writeTxnMarkersApiMaxVersion, { markers: [marker] }),
        requestHeaderVersion: requestHeaderVersionForApi(writeTxnMarkersApiKey, writeTxnMarkersApiMaxVersion),
        responseHeaderVersion: responseHeaderVersionForApi(writeTxnMarkersApiKey, writeTxnMarkersApiMaxVersion),
      });
      const decoded = decodeWriteTxnMarkersResponse(writeTxnMarkersApiMaxVersion, response.body);
      const markerResult = decoded.markers.find((result) => result.producerId === marker.producerId);
      if (!markerResult) {
        throw new KafkaProduceError(coordinatorNotAvailable,
          'Kafka WriteTxnMarkers response omitted its producer result');
      }
      this.assertTransactionMarkerResults(marker, markerResult.topics);
    } catch (cause) {
      if (cause instanceof KafkaProduceError) {
        throw cause;
      }
      throw new KafkaProduceError(brokerNotAvailable,
        `Kafka transaction marker delivery to broker ${broker.nodeId} failed`, undefined, undefined);
    } finally {
      connection.close();
    }
  }
}
