import { requestHeaderVersionForApi, responseHeaderVersionForApi } from '../protocol/frame.js';
import { KafkaConnection } from '../network/kafka-connection.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import type { KafkaControllerEndpoint } from '../storage/bootstrap-snapshot.js';
import { authenticateKafkaConnection, type KafkaSASLOptions } from '../client/sasl.js';
import { requestApiVersions } from '../client/kafka-client-shared.js';
import {
  createTopicsApiKey,
  createTopicsRequiredVersion,
  decodeCreateTopicsResponseV2,
  encodeCreateTopicsRequest,
  type KafkaCreateTopicsRequestTopic,
  type KafkaCreateTopicsResponse,
} from '../protocol/admin.js';
import {
  controllerRegistrationApiKey,
  decodeControllerLifecycleResponse,
  encodeControllerRegistrationRequest,
  encodeUnregisterControllerRequest,
  unregisterControllerApiKey,
  type KafkaControllerLifecycleResponse,
  type KafkaControllerRegistrationRequest,
} from '../protocol/controller-lifecycle.js';
import {
  brokerHeartbeatApiKey,
  brokerRegistrationApiKey,
  decodeBrokerHeartbeatResponse,
  decodeBrokerRegistrationResponse,
  encodeBrokerHeartbeatRequest,
  encodeBrokerRegistrationRequest,
  type KafkaBrokerHeartbeatRequest,
  type KafkaBrokerHeartbeatResponse,
  type KafkaBrokerRegistrationRequest,
  type KafkaBrokerRegistrationResponse,
} from '../protocol/broker-lifecycle.js';
import {
  allocateProducerIdsApiKey,
  allocateProducerIdsApiVersion,
  decodeAllocateProducerIdsResponse,
  encodeAllocateProducerIdsRequest,
  type KafkaAllocateProducerIdsResponse,
} from '../protocol/producer-id.js';
import {
  decodeDescribeQuorumResponse,
  describeQuorumApiKey,
  describeQuorumMaxVersion,
  encodeDescribeQuorumRequest,
  type KafkaDescribeQuorumResponse,
} from '../protocol/describe-quorum.js';
import {
  addRaftVoterApiKey,
  decodeAddRaftVoterResponse,
  decodeRemoveRaftVoterResponse,
  decodeUpdateRaftVoterResponse,
  encodeAddRaftVoterRequest,
  encodeRemoveRaftVoterRequest,
  encodeUpdateRaftVoterRequest,
  removeRaftVoterApiKey,
  updateRaftVoterApiKey,
  type KafkaAddRaftVoterRequest,
  type KafkaAddRaftVoterResponse,
  type KafkaRemoveRaftVoterRequest,
  type KafkaRemoveRaftVoterResponse,
  type KafkaUpdateRaftVoterRequest,
  type KafkaUpdateRaftVoterResponse,
} from '../protocol/raft-voters.js';
import {
  decodeApiVersionsResponseBody,
  encodeApiVersionsRequestBodyV3,
  negotiateApiVersion,
  type KafkaApiVersion,
  type KafkaSupportedFeature,
} from '../protocol/api-versions.js';
import { decodeFetchResponse, encodeFetchRequest, fetchApiKey, fetchApiMaxVersion } from '../protocol/fetch.js';
import {
  decodeRemoteLogMetadataResponse,
  encodeRemoteLogMetadataRequest,
  remoteLogMetadataApiKey,
  remoteLogMetadataApiVersion,
  type KafkaRemoteLogMetadataRequest,
  type KafkaRemoteLogMetadataResponse,
} from '../protocol/remote-log-metadata.js';
import {
  metadataTopicId,
  raftFetchApiVersion,
  type KafkaRaftFetchRequest,
  type KafkaRaftFetchResponse,
} from './fetch-protocol.js';
import {
  decodeFetchSnapshotResponse,
  encodeFetchSnapshotRequest,
  fetchSnapshotApiKey,
  type KafkaFetchSnapshotRequest,
  type KafkaFetchSnapshotResponse,
} from './fetch-snapshot-protocol.js';
import {
  decodeVoteResponse,
  encodeVoteRequest,
  type KafkaVoteRequest,
  type KafkaVoteResponse,
} from './protocol.js';
import {
  decodeBeginQuorumEpochResponse,
  decodeEndQuorumEpochResponse,
  encodeBeginQuorumEpochRequest,
  encodeEndQuorumEpochRequest,
  type KafkaBeginQuorumEpochRequest,
  type KafkaBeginQuorumEpochResponse,
  type KafkaEndQuorumEpochRequest,
  type KafkaEndQuorumEpochResponse,
} from './epoch-protocol.js';
import {
  decodeAlterPartitionResponseV2,
  encodeAlterPartitionRequestV2,
  encodeAlterPartitionRequestV3,
  type KafkaAlterPartitionRequest,
  type KafkaAlterPartitionResponse,
} from './alter-partition-protocol.js';

export interface KafkaRaftPeerClientOptions {
  readonly endpoint: KafkaControllerEndpoint;
  readonly connectionTimeoutMs?: number;
  readonly requestTimeoutMs?: number;
  readonly tls?: KafkaTLSOptions;
  readonly sasl?: KafkaSASLOptions;
}

export class KafkaRaftPeerClient {
  constructor(private readonly options: KafkaRaftPeerClientOptions) {}

  async createTopics(
    topics: readonly KafkaCreateTopicsRequestTopic[],
    timeoutMs: number,
  ): Promise<KafkaCreateTopicsResponse> {
    const version = createTopicsRequiredVersion(topics);
    const body = await this.request(
      createTopicsApiKey,
      version,
      encodeCreateTopicsRequest(version, topics, { timeoutMs }),
      timeoutMs + 1_000,
    );
    return decodeCreateTopicsResponseV2(body);
  }

  async commitRemoteLogMetadata(request: KafkaRemoteLogMetadataRequest): Promise<KafkaRemoteLogMetadataResponse> {
    const body = await this.request(
      remoteLogMetadataApiKey,
      remoteLogMetadataApiVersion,
      encodeRemoteLogMetadataRequest(request),
      Math.max(this.options.requestTimeoutMs ?? 5_000, 35_000),
    );
    return decodeRemoteLogMetadataResponse(body);
  }

  async registerController(request: KafkaControllerRegistrationRequest): Promise<KafkaControllerLifecycleResponse> {
    const body = await this.request(
      controllerRegistrationApiKey,
      0,
      encodeControllerRegistrationRequest(0, request),
    );
    return decodeControllerLifecycleResponse(body);
  }

  async unregisterController(controllerId: number): Promise<KafkaControllerLifecycleResponse> {
    const body = await this.request(
      unregisterControllerApiKey,
      0,
      encodeUnregisterControllerRequest(0, { controllerId }),
    );
    return decodeControllerLifecycleResponse(body);
  }

  async getSupportedKRaftVersionRange(): Promise<KafkaSupportedFeature | undefined> {
    const body = await this.request(18, 3, encodeApiVersionsRequestBodyV3());
    return decodeApiVersionsResponseBody(3, body).supportedFeatures.find(({ name }) => name === 'kraft.version');
  }

  async describeMetadataQuorum(): Promise<KafkaDescribeQuorumResponse> {
    const apiVersion = describeQuorumMaxVersion;
    const body = await this.request(
      describeQuorumApiKey,
      apiVersion,
      encodeDescribeQuorumRequest(apiVersion, {
        topics: [{ name: '__cluster_metadata', partitions: [{ partitionIndex: 0 }] }],
      }),
    );
    return decodeDescribeQuorumResponse(apiVersion, body);
  }

  async addRaftVoter(request: KafkaAddRaftVoterRequest): Promise<KafkaAddRaftVoterResponse> {
    const apiVersion = 1;
    const body = await this.request(
      addRaftVoterApiKey,
      apiVersion,
      encodeAddRaftVoterRequest(apiVersion, request),
      Math.max(this.options.requestTimeoutMs ?? 5_000, request.timeoutMs + 1_000),
    );
    return decodeAddRaftVoterResponse(apiVersion, body);
  }

  async removeRaftVoter(request: KafkaRemoveRaftVoterRequest): Promise<KafkaRemoveRaftVoterResponse> {
    const body = await this.request(
      removeRaftVoterApiKey,
      0,
      encodeRemoveRaftVoterRequest(request),
    );
    return decodeRemoveRaftVoterResponse(body);
  }

  async updateRaftVoter(request: KafkaUpdateRaftVoterRequest): Promise<KafkaUpdateRaftVoterResponse> {
    const body = await this.request(
      updateRaftVoterApiKey,
      0,
      encodeUpdateRaftVoterRequest(0, request),
    );
    return decodeUpdateRaftVoterResponse(0, body);
  }

  async requestVote(request: KafkaVoteRequest): Promise<KafkaVoteResponse> {
    const body = await this.request(52, request.apiVersion, encodeVoteRequest(request));
    return decodeVoteResponse(request.apiVersion, body);
  }

  async beginQuorumEpoch(request: KafkaBeginQuorumEpochRequest): Promise<KafkaBeginQuorumEpochResponse> {
    const apiVersion = request.apiVersion ?? 1;
    const body = await this.request(53, apiVersion, encodeBeginQuorumEpochRequest(request));
    return decodeBeginQuorumEpochResponse(body, apiVersion);
  }

  async endQuorumEpoch(request: KafkaEndQuorumEpochRequest): Promise<KafkaEndQuorumEpochResponse> {
    const apiVersion = request.apiVersion ?? 1;
    const body = await this.request(54, apiVersion, encodeEndQuorumEpochRequest(request));
    return decodeEndQuorumEpochResponse(body, apiVersion);
  }

  async fetchMetadataLog(request: KafkaRaftFetchRequest): Promise<KafkaRaftFetchResponse> {
    let apiVersion = raftFetchApiVersion;
    const body = await this.request(
      fetchApiKey,
      (versions) => {
        apiVersion = negotiateApiVersion(versions, fetchApiKey, {
          minimum: raftFetchApiVersion,
          maximum: fetchApiMaxVersion,
        });
        return apiVersion;
      },
      (version) => encodeFetchRequest(version, {
        replicaId: request.replicaId,
        replicaEpoch: -1n,
        maxWaitMs: request.maxWaitMs,
        minBytes: request.minBytes,
        maxBytes: request.maxBytes,
        isolationLevel: request.isolationLevel as 0 | 1,
        sessionId: request.sessionId,
        sessionEpoch: request.sessionEpoch,
        topics: request.topics.map((topic) => ({
          name: topic.name,
          topicId: metadataTopicId,
          partitions: topic.partitions.map((partition) => ({
            partitionIndex: partition.partitionIndex,
            currentLeaderEpoch: partition.currentLeaderEpoch,
            fetchOffset: partition.fetchOffset,
            lastFetchedEpoch: partition.lastFetchedEpoch,
            logStartOffset: partition.logStartOffset,
            maxBytes: partition.maxBytes,
            ...(partition.replicaDirectoryId === undefined
              ? {}
              : { replicaDirectoryId: partition.replicaDirectoryId }),
            ...(partition.highWatermark === undefined ? {} : { highWatermark: partition.highWatermark }),
          })),
        })),
        clusterId: request.clusterId,
      }),
      Math.max(this.options.requestTimeoutMs ?? 5_000, request.maxWaitMs + 1_000),
    );
    const response = decodeFetchResponse(apiVersion, body);
    return {
      errorCode: response.errorCode,
      sessionId: response.sessionId,
      topics: response.topics.map((topic) => ({
        name: topic.name ?? '__cluster_metadata',
        partitions: topic.partitions.map((partition) => ({
          partitionIndex: partition.partitionIndex,
          errorCode: partition.errorCode,
          highWatermark: partition.highWatermark,
          lastStableOffset: partition.lastStableOffset,
          logStartOffset: partition.logStartOffset,
          currentLeaderId: partition.currentLeader?.leaderId ?? -1,
          currentLeaderEpoch: partition.currentLeader?.leaderEpoch ?? -1,
          preferredReadReplica: partition.preferredReadReplica,
          records: partition.records,
          ...(partition.divergingEpoch === undefined ? {} : { divergingEpoch: partition.divergingEpoch }),
          ...(partition.snapshotId === undefined ? {} : { snapshotId: partition.snapshotId }),
        })),
      })),
    };
  }

  async fetchMetadataSnapshot(
    apiVersion: number,
    request: KafkaFetchSnapshotRequest,
  ): Promise<KafkaFetchSnapshotResponse> {
    const body = await this.request(
      fetchSnapshotApiKey,
      apiVersion,
      encodeFetchSnapshotRequest(apiVersion, request),
    );
    return decodeFetchSnapshotResponse(apiVersion, body);
  }

  async alterPartition(request: KafkaAlterPartitionRequest): Promise<KafkaAlterPartitionResponse> {
    const body = await this.request(
      56,
      (versions) => negotiateApiVersion(versions, 56, { minimum: 2, maximum: 3 }),
      (apiVersion) => apiVersion === 3
        ? encodeAlterPartitionRequestV3(request)
        : encodeAlterPartitionRequestV2(request),
    );
    return decodeAlterPartitionResponseV2(body);
  }

  async allocateProducerIds(brokerId: number, brokerEpoch: bigint): Promise<KafkaAllocateProducerIdsResponse> {
    const body = await this.request(
      allocateProducerIdsApiKey,
      allocateProducerIdsApiVersion,
      encodeAllocateProducerIdsRequest({ brokerId, brokerEpoch }),
    );
    return decodeAllocateProducerIdsResponse(body);
  }

  async registerBroker(
    apiVersion: number,
    request: KafkaBrokerRegistrationRequest,
  ): Promise<KafkaBrokerRegistrationResponse> {
    const body = await this.request(
      brokerRegistrationApiKey,
      apiVersion,
      encodeBrokerRegistrationRequest(apiVersion, request),
      // The controller can wait 30 seconds for the registration to commit.
      Math.max(this.options.requestTimeoutMs ?? 5_000, 35_000),
    );
    return decodeBrokerRegistrationResponse(body);
  }

  async brokerHeartbeat(
    apiVersion: number,
    request: KafkaBrokerHeartbeatRequest,
  ): Promise<KafkaBrokerHeartbeatResponse> {
    const body = await this.request(
      brokerHeartbeatApiKey,
      apiVersion,
      encodeBrokerHeartbeatRequest(apiVersion, request),
    );
    return decodeBrokerHeartbeatResponse(body);
  }

  private async request(
    apiKey: number,
    apiVersion: number | ((versions: readonly KafkaApiVersion[]) => number),
    body: Uint8Array | ((apiVersion: number) => Uint8Array),
    requestTimeoutMs = this.options.requestTimeoutMs ?? 5_000,
  ): Promise<Uint8Array> {
    const endpoint = this.options.endpoint;
    const connection = new KafkaConnection({
      host: endpoint.host,
      port: endpoint.port,
      clientId: 'kafka-platform-raft',
      connectionTimeoutMs: this.options.connectionTimeoutMs ?? 1_000,
      requestTimeoutMs,
      ...(this.options.tls === undefined ? {} : { tls: this.options.tls }),
    });
    try {
      await connection.connect();
      const apiVersions = this.options.sasl !== undefined || typeof apiVersion === 'function'
        ? await requestApiVersions(connection)
        : undefined;
      const versions = apiVersions?.versions ?? [];
      if (this.options.sasl !== undefined) {
        await authenticateKafkaConnection(connection, versions, this.options.sasl);
      }
      const selectedApiVersion = typeof apiVersion === 'function'
        ? apiVersion(versions)
        : apiVersion;
      const response = await connection.request({
        apiKey,
        apiVersion: selectedApiVersion,
        body: typeof body === 'function' ? body(selectedApiVersion) : body,
        requestHeaderVersion: requestHeaderVersionForApi(apiKey, selectedApiVersion),
        responseHeaderVersion: responseHeaderVersionForApi(apiKey, selectedApiVersion),
      });
      return response.body;
    } finally {
      connection.close();
    }
  }
}
