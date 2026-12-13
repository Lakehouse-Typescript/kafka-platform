import { KafkaConnection } from '../network/kafka-connection.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import type { KafkaControllerEndpoint } from '../storage/bootstrap-snapshot.js';
import { authenticateKafkaConnection, type KafkaSASLOptions } from '../client/sasl.js';
import { requestApiVersions } from '../client/kafka-client-shared.js';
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
  decodeApiVersionsResponseBody,
  encodeApiVersionsRequestBodyV3,
  type KafkaSupportedFeature,
} from '../protocol/api-versions.js';
import {
  decodeRaftFetchResponseV12,
  encodeRaftFetchRequestV12,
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

  async registerController(request: KafkaControllerRegistrationRequest): Promise<KafkaControllerLifecycleResponse> {
    const body = await this.request(
      controllerRegistrationApiKey,
      0,
      encodeControllerRegistrationRequest(0, request),
      1,
    );
    return decodeControllerLifecycleResponse(body);
  }

  async unregisterController(controllerId: number): Promise<KafkaControllerLifecycleResponse> {
    const body = await this.request(
      unregisterControllerApiKey,
      0,
      encodeUnregisterControllerRequest(0, { controllerId }),
      1,
    );
    return decodeControllerLifecycleResponse(body);
  }

  async getSupportedKRaftVersionRange(): Promise<KafkaSupportedFeature | undefined> {
    const body = await this.request(18, 3, encodeApiVersionsRequestBodyV3(), 0);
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
      1,
    );
    return decodeDescribeQuorumResponse(apiVersion, body);
  }

  async requestVote(request: KafkaVoteRequest): Promise<KafkaVoteResponse> {
    const body = await this.request(52, request.apiVersion, encodeVoteRequest(request), 1);
    return decodeVoteResponse(request.apiVersion, body);
  }

  async beginQuorumEpoch(request: KafkaBeginQuorumEpochRequest): Promise<KafkaBeginQuorumEpochResponse> {
    const apiVersion = request.apiVersion ?? 1;
    const body = await this.request(53, apiVersion, encodeBeginQuorumEpochRequest(request), 1);
    return decodeBeginQuorumEpochResponse(body, apiVersion);
  }

  async endQuorumEpoch(request: KafkaEndQuorumEpochRequest): Promise<KafkaEndQuorumEpochResponse> {
    const apiVersion = request.apiVersion ?? 1;
    const body = await this.request(54, apiVersion, encodeEndQuorumEpochRequest(request), 1);
    return decodeEndQuorumEpochResponse(body, apiVersion);
  }

  async fetchMetadataLog(request: KafkaRaftFetchRequest): Promise<KafkaRaftFetchResponse> {
    const body = await this.request(
      1,
      12,
      encodeRaftFetchRequestV12(request),
      1,
      Math.max(this.options.requestTimeoutMs ?? 5_000, request.maxWaitMs + 1_000),
    );
    return decodeRaftFetchResponseV12(body);
  }

  async fetchMetadataSnapshot(
    apiVersion: number,
    request: KafkaFetchSnapshotRequest,
  ): Promise<KafkaFetchSnapshotResponse> {
    const body = await this.request(
      fetchSnapshotApiKey,
      apiVersion,
      encodeFetchSnapshotRequest(apiVersion, request),
      1,
    );
    return decodeFetchSnapshotResponse(apiVersion, body);
  }

  async alterPartition(request: KafkaAlterPartitionRequest): Promise<KafkaAlterPartitionResponse> {
    const body = await this.request(56, 2, encodeAlterPartitionRequestV2(request), 1);
    return decodeAlterPartitionResponseV2(body);
  }

  async allocateProducerIds(brokerId: number, brokerEpoch: bigint): Promise<KafkaAllocateProducerIdsResponse> {
    const body = await this.request(
      allocateProducerIdsApiKey,
      allocateProducerIdsApiVersion,
      encodeAllocateProducerIdsRequest({ brokerId, brokerEpoch }),
      1,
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
      1,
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
      1,
    );
    return decodeBrokerHeartbeatResponse(body);
  }

  private async request(
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
    responseHeaderVersion: 0 | 1,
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
      if (this.options.sasl !== undefined) {
        const apiVersions = await requestApiVersions(connection);
        await authenticateKafkaConnection(connection, apiVersions.versions, this.options.sasl);
      }
      const response = await connection.request({
        apiKey,
        apiVersion,
        body,
        requestHeaderVersion: 2,
        responseHeaderVersion,
      });
      return response.body;
    } finally {
      connection.close();
    }
  }
}
