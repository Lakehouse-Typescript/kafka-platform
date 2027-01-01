import { randomBytes } from 'node:crypto';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { describeShareGroupOffsets } from './kafka-share-group-admin-api.js';
import { describeConfigsWithBrokerResources, incrementalAlterConfigsWithBrokerLoggers } from './kafka-admin-configs.js';
import { type KafkaMetadata, type KafkaMetadataTopicInput, type KafkaBroker } from '../protocol/metadata.js';
import { decodeUpdateFeaturesResponse, encodeUpdateFeaturesRequest, updateFeaturesApiKey, updateFeaturesMaxVersion, type KafkaUpdateFeaturesOptions, type KafkaUpdateFeaturesResponse } from '../protocol/update-features.js';
import { createDelegationTokenApiKey, createDelegationTokenMaxVersion, createDelegationTokenMinVersion, decodeCreateDelegationTokenResponse, decodeDescribeDelegationTokenResponse, decodeExpireDelegationTokenResponse, decodeRenewDelegationTokenResponse, describeDelegationTokenApiKey, describeDelegationTokenMaxVersion, describeDelegationTokenMinVersion, encodeCreateDelegationTokenRequest, encodeDescribeDelegationTokenRequest, encodeExpireDelegationTokenRequest, encodeRenewDelegationTokenRequest, expireDelegationTokenApiKey, expireDelegationTokenMaxVersion, expireDelegationTokenMinVersion, renewDelegationTokenApiKey, renewDelegationTokenMaxVersion, renewDelegationTokenMinVersion, type KafkaCreateDelegationTokenRequest, type KafkaCreateDelegationTokenResponse, type KafkaDescribeDelegationTokenRequest, type KafkaDescribeDelegationTokenResponse, type KafkaExpireDelegationTokenRequest, type KafkaExpireDelegationTokenResponse, type KafkaRenewDelegationTokenRequest, type KafkaRenewDelegationTokenResponse } from '../protocol/delegation-token.js';
import { decodeFindCoordinatorResponseV1, decodeLeaveGroupResponse, encodeFindCoordinatorRequestV1, encodeLeaveGroupRequest, findCoordinatorApiKey, leaveGroupApiKey, offsetCommitApiKey, offsetFetchApiKey, type KafkaCoordinator, type KafkaLeaveGroupResponse } from '../protocol/consumer.js';
import { consumerGroupHeartbeatApiKey, decodeConsumerGroupHeartbeatResponse, encodeConsumerGroupHeartbeatRequest, type KafkaConsumerGroupHeartbeatRequest, type KafkaConsumerGroupHeartbeatResponse } from '../protocol/consumer-group.js';
import { consumerGroupDescribeApiKey, decodeConsumerGroupDescribeResponse, encodeConsumerGroupDescribeRequest, type KafkaConsumerGroupDescribeResponse, type KafkaDescribedConsumerGroup } from '../protocol/consumer-group-admin.js';
import { decodeShareGroupDescribeResponse, decodeShareGroupHeartbeatResponse, encodeShareGroupDescribeRequest, encodeShareGroupHeartbeatRequest, shareGroupDescribeApiKey, shareGroupHeartbeatApiKey, type KafkaShareGroupDescribeRequest, type KafkaShareGroupHeartbeatRequest, type KafkaShareGroupHeartbeatResponse, type KafkaDescribedShareGroup } from '../protocol/share.js';
import { decodeStreamsGroupHeartbeatResponse, encodeStreamsGroupHeartbeatRequest, decodeStreamsGroupDescribeResponse, encodeStreamsGroupDescribeRequest, decodeStreamsGroupTopologyDescriptionUpdateResponse, encodeStreamsGroupTopologyDescriptionUpdateRequest, streamsGroupHeartbeatApiKey, streamsGroupDescribeApiKey, streamsGroupTopologyDescriptionUpdateApiKey, type KafkaStreamsGroupHeartbeatRequest, type KafkaStreamsGroupHeartbeatResponse, type KafkaStreamsGroupDescribeRequest, type KafkaStreamsGroupDescribedGroup, type KafkaStreamsGroupTopologyDescriptionUpdateRequest, type KafkaStreamsGroupTopologyDescriptionUpdateResponse } from '../protocol/streams-group.js';
import { alterShareGroupOffsetsApiKey, decodeAlterShareGroupOffsetsResponse, decodeDeleteShareGroupOffsetsResponse, deleteShareGroupOffsetsApiKey, encodeAlterShareGroupOffsetsRequest, encodeDeleteShareGroupOffsetsRequest, type KafkaAlterShareGroupOffsetsRequest, type KafkaAlterShareGroupOffsetsResponse, type KafkaDeleteShareGroupOffsetsRequest, type KafkaDeleteShareGroupOffsetsResponse, type KafkaDescribeShareGroupOffsetsRequest, type KafkaDescribeShareGroupOffsetsResponse } from '../protocol/share-offsets.js';
import { createPartitionsApiKey, createPartitionsApiVersion, createTopicsApiKey, createTopicsRequiredVersion, decodeCreatePartitionsResponseV1, decodeCreateTopicsResponseV2, decodeDeleteRecordsResponseV1, decodeDeleteTopicsResponseV1, deleteTopicsApiKey, deleteTopicsApiVersion, deleteRecordsApiKey, deleteRecordsApiVersion, encodeCreatePartitionsRequestV1, encodeCreateTopicsRequest, encodeDeleteRecordsRequestV1, encodeDeleteTopicsRequestV1, type KafkaCreatePartitionsResponse, type KafkaCreateTopicsResponse, type KafkaDeleteTopicsResponse, type KafkaDeleteRecordsRequestTopic } from '../protocol/admin.js';
import { type KafkaResponse } from '../network/kafka-connection.js';
import { alterConfigsApiKey, alterConfigsMaxVersion, alterConfigsMinVersion, decodeAlterConfigsResponse, decodeDescribeConfigsResponse, decodeIncrementalAlterConfigsResponse, describeConfigsApiKey, describeConfigsMaxVersion, describeConfigsMinVersion, encodeAlterConfigsRequest, encodeDescribeConfigsRequest, encodeIncrementalAlterConfigsRequest, incrementalAlterConfigsApiKey, incrementalAlterConfigsMaxVersion, incrementalAlterConfigsMinVersion, type KafkaDescribeConfigsRequest, type KafkaDescribeConfigsResponse, type KafkaAlterConfigsRequest, type KafkaAlterConfigsResponse, type KafkaIncrementalAlterConfigsRequest, type KafkaIncrementalAlterConfigsResponse } from '../protocol/configs.js';
import { decodeListConfigResourcesResponse, encodeListConfigResourcesRequest, listConfigResourcesApiKey, listConfigResourcesMaxVersion, listConfigResourcesMinVersion, type KafkaListConfigResourcesRequest, type KafkaListConfigResourcesResponse } from '../protocol/config-resources.js';
import { decodeGetTelemetrySubscriptionsResponse, decodePushTelemetryResponse, encodeGetTelemetrySubscriptionsRequest, encodePushTelemetryRequest, getTelemetrySubscriptionsApiKey, getTelemetrySubscriptionsMaxVersion, getTelemetrySubscriptionsMinVersion, pushTelemetryApiKey, pushTelemetryMaxVersion, pushTelemetryMinVersion, type KafkaGetTelemetrySubscriptionsRequest, type KafkaGetTelemetrySubscriptionsResponse, type KafkaPushTelemetryRequest, type KafkaPushTelemetryResponse } from '../protocol/telemetry.js';
import { alterUserScramCredentialsApiKey, decodeAlterUserScramCredentialsResponse, decodeDescribeUserScramCredentialsResponse, describeUserScramCredentialsApiKey, encodeAlterUserScramCredentialsRequest, encodeDescribeUserScramCredentialsRequest, type KafkaAlterUserScramCredentialsResponse, type KafkaDescribeUserScramCredentialsResponse, type KafkaScramCredentialUpsertionInput, type KafkaScramMechanismName } from '../protocol/scram-admin.js';
import { aclsMaxVersion, aclsMinVersion, createAclsApiKey, decodeCreateAclsResponse, decodeDeleteAclsResponse, decodeDescribeAclsResponse, deleteAclsApiKey, describeAclsApiKey, encodeCreateAclsRequest, encodeDeleteAclsRequest, encodeDescribeAclsRequest, type KafkaAclFilter, type KafkaCreateAclsResponse, type KafkaDeleteAclsResponse, type KafkaDescribeAclsResponse } from '../protocol/acl.js';
import { alterClientQuotasApiKey, clientQuotasMaxVersion, clientQuotasMinVersion, decodeAlterClientQuotasResponse, decodeDescribeClientQuotasResponse, describeClientQuotasApiKey, encodeAlterClientQuotasRequest, encodeDescribeClientQuotasRequest, type KafkaAlterClientQuotasRequest, type KafkaAlterClientQuotasResponse, type KafkaDescribeClientQuotasRequest, type KafkaDescribeClientQuotasResponse } from '../protocol/client-quotas.js';
import { decodeDeleteGroupsResponse, decodeDescribeGroupsResponse, decodeListGroupsResponse, deleteGroupsApiKey, describeGroupsApiKey, encodeDeleteGroupsRequest, encodeDescribeGroupsRequest, encodeListGroupsRequest, listGroupsApiKey, type KafkaDeletedGroup, type KafkaDescribedGroup, type KafkaListedGroup } from '../protocol/group-admin.js';
import { decodeOffsetDeleteResponseV0, encodeOffsetDeleteRequestV0, offsetDeleteApiKey, offsetDeleteApiVersion, type KafkaOffsetDeleteResponse } from '../protocol/offset-admin.js';
import {
  decodeOffsetCommitResponse,
  decodeOffsetFetchResponse,
  encodeOffsetCommitRequest,
  encodeOffsetFetchRequest,
  type KafkaOffsetCommitResponse,
  type KafkaOffsetFetchResponse,
} from '../protocol/offset.js';
import {
  decodeListOffsetsResponse,
  encodeListOffsetsRequest,
  listOffsetsApiKey,
  listOffsetsApiMaxVersion,
  listOffsetsApiMinVersion,
  listOffsetsEarliestLocalTimestamp,
  listOffsetsEarliestPendingUploadTimestamp,
  listOffsetsEarliestTimestamp,
  listOffsetsLatestTimestamp,
  listOffsetsLatestTieredTimestamp,
  listOffsetsMaxTimestamp,
} from '../protocol/list-offsets.js';
import type { KafkaBrokerRequestOptions, KafkaRemoveGroupMembersOptions } from './kafka-client-shared.js';
import type {
  KafkaAlterConfigsOptions,
  KafkaAlterUserScramCredentialsOptions,
  KafkaCreateAclsOptions,
  KafkaCreatePartitionsOptions,
  KafkaCreateTopicsOptions,
  KafkaDeleteAclsOptions,
  KafkaDeleteGroupsOptions,
  KafkaDeleteOffsetsOptions,
  KafkaFetchGroupOffsetsOptions,
  KafkaAlterGroupOffsetsOptions,
  KafkaDeleteRecordsOptions,
  KafkaDeleteRecordsResult,
  KafkaDeleteTopicsOptions,
  KafkaOffsetBounds,
  KafkaOffsetAtTimestamp,
  KafkaListOffsetsOptions,
  KafkaListOffsetsResult,
  KafkaDescribeConfigsOptions,
  KafkaDescribeConsumerGroupsOptions,
  KafkaDescribeGroupsOptions,
  KafkaDescribeStreamsGroupsOptions,
  KafkaIncrementalAlterConfigsOptions,
  KafkaListGroupsOptions,
} from './kafka-client.js';

export type KafkaAdminApiVersionRange = { readonly minimum: number; readonly maximum: number };
type KafkaDeleteRecordsPartition = KafkaDeleteRecordsOptions['partitions'][number];
type KafkaListOffsetPartitionRequest = KafkaListOffsetsOptions['partitions'][number];
type KafkaListOffsetBrokerRequest = {
  readonly broker: KafkaBroker;
  readonly topics: Map<string, Array<{
    readonly partitionIndex: number;
    readonly timestamp: bigint;
    readonly currentLeaderEpoch: number;
  }>>;
};

function isValidListOffsetTimestamp(timestamp: bigint): boolean {
  return (timestamp >= 0n && timestamp <= 0x7fff_ffff_ffff_ffffn) ||
    timestamp === listOffsetsLatestTimestamp || timestamp === listOffsetsEarliestTimestamp ||
    timestamp === listOffsetsMaxTimestamp || timestamp === listOffsetsEarliestLocalTimestamp ||
    timestamp === listOffsetsLatestTieredTimestamp || timestamp === listOffsetsEarliestPendingUploadTimestamp;
}

function validateListOffsetsRequest(request: KafkaListOffsetsOptions): readonly string[] {
  if (request.isolationLevel !== undefined && request.isolationLevel !== 'read_uncommitted' &&
    request.isolationLevel !== 'read_committed') {
    throw new KafkaProtocolError('ListOffsets isolation level must be read_uncommitted or read_committed');
  }
  const seen = new Set<string>();
  const topics = new Set<string>();
  for (const partition of request.partitions) {
    if (!partition.topic || partition.topic.length > 249 ||
      !Number.isSafeInteger(partition.partition) || partition.partition < 0 ||
      partition.partition > 0x7fff_ffff || !isValidListOffsetTimestamp(partition.timestamp)) {
      throw new KafkaProtocolError('ListOffsets contains an invalid topic, partition, or timestamp');
    }
    const key = JSON.stringify([partition.topic, partition.partition]);
    if (seen.has(key)) {
      throw new KafkaProtocolError(`ListOffsets contains duplicate ${partition.topic} partition ${partition.partition}`);
    }
    seen.add(key);
    topics.add(partition.topic);
  }
  return [...topics];
}

function groupListOffsetPartitions(
  partitions: readonly KafkaListOffsetPartitionRequest[],
  metadata: KafkaMetadata,
  transport: KafkaAdminApiTransport,
): Map<number, KafkaListOffsetBrokerRequest> {
  const topics = new Map(metadata.topics
    .filter((topic): topic is typeof topic & { readonly name: string } => topic.name !== null)
    .map((topic) => [topic.name, topic]));
  const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
  const requests = new Map<number, KafkaListOffsetBrokerRequest>();
  for (const partition of partitions) {
    const topic = topics.get(partition.topic);
    if (!topic) {
      throw transport.produceError(3, partition.topic);
    }
    if (topic.errorCode !== 0) {
      throw transport.produceError(topic.errorCode, partition.topic);
    }
    const partitionMetadata = topic.partitions.find(({ partitionIndex }) =>
      partitionIndex === partition.partition);
    if (!partitionMetadata) {
      throw transport.produceError(3, partition.topic, partition.partition);
    }
    if (partitionMetadata.errorCode !== 0) {
      throw transport.produceError(partitionMetadata.errorCode, partition.topic, partition.partition);
    }
    if (partitionMetadata.leaderId < 0) {
      throw transport.produceError(5, partition.topic, partition.partition);
    }
    const broker = brokers.get(partitionMetadata.leaderId);
    if (!broker) {
      throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partitionMetadata.leaderId}`);
    }
    const request = requests.get(broker.nodeId) ?? { broker, topics: new Map() };
    const topicPartitions = request.topics.get(partition.topic) ?? [];
    topicPartitions.push({
      partitionIndex: partition.partition,
      timestamp: partition.timestamp,
      currentLeaderEpoch: partitionMetadata.leaderEpoch ?? -1,
    });
    request.topics.set(partition.topic, topicPartitions);
    requests.set(broker.nodeId, request);
  }
  return requests;
}

async function fetchListOffsetsResponses(
  transport: KafkaAdminApiTransport,
  requests: ReadonlyMap<number, KafkaListOffsetBrokerRequest>,
  isolationLevel: KafkaListOffsetsOptions['isolationLevel'],
): Promise<readonly KafkaListOffsetsResult[]> {
  return Promise.all([...requests.values()].map(async ({ broker, topics }) => {
    const { response, apiVersion } = await transport.requestBrokerWithVersion(
      broker,
      listOffsetsApiKey,
      { minimum: listOffsetsApiMinVersion, maximum: listOffsetsApiMaxVersion },
      (version) => encodeListOffsetsRequest(version, {
        replicaId: -1,
        isolationLevel: isolationLevel === 'read_committed' ? 1 : 0,
        timeoutMs: transport.requestTimeoutMs,
        topics: [...topics].map(([name, partitions]) => ({ name, partitions })),
      }),
    );
    return decodeListOffsetsResponse(apiVersion, response.body);
  }));
}

function mergeListOffsetsResponses(
  request: KafkaListOffsetsOptions,
  responses: readonly KafkaListOffsetsResult[],
): KafkaListOffsetsResult {
  let throttleTimeMs = 0;
  const topics = new Map<string, Map<number, KafkaListOffsetsResult['topics'][number]['partitions'][number]>>();
  for (const response of responses) {
    throttleTimeMs = Math.max(throttleTimeMs, response.throttleTimeMs);
    for (const topic of response.topics) {
      const partitions = topics.get(topic.name) ?? new Map();
      for (const partition of topic.partitions) {
        if (partitions.has(partition.partitionIndex)) {
          throw new KafkaProtocolError(`ListOffsets response repeats ${topic.name} partition ${partition.partitionIndex}`);
        }
        partitions.set(partition.partitionIndex, partition);
      }
      topics.set(topic.name, partitions);
    }
  }
  for (const partition of request.partitions) {
    if (!topics.get(partition.topic)?.has(partition.partition)) {
      throw new KafkaProtocolError(`ListOffsets response omitted ${partition.topic} partition ${partition.partition}`);
    }
  }
  return {
    throttleTimeMs,
    topics: [...topics.entries()]
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([name, partitions]) => ({
        name,
        partitions: [...partitions.values()].sort((left, right) => left.partitionIndex - right.partitionIndex),
      })),
  };
}

function validateDeleteRecordsPartitions(partitions: readonly KafkaDeleteRecordsPartition[]): void {
  const seen = new Set<string>();
  for (const partition of partitions) {
    if (!partition.topic || partition.topic.length > 249 || !/^[a-zA-Z0-9._-]+$/u.test(partition.topic) ||
      partition.topic === '.' || partition.topic === '..' ||
      !Number.isSafeInteger(partition.partition) || partition.partition < 0 ||
      partition.offset < -1n || partition.offset > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError('DeleteRecords contains an invalid topic, partition, or offset');
    }
    const key = JSON.stringify([partition.topic, partition.partition]);
    if (seen.has(key)) {
      throw new KafkaProtocolError(
        `DeleteRecords contains duplicate ${partition.topic} partition ${partition.partition}`,
      );
    }
    seen.add(key);
  }
}

export interface KafkaAdminApiTransport {
  readonly requestTimeoutMs: number;
  readonly metadataApiKey: number;
  readonly brokerErrorNames: ReadonlyMap<number, string>;
  metadataRequestBody(topics: readonly KafkaMetadataTopicInput[] | undefined, apiVersion: number): Uint8Array;
  scramMechanismId(mechanism: KafkaScramMechanismName): 1 | 2;
  validateScramCredentialInput(input: KafkaScramCredentialUpsertionInput): void;
  deriveScramSaltedPassword(password: string, salt: Uint8Array, iterations: number, mechanism: 1 | 2): Promise<Buffer>;
  fetchMetadata(topics?: readonly KafkaMetadataTopicInput[], requestTimeoutMs?: number): Promise<KafkaMetadata>;
  produceError(errorCode: number, topic: string, partition?: number): KafkaBrokerError;
  requestToBroker(broker: KafkaBroker, apiKey: number, supportedVersions: KafkaAdminApiVersionRange, body: Uint8Array,
    expectResponse?: boolean, requestOptions?: KafkaBrokerRequestOptions): Promise<KafkaResponse | undefined>;
  requestBootstrapBroker(apiKey: number, supportedVersions: KafkaAdminApiVersionRange, body: Uint8Array,
    requestOptions?: KafkaBrokerRequestOptions): Promise<KafkaResponse>;
  requestBroker(broker: KafkaBroker, apiKey: number, supportedVersions: KafkaAdminApiVersionRange, body: Uint8Array,
    requestOptions?: KafkaBrokerRequestOptions): Promise<KafkaResponse>;
  requestBrokerWithVersion(broker: KafkaBroker, apiKey: number, supportedVersions: KafkaAdminApiVersionRange,
    bodyForVersion: (apiVersion: number) => Uint8Array, requestOptions?: KafkaBrokerRequestOptions):
      Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }>;
  requestAdminBroker(apiKey: number, supportedVersions: KafkaAdminApiVersionRange, body: Uint8Array):
    Promise<KafkaResponse>;
  requestAdminBrokerWithVersion(apiKey: number, supportedVersions: KafkaAdminApiVersionRange,
    bodyForVersion: (apiVersion: number) => Uint8Array, minimumTimeoutMs?: number):
      Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }>;
}

export class KafkaAdminApi {
  constructor(private readonly api: KafkaAdminApiTransport) {}

  /** @internal */
  async listOffsets(request: KafkaListOffsetsOptions): Promise<KafkaListOffsetsResult> {
    if (request.partitions.length === 0) {
      return { throttleTimeMs: 0, topics: [] };
    }
    const topicNames = validateListOffsetsRequest(request);
    const metadata = await this.api.fetchMetadata(topicNames);
    const brokerRequests = groupListOffsetPartitions(request.partitions, metadata, this.api);
    const responses = await fetchListOffsetsResponses(this.api, brokerRequests, request.isolationLevel);
    return mergeListOffsetsResponses(request, responses);
  }

  /** @internal */
  async fetchOffsetBounds(topicName: string): Promise<readonly KafkaOffsetBounds[]> {
    const metadata = await this.api.fetchMetadata([topicName]);
    const topic = metadata.topics.find(({ name }) => name === topicName);
    if (!topic) {
      throw this.api.produceError(3, topicName);
    }
    if (topic.errorCode !== 0) {
      throw this.api.produceError(topic.errorCode, topicName);
    }
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    type PartitionMetadata = (typeof topic.partitions)[number];
    const groups = new Map<number, {
      broker: KafkaBroker;
      partitions: PartitionMetadata[];
    }>();
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        throw this.api.produceError(partition.errorCode, topicName, partition.partitionIndex);
      }
      if (partition.leaderId < 0) {
        throw this.api.produceError(5, topicName, partition.partitionIndex);
      }
      const broker = brokers.get(partition.leaderId);
      if (!broker) {
        throw new KafkaProtocolError(
          `Kafka metadata has no address for leader ${partition.leaderId}`,
        );
      }
      const group = groups.get(broker.nodeId) ?? { broker, partitions: [] as PartitionMetadata[] };
      group.partitions.push(partition);
      groups.set(broker.nodeId, group);
    }

    const bounds = await Promise.all([...groups.values()].map(async ({ broker, partitions }) => {
      const fetch = async (timestamp: bigint): Promise<Map<number, bigint>> => {
        const { response, apiVersion } = await this.api.requestBrokerWithVersion(
          broker,
          listOffsetsApiKey,
          { minimum: listOffsetsApiMinVersion, maximum: listOffsetsApiMaxVersion },
          (version) => encodeListOffsetsRequest(version, {
            replicaId: -1,
            isolationLevel: 0,
            timeoutMs: this.api.requestTimeoutMs,
            topics: [{
              name: topicName,
              partitions: partitions.map(({ partitionIndex, leaderEpoch }) => ({
                partitionIndex,
                timestamp,
                currentLeaderEpoch: leaderEpoch ?? -1,
              })),
            }],
          }),
        );
        const topicResponse = decodeListOffsetsResponse(apiVersion, response.body)
          .topics.find(({ name }) => name === topicName);
        if (!topicResponse) {
          throw new KafkaProtocolError(
            `ListOffsets response omitted topic ${topicName}`,
          );
        }
        const offsets = new Map<number, bigint>();
        for (const partition of partitions) {
          const result = topicResponse.partitions.find(({ partitionIndex }) =>
            partitionIndex === partition.partitionIndex);
          if (!result) {
            throw new KafkaProtocolError(
              `ListOffsets response omitted ${topicName} partition ${partition.partitionIndex}`,
            );
          }
          if (result.errorCode !== 0) {
            throw this.api.produceError(
              result.errorCode,
              topicName,
              partition.partitionIndex,
            );
          }
          offsets.set(partition.partitionIndex, result.offset < 0n ? 0n : result.offset);
        }
        return offsets;
      };
      const [low, high] = await Promise.all([
        fetch(listOffsetsEarliestTimestamp),
        fetch(listOffsetsLatestTimestamp),
      ]);
      return partitions.map(({ partitionIndex }) => ({
        partition: partitionIndex,
        low: low.get(partitionIndex) ?? 0n,
        high: high.get(partitionIndex) ?? 0n,
      }));
    }));
    return bounds.flat().sort((left, right) => left.partition - right.partition);
  }

  /** @internal */
  async fetchOffsetsAtTimestamp(
    topicName: string,
    timestamp: bigint,
  ): Promise<readonly KafkaOffsetAtTimestamp[]> {
    if (!topicName || timestamp < 0n) {
      throw new KafkaProtocolError('Kafka offset timestamp lookup requires a topic and non-negative timestamp');
    }
    const metadata = await this.api.fetchMetadata([topicName]);
    const topic = metadata.topics.find(({ name }) => name === topicName);
    if (!topic) {
      throw this.api.produceError(3, topicName);
    }
    if (topic.errorCode !== 0) {
      throw this.api.produceError(topic.errorCode, topicName);
    }
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const groups = new Map<number, {
      readonly broker: KafkaBroker;
      readonly partitions: typeof topic.partitions[number][];
    }>();
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        throw this.api.produceError(partition.errorCode, topicName, partition.partitionIndex);
      }
      if (partition.leaderId < 0) {
        throw this.api.produceError(5, topicName, partition.partitionIndex);
      }
      const broker = brokers.get(partition.leaderId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partition.leaderId}`);
      }
      const group = groups.get(broker.nodeId) ?? { broker, partitions: [] };
      group.partitions.push(partition);
      groups.set(broker.nodeId, group);
    }
    const offsets = await Promise.all([...groups.values()].map(async ({ broker, partitions }) => {
      const { response, apiVersion } = await this.api.requestBrokerWithVersion(
        broker,
        listOffsetsApiKey,
        { minimum: listOffsetsApiMinVersion, maximum: listOffsetsApiMaxVersion },
        (version) => encodeListOffsetsRequest(version, {
          replicaId: -1,
          isolationLevel: 0,
          timeoutMs: this.api.requestTimeoutMs,
          topics: [{
            name: topicName,
            partitions: partitions.map(({ partitionIndex, leaderEpoch }) => ({
              partitionIndex,
              timestamp,
              currentLeaderEpoch: leaderEpoch ?? -1,
            })),
          }],
        }),
      );
      const topicResponse = decodeListOffsetsResponse(apiVersion, response.body)
        .topics.find(({ name }) => name === topicName);
      if (!topicResponse) {
        throw new KafkaProtocolError(`ListOffsets response omitted topic ${topicName}`);
      }
      return partitions.map(({ partitionIndex }) => {
        const result = topicResponse.partitions.find(({ partitionIndex: resultPartition }) =>
          resultPartition === partitionIndex);
        if (!result) {
          throw new KafkaProtocolError(`ListOffsets response omitted ${topicName} partition ${partitionIndex}`);
        }
        if (result.errorCode !== 0) {
          throw this.api.produceError(result.errorCode, topicName, partitionIndex);
        }
        return { partition: partitionIndex, offset: result.offset };
      });
    }));
    return offsets.flat().sort((left, right) => left.partition - right.partition);
  }

  /** @internal */
  async deleteRecords(options: KafkaDeleteRecordsOptions): Promise<readonly KafkaDeleteRecordsResult[]> {
    const timeoutMs = options.timeoutMs ?? this.api.requestTimeoutMs;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('DeleteRecords timeout must be a non-negative INT32');
    }
    validateDeleteRecordsPartitions(options.partitions);
    if (options.partitions.length === 0) {
      return [];
    }

    const metadata = await this.api.fetchMetadata();
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const requestsByBroker = new Map<number, {
      readonly broker: KafkaBroker;
      readonly topics: Map<string, Array<{ readonly partitionIndex: number; readonly offset: bigint }>>;
    }>();
    for (const requested of options.partitions) {
      const topicMetadata = metadata.topics.find(({ name }) => name === requested.topic);
      if (!topicMetadata) {
        throw this.api.produceError(3, requested.topic, requested.partition);
      }
      if (topicMetadata.errorCode !== 0) {
        throw this.api.produceError(topicMetadata.errorCode, requested.topic, requested.partition);
      }
      const partitionMetadata = topicMetadata.partitions.find(({ partitionIndex }) =>
        partitionIndex === requested.partition);
      if (!partitionMetadata) {
        throw this.api.produceError(3, requested.topic, requested.partition);
      }
      if (partitionMetadata.errorCode !== 0) {
        throw this.api.produceError(partitionMetadata.errorCode, requested.topic, requested.partition);
      }
      if (partitionMetadata.leaderId < 0) {
        throw this.api.produceError(5, requested.topic, requested.partition);
      }
      const broker = brokers.get(partitionMetadata.leaderId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partitionMetadata.leaderId}`);
      }
      const request = requestsByBroker.get(broker.nodeId) ?? { broker, topics: new Map() };
      const topicPartitions = request.topics.get(requested.topic) ?? [];
      topicPartitions.push({ partitionIndex: requested.partition, offset: requested.offset });
      request.topics.set(requested.topic, topicPartitions);
      requestsByBroker.set(broker.nodeId, request);
    }

    const resultsByPartition = new Map<string, KafkaDeleteRecordsResult>();
    await Promise.all([...requestsByBroker.values()].map(async ({ broker, topics }) => {
      const requestTopics: KafkaDeleteRecordsRequestTopic[] = [...topics].map(([name, partitions]) => ({
        name,
        partitions,
      }));
      const response = await this.api.requestToBroker(
        broker,
        deleteRecordsApiKey,
        { minimum: deleteRecordsApiVersion, maximum: deleteRecordsApiVersion },
        encodeDeleteRecordsRequestV1(requestTopics, timeoutMs),
      );
      if (!response) {
        throw new KafkaProtocolError('Kafka broker returned no DeleteRecords response');
      }
      const decoded = decodeDeleteRecordsResponseV1(response.body);
      for (const topic of decoded.topics) {
        for (const partition of topic.partitions) {
          if (partition.errorCode !== 0) {
            throw this.api.produceError(partition.errorCode, topic.name, partition.partitionIndex);
          }
          const key = JSON.stringify([topic.name, partition.partitionIndex]);
          resultsByPartition.set(key, {
            topic: topic.name,
            partition: partition.partitionIndex,
            lowWatermark: partition.lowWatermark,
          });
        }
      }
    }));
    return options.partitions.map(({ topic, partition }) => {
      const result = resultsByPartition.get(JSON.stringify([topic, partition]));
      if (!result) {
        throw new KafkaProtocolError(`DeleteRecords response omitted ${topic} partition ${partition}`);
      }
      return result;
    });
  }

  /** @internal */
  async createTopics(options: KafkaCreateTopicsOptions): Promise<KafkaCreateTopicsResponse> {
    const timeoutMs = options.timeoutMs ?? this.api.requestTimeoutMs;
    const version = createTopicsRequiredVersion(options.topics);
    const body = encodeCreateTopicsRequest(version, options.topics, {
      timeoutMs,
      validateOnly: options.validateOnly ?? false,
    });
    const { response } = await this.api.requestAdminBrokerWithVersion(
      createTopicsApiKey,
      { minimum: version, maximum: version },
      () => body,
      Math.min(0x7fff_ffff, timeoutMs + 5_000),
    );
    return decodeCreateTopicsResponseV2(response.body);
  }

  /** @internal */
  async createPartitions(
    options: KafkaCreatePartitionsOptions,
  ): Promise<KafkaCreatePartitionsResponse> {
    const timeoutMs = options.timeoutMs ?? this.api.requestTimeoutMs;
    const body = encodeCreatePartitionsRequestV1(options.topics, {
      timeoutMs,
      validateOnly: options.validateOnly ?? false,
    });
    const response = await this.api.requestAdminBroker(
      createPartitionsApiKey,
      { minimum: 0, maximum: createPartitionsApiVersion },
      body,
    );
    return decodeCreatePartitionsResponseV1(response.body);
  }

  /** @internal */
  async deleteTopics(options: KafkaDeleteTopicsOptions): Promise<KafkaDeleteTopicsResponse> {
    const timeoutMs = options.timeoutMs ?? this.api.requestTimeoutMs;
    const body = encodeDeleteTopicsRequestV1(options.topics, timeoutMs);
    const response = await this.api.requestAdminBroker(
      deleteTopicsApiKey,
      { minimum: 1, maximum: deleteTopicsApiVersion },
      body,
    );
    return decodeDeleteTopicsResponseV1(response.body);
  }

  /** @internal */
  async describeAcls(filter: KafkaAclFilter): Promise<KafkaDescribeAclsResponse> {
    const result = await this.api.requestAdminBrokerWithVersion(describeAclsApiKey, {
      minimum: aclsMinVersion,
      maximum: aclsMaxVersion,
    }, (apiVersion) => encodeDescribeAclsRequest(apiVersion, { filter }));
    const response = decodeDescribeAclsResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode,
        `Kafka DescribeAcls failed: ${response.errorMessage ?? errorName}`);
    }
    return response;
  }

  /** @internal */
  async describeClientQuotas(
    request: KafkaDescribeClientQuotasRequest,
  ): Promise<KafkaDescribeClientQuotasResponse> {
    const result = await this.api.requestAdminBrokerWithVersion(describeClientQuotasApiKey, {
      minimum: clientQuotasMinVersion,
      maximum: clientQuotasMaxVersion,
    }, (apiVersion) => encodeDescribeClientQuotasRequest(apiVersion, request));
    const response = decodeDescribeClientQuotasResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode,
        `Kafka DescribeClientQuotas failed: ${response.errorMessage ?? errorName}`);
    }
    return response;
  }

  /** @internal */
  async alterClientQuotas(request: KafkaAlterClientQuotasRequest): Promise<KafkaAlterClientQuotasResponse> {
    const result = await this.api.requestAdminBrokerWithVersion(alterClientQuotasApiKey, {
      minimum: clientQuotasMinVersion,
      maximum: clientQuotasMaxVersion,
    }, (apiVersion) => encodeAlterClientQuotasRequest(apiVersion, request));
    return decodeAlterClientQuotasResponse(result.apiVersion, result.response.body);
  }

  /** @internal */
  async createAcls(options: KafkaCreateAclsOptions): Promise<KafkaCreateAclsResponse> {
    const result = await this.api.requestAdminBrokerWithVersion(createAclsApiKey, {
      minimum: aclsMinVersion,
      maximum: aclsMaxVersion,
    }, (apiVersion) => encodeCreateAclsRequest(apiVersion, { creations: options.creations }));
    return decodeCreateAclsResponse(result.apiVersion, result.response.body);
  }

  /** @internal */
  async deleteAcls(options: KafkaDeleteAclsOptions): Promise<KafkaDeleteAclsResponse> {
    const result = await this.api.requestAdminBrokerWithVersion(deleteAclsApiKey, {
      minimum: aclsMinVersion,
      maximum: aclsMaxVersion,
    }, (apiVersion) => encodeDeleteAclsRequest(apiVersion, { filters: options.filters }));
    return decodeDeleteAclsResponse(result.apiVersion, result.response.body);
  }

  /** @internal */
  async updateFeatures(options: KafkaUpdateFeaturesOptions): Promise<KafkaUpdateFeaturesResponse> {
    const response = await this.updateFeaturesWithResults(options);
    const failedFeature = response.results.find(({ errorCode }) => errorCode !== 0);
    if (failedFeature) {
      const errorName = this.api.brokerErrorNames.get(failedFeature.errorCode) ?? `Kafka error ${failedFeature.errorCode}`;
      throw new KafkaBrokerError(failedFeature.errorCode,
        `Kafka UpdateFeatures failed for ${failedFeature.feature}: ${failedFeature.errorMessage ?? errorName}`);
    }
    return response;
  }

  /** @internal */
  async updateFeaturesWithResults(options: KafkaUpdateFeaturesOptions): Promise<KafkaUpdateFeaturesResponse> {
    const result = await this.api.requestAdminBrokerWithVersion(updateFeaturesApiKey, {
      minimum: 0,
      maximum: updateFeaturesMaxVersion,
    }, (apiVersion) => encodeUpdateFeaturesRequest(apiVersion, {
      timeoutMs: options.timeoutMs ?? this.api.requestTimeoutMs,
      featureUpdates: options.featureUpdates,
      validateOnly: options.validateOnly ?? false,
    }));
    const response = decodeUpdateFeaturesResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode,
        `Kafka UpdateFeatures failed: ${response.errorMessage ?? errorName}`);
    }
    if (response.results.length === 0 && options.featureUpdates.length > 0) {
      return {
        ...response,
        results: options.featureUpdates.map(({ feature }) => ({ feature, errorCode: 0, errorMessage: null })),
      };
    }
    return response;
  }

  /** @internal */
  async describeUserScramCredentials(
    users?: readonly string[],
  ): Promise<KafkaDescribeUserScramCredentialsResponse> {
    const result = await this.api.requestAdminBrokerWithVersion(describeUserScramCredentialsApiKey, {
      minimum: 0,
      maximum: 0,
    }, () => encodeDescribeUserScramCredentialsRequest(0, { users: users ?? null }));
    const response = decodeDescribeUserScramCredentialsResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode,
        `Kafka DescribeUserScramCredentials failed: ${response.errorMessage ?? errorName}`);
    }
    return response;
  }

  /** @internal */
  async alterUserScramCredentials(
    options: KafkaAlterUserScramCredentialsOptions,
  ): Promise<KafkaAlterUserScramCredentialsResponse> {
    const deletions = (options.deletions ?? []).map(({ name, mechanism }) => ({
      name,
      mechanism: this.api.scramMechanismId(mechanism),
    }));
    const upsertions = [];
    for (const upsertion of options.upsertions ?? []) {
      this.api.validateScramCredentialInput(upsertion);
      const iterations = upsertion.iterations ?? 4_096;
      const salt = randomBytes(32);
      const mechanism = this.api.scramMechanismId(upsertion.mechanism);
      const saltedPassword = await this.api.deriveScramSaltedPassword(upsertion.password, salt, iterations, mechanism);
      upsertions.push({
        name: upsertion.name,
        mechanism,
        iterations,
        salt,
        saltedPassword,
      });
    }
    let body: Uint8Array;
    try {
      body = encodeAlterUserScramCredentialsRequest(0, { deletions, upsertions });
    } finally {
      for (const upsertion of upsertions) {
        upsertion.saltedPassword.fill(0);
      }
    }
    try {
      const result = await this.api.requestAdminBrokerWithVersion(alterUserScramCredentialsApiKey, {
        minimum: 0,
        maximum: 0,
      }, () => body);
      return decodeAlterUserScramCredentialsResponse(result.apiVersion, result.response.body);
    } finally {
      body.fill(0);
    }
  }

  /** @internal */
  async createDelegationToken(
    request: KafkaCreateDelegationTokenRequest,
  ): Promise<KafkaCreateDelegationTokenResponse> {
    const result = await this.api.requestAdminBrokerWithVersion(createDelegationTokenApiKey, {
      minimum: createDelegationTokenMinVersion,
      maximum: createDelegationTokenMaxVersion,
    }, (apiVersion) => {
      if (apiVersion < 3 &&
        (request.ownerPrincipalType != null || request.ownerPrincipalName != null)) {
        throw new KafkaProtocolError('Creating a delegation token for another owner requires CreateDelegationToken API version 3 or newer');
      }
      return encodeCreateDelegationTokenRequest(apiVersion, request);
    });
    const response = decodeCreateDelegationTokenResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode, `Kafka CreateDelegationToken failed: ${errorName}`);
    }
    return response;
  }

  /** @internal */
  async renewDelegationToken(
    request: KafkaRenewDelegationTokenRequest,
  ): Promise<KafkaRenewDelegationTokenResponse> {
    const result = await this.api.requestAdminBrokerWithVersion(renewDelegationTokenApiKey, {
      minimum: renewDelegationTokenMinVersion,
      maximum: renewDelegationTokenMaxVersion,
    }, (apiVersion) => encodeRenewDelegationTokenRequest(apiVersion, request));
    const response = decodeRenewDelegationTokenResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode, `Kafka RenewDelegationToken failed: ${errorName}`);
    }
    return response;
  }

  /** @internal */
  async expireDelegationToken(
    request: KafkaExpireDelegationTokenRequest,
  ): Promise<KafkaExpireDelegationTokenResponse> {
    const result = await this.api.requestAdminBrokerWithVersion(expireDelegationTokenApiKey, {
      minimum: expireDelegationTokenMinVersion,
      maximum: expireDelegationTokenMaxVersion,
    }, (apiVersion) => encodeExpireDelegationTokenRequest(apiVersion, request));
    const response = decodeExpireDelegationTokenResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode, `Kafka ExpireDelegationToken failed: ${errorName}`);
    }
    return response;
  }

  /** @internal */
  async describeDelegationTokens(
    request: KafkaDescribeDelegationTokenRequest = { owners: null },
  ): Promise<KafkaDescribeDelegationTokenResponse> {
    const result = await this.api.requestAdminBrokerWithVersion(describeDelegationTokenApiKey, {
      minimum: describeDelegationTokenMinVersion,
      maximum: describeDelegationTokenMaxVersion,
    }, (apiVersion) => encodeDescribeDelegationTokenRequest(apiVersion, request));
    const response = decodeDescribeDelegationTokenResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode, `Kafka DescribeDelegationToken failed: ${errorName}`);
    }
    return response;
  }

  /** @internal */
  async listGroups(options: KafkaListGroupsOptions = {}): Promise<readonly KafkaListedGroup[]> {
    const metadata = await this.api.fetchMetadata();
    const groupsById = new Map<string, KafkaListedGroup>();
    await Promise.all(metadata.brokers.map(async (broker) => {
      const { response, apiVersion } = await this.api.requestBrokerWithVersion(
        broker,
        listGroupsApiKey,
        { minimum: 0, maximum: 5 },
        (version) => encodeListGroupsRequest(version, options),
      );
      const result = decodeListGroupsResponse(apiVersion, response.body);
      if (result.errorCode !== 0) {
        const errorName = this.api.brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
        throw new KafkaBrokerError(result.errorCode, `Kafka ListGroups failed: ${errorName}`);
      }
      for (const group of result.groups) {
        groupsById.set(group.groupId, group);
      }
    }));
    return [...groupsById.values()].sort((left, right) => left.groupId.localeCompare(right.groupId));
  }

  /** @internal */
  async consumerGroupHeartbeat(
    request: KafkaConsumerGroupHeartbeatRequest,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    if (!request.groupId) {
      throw new KafkaProtocolError('Kafka consumer group ID must not be empty');
    }
    const lookupResponse = await this.api.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(request.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(lookup.errorCode, `Kafka consumer group coordinator lookup failed: ${errorName}`);
    }
    const { response, apiVersion } = await this.api.requestBrokerWithVersion(
      lookup.coordinator,
      consumerGroupHeartbeatApiKey,
      { minimum: 0, maximum: 1 },
      (version) => encodeConsumerGroupHeartbeatRequest(version, request),
    );
    return decodeConsumerGroupHeartbeatResponse(apiVersion, response.body);
  }

  /** @internal */
  async shareGroupHeartbeat(
    request: KafkaShareGroupHeartbeatRequest,
  ): Promise<KafkaShareGroupHeartbeatResponse> {
    if (!request.groupId) {
      throw new KafkaProtocolError('Kafka share group ID must not be empty');
    }
    const lookupResponse = await this.api.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(request.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(lookup.errorCode, `Kafka share group coordinator lookup failed: ${errorName}`);
    }
    const { response, apiVersion } = await this.api.requestBrokerWithVersion(
      lookup.coordinator,
      shareGroupHeartbeatApiKey,
      { minimum: 1, maximum: 1 },
      (version) => encodeShareGroupHeartbeatRequest(version, request),
    );
    return decodeShareGroupHeartbeatResponse(apiVersion, response.body);
  }

  /** @internal */
  async streamsGroupHeartbeat(
    request: KafkaStreamsGroupHeartbeatRequest,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    if (!request.groupId) {
      throw new KafkaProtocolError('Kafka streams group ID must not be empty');
    }
    const lookupResponse = await this.api.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(request.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(lookup.errorCode, `Kafka streams group coordinator lookup failed: ${errorName}`);
    }
    const { response, apiVersion } = await this.api.requestBrokerWithVersion(
      lookup.coordinator,
      streamsGroupHeartbeatApiKey,
      { minimum: 0, maximum: 1 },
      (version) => encodeStreamsGroupHeartbeatRequest(version, request),
    );
    return decodeStreamsGroupHeartbeatResponse(apiVersion, response.body);
  }

  /** @internal */
  async streamsGroupTopologyDescriptionUpdate(
    request: KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  ): Promise<KafkaStreamsGroupTopologyDescriptionUpdateResponse> {
    if (!request.groupId) {
      throw new KafkaProtocolError('Kafka streams group ID must not be empty');
    }
    const lookupResponse = await this.api.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(request.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(lookup.errorCode, `Kafka streams group coordinator lookup failed: ${errorName}`);
    }
    const { response, apiVersion } = await this.api.requestBrokerWithVersion(
      lookup.coordinator,
      streamsGroupTopologyDescriptionUpdateApiKey,
      { minimum: 0, maximum: 0 },
      (version) => encodeStreamsGroupTopologyDescriptionUpdateRequest(version, request),
    );
    return decodeStreamsGroupTopologyDescriptionUpdateResponse(apiVersion, response.body);
  }

  /** @internal */
  async describeShareGroups(
    options: KafkaShareGroupDescribeRequest,
  ): Promise<readonly KafkaDescribedShareGroup[]> {
    if (options.groupIds.length === 0) {
      return [];
    }
    const groupsByCoordinator = new Map<number, {
      readonly coordinator: KafkaCoordinator;
      readonly groupIds: string[];
    }>();
    await Promise.all(options.groupIds.map(async (groupId) => {
      const lookupResponse = await this.api.requestBootstrapBroker(
        findCoordinatorApiKey,
        { minimum: 1, maximum: 1 },
        encodeFindCoordinatorRequestV1(groupId, 0),
      );
      const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
      if (lookup.errorCode !== 0) {
        const errorName = this.api.brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
        throw new KafkaBrokerError(lookup.errorCode, `Kafka share group coordinator lookup failed: ${errorName}`);
      }
      const entry = groupsByCoordinator.get(lookup.coordinator.nodeId) ?? {
        coordinator: lookup.coordinator,
        groupIds: [],
      };
      entry.groupIds.push(groupId);
      groupsByCoordinator.set(lookup.coordinator.nodeId, entry);
    }));

    const described = new Map<string, KafkaDescribedShareGroup>();
    await Promise.all([...groupsByCoordinator.values()].map(async ({ coordinator, groupIds }) => {
      const requestOptions: KafkaShareGroupDescribeRequest = {
        groupIds,
        ...(options.includeAuthorizedOperations === undefined
          ? {}
          : { includeAuthorizedOperations: options.includeAuthorizedOperations }),
      };
      const { response, apiVersion } = await this.api.requestBrokerWithVersion(
        coordinator,
        shareGroupDescribeApiKey,
        { minimum: 1, maximum: 1 },
        (version) => encodeShareGroupDescribeRequest(version, requestOptions),
      );
      const result = decodeShareGroupDescribeResponse(apiVersion, response.body);
      for (const group of result.groups) {
        described.set(group.groupId, group);
      }
    }));
    return options.groupIds.map((groupId) => {
      const group = described.get(groupId);
      if (!group) {
        throw new KafkaProtocolError(`ShareGroupDescribe response omitted group ${groupId}`);
      }
      return group;
    });
  }

  /** @internal */
  async describeShareGroupOffsets(
    request: KafkaDescribeShareGroupOffsetsRequest,
  ): Promise<KafkaDescribeShareGroupOffsetsResponse> {
    return describeShareGroupOffsets(this.api, request);
  }

  /** @internal */
  async alterShareGroupOffsets(
    request: KafkaAlterShareGroupOffsetsRequest,
  ): Promise<KafkaAlterShareGroupOffsetsResponse> {
    if (!request.groupId) {
      throw new KafkaProtocolError('Kafka share group ID must not be empty');
    }
    const lookupResponse = await this.api.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(request.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(lookup.errorCode, `Kafka share group coordinator lookup failed: ${errorName}`);
    }
    const { response, apiVersion } = await this.api.requestBrokerWithVersion(
      lookup.coordinator,
      alterShareGroupOffsetsApiKey,
      { minimum: 0, maximum: 0 },
      (version) => encodeAlterShareGroupOffsetsRequest(version, request),
    );
    return decodeAlterShareGroupOffsetsResponse(apiVersion, response.body);
  }

  /** @internal */
  async deleteShareGroupOffsets(
    request: KafkaDeleteShareGroupOffsetsRequest,
  ): Promise<KafkaDeleteShareGroupOffsetsResponse> {
    if (!request.groupId) {
      throw new KafkaProtocolError('Kafka share group ID must not be empty');
    }
    const lookupResponse = await this.api.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(request.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(lookup.errorCode, `Kafka share group coordinator lookup failed: ${errorName}`);
    }
    const { response, apiVersion } = await this.api.requestBrokerWithVersion(
      lookup.coordinator,
      deleteShareGroupOffsetsApiKey,
      { minimum: 0, maximum: 0 },
      (version) => encodeDeleteShareGroupOffsetsRequest(version, request),
    );
    return decodeDeleteShareGroupOffsetsResponse(apiVersion, response.body);
  }

  /** @internal */
  async describeGroups(options: KafkaDescribeGroupsOptions): Promise<readonly KafkaDescribedGroup[]> {
    if (options.groupIds.length === 0) {
      return [];
    }
    const groupsByCoordinator = new Map<number, {
      readonly coordinator: KafkaCoordinator;
      readonly groupIds: string[];
    }>();
    await Promise.all(options.groupIds.map(async (groupId) => {
      const lookupResponse = await this.api.requestBootstrapBroker(
        findCoordinatorApiKey,
        { minimum: 1, maximum: 1 },
        encodeFindCoordinatorRequestV1(groupId, 0),
      );
      const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
      if (lookup.errorCode !== 0) {
        const errorName = this.api.brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
        throw new KafkaBrokerError(lookup.errorCode, `Kafka group coordinator lookup failed: ${errorName}`);
      }
      const entry = groupsByCoordinator.get(lookup.coordinator.nodeId) ?? {
        coordinator: lookup.coordinator,
        groupIds: [],
      };
      entry.groupIds.push(groupId);
      groupsByCoordinator.set(lookup.coordinator.nodeId, entry);
    }));

    const described = new Map<string, KafkaDescribedGroup>();
    await Promise.all([...groupsByCoordinator.values()].map(async ({ coordinator, groupIds }) => {
      const { response, apiVersion } = await this.api.requestBrokerWithVersion(
        coordinator,
        describeGroupsApiKey,
        { minimum: 0, maximum: 6 },
        (version) => encodeDescribeGroupsRequest(version, {
          groupIds,
          ...(options.includeAuthorizedOperations === undefined
            ? {}
            : { includeAuthorizedOperations: options.includeAuthorizedOperations }),
        }),
      );
      const result = decodeDescribeGroupsResponse(apiVersion, response.body);
      for (const group of result.groups) {
        described.set(group.groupId, group);
      }
    }));
    return options.groupIds.map((groupId) => {
      const group = described.get(groupId);
      if (!group) {
        throw new KafkaProtocolError(`DescribeGroups response omitted group ${groupId}`);
      }
      return group;
    });
  }

  /** @internal */
  async describeConsumerGroups(
    options: KafkaDescribeConsumerGroupsOptions,
  ): Promise<readonly KafkaDescribedConsumerGroup[]> {
    if (options.groupIds.length === 0) {
      return [];
    }
    const groupsByCoordinator = new Map<number, {
      readonly coordinator: KafkaCoordinator;
      readonly groupIds: string[];
    }>();
    await Promise.all(options.groupIds.map(async (groupId) => {
      const lookupResponse = await this.api.requestBootstrapBroker(
        findCoordinatorApiKey,
        { minimum: 1, maximum: 1 },
        encodeFindCoordinatorRequestV1(groupId, 0),
      );
      const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
      if (lookup.errorCode !== 0) {
        const errorName = this.api.brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
        throw new KafkaBrokerError(lookup.errorCode, `Kafka consumer group coordinator lookup failed: ${errorName}`);
      }
      const entry = groupsByCoordinator.get(lookup.coordinator.nodeId) ?? {
        coordinator: lookup.coordinator,
        groupIds: [],
      };
      entry.groupIds.push(groupId);
      groupsByCoordinator.set(lookup.coordinator.nodeId, entry);
    }));

    const described = new Map<string, KafkaDescribedConsumerGroup>();
    await Promise.all([...groupsByCoordinator.values()].map(async ({ coordinator, groupIds }) => {
      const { response, apiVersion } = await this.api.requestBrokerWithVersion(
        coordinator,
        consumerGroupDescribeApiKey,
        { minimum: 0, maximum: 1 },
        (version) => encodeConsumerGroupDescribeRequest(version, {
          groupIds,
          ...(options.includeAuthorizedOperations === undefined
            ? {}
            : { includeAuthorizedOperations: options.includeAuthorizedOperations }),
        }),
      );
      const result: KafkaConsumerGroupDescribeResponse = decodeConsumerGroupDescribeResponse(apiVersion, response.body);
      for (const group of result.groups) {
        described.set(group.groupId, group);
      }
    }));
    return options.groupIds.map((groupId) => {
      const group = described.get(groupId);
      if (!group) {
        throw new KafkaProtocolError(`ConsumerGroupDescribe response omitted group ${groupId}`);
      }
      return group;
    });
  }

  /** @internal */
  async describeStreamsGroups(
    options: KafkaDescribeStreamsGroupsOptions,
  ): Promise<readonly KafkaStreamsGroupDescribedGroup[]> {
    if (options.groupIds.length === 0) {
      return [];
    }
    const groupsByCoordinator = new Map<number, {
      readonly coordinator: KafkaCoordinator;
      readonly groupIds: string[];
    }>();
    await Promise.all(options.groupIds.map(async (groupId) => {
      const lookupResponse = await this.api.requestBootstrapBroker(
        findCoordinatorApiKey,
        { minimum: 1, maximum: 1 },
        encodeFindCoordinatorRequestV1(groupId, 0),
      );
      const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
      if (lookup.errorCode !== 0) {
        const errorName = this.api.brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
        throw new KafkaBrokerError(lookup.errorCode, `Kafka streams group coordinator lookup failed: ${errorName}`);
      }
      const entry = groupsByCoordinator.get(lookup.coordinator.nodeId) ?? {
        coordinator: lookup.coordinator,
        groupIds: [],
      };
      entry.groupIds.push(groupId);
      groupsByCoordinator.set(lookup.coordinator.nodeId, entry);
    }));

    const described = new Map<string, KafkaStreamsGroupDescribedGroup>();
    await Promise.all([...groupsByCoordinator.values()].map(async ({ coordinator, groupIds }) => {
      const request: KafkaStreamsGroupDescribeRequest = {
        groupIds,
        includeAuthorizedOperations: options.includeAuthorizedOperations ?? false,
        ...(options.includeTopologyDescription === undefined
          ? {}
          : { includeTopologyDescription: options.includeTopologyDescription }),
      };
      const { response, apiVersion } = await this.api.requestBrokerWithVersion(
        coordinator,
        streamsGroupDescribeApiKey,
        {
          minimum: options.includeTopologyDescription ? 1 : 0,
          maximum: 1,
        },
        (version) => encodeStreamsGroupDescribeRequest(version, request),
      );
      const result = decodeStreamsGroupDescribeResponse(apiVersion, response.body);
      for (const group of result.groups) {
        described.set(group.groupId, group);
      }
    }));
    return options.groupIds.map((groupId) => {
      const group = described.get(groupId);
      if (!group) {
        throw new KafkaProtocolError(`StreamsGroupDescribe response omitted group ${groupId}`);
      }
      return group;
    });
  }

  /** @internal */
  async deleteGroups(options: KafkaDeleteGroupsOptions): Promise<readonly KafkaDeletedGroup[]> {
    const groupIds = [...new Set(options.groupIds)];
    if (groupIds.length === 0) {
      return [];
    }
    const groupsByCoordinator = new Map<number, {
      readonly coordinator: KafkaCoordinator;
      readonly groupIds: string[];
    }>();
    const results = new Map<string, KafkaDeletedGroup>();
    await Promise.all(groupIds.map(async (groupId) => {
      const lookupResponse = await this.api.requestBootstrapBroker(
        findCoordinatorApiKey,
        { minimum: 1, maximum: 1 },
        encodeFindCoordinatorRequestV1(groupId, 0),
      );
      const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
      if (lookup.errorCode !== 0) {
        results.set(groupId, { groupId, errorCode: lookup.errorCode });
        return;
      }
      const entry = groupsByCoordinator.get(lookup.coordinator.nodeId) ?? {
        coordinator: lookup.coordinator,
        groupIds: [],
      };
      entry.groupIds.push(groupId);
      groupsByCoordinator.set(lookup.coordinator.nodeId, entry);
    }));

    await Promise.all([...groupsByCoordinator.values()].map(async ({ coordinator, groupIds: coordinatorGroupIds }) => {
      const { response, apiVersion } = await this.api.requestBrokerWithVersion(
        coordinator,
        deleteGroupsApiKey,
        { minimum: 0, maximum: 3 },
        (version) => encodeDeleteGroupsRequest(version, { groupIds: coordinatorGroupIds }),
      );
      const decoded = decodeDeleteGroupsResponse(apiVersion, response.body);
      for (const result of decoded.results) {
        results.set(result.groupId, result);
      }
    }));
    return groupIds.map((groupId) => results.get(groupId) ?? {
      groupId,
      errorCode: 15,
    });
  }

  /** @internal */
  async removeMembersFromConsumerGroup(options: KafkaRemoveGroupMembersOptions): Promise<KafkaLeaveGroupResponse> {
    if (options.groupId.length === 0 || options.members.length === 0) {
      throw new KafkaProtocolError('Consumer group member removal requires a group ID and at least one member');
    }
    const memberIds = new Set<string>();
    for (const member of options.members) {
      if (member.memberId.length === 0 || memberIds.has(member.memberId)) {
        throw new KafkaProtocolError('Consumer group member removal contains an empty or duplicate member ID');
      }
      memberIds.add(member.memberId);
    }
    const coordinator = await this.findGroupCoordinator(options.groupId, 'member removal');
    const { response, apiVersion } = await this.api.requestBrokerWithVersion(
      coordinator,
      leaveGroupApiKey,
      { minimum: 3, maximum: 5 },
      (version) => encodeLeaveGroupRequest(version, {
        groupId: options.groupId,
        members: options.members,
      }),
    );
    return decodeLeaveGroupResponse(apiVersion, response.body);
  }

  /** @internal */
  async deleteShareGroups(options: KafkaDeleteGroupsOptions): Promise<readonly KafkaDeletedGroup[]> {
    return this.deleteGroups(options);
  }

  /** @internal */
  async deleteOffsets(options: KafkaDeleteOffsetsOptions): Promise<KafkaOffsetDeleteResponse> {
    if (options.groupId.length === 0) {
      return { errorCode: 24, throttleTimeMs: 0, topics: [] };
    }
    const lookupResponse = await this.api.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(options.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      return { errorCode: lookup.errorCode, throttleTimeMs: lookup.throttleTimeMs, topics: [] };
    }
    const response = await this.api.requestBroker(
      lookup.coordinator,
      offsetDeleteApiKey,
      { minimum: offsetDeleteApiVersion, maximum: offsetDeleteApiVersion },
      encodeOffsetDeleteRequestV0(options),
    );
    return decodeOffsetDeleteResponseV0(response.body);
  }

  /** @internal */
  async fetchGroupOffsets(options: KafkaFetchGroupOffsetsOptions): Promise<KafkaOffsetFetchResponse> {
    if (!options.groupId) {
      throw new KafkaProtocolError('Kafka consumer group ID must not be empty');
    }
    const coordinator = await this.findGroupCoordinator(options.groupId, 'offset fetch');
    const { response, apiVersion } = await this.api.requestBrokerWithVersion(
      coordinator,
      offsetFetchApiKey,
      { minimum: 2, maximum: 7 },
      (version) => encodeOffsetFetchRequest(version, {
        groupId: options.groupId,
        topics: null,
        requireStable: version >= 7,
      }),
    );
    return decodeOffsetFetchResponse(apiVersion, response.body);
  }

  /** @internal */
  async alterGroupOffsets(options: KafkaAlterGroupOffsetsOptions): Promise<KafkaOffsetCommitResponse> {
    if (!options.groupId) {
      throw new KafkaProtocolError('Kafka consumer group ID must not be empty');
    }
    if (options.topics.length === 0) {
      return { throttleTimeMs: 0, topics: [] };
    }
    const seenTopics = new Set<string>();
    for (const topic of options.topics) {
      if (!topic.name || topic.topicId !== undefined || seenTopics.has(topic.name) || topic.partitions.length === 0) {
        throw new KafkaProtocolError('Kafka group offset alteration requires unique topic names and non-empty partitions');
      }
      seenTopics.add(topic.name);
      const seenPartitions = new Set<number>();
      for (const partition of topic.partitions) {
        if (!Number.isSafeInteger(partition.partitionIndex) || partition.partitionIndex < 0 ||
          partition.partitionIndex > 0x7fff_ffff || partition.committedOffset < 0n ||
          partition.committedOffset > 0x7fff_ffff_ffff_ffffn || seenPartitions.has(partition.partitionIndex)) {
          throw new KafkaProtocolError(`Kafka group offset alteration contains an invalid or duplicate partition for ${topic.name}`);
        }
        const leaderEpoch = partition.committedLeaderEpoch ?? -1;
        if (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < -1 || leaderEpoch > 0x7fff_ffff) {
          throw new KafkaProtocolError(`Kafka group offset alteration contains an invalid leader epoch for ${topic.name}`);
        }
        if (partition.committedMetadata !== undefined && partition.committedMetadata !== null &&
          typeof partition.committedMetadata !== 'string') {
          throw new KafkaProtocolError(`Kafka group offset alteration contains invalid metadata for ${topic.name}`);
        }
        seenPartitions.add(partition.partitionIndex);
      }
    }
    const coordinator = await this.findGroupCoordinator(options.groupId, 'offset alteration');
    const { response, apiVersion } = await this.api.requestBrokerWithVersion(
      coordinator,
      offsetCommitApiKey,
      { minimum: 2, maximum: 7 },
      (version) => encodeOffsetCommitRequest(version, {
        groupId: options.groupId,
        generationId: -1,
        memberId: '',
        groupInstanceId: null,
        topics: options.topics,
      }),
    );
    return decodeOffsetCommitResponse(apiVersion, response.body);
  }

  private async findGroupCoordinator(groupId: string, operation: string): Promise<KafkaCoordinator> {
    const lookupResponse = await this.api.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(lookup.errorCode) ?? `Kafka error ${lookup.errorCode}`;
      throw new KafkaBrokerError(
        lookup.errorCode,
        `Kafka group coordinator lookup failed during ${operation}: ${errorName}`,
      );
    }
    return lookup.coordinator;
  }

  /** @internal */
  async listConfigResources(
    request: KafkaListConfigResourcesRequest = {},
  ): Promise<KafkaListConfigResourcesResponse> {
    const result = await this.api.requestAdminBrokerWithVersion(listConfigResourcesApiKey, {
      minimum: listConfigResourcesMinVersion,
      maximum: listConfigResourcesMaxVersion,
    }, (apiVersion) => encodeListConfigResourcesRequest(apiVersion, request));
    const response = decodeListConfigResourcesResponse(result.apiVersion, result.response.body);
    if (response.errorCode !== 0) {
      const errorName = this.api.brokerErrorNames.get(response.errorCode) ?? `Kafka error ${response.errorCode}`;
      throw new KafkaBrokerError(response.errorCode, `Kafka ListConfigResources failed: ${errorName}`);
    }
    return response;
  }

  /** @internal */
  async getTelemetrySubscriptions(
    request: KafkaGetTelemetrySubscriptionsRequest,
  ): Promise<KafkaGetTelemetrySubscriptionsResponse> {
    const response = await this.api.requestBootstrapBroker(
      getTelemetrySubscriptionsApiKey,
      { minimum: getTelemetrySubscriptionsMinVersion, maximum: getTelemetrySubscriptionsMaxVersion },
      encodeGetTelemetrySubscriptionsRequest(0, request),
    );
    return decodeGetTelemetrySubscriptionsResponse(0, response.body);
  }

  /** @internal */
  async pushTelemetry(request: KafkaPushTelemetryRequest): Promise<KafkaPushTelemetryResponse> {
    const response = await this.api.requestBootstrapBroker(
      pushTelemetryApiKey,
      { minimum: pushTelemetryMinVersion, maximum: pushTelemetryMaxVersion },
      encodePushTelemetryRequest(0, request),
    );
    return decodePushTelemetryResponse(0, response.body);
  }

  /** @internal */
  async describeConfigs(options: KafkaDescribeConfigsOptions): Promise<KafkaDescribeConfigsResponse> {
    const request: KafkaDescribeConfigsRequest = {
      resources: options.resources.map((resource) => ({
        resourceType: resource.resourceType,
        resourceName: resource.resourceName,
        configurationKeys: resource.configurationKeys ?? null,
      })),
      includeSynonyms: options.includeSynonyms ?? false,
      includeDocumentation: options.includeDocumentation ?? false,
    };
    const brokerResourceResponse = await describeConfigsWithBrokerResources(this.api, request);
    if (brokerResourceResponse !== null) {
      return brokerResourceResponse;
    }
    const result = await this.api.requestAdminBrokerWithVersion(describeConfigsApiKey, {
      minimum: describeConfigsMinVersion,
      maximum: describeConfigsMaxVersion,
    }, (apiVersion) => encodeDescribeConfigsRequest(apiVersion, request));
    return decodeDescribeConfigsResponse(result.apiVersion, result.response.body);
  }

  /** @internal */
  async incrementalAlterConfigs(
    options: KafkaIncrementalAlterConfigsOptions,
  ): Promise<KafkaIncrementalAlterConfigsResponse> {
    const request: KafkaIncrementalAlterConfigsRequest = {
      resources: options.resources,
      validateOnly: options.validateOnly ?? false,
    };
    const brokerLoggerResponse = await incrementalAlterConfigsWithBrokerLoggers(this.api, request);
    if (brokerLoggerResponse !== null) {
      return brokerLoggerResponse;
    }
    const result = await this.api.requestAdminBrokerWithVersion(incrementalAlterConfigsApiKey, {
      minimum: incrementalAlterConfigsMinVersion,
      maximum: incrementalAlterConfigsMaxVersion,
    }, (apiVersion) => encodeIncrementalAlterConfigsRequest(apiVersion, request));
    return decodeIncrementalAlterConfigsResponse(result.apiVersion, result.response.body);
  }

  /** @internal */
  async alterConfigs(options: KafkaAlterConfigsOptions): Promise<KafkaAlterConfigsResponse> {
    const request: KafkaAlterConfigsRequest = {
      resources: options.resources,
      validateOnly: options.validateOnly ?? false,
    };
    const result = await this.api.requestAdminBrokerWithVersion(alterConfigsApiKey, {
      minimum: alterConfigsMinVersion,
      maximum: alterConfigsMaxVersion,
    }, (apiVersion) => encodeAlterConfigsRequest(apiVersion, request));
    return decodeAlterConfigsResponse(result.apiVersion, result.response.body);
  }
}
