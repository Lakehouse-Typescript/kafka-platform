import { type KafkaUpdateFeaturesOptions, type KafkaUpdateFeaturesResponse } from '../protocol/update-features.js';
import { isAbsolute } from 'node:path';
import { kafkaErrorNames as brokerErrorNames } from '../protocol/error-codes.js';
import { requestHeaderVersionForApi as requestHeaderVersion, responseHeaderVersionForApi as responseHeaderVersion } from '../protocol/frame.js';
import { negotiateApiVersion, type KafkaApiVersion, type KafkaApiVersionsResponse } from '../protocol/api-versions.js';
import { decodeDescribeClusterResponse, describeClusterApiKey, describeClusterBrokerEndpoint, describeClusterControllerEndpoint, describeClusterMaxVersion, describeClusterMinVersion, encodeDescribeClusterRequest, type KafkaDescribeClusterRequest, type KafkaDescribeClusterResponse } from '../protocol/describe-cluster.js';
import { decodeDescribeProducersResponse, describeProducersApiKey, encodeDescribeProducersRequest, type KafkaDescribeProducersResponse } from '../protocol/describe-producers.js';
import { decodeDescribeTopicPartitionsResponse, describeTopicPartitionsApiKey, encodeDescribeTopicPartitionsRequest, type KafkaDescribeTopicPartitionsRequest, type KafkaDescribeTopicPartitionsResponse } from '../protocol/topic-partitions.js';
import { decodeDescribeLogDirsResponse, describeLogDirsApiKey, describeLogDirsMaxVersion, describeLogDirsMinVersion, encodeDescribeLogDirsRequest } from '../protocol/log-dirs.js';
import { alterReplicaLogDirsApiKey, alterReplicaLogDirsMaxVersion, alterReplicaLogDirsMinVersion, decodeAlterReplicaLogDirsResponse, encodeAlterReplicaLogDirsRequest } from '../protocol/alter-replica-log-dirs.js';
import { decodeElectLeadersResponse, electLeadersApiKey, electLeadersMaxVersion, electLeadersMinVersion, encodeElectLeadersRequest, preferredLeaderElection, uncleanLeaderElection, type KafkaElectLeadersResponse } from '../protocol/elect-leaders.js';
import { alterPartitionReassignmentsApiKey, alterPartitionReassignmentsMaxVersion, alterPartitionReassignmentsMinVersion, decodeAlterPartitionReassignmentsResponse, decodeListPartitionReassignmentsResponse, encodeAlterPartitionReassignmentsRequest, encodeListPartitionReassignmentsRequest, listPartitionReassignmentsApiKey, listPartitionReassignmentsMaxVersion, listPartitionReassignmentsMinVersion, type KafkaAlterPartitionReassignmentsResponse, type KafkaListPartitionReassignmentsResponse } from '../protocol/partition-reassignments.js';
import { decodeListTransactionsResponse, encodeListTransactionsRequest, listTransactionsApiKey, listTransactionsMaxVersion, listTransactionsMinVersion, type KafkaListTransactionsResponse } from '../protocol/transaction-admin.js';
import { decodeDescribeQuorumResponse, describeQuorumApiKey, describeQuorumMaxVersion, describeQuorumMinVersion, encodeDescribeQuorumRequest, type KafkaDescribeQuorumResponse } from '../protocol/describe-quorum.js';
import { decodeUnregisterBrokerResponse, encodeUnregisterBrokerRequest, unregisterBrokerApiKey, unregisterBrokerMaxVersion } from '../protocol/broker-lifecycle.js';
import { decodeControllerLifecycleResponse, encodeControllerRegistrationRequest, encodeUnregisterControllerRequest, controllerRegistrationApiKey, controllerRegistrationMaxVersion, unregisterControllerApiKey, unregisterControllerMaxVersion, type KafkaControllerRegistrationRequest } from '../protocol/controller-lifecycle.js';
import { addRaftVoterApiKey, addRaftVoterMaxVersion, decodeAddRaftVoterResponse, decodeRemoveRaftVoterResponse, encodeAddRaftVoterRequest, encodeRemoveRaftVoterRequest, removeRaftVoterApiKey, removeRaftVoterMaxVersion, type KafkaAddRaftVoterRequest, type KafkaAddRaftVoterResponse, type KafkaRemoveRaftVoterRequest, type KafkaRemoveRaftVoterResponse } from '../protocol/raft-voters.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import type { KafkaConnection } from '../network/kafka-connection.js';
import { type KafkaCreateDelegationTokenRequest, type KafkaCreateDelegationTokenResponse, type KafkaDescribeDelegationTokenRequest, type KafkaDescribeDelegationTokenResponse, type KafkaExpireDelegationTokenRequest, type KafkaExpireDelegationTokenResponse, type KafkaRenewDelegationTokenRequest, type KafkaRenewDelegationTokenResponse } from '../protocol/delegation-token.js';
import { type KafkaConsumerGroupHeartbeatRequest, type KafkaConsumerGroupHeartbeatResponse } from '../protocol/consumer-group.js';
import { type KafkaDescribedConsumerGroup } from '../protocol/consumer-group-admin.js';
import { type KafkaShareGroupDescribeRequest, type KafkaShareGroupHeartbeatRequest, type KafkaShareGroupHeartbeatResponse, type KafkaDescribedShareGroup } from '../protocol/share.js';
import { type KafkaStreamsGroupHeartbeatRequest, type KafkaStreamsGroupHeartbeatResponse, type KafkaStreamsGroupDescribedGroup, type KafkaStreamsGroupTopologyDescriptionUpdateRequest, type KafkaStreamsGroupTopologyDescriptionUpdateResponse } from '../protocol/streams-group.js';
import { type KafkaAlterShareGroupOffsetsRequest, type KafkaAlterShareGroupOffsetsResponse, type KafkaDeleteShareGroupOffsetsRequest, type KafkaDeleteShareGroupOffsetsResponse, type KafkaDescribeShareGroupOffsetsRequest, type KafkaDescribeShareGroupOffsetsResponse } from '../protocol/share-offsets.js';
import { type KafkaCreatePartitionsResponse, type KafkaCreateTopicsResponse, type KafkaDeleteTopicsResponse } from '../protocol/admin.js';
import { type KafkaDescribeConfigsResponse, type KafkaAlterConfigsResponse, type KafkaIncrementalAlterConfigsResponse } from '../protocol/configs.js';
import { type KafkaListConfigResourcesRequest, type KafkaListConfigResourcesResponse } from '../protocol/config-resources.js';
import { type KafkaGetTelemetrySubscriptionsRequest, type KafkaGetTelemetrySubscriptionsResponse, type KafkaPushTelemetryRequest, type KafkaPushTelemetryResponse } from '../protocol/telemetry.js';
import { type KafkaAlterUserScramCredentialsResponse, type KafkaDescribeUserScramCredentialsResponse } from '../protocol/scram-admin.js';
import { type KafkaAclFilter, type KafkaCreateAclsResponse, type KafkaDeleteAclsResponse, type KafkaDescribeAclsResponse } from '../protocol/acl.js';
import { type KafkaAlterClientQuotasRequest, type KafkaAlterClientQuotasResponse, type KafkaDescribeClientQuotasRequest, type KafkaDescribeClientQuotasResponse } from '../protocol/client-quotas.js';
import { type KafkaDeletedGroup, type KafkaDescribedGroup, type KafkaListedGroup } from '../protocol/group-admin.js';
import { type KafkaLeaveGroupResponse } from '../protocol/consumer.js';
import { type KafkaOffsetDeleteResponse } from '../protocol/offset-admin.js';
import type { KafkaAlterConfigsOptions, KafkaAlterGroupOffsetsOptions, KafkaAlterReplicaLogDirsBrokerResponse, KafkaAlterReplicaLogDirsOptions, KafkaAlterPartitionReassignmentsOptions, KafkaAlterUserScramCredentialsOptions, KafkaCreateAclsOptions, KafkaCreatePartitionsOptions, KafkaCreateTopicsOptions, KafkaDeleteAclsOptions, KafkaDeleteGroupsOptions, KafkaDeleteOffsetsOptions, KafkaDeleteRecordsOptions, KafkaDeleteRecordsResult, KafkaDeleteTopicsOptions, KafkaDescribeConfigsOptions, KafkaDescribeConsumerGroupsOptions, KafkaDescribeFeaturesOptions, KafkaDescribeGroupsOptions, KafkaDescribeLogDirsBrokerResponse, KafkaDescribeLogDirsOptions, KafkaDescribeStreamsGroupsOptions, KafkaElectLeadersOptions, KafkaFetchGroupOffsetsOptions, KafkaIncrementalAlterConfigsOptions, KafkaListGroupsOptions, KafkaListOffsetsOptions, KafkaListOffsetsResult, KafkaListPartitionReassignmentsOptions, KafkaListTransactionsOptions, KafkaOffsetAtTimestamp, KafkaOffsetBounds, KafkaRemoveGroupMembersOptions } from './kafka-client-shared.js';
import { describeKafkaFeatures } from './kafka-controller-admin-api.js';
import { KafkaClientProducer } from './kafka-client-producer.js';
import type { KafkaDescribeProducersOptions } from './kafka-client-public-types.js';

export abstract class KafkaClientAdmin extends KafkaClientProducer {
  /** @internal */
  async describeFeatures(request: KafkaDescribeFeaturesOptions = {}): Promise<KafkaApiVersionsResponse> {
    if (request.endpointType !== undefined && request.endpointType !== 1 && request.endpointType !== 2) {
      throw new KafkaProtocolError('DescribeFeatures endpointType must select brokers or controllers');
    }
    const useControllerEndpoint = request.endpointType === describeClusterControllerEndpoint;
    let connection: KafkaConnection;
    let apiVersions: readonly KafkaApiVersion[];
    if (useControllerEndpoint) {
      const controllerConnection = await this.connectionForControllerBootstrap();
      connection = controllerConnection.connection;
      apiVersions = controllerConnection.apiVersions;
    } else {
      await this.connect();
      if (!this.connection) {
        throw new KafkaTransportError('Kafka bootstrap connection is unavailable');
      }
      connection = this.connection;
      apiVersions = this.apiVersionList;
    }
    return describeKafkaFeatures(connection, apiVersions);
  }

  /** @internal */
  async deleteRecords(options: KafkaDeleteRecordsOptions): Promise<readonly KafkaDeleteRecordsResult[]> {
    return this.adminApi.deleteRecords(options);
  }

  /** @internal */
  async fetchOffsetBounds(topic: string): Promise<readonly KafkaOffsetBounds[]> {
    return this.adminApi.fetchOffsetBounds(topic);
  }

  /** @internal */
  async fetchOffsetsAtTimestamp(topic: string, timestamp: bigint): Promise<readonly KafkaOffsetAtTimestamp[]> {
    return this.adminApi.fetchOffsetsAtTimestamp(topic, timestamp);
  }

  /** @internal */
  async listOffsets(options: KafkaListOffsetsOptions): Promise<KafkaListOffsetsResult> {
    return this.adminApi.listOffsets(options);
  }

  /** @internal */
  async createTopics(options: KafkaCreateTopicsOptions): Promise<KafkaCreateTopicsResponse> {
    return this.adminApi.createTopics(options);
  }

  /** @internal */
  async createPartitions(
    options: KafkaCreatePartitionsOptions,
  ): Promise<KafkaCreatePartitionsResponse> {
    return this.adminApi.createPartitions(options);
  }

  /** @internal */
  async deleteTopics(options: KafkaDeleteTopicsOptions): Promise<KafkaDeleteTopicsResponse> {
    return this.adminApi.deleteTopics(options);
  }

  /** @internal */
  async describeAcls(filter: KafkaAclFilter): Promise<KafkaDescribeAclsResponse> {
    return this.adminApi.describeAcls(filter);
  }

  /** @internal */
  async describeClientQuotas(
    request: KafkaDescribeClientQuotasRequest,
  ): Promise<KafkaDescribeClientQuotasResponse> {
    return this.adminApi.describeClientQuotas(request);
  }

  /** @internal */
  async alterClientQuotas(request: KafkaAlterClientQuotasRequest): Promise<KafkaAlterClientQuotasResponse> {
    return this.adminApi.alterClientQuotas(request);
  }

  /** @internal */
  async createAcls(options: KafkaCreateAclsOptions): Promise<KafkaCreateAclsResponse> {
    return this.adminApi.createAcls(options);
  }

  /** @internal */
  async deleteAcls(options: KafkaDeleteAclsOptions): Promise<KafkaDeleteAclsResponse> {
    return this.adminApi.deleteAcls(options);
  }

  /** @internal */
  async updateFeatures(options: KafkaUpdateFeaturesOptions): Promise<KafkaUpdateFeaturesResponse> {
    return this.adminApi.updateFeatures(options);
  }

  /** @internal */
  async updateFeaturesWithResults(options: KafkaUpdateFeaturesOptions): Promise<KafkaUpdateFeaturesResponse> {
    return this.adminApi.updateFeaturesWithResults(options);
  }

  /** @internal */
  async describeUserScramCredentials(
    users?: readonly string[],
  ): Promise<KafkaDescribeUserScramCredentialsResponse> {
    return this.adminApi.describeUserScramCredentials(users);
  }

  /** @internal */
  async alterUserScramCredentials(
    options: KafkaAlterUserScramCredentialsOptions,
  ): Promise<KafkaAlterUserScramCredentialsResponse> {
    return this.adminApi.alterUserScramCredentials(options);
  }

  /** @internal */
  async createDelegationToken(
    request: KafkaCreateDelegationTokenRequest,
  ): Promise<KafkaCreateDelegationTokenResponse> {
    return this.adminApi.createDelegationToken(request);
  }

  /** @internal */
  async renewDelegationToken(
    request: KafkaRenewDelegationTokenRequest,
  ): Promise<KafkaRenewDelegationTokenResponse> {
    return this.adminApi.renewDelegationToken(request);
  }

  /** @internal */
  async expireDelegationToken(
    request: KafkaExpireDelegationTokenRequest,
  ): Promise<KafkaExpireDelegationTokenResponse> {
    return this.adminApi.expireDelegationToken(request);
  }

  /** @internal */
  async describeDelegationTokens(
    request: KafkaDescribeDelegationTokenRequest = { owners: null },
  ): Promise<KafkaDescribeDelegationTokenResponse> {
    return this.adminApi.describeDelegationTokens(request);
  }

  /** @internal */
  async listGroups(options: KafkaListGroupsOptions = {}): Promise<readonly KafkaListedGroup[]> {
    return this.adminApi.listGroups(options);
  }

  /** @internal */
  async consumerGroupHeartbeat(
    request: KafkaConsumerGroupHeartbeatRequest,
  ): Promise<KafkaConsumerGroupHeartbeatResponse> {
    return this.adminApi.consumerGroupHeartbeat(request);
  }

  /** @internal */
  async shareGroupHeartbeat(
    request: KafkaShareGroupHeartbeatRequest,
  ): Promise<KafkaShareGroupHeartbeatResponse> {
    return this.adminApi.shareGroupHeartbeat(request);
  }

  /** @internal */
  async streamsGroupHeartbeat(
    request: KafkaStreamsGroupHeartbeatRequest,
  ): Promise<KafkaStreamsGroupHeartbeatResponse> {
    return this.adminApi.streamsGroupHeartbeat(request);
  }

  /** @internal */
  async streamsGroupTopologyDescriptionUpdate(
    request: KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  ): Promise<KafkaStreamsGroupTopologyDescriptionUpdateResponse> {
    return this.adminApi.streamsGroupTopologyDescriptionUpdate(request);
  }

  /** @internal */
  async describeShareGroups(
    options: KafkaShareGroupDescribeRequest,
  ): Promise<readonly KafkaDescribedShareGroup[]> {
    return this.adminApi.describeShareGroups(options);
  }

  /** @internal */
  async describeShareGroupOffsets(
    request: KafkaDescribeShareGroupOffsetsRequest,
  ): Promise<KafkaDescribeShareGroupOffsetsResponse> {
    return this.adminApi.describeShareGroupOffsets(request);
  }

  /** @internal */
  async alterShareGroupOffsets(
    request: KafkaAlterShareGroupOffsetsRequest,
  ): Promise<KafkaAlterShareGroupOffsetsResponse> {
    return this.adminApi.alterShareGroupOffsets(request);
  }

  /** @internal */
  async deleteShareGroupOffsets(
    request: KafkaDeleteShareGroupOffsetsRequest,
  ): Promise<KafkaDeleteShareGroupOffsetsResponse> {
    return this.adminApi.deleteShareGroupOffsets(request);
  }

  /** @internal */
  async describeGroups(options: KafkaDescribeGroupsOptions): Promise<readonly KafkaDescribedGroup[]> {
    return this.adminApi.describeGroups(options);
  }

  /** @internal */
  async describeConsumerGroups(
    options: KafkaDescribeConsumerGroupsOptions,
  ): Promise<readonly KafkaDescribedConsumerGroup[]> {
    return this.adminApi.describeConsumerGroups(options);
  }

  /** @internal */
  async describeStreamsGroups(
    options: KafkaDescribeStreamsGroupsOptions,
  ): Promise<readonly KafkaStreamsGroupDescribedGroup[]> {
    return this.adminApi.describeStreamsGroups(options);
  }

  /** @internal */
  async deleteGroups(options: KafkaDeleteGroupsOptions): Promise<readonly KafkaDeletedGroup[]> {
    return this.adminApi.deleteGroups(options);
  }

  /** @internal */
  async removeMembersFromConsumerGroup(options: KafkaRemoveGroupMembersOptions): Promise<KafkaLeaveGroupResponse> {
    return this.adminApi.removeMembersFromConsumerGroup(options);
  }

  /** @internal */
  async deleteShareGroups(options: KafkaDeleteGroupsOptions): Promise<readonly KafkaDeletedGroup[]> {
    return this.adminApi.deleteShareGroups(options);
  }

  /** @internal */
  async deleteOffsets(options: KafkaDeleteOffsetsOptions): Promise<KafkaOffsetDeleteResponse> {
    return this.adminApi.deleteOffsets(options);
  }

  /** @internal */
  async fetchGroupOffsets(options: KafkaFetchGroupOffsetsOptions) {
    return this.adminApi.fetchGroupOffsets(options);
  }

  /** @internal */
  async alterGroupOffsets(options: KafkaAlterGroupOffsetsOptions) {
    return this.adminApi.alterGroupOffsets(options);
  }

  /** @internal */
  async listConfigResources(
    request: KafkaListConfigResourcesRequest = {},
  ): Promise<KafkaListConfigResourcesResponse> {
    return this.adminApi.listConfigResources(request);
  }

  /** @internal */
  async getTelemetrySubscriptions(
    request: KafkaGetTelemetrySubscriptionsRequest,
  ): Promise<KafkaGetTelemetrySubscriptionsResponse> {
    return this.adminApi.getTelemetrySubscriptions(request);
  }

  /** @internal */
  async pushTelemetry(request: KafkaPushTelemetryRequest): Promise<KafkaPushTelemetryResponse> {
    return this.adminApi.pushTelemetry(request);
  }

  /** @internal */
  async describeConfigs(options: KafkaDescribeConfigsOptions): Promise<KafkaDescribeConfigsResponse> {
    return this.adminApi.describeConfigs(options);
  }

  /** @internal */
  async incrementalAlterConfigs(
    options: KafkaIncrementalAlterConfigsOptions,
  ): Promise<KafkaIncrementalAlterConfigsResponse> {
    return this.adminApi.incrementalAlterConfigs(options);
  }

  /** @internal */
  async alterConfigs(options: KafkaAlterConfigsOptions): Promise<KafkaAlterConfigsResponse> {
    return this.adminApi.alterConfigs(options);
  }
  /** @internal */
  async describeTopicPartitions(
    request: KafkaDescribeTopicPartitionsRequest = {},
  ): Promise<KafkaDescribeTopicPartitionsResponse> {
    const response = await this.requestBootstrapBroker(
      describeTopicPartitionsApiKey,
      { minimum: 0, maximum: 0 },
      encodeDescribeTopicPartitionsRequest(request),
    );
    return decodeDescribeTopicPartitionsResponse(response.body);
  }

  /** @internal */
  async describeProducers(
    request: KafkaDescribeProducersOptions,
  ): Promise<KafkaDescribeProducersResponse> {
    if (request.topics.length === 0) {
      return { throttleTimeMs: 0, topics: [] };
    }
    const metadata = await this.fetchMetadata([...new Set(request.topics.map(({ name }) => name))]);
    const metadataTopics = new Map(metadata.topics
      .filter((topic): topic is typeof topic & { readonly name: string } => topic.name !== null)
      .map((topic) => [topic.name, topic]));
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    if (request.brokerId !== undefined && (!Number.isSafeInteger(request.brokerId) ||
      request.brokerId < 0 || !brokers.has(request.brokerId))) {
      throw new KafkaProtocolError(`Kafka metadata has no address for broker ${request.brokerId}`);
    }
    const brokerRequests = new Map<number, Map<string, Set<number>>>();
    const bootstrapRequests = new Map<string, Set<number>>();
    for (const topicRequest of request.topics) {
      const topicMetadata = metadataTopics.get(topicRequest.name);
      for (const partitionIndex of topicRequest.partitionIndexes) {
        const partitionMetadata = topicMetadata?.errorCode === 0
          ? topicMetadata.partitions.find((candidate) => candidate.partitionIndex === partitionIndex &&
            candidate.errorCode === 0)
          : undefined;
        let broker = undefined;
        if (request.brokerId !== undefined) {
          broker = brokers.get(request.brokerId);
        } else if (partitionMetadata !== undefined) {
          broker = brokers.get(partitionMetadata.leaderId);
        }
        const target = broker ? brokerRequests.get(broker.nodeId) ?? new Map<string, Set<number>>() :
          bootstrapRequests;
        if (broker) {
          brokerRequests.set(broker.nodeId, target);
        }
        const partitions = target.get(topicRequest.name) ?? new Set<number>();
        partitions.add(partitionIndex);
        target.set(topicRequest.name, partitions);
      }
    }

    const results = new Map<string, Map<number, KafkaDescribeProducersResponse['topics'][number]['partitions'][number]>>();
    const record = (response: KafkaDescribeProducersResponse): void => {
      for (const topic of response.topics) {
        const partitions = results.get(topic.name) ?? new Map();
        for (const partition of topic.partitions) {
          partitions.set(partition.partitionIndex, partition);
        }
        results.set(topic.name, partitions);
      }
    };
    const encodeTopicRequests = (topics: Map<string, Set<number>>) => [...topics.entries()].map(([name, indexes]) => ({
      name,
      partitionIndexes: [...indexes],
    }));
    const brokerResults = await Promise.all([...brokerRequests.entries()].map(async ([nodeId, topics]) => {
      const broker = brokers.get(nodeId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for broker ${nodeId}`);
      }
      const { response } = await this.requestToBrokerWithVersion(
        broker,
        describeProducersApiKey,
        { minimum: 0, maximum: 0 },
        (apiVersion) => encodeDescribeProducersRequest(apiVersion, { topics: encodeTopicRequests(topics) }),
      );
      if (!response) {
        throw new KafkaProtocolError('Kafka broker did not return a DescribeProducers response');
      }
      return decodeDescribeProducersResponse(0, response.body);
    }));
    let throttleTimeMs = 0;
    for (const response of brokerResults) {
      record(response);
      throttleTimeMs = Math.max(throttleTimeMs, response.throttleTimeMs);
    }
    if (bootstrapRequests.size > 0) {
      const response = await this.requestBootstrapBroker(
        describeProducersApiKey,
        { minimum: 0, maximum: 0 },
        encodeDescribeProducersRequest(0, { topics: encodeTopicRequests(bootstrapRequests) }),
      );
      const decoded = decodeDescribeProducersResponse(0, response.body);
      record(decoded);
      throttleTimeMs = Math.max(throttleTimeMs, decoded.throttleTimeMs);
    }
    const topics = request.topics.map((topicRequest) => ({
      name: topicRequest.name,
      partitions: topicRequest.partitionIndexes.map((partitionIndex) =>
        results.get(topicRequest.name)?.get(partitionIndex) ?? {
          partitionIndex,
          errorCode: 3,
          errorMessage: null,
          activeProducers: [],
        }),
    }));
    return { throttleTimeMs, topics };
  }

  /** @internal */
  async describeLogDirs(
    request: KafkaDescribeLogDirsOptions = {},
  ): Promise<readonly KafkaDescribeLogDirsBrokerResponse[]> {
    if (request.brokerIds?.length === 0) {
      return [];
    }
    const metadata = await this.fetchMetadata();
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const brokerIds = request.brokerIds === undefined
      ? metadata.brokers.map(({ nodeId }) => nodeId)
      : [...new Set(request.brokerIds)];
    const targets = brokerIds.map((brokerId) => {
      const broker = brokers.get(brokerId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for broker ${brokerId}`);
      }
      return broker;
    });
    const results = await Promise.all(targets.map(async (broker) => {
      const { response, apiVersion } = await this.requestToBrokerWithVersion(
        broker,
        describeLogDirsApiKey,
        { minimum: describeLogDirsMinVersion, maximum: describeLogDirsMaxVersion },
        (version) => encodeDescribeLogDirsRequest(version, { topics: request.topics ?? null }),
      );
      if (!response) {
        throw new KafkaProtocolError('Kafka broker did not return a DescribeLogDirs response');
      }
      const decoded = decodeDescribeLogDirsResponse(apiVersion, response.body);
      if (decoded.errorCode !== 0) {
        const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
        throw new KafkaBrokerError(decoded.errorCode, `Kafka DescribeLogDirs failed: ${errorName}`);
      }
      return { brokerId: broker.nodeId, response: decoded };
    }));
    return results.sort((left, right) => left.brokerId - right.brokerId);
  }

  /** @internal */
  async alterReplicaLogDirs(
    request: KafkaAlterReplicaLogDirsOptions,
  ): Promise<readonly KafkaAlterReplicaLogDirsBrokerResponse[]> {
    if (request.assignments.length === 0) {
      return [];
    }
    const byBroker = new Map<number, Map<string, Map<string, Set<number>>>>();
    const requestedPaths = new Map<string, string>();
    for (const assignment of request.assignments) {
      if (!Number.isSafeInteger(assignment.brokerId) || assignment.brokerId < 0 ||
        assignment.brokerId > 0x7fff_ffff || !Number.isSafeInteger(assignment.partition) ||
        assignment.partition < 0 || assignment.partition > 0x7fff_ffff ||
        assignment.topic.length === 0 || !isAbsolute(assignment.logDir)) {
        throw new KafkaProtocolError(
          'AlterReplicaLogDirs assignments require valid broker, topic, partition, and absolute log directory values',
        );
      }
      const replicaKey = `${assignment.brokerId}\u0000${assignment.topic}\u0000${assignment.partition}`;
      const previousPath = requestedPaths.get(replicaKey);
      if (previousPath !== undefined && previousPath !== assignment.logDir) {
        throw new KafkaProtocolError('A Kafka replica cannot be assigned to multiple log directories in one request');
      }
      requestedPaths.set(replicaKey, assignment.logDir);
      const directories = byBroker.get(assignment.brokerId) ?? new Map<string, Map<string, Set<number>>>();
      byBroker.set(assignment.brokerId, directories);
      const topics = directories.get(assignment.logDir) ?? new Map<string, Set<number>>();
      directories.set(assignment.logDir, topics);
      const partitions = topics.get(assignment.topic) ?? new Set<number>();
      topics.set(assignment.topic, partitions);
      partitions.add(assignment.partition);
    }

    const metadata = await this.fetchMetadata();
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const requests = [...byBroker.entries()].map(([brokerId, directories]) => {
      const broker = brokers.get(brokerId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for broker ${brokerId}`);
      }
      const dirs = [...directories.entries()].map(([path, topics]) => ({
        path,
        topics: [...topics.entries()].map(([name, partitions]) => ({ name, partitions: [...partitions] })),
      }));
      return { broker, dirs };
    });
    const results = await Promise.all(requests.map(async ({ broker, dirs }) => {
      const { response, apiVersion } = await this.requestToBrokerWithVersion(
        broker,
        alterReplicaLogDirsApiKey,
        { minimum: alterReplicaLogDirsMinVersion, maximum: alterReplicaLogDirsMaxVersion },
        (version) => encodeAlterReplicaLogDirsRequest(version, { dirs }),
      );
      if (!response) {
        throw new KafkaProtocolError('Kafka broker did not return an AlterReplicaLogDirs response');
      }
      return { brokerId: broker.nodeId, response: decodeAlterReplicaLogDirsResponse(apiVersion, response.body) };
    }));
    return results.sort((left, right) => left.brokerId - right.brokerId);
  }

  /** @internal */
  async electLeaders(request: KafkaElectLeadersOptions = {}): Promise<KafkaElectLeadersResponse> {
    const electionType = request.electionType === 'unclean' ? uncleanLeaderElection : preferredLeaderElection;
    const timeoutMs = request.timeoutMs ?? 60_000;
    const topicPartitions = request.topicPartitions ?? null;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('ElectLeaders timeout must be a non-negative INT32');
    }
    if (topicPartitions !== null) {
      for (const topic of topicPartitions) {
        if (typeof topic.topic !== 'string' || topic.topic.length === 0 ||
          topic.partitions.some((partition) => !Number.isSafeInteger(partition) || partition < 0 ||
            partition > 0x7fff_ffff)) {
          throw new KafkaProtocolError(
            'ElectLeaders topic partitions require a topic name and non-negative INT32 partition indexes',
          );
        }
      }
    }
    const { response, apiVersion } = await this.requestAdminBrokerWithVersion(
      electLeadersApiKey,
      {
        minimum: electionType === uncleanLeaderElection ? 1 : electLeadersMinVersion,
        maximum: electLeadersMaxVersion,
      },
      (version) => encodeElectLeadersRequest(version, { electionType, topicPartitions, timeoutMs }),
    );
    const decoded = decodeElectLeadersResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode, `Kafka ElectLeaders failed: ${errorName}`);
    }
    return decoded;
  }

  /** @internal */
  async alterPartitionReassignments(
    request: KafkaAlterPartitionReassignmentsOptions,
  ): Promise<KafkaAlterPartitionReassignmentsResponse> {
    const { response, apiVersion } = await this.requestAdminBrokerWithVersion(
      alterPartitionReassignmentsApiKey,
      { minimum: alterPartitionReassignmentsMinVersion, maximum: alterPartitionReassignmentsMaxVersion },
      (version) => encodeAlterPartitionReassignmentsRequest(version, request),
    );
    const decoded = decodeAlterPartitionReassignmentsResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(
        decoded.errorCode,
        `Kafka AlterPartitionReassignments failed: ${errorName}`,
      );
    }
    return decoded;
  }

  /** @internal */
  async listPartitionReassignments(
    request: KafkaListPartitionReassignmentsOptions = {},
  ): Promise<KafkaListPartitionReassignmentsResponse> {
    const { response } = await this.requestAdminBrokerWithVersion(
      listPartitionReassignmentsApiKey,
      { minimum: listPartitionReassignmentsMinVersion, maximum: listPartitionReassignmentsMaxVersion },
      () => encodeListPartitionReassignmentsRequest(request),
    );
    const decoded = decodeListPartitionReassignmentsResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(
        decoded.errorCode,
        `Kafka ListPartitionReassignments failed: ${errorName}`,
      );
    }
    return decoded;
  }

  /** @internal */
  async listTransactions(
    request: KafkaListTransactionsOptions = {},
  ): Promise<KafkaListTransactionsResponse> {
    const metadata = await this.fetchMetadata(['__transaction_state']);
    const stateTopic = metadata.topics.find(({ name }) => name === '__transaction_state');
    const leaders = new Set((stateTopic?.errorCode === 0 ? stateTopic.partitions : [])
      .filter(({ leaderId }) => leaderId >= 0)
      .map(({ leaderId }) => leaderId));
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const targets = [...leaders].map((nodeId) => brokers.get(nodeId)).filter((broker) => broker !== undefined);
    const responses = targets.length === 0
      ? [await this.requestAdminBrokerWithVersion(
        listTransactionsApiKey,
        { minimum: listTransactionsMinVersion, maximum: listTransactionsMaxVersion },
        (version) => encodeListTransactionsRequest(version, request),
      ).then(({ response }) => decodeListTransactionsResponse(response.body))]
      : await Promise.all(targets.map(async (broker) => {
        const { response } = await this.requestToBrokerWithVersion(
          broker,
          listTransactionsApiKey,
          { minimum: listTransactionsMinVersion, maximum: listTransactionsMaxVersion },
          (version) => encodeListTransactionsRequest(version, request),
        );
        if (!response) {
          throw new KafkaProtocolError('Kafka broker did not return a ListTransactions response');
        }
        return decodeListTransactionsResponse(response.body);
      }));
    const failed = responses.find(({ errorCode }) => errorCode !== 0);
    if (failed) {
      const errorName = brokerErrorNames.get(failed.errorCode) ?? `Kafka error ${failed.errorCode}`;
      throw new KafkaBrokerError(failed.errorCode, `Kafka ListTransactions failed: ${errorName}`);
    }
    const transactionStates = new Map(responses.flatMap(({ transactionStates: states }) =>
      states.map((state) => [state.transactionalId, state] as const)));
    return {
      throttleTimeMs: responses.reduce((maximum, response) => Math.max(maximum, response.throttleTimeMs), 0),
      errorCode: 0,
      unknownStateFilters: [...new Set(responses.flatMap(({ unknownStateFilters }) => unknownStateFilters))],
      transactionStates: [...transactionStates.values()].sort((left, right) =>
        left.transactionalId.localeCompare(right.transactionalId)),
    };
  }

  /** @internal */
  async describeMetadataQuorum(): Promise<KafkaDescribeQuorumResponse> {
    const { response, apiVersion } = await this.requestAdminBrokerWithVersion(
      describeQuorumApiKey,
      { minimum: describeQuorumMinVersion, maximum: describeQuorumMaxVersion },
      (version) => encodeDescribeQuorumRequest(version, {
        topics: [{ name: '__cluster_metadata', partitions: [{ partitionIndex: 0 }] }],
      }),
    );
    const decoded = decodeDescribeQuorumResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka DescribeQuorum failed: ${decoded.errorMessage ?? errorName}`);
    }
    return decoded;
  }

  /** @internal */
  async addRaftVoter(request: KafkaAddRaftVoterRequest): Promise<KafkaAddRaftVoterResponse> {
    const { response, apiVersion } = await this.requestAdminBrokerWithVersion(
      addRaftVoterApiKey,
      { minimum: 0, maximum: addRaftVoterMaxVersion },
      (version) => encodeAddRaftVoterRequest(version, request),
    );
    const decoded = decodeAddRaftVoterResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka AddRaftVoter failed: ${decoded.errorMessage ?? errorName}`);
    }
    return decoded;
  }

  /** @internal */
  async removeRaftVoter(request: KafkaRemoveRaftVoterRequest): Promise<KafkaRemoveRaftVoterResponse> {
    const { response } = await this.requestAdminBrokerWithVersion(
      removeRaftVoterApiKey,
      { minimum: 0, maximum: removeRaftVoterMaxVersion },
      () => encodeRemoveRaftVoterRequest(request),
    );
    const decoded = decodeRemoveRaftVoterResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka RemoveRaftVoter failed: ${decoded.errorMessage ?? errorName}`);
    }
    return decoded;
  }

  /** @internal */
  async unregisterBroker(brokerId: number): Promise<void> {
    const { response } = await this.requestAdminBrokerWithVersion(
      unregisterBrokerApiKey,
      { minimum: 0, maximum: unregisterBrokerMaxVersion },
      (version) => encodeUnregisterBrokerRequest(version, { brokerId }),
    );
    const decoded = decodeUnregisterBrokerResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka UnregisterBroker failed: ${decoded.errorMessage ?? errorName}`);
    }
  }

  /** @internal */
  async registerController(request: KafkaControllerRegistrationRequest): Promise<void> {
    const controllerConnection = await this.connectionForControllerBootstrap();
    const apiVersion = negotiateApiVersion(controllerConnection.apiVersions, controllerRegistrationApiKey, {
      minimum: 0,
      maximum: controllerRegistrationMaxVersion,
    });
    const response = await controllerConnection.connection.request({
      apiKey: controllerRegistrationApiKey,
      apiVersion,
      body: encodeControllerRegistrationRequest(apiVersion, request),
      requestHeaderVersion: requestHeaderVersion(controllerRegistrationApiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(controllerRegistrationApiKey, apiVersion),
    });
    const decoded = decodeControllerLifecycleResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka ControllerRegistration failed: ${decoded.errorMessage ?? errorName}`);
    }
  }

  /** @internal */
  async unregisterController(controllerId: number): Promise<void> {
    const { response } = await this.requestAdminBrokerWithVersion(
      unregisterControllerApiKey,
      { minimum: 0, maximum: unregisterControllerMaxVersion },
      (version) => encodeUnregisterControllerRequest(version, { controllerId }),
    );
    const decoded = decodeControllerLifecycleResponse(response.body);
    if (decoded.errorCode !== 0) {
      const errorName = brokerErrorNames.get(decoded.errorCode) ?? `Kafka error ${decoded.errorCode}`;
      throw new KafkaBrokerError(decoded.errorCode,
        `Kafka UnregisterController failed: ${decoded.errorMessage ?? errorName}`);
    }
  }

  /** @internal */
  async describeCluster(
    request: KafkaDescribeClusterRequest = {},
  ): Promise<KafkaDescribeClusterResponse> {
    const endpointType = request.endpointType ?? describeClusterBrokerEndpoint;
    const useControllerEndpoint = endpointType === describeClusterControllerEndpoint;
    let connection: KafkaConnection;
    let apiVersions: readonly KafkaApiVersion[];
    if (useControllerEndpoint) {
      const controllerConnection = await this.connectionForControllerBootstrap();
      connection = controllerConnection.connection;
      apiVersions = controllerConnection.apiVersions;
    } else {
      await this.connect();
      const brokerConnection = this.connection;
      if (!brokerConnection) {
        throw new KafkaTransportError('Kafka bootstrap connection is unavailable');
      }
      connection = brokerConnection;
      apiVersions = this.apiVersionList;
    }
    const apiVersion = negotiateApiVersion(apiVersions, describeClusterApiKey, {
      minimum: describeClusterMinVersion,
      maximum: describeClusterMaxVersion,
    });
    const response = await connection.request({
      apiKey: describeClusterApiKey,
      apiVersion,
      body: encodeDescribeClusterRequest(apiVersion, request),
      requestHeaderVersion: requestHeaderVersion(describeClusterApiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersion(describeClusterApiKey, apiVersion),
    });
    const result = decodeDescribeClusterResponse(apiVersion, response.body);
    if (result.errorCode !== 0) {
      const errorName = brokerErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      throw new KafkaBrokerError(result.errorCode,
        `Kafka DescribeCluster failed: ${result.errorMessage ?? errorName}`);
    }
    return result;
  }
}
