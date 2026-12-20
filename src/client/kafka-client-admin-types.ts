import type {
  KafkaAbortAdminTransactionOptions,
  KafkaAclFilter,
  KafkaAddRaftVoterRequest,
  KafkaAlterClientQuotasRequest,
  KafkaAlterClientQuotasResponse,
  KafkaAlterConfigsResponse,
  KafkaAlterPartitionReassignmentsResponse,
  KafkaAlterShareGroupOffsetsRequest,
  KafkaAlterShareGroupOffsetsResponse,
  KafkaAlterUserScramCredentialsResponse,
  KafkaApiVersionsResponse,
  KafkaConsumerGroupHeartbeatRequest,
  KafkaConsumerGroupHeartbeatResponse,
  KafkaControllerRegistrationRequest,
  KafkaCreateAclsResponse,
  KafkaCreateDelegationTokenRequest,
  KafkaCreateDelegationTokenResponse,
  KafkaCreatePartitionsResponse,
  KafkaCreateTopicsResponse,
  KafkaDeleteAclsResponse,
  KafkaDeleteShareGroupOffsetsRequest,
  KafkaDeleteShareGroupOffsetsResponse,
  KafkaDeleteTopicsResponse,
  KafkaDeletedGroup,
  KafkaDescribeAclsResponse,
  KafkaDescribeClientQuotasRequest,
  KafkaDescribeClientQuotasResponse,
  KafkaDescribeClusterRequest,
  KafkaDescribeClusterResponse,
  KafkaDescribeConfigsResponse,
  KafkaDescribeDelegationTokenRequest,
  KafkaDescribeDelegationTokenResponse,
  KafkaDescribeProducersOptions,
  KafkaDescribeProducersResponse,
  KafkaDescribeQuorumResponse,
  KafkaDescribeShareGroupOffsetsRequest,
  KafkaDescribeShareGroupOffsetsResponse,
  KafkaDescribeTopicPartitionsRequest,
  KafkaDescribeTopicPartitionsResponse,
  KafkaDescribeTransactionsResponse,
  KafkaDescribeUserScramCredentialsResponse,
  KafkaDescribedConsumerGroup,
  KafkaDescribedGroup,
  KafkaDescribedShareGroup,
  KafkaElectLeadersResponse,
  KafkaExpireDelegationTokenRequest,
  KafkaExpireDelegationTokenResponse,
  KafkaGetTelemetrySubscriptionsRequest,
  KafkaGetTelemetrySubscriptionsResponse,
  KafkaIncrementalAlterConfigsResponse,
  KafkaLeaveGroupResponse,
  KafkaListConfigResourcesRequest,
  KafkaListConfigResourcesResponse,
  KafkaListedGroup,
  KafkaListPartitionReassignmentsResponse,
  KafkaListTransactionsResponse,
  KafkaOffsetCommitResponse,
  KafkaOffsetDeleteResponse,
  KafkaOffsetFetchResponse,
  KafkaPushTelemetryRequest,
  KafkaPushTelemetryResponse,
  KafkaRaftVoterResponse,
  KafkaRemoveRaftVoterRequest,
  KafkaRenewDelegationTokenRequest,
  KafkaRenewDelegationTokenResponse,
  KafkaShareGroupDescribeRequest,
  KafkaShareGroupHeartbeatRequest,
  KafkaShareGroupHeartbeatResponse,
  KafkaStreamsGroupDescribedGroup,
  KafkaStreamsGroupHeartbeatRequest,
  KafkaStreamsGroupHeartbeatResponse,
  KafkaStreamsGroupTopologyDescriptionUpdateRequest,
  KafkaStreamsGroupTopologyDescriptionUpdateResponse,
  KafkaUpdateFeaturesOptions,
  KafkaUpdateFeaturesResponse,
} from './kafka-client-public-types.js';
import type {
  KafkaAlterConfigsOptions,
  KafkaAlterGroupOffsetsOptions,
  KafkaAlterPartitionReassignmentsOptions,
  KafkaAlterReplicaLogDirsBrokerResponse,
  KafkaAlterReplicaLogDirsOptions,
  KafkaAlterUserScramCredentialsOptions,
  KafkaCreateAclsOptions,
  KafkaCreatePartitionsOptions,
  KafkaCreateTopicsOptions,
  KafkaDeleteAclsOptions,
  KafkaDeleteGroupsOptions,
  KafkaDeleteOffsetsOptions,
  KafkaDeleteRecordsOptions,
  KafkaDeleteRecordsResult,
  KafkaDeleteTopicsOptions,
  KafkaDescribeConfigsOptions,
  KafkaDescribeConsumerGroupsOptions,
  KafkaDescribeFeaturesOptions,
  KafkaDescribeGroupsOptions,
  KafkaDescribeLogDirsBrokerResponse,
  KafkaDescribeLogDirsOptions,
  KafkaDescribeStreamsGroupsOptions,
  KafkaDescribeTransactionsOptions,
  KafkaElectLeadersOptions,
  KafkaFetchGroupOffsetsOptions,
  KafkaIncrementalAlterConfigsOptions,
  KafkaListGroupsOptions,
  KafkaListOffsetsOptions,
  KafkaListOffsetsResult,
  KafkaListPartitionReassignmentsOptions,
  KafkaListTransactionsOptions,
  KafkaOffsetAtTimestamp,
  KafkaOffsetBounds,
  KafkaRemoveGroupMembersOptions,
} from './kafka-client-shared.js';

export interface KafkaAdminTopics {
  readonly fetchOffsetBounds: (topic: string) => Promise<readonly KafkaOffsetBounds[]>;
  readonly fetchOffsetsAtTimestamp: (topic: string, timestamp: bigint) => Promise<readonly KafkaOffsetAtTimestamp[]>;
  readonly listOffsets: (options: KafkaListOffsetsOptions) => Promise<KafkaListOffsetsResult>;
  readonly describeTopicPartitions: (request?: KafkaDescribeTopicPartitionsRequest) => Promise<KafkaDescribeTopicPartitionsResponse>;
  readonly describeProducers: (options: KafkaDescribeProducersOptions) => Promise<KafkaDescribeProducersResponse>;
  readonly describeLogDirs: (options?: KafkaDescribeLogDirsOptions) => Promise<readonly KafkaDescribeLogDirsBrokerResponse[]>;
  readonly alterReplicaLogDirs: (options: KafkaAlterReplicaLogDirsOptions) => Promise<readonly KafkaAlterReplicaLogDirsBrokerResponse[]>;
  readonly electLeaders: (options?: KafkaElectLeadersOptions) => Promise<KafkaElectLeadersResponse>;
  readonly alterPartitionReassignments: (options: KafkaAlterPartitionReassignmentsOptions) => Promise<KafkaAlterPartitionReassignmentsResponse>;
  readonly listPartitionReassignments: (options?: KafkaListPartitionReassignmentsOptions) => Promise<KafkaListPartitionReassignmentsResponse>;
  readonly deleteRecords: (options: KafkaDeleteRecordsOptions) => Promise<readonly KafkaDeleteRecordsResult[]>;
  readonly createTopics: (options: KafkaCreateTopicsOptions) => Promise<KafkaCreateTopicsResponse>;
  readonly createPartitions: (options: KafkaCreatePartitionsOptions) => Promise<KafkaCreatePartitionsResponse>;
  readonly deleteTopics: (options: KafkaDeleteTopicsOptions) => Promise<KafkaDeleteTopicsResponse>;
}

export interface KafkaAdminTransactions {
  readonly describeTransactions: (options: KafkaDescribeTransactionsOptions) => Promise<KafkaDescribeTransactionsResponse>;
  readonly listTransactions: (options?: KafkaListTransactionsOptions) => Promise<KafkaListTransactionsResponse>;
  readonly abortTransaction: (options: KafkaAbortAdminTransactionOptions) => Promise<void>;
  readonly forceTerminateTransaction: (transactionalId: string) => Promise<void>;
}

export interface KafkaAdminCluster {
  readonly describeMetadataQuorum: () => Promise<KafkaDescribeQuorumResponse>;
  readonly describeFeatures: (options?: KafkaDescribeFeaturesOptions) => Promise<KafkaApiVersionsResponse>;
  readonly addRaftVoter: (request: KafkaAddRaftVoterRequest) => Promise<KafkaRaftVoterResponse>;
  readonly removeRaftVoter: (request: KafkaRemoveRaftVoterRequest) => Promise<KafkaRaftVoterResponse>;
  readonly unregisterBroker: (brokerId: number) => Promise<void>;
  readonly registerController: (request: KafkaControllerRegistrationRequest) => Promise<void>;
  readonly unregisterController: (controllerId: number) => Promise<void>;
  readonly describeCluster: (request?: KafkaDescribeClusterRequest) => Promise<KafkaDescribeClusterResponse>;
  readonly updateFeatures: (options: KafkaUpdateFeaturesOptions) => Promise<KafkaUpdateFeaturesResponse>;
  readonly updateFeaturesWithResults: (options: KafkaUpdateFeaturesOptions) => Promise<KafkaUpdateFeaturesResponse>;
}

export interface KafkaAdminSecurity {
  readonly describeAcls: (filter: KafkaAclFilter) => Promise<KafkaDescribeAclsResponse>;
  readonly createAcls: (options: KafkaCreateAclsOptions) => Promise<KafkaCreateAclsResponse>;
  readonly deleteAcls: (options: KafkaDeleteAclsOptions) => Promise<KafkaDeleteAclsResponse>;
  readonly describeUserScramCredentials: (users?: readonly string[]) => Promise<KafkaDescribeUserScramCredentialsResponse>;
  readonly alterUserScramCredentials: (options: KafkaAlterUserScramCredentialsOptions) => Promise<KafkaAlterUserScramCredentialsResponse>;
  readonly createDelegationToken: (request: KafkaCreateDelegationTokenRequest) => Promise<KafkaCreateDelegationTokenResponse>;
  readonly renewDelegationToken: (request: KafkaRenewDelegationTokenRequest) => Promise<KafkaRenewDelegationTokenResponse>;
  readonly expireDelegationToken: (request: KafkaExpireDelegationTokenRequest) => Promise<KafkaExpireDelegationTokenResponse>;
  readonly describeDelegationTokens: (request?: KafkaDescribeDelegationTokenRequest) => Promise<KafkaDescribeDelegationTokenResponse>;
}

export interface KafkaAdminQuotas {
  readonly describeClientQuotas: (request: KafkaDescribeClientQuotasRequest) => Promise<KafkaDescribeClientQuotasResponse>;
  readonly alterClientQuotas: (request: KafkaAlterClientQuotasRequest) => Promise<KafkaAlterClientQuotasResponse>;
}

export interface KafkaAdminGroups {
  readonly listGroups: (options?: KafkaListGroupsOptions) => Promise<readonly KafkaListedGroup[]>;
  readonly consumerGroupHeartbeat: (request: KafkaConsumerGroupHeartbeatRequest) => Promise<KafkaConsumerGroupHeartbeatResponse>;
  readonly shareGroupHeartbeat: (request: KafkaShareGroupHeartbeatRequest) => Promise<KafkaShareGroupHeartbeatResponse>;
  readonly streamsGroupHeartbeat: (request: KafkaStreamsGroupHeartbeatRequest) => Promise<KafkaStreamsGroupHeartbeatResponse>;
  readonly streamsGroupTopologyDescriptionUpdate: (request: KafkaStreamsGroupTopologyDescriptionUpdateRequest) => Promise<KafkaStreamsGroupTopologyDescriptionUpdateResponse>;
  readonly describeShareGroups: (options: KafkaShareGroupDescribeRequest) => Promise<readonly KafkaDescribedShareGroup[]>;
  readonly describeShareGroupOffsets: (request: KafkaDescribeShareGroupOffsetsRequest) => Promise<KafkaDescribeShareGroupOffsetsResponse>;
  readonly alterShareGroupOffsets: (request: KafkaAlterShareGroupOffsetsRequest) => Promise<KafkaAlterShareGroupOffsetsResponse>;
  readonly deleteShareGroupOffsets: (request: KafkaDeleteShareGroupOffsetsRequest) => Promise<KafkaDeleteShareGroupOffsetsResponse>;
  readonly describeGroups: (options: KafkaDescribeGroupsOptions) => Promise<readonly KafkaDescribedGroup[]>;
  readonly describeConsumerGroups: (options: KafkaDescribeConsumerGroupsOptions) => Promise<readonly KafkaDescribedConsumerGroup[]>;
  readonly describeStreamsGroups: (options: KafkaDescribeStreamsGroupsOptions) => Promise<readonly KafkaStreamsGroupDescribedGroup[]>;
  readonly deleteGroups: (options: KafkaDeleteGroupsOptions) => Promise<readonly KafkaDeletedGroup[]>;
  readonly removeMembersFromConsumerGroup: (options: KafkaRemoveGroupMembersOptions) => Promise<KafkaLeaveGroupResponse>;
  readonly deleteShareGroups: (options: KafkaDeleteGroupsOptions) => Promise<readonly KafkaDeletedGroup[]>;
  readonly deleteOffsets: (options: KafkaDeleteOffsetsOptions) => Promise<KafkaOffsetDeleteResponse>;
  readonly fetchOffsets: (options: KafkaFetchGroupOffsetsOptions) => Promise<KafkaOffsetFetchResponse>;
  readonly alterOffsets: (options: KafkaAlterGroupOffsetsOptions) => Promise<KafkaOffsetCommitResponse>;
}

export interface KafkaAdminConfigs {
  readonly listConfigResources: (request?: KafkaListConfigResourcesRequest) => Promise<KafkaListConfigResourcesResponse>;
  readonly describeConfigs: (options: KafkaDescribeConfigsOptions) => Promise<KafkaDescribeConfigsResponse>;
  readonly incrementalAlterConfigs: (options: KafkaIncrementalAlterConfigsOptions) => Promise<KafkaIncrementalAlterConfigsResponse>;
  readonly alterConfigs: (options: KafkaAlterConfigsOptions) => Promise<KafkaAlterConfigsResponse>;
}

export interface KafkaAdminTelemetry {
  readonly getSubscriptions: (request: KafkaGetTelemetrySubscriptionsRequest) => Promise<KafkaGetTelemetrySubscriptionsResponse>;
  readonly push: (request: KafkaPushTelemetryRequest) => Promise<KafkaPushTelemetryResponse>;
}

export interface KafkaAdminClient {
  readonly topics: KafkaAdminTopics;
  readonly transactions: KafkaAdminTransactions;
  readonly cluster: KafkaAdminCluster;
  readonly security: KafkaAdminSecurity;
  readonly quotas: KafkaAdminQuotas;
  readonly groups: KafkaAdminGroups;
  readonly configs: KafkaAdminConfigs;
  readonly telemetry: KafkaAdminTelemetry;
}
