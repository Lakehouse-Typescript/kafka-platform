import type { KafkaDescribeProducersRequest } from '../protocol/describe-producers.js';

export interface KafkaDescribeProducersOptions extends KafkaDescribeProducersRequest {
  readonly brokerId?: number;
}

export interface KafkaAbortAdminTransactionOptions {
  readonly topic: string;
  readonly partition: number;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly coordinatorEpoch: number;
}

export type { KafkaTLSOptions } from '../network/kafka-connection.js';
export type { KafkaApiVersion, KafkaApiVersionsResponse } from '../protocol/api-versions.js';
export type {
  KafkaCreatePartitionsRequestTopic,
  KafkaCreatePartitionsResponse,
  KafkaCreateTopicsRequestTopic,
  KafkaCreateTopicsResponse,
  KafkaDeleteTopicsResponse,
} from '../protocol/admin.js';
export type { KafkaAclBinding, KafkaAclFilter, KafkaCreateAclsResponse, KafkaDeleteAclsResponse, KafkaDescribeAclsResponse } from '../protocol/acl.js';
export type { KafkaAlterClientQuotasRequest, KafkaAlterClientQuotasResponse, KafkaDescribeClientQuotasRequest, KafkaDescribeClientQuotasResponse } from '../protocol/client-quotas.js';
export type { KafkaListConfigResourcesRequest, KafkaListConfigResourcesResponse } from '../protocol/config-resources.js';
export type { KafkaAlterConfigsResponse, KafkaDescribeConfigsResponse, KafkaIncrementalAlterConfigsResponse } from '../protocol/configs.js';
export type { KafkaConsumerGroupHeartbeatRequest, KafkaConsumerGroupHeartbeatResponse } from '../protocol/consumer-group.js';
export type { KafkaDescribedConsumerGroup } from '../protocol/consumer-group-admin.js';
export type { KafkaConsumerSubscriptionDetails, KafkaLeaveGroupResponse, KafkaTopicPartitions } from '../protocol/consumer.js';
export type { KafkaControllerRegistrationRequest } from '../protocol/controller-lifecycle.js';
export type { KafkaCreateDelegationTokenRequest, KafkaCreateDelegationTokenResponse, KafkaDescribeDelegationTokenRequest, KafkaDescribeDelegationTokenResponse, KafkaExpireDelegationTokenRequest, KafkaExpireDelegationTokenResponse, KafkaRenewDelegationTokenRequest, KafkaRenewDelegationTokenResponse } from '../protocol/delegation-token.js';
export type { KafkaDescribeClusterRequest, KafkaDescribeClusterResponse } from '../protocol/describe-cluster.js';
export type { KafkaDescribeProducersRequest, KafkaDescribeProducersResponse } from '../protocol/describe-producers.js';
export type { KafkaDescribeQuorumResponse } from '../protocol/describe-quorum.js';
export type { KafkaElectLeadersResponse } from '../protocol/elect-leaders.js';
export type { KafkaDeletedGroup, KafkaDescribedGroup, KafkaListedGroup } from '../protocol/group-admin.js';
export type { KafkaListOffsetsResponse } from '../protocol/list-offsets.js';
export type { KafkaBroker, KafkaMetadata, KafkaMetadataTopicInput, KafkaMetadataTopicQuery, KafkaPartitionMetadata, KafkaTopicMetadata } from '../protocol/metadata.js';
export type { KafkaOffsetCommitResponse, KafkaOffsetFetchResponse } from '../protocol/offset.js';
export type { KafkaOffsetDeleteResponse } from '../protocol/offset-admin.js';
export type { KafkaAlterPartitionReassignmentsRequest, KafkaAlterPartitionReassignmentsResponse, KafkaListPartitionReassignmentsRequest, KafkaListPartitionReassignmentsResponse } from '../protocol/partition-reassignments.js';
export type { KafkaCompressionCodec, KafkaProduceMessage, KafkaRecordHeader } from '../protocol/produce.js';
export type { KafkaAddRaftVoterRequest, KafkaRaftVoterResponse, KafkaRemoveRaftVoterRequest } from '../protocol/raft-voters.js';
export type { KafkaAlterUserScramCredentialsResponse, KafkaDescribeUserScramCredentialsResponse } from '../protocol/scram-admin.js';
export type { KafkaDescribedShareGroup, KafkaShareGroupDescribeRequest, KafkaShareGroupHeartbeatRequest, KafkaShareGroupHeartbeatResponse } from '../protocol/share.js';
export type { KafkaAlterShareGroupOffsetsRequest, KafkaAlterShareGroupOffsetsResponse, KafkaDeleteShareGroupOffsetsRequest, KafkaDeleteShareGroupOffsetsResponse, KafkaDescribeShareGroupOffsetsRequest, KafkaDescribeShareGroupOffsetsResponse } from '../protocol/share-offsets.js';
export type { KafkaStreamsGroupDescribedGroup, KafkaStreamsGroupHeartbeatRequest, KafkaStreamsGroupHeartbeatResponse, KafkaStreamsGroupTopologyDescriptionUpdateRequest, KafkaStreamsGroupTopologyDescriptionUpdateResponse } from '../protocol/streams-group.js';
export type { KafkaGetTelemetrySubscriptionsRequest, KafkaGetTelemetrySubscriptionsResponse, KafkaPushTelemetryRequest, KafkaPushTelemetryResponse } from '../protocol/telemetry.js';
export type { KafkaDescribeTopicPartitionsRequest, KafkaDescribeTopicPartitionsResponse } from '../protocol/topic-partitions.js';
export type { KafkaDescribeTransactionsRequest, KafkaDescribeTransactionsResponse, KafkaListTransactionsRequest, KafkaListTransactionsResponse } from '../protocol/transaction-admin.js';
export type { KafkaUpdateFeaturesOptions, KafkaUpdateFeaturesResponse } from '../protocol/update-features.js';
