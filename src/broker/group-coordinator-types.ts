import type {
  KafkaShareGroupStateDeletion,
  KafkaShareGroupStateDeletionResult,
  KafkaShareGroupStateInitialization,
  KafkaShareGroupStateInitializationResult,
} from './share-group-coordinator.js';
import type { KafkaConsumerGroupMigrationPolicy } from './consumer-group-migration.js';
import type { KafkaStreamsGroupTopologyDescription } from '../protocol/streams-group.js';
import type { KafkaStreamsGroupTaskAssignor } from './streams-group-assignor.js';

export interface KafkaCoordinatorAddress {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
}

export interface KafkaGroupCoordinatorOptions {
  readonly offsetsTopicReplicationFactor?: number;
  readonly offsetsTopicPartitions?: number;
  readonly initialRebalanceDelayMs?: number;
  readonly consumerHeartbeatIntervalMs?: number;
  readonly consumerSessionTimeoutMs?: number;
  readonly consumerAssignors?: readonly ('uniform' | 'range')[];
  readonly consumerRackAwareAssignmentEnabled?: boolean;
  readonly consumerMaxGroupSize?: number;
  readonly classicGroupMaxSize?: number;
  readonly consumerGroupMigrationPolicy?: KafkaConsumerGroupMigrationPolicy;
  readonly shareGroupHeartbeatIntervalMs?: number;
  readonly shareGroupSessionTimeoutMs?: number;
  readonly shareGroupMaxSize?: number;
  readonly streamsGroupHeartbeatIntervalMs?: number;
  readonly streamsGroupSessionTimeoutMs?: number;
  readonly streamsGroupMaxSize?: number;
  readonly streamsGroupInternalTopicCreationTimeoutMs?: number;
  readonly streamsGroupDefaultReplicationFactor?: number;
  readonly streamsGroupAssignors?: readonly KafkaStreamsGroupTaskAssignor[];
  readonly streamsGroupNumStandbyReplicas?: number;
  readonly streamsGroupMaxStandbyReplicas?: number;
  readonly streamsGroupRackAwareAssignmentTags?: readonly string[];
  readonly streamsGroupTopologyDescriptionPlugin?: KafkaStreamsGroupTopologyDescriptionPlugin;
  readonly initializeShareGroupState?: (
    groupId: string,
    partitions: readonly KafkaShareGroupStateInitialization[],
  ) => Promise<readonly KafkaShareGroupStateInitializationResult[]>;
  readonly alterShareGroupOffsetsState?: (
    groupId: string,
    partitions: readonly KafkaShareGroupStateInitialization[],
  ) => Promise<readonly KafkaShareGroupStateInitializationResult[]>;
  readonly deleteShareGroupOffsetsState?: (
    groupId: string,
    partitions: readonly KafkaShareGroupStateDeletion[],
  ) => Promise<readonly KafkaShareGroupStateDeletionResult[]>;
}

export interface KafkaStreamsGroupTopologyDescriptionPlugin {
  setTopology(
    groupId: string,
    topologyEpoch: number,
    description: KafkaStreamsGroupTopologyDescription,
  ): Promise<void>;
  getTopology(groupId: string, topologyEpoch: number): Promise<KafkaStreamsGroupTopologyDescription | null>;
  deleteTopology(groupId: string): Promise<void>;
}
