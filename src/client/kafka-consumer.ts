import { KafkaConsumerFetch } from './kafka-consumer-fetch.js';
export type { KafkaAutoOffsetReset, KafkaConsumerOptions, KafkaConsumerPartitionAssignmentStrategy, KafkaConsumerPollOptions, KafkaConsumerMetadataOptions, KafkaConsumerRebalanceCallback, KafkaConsumerRebalanceListener, KafkaConsumerGroupMetadata, KafkaConsumerPartition, KafkaConsumerOffset, KafkaConsumerCommittedOffset, KafkaConsumerOffsetTimestampQuery, KafkaConsumerOffsetTimestamp, KafkaConsumerOffsetCommit, KafkaConsumerHeader, KafkaConsumerRecord } from './kafka-consumer-shared.js';

export class KafkaConsumer extends KafkaConsumerFetch {}
