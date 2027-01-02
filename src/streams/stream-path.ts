import type { KafkaStreamsSerde } from './serde.js';
import type { KafkaStreamsOperation } from './streams-types.js';

export interface KafkaStreamsPath {
  readonly sourceTopics: readonly string[];
  readonly sourceTopicPatterns?: readonly string[];
  readonly sourceGroupId?: number;
  readonly sourceKeySerde: KafkaStreamsSerde<unknown>;
  readonly sourceValueSerde: KafkaStreamsSerde<unknown>;
  readonly operations: readonly KafkaStreamsOperation[];
  readonly keyPartitioned: boolean;
}
