import type { KafkaStreamsOperation, KafkaStreamsPath } from './streams-builder.js';

export function sourceTopicsForPaths(paths: readonly KafkaStreamsPath[]): readonly string[] {
  return [...new Set(paths.flatMap(({ sourceTopics }) => sourceTopics))];
}

export function sourceTopicPatternsForPaths(paths: readonly KafkaStreamsPath[]): readonly string[] {
  return [...new Set(paths.flatMap(({ sourceTopicPatterns = [] }) => sourceTopicPatterns))];
}

export function appendOperationToPaths(
  paths: readonly KafkaStreamsPath[],
  operation: KafkaStreamsOperation,
  preservesKeyPartitioning: boolean,
): KafkaStreamsPath[] {
  return paths.map((path) => ({
    ...path,
    operations: [...path.operations, paths.length > 1 ? { ...operation } : operation],
    keyPartitioned: path.keyPartitioned && preservesKeyPartitioning,
  }));
}
