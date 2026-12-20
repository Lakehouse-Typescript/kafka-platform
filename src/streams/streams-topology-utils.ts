import type { KafkaStreamsOperation, KafkaStreamsPath } from './streams-builder.js';
import type { KafkaStreamsSerde } from './serde.js';
import type { KafkaStreamsStateStore, KafkaStreamsTopologyBranch } from './streams-types.js';

export function isStateBranchCovered(
  branch: KafkaStreamsTopologyBranch,
  branches: readonly KafkaStreamsTopologyBranch[],
): boolean {
  return branches.some((existing) =>
    existing.sourceGroupId === branch.sourceGroupId &&
    existing.sourceTopics.length === branch.sourceTopics.length &&
    existing.sourceTopics.every((topic, index) => topic === branch.sourceTopics[index]) &&
    (existing.sourceTopicPatterns ?? []).length === (branch.sourceTopicPatterns ?? []).length &&
    (existing.sourceTopicPatterns ?? []).every((pattern, index) => pattern === branch.sourceTopicPatterns?.[index]) &&
    branch.operations.every((operation, index) => operation === existing.operations[index]));
}

export function stateBranchForPath(
  path: KafkaStreamsPath,
  keySerde: KafkaStreamsSerde<unknown>,
  valueSerde: KafkaStreamsSerde<unknown>,
): KafkaStreamsTopologyBranch {
  return {
    sourceTopics: path.sourceTopics,
    sourceTopicPatterns: path.sourceTopicPatterns ?? [],
    ...(path.sourceGroupId === undefined ? {} : { sourceGroupId: path.sourceGroupId }),
    sourceKeySerde: path.sourceKeySerde,
    sourceValueSerde: path.sourceValueSerde,
    operations: path.operations,
    sinkTopic: null,
    sinkKeySerde: keySerde,
    sinkValueSerde: valueSerde,
  };
}

export function stateStoreForPaths(paths: readonly KafkaStreamsPath[]): KafkaStreamsStateStore | undefined {
  for (const path of paths) {
    for (let index = path.operations.length - 1; index >= 0; index -= 1) {
      const operation = path.operations[index]!;
      if (operation.kind === 'aggregate' || operation.kind === 'windowed-aggregate' ||
        operation.kind === 'table-update' || operation.kind === 'table-transform') {
        return operation.stateStore;
      }
      if (operation.kind === 'table-table-join') {
        return operation.resultStateStore;
      }
    }
  }
  return undefined;
}

export function requiresWindowJoinRepartition(
  paths: readonly KafkaStreamsPath[],
  sourceTopics: readonly string[],
  sourceTopicPatterns: readonly string[],
  keySerdeChanged: boolean,
  hasExplicitPartitionCount: boolean,
): boolean {
  return sourceTopicPatterns.length > 0 || paths.length !== 1 || sourceTopics.length !== 1 ||
    paths.some((path) => !path.keyPartitioned) || keySerdeChanged || hasExplicitPartitionCount;
}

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
