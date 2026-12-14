import type { KafkaConsumerPartition } from '../client/kafka-consumer.js';
import type { KafkaClient } from '../client/kafka-client.js';
import { KafkaBrokerError } from '../errors.js';
import { listOffsetsLatestTimestamp } from '../protocol/list-offsets.js';
import type { KafkaStreamsGroupTaskOffset } from '../protocol/streams-group.js';
import { KafkaStreamsTaskId } from './streams-task-id.js';
import { stateStoreTopicName } from './streams-runtime-utils.js';
import type { KafkaStreamsTaskAssignmentMembership, KafkaStreamsSubtopologyMapping } from './streams-group-runtime.js';
import type { KafkaStreamsStateStore, KafkaStreamsTopology } from './streams-types.js';

export interface KafkaStreamsTaskOffsetRuntimeOptions {
  readonly applicationId: string;
  readonly topology: KafkaStreamsTopology;
  readonly mapping: KafkaStreamsSubtopologyMapping;
  readonly membership: KafkaStreamsTaskAssignmentMembership | undefined;
  readonly stateStores: readonly KafkaStreamsStateStore[];
  readonly stateStoreSourceBranches: ReadonlyMap<string, readonly KafkaStreamsTopology['branches'][number][]>;
  readonly stateStoreChangelogOffsets: Map<string, Map<number, bigint>>;
  readonly client: KafkaClient;
  readonly physicalTopicName: (topicName: string) => string;
}

export function kafkaStreamsStateStorePartitions(
  options: KafkaStreamsTaskOffsetRuntimeOptions,
  storeName: string,
  assignment: readonly KafkaConsumerPartition[],
  taskIds: ReadonlySet<string> | undefined = undefined,
): number[] {
  const stateStore = options.stateStores.find(({ name }) => name === storeName);
  if (stateStore === undefined) {
    return [];
  }
  const sourceTopic = options.physicalTopicName(stateStore.sourceTopic);
  const membership = options.membership;
  const branches = options.stateStoreSourceBranches.get(storeName);
  if (membership === undefined || branches === undefined) {
    return assignment
      .filter((partition) => partition.topic === sourceTopic)
      .map(({ partition }) => partition)
      .sort((left, right) => left - right);
  }
  const subtopologyIds = new Set(branches.flatMap((branch) => {
    const branchIndex = options.topology.branches.indexOf(branch);
    const subtopologyId = options.mapping.branchIds[branchIndex];
    return subtopologyId === undefined ? [] : [String(subtopologyId)];
  }));
  const partitions = new Set<number>();
  for (const taskId of taskIds ?? membership.assignedTaskIds) {
    const parsed = parseTaskId(taskId);
    if (parsed !== undefined && subtopologyIds.has(parsed.subtopologyId)) {
      partitions.add(parsed.partition);
    }
  }
  return [...partitions].sort((left, right) => left - right);
}

export function kafkaStreamsStateStoreTaskIds(
  options: KafkaStreamsTaskOffsetRuntimeOptions,
  storeName: string,
  taskIds: ReadonlySet<string>,
): ReadonlyMap<number, KafkaStreamsTaskId> {
  const branches = options.stateStoreSourceBranches.get(storeName);
  if (options.membership === undefined || branches === undefined) {
    return new Map();
  }
  const subtopologyIds = new Set(branches.flatMap((branch) => {
    const branchIndex = options.topology.branches.indexOf(branch);
    const subtopologyId = options.mapping.branchIds[branchIndex];
    return subtopologyId === undefined ? [] : [String(subtopologyId)];
  }));
  const result = new Map<number, KafkaStreamsTaskId>();
  for (const taskString of taskIds) {
    const taskId = KafkaStreamsTaskId.parse(taskString);
    if (subtopologyIds.has(String(taskId.subtopology))) {
      result.set(taskId.partition, taskId);
    }
  }
  return result;
}

export function kafkaStreamsLocalTaskOffsetSums(
  options: KafkaStreamsTaskOffsetRuntimeOptions,
  taskIds: readonly string[],
): ReadonlyMap<string, bigint> {
  const offsets = new Map([...new Set(taskIds)].map((taskId) => [taskId, 0n]));
  const taskIdSet = new Set(offsets.keys());
  for (const stateStore of options.stateStores) {
    if (stateStore.loggingEnabled === false) {
      continue;
    }
    const taskPartitions = kafkaStreamsStateStoreTaskIds(options, stateStore.name, taskIdSet);
    const offsetsByPartition = options.stateStoreChangelogOffsets.get(stateStore.name);
    for (const [partition, taskId] of taskPartitions) {
      addTaskOffset(offsets, taskId.toString(), offsetsByPartition?.get(partition) ?? 0n);
    }
  }
  return offsets;
}

export async function readKafkaStreamsGroupTaskOffsets(
  options: KafkaStreamsTaskOffsetRuntimeOptions,
  signal: AbortSignal,
): Promise<{
  readonly taskOffsets: readonly KafkaStreamsGroupTaskOffset[];
  readonly taskEndOffsets: readonly KafkaStreamsGroupTaskOffset[];
}> {
  if (signal.aborted) {
    return { taskOffsets: [], taskEndOffsets: [] };
  }
  const membership = options.membership;
  if (membership === undefined) {
    return { taskOffsets: [], taskEndOffsets: [] };
  }
  const taskIds = [...membership.assignedTaskIds].filter((taskId) => parseTaskId(taskId) !== undefined);
  const taskOffsets = kafkaStreamsLocalTaskOffsetSums(options, taskIds);
  const taskEndOffsets = new Map(taskIds.map((taskId) => [taskId, 0n]));
  const changelogPartitions = new Map<string, KafkaConsumerPartition>();
  const storeTaskPartitions: { readonly taskId: string; readonly partition: KafkaConsumerPartition }[] = [];
  for (const stateStore of options.stateStores) {
    if (stateStore.loggingEnabled === false) {
      continue;
    }
    const branches = options.stateStoreSourceBranches.get(stateStore.name);
    if (branches === undefined) {
      continue;
    }
    const subtopologyIds = new Set(branches.flatMap((branch) => {
      const branchIndex = options.topology.branches.indexOf(branch);
      const subtopologyId = options.mapping.branchIds[branchIndex];
      return subtopologyId === undefined ? [] : [String(subtopologyId)];
    }));
    const topic = stateStoreTopicName(options.applicationId, stateStore);
    for (const taskId of taskIds) {
      const parsed = parseTaskId(taskId);
      if (parsed === undefined || !subtopologyIds.has(parsed.subtopologyId)) {
        continue;
      }
      const partition = { topic, partition: parsed.partition };
      changelogPartitions.set(`${topic}\u0000${parsed.partition}`, partition);
      storeTaskPartitions.push({ taskId, partition });
    }
  }
  const listOffsets = changelogPartitions.size === 0
    ? { topics: [] }
    : await options.client.admin.topics.listOffsets({
      partitions: [...changelogPartitions.values()].map(({ topic, partition }) => ({
        topic,
        partition,
        timestamp: listOffsetsLatestTimestamp,
      })),
      isolationLevel: 'read_committed',
    });
  const endOffsetsByPartition = new Map<string, bigint>();
  for (const topic of listOffsets.topics) {
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        throw new KafkaBrokerError(
          partition.errorCode,
          `Kafka Streams could not read changelog end offset for ${topic.name} partition ${partition.partitionIndex}`,
        );
      }
      endOffsetsByPartition.set(JSON.stringify([topic.name, partition.partitionIndex]), partition.offset);
    }
  }
  for (const { taskId, partition } of storeTaskPartitions) {
    addTaskOffset(
      taskEndOffsets,
      taskId,
      endOffsetsByPartition.get(JSON.stringify([partition.topic, partition.partition])) ?? 0n,
    );
  }
  return {
    taskOffsets: taskOffsetEntries(taskOffsets),
    taskEndOffsets: taskOffsetEntries(taskEndOffsets),
  };
}

const maximumTaskOffset = (1n << 63n) - 1n;

function addTaskOffset(offsets: Map<string, bigint>, taskId: string, value: bigint): void {
  const nonNegativeOffset = value < 0n ? 0n : value;
  const sum = (offsets.get(taskId) ?? 0n) + nonNegativeOffset;
  offsets.set(taskId, sum > maximumTaskOffset ? maximumTaskOffset : sum);
}

function taskOffsetEntries(offsets: ReadonlyMap<string, bigint>): KafkaStreamsGroupTaskOffset[] {
  return [...offsets].flatMap(([taskId, offset]) => {
    const parsed = parseTaskId(taskId);
    return parsed === undefined ? [] : [{ ...parsed, offset }];
  }).sort((left, right) => left.subtopologyId.localeCompare(right.subtopologyId) || left.partition - right.partition);
}

function parseTaskId(taskId: string): { readonly subtopologyId: string; readonly partition: number } | undefined {
  const separator = taskId.lastIndexOf('_');
  const subtopologyId = taskId.slice(0, separator);
  const partition = Number(taskId.slice(separator + 1));
  return separator > 0 && Number.isSafeInteger(partition) && partition >= 0
    ? { subtopologyId, partition }
    : undefined;
}
