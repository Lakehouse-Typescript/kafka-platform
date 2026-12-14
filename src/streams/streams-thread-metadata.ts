import type { KafkaClient } from '../client/kafka-client.js';
import type { KafkaConsumerPartition } from '../client/kafka-consumer.js';
import type { KafkaStreamsThreadMetadata, KafkaStreamsState } from './kafka-streams.js';
import type { KafkaStreamsClassicGroupMembership } from './streams-classic-assignor.js';
import type { KafkaStreamsGroupMembership } from './streams-group-runtime.js';
import { KafkaStreamsTaskId } from './streams-task-id.js';

export function kafkaStreamsLocalThreadMetadata(options: {
  readonly state: KafkaStreamsState;
  readonly clientId: string;
  readonly threadCount: number;
  readonly consumers: readonly ReturnType<KafkaClient['consumer']>[];
  readonly membership: KafkaStreamsGroupMembership | undefined;
  readonly classicMembership: KafkaStreamsClassicGroupMembership | undefined;
  readonly activeClassicTaskIds: (assignment: readonly KafkaConsumerPartition[]) => ReadonlySet<string>;
}): readonly KafkaStreamsThreadMetadata[] {
  const { state, membership, classicMembership } = options;
  if (state === 'created' || state === 'stopped' || state === 'failed') {
    return Object.freeze([]);
  }
  const taskMetadata = (taskIds: Iterable<string>): readonly KafkaStreamsTaskId[] => Object.freeze(
    [...new Set(taskIds)]
      .map((taskId) => KafkaStreamsTaskId.parse(taskId))
      .sort((left, right) => left.compareTo(right)),
  );
  const tasksForThread = (taskIds: Iterable<string>, threadIndex: number): readonly string[] =>
    Object.freeze([...taskIds].filter((taskId) =>
      KafkaStreamsTaskId.parse(taskId).partition % options.threadCount === threadIndex));
  return Object.freeze(options.consumers.map((consumer, threadIndex) => {
    const activeTasks = membership === undefined
      ? options.activeClassicTaskIds(consumer.assignment)
      : tasksForThread(membership.activeTasks, threadIndex);
    const standbyTasks = membership === undefined
      ? classicMembership?.standbyTasksForThread(threadIndex) ?? []
      : tasksForThread(membership.standbyTasks, threadIndex);
    const warmupTasks = membership === undefined
      ? []
      : tasksForThread(membership.warmupTasks, threadIndex);
    return Object.freeze({
      threadName: `${options.clientId}-StreamThread-${threadIndex + 1}`,
      threadState: state,
      activeTasks: taskMetadata(activeTasks),
      standbyTasks: taskMetadata(standbyTasks),
      warmupTasks: taskMetadata(warmupTasks),
    });
  }));
}
