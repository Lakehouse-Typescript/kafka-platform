import type { KafkaClient } from '../client/kafka-client.js';
import type { KafkaConsumerOptions } from '../client/kafka-consumer.js';
import {
  createKafkaStreamsClassicGroupAssignor,
  type KafkaStreamsClassicAssignorOptions,
  type KafkaStreamsClassicGroupMembership,
} from './streams-classic-assignor.js';
import { createKafkaStreamsConsumer, streamsIsolationLevel } from './streams-runtime-options.js';
import type { KafkaStreamsProcessingGuarantee } from './kafka-streams.js';
import type { KafkaStreamsStateRuntime } from './streams-state-runtime.js';
import type { KafkaStreamsProcessingControl } from './streams-processing-control.js';

export function createKafkaStreamsWorkerConsumer(options: {
  readonly workerClient: KafkaClient;
  readonly threadIndex: number;
  readonly applicationId: string;
  readonly groupProtocol: 'classic' | 'streams';
  readonly consumerOptions: KafkaConsumerOptions | undefined;
  readonly autoOffsetReset: KafkaConsumerOptions['autoOffsetReset'] | undefined;
  readonly processingGuarantee: KafkaStreamsProcessingGuarantee;
  readonly classicAssignorOptions: Omit<KafkaStreamsClassicAssignorOptions, 'uniqueField'>;
  readonly stateRuntime: KafkaStreamsStateRuntime;
  readonly clearQueryablePartitions: () => void;
  readonly getProcessingControl: () => KafkaStreamsProcessingControl;
  readonly classicAssignmentMembership: KafkaStreamsClassicGroupMembership | undefined;
}): ReturnType<KafkaClient['consumer']> {
  const { threadIndex } = options;
  const workerConsumerOptions = options.groupProtocol === 'classic' &&
    options.consumerOptions?.groupInstanceId !== undefined && options.consumerOptions.groupInstanceId !== null
    ? {
      ...options.consumerOptions,
      groupInstanceId: options.consumerOptions.groupInstanceId + '-StreamThread-' + (threadIndex + 1),
    }
    : options.consumerOptions;
  const classicGroupAssignor = options.groupProtocol === 'classic'
    ? createKafkaStreamsClassicGroupAssignor({ ...options.classicAssignorOptions, uniqueField: threadIndex & 0x7f })
    : undefined;
  const createdConsumer = createKafkaStreamsConsumer(
    options.workerClient,
    options.applicationId,
    options.groupProtocol,
    workerConsumerOptions,
    options.autoOffsetReset,
    streamsIsolationLevel(options.processingGuarantee),
    () => {
      options.clearQueryablePartitions();
      options.stateRuntime.transition('rebalancing');
    },
    (partitions) => {
      options.getProcessingControl().applyPause(partitions);
      options.stateRuntime.transition('rebalancing');
    },
    classicGroupAssignor,
    {
      onAssigned: () => options.classicAssignmentMembership?.updateThreadAssignment(
        threadIndex,
        createdConsumer?.assignmentUserData ?? null,
      ),
      onRevoked: () => options.classicAssignmentMembership?.clearThreadAssignment(threadIndex),
    },
  );
  return createdConsumer;
}
