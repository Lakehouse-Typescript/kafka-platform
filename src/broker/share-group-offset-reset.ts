import { kafkaAutoOffsetResetTimestamp, validateKafkaAutoOffsetReset } from '../client/kafka-consumer-shared.js';
import { coordinatorNotAvailable } from '../protocol/error-codes.js';
import { listOffsetsEarliestTimestamp } from '../protocol/list-offsets.js';
import {
  shareOffsetIdentityKey,
  type KafkaShareGroupPartitionOffsetRequest,
  type KafkaShareGroupPartitionOffsetResult,
} from './share-group-offsets-api-handler.js';
import type {
  KafkaShareGroupStateInitialization,
  KafkaShareGroupStateInitializationResult,
} from './share-group-coordinator.js';

interface ShareGroupOffsetResetContext {
  readonly strategy: string;
  readonly topicName: (topicId: string) => string | undefined;
  readonly offsetsAt: (
    requests: readonly KafkaShareGroupPartitionOffsetRequest[],
    timestamp: bigint,
  ) => Promise<ReadonlyMap<string, KafkaShareGroupPartitionOffsetResult>>;
  readonly initialize: (
    groupId: string,
    partitions: readonly KafkaShareGroupStateInitialization[],
  ) => Promise<readonly KafkaShareGroupStateInitializationResult[]>;
}

export async function initializeShareGroupWithOffsetReset(
  context: ShareGroupOffsetResetContext,
  groupId: string,
  partitions: readonly KafkaShareGroupStateInitialization[],
): Promise<readonly KafkaShareGroupStateInitializationResult[]> {
  const strategy = validateKafkaAutoOffsetReset(context.strategy);
  if (strategy === 'none') {
    throw new Error('Share group offset reset must be earliest, latest, or by_duration');
  }
  const target = kafkaAutoOffsetResetTimestamp(strategy);
  const timestamp = strategy.startsWith('by_duration:') && target < 0n ? listOffsetsEarliestTimestamp : target;
  const requests = partitions.flatMap(({ topicId, partition }) => {
    const topicName = context.topicName(topicId);
    return topicName === undefined ? [] : [{ topicName, partitionIndex: partition }];
  });
  const offsets = await context.offsetsAt(requests, timestamp);
  const pending: KafkaShareGroupStateInitialization[] = [];
  const failures = new Map<string, KafkaShareGroupStateInitializationResult>();
  for (const partition of partitions) {
    const key = shareOffsetIdentityKey(partition.topicId, partition.partition);
    const offset = offsets.get(key);
    if (!offset || offset.errorCode !== 0 || offset.offset < 0n) {
      failures.set(key, {
        topicId: partition.topicId,
        partition: partition.partition,
        errorCode: offset?.errorCode || coordinatorNotAvailable,
      });
    } else {
      pending.push({ ...partition, startOffset: offset.offset });
    }
  }
  const initialized = pending.length ? await context.initialize(groupId, pending) : [];
  const results = new Map(initialized.map((result) => [
    shareOffsetIdentityKey(result.topicId, result.partition), result,
  ]));
  return partitions.map(({ topicId, partition }) => {
    const key = shareOffsetIdentityKey(topicId, partition);
    return failures.get(key) ?? results.get(key) ?? { topicId, partition, errorCode: coordinatorNotAvailable };
  });
}
