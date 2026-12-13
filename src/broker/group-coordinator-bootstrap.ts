import { KafkaMetadataCommitTimeoutError } from '../errors.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { offsetsTopic } from './offset-coordinator.js';

const defaultOffsetsTopicPartitions = 50;

export async function ensureKafkaOffsetsTopic(
  logManager: KafkaLogManager,
  replicationFactor: number | undefined,
): Promise<void> {
  if (replicationFactor === undefined) {
    await logManager.ensureTopic(offsetsTopic, defaultOffsetsTopicPartitions);
    return;
  }
  const result = await logManager.createTopicIfAbsent(
    offsetsTopic,
    defaultOffsetsTopicPartitions,
    30_000,
    replicationFactor,
  );
  if (!result.committed) {
    throw new KafkaMetadataCommitTimeoutError(offsetsTopic);
  }
}
