import { KafkaMetadataCommitTimeoutError } from '../errors.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { offsetsTopic } from './offset-coordinator.js';

export async function ensureKafkaOffsetsTopic(
  logManager: KafkaLogManager,
  replicationFactor: number | undefined,
  partitions = 50,
): Promise<void> {
  if (replicationFactor === undefined) {
    await logManager.ensureTopic(offsetsTopic, partitions);
    return;
  }
  const result = await logManager.createTopicIfAbsent(
    offsetsTopic,
    partitions,
    30_000,
    replicationFactor,
  );
  if (!result.committed) {
    throw new KafkaMetadataCommitTimeoutError(offsetsTopic);
  }
}
