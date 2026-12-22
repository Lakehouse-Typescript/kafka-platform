import type { KafkaLogManager } from '../storage/log-manager.js';
import { maxPartitionsPerRequest } from './resource-limits.js';

export type StreamsTopicMutationAuthorization = (topic: string, operation: 'create' | 'alter') => boolean;

interface StreamsTopicSpec {
  readonly partitions: number;
  readonly replicationFactor: number;
  readonly configs: ReadonlyMap<string, string>;
}

export async function configureStreamsTopicSpecs(
  logManager: KafkaLogManager,
  topicSpecs: ReadonlyMap<string, StreamsTopicSpec>,
  timeoutMs: number,
  authorize?: StreamsTopicMutationAuthorization,
): Promise<'ready' | 'pending' | 'too-many' | 'unauthorized'> {
  const plans = [...topicSpecs].map(([name, spec]) => ({
    name, spec, currentPartitions: logManager.getTopicPartitionMetadata(name).length,
  }));
  let additionalPartitions = 0;
  for (const { spec, currentPartitions } of plans) {
    additionalPartitions += Math.max(0, spec.partitions - currentPartitions);
    if (additionalPartitions > maxPartitionsPerRequest) {
      return 'too-many';
    }
  }
  if (authorize && plans.some(({ name, spec, currentPartitions }) =>
    currentPartitions < spec.partitions && !authorize(name, currentPartitions === 0 ? 'create' : 'alter'))) {
    return 'unauthorized';
  }
  const results = await Promise.all(plans.map(async ({ name, spec, currentPartitions }) => {
    try {
      if (currentPartitions >= spec.partitions) {
        return true;
      }
      if (currentPartitions > 0) {
        const expansion = await logManager.createPartitions(name, spec.partitions, timeoutMs, null, false);
        return expansion.status === 'expanded' ||
          (expansion.status === 'invalid-count' && expansion.currentCount >= spec.partitions);
      }
      const result = await logManager.createTopicIfAbsent(
        name, spec.partitions, timeoutMs, spec.replicationFactor, undefined, new Map(spec.configs),
      );
      return result.committed;
    } catch {
      return false;
    }
  }));
  return results.every(Boolean) ? 'ready' : 'pending';
}
