import { KafkaProtocolError } from '../errors.js';
import type { KafkaClient } from '../client/kafka-client.js';
import type { KafkaConsumerOptions } from '../client/kafka-consumer.js';
import type { KafkaStreamsTopology } from './streams-types.js';

export function validateKafkaStreamsCoPartitionTopology(
  topology: KafkaStreamsTopology,
  consumerOptions: KafkaConsumerOptions | undefined,
): void {
  for (const topics of topology.coPartitionGroups ?? []) {
    if (!Array.isArray(topics) || topics.length < 2 ||
      topics.some((topic) => typeof topic !== 'string' || topic.length === 0) ||
      new Set(topics).size !== topics.length || topics.some((topic) => !topology.sourceTopics.includes(topic))) {
      throw new KafkaProtocolError('Kafka Streams co-group topology contains invalid partitioned sources');
    }
  }
  const hasPartitionAlignedJoin = topology.branches.some((branch) =>
    branch.operations.some((operation) =>
      operation.kind === 'table-join' || operation.kind === 'table-table-join' ||
      operation.kind === 'stream-stream-join'));
  const hasCoGroupedStreams = (topology.coPartitionGroups ?? []).some((topics) => topics.length > 1);
  const selectedStrategy = consumerOptions?.partitionAssignmentStrategy ??
    consumerOptions?.partitionAssignmentStrategies?.[0];
  if ((hasPartitionAlignedJoin || hasCoGroupedStreams) && (
    consumerOptions?.groupProtocol === 'consumer' ||
    (selectedStrategy !== undefined && selectedStrategy !== 'range')
  )) {
    throw new KafkaProtocolError(
      'Kafka Streams co-grouped streams and partition-aligned joins require the classic group protocol with range partition assignment',
    );
  }
}

export async function validateKafkaStreamsCoPartitionedSources(options: {
  readonly topology: KafkaStreamsTopology;
  readonly consumer: ReturnType<KafkaClient['consumer']>;
  readonly physicalTopicName: (topicName: string) => string;
  readonly repartitionPartitionCounts: ReadonlyMap<string, number>;
  readonly signal: AbortSignal;
}): Promise<void> {
  const { topology, consumer, physicalTopicName, repartitionPartitionCounts, signal } = options;
  for (const topics of topology.coPartitionGroups ?? []) {
    const partitionCounts = await Promise.all(topics.map(async (topic) => {
      const repartitionCount = repartitionPartitionCounts.get(topic);
      if (repartitionCount !== undefined) {
        return repartitionCount;
      }
      const partitions = await consumer.partitionsFor(physicalTopicName(topic), { signal });
      return partitions.length;
    }));
    if (partitionCounts.some((count) => count === 0)) {
      throw new KafkaProtocolError('Kafka Streams co-group source topics must have at least one partition');
    }
    if (new Set(partitionCounts).size !== 1) {
      throw new KafkaProtocolError('Kafka Streams co-group source topics must have the same partition count');
    }
  }
}
