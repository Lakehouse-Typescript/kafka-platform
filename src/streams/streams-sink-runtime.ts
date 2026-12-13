import { KafkaProtocolError } from '../errors.js';
import type { KafkaStreamsWindowJoinBatch as KafkaStreamsSinkBatch } from './streams-window-join-runtime.js';
import type {
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
  KafkaStreamsRepartitionTopic,
  KafkaStreamsTopologyBranch,
} from './streams-types.js';

interface KafkaStreamsSinkRuntimeContext {
  readonly repartitionTopics: readonly KafkaStreamsRepartitionTopic[];
  readonly repartitionPartitionCounts: ReadonlyMap<string, number>;
  readonly physicalTopicName: (topicName: string) => string;
  readonly partitionCountForTopic: (topicName: string) => Promise<number>;
  readonly isInternalTopic: (topicName: string) => boolean;
}

export async function serializeKafkaStreamsBranchSink(
  branch: KafkaStreamsTopologyBranch,
  messages: readonly KafkaStreamsRecord<unknown, unknown>[],
  context: KafkaStreamsRecordContext | null,
  runtime: KafkaStreamsSinkRuntimeContext,
): Promise<KafkaStreamsSinkBatch[]> {
  if (branch.sinkTopicExtractor === undefined && branch.sinkTopic === null) {
    return [];
  }
  const batches = new Map<string, KafkaStreamsSinkBatch>();
  for (const message of messages) {
    const topic = branch.sinkTopicExtractor === undefined
      ? branch.sinkTopic!
      : await branch.sinkTopicExtractor(message, context);
    if (typeof topic !== 'string' || topic.trim().length === 0) {
      throw new KafkaProtocolError('Kafka Streams topic extractor must return a non-empty topic name');
    }
    if (branch.sinkTopicExtractor !== undefined && runtime.isInternalTopic(topic)) {
      throw new KafkaProtocolError(`Kafka Streams dynamic sink cannot write to internal topic ${topic}`);
    }
    const serializedMessages = await serializeKafkaStreamsMessages(branch, [message], topic, runtime);
    if (serializedMessages.length === 0) {
      continue;
    }
    const sinkTopic = branch.internalSink ? runtime.physicalTopicName(topic) : topic;
    const batch = batches.get(sinkTopic) ?? { topic: sinkTopic, messages: [] };
    batch.messages.push(...serializedMessages);
    batches.set(sinkTopic, batch);
  }
  return [...batches.values()];
}

async function serializeKafkaStreamsMessages(
  branch: KafkaStreamsTopologyBranch,
  messages: readonly KafkaStreamsRecord<unknown, unknown>[],
  topic: string,
  runtime: KafkaStreamsSinkRuntimeContext,
): Promise<KafkaStreamsSinkBatch['messages']> {
  const repartitionTopic = branch.internalSink
    ? runtime.repartitionTopics.find(({ name }) => name === branch.sinkTopic)
    : undefined;
  const partitioner = branch.sinkPartitioner ?? repartitionTopic?.partitioner;
  const sinkTopic = branch.internalSink ? runtime.physicalTopicName(topic) : topic;
  let partitionCount = 0;
  if (repartitionTopic !== undefined) {
    partitionCount = runtime.repartitionPartitionCounts.get(repartitionTopic.name) ?? 0;
  } else if (partitioner !== undefined) {
    partitionCount = await runtime.partitionCountForTopic(sinkTopic);
  }
  const partitionerKind = branch.internalSink ? 'repartition' : 'sink';
  const output: KafkaStreamsSinkBatch['messages'] = [];
  for (const message of messages) {
    const selectedPartitions = partitioner === undefined
      ? null
      : partitioner(
        sinkTopic,
        message.key,
        message.value,
        message.headers,
        partitionCount,
      );
    if (selectedPartitions !== null && !Array.isArray(selectedPartitions)) {
      throw new KafkaProtocolError(
        `Kafka Streams ${partitionerKind} partitioner must return an array or null`,
      );
    }
    const partitions = selectedPartitions === null ? [undefined] : [...new Set(selectedPartitions)];
    for (const partition of partitions) {
      if (partition !== undefined && (!Number.isSafeInteger(partition) || partition < 0 ||
        partition >= partitionCount)) {
        throw new KafkaProtocolError(
          `Kafka Streams ${partitionerKind} partitioner returned invalid partition ${partition}`,
        );
      }
      output.push({
        key: branch.sinkKeySerde.serialize(message.key),
        value: branch.sinkValueSerde.serialize(message.value),
        timestamp: message.timestamp,
        headers: message.headers,
        ...(partition === undefined ? {} : { partition }),
      });
    }
  }
  return output;
}
