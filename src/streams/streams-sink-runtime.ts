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

interface KafkaStreamsPreparedSink {
  readonly topic: string;
  readonly partitioner: KafkaStreamsTopologyBranch['sinkPartitioner'];
  readonly partitionCount: number;
  readonly kind: 'repartition' | 'sink';
}

function requireSinkTopic(topic: unknown): asserts topic is string {
  if (typeof topic !== 'string' || topic.trim().length === 0) {
    throw new KafkaProtocolError('Kafka Streams topic extractor must return a non-empty topic name');
  }
}

export async function serializeKafkaStreamsBranchSink(
  branch: KafkaStreamsTopologyBranch,
  messages: readonly KafkaStreamsRecord<unknown, unknown>[],
  context: KafkaStreamsRecordContext | null,
  runtime: KafkaStreamsSinkRuntimeContext,
): Promise<KafkaStreamsSinkBatch[]> {
  const extractTopic = branch.sinkTopicExtractor;
  if (extractTopic === undefined) {
    const topic = branch.sinkTopic;
    if (topic === null || messages.length === 0) {
      return [];
    }
    requireSinkTopic(topic);
    const sink = await prepareKafkaStreamsSink(branch, topic, runtime);
    const output: KafkaStreamsSinkBatch['messages'] = [];
    for (const message of messages) {
      serializeKafkaStreamsMessage(branch, message, sink, output);
    }
    return output.length === 0 ? [] : [{ topic: sink.topic, messages: output }];
  }
  const batches = new Map<string, KafkaStreamsSinkBatch>();
  const sinks = new Map<string, KafkaStreamsPreparedSink>();
  for (const message of messages) {
    const extracted = extractTopic(message, context);
    const topic = typeof extracted === 'string' ? extracted : await extracted;
    requireSinkTopic(topic);
    let sink = sinks.get(topic);
    if (sink === undefined) {
      if (runtime.isInternalTopic(topic)) {
        throw new KafkaProtocolError(`Kafka Streams dynamic sink cannot write to internal topic ${topic}`);
      }
      sink = await prepareKafkaStreamsSink(branch, topic, runtime);
      sinks.set(topic, sink);
    }
    const batch = batches.get(sink.topic) ?? { topic: sink.topic, messages: [] };
    serializeKafkaStreamsMessage(branch, message, sink, batch.messages);
    if (batch.messages.length > 0) {
      batches.set(sink.topic, batch);
    }
  }
  return [...batches.values()];
}

async function prepareKafkaStreamsSink(
  branch: KafkaStreamsTopologyBranch,
  topic: string,
  runtime: KafkaStreamsSinkRuntimeContext,
): Promise<KafkaStreamsPreparedSink> {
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
  return { topic: sinkTopic, partitioner, partitionCount, kind: branch.internalSink ? 'repartition' : 'sink' };
}

function serializeKafkaStreamsMessage(
  branch: KafkaStreamsTopologyBranch,
  message: KafkaStreamsRecord<unknown, unknown>,
  sink: KafkaStreamsPreparedSink,
  output: KafkaStreamsSinkBatch['messages'],
): void {
  const partitioner = sink.partitioner;
  const selectedPartitions = partitioner === undefined
    ? null
    : partitioner(sink.topic, message.key, message.value, message.headers, sink.partitionCount);
  if (selectedPartitions !== null && !Array.isArray(selectedPartitions)) {
    throw new KafkaProtocolError(
      `Kafka Streams ${sink.kind} partitioner must return an array or null`,
    );
  }
  const partitions: readonly (number | undefined)[] = selectedPartitions === null ? [undefined] : selectedPartitions;
  const uniquePartitions = partitions.length > 1 ? new Set(partitions) : partitions;
  for (const partition of uniquePartitions) {
    if (partition !== undefined && (!Number.isSafeInteger(partition) || partition < 0 ||
      partition >= sink.partitionCount)) {
      throw new KafkaProtocolError(
        `Kafka Streams ${sink.kind} partitioner returned invalid partition ${partition}`,
      );
    }
    output.push({
      key: branch.sinkKeySerde.serialize(message.key, message.headers),
      value: branch.sinkValueSerde.serialize(message.value, message.headers),
      timestamp: message.timestamp,
      headers: message.headers,
      ...(partition === undefined ? {} : { partition }),
    });
  }
}
