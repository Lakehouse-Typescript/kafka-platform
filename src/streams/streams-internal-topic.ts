import type { KafkaClient } from '../client/kafka-client.js';
import { defaultRequestTimeoutMs, topicMetadataRetryIntervalMs, waitForAbort, waitForKafkaRetry } from '../client/kafka-client-shared.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import type { KafkaCreateTopicsRequestTopic } from '../protocol/admin.js';
import { leaderNotAvailable, topicAlreadyExists, unknownTopicId, unknownTopicOrPartition } from '../protocol/error-codes.js';

interface InternalTopicOptions {
  readonly client: KafkaClient;
  readonly consumer: ReturnType<KafkaClient['consumer']>;
  readonly kind: 'changelog' | 'repartition';
  readonly topic: KafkaCreateTopicsRequestTopic & { readonly numPartitions: number };
  readonly signal: AbortSignal;
  readonly requestTimeoutMs?: number;
}

async function partitionCount(
  { consumer, topic, signal, requestTimeoutMs = defaultRequestTimeoutMs }: InternalTopicOptions,
  allowMissing: boolean,
): Promise<number> {
  const deadlineMs = Date.now() + requestTimeoutMs;
  for (;;) {
    signal.throwIfAborted();
    const remainingMs = deadlineMs - Date.now();
    if (remainingMs <= 0) {
      throw new KafkaTransportError(`Timed out waiting for Kafka Streams internal topic ${topic.name} metadata`);
    }
    try {
      const partitions = await consumer.partitionsFor(topic.name, {
        signal, allowAutoTopicCreation: false, requestTimeoutMs: remainingMs,
      });
      if (partitions.length > 0 || allowMissing) {
        return partitions.length;
      }
    } catch (cause) {
      if (!(cause instanceof KafkaBrokerError) ||
        ![leaderNotAvailable, unknownTopicId, unknownTopicOrPartition].includes(cause.errorCode)) {
        throw cause;
      }
    }
    const delayMs = Math.min(topicMetadataRetryIntervalMs, deadlineMs - Date.now());
    if (delayMs > 0) {
      await waitForKafkaRetry(delayMs, signal);
    }
  }
}

export async function ensureKafkaStreamsInternalTopic(options: InternalTopicOptions): Promise<number> {
  const { client, kind, topic, signal } = options;
  let count = await partitionCount(options, true);
  if (count === 0) {
    signal.throwIfAborted();
    const created = await waitForAbort(client.admin.topics.createTopics({ topics: [topic] }), signal);
    const result = created.topics.find(({ name }) => name === topic.name);
    if (result === undefined || (result.errorCode !== 0 && result.errorCode !== topicAlreadyExists)) {
      throw new KafkaProtocolError(
        `Kafka Streams could not create ${kind} topic ${topic.name}: ${result?.errorMessage ??
          `Kafka error ${result?.errorCode ?? 'unknown'}`}`,
      );
    }
    // The controller can acknowledge creation before the broker publishes the partitions.
    count = await partitionCount(options, false);
  }
  if (count !== topic.numPartitions) {
    throw new KafkaProtocolError(
      `Kafka Streams internal topic ${topic.name} has invalid partitions: expected ${topic.numPartitions}; ` +
        `actual ${count}. Run kafka-streams-application-reset and restart the application to rebuild its internal topics.`,
    );
  }
  return count;
}
