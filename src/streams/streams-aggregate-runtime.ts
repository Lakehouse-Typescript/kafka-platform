import { KafkaProtocolError } from '../errors.js';
import type { KafkaConsumerRecord } from '../client/kafka-consumer.js';
import type { KafkaStreamsOperation, KafkaStreamsRecord, KafkaStreamsRecordContext } from './streams-builder.js';
import type {
  KafkaStreamsWindowJoinBatch,
  KafkaStreamsWindowJoinStoredValue,
} from './streams-window-join-runtime.js';
import { cloneStateStoreValue, isKafkaStreamsStateStoreSource, stateKeyId, stateStoreTopicName, timestampedValue } from './streams-runtime-utils.js';

type KafkaStreamsAggregateOperation = Extract<KafkaStreamsOperation, { readonly kind: 'aggregate' }>;

export async function processKafkaStreamsAggregate(options: {
  readonly operation: KafkaStreamsAggregateOperation;
  readonly messages: readonly KafkaStreamsRecord<unknown, unknown>[];
  readonly source: KafkaConsumerRecord;
  readonly context: KafkaStreamsRecordContext | null;
  readonly outputBatches: Map<string, KafkaStreamsWindowJoinBatch>;
  readonly stateValues: Map<string, Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>>;
  readonly applicationId: string;
  readonly physicalTopicName: (topicName: string) => string;
}): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
  const { operation, messages, source, context, outputBatches } = options;
  const stateStore = operation.stateStore;
  if (!isKafkaStreamsStateStoreSource(source.topic, stateStore, operation.sourceTopics, options.physicalTopicName)) {
    throw new KafkaProtocolError(
      `Kafka Streams state store ${stateStore.name} received a record from ${source.topic}`,
    );
  }
  const valuesByPartition = options.stateValues.get(stateStore.name) ?? new Map();
  const partitionValues = valuesByPartition.get(source.partition) ?? new Map<string, KafkaStreamsWindowJoinStoredValue>();
  valuesByPartition.set(source.partition, partitionValues);
  options.stateValues.set(stateStore.name, valuesByPartition);
  const nextMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
  const changelogTopic = stateStoreTopicName(options.applicationId, stateStore);
  for (const message of messages) {
    if (message.key === null || message.value === null) {
      continue;
    }
    const recordContext = message.recordContext === undefined ? context : message.recordContext;
    const keyBytes = stateStore.keySerde.serialize(message.key);
    if (keyBytes === null) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${stateStore.name} serialized a non-null key to null`,
      );
    }
    const keyId = stateKeyId(keyBytes);
    const previous = partitionValues.get(keyId);
    const currentValue = previous === undefined
      ? await operation.initialize()
      : cloneStateStoreValue(stateStore, previous.value);
    const value = await operation.aggregate(message.key, message.value, currentValue, recordContext);
    const timestamp = previous === undefined || message.timestamp > previous.timestamp
      ? message.timestamp
      : previous.timestamp;
    const encodedValue = stateStore.valueSerde.serialize(value);
    const batch = outputBatches.get(changelogTopic) ?? { topic: changelogTopic, messages: [] };
    batch.messages.push({
      key: keyBytes,
      value: timestampedValue(encodedValue, timestamp),
      timestamp,
      headers: [],
      partition: source.partition,
    });
    outputBatches.set(changelogTopic, batch);
    if (value === null || encodedValue === null) {
      partitionValues.delete(keyId);
    } else {
      partitionValues.set(keyId, { value, timestamp });
    }
    nextMessages.push({ ...message, value, timestamp });
  }
  return nextMessages;
}
