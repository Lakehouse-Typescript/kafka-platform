import { KafkaProtocolError } from '../errors.js';
import type { KafkaConsumerRecord } from '../client/kafka-consumer.js';
import type { KafkaStreamsSerde } from './serde.js';
import type {
  KafkaStreamsOperation,
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
  KafkaStreamsStateStore,
  KafkaStreamsTableGroupChange,
} from './streams-types.js';
import type {
  KafkaStreamsWindowJoinBatch,
  KafkaStreamsWindowJoinStoredValue,
} from './streams-window-join-runtime.js';
import {
  cloneStateStoreValue,
  stateKeyId,
  stateStoreTopicName,
  timestampedValue,
} from './streams-runtime-utils.js';

type KafkaStreamsTableGroupByOperation = Extract<
  KafkaStreamsOperation,
  { readonly kind: 'table-group-by' }
>;
type KafkaStreamsTableGroupAggregateOperation = Extract<
  KafkaStreamsOperation,
  { readonly kind: 'table-group-aggregate' }
>;
type KafkaStreamsTableUpdateOperation = Extract<
  KafkaStreamsOperation,
  { readonly kind: 'table-update' }
>;
type KafkaStreamsTableTransformOperation = Extract<
  KafkaStreamsOperation,
  { readonly kind: 'table-transform' }
>;
type KafkaStreamsStateValues = Map<
  string,
  Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>
>;
type KafkaStreamsOutputBatches = Map<string, KafkaStreamsWindowJoinBatch>;

export class KafkaStreamsTableGroupByProcessor {
  async process(
    operation: KafkaStreamsOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: KafkaStreamsOutputBatches,
    stateValues: KafkaStreamsStateValues,
    applicationId: string,
    physicalTopicName: (topicName: string) => string,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[] | undefined> {
    switch (operation.kind) {
      case 'table-update':
        return this.processTableUpdate(operation, messages, source, outputBatches, stateValues, applicationId, physicalTopicName);
      case 'table-transform':
        return this.processTableTransform(operation, messages, source, context, outputBatches, stateValues, applicationId, physicalTopicName);
      case 'table-group-by':
        return this.processGroupBy(operation, messages, source, context, outputBatches, stateValues, applicationId);
      case 'table-group-aggregate':
        return this.processAggregate(operation, messages, source, context, outputBatches, stateValues, applicationId, physicalTopicName);
      default:
        return undefined;
    }
  }

  private async processTableUpdate(
    operation: KafkaStreamsTableUpdateOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    outputBatches: KafkaStreamsOutputBatches,
    stateValues: KafkaStreamsStateValues,
    applicationId: string,
    physicalTopicName: (topicName: string) => string,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const stateStore = operation.stateStore;
    this.assertSourceTopic(stateStore, source, physicalTopicName);
    const partitionValues = this.partitionValues(stateStore, source.partition, stateValues);
    const nextMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
    const changelogTopic = stateStoreTopicName(applicationId, stateStore);
    for (const message of messages) {
      if (message.key === null) {
        continue;
      }
      const keyBytes = this.serializeKey(stateStore, message.key);
      const keyId = stateKeyId(keyBytes);
      const encodedValue = stateStore.valueSerde.serialize(message.value);
      this.writeStoreValue(
        stateStore,
        partitionValues,
        keyId,
        keyBytes,
        message.value,
        encodedValue,
        message.timestamp,
        source.partition,
        changelogTopic,
        outputBatches,
      );
      nextMessages.push({ ...message, timestamp: message.timestamp });
    }
    return nextMessages;
  }

  private async processTableTransform(
    operation: KafkaStreamsTableTransformOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: KafkaStreamsOutputBatches,
    stateValues: KafkaStreamsStateValues,
    applicationId: string,
    physicalTopicName: (topicName: string) => string,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const stateStore = operation.stateStore;
    this.assertSourceTopic(stateStore, source, physicalTopicName);
    const partitionValues = this.partitionValues(stateStore, source.partition, stateValues);
    const nextMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
    const changelogTopic = stateStoreTopicName(applicationId, stateStore);
    for (const message of messages) {
      if (message.key === null) {
        continue;
      }
      const recordContext = message.recordContext === undefined ? context : message.recordContext;
      const keyBytes = this.serializeKey(stateStore, message.key);
      const keyId = stateKeyId(keyBytes);
      const previous = partitionValues.get(keyId);
      if (message.value === null && previous === undefined) {
        continue;
      }
      const value = message.value === null
        ? null
        : await operation.transform(message.key, message.value, recordContext);
      const encodedValue = stateStore.valueSerde.serialize(value);
      this.writeStoreValue(
        stateStore,
        partitionValues,
        keyId,
        keyBytes,
        value,
        encodedValue,
        message.timestamp,
        source.partition,
        changelogTopic,
        outputBatches,
      );
      nextMessages.push({ ...message, value, timestamp: message.timestamp });
    }
    return nextMessages;
  }

  async processGroupBy(
    operation: KafkaStreamsTableGroupByOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: KafkaStreamsOutputBatches,
    stateValues: KafkaStreamsStateValues,
    applicationId: string,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const stateStore = operation.stateStore;
    const partitionValues = this.partitionValues(stateStore, source.partition, stateValues);
    const nextMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
    const changelogTopic = stateStoreTopicName(applicationId, stateStore);

    for (const message of messages) {
      if (message.key === null) {
        continue;
      }
      const recordContext = message.recordContext === undefined ? context : message.recordContext;
      const keyBytes = this.serializeKey(stateStore, message.key);
      const keyId = stateKeyId(keyBytes);
      const previous = partitionValues.get(keyId);
      const previousMapping = previous === undefined
        ? undefined
        : cloneStateStoreValue(stateStore, previous.value) as { readonly key: unknown; readonly value: unknown };
      let nextMapping: { readonly key: unknown; readonly value: unknown } | undefined;
      if (message.value !== null) {
        const selected = await operation.select(message.key, message.value, recordContext);
        if (selected !== null && selected.key !== null && selected.key !== undefined &&
          selected.value !== null && selected.value !== undefined) {
          this.serializeSerdeValue(stateStore.name, operation.groupKeySerde, selected.key);
          this.serializeSerdeValue(stateStore.name, operation.groupValueSerde, selected.value);
          nextMapping = { key: selected.key, value: selected.value };
        }
      }

      const previousGroupKeyBytes = previousMapping === undefined
        ? undefined
        : this.serializeSerdeValue(stateStore.name, operation.groupKeySerde, previousMapping.key);
      const nextGroupKeyBytes = nextMapping === undefined
        ? undefined
        : this.serializeSerdeValue(stateStore.name, operation.groupKeySerde, nextMapping.key);
      const sameGroupKey = previousGroupKeyBytes !== undefined && nextGroupKeyBytes !== undefined &&
        stateKeyId(previousGroupKeyBytes) === stateKeyId(nextGroupKeyBytes);
      if (sameGroupKey && previousMapping !== undefined && nextMapping !== undefined) {
        nextMessages.push({
          ...message,
          key: nextMapping.key,
          value: { oldValue: previousMapping.value, newValue: nextMapping.value },
        });
      } else {
        if (previousMapping !== undefined) {
          nextMessages.push({
            ...message,
            key: previousMapping.key,
            value: { oldValue: previousMapping.value, newValue: null },
          });
        }
        if (nextMapping !== undefined) {
          nextMessages.push({
            ...message,
            key: nextMapping.key,
            value: { oldValue: null, newValue: nextMapping.value },
          });
        }
      }
      if (nextMapping !== undefined) {
        const encodedMapping = this.serializeValue(stateStore, nextMapping);
        this.writeStoreValue(
          stateStore,
          partitionValues,
          keyId,
          keyBytes,
          nextMapping,
          encodedMapping,
          message.timestamp,
          source.partition,
          changelogTopic,
          outputBatches,
        );
      } else if (previous !== undefined) {
        this.writeStoreValue(
          stateStore,
          partitionValues,
          keyId,
          keyBytes,
          null,
          null,
          message.timestamp,
          source.partition,
          changelogTopic,
          outputBatches,
        );
      }
    }
    return nextMessages;
  }

  async processAggregate(
    operation: KafkaStreamsTableGroupAggregateOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: KafkaStreamsOutputBatches,
    stateValues: KafkaStreamsStateValues,
    applicationId: string,
    physicalTopicName: (topicName: string) => string,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const aggregateStore = operation.stateStore;
    if (source.topic !== physicalTopicName(aggregateStore.sourceTopic)) {
      throw new KafkaProtocolError(
        `Kafka Streams grouped table state received a record from ${source.topic}`,
      );
    }
    const aggregateValues = this.partitionValues(aggregateStore, source.partition, stateValues);
    const aggregateChangelogTopic = stateStoreTopicName(applicationId, aggregateStore);
    const outputs: KafkaStreamsRecord<unknown, unknown>[] = [];

    for (const message of messages) {
      if (message.key === null || message.value === null) {
        continue;
      }
      const recordContext = message.recordContext === undefined ? context : message.recordContext;
      const change = message.value as KafkaStreamsTableGroupChange;
      if (typeof change !== 'object' || !('oldValue' in change) || !('newValue' in change)) {
        throw new KafkaProtocolError('Kafka Streams grouped table repartition record has an invalid change value');
      }
      if (change.oldValue === null && change.newValue === null) {
        continue;
      }
      const keyBytes = this.serializeKey(aggregateStore, message.key);
      const keyId = stateKeyId(keyBytes);
      const previousAggregate = aggregateValues.get(keyId);
      let nextAggregate: unknown | null = previousAggregate === undefined
        ? null
        : cloneStateStoreValue(aggregateStore, previousAggregate.value);
      const timestamp = previousAggregate === undefined || message.timestamp > previousAggregate.timestamp
        ? message.timestamp
        : previousAggregate.timestamp;
      if (change.oldValue !== null && nextAggregate !== null) {
        nextAggregate = await operation.subtract(message.key, change.oldValue, nextAggregate, recordContext);
      }
      if (change.newValue !== null) {
        const currentAggregate = nextAggregate === null ? await operation.initialize() : nextAggregate;
        nextAggregate = await operation.add(message.key, change.newValue, currentAggregate, recordContext);
      }
      this.writeStoreValue(
        aggregateStore,
        aggregateValues,
        keyId,
        keyBytes,
        nextAggregate,
        nextAggregate === null ? null : this.serializeValue(aggregateStore, nextAggregate),
        timestamp,
        source.partition,
        aggregateChangelogTopic,
        outputBatches,
      );
      outputs.push({ ...message, value: nextAggregate, timestamp });
    }
    return outputs;
  }

  private partitionValues(
    stateStore: KafkaStreamsStateStore,
    partition: number,
    stateValues: KafkaStreamsStateValues,
  ): Map<string, KafkaStreamsWindowJoinStoredValue> {
    const valuesByPartition = stateValues.get(stateStore.name) ?? new Map();
    const partitionValues = valuesByPartition.get(partition) ?? new Map();
    valuesByPartition.set(partition, partitionValues);
    stateValues.set(stateStore.name, valuesByPartition);
    return partitionValues;
  }

  private assertSourceTopic(
    stateStore: KafkaStreamsStateStore,
    source: KafkaConsumerRecord,
    physicalTopicName: (topicName: string) => string,
  ): void {
    if (source.topic !== physicalTopicName(stateStore.sourceTopic)) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${stateStore.name} received a record from ${source.topic}`,
      );
    }
  }

  private serializeKey(stateStore: KafkaStreamsStateStore, key: unknown): Uint8Array {
    const keyBytes = stateStore.keySerde.serialize(key);
    if (keyBytes === null) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${stateStore.name} serialized a non-null key to null`,
      );
    }
    return keyBytes;
  }

  private serializeValue(stateStore: KafkaStreamsStateStore, value: unknown): Uint8Array {
    const valueBytes = stateStore.valueSerde.serialize(value);
    if (valueBytes === null) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${stateStore.name} serialized a non-null value to null`,
      );
    }
    return valueBytes;
  }

  private serializeSerdeValue(
    storeName: string,
    serde: KafkaStreamsSerde<unknown>,
    value: unknown,
  ): Uint8Array {
    const valueBytes = serde.serialize(value);
    if (valueBytes === null) {
      throw new KafkaProtocolError(
        `Kafka Streams grouped table serde for ${storeName} serialized a non-null value to null`,
      );
    }
    return valueBytes;
  }

  private writeStoreValue(
    stateStore: KafkaStreamsStateStore,
    partitionValues: Map<string, KafkaStreamsWindowJoinStoredValue>,
    keyId: string,
    keyBytes: Uint8Array,
    value: unknown | null,
    encodedValue: Uint8Array | null,
    timestamp: bigint,
    partition: number,
    changelogTopic: string,
    outputBatches: KafkaStreamsOutputBatches,
  ): void {
    const batch = outputBatches.get(changelogTopic) ?? { topic: changelogTopic, messages: [] };
    batch.messages.push({
      key: keyBytes,
      value: timestampedValue(encodedValue, timestamp),
      timestamp,
      headers: [],
      partition,
    });
    outputBatches.set(changelogTopic, batch);
    if (value === null || encodedValue === null) {
      partitionValues.delete(keyId);
    } else {
      partitionValues.set(keyId, { value, timestamp });
    }
  }
}
