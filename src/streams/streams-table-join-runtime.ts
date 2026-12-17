import { KafkaProtocolError } from '../errors.js';
import type {
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
  KafkaStreamsStateStore,
  KafkaStreamsTopologyBranch,
} from './streams-builder.js';
import type {
  KafkaStreamsWindowJoinBatch as KafkaStreamsSinkBatch,
  KafkaStreamsWindowJoinStoredValue as KafkaStreamsStoredValue,
} from './streams-window-join-runtime.js';
import { isKafkaStreamsStateStoreSource, stateKeyId, stateStoreTopicName, timestampedValue } from './streams-runtime-utils.js';
import type { KafkaStreamsGlobalStoreRuntime } from './streams-global-store-runtime.js';

type KafkaStreamsTableJoinOperation = Extract<
  KafkaStreamsTopologyBranch['operations'][number],
  { readonly kind: 'table-join' }
>;

type KafkaStreamsGlobalTableJoinOperation = Extract<
  KafkaStreamsTopologyBranch['operations'][number],
  { readonly kind: 'global-table-join' }
>;

type KafkaStreamsTableTableJoinOperation = Extract<
  KafkaStreamsTopologyBranch['operations'][number],
  { readonly kind: 'table-table-join' }
>;

type KafkaStreamsJoinStateValues = Map<string, Map<number, Map<string, KafkaStreamsStoredValue>>>;

export class KafkaStreamsTableJoinRuntime {
  constructor(private readonly options: {
    readonly applicationId: string;
    readonly stateValues: KafkaStreamsJoinStateValues;
    readonly globalStoreRuntime: KafkaStreamsGlobalStoreRuntime;
    readonly physicalTopicName: (topicName: string) => string;
  }) {}

  async processTableJoin(
    operation: KafkaStreamsTableJoinOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: { readonly partition: number },
    context: KafkaStreamsRecordContext | null,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const partitionValues = this.options.stateValues.get(operation.stateStore.name)?.get(source.partition);
    const joinedMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
    for (const message of messages) {
      if (message.value === null || (message.key === null && !operation.left)) {
        continue;
      }
      const recordContext = message.recordContext === undefined ? context : message.recordContext;
      let storedValue: KafkaStreamsStoredValue | undefined;
      if (message.key !== null) {
        const keyBytes = operation.stateStore.keySerde.serialize(message.key);
        if (keyBytes === null) {
          throw new KafkaProtocolError(
            `Kafka Streams state store ${operation.stateStore.name} serialized a non-null join key to null`,
          );
        }
        storedValue = partitionValues?.get(stateKeyId(keyBytes));
      }
      if (storedValue === undefined && !operation.left) {
        continue;
      }
      joinedMessages.push({
        ...message,
        value: await operation.joiner(message.key, message.value, storedValue?.value ?? null, recordContext),
      });
    }
    return joinedMessages;
  }

  async processGlobalTableJoin(
    operation: KafkaStreamsGlobalTableJoinOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    context: KafkaStreamsRecordContext | null,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const joinedMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
    for (const message of messages) {
      if (message.value === null) {
        continue;
      }
      const recordContext = message.recordContext === undefined ? context : message.recordContext;
      const tableKey = await operation.keySelector(message.key, message.value, recordContext);
      if (tableKey === null && !operation.left) {
        continue;
      }
      let storedValue: KafkaStreamsStoredValue | undefined;
      if (tableKey !== null) {
        const keyBytes = operation.stateStore.keySerde.serialize(tableKey);
        if (keyBytes === null) {
          throw new KafkaProtocolError(
            `Kafka Streams global store ${operation.stateStore.name} serialized a non-null lookup key to null`,
          );
        }
        storedValue = this.options.globalStoreRuntime.lookup(operation.stateStore.name, keyBytes);
      }
      if (storedValue === undefined && !operation.left) {
        continue;
      }
      joinedMessages.push({
        ...message,
        value: await operation.joiner(
          message.key,
          tableKey,
          message.value,
          storedValue?.value ?? null,
          recordContext,
        ),
      });
    }
    return joinedMessages;
  }

  async processTableTableJoin(
    operation: KafkaStreamsTableTableJoinOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: { readonly topic: string; readonly partition: number },
    context: KafkaStreamsRecordContext | null,
    outputBatches: Map<string, KafkaStreamsSinkBatch>,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const sourceStore = operation.side === 'left' ? operation.leftStateStore : operation.rightStateStore;
    if (!isKafkaStreamsStateStoreSource(source.topic, sourceStore, operation.sourceTopics, this.options.physicalTopicName)) {
      throw new KafkaProtocolError(
        `Kafka Streams table join received a record from unexpected source ${source.topic}`,
      );
    }
    const resultValuesByPartition = this.options.stateValues.get(operation.resultStateStore.name) ?? new Map();
    const resultValues = resultValuesByPartition.get(source.partition) ?? new Map<string, KafkaStreamsStoredValue>();
    resultValuesByPartition.set(source.partition, resultValues);
    this.options.stateValues.set(operation.resultStateStore.name, resultValuesByPartition);

    const joinedMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
    const changelogTopic = stateStoreTopicName(this.options.applicationId, operation.resultStateStore);
    for (const message of messages) {
      if (message.key === null) {
        continue;
      }
      const recordContext = message.recordContext === undefined ? context : message.recordContext;
      const resultKeyBytes = this.serializeJoinKey(operation.resultStateStore, message.key);
      const keyId = stateKeyId(resultKeyBytes);
      const leftValue = this.stateValue(operation.leftStateStore, source.partition, message.key);
      const rightValue = this.stateValue(operation.rightStateStore, source.partition, message.key);
      const hasLeft = leftValue !== undefined;
      const hasRight = rightValue !== undefined;
      const shouldJoin = shouldProduceTableJoin(operation.joinType, hasLeft, hasRight);
      const previousResult = resultValues.get(keyId);
      if (!shouldJoin && previousResult === undefined) {
        continue;
      }
      const oppositeValue = operation.side === 'left' ? rightValue : leftValue;
      const resultTimestamp = oppositeValue === undefined || message.timestamp >= oppositeValue.timestamp
        ? message.timestamp
        : oppositeValue.timestamp;
      const value = shouldJoin
        ? await operation.joiner(
          message.key,
          leftValue?.value ?? null,
          rightValue?.value ?? null,
          recordContext,
        )
        : null;
      const encodedValue = operation.resultStateStore.valueSerde.serialize(value);
      const emittedValue = value === null || encodedValue === null ? null : value;
      if (!writeTableJoinResult({
        resultValues,
        keyId,
        keyBytes: resultKeyBytes,
        value: emittedValue,
        encodedValue,
        timestamp: resultTimestamp,
        partition: source.partition,
        changelogTopic,
        outputBatches,
        previousResult,
      })) {
        continue;
      }
      joinedMessages.push({ ...message, value: emittedValue, timestamp: resultTimestamp });
    }
    return joinedMessages;
  }

  private serializeJoinKey(stateStore: KafkaStreamsStateStore, key: unknown): Uint8Array {
    const keyBytes = stateStore.keySerde.serialize(key);
    if (keyBytes === null) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${stateStore.name} serialized a non-null join key to null`,
      );
    }
    return keyBytes;
  }

  private stateValue(
    stateStore: KafkaStreamsStateStore,
    partition: number,
    key: unknown,
  ): KafkaStreamsStoredValue | undefined {
    const keyBytes = this.serializeJoinKey(stateStore, key);
    return this.options.stateValues.get(stateStore.name)?.get(partition)?.get(stateKeyId(keyBytes));
  }
}

function shouldProduceTableJoin(
  joinType: KafkaStreamsTableTableJoinOperation['joinType'],
  hasLeft: boolean,
  hasRight: boolean,
): boolean {
  if (joinType === 'inner') {
    return hasLeft && hasRight;
  }
  if (joinType === 'left') {
    return hasLeft;
  }
  return hasLeft || hasRight;
}

function writeTableJoinResult(options: {
  readonly resultValues: Map<string, KafkaStreamsStoredValue>;
  readonly keyId: string;
  readonly keyBytes: Uint8Array;
  readonly value: unknown | null;
  readonly encodedValue: Uint8Array | null;
  readonly timestamp: bigint;
  readonly partition: number;
  readonly changelogTopic: string;
  readonly outputBatches: Map<string, KafkaStreamsSinkBatch>;
  readonly previousResult: KafkaStreamsStoredValue | undefined;
}): boolean {
  const {
    resultValues,
    keyId,
    keyBytes,
    value,
    encodedValue,
    timestamp,
    partition,
    changelogTopic,
    outputBatches,
    previousResult,
  } = options;
  if ((value === null || encodedValue === null) && previousResult === undefined) {
    return false;
  }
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
    resultValues.delete(keyId);
  } else {
    resultValues.set(keyId, { value, timestamp });
  }
  return true;
}
