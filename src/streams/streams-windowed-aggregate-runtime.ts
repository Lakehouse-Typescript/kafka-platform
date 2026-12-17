import { KafkaProtocolError } from '../errors.js';
import { appendArray } from '../utils/array.js';
import type { KafkaConsumerRecord } from '../client/kafka-consumer.js';
import type {
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
  KafkaStreamsOperation,
  KafkaStreamsStateStore,
  KafkaStreamsWindowBounds,
  KafkaStreamsWindowedKey,
} from './streams-types.js';
import type { KafkaStreamsWindowJoinBatch, KafkaStreamsWindowJoinStoredValue } from './streams-window-join-runtime.js';
import {
  cloneStateStoreValue,
  isKafkaStreamsStateStoreSource,
  stateKeyFromId,
  stateKeyId,
  stateStoreTopicName,
  timestampedValue,
} from './streams-runtime-utils.js';

type KafkaStreamsWindowedAggregateOperation = Extract<
  KafkaStreamsOperation,
  { readonly kind: 'windowed-aggregate' }
>;
type KafkaStreamsTimeWindowedAggregateOperation = Extract<
  KafkaStreamsWindowedAggregateOperation,
  { readonly windowType: 'time' }
>;
type KafkaStreamsSessionWindowedAggregateOperation = Extract<
  KafkaStreamsWindowedAggregateOperation,
  { readonly windowType: 'session' }
>;
type KafkaStreamsSlidingWindowedAggregateOperation = Extract<
  KafkaStreamsWindowedAggregateOperation,
  { readonly windowType: 'sliding' }
>;
type KafkaStreamsSlidingRecord = KafkaStreamsRecord<unknown, unknown> & {
  readonly key: unknown;
  readonly value: unknown;
};

type KafkaStreamsWindowedAggregateState = Map<
  string,
  Map<number,
    Map<string, KafkaStreamsWindowJoinStoredValue>>
>;

interface KafkaStreamsSessionCandidate {
  readonly keyId: string;
  readonly keyBytes: Uint8Array;
  readonly key: KafkaStreamsWindowedKey<unknown>;
  readonly value: KafkaStreamsWindowJoinStoredValue;
}

interface KafkaStreamsMergedSession {
  readonly start: bigint;
  readonly end: bigint;
  readonly aggregate: unknown;
}

interface KafkaStreamsSlidingWindowState {
  readonly keyId: string;
  readonly keyBytes: Uint8Array;
  readonly key: KafkaStreamsWindowedKey<unknown>;
  readonly value: KafkaStreamsWindowJoinStoredValue;
}

export class KafkaStreamsWindowedAggregateProcessor {
  async process(
    operation: KafkaStreamsWindowedAggregateOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
    stateValues: KafkaStreamsWindowedAggregateState,
    applicationId: string,
    physicalTopicName: (topicName: string) => string,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    if (operation.windowType === 'session') {
      return this.processSessions(
        operation,
        messages,
        source,
        context,
        outputBatches,
        stateValues,
        applicationId,
        physicalTopicName,
      );
    }
    if (operation.windowType === 'sliding') {
      return this.processSlidingWindows(
        operation,
        messages,
        source,
        context,
        outputBatches,
        stateValues,
        applicationId,
        physicalTopicName,
      );
    }
    return this.processTimeWindows(
      operation,
      messages,
      source,
      context,
      outputBatches,
      stateValues,
      applicationId,
      physicalTopicName,
    );
  }

  private async processTimeWindows(
    operation: KafkaStreamsTimeWindowedAggregateOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
    stateValues: KafkaStreamsWindowedAggregateState,
    applicationId: string,
    physicalTopicName: (topicName: string) => string,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    if (!isKafkaStreamsStateStoreSource(source.topic, operation.stateStore, operation.sourceTopics, physicalTopicName)) {
      throw new KafkaProtocolError(
        `Kafka Streams windowed aggregate received a record from unexpected source ${source.topic}`,
      );
    }
    const partitionValues = this.partitionValues(operation.stateStore, source.partition, stateValues);
    const streamTimeValues = this.partitionValues(operation.streamTimeStore, source.partition, stateValues);
    const streamTimeKey = operation.streamTimeStore.keySerde.serialize('stream-time');
    if (streamTimeKey === null) {
      throw new KafkaProtocolError('Kafka Streams windowed aggregate could not encode its stream-time key');
    }
    const streamTimeKeyId = stateKeyId(streamTimeKey);
    const storedStreamTime = streamTimeValues.get(streamTimeKeyId)?.value;
    let streamTime = typeof storedStreamTime === 'bigint' ? storedStreamTime : -(1n << 63n);
    const changelogTopic = stateStoreTopicName(applicationId, operation.stateStore);
    const streamTimeChangelogTopic = stateStoreTopicName(applicationId, operation.streamTimeStore);
    const outputs: KafkaStreamsRecord<unknown, unknown>[] = [];

    for (const message of messages) {
      if (message.timestamp > streamTime) {
        streamTime = message.timestamp;
        this.writeStreamTime(
          operation.streamTimeStore,
          streamTimeValues,
          streamTimeKeyId,
          streamTimeKey,
          streamTime,
          source.partition,
          streamTimeChangelogTopic,
          outputBatches,
        );
        this.expireWindows(
          operation.stateStore,
          partitionValues,
          streamTime,
          operation.windows.graceMs,
          source.partition,
          changelogTopic,
          outputBatches,
        );
      } else if (streamTime === -(1n << 63n)) {
        streamTime = message.timestamp;
        this.writeStreamTime(
          operation.streamTimeStore,
          streamTimeValues,
          streamTimeKeyId,
          streamTimeKey,
          streamTime,
          source.partition,
          streamTimeChangelogTopic,
          outputBatches,
        );
      }
      if (message.key === null || message.value === null) {
        continue;
      }
      const closeTime = streamTime - BigInt(operation.windows.graceMs);
      const windows = operation.windows.windowsFor(message.timestamp);
      for (const window of windows) {
        if (window.end < closeTime) {
          continue;
        }
        const key: KafkaStreamsWindowedKey<unknown> = Object.freeze({
          key: message.key,
          window,
        });
        const keyBytes = operation.stateStore.keySerde.serialize(key);
        if (keyBytes === null) {
          throw new KafkaProtocolError(
            `Kafka Streams state store ${operation.stateStore.name} serialized a non-null windowed key to null`,
          );
        }
        const keyId = stateKeyId(keyBytes);
        const previous = partitionValues.get(keyId);
        const current = previous === undefined
          ? await operation.initialize()
          : cloneStateStoreValue(operation.stateStore, previous.value);
        const recordContext = message.recordContext === undefined ? context : message.recordContext;
        const value = await operation.aggregate(message.key, message.value, current, recordContext);
        const encodedValue = operation.stateStore.valueSerde.serialize(value);
        const timestamp = previous === undefined || message.timestamp > previous.timestamp
          ? message.timestamp
          : previous.timestamp;
        this.appendChangelog(
          changelogTopic,
          keyBytes,
          timestampedValue(encodedValue, timestamp),
          timestamp,
          source.partition,
          outputBatches,
        );
        if (value === null || encodedValue === null) {
          partitionValues.delete(keyId);
        } else {
          partitionValues.set(keyId, { value, timestamp });
        }
        outputs.push({ ...message, key, value, timestamp });
      }
    }
    return outputs;
  }

  private async processSlidingWindows(
    operation: KafkaStreamsSlidingWindowedAggregateOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
    stateValues: KafkaStreamsWindowedAggregateState,
    applicationId: string,
    physicalTopicName: (topicName: string) => string,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    if (!isKafkaStreamsStateStoreSource(source.topic, operation.stateStore, operation.sourceTopics, physicalTopicName)) {
      throw new KafkaProtocolError(
        `Kafka Streams sliding aggregate received a record from unexpected source ${source.topic}`,
      );
    }
    const partitionValues = this.partitionValues(operation.stateStore, source.partition, stateValues);
    const streamTimeValues = this.partitionValues(operation.streamTimeStore, source.partition, stateValues);
    const streamTimeKey = operation.streamTimeStore.keySerde.serialize('stream-time');
    if (streamTimeKey === null) {
      throw new KafkaProtocolError('Kafka Streams sliding aggregate could not encode its stream-time key');
    }
    const streamTimeKeyId = stateKeyId(streamTimeKey);
    const storedStreamTime = streamTimeValues.get(streamTimeKeyId)?.value;
    let streamTime = typeof storedStreamTime === 'bigint' ? storedStreamTime : -(1n << 63n);
    const changelogTopic = stateStoreTopicName(applicationId, operation.stateStore);
    const streamTimeChangelogTopic = stateStoreTopicName(applicationId, operation.streamTimeStore);
    const outputs: KafkaStreamsRecord<unknown, unknown>[] = [];
    const difference = BigInt(operation.windows.timeDifferenceMs);

    for (const message of messages) {
      if (message.key === null || message.value === null) {
        continue;
      }
      if (message.timestamp < 0n) {
        throw new KafkaProtocolError('Kafka Streams sliding window timestamps must be non-negative');
      }
      if (message.timestamp > streamTime) {
        streamTime = message.timestamp;
        this.writeStreamTime(
          operation.streamTimeStore,
          streamTimeValues,
          streamTimeKeyId,
          streamTimeKey,
          streamTime,
          source.partition,
          streamTimeChangelogTopic,
          outputBatches,
        );
        this.expireWindows(
          operation.stateStore,
          partitionValues,
          streamTime,
          operation.windows.graceMs,
          source.partition,
          changelogTopic,
          outputBatches,
          'sliding',
        );
      } else if (streamTime === -(1n << 63n)) {
        streamTime = message.timestamp;
        this.writeStreamTime(
          operation.streamTimeStore,
          streamTimeValues,
          streamTimeKeyId,
          streamTimeKey,
          streamTime,
          source.partition,
          streamTimeChangelogTopic,
          outputBatches,
        );
      }
      const closeTime = streamTime - BigInt(operation.windows.graceMs);
      const latestWindowEnd = message.timestamp + difference;
      if (latestWindowEnd > (1n << 63n) - 1n) {
        throw new KafkaProtocolError('Kafka Streams sliding window boundary must fit a signed 64-bit timestamp');
      }
      if (latestWindowEnd < closeTime) {
        continue;
      }
      const keyBytes = operation.stateStore.keySerde.serialize({
        key: message.key,
        window: this.slidingWindow(message.timestamp, message.timestamp),
      });
      if (keyBytes === null) {
        throw new KafkaProtocolError(
          `Kafka Streams state store ${operation.stateStore.name} serialized a non-null sliding key to null`,
        );
      }
      const keyPrefix = stateKeyId(keyBytes).slice(0, -34);
      const outputsForMessage = message.timestamp < difference
        ? await this.processSlidingEarlyRecord(
          operation,
          message,
          context,
          partitionValues,
          keyPrefix,
          closeTime,
          difference,
          source.partition,
          changelogTopic,
          outputBatches,
        )
        : await this.processSlidingOrderedRecord(
          operation,
          message,
          context,
          partitionValues,
          keyPrefix,
          closeTime,
          difference,
          source.partition,
          changelogTopic,
          outputBatches,
        );
      appendArray(outputs, outputsForMessage);
    }
    return outputs;
  }

  private async processSlidingOrderedRecord(
    operation: KafkaStreamsSlidingWindowedAggregateOperation,
    message: KafkaStreamsSlidingRecord,
    context: KafkaStreamsRecordContext | null,
    values: Map<string, KafkaStreamsWindowJoinStoredValue>,
    keyPrefix: string,
    closeTime: bigint,
    difference: bigint,
    partition: number,
    changelogTopic: string,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const timestamp = message.timestamp;
    const windows = this.findSlidingWindows(
      operation,
      values,
      keyPrefix,
      timestamp - difference * 2n < 0n ? 0n : timestamp - difference * 2n,
      timestamp + 1n,
      difference,
    );
    const windowStarts = new Set(windows.map(({ key }) => key.window.start.toString()));
    let leftWindow: KafkaStreamsSlidingWindowState | undefined;
    let rightWindow: KafkaStreamsSlidingWindowState | undefined;
    let leftWindowAlreadyCreated = false;
    let rightWindowAlreadyCreated = false;
    let previousRecordTimestamp: bigint | undefined;
    const outputs: KafkaStreamsRecord<unknown, unknown>[] = [];

    for (const window of windows) {
      const { start, end } = window.key.window;
      if (end < timestamp) {
        leftWindow = window;
        previousRecordTimestamp = window.value.timestamp;
      } else if (end === timestamp) {
        leftWindowAlreadyCreated = true;
        if (window.value.timestamp < timestamp) {
          previousRecordTimestamp = window.value.timestamp;
        }
        const updated = await this.updateSlidingWindow(
          operation,
          window.key.window,
          message,
          context,
          values,
          closeTime,
          partition,
          changelogTopic,
          outputBatches,
          undefined,
          false,
        );
        if (updated !== undefined) {
          outputs.push(updated);
        }
      } else if (end > timestamp && start <= timestamp) {
        rightWindow = window;
        const updated = await this.updateSlidingWindow(
          operation,
          window.key.window,
          message,
          context,
          values,
          closeTime,
          partition,
          changelogTopic,
          outputBatches,
          undefined,
          false,
        );
        if (updated !== undefined) {
          outputs.push(updated);
        }
      } else if (start === timestamp + 1n) {
        rightWindowAlreadyCreated = true;
      } else {
        throw new KafkaProtocolError(
          `Kafka Streams sliding store ${operation.stateStore.name} contains an unexpected window`,
        );
      }
    }

    if (previousRecordTimestamp !== undefined) {
      const previousRightStart = previousRecordTimestamp + 1n;
      // The previous right window and current left window can share a start.
      if (previousRightStart !== timestamp - difference &&
        !windowStarts.has(previousRightStart.toString()) && previousRightStart + difference >= timestamp) {
        const updated = await this.updateSlidingWindow(
          operation,
          this.slidingWindow(previousRightStart, previousRightStart + difference),
          message,
          context,
          values,
          closeTime,
          partition,
          changelogTopic,
          outputBatches,
          await operation.initialize(),
          true,
        );
        if (updated !== undefined) {
          outputs.push(updated);
        }
      }
    }
    if (!leftWindowAlreadyCreated) {
      const leftStart = timestamp - difference;
      const canReuseLeft = previousRecordTimestamp !== undefined && leftStart <= previousRecordTimestamp;
      const initialValue = canReuseLeft && leftWindow !== undefined
        ? cloneStateStoreValue(operation.stateStore, leftWindow.value.value)
        : await operation.initialize();
      const updated = await this.updateSlidingWindow(
        operation,
        this.slidingWindow(leftStart, timestamp),
        message,
        context,
        values,
        closeTime,
        partition,
        changelogTopic,
        outputBatches,
        initialValue,
        true,
      );
      if (updated !== undefined) {
        outputs.push(updated);
      }
    }
    if (!rightWindowAlreadyCreated && rightWindow !== undefined && rightWindow.value.timestamp > timestamp) {
      outputs.push(this.storeSlidingRightWindow(
        operation,
        message,
        timestamp + 1n,
        timestamp + 1n + difference,
        rightWindow.value,
        values,
        partition,
        changelogTopic,
        outputBatches,
      ));
    }
    return outputs;
  }

  private async processSlidingEarlyRecord(
    operation: KafkaStreamsSlidingWindowedAggregateOperation,
    message: KafkaStreamsSlidingRecord,
    context: KafkaStreamsRecordContext | null,
    values: Map<string, KafkaStreamsWindowJoinStoredValue>,
    keyPrefix: string,
    closeTime: bigint,
    difference: bigint,
    partition: number,
    changelogTopic: string,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const timestamp = message.timestamp;
    if (timestamp < 0n || timestamp >= difference) {
      throw new KafkaProtocolError('Kafka Streams early sliding window timestamp is outside its supported range');
    }
    const windows = this.findSlidingWindows(operation, values, keyPrefix, 0n, timestamp + 1n, difference);
    const windowStarts = new Set(windows.map(({ key }) => key.window.start.toString()));
    let combinedWindow: KafkaStreamsSlidingWindowState | undefined;
    let rightWindow: KafkaStreamsSlidingWindowState | undefined;
    let rightWindowAlreadyCreated = false;
    let previousRecordTimestamp: bigint | undefined;
    const outputs: KafkaStreamsRecord<unknown, unknown>[] = [];

    for (const window of windows) {
      const { start } = window.key.window;
      if (start === 0n) {
        combinedWindow = window;
        if (window.value.timestamp < timestamp) {
          previousRecordTimestamp = window.value.timestamp;
        }
      } else if (start <= timestamp) {
        rightWindow = window;
        const updated = await this.updateSlidingWindow(
          operation,
          window.key.window,
          message,
          context,
          values,
          closeTime,
          partition,
          changelogTopic,
          outputBatches,
          undefined,
          false,
        );
        if (updated !== undefined) {
          outputs.push(updated);
        }
      } else if (start === timestamp + 1n) {
        rightWindowAlreadyCreated = true;
      } else {
        throw new KafkaProtocolError(
          `Kafka Streams sliding store ${operation.stateStore.name} contains an unexpected early window`,
        );
      }
    }
    if (rightWindow === undefined && combinedWindow !== undefined &&
      combinedWindow.value.timestamp > timestamp) {
      rightWindow = combinedWindow;
    }
    if (!rightWindowAlreadyCreated && rightWindow !== undefined && rightWindow.value.timestamp > timestamp) {
      outputs.push(this.storeSlidingRightWindow(
        operation,
        message,
        timestamp + 1n,
        timestamp + 1n + difference,
        rightWindow.value,
        values,
        partition,
        changelogTopic,
        outputBatches,
      ));
    }
    if (previousRecordTimestamp !== undefined) {
      const previousRightStart = previousRecordTimestamp + 1n;
      if (!windowStarts.has(previousRightStart.toString()) && previousRightStart + difference >= timestamp) {
        const updated = await this.updateSlidingWindow(
          operation,
          this.slidingWindow(previousRightStart, previousRightStart + difference),
          message,
          context,
          values,
          closeTime,
          partition,
          changelogTopic,
          outputBatches,
          await operation.initialize(),
          true,
        );
        if (updated !== undefined) {
          outputs.push(updated);
        }
      }
    }
    const combinedBounds = combinedWindow?.key.window ?? this.slidingWindow(0n, difference);
    const combinedInitial = combinedWindow === undefined ? await operation.initialize() : undefined;
    const combined = await this.updateSlidingWindow(
      operation,
      combinedBounds,
      message,
      context,
      values,
      closeTime,
      partition,
      changelogTopic,
      outputBatches,
      combinedInitial,
      combinedWindow === undefined,
    );
    if (combined !== undefined) {
      outputs.push(combined);
    }
    return outputs;
  }

  private findSlidingWindows(
    operation: KafkaStreamsSlidingWindowedAggregateOperation,
    values: Map<string, KafkaStreamsWindowJoinStoredValue>,
    keyPrefix: string,
    firstStart: bigint,
    lastStart: bigint,
    difference: bigint,
  ): KafkaStreamsSlidingWindowState[] {
    const windows: KafkaStreamsSlidingWindowState[] = [];
    for (const [keyId, value] of values) {
      if (keyId.length !== keyPrefix.length + 34 || !keyId.startsWith(keyPrefix)) {
        continue;
      }
      const keyBytes = stateKeyFromId(keyId);
      const decoded = operation.stateStore.keySerde.deserialize(keyBytes);
      if (decoded === null || typeof decoded !== 'object') {
        throw new KafkaProtocolError(`Kafka Streams sliding store ${operation.stateStore.name} contains invalid state`);
      }
      const windowedKey = decoded as KafkaStreamsWindowedKey<unknown>;
      if (windowedKey.window === null || typeof windowedKey.window !== 'object' ||
        windowedKey.window.type !== 'sliding' || typeof windowedKey.window.start !== 'bigint' ||
        typeof windowedKey.window.end !== 'bigint' ||
        windowedKey.window.end !== windowedKey.window.start + difference) {
        throw new KafkaProtocolError(`Kafka Streams sliding store ${operation.stateStore.name} contains invalid state`);
      }
      if (windowedKey.window.start >= firstStart && windowedKey.window.start <= lastStart) {
        windows.push({ keyId, keyBytes, key: windowedKey, value });
      }
    }
    windows.sort((left, right) => {
      if (left.key.window.start === right.key.window.start) {
        if (left.key.window.end === right.key.window.end) {
          return 0;
        }
        return left.key.window.end < right.key.window.end ? -1 : 1;
      }
      return left.key.window.start < right.key.window.start ? -1 : 1;
    });
    return windows;
  }

  private slidingWindow(start: bigint, end: bigint): KafkaStreamsWindowBounds {
    const minimum = -(1n << 63n);
    const maximum = (1n << 63n) - 1n;
    if (start < minimum || start > maximum || end < start || end > maximum) {
      throw new KafkaProtocolError('Kafka Streams sliding window boundary must fit a signed 64-bit timestamp');
    }
    return Object.freeze({ type: 'sliding', start, end });
  }

  private async updateSlidingWindow(
    operation: KafkaStreamsSlidingWindowedAggregateOperation,
    window: KafkaStreamsWindowBounds,
    message: KafkaStreamsSlidingRecord,
    context: KafkaStreamsRecordContext | null,
    values: Map<string, KafkaStreamsWindowJoinStoredValue>,
    closeTime: bigint,
    partition: number,
    changelogTopic: string,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
    initialValue: unknown,
    hasInitialValue: boolean,
  ): Promise<KafkaStreamsRecord<unknown, unknown> | undefined> {
    if (window.end < closeTime) {
      return undefined;
    }
    const key: KafkaStreamsWindowedKey<unknown> = Object.freeze({ key: message.key, window });
    const keyBytes = operation.stateStore.keySerde.serialize(key);
    if (keyBytes === null) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${operation.stateStore.name} serialized a non-null sliding key to null`,
      );
    }
    const keyId = stateKeyId(keyBytes);
    const previous = values.get(keyId);
    let current: unknown;
    if (previous !== undefined) {
      current = cloneStateStoreValue(operation.stateStore, previous.value);
    } else if (hasInitialValue) {
      current = initialValue;
    } else {
      current = await operation.initialize();
    }
    const recordContext = message.recordContext === undefined ? context : message.recordContext;
    const value = await operation.aggregate(message.key, message.value, current, recordContext);
    const timestamp = previous === undefined || message.timestamp > previous.timestamp
      ? message.timestamp
      : previous.timestamp;
    const encodedValue = operation.stateStore.valueSerde.serialize(value);
    this.appendChangelog(
      changelogTopic,
      keyBytes,
      timestampedValue(encodedValue, timestamp),
      timestamp,
      partition,
      outputBatches,
    );
    if (value === null || encodedValue === null) {
      values.delete(keyId);
    } else {
      values.set(keyId, { value, timestamp });
    }
    return { ...message, key, value, timestamp };
  }

  private storeSlidingRightWindow(
    operation: KafkaStreamsSlidingWindowedAggregateOperation,
    message: KafkaStreamsSlidingRecord,
    start: bigint,
    end: bigint,
    aggregate: KafkaStreamsWindowJoinStoredValue,
    values: Map<string, KafkaStreamsWindowJoinStoredValue>,
    partition: number,
    changelogTopic: string,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
  ): KafkaStreamsRecord<unknown, unknown> {
    const key: KafkaStreamsWindowedKey<unknown> = Object.freeze({
      key: message.key,
      window: this.slidingWindow(start, end),
    });
    const keyBytes = operation.stateStore.keySerde.serialize(key);
    if (keyBytes === null) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${operation.stateStore.name} serialized a non-null sliding key to null`,
      );
    }
    const encodedValue = operation.stateStore.valueSerde.serialize(aggregate.value);
    const keyId = stateKeyId(keyBytes);
    this.appendChangelog(
      changelogTopic,
      keyBytes,
      timestampedValue(encodedValue, aggregate.timestamp),
      aggregate.timestamp,
      partition,
      outputBatches,
    );
    if (encodedValue === null) {
      values.delete(keyId);
    } else {
      values.set(keyId, {
        value: cloneStateStoreValue(operation.stateStore, aggregate.value),
        timestamp: aggregate.timestamp,
      });
    }
    return { ...message, key, value: aggregate.value, timestamp: aggregate.timestamp };
  }

  private async processSessions(
    operation: KafkaStreamsSessionWindowedAggregateOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
    stateValues: KafkaStreamsWindowedAggregateState,
    applicationId: string,
    physicalTopicName: (topicName: string) => string,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    if (!isKafkaStreamsStateStoreSource(source.topic, operation.stateStore, operation.sourceTopics, physicalTopicName)) {
      throw new KafkaProtocolError(
        `Kafka Streams session aggregate received a record from unexpected source ${source.topic}`,
      );
    }
    const partitionValues = this.partitionValues(operation.stateStore, source.partition, stateValues);
    const streamTimeValues = this.partitionValues(operation.streamTimeStore, source.partition, stateValues);
    const streamTimeKey = operation.streamTimeStore.keySerde.serialize('stream-time');
    if (streamTimeKey === null) {
      throw new KafkaProtocolError('Kafka Streams session aggregate could not encode its stream-time key');
    }
    const streamTimeKeyId = stateKeyId(streamTimeKey);
    const storedStreamTime = streamTimeValues.get(streamTimeKeyId)?.value;
    let streamTime = typeof storedStreamTime === 'bigint' ? storedStreamTime : -(1n << 63n);
    const changelogTopic = stateStoreTopicName(applicationId, operation.stateStore);
    const streamTimeChangelogTopic = stateStoreTopicName(applicationId, operation.streamTimeStore);
    const outputs: KafkaStreamsRecord<unknown, unknown>[] = [];
    const gap = BigInt(operation.windows.inactivityGapMs);
    const grace = BigInt(operation.windows.graceMs);

    for (const message of messages) {
      if (message.key === null) {
        continue;
      }
      streamTime = this.advanceSessionStreamTime(
        operation,
        message.timestamp,
        streamTime,
        streamTimeValues,
        streamTimeKeyId,
        streamTimeKey,
        partitionValues,
        source.partition,
        streamTimeChangelogTopic,
        changelogTopic,
        gap + grace,
        outputBatches,
      );
      if (message.value === null) {
        continue;
      }
      const sessionWindow = Object.freeze({ type: 'session' as const, start: message.timestamp, end: message.timestamp });
      const sessionKey = Object.freeze({ key: message.key, window: sessionWindow });
      const encodedSessionKey = operation.stateStore.keySerde.serialize(sessionKey);
      if (encodedSessionKey === null) {
        throw new KafkaProtocolError(
          `Kafka Streams state store ${operation.stateStore.name} serialized a non-null session key to null`,
        );
      }
      const keyPrefix = stateKeyId(encodedSessionKey).slice(0, -34);
      const sessions = this.findSessionCandidates(
        operation,
        partitionValues,
        keyPrefix,
        message.timestamp,
        gap,
      );
      const recordContext = message.recordContext === undefined ? context : message.recordContext;
      const merged = await this.mergeSessions(
        operation,
        message.key,
        message.timestamp,
        sessions,
        recordContext,
      );
      if (merged.end < streamTime - grace - gap) {
        continue;
      }
      this.removeMergedSessions(
        sessions,
        merged.start,
        merged.end,
        message.timestamp,
        partitionValues,
        changelogTopic,
        source.partition,
        outputBatches,
      );
      const value = await operation.aggregate(message.key, message.value, merged.aggregate, recordContext);
      outputs.push(await this.storeSessionAggregate(
        operation,
        message,
        value,
        merged.start,
        merged.end,
        partitionValues,
        changelogTopic,
        source.partition,
        outputBatches,
      ));
    }
    return outputs;
  }

  private advanceSessionStreamTime(
    operation: KafkaStreamsSessionWindowedAggregateOperation,
    timestamp: bigint,
    streamTime: bigint,
    streamTimeValues: Map<string, KafkaStreamsWindowJoinStoredValue>,
    streamTimeKeyId: string,
    streamTimeKey: Uint8Array,
    partitionValues: Map<string, KafkaStreamsWindowJoinStoredValue>,
    partition: number,
    streamTimeChangelogTopic: string,
    changelogTopic: string,
    gapAndGrace: bigint,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
  ): bigint {
    if (timestamp > streamTime) {
      streamTime = timestamp;
      this.writeStreamTime(
        operation.streamTimeStore,
        streamTimeValues,
        streamTimeKeyId,
        streamTimeKey,
        streamTime,
        partition,
        streamTimeChangelogTopic,
        outputBatches,
      );
      this.expireSessions(
        operation.stateStore,
        partitionValues,
        streamTime,
        gapAndGrace,
        partition,
        changelogTopic,
        outputBatches,
      );
    } else if (streamTime === -(1n << 63n)) {
      streamTime = timestamp;
      this.writeStreamTime(
        operation.streamTimeStore,
        streamTimeValues,
        streamTimeKeyId,
        streamTimeKey,
        streamTime,
        partition,
        streamTimeChangelogTopic,
        outputBatches,
      );
    }
    return streamTime;
  }

  private findSessionCandidates(
    operation: KafkaStreamsSessionWindowedAggregateOperation,
    values: Map<string, KafkaStreamsWindowJoinStoredValue>,
    keyPrefix: string,
    timestamp: bigint,
    gap: bigint,
  ): KafkaStreamsSessionCandidate[] {
    const earliestSessionEnd = timestamp - gap;
    const latestSessionStart = timestamp + gap;
    const sessions: KafkaStreamsSessionCandidate[] = [];
    for (const [keyId, stored] of values) {
      if (keyId.length !== keyPrefix.length + 34 || !keyId.startsWith(keyPrefix)) {
        continue;
      }
      const keyBytes = stateKeyFromId(keyId);
      const decoded = operation.stateStore.keySerde.deserialize(keyBytes);
      if (decoded === null || typeof decoded !== 'object') {
        throw new KafkaProtocolError(`Kafka Streams session store ${operation.stateStore.name} contains invalid state`);
      }
      const windowedKey = decoded as KafkaStreamsWindowedKey<unknown>;
      if (windowedKey.window === null || typeof windowedKey.window !== 'object' ||
        windowedKey.window.type !== 'session' || typeof windowedKey.window.start !== 'bigint' ||
        typeof windowedKey.window.end !== 'bigint' || windowedKey.window.end < windowedKey.window.start) {
        throw new KafkaProtocolError(`Kafka Streams session store ${operation.stateStore.name} contains invalid state`);
      }
      if (windowedKey.window.end >= earliestSessionEnd && windowedKey.window.start <= latestSessionStart) {
        sessions.push({ keyId, keyBytes, key: windowedKey, value: stored });
      }
    }
    sessions.sort((left, right) => {
      if (left.key.window.start !== right.key.window.start) {
        return left.key.window.start < right.key.window.start ? -1 : 1;
      }
      if (left.key.window.end !== right.key.window.end) {
        return left.key.window.end < right.key.window.end ? -1 : 1;
      }
      return 0;
    });
    return sessions;
  }

  private async mergeSessions(
    operation: KafkaStreamsSessionWindowedAggregateOperation,
    key: unknown,
    timestamp: bigint,
    sessions: readonly KafkaStreamsSessionCandidate[],
    context: KafkaStreamsRecordContext | null,
  ): Promise<KafkaStreamsMergedSession> {
    let start = timestamp;
    let end = timestamp;
    let aggregate = await operation.initialize();
    for (const session of sessions) {
      start = session.key.window.start < start ? session.key.window.start : start;
      end = session.key.window.end > end ? session.key.window.end : end;
      aggregate = await operation.merge(
        key,
        aggregate,
        cloneStateStoreValue(operation.stateStore, session.value.value),
        context,
      );
    }
    return { start, end, aggregate };
  }

  private removeMergedSessions(
    sessions: readonly KafkaStreamsSessionCandidate[],
    start: bigint,
    end: bigint,
    timestamp: bigint,
    values: Map<string, KafkaStreamsWindowJoinStoredValue>,
    changelogTopic: string,
    partition: number,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
  ): void {
    if (start === timestamp && end === timestamp) {
      return;
    }
    for (const session of sessions) {
      values.delete(session.keyId);
      this.appendChangelog(
        changelogTopic,
        session.keyBytes,
        null,
        session.key.window.end,
        partition,
        outputBatches,
      );
    }
  }

  private async storeSessionAggregate(
    operation: KafkaStreamsSessionWindowedAggregateOperation,
    message: KafkaStreamsRecord<unknown, unknown>,
    value: unknown,
    start: bigint,
    end: bigint,
    values: Map<string, KafkaStreamsWindowJoinStoredValue>,
    changelogTopic: string,
    partition: number,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
  ): Promise<KafkaStreamsRecord<unknown, unknown>> {
    const resultKey: KafkaStreamsWindowedKey<unknown> = Object.freeze({
      key: message.key,
      window: Object.freeze({ type: 'session', start, end }),
    });
    const resultKeyBytes = operation.stateStore.keySerde.serialize(resultKey);
    if (resultKeyBytes === null) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${operation.stateStore.name} serialized a non-null session key to null`,
      );
    }
    const resultKeyId = stateKeyId(resultKeyBytes);
    const encodedValue = operation.stateStore.valueSerde.serialize(value);
    this.appendChangelog(
      changelogTopic,
      resultKeyBytes,
      timestampedValue(encodedValue, end),
      end,
      partition,
      outputBatches,
    );
    if (value === null || encodedValue === null) {
      values.delete(resultKeyId);
    } else {
      values.set(resultKeyId, { value, timestamp: end });
    }
    return { ...message, key: resultKey, value, timestamp: end };
  }

  private partitionValues(
    stateStore: KafkaStreamsStateStore,
    partition: number,
    stateValues: KafkaStreamsWindowedAggregateState,
  ): Map<string, KafkaStreamsWindowJoinStoredValue> {
    const valuesByPartition = stateValues.get(stateStore.name) ?? new Map();
    const values = valuesByPartition.get(partition) ?? new Map<string, KafkaStreamsWindowJoinStoredValue>();
    valuesByPartition.set(partition, values);
    stateValues.set(stateStore.name, valuesByPartition);
    return values;
  }

  private writeStreamTime(
    stateStore: KafkaStreamsStateStore,
    values: Map<string, KafkaStreamsWindowJoinStoredValue>,
    keyId: string,
    key: Uint8Array,
    streamTime: bigint,
    partition: number,
    changelogTopic: string,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
  ): void {
    const encodedValue = stateStore.valueSerde.serialize(streamTime);
    if (encodedValue === null) {
      throw new KafkaProtocolError(`Kafka Streams stream-time store ${stateStore.name} serialized to null`);
    }
    values.set(keyId, { value: streamTime, timestamp: streamTime });
    this.appendChangelog(
      changelogTopic,
      key,
      timestampedValue(encodedValue, streamTime),
      streamTime,
      partition,
      outputBatches,
    );
  }

  private expireWindows(
    stateStore: KafkaStreamsStateStore,
    values: Map<string, KafkaStreamsWindowJoinStoredValue>,
    streamTime: bigint,
    graceMs: number,
    partition: number,
    changelogTopic: string,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
    windowType: 'time' | 'sliding' = 'time',
  ): void {
    const grace = BigInt(graceMs);
    for (const [keyId, stored] of values) {
      const keyBytes = stateKeyFromId(keyId);
      const key = stateStore.keySerde.deserialize(keyBytes);
      if (key === null || typeof key !== 'object') {
        throw new KafkaProtocolError(`Kafka Streams window store ${stateStore.name} contains invalid state`);
      }
      const windowedKey = key as KafkaStreamsWindowedKey<unknown>;
      if (windowedKey.window === null || typeof windowedKey.window !== 'object' ||
        windowedKey.window.type !== windowType || typeof windowedKey.window.end !== 'bigint') {
        throw new KafkaProtocolError(`Kafka Streams window store ${stateStore.name} contains invalid state`);
      }
      if (windowedKey.window.end + grace < streamTime) {
        values.delete(keyId);
        this.appendChangelog(changelogTopic, keyBytes, null, stored.timestamp, partition, outputBatches);
      }
    }
  }

  private expireSessions(
    stateStore: KafkaStreamsStateStore,
    values: Map<string, KafkaStreamsWindowJoinStoredValue>,
    streamTime: bigint,
    gapAndGrace: bigint,
    partition: number,
    changelogTopic: string,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
  ): void {
    for (const [keyId, stored] of values) {
      const keyBytes = stateKeyFromId(keyId);
      const key = stateStore.keySerde.deserialize(keyBytes);
      if (key === null || typeof key !== 'object') {
        throw new KafkaProtocolError(`Kafka Streams session store ${stateStore.name} contains invalid state`);
      }
      const windowedKey = key as KafkaStreamsWindowedKey<unknown>;
      if (windowedKey.window === null || typeof windowedKey.window !== 'object' ||
        windowedKey.window.type !== 'session' || typeof windowedKey.window.end !== 'bigint') {
        throw new KafkaProtocolError(`Kafka Streams session store ${stateStore.name} contains invalid state`);
      }
      if (windowedKey.window.end + gapAndGrace < streamTime) {
        values.delete(keyId);
        this.appendChangelog(changelogTopic, keyBytes, null, stored.timestamp, partition, outputBatches);
      }
    }
  }

  private appendChangelog(
    topic: string,
    key: Uint8Array,
    value: Uint8Array | null,
    timestamp: bigint,
    partition: number,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
  ): void {
    const batch = outputBatches.get(topic) ?? { topic, messages: [] };
    batch.messages.push({ key, value, timestamp, headers: [], partition });
    outputBatches.set(topic, batch);
  }
}
