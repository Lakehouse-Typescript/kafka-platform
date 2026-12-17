import { KafkaProtocolError } from '../errors.js';
import { appendArray } from '../utils/array.js';
import type { KafkaConsumerRecord } from '../client/kafka-consumer.js';
import type { KafkaRecordHeader } from '../protocol/produce.js';
import { kafkaStreamsStringSerde } from './serde.js';
import type {
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
  KafkaStreamsStateStore,
  KafkaStreamsTopologyBranch,
} from './streams-builder.js';
import type { KafkaStreamsWindowJoinEntry } from './streams-windows.js';
import { cloneKafkaRecordHeaders } from './streams-runtime-utils.js';

export interface KafkaStreamsWindowJoinStoredValue {
  readonly value: unknown;
  readonly timestamp: bigint;
  readonly headers?: readonly KafkaRecordHeader[];
}

export interface KafkaStreamsWindowJoinBatch {
  readonly topic: string;
  readonly messages: Array<{
    readonly key: Uint8Array | null;
    readonly value: Uint8Array | null;
    readonly timestamp: bigint;
    readonly headers: readonly KafkaRecordHeader[];
    readonly partition?: number;
  }>;
}

type KafkaStreamsWindowJoinOperation = Extract<
  KafkaStreamsTopologyBranch['operations'][number],
  { readonly kind: 'stream-stream-join' }
>;

interface KafkaStreamsWindowExpiry {
  readonly expiresAt: bigint;
  readonly keyId: string;
  readonly entryId: string;
  readonly action: 'outer' | 'retention';
}

type KafkaStreamsWindowJoinState = Map<
  string,
  Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>
>;

type KafkaStreamsWindowJoinOutputBatches = Map<string, KafkaStreamsWindowJoinBatch>;

interface KafkaStreamsWindowJoinEnvironment {
  readonly applicationId: string;
  readonly stateValues: KafkaStreamsWindowJoinState;
  readonly physicalTopicName: (topicName: string) => string;
}

interface KafkaStreamsWindowJoinExecution {
  readonly operation: KafkaStreamsWindowJoinOperation;
  readonly source: KafkaConsumerRecord;
  readonly context: KafkaStreamsRecordContext | null;
  readonly outputBatches: KafkaStreamsWindowJoinOutputBatches;
  readonly environment: KafkaStreamsWindowJoinEnvironment;
  readonly streamTimeKey: Uint8Array;
  readonly streamTimeKeyId: string;
  readonly graceMs: bigint;
  readonly retentionMs: bigint;
  readonly leftExpiryHeap: KafkaStreamsWindowExpiry[];
  readonly rightExpiryHeap: KafkaStreamsWindowExpiry[];
}

function offsetKey(topic: string, partition: number): string {
  return topic + '\u0000' + partition;
}

function stateKeyId(key: Uint8Array): string {
  let value = '';
  for (const byte of key) {
    value += byte.toString(16).padStart(2, '0');
  }
  return value;
}

function stateKeyFromId(keyId: string): Uint8Array {
  if (keyId.length % 2 !== 0 || !/^[0-9a-f]*$/.test(keyId)) {
    throw new KafkaProtocolError('Kafka Streams state contains an invalid encoded key');
  }
  const key = new Uint8Array(keyId.length / 2);
  for (let index = 0; index < key.length; index += 1) {
    key[index] = Number.parseInt(keyId.slice(index * 2, index * 2 + 2), 16);
  }
  return key;
}

function timestampedValue(value: Uint8Array | null, timestamp: bigint): Uint8Array | null {
  if (value === null) {
    return null;
  }
  if (timestamp < -(1n << 63n) || timestamp > (1n << 63n) - 1n) {
    throw new KafkaProtocolError('Kafka Streams state timestamp must fit a signed 64-bit integer');
  }
  const result = new Uint8Array(8 + value.byteLength);
  new DataView(result.buffer).setBigInt64(0, timestamp, false);
  result.set(value, 8);
  return result;
}

function nonNegativeTimestamp(timestamp: bigint): bigint {
  return timestamp < 0n ? 0n : timestamp;
}

function windowExpiryPrecedes(left: KafkaStreamsWindowExpiry, right: KafkaStreamsWindowExpiry): boolean {
  if (left.expiresAt !== right.expiresAt) {
    return left.expiresAt < right.expiresAt;
  }
  return left.action === 'outer' && right.action === 'retention';
}

function pushWindowExpiry(heap: KafkaStreamsWindowExpiry[], item: KafkaStreamsWindowExpiry): void {
  let index = heap.length;
  heap.push(item);
  while (index > 0) {
    const parentIndex = (index - 1) >> 1;
    if (!windowExpiryPrecedes(item, heap[parentIndex]!)) {
      break;
    }
    heap[index] = heap[parentIndex]!;
    index = parentIndex;
  }
  heap[index] = item;
}

function popWindowExpiry(heap: KafkaStreamsWindowExpiry[]): KafkaStreamsWindowExpiry | undefined {
  const first = heap[0];
  const last = heap.pop();
  if (first === undefined || last === undefined || heap.length === 0) {
    return first;
  }
  let index = 0;
  while (true) {
    const leftIndex = index * 2 + 1;
    const rightIndex = leftIndex + 1;
    if (leftIndex >= heap.length) {
      break;
    }
    const childIndex = rightIndex < heap.length &&
      windowExpiryPrecedes(heap[rightIndex]!, heap[leftIndex]!)
      ? rightIndex
      : leftIndex;
    if (!windowExpiryPrecedes(heap[childIndex]!, last)) {
      break;
    }
    heap[index] = heap[childIndex]!;
    index = childIndex;
  }
  heap[index] = last;
  return first;
}

export class KafkaStreamsWindowJoinProcessor {
  private readonly expiryHeaps = new Map<string, Map<number, KafkaStreamsWindowExpiry[]>>();
  private readonly initializedPartitions = new Set<string>();

  reset(): void {
    this.expiryHeaps.clear();
    this.initializedPartitions.clear();
  }

  async process(
    operation: KafkaStreamsWindowJoinOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: KafkaStreamsWindowJoinOutputBatches,
    environment: KafkaStreamsWindowJoinEnvironment,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const expectedSourceTopic = operation.side === 'left'
      ? operation.leftInputTopic
      : operation.rightInputTopic;
    if (source.topic !== environment.physicalTopicName(expectedSourceTopic)) {
      throw new KafkaProtocolError(
        `Kafka Streams window join received a record from unexpected source ${source.topic}`,
      );
    }
    const streamTimeKey = kafkaStreamsStringSerde.serialize('stream-time');
    if (streamTimeKey === null) {
      throw new KafkaProtocolError('Kafka Streams window join could not encode its stream-time key');
    }
    const execution: KafkaStreamsWindowJoinExecution = {
      operation,
      source,
      context,
      outputBatches,
      environment,
      streamTimeKey,
      streamTimeKeyId: stateKeyId(streamTimeKey),
      graceMs: BigInt(operation.windows.graceMs),
      retentionMs: BigInt(operation.windows.beforeMs) + BigInt(operation.windows.afterMs) +
        BigInt(operation.windows.graceMs),
      leftExpiryHeap: this.windowExpiryHeap(
        operation,
        operation.leftStateStore,
        'left',
        source.partition,
        environment.stateValues,
      ),
      rightExpiryHeap: this.windowExpiryHeap(
        operation,
        operation.rightStateStore,
        'right',
        source.partition,
        environment.stateValues,
      ),
    };
    const outputs: KafkaStreamsRecord<unknown, unknown>[] = [];
    for (let messageIndex = 0; messageIndex < messages.length; messageIndex += 1) {
      appendArray(outputs, await this.processMessage(execution, messages[messageIndex]!, messageIndex));
    }
    return outputs;
  }

  private async processMessage(
    execution: KafkaStreamsWindowJoinExecution,
    message: KafkaStreamsRecord<unknown, unknown>,
    messageIndex: number,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const { operation, source, context, outputBatches, environment } = execution;
    const storedStreamTime = environment.stateValues.get(operation.streamTimeStore.name)
      ?.get(source.partition)?.get(execution.streamTimeKeyId)?.value;
    const streamTime = typeof storedStreamTime === 'bigint' && storedStreamTime > message.timestamp
      ? storedStreamTime
      : message.timestamp;
    this.writeStateValue(
      operation.streamTimeStore,
      source.partition,
      execution.streamTimeKey,
      streamTime,
      streamTime,
      outputBatches,
      environment,
    );
    if (message.value === null) {
      return [];
    }
    if (message.key === null) {
      return this.processNullKey(operation, message, context);
    }

    const outputs: KafkaStreamsRecord<unknown, unknown>[] = [];
    if (message.timestamp === streamTime) {
      appendArray(outputs, await this.expireEntries(
        operation,
        operation.leftStateStore,
        'left',
        execution.leftExpiryHeap,
        source.partition,
        streamTime,
        message.headers,
        context,
        outputBatches,
        environment,
      ));
      appendArray(outputs, await this.expireEntries(
        operation,
        operation.rightStateStore,
        'right',
        execution.rightExpiryHeap,
        source.partition,
        streamTime,
        message.headers,
        context,
        outputBatches,
        environment,
      ));
    }
    if (message.timestamp + execution.retentionMs < streamTime) {
      return outputs;
    }
    appendArray(outputs, await this.processKeyedMessage(execution, message, messageIndex, streamTime));
    return outputs;
  }

  private async processNullKey(
    operation: KafkaStreamsWindowJoinOperation,
    message: KafkaStreamsRecord<unknown, unknown>,
    context: KafkaStreamsRecordContext | null,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    if (message.value === null) {
      return [];
    }
    const recordContext = message.recordContext === undefined ? context : message.recordContext;
    const shouldEmitUnmatched = operation.joinType === 'outer' ||
      (operation.joinType === 'left' && operation.side === 'left');
    if (!shouldEmitUnmatched) {
      return [];
    }
    return [{
      ...message,
      value: operation.side === 'left'
        ? await operation.joiner(null, message.value, null, recordContext)
        : await operation.joiner(null, null, message.value, recordContext),
    }];
  }

  private async processKeyedMessage(
    execution: KafkaStreamsWindowJoinExecution,
    message: KafkaStreamsRecord<unknown, unknown>,
    messageIndex: number,
    streamTime: bigint,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const { operation, source, context, outputBatches, environment } = execution;
    if (message.key === null || message.value === null) {
      return [];
    }
    const recordContext = message.recordContext === undefined ? context : message.recordContext;
    const sideStateStore = operation.side === 'left'
      ? operation.leftStateStore
      : operation.rightStateStore;
    const oppositeStateStore = operation.side === 'left'
      ? operation.rightStateStore
      : operation.leftStateStore;
    const keyBytes = sideStateStore.keySerde.serialize(message.key);
    if (keyBytes === null) {
      throw new KafkaProtocolError(
        `Kafka Streams window state ${sideStateStore.name} serialized a non-null key to null`,
      );
    }
    const keyId = stateKeyId(keyBytes);
    const sideValues = this.partitionValues(sideStateStore, source.partition, environment.stateValues);
    const oppositeValues = this.partitionValues(oppositeStateStore, source.partition, environment.stateValues);
    const sideEntries = this.requireEntries(sideStateStore, sideValues.get(keyId));
    const oppositeEntries = this.requireEntries(oppositeStateStore, oppositeValues.get(keyId));
    const currentEntryId = `${source.topic}\u0000${source.partition}\u0000${source.offset}\u0000${messageIndex}`;
    const matches = await this.matchEntries(operation, message, oppositeEntries, recordContext);
    const tracksUnmatched = operation.joinType === 'outer' ||
      (operation.joinType === 'left' && operation.side === 'left');
    const currentEntry: KafkaStreamsWindowJoinEntry = {
      id: currentEntryId,
      timestamp: message.timestamp,
      value: message.value,
      matched: false,
      outerEmitted: false,
      ...(sideStateStore.headersAware === true ? {
        headers: cloneKafkaRecordHeaders(tracksUnmatched && !matches.matched ? [] : message.headers),
      } : {}),
    };
    const unmatchedLookahead = operation.side === 'left'
      ? BigInt(operation.windows.afterMs)
      : BigInt(operation.windows.beforeMs);
    const outerEmittedImmediately = tracksUnmatched && !matches.matched &&
      message.timestamp + unmatchedLookahead + execution.graceMs < streamTime;
    const currentSideEntries = [...sideEntries, {
      ...currentEntry,
      matched: matches.matched,
      outerEmitted: outerEmittedImmediately,
    }];
    this.writeStateValue(
      sideStateStore,
      source.partition,
      keyBytes,
      currentSideEntries,
      message.timestamp,
      outputBatches,
      environment,
    );
    this.scheduleExpiry(
      execution,
      operation.side === 'left' ? execution.leftExpiryHeap : execution.rightExpiryHeap,
      keyId,
      currentEntryId,
      message.timestamp,
      unmatchedLookahead,
      tracksUnmatched && !outerEmittedImmediately,
    );
    if (matches.matched) {
      this.writeStateValue(
        oppositeStateStore,
        source.partition,
        keyBytes,
        matches.updatedEntries,
        message.timestamp,
        outputBatches,
        environment,
      );
    }
    const outputs = [...matches.outputs];
    if (outerEmittedImmediately) {
      outputs.push({
        ...message,
        value: operation.side === 'left'
          ? await operation.joiner(message.key, message.value, null, recordContext)
          : await operation.joiner(message.key, null, message.value, recordContext),
      });
    }
    return outputs;
  }

  private async matchEntries(
    operation: KafkaStreamsWindowJoinOperation,
    message: KafkaStreamsRecord<unknown, unknown>,
    oppositeEntries: readonly KafkaStreamsWindowJoinEntry[],
    context: KafkaStreamsRecordContext | null,
  ): Promise<{
    readonly matched: boolean;
    readonly updatedEntries: readonly KafkaStreamsWindowJoinEntry[];
    readonly outputs: readonly KafkaStreamsRecord<unknown, unknown>[];
  }> {
    const lowerBound = nonNegativeTimestamp(operation.side === 'left'
      ? message.timestamp - BigInt(operation.windows.beforeMs)
      : message.timestamp - BigInt(operation.windows.afterMs));
    const upperBound = nonNegativeTimestamp(operation.side === 'left'
      ? message.timestamp + BigInt(operation.windows.afterMs)
      : message.timestamp + BigInt(operation.windows.beforeMs));
    const updatedEntries: KafkaStreamsWindowJoinEntry[] = [];
    const outputs: KafkaStreamsRecord<unknown, unknown>[] = [];
    let matched = false;
    for (const oppositeEntry of oppositeEntries) {
      if (oppositeEntry.timestamp < lowerBound || oppositeEntry.timestamp > upperBound) {
        updatedEntries.push(oppositeEntry);
        continue;
      }
      matched = true;
      updatedEntries.push({ ...oppositeEntry, matched: true });
      outputs.push({
        ...message,
        value: operation.side === 'left'
          ? await operation.joiner(message.key, message.value, oppositeEntry.value, context)
          : await operation.joiner(message.key, oppositeEntry.value, message.value, context),
        timestamp: message.timestamp >= oppositeEntry.timestamp ? message.timestamp : oppositeEntry.timestamp,
      });
    }
    return { matched, updatedEntries, outputs };
  }

  private scheduleExpiry(
    execution: KafkaStreamsWindowJoinExecution,
    heap: KafkaStreamsWindowExpiry[],
    keyId: string,
    entryId: string,
    timestamp: bigint,
    unmatchedLookahead: bigint,
    trackUnmatched: boolean,
  ): void {
    if (trackUnmatched) {
      pushWindowExpiry(heap, {
        expiresAt: timestamp + unmatchedLookahead + execution.graceMs,
        keyId,
        entryId,
        action: 'outer',
      });
    }
    pushWindowExpiry(heap, {
      expiresAt: timestamp + execution.retentionMs,
      keyId,
      entryId,
      action: 'retention',
    });
  }
  private partitionValues(
    stateStore: KafkaStreamsStateStore,
    partition: number,
    stateValues: KafkaStreamsWindowJoinState,
  ): Map<string, KafkaStreamsWindowJoinStoredValue> {
    const valuesByPartition = stateValues.get(stateStore.name) ?? new Map();
    const values = valuesByPartition.get(partition) ?? new Map<string, KafkaStreamsWindowJoinStoredValue>();
    valuesByPartition.set(partition, values);
    stateValues.set(stateStore.name, valuesByPartition);
    return values;
  }

  private requireEntries(
    stateStore: KafkaStreamsStateStore,
    stored: KafkaStreamsWindowJoinStoredValue | undefined,
  ): readonly KafkaStreamsWindowJoinEntry[] {
    if (stored === undefined) {
      return [];
    }
    if (!Array.isArray(stored.value)) {
      throw new KafkaProtocolError(`Kafka Streams window state ${stateStore.name} has an invalid value`);
    }
    return stored.value as KafkaStreamsWindowJoinEntry[];
  }

  private windowExpiryHeap(
    operation: KafkaStreamsWindowJoinOperation,
    stateStore: KafkaStreamsStateStore,
    side: 'left' | 'right',
    partition: number,
    stateValues: KafkaStreamsWindowJoinState,
  ): KafkaStreamsWindowExpiry[] {
    const byPartition = this.expiryHeaps.get(stateStore.name) ?? new Map<number, KafkaStreamsWindowExpiry[]>();
    const heap = byPartition.get(partition) ?? [];
    byPartition.set(partition, heap);
    this.expiryHeaps.set(stateStore.name, byPartition);
    const initializedKey = offsetKey(stateStore.name, partition);
    if (this.initializedPartitions.has(initializedKey)) {
      return heap;
    }
    for (const [keyId, stored] of this.partitionValues(stateStore, partition, stateValues)) {
      if (!Array.isArray(stored.value)) {
        throw new KafkaProtocolError(`Kafka Streams window state ${stateStore.name} has an invalid restored value`);
      }
      for (const entry of stored.value as KafkaStreamsWindowJoinEntry[]) {
        if (operation.joinType === 'outer' || (operation.joinType === 'left' && side === 'left')) {
          const unmatchedLookahead = side === 'left'
            ? BigInt(operation.windows.afterMs)
            : BigInt(operation.windows.beforeMs);
          pushWindowExpiry(heap, {
            expiresAt: entry.timestamp + unmatchedLookahead + BigInt(operation.windows.graceMs),
            keyId,
            entryId: entry.id,
            action: 'outer',
          });
        }
        pushWindowExpiry(heap, {
          expiresAt: entry.timestamp + BigInt(operation.windows.beforeMs) +
            BigInt(operation.windows.afterMs) + BigInt(operation.windows.graceMs),
          keyId,
          entryId: entry.id,
          action: 'retention',
        });
      }
    }
    this.initializedPartitions.add(initializedKey);
    return heap;
  }

  private async expireEntries(
    operation: KafkaStreamsWindowJoinOperation,
    stateStore: KafkaStreamsStateStore,
    side: 'left' | 'right',
    heap: KafkaStreamsWindowExpiry[],
    partition: number,
    streamTime: bigint,
    headers: readonly KafkaRecordHeader[],
    context: KafkaStreamsRecordContext | null,
    outputBatches: KafkaStreamsWindowJoinOutputBatches,
    environment: KafkaStreamsWindowJoinEnvironment,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const touched = new Map<string, KafkaStreamsWindowJoinEntry[]>();
    const outputs: KafkaStreamsRecord<unknown, unknown>[] = [];
    while (heap[0] !== undefined && heap[0].expiresAt < streamTime) {
      const expired = popWindowExpiry(heap)!;
      let entries = touched.get(expired.keyId);
      if (entries === undefined) {
        entries = [...this.requireEntries(
          stateStore,
          this.partitionValues(stateStore, partition, environment.stateValues).get(expired.keyId),
        )];
        touched.set(expired.keyId, entries);
      }
      const index = entries.findIndex(({ id }) => id === expired.entryId);
      if (index < 0) {
        continue;
      }
      const entry = entries[index]!;
      if (expired.action === 'retention') {
        entries.splice(index, 1);
        continue;
      }
      if (!entry.matched && !entry.outerEmitted) {
        const key = stateStore.keySerde.deserialize(stateKeyFromId(expired.keyId));
        if (key === null) {
          throw new KafkaProtocolError(`Kafka Streams window state ${stateStore.name} restored a null key`);
        }
        outputs.push({
          key,
          value: side === 'left'
            ? await operation.joiner(key, entry.value, null, context)
            : await operation.joiner(key, null, entry.value, context),
          timestamp: entry.timestamp,
          headers,
        });
        entries[index] = { ...entry, outerEmitted: true };
      }
    }
    for (const [keyId, entries] of touched) {
      this.writeStateValue(
        stateStore,
        partition,
        stateKeyFromId(keyId),
        entries.length === 0 ? null : entries,
        streamTime,
        outputBatches,
        environment,
      );
    }
    return outputs;
  }

  private writeStateValue(
    stateStore: KafkaStreamsStateStore,
    partition: number,
    keyBytes: Uint8Array,
    value: unknown | null,
    timestamp: bigint,
    outputBatches: KafkaStreamsWindowJoinOutputBatches,
    environment: KafkaStreamsWindowJoinEnvironment,
  ): void {
    const values = this.partitionValues(stateStore, partition, environment.stateValues);
    const keyId = stateKeyId(keyBytes);
    const encodedValue = stateStore.valueSerde.serialize(value);
    const changelogTopic = `${environment.applicationId}-${stateStore.name}-changelog`;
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
      values.delete(keyId);
    } else {
      values.set(keyId, { value, timestamp });
    }
  }
}
