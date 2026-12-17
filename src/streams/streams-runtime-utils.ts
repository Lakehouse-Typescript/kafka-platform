import { createHash } from 'node:crypto';
import { join } from 'node:path';
import type {
  KafkaStreamsGlobalStateStore,
  KafkaStreamsRepartitionTopic,
  KafkaStreamsStateStore,
} from './streams-types.js';
import { KafkaProtocolError } from '../errors.js';
import { compileKafkaStreamsTopicPattern } from './streams-pattern.js';
import type { KafkaRecordHeader } from '../protocol/produce.js';

export function isKafkaStreamsStateStoreSource(topic: string, store: KafkaStreamsStateStore,
  sourceTopics: readonly string[] | undefined, physicalTopicName: (topic: string) => string): boolean {
  return (sourceTopics ?? [store.sourceTopic]).some((source) => physicalTopicName(source) === topic);
}

export function validateKafkaStreamsInternalTopicName(topicName: string, topicKind: string): void {
  if (topicName.length > 249 || !/^[a-zA-Z0-9._-]+$/.test(topicName) ||
    topicName === '.' || topicName === '..') {
    throw new KafkaProtocolError(`Kafka Streams ${topicKind} topic name ${topicName} is invalid`);
  }
}

export function validateGlobalStoreDefinitions(
  globalStores: readonly KafkaStreamsGlobalStateStore[],
  stateStores: readonly KafkaStreamsStateStore[],
): void {
  const names = new Set(stateStores.map(({ name }) => name));
  for (const store of globalStores) {
    const invalidName = !/^[a-zA-Z0-9._-]{1,249}$/.test(store.name) || store.name === '.' || store.name === '..';
    const invalidTopic = !/^[a-zA-Z0-9._-]{1,249}$/.test(store.sourceTopic) ||
      store.sourceTopic === '.' || store.sourceTopic === '..';
    if (names.has(store.name) || invalidName || invalidTopic) {
      throw new KafkaProtocolError(`Kafka Streams global store ${store.name} has invalid metadata`);
    }
    names.add(store.name);
  }
}

export function validateKafkaStreamsRepartitionTopicDefinition(topic: KafkaStreamsRepartitionTopic): void {
  const sourceTopicPatterns = topic.sourceTopicPatterns ?? [];
  if ((topic.sourceTopics.length === 0 && sourceTopicPatterns.length === 0) || topic.sourceTopics.some((sourceTopic) =>
    typeof sourceTopic !== 'string' || sourceTopic.length === 0)) {
    throw new KafkaProtocolError(`Kafka Streams repartition topic ${topic.name} requires source topics`);
  }
  sourceTopicPatterns.forEach(compileKafkaStreamsTopicPattern);
  if (topic.numberOfPartitions !== undefined &&
    (!Number.isSafeInteger(topic.numberOfPartitions) || topic.numberOfPartitions < 1 ||
      topic.numberOfPartitions > 0x7fff_ffff)) {
    throw new KafkaProtocolError(`Kafka Streams repartition topic ${topic.name} has an invalid partition count`);
  }
  if (topic.partitioner !== undefined && typeof topic.partitioner !== 'function') {
    throw new KafkaProtocolError(`Kafka Streams repartition topic ${topic.name} has an invalid partitioner`);
  }
}

export function offsetKey(topic: string, partition: number): string {
  return topic + '\u0000' + partition;
}

export function decodeTimestampedValue(value: Uint8Array): { readonly timestamp: bigint; readonly value: Uint8Array } {
  if (value.byteLength < 8) {
    throw new KafkaProtocolError('Kafka Streams changelog value is shorter than its timestamp prefix');
  }
  return {
    timestamp: new DataView(value.buffer, value.byteOffset, value.byteLength).getBigInt64(0, false),
    value: value.subarray(8),
  };
}

export function stateStoreTopicName(applicationId: string, stateStore: KafkaStreamsStateStore): string {
  return `${applicationId}-${stateStore.name}-changelog`;
}

export function kafkaStreamsApplicationStateDirectory(stateDirectory: string, applicationId: string): string {
  const applicationDirectory = encodeURIComponent(applicationId).replaceAll('.', '%2E');
  return join(stateDirectory, applicationDirectory);
}

export function stateKeyId(key: Uint8Array): string {
  let value = '';
  for (const byte of key) {
    value += byte.toString(16).padStart(2, '0');
  }
  return value;
}

export function stateKeyFromId(keyId: string): Uint8Array {
  const key = new Uint8Array(keyId.length / 2);
  for (let index = 0; index < key.byteLength; index += 1) {
    key[index] = Number.parseInt(keyId.slice(index * 2, index * 2 + 2), 16);
  }
  return key;
}

export function compareSerializedKeys(left: Uint8Array, right: Uint8Array): number {
  const length = Math.min(left.byteLength, right.byteLength);
  for (let index = 0; index < length; index += 1) {
    const difference = left[index]! - right[index]!;
    if (difference !== 0) {
      return difference;
    }
  }
  return left.byteLength - right.byteLength;
}

export function cloneStateStoreValue(stateStore: KafkaStreamsStateStore, value: unknown): unknown {
  const serialized = stateStore.valueSerde.serialize(value);
  if (serialized === null) {
    throw new KafkaProtocolError(`Kafka Streams state store ${stateStore.name} serialized a live value to null`);
  }
  const cloned = stateStore.valueSerde.deserialize(new Uint8Array(serialized));
  if (cloned === null) {
    throw new KafkaProtocolError(`Kafka Streams state store ${stateStore.name} deserialized a live value as null`);
  }
  return cloned;
}

export function cloneKafkaRecordHeaders(headers: readonly KafkaRecordHeader[]): readonly KafkaRecordHeader[] {
  if (!Array.isArray(headers)) {
    throw new KafkaProtocolError('Kafka Streams record headers must be an array');
  }
  return Object.freeze(headers.map((header) => {
    if (header === null || typeof header !== 'object' || typeof header.key !== 'string' ||
      (header.value !== null && typeof header.value !== 'string' && !(header.value instanceof Uint8Array))) {
      throw new KafkaProtocolError('Kafka Streams record headers contain an invalid entry');
    }
    return Object.freeze({
      key: header.key,
      value: header.value === null || typeof header.value === 'string'
        ? header.value
        : new Uint8Array(header.value),
    });
  }));
}

export function timestampedValue(value: Uint8Array | null, timestamp: bigint): Uint8Array | null {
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

export function transactionIdForAssignment(
  applicationId: string,
  assignment: readonly { readonly topic: string; readonly partition: number }[],
): string {
  const canonicalAssignment = [...assignment]
    .sort((left, right) => {
      if (left.topic !== right.topic) {
        return left.topic < right.topic ? -1 : 1;
      }
      return left.partition - right.partition;
    })
    .map(({ topic, partition }) => [topic, partition]);
  return 'kafka-streams-' + createHash('sha256')
    .update(applicationId)
    .update('\u0000')
    .update(JSON.stringify(canonicalAssignment))
    .digest('hex');
}

export function createRunController(signal: AbortSignal | undefined): {
  readonly controller: AbortController;
  readonly removeExternalAbortListener: () => void;
} {
  const controller = new AbortController();
  if (signal === undefined) {
    return { controller, removeExternalAbortListener: () => undefined };
  }
  const abort = (): void => controller.abort(signal.reason);
  if (signal.aborted) {
    abort();
  } else {
    signal.addEventListener('abort', abort, { once: true });
  }
  return {
    controller,
    removeExternalAbortListener: () => signal.removeEventListener('abort', abort),
  };
}
