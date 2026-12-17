import { KafkaProtocolError } from '../errors.js';
import type {
  KafkaStreamsJoinOptions,
  KafkaStreamsRepartitionOptions,
  KafkaStreamsWindowJoinOptions,
} from './streams-types.js';

export function validateStreamsTopicName(name: string, topicKind: string): void {
  if (name.length > 249 || !/^[a-zA-Z0-9._-]+$/.test(name) || name === '.' || name === '..') {
    throw new KafkaProtocolError(`Kafka Streams ${topicKind} name must be a valid Kafka topic name`);
  }
}

export function validateRepartitionOptions<Key, Value>(
  options: KafkaStreamsRepartitionOptions<Key, Value>,
): void {
  if (options === null || typeof options !== 'object') {
    throw new KafkaProtocolError('Kafka Streams repartition options must be an object');
  }
  if (options.numberOfPartitions !== undefined &&
    (!Number.isSafeInteger(options.numberOfPartitions) || options.numberOfPartitions < 1 ||
      options.numberOfPartitions > 0x7fff_ffff)) {
    throw new KafkaProtocolError('Kafka Streams repartition numberOfPartitions must be a positive INT32');
  }
  if (options.partitionCountSourceTopic !== undefined &&
    (typeof options.partitionCountSourceTopic !== 'string' || options.partitionCountSourceTopic.trim().length === 0)) {
    throw new KafkaProtocolError('Kafka Streams repartition partition-count source must be a non-empty topic name');
  }
  if (options.partitioner !== undefined && typeof options.partitioner !== 'function') {
    throw new KafkaProtocolError('Kafka Streams repartition partitioner must be a function');
  }
}

export function validateJoinOptions<Value>(options: KafkaStreamsJoinOptions<Value>): void {
  if (options === null || typeof options !== 'object') {
    throw new KafkaProtocolError('Kafka Streams join options must be an object');
  }
  if (options.name !== undefined && (typeof options.name !== 'string' || options.name.trim().length === 0)) {
    throw new KafkaProtocolError('Kafka Streams join name must be a non-empty string');
  }
}

export function validateWindowJoinOptions<Key, Value>(options: KafkaStreamsWindowJoinOptions<Key, Value>): void {
  if (options === null || typeof options !== 'object') {
    throw new KafkaProtocolError('Kafka Streams window join options must be an object');
  }
  if (options.name !== undefined && (typeof options.name !== 'string' || options.name.trim().length === 0)) {
    throw new KafkaProtocolError('Kafka Streams window join name must be a non-empty string');
  }
  if (options.name !== undefined) {
    validateStreamsTopicName(`${options.name}-left-repartition`, 'repartition topic');
    validateStreamsTopicName(`${options.name}-right-repartition`, 'repartition topic');
  }
  if (options.storeName !== undefined) {
    for (const suffix of ['left', 'right', 'stream-time']) {
      validateStreamsTopicName(`${options.storeName}-${suffix}`, 'state store');
    }
  }
  if (options.numberOfPartitions !== undefined &&
    (!Number.isSafeInteger(options.numberOfPartitions) || options.numberOfPartitions < 1 ||
      options.numberOfPartitions > 0x7fff_ffff)) {
    throw new KafkaProtocolError('Kafka Streams window join numberOfPartitions must be a positive INT32');
  }
}
