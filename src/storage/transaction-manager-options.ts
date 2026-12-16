import { KafkaProtocolError } from '../errors.js';
import type { KafkaTransactionManagerOptions } from './transaction-manager.js';

export const defaultMaxTransactionTimeoutMs = 900_000;

export function validateTransactionManagerOptions(options: KafkaTransactionManagerOptions): void {
  if (options.stateTopicPartitions !== undefined && (!Number.isSafeInteger(options.stateTopicPartitions) ||
    options.stateTopicPartitions < 1 || options.stateTopicPartitions > 0x7fff_ffff)) {
    throw new KafkaProtocolError('Kafka transaction state topic partition count must be a positive INT32');
  }
  if (options.brokerId !== undefined &&
    (!Number.isSafeInteger(options.brokerId) || options.brokerId < 0 || options.brokerId > 0x7fff_ffff)) {
    throw new KafkaProtocolError('Kafka transaction coordinator broker ID must be a non-negative INT32');
  }
  const maxTransactionTimeoutMs = options.maxTransactionTimeoutMs ?? defaultMaxTransactionTimeoutMs;
  if (!Number.isSafeInteger(maxTransactionTimeoutMs) || maxTransactionTimeoutMs < 1 ||
    maxTransactionTimeoutMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka maximum transaction timeout must be a positive INT32');
  }
}
