import { invalidProducerIdMapping, producerFenced } from '../protocol/error-codes.js';
import type { KafkaTransactionPartition, KafkaTransactionStatus } from '../protocol/transaction-state.js';

export interface KafkaTransactionProducerIdentityValue {
  readonly producerId: bigint;
  readonly producerEpoch: number;
}

export interface KafkaTransactionProducerStateIdentity extends KafkaTransactionProducerIdentityValue {
  readonly nextProducerId: bigint;
  readonly nextProducerEpoch: number;
}

export function clientProducerIdentity(state: KafkaTransactionProducerStateIdentity): KafkaTransactionProducerIdentityValue {
  return state.nextProducerId === -1n
    ? { producerId: state.producerId, producerEpoch: state.producerEpoch }
    : { producerId: state.nextProducerId, producerEpoch: state.nextProducerEpoch };
}

export function expectedProducerIdentity(options: {
  readonly expectedProducerId?: bigint;
  readonly expectedProducerEpoch?: number;
}): KafkaTransactionProducerIdentityValue | undefined {
  if (options.expectedProducerId === undefined || options.expectedProducerEpoch === undefined) {
    return undefined;
  }
  return { producerId: options.expectedProducerId, producerEpoch: options.expectedProducerEpoch };
}

export function sameProducerIdentity(
  left: KafkaTransactionProducerIdentityValue,
  right: KafkaTransactionProducerIdentityValue,
): boolean {
  return left.producerId === right.producerId && left.producerEpoch === right.producerEpoch;
}

export function validateProducer(
  state: KafkaTransactionProducerStateIdentity | undefined,
  producerId: bigint,
  producerEpoch: number,
): number {
  if (!state || clientProducerIdentity(state).producerId !== producerId) {
    return invalidProducerIdMapping;
  }
  if (clientProducerIdentity(state).producerEpoch !== producerEpoch) {
    return producerFenced;
  }
  return 0;
}

export function partitionKey(partition: KafkaTransactionPartition): string {
  return JSON.stringify([partition.topic, partition.partition]);
}

export function isPreparingTransaction(transaction: { readonly status: KafkaTransactionStatus } | undefined): boolean {
  return transaction?.status === 'preparing_commit' || transaction?.status === 'preparing_abort';
}
