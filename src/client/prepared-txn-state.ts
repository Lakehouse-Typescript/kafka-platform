import { KafkaProtocolError } from '../errors.js';

export class KafkaPreparedTxnState {
  readonly producerId: bigint;

  readonly producerEpoch: number;

  constructor();

  constructor(serializedState: string | null);

  constructor(producerId: bigint, producerEpoch: number);

  constructor(producerIdOrState?: bigint | string | null, producerEpoch?: number) {
    if (typeof producerIdOrState === 'bigint') {
      if (producerEpoch === undefined || !Number.isSafeInteger(producerEpoch) ||
        producerIdOrState < 0n || producerIdOrState > 0x7fff_ffff_ffff_ffffn ||
        producerEpoch < 0 || producerEpoch > 0x7fff) {
        throw new KafkaProtocolError('Prepared Kafka transaction identity is invalid');
      }
      this.producerId = producerIdOrState;
      this.producerEpoch = producerEpoch;
      return;
    }
    if (producerEpoch !== undefined) {
      throw new KafkaProtocolError('Prepared Kafka transaction identity is invalid');
    }
    if (producerIdOrState === undefined || producerIdOrState === null || producerIdOrState === '') {
      this.producerId = -1n;
      this.producerEpoch = -1;
      return;
    }
    const parts = producerIdOrState.split(':');
    if (parts.length !== 2 || !/^(0|[1-9][0-9]*)$/u.test(parts[0]!) || !/^(0|[1-9][0-9]*)$/u.test(parts[1]!)) {
      throw new KafkaProtocolError('Serialized prepared Kafka transaction state is invalid');
    }
    const parsedProducerId = BigInt(parts[0]!);
    const parsedProducerEpoch = Number(parts[1]);
    if (parsedProducerId > 0x7fff_ffff_ffff_ffffn || !Number.isSafeInteger(parsedProducerEpoch) ||
      parsedProducerEpoch > 0x7fff) {
      throw new KafkaProtocolError('Serialized prepared Kafka transaction identity is outside the supported range');
    }
    this.producerId = parsedProducerId;
    this.producerEpoch = parsedProducerEpoch;
  }

  hasTransaction(): boolean {
    return this.producerId !== -1n;
  }

  equals(other: KafkaPreparedTxnState): boolean {
    return this.producerId === other.producerId && this.producerEpoch === other.producerEpoch;
  }

  toString(): string {
    return this.hasTransaction() ? `${this.producerId}:${this.producerEpoch}` : '';
  }
}
