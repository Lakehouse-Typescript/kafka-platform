import { KafkaProtocolError } from '../errors.js';

const maximumTaskIdPart = 0x7fff_ffff;

function validateTaskIdPart(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > maximumTaskIdPart) {
    throw new KafkaProtocolError(`Kafka Streams task ${name} must be a non-negative INT32`);
  }
}

/** Identifies one Streams subtopology partition. */
export class KafkaStreamsTaskId {
  constructor(
    readonly subtopology: number,
    readonly partition: number,
  ) {
    validateTaskIdPart(subtopology, 'subtopology');
    validateTaskIdPart(partition, 'partition');
    Object.freeze(this);
  }

  static parse(value: string): KafkaStreamsTaskId {
    if (typeof value !== 'string') {
      throw new KafkaProtocolError('Kafka Streams task ID must be a string');
    }
    const match = /^(0|[1-9]\d*)_(0|[1-9]\d*)$/.exec(value);
    if (match === null) {
      throw new KafkaProtocolError(`Kafka Streams task ID ${value} is invalid`);
    }
    const subtopology = Number(match[1]);
    const partition = Number(match[2]);
    try {
      return new KafkaStreamsTaskId(subtopology, partition);
    } catch (cause) {
      throw new KafkaProtocolError(`Kafka Streams task ID ${value} is invalid`, { cause });
    }
  }

  compareTo(other: KafkaStreamsTaskId): number {
    return this.subtopology - other.subtopology || this.partition - other.partition;
  }

  equals(other: unknown): other is KafkaStreamsTaskId {
    return other instanceof KafkaStreamsTaskId &&
      this.subtopology === other.subtopology && this.partition === other.partition;
  }

  hashCode(): number {
    return (31 * (31 + this.subtopology) + this.partition) | 0;
  }

  toString(): string {
    return `${this.subtopology}_${this.partition}`;
  }
}
