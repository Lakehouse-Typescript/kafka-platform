export class KafkaProtocolError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'KafkaProtocolError';
  }
}

export class KafkaCorruptMessageError extends KafkaProtocolError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'KafkaCorruptMessageError';
  }
}

export class KafkaInvalidRecordError extends KafkaProtocolError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'KafkaInvalidRecordError';
  }
}

export class KafkaMetadataCommitTimeoutError extends KafkaProtocolError {
  constructor(topic: string) {
    super(`Timed out waiting for Kafka topic ${topic} metadata to commit`);
    this.name = 'KafkaMetadataCommitTimeoutError';
  }
}

export class KafkaProduceError extends KafkaProtocolError {
  constructor(
    readonly errorCode: number,
    message: string,
    readonly baseOffset: bigint | undefined = undefined,
    readonly endOffset: bigint | undefined = undefined,
  ) {
    super(message);
    this.name = 'KafkaProduceError';
  }
}

export class KafkaTransportError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'KafkaTransportError';
  }
}

export class KafkaBootstrapResolutionError extends Error {
  constructor(
    readonly addresses: readonly string[],
    readonly timeoutMs: number,
    cause?: unknown,
  ) {
    super(
      `Kafka bootstrap address resolution timed out after ${timeoutMs} ms for ${addresses.join(', ')}`,
      { cause },
    );
    this.name = 'KafkaBootstrapResolutionError';
  }
}

export interface KafkaBrokerErrorOptions {
  readonly topic?: string;
  readonly partition?: number;
  readonly cause?: unknown;
}

export class KafkaBrokerError extends Error {
  readonly errorCode: number;
  readonly topic: string | undefined;
  readonly partition: number | undefined;

  constructor(errorCode: number, message: string, options: KafkaBrokerErrorOptions = {}) {
    super(message, { cause: options.cause });
    this.name = 'KafkaBrokerError';
    this.errorCode = errorCode;
    this.topic = options.topic;
    this.partition = options.partition;
  }
}
