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

export class KafkaProtocolError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'KafkaProtocolError';
  }
}

export class KafkaStreamsTaskMigrationError extends Error {
  constructor(cause: unknown) {
    super('Kafka Streams task lost its group membership during commit', {
      cause,
    });
    this.name = 'KafkaStreamsTaskMigrationError';
  }
}

export class KafkaStreamsTopologyDescriptionPermanentFailure extends Error {}

export class KafkaStreamsTopologyDescriptionTransientFailure extends Error {}

export class KafkaTransportError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'KafkaTransportError';
  }
}

export class RetryableMetadataSnapshotFetchError extends Error {}

export class SchemaRegistryError extends Error {
  override readonly name = 'SchemaRegistryError';

  constructor(
    readonly status: number,
    readonly errorCode: number,
    message: string,
  ) {
    super(message);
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

export interface KafkaBrokerErrorOptions {
  readonly topic?: string;
  readonly partition?: number;
  readonly cause?: unknown;
}

export class KafkaBrokerError extends Error {
  readonly errorCode: number;
  readonly topic: string | undefined;
  readonly partition: number | undefined;

  constructor(
    errorCode: number,
    message: string,
    options: KafkaBrokerErrorOptions = {},
  ) {
    super(message, { cause: options.cause });
    this.name = 'KafkaBrokerError';
    this.errorCode = errorCode;
    this.topic = options.topic;
    this.partition = options.partition;
  }
}

export class KafkaBrokerConnectionError extends KafkaTransportError {
  constructor(
    readonly brokerId: number,
    cause: unknown,
  ) {
    super(`Kafka broker ${brokerId} is unavailable`, {
      cause: cause instanceof Error ? cause : new Error(String(cause)),
    });
    this.name = 'KafkaBrokerConnectionError';
  }
}

export class KafkaStreamsApplicationShutdownError extends KafkaProtocolError {
  constructor() {
    super('Kafka Streams application shutdown was requested by the group');
    this.name = 'KafkaStreamsApplicationShutdownError';
  }
}

export const maxLogicalTypeDepth = 100;

export class LogicalSchemaTooDeepError extends Error {
  constructor() {
    super(
      `Schema nests types more than ${maxLogicalTypeDepth} deep with its named types inlined`,
    );
    this.name = 'LogicalSchemaTooDeepError';
  }
}

export class KafkaConnectRestError extends Error {
  readonly status: number;
  readonly statusText: string;
  readonly method: string;
  readonly url: string;
  readonly responseBody: unknown;
  readonly errorCode?: number;

  constructor(options: {
    readonly status: number;
    readonly statusText: string;
    readonly method: string;
    readonly url: string;
    readonly responseBody: unknown;
  }) {
    const body = errorResponseRecord(options.responseBody);
    const bodyMessage = body?.['message'];
    let message: string;
    if (typeof bodyMessage === 'string') {
      message = bodyMessage;
    } else if (
      typeof options.responseBody === 'string' &&
      options.responseBody.length > 0
    ) {
      message = options.responseBody;
    } else {
      const statusText =
        options.statusText.length === 0 ? '' : ` ${options.statusText}`;
      message = `${options.method} ${options.url} returned HTTP ${options.status}${statusText}`;
    }
    super(message);
    this.name = 'KafkaConnectRestError';
    this.status = options.status;
    this.statusText = options.statusText;
    this.method = options.method;
    this.url = options.url;
    this.responseBody = options.responseBody;
    if (typeof body?.['error_code'] === 'number') {
      this.errorCode = body['error_code'];
    }
  }
}

function errorResponseRecord(
  value: unknown,
): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return undefined;
  }
  return value as Record<string, unknown>;
}
