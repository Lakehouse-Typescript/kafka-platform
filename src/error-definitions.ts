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

/** A broker may have committed the batch before its acknowledgement was lost. */
export class KafkaDeliveryTimeoutError extends KafkaTransportError {
  readonly outcome = 'unknown';

  constructor(readonly deliveryTimeoutMs: number, cause: Error) {
    super('Kafka Produce delivery deadline expired', { cause });
    this.name = 'KafkaDeliveryTimeoutError';
  }
}

export class KafkaProducerBufferFullError extends Error {
  constructor(readonly requestedBytes: number, readonly availableBytes: number) {
    super(`Kafka producer buffer needs ${requestedBytes} bytes with ${availableBytes} bytes available`);
    this.name = 'KafkaProducerBufferFullError';
  }
}

export class RetryableMetadataSnapshotFetchError extends Error {}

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

/** Match KafkaBrokerError and optionally narrow its errorCode. */
export function isKafkaBrokerError<
  Value extends KafkaBrokerError['errorCode'],
>(
  error: unknown, code: Value, ...others: Value[]
): error is KafkaBrokerError & { readonly errorCode: Value };
export function isKafkaBrokerError(
  error: unknown, ...codes: KafkaBrokerError['errorCode'][]
): error is KafkaBrokerError;
export function isKafkaBrokerError(
  error: unknown, ...codes: KafkaBrokerError['errorCode'][]
): error is KafkaBrokerError {
  return error instanceof KafkaBrokerError &&
    (codes.length === 0 || codes.includes(error.errorCode));
}

export function isKafkaBootstrapResolutionError(error: unknown): error is KafkaBootstrapResolutionError {
  return error instanceof KafkaBootstrapResolutionError;
}

export function isKafkaProtocolError(error: unknown): error is KafkaProtocolError {
  return error instanceof KafkaProtocolError;
}

export function isKafkaDeliveryTimeoutError(error: unknown): error is KafkaDeliveryTimeoutError {
  return error instanceof KafkaDeliveryTimeoutError;
}

export function isKafkaProducerBufferFullError(error: unknown): error is KafkaProducerBufferFullError {
  return error instanceof KafkaProducerBufferFullError;
}

export function isKafkaTransportError(error: unknown): error is KafkaTransportError {
  return error instanceof KafkaTransportError;
}

export function isKafkaStreamsTopologyDescriptionPermanentFailure(error: unknown): error is KafkaStreamsTopologyDescriptionPermanentFailure {
  return error instanceof KafkaStreamsTopologyDescriptionPermanentFailure;
}

export function isKafkaStreamsTopologyDescriptionTransientFailure(error: unknown): error is KafkaStreamsTopologyDescriptionTransientFailure {
  return error instanceof KafkaStreamsTopologyDescriptionTransientFailure;
}

export function isKafkaConnectRestError<Value extends KafkaConnectRestError['status']>(
  error: unknown, status: Value, ...others: Value[]
): error is KafkaConnectRestError & { readonly status: Value };
export function isKafkaConnectRestError(error: unknown, ...statuses: KafkaConnectRestError['status'][]): error is KafkaConnectRestError;
export function isKafkaConnectRestError(error: unknown, ...statuses: KafkaConnectRestError['status'][]): error is KafkaConnectRestError {
  return error instanceof KafkaConnectRestError &&
    (statuses.length === 0 || statuses.includes(error.status));
}

export function isKafkaBrokerConnectionError(error: unknown): error is KafkaBrokerConnectionError {
  return error instanceof KafkaBrokerConnectionError;
}

export function isKafkaCorruptMessageError(error: unknown): error is KafkaCorruptMessageError {
  return error instanceof KafkaCorruptMessageError;
}

export function isKafkaInvalidRecordError(error: unknown): error is KafkaInvalidRecordError {
  return error instanceof KafkaInvalidRecordError;
}

export function isKafkaMetadataCommitTimeoutError(error: unknown): error is KafkaMetadataCommitTimeoutError {
  return error instanceof KafkaMetadataCommitTimeoutError;
}

export function isKafkaProduceError(error: unknown): error is KafkaProduceError {
  return error instanceof KafkaProduceError;
}

export function isKafkaStreamsApplicationShutdownError(error: unknown): error is KafkaStreamsApplicationShutdownError {
  return error instanceof KafkaStreamsApplicationShutdownError;
}

export function isKafkaStreamsTaskMigrationError(error: unknown): error is KafkaStreamsTaskMigrationError {
  return error instanceof KafkaStreamsTaskMigrationError;
}

export function isRetryableMetadataSnapshotFetchError(error: unknown): error is RetryableMetadataSnapshotFetchError {
  return error instanceof RetryableMetadataSnapshotFetchError;
}
