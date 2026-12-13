import { KafkaProtocolError } from '../errors.js';
import type { KafkaStreamsRecord } from './streams-builder.js';

export function normalizeMappedRecord(
  mapped: unknown,
  previous: KafkaStreamsRecord<unknown, unknown>,
): KafkaStreamsRecord<unknown, unknown> {
  if (mapped === null || typeof mapped !== 'object') {
    throw new KafkaProtocolError('Kafka Streams map must return a record with key and value');
  }
  const candidate = mapped as Partial<KafkaStreamsRecord<unknown, unknown>>;
  if (candidate.key === undefined || candidate.value === undefined) {
    throw new KafkaProtocolError('Kafka Streams map must return a record with key and value');
  }
  const timestamp = candidate.timestamp ?? previous.timestamp;
  const headers = candidate.headers ?? previous.headers;
  if (typeof timestamp !== 'bigint' || !Array.isArray(headers)) {
    throw new KafkaProtocolError('Kafka Streams map returned an invalid timestamp or headers value');
  }
  const recordContext = candidate.recordContext === undefined
    ? previous.recordContext
    : candidate.recordContext;
  return {
    key: candidate.key,
    value: candidate.value,
    timestamp,
    headers,
    ...(recordContext === undefined ? {} : { recordContext }),
  };
}

export function requireIterable(value: unknown): Iterable<unknown> {
  if (value === null || (typeof value !== 'object' && typeof value !== 'string') ||
    typeof (value as { readonly [Symbol.iterator]?: unknown })[Symbol.iterator] !== 'function') {
    throw new KafkaProtocolError('Kafka Streams flatMap must return an iterable of records or values');
  }
  return value as Iterable<unknown>;
}
