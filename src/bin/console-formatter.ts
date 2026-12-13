import { KafkaProtocolError } from '../errors.js';
import type { KafkaConsumerRecord } from '../client/kafka-consumer.js';

export interface FormatterOptions {
  readonly printTimestamp: boolean;
  readonly printPartition: boolean;
  readonly printOffset: boolean;
  readonly printDelivery: boolean;
  readonly printEpoch: boolean;
  readonly printHeaders: boolean;
  readonly printKey: boolean;
  readonly printValue: boolean;
  readonly keySeparator: Buffer;
  readonly lineSeparator: Buffer;
  readonly headersSeparator: Buffer;
  readonly nullLiteral: Buffer;
  readonly keyDeserializer: string | undefined;
  readonly valueDeserializer: string | undefined;
  readonly headersDeserializer: string | undefined;
}
export type FormatterKind = 'default' | 'logging' | 'noop';

export function propertyBoolean(properties: ReadonlyMap<string, string>, name: string, fallback: boolean): boolean {
  const value = properties.get(name);
  if (value === undefined) {
    return fallback;
  }
  if (value.toLowerCase() === 'true') {
    return true;
  }
  if (value.toLowerCase() === 'false') {
    return false;
  }
  throw new KafkaProtocolError('Kafka property ' + name + ' must be true or false');
}

function decodeEscapes(value: string): string {
  let decoded = '';
  for (let index = 0; index < value.length; index += 1) {
    const character = value[index];
    if (character !== '\\' || index + 1 >= value.length) {
      decoded += character;
      continue;
    }
    const escaped = value[index + 1];
    if (escaped === 't') {
      decoded += '\t';
      index += 1;
    } else if (escaped === 'n') {
      decoded += '\n';
      index += 1;
    } else if (escaped === 'r') {
      decoded += '\r';
      index += 1;
    } else if (escaped === '\\') {
      decoded += '\\';
      index += 1;
    } else if (escaped === 'u' && /^[\da-f]{4}$/iu.test(value.slice(index + 2, index + 6))) {
      decoded += String.fromCharCode(Number.parseInt(value.slice(index + 2, index + 6), 16));
      index += 5;
    } else {
      decoded += character;
    }
  }
  return decoded;
}

export function commandProperties(values: readonly string[] | undefined): Map<string, string> {
  const properties = new Map<string, string>();
  for (const entry of values ?? []) {
    const separator = entry.indexOf('=');
    if (separator <= 0) {
      throw new KafkaProtocolError('Kafka formatter property ' + entry + ' must use key=value format');
    }
    const key = entry.slice(0, separator).trim();
    if (key.length === 0) {
      throw new KafkaProtocolError('Kafka formatter property names must not be empty');
    }
    properties.set(key, entry.slice(separator + 1));
  }
  return properties;
}

export function formatterKind(name: string | undefined): FormatterKind {
  if (name === undefined || name === 'org.apache.kafka.tools.consumer.DefaultMessageFormatter' ||
    name === 'DefaultMessageFormatter') {
    return 'default';
  }
  if (name === 'org.apache.kafka.tools.consumer.LoggingMessageFormatter' || name === 'LoggingMessageFormatter') {
    return 'logging';
  }
  if (name === 'org.apache.kafka.tools.consumer.NoOpMessageFormatter' || name === 'NoOpMessageFormatter') {
    return 'noop';
  }
  throw new KafkaProtocolError('Custom Java message formatters are not available in the TypeScript console consumer');
}

export function parseFormatterOptions(properties: ReadonlyMap<string, string>): FormatterOptions {
  const parseBoolean = (name: string, fallback: boolean): boolean => propertyBoolean(properties, name, fallback);
  const bytes = (name: string, fallback: string): Buffer =>
    Buffer.from(decodeEscapes(properties.get(name) ?? fallback), 'utf8');
  return {
    printTimestamp: parseBoolean('print.timestamp', false),
    printPartition: parseBoolean('print.partition', false),
    printOffset: parseBoolean('print.offset', false),
    printDelivery: parseBoolean('print.delivery', false),
    printEpoch: parseBoolean('print.epoch', false),
    printHeaders: parseBoolean('print.headers', false),
    printKey: parseBoolean('print.key', false),
    printValue: parseBoolean('print.value', true),
    keySeparator: bytes('key.separator', '\\t'),
    lineSeparator: bytes('line.separator', '\\n'),
    headersSeparator: bytes('headers.separator', ','),
    nullLiteral: bytes('null.literal', 'null'),
    keyDeserializer: properties.get('key.deserializer'),
    valueDeserializer: properties.get('value.deserializer'),
    headersDeserializer: properties.get('headers.deserializer') ?? properties.get('header.deserializer'),
  };
}

function valueBytes(
  value: Uint8Array | null,
  deserializer: string | undefined,
  nullLiteral: Buffer,
): Buffer {
  const bytes = value === null ? nullLiteral : Buffer.from(value);
  if (deserializer === undefined || deserializer.length === 0) {
    return bytes;
  }
  const simpleName = deserializer.split('.').at(-1);
  switch (simpleName) {
    case 'ByteArrayDeserializer':
    case 'BytesDeserializer':
    case 'StringDeserializer':
      return bytes;
    case 'LongDeserializer':
      if (bytes.byteLength !== 8) {
        throw new KafkaProtocolError('LongDeserializer requires an 8-byte Kafka field');
      }
      return Buffer.from(bytes.readBigInt64BE(0).toString(), 'utf8');
    case 'IntegerDeserializer':
      if (bytes.byteLength !== 4) {
        throw new KafkaProtocolError('IntegerDeserializer requires a 4-byte Kafka field');
      }
      return Buffer.from(String(bytes.readInt32BE(0)), 'utf8');
    case 'ShortDeserializer':
      if (bytes.byteLength !== 2) {
        throw new KafkaProtocolError('ShortDeserializer requires a 2-byte Kafka field');
      }
      return Buffer.from(String(bytes.readInt16BE(0)), 'utf8');
    case 'FloatDeserializer':
      if (bytes.byteLength !== 4) {
        throw new KafkaProtocolError('FloatDeserializer requires a 4-byte Kafka field');
      }
      return Buffer.from(String(bytes.readFloatBE(0)), 'utf8');
    case 'DoubleDeserializer':
      if (bytes.byteLength !== 8) {
        throw new KafkaProtocolError('DoubleDeserializer requires an 8-byte Kafka field');
      }
      return Buffer.from(String(bytes.readDoubleBE(0)), 'utf8');
    case 'BooleanDeserializer':
      if (bytes.byteLength !== 1 || (bytes[0] !== 0 && bytes[0] !== 1)) {
        throw new KafkaProtocolError('BooleanDeserializer requires a one-byte boolean field');
      }
      return Buffer.from(bytes[0] === 1 ? 'true' : 'false', 'utf8');
    case 'UUIDDeserializer': {
      if (bytes.byteLength !== 16) {
        throw new KafkaProtocolError('UUIDDeserializer requires a 16-byte Kafka field');
      }
      const hex = bytes.toString('hex');
      return Buffer.from(hex.slice(0, 8) + '-' + hex.slice(8, 12) + '-' + hex.slice(12, 16) + '-' +
        hex.slice(16, 20) + '-' + hex.slice(20), 'utf8');
    }
    default:
      throw new KafkaProtocolError('Unsupported TypeScript console deserializer ' + deserializer);
  }
}

function appendColumn(parts: Buffer[], content: Buffer | string, separator: Buffer): void {
  parts.push(typeof content === 'string' ? Buffer.from(content, 'utf8') : content);
  parts.push(separator);
}

function formatMetadata(record: KafkaConsumerRecord & { readonly deliveryCount?: number }, options: FormatterOptions): Buffer[] {
  const parts: Buffer[] = [];
  const hasContentAfterHeaders = options.printKey || options.printValue;
  const hasContentAfterEpoch = options.printHeaders || hasContentAfterHeaders;
  const hasContentAfterDelivery = options.printEpoch || hasContentAfterEpoch;
  const hasContentAfterOffset = options.printDelivery || hasContentAfterDelivery;
  const hasContentAfterPartition = options.printOffset || hasContentAfterOffset;
  const hasContentAfterTimestamp = options.printPartition || hasContentAfterPartition;
  if (options.printTimestamp) {
    appendColumn(parts, record.timestamp < 0n ? 'NO_TIMESTAMP' : 'CreateTime:' + record.timestamp,
      hasContentAfterTimestamp ? options.keySeparator : options.lineSeparator);
  }
  if (options.printPartition) {
    appendColumn(parts, 'Partition:' + record.partition, hasContentAfterPartition
      ? options.keySeparator
      : options.lineSeparator);
  }
  if (options.printOffset) {
    appendColumn(parts, 'Offset:' + record.offset, hasContentAfterDelivery
      ? options.keySeparator
      : options.lineSeparator);
  }
  if (options.printDelivery) {
    appendColumn(parts, 'Delivery:' + (record.deliveryCount === undefined ? 'NOT_PRESENT' : record.deliveryCount), hasContentAfterEpoch
      ? options.keySeparator
      : options.lineSeparator);
  }
  if (options.printEpoch) {
    appendColumn(parts, 'Epoch:' + (record.leaderEpoch < 0 ? 'NOT_PRESENT' : String(record.leaderEpoch)),
      hasContentAfterHeaders ? options.keySeparator : options.lineSeparator);
  }
  if (options.printHeaders) {
    parts.push(...formatHeaders(record, options, hasContentAfterHeaders));
  }
  return parts;
}

function formatHeaders(record: KafkaConsumerRecord, options: FormatterOptions, hasFollowing: boolean): Buffer[] {
  const parts: Buffer[] = [];
  if (record.headers.length === 0) {
    parts.push(Buffer.from('NO_HEADERS', 'utf8'));
  } else {
    for (let index = 0; index < record.headers.length; index += 1) {
      const header = record.headers[index];
      if (header === undefined) {
        continue;
      }
      if (index > 0) {
        parts.push(options.headersSeparator);
      }
      parts.push(Buffer.from(header.key + ':', 'utf8'));
      parts.push(valueBytes(header.value, options.headersDeserializer, options.nullLiteral));
    }
  }
  parts.push(hasFollowing ? options.keySeparator : options.lineSeparator);
  return parts;
}

function formatPayload(record: KafkaConsumerRecord, options: FormatterOptions): Buffer[] {
  const parts: Buffer[] = [];
  if (options.printKey) {
    parts.push(valueBytes(record.key, options.keyDeserializer, options.nullLiteral));
    if (options.printValue) {
      parts.push(options.keySeparator);
    } else {
      parts.push(options.lineSeparator);
    }
  }
  if (options.printValue) {
    parts.push(valueBytes(record.value, options.valueDeserializer, options.nullLiteral));
    parts.push(options.lineSeparator);
  }
  return parts;
}

export function formatRecord(
  record: KafkaConsumerRecord & { readonly deliveryCount?: number },
  options: FormatterOptions,
): Buffer {
  const parts = [...formatMetadata(record, options), ...formatPayload(record, options)];
  return Buffer.concat(parts);
}
