#!/usr/bin/env node
import { setTimeout as sleep } from 'node:timers/promises';
import { createInterface } from 'node:readline';
import { parseArgs } from './cli-arguments.js';
import { KafkaProtocolError } from '../errors.js';
import { defaultKafkaGzipCompressionLevel, defaultKafkaLz4CompressionLevel, defaultKafkaZstdCompressionLevel, isKafkaGzipCompressionLevel, isKafkaLz4CompressionLevel, isKafkaZstdCompressionLevel } from '../protocol/compression.js';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import type { KafkaProduceMessage, KafkaRecordHeader } from '../protocol/produce.js';
import { kafkaCommandConnectionOptions, loadKafkaCommandProperties } from './command-config.js';

const lineReaderClass = 'org.apache.kafka.tools.LineMessageReader';

interface ConsoleProducerMessageOptions {
  readonly parseKey: boolean;
  readonly parseHeaders: boolean;
  readonly keySeparator: string;
  readonly headersDelimiter: string;
  readonly headersSeparator: string;
  readonly headerKeySeparator: string;
  readonly nullMarker: string | undefined;
  readonly ignoreErrors: boolean;
}

function parseInteger(value: string | undefined, option: string, fallback: number, minimum = 0): number {
  if (value === undefined) {
    return fallback;
  }
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError(option + ' must be a non-negative integer');
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > 0x7fff_ffff) {
    throw new KafkaProtocolError(option + ' must be between ' + minimum + ' and 2147483647');
  }
  return parsed;
}

function parseLong(value: string | undefined, option: string, fallback: number, minimum = 1): number {
  if (value === undefined) {
    return fallback;
  }
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError(option + ' must be a positive integer');
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > Number.MAX_SAFE_INTEGER) {
    throw new KafkaProtocolError(option + ' must be between ' + minimum + ' and ' + Number.MAX_SAFE_INTEGER);
  }
  return parsed;
}

function propertyBoolean(properties: ReadonlyMap<string, string>, name: string, fallback: boolean): boolean {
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

function parseReaderOptions(properties: ReadonlyMap<string, string>): ConsoleProducerMessageOptions {
  const keySeparator = decodeEscapes(properties.get('key.separator') ?? '\\t');
  const headersDelimiter = decodeEscapes(properties.get('headers.delimiter') ?? '\\t');
  const headersSeparator = decodeEscapes(properties.get('headers.separator') ?? ',');
  const headerKeySeparator = decodeEscapes(properties.get('headers.key.separator') ?? ':');
  if (keySeparator.length === 0 || headersDelimiter.length === 0 ||
    headersSeparator.length === 0 || headerKeySeparator.length === 0) {
    throw new KafkaProtocolError('Kafka console producer separators must not be empty');
  }
  return {
    parseKey: propertyBoolean(properties, 'parse.key', false),
    parseHeaders: propertyBoolean(properties, 'parse.headers', false),
    keySeparator,
    headersDelimiter,
    headersSeparator,
    headerKeySeparator,
    nullMarker: properties.has('null.marker') ? decodeEscapes(properties.get('null.marker')!) : undefined,
    ignoreErrors: propertyBoolean(properties, 'ignore.error', false),
  };
}

function nullableField(value: string, options: ConsoleProducerMessageOptions): string | null {
  return options.nullMarker !== undefined && value === options.nullMarker ? null : value;
}

function parseHeaderFields(value: string, options: ConsoleProducerMessageOptions): KafkaRecordHeader[] {
  if (value.length === 0) {
    return [];
  }
  return value.split(options.headersSeparator).map((header): KafkaRecordHeader => {
    const separator = header.indexOf(options.headerKeySeparator);
    if (separator <= 0) {
      throw new KafkaProtocolError('Kafka console producer header must use name:value format');
    }
    const key = header.slice(0, separator);
    if (options.nullMarker !== undefined && key === options.nullMarker) {
      throw new KafkaProtocolError('Kafka console producer header names cannot use null.marker');
    }
    return { key, value: nullableField(header.slice(separator + options.headerKeySeparator.length), options) };
  });
}

function parseMessage(line: string, options: ConsoleProducerMessageOptions): KafkaProduceMessage {
  let remaining = line;
  let headers: KafkaRecordHeader[] | undefined;
  if (options.parseHeaders) {
    const delimiter = remaining.indexOf(options.headersDelimiter);
    if (delimiter < 0) {
      throw new KafkaProtocolError('Kafka console producer input is missing the headers delimiter');
    }
    headers = parseHeaderFields(remaining.slice(0, delimiter), options);
    remaining = remaining.slice(delimiter + options.headersDelimiter.length);
  }
  let key: string | null | undefined;
  let value = remaining;
  if (options.parseKey) {
    const separator = remaining.indexOf(options.keySeparator);
    if (separator < 0) {
      throw new KafkaProtocolError('Kafka console producer input is missing the key separator');
    }
    key = nullableField(remaining.slice(0, separator), options);
    value = remaining.slice(separator + options.keySeparator.length);
  }
  const nullableValue = nullableField(value, options);
  return {
    ...(key === undefined ? {} : { key }),
    value: nullableValue,
    ...(headers === undefined ? {} : { headers }),
  };
}

function parseBootstrapServers(value: string): string[] {
  const brokers = value.split(',').map((broker) => broker.trim()).filter(Boolean);
  if (brokers.length === 0) {
    throw new KafkaProtocolError('--bootstrap-server must include one or more broker addresses');
  }
  return brokers.map((broker) => {
    parseBrokerAddress(broker);
    return broker;
  });
}

function parseAcks(value: string | undefined): 0 | 1 | -1 {
  switch ((value ?? '-1').toLowerCase()) {
    case '0': return 0;
    case '1': return 1;
    case '-1':
    case 'all': return -1;
    default: throw new KafkaProtocolError('--request-required-acks must be -1, 0, 1, or all');
  }
}

function parseCompression(value: string | undefined): 'none' | 'gzip' | 'snappy' | 'lz4' | 'zstd' {
  switch ((value ?? 'none').toLowerCase()) {
    case 'none':
    case 'uncompressed': return 'none';
    case 'gzip': return 'gzip';
    case 'snappy': return 'snappy';
    case 'lz4': return 'lz4';
    case 'zstd': return 'zstd';
    default: throw new KafkaProtocolError('--compression-codec must be none, gzip, snappy, lz4, or zstd');
  }
}

function parseCompressionLevel(
  value: string | undefined,
  option: string,
  fallback: number,
  isValid: (level: number) => boolean,
): number {
  if (value === undefined) {
    return fallback;
  }
  if (!/^-?\d+$/u.test(value) || !isValid(Number(value))) {
    throw new KafkaProtocolError(option + ' is outside the supported compression level range');
  }
  return Number(value);
}

function messageSize(message: KafkaProduceMessage): number {
  const size = (value: string | Uint8Array | null | undefined): number => {
    if (value === null || value === undefined) {
      return 0;
    }
    if (typeof value === 'string') {
      return Buffer.byteLength(value, 'utf8');
    }
    return value.byteLength;
  };
  return size(message.key) + size(message.value) + (message.headers?.reduce((total, header) =>
    total + Buffer.byteLength(header.key, 'utf8') + size(header.value), 0) ?? 0);
}

interface ProducerRuntime {
  readonly client: KafkaClient;
  readonly topic: string;
  readonly acks: 0 | 1 | -1;
  readonly timeoutMs: number;
  readonly maxMemoryBytes: number;
  readonly batchSizeBytes: number;
  readonly throughput: number;
  readonly sync: boolean;
  readonly messageOptions: ConsoleProducerMessageOptions;
}

function parseConsoleProducerArgs() {
  const parsed = parseArgs({
    allowPositionals: false,
    options: {
      'bootstrap-server': { type: 'string' },
      topic: { type: 'string' },
      'command-config': { type: 'string' },
      'producer.config': { type: 'string' },
      'command-property': { type: 'string', multiple: true },
      'producer-property': { type: 'string', multiple: true },
      'reader-property': { type: 'string', multiple: true },
      'reader-config': { type: 'string' },
      property: { type: 'string', multiple: true },
      'line-reader': { type: 'string' },
      sync: { type: 'boolean', default: false },
      'compression-codec': { type: 'string' },
      'compression-gzip-level': { type: 'string' },
      'compression-lz4-level': { type: 'string' },
      'compression-zstd-level': { type: 'string' },
      timeout: { type: 'string' },
      'request-required-acks': { type: 'string' },
      'request-timeout-ms': { type: 'string' },
      'max-block-ms': { type: 'string' },
      'max-memory-bytes': { type: 'string' },
      'metadata-expiry-ms': { type: 'string' },
      'max-partition-memory-bytes': { type: 'string' },
      'batch-size': { type: 'string' },
      throughput: { type: 'string' },
      help: { type: 'boolean', short: 'h', default: false },
    },
  });
  const { values } = parsed;
  if (values.help) {
    process.stdout.write([
      'Usage: kafka-console-producer --bootstrap-server HOST:PORT --topic TOPIC [options]',
      '',
      'Example:',
      '  kafka-console-producer --bootstrap-server localhost:9092 --topic orders',
      '',
      'Common options:',
      '  --sync                    Wait for each send to finish',
      '  --compression-codec NAME  Select the compression codec',
      '  --batch-size N            Set the producer batch size',
      '  --command-config FILE     Read client properties from FILE',
      '  -h, --help                Show this help',
      '  --version                 Print the installed version',
      '',
    ].join('\n'));
    return undefined;
  }
  if (!values['bootstrap-server']) {
    throw new KafkaProtocolError('--bootstrap-server is required');
  }
  if (!values.topic || values.topic.trim().length === 0) {
    throw new KafkaProtocolError('--topic is required and must not be blank');
  }
  validateProducerAliases(values as ProducerCliValues);
  if (values['line-reader'] && values['line-reader'] !== lineReaderClass) {
    throw new KafkaProtocolError('Custom Java line readers are not available in the TypeScript console producer');
  }
  return parsed;
}

function validateProducerAliases(values: ProducerCliValues): void {
  if (values['command-config'] && values['producer.config']) {
    throw new KafkaProtocolError('Choose either --command-config or --producer.config');
  }
  if ((values['command-property']?.length ?? 0) > 0 && (values['producer-property']?.length ?? 0) > 0) {
    throw new KafkaProtocolError('Choose either --command-property or --producer-property');
  }
  if ((values['reader-property']?.length ?? 0) > 0 && (values.property?.length ?? 0) > 0) {
    throw new KafkaProtocolError('Choose either --reader-property or --property');
  }
}

type ProducerCliValues = NonNullable<ReturnType<typeof parseConsoleProducerArgs>>['values'];

function parseThroughput(value: string | undefined): number {
  const throughput = value === undefined ? 0 : Number(value);
  if (!Number.isFinite(throughput) || throughput < 0) {
    throw new KafkaProtocolError('--throughput must be zero or a positive number of messages per second');
  }
  return throughput;
}

interface ProducerSettings {
  readonly acks: 0 | 1 | -1;
  readonly compression: 'none' | 'gzip' | 'snappy' | 'lz4' | 'zstd';
  readonly compressionGzipLevel: number;
  readonly compressionLz4Level: number;
  readonly compressionZstdLevel: number;
  readonly batchSizeBytes: number;
  readonly maxMemoryBytes: number;
  readonly requestTimeoutMs: number;
  readonly maxBlockMs: number;
  readonly lingerMs: number;
  readonly metadataRefreshIntervalMs: number;
  readonly idempotent: boolean;
  readonly throughput: number;
}

function parseProducerSettings(values: ProducerCliValues, properties: ReadonlyMap<string, string>): ProducerSettings {
  const acks = parseAcks(values['request-required-acks'] ?? properties.get('acks'));
  const idempotent = propertyBoolean(properties, 'enable.idempotence', acks === -1);
  if (idempotent && acks !== -1) {
    throw new KafkaProtocolError('Idempotent production requires --request-required-acks=-1');
  }
  return {
    acks,
    idempotent,
    compression: parseCompression(values['compression-codec'] ?? properties.get('compression.type')),
    compressionGzipLevel: parseCompressionLevel(
      values['compression-gzip-level'] ?? properties.get('compression.gzip.level'),
      '--compression-gzip-level', defaultKafkaGzipCompressionLevel, isKafkaGzipCompressionLevel,
    ),
    compressionLz4Level: parseCompressionLevel(
      values['compression-lz4-level'] ?? properties.get('compression.lz4.level'),
      '--compression-lz4-level', defaultKafkaLz4CompressionLevel, isKafkaLz4CompressionLevel,
    ),
    compressionZstdLevel: parseCompressionLevel(
      values['compression-zstd-level'] ?? properties.get('compression.zstd.level'),
      '--compression-zstd-level', defaultKafkaZstdCompressionLevel, isKafkaZstdCompressionLevel,
    ),
    batchSizeBytes: parseLong(
      values['batch-size'] ?? values['max-partition-memory-bytes'] ?? properties.get('batch.size'),
      '--batch-size',
      16 * 1024,
    ),
    maxMemoryBytes: parseLong(values['max-memory-bytes'] ?? properties.get('buffer.memory'),
      '--max-memory-bytes', 32 * 1024 * 1024),
    requestTimeoutMs: parseInteger(values['request-timeout-ms'] ?? properties.get('request.timeout.ms'),
      '--request-timeout-ms', 1_500, 1),
    maxBlockMs: parseInteger(values['max-block-ms'] ?? properties.get('max.block.ms') ?? properties.get('delivery.timeout.ms'),
      '--max-block-ms', 60_000, 1),
    lingerMs: parseInteger(values.timeout ?? properties.get('linger.ms'), '--timeout', 1_000),
    metadataRefreshIntervalMs: parseInteger(values['metadata-expiry-ms'] ?? properties.get('metadata.max.age.ms'),
      '--metadata-expiry-ms', 300_000),
    throughput: parseThroughput(values.throughput ?? properties.get('throughput')),
  };
}

async function createProducerRuntime(values: ProducerCliValues): Promise<ProducerRuntime> {
  validateProducerAliases(values);
  const commandConfig = values['command-config'] ?? values['producer.config'];
  const commandPropertyArgs = values['command-property'] ?? values['producer-property'] ?? [];
  const properties = await loadKafkaCommandProperties(commandConfig, commandPropertyArgs);
  const connectionOptions = await kafkaCommandConnectionOptions(properties);
  const settings = parseProducerSettings(values, properties);
  const readerProperties = await loadKafkaCommandProperties(
    values['reader-config'],
    values['reader-property'] ?? values.property ?? [],
  );
  const client = new KafkaClient({
    brokers: parseBootstrapServers(values['bootstrap-server']!),
    clientId: properties.get('client.id') ?? 'console-producer',
    requestTimeoutMs: settings.requestTimeoutMs,
    deliveryTimeoutMs: settings.maxBlockMs,
    metadataRefreshIntervalMs: settings.metadataRefreshIntervalMs,
    compression: settings.compression,
    compressionGzipLevel: settings.compressionGzipLevel,
    compressionLz4Level: settings.compressionLz4Level,
    compressionZstdLevel: settings.compressionZstdLevel,
    batchSizeBytes: settings.batchSizeBytes,
    lingerMs: values.sync ? 0 : settings.lingerMs,
    idempotent: settings.idempotent,
    ...connectionOptions,
  });
  return {
    client,
    topic: values.topic!,
    acks: settings.acks,
    timeoutMs: settings.requestTimeoutMs,
    maxMemoryBytes: settings.maxMemoryBytes,
    batchSizeBytes: settings.batchSizeBytes,
    throughput: settings.throughput,
    sync: values.sync,
    messageOptions: parseReaderOptions(readerProperties),
  };
}

interface ProducerSendState {
  readonly pending: Map<Promise<void>, number>;
  readonly maxMemoryBytes: number;
  pendingBytes: number;
  failure: unknown;
  sent: number;
  readonly startedAt: number;
  readonly maxPendingMessages: number;
}

function createProducerSendState(runtime: ProducerRuntime): ProducerSendState {
  return {
    pending: new Map(),
    maxMemoryBytes: runtime.maxMemoryBytes,
    pendingBytes: 0,
    failure: undefined,
    sent: 0,
    startedAt: Date.now(),
    maxPendingMessages: Math.max(1, Math.floor(runtime.maxMemoryBytes / Math.max(1, runtime.batchSizeBytes))),
  };
}

function settleSend(state: ProducerSendState, operation: Promise<void>): void {
  const size = state.pending.get(operation);
  if (size !== undefined) {
    state.pending.delete(operation);
    state.pendingBytes -= size;
  }
}

async function waitForSendCapacity(state: ProducerSendState): Promise<void> {
  while (state.pending.size > state.maxPendingMessages || state.pendingBytes > state.maxMemoryBytes) {
    const pending = state.pending.keys().next().value;
    if (pending === undefined) {
      return;
    }
    await pending;
    if (state.failure !== undefined) {
      throw state.failure;
    }
  }
}

async function sendMessage(runtime: ProducerRuntime, state: ProducerSendState, message: KafkaProduceMessage): Promise<void> {
  if (runtime.sync) {
    await runtime.client.send({
      topic: runtime.topic,
      messages: [message],
      acks: runtime.acks,
      timeoutMs: runtime.timeoutMs,
    });
    return;
  }
  const operation = runtime.client.send({
    topic: runtime.topic,
    messages: [message],
    acks: runtime.acks,
    timeoutMs: runtime.timeoutMs,
  }).then(() => undefined);
  const recordSize = messageSize(message);
  state.pending.set(operation, recordSize);
  state.pendingBytes += recordSize;
  void operation.then(() => settleSend(state, operation), (cause: unknown) => {
    state.failure ??= cause;
    settleSend(state, operation);
  });
  await waitForSendCapacity(state);
}

async function waitForThroughput(runtime: ProducerRuntime, state: ProducerSendState): Promise<void> {
  if (runtime.throughput === 0) {
    return;
  }
  const expectedElapsedMs = state.sent * 1_000 / runtime.throughput;
  const delayMs = expectedElapsedMs - (Date.now() - state.startedAt);
  if (delayMs > 0) {
    await sleep(delayMs);
  }
}

async function sendInput(runtime: ProducerRuntime): Promise<void> {
  const state = createProducerSendState(runtime);
  const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
  let lineNumber = 0;
  for await (const line of input) {
    lineNumber += 1;
    if (state.failure !== undefined) {
      throw state.failure;
    }
    let message: KafkaProduceMessage;
    try {
      message = parseMessage(line, runtime.messageOptions);
    } catch (cause) {
      if (!runtime.messageOptions.ignoreErrors) {
        throw cause;
      }
      process.stderr.write('Skipping malformed input line ' + lineNumber + ': ' + errorMessage(cause) + '\n');
      continue;
    }
    await sendMessage(runtime, state, message);
    state.sent += 1;
    await waitForThroughput(runtime, state);
  }
  await Promise.all(state.pending.keys());
  if (state.failure !== undefined) {
    throw state.failure;
  }
}

async function main(): Promise<void> {
  const parsed = parseConsoleProducerArgs();
  if (!parsed) {
    return;
  }
  const runtime = await createProducerRuntime(parsed.values);
  try {
    await sendInput(runtime);
  } finally {
    await runtime.client.disconnectAsync();
  }
}

function errorMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

void main().catch((cause: unknown) => {
  process.stderr.write('Kafka console producer failed: ' + errorMessage(cause) + '\n');
  process.exitCode = 1;
});
