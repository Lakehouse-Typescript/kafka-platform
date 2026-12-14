import { KafkaProtocolError } from '../errors.js';
import type { KafkaClientOptions } from '../client/kafka-client-shared.js';
import type { KafkaClientRequestEvent } from '../observability.js';
import { defaultKafkaGzipCompressionLevel, defaultKafkaLz4CompressionLevel, defaultKafkaZstdCompressionLevel, isKafkaGzipCompressionLevel, isKafkaLz4CompressionLevel, isKafkaZstdCompressionLevel } from '../protocol/compression.js';
import { kafka44ApiNames } from '../protocol/api-names.js';
import { parseBrokerAddress } from '../client/kafka-client.js';
import { kafkaCommandConnectionOptions, loadKafkaCommandProperties } from './command-config.js';

export interface ExtractedOptionValues {
  readonly args: readonly string[];
  readonly values: ReadonlyMap<string, readonly string[]>;
}

export function extractListOptions(args: readonly string[], optionNames: readonly string[]): ExtractedOptionValues {
  const names = new Set(optionNames.map((name) => '--' + name));
  const remaining: string[] = [];
  const values = new Map<string, string[]>();
  for (let index = 0; index < args.length; index += 1) {
    const argument = args[index]!;
    const equals = argument.indexOf('=');
    const name = equals < 0 ? argument : argument.slice(0, equals);
    if (!names.has(name)) {
      remaining.push(argument);
      continue;
    }
    const collected: string[] = [];
    if (equals >= 0) {
      collected.push(argument.slice(equals + 1));
    }
    while (index + 1 < args.length && !args[index + 1]!.startsWith('--')) {
      collected.push(args[index + 1]!);
      index += 1;
    }
    if (collected.length === 0 || collected.some((value) => value.length === 0)) {
      throw new KafkaProtocolError(name + ' requires one or more key=value entries');
    }
    const previous = values.get(name) ?? [];
    values.set(name, [...previous, ...collected]);
  }
  return { args: remaining, values };
}

export function parsePerfPropertyEntries(entries: readonly string[]): Map<string, string> {
  const properties = new Map<string, string>();
  for (const entry of entries) {
    const separator = entry.indexOf('=');
    if (separator <= 0) {
      throw new KafkaProtocolError('Kafka property ' + entry + ' must use key=value format');
    }
    const key = entry.slice(0, separator).trim();
    if (key.length === 0) {
      throw new KafkaProtocolError('Kafka property names must not be empty');
    }
    properties.set(key, entry.slice(separator + 1).trim());
  }
  return properties;
}

export function parsePerfInteger(
  value: string | undefined,
  name: string,
  fallback: number,
  minimum = 0,
  maximum = 0x7fff_ffff,
): number {
  const input = value ?? String(fallback);
  if (!/^-?\d+$/u.test(input)) {
    throw new KafkaProtocolError(name + ' must be an integer');
  }
  const parsed = Number(input);
  if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > maximum) {
    throw new KafkaProtocolError(name + ' must be between ' + minimum + ' and ' + maximum);
  }
  return parsed;
}

export function parsePerfFloat(value: string | undefined, name: string, fallback: number): number {
  const input = value ?? String(fallback);
  if (input.trim().length === 0) {
    throw new KafkaProtocolError(name + ' must be a finite number');
  }
  const parsed = Number(input);
  if (!Number.isFinite(parsed)) {
    throw new KafkaProtocolError(name + ' must be a finite number');
  }
  return parsed;
}

export function parsePerfBoolean(value: string | undefined, name: string, fallback: boolean): boolean {
  if (value === undefined) {
    return fallback;
  }
  if (value.toLowerCase() === 'true') {
    return true;
  }
  if (value.toLowerCase() === 'false') {
    return false;
  }
  throw new KafkaProtocolError(name + ' must be true or false');
}

export function parsePerfCompression(value: string | undefined): NonNullable<KafkaClientOptions['compression']> {
  switch ((value ?? 'none').toLowerCase()) {
    case 'none':
    case 'uncompressed':
      return 'none';
    case 'gzip':
    case 'snappy':
    case 'lz4':
    case 'zstd':
      return value!.toLowerCase() as NonNullable<KafkaClientOptions['compression']>;
    default:
      throw new KafkaProtocolError('compression.type must be none, gzip, snappy, lz4, or zstd');
  }
}

function parsePerfCompressionLevel(
  value: string | undefined,
  name: string,
  fallback: number,
  isValid: (level: number) => boolean,
): number {
  const parsed = value === undefined ? fallback : Number(value);
  if ((value !== undefined && !/^-?\d+$/u.test(value)) || !isValid(parsed)) {
    throw new KafkaProtocolError(name + ' is outside its supported range');
  }
  return parsed;
}

export interface PerfClientSettings {
  readonly properties: ReadonlyMap<string, string>;
  readonly options: KafkaClientOptions;
}

export async function loadPerfClientSettings(options: {
  readonly bootstrapServer: string | undefined;
  readonly commandConfig: string | undefined;
  readonly legacyConfig: string | undefined;
  readonly commandProperties: readonly string[];
  readonly defaultClientId: string;
}): Promise<PerfClientSettings> {
  if (options.commandConfig !== undefined && options.legacyConfig !== undefined) {
    throw new KafkaProtocolError('Choose either --command-config or the compatibility config option');
  }
  const properties = await loadKafkaCommandProperties(
    options.commandConfig ?? options.legacyConfig,
    options.commandProperties,
  );
  const bootstrapServers = options.bootstrapServer ?? properties.get('bootstrap.servers');
  if (bootstrapServers === undefined || bootstrapServers.trim().length === 0) {
    throw new KafkaProtocolError('Provide --bootstrap-server or bootstrap.servers in the command config');
  }
  const brokers = bootstrapServers.split(',').map((broker) => broker.trim()).filter(Boolean);
  if (brokers.length === 0) {
    throw new KafkaProtocolError('bootstrap.servers must contain one or more broker addresses');
  }
  for (const broker of brokers) {
    parseBrokerAddress(broker);
  }
  const securityOptions = await kafkaCommandConnectionOptions(properties);
  const transactionalId = properties.get('transactional.id');
  const optionsForClient: KafkaClientOptions = {
    brokers,
    clientId: properties.get('client.id') ?? options.defaultClientId,
    connectionTimeoutMs: parsePerfInteger(
      properties.get('socket.connection.setup.timeout.ms'),
      'socket.connection.setup.timeout.ms',
      10_000,
      1,
    ),
    requestTimeoutMs: parsePerfInteger(properties.get('request.timeout.ms'), 'request.timeout.ms', 30_000, 1),
    deliveryTimeoutMs: parsePerfInteger(properties.get('delivery.timeout.ms'), 'delivery.timeout.ms', 120_000, 1),
    transactionTimeoutMs: parsePerfInteger(
      properties.get('transaction.timeout.ms'),
      'transaction.timeout.ms',
      60_000,
      1,
    ),
    batchSizeBytes: parsePerfInteger(properties.get('batch.size'), 'batch.size', 16_384, 1),
    lingerMs: parsePerfInteger(properties.get('linger.ms'), 'linger.ms', 5, 0),
    compression: parsePerfCompression(properties.get('compression.type')),
    compressionGzipLevel: parsePerfCompressionLevel(
      properties.get('compression.gzip.level'), 'compression.gzip.level',
      defaultKafkaGzipCompressionLevel, isKafkaGzipCompressionLevel,
    ),
    compressionLz4Level: parsePerfCompressionLevel(
      properties.get('compression.lz4.level'), 'compression.lz4.level',
      defaultKafkaLz4CompressionLevel, isKafkaLz4CompressionLevel,
    ),
    compressionZstdLevel: parsePerfCompressionLevel(
      properties.get('compression.zstd.level'), 'compression.zstd.level',
      defaultKafkaZstdCompressionLevel, isKafkaZstdCompressionLevel,
    ),
    idempotent: parsePerfBoolean(properties.get('enable.idempotence'), 'enable.idempotence', true),
    enableMetricsPush: parsePerfBoolean(properties.get('enable.metrics.push'), 'enable.metrics.push', true),
    ...(transactionalId === undefined ? {} : { transactionalId }),
    ...securityOptions,
  };
  return { properties, options: optionsForClient };
}

interface ApiRequestStats {
  count: number;
  failures: number;
  requestBytes: number;
  responseBytes: number;
  totalDurationMs: number;
  maxDurationMs: number;
}

export class PerfRequestMetrics {
  private readonly requests = new Map<number, ApiRequestStats>();

  readonly observe = (event: KafkaClientRequestEvent): void => {
    const stats = this.requests.get(event.apiKey) ?? {
      count: 0,
      failures: 0,
      requestBytes: 0,
      responseBytes: 0,
      totalDurationMs: 0,
      maxDurationMs: 0,
    };
    stats.count += 1;
    stats.failures += event.succeeded ? 0 : 1;
    stats.requestBytes += event.requestBodyBytes;
    stats.responseBytes += event.responseBodyBytes;
    stats.totalDurationMs += event.durationMs;
    stats.maxDurationMs = Math.max(stats.maxDurationMs, event.durationMs);
    this.requests.set(event.apiKey, stats);
  };

  print(): void {
    for (const [apiKey, stats] of [...this.requests].sort(([left], [right]) => left - right)) {
      const name = kafka44ApiNames.get(apiKey) ?? 'Api' + apiKey;
      process.stdout.write(
        'request-metric ' + name +
        ' count=' + stats.count +
        ' failures=' + stats.failures +
        ' avg-latency-ms=' + (stats.totalDurationMs / Math.max(1, stats.count)).toFixed(3) +
        ' max-latency-ms=' + stats.maxDurationMs.toFixed(3) +
        ' request-bytes=' + stats.requestBytes +
        ' response-bytes=' + stats.responseBytes + '\n',
      );
    }
  }
}
