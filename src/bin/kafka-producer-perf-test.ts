#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { performance } from 'node:perf_hooks';
import { parseArgs } from './cli-arguments.js';
import { KafkaProtocolError } from '../errors.js';
import { KafkaClient } from '../client/kafka-client.js';
import { extractListOptions, loadPerfClientSettings, parsePerfBoolean, parsePerfFloat, parsePerfInteger, PerfRequestMetrics } from './perf-test-utils.js';

interface ProducerPerfOptions {
  readonly topic: string;
  readonly numRecords: number;
  readonly recordSize: number | undefined;
  readonly payloadFile: string | undefined;
  readonly payloadMonotonic: boolean;
  readonly payloadDelimiter: string;
  readonly throughput: number;
  readonly warmupRecords: number;
  readonly reportingIntervalMs: number;
  readonly recordKeyRange: number | undefined;
  readonly keyDistribution: 'none' | 'range' | 'random';
  readonly randomSeed: number;
  readonly transactionDurationMs: number | undefined;
  readonly transactionalId: string | undefined;
  readonly printMetrics: boolean;
  readonly bootstrapServer: string | undefined;
  readonly commandConfig: string | undefined;
  readonly producerConfig: string | undefined;
  readonly commandProperties: readonly string[];
  readonly producerProperties: readonly string[];
}

function usage(): string {
  return [
    'Usage: kafka-producer-perf-test --topic TOPIC --num-records COUNT --throughput RATE (--record-size BYTES | --payload-file FILE | --payload-monotonic) [options]',
    '',
    'Example:',
    '  kafka-producer-perf-test --bootstrap-server localhost:9092 --topic bench --num-records 1000 --throughput 100 --record-size 256',
    '',
    'Options:',
    '  --bootstrap-server HOST:PORT     Kafka bootstrap broker list',
    '  --record-size BYTES              Random record value size',
    '  --payload-file FILE              Select UTF-8 record values from a file',
    '  --payload-delimiter REGEX        Payload file delimiter (default: newline)',
    '  --payload-monotonic              Use the record index as the value',
    '  --throughput RATE                Approximate records per second; use -1 for unlimited',
    '  --warmup-records COUNT           Report an additional steady-state summary',
    '  --reporting-interval MS          Progress interval (default: 5000)',
    '  --record-key-range COUNT         Required for range or random keys',
    '  --key-distribution MODE          none, range, or random (default: none)',
    '  --random-seed SEED               Reproducible payload and key selection',
    '  --transactional-id ID            Enable transactional produce',
    '  --transaction-duration-ms MS     Commit transactions at this interval',
    '  --command-config FILE            Kafka client properties',
    '  --command-property KEY=VALUE...  Override client properties',
    '  --producer.config FILE           Compatibility alias for --command-config',
    '  --producer-props KEY=VALUE...    Compatibility alias for --command-property',
    '  --print-metrics                  Print client request metrics after the run',
    '  --version                        Print the installed version',
    '  -h, --help                       Show this help',
    '',
  ].join('\n');
}

function validateRequiredOptions(options: {
  readonly topic: string | undefined;
  readonly numRecords: string | undefined;
  readonly throughput: string | undefined;
  readonly payloadModes: number;
  readonly commandPropertiesCount: number;
  readonly producerPropertiesCount: number;
}): string {
  if (options.topic === undefined || options.topic.trim().length === 0) {
    throw new KafkaProtocolError('--topic is required');
  }
  if (options.numRecords === undefined) {
    throw new KafkaProtocolError('--num-records is required');
  }
  if (options.throughput === undefined) {
    throw new KafkaProtocolError('--throughput is required; use -1 to disable throttling');
  }
  if (options.payloadModes !== 1) {
    throw new KafkaProtocolError('Choose exactly one of --record-size, --payload-file, or --payload-monotonic');
  }
  if (options.commandPropertiesCount > 0 && options.producerPropertiesCount > 0) {
    throw new KafkaProtocolError('Choose either --command-property or --producer-props');
  }
  return options.topic;
}

function parseKeySelection(distributionValue: string | undefined, rangeValue: string | undefined): {
  readonly distribution: 'none' | 'range' | 'random';
  readonly range: number | undefined;
} {
  const distribution = distributionValue ?? 'none';
  if (distribution !== 'none' && distribution !== 'range' && distribution !== 'random') {
    throw new KafkaProtocolError('--key-distribution must be none, range, or random');
  }
  const range = rangeValue === undefined
    ? undefined
    : parsePerfInteger(rangeValue, '--record-key-range', 1, 1, Number.MAX_SAFE_INTEGER);
  if (distribution !== 'none' && range === undefined) {
    throw new KafkaProtocolError('--record-key-range is required for range and random key distributions');
  }
  if (distribution === 'none' && range !== undefined) {
    throw new KafkaProtocolError('--record-key-range requires a range or random key distribution');
  }
  return { distribution, range };
}

function parseOptions(argv: readonly string[]): ProducerPerfOptions | undefined {
  const extracted = extractListOptions(argv, ['command-property', 'producer-props']);
  const parsed = parseArgs({
    args: extracted.args,
    allowPositionals: false,
    options: {
      'bootstrap-server': { type: 'string' },
      topic: { type: 'string' },
      'num-records': { type: 'string' },
      'record-size': { type: 'string' },
      'payload-file': { type: 'string' },
      'payload-monotonic': { type: 'boolean', default: false },
      'payload-delimiter': { type: 'string', default: '\n' },
      throughput: { type: 'string' },
      'warmup-records': { type: 'string', default: '0' },
      'reporting-interval': { type: 'string', default: '5000' },
      'record-key-range': { type: 'string' },
      'key-distribution': { type: 'string', default: 'none' },
      'random-seed': { type: 'string', default: '0' },
      'transactional-id': { type: 'string' },
      'transaction-duration-ms': { type: 'string' },
      'command-config': { type: 'string' },
      'producer.config': { type: 'string' },
      'print-metrics': { type: 'boolean', default: false },
      help: { type: 'boolean', short: 'h', default: false },
    },
  });
  if (parsed.values.help) {
    process.stdout.write(usage());
    return undefined;
  }
  const payloadModes = Number(parsed.values['record-size'] !== undefined) +
    Number(parsed.values['payload-file'] !== undefined) +
    Number(parsed.values['payload-monotonic']);
  const commandProperties = extracted.values.get('--command-property') ?? [];
  const producerProperties = extracted.values.get('--producer-props') ?? [];
  const topic = validateRequiredOptions({
    topic: parsed.values.topic!,
    numRecords: parsed.values['num-records'],
    throughput: parsed.values.throughput,
    payloadModes,
    commandPropertiesCount: commandProperties.length,
    producerPropertiesCount: producerProperties.length,
  });
  const numRecords = parsePerfInteger(parsed.values['num-records'], '--num-records', 1, 1, Number.MAX_SAFE_INTEGER);
  const warmupRecords = parsePerfInteger(parsed.values['warmup-records'], '--warmup-records', 0, 0, Number.MAX_SAFE_INTEGER);
  if (warmupRecords >= numRecords) {
    throw new KafkaProtocolError('--warmup-records must be less than --num-records');
  }
  const recordSize = parsed.values['record-size'] === undefined
    ? undefined
    : parsePerfInteger(parsed.values['record-size'], '--record-size', 1, 1, 90 * 1024 * 1024);
  const throughput = parsePerfFloat(parsed.values.throughput, '--throughput', -1);
  if (throughput !== -1 && throughput <= 0) {
    throw new KafkaProtocolError('--throughput must be -1 or a positive records-per-second value');
  }
  const reportingIntervalMs = parsePerfInteger(
    parsed.values['reporting-interval'],
    '--reporting-interval',
    5_000,
    1,
  );
  const keySelection = parseKeySelection(parsed.values['key-distribution'], parsed.values['record-key-range']);
  const transactionDurationMs = parsed.values['transaction-duration-ms'] === undefined
    ? undefined
    : parsePerfInteger(parsed.values['transaction-duration-ms'], '--transaction-duration-ms', 1, 1);
  const randomSeed = parsePerfInteger(
    parsed.values['random-seed'],
    '--random-seed',
    0,
    Number.MIN_SAFE_INTEGER,
    Number.MAX_SAFE_INTEGER,
  );
  return {
    topic,
    numRecords,
    recordSize,
    payloadFile: parsed.values['payload-file'],
    payloadMonotonic: parsed.values['payload-monotonic'] ?? false,
    payloadDelimiter: parsed.values['payload-delimiter'] ?? '\n',
    throughput,
    warmupRecords,
    reportingIntervalMs,
    recordKeyRange: keySelection.range,
    keyDistribution: keySelection.distribution,
    randomSeed,
    transactionDurationMs,
    transactionalId: parsed.values['transactional-id'],
    printMetrics: parsed.values['print-metrics'] ?? false,
    bootstrapServer: parsed.values['bootstrap-server'],
    commandConfig: parsed.values['command-config'],
    producerConfig: parsed.values['producer.config'],
    commandProperties,
    producerProperties,
  };
}

function createRandom(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 0x1_0000_0000;
  };
}

async function loadPayloads(options: ProducerPerfOptions): Promise<readonly Buffer[]> {
  if (options.payloadFile === undefined) {
    return [];
  }
  const text = await readFile(options.payloadFile, 'utf8');
  if (text.length === 0) {
    throw new KafkaProtocolError('--payload-file must contain at least one payload');
  }
  let delimiter: RegExp;
  try {
    delimiter = new RegExp(options.payloadDelimiter, 'u');
  } catch (cause) {
    throw new KafkaProtocolError('--payload-delimiter must be a valid regular expression', { cause });
  }
  if (delimiter.test('')) {
    throw new KafkaProtocolError('--payload-delimiter must not match an empty string');
  }
  const payloads = text.split(delimiter).filter((payload) => payload.length > 0).map((payload) => Buffer.from(payload));
  if (payloads.length === 0) {
    throw new KafkaProtocolError('--payload-file must contain at least one payload');
  }
  if (payloads.some((payload) => payload.byteLength > 90 * 1024 * 1024)) {
    throw new KafkaProtocolError('Payload file entries must be 90 MiB or smaller');
  }
  process.stdout.write('Loaded ' + payloads.length + ' payloads from ' + options.payloadFile + '\n');
  return payloads;
}

function createValue(
  options: ProducerPerfOptions,
  payloads: readonly Buffer[],
  random: () => number,
  recordIndex: number,
): Buffer {
  if (payloads.length > 0) {
    return payloads[Math.floor(random() * payloads.length)]!;
  }
  if (options.payloadMonotonic) {
    return Buffer.from(String(recordIndex));
  }
  const value = Buffer.allocUnsafe(options.recordSize!);
  for (let index = 0; index < value.length; index += 1) {
    value[index] = 65 + Math.floor(random() * 26);
  }
  return value;
}

function createKey(options: ProducerPerfOptions, random: () => number, recordIndex: number): Buffer | null {
  if (options.keyDistribution === 'none') {
    return null;
  }
  const key = options.keyDistribution === 'range'
    ? recordIndex % options.recordKeyRange!
    : Math.floor(random() * options.recordKeyRange!);
  return Buffer.from(String(key));
}

class ProducerPerfStats {
  private readonly startedAt: number;
  private windowStartedAt: number;
  private count = 0;
  private byteCount = 0;
  private totalLatencyMs = 0;
  private maximumLatencyMs = 0;
  private windowCount = 0;
  private windowBytes = 0;
  private windowLatencyMs = 0;
  private windowMaxLatencyMs = 0;
  private readonly latencies: number[] = [];
  private readonly sampleEvery: number;

  constructor(private readonly targetRecords: number, private readonly reportingIntervalMs: number) {
    this.startedAt = Date.now();
    this.windowStartedAt = this.startedAt;
    this.sampleEvery = Math.max(1, Math.ceil(targetRecords / 500_000));
  }

  record(latencyMs: number, bytes: number, recordIndex: number, now = Date.now()): void {
    const latency = Math.max(0, Math.round(latencyMs));
    this.count += 1;
    this.byteCount += bytes;
    this.totalLatencyMs += latency;
    this.maximumLatencyMs = Math.max(this.maximumLatencyMs, latency);
    this.windowCount += 1;
    this.windowBytes += bytes;
    this.windowLatencyMs += latency;
    this.windowMaxLatencyMs = Math.max(this.windowMaxLatencyMs, latency);
    if (recordIndex % this.sampleEvery === 0 && this.latencies.length < 500_000) {
      this.latencies.push(latency);
    }
    if (now - this.windowStartedAt >= this.reportingIntervalMs && this.windowCount > 0) {
      const elapsedMs = Math.max(1, now - this.windowStartedAt);
      process.stdout.write(
        this.windowCount + ' records sent, ' +
        (1_000 * this.windowCount / elapsedMs).toFixed(1) + ' records/sec (' +
        (1_000 * this.windowBytes / elapsedMs / (1024 * 1024)).toFixed(2) + ' MB/sec), ' +
        (this.windowLatencyMs / this.windowCount).toFixed(1) + ' ms avg latency, ' +
        this.windowMaxLatencyMs.toFixed(1) + ' ms max latency.\n',
      );
      this.windowStartedAt = now;
      this.windowCount = 0;
      this.windowBytes = 0;
      this.windowLatencyMs = 0;
      this.windowMaxLatencyMs = 0;
    }
  }

  printSummary(label = ''): void {
    const elapsedMs = Math.max(1, Date.now() - this.startedAt);
    const sorted = [...this.latencies].sort((left, right) => left - right);
    const percentile = (fraction: number): number =>
      sorted[Math.min(sorted.length - 1, Math.floor(fraction * sorted.length))] ?? 0;
    const prefix = label.length > 0 ? label + ' ' : '';
    process.stdout.write(
      this.count + ' ' + prefix + 'records sent, ' +
      (1_000 * this.count / elapsedMs).toFixed(6) + ' records/sec (' +
      (1_000 * this.byteCount / elapsedMs / (1024 * 1024)).toFixed(2) + ' MB/sec), ' +
      (this.totalLatencyMs / Math.max(1, this.count)).toFixed(2) + ' ms avg latency, ' +
      this.maximumLatencyMs.toFixed(2) + ' ms max latency, ' +
      percentile(0.5) + ' ms 50th, ' + percentile(0.95) + ' ms 95th, ' +
      percentile(0.99) + ' ms 99th, ' + percentile(0.999) + ' ms 99.9th.\n',
    );
  }
}

async function throttleRecord(recordIndex: number, startedAt: number, recordsPerSecond: number): Promise<void> {
  if (recordsPerSecond < 0) {
    return;
  }
  const targetAt = startedAt + (recordIndex * 1_000 / recordsPerSecond);
  const delayMs = targetAt - performance.now();
  if (delayMs > 0) {
    await sleep(delayMs);
  }
}

function parseAcks(value: string | undefined): 0 | 1 | -1 {
  switch ((value ?? 'all').toLowerCase()) {
    case '0':
      return 0;
    case '1':
      return 1;
    case '-1':
    case 'all':
      return -1;
    default:
      throw new KafkaProtocolError('acks must be -1, 0, 1, or all');
  }
}

function reportConfigCompatibility(options: ProducerPerfOptions): void {
  if (options.commandConfig !== undefined && options.producerConfig !== undefined) {
    throw new KafkaProtocolError('Choose either --command-config or --producer.config');
  }
  if (options.producerConfig !== undefined) {
    process.stdout.write('Use --command-config for Kafka client properties.\n');
  }
  if (options.producerProperties.length > 0) {
    process.stdout.write('Use --command-property for Kafka client properties.\n');
  }
}

async function run(options: ProducerPerfOptions): Promise<void> {
  reportConfigCompatibility(options);
  const inlineProperties = options.commandProperties.length > 0
    ? options.commandProperties
    : options.producerProperties;
  const settings = await loadPerfClientSettings({
    bootstrapServer: options.bootstrapServer,
    commandConfig: options.commandConfig,
    legacyConfig: options.producerConfig,
    commandProperties: inlineProperties,
    defaultClientId: 'perf-producer-client',
  });
  const requestTimeoutMs = settings.options.requestTimeoutMs;
  const properties = settings.properties;
  const commandTransactionalId = options.transactionalId;
  const configuredTransactionalId = settings.options.transactionalId;
  const transactionsEnabled = options.transactionDurationMs !== undefined ||
    commandTransactionalId !== undefined || configuredTransactionalId !== undefined;
  const transactionalId = transactionsEnabled
    ? commandTransactionalId ?? configuredTransactionalId ?? 'performance-producer-' + randomUUID()
    : undefined;
  const transactionDurationMs = transactionsEnabled
    ? options.transactionDurationMs ?? 3_000
    : undefined;
  const idempotent = parsePerfBoolean(properties.get('enable.idempotence'), 'enable.idempotence', true);
  const acks = parseAcks(properties.get('acks'));
  if ((idempotent || transactionsEnabled) && acks !== -1) {
    throw new KafkaProtocolError('Idempotent or transactional production requires acks=all');
  }
  const maxInFlight = parsePerfInteger(
    properties.get('max.in.flight.requests.per.connection'),
    'max.in.flight.requests.per.connection',
    5,
    1,
    1_000,
  );
  const payloads = await loadPayloads(options);
  const random = createRandom(options.randomSeed);
  const metrics = new PerfRequestMetrics();
  const client = new KafkaClient({
    ...settings.options,
    ...(transactionsEnabled ? { idempotent: true } : {}),
    ...(transactionalId === undefined ? {} : { transactionalId }),
    onRequest: metrics.observe,
  });
  const stats = new ProducerPerfStats(options.numRecords, options.reportingIntervalMs);
  let steadyStateStats: ProducerPerfStats | undefined;
  let nextRecordIndex = 0;
  let failed = false;
  let failure: unknown;
  let transactionOpen = false;
  let transactionRecords = 0;
  let transactionStartedAt = 0;
  const startedAt = performance.now();
  const workerCount = transactionalId === undefined ? maxInFlight : 1;

  const worker = async (): Promise<void> => {
    while (!failed) {
      const recordIndex = nextRecordIndex;
      nextRecordIndex += 1;
      if (recordIndex >= options.numRecords) {
        return;
      }
      try {
        await throttleRecord(recordIndex, startedAt, options.throughput);
        if (recordIndex >= options.warmupRecords && steadyStateStats === undefined) {
          steadyStateStats = new ProducerPerfStats(
            options.numRecords - options.warmupRecords,
            options.reportingIntervalMs,
          );
        }
        if (transactionalId !== undefined && !transactionOpen) {
          client.beginTransaction();
          transactionOpen = true;
          transactionRecords = 0;
          transactionStartedAt = Date.now();
        }
        const value = createValue(options, payloads, random, recordIndex);
        const key = createKey(options, random, recordIndex);
        const sendStartedAt = performance.now();
        await client.send({
          topic: options.topic,
          messages: [{ key, value }],
          acks,
          ...(requestTimeoutMs === undefined ? {} : { timeoutMs: requestTimeoutMs }),
        });
        const latencyMs = performance.now() - sendStartedAt;
        stats.record(latencyMs, value.byteLength, recordIndex);
        if (recordIndex >= options.warmupRecords) {
          steadyStateStats?.record(latencyMs, value.byteLength, recordIndex - options.warmupRecords);
        }
        if (transactionalId !== undefined) {
          transactionRecords += 1;
          if (Date.now() - transactionStartedAt >= transactionDurationMs!) {
            await client.commitTransaction();
            transactionOpen = false;
            transactionRecords = 0;
          }
        }
      } catch (cause) {
        failed = true;
        failure = cause;
        return;
      }
    }
  };

  try {
    if (options.warmupRecords > 0) {
      process.stdout.write(
        'Warmup first ' + options.warmupRecords +
        ' records. Steady-state results will follow the complete test summary.\n',
      );
    }
    await Promise.all(Array.from({ length: workerCount }, () => worker()));
    if (failed) {
      throw failure;
    }
    if (transactionOpen && transactionRecords > 0) {
      await client.commitTransaction();
      transactionOpen = false;
    }
    await client.flush();
    stats.printSummary();
    steadyStateStats?.printSummary('steady state');
    if (options.printMetrics) {
      metrics.print();
    }
  } catch (cause) {
    if (transactionOpen) {
      await client.abortTransaction().catch(() => undefined);
    }
    throw cause;
  } finally {
    await client.disconnectAsync().catch(() => undefined);
  }
}

async function main(): Promise<void> {
  const options = parseOptions(process.argv.slice(2));
  if (options !== undefined) {
    await run(options);
  }
}

main().catch((cause: unknown) => {
  const message = cause instanceof Error ? cause.message : String(cause);
  process.stderr.write('kafka-producer-perf-test: ' + message + '\n');
  process.exitCode = 1;
});
