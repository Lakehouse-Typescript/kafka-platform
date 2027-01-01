#!/usr/bin/env node
import { setTimeout as sleep } from 'node:timers/promises';
import { parseArgs } from './cli-arguments.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { KafkaClient } from '../client/kafka-client.js';
import type { KafkaConsumer, KafkaConsumerHeader, KafkaConsumerRecord } from '../client/kafka-consumer.js';
import { kafkaErrorNames, topicAlreadyExists } from '../protocol/error-codes.js';
import type { KafkaRecordHeader } from '../protocol/produce.js';
import { kafkaPlatformVersion } from '../version.js';
import { loadPerfClientSettings, parsePerfBoolean, parsePerfInteger } from './perf-test-utils.js';

const pollTimeoutMs = 60_000;
const defaultPartitions = 1;
const defaultReplicationFactor = 1;

interface LatencyOptions {
  readonly bootstrapServer: string;
  readonly topic: string;
  readonly numRecords: number;
  readonly acks: '1' | 'all';
  readonly recordSize: number;
  readonly recordKeySize: number;
  readonly numHeaders: number;
  readonly recordHeaderKeySize: number;
  readonly recordHeaderSize: number;
  readonly commandConfig: string | undefined;
}

interface GeneratedMessage {
  readonly key: Uint8Array;
  readonly value: Uint8Array;
  readonly headers: readonly KafkaRecordHeader[];
}

class JavaRandom {
  private seed: bigint;

  constructor(seed: bigint) {
    this.seed = (seed ^ 0x5deece66dn) & ((1n << 48n) - 1n);
  }

  next(bits: number): number {
    this.seed = (this.seed * 0x5deece66dn + 0xbn) & ((1n << 48n) - 1n);
    return Number(this.seed >> BigInt(48 - bits));
  }

  nextInt(bound: number): number {
    if (!Number.isSafeInteger(bound) || bound < 1 || bound > 0x7fff_ffff) {
      throw new KafkaProtocolError('Random byte range must be a positive INT32');
    }
    if ((bound & -bound) === bound) {
      return Number((BigInt(bound) * BigInt(this.next(31))) >> 31n);
    }
    let bits: number;
    let value: number;
    do {
      bits = this.next(31);
      value = bits % bound;
    } while (bits - value + bound - 1 >= 0x8000_0000);
    return value;
  }
}

function convertLegacyArguments(args: readonly string[]): string[] {
  const namedRequired = new Set([
    '--bootstrap-server', '--topic', '--num-records', '--producer-acks', '--record-size',
  ]);
  if (args.length === 0 || args.some((argument) => namedRequired.has(argument.split('=', 1)[0]!))) {
    return [...args];
  }
  if (args.length !== 5 && args.length !== 6) {
    return [...args];
  }
  const converted = [
    '--bootstrap-server', args[0]!,
    '--topic', args[1]!,
    '--num-records', args[2]!,
    '--producer-acks', args[3]!,
    '--record-size', args[4]!,
  ];
  if (args[5] !== undefined) {
    converted.push('--command-config', args[5]);
  }
  process.stdout.write(
    'Positional arguments are accepted for compatibility. Use --bootstrap-server, --topic, ' +
    '--num-records, --producer-acks, --record-size, and --command-config.\n',
  );
  return converted;
}

function normalizeOptionalIntegerArguments(args: readonly string[]): string[] {
  const optional = new Set([
    '--record-key-size',
    '--record-header-key-size',
    '--record-header-size',
    '--num-headers',
  ]);
  const normalized: string[] = [];
  for (let index = 0; index < args.length; index += 1) {
    const argument = args[index]!;
    const option = argument.split('=', 1)[0]!;
    if (optional.has(option) && argument === option &&
      (index + 1 >= args.length || args[index + 1]!.startsWith('--'))) {
      normalized.push(`${option}=0`);
    } else {
      normalized.push(argument);
    }
  }
  return normalized;
}

function usage(): string {
  return [
    'Usage: kafka-e2e-latency --bootstrap-server HOST:PORT --topic TOPIC --num-records COUNT --producer-acks 1|all --record-size BYTES [options]',
    '',
    'Example:',
    '  kafka-e2e-latency --bootstrap-server localhost:9092 --topic bench --num-records 100 --producer-acks all --record-size 256',
    '',
    'Measure produce acknowledgement and consume latency for each record.',
    '',
    'Options:',
    '  --record-key-size BYTES          Record key size (default: 0)',
    '  --num-headers COUNT              Number of record headers (default: 0)',
    '  --record-header-key-size BYTES   Header key size (default: 0)',
    '  --record-header-size BYTES       Header value size; use -1 for null (default: 0)',
    '  --command-config FILE            Kafka producer, consumer, and admin properties',
    '  -h, --help                       Show this help',
    '  --version                        Print the installed version',
    '',
  ].join('\n');
}

function parseOptions(args: readonly string[]): LatencyOptions | undefined {
  const normalized = normalizeOptionalIntegerArguments(convertLegacyArguments(args));
  const parsed = parseArgs({
    args: normalized,
    allowPositionals: false,
    options: {
      'bootstrap-server': { type: 'string' },
      topic: { type: 'string' },
      'num-records': { type: 'string' },
      'producer-acks': { type: 'string' },
      'record-size': { type: 'string' },
      'record-key-size': { type: 'string', default: '0' },
      'num-headers': { type: 'string', default: '0' },
      'record-header-key-size': { type: 'string', default: '0' },
      'record-header-size': { type: 'string', default: '0' },
      'command-config': { type: 'string' },
      help: { type: 'boolean', short: 'h', default: false },
      version: { type: 'boolean', default: false },
    },
  });
  if (parsed.values.help || (args.length === 0 && !parsed.values.version)) {
    process.stdout.write(usage());
    return undefined;
  }
  if (parsed.values.version) {
    process.stdout.write(`Kafka Platform ${kafkaPlatformVersion}\n`);
    return undefined;
  }

  const bootstrapServer = parsed.values['bootstrap-server'];
  const topic = parsed.values.topic;
  const countText = parsed.values['num-records'];
  const acks = parsed.values['producer-acks'];
  const sizeText = parsed.values['record-size'];
  if (!bootstrapServer || !topic || countText === undefined || acks === undefined || sizeText === undefined) {
    throw new KafkaProtocolError(
      '--bootstrap-server, --topic, --num-records, --producer-acks, and --record-size are required',
    );
  }
  if (topic.trim().length === 0) {
    throw new KafkaProtocolError('--topic must not be blank');
  }
  if (acks !== '1' && acks !== 'all') {
    throw new KafkaProtocolError('--producer-acks must be 1 or all');
  }
  return {
    bootstrapServer,
    topic,
    numRecords: parsePerfInteger(countText, '--num-records', 1, 1),
    acks,
    recordSize: parsePerfInteger(sizeText, '--record-size', 0, 0, 90 * 1024 * 1024),
    recordKeySize: parsePerfInteger(parsed.values['record-key-size'], '--record-key-size', 0, 0, 90 * 1024 * 1024),
    numHeaders: parsePerfInteger(parsed.values['num-headers'], '--num-headers', 0, 0, 100_000),
    recordHeaderKeySize: parsePerfInteger(
      parsed.values['record-header-key-size'], '--record-header-key-size', 0, 0, 1_024 * 1_024,
    ),
    recordHeaderSize: parsePerfInteger(
      parsed.values['record-header-size'], '--record-header-size', 0, -1, 90 * 1024 * 1024,
    ),
    commandConfig: parsed.values['command-config'],
  };
}

function randomBytesOfLength(random: JavaRandom, length: number): Uint8Array {
  const bytes = new Uint8Array(length);
  bytes.fill(random.nextInt(26) + 65);
  return bytes;
}

function generateMessage(random: JavaRandom, options: LatencyOptions): GeneratedMessage {
  const key = randomBytesOfLength(random, options.recordKeySize);
  const value = randomBytesOfLength(random, options.recordSize);
  const headers: KafkaRecordHeader[] = [];
  for (let index = 0; index < options.numHeaders; index += 1) {
    const headerKey = Buffer.from(randomBytesOfLength(random, options.recordHeaderKeySize)).toString('utf8');
    const headerValue = options.recordHeaderSize === -1
      ? null
      : randomBytesOfLength(random, options.recordHeaderSize);
    headers.push({ key: headerKey, value: headerValue });
  }
  return { key, value, headers };
}

function bytesEqual(left: Uint8Array | null, right: Uint8Array | null): boolean {
  if (left === null || right === null) {
    return left === right;
  }
  if (left.byteLength !== right.byteLength) {
    return false;
  }
  return left.every((value, index) => value === right[index]);
}

function validateRecord(record: KafkaConsumerRecord, expected: GeneratedMessage): void {
  if (!bytesEqual(record.value, expected.value)) {
    throw new KafkaProtocolError('The consumed message value does not match the value sent');
  }
  if (!bytesEqual(record.key, expected.key)) {
    throw new KafkaProtocolError('The consumed message key does not match the key sent');
  }
  if (record.headers.length !== expected.headers.length) {
    throw new KafkaProtocolError('The consumed message has a different number of headers');
  }
  for (let index = 0; index < expected.headers.length; index += 1) {
    const sent = expected.headers[index]!;
    const received: KafkaConsumerHeader = record.headers[index]!;
    let sentValue: Uint8Array | null;
    if (sent.value === null) {
      sentValue = null;
    } else if (typeof sent.value === 'string') {
      sentValue = Buffer.from(sent.value, 'utf8');
    } else {
      sentValue = sent.value;
    }
    if (received.key !== sent.key || !bytesEqual(received.value, sentValue)) {
      throw new KafkaProtocolError(`The consumed message header ${index} does not match the header sent`);
    }
  }
}

async function pollForRecords(consumer: KafkaConsumer): Promise<readonly KafkaConsumerRecord[]> {
  const deadline = Date.now() + pollTimeoutMs;
  while (Date.now() < deadline) {
    const records = await consumer.poll();
    if (records.length > 0) {
      return records;
    }
    await sleep(Math.min(1, Math.max(0, deadline - Date.now())));
  }
  throw new KafkaProtocolError(`poll() timed out before finding a result (timeout:[${pollTimeoutMs}ms])`);
}

function percentile(histogram: ReadonlyMap<number, number>, count: number, fraction: number): number {
  const target = Math.floor(count * fraction);
  let seen = 0;
  for (const [latency, samples] of [...histogram.entries()].sort((left, right) => left[0] - right[0])) {
    seen += samples;
    if (seen > target) {
      return latency;
    }
  }
  throw new KafkaProtocolError('Latency histogram does not contain the requested percentile');
}

function printResults(
  numRecords: number,
  totalTimeNs: bigint,
  histogram: ReadonlyMap<number, number>,
): void {
  const averageMs = Number(totalTimeNs) / numRecords / 1_000_000;
  process.stdout.write(`Avg latency: ${averageMs.toFixed(4)} ms\n`);
  process.stdout.write(
    `Percentiles: 50th = ${percentile(histogram, numRecords, 0.5)}, ` +
    `99th = ${percentile(histogram, numRecords, 0.99)}, ` +
    `99.9th = ${percentile(histogram, numRecords, 0.999)}\n`,
  );
}

async function createTopicIfMissing(
  client: KafkaClient,
  consumer: KafkaConsumer,
  topic: string,
): Promise<readonly { readonly topic: string; readonly partition: number }[]> {
  let partitions = await consumer.partitionsFor(topic);
  if (partitions.length === 0) {
    process.stdout.write(
      `Creating topic "${topic}" with ${defaultPartitions} partition and replication factor ${defaultReplicationFactor}.\n`,
    );
    const result = await client.admin.topics.createTopics({
      topics: [{ name: topic, numPartitions: defaultPartitions, replicationFactor: defaultReplicationFactor }],
    });
    const topicResult = result.topics.find((entry) => entry.name === topic);
    if (topicResult && topicResult.errorCode !== 0 && topicResult.errorCode !== topicAlreadyExists) {
      const errorName = kafkaErrorNames.get(topicResult.errorCode) ?? `Kafka error ${topicResult.errorCode}`;
      throw new KafkaBrokerError(
        topicResult.errorCode,
        `Kafka topic creation failed: ${topicResult.errorMessage ?? errorName}`,
      );
    }
    const deadline = Date.now() + pollTimeoutMs;
    while (partitions.length === 0 && Date.now() < deadline) {
      await sleep(Math.min(50, Math.max(0, deadline - Date.now())));
      partitions = await consumer.partitionsFor(topic);
    }
  }
  if (partitions.length === 0) {
    throw new KafkaProtocolError(`Kafka topic ${topic} has no partitions`);
  }
  return partitions.map(({ partitionIndex }) => ({ topic, partition: partitionIndex }));
}

function resolveIdempotence(acks: '1' | 'all', configured: string | undefined): boolean {
  if (acks === '1') {
    if (configured !== undefined && parsePerfBoolean(configured, 'enable.idempotence', false)) {
      throw new KafkaProtocolError('--producer-acks 1 requires enable.idempotence=false');
    }
    return false;
  }
  return parsePerfBoolean(configured, 'enable.idempotence', true);
}

function resolveIsolationLevel(
  configured: string | undefined,
  transactional: boolean,
): 'read_uncommitted' | 'read_committed' {
  const isolationLevel = configured?.toLowerCase() ?? (transactional ? 'read_committed' : 'read_uncommitted');
  if (isolationLevel !== 'read_uncommitted' && isolationLevel !== 'read_committed') {
    throw new KafkaProtocolError('isolation.level must be read_uncommitted or read_committed');
  }
  if (transactional && isolationLevel !== 'read_committed') {
    throw new KafkaProtocolError('Transactional latency measurements require isolation.level=read_committed');
  }
  return isolationLevel;
}

async function sendAndObserveRecord(
  client: KafkaClient,
  consumer: KafkaConsumer,
  options: LatencyOptions,
  message: GeneratedMessage,
  transactional: boolean,
): Promise<readonly KafkaConsumerRecord[]> {
  let transactionActive = false;
  try {
    if (transactional) {
      client.beginTransaction();
      transactionActive = true;
    }
    await client.send({
      topic: options.topic,
      acks: options.acks === 'all' ? -1 : 1,
      messages: [{ key: message.key, value: message.value, headers: message.headers }],
    });
    if (transactionActive) {
      await client.commitTransaction();
      transactionActive = false;
    }
    return await pollForRecords(consumer);
  } catch (cause) {
    if (transactionActive) {
      try {
        await client.abortTransaction();
      } catch (abortCause) {
        throw new AggregateError(
          [cause, abortCause],
          'Kafka end-to-end latency failed and the active transaction could not be aborted',
        );
      }
    }
    throw cause;
  }
}

async function run(options: LatencyOptions): Promise<void> {
  const settings = await loadPerfClientSettings({
    bootstrapServer: options.bootstrapServer,
    commandConfig: options.commandConfig,
    legacyConfig: undefined,
    commandProperties: [],
    defaultClientId: 'kafka-e2e-latency',
  });
  const transactionalId = settings.options.transactionalId;
  const transactional = transactionalId !== undefined;
  if (transactionalId !== undefined && transactionalId.trim().length === 0) {
    throw new KafkaProtocolError('transactional.id must not be blank');
  }
  if (transactional && options.acks !== 'all') {
    throw new KafkaProtocolError('Transactional latency measurements require --producer-acks all');
  }
  const configuredIdempotence = parsePerfBoolean(
    settings.properties.get('enable.idempotence'),
    'enable.idempotence',
    true,
  );
  if (transactional && !configuredIdempotence) {
    throw new KafkaProtocolError('Transactional latency measurements require enable.idempotence=true');
  }
  const client = new KafkaClient({
    ...settings.options,
    idempotent: transactional
      ? true
      : resolveIdempotence(options.acks, settings.properties.get('enable.idempotence')),
    lingerMs: 0,
    enableMetricsPush: false,
  });
  const consumer = client.consumer({
    groupId: `kafka-e2e-latency-${Date.now()}`,
    autoOffsetReset: 'latest',
    fetchMaxWaitMs: 0,
    isolationLevel: resolveIsolationLevel(settings.properties.get('isolation.level'), transactional),
  });
  let failure: unknown;
  let hasFailure = false;
  try {
    const partitions = await createTopicIfMissing(client, consumer, options.topic);
    await consumer.assign(partitions);
    await consumer.seekToEnd();
    if (transactional) {
      await client.connect();
      await client.initTransactions();
    }
    const random = new JavaRandom(0n);
    const histogram = new Map<number, number>();
    let totalTimeNs = 0n;
    for (let index = 0; index < options.numRecords; index += 1) {
      const message = generateMessage(random, options);
      const startedAt = process.hrtime.bigint();
      const records = await sendAndObserveRecord(client, consumer, options, message, transactional);
      const elapsedNs = process.hrtime.bigint() - startedAt;
      if (records.length !== 1) {
        throw new KafkaProtocolError(`Only one result was expected during this run; received ${records.length}`);
      }
      validateRecord(records[0]!, message);
      totalTimeNs += elapsedNs;
      const elapsedMs = Number(elapsedNs / 1_000_000n);
      histogram.set(elapsedMs, (histogram.get(elapsedMs) ?? 0) + 1);
      if (index % 1_000 === 0) {
        process.stdout.write(`${index}\t${(Number(elapsedNs) / 1_000_000).toString()}\n`);
      }
    }
    await consumer.commit();
    printResults(options.numRecords, totalTimeNs, histogram);
  } catch (cause) {
    failure = cause;
    hasFailure = true;
  }
  try {
    await consumer.close();
  } catch (cause) {
    if (!hasFailure) {
      failure = cause;
      hasFailure = true;
    }
  }
  client.disconnect();
  if (hasFailure) {
    throw failure;
  }
}

function reportError(cause: unknown): void {
  if (cause instanceof KafkaBrokerError) {
    const name = kafkaErrorNames.get(cause.errorCode) ?? `Kafka error ${cause.errorCode}`;
    process.stderr.write(`kafka-e2e-latency: ${name}: ${cause.message}\n`);
  } else {
    process.stderr.write(`kafka-e2e-latency: ${cause instanceof Error ? cause.message : String(cause)}\n`);
  }
  process.exitCode = 1;
}

const options = parseOptions(process.argv.slice(2));
if (options) {
  run(options).catch(reportError);
}
