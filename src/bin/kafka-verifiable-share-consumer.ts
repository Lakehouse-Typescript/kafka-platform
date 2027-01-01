#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress } from '../client/kafka-client.js';
import type {
  KafkaShareAcknowledgement,
  KafkaShareConsumer,
  KafkaShareConsumerOptions,
  KafkaShareConsumerRecord,
} from '../client/kafka-share-consumer.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { kafkaPlatformVersion } from '../version.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import { kafkaCommandConnectionOptions, loadKafkaCommandProperties } from './command-config.js';
import { parsePerfBoolean, parsePerfInteger } from './perf-test-utils.js';
import { emitVerifiableEvent } from './verifiable-output.js';

type AcknowledgementMode = 'auto' | 'async' | 'sync';
type ShareAcknowledgementMode = 'explicit' | 'implicit';
type ShareAcquireMode = 'batch_optimized' | 'record_limit';

interface ShareConsumerOptions {
  readonly bootstrapServer: string;
  readonly topic: string;
  readonly groupId: string;
  readonly maxMessages: number;
  readonly verbose: boolean;
  readonly acknowledgementMode: AcknowledgementMode;
  readonly acknowledgementPattern: readonly KafkaShareAcknowledgement[];
  readonly offsetResetStrategy: 'earliest' | 'latest' | undefined;
  readonly commandConfig: string | undefined;
}

interface PartitionSummary {
  readonly topic: string;
  readonly partition: number;
  readonly count: number;
  readonly offsets: readonly bigint[];
}

interface AcknowledgementBatch {
  readonly records: readonly KafkaShareConsumerRecord[];
  readonly acknowledgementTypes: ReadonlyMap<string, KafkaShareAcknowledgement>;
  readonly partitions: readonly PartitionSummary[];
  readonly count: number;
}

function usage(): string {
  return [
    'Usage: kafka-verifiable-share-consumer --bootstrap-server HOST:PORT[,HOST:PORT] --topic TOPIC --group-id GROUP [options]',
    '',
    'Example:',
    '  kafka-verifiable-share-consumer --bootstrap-server localhost:9092 --topic orders --group-id workers --max-messages 10',
    '',
    'Consume share-group records and emit acknowledgement events as JSON lines.',
    '',
    'Options:',
    '  --max-messages COUNT                 Stop after COUNT acknowledged records; -1 runs until interrupted',
    '  --verbose                            Emit each consumed record as a JSON event',
    '  --acknowledgement-mode auto|sync|async (default: auto)',
    '  --ack-pattern accept,release,reject,renew  Cycle acknowledgement outcomes by record offset',
    '  --offset-reset-strategy earliest|latest    Set the share group offset reset strategy',
    '  --command-config FILE                Kafka client properties',
    '  -h, --help                           Show this help',
    '  --version                            Print the installed version',
    '',
  ].join('\n');
}

function parseAcknowledgementPattern(value: string | undefined): KafkaShareAcknowledgement[] {
  if (value === undefined || value.trim().length === 0) {
    return [];
  }
  const acknowledgements = value.split(',').map((part) => part.trim().toLowerCase());
  const supported = new Set<KafkaShareAcknowledgement>(['accept', 'release', 'reject', 'renew']);
  if (acknowledgements.some((acknowledgement) => !supported.has(acknowledgement as KafkaShareAcknowledgement))) {
    throw new KafkaProtocolError('--ack-pattern entries must be accept, release, reject, or renew');
  }
  return acknowledgements as KafkaShareAcknowledgement[];
}

function parseOptions(args: readonly string[]): ShareConsumerOptions | undefined {
  const parsed = parseArgs({
    args: [...args],
    allowPositionals: false,
    options: {
      'bootstrap-server': { type: 'string' },
      topic: { type: 'string' },
      'group-id': { type: 'string' },
      'max-messages': { type: 'string', default: '-1' },
      verbose: { type: 'boolean', default: false },
      'acknowledgement-mode': { type: 'string', default: 'auto' },
      'ack-pattern': { type: 'string' },
      'offset-reset-strategy': { type: 'string' },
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
  const groupId = parsed.values['group-id'];
  if (!bootstrapServer || !topic || topic.trim().length === 0 || !groupId || groupId.trim().length === 0) {
    throw new KafkaProtocolError('--bootstrap-server, --topic, and --group-id are required');
  }
  const brokers = bootstrapServer.split(',').map((value) => value.trim()).filter(Boolean);
  if (brokers.length === 0) {
    throw new KafkaProtocolError('--bootstrap-server must contain one or more broker addresses');
  }
  for (const broker of brokers) {
    parseBrokerAddress(broker);
  }

  const acknowledgementMode = parsed.values['acknowledgement-mode'];
  if (acknowledgementMode !== 'auto' && acknowledgementMode !== 'async' && acknowledgementMode !== 'sync') {
    throw new KafkaProtocolError('--acknowledgement-mode must be auto, async, or sync');
  }
  const acknowledgementPattern = parseAcknowledgementPattern(parsed.values['ack-pattern']);
  if (acknowledgementPattern.length > 0 && acknowledgementMode === 'auto') {
    throw new KafkaProtocolError('--ack-pattern requires --acknowledgement-mode sync or async');
  }
  if (acknowledgementPattern.length > 0 && acknowledgementPattern.every((type) => type === 'renew')) {
    throw new KafkaProtocolError('--ack-pattern must contain a non-renew acknowledgement to resolve records');
  }

  let offsetResetStrategy: 'earliest' | 'latest' | undefined;
  const resetStrategy = parsed.values['offset-reset-strategy']?.toLowerCase();
  if (resetStrategy !== undefined) {
    if (resetStrategy !== 'earliest' && resetStrategy !== 'latest') {
      throw new KafkaProtocolError('--offset-reset-strategy must be earliest or latest');
    }
    offsetResetStrategy = resetStrategy;
  }

  return {
    bootstrapServer,
    topic,
    groupId,
    maxMessages: parsePerfInteger(parsed.values['max-messages'], '--max-messages', -1, -1),
    verbose: parsed.values.verbose,
    acknowledgementMode,
    acknowledgementPattern,
    offsetResetStrategy,
    commandConfig: parsed.values['command-config'],
  };
}

function configuredAcknowledgementMode(properties: ReadonlyMap<string, string>): ShareAcknowledgementMode {
  const mode = (properties.get('share.acknowledgement.mode') ?? 'implicit').toLowerCase();
  if (mode !== 'implicit' && mode !== 'explicit') {
    throw new KafkaProtocolError('share.acknowledgement.mode must be implicit or explicit');
  }
  return mode;
}

function configuredAcquireMode(properties: ReadonlyMap<string, string>): ShareAcquireMode {
  const mode = (properties.get('share.acquire.mode') ?? 'batch_optimized').toLowerCase();
  if (mode !== 'batch_optimized' && mode !== 'record_limit') {
    throw new KafkaProtocolError('share.acquire.mode must be batch_optimized or record_limit');
  }
  return mode;
}

function createConsumerOptions(
  groupId: string,
  properties: ReadonlyMap<string, string>,
  hasAcknowledgementPattern: boolean,
): KafkaShareConsumerOptions {
  return {
    groupId,
    acknowledgementMode: hasAcknowledgementPattern ? 'explicit' : configuredAcknowledgementMode(properties),
    shareAcquireMode: configuredAcquireMode(properties),
    maxWaitMs: parsePerfInteger(properties.get('fetch.max.wait.ms'), 'fetch.max.wait.ms', 500, 0),
    minBytes: parsePerfInteger(properties.get('fetch.min.bytes'), 'fetch.min.bytes', 1, 0),
    maxBytes: parsePerfInteger(properties.get('fetch.max.bytes'), 'fetch.max.bytes', 50 * 1024 * 1024, 1),
    maxRecords: parsePerfInteger(properties.get('max.poll.records'), 'max.poll.records', 500, 1),
    maxPollIntervalMs: parsePerfInteger(properties.get('max.poll.interval.ms'), 'max.poll.interval.ms', 300_000, 1),
  };
}

function summarizeRecords(records: readonly KafkaShareConsumerRecord[]): PartitionSummary[] {
  const partitions = new Map<string, { topic: string; partition: number; offsets: Set<bigint> }>();
  for (const record of records) {
    const key = `${record.topic}\u0000${record.partition}`;
    let partition = partitions.get(key);
    if (!partition) {
      partition = { topic: record.topic, partition: record.partition, offsets: new Set() };
      partitions.set(key, partition);
    }
    partition.offsets.add(record.offset);
  }
  return [...partitions.values()]
    .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition)
    .map(({ topic, partition, offsets }) => {
      const orderedOffsets = [...offsets].sort((left, right) => {
        if (left < right) {
          return -1;
        }
        if (left > right) {
          return 1;
        }
        return 0;
      });
      return { topic, partition, count: orderedOffsets.length, offsets: orderedOffsets };
    });
}

function shareRecordKey(record: KafkaShareConsumerRecord): string {
  return `${record.topic}\u0000${record.partition}\u0000${record.offset}`;
}

function decodeString(value: Uint8Array | null): string | null {
  return value === null ? null : Buffer.from(value).toString('utf8');
}

function emitConsumedRecords(records: readonly KafkaShareConsumerRecord[], verbose: boolean): void {
  if (verbose) {
    for (const record of records) {
      emitVerifiableEvent('record_data', {
        key: decodeString(record.key),
        value: decodeString(record.value),
        topic: record.topic,
        partition: record.partition,
        offset: record.offset,
      });
    }
  }
  emitVerifiableEvent('records_consumed', {
    count: records.length,
    partitions: summarizeRecords(records),
  });
}

function acknowledgeRecords(
  consumer: KafkaShareConsumer,
  records: readonly KafkaShareConsumerRecord[],
  acknowledgementPattern: readonly KafkaShareAcknowledgement[],
  patternIndexes: Map<string, number>,
): AcknowledgementBatch {
  const acknowledgementTypes = new Map<string, KafkaShareAcknowledgement>();
  for (const record of records) {
    if (acknowledgementPattern.length === 0) {
      continue;
    }
    const key = shareRecordKey(record);
    const index = patternIndexes.get(key) ?? Number(record.offset % BigInt(acknowledgementPattern.length));
    const type = acknowledgementPattern[index]!;
    consumer.acknowledge(record, type);
    acknowledgementTypes.set(key, type);
    if (type === 'renew') {
      patternIndexes.set(key, (index + 1) % acknowledgementPattern.length);
    }
  }
  const partitions = summarizeRecords(records);
  return {
    records,
    acknowledgementTypes,
    partitions,
    count: partitions.reduce((total, partition) => total + partition.count, 0),
  };
}

function emitAcknowledged(
  batch: AcknowledgementBatch,
  success: boolean,
  error?: unknown,
): void {
  const fields: Record<string, unknown> = {
    count: batch.count,
    partitions: batch.partitions,
    ...(success ? {} : { error: error instanceof Error ? error.message : String(error) }),
    success,
  };
  if (success && batch.acknowledgementTypes.size > 0) {
    const ackTypeCounts: Record<string, number> = {};
    for (const type of batch.acknowledgementTypes.values()) {
      const name = type.toUpperCase();
      ackTypeCounts[name] = (ackTypeCounts[name] ?? 0) + 1;
    }
    fields.ackTypeCounts = ackTypeCounts;
  }
  emitVerifiableEvent('offsets_acknowledged', fields);
}

async function commitAcknowledgements(
  consumer: KafkaShareConsumer,
  mode: AcknowledgementMode,
): Promise<void> {
  if (mode === 'async') {
    await consumer.commitAsync();
  } else {
    await consumer.commitSync();
  }
}

async function applyOffsetResetStrategy(
  client: KafkaClient,
  groupId: string,
  strategy: 'earliest' | 'latest',
): Promise<void> {
  const response = await client.admin.configs.incrementalAlterConfigs({
    resources: [{
      resourceType: kafkaConfigResourceTypes.group,
      resourceName: groupId,
      configs: [{ name: 'share.auto.offset.reset', operation: 0, value: strategy }],
    }],
  });
  const result = response.responses.find((entry) =>
    entry.resourceType === kafkaConfigResourceTypes.group && entry.resourceName === groupId);
  if (!result) {
    throw new KafkaProtocolError('Kafka did not return a share group offset reset result');
  }
  if (result.errorCode !== 0) {
    throw new KafkaBrokerError(result.errorCode, result.errorMessage ?? 'Kafka could not set the share group offset reset strategy');
  }
  emitVerifiableEvent('offset_reset_strategy_set', { offsetResetStrategy: strategy });
}

async function pollConsumer(
  consumer: KafkaShareConsumer,
  signal: AbortSignal,
): Promise<readonly KafkaShareConsumerRecord[] | undefined> {
  try {
    return await consumer.poll({ signal });
  } catch (cause) {
    if (signal.aborted) {
      return undefined;
    }
    throw cause;
  }
}

async function consumeUntilStopped(
  client: KafkaClient,
  consumer: KafkaShareConsumer,
  options: ShareConsumerOptions,
  signal: AbortSignal,
): Promise<void> {
  let acknowledgedMessages = 0;
  let pendingAcknowledgementBatch: AcknowledgementBatch | undefined;
  const patternIndexes = new Map<string, number>();
  emitVerifiableEvent('startup_complete');
  if (options.offsetResetStrategy !== undefined) {
    await applyOffsetResetStrategy(client, options.groupId, options.offsetResetStrategy);
  }
  await consumer.subscribe([options.topic]);
  while (!signal.aborted && (options.maxMessages < 0 || acknowledgedMessages < options.maxMessages)) {
    let records: readonly KafkaShareConsumerRecord[] | undefined;
    try {
      records = await pollConsumer(consumer, signal);
    } catch (cause) {
      if (pendingAcknowledgementBatch !== undefined && options.acknowledgementMode === 'auto') {
        emitAcknowledged(pendingAcknowledgementBatch, false, cause);
        pendingAcknowledgementBatch = undefined;
      }
      throw cause;
    }
    if (records === undefined) {
      if (pendingAcknowledgementBatch !== undefined && options.acknowledgementMode === 'auto') {
        try {
          await consumer.commitSync();
          emitAcknowledged(pendingAcknowledgementBatch, true);
          acknowledgedMessages += pendingAcknowledgementBatch.count;
        } catch (cause) {
          emitAcknowledged(pendingAcknowledgementBatch, false, cause);
        }
        pendingAcknowledgementBatch = undefined;
      }
      break;
    }
    if (pendingAcknowledgementBatch !== undefined) {
      emitAcknowledged(pendingAcknowledgementBatch, true);
      acknowledgedMessages += pendingAcknowledgementBatch.count;
      for (const [key, type] of pendingAcknowledgementBatch.acknowledgementTypes) {
        if (type !== 'renew') {
          patternIndexes.delete(key);
        }
      }
      pendingAcknowledgementBatch = undefined;
    }
    if (records.length === 0) {
      continue;
    }
    emitConsumedRecords(records, options.verbose);
    const batch = acknowledgeRecords(consumer, records, options.acknowledgementPattern, patternIndexes);
    if (options.acknowledgementMode === 'auto') {
      pendingAcknowledgementBatch = batch;
      continue;
    }
    try {
      await commitAcknowledgements(consumer, options.acknowledgementMode);
      emitAcknowledged(batch, true);
      acknowledgedMessages += batch.count;
      for (const [key, type] of batch.acknowledgementTypes) {
        if (type !== 'renew') {
          patternIndexes.delete(key);
        }
      }
    } catch (cause) {
      emitAcknowledged(batch, false, cause);
      pendingAcknowledgementBatch = batch;
    }
  }
}

async function run(options: ShareConsumerOptions): Promise<void> {
  const properties = await loadKafkaCommandProperties(options.commandConfig);
  const brokerAddresses = options.bootstrapServer.split(',').map((value) => value.trim()).filter(Boolean);
  const connectionOptions = await kafkaCommandConnectionOptions(properties);
  const client = new KafkaClient({
    brokers: brokerAddresses,
    clientId: properties.get('client.id') ?? 'verifiable-share-consumer',
    connectionTimeoutMs: parsePerfInteger(
      properties.get('socket.connection.setup.timeout.ms'), 'socket.connection.setup.timeout.ms', 10_000, 1,
    ),
    requestTimeoutMs: parsePerfInteger(properties.get('request.timeout.ms'), 'request.timeout.ms', 30_000, 1),
    deliveryTimeoutMs: parsePerfInteger(properties.get('delivery.timeout.ms'), 'delivery.timeout.ms', 120_000, 1),
    metadataRefreshIntervalMs: parsePerfInteger(properties.get('metadata.max.age.ms'), 'metadata.max.age.ms', 300_000, 0),
    enableMetricsPush: parsePerfBoolean(properties.get('enable.metrics.push'), 'enable.metrics.push', true),
    ...connectionOptions,
  });
  const consumer = client.shareConsumer(createConsumerOptions(
    options.groupId,
    properties,
    options.acknowledgementPattern.length > 0,
  ));
  const abortController = new AbortController();
  let shutdownRequested = false;
  const requestShutdown = (): void => {
    if (shutdownRequested) {
      return;
    }
    shutdownRequested = true;
    emitVerifiableEvent('shutdown_requested');
    abortController.abort(new KafkaProtocolError('Kafka share consumer shutdown requested'));
  };
  const handleInterrupt = (signal: 'SIGINT' | 'SIGTERM'): void => {
    process.exitCode = signal === 'SIGINT' ? 130 : 143;
    requestShutdown();
  };
  const onInterrupt = (): void => handleInterrupt('SIGINT');
  const onTerminate = (): void => handleInterrupt('SIGTERM');
  process.on('SIGINT', onInterrupt);
  process.on('SIGTERM', onTerminate);
  let failure: unknown;
  let hasFailure = false;
  try {
    await consumeUntilStopped(client, consumer, options, abortController.signal);
  } catch (cause) {
    failure = cause;
    hasFailure = true;
  }
  requestShutdown();
  process.removeListener('SIGINT', onInterrupt);
  process.removeListener('SIGTERM', onTerminate);
  try {
    await consumer.close();
  } catch (cause) {
    if (!hasFailure) {
      failure = cause;
      hasFailure = true;
    }
  }
  try {
    await client.disconnectAsync();
  } catch (cause) {
    if (!hasFailure) {
      failure = cause;
      hasFailure = true;
    }
  }
  emitVerifiableEvent('shutdown_complete');
  if (hasFailure) {
    throw failure;
  }
}

try {
  const options = parseOptions(process.argv.slice(2));
  if (options) {
    void run(options).catch((cause: unknown) => {
      process.stderr.write(`kafka-verifiable-share-consumer: ${cause instanceof Error ? cause.message : String(cause)}\n`);
      process.exitCode = process.exitCode || 1;
    });
  }
} catch (cause) {
  process.stderr.write(`kafka-verifiable-share-consumer: ${cause instanceof Error ? cause.message : String(cause)}\n`);
  process.stderr.write(usage());
  process.exitCode = 1;
}
