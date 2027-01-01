#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress } from '../client/kafka-client.js';
import { validateKafkaAutoOffsetReset } from '../client/kafka-consumer-shared.js';
import type {
  KafkaAutoOffsetReset,
  KafkaConsumerPartitionAssignmentStrategy,
} from '../client/kafka-consumer-shared.js';
import type {
  KafkaConsumer,
  KafkaConsumerOffsetCommit,
  KafkaConsumerPartition,
  KafkaConsumerRecord,
} from '../client/kafka-consumer.js';
import { KafkaProtocolError } from '../errors.js';
import { kafkaPlatformVersion } from '../version.js';
import { kafkaCommandConnectionOptions, loadKafkaCommandProperties } from './command-config.js';
import { parsePerfBoolean, parsePerfInteger } from './perf-test-utils.js';
import { emitVerifiableEvent } from './verifiable-output.js';

interface ConsumerOptions {
  readonly bootstrapServer: string;
  readonly topic: string;
  readonly groupId: string;
  readonly groupProtocol: 'classic' | 'consumer';
  readonly groupRemoteAssignor: string | undefined;
  readonly groupInstanceId: string | undefined;
  readonly maxMessages: number;
  readonly sessionTimeoutMs: number | undefined;
  readonly verbose: boolean;
  readonly enableAutoCommit: boolean;
  readonly closeTimeoutMs: number;
  readonly resetPolicy: KafkaAutoOffsetReset;
  readonly assignmentStrategy: KafkaConsumerPartitionAssignmentStrategy | undefined;
  readonly assignmentStrategies: readonly KafkaConsumerPartitionAssignmentStrategy[] | undefined;
  readonly consumerConfig: string | undefined;
  readonly commandConfig: string | undefined;
}

interface PartitionBatch {
  readonly topic: string;
  readonly partition: number;
  readonly records: KafkaConsumerRecord[];
}

function usage(): string {
  return [
    'Usage: kafka-verifiable-consumer --bootstrap-server HOST:PORT[,HOST:PORT] --topic TOPIC --group-id GROUP [options]',
    '',
    'Example:',
    '  kafka-verifiable-consumer --bootstrap-server localhost:9092 --topic orders --group-id audit --max-messages 10',
    '',
    'Consume records and emit group, record, and offset events as JSON lines.',
    '',
    'Options:',
    '  --group-protocol classic|consumer   Consumer group protocol (default: classic)',
    '  --group-remote-assignor NAME        Server assignor for the consumer protocol',
    '  --group-instance-id ID              Static consumer member ID',
    '  --max-messages COUNT                Stop after COUNT records; -1 runs until interrupted',
    '  --session-timeout MS                Classic group session timeout',
    '  --verbose                           Emit each record as a JSON event',
    '  --enable-autocommit                 Enable background offset commits',
    '  --close-timeout MS                  Maximum time allowed for consumer close (default: 30000)',
    '  --reset-policy earliest|latest|none|by_duration:ISO-8601 Offset reset behavior',
    '  --assignment-strategy NAME          Use one classic assignor',
    '  --assignment-strategies LIST        Ordered classic assignors, comma separated (default: RangeAssignor,CooperativeStickyAssignor)',
    '  --command-config FILE               Kafka consumer properties',
    '  --consumer.config FILE              Compatibility alias for --command-config',
    '  -h, --help                          Show this help',
    '  --version                           Print the installed version',
    '',
  ].join('\n');
}

function parseAssignmentStrategy(value: string): KafkaConsumerPartitionAssignmentStrategy {
  switch (value) {
    case 'range':
    case 'RangeAssignor':
    case 'org.apache.kafka.clients.consumer.RangeAssignor':
      return 'range';
    case 'roundrobin':
    case 'RoundRobinAssignor':
    case 'org.apache.kafka.clients.consumer.RoundRobinAssignor':
      return 'roundrobin';
    case 'sticky':
    case 'StickyAssignor':
    case 'org.apache.kafka.clients.consumer.StickyAssignor':
      return 'sticky';
    case 'cooperative-sticky':
    case 'CooperativeStickyAssignor':
    case 'org.apache.kafka.clients.consumer.CooperativeStickyAssignor':
      return 'cooperative-sticky';
    default:
      throw new KafkaProtocolError(
        'Assignment strategy must select RangeAssignor, RoundRobinAssignor, StickyAssignor, or CooperativeStickyAssignor',
      );
  }
}

function parseAssignmentStrategies(value: string): readonly KafkaConsumerPartitionAssignmentStrategy[] {
  const entries = value.split(',').map((entry) => entry.trim());
  if (entries.length === 0 || entries.some((entry) => entry.length === 0)) {
    throw new KafkaProtocolError('--assignment-strategies must be a comma-separated list of assignors');
  }
  return entries.map(parseAssignmentStrategy);
}

function parseOptions(args: readonly string[]): ConsumerOptions | undefined {
  const parsed = parseArgs({
    args: [...args],
    allowPositionals: false,
    options: {
      'bootstrap-server': { type: 'string' },
      topic: { type: 'string' },
      'group-id': { type: 'string' },
      'group-protocol': { type: 'string', default: 'classic' },
      'group-remote-assignor': { type: 'string' },
      'group-instance-id': { type: 'string' },
      'max-messages': { type: 'string', default: '-1' },
      'session-timeout': { type: 'string' },
      verbose: { type: 'boolean', default: false },
      'enable-autocommit': { type: 'boolean', default: false },
      'close-timeout': { type: 'string', default: '30000' },
      'reset-policy': { type: 'string', default: 'earliest' },
      'assignment-strategy': { type: 'string' },
      'assignment-strategies': { type: 'string' },
      'command-config': { type: 'string' },
      'consumer.config': { type: 'string' },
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
  for (const broker of bootstrapServer.split(',').map((value) => value.trim()).filter(Boolean)) {
    parseBrokerAddress(broker);
  }
  if (bootstrapServer.split(',').map((value) => value.trim()).filter(Boolean).length === 0) {
    throw new KafkaProtocolError('--bootstrap-server must contain one or more broker addresses');
  }
  const groupProtocol = parsed.values['group-protocol'];
  if (groupProtocol !== 'classic' && groupProtocol !== 'consumer') {
    throw new KafkaProtocolError('--group-protocol must be classic or consumer');
  }
  const sessionTimeoutMs = parsed.values['session-timeout'] === undefined
    ? undefined
    : parsePerfInteger(parsed.values['session-timeout'], '--session-timeout', 45_000, 1);
  if (groupProtocol === 'consumer' && sessionTimeoutMs !== undefined) {
    throw new KafkaProtocolError('--session-timeout is broker controlled with --group-protocol consumer');
  }
  const resetPolicy = validateKafkaAutoOffsetReset(parsed.values['reset-policy']);
  if (parsed.values['assignment-strategy'] !== undefined &&
    parsed.values['assignment-strategies'] !== undefined) {
    throw new KafkaProtocolError('Choose either --assignment-strategy or --assignment-strategies');
  }
  if (parsed.values['command-config'] !== undefined && parsed.values['consumer.config'] !== undefined) {
    throw new KafkaProtocolError('Choose either --command-config or --consumer.config');
  }
  return {
    bootstrapServer,
    topic,
    groupId,
    groupProtocol,
    groupRemoteAssignor: parsed.values['group-remote-assignor'],
    groupInstanceId: parsed.values['group-instance-id'],
    maxMessages: parsePerfInteger(parsed.values['max-messages'], '--max-messages', -1, -1),
    sessionTimeoutMs,
    verbose: parsed.values.verbose,
    enableAutoCommit: parsed.values['enable-autocommit'],
    closeTimeoutMs: parsePerfInteger(parsed.values['close-timeout'], '--close-timeout', 30_000, 0),
    resetPolicy,
    assignmentStrategy: parsed.values['assignment-strategy'] === undefined
      ? undefined
      : parseAssignmentStrategy(parsed.values['assignment-strategy']),
    assignmentStrategies: parsed.values['assignment-strategies'] === undefined
      ? undefined
      : parseAssignmentStrategies(parsed.values['assignment-strategies']),
    consumerConfig: parsed.values['consumer.config'],
    commandConfig: parsed.values['command-config'],
  };
}

function partitionBatches(records: readonly KafkaConsumerRecord[]): PartitionBatch[] {
  const batches = new Map<string, PartitionBatch>();
  for (const record of records) {
    const key = `${record.topic}\u0000${record.partition}`;
    const batch = batches.get(key) ?? {
      topic: record.topic,
      partition: record.partition,
      records: [],
    };
    batch.records.push(record);
    batches.set(key, batch);
  }
  return [...batches.values()]
    .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition)
    .map((batch) => ({
      ...batch,
      records: batch.records.sort((left, right) => {
        if (left.offset < right.offset) {
          return -1;
        }
        if (left.offset > right.offset) {
          return 1;
        }
        return 0;
      }),
    }));
}

function decodeString(value: Uint8Array | null): string | null {
  return value === null ? null : Buffer.from(value).toString('utf8');
}

function processRecords(
  records: readonly KafkaConsumerRecord[],
  maxMessages: number,
  consumedMessages: number,
  verbose: boolean,
): { readonly offsets: readonly KafkaConsumerOffsetCommit[]; readonly processed: number } {
  const offsets: KafkaConsumerOffsetCommit[] = [];
  const summaries: Array<Record<string, unknown>> = [];
  let processed = 0;
  const remainingLimit = maxMessages < 0 ? Number.POSITIVE_INFINITY : Math.max(0, maxMessages - consumedMessages);
  for (const batch of partitionBatches(records)) {
    const take = Math.min(batch.records.length, remainingLimit - processed);
    if (take <= 0) {
      break;
    }
    const accepted = batch.records.slice(0, take);
    for (const record of accepted) {
      if (verbose) {
        emitVerifiableEvent('record_data', {
          key: decodeString(record.key),
          value: decodeString(record.value),
          topic: record.topic,
          partition: record.partition,
          offset: record.offset,
        });
      }
    }
    const first = accepted[0]!;
    const last = accepted[accepted.length - 1]!;
    offsets.push({ topic: batch.topic, partition: batch.partition, offset: last.offset + 1n });
    summaries.push({
      topic: batch.topic,
      partition: batch.partition,
      count: accepted.length,
      minOffset: first.offset,
      maxOffset: last.offset,
    });
    processed += accepted.length;
    if (processed >= remainingLimit) {
      break;
    }
  }
  emitVerifiableEvent('records_consumed', { count: records.length, partitions: summaries });
  return { offsets, processed };
}

async function closeWithTimeout(consumer: KafkaConsumer, timeoutMs: number): Promise<void> {
  const closeOperation = consumer.close();
  void closeOperation.catch(() => undefined);
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    await Promise.race([
      closeOperation,
      new Promise<void>((_resolve, reject) => {
        timer = setTimeout(() => reject(new KafkaProtocolError(
          `Kafka consumer close exceeded --close-timeout ${timeoutMs}ms`,
        )), timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

async function createConsumerClient(options: ConsumerOptions): Promise<{
  readonly client: KafkaClient;
  readonly properties: ReadonlyMap<string, string>;
}> {
  const configPath = options.commandConfig ?? options.consumerConfig;
  const properties = await loadKafkaCommandProperties(configPath);
  const brokerAddresses = options.bootstrapServer.split(',').map((value) => value.trim()).filter(Boolean);
  const connectionOptions = await kafkaCommandConnectionOptions(properties);
  const client = new KafkaClient({
    brokers: brokerAddresses,
    clientId: properties.get('client.id') ?? 'verifiable-consumer',
    connectionTimeoutMs: parsePerfInteger(
      properties.get('socket.connection.setup.timeout.ms'), 'socket.connection.setup.timeout.ms', 10_000, 1,
    ),
    requestTimeoutMs: parsePerfInteger(properties.get('request.timeout.ms'), 'request.timeout.ms', 30_000, 1),
    deliveryTimeoutMs: parsePerfInteger(properties.get('delivery.timeout.ms'), 'delivery.timeout.ms', 120_000, 1),
    metadataRefreshIntervalMs: parsePerfInteger(properties.get('metadata.max.age.ms'), 'metadata.max.age.ms', 300_000, 0),
    enableMetricsPush: parsePerfBoolean(properties.get('enable.metrics.push'), 'enable.metrics.push', true),
    ...connectionOptions,
  });
  return { client, properties };
}

function consumerIsolationLevel(properties: ReadonlyMap<string, string>): 'read_uncommitted' | 'read_committed' {
  const isolationLevel = properties.get('isolation.level') ?? 'read_uncommitted';
  if (isolationLevel !== 'read_uncommitted' && isolationLevel !== 'read_committed') {
    throw new KafkaProtocolError('isolation.level must be read_uncommitted or read_committed');
  }
  return isolationLevel;
}

function createConsumer(
  client: KafkaClient,
  options: ConsumerOptions,
  properties: ReadonlyMap<string, string>,
): KafkaConsumer {
  const groupInstanceId = options.groupInstanceId ?? properties.get('group.instance.id');
  const groupRemoteAssignor = options.groupRemoteAssignor ?? properties.get('group.remote.assignor');
  const configuredAssignmentStrategies = options.assignmentStrategies ??
    (options.assignmentStrategy === undefined
      ? properties.get('partition.assignment.strategy')?.split(',').map((strategy) =>
        parseAssignmentStrategy(strategy.trim()),
      )
      : [options.assignmentStrategy]);
  if (options.groupProtocol === 'consumer' &&
    (properties.has('session.timeout.ms') || properties.has('heartbeat.interval.ms'))) {
    throw new KafkaProtocolError(
      'session.timeout.ms and heartbeat.interval.ms are broker-controlled with group.protocol=consumer',
    );
  }
  const sessionTimeoutMs = options.sessionTimeoutMs ?? parsePerfInteger(
    properties.get('session.timeout.ms'), 'session.timeout.ms', 45_000, 1,
  );
  const maxPollIntervalMs = parsePerfInteger(
    properties.get('max.poll.interval.ms'), 'max.poll.interval.ms', 300_000, 1,
  );
  const rackId = properties.get('client.rack');
  const consumer = client.consumer({
    groupId: options.groupId,
    groupProtocol: options.groupProtocol,
    ...(groupInstanceId === undefined ? {} : { groupInstanceId }),
    ...(rackId === undefined ? {} : { rackId }),
    ...(options.groupProtocol === 'consumer' && groupRemoteAssignor !== undefined
      ? { groupRemoteAssignor }
      : {}),
    ...(options.groupProtocol === 'classic'
      ? {
        ...(configuredAssignmentStrategies === undefined
          ? {}
          : { partitionAssignmentStrategies: configuredAssignmentStrategies }),
        sessionTimeoutMs,
        heartbeatIntervalMs: parsePerfInteger(
          properties.get('heartbeat.interval.ms'), 'heartbeat.interval.ms', 3_000, 1,
        ),
        rebalanceTimeoutMs: maxPollIntervalMs,
      }
      : {}),
    maxPollIntervalMs,
    maxPollRecords: parsePerfInteger(properties.get('max.poll.records'), 'max.poll.records', 500, 1),
    autoOffsetReset: options.resetPolicy,
    isolationLevel: consumerIsolationLevel(properties),
    enableAutoCommit: options.enableAutoCommit,
    fetchMaxWaitMs: parsePerfInteger(properties.get('fetch.max.wait.ms'), 'fetch.max.wait.ms', 500, 0),
    fetchMinBytes: parsePerfInteger(properties.get('fetch.min.bytes'), 'fetch.min.bytes', 1, 0),
    fetchMaxBytes: parsePerfInteger(properties.get('fetch.max.bytes'), 'fetch.max.bytes', 50 * 1024 * 1024, 1),
    partitionFetchMaxBytes: parsePerfInteger(
      properties.get('max.partition.fetch.bytes'), 'max.partition.fetch.bytes', 1024 * 1024, 1,
    ),
    ...(options.enableAutoCommit
      ? { autoCommitIntervalMs: parsePerfInteger(properties.get('auto.commit.interval.ms'), 'auto.commit.interval.ms', 5_000, 0) }
      : {}),
    rebalanceListener: {
      onPartitionsRevoked: (partitions: readonly KafkaConsumerPartition[]) => {
        emitVerifiableEvent('partitions_revoked', { partitions });
      },
      onPartitionsAssigned: (partitions: readonly KafkaConsumerPartition[]) => {
        emitVerifiableEvent('partitions_assigned', { partitions });
      },
    },
  });
  return consumer;
}

async function pollConsumer(
  consumer: KafkaConsumer,
  signal: AbortSignal,
): Promise<readonly KafkaConsumerRecord[] | undefined> {
  try {
    return await consumer.poll({ signal });
  } catch (cause) {
    if (signal.aborted) {
      return undefined;
    }
    throw cause;
  }
}

async function commitPollOffsets(
  consumer: KafkaConsumer,
  offsets: readonly KafkaConsumerOffsetCommit[],
): Promise<void> {
  const committed = offsets.map(({ topic, partition, offset }) => ({ topic, partition, offset }));
  let error: string | undefined;
  try {
    if (committed.length > 0) {
      await consumer.commit(committed);
    }
  } catch (cause) {
    error = cause instanceof Error ? cause.message : String(cause);
  }
  emitVerifiableEvent('offsets_committed', {
    offsets: committed,
    ...(error === undefined ? {} : { error }),
    success: error === undefined,
  });
}

async function consumeUntilStopped(consumer: KafkaConsumer, options: ConsumerOptions): Promise<void> {
  const abortController = new AbortController();
  let stopping = false;
  let consumedMessages = 0;
  const stop = () => {
    if (stopping) {
      return;
    }
    stopping = true;
    emitVerifiableEvent('shutdown_requested');
    abortController.abort(new KafkaProtocolError('Kafka consumer shutdown requested'));
  };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
  try {
    emitVerifiableEvent('startup_complete');
    await consumer.subscribe([options.topic]);
    while (!stopping && (options.maxMessages < 0 || consumedMessages < options.maxMessages)) {
      const records = await pollConsumer(consumer, abortController.signal);
      if (records === undefined) {
        break;
      }
      const result = processRecords(records, options.maxMessages, consumedMessages, options.verbose);
      consumedMessages += result.processed;
      if (!options.enableAutoCommit) {
        await commitPollOffsets(consumer, result.offsets);
      }
    }
  } finally {
    process.removeListener('SIGINT', stop);
    process.removeListener('SIGTERM', stop);
  }
}

async function run(options: ConsumerOptions): Promise<void> {
  const { client, properties } = await createConsumerClient(options);
  const consumer = createConsumer(client, options, properties);
  if (options.consumerConfig !== undefined) {
    process.stderr.write('Option --consumer.config is deprecated; use --command-config instead.\n');
  }
  let failure: unknown;
  let hasFailure = false;
  try {
    await consumeUntilStopped(consumer, options);
  } catch (cause) {
    failure = cause;
    hasFailure = true;
  }
  try {
    await closeWithTimeout(consumer, options.closeTimeoutMs);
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
      process.stderr.write(`kafka-verifiable-consumer: ${cause instanceof Error ? cause.message : String(cause)}\n`);
      process.exitCode = 1;
    });
  }
} catch (cause) {
  process.stderr.write(`kafka-verifiable-consumer: ${cause instanceof Error ? cause.message : String(cause)}\n`);
  process.stderr.write(usage());
  process.exitCode = 1;
}
