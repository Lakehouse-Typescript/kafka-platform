#!/usr/bin/env node
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress } from '../client/kafka-client.js';
import { KafkaProtocolError } from '../errors.js';
import { kafkaPlatformVersion } from '../version.js';
import { loadPerfClientSettings, parsePerfBoolean, parsePerfInteger } from './perf-test-utils.js';
import { emitVerifiableEvent, verifiableErrorFields } from './verifiable-output.js';

interface ProducerOptions {
  readonly bootstrapServer: string;
  readonly topic: string;
  readonly maxMessages: number;
  readonly throughput: number;
  readonly acks: string | undefined;
  readonly producerConfig: string | undefined;
  readonly commandConfig: string | undefined;
  readonly messageCreateTime: number;
  readonly valuePrefix: number | undefined;
  readonly repeatingKeys: number | undefined;
  readonly transactionalId: string | undefined;
  readonly transactionDurationMs: number | undefined;
}

function usage(): string {
  return [
    'Usage: kafka-verifiable-producer --bootstrap-server HOST:PORT[,HOST:PORT] --topic TOPIC [options]',
    '',
    'Example:',
    '  kafka-verifiable-producer --bootstrap-server localhost:9092 --topic orders --max-messages 10',
    '',
    'Produce increasing integer values and print one JSON event for each send.',
    '',
    'Options:',
    '  --max-messages COUNT           Number of messages; -1 runs until interrupted (default: -1)',
    '  --throughput RATE              Approximate messages per second; -1 is unlimited (default: -1)',
    '  --acks 0|1|all                 Required acknowledgements (default: all)',
    '  --message-create-time MS       Starting Kafka record timestamp',
    '  --value-prefix NUMBER          Prefix values with NUMBER and a dot',
    '  --repeating-keys COUNT         Cycle record keys from 0 through COUNT - 1',
    '  --transactional-id ID          Enable transactional produce',
    '  --transaction-duration-ms MS   Commit transactions at this interval',
    '  --command-config FILE          Kafka producer properties',
    '  --producer.config FILE         Compatibility alias for --command-config',
    '  -h, --help                     Show this help',
    '  --version                      Print the installed version',
    '',
  ].join('\n');
}

function parseOptions(args: readonly string[]): ProducerOptions | undefined {
  const parsed = parseArgs({
    args: [...args],
    allowPositionals: false,
    options: {
      'bootstrap-server': { type: 'string' },
      topic: { type: 'string' },
      'max-messages': { type: 'string', default: '-1' },
      throughput: { type: 'string', default: '-1' },
      acks: { type: 'string' },
      'message-create-time': { type: 'string', default: '-1' },
      'value-prefix': { type: 'string' },
      'repeating-keys': { type: 'string' },
      'transactional-id': { type: 'string' },
      'transaction-duration-ms': { type: 'string' },
      'command-config': { type: 'string' },
      'producer.config': { type: 'string' },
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
  if (!bootstrapServer || !topic || topic.trim().length === 0) {
    throw new KafkaProtocolError('--bootstrap-server and --topic are required');
  }
  const brokers = bootstrapServer.split(',').map((value) => value.trim()).filter(Boolean);
  if (brokers.length === 0) {
    throw new KafkaProtocolError('--bootstrap-server must contain one or more broker addresses');
  }
  for (const broker of brokers) {
    parseBrokerAddress(broker);
  }

  const maxMessages = parsePerfInteger(parsed.values['max-messages'], '--max-messages', -1, -1);
  const throughput = parsePerfInteger(parsed.values.throughput, '--throughput', -1, -1);
  if (parsed.values.acks !== undefined && !['0', '1', '-1', 'all'].includes(parsed.values.acks)) {
    throw new KafkaProtocolError('--acks must be 0, 1, or all');
  }
  const messageCreateTime = parsePerfInteger(
    parsed.values['message-create-time'], '--message-create-time', -1,
    -Number.MAX_SAFE_INTEGER, Number.MAX_SAFE_INTEGER,
  );
  const valuePrefix = parsed.values['value-prefix'] === undefined
    ? undefined
    : parsePerfInteger(parsed.values['value-prefix'], '--value-prefix', 0, -0x8000_0000, 0x7fff_ffff);
  const repeatingKeys = parsed.values['repeating-keys'] === undefined
    ? undefined
    : parsePerfInteger(parsed.values['repeating-keys'], '--repeating-keys', 1, 1);
  const transactionalId = parsed.values['transactional-id'];
  if (transactionalId !== undefined && transactionalId.trim().length === 0) {
    throw new KafkaProtocolError('--transactional-id must not be empty');
  }
  const transactionDurationMs = parsed.values['transaction-duration-ms'] === undefined
    ? undefined
    : parsePerfInteger(parsed.values['transaction-duration-ms'], '--transaction-duration-ms', 1, 1);
  return {
    bootstrapServer,
    topic,
    maxMessages,
    throughput,
    acks: parsed.values.acks,
    producerConfig: parsed.values['producer.config'],
    commandConfig: parsed.values['command-config'],
    messageCreateTime,
    valuePrefix,
    repeatingKeys,
    transactionalId,
    transactionDurationMs,
  };
}

function resolveAcks(value: string | undefined): 0 | 1 | -1 {
  switch (value ?? '-1') {
    case '0':
      return 0;
    case '1':
      return 1;
    case '-1':
    case 'all':
      return -1;
    default:
      throw new KafkaProtocolError('acks must be 0, 1, or all');
  }
}

function recordValue(index: number, prefix: number | undefined): string {
  return prefix === undefined ? String(index) : `${prefix}.${index}`;
}

async function throttle(index: number, startTime: number, targetRate: number): Promise<void> {
  if (targetRate <= 0) {
    return;
  }
  const expectedTime = (index + 1) * 1_000 / targetRate;
  const remaining = expectedTime - (Date.now() - startTime);
  if (remaining > 0) {
    await sleep(remaining);
  }
}

interface ProducerTransactionSettings {
  readonly transactionalId: string | undefined;
  readonly transactionDurationMs: number | undefined;
  readonly idempotent: boolean;
}

function resolveTransactionSettings(
  options: ProducerOptions,
  settings: Awaited<ReturnType<typeof loadPerfClientSettings>>,
  acks: 0 | 1 | -1,
): ProducerTransactionSettings {
  const configuredTransactionalId = settings.options.transactionalId;
  const transactionsEnabled = options.transactionDurationMs !== undefined ||
    options.transactionalId !== undefined || configuredTransactionalId !== undefined;
  const transactionalId = transactionsEnabled
    ? options.transactionalId ?? configuredTransactionalId ?? `verifiable-producer-${randomUUID()}`
    : undefined;
  if (transactionalId !== undefined && transactionalId.trim().length === 0) {
    throw new KafkaProtocolError('transactional.id must not be empty');
  }
  const transactionDurationMs = transactionsEnabled
    ? options.transactionDurationMs ?? 3_000
    : undefined;
  const configuredIdempotence = parsePerfBoolean(
    settings.properties.get('enable.idempotence'),
    'enable.idempotence',
    acks === -1,
  );
  const idempotent = transactionsEnabled || configuredIdempotence;
  if (transactionsEnabled && acks !== -1) {
    throw new KafkaProtocolError('Transactional production requires --acks all');
  }
  if (idempotent && acks !== -1) {
    throw new KafkaProtocolError('--acks 0 or 1 requires enable.idempotence=false');
  }
  const transactionTimeoutMs = settings.options.transactionTimeoutMs ?? 60_000;
  if (transactionDurationMs !== undefined && transactionDurationMs >= transactionTimeoutMs) {
    throw new KafkaProtocolError('--transaction-duration-ms must be less than transaction.timeout.ms');
  }
  return { transactionalId, transactionDurationMs, idempotent };
}

interface VerifiableProducerStats {
  sent: number;
  acked: number;
}

interface VerifiableTransactionState {
  open: boolean;
  failed: boolean;
  startedAt: number;
}

interface VerifiableProducerRuntime {
  readonly client: KafkaClient;
  readonly options: ProducerOptions;
  readonly acks: 0 | 1 | -1;
  readonly transactionalId: string | undefined;
  readonly transactionDurationMs: number | undefined;
  readonly startTime: number;
  readonly pending: Set<Promise<void>>;
  readonly stats: VerifiableProducerStats;
  readonly transaction: VerifiableTransactionState;
}

async function finishVerifiableTransaction(runtime: VerifiableProducerRuntime): Promise<void> {
  if (!runtime.transaction.open) {
    return;
  }
  if (runtime.transaction.failed) {
    await runtime.client.abortTransaction();
  } else {
    await runtime.client.commitTransaction();
  }
  runtime.transaction.open = false;
  runtime.transaction.failed = false;
}

async function sendVerifiableRecord(
  runtime: VerifiableProducerRuntime,
  key: string | null,
  value: string,
  timestamp: number | undefined,
): Promise<void> {
  if (runtime.transactionalId !== undefined && !runtime.transaction.open) {
    runtime.client.beginTransaction();
    runtime.transaction.open = true;
    runtime.transaction.failed = false;
    runtime.transaction.startedAt = Date.now();
  }
  const message = { key, value, ...(timestamp === undefined ? {} : { timestamp }) };
  runtime.stats.sent += 1;
  const operation = runtime.client.send({
    topic: runtime.options.topic,
    acks: runtime.acks,
    messages: [message],
  }).then((records) => {
    const metadata = records[0];
    if (!metadata) {
      if (runtime.transactionalId !== undefined) {
        runtime.transaction.failed = true;
      }
      emitVerifiableEvent('producer_send_error', {
        key,
        value,
        topic: runtime.options.topic,
        exception: 'class Error',
        message: 'Kafka producer returned no record metadata',
      });
      return;
    }
    runtime.stats.acked += 1;
    emitVerifiableEvent('producer_send_success', {
      key,
      value,
      topic: metadata.topic,
      partition: metadata.partition,
      offset: metadata.baseOffset ?? -1n,
    });
  }).catch((cause: unknown) => {
    if (runtime.transactionalId !== undefined) {
      runtime.transaction.failed = true;
    }
    emitVerifiableEvent('producer_send_error', {
      key,
      value,
      topic: runtime.options.topic,
      ...verifiableErrorFields(cause),
    });
  });
  if (runtime.transactionalId === undefined) {
    runtime.pending.add(operation);
    void operation.then(() => runtime.pending.delete(operation));
    return;
  }
  await operation;
  if (runtime.transaction.failed ||
    Date.now() - runtime.transaction.startedAt >= runtime.transactionDurationMs!) {
    await finishVerifiableTransaction(runtime);
  }
}

async function run(options: ProducerOptions): Promise<void> {
  const settings = await loadPerfClientSettings({
    bootstrapServer: options.bootstrapServer,
    commandConfig: options.commandConfig,
    legacyConfig: options.producerConfig,
    commandProperties: [],
    defaultClientId: 'verifiable-producer',
  });
  const acks = resolveAcks(options.acks ?? settings.properties.get('acks'));
  const transactionSettings = resolveTransactionSettings(options, settings, acks);
  const { transactionalId, transactionDurationMs, idempotent } = transactionSettings;

  const client = new KafkaClient({
    ...settings.options,
    idempotent,
    ...(transactionalId === undefined ? {} : { transactionalId }),
  });
  let startTime = 0;
  let nextCreateTime = options.messageCreateTime === -1 ? undefined : options.messageCreateTime;
  let keyCounter = 0;
  const stats: VerifiableProducerStats = { sent: 0, acked: 0 };
  let stopping = false;
  const transaction: VerifiableTransactionState = { open: false, failed: false, startedAt: 0 };
  let runtime: VerifiableProducerRuntime | undefined;
  const stop = () => {
    stopping = true;
  };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);

  if (options.producerConfig !== undefined) {
    process.stderr.write('Option --producer.config is deprecated; use --command-config instead.\n');
  }
  try {
    if (transactionalId !== undefined) {
      await client.connect();
      await client.initTransactions();
    }
    startTime = Date.now();
    runtime = {
      client,
      options,
      acks,
      transactionalId,
      transactionDurationMs,
      startTime,
      pending: new Set(),
      stats,
      transaction,
    };
    emitVerifiableEvent('startup_complete');
    for (let index = 0; !stopping && (options.maxMessages < 0 || index < options.maxMessages); index += 1) {
      while (transactionalId === undefined && runtime.pending.size >= 2_048) {
        await Promise.race(runtime.pending);
      }
      const key = options.repeatingKeys === undefined ? null : String(keyCounter);
      if (options.repeatingKeys !== undefined) {
        keyCounter = (keyCounter + 1) % options.repeatingKeys;
      }
      const value = recordValue(index, options.valuePrefix);
      if (nextCreateTime !== undefined) {
        nextCreateTime += Date.now() - startTime;
      }
      await sendVerifiableRecord(runtime, key, value, nextCreateTime);
      await throttle(index, startTime, options.throughput);
    }
    await Promise.all(runtime.pending);
    await finishVerifiableTransaction(runtime);
  } finally {
    process.removeListener('SIGINT', stop);
    process.removeListener('SIGTERM', stop);
    if (transaction.open) {
      await client.abortTransaction().catch(() => undefined);
    }
    await client.disconnectAsync();
  }
  emitVerifiableEvent('shutdown_complete');
  const elapsedMs = Date.now() - startTime;
  emitVerifiableEvent('tool_data', {
    sent: stats.sent,
    acked: stats.acked,
    target_throughput: options.throughput,
    avg_throughput: elapsedMs === 0 ? 0 : 1_000 * stats.acked / elapsedMs,
  });
}

try {
  const options = parseOptions(process.argv.slice(2));
  if (options) {
    void run(options).catch((cause: unknown) => {
      process.stderr.write(`kafka-verifiable-producer: ${cause instanceof Error ? cause.message : String(cause)}\n`);
      process.exitCode = 1;
    });
  }
} catch (cause) {
  process.stderr.write(`kafka-verifiable-producer: ${cause instanceof Error ? cause.message : String(cause)}\n`);
  process.stderr.write(usage());
  process.exitCode = 1;
}
