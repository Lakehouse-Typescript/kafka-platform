#!/usr/bin/env node
import { once } from 'node:events';
import { parseArgs } from './cli-arguments.js';
import { KafkaProtocolError } from '../errors.js';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import type { KafkaClientOptions } from '../client/kafka-client-shared.js';
import type {
  KafkaShareAcknowledgement,
  KafkaShareConsumer,
  KafkaShareConsumerOptions,
  KafkaShareConsumerRecord,
} from '../client/kafka-share-consumer.js';
import { kafkaCommandConnectionOptions, loadKafkaCommandProperties } from './command-config.js';
import { commandProperties, formatterKind, formatRecord, parseFormatterOptions } from './console-formatter.js';
import type { FormatterKind, FormatterOptions } from './console-formatter.js';

function errorMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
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

function getConsoleShareConsumerArgs() {
  return parseArgs({
    allowPositionals: false,
    options: {
      'bootstrap-server': { type: 'string' },
      'command-config': { type: 'string' },
      'consumer-config': { type: 'string' },
      'command-property': { type: 'string', multiple: true },
      'consumer-property': { type: 'string', multiple: true },
      topic: { type: 'string' },
      group: { type: 'string' },
      'max-messages': { type: 'string' },
      'timeout-ms': { type: 'string' },
      reject: { type: 'boolean', default: false },
      release: { type: 'boolean', default: false },
      'reject-message-on-error': { type: 'boolean', default: false },
      formatter: { type: 'string' },
      'formatter-config': { type: 'string' },
      'formatter-property': { type: 'string', multiple: true },
      property: { type: 'string', multiple: true },
      'key-deserializer': { type: 'string' },
      'value-deserializer': { type: 'string' },
      help: { type: 'boolean', short: 'h', default: false },
    },
  });
}

type ConsoleShareConsumerValues = ReturnType<typeof getConsoleShareConsumerArgs>['values'];

interface ConsoleShareConsumerSettings {
  readonly clientOptions: KafkaClientOptions;
  readonly consumerOptions: KafkaShareConsumerOptions;
  readonly topic: string;
  readonly maxMessages: number | undefined;
  readonly timeoutMs: number | undefined;
  readonly acknowledgement: KafkaShareAcknowledgement;
  readonly rejectMessageOnError: boolean;
  readonly formatterKind: FormatterKind;
  readonly formatterOptions: FormatterOptions;
}

function validateAliases(values: ConsoleShareConsumerValues): void {
  if (values['command-config'] && values['consumer-config']) {
    throw new KafkaProtocolError('Choose either --command-config or --consumer-config');
  }
  if ((values['command-property']?.length ?? 0) > 0 && (values['consumer-property']?.length ?? 0) > 0) {
    throw new KafkaProtocolError('Choose either --command-property or --consumer-property');
  }
  if ((values['formatter-property']?.length ?? 0) > 0 && (values.property?.length ?? 0) > 0) {
    throw new KafkaProtocolError('Choose either --formatter-property or --property');
  }
  if (values.reject && values.release) {
    throw new KafkaProtocolError('Choose either --reject or --release');
  }
}

function validateArguments(values: ConsoleShareConsumerValues): void {
  if (!values['bootstrap-server']) {
    throw new KafkaProtocolError('--bootstrap-server is required');
  }
  if (!values.topic || values.topic.trim().length === 0) {
    throw new KafkaProtocolError('--topic is required and must not be blank');
  }
  validateAliases(values);
}

function resolveGroupId(values: ConsoleShareConsumerValues, properties: ReadonlyMap<string, string>): string {
  const groupIds = new Set<string>();
  if (values.group !== undefined) {
    if (values.group.length === 0) {
      throw new KafkaProtocolError('--group must not be empty');
    }
    groupIds.add(values.group);
  }
  const configuredGroupId = properties.get('group.id');
  if (configuredGroupId !== undefined) {
    if (configuredGroupId.length === 0) {
      throw new KafkaProtocolError('Kafka property group.id must not be empty');
    }
    groupIds.add(configuredGroupId);
  }
  if (groupIds.size > 1) {
    throw new KafkaProtocolError('--group and group.id must use the same share group ID');
  }
  const groupId = groupIds.values().next().value as string | undefined;
  return groupId ?? 'console-share-consumer';
}

function configuredShareAcquireMode(properties: ReadonlyMap<string, string>): 'batch_optimized' | 'record_limit' {
  const value = properties.get('share.acquire.mode') ?? 'batch_optimized';
  if (value !== 'batch_optimized' && value !== 'record_limit') {
    throw new KafkaProtocolError('Kafka property share.acquire.mode must be batch_optimized or record_limit');
  }
  return value;
}

function parseFormatterProperties(
  values: ConsoleShareConsumerValues,
  configuredProperties: ReadonlyMap<string, string>,
): Map<string, string> {
  const properties = new Map(configuredProperties);
  if (values['key-deserializer'] !== undefined) {
    properties.set('key.deserializer', values['key-deserializer']);
  }
  if (values['value-deserializer'] !== undefined) {
    properties.set('value.deserializer', values['value-deserializer']);
  }
  for (const [name, value] of commandProperties(values['formatter-property'] ?? values.property)) {
    properties.set(name, value);
  }
  return properties;
}

async function createSettings(values: ConsoleShareConsumerValues): Promise<ConsoleShareConsumerSettings> {
  const commandConfig = values['command-config'] ?? values['consumer-config'];
  const commandPropertiesArgs = values['command-property'] ?? values['consumer-property'] ?? [];
  const properties = await loadKafkaCommandProperties(commandConfig, commandPropertiesArgs);
  const connectionOptions = await kafkaCommandConnectionOptions(properties);
  const maxMessages = values['max-messages'] === undefined
    ? undefined
    : parseInteger(values['max-messages'], '--max-messages', 0);
  const timeoutMs = values['timeout-ms'] === undefined
    ? undefined
    : parseInteger(values['timeout-ms'], '--timeout-ms', 0);
  const maxRecords = parseInteger(properties.get('max.poll.records'), 'max.poll.records', 500, 1);
  const consumerOptions: KafkaShareConsumerOptions = {
    groupId: resolveGroupId(values, properties),
    acknowledgementMode: 'explicit',
    shareAcquireMode: configuredShareAcquireMode(properties),
    maxWaitMs: parseInteger(properties.get('fetch.max.wait.ms'), 'fetch.max.wait.ms', 500),
    minBytes: parseInteger(properties.get('fetch.min.bytes'), 'fetch.min.bytes', 1),
    maxBytes: parseInteger(properties.get('fetch.max.bytes'), 'fetch.max.bytes', 50 * 1024 * 1024, 1),
    maxRecords,
    batchSize: parseInteger(properties.get('share.acquire.batch.size'), 'share.acquire.batch.size', maxRecords),
    maxPollIntervalMs: parseInteger(properties.get('max.poll.interval.ms'), 'max.poll.interval.ms', 300_000, 1),
  };
  const formatterConfig = await loadKafkaCommandProperties(values['formatter-config']);
  const formatterOptions = parseFormatterOptions(parseFormatterProperties(values, formatterConfig));
  const requestTimeoutMs = parseInteger(properties.get('request.timeout.ms'), 'request.timeout.ms', 30_000, 1);
  const metadataRefreshIntervalMs = parseInteger(properties.get('metadata.max.age.ms'), 'metadata.max.age.ms', 300_000);
  return {
    clientOptions: {
      brokers: parseBootstrapServers(values['bootstrap-server']!),
      clientId: properties.get('client.id') ?? 'console-share-consumer',
      requestTimeoutMs,
      metadataRefreshIntervalMs,
      ...connectionOptions,
    },
    consumerOptions,
    topic: values.topic!,
    maxMessages,
    timeoutMs,
    acknowledgement: resolveAcknowledgement(values),
    rejectMessageOnError: values['reject-message-on-error'],
    formatterKind: formatterKind(values.formatter),
    formatterOptions,
  };
}

function resolveAcknowledgement(values: ConsoleShareConsumerValues): KafkaShareAcknowledgement {
  if (values.reject) {
    return 'reject';
  }
  if (values.release) {
    return 'release';
  }
  return 'accept';
}

async function writeRecord(
  record: Parameters<typeof formatRecord>[0],
  formatter: FormatterKind,
  options: FormatterOptions,
): Promise<void> {
  if (formatter === 'noop') {
    return;
  }
  if (!process.stdout.write(formatRecord(record, options))) {
    await once(process.stdout, 'drain');
  }
  if (formatter === 'logging') {
    const timestamp = record.timestamp < 0n ? '' : 'CreateTime:' + record.timestamp + ', ';
    const key = record.key === null ? 'null' : Buffer.from(record.key).toString('utf8');
    const value = record.value === null ? 'null' : Buffer.from(record.value).toString('utf8');
    process.stderr.write(timestamp + 'key:' + key + ', value:' + value + '\n');
  }
}

interface ConsumeState {
  processed: number;
  lastRecordAt: number;
}

function timeoutReached(settings: ConsoleShareConsumerSettings, state: ConsumeState): boolean {
  return settings.timeoutMs !== undefined && Date.now() - state.lastRecordAt >= settings.timeoutMs;
}

async function processRecords(
  records: readonly KafkaShareConsumerRecord[],
  consumer: KafkaShareConsumer,
  settings: ConsoleShareConsumerSettings,
  state: ConsumeState,
): Promise<void> {
  if (records.length > 0) {
    state.lastRecordAt = Date.now();
  }
  const remaining = settings.maxMessages === undefined ? records.length : settings.maxMessages - state.processed;
  for (const record of records.slice(0, remaining)) {
    state.processed += 1;
    try {
      await writeRecord(record, settings.formatterKind, settings.formatterOptions);
      consumer.acknowledge(record, settings.acknowledgement);
    } catch (cause) {
      if (!settings.rejectMessageOnError) {
        throw cause;
      }
      process.stderr.write('Rejecting Kafka share record ' + record.topic + '-' + record.partition +
        '@' + record.offset + ': ' + errorMessage(cause) + '\n');
      consumer.acknowledge(record, 'reject');
    }
  }
  if (records.length > 0 && remaining > 0) {
    await consumer.commitSync();
  }
}

async function consumeRecords(consumer: KafkaShareConsumer, settings: ConsoleShareConsumerSettings): Promise<void> {
  await consumer.subscribe([settings.topic]);
  const state: ConsumeState = { processed: 0, lastRecordAt: Date.now() };
  try {
    while ((settings.maxMessages === undefined || state.processed < settings.maxMessages) && !timeoutReached(settings, state)) {
      const configuredMaxWaitMs = settings.consumerOptions.maxWaitMs ?? 500;
      const maxWaitMs = settings.timeoutMs === undefined
        ? configuredMaxWaitMs
        : Math.min(configuredMaxWaitMs, Math.max(0, settings.timeoutMs - (Date.now() - state.lastRecordAt)));
      const records = await consumer.poll({ maxWaitMs });
      await processRecords(records, consumer, settings, state);
    }
  } finally {
    process.stderr.write('Processed a total of ' + state.processed + ' messages\n');
  }
}

async function main(): Promise<void> {
  const parsed = getConsoleShareConsumerArgs();
  if (parsed.values.help) {
    process.stdout.write([
      'Usage: kafka-console-share-consumer --bootstrap-server HOST:PORT --topic TOPIC [options]',
      '',
      'Example:',
      '  kafka-console-share-consumer --bootstrap-server localhost:9092 --topic orders --group workers --max-messages 10',
      '',
      'Common options:',
      '  --group ID                Join a share group',
      '  --max-messages N          Stop after N messages',
      '  --timeout-ms MS           Stop after MS without a message',
      '  --reject | --release      Reject or release records instead of accepting them',
      '  --command-config FILE     Read client properties from FILE',
      '  -h, --help                Show this help',
      '  --version                 Print the installed version',
      '',
    ].join('\n'));
    return;
  }
  validateArguments(parsed.values);
  const settings = await createSettings(parsed.values);
  const client = new KafkaClient(settings.clientOptions);
  const consumer = client.shareConsumer(settings.consumerOptions);
  let closeOperation: Promise<void> | undefined;
  const closeConsumer = (): Promise<void> => {
    closeOperation ??= consumer.close();
    return closeOperation;
  };
  let interrupted = false;
  const handleInterrupt = (): void => {
    interrupted = true;
    process.exitCode = 130;
    void closeConsumer().catch(() => undefined);
  };
  process.once('SIGINT', handleInterrupt);
  try {
    try {
      await consumeRecords(consumer, settings);
    } catch (cause) {
      if (!interrupted) {
        throw cause;
      }
    }
  } finally {
    process.removeListener('SIGINT', handleInterrupt);
    try {
      await closeConsumer();
    } finally {
      await client.disconnectAsync();
    }
  }
}

void main().catch((cause: unknown) => {
  process.stderr.write('Kafka console share consumer failed: ' + errorMessage(cause) + '\n');
  process.exitCode = 1;
});
