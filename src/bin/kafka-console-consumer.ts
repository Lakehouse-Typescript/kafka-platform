#!/usr/bin/env node
import { randomInt } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { parseArgs } from './cli-arguments.js';
import { KafkaProtocolError } from '../errors.js';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import type { KafkaConsumerOptions, KafkaConsumerRecord } from '../client/kafka-consumer.js';
import type { KafkaClientOptions } from '../client/kafka-client-shared.js';
import { validateKafkaAutoOffsetReset } from '../client/kafka-consumer-shared.js';
import type { KafkaAutoOffsetReset, KafkaConsumerOffsetCommit } from '../client/kafka-consumer-shared.js';
import { kafkaCommandConnectionOptions, loadKafkaCommandProperties } from './command-config.js';
import { commandProperties, formatterKind, formatRecord, parseFormatterOptions, propertyBoolean } from './console-formatter.js';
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

function parseInt64(value: string, option: string): bigint {
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError(option + ' must be a non-negative integer');
  }
  const parsed = BigInt(value);
  if (parsed > 0x7fff_ffff_ffff_ffffn) {
    throw new KafkaProtocolError(option + ' must not exceed 9223372036854775807');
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

function normalizeTopicNames(names: readonly string[]): string[] {
  return [...new Set(names)].sort();
}

function sameNames(left: readonly string[], right: readonly string[]): boolean {
  return left.length === right.length && left.every((value, index) => value === right[index]);
}

async function updateIncludedTopics(
  client: KafkaClient,
  consumer: ReturnType<KafkaClient['consumer']>,
  pattern: RegExp,
  current: readonly string[],
): Promise<string[]> {
  const metadata = await client.fetchMetadata();
  const matched = normalizeTopicNames(metadata.topics.flatMap(({ name }) => {
    if (name === null) {
      return [];
    }
    pattern.lastIndex = 0;
    return pattern.test(name) ? [name] : [];
  }));
  if (!sameNames(current, matched)) {
    await consumer.subscribe(matched);
  }
  return matched;
}

type ConsumerStartOffset = 'earliest' | 'latest' | bigint;

interface ConsumerRuntimeSettings {
  readonly clientOptions: KafkaClientOptions;
  readonly consumerOptions: KafkaConsumerOptions;
  readonly topic: string | undefined;
  readonly includePattern: RegExp | undefined;
  readonly partition: number | undefined;
  readonly startOffset: ConsumerStartOffset;
  readonly maxMessages: number | undefined;
  readonly timeoutMs: number | undefined;
  readonly explicitGroupId: string | undefined;
  readonly autoCommitEnabled: boolean;
  readonly formatterKind: FormatterKind;
  readonly formatterOptions: FormatterOptions;
  readonly skipMessageOnError: boolean;
  readonly includeRefreshIntervalMs: number;
}

function getConsoleConsumerArgs() {
  const parsed = parseArgs({
    allowPositionals: false,
    options: {
      'bootstrap-server': { type: 'string' },
      'command-config': { type: 'string' },
      'consumer.config': { type: 'string' },
      'command-property': { type: 'string', multiple: true },
      'consumer-property': { type: 'string', multiple: true },
      topic: { type: 'string' },
      include: { type: 'string' },
      group: { type: 'string' },
      partition: { type: 'string' },
      offset: { type: 'string' },
      'from-beginning': { type: 'boolean', default: false },
      'max-messages': { type: 'string' },
      'timeout-ms': { type: 'string' },
      'skip-message-on-error': { type: 'boolean', default: false },
      formatter: { type: 'string' },
      'formatter-config': { type: 'string' },
      'formatter-property': { type: 'string', multiple: true },
      property: { type: 'string', multiple: true },
      'key-deserializer': { type: 'string' },
      'value-deserializer': { type: 'string' },
      'isolation-level': { type: 'string' },
      help: { type: 'boolean', short: 'h', default: false },
    },
  });
  return parsed;
}

type ConsoleConsumerValues = ReturnType<typeof getConsoleConsumerArgs>['values'];

function parseConsoleConsumerArgs() {
  const parsed = getConsoleConsumerArgs();
  if (parsed.values.help) {
    process.stdout.write([
      'Usage: kafka-console-consumer --bootstrap-server HOST:PORT (--topic TOPIC | --include REGEX) [options]',
      '',
      'Example:',
      '  kafka-console-consumer --bootstrap-server localhost:9092 --topic orders --from-beginning --max-messages 10',
      '',
      'Common options:',
      '  --group ID                Join a consumer group',
      '  --from-beginning          Start at the earliest available offset when no offset is stored',
      '  --max-messages N          Stop after N messages',
      '  --timeout-ms MS           Stop after MS without a message',
      '  --command-config FILE     Read client properties from FILE',
      '  -h, --help                Show this help',
      '  --version                 Print the installed version',
      '',
    ].join('\n'));
    return undefined;
  }
  validateConsoleConsumerArgs(parsed.values);
  return parsed;
}

function validateConsoleConsumerArgs(values: ConsoleConsumerValues): void {
  if (!values['bootstrap-server']) {
    throw new KafkaProtocolError('--bootstrap-server is required');
  }
  validateConsumerAliases(values);
  validateTopicSelection(values);
  validateConsumerPartition(values);
}

function validateConsumerAliases(values: ConsoleConsumerValues): void {
  if (values['command-config'] && values['consumer.config']) {
    throw new KafkaProtocolError('Choose either --command-config or --consumer.config');
  }
  if ((values['command-property']?.length ?? 0) > 0 && (values['consumer-property']?.length ?? 0) > 0) {
    throw new KafkaProtocolError('Choose either --command-property or --consumer-property');
  }
  if ((values['formatter-property']?.length ?? 0) > 0 && (values.property?.length ?? 0) > 0) {
    throw new KafkaProtocolError('Choose either --formatter-property or --property');
  }
}

function validateTopicSelection(values: ConsoleConsumerValues): void {
  if (Boolean(values.topic) === Boolean(values.include)) {
    throw new KafkaProtocolError('Choose exactly one of --topic or --include');
  }
  if (values.topic !== undefined && values.topic.trim().length === 0) {
    throw new KafkaProtocolError('--topic must not be blank');
  }
  parseIncludePattern(values.include);
}

function validateConsumerPartition(values: ConsoleConsumerValues): void {
  if (values.partition !== undefined && (values.topic === undefined || values.include !== undefined)) {
    throw new KafkaProtocolError('--partition requires --topic and cannot be used with --include');
  }
  if (values.offset !== undefined && values.partition === undefined) {
    throw new KafkaProtocolError('--offset requires --partition');
  }
  if (values['from-beginning'] && values.offset !== undefined) {
    throw new KafkaProtocolError('Choose either --from-beginning or --offset');
  }
}

function parseIncludePattern(value: string | undefined): RegExp | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (value.length === 0) {
    throw new KafkaProtocolError('--include must contain a regular expression');
  }
  try {
    return new RegExp('^(?:' + value + ')$', 'u');
  } catch (cause) {
    throw new KafkaProtocolError('--include must be a valid JavaScript-compatible regular expression', { cause });
  }
}

function resolveGroupId(values: ConsoleConsumerValues, properties: ReadonlyMap<string, string>): string | undefined {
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
    throw new KafkaProtocolError('--group and group.id must use the same consumer group ID');
  }
  return groupIds.values().next().value as string | undefined;
}

function parseStartOffset(values: ConsoleConsumerValues): ConsumerStartOffset {
  if (values.offset === undefined) {
    return values['from-beginning'] ? 'earliest' : 'latest';
  }
  const normalized = values.offset.toLowerCase();
  if (normalized === 'earliest' || normalized === 'latest') {
    return normalized;
  }
  return parseInt64(values.offset, '--offset');
}

function parseConsumerFormatterProperties(
  values: ConsoleConsumerValues,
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

function configuredOffsetReset(values: ConsoleConsumerValues, properties: ReadonlyMap<string, string>): KafkaAutoOffsetReset {
  const configured = properties.get('auto.offset.reset') ?? (values['from-beginning'] ? 'earliest' : 'latest');
  const offsetReset = validateKafkaAutoOffsetReset(configured);
  if (values['from-beginning'] && offsetReset !== 'earliest') {
    throw new KafkaProtocolError('--from-beginning conflicts with auto.offset.reset=' + offsetReset);
  }
  return offsetReset;
}

function configuredIsolationLevel(values: ConsoleConsumerValues, properties: ReadonlyMap<string, string>): 'read_committed' | 'read_uncommitted' {
  const isolationLevel = values['isolation-level'] ?? properties.get('isolation.level') ?? 'read_uncommitted';
  if (isolationLevel !== 'read_uncommitted' && isolationLevel !== 'read_committed') {
    throw new KafkaProtocolError('--isolation-level must be read_uncommitted or read_committed');
  }
  return isolationLevel;
}

function configuredGroupProtocol(properties: ReadonlyMap<string, string>): 'classic' | 'consumer' {
  const groupProtocol = properties.get('group.protocol') ?? 'classic';
  if (groupProtocol !== 'classic' && groupProtocol !== 'consumer') {
    throw new KafkaProtocolError('Kafka property group.protocol must be classic or consumer');
  }
  return groupProtocol;
}

function createConsumerOptions(
  properties: ReadonlyMap<string, string>,
  explicitGroupId: string | undefined,
  partition: number | undefined,
  maxMessages: number | undefined,
  timeoutMs: number | undefined,
  autoOffsetReset: KafkaAutoOffsetReset,
  isolationLevel: 'read_committed' | 'read_uncommitted',
  autoCommitEnabled: boolean,
): KafkaConsumerOptions {
  const groupProtocol = configuredGroupProtocol(properties);
  if (groupProtocol === 'consumer' &&
    (properties.has('session.timeout.ms') || properties.has('heartbeat.interval.ms'))) {
    throw new KafkaProtocolError(
      'session.timeout.ms and heartbeat.interval.ms are broker-controlled with group.protocol=consumer',
    );
  }
  const configuredFetchWait = parseInteger(properties.get('fetch.max.wait.ms'), 'fetch.max.wait.ms', 500);
  const fetchMaxWaitMs = timeoutMs === undefined ? configuredFetchWait : Math.min(configuredFetchWait, timeoutMs);
  const autoCommitIntervalMs = autoCommitEnabled
    ? parseInteger(properties.get('auto.commit.interval.ms'), 'auto.commit.interval.ms', 5_000, 0)
    : undefined;
  const maxPollRecords = parseInteger(properties.get('max.poll.records'), 'max.poll.records', 500, 1);
  const hasConsumerGroup = partition === undefined;
  const useAutoCommit = hasConsumerGroup && autoCommitEnabled && maxMessages === undefined;
  const maxPollIntervalMs = parseInteger(properties.get('max.poll.interval.ms'), 'max.poll.interval.ms', 300_000, 1);
  const rackId = properties.get('client.rack');
  const rebalanceTimeoutMs = properties.has('rebalance.timeout.ms')
    ? parseInteger(properties.get('rebalance.timeout.ms'), 'rebalance.timeout.ms', 300_000, 1)
    : maxPollIntervalMs;
  return {
    ...(hasConsumerGroup ? {
      groupId: explicitGroupId ?? 'console-consumer-' + randomInt(100_000),
      groupProtocol,
    } : {}),
    ...(hasConsumerGroup && properties.get('group.instance.id') !== undefined
      ? { groupInstanceId: properties.get('group.instance.id')! }
      : {}),
    ...(rackId === undefined ? {} : { rackId }),
    ...(hasConsumerGroup ? { maxPollIntervalMs } : {}),
    ...(groupProtocol === 'classic' ? {
      sessionTimeoutMs: parseInteger(properties.get('session.timeout.ms'), 'session.timeout.ms', 45_000, 1),
      heartbeatIntervalMs: parseInteger(properties.get('heartbeat.interval.ms'), 'heartbeat.interval.ms', 3_000, 1),
    } : {}),
    rebalanceTimeoutMs,
    maxPollRecords,
    fetchMaxWaitMs,
    fetchMinBytes: parseInteger(properties.get('fetch.min.bytes'), 'fetch.min.bytes', 1),
    fetchMaxBytes: parseInteger(properties.get('fetch.max.bytes'), 'fetch.max.bytes', 50 * 1024 * 1024, 1),
    partitionFetchMaxBytes: parseInteger(properties.get('max.partition.fetch.bytes'), 'max.partition.fetch.bytes', 1024 * 1024, 1),
    autoOffsetReset,
    isolationLevel,
    enableAutoCommit: useAutoCommit,
    ...(useAutoCommit && autoCommitIntervalMs !== undefined ? { autoCommitIntervalMs } : {}),
  };
}

async function createConsumerRuntimeSettings(values: ConsoleConsumerValues): Promise<ConsumerRuntimeSettings> {
  const commandConfig = values['command-config'] ?? values['consumer.config'];
  const commandPropertyArgs = values['command-property'] ?? values['consumer-property'] ?? [];
  const properties = await loadKafkaCommandProperties(commandConfig, commandPropertyArgs);
  const connectionOptions = await kafkaCommandConnectionOptions(properties);
  const explicitGroupId = resolveGroupId(values, properties);
  const partition = values.partition === undefined
    ? undefined
    : parseInteger(values.partition, '--partition', 0);
  if (partition !== undefined && explicitGroupId !== undefined) {
    throw new KafkaProtocolError('--group and --partition cannot be used together');
  }
  const startOffset = parseStartOffset(values);
  const maxMessages = values['max-messages'] === undefined
    ? undefined
    : parseInteger(values['max-messages'], '--max-messages', 0);
  const timeoutMs = values['timeout-ms'] === undefined
    ? undefined
    : parseInteger(values['timeout-ms'], '--timeout-ms', 0);
  const formatterProperties = await loadKafkaCommandProperties(values['formatter-config']);
  const formatterOptions = parseFormatterOptions(parseConsumerFormatterProperties(values, formatterProperties));
  const selectedFormatterKind = formatterKind(values.formatter);
  const autoOffsetReset = configuredOffsetReset(values, properties);
  const isolationLevel = configuredIsolationLevel(values, properties);
  const autoCommitEnabled = propertyBoolean(properties, 'enable.auto.commit', true);
  const metadataRefreshIntervalMs = parseInteger(properties.get('metadata.max.age.ms'), 'metadata.max.age.ms', 300_000);
  const clientOptions: KafkaClientOptions = {
    brokers: parseBootstrapServers(values['bootstrap-server']!),
    clientId: properties.get('client.id') ?? 'console-consumer',
    requestTimeoutMs: parseInteger(properties.get('request.timeout.ms'), 'request.timeout.ms', 30_000, 1),
    metadataRefreshIntervalMs,
    ...connectionOptions,
  };
  return {
    clientOptions,
    consumerOptions: createConsumerOptions(properties, explicitGroupId, partition, maxMessages,
      timeoutMs, autoOffsetReset, isolationLevel, autoCommitEnabled),
    topic: values.topic,
    includePattern: parseIncludePattern(values.include),
    partition,
    startOffset,
    maxMessages,
    timeoutMs,
    explicitGroupId,
    autoCommitEnabled,
    formatterKind: selectedFormatterKind,
    formatterOptions,
    skipMessageOnError: values['skip-message-on-error'],
    includeRefreshIntervalMs: Math.min(30_000, Math.max(1_000, metadataRefreshIntervalMs)),
  };
}

async function configureConsumer(
  consumer: ReturnType<KafkaClient['consumer']>,
  settings: ConsumerRuntimeSettings,
): Promise<void> {
  if (settings.partition !== undefined && settings.topic !== undefined) {
    const assigned = { topic: settings.topic, partition: settings.partition };
    await consumer.assign([assigned]);
    if (settings.startOffset === 'earliest') {
      await consumer.seekToBeginning([assigned]);
    } else if (settings.startOffset === 'latest') {
      await consumer.seekToEnd([assigned]);
    } else {
      await consumer.seek(assigned, settings.startOffset);
    }
    return;
  }
  if (settings.topic !== undefined) {
    await consumer.subscribe([settings.topic]);
  }
}

interface ConsumeState {
  readonly offsets: Map<string, KafkaConsumerOffsetCommit>;
  consumed: number;
  lastRecordAt: number;
}

function createConsumeState(): ConsumeState {
  return { offsets: new Map(), consumed: 0, lastRecordAt: Date.now() };
}

function printRecord(record: KafkaConsumerRecord, settings: ConsumerRuntimeSettings): void {
  if (settings.formatterKind === 'noop') {
    return;
  }
  process.stdout.write(formatRecord(record, settings.formatterOptions));
  if (settings.formatterKind === 'logging') {
    const timestamp = record.timestamp < 0n ? '' : 'CreateTime:' + record.timestamp + ', ';
    const key = record.key === null ? 'null' : Buffer.from(record.key).toString('utf8');
    const value = record.value === null ? 'null' : Buffer.from(record.value).toString('utf8');
    process.stderr.write(timestamp + 'key:' + key + ', value:' + value + '\n');
  }
}

function recordCommitOffset(record: KafkaConsumerRecord, state: ConsumeState): void {
  state.offsets.set(record.topic + '\u0000' + record.partition, {
    topic: record.topic,
    partition: record.partition,
    offset: record.offset + 1n,
    leaderEpoch: record.leaderEpoch,
  });
}

async function processRecords(
  records: readonly KafkaConsumerRecord[],
  settings: ConsumerRuntimeSettings,
  state: ConsumeState,
): Promise<void> {
  if (records.length > 0) {
    state.lastRecordAt = Date.now();
  }
  const remaining = settings.maxMessages === undefined ? records.length : settings.maxMessages - state.consumed;
  for (const record of records.slice(0, remaining)) {
    state.consumed += 1;
    recordCommitOffset(record, state);
    try {
      printRecord(record, settings);
    } catch (cause) {
      if (!settings.skipMessageOnError) {
        throw cause;
      }
      process.stderr.write('Skipping Kafka record ' + record.topic + '-' + record.partition +
        '@' + record.offset + ': ' + errorMessage(cause) + '\n');
    }
  }
}

function consumerLimitReached(settings: ConsumerRuntimeSettings, state: ConsumeState): boolean {
  return (settings.maxMessages !== undefined && state.consumed >= settings.maxMessages) ||
    (settings.timeoutMs !== undefined && Date.now() - state.lastRecordAt >= settings.timeoutMs);
}

async function pauseForIncludedTopics(
  settings: ConsumerRuntimeSettings,
  includedTopics: readonly string[],
  state: ConsumeState,
): Promise<void> {
  if (settings.includePattern === undefined || includedTopics.length > 0) {
    return;
  }
  const remainingMs = settings.timeoutMs === undefined
    ? 1_000
    : Math.max(1, settings.timeoutMs - (Date.now() - state.lastRecordAt));
  await sleep(Math.min(1_000, remainingMs));
}

async function commitLimitedRead(
  consumer: ReturnType<KafkaClient['consumer']>,
  settings: ConsumerRuntimeSettings,
  state: ConsumeState,
): Promise<void> {
  if (settings.explicitGroupId !== undefined && settings.autoCommitEnabled && settings.maxMessages !== undefined &&
    state.offsets.size > 0) {
    await consumer.commit([...state.offsets.values()]);
  }
}

async function consumeRecords(
  client: KafkaClient,
  consumer: ReturnType<KafkaClient['consumer']>,
  settings: ConsumerRuntimeSettings,
): Promise<void> {
  await configureConsumer(consumer, settings);
  const state = createConsumeState();
  let includedTopics: string[] = [];
  let lastIncludeRefreshAt = 0;
  while (!consumerLimitReached(settings, state)) {
    if (settings.includePattern !== undefined && Date.now() - lastIncludeRefreshAt >= settings.includeRefreshIntervalMs) {
      includedTopics = await updateIncludedTopics(client, consumer, settings.includePattern, includedTopics);
      lastIncludeRefreshAt = Date.now();
    }
    await pauseForIncludedTopics(settings, includedTopics, state);
    if (settings.includePattern !== undefined && includedTopics.length === 0) {
      continue;
    }
    const records = await consumer.poll();
    await processRecords(records, settings, state);
  }
  await commitLimitedRead(consumer, settings, state);
}

async function main(): Promise<void> {
  const parsed = parseConsoleConsumerArgs();
  if (!parsed) {
    return;
  }
  const settings = await createConsumerRuntimeSettings(parsed.values);
  const client = new KafkaClient(settings.clientOptions);
  const consumer = client.consumer(settings.consumerOptions);
  try {
    await consumeRecords(client, consumer, settings);
  } finally {
    try {
      await consumer.close();
    } finally {
      await client.disconnectAsync();
    }
  }
}

void main().catch((cause: unknown) => {
  process.stderr.write('Kafka console consumer failed: ' + errorMessage(cause) + '\n');
  process.exitCode = 1;
});
