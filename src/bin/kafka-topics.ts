#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress, type KafkaBrokerAddress } from '../client/index.js';
import type { KafkaCreateTopicsRequestTopic } from '../protocol/admin.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import type { KafkaDescribeConfigsResponse } from '../protocol/configs.js';
import { kafkaErrorNames } from '../protocol/error-codes.js';
import { KafkaProtocolError } from '../errors.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    topic: { type: 'string', multiple: true },
    list: { type: 'boolean', default: false },
    describe: { type: 'boolean', default: false },
    create: { type: 'boolean', default: false },
    alter: { type: 'boolean', default: false },
    delete: { type: 'boolean', default: false },
    partitions: { type: 'string' },
    'replication-factor': { type: 'string' },
    'replica-assignment': { type: 'string' },
    config: { type: 'string', multiple: true },
    'timeout-ms': { type: 'string' },
    'validate-only': { type: 'boolean', default: false },
    'exclude-internal': { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

type TopicCommand = 'list' | 'describe' | 'create' | 'alter' | 'delete';
const topicPageLimit = 2_000;

interface TopicPage {
  readonly errorCode: number;
  readonly name: string | null;
  readonly topicId: string;
  readonly isInternal: boolean;
  readonly partitions: readonly {
    readonly errorCode: number;
    readonly partitionIndex: number;
    readonly leaderId: number;
    readonly replicaNodes: readonly number[];
    readonly isrNodes: readonly number[];
  }[];
}

function integerOption(name: string, value: string, minimum: number, maximum: number): number {
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError(`--${name} must be an integer`);
  }
  const parsedValue = Number(value);
  if (!Number.isSafeInteger(parsedValue) || parsedValue < minimum || parsedValue > maximum) {
    throw new KafkaProtocolError(`--${name} must be between ${minimum} and ${maximum}`);
  }
  return parsedValue;
}

function selectedCommand(): TopicCommand {
  const selected = (['list', 'describe', 'create', 'alter', 'delete'] as const)
    .filter((command) => parsed.values[command]);
  if (selected.length !== 1) {
    throw new KafkaProtocolError('Choose exactly one of --list, --describe, --create, --alter, or --delete');
  }
  return selected[0]!;
}

function parseTopicNames(): string[] {
  const names = parsed.values.topic ?? [];
  if (names.some((name) => name.length === 0)) {
    throw new KafkaProtocolError('--topic cannot be empty');
  }
  if (new Set(names).size !== names.length) {
    throw new KafkaProtocolError('--topic values must be unique');
  }
  return [...names];
}

function parseConfigs(): { readonly name: string; readonly value: string }[] {
  const values = parsed.values.config ?? [];
  const seen = new Set<string>();
  return values.map((entry) => {
    const separator = entry.indexOf('=');
    if (separator < 1) {
      throw new KafkaProtocolError(`Invalid --config value '${entry}'. Expected name=value`);
    }
    const name = entry.slice(0, separator).trim();
    const value = entry.slice(separator + 1).trim();
    if (name.length === 0 || seen.has(name)) {
      throw new KafkaProtocolError(`--config contains an empty or duplicate name '${name}'`);
    }
    seen.add(name);
    return { name, value };
  });
}

function parseReplicaAssignments(value: string | undefined): KafkaCreateTopicsRequestTopic['assignments'] {
  if (value === undefined) {
    return undefined;
  }
  if (value.trim().length === 0) {
    throw new KafkaProtocolError('--replica-assignment must list one broker assignment per partition');
  }
  const assignments = value.split(',').map((partition, partitionIndex) => {
    const brokerIds = partition.split(':').map((brokerId) =>
      integerOption('replica-assignment broker ID', brokerId, 0, 0x7fff_ffff));
    if (brokerIds.length === 0 || new Set(brokerIds).size !== brokerIds.length) {
      throw new KafkaProtocolError(`--replica-assignment contains an invalid partition ${partitionIndex}`);
    }
    return { partitionIndex, brokerIds };
  });
  const replicationFactor = assignments[0]?.brokerIds.length;
  if (assignments.some(({ brokerIds }) => brokerIds.length !== replicationFactor)) {
    throw new KafkaProtocolError('--replica-assignment must use the same replication factor for every partition');
  }
  return assignments;
}

function parseBootstrapAddresses(values: readonly string[]): string[] {
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0 || addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('kafka-topics requires at least one --bootstrap-server address');
  }
  const normalized = new Map<string, KafkaBrokerAddress>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    normalized.set(`${host}:${parsedAddress.port}`, parsedAddress);
  }
  return [...normalized.keys()];
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  if (parsed.positionals.length > 0) {
    throw new KafkaProtocolError('kafka-topics does not accept positional arguments');
  }
  const command = selectedCommand();
  const topics = parseTopicNames();
  const configurations = parseConfigs();
  const assignments = parseReplicaAssignments(parsed.values['replica-assignment']);
  const timeoutMs = parsed.values['timeout-ms'] === undefined
    ? undefined
    : integerOption('timeout-ms', parsed.values['timeout-ms'], 0, 0x7fff_ffff);
  validateOptions(command, topics, configurations.length, assignments, timeoutMs);

  const brokers = parseBootstrapAddresses(parsed.values['bootstrap-server'] ?? []);
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = new KafkaClient({
    brokers,
    ...connectionOptions,
    clientId: 'kafka-topics',
    enableMetricsPush: false,
  });
  try {
    switch (command) {
      case 'list':
        await listTopics(client);
        return;
      case 'describe':
        await describeTopics(client, topics);
        return;
      case 'create':
        await createTopics(client, topics, configurations, assignments, timeoutMs);
        return;
      case 'alter':
        await alterTopics(client, topics, timeoutMs);
        return;
      case 'delete':
        await deleteTopics(client, topics, timeoutMs);
        return;
    }
  } finally {
    client.disconnect();
  }
}

function validateOptions(
  command: TopicCommand,
  topics: readonly string[],
  configCount: number,
  assignments: KafkaCreateTopicsRequestTopic['assignments'],
  timeoutMs: number | undefined,
): void {
  if (command !== 'list' && command !== 'describe' && topics.length === 0) {
    throw new KafkaProtocolError(`--${command} requires at least one --topic`);
  }
  if (command === 'list' && topics.length > 0) {
    throw new KafkaProtocolError('--list does not accept --topic');
  }
  if (command === 'create') {
    validateCreateOptions(assignments);
  } else {
    validateNonCreateOptions(command, configCount, assignments);
  }
  validateCommandFlags(command, timeoutMs);
}

function validateCreateOptions(assignments: KafkaCreateTopicsRequestTopic['assignments']): void {
  const partitions = parsed.values.partitions;
  const replicationFactor = parsed.values['replication-factor'];
  if (partitions !== undefined && assignments !== undefined) {
    throw new KafkaProtocolError('--partitions and --replica-assignment cannot be combined');
  }
  if (partitions !== undefined) {
    integerOption('partitions', partitions, 1, 0x7fff_ffff);
  }
  if (replicationFactor !== undefined) {
    integerOption('replication-factor', replicationFactor, 1, 0x7fff);
  }
  if (assignments && replicationFactor !== undefined) {
    throw new KafkaProtocolError('--replica-assignment cannot be combined with --replication-factor');
  }
}

function validateNonCreateOptions(
  command: Exclude<TopicCommand, 'create'>,
  configCount: number,
  assignments: KafkaCreateTopicsRequestTopic['assignments'],
): void {
  if (configCount > 0) {
    throw new KafkaProtocolError('--config is available with --create');
  }
  if (assignments !== undefined) {
    throw new KafkaProtocolError('--replica-assignment is available with --create');
  }
  if (parsed.values['replication-factor'] !== undefined) {
    throw new KafkaProtocolError('--replication-factor is available with --create');
  }
  if (parsed.values.partitions !== undefined) {
    if (command !== 'alter') {
      throw new KafkaProtocolError('--partitions is available with --create or --alter');
    }
    integerOption('partitions', parsed.values.partitions, 1, 0x7fff_ffff);
  } else if (command === 'alter') {
    throw new KafkaProtocolError('--alter requires --partitions');
  }
}

function validateCommandFlags(command: TopicCommand, timeoutMs: number | undefined): void {
  if (timeoutMs !== undefined && !['create', 'alter', 'delete'].includes(command)) {
    throw new KafkaProtocolError('--timeout-ms is available with --create, --alter, or --delete');
  }
  if (parsed.values['validate-only'] && !['create', 'alter'].includes(command)) {
    throw new KafkaProtocolError('--validate-only is available with --create or --alter');
  }
  if (parsed.values['exclude-internal'] && !['list', 'describe'].includes(command)) {
    throw new KafkaProtocolError('--exclude-internal is available with --list or --describe');
  }
}

async function listTopics(client: KafkaClient): Promise<void> {
  const topics = await describeAllTopics(client);
  const names = topics.flatMap(({ name, isInternal, errorCode }) => {
    if (errorCode !== 0) {
      reportBrokerError(`Unable to list topic ${name ?? '<unknown>'}`, errorCode);
      return [];
    }
    if (name === null || (parsed.values['exclude-internal'] && isInternal)) {
      return [];
    }
    return [name];
  });
  for (const name of [...new Set(names)].sort((left, right) => left.localeCompare(right))) {
    process.stdout.write(`${name}\n`);
  }
}

async function describeTopics(client: KafkaClient, requestedNames: readonly string[]): Promise<void> {
  const topics = requestedNames.length === 0
    ? await describeAllTopics(client)
    : await describeTopicPages(client, requestedNames);
  const found = new Set<string>();
  const topicsToPrint: TopicPage[] = [];
  for (const topic of topics) {
    if (topic.name !== null) {
      found.add(topic.name);
    }
    if (topic.errorCode !== 0) {
      reportBrokerError(`Unable to describe topic ${topic.name ?? '<unknown>'}`, topic.errorCode);
      continue;
    }
    if (topic.name === null || (parsed.values['exclude-internal'] && topic.isInternal)) {
      continue;
    }
    topicsToPrint.push(topic);
  }
  for (const name of requestedNames) {
    if (!found.has(name)) {
      process.stderr.write(`Topic ${name} was not returned by the broker\n`);
      process.exitCode = 1;
    }
  }
  const orderedTopics = [...topicsToPrint].sort((left, right) =>
    (left.name ?? '').localeCompare(right.name ?? ''));
  const topicConfigs = await describeTopicConfigs(client, orderedTopics.flatMap(({ name }) =>
    name === null ? [] : [name]));
  for (const topic of orderedTopics) {
    if (topic.name !== null) {
      printTopicDescription(topic, topicConfigs.get(topic.name));
    }
  }
}

async function describeAllTopics(client: KafkaClient): Promise<readonly TopicPage[]> {
  return describeTopicPages(client, []);
}

async function describeTopicPages(
  client: KafkaClient,
  topicNames: readonly string[],
): Promise<readonly TopicPage[]> {
  const pages: TopicPage[] = [];
  const cursors = new Set<string>();
  let cursor: { readonly topicName: string; readonly partitionIndex: number } | null = null;
  do {
    const response = await client.admin.topics.describeTopicPartitions({
      topics: topicNames,
      responsePartitionLimit: topicPageLimit,
      cursor,
    });
    pages.push(...response.topics);
    cursor = response.nextCursor;
    if (cursor !== null) {
      const key = `${cursor.topicName}\u0000${cursor.partitionIndex}`;
      if (cursors.has(key)) {
        throw new KafkaProtocolError('DescribeTopicPartitions returned a repeated topic cursor');
      }
      cursors.add(key);
    }
  } while (cursor !== null);
  return mergeTopicPages(pages);
}

function mergeTopicPages(pages: readonly TopicPage[]): readonly TopicPage[] {
  const merged = new Map<string, TopicPage>();
  for (const [index, page] of pages.entries()) {
    const key = page.name ?? `\u0000${index}`;
    const previous = merged.get(key);
    if (!previous) {
      merged.set(key, page);
      continue;
    }
    if (previous.topicId !== page.topicId || previous.errorCode !== page.errorCode) {
      throw new KafkaProtocolError(`DescribeTopicPartitions returned inconsistent metadata for ${page.name ?? 'an unnamed topic'}`);
    }
    const partitions = new Map(previous.partitions.map((partition) => [partition.partitionIndex, partition]));
    for (const partition of page.partitions) {
      const existing = partitions.get(partition.partitionIndex);
      if (existing && JSON.stringify(existing) !== JSON.stringify(partition)) {
        throw new KafkaProtocolError(`DescribeTopicPartitions returned conflicting metadata for ${page.name} partition ${partition.partitionIndex}`);
      }
      partitions.set(partition.partitionIndex, partition);
    }
    merged.set(key, { ...previous, partitions: [...partitions.values()] });
  }
  return [...merged.values()];
}

type TopicConfigDescription = KafkaDescribeConfigsResponse['results'][number];

async function describeTopicConfigs(
  client: KafkaClient,
  topicNames: readonly string[],
): Promise<ReadonlyMap<string, TopicConfigDescription>> {
  const batches: string[][] = [];
  for (let index = 0; index < topicNames.length; index += 100) {
    batches.push(topicNames.slice(index, index + 100));
  }
  const responses = await mapConcurrent(batches, 4, (batch) =>
    client.admin.configs.describeConfigs({
      resources: batch.map((resourceName) => ({
        resourceType: kafkaConfigResourceTypes.topic,
        resourceName,
      })),
    }));
  const configs = new Map<string, TopicConfigDescription>();
  for (const response of responses) {
    for (const result of response.results) {
      configs.set(result.resourceName, result);
    }
  }
  return configs;
}

function printTopicDescription(topic: TopicPage, config: TopicConfigDescription | undefined): void {
  const name = topic.name;
  if (name === null) {
    return;
  }
  if (!config || config.errorCode !== 0) {
    reportBrokerError(`Unable to describe configs for topic ${name}`, config?.errorCode ?? -1, config?.errorMessage);
  }
  const configText = (config?.configs ?? []).filter((entry) => entry.configSource !== 5).map((entry) =>
    `${entry.name}=${entry.isSensitive ? '[hidden]' : entry.value ?? ''}`)
    .join(',');
  const replicationFactor = topic.partitions[0]?.replicaNodes.length ?? 0;
  process.stdout.write(
    `Topic: ${name}\tTopicId: ${topic.topicId}\t` +
      `PartitionCount: ${topic.partitions.length}\tReplicationFactor: ${replicationFactor}\tConfigs: ${configText}\n`,
  );
  for (const partition of [...topic.partitions].sort((left, right) => left.partitionIndex - right.partitionIndex)) {
    if (partition.errorCode !== 0) {
      reportBrokerError(`Unable to describe ${name} partition ${partition.partitionIndex}`, partition.errorCode);
      continue;
    }
    process.stdout.write(
      `\tTopic: ${name}\tPartition: ${partition.partitionIndex}\tLeader: ${partition.leaderId < 0 ? 'none' : partition.leaderId}\t` +
        `Replicas: ${partition.replicaNodes.join(',')}\tIsr: ${partition.isrNodes.join(',')}\n`,
    );
  }
}

async function createTopics(
  client: KafkaClient,
  names: readonly string[],
  configs: readonly { readonly name: string; readonly value: string }[],
  assignments: KafkaCreateTopicsRequestTopic['assignments'],
  timeoutMs: number | undefined,
): Promise<void> {
  const numPartitions = parsed.values.partitions === undefined
    ? undefined
    : integerOption('partitions', parsed.values.partitions, 1, 0x7fff_ffff);
  const replicationFactor = parsed.values['replication-factor'] === undefined
    ? undefined
    : integerOption('replication-factor', parsed.values['replication-factor'], 1, 0x7fff);
  const response = await client.admin.topics.createTopics({
    topics: names.map((name) => ({
      name,
      ...(numPartitions === undefined ? {} : { numPartitions }),
      ...(replicationFactor === undefined ? {} : { replicationFactor }),
      ...(assignments === undefined ? {} : { assignments }),
      ...(configs.length === 0 ? {} : { configs }),
    })),
    ...(timeoutMs === undefined ? {} : { timeoutMs }),
    validateOnly: parsed.values['validate-only'],
  });
  for (const result of response.topics) {
    if (result.errorCode !== 0) {
      reportBrokerError(`Unable to create topic ${result.name}`, result.errorCode, result.errorMessage);
    } else {
      process.stdout.write(`${parsed.values['validate-only'] ? 'Validated' : 'Created'} topic ${result.name}\n`);
    }
  }
}

async function alterTopics(client: KafkaClient, names: readonly string[], timeoutMs: number | undefined): Promise<void> {
  const partitions = parsed.values.partitions;
  if (partitions === undefined) {
    throw new KafkaProtocolError('--alter requires --partitions');
  }
  const count = integerOption('partitions', partitions, 1, 0x7fff_ffff);
  const response = await client.admin.topics.createPartitions({
    topics: names.map((name) => ({ name, count })),
    ...(timeoutMs === undefined ? {} : { timeoutMs }),
    validateOnly: parsed.values['validate-only'],
  });
  for (const result of response.topics) {
    if (result.errorCode !== 0) {
      reportBrokerError(`Unable to increase partitions for ${result.name}`, result.errorCode, result.errorMessage);
    } else {
      const action = parsed.values['validate-only'] ? 'Validated' : 'Updated';
      process.stdout.write(`${action} partition count for ${result.name} to ${count}\n`);
    }
  }
}

async function deleteTopics(client: KafkaClient, names: readonly string[], timeoutMs: number | undefined): Promise<void> {
  const response = await client.admin.topics.deleteTopics({
    topics: names,
    ...(timeoutMs === undefined ? {} : { timeoutMs }),
  });
  for (const result of response.topics) {
    if (result.errorCode !== 0) {
      reportBrokerError(`Unable to delete topic ${result.name}`, result.errorCode);
    } else {
      process.stdout.write(`Deleted topic ${result.name}\n`);
    }
  }
}

function reportBrokerError(operation: string, errorCode: number, message?: string | null): void {
  const errorName = kafkaErrorNames.get(errorCode) ?? `KAFKA_ERROR_${errorCode}`;
  process.stderr.write(`${operation}: ${errorName}${message ? `: ${message}` : ''}\n`);
  process.exitCode = 1;
}

async function mapConcurrent<Input, Output>(
  values: readonly Input[],
  concurrency: number,
  operation: (value: Input) => Promise<Output>,
): Promise<Output[]> {
  const results = new Array<Output>(values.length);
  let nextIndex = 0;
  const workers = Array.from({ length: Math.min(concurrency, values.length) }, async () => {
    while (true) {
      const index = nextIndex;
      nextIndex += 1;
      const value = values[index];
      if (value === undefined) {
        return;
      }
      results[index] = await operation(value);
    }
  });
  await Promise.all(workers);
  return results;
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-topics --bootstrap-server <host:port> [command] [options]\n\n' +
    'Example:\n' +
    '  kafka-topics --bootstrap-server localhost:9092 --list\n\n' +
    'Commands:\n' +
    '  --list                       List topics\n' +
    '  --describe                   Describe selected topics (all topics when --topic is omitted)\n' +
    '  --create                     Create one or more topics\n' +
    '  --alter                      Increase partition counts\n' +
    '  --delete                     Delete one or more topics\n\n' +
    'Options:\n' +
    '  --topic <name>               Topic name (repeat for more topics)\n' +
    '  --partitions <count>         Partition count for create or alter\n' +
    '  --replication-factor <count> Replication factor for create\n' +
    '  --replica-assignment <list>  Broker IDs per partition, e.g. 1:2,2:3\n' +
    '  --config <name=value>        Topic config for create (repeatable)\n' +
    '  --timeout-ms <ms>            Admin request timeout\n' +
    '  --validate-only              Validate a create or alter request\n' +
    '  --exclude-internal           Exclude Kafka internal topics from output\n' +
    '  --command-config <path>      Kafka client connection properties\n' +
    '  --bootstrap-server <address> Broker address (repeat or comma-separated)\n' +
    '  --version                    Print the installed version\n' +
    '  -h, --help                   Show this help\n',
  );
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
