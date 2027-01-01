#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import { KafkaProtocolError } from '../errors.js';
import { electionNotNeeded, kafkaErrorNames } from '../protocol/error-codes.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    'admin.config': { type: 'string' },
    'election-type': { type: 'string' },
    topic: { type: 'string' },
    partition: { type: 'string' },
    'all-topic-partitions': { type: 'boolean', default: false },
    'path-to-json-file': { type: 'string' },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

interface TopicPartition {
  readonly topic: string;
  readonly partition: number;
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  if (parsed.positionals.length > 0) {
    throw new KafkaProtocolError('kafka-leader-election does not accept positional arguments');
  }
  const electionType = parseElectionType(parsed.values['election-type']);
  const topicPartitions = await parseTopicPartitions();
  const bootstrapAddresses = parseBootstrapAddresses(parsed.values['bootstrap-server'] ?? []);
  if (bootstrapAddresses.length === 0) {
    throw new KafkaProtocolError('kafka-leader-election requires --bootstrap-server');
  }
  const commandConfig = parsed.values['command-config'];
  const legacyConfig = parsed.values['admin.config'];
  if (commandConfig !== undefined && legacyConfig !== undefined) {
    throw new KafkaProtocolError('--admin.config and --command-config cannot be specified together');
  }
  if (legacyConfig !== undefined) {
    process.stdout.write('Option --admin.config is deprecated. Use --command-config instead.\n');
  }
  const connectionOptions = await loadKafkaCommandConnectionOptions(commandConfig ?? legacyConfig);
  const client = new KafkaClient({
    brokers: bootstrapAddresses,
    ...connectionOptions,
    clientId: 'kafka-leader-election',
    enableMetricsPush: false,
  });
  try {
    const response = await client.admin.topics.electLeaders({
      electionType,
      topicPartitions,
      timeoutMs: 30_000,
    });
    reportElectionResults(electionType, response.results.flatMap((topic) => topic.partitions.map((partition) => ({
      topic: topic.name,
      partition: partition.partitionIndex,
      errorCode: partition.errorCode,
      errorMessage: partition.errorMessage,
    }))));
  } finally {
    client.disconnect();
  }
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-leader-election --bootstrap-server <host:port> --election-type <preferred|unclean> [selection] [options]\n\n' +
    'Example:\n' +
    '  kafka-leader-election --bootstrap-server localhost:9092 --election-type preferred --topic orders --partition 0\n\n' +
    'Run a preferred or unclean leader election for selected topic partitions.\n\n' +
    'Select exactly one of:\n' +
    '  --all-topic-partitions              Elect eligible partitions across the cluster\n' +
    '  --topic <name> --partition <index>  Elect one topic partition\n' +
    '  --path-to-json-file <path>          Read partitions from {"partitions":[{"topic":"orders","partition":0}]}\n\n' +
    'Options:\n' +
    '  --bootstrap-server <host:port>       Broker address (repeat or comma-separate)\n' +
    '  --election-type <preferred|unclean>  Election type\n' +
    '  --command-config <path>              Kafka TLS and SASL properties\n' +
    '  --admin.config <path>                Deprecated alias for --command-config\n' +
    '  --version                            Print the installed version\n' +
    '  -h, --help                           Show this help\n',
  );
}

function parseElectionType(value: string | undefined): 'preferred' | 'unclean' {
  if (value === 'preferred' || value === 'unclean') {
    return value;
  }
  throw new KafkaProtocolError('--election-type must be preferred or unclean');
}

async function parseTopicPartitions(): Promise<readonly { topic: string; partitions: readonly number[] }[] | null> {
  const topic = parsed.values.topic;
  const partitionText = parsed.values.partition;
  const all = parsed.values['all-topic-partitions'] ?? false;
  const path = parsed.values['path-to-json-file'];
  const selectionCount = Number(topic !== undefined) + Number(all) + Number(path !== undefined);
  if (selectionCount !== 1) {
    throw new KafkaProtocolError('Choose exactly one of --topic, --all-topic-partitions, or --path-to-json-file');
  }
  if (topic !== undefined) {
    if (topic.length === 0 || partitionText === undefined) {
      throw new KafkaProtocolError('--topic requires a non-empty topic name and --partition');
    }
    return [{ topic, partitions: [parsePartition(partitionText)] }];
  }
  if (partitionText !== undefined) {
    throw new KafkaProtocolError('--partition is only allowed with --topic');
  }
  if (all) {
    return null;
  }
  return readTopicPartitions(path!);
}

async function readTopicPartitions(path: string): Promise<readonly { topic: string; partitions: readonly number[] }[]> {
  let contents: string;
  try {
    contents = await readFile(path, 'utf8');
  } catch (cause) {
    throw new KafkaProtocolError(`Leader election partition file ${path} could not be read`, { cause });
  }
  let value: unknown;
  try {
    value = JSON.parse(contents);
  } catch (cause) {
    throw new KafkaProtocolError(`Leader election partition file ${path} is not valid JSON`, { cause });
  }
  if (typeof value !== 'object' || value === null || !('partitions' in value) || !Array.isArray(value.partitions)) {
    throw new KafkaProtocolError('Leader election JSON must contain a partitions array');
  }
  const partitionsByTopic = new Map<string, Set<number>>();
  for (const entry of value.partitions) {
    if (typeof entry !== 'object' || entry === null || !('topic' in entry) || typeof entry.topic !== 'string' ||
      entry.topic.length === 0 || !('partition' in entry) || typeof entry.partition !== 'number' ||
      !Number.isSafeInteger(entry.partition) || entry.partition < 0 || entry.partition > 0x7fff_ffff) {
      throw new KafkaProtocolError('Leader election partitions must contain topic names and non-negative INT32 partition indexes');
    }
    const partitions = partitionsByTopic.get(entry.topic) ?? new Set<number>();
    partitions.add(entry.partition);
    partitionsByTopic.set(entry.topic, partitions);
  }
  return [...partitionsByTopic].sort(([left], [right]) => left.localeCompare(right))
    .map(([name, partitions]) => ({ name, partitions: [...partitions].sort((left, right) => left - right) }))
    .map(({ name, partitions }) => ({ topic: name, partitions }));
}

function parsePartition(value: string): number {
  if (!/^(0|[1-9]\d*)$/u.test(value)) {
    throw new KafkaProtocolError('--partition must be a non-negative integer');
  }
  const partition = Number(value);
  if (!Number.isSafeInteger(partition) || partition > 0x7fff_ffff) {
    throw new KafkaProtocolError('--partition must be a non-negative INT32');
  }
  return partition;
}

function parseBootstrapAddresses(values: readonly string[]): string[] {
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('--bootstrap-server contains an empty address');
  }
  return [...new Set(addresses.map((address) => {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    return `${host}:${parsedAddress.port}`;
  }))];
}

function reportElectionResults(
  electionType: 'preferred' | 'unclean',
  results: readonly TopicPartitionResult[],
): void {
  const succeeded: TopicPartition[] = [];
  const noops: TopicPartition[] = [];
  const failed: TopicPartitionResult[] = [];
  for (const result of results) {
    if (result.errorCode === 0) {
      succeeded.push(result);
    } else if (result.errorCode === electionNotNeeded) {
      noops.push(result);
    } else {
      failed.push(result);
    }
  }
  if (succeeded.length > 0) {
    process.stdout.write(
      `Successfully completed leader election (${electionType}) for partitions ${formatPartitions(succeeded)}\n`,
    );
  }
  if (noops.length > 0) {
    process.stdout.write(`Valid replica already elected for partitions ${formatPartitions(noops)}\n`);
  }
  for (const result of failed) {
    const error = result.errorMessage ?? kafkaErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
    process.stderr.write(
      `Error completing leader election (${electionType}) for partition ${formatPartition(result)}: ${error}\n`,
    );
  }
  if (failed.length > 0) {
    process.exitCode = 1;
  }
}

interface TopicPartitionResult extends TopicPartition {
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

function formatPartitions(partitions: readonly TopicPartition[]): string {
  return partitions.map(formatPartition).sort((left, right) => left.localeCompare(right)).join(', ');
}

function formatPartition(partition: TopicPartition): string {
  return `${partition.topic}-${partition.partition}`;
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
