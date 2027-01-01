#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress, type KafkaBrokerAddress } from '../client/index.js';
import { KafkaProtocolError } from '../errors.js';
import { kafkaErrorNames } from '../protocol/error-codes.js';
import {
  listOffsetsEarliestLocalTimestamp,
  listOffsetsEarliestPendingUploadTimestamp,
  listOffsetsEarliestTimestamp,
  listOffsetsLatestTieredTimestamp,
  listOffsetsLatestTimestamp,
  listOffsetsMaxTimestamp,
} from '../protocol/list-offsets.js';
import { describeTopicPartitionsApiKey } from '../protocol/topic-partitions.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    'topic-partitions': { type: 'string' },
    topic: { type: 'string' },
    partitions: { type: 'string' },
    time: { type: 'string', default: 'latest' },
    'exclude-internal-topics': { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

interface PartitionRule {
  readonly topic: RegExp;
  readonly matchesPartition: (partition: number) => boolean;
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  if (parsed.positionals.length > 0) {
    throw new KafkaProtocolError('kafka-get-offsets does not accept positional arguments');
  }
  if (parsed.values['topic-partitions'] !== undefined &&
    (parsed.values.topic !== undefined || parsed.values.partitions !== undefined)) {
    throw new KafkaProtocolError('--topic-partitions cannot be used with --topic or --partitions');
  }
  const topicRules = parsed.values['topic-partitions'] === undefined
    ? undefined
    : parseTopicPartitionRules(parsed.values['topic-partitions']);
  const topicPattern = parsed.values.topic === undefined
    ? compileTopicPattern('.*', '--topic')
    : compileTopicPattern(parsed.values.topic, '--topic');
  const selectedPartitions = parsed.values.partitions === undefined
    ? undefined
    : parsePartitionIds(parsed.values.partitions);
  const timestamp = parseOffsetTime(parsed.values.time ?? 'latest');
  const brokers = parseBootstrapAddresses(parsed.values['bootstrap-server'] ?? []);
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = new KafkaClient({
    brokers,
    ...connectionOptions,
    clientId: 'kafka-get-offsets',
    enableMetricsPush: false,
  });
  try {
    const topicPartitions = await listTopicPartitions(client);
    const selected = topicPartitions.flatMap((topic) => {
      if (topic.name === null || (parsed.values['exclude-internal-topics'] && topic.isInternal)) {
        return [];
      }
      if (topic.errorCode !== 0) {
        throw new KafkaProtocolError(
          `Could not describe topic ${topic.name}: ${kafkaErrorNames.get(topic.errorCode) ?? `Kafka error ${topic.errorCode}`}`,
        );
      }
      const topicRulesForName = topicRules?.filter(({ topic: pattern }) => pattern.test(topic.name!));
      if (topicRules === undefined && !topicPattern.test(topic.name)) {
        return [];
      }
      if (topicRules !== undefined && topicRulesForName?.length === 0) {
        return [];
      }
      return topic.partitions.flatMap((partition) => {
        if (partition.errorCode !== 0) {
          throw new KafkaProtocolError(
            `Could not describe ${topic.name} partition ${partition.partitionIndex}: ${kafkaErrorNames.get(partition.errorCode) ?? `Kafka error ${partition.errorCode}`}`,
          );
        }
        const matches = topicRules === undefined
          ? selectedPartitions === undefined || selectedPartitions.has(partition.partitionIndex)
          : topicRulesForName!.some(({ matchesPartition }) => matchesPartition(partition.partitionIndex));
        return matches
          ? [{ topic: topic.name!, partition: partition.partitionIndex, timestamp }]
          : [];
      });
    });
    if (selected.length === 0) {
      throw new KafkaProtocolError('Could not match any topic-partitions with the specified filters');
    }
    const response = await client.admin.topics.listOffsets({ partitions: selected });
    const lines: string[] = [];
    for (const topic of response.topics) {
      for (const partition of topic.partitions) {
        if (partition.errorCode !== 0) {
          process.stderr.write(
            `Skip getting offsets for topic-partition ${topic.name}-${partition.partitionIndex} due to error: ${kafkaErrorNames.get(partition.errorCode) ?? `Kafka error ${partition.errorCode}`}\n`,
          );
          continue;
        }
        if (partition.offset !== -1n) {
          lines.push(`${topic.name}:${partition.partitionIndex}:${partition.offset}`);
        }
      }
    }
    lines.sort((left, right) => {
      const [leftTopic = '', leftPartition = '0'] = left.split(':');
      const [rightTopic = '', rightPartition = '0'] = right.split(':');
      return leftTopic.localeCompare(rightTopic) || Number(leftPartition) - Number(rightPartition);
    });
    if (lines.length > 0) {
      process.stdout.write(`${lines.join('\n')}\n`);
    }
  } finally {
    client.disconnect();
  }
}

async function listTopicPartitions(client: KafkaClient): Promise<readonly {
  readonly errorCode: number;
  readonly name: string | null;
  readonly isInternal: boolean;
  readonly partitions: readonly {
    readonly errorCode: number;
    readonly partitionIndex: number;
  }[];
}[]> {
  await client.connect();
  if (!client.apiVersions.some(({ apiKey }) => apiKey === describeTopicPartitionsApiKey)) {
    const metadata = await client.fetchMetadata();
    return metadata.topics.map((topic) => ({
      errorCode: topic.errorCode,
      name: topic.name,
      isInternal: topic.isInternal ?? false,
      partitions: topic.partitions.map(({ errorCode, partitionIndex }) => ({ errorCode, partitionIndex })),
    }));
  }
  const pages: ReturnType<typeof selectTopicPartitionPage>[] = [];
  const cursors = new Set<string>();
  let cursor: { readonly topicName: string; readonly partitionIndex: number } | null = null;
  do {
    const response = await client.admin.topics.describeTopicPartitions({
      responsePartitionLimit: 2_000,
      cursor,
    });
    pages.push(...response.topics.map(selectTopicPartitionPage));
    cursor = response.nextCursor;
    if (cursor !== null) {
      const key = `${cursor.topicName}\u0000${cursor.partitionIndex}`;
      if (cursors.has(key)) {
        throw new KafkaProtocolError('DescribeTopicPartitions returned a repeated topic cursor');
      }
      cursors.add(key);
    }
  } while (cursor !== null);
  return pages;
}

function selectTopicPartitionPage(topic: {
  readonly errorCode: number;
  readonly name: string | null;
  readonly isInternal: boolean;
  readonly partitions: readonly { readonly errorCode: number; readonly partitionIndex: number }[];
}): {
  readonly errorCode: number;
  readonly name: string | null;
  readonly isInternal: boolean;
  readonly partitions: readonly { readonly errorCode: number; readonly partitionIndex: number }[];
} {
  return {
    errorCode: topic.errorCode,
    name: topic.name,
    isInternal: topic.isInternal,
    partitions: topic.partitions.map(({ errorCode, partitionIndex }) => ({ errorCode, partitionIndex })),
  };
}

function parseTopicPartitionRules(value: string): readonly PartitionRule[] {
  if (value.length === 0) {
    throw new KafkaProtocolError('--topic-partitions cannot be empty');
  }
  return value.split(',').map((rule) => {
    const match = /^([^:,]*)(?::(?:([0-9]*)|([0-9]*)-([0-9]*)))?$/u.exec(rule);
    if (!match) {
      throw new KafkaProtocolError(`Invalid --topic-partitions rule '${rule}'`);
    }
    const topicPattern = compileTopicPattern(match[1] || '.*', '--topic-partitions');
    if (match[2] !== undefined && match[2].length > 0) {
      const partition = parsePartitionId(match[2], '--topic-partitions');
      return { topic: topicPattern, matchesPartition: (candidate) => candidate === partition };
    }
    if (match[3] === undefined && match[4] === undefined) {
      return { topic: topicPattern, matchesPartition: () => true };
    }
    const minimum = match[3] === undefined || match[3].length === 0
      ? 0
      : parsePartitionId(match[3], '--topic-partitions');
    const maximum = match[4] === undefined || match[4].length === 0
      ? Number.POSITIVE_INFINITY
      : parsePartitionId(match[4], '--topic-partitions');
    if (maximum < minimum) {
      throw new KafkaProtocolError(`Invalid partition range in --topic-partitions rule '${rule}'`);
    }
    return {
      topic: topicPattern,
      matchesPartition: (candidate) => candidate >= minimum && candidate < maximum,
    };
  });
}

function compileTopicPattern(value: string, option: string): RegExp {
  try {
    return new RegExp(`^(?:${value})$`, 'u');
  } catch (cause) {
    throw new KafkaProtocolError(`${option} must be a valid regular expression`, { cause });
  }
}

function parsePartitionIds(value: string): ReadonlySet<number> {
  if (value.length === 0) {
    throw new KafkaProtocolError('--partitions cannot be empty');
  }
  return new Set(value.split(',').map((entry) => parsePartitionId(entry, '--partitions')));
}

function parsePartitionId(value: string, option: string): number {
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError(`${option} expects non-negative partition IDs, received '${value}'`);
  }
  const partition = Number(value);
  if (!Number.isSafeInteger(partition) || partition > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${option} partition ID '${value}' is outside the Kafka INT32 range`);
  }
  return partition;
}

function parseOffsetTime(value: string): bigint {
  const named: Readonly<Record<string, bigint>> = {
    latest: listOffsetsLatestTimestamp,
    earliest: listOffsetsEarliestTimestamp,
    'max-timestamp': listOffsetsMaxTimestamp,
    'earliest-local': listOffsetsEarliestLocalTimestamp,
    'latest-tiered': listOffsetsLatestTieredTimestamp,
    'earliest-pending-upload': listOffsetsEarliestPendingUploadTimestamp,
  };
  const offsetTime = named[value];
  if (offsetTime !== undefined) {
    return offsetTime;
  }
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError(
      '--time must be a timestamp, -1/latest, -2/earliest, -3/max-timestamp, -4/earliest-local, -5/latest-tiered, or -6/earliest-pending-upload',
    );
  }
  const timestamp = BigInt(value);
  const sentinels = new Set([
    listOffsetsLatestTimestamp,
    listOffsetsEarliestTimestamp,
    listOffsetsMaxTimestamp,
    listOffsetsEarliestLocalTimestamp,
    listOffsetsLatestTieredTimestamp,
    listOffsetsEarliestPendingUploadTimestamp,
  ]);
  if (timestamp < 0n && !sentinels.has(timestamp)) {
    throw new KafkaProtocolError('--time must be a non-negative timestamp or a supported negative Kafka offset mode');
  }
  if (timestamp > 0x7fff_ffff_ffff_ffffn) {
    throw new KafkaProtocolError('--time exceeds the Kafka INT64 range');
  }
  return timestamp;
}

function parseBootstrapAddresses(values: readonly string[]): string[] {
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0 || addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('kafka-get-offsets requires at least one --bootstrap-server address');
  }
  const normalized = new Map<string, KafkaBrokerAddress>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    normalized.set(`${host}:${parsedAddress.port}`, parsedAddress);
  }
  return [...normalized.keys()];
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-get-offsets --bootstrap-server <host:port> [options]\n\n' +
    'Example:\n' +
    '  kafka-get-offsets --bootstrap-server localhost:9092 --topic orders --time latest\n\n' +
    'Print selected Kafka topic-partition offsets.\n\n' +
    'Options:\n' +
    '  --bootstrap-server <host:port>      Broker address (repeat or comma-separated)\n' +
    '  --command-config <path>             Kafka client connection properties\n' +
    '  --topic <regex>                     Topic regular expression (default: all topics)\n' +
    '  --partitions <ids>                  Partition IDs (comma-separated)\n' +
    '  --topic-partitions <patterns>       Topic and partition patterns\n' +
    '  --time <mode|timestamp>             latest, earliest, max-timestamp, earliest-local, latest-tiered, earliest-pending-upload, or a timestamp\n' +
    '  --exclude-internal-topics           Exclude internal topics\n' +
    '  --version                           Print the installed version\n' +
    '  -h, --help                          Show this help\n',
  );
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
