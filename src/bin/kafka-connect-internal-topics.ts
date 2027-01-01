#!/usr/bin/env node
import { commandName, parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import { KafkaProtocolError } from '../errors.js';
import { kafkaErrorNames, topicAlreadyExists } from '../protocol/error-codes.js';
import { kafkaCommandConnectionOptions, loadKafkaCommandProperties } from './command-config.js';

const parsed = parseArgs({
  options: {
    'worker-config': { type: 'string' },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

interface WorkerTopicSettings {
  readonly nameProperty: string;
  readonly prefix: string;
  readonly partitionsProperty?: string;
  readonly defaultPartitions: number;
  readonly replicationFactorProperty: string;
}

interface InternalTopicSettings {
  readonly name: string;
  readonly partitions: number;
  readonly replicationFactor: number;
  readonly configs: readonly { readonly name: string; readonly value: string }[];
}

const workerTopicSettings: readonly WorkerTopicSettings[] = [
  {
    nameProperty: 'offset.storage.topic',
    prefix: 'offset.storage.',
    partitionsProperty: 'offset.storage.partitions',
    defaultPartitions: 25,
    replicationFactorProperty: 'offset.storage.replication.factor',
  },
  {
    nameProperty: 'config.storage.topic',
    prefix: 'config.storage.',
    defaultPartitions: 1,
    replicationFactorProperty: 'config.storage.replication.factor',
  },
  {
    nameProperty: 'status.storage.topic',
    prefix: 'status.storage.',
    partitionsProperty: 'status.storage.partitions',
    defaultPartitions: 5,
    replicationFactorProperty: 'status.storage.replication.factor',
  },
];

function showHelp(): void {
  process.stdout.write(
    `Usage: ${commandName} create --worker-config <path>\n\n` +
    'Example:\n' +
    `  ${commandName} create --worker-config ./connect-distributed.properties\n\n` +
    'Create the compacted internal topics for a Kafka Connect distributed worker.\n\n' +
    'Options:\n' +
    '  --worker-config <path>  Kafka Connect worker properties file (required)\n' +
    '  --version               Print the installed version\n' +
    '  -h, --help              Show this help\n',
  );
}

function requiredProperty(properties: ReadonlyMap<string, string>, name: string): string {
  const value = properties.get(name)?.trim();
  if (!value) {
    throw new KafkaProtocolError(`Kafka Connect worker configuration must define ${name}`);
  }
  return value;
}

function integerProperty(
  properties: ReadonlyMap<string, string>,
  name: string,
  fallback: number,
  maximum: number,
): number {
  const value = properties.get(name)?.trim();
  if (value === undefined) {
    return fallback;
  }
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError(`Kafka Connect worker property ${name} must be an integer`);
  }
  const parsedValue = Number(value);
  if (!Number.isSafeInteger(parsedValue) || parsedValue > maximum ||
    (parsedValue !== -1 && parsedValue < 1)) {
    throw new KafkaProtocolError(`Kafka Connect worker property ${name} must be -1 or between 1 and ${maximum}`);
  }
  return parsedValue;
}

function clientTimeoutProperty(properties: ReadonlyMap<string, string>, name: string): number | undefined {
  const value = properties.get(name)?.trim();
  if (value === undefined) {
    return undefined;
  }
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError(`Kafka Connect worker property ${name} must be a positive integer`);
  }
  const parsedValue = Number(value);
  if (!Number.isSafeInteger(parsedValue) || parsedValue < 1 || parsedValue > 0x7fff_ffff) {
    throw new KafkaProtocolError(`Kafka Connect worker property ${name} must be between 1 and ${0x7fff_ffff}`);
  }
  return parsedValue;
}

function bootstrapServers(properties: ReadonlyMap<string, string>): string[] {
  const configured = requiredProperty(properties, 'bootstrap.servers');
  const addresses = configured.split(',').map((value) => value.trim());
  if (addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('Kafka Connect worker property bootstrap.servers contains an empty address');
  }
  const normalized = new Map<string, true>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    normalized.set(`${host}:${parsedAddress.port}`, true);
  }
  return [...normalized.keys()];
}

function topicOverrides(
  properties: ReadonlyMap<string, string>,
  prefix: string,
  topicName: string,
): { readonly name: string; readonly value: string }[] {
  const configs = new Map<string, string>();
  for (const [name, value] of properties) {
    if (!name.startsWith(prefix)) {
      continue;
    }
    const topicConfig = name.slice(prefix.length);
    if (topicConfig === 'topic' || topicConfig === 'partitions' || topicConfig === 'replication.factor') {
      continue;
    }
    if (topicConfig === 'cleanup.policy') {
      process.stdout.write(`Using cleanup.policy=compact for Connect internal topic ${topicName}\n`);
      continue;
    }
    configs.set(topicConfig, value);
  }
  configs.set('cleanup.policy', 'compact');
  return [...configs]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([name, value]) => ({ name, value }));
}

function internalTopics(properties: ReadonlyMap<string, string>): InternalTopicSettings[] {
  const topics = workerTopicSettings.map((settings) => {
    const name = requiredProperty(properties, settings.nameProperty);
    if (settings.prefix === 'config.storage.' && properties.has(`${settings.prefix}partitions`)) {
      process.stdout.write('Using one partition for the Connect config topic\n');
    }
    return {
      name,
      partitions: settings.partitionsProperty === undefined
        ? settings.defaultPartitions
        : integerProperty(properties, settings.partitionsProperty, settings.defaultPartitions, 0x7fff_ffff),
      replicationFactor: integerProperty(properties, settings.replicationFactorProperty, 3, 0x7fff),
      configs: topicOverrides(properties, settings.prefix, name),
    };
  });
  const names = new Set<string>();
  for (const topic of topics) {
    if (names.has(topic.name)) {
      throw new KafkaProtocolError(`Kafka Connect internal topic ${topic.name} is configured more than once`);
    }
    names.add(topic.name);
  }
  return topics;
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  if (parsed.positionals.length !== 1 || parsed.positionals[0] !== 'create') {
    throw new KafkaProtocolError(`Choose the create command: ${commandName} create --worker-config <path>`);
  }
  const workerConfig = parsed.values['worker-config'];
  if (!workerConfig) {
    throw new KafkaProtocolError(`${commandName} create requires --worker-config`);
  }
  const properties = await loadKafkaCommandProperties(workerConfig);
  const topics = internalTopics(properties);
  const connectionTimeoutMs = clientTimeoutProperty(properties, 'socket.connection.setup.timeout.ms');
  const requestTimeoutMs = clientTimeoutProperty(properties, 'request.timeout.ms');
  const client = new KafkaClient({
    brokers: bootstrapServers(properties),
    clientId: properties.get('client.id')?.trim() || 'kafka-connect-internal-topics',
    ...(await kafkaCommandConnectionOptions(properties)),
    ...(connectionTimeoutMs === undefined ? {} : { connectionTimeoutMs }),
    ...(requestTimeoutMs === undefined ? {} : { requestTimeoutMs }),
    enableMetricsPush: false,
  });
  try {
    const response = await client.admin.topics.createTopics({
      topics: topics.map((topic) => ({
        name: topic.name,
        numPartitions: topic.partitions,
        replicationFactor: topic.replicationFactor,
        configs: topic.configs,
      })),
    });
    for (const result of response.topics) {
      if (result.errorCode === 0) {
        process.stdout.write(`Created internal topic: ${result.name}\n`);
      } else if (result.errorCode === topicAlreadyExists) {
        process.stdout.write(`Internal topic already exists: ${result.name}\n`);
      } else {
        process.stderr.write(
          `Unable to create internal topic ${result.name}: ${result.errorMessage ??
            kafkaErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`}\n`,
        );
        process.exitCode = 1;
      }
    }
  } finally {
    client.disconnect();
  }
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
