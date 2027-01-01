#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress, type KafkaBrokerAddress } from '../client/index.js';
import { KafkaProtocolError } from '../errors.js';
import { kafkaErrorNames } from '../protocol/error-codes.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    describe: { type: 'boolean', default: false },
    'topic-list': { type: 'string' },
    'broker-list': { type: 'string' },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  if (parsed.positionals.length > 0) {
    throw new KafkaProtocolError('kafka-log-dirs does not accept positional arguments');
  }
  if (!parsed.values.describe) {
    throw new KafkaProtocolError('kafka-log-dirs requires --describe');
  }
  const brokers = parseBootstrapAddresses(parsed.values['bootstrap-server'] ?? []);
  const selectedBrokerIds = parseBrokerIds(parsed.values['broker-list']);
  const selectedTopics = parseTopicNames(parsed.values['topic-list']);
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = new KafkaClient({
    brokers,
    ...connectionOptions,
    clientId: 'log-dirs-tool',
    enableMetricsPush: false,
  });
  try {
    const metadata = await client.fetchMetadata();
    const knownBrokerIds = new Set(metadata.brokers.map(({ nodeId }) => nodeId));
    const unknownBrokerIds = selectedBrokerIds.filter((brokerId) => !knownBrokerIds.has(brokerId));
    if (unknownBrokerIds.length > 0) {
      throw new KafkaProtocolError(
        `The given brokers do not exist from --broker-list: ${unknownBrokerIds.join(',')}. Current brokers: ${[...knownBrokerIds].sort((left, right) => left - right).join(',')}`,
      );
    }
    const responses = await client.admin.topics.describeLogDirs(selectedBrokerIds.length === 0
      ? {}
      : { brokerIds: selectedBrokerIds });
    const output = {
      version: 1,
      brokers: responses.map(({ brokerId, response }) => ({
        broker: brokerId,
        logDirs: response.results.slice()
          .sort((left, right) => left.logDir.localeCompare(right.logDir))
          .map((result) => ({
            logDir: result.logDir,
            error: result.errorCode === 0
              ? null
              : kafkaErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`,
            partitions: result.topics
              .filter(({ name }) => selectedTopics.size === 0 || selectedTopics.has(name))
              .flatMap(({ name, partitions }) => partitions.map((partition) => ({
                topic: name,
                partitionIndex: partition.partitionIndex,
                partition: `${name}-${partition.partitionIndex}`,
                size: partition.partitionSize,
                offsetLag: partition.offsetLag,
                isFuture: partition.isFuture,
              })))
              .sort((left, right) => left.topic.localeCompare(right.topic) || left.partitionIndex - right.partitionIndex)
              .map(({ topic: _topic, partitionIndex: _partitionIndex, ...partition }) => partition),
          })),
      })),
    };
    process.stdout.write(`${stringifyJsonWithBigInts(output)}\n`);
  } finally {
    client.disconnect();
  }
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-log-dirs --bootstrap-server <host:port> --describe [options]\n\n' +
    'Example:\n' +
    '  kafka-log-dirs --bootstrap-server localhost:9092 --describe\n\n' +
    'Describe Kafka log directories on the selected brokers.\n\n' +
    'Options:\n' +
    '  --bootstrap-server <host:port>   Broker address (repeat or comma-separated)\n' +
    '  --command-config <path>          Kafka client connection properties\n' +
    '  --describe                       Describe log directories\n' +
    '  --broker-list <ids>              Broker IDs (comma-separated; default: all)\n' +
    '  --topic-list <topics>            Topic names (comma-separated; default: all)\n' +
    '  --version                        Print the installed version\n' +
    '  -h, --help                       Show this help\n',
  );
}

function parseBootstrapAddresses(values: readonly string[]): string[] {
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0 || addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('kafka-log-dirs requires at least one --bootstrap-server address');
  }
  const normalized = new Map<string, KafkaBrokerAddress>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    normalized.set(`${host}:${parsedAddress.port}`, parsedAddress);
  }
  return [...normalized.keys()];
}

function parseBrokerIds(value: string | undefined): number[] {
  if (value === undefined || value.length === 0) {
    return [];
  }
  const ids = value.split(',').filter((entry) => entry.length > 0).map((entry) => {
    if (!/^\d+$/u.test(entry)) {
      throw new KafkaProtocolError(`Invalid broker ID '${entry}' in --broker-list`);
    }
    const brokerId = Number(entry);
    if (!Number.isSafeInteger(brokerId) || brokerId < 0 || brokerId > 0x7fff_ffff) {
      throw new KafkaProtocolError(`Invalid broker ID '${entry}' in --broker-list`);
    }
    return brokerId;
  });
  return [...new Set(ids)].sort((left, right) => left - right);
}

function parseTopicNames(value: string | undefined): Set<string> {
  if (value === undefined || value.length === 0) {
    return new Set();
  }
  return new Set(value.split(',').filter((topic) => topic.length > 0));
}

function stringifyJsonWithBigInts(value: unknown): string {
  const rawJson = (JSON as typeof JSON & { rawJSON: (value: string) => unknown }).rawJSON;
  const json = JSON.stringify(value, (_key, item: unknown) =>
    typeof item === 'bigint' ? rawJson(item.toString()) : item);
  if (json === undefined) {
    throw new KafkaProtocolError('Could not format Kafka log directory response as JSON');
  }
  return json;
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
