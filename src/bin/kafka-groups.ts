#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import type { KafkaListedGroup } from '../protocol/group-admin.js';
import { kafkaErrorNames } from '../protocol/error-codes.js';
import { kafkaPlatformVersion } from '../version.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    list: { type: 'boolean', default: false },
    'group-type': { type: 'string' },
    protocol: { type: 'string' },
    consumer: { type: 'boolean', default: false },
    share: { type: 'boolean', default: false },
    streams: { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
    version: { type: 'boolean', default: false },
  },
  allowPositionals: true,
});

type KafkaGroupType = 'classic' | 'consumer' | 'share' | 'streams';

const groupTypes = new Set<KafkaGroupType>(['classic', 'consumer', 'share', 'streams']);

async function main(): Promise<void> {
  if (parsed.values.help || (process.argv.length === 2 && !parsed.values.version)) {
    showHelp();
    return;
  }
  if (parsed.values.version) {
    process.stdout.write(`Kafka Platform ${kafkaPlatformVersion}\n`);
    return;
  }
  if (parsed.positionals.length > 0) {
    throw new KafkaProtocolError('kafka-groups accepts the --list action and group filters');
  }
  validateCommand();
  const brokers = parseBootstrapServers(parsed.values['bootstrap-server'] ?? []);
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = new KafkaClient({
    brokers,
    ...connectionOptions,
    clientId: 'kafka-groups',
    enableMetricsPush: false,
  });
  try {
    const groups = await client.admin.groups.listGroups();
    printGroups(groups.filter(matchesSelectedGroups));
  } finally {
    client.disconnect();
  }
}

function validateCommand(): void {
  if (!parsed.values.list) {
    throw new KafkaProtocolError('kafka-groups requires exactly one action: --list');
  }
  if (parsed.values['group-type'] !== undefined && parseGroupType(parsed.values['group-type']) === undefined) {
    throw new KafkaProtocolError('--group-type must be classic, consumer, share, or streams');
  }
  const convenienceFilters = [parsed.values.consumer, parsed.values.share, parsed.values.streams]
    .filter(Boolean).length;
  if (convenienceFilters > 1) {
    throw new KafkaProtocolError('Choose one of --consumer, --share, or --streams');
  }
  if (convenienceFilters > 0 &&
    (parsed.values['group-type'] !== undefined || parsed.values.protocol !== undefined)) {
    throw new KafkaProtocolError('--consumer, --share, and --streams are used on their own');
  }
}

function parseGroupType(value: string): KafkaGroupType | undefined {
  const normalized = value.toLowerCase();
  return groupTypes.has(normalized as KafkaGroupType) ? normalized as KafkaGroupType : undefined;
}

function parseBootstrapServers(values: readonly string[]): string[] {
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0 || addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('kafka-groups requires at least one --bootstrap-server address');
  }
  const normalized = new Set<string>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    normalized.add(`${host}:${parsedAddress.port}`);
  }
  return [...normalized];
}

function matchesSelectedGroups(group: KafkaListedGroup): boolean {
  const requestedType = parsed.values['group-type'];
  const requestedProtocol = parsed.values.protocol;
  if (requestedType !== undefined) {
    return group.type === parseGroupType(requestedType) &&
      (requestedProtocol === undefined || group.protocolType === requestedProtocol);
  }
  if (requestedProtocol !== undefined) {
    return group.protocolType === requestedProtocol;
  }
  if (parsed.values.consumer) {
    return group.protocolType === 'consumer' || group.protocolType.length === 0 || group.type === 'consumer';
  }
  if (parsed.values.share) {
    return group.type === 'share';
  }
  if (parsed.values.streams) {
    return group.type === 'streams';
  }
  return true;
}

function printGroups(groups: readonly KafkaListedGroup[]): void {
  const rows = groups.map((group) => [
    group.groupId,
    formatGroupType(group.type),
    group.protocolType,
  ] as const);
  const width = Math.max(20, ...rows.flatMap((row) => row.map((value) => value.length)));
  const format = (value: string): string => value.padEnd(width);
  process.stdout.write(`${format('GROUP')} ${format('TYPE')} ${format('PROTOCOL')}\n`);
  for (const [groupId, type, protocol] of rows) {
    process.stdout.write(`${format(groupId)} ${format(type)} ${format(protocol)}\n`);
  }
}

function formatGroupType(type: string | undefined): string {
  if (!type) {
    return '';
  }
  return `${type[0]!.toUpperCase()}${type.slice(1)}`;
}

function reportError(cause: unknown): void {
  if (cause instanceof KafkaBrokerError) {
    const name = kafkaErrorNames.get(cause.errorCode) ?? `Kafka error ${cause.errorCode}`;
    process.stderr.write(`kafka-groups: ${name}: ${cause.message}\n`);
  } else {
    process.stderr.write(`kafka-groups: ${cause instanceof Error ? cause.message : String(cause)}\n`);
  }
  process.exitCode = 1;
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-groups --bootstrap-server <host:port> --list [options]\n\n' +
    'Example:\n' +
    '  kafka-groups --bootstrap-server localhost:9092 --list\n\n' +
    'List consumer, share, and Streams groups from a Kafka cluster.\n\n' +
    'Options:\n' +
    '  --bootstrap-server <host:port>  Broker address (repeat or comma-separate)\n' +
    '  --command-config <path>         Kafka client TLS and SASL properties\n' +
    '  --list                          List groups of all types\n' +
    '  --group-type <type>             Filter by classic, consumer, share, or streams\n' +
    '  --protocol <protocol>           Filter by group protocol\n' +
    '  --consumer                      Include classic and modern consumer groups\n' +
    '  --share                         Include share groups\n' +
    '  --streams                       Include Streams groups\n' +
    '  --version                       Print the installed version\n' +
    '  -h, --help                      Show this help\n',
  );
}

main().catch(reportError);
