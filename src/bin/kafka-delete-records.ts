#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import { KafkaProtocolError } from '../errors.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    'offset-json-file': { type: 'string' },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

interface DeletePartition {
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  if (parsed.positionals.length > 0) {
    throw new KafkaProtocolError('kafka-delete-records does not accept positional arguments');
  }
  const bootstrapAddresses = parseBootstrapAddresses(parsed.values['bootstrap-server'] ?? []);
  const path = parsed.values['offset-json-file'];
  if (!path) {
    throw new KafkaProtocolError('kafka-delete-records requires --offset-json-file');
  }
  const partitions = await readDeletePartitions(path);
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = new KafkaClient({
    brokers: bootstrapAddresses,
    ...connectionOptions,
    clientId: 'kafka-delete-records',
    enableMetricsPush: false,
  });
  try {
    process.stdout.write('Executing records delete operation\n');
    const results = await client.admin.topics.deleteRecords({ partitions });
    process.stdout.write('Records delete operation completed:\n');
    for (const result of results) {
      process.stdout.write(
        `partition: ${result.topic}-${result.partition}\tlow_watermark: ${result.lowWatermark}\n`,
      );
    }
  } finally {
    client.disconnect();
  }
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-delete-records --bootstrap-server <host:port> --offset-json-file <path> [options]\n\n' +
    'Example:\n' +
    '  kafka-delete-records --bootstrap-server localhost:9092 --offset-json-file ./offsets.json\n\n' +
    'Delete records before the selected offset for each topic partition.\n\n' +
    'The JSON file uses version 1 and a partitions array:\n' +
    '  {"version":1,"partitions":[{"topic":"orders","partition":0,"offset":100}]}\n\n' +
    'Options:\n' +
    '  --bootstrap-server <host:port>  Broker address (repeat or comma-separate)\n' +
    '  --offset-json-file <path>       Partition offsets to delete\n' +
    '  --command-config <path>         Kafka TLS and SASL properties\n' +
    '  --version                       Print the installed version\n' +
    '  -h, --help                      Show this help\n',
  );
}

async function readDeletePartitions(path: string): Promise<DeletePartition[]> {
  let contents: string;
  try {
    contents = await readFile(path, 'utf8');
  } catch (cause) {
    throw new KafkaProtocolError(`Delete-records file ${path} could not be read`, { cause });
  }
  let value: unknown;
  try {
    value = JSON.parse(contents, parseOffsetAsBigInt);
  } catch (cause) {
    if (cause instanceof KafkaProtocolError) {
      throw cause;
    }
    throw new KafkaProtocolError(`Delete-records file ${path} is not valid JSON`, { cause });
  }
  if (!isDeleteRecordsDocument(value)) {
    throw new KafkaProtocolError('Delete-records JSON must contain a partitions array');
  }
  if (value.version !== undefined && value.version !== 1) {
    throw new KafkaProtocolError(`Delete-records file version ${String(value.version)} is not supported`);
  }
  const partitions: DeletePartition[] = [];
  const seen = new Set<string>();
  for (const entry of value.partitions) {
    const partition = parseDeletePartition(entry);
    const key = JSON.stringify([partition.topic, partition.partition]);
    if (seen.has(key)) {
      throw new KafkaProtocolError(`Delete-records file contains duplicate topic partition ${partition.topic}-${partition.partition}`);
    }
    seen.add(key);
    partitions.push(partition);
  }
  if (partitions.length === 0) {
    throw new KafkaProtocolError('Delete-records file must select at least one topic partition');
  }
  return partitions;
}

interface DeleteRecordsDocument {
  readonly version?: unknown;
  readonly partitions: readonly unknown[];
}

function isDeleteRecordsDocument(value: unknown): value is DeleteRecordsDocument {
  return typeof value === 'object' && value !== null && 'partitions' in value && Array.isArray(value.partitions);
}

function parseDeletePartition(value: unknown): DeletePartition {
  if (typeof value !== 'object' || value === null || !('topic' in value) || !('partition' in value) ||
    !('offset' in value)) {
    throw new KafkaProtocolError('Delete-records partition requires topic, partition, and offset fields');
  }
  const topic = value.topic;
  const partition = value.partition;
  const offset = value.offset;
  if (typeof topic !== 'string' || topic.length === 0) {
    throw new KafkaProtocolError('Delete-records topic names must be non-empty strings');
  }
  if (typeof partition !== 'number' || !Number.isSafeInteger(partition) || partition < 0 || partition > 0x7fff_ffff) {
    throw new KafkaProtocolError('Delete-records partition indexes must be non-negative INT32 values');
  }
  if (typeof offset !== 'bigint' || offset < -1n || offset > 0x7fff_ffff_ffff_ffffn) {
    throw new KafkaProtocolError('Delete-records offsets must be valid INT64 values');
  }
  return { topic, partition, offset };
}

function parseOffsetAsBigInt(
  key: string,
  value: unknown,
  context?: { readonly source?: string },
): unknown {
  if (key !== 'offset') {
    return value;
  }
  if (typeof value === 'number') {
    const source = context?.source;
    if (source !== undefined && /^-?(0|[1-9]\d*)$/u.test(source)) {
      return BigInt(source);
    }
    if (Number.isSafeInteger(value)) {
      return BigInt(value);
    }
    throw new KafkaProtocolError('Delete-records offsets must be exact 64-bit integers');
  }
  if (typeof value === 'string' && /^-?(0|[1-9]\d*)$/u.test(value)) {
    return BigInt(value);
  }
  return value;
}

function parseBootstrapAddresses(values: readonly string[]): string[] {
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0) {
    throw new KafkaProtocolError('kafka-delete-records requires --bootstrap-server');
  }
  if (addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('--bootstrap-server contains an empty address');
  }
  return [...new Set(addresses.map((address) => {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    return `${host}:${parsedAddress.port}`;
  }))];
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
