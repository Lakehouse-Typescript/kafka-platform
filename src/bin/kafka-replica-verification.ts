#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress } from '../client/kafka-client.js';
import { KafkaProtocolError } from '../errors.js';
import {
  decodeFetchResponse,
  encodeFetchRequest,
  fetchApiKey,
  fetchApiMaxVersion,
  fetchApiMinVersion,
  type KafkaFetchRequestOptions,
  type KafkaFetchResponsePartition,
} from '../protocol/fetch.js';
import { kafkaErrorNames } from '../protocol/error-codes.js';
import type { KafkaBroker, KafkaMetadata } from '../protocol/metadata.js';
import { listOffsetsEarliestTimestamp, listOffsetsLatestTimestamp } from '../protocol/list-offsets.js';
import { decodeRecordSetWithPosition, type KafkaDecodedRecordBatch } from '../protocol/record-batch.js';
import { kafkaPlatformVersion } from '../version.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const debuggingConsumerId = -2;
const maximumRequestBytes = 0x7fff_ffff;
const topicIdFetchVersion = 13;
const minimumFetchApiVersion = fetchApiMinVersion;

interface ReplicaVerificationOptions {
  readonly bootstrapServers: readonly string[];
  readonly commandConfig: string | undefined;
  readonly fetchSize: number;
  readonly maxWaitMs: number;
  readonly topicsInclude: string;
  readonly initialOffsetTime: bigint;
  readonly reportIntervalMs: number;
}

interface ReplicaPartition {
  readonly key: string;
  readonly topic: string;
  readonly topicId?: string;
  readonly partition: number;
  readonly leaderEpoch: number;
  readonly replicas: readonly number[];
}

interface SuccessfulBrokerFetch {
  readonly brokerId: number;
  readonly partitions: ReadonlyMap<string, KafkaFetchResponsePartition>;
}

interface FailedBrokerFetch {
  readonly brokerId: number;
  readonly error: string;
}

type BrokerFetchResult = SuccessfulBrokerFetch | FailedBrokerFetch;

interface ReplicaBatchSequence {
  readonly brokerId: number;
  readonly highWatermark: bigint;
  readonly batches: readonly KafkaDecodedRecordBatch[];
  index: number;
}

function usage(): string {
  return [
    'Usage: kafka-replica-verification --broker-list HOST:PORT[,HOST:PORT...] [options]',
    '',
    'Example:',
    '  kafka-replica-verification --broker-list localhost:9092 --topics-include orders',
    '',
    'Verify replica record batches and report the maximum high-watermark lag.',
    '',
    'Options:',
    '  --broker-list ADDRESS[,ADDRESS...]  Bootstrap broker addresses',
    '  --bootstrap-server ADDRESS[,ADDRESS...]  Alias for --broker-list',
    '  --fetch-size BYTES                  Maximum bytes per partition (default 1048576)',
    '  --max-wait-ms MS                    Fetch wait time (default 1000)',
    '  --topics-include REGEX              Topics to verify (default .*)',
    '  --time MS                           Initial offset; -1/latest or -2/earliest (default -1)',
    '  --report-interval-ms MS             Lag report interval (default 30000)',
    '  --command-config FILE               Kafka TLS and SASL properties',
    '  -h, --help                          Show this help',
    '  --version                           Print the installed version',
    '',
  ].join('\n');
}

function parseInteger(value: string, name: string, minimum: number, maximum: number): number {
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError(`${name} must be an integer`);
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > maximum) {
    throw new KafkaProtocolError(`${name} must be between ${minimum} and ${maximum}`);
  }
  return parsed;
}

function parseInt64(value: string, name: string): bigint {
  if (!/^[+-]?\d+$/u.test(value)) {
    throw new KafkaProtocolError(`${name} must be a signed 64-bit integer`);
  }
  const parsed = BigInt(value);
  if (parsed < -(1n << 63n) || parsed > (1n << 63n) - 1n) {
    throw new KafkaProtocolError(`${name} must be a signed 64-bit integer`);
  }
  return parsed;
}

function parseBootstrapServers(values: readonly string[]): string[] {
  const addresses = values.flatMap((value) => value.split(',')).map((value) => value.trim()).filter(Boolean);
  if (addresses.length === 0) {
    throw new KafkaProtocolError('--broker-list must contain one or more broker addresses');
  }
  const uniqueAddresses = [...new Set(addresses)];
  for (const address of uniqueAddresses) {
    parseBrokerAddress(address);
  }
  return uniqueAddresses;
}

function parseOptions(args: readonly string[]): ReplicaVerificationOptions | undefined {
  const normalizedArgs = [...args];
  for (let index = 0; index < normalizedArgs.length - 1; index += 1) {
    const nextArg = normalizedArgs[index + 1];
    if (normalizedArgs[index] === '--time' && nextArg !== undefined && /^-\d+$/u.test(nextArg)) {
      normalizedArgs.splice(index, 2, `--time=${nextArg}`);
    }
  }
  const parsed = parseArgs({
    args: normalizedArgs,
    allowPositionals: false,
    options: {
      'broker-list': { type: 'string', multiple: true },
      'bootstrap-server': { type: 'string', multiple: true },
      'command-config': { type: 'string' },
      'fetch-size': { type: 'string', default: '1048576' },
      'max-wait-ms': { type: 'string', default: '1000' },
      'topics-include': { type: 'string', default: '.*' },
      time: { type: 'string', default: '-1' },
      'report-interval-ms': { type: 'string', default: '30000' },
      help: { type: 'boolean', short: 'h', default: false },
      version: { type: 'boolean', default: false },
    },
  });
  if (parsed.values.help || args.length === 0) {
    process.stdout.write(usage());
    return undefined;
  }
  if (parsed.values.version) {
    process.stdout.write(`Kafka Platform ${kafkaPlatformVersion}\n`);
    return undefined;
  }
  const brokerListValues = parsed.values['broker-list'] ?? [];
  const bootstrapServerValues = parsed.values['bootstrap-server'] ?? [];
  if (brokerListValues.length > 0 && bootstrapServerValues.length > 0) {
    throw new KafkaProtocolError('Choose either --broker-list or --bootstrap-server');
  }
  const bootstrapServers = parseBootstrapServers(
    brokerListValues.length > 0 ? brokerListValues : bootstrapServerValues,
  );
  const topicsInclude = parsed.values['topics-include'] ?? '.*';
  try {
    new RegExp(`^(?:${topicsInclude})$`, 'u');
  } catch (cause) {
    throw new KafkaProtocolError('--topics-include must be a valid regular expression', { cause });
  }
  return {
    bootstrapServers,
    commandConfig: parsed.values['command-config'],
    fetchSize: parseInteger(parsed.values['fetch-size'] ?? '1048576', '--fetch-size', 1, maximumRequestBytes),
    maxWaitMs: parseInteger(parsed.values['max-wait-ms'] ?? '1000', '--max-wait-ms', 0, maximumRequestBytes),
    topicsInclude,
    initialOffsetTime: parseInitialOffsetTime(parsed.values.time ?? '-1'),
    reportIntervalMs: parseInteger(
      parsed.values['report-interval-ms'] ?? '30000',
      '--report-interval-ms',
      0,
      Number.MAX_SAFE_INTEGER,
    ),
  };
}

function parseInitialOffsetTime(value: string): bigint {
  switch (value.toLowerCase()) {
    case 'latest':
      return listOffsetsLatestTimestamp;
    case 'earliest':
      return listOffsetsEarliestTimestamp;
    default:
      return parseInt64(value, '--time');
  }
}

function partitionKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}

function selectReplicaPartitions(metadata: KafkaMetadata, topicsInclude: string): ReplicaPartition[] {
  const filter = new RegExp(`^(?:${topicsInclude})$`, 'u');
  const selected: ReplicaPartition[] = [];
  for (const topic of metadata.topics) {
    if (topic.name === null || !filter.test(topic.name)) {
      continue;
    }
    if (topic.errorCode !== 0) {
      throw new KafkaProtocolError(
        `Could not describe topic ${topic.name}: ${kafkaErrorNames.get(topic.errorCode) ?? `Kafka error ${topic.errorCode}`}`,
      );
    }
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        throw new KafkaProtocolError(
          `Could not describe ${topic.name} partition ${partition.partitionIndex}: ${kafkaErrorNames.get(partition.errorCode) ?? `Kafka error ${partition.errorCode}`}`,
        );
      }
      const replicas = [...new Set(partition.replicas)];
      if (replicas.length === 0) {
        throw new KafkaProtocolError(`${topic.name} partition ${partition.partitionIndex} has no replica brokers`);
      }
      selected.push({
        key: partitionKey(topic.name, partition.partitionIndex),
        topic: topic.name,
        ...(topic.topicId === undefined ? {} : { topicId: topic.topicId }),
        partition: partition.partitionIndex,
        leaderEpoch: partition.leaderEpoch ?? -1,
        replicas,
      });
    }
  }
  if (selected.length === 0) {
    throw new KafkaProtocolError('No topics matched --topics-include');
  }
  return selected;
}

function groupReplicaPartitions(
  partitions: readonly ReplicaPartition[],
  brokers: readonly KafkaBroker[],
): Map<number, ReplicaPartition[]> {
  const knownBrokers = new Map(brokers.map((broker) => [broker.nodeId, broker]));
  const grouped = new Map<number, ReplicaPartition[]>();
  for (const partition of partitions) {
    for (const brokerId of partition.replicas) {
      if (!knownBrokers.has(brokerId)) {
        throw new KafkaProtocolError(`Kafka metadata has no address for replica broker ${brokerId}`);
      }
      const brokerPartitions = grouped.get(brokerId) ?? [];
      brokerPartitions.push(partition);
      grouped.set(brokerId, brokerPartitions);
    }
  }
  return grouped;
}

async function fetchInitialOffsets(
  client: KafkaClient,
  partitions: readonly ReplicaPartition[],
  timestamp: bigint,
): Promise<Map<string, bigint>> {
  const response = await client.admin.topics.listOffsets({
    partitions: partitions.map(({ topic, partition }) => ({ topic, partition, timestamp })),
  });
  const responsePartitions = new Map<string, { readonly offset: bigint; readonly errorCode: number }>();
  for (const topic of response.topics) {
    for (const partition of topic.partitions) {
      responsePartitions.set(partitionKey(topic.name, partition.partitionIndex), partition);
    }
  }
  const offsets = new Map<string, bigint>();
  for (const partition of partitions) {
    const result = responsePartitions.get(partition.key);
    if (result === undefined) {
      throw new KafkaProtocolError(`ListOffsets omitted ${partition.topic} partition ${partition.partition}`);
    }
    if (result.errorCode !== 0) {
      throw new KafkaProtocolError(
        `Could not find the initial offset for ${partition.topic} partition ${partition.partition}: ${kafkaErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`}`,
      );
    }
    if (result.offset < 0n) {
      throw new KafkaProtocolError(
        `No offset matched --time for ${partition.topic} partition ${partition.partition}`,
      );
    }
    offsets.set(partition.key, result.offset);
  }
  return offsets;
}

function timestampLabel(date: Date): string {
  const twoDigits = (value: number): string => String(value).padStart(2, '0');
  return `${String(date.getFullYear()).padStart(4, '0')}-${twoDigits(date.getMonth() + 1)}-${twoDigits(date.getDate())} ` +
    `${twoDigits(date.getHours())}:${twoDigits(date.getMinutes())}:${twoDigits(date.getSeconds())},` +
    `${String(date.getMilliseconds()).padStart(3, '0')}`;
}

function errorMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

function reportChangedError(
  errors: Map<string, string>,
  key: string,
  message: string | undefined,
): void {
  if (message === undefined) {
    errors.delete(key);
    return;
  }
  if (errors.get(key) !== message) {
    process.stderr.write(`${timestampLabel(new Date())}: ${message}\n`);
  }
  errors.set(key, message);
}

async function fetchBrokerPartitions(
  client: KafkaClient,
  broker: KafkaBroker,
  partitions: readonly ReplicaPartition[],
  offsets: ReadonlyMap<string, bigint>,
  options: ReplicaVerificationOptions,
  topicNamesById: ReadonlyMap<string, string>,
  signal: AbortSignal,
): Promise<BrokerFetchResult> {
  try {
    const plansByTopic = new Map<string, ReplicaPartition[]>();
    for (const partition of partitions) {
      const topicPartitions = plansByTopic.get(partition.topic) ?? [];
      topicPartitions.push(partition);
      plansByTopic.set(partition.topic, topicPartitions);
    }
    const topics = [...plansByTopic].map(([name, plans]) => ({
      name,
      topicId: plans[0]?.topicId,
      partitions: plans,
    }));
    const maximumVersion = partitions.every(({ topicId }) => topicId !== undefined)
      ? fetchApiMaxVersion
      : Math.min(fetchApiMaxVersion, topicIdFetchVersion - 1);
    const request: KafkaFetchRequestOptions = {
      replicaId: debuggingConsumerId,
      replicaEpoch: -1n,
      maxWaitMs: options.maxWaitMs,
      minBytes: 1,
      maxBytes: maximumRequestBytes,
      isolationLevel: 0,
      sessionId: 0,
      sessionEpoch: -1,
      topics: topics.map(({ name, topicId, partitions: topicPartitions }) => ({
        name,
        ...(topicId === undefined ? {} : { topicId }),
        partitions: topicPartitions.map((partition) => ({
          partitionIndex: partition.partition,
          currentLeaderEpoch: partition.leaderEpoch,
          fetchOffset: offsets.get(partition.key) ?? 0n,
          lastFetchedEpoch: -1,
          logStartOffset: 0n,
          maxBytes: options.fetchSize,
        })),
      })),
    };
    const { response, apiVersion } = await client.requestBrokerWithVersion(
      broker,
      fetchApiKey,
      { minimum: minimumFetchApiVersion, maximum: maximumVersion },
      (version) => encodeFetchRequest(version, request),
      { signal },
    );
    const fetchResponse = decodeFetchResponse(apiVersion, response.body);
    if (fetchResponse.errorCode !== 0) {
      throw new KafkaProtocolError(
        `Fetch from broker ${broker.nodeId} failed: ${kafkaErrorNames.get(fetchResponse.errorCode) ?? `Kafka error ${fetchResponse.errorCode}`}`,
      );
    }
    const selectedKeys = new Set(partitions.map(({ key }) => key));
    const fetchedPartitions = new Map<string, KafkaFetchResponsePartition>();
    for (const topic of fetchResponse.topics) {
      const topicName = topic.name ?? (topic.topicId === undefined ? undefined : topicNamesById.get(topic.topicId));
      if (topicName === undefined) {
        throw new KafkaProtocolError(`Fetch from broker ${broker.nodeId} returned an unknown topic ID`);
      }
      for (const partition of topic.partitions) {
        const key = partitionKey(topicName, partition.partitionIndex);
        if (!selectedKeys.has(key)) {
          continue;
        }
        if (fetchedPartitions.has(key)) {
          throw new KafkaProtocolError(`Fetch from broker ${broker.nodeId} returned ${topicName} partition ${partition.partitionIndex} twice`);
        }
        fetchedPartitions.set(key, partition);
      }
    }
    return { brokerId: broker.nodeId, partitions: fetchedPartitions };
  } catch (cause) {
    return { brokerId: broker.nodeId, error: errorMessage(cause) };
  }
}

function getReplicaSequences(
  partition: ReplicaPartition,
  fetchesByBroker: ReadonlyMap<number, BrokerFetchResult>,
  loggedErrors: Map<string, string>,
): { readonly complete: boolean; readonly sequences: ReplicaBatchSequence[] } {
  const sequences: ReplicaBatchSequence[] = [];
  let complete = true;
  for (const brokerId of partition.replicas) {
    const brokerFetch = fetchesByBroker.get(brokerId);
    const errorKey = `partition:${partition.key}:broker:${brokerId}`;
    if (brokerFetch === undefined || 'error' in brokerFetch) {
      complete = false;
      if (brokerFetch === undefined) {
        reportChangedError(loggedErrors, errorKey, `No fetch result for replica broker ${brokerId}`);
      }
      continue;
    }
    const fetched = brokerFetch.partitions.get(partition.key);
    if (fetched === undefined || fetched.errorCode !== 0) {
      complete = false;
      const error = fetched === undefined
        ? `Fetch from replica broker ${brokerId} omitted ${partition.topic} partition ${partition.partition}`
        : `Fetch from replica broker ${brokerId} for ${partition.topic} partition ${partition.partition} failed: ${kafkaErrorNames.get(fetched.errorCode) ?? `Kafka error ${fetched.errorCode}`}`;
      reportChangedError(loggedErrors, errorKey, error);
      continue;
    }
    reportChangedError(loggedErrors, errorKey, undefined);
    const batches = fetched.records === null
      ? []
      : decodeRecordSetWithPosition(fetched.records, { skipOrdinaryRecordParsing: true }).batches;
    sequences.push({ brokerId, highWatermark: fetched.highWatermark, batches, index: 0 });
  }
  return { complete: complete && sequences.length === partition.replicas.length, sequences };
}

function verifyAlignedBatches(
  partition: ReplicaPartition,
  sequences: ReplicaBatchSequence[],
  offsets: Map<string, bigint>,
): boolean {
  while (true) {
    const alignedBatches: Array<{ readonly sequence: ReplicaBatchSequence; readonly batch: KafkaDecodedRecordBatch }> = [];
    for (const sequence of sequences) {
      const batch = sequence.batches[sequence.index];
      if (batch === undefined || batchLastOffset(batch) >= sequence.highWatermark) {
        return true;
      }
      alignedBatches.push({ sequence, batch });
    }
    const first = alignedBatches[0];
    if (first === undefined) {
      return true;
    }
    const firstLastOffset = batchLastOffset(first.batch);
    for (const { sequence, batch } of alignedBatches.slice(1)) {
      const lastOffset = batchLastOffset(batch);
      if (firstLastOffset !== lastOffset) {
        process.stdout.write(
          `${timestampLabel(new Date())}: partition ${partition.topic}-${partition.partition}: replica ` +
          `${first.sequence.brokerId}'s offset ${firstLastOffset} doesn't match replica ` +
          `${sequence.brokerId}'s offset ${lastOffset}\n`,
        );
        return false;
      }
      if (first.batch.checksum !== batch.checksum) {
        process.stdout.write(
          `${timestampLabel(new Date())}: partition ${partition.topic}-${partition.partition} has unmatched ` +
          `checksum at offset ${lastOffset}; replica ${first.sequence.brokerId}'s checksum ` +
          `${first.batch.checksum}; replica ${sequence.brokerId}'s checksum ${batch.checksum}\n`,
        );
      }
    }
    offsets.set(partition.key, firstLastOffset + 1n);
    for (const sequence of sequences) {
      sequence.index += 1;
    }
  }
}

function verifyFetchedPartitions(
  partitions: readonly ReplicaPartition[],
  offsets: Map<string, bigint>,
  fetchesByBroker: ReadonlyMap<number, BrokerFetchResult>,
  reportIntervalMs: number,
  lastReportTime: number,
  loggedErrors: Map<string, string>,
): { readonly success: boolean; readonly lastReportTime: number } {
  let maximumLag = -1n;
  let maximumLagOffset = -1n;
  let maximumLagPartition: ReplicaPartition | undefined;
  for (const partition of partitions) {
    const { complete, sequences } = getReplicaSequences(partition, fetchesByBroker, loggedErrors);
    if (sequences.length === 0) {
      continue;
    }
    if (complete && !verifyAlignedBatches(partition, sequences, offsets)) {
      return { success: false, lastReportTime };
    }
    const maximumHighWatermark = sequences.reduce(
      (maximum, sequence) => sequence.highWatermark > maximum ? sequence.highWatermark : maximum,
      -1n,
    );
    const verifiedOffset = offsets.get(partition.key) ?? -1n;
    const lag = maximumHighWatermark - verifiedOffset;
    if (lag > maximumLag) {
      maximumLag = lag;
      maximumLagOffset = verifiedOffset;
      maximumLagPartition = partition;
    }
  }
  const currentTime = Date.now();
  if (currentTime - lastReportTime > reportIntervalMs) {
    const partitionName = maximumLagPartition === undefined
      ? 'unknown'
      : `${maximumLagPartition.topic}-${maximumLagPartition.partition}`;
    process.stdout.write(
      `${timestampLabel(new Date(currentTime))}: max lag is ${maximumLag} for partition ${partitionName} ` +
      `at offset ${maximumLagOffset} among ${partitions.length} partitions\n`,
    );
    return { success: true, lastReportTime: currentTime };
  }
  return { success: true, lastReportTime };
}

function batchLastOffset(batch: KafkaDecodedRecordBatch): bigint {
  return batch.baseOffset + BigInt(batch.lastOffsetDelta);
}

async function runVerification(
  client: KafkaClient,
  options: ReplicaVerificationOptions,
  partitions: readonly ReplicaPartition[],
  brokersById: ReadonlyMap<number, KafkaBroker>,
  partitionsByBroker: ReadonlyMap<number, readonly ReplicaPartition[]>,
  initialOffsets: Map<string, bigint>,
  signal: AbortSignal,
): Promise<number> {
  const topicNamesById = new Map(
    partitions.flatMap(({ topic, topicId }) => topicId === undefined ? [] : [[topicId, topic] as const]),
  );
  const loggedErrors = new Map<string, string>();
  let lastReportTime = Date.now();
  let success = true;
  while (!signal.aborted) {
    const fetchResults = await Promise.all([...partitionsByBroker].map(async ([brokerId, brokerPartitions]) => {
      const broker = brokersById.get(brokerId);
      if (broker === undefined) {
        return { brokerId, error: `Kafka metadata has no address for replica broker ${brokerId}` };
      }
      return fetchBrokerPartitions(client, broker, brokerPartitions, initialOffsets, options, topicNamesById, signal);
    }));
    if (signal.aborted) {
      break;
    }
    const fetchesByBroker = new Map<number, BrokerFetchResult>(
      fetchResults.map((result) => [result.brokerId, result] as const),
    );
    for (const result of fetchResults) {
      reportChangedError(
        loggedErrors,
        `broker:${result.brokerId}`,
        'error' in result ? `Fetch from broker ${result.brokerId} failed: ${result.error}` : undefined,
      );
    }
    const result = verifyFetchedPartitions(
      partitions,
      initialOffsets,
      fetchesByBroker,
      options.reportIntervalMs,
      lastReportTime,
      loggedErrors,
    );
    if (!result.success) {
      success = false;
      break;
    }
    lastReportTime = result.lastReportTime;
  }
  return success ? 0 : 1;
}

async function main(): Promise<void> {
  const options = parseOptions(process.argv.slice(2));
  if (options === undefined) {
    return;
  }
  process.stderr.write('Warning: kafka-replica-verification is deprecated and may be removed in a future major release.\n');
  const connectionOptions = await loadKafkaCommandConnectionOptions(options.commandConfig);
  const client = new KafkaClient({
    brokers: options.bootstrapServers,
    ...connectionOptions,
    clientId: 'kafka-replica-verification',
    enableMetricsPush: false,
  });
  const abortController = new AbortController();
  const handleSigint = (): void => {
    process.exitCode = 130;
    abortController.abort(new Error('Interrupted'));
  };
  const handleSigterm = (): void => {
    process.exitCode = 143;
    abortController.abort(new Error('Terminated'));
  };
  process.once('SIGINT', handleSigint);
  process.once('SIGTERM', handleSigterm);
  try {
    await client.connect();
    const metadata = await client.fetchMetadata();
    const partitions = selectReplicaPartitions(metadata, options.topicsInclude);
    const partitionsByBroker = groupReplicaPartitions(partitions, metadata.brokers);
    const brokersById = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const initialOffsets = await fetchInitialOffsets(client, partitions, options.initialOffsetTime);
    process.stdout.write(`${timestampLabel(new Date())}: verification process is started\n`);
    const status = await runVerification(
      client,
      options,
      partitions,
      brokersById,
      partitionsByBroker,
      initialOffsets,
      abortController.signal,
    );
    if (status !== 0) {
      process.exitCode = status;
    }
  } finally {
    process.off('SIGINT', handleSigint);
    process.off('SIGTERM', handleSigterm);
    client.disconnect();
  }
}

void main().catch((cause: unknown) => {
  process.stderr.write(`${errorMessage(cause)}\n`);
  process.exitCode = 1;
});
