#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import { kafkaErrorNames, transactionalIdNotFound } from '../protocol/error-codes.js';
import type { KafkaDescribeProducersPartition, KafkaDescribeProducersTopic, KafkaDescribedProducer } from '../protocol/describe-producers.js';
import type { KafkaDescribeTransactionState, KafkaListedTransaction } from '../protocol/transaction-admin.js';
import { kafkaPlatformVersion } from '../version.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    'transactional-id': { type: 'string' },
    'transactional-id-pattern': { type: 'string' },
    'duration-filter': { type: 'string' },
    'state-filter': { type: 'string', multiple: true },
    'producer-id-filter': { type: 'string', multiple: true },
    topic: { type: 'string' },
    partition: { type: 'string' },
    'broker-id': { type: 'string' },
    'max-transaction-timeout': { type: 'string' },
    'start-offset': { type: 'string' },
    'producer-id': { type: 'string' },
    'producer-epoch': { type: 'string' },
    'coordinator-epoch': { type: 'string' },
    help: { type: 'boolean', short: 'h', default: false },
    version: { type: 'boolean', short: 'v', default: false },
  },
  allowPositionals: true,
});

type Action = 'list' | 'describe' | 'describe-producers' | 'find-hanging' | 'abort' |
  'forceTerminateTransaction';

interface TopicPartitionRef {
  readonly topic: string;
  readonly partition: number;
  readonly replicas: readonly number[];
}

interface OpenTransaction {
  readonly topic: string;
  readonly partition: number;
  readonly producer: KafkaDescribedProducer;
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  if (parsed.values.version) {
    process.stdout.write(`${kafkaPlatformVersion}\n`);
    return;
  }
  const action = parseAction();
  validateActionOptions(action);
  const bootstrapServers = parseBootstrapServers();
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = new KafkaClient({
    brokers: bootstrapServers,
    ...connectionOptions,
    clientId: 'kafka-transactions',
    enableMetricsPush: false,
  });
  try {
    await executeAction(client, action);
  } finally {
    client.disconnect();
  }
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-transactions --bootstrap-server <host:port> [--command-config <path>] <command> [options]\n\n' +
    'Example:\n' +
    '  kafka-transactions --bootstrap-server localhost:9092 list\n\n' +
    'Inspect Kafka transaction state, find hanging transactions, or terminate a\n' +
    'transaction explicitly.\n\n' +
    'Commands:\n' +
    '  list                         List active transactions\n' +
    '  describe                     Describe a transactional ID\n' +
    '  describe-producers           Inspect producer state for a partition\n' +
    '  find-hanging                 Find long-running transactions\n' +
    '  abort                        Abort a transaction for a partition\n' +
    '  forceTerminateTransaction    Terminate a transaction by transactional ID\n\n' +
    'Options:\n' +
    '  --transactional-id <id>       Transactional ID for describe or termination\n' +
    '  --transactional-id-pattern <regex>  Filter list by transactional ID\n' +
    '  --duration-filter <ms>        List transactions running longer than this duration\n' +
    '  --state-filter <state>        Filter by transaction state (repeatable)\n' +
    '  --producer-id-filter <id>     Filter by producer ID (repeatable)\n' +
    '  --topic <name>                Topic for producer inspection, search, or abort\n' +
    '  --partition <id>              Partition for producer inspection or abort\n' +
    '  --broker-id <id>              Replica broker for producer inspection or search\n' +
    '  --max-transaction-timeout <minutes>  Hanging-search age limit (default 15)\n' +
    '  --start-offset <offset>       Identify an open transaction for abort\n' +
    '  --producer-id <id>            Producer identity for abort on older brokers\n' +
    '  --producer-epoch <epoch>      Producer epoch for abort on older brokers\n' +
    '  --coordinator-epoch <epoch>   Coordinator epoch for abort on older brokers\n' +
    '  --command-config <path>       Kafka client TLS and SASL properties\n' +
    '  -h, --help                    Show this help\n' +
    '  -v, --version                 Print the installed version\n',
  );
}

function parseAction(): Action {
  const positionals = parsed.positionals;
  if (positionals.length !== 1) {
    throw new KafkaProtocolError('Choose one transaction command: list, describe, describe-producers, find-hanging, abort, or forceTerminateTransaction');
  }
  const command = positionals[0]!;
  if (command === 'force-terminate') {
    return 'forceTerminateTransaction';
  }
  if (['list', 'describe', 'describe-producers', 'find-hanging', 'abort', 'forceTerminateTransaction'].includes(command)) {
    return command as Action;
  }
  throw new KafkaProtocolError(`Unknown kafka-transactions command '${command}'`);
}

function validateActionOptions(action: Action): void {
  const allowedByAction: Record<Action, readonly string[]> = {
    list: ['transactional-id-pattern', 'duration-filter', 'state-filter', 'producer-id-filter'],
    describe: ['transactional-id'],
    'describe-producers': ['topic', 'partition', 'broker-id'],
    'find-hanging': ['topic', 'partition', 'broker-id', 'max-transaction-timeout'],
    abort: ['topic', 'partition', 'start-offset', 'producer-id', 'producer-epoch', 'coordinator-epoch'],
    forceTerminateTransaction: ['transactional-id'],
  };
  const allowed = new Set(allowedByAction[action]);
  for (const [name, value] of Object.entries(parsed.values)) {
    if (name === 'bootstrap-server' || name === 'command-config' || name === 'help' || name === 'version' ||
      !isProvided(value)) {
      continue;
    }
    if (!allowed.has(name)) {
      throw new KafkaProtocolError(`--${name} is not valid with ${action}`);
    }
  }
  if (!parsed.values['bootstrap-server'] || parsed.values['bootstrap-server']!.length === 0) {
    throw new KafkaProtocolError('kafka-transactions requires --bootstrap-server');
  }
  if (action === 'describe' || action === 'forceTerminateTransaction') {
    if (!parsed.values['transactional-id']) {
      throw new KafkaProtocolError(`${action} requires --transactional-id`);
    }
  }
  if (action === 'describe-producers' || action === 'abort') {
    requireTopicPartition();
  }
  if (action === 'find-hanging') {
    validateHangingOptions();
  }
  if (action === 'list') {
    validateListOptions();
  }
  if (action === 'describe-producers') {
    if (parsed.values['broker-id'] !== undefined) {
      parseInt32(parsed.values['broker-id']!, '--broker-id', 0);
    }
  }
  if (action === 'abort') {
    validateAbortOptions();
  }
}

function validateListOptions(): void {
  const values = parsed.values;
  if (values['duration-filter'] !== undefined) {
    parseInt64(values['duration-filter'], '--duration-filter', true);
  }
  (values['producer-id-filter'] ?? []).forEach((value) => parseInt64(value, '--producer-id-filter'));
  if ((values['state-filter'] ?? []).some((state) => state.length === 0)) {
    throw new KafkaProtocolError('--state-filter values must not be empty');
  }
}

function validateHangingOptions(): void {
  const values = parsed.values;
  if (!values.topic && values['broker-id'] === undefined) {
    throw new KafkaProtocolError('find-hanging requires either --topic or --broker-id');
  }
  if (values.partition !== undefined && !values.topic) {
    throw new KafkaProtocolError('--partition requires --topic with find-hanging');
  }
  if (values.partition !== undefined) {
    parseInt32(values.partition, '--partition', 0);
  }
  if (values['broker-id'] !== undefined) {
    parseInt32(values['broker-id'], '--broker-id', 0);
  }
  if (values['max-transaction-timeout'] !== undefined) {
    parseInt32(values['max-transaction-timeout'], '--max-transaction-timeout', 0);
  }
}

function validateAbortOptions(): void {
  const values = parsed.values;
  const identityOptions = [values['producer-id'], values['producer-epoch'], values['coordinator-epoch']];
  if (values['start-offset'] !== undefined) {
    if (identityOptions.some((value) => value !== undefined)) {
      throw new KafkaProtocolError('--start-offset cannot be combined with producer identity options');
    }
    parseInt64(values['start-offset'], '--start-offset');
    return;
  }
  if (identityOptions.some((value) => value === undefined)) {
    throw new KafkaProtocolError('abort requires --start-offset or all of --producer-id, --producer-epoch, and --coordinator-epoch');
  }
  parseInt64(values['producer-id']!, '--producer-id');
  parseInt32(values['producer-epoch']!, '--producer-epoch', 0, 0x7fff);
  parseInt32(values['coordinator-epoch']!, '--coordinator-epoch', -0x8000_0000);
}

function requireTopicPartition(): void {
  if (!parsed.values.topic || parsed.values.partition === undefined) {
    throw new KafkaProtocolError('This command requires both --topic and --partition');
  }
  parseInt32(parsed.values.partition, '--partition', 0);
}

function isProvided(value: unknown): boolean {
  if (value === undefined || value === false) {
    return false;
  }
  return Array.isArray(value) ? value.length > 0 : true;
}

function parseInt32(value: string, option: string, minimum: number, maximum = 0x7fff_ffff): number {
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError(`${option} must be an integer`);
  }
  const parsedValue = Number(value);
  if (!Number.isSafeInteger(parsedValue) || parsedValue < minimum || parsedValue > maximum) {
    throw new KafkaProtocolError(`${option} is outside its supported range`);
  }
  return parsedValue;
}

function parseInt64(value: string, option: string, allowNegative = false): bigint {
  let parsedValue: bigint;
  try {
    parsedValue = BigInt(value);
  } catch (cause) {
    throw new KafkaProtocolError(`${option} must be an integer`, { cause });
  }
  if (parsedValue > 0x7fff_ffff_ffff_ffffn || parsedValue < (allowNegative ? -0x8000_0000_0000_0000n : 0n)) {
    throw new KafkaProtocolError(`${option} is outside its supported INT64 range`);
  }
  return parsedValue;
}

function parseBootstrapServers(): string[] {
  const values = parsed.values['bootstrap-server'] ?? [];
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0 || addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('--bootstrap-server must include at least one broker address');
  }
  const normalized = new Set<string>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    normalized.add(`${host}:${parsedAddress.port}`);
  }
  return [...normalized];
}

async function executeAction(client: KafkaClient, action: Action): Promise<void> {
  if (action === 'list') {
    await listTransactions(client);
  } else if (action === 'describe') {
    await describeTransaction(client);
  } else if (action === 'describe-producers') {
    await describeProducers(client);
  } else if (action === 'find-hanging') {
    await findHangingTransactions(client);
  } else if (action === 'abort') {
    await abortTransaction(client);
  } else {
    await forceTerminateTransaction(client);
  }
}

async function listTransactions(client: KafkaClient): Promise<void> {
  const values = parsed.values;
  const response = await client.admin.transactions.listTransactions({
    ...(values['state-filter'] === undefined ? {} : { stateFilters: values['state-filter'] }),
    ...(values['producer-id-filter'] === undefined ? {} : {
      producerIdFilters: values['producer-id-filter'].map((value) => parseInt64(value, '--producer-id-filter')),
    }),
    ...(values['duration-filter'] === undefined ? {} : {
      durationFilterMs: parseInt64(values['duration-filter'], '--duration-filter', true),
    }),
    ...(values['transactional-id-pattern'] === undefined ? {} : {
      transactionalIdPattern: values['transactional-id-pattern'],
    }),
  });
  if (response.unknownStateFilters.length > 0) {
    throw new KafkaProtocolError(`Kafka does not recognize transaction states: ${response.unknownStateFilters.join(', ')}`);
  }
  printTable(
    ['TransactionalId', 'ProducerId', 'TransactionState'],
    response.transactionStates.map(formatListedTransaction),
  );
}

function formatListedTransaction(transaction: KafkaListedTransaction): readonly string[] {
  return [transaction.transactionalId, transaction.producerId.toString(), transaction.transactionState];
}

async function describeTransaction(client: KafkaClient): Promise<void> {
  const transactionalId = parsed.values['transactional-id']!;
  const response = await client.admin.transactions.describeTransactions({ transactionalIds: [transactionalId] });
  const state = response.transactionStates.find((candidate) => candidate.transactionalId === transactionalId);
  if (!state) {
    throw new KafkaProtocolError(`DescribeTransactions response omitted ${transactionalId}`);
  }
  throwOnTransactionStateError(state);
  const started = state.transactionStartTimeMs >= 0n ? state.transactionStartTimeMs.toString() : 'None';
  const duration = state.transactionStartTimeMs >= 0n
    ? (BigInt(Date.now()) - state.transactionStartTimeMs).toString()
    : 'None';
  printTable(['TransactionalId', 'ProducerId', 'ProducerEpoch', 'TransactionState', 'TimeoutMs', 'StartTimeMs', 'DurationMs', 'TopicPartitions'], [[
    state.transactionalId,
    state.producerId.toString(),
    String(state.producerEpoch),
    state.transactionState,
    String(state.transactionTimeoutMs),
    started,
    duration,
    formatTopicPartitions(state.topics),
  ]]);
}

function throwOnTransactionStateError(state: KafkaDescribeTransactionState): void {
  if (state.errorCode === 0) {
    return;
  }
  const errorName = kafkaErrorNames.get(state.errorCode) ?? `Kafka error ${state.errorCode}`;
  throw new KafkaBrokerError(state.errorCode, `Kafka DescribeTransactions failed: ${errorName}`);
}

function formatTopicPartitions(topics: KafkaDescribeTransactionState['topics']): string {
  return topics.flatMap((topic) => topic.partitions.map((partition) => `${topic.name}(${partition})`)).join(',');
}

async function describeProducers(client: KafkaClient): Promise<void> {
  const topic = parsed.values.topic!;
  const partition = parseInt32(parsed.values.partition!, '--partition', 0);
  const brokerId = parsed.values['broker-id'] === undefined
    ? undefined
    : parseInt32(parsed.values['broker-id'], '--broker-id', 0);
  const response = await client.admin.topics.describeProducers({
    topics: [{ name: topic, partitionIndexes: [partition] }],
    ...(brokerId === undefined ? {} : { brokerId }),
  });
  const result = findProducerPartition(response.topics, topic, partition);
  throwOnPartitionError(result, topic, partition);
  printProducerRows(result.activeProducers);
}

function findProducerPartition(
  topics: readonly { readonly name: string; readonly partitions: readonly KafkaDescribeProducersPartition[] }[],
  topicName: string,
  partitionIndex: number,
): KafkaDescribeProducersPartition {
  const topic = topics.find(({ name }) => name === topicName);
  const partition = topic?.partitions.find(({ partitionIndex: index }) => index === partitionIndex);
  if (!partition) {
    throw new KafkaProtocolError(`DescribeProducers response omitted ${topicName} partition ${partitionIndex}`);
  }
  return partition;
}

function throwOnPartitionError(result: KafkaDescribeProducersPartition, topic: string, partition: number): void {
  if (result.errorCode === 0) {
    return;
  }
  const errorName = kafkaErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
  throw new KafkaBrokerError(result.errorCode, `Kafka could not inspect ${topic} partition ${partition}: ${result.errorMessage ?? errorName}`, {
    topic,
    partition,
  });
}

function printProducerRows(producers: readonly KafkaDescribedProducer[]): void {
  printTable(
    ['ProducerId', 'ProducerEpoch', 'CoordinatorEpoch', 'LastSequence', 'LastTimestamp', 'CurrentTransactionStartOffset'],
    producers.map((producer) => [
      producer.producerId.toString(),
      String(producer.producerEpoch),
      String(producer.coordinatorEpoch),
      String(producer.lastSequence),
      producer.lastTimestamp.toString(),
      producer.currentTxnStartOffset < 0n ? 'None' : producer.currentTxnStartOffset.toString(),
    ]),
  );
}

async function findHangingTransactions(client: KafkaClient): Promise<void> {
  const options = {
    ...(parsed.values.topic === undefined ? {} : { topic: parsed.values.topic }),
    ...(parsed.values.partition === undefined ? {} : {
      partition: parseInt32(parsed.values.partition, '--partition', 0),
    }),
    ...(parsed.values['broker-id'] === undefined ? {} : {
      brokerId: parseInt32(parsed.values['broker-id'], '--broker-id', 0),
    }),
  };
  const timeoutMinutes = parsed.values['max-transaction-timeout'] === undefined
    ? 15
    : parseInt32(parsed.values['max-transaction-timeout'], '--max-transaction-timeout', 0);
  const thresholdMs = BigInt(timeoutMinutes) * 60_000n;
  const partitions = await collectTopicPartitions(client, options);
  const candidates = await collectOpenTransactions(client, partitions, options.brokerId, thresholdMs);
  const hanging = await filterHangingTransactions(client, candidates);
  const now = BigInt(Date.now());
  printTable(
    ['Topic', 'Partition', 'ProducerId', 'ProducerEpoch', 'CoordinatorEpoch', 'StartOffset', 'LastTimestamp', 'Duration(min)'],
    hanging.map(({ topic, partition, producer }) => [
      topic,
      String(partition),
      producer.producerId.toString(),
      String(producer.producerEpoch),
      String(producer.coordinatorEpoch),
      producer.currentTxnStartOffset.toString(),
      producer.lastTimestamp.toString(),
      ((now - producer.lastTimestamp) / 60_000n).toString(),
    ]),
  );
}

async function collectTopicPartitions(
  client: KafkaClient,
  options: { readonly topic?: string; readonly partition?: number; readonly brokerId?: number },
): Promise<TopicPartitionRef[]> {
  const result = new Map<string, TopicPartitionRef>();
  let cursor: { readonly topicName: string; readonly partitionIndex: number } | null = null;
  const seenCursors = new Set<string>();
  do {
    const page = await client.admin.topics.describeTopicPartitions({
      responsePartitionLimit: 2_000,
      ...(options.topic === undefined ? {} : { topics: [options.topic] }),
      ...(cursor === null ? {} : { cursor }),
    });
    for (const topic of page.topics) {
      if (topic.name === null) {
        continue;
      }
      if (topic.errorCode !== 0) {
        throwOnKafkaError(topic.errorCode, `Kafka could not describe topic ${topic.name}`, topic.name);
      }
      for (const partition of topic.partitions) {
        if (partition.errorCode !== 0) {
          throwOnKafkaError(partition.errorCode, `Kafka could not describe ${topic.name} partition ${partition.partitionIndex}`, topic.name, partition.partitionIndex);
        }
        if (options.partition !== undefined && partition.partitionIndex !== options.partition) {
          continue;
        }
        if (options.brokerId !== undefined && !partition.replicaNodes.includes(options.brokerId)) {
          continue;
        }
        const reference = { topic: topic.name, partition: partition.partitionIndex, replicas: partition.replicaNodes };
        result.set(`${topic.name}\u0000${partition.partitionIndex}`, reference);
      }
    }
    cursor = page.nextCursor;
    if (cursor !== null) {
      const cursorKey = `${cursor.topicName}\u0000${cursor.partitionIndex}`;
      if (seenCursors.has(cursorKey)) {
        throw new KafkaProtocolError('DescribeTopicPartitions pagination repeated a cursor');
      }
      seenCursors.add(cursorKey);
    }
  } while (cursor !== null);
  return [...result.values()].sort((left, right) =>
    left.topic.localeCompare(right.topic) || left.partition - right.partition);
}

async function collectOpenTransactions(
  client: KafkaClient,
  partitions: readonly TopicPartitionRef[],
  brokerId: number | undefined,
  thresholdMs: bigint,
): Promise<OpenTransaction[]> {
  const candidates: OpenTransaction[] = [];
  const now = BigInt(Date.now());
  for (const batch of chunk(partitions, 500)) {
    const topicPartitions = groupPartitionsByTopic(batch);
    const response = await client.admin.topics.describeProducers({
      topics: topicPartitions,
      ...(brokerId === undefined ? {} : { brokerId }),
    });
    candidates.push(...collectStaleOpenTransactions(response.topics, thresholdMs, now));
  }
  return candidates;
}

function collectStaleOpenTransactions(
  topics: readonly KafkaDescribeProducersTopic[],
  thresholdMs: bigint,
  now: bigint,
): OpenTransaction[] {
  return topics.flatMap((topic) => topic.partitions.flatMap((partition) => {
    throwOnPartitionError(partition, topic.name, partition.partitionIndex);
    return partition.activeProducers
      .filter((producer) => producer.currentTxnStartOffset >= 0n && now - producer.lastTimestamp > thresholdMs)
      .map((producer) => ({ topic: topic.name, partition: partition.partitionIndex, producer }));
  }));
}

function chunk<Value>(values: readonly Value[], size: number): Value[][] {
  const chunks: Value[][] = [];
  for (let index = 0; index < values.length; index += size) {
    chunks.push(values.slice(index, index + size));
  }
  return chunks;
}

function groupPartitionsByTopic(partitions: readonly TopicPartitionRef[]): {
  readonly name: string;
  readonly partitionIndexes: readonly number[];
}[] {
  const grouped = new Map<string, Set<number>>();
  for (const partition of partitions) {
    const indexes = grouped.get(partition.topic) ?? new Set<number>();
    indexes.add(partition.partition);
    grouped.set(partition.topic, indexes);
  }
  return [...grouped].map(([name, indexes]) => ({ name, partitionIndexes: [...indexes] }));
}

async function filterHangingTransactions(
  client: KafkaClient,
  candidates: readonly OpenTransaction[],
): Promise<OpenTransaction[]> {
  if (candidates.length === 0) {
    return [];
  }
  const producerIds = [...new Set(candidates.map(({ producer }) => producer.producerId))];
  const listings = await client.admin.transactions.listTransactions({ producerIdFilters: producerIds });
  const transactionIdByProducer = new Map(listings.transactionStates.map((transaction) =>
    [transaction.producerId, transaction.transactionalId]));
  const transactionalIds = [...new Set(transactionIdByProducer.values())];
  const described = transactionalIds.length === 0
    ? []
    : (await client.admin.transactions.describeTransactions({ transactionalIds })).transactionStates;
  const descriptions = new Map(described.map((state) => [state.transactionalId, state]));
  return candidates.filter((candidate) => isHangingTransaction(candidate, transactionIdByProducer, descriptions));
}

function isHangingTransaction(
  candidate: OpenTransaction,
  transactionIdByProducer: ReadonlyMap<bigint, string>,
  descriptions: ReadonlyMap<string, KafkaDescribeTransactionState>,
): boolean {
  const transactionalId = transactionIdByProducer.get(candidate.producer.producerId);
  if (transactionalId === undefined) {
    return true;
  }
  const description = descriptions.get(transactionalId);
  if (description === undefined || description.errorCode === transactionalIdNotFound) {
    return true;
  }
  throwOnTransactionStateError(description);
  return !description.topics.some((topic) => topic.name === candidate.topic &&
    topic.partitions.includes(candidate.partition));
}

async function abortTransaction(client: KafkaClient): Promise<void> {
  const topic = parsed.values.topic!;
  const partition = parseInt32(parsed.values.partition!, '--partition', 0);
  const values = parsed.values;
  let producerId: bigint;
  let producerEpoch: number;
  let coordinatorEpoch: number;
  if (values['start-offset'] !== undefined) {
    const startOffset = parseInt64(values['start-offset'], '--start-offset');
    const response = await client.admin.topics.describeProducers({
      topics: [{ name: topic, partitionIndexes: [partition] }],
    });
    const result = findProducerPartition(response.topics, topic, partition);
    throwOnPartitionError(result, topic, partition);
    const producer = result.activeProducers.find(({ currentTxnStartOffset }) => currentTxnStartOffset === startOffset);
    if (!producer) {
      throw new KafkaProtocolError(`No open transaction starts at offset ${startOffset} on ${topic} partition ${partition}`);
    }
    producerId = producer.producerId;
    producerEpoch = producer.producerEpoch;
    coordinatorEpoch = Math.max(0, producer.coordinatorEpoch);
  } else {
    producerId = parseInt64(values['producer-id']!, '--producer-id');
    producerEpoch = parseInt32(values['producer-epoch']!, '--producer-epoch', 0, 0x7fff);
    coordinatorEpoch = Math.max(0, parseInt32(values['coordinator-epoch']!, '--coordinator-epoch', -0x8000_0000));
  }
  await client.admin.transactions.abortTransaction({ topic, partition, producerId, producerEpoch, coordinatorEpoch });
  process.stdout.write(`Aborted transaction on ${topic} partition ${partition}\n`);
}

async function forceTerminateTransaction(client: KafkaClient): Promise<void> {
  const transactionalId = parsed.values['transactional-id']!;
  await client.admin.transactions.forceTerminateTransaction(transactionalId);
  process.stdout.write(`Terminated transaction ${transactionalId}\n`);
}

function throwOnKafkaError(errorCode: number, message: string, topic?: string, partition?: number): void {
  if (errorCode === 0) {
    return;
  }
  const errorName = kafkaErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
  throw new KafkaBrokerError(errorCode, `${message}: ${errorName}`, {
    ...(topic === undefined ? {} : { topic }),
    ...(partition === undefined ? {} : { partition }),
  });
}

function printTable(headers: readonly string[], rows: readonly (readonly string[])[]): void {
  const normalizedRows = rows.map((row) => row.map(sanitizeColumn));
  const widths = headers.map((header, index) => Math.max(
    header.length,
    ...normalizedRows.map((row) => (row[index] ?? '').length),
  ));
  const formatRow = (row: readonly string[]): string => row
    .map((value, index) => value.padEnd(widths[index]!))
    .join('  ')
    .trimEnd();
  process.stdout.write(`${formatRow(headers)}\n`);
  process.stdout.write(`${widths.map((width) => '-'.repeat(width)).join('  ')}\n`);
  for (const row of normalizedRows) {
    process.stdout.write(`${formatRow(row)}\n`);
  }
}

function sanitizeColumn(value: string): string {
  return value.replace(/[\t\r\n]/gu, ' ');
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
