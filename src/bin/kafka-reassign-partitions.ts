#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { isAbsolute } from 'node:path';
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress, type KafkaBrokerAddress } from '../client/index.js';
import { KafkaProtocolError } from '../errors.js';
import { kafkaErrorNames, replicaNotAvailable } from '../protocol/error-codes.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import type { KafkaDescribeLogDirsRequestTopic } from '../protocol/log-dirs.js';
import type { KafkaListPartitionReassignmentsResponse } from '../protocol/partition-reassignments.js';
import type { KafkaBroker, KafkaMetadata, KafkaPartitionMetadata } from '../protocol/metadata.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'bootstrap-controller': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    list: { type: 'boolean', default: false },
    generate: { type: 'boolean', default: false },
    execute: { type: 'boolean', default: false },
    verify: { type: 'boolean', default: false },
    cancel: { type: 'boolean', default: false },
    'reassignment-json-file': { type: 'string' },
    'topics-to-move-json-file': { type: 'string' },
    'broker-list': { type: 'string' },
    'disable-rack-aware': { type: 'boolean', default: false },
    'disallow-replication-factor-change': { type: 'boolean', default: false },
    additional: { type: 'boolean', default: false },
    'dry-run': { type: 'boolean', default: false },
    throttle: { type: 'string' },
    'replica-alter-log-dirs-throttle': { type: 'string' },
    timeout: { type: 'string' },
    'preserve-throttles': { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

type Action = 'list' | 'generate' | 'execute' | 'verify' | 'cancel';

interface ReassignmentPartition {
  readonly topic: string;
  readonly partition: number;
  readonly replicas: readonly number[];
  readonly logDirs?: readonly string[];
}

interface ReassignmentPlan {
  readonly version: 1;
  readonly partitions: readonly ReassignmentPartition[];
}

interface TopicMoveRequest {
  readonly version: 1;
  readonly topics: readonly string[];
}

interface ReplicaLogDirectoryState {
  readonly currentDirectory?: string;
  readonly futureDirectory?: string;
}

interface PartitionMove {
  readonly sources: Set<number>;
  readonly destinations: Set<number>;
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  if (parsed.positionals.length > 0) {
    throw new KafkaProtocolError('kafka-reassign-partitions does not accept positional arguments');
  }
  const action = parseAction();
  validateActionOptions(action);
  const bootstrap = parseBootstrapAddresses(
    parsed.values['bootstrap-server'] ?? [],
    parsed.values['bootstrap-controller'] ?? [],
  );
  if (bootstrap.kind === 'controllers' && action !== 'list' && action !== 'cancel') {
    throw new KafkaProtocolError('--bootstrap-controller supports --list and --cancel');
  }
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = new KafkaClient({
    ...(bootstrap.kind === 'brokers' ? { brokers: bootstrap.addresses } : { controllers: bootstrap.addresses }),
    ...connectionOptions,
    clientId: 'reassign-partitions-tool',
    enableMetricsPush: false,
  });
  try {
    await runAction(client, action);
  } finally {
    client.disconnect();
  }
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-reassign-partitions --bootstrap-server <host:port> [action] [options]\n\n' +
    'Example:\n' +
    '  kafka-reassign-partitions --bootstrap-server localhost:9092 --list\n\n' +
    'Generate, execute, inspect, verify, or cancel partition reassignment plans.\n\n' +
    'Actions:\n' +
    '  --list                            Show active partition reassignments\n' +
    '  --generate                        Generate a rack-aware plan\n' +
    '  --execute                         Apply a plan from JSON\n' +
    '  --verify                          Check a plan against current assignments\n' +
    '  --cancel                          Cancel a plan from JSON\n\n' +
    'Options:\n' +
    '  --bootstrap-server <address>       Broker address (repeat or comma-separated)\n' +
    '  --bootstrap-controller <address>   Controller address (repeat or comma-separated)\n' +
    '  --command-config <path>            Kafka client connection properties\n' +
    '  --topics-to-move-json-file <path>  Topics JSON used with --generate\n' +
    '  --broker-list <ids>                Target broker IDs used with --generate\n' +
    '  --reassignment-json-file <path>    Reassignment plan used by --execute, --verify, or --cancel\n' +
    '  --disable-rack-aware                Generate placement without rack grouping\n' +
    '  --disallow-replication-factor-change  Keep each partition replica count unchanged\n' +
    '  --additional                       Add plan partitions while other reassignments run\n' +
    '  --dry-run                          Show the proposed change without applying it\n' +
    '  --throttle <bytes-per-second>       Limit inter-broker replica movement\n' +
    '  --replica-alter-log-dirs-throttle <bytes-per-second>  Limit log directory moves\n' +
    '  --timeout <milliseconds>            Wait limit for replica directory moves (default: 10000)\n' +
    '  --preserve-throttles                Keep throttle configs after verification or cancellation\n' +
    '  --version                          Print the installed version\n' +
    '  -h, --help                         Show this help\n',
  );
}

function parseAction(): Action {
  const actions = (['list', 'generate', 'execute', 'verify', 'cancel'] as const)
    .filter((action) => parsed.values[action]);
  if (actions.length !== 1) {
    throw new KafkaProtocolError('Choose exactly one of --list, --generate, --execute, --verify, or --cancel');
  }
  return actions[0]!;
}

function validateActionOptions(action: Action): void {
  const allowedByAction: Readonly<Record<Action, readonly string[]>> = {
    list: [],
    generate: ['topics-to-move-json-file', 'broker-list', 'disable-rack-aware'],
    execute: ['reassignment-json-file', 'disallow-replication-factor-change', 'additional', 'dry-run', 'throttle', 'replica-alter-log-dirs-throttle', 'timeout'],
    verify: ['reassignment-json-file', 'preserve-throttles'],
    cancel: ['reassignment-json-file', 'preserve-throttles', 'timeout'],
  };
  const allowed = new Set(allowedByAction[action]);
  for (const [name, value] of Object.entries(parsed.values)) {
    if (name === 'bootstrap-server' || name === 'bootstrap-controller' || name === 'command-config' ||
      name === 'list' || name === 'generate' || name === 'execute' || name === 'verify' || name === 'cancel' ||
      name === 'help' || !isProvided(value)) {
      continue;
    }
    if (!allowed.has(name)) {
      throw new KafkaProtocolError(`--${name} is not valid with --${action}`);
    }
  }
  if (action === 'generate') {
    if (!parsed.values['topics-to-move-json-file'] || !parsed.values['broker-list']) {
      throw new KafkaProtocolError('--generate requires --topics-to-move-json-file and --broker-list');
    }
  }
  if (action === 'execute' || action === 'verify' || action === 'cancel') {
    if (!parsed.values['reassignment-json-file']) {
      throw new KafkaProtocolError(`--${action} requires --reassignment-json-file`);
    }
  }
}

function isProvided(value: unknown): boolean {
  if (Array.isArray(value)) {
    return value.length > 0;
  }
  return value !== undefined && value !== false;
}

function parseBootstrapAddresses(
  brokerValues: readonly string[],
  controllerValues: readonly string[],
): { readonly kind: 'brokers' | 'controllers'; readonly addresses: readonly string[] } {
  if (brokerValues.length > 0 && controllerValues.length > 0) {
    throw new KafkaProtocolError('Choose one of --bootstrap-server or --bootstrap-controller');
  }
  const kind = controllerValues.length > 0 ? 'controllers' : 'brokers';
  const values = kind === 'controllers' ? controllerValues : brokerValues;
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0 || addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('kafka-reassign-partitions requires --bootstrap-server or --bootstrap-controller');
  }
  const normalized = new Map<string, KafkaBrokerAddress>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    normalized.set(`${host}:${parsedAddress.port}`, parsedAddress);
  }
  return { kind, addresses: [...normalized.keys()] };
}

async function runAction(client: KafkaClient, action: Action): Promise<void> {
  switch (action) {
    case 'list':
      await listReassignments(client);
      return;
    case 'generate':
      await generateAssignment(client);
      return;
    case 'execute':
      await executeAssignment(client);
      return;
    case 'verify':
      await verifyAssignment(client);
      return;
    case 'cancel':
      await cancelAssignment(client);
      return;
  }
}

async function listReassignments(client: KafkaClient): Promise<void> {
  const response = await client.admin.topics.listPartitionReassignments();
  const partitions = response.topics.flatMap(({ name, partitions: topicPartitions }) =>
    topicPartitions.map((partition) => ({
      topic: name,
      partition: partition.partitionIndex,
      replicas: partition.replicas,
      adding_replicas: partition.addingReplicas,
      removing_replicas: partition.removingReplicas,
    })));
  partitions.sort(comparePartitions);
  process.stdout.write(`${JSON.stringify({ version: 1, partitions }, null, 2)}\n`);
}

async function generateAssignment(client: KafkaClient): Promise<void> {
  const topicsRequest = parseTopicMoveRequest(await readJsonFile(parsed.values['topics-to-move-json-file']!));
  const brokerIds = parseBrokerIds(parsed.values['broker-list']!);
  const metadata = await client.fetchMetadata(topicsRequest.topics);
  const current = readCurrentAssignments(metadata, topicsRequest.topics);
  const brokers = selectTargetBrokers(metadata.brokers, brokerIds);
  const proposed = placeReplicas(current, brokers, parsed.values['disable-rack-aware']);
  const currentWithDirectories = await includeCurrentLogDirectories(client, current);
  process.stdout.write(`Current partition replica assignment\n${formatPlan(currentWithDirectories)}\n\n`);
  process.stdout.write(`Proposed partition reassignment configuration\n${formatPlan(proposed)}\n`);
}

async function executeAssignment(client: KafkaClient): Promise<void> {
  const plan = parseReassignmentPlan(await readJsonFile(parsed.values['reassignment-json-file']!));
  const topicNames = uniqueTopicNames(plan.partitions);
  const metadata = await client.fetchMetadata(topicNames);
  const current = readCurrentAssignments(metadata, topicNames, plan.partitions);
  const currentWithDirectories = await includeCurrentLogDirectories(client, current);
  validateTargetBrokers(metadata.brokers, plan.partitions);
  validateReplicationFactor(plan.partitions, current, parsed.values['disallow-replication-factor-change']);
  const existing = await client.admin.topics.listPartitionReassignments();
  const activeCount = existing.topics.reduce((count, topic) => count + topic.partitions.length, 0);
  if (activeCount > 0 && !parsed.values.additional) {
    throw new KafkaProtocolError('Active partition reassignments exist; pass --additional to add this plan');
  }
  const timeoutMs = parseTimeout(parsed.values.timeout);
  const interBrokerThrottle = parseThrottle(parsed.values.throttle, '--throttle');
  const logDirThrottle = parseThrottle(
    parsed.values['replica-alter-log-dirs-throttle'],
    '--replica-alter-log-dirs-throttle',
  );
  process.stdout.write(`Current partition replica assignment\n${formatPlan(currentWithDirectories)}\n`);
  if (parsed.values['dry-run']) {
    process.stdout.write(`Proposed partition reassignment configuration\n${formatPlan(plan.partitions)}\n`);
    process.stdout.write('Dry run finished; no reassignment was submitted.\n');
    return;
  }
  if (interBrokerThrottle !== undefined || logDirThrottle !== undefined) {
    process.stdout.write('Run --verify periodically until the reassignment completes so temporary throttle configs can be cleared.\n');
    if (interBrokerThrottle !== undefined) {
      await configureInterBrokerThrottle(client, existing, plan.partitions, current, interBrokerThrottle);
      process.stdout.write(`The inter-broker throttle limit was set to ${interBrokerThrottle} B/s\n`);
    }
    if (logDirThrottle !== undefined) {
      await configureLogDirThrottle(client, plan.partitions, logDirThrottle);
      process.stdout.write(`The replica-alter-dir throttle limit was set to ${logDirThrottle} B/s\n`);
    }
  }
  const response = await client.admin.topics.alterPartitionReassignments({
    topics: groupPlanPartitions(plan.partitions, (partition) => partition.replicas),
    ...(parsed.values['disallow-replication-factor-change'] ? { allowReplicationFactorChange: false } : {}),
  });
  reportAlterReassignmentResponse(response.responses);
  process.stdout.write(`Successfully started partition reassignment${plan.partitions.length === 1 ? '' : 's'} for ${plan.partitions.map(formatPartitionKey).join(',')}\n`);
  await startReplicaLogDirMoves(client, requestedLogDirectoryMoves(plan.partitions), timeoutMs);
}

async function verifyAssignment(client: KafkaClient): Promise<void> {
  const plan = parseReassignmentPlan(await readJsonFile(parsed.values['reassignment-json-file']!));
  const topicNames = uniqueTopicNames(plan.partitions);
  const [metadata, active] = await Promise.all([
    client.fetchMetadata(topicNames),
    client.admin.topics.listPartitionReassignments(),
  ]);
  const current = readCurrentAssignments(metadata, topicNames, plan.partitions);
  const activeByKey = new Map(active.topics.flatMap(({ name, partitions }) =>
    partitions.map((partition) => [partitionKey(name, partition.partitionIndex), partition] as const)));
  const logDirTargets = requestedLogDirectoryMoves(plan.partitions);
  const logDirStates = await readReplicaLogDirectoryStates(client, logDirTargets);
  let failed = false;
  let allTargetsComplete = true;
  process.stdout.write('Status of partition reassignment:\n');
  for (const partition of [...plan.partitions].sort(comparePartitions)) {
    const key = partitionKey(partition.topic, partition.partition);
    const ongoing = activeByKey.get(key);
    const present = current.find((candidate) => partitionKey(candidate.topic, candidate.partition) === key);
    let status: 'in progress' | 'completed' | 'not at the target assignment';
    if (ongoing) {
      status = 'in progress';
    } else if (present && sameReplicas(present.replicas, partition.replicas)) {
      status = 'completed';
    } else {
      status = 'not at the target assignment';
    }
    if (status === 'not at the target assignment') {
      failed = true;
      allTargetsComplete = false;
    } else if (status === 'in progress') {
      allTargetsComplete = false;
    }
    process.stdout.write(`Reassignment of partition [${partition.topic},${partition.partition}] is ${status}\n`);
    for (const move of logDirTargets.filter((candidate) =>
      candidate.topic === partition.topic && candidate.partition === partition.partition)) {
      const directoryState = logDirStates.get(replicaKey(move));
      let directoryStatus: 'in progress' | 'completed' | 'not at the target directory';
      if (directoryState?.futureDirectory === move.logDir) {
        directoryStatus = 'in progress';
      } else if (directoryState?.currentDirectory === move.logDir && directoryState.futureDirectory === undefined) {
        directoryStatus = 'completed';
      } else if (ongoing && directoryState === undefined) {
        directoryStatus = 'in progress';
      } else {
        directoryStatus = 'not at the target directory';
      }
      if (directoryStatus === 'not at the target directory') {
        failed = true;
        allTargetsComplete = false;
      } else if (directoryStatus === 'in progress') {
        allTargetsComplete = false;
      }
      process.stdout.write(`Reassignment of replica [${move.topic},${move.partition}] on broker ${move.brokerId} is ${directoryStatus}\n`);
    }
  }
  const activeCount = active.topics.reduce((count, topic) => count + topic.partitions.length, 0);
  if (allTargetsComplete && activeCount === 0 && !parsed.values['preserve-throttles']) {
    await clearAllThrottles(client, plan, metadata);
  }
  if (failed) {
    process.exitCode = 1;
  }
}

async function cancelAssignment(client: KafkaClient): Promise<void> {
  const plan = parseReassignmentPlan(await readJsonFile(parsed.values['reassignment-json-file']!));
  const active = await client.admin.topics.listPartitionReassignments({ topics: listPartitionsRequest(plan.partitions) });
  const activeKeys = new Set(active.topics.flatMap(({ name, partitions }) => partitions
    .filter(({ addingReplicas, removingReplicas }) => addingReplicas.length > 0 || removingReplicas.length > 0)
    .map(({ partitionIndex }) => partitionKey(name, partitionIndex))));
  const partitionsToCancel = plan.partitions.filter((partition) =>
    activeKeys.has(partitionKey(partition.topic, partition.partition)));
  if (partitionsToCancel.length === 0) {
    process.stdout.write('None of the specified partition reassignments are active.\n');
  } else {
    const response = await client.admin.topics.alterPartitionReassignments({
      topics: groupPlanPartitions(partitionsToCancel, () => null),
    });
    reportAlterReassignmentResponse(response.responses);
    process.stdout.write(`Successfully cancelled partition reassignment${partitionsToCancel.length === 1 ? '' : 's'} for ${partitionsToCancel.map(formatPartitionKey).join(',')}\n`);
  }
  const logDirTargets = requestedLogDirectoryMoves(plan.partitions);
  const logDirStates = await readReplicaLogDirectoryStates(client, logDirTargets);
  const returnMoves = logDirTargets.flatMap((move) => {
    const state = logDirStates.get(replicaKey(move));
    return state?.currentDirectory !== undefined && state.futureDirectory !== undefined
      ? [{ ...move, logDir: state.currentDirectory }]
      : [];
  });
  await startReplicaLogDirMoves(client, returnMoves, parseTimeout(parsed.values.timeout));
  if (!parsed.values['preserve-throttles']) {
    await clearAllThrottles(client, plan, await client.fetchMetadata());
  }
}

async function readJsonFile(path: string): Promise<unknown> {
  let contents: string;
  try {
    contents = await readFile(path, 'utf8');
  } catch (cause) {
    throw new KafkaProtocolError(`Could not read JSON file ${path}`, { cause });
  }
  try {
    return JSON.parse(contents) as unknown;
  } catch (cause) {
    throw new KafkaProtocolError(`JSON file ${path} contains invalid JSON`, { cause });
  }
}

function parseTopicMoveRequest(value: unknown): TopicMoveRequest {
  const root = objectValue(value, 'topics-to-move JSON');
  validatePlanVersion(root.version, 'topics-to-move JSON');
  if (!Array.isArray(root.topics) || root.topics.length === 0) {
    throw new KafkaProtocolError('topics-to-move JSON requires a non-empty topics array');
  }
  const topics = root.topics.map((item) => {
    const topic = objectValue(item, 'topics-to-move entry').topic;
    if (typeof topic !== 'string' || topic.length === 0) {
      throw new KafkaProtocolError('topics-to-move entries require a non-empty topic name');
    }
    return topic;
  });
  if (new Set(topics).size !== topics.length) {
    throw new KafkaProtocolError('topics-to-move JSON contains duplicate topic names');
  }
  return { version: 1, topics: [...topics].sort((left, right) => left.localeCompare(right)) };
}

function parseReassignmentPlan(value: unknown): ReassignmentPlan {
  const root = objectValue(value, 'reassignment JSON');
  validatePlanVersion(root.version, 'reassignment JSON');
  if (!Array.isArray(root.partitions) || root.partitions.length === 0) {
    throw new KafkaProtocolError('reassignment JSON requires a non-empty partitions array');
  }
  const seen = new Set<string>();
  const partitions = root.partitions.map((item) => {
    const entry = objectValue(item, 'reassignment partition');
    if (typeof entry.topic !== 'string' || entry.topic.length === 0) {
      throw new KafkaProtocolError('reassignment partitions require a non-empty topic name');
    }
    const partition = parseNonNegativeInt32(entry.partition, 'reassignment partition index');
    if (!Array.isArray(entry.replicas) || entry.replicas.length === 0) {
      throw new KafkaProtocolError(`Reassignment for ${entry.topic}-${partition} requires replica broker IDs`);
    }
    const replicas = entry.replicas.map((brokerId) => parseNonNegativeInt32(brokerId, 'replica broker ID'));
    if (new Set(replicas).size !== replicas.length) {
      throw new KafkaProtocolError(`Reassignment for ${entry.topic}-${partition} repeats a replica broker ID`);
    }
    const key = partitionKey(entry.topic, partition);
    if (seen.has(key)) {
      throw new KafkaProtocolError(`reassignment JSON repeats ${entry.topic}-${partition}`);
    }
    seen.add(key);
    const logDirs = parseLogDirectories(entry['log_dirs'], replicas.length, entry.topic, partition);
    return { topic: entry.topic, partition, replicas, ...(logDirs === undefined ? {} : { logDirs }) };
  });
  return { version: 1, partitions: partitions.sort(comparePartitions) };
}

function parseLogDirectories(
  value: unknown,
  replicaCount: number,
  topic: string,
  partition: number,
): readonly string[] | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (!Array.isArray(value) || value.length !== replicaCount ||
    value.some((path) => typeof path !== 'string' || (path !== 'any' && !isAbsolute(path)))) {
    throw new KafkaProtocolError(`Reassignment for ${topic}-${partition} requires one log directory per replica`);
  }
  return value as string[];
}

function objectValue(value: unknown, description: string): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new KafkaProtocolError(`${description} must be a JSON object`);
  }
  return value as Record<string, unknown>;
}

function validatePlanVersion(value: unknown, description: string): void {
  if (value !== undefined && value !== 1) {
    throw new KafkaProtocolError(`${description} supports version 1`);
  }
}

function parseNonNegativeInt32(value: unknown, description: string): number {
  if (!Number.isSafeInteger(value) || typeof value !== 'number' || value < 0 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${description} must be a non-negative INT32`);
  }
  return value;
}

function parseBrokerIds(value: string): number[] {
  const values = value.split(',').map((entry) => entry.trim());
  if (values.length === 0 || values.some((entry) => entry.length === 0)) {
    throw new KafkaProtocolError('--broker-list requires comma-separated broker IDs');
  }
  const ids = values.map((entry) => parseNonNegativeInt32(Number(entry), '--broker-list broker ID'));
  if (!/^\d+(?:\s*,\s*\d+)*$/u.test(value)) {
    throw new KafkaProtocolError('--broker-list requires comma-separated non-negative broker IDs');
  }
  if (new Set(ids).size !== ids.length) {
    throw new KafkaProtocolError('--broker-list contains duplicate broker IDs');
  }
  return ids.sort((left, right) => left - right);
}

function uniqueTopicNames(partitions: readonly ReassignmentPartition[]): string[] {
  return [...new Set(partitions.map(({ topic }) => topic))].sort((left, right) => left.localeCompare(right));
}

function readCurrentAssignments(
  metadata: KafkaMetadata,
  topicNames: readonly string[],
  selectedPartitions?: readonly ReassignmentPartition[],
): ReassignmentPartition[] {
  const topicsByName = new Map(metadata.topics
    .filter((topic): topic is typeof topic & { readonly name: string } => topic.name !== null)
    .map((topic) => [topic.name, topic]));
  const partitionsByKey = new Map<string, KafkaPartitionMetadata>();
  for (const topicName of topicNames) {
    const topic = topicsByName.get(topicName);
    if (!topic) {
      throw new KafkaProtocolError(`Kafka topic ${topicName} was not found`);
    }
    if (topic.errorCode !== 0) {
      throw new KafkaProtocolError(`Could not read metadata for topic ${topicName}: ${errorName(topic.errorCode)}`);
    }
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        throw new KafkaProtocolError(`Could not read metadata for ${topicName}-${partition.partitionIndex}: ${errorName(partition.errorCode)}`);
      }
      partitionsByKey.set(partitionKey(topicName, partition.partitionIndex), partition);
    }
  }
  const selection = selectedPartitions ?? [...partitionsByKey.keys()].map((key) => {
    const [topic = '', partition = '0'] = key.split('\u0000');
    return { topic, partition: Number(partition) };
  });
  return selection.map(({ topic, partition }) => {
    const current = partitionsByKey.get(partitionKey(topic, partition));
    if (!current) {
      throw new KafkaProtocolError(`Kafka partition ${topic}-${partition} was not found`);
    }
    return { topic, partition, replicas: [...current.replicas] };
  }).sort(comparePartitions);
}

interface ReplicaLogDirectoryTarget {
  readonly brokerId: number;
  readonly topic: string;
  readonly partition: number;
  readonly logDir: string;
}

async function includeCurrentLogDirectories(
  client: KafkaClient,
  partitions: readonly ReassignmentPartition[],
): Promise<ReassignmentPartition[]> {
  const replicas = partitions.flatMap(({ topic, partition, replicas: brokerIds }) =>
    brokerIds.map((brokerId) => ({ brokerId, topic, partition, logDir: 'any' })));
  const states = await readReplicaLogDirectoryStates(client, replicas);
  return partitions.map((partition) => ({
    ...partition,
    logDirs: partition.replicas.map((brokerId) =>
      states.get(replicaKey({ brokerId, topic: partition.topic, partition: partition.partition }))?.currentDirectory ?? 'any'),
  }));
}

function requestedLogDirectoryMoves(
  partitions: readonly ReassignmentPartition[],
): ReplicaLogDirectoryTarget[] {
  return partitions.flatMap((partition) => partition.replicas.flatMap((brokerId, replicaIndex) => {
    const logDir = partition.logDirs?.[replicaIndex];
    return logDir === undefined || logDir === 'any'
      ? []
      : [{ brokerId, topic: partition.topic, partition: partition.partition, logDir }];
  }));
}

async function readReplicaLogDirectoryStates(
  client: KafkaClient,
  replicas: readonly ReplicaLogDirectoryTarget[],
): Promise<Map<string, ReplicaLogDirectoryState>> {
  const brokerIds = [...new Set(replicas.map(({ brokerId }) => brokerId))].sort((left, right) => left - right);
  if (brokerIds.length === 0) {
    return new Map();
  }
  const partitionsByTopic = new Map<string, Set<number>>();
  for (const replica of replicas) {
    const partitions = partitionsByTopic.get(replica.topic) ?? new Set<number>();
    partitions.add(replica.partition);
    partitionsByTopic.set(replica.topic, partitions);
  }
  const topics: KafkaDescribeLogDirsRequestTopic[] = [...partitionsByTopic.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([name, partitions]) => ({
      name,
      partitions: [...partitions].sort((left, right) => left - right),
    }));
  const responses = await client.admin.topics.describeLogDirs({ brokerIds, topics });
  const states = new Map<string, ReplicaLogDirectoryState>();
  for (const { brokerId, response } of responses) {
    for (const directory of response.results) {
      if (directory.errorCode !== 0) {
        continue;
      }
      for (const topic of directory.topics) {
        for (const partition of topic.partitions) {
          const key = replicaKey({ brokerId, topic: topic.name, partition: partition.partitionIndex });
          const state = states.get(key) ?? {};
          states.set(key, partition.isFuture
            ? { ...state, futureDirectory: directory.logDir }
            : { ...state, currentDirectory: directory.logDir });
        }
      }
    }
  }
  return states;
}

function listPartitionsRequest(
  partitions: readonly ReassignmentPartition[],
): { readonly name: string; readonly partitionIndexes: readonly number[] }[] {
  const indexesByTopic = new Map<string, Set<number>>();
  for (const partition of partitions) {
    const indexes = indexesByTopic.get(partition.topic) ?? new Set<number>();
    indexes.add(partition.partition);
    indexesByTopic.set(partition.topic, indexes);
  }
  return [...indexesByTopic.entries()].sort(([left], [right]) => left.localeCompare(right)).map(([name, indexes]) => ({
    name,
    partitionIndexes: [...indexes].sort((left, right) => left - right),
  }));
}

function selectTargetBrokers(
  brokers: readonly KafkaBroker[],
  brokerIds: readonly number[],
): readonly KafkaBroker[] {
  const byId = new Map(brokers.map((broker) => [broker.nodeId, broker]));
  const missing = brokerIds.filter((brokerId) => !byId.has(brokerId));
  if (missing.length > 0) {
    throw new KafkaProtocolError(`Unknown target broker IDs: ${missing.join(',')}`);
  }
  return brokerIds.map((brokerId) => byId.get(brokerId)!).sort((left, right) => left.nodeId - right.nodeId);
}

function placeReplicas(
  current: readonly ReassignmentPartition[],
  brokers: readonly KafkaBroker[],
  disableRackAware = false,
): ReassignmentPartition[] {
  const hasRack = brokers.map((broker) => typeof broker.rack === 'string' && broker.rack.length > 0);
  if (!disableRackAware && hasRack.some(Boolean) && !hasRack.every(Boolean)) {
    throw new KafkaProtocolError('Rack-aware generation requires rack information on every target broker; use --disable-rack-aware for rackless placement');
  }
  const racks = buildRackGroups(brokers, disableRackAware || !hasRack.every(Boolean));
  const nextBrokerByRack = new Map(racks.map(({ name }) => [name, 0]));
  const proposed: ReassignmentPartition[] = [];
  let previousTopic: string | undefined;
  let topicPartitionIndex = 0;
  for (const partition of current) {
    if (partition.topic !== previousTopic) {
      previousTopic = partition.topic;
      topicPartitionIndex = 0;
    }
    const replicas = placePartitionReplicas(
      partition.replicas.length,
      racks,
      topicPartitionIndex,
      nextBrokerByRack,
    );
    proposed.push({ topic: partition.topic, partition: partition.partition, replicas });
    topicPartitionIndex += 1;
  }
  return proposed;
}

function buildRackGroups(
  brokers: readonly KafkaBroker[],
  collapseRacks: boolean,
): { readonly name: string; readonly brokers: readonly number[] }[] {
  if (collapseRacks) {
    return [{ name: '', brokers: brokers.map(({ nodeId }) => nodeId).sort((left, right) => left - right) }];
  }
  const grouped = new Map<string, number[]>();
  for (const broker of brokers) {
    const rack = broker.rack!;
    const ids = grouped.get(rack) ?? [];
    ids.push(broker.nodeId);
    grouped.set(rack, ids);
  }
  return [...grouped.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([name, ids]) => ({ name, brokers: ids.sort((left, right) => left - right) }));
}

function placePartitionReplicas(
  replicationFactor: number,
  racks: readonly { readonly name: string; readonly brokers: readonly number[] }[],
  partitionIndex: number,
  nextBrokerByRack: Map<string, number>,
): number[] {
  const totalBrokers = racks.reduce((count, rack) => count + rack.brokers.length, 0);
  if (replicationFactor <= 0 || replicationFactor > totalBrokers) {
    throw new KafkaProtocolError(`Cannot place replication factor ${replicationFactor} on ${totalBrokers} target brokers`);
  }
  const selected = new Set<number>();
  const selectedRacks = new Set<string>();
  const replicas: number[] = [];
  const start = partitionIndex % racks.length;
  while (replicas.length < replicationFactor) {
    const orderedRacks = [...racks.slice(start), ...racks.slice(0, start)];
    const candidateRacks = orderedRacks.filter(({ name }) => !selectedRacks.has(name));
    const candidates = candidateRacks.length > 0 ? candidateRacks : orderedRacks;
    let placed = false;
    for (const rack of candidates) {
      const currentIndex = nextBrokerByRack.get(rack.name) ?? 0;
      for (let attempt = 0; attempt < rack.brokers.length; attempt++) {
        const brokerIndex = (currentIndex + attempt) % rack.brokers.length;
        const brokerId = rack.brokers[brokerIndex];
        if (brokerId === undefined || selected.has(brokerId)) {
          continue;
        }
        replicas.push(brokerId);
        selected.add(brokerId);
        selectedRacks.add(rack.name);
        nextBrokerByRack.set(rack.name, (brokerIndex + 1) % rack.brokers.length);
        placed = true;
        break;
      }
      if (placed) {
        break;
      }
    }
    if (!placed) {
      throw new KafkaProtocolError('Could not place every replica on a distinct target broker');
    }
  }
  return replicas;
}

function validateTargetBrokers(
  brokers: readonly KafkaBroker[],
  partitions: readonly ReassignmentPartition[],
): void {
  const brokerIds = new Set(brokers.map(({ nodeId }) => nodeId));
  const missing = [...new Set(partitions.flatMap(({ replicas }) => replicas))]
    .filter((brokerId) => !brokerIds.has(brokerId));
  if (missing.length > 0) {
    throw new KafkaProtocolError(`Reassignment plan references unknown broker IDs: ${missing.join(',')}`);
  }
}

function validateReplicationFactor(
  proposed: readonly ReassignmentPartition[],
  current: readonly ReassignmentPartition[],
  disallowChange: boolean,
): void {
  if (!disallowChange) {
    return;
  }
  const currentByKey = new Map(current.map((partition) => [partitionKey(partition.topic, partition.partition), partition]));
  for (const partition of proposed) {
    const existing = currentByKey.get(partitionKey(partition.topic, partition.partition));
    if (existing && existing.replicas.length !== partition.replicas.length) {
      throw new KafkaProtocolError(`Replication factor change for ${partition.topic}-${partition.partition} is blocked by --disallow-replication-factor-change`);
    }
  }
}

function parseThrottle(value: string | undefined, option: string): string | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError(`${option} must be a non-negative byte rate`);
  }
  const rate = BigInt(value);
  if (rate < 1024n) {
    throw new KafkaProtocolError(`${option} must be at least 1024 bytes per second`);
  }
  if (rate > 0x7fff_ffff_ffff_ffffn) {
    throw new KafkaProtocolError(`${option} must fit in a signed 64-bit integer`);
  }
  return rate.toString();
}

function parseTimeout(value: string | undefined): number {
  if (value === undefined) {
    return 10_000;
  }
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError('--timeout must be a non-negative number of milliseconds');
  }
  const timeoutMs = Number(value);
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('--timeout must be a non-negative INT32 number of milliseconds');
  }
  return timeoutMs;
}

async function configureInterBrokerThrottle(
  client: KafkaClient,
  ongoing: KafkaListPartitionReassignmentsResponse,
  proposed: readonly ReassignmentPartition[],
  current: readonly ReassignmentPartition[],
  rate: string,
): Promise<void> {
  const moves = new Map<string, Map<number, PartitionMove>>();
  for (const topic of ongoing.topics) {
    const topicMoves = moves.get(topic.name) ?? new Map<number, PartitionMove>();
    for (const partition of topic.partitions) {
      const adding = new Set(partition.addingReplicas);
      topicMoves.set(partition.partitionIndex, {
        sources: new Set(partition.replicas.filter((brokerId) => !adding.has(brokerId))),
        destinations: new Set(partition.addingReplicas),
      });
    }
    moves.set(topic.name, topicMoves);
  }
  const currentByKey = new Map(current.map((partition) => [
    partitionKey(partition.topic, partition.partition), partition,
  ]));
  for (const partition of proposed) {
    const topicMoves = moves.get(partition.topic) ?? new Map<number, PartitionMove>();
    const previous = topicMoves.get(partition.partition);
    const currentPartition = currentByKey.get(partitionKey(partition.topic, partition.partition));
    const sources = previous?.sources ?? new Set(currentPartition?.replicas ?? []);
    if (sources.size === 0) {
      throw new KafkaProtocolError(`Cannot calculate throttle for ${partition.topic}-${partition.partition} without source replicas`);
    }
    const destinations = new Set(partition.replicas.filter((brokerId) => !sources.has(brokerId)));
    topicMoves.set(partition.partition, { sources, destinations });
    moves.set(partition.topic, topicMoves);
  }
  const brokerIds = new Set<number>();
  const topicConfigs = [...moves.entries()].sort(([left], [right]) => left.localeCompare(right)).map(([name, partitions]) => {
    const leaderReplicas: string[] = [];
    const followerReplicas: string[] = [];
    for (const [partition, move] of [...partitions.entries()].sort(([left], [right]) => left - right)) {
      for (const brokerId of [...move.sources].sort((left, right) => left - right)) {
        brokerIds.add(brokerId);
        leaderReplicas.push(`${partition}:${brokerId}`);
      }
      for (const brokerId of [...move.destinations].sort((left, right) => left - right)) {
        brokerIds.add(brokerId);
        if (!move.sources.has(brokerId)) {
          followerReplicas.push(`${partition}:${brokerId}`);
        }
      }
    }
    return {
      resourceType: kafkaConfigResourceTypes.topic,
      resourceName: name,
      configs: [
        { name: 'leader.replication.throttled.replicas', operation: 0, value: leaderReplicas.join(',') },
        { name: 'follower.replication.throttled.replicas', operation: 0, value: followerReplicas.join(',') },
      ],
    };
  });
  const brokerConfigs = [...brokerIds].sort((left, right) => left - right).map((brokerId) => ({
    resourceType: kafkaConfigResourceTypes.broker,
    resourceName: String(brokerId),
    configs: [
      { name: 'leader.replication.throttled.rate', operation: 0, value: rate },
      { name: 'follower.replication.throttled.rate', operation: 0, value: rate },
    ],
  }));
  await alterConfigResources(client, [...topicConfigs, ...brokerConfigs], 'set inter-broker throttles');
}

async function configureLogDirThrottle(
  client: KafkaClient,
  partitions: readonly ReassignmentPartition[],
  rate: string,
): Promise<void> {
  const brokerIds = [...new Set(requestedLogDirectoryMoves(partitions).map(({ brokerId }) => brokerId))]
    .sort((left, right) => left - right);
  if (brokerIds.length === 0) {
    process.stdout.write('No replica log-directory moves need a throttle.\n');
    return;
  }
  const resources = brokerIds.map((brokerId) => ({
    resourceType: kafkaConfigResourceTypes.broker,
    resourceName: String(brokerId),
    configs: [{ name: 'replica.alter.log.dirs.io.max.bytes.per.second', operation: 0, value: rate }],
  }));
  await alterConfigResources(client, resources, 'set replica log-directory throttles');
}

async function clearAllThrottles(
  client: KafkaClient,
  plan: ReassignmentPlan,
  metadata: KafkaMetadata,
): Promise<void> {
  const brokerIds = new Set(metadata.brokers.map(({ nodeId }) => nodeId));
  for (const partition of plan.partitions) {
    for (const brokerId of partition.replicas) {
      brokerIds.add(brokerId);
    }
  }
  const brokerResources = [...brokerIds].sort((left, right) => left - right).map((brokerId) => ({
    resourceType: kafkaConfigResourceTypes.broker,
    resourceName: String(brokerId),
    configs: [
      { name: 'leader.replication.throttled.rate', operation: 1, value: null },
      { name: 'follower.replication.throttled.rate', operation: 1, value: null },
      { name: 'replica.alter.log.dirs.io.max.bytes.per.second', operation: 1, value: null },
    ],
  }));
  const topicResources = uniqueTopicNames(plan.partitions).map((topic) => ({
    resourceType: kafkaConfigResourceTypes.topic,
    resourceName: topic,
    configs: [
      { name: 'leader.replication.throttled.replicas', operation: 1, value: null },
      { name: 'follower.replication.throttled.replicas', operation: 1, value: null },
    ],
  }));
  await alterConfigResources(client, [...brokerResources, ...topicResources], 'clear reassignment throttles');
  process.stdout.write(`Cleared broker-level throttles on brokers ${[...brokerIds].sort((left, right) => left - right).join(',')}\n`);
  process.stdout.write(`Cleared topic-level throttles on topics ${uniqueTopicNames(plan.partitions).join(',')}\n`);
}

async function alterConfigResources(
  client: KafkaClient,
  resources: readonly {
    readonly resourceType: number;
    readonly resourceName: string;
    readonly configs: readonly { readonly name: string; readonly operation: number; readonly value: string | null }[];
  }[],
  description: string,
): Promise<void> {
  if (resources.length === 0) {
    return;
  }
  const response = await client.admin.configs.incrementalAlterConfigs({ resources });
  const errors = response.responses.filter(({ errorCode }) => errorCode !== 0)
    .map((entry) => `${entry.resourceName}: ${entry.errorMessage ?? errorName(entry.errorCode)}`);
  if (errors.length > 0) {
    throw new KafkaProtocolError(`Could not ${description}:\n${errors.join('\n')}`);
  }
}

function groupPlanPartitions(
  partitions: readonly ReassignmentPartition[],
  replicas: (partition: ReassignmentPartition) => readonly number[] | null,
): { readonly name: string; readonly partitions: readonly { readonly partitionIndex: number; readonly replicas: readonly number[] | null }[] }[] {
  const grouped = new Map<string, Array<{ partitionIndex: number; replicas: readonly number[] | null }>>();
  for (const partition of partitions) {
    const topicPartitions = grouped.get(partition.topic) ?? [];
    topicPartitions.push({ partitionIndex: partition.partition, replicas: replicas(partition) });
    grouped.set(partition.topic, topicPartitions);
  }
  return [...grouped.entries()].sort(([left], [right]) => left.localeCompare(right)).map(([name, topicPartitions]) => ({
    name,
    partitions: topicPartitions.sort((left, right) => left.partitionIndex - right.partitionIndex),
  }));
}

async function startReplicaLogDirMoves(
  client: KafkaClient,
  assignments: readonly ReplicaLogDirectoryTarget[],
  timeoutMs: number,
): Promise<void> {
  const pending = new Map(assignments.map((assignment) => [replicaKey(assignment), assignment] as const));
  if (pending.size === 0) {
    return;
  }
  const deadline = Date.now() + timeoutMs;
  const started: ReplicaLogDirectoryTarget[] = [];
  while (pending.size > 0) {
    const responses = await client.admin.topics.alterReplicaLogDirs({ assignments: [...pending.values()] });
    const codes = new Map<string, number>();
    for (const { brokerId, response } of responses) {
      for (const topic of response.results) {
        for (const partition of topic.partitions) {
          codes.set(replicaKey({ brokerId, topic: topic.name, partition: partition.partitionIndex }), partition.errorCode);
        }
      }
    }
    const errors: string[] = [];
    for (const [key, assignment] of pending) {
      const errorCode = codes.get(key);
      if (errorCode === undefined) {
        errors.push(`${assignment.topic}-${assignment.partition} on broker ${assignment.brokerId}: no response`);
      } else if (errorCode === 0) {
        pending.delete(key);
        started.push(assignment);
      } else if (errorCode !== replicaNotAvailable) {
        errors.push(`${assignment.topic}-${assignment.partition} on broker ${assignment.brokerId}: ${errorName(errorCode)}`);
      }
    }
    if (errors.length > 0) {
      throw new KafkaProtocolError(`Replica log directory movement failed:\n${errors.join('\n')}`);
    }
    if (pending.size === 0) {
      break;
    }
    const remainingMs = deadline - Date.now();
    if (remainingMs <= 0) {
      throw new KafkaProtocolError(
        `Timed out waiting for log directory moves to become available: ${[...pending.values()]
          .map(({ topic, partition, brokerId }) => `${topic}-${partition}@${brokerId}`).join(',')}`,
      );
    }
    await new Promise<void>((resolve) => setTimeout(resolve, Math.min(100, remainingMs)));
  }
  if (started.length > 0) {
    process.stdout.write(`Started log directory movement for ${started.map(({ topic, partition, brokerId, logDir }) =>
      `${topic}-${partition}@${brokerId} to ${logDir}`).join(', ')}\n`);
  }
}

function reportAlterReassignmentResponse(
  topics: readonly { readonly name: string; readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number; readonly errorMessage: string | null }[] }[],
): void {
  const errors = topics.flatMap(({ name, partitions }) => partitions
    .filter(({ errorCode }) => errorCode !== 0)
    .map((partition) => `${name}-${partition.partitionIndex}: ${partition.errorMessage ?? errorName(partition.errorCode)}`));
  if (errors.length > 0) {
    throw new KafkaProtocolError(`Partition reassignment failed:\n${errors.join('\n')}`);
  }
}

function formatPlan(partitions: readonly ReassignmentPartition[]): string {
  const data: ReassignmentPlan = { version: 1, partitions: [...partitions].sort(comparePartitions) };
  const output = {
    version: data.version,
    partitions: data.partitions.map((partition) => ({
      topic: partition.topic,
      partition: partition.partition,
      replicas: partition.replicas,
      log_dirs: partition.logDirs ?? partition.replicas.map(() => 'any'),
    })),
  };
  return JSON.stringify(output, null, 2);
}

function sameReplicas(left: readonly number[], right: readonly number[]): boolean {
  return left.length === right.length && left.every((brokerId, index) => brokerId === right[index]);
}

function comparePartitions(left: { readonly topic: string; readonly partition: number }, right: { readonly topic: string; readonly partition: number }): number {
  return left.topic.localeCompare(right.topic) || left.partition - right.partition;
}

function partitionKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}

function replicaKey(replica: Pick<ReplicaLogDirectoryTarget, 'brokerId' | 'topic' | 'partition'>): string {
  return `${replica.topic}\u0000${replica.partition}\u0000${replica.brokerId}`;
}

function formatPartitionKey(partition: ReassignmentPartition): string {
  return `${partition.topic}-${partition.partition}`;
}

function errorName(errorCode: number): string {
  return kafkaErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
