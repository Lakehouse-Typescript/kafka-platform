#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { parseArgs } from './cli-arguments.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { KafkaClient, parseBrokerAddress, type KafkaBrokerAddress } from '../client/index.js';
import { kafkaErrorNames } from '../protocol/error-codes.js';
import type { KafkaListedGroup } from '../protocol/group-admin.js';
import type { KafkaDescribedShareGroup } from '../protocol/share.js';
import type { KafkaDescribeShareGroupOffsetsResponse } from '../protocol/share-offsets.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const cliArgs = normalizeListStateArguments(process.argv.slice(2));
const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    group: { type: 'string', multiple: true },
    list: { type: 'boolean', default: false },
    describe: { type: 'boolean', default: false },
    delete: { type: 'boolean', default: false },
    'delete-offsets': { type: 'boolean', default: false },
    'reset-offsets': { type: 'boolean', default: false },
    'all-groups': { type: 'boolean', default: false },
    'all-topics': { type: 'boolean', default: false },
    topic: { type: 'string', multiple: true },
    'state-filter': { type: 'string', multiple: true },
    state: { type: 'boolean', default: false },
    members: { type: 'boolean', default: false },
    offsets: { type: 'boolean', default: false },
    verbose: { type: 'boolean', default: false },
    'dry-run': { type: 'boolean', default: false },
    execute: { type: 'boolean', default: false },
    export: { type: 'boolean', default: false },
    'to-current': { type: 'boolean', default: false },
    'to-earliest': { type: 'boolean', default: false },
    'to-latest': { type: 'boolean', default: false },
    'to-offset': { type: 'string' },
    'to-datetime': { type: 'string' },
    'from-file': { type: 'string' },
    timeout: { type: 'string' },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
  args: cliArgs,
});

function normalizeListStateArguments(args: readonly string[]): string[] {
  const isListCommand = args.some((argument) => argument === '--list');
  if (!isListCommand) {
    return [...args];
  }
  const normalized: string[] = [];
  for (let index = 0; index < args.length; index += 1) {
    const argument = args[index]!;
    if (argument.startsWith('--state=')) {
      normalized.push('--state-filter', argument.slice('--state='.length));
    } else if (argument === '--state' && args[index + 1] !== undefined && !args[index + 1]!.startsWith('-')) {
      normalized.push('--state-filter', args[index + 1]!);
      index += 1;
    } else {
      normalized.push(argument);
    }
  }
  return normalized;
}

type ShareGroupCommand = 'list' | 'describe' | 'delete' | 'delete-offsets' | 'reset-offsets';
type TopicSelection = { readonly topic: string; readonly partition: number | null };
type ResetTarget =
  | { readonly kind: 'current' }
  | { readonly kind: 'earliest' }
  | { readonly kind: 'latest' }
  | { readonly kind: 'offset'; readonly value: bigint }
  | { readonly kind: 'timestamp'; readonly value: bigint }
  | { readonly kind: 'file'; readonly path: string };
interface ResetFileOffset {
  readonly groupId?: string;
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
}
interface PlannedOffset extends ResetFileOffset {
  readonly groupId: string;
  readonly current: bigint | null;
  readonly low: bigint;
  readonly high: bigint;
}
interface TopicBounds {
  readonly low: bigint;
  readonly high: bigint;
}

const maxInt64 = (1n << 63n) - 1n;
const groupIdNotFoundErrorCode = 69;

function selectedCommand(): ShareGroupCommand {
  const selected = (['list', 'describe', 'delete', 'delete-offsets', 'reset-offsets'] as const)
    .filter((command) => parsed.values[command]);
  if (selected.length !== 1) {
    throw new KafkaProtocolError(
      'Choose exactly one of --list, --describe, --delete, --delete-offsets, or --reset-offsets',
    );
  }
  return selected[0]!;
}

function parseGroups(): string[] {
  const groups = parsed.values.group ?? [];
  if (groups.some((group) => group.length === 0) || new Set(groups).size !== groups.length) {
    throw new KafkaProtocolError('--group values must be non-empty and unique');
  }
  return [...groups];
}

function parseInteger(value: string, option: string, minimum: number, maximum: number): number {
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError(`${option} must be an integer`);
  }
  const parsedValue = Number(value);
  if (!Number.isSafeInteger(parsedValue) || parsedValue < minimum || parsedValue > maximum) {
    throw new KafkaProtocolError(`${option} must be between ${minimum} and ${maximum}`);
  }
  return parsedValue;
}

function parseOffset(value: string, option: string): bigint {
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError(`${option} must be a non-negative integer`);
  }
  const parsedValue = BigInt(value);
  if (parsedValue > maxInt64) {
    throw new KafkaProtocolError(`${option} must not exceed ${maxInt64}`);
  }
  return parsedValue;
}

function parseTopicSelections(values: readonly string[]): TopicSelection[] {
  const selections = values.flatMap((value): TopicSelection[] => {
    const separator = value.lastIndexOf(':');
    if (separator < 0) {
      return [{ topic: value, partition: null }];
    }
    const topic = value.slice(0, separator);
    const partitions = value.slice(separator + 1).split(',');
    if (!topic || partitions.some((partition) => partition.length === 0)) {
      throw new KafkaProtocolError(`Invalid --topic value '${value}'. Use topic or topic:partition[,partition]`);
    }
    return partitions.map((partition) => ({
      topic,
      partition: parseInteger(partition, '--topic partition', 0, 0x7fff_ffff),
    }));
  });
  if (selections.some(({ topic }) => topic.length === 0)) {
    throw new KafkaProtocolError('--topic values must include a topic name');
  }
  const wholeTopics = new Set(selections.filter(({ partition }) => partition === null).map(({ topic }) => topic));
  const seen = new Set<string>();
  for (const selection of selections) {
    if (selection.partition !== null && wholeTopics.has(selection.topic)) {
      throw new KafkaProtocolError(`--topic selects all partitions and specific partitions for ${selection.topic}`);
    }
    const key = `${selection.topic}\u0000${selection.partition ?? '*'}`;
    if (seen.has(key)) {
      throw new KafkaProtocolError(`--topic repeats ${selection.topic}${selection.partition === null ? '' : `:${selection.partition}`}`);
    }
    seen.add(key);
  }
  return selections;
}

function parseStateFilters(): string[] {
  const states = (parsed.values['state-filter'] ?? [])
    .flatMap((value) => value.split(',').map((state) => state.trim().toLowerCase()));
  const normalized = new Map<string, string>([
    ['empty', 'Empty'],
    ['stable', 'Stable'],
    ['dead', 'Dead'],
  ]);
  const result = new Set<string>();
  for (const state of states) {
    const value = normalized.get(state);
    if (!value) {
      throw new KafkaProtocolError('--state-filter accepts Empty, Stable, or Dead');
    }
    result.add(value);
  }
  return [...result];
}

function parseResetTarget(): ResetTarget {
  const values = parsed.values;
  const selected = [
    values['to-current'] && 'current',
    values['to-earliest'] && 'earliest',
    values['to-latest'] && 'latest',
    values['to-offset'] !== undefined && 'offset',
    values['to-datetime'] !== undefined && 'datetime',
    values['from-file'] !== undefined && 'file',
  ].filter((value): value is string => Boolean(value));
  if (selected.length !== 1) {
    throw new KafkaProtocolError(
      'Choose exactly one offset target: --to-current, --to-earliest, --to-latest, --to-offset, --to-datetime, or --from-file',
    );
  }
  switch (selected[0]) {
    case 'current': return { kind: 'current' };
    case 'earliest': return { kind: 'earliest' };
    case 'latest': return { kind: 'latest' };
    case 'offset': return { kind: 'offset', value: parseOffset(values['to-offset']!, '--to-offset') };
    case 'datetime': {
      const timestamp = Date.parse(values['to-datetime']!);
      if (!Number.isSafeInteger(timestamp) || timestamp < 0) {
        throw new KafkaProtocolError('--to-datetime must be a valid date and time');
      }
      return { kind: 'timestamp', value: BigInt(timestamp) };
    }
    case 'file': {
      const path = values['from-file']!;
      if (path.length === 0) {
        throw new KafkaProtocolError('--from-file requires a file path');
      }
      return { kind: 'file', path };
    }
    default: throw new KafkaProtocolError('Unsupported share-group offset target');
  }
}

function parseTimeoutMs(): number {
  const value = parsed.values.timeout;
  if (value === undefined) {
    return 30_000;
  }
  return parseInteger(value, '--timeout', 1, 0x7fff_ffff);
}

function validateOptions(
  command: ShareGroupCommand,
  groups: readonly string[],
  topics: readonly TopicSelection[],
  target: ResetTarget | undefined,
): void {
  switch (command) {
    case 'list': validateListOptions(groups, topics); return;
    case 'describe': validateDescribeOptions(groups, topics); return;
    case 'delete': validateDeleteOptions(groups, topics); return;
    case 'delete-offsets': validateDeleteOffsetsOptions(groups, topics); return;
    case 'reset-offsets': validateResetOptions(groups, topics, target!); return;
  }
}

function validateListOptions(groups: readonly string[], topics: readonly TopicSelection[]): void {
  const values = parsed.values;
  if (groups.length > 0 || topics.length > 0 || values['all-groups'] || values['all-topics'] ||
    values.members || values.offsets || values.verbose || values['dry-run'] || values.execute || values.export ||
    values['to-current'] || values['to-earliest'] || values['to-latest'] || values['to-offset'] !== undefined ||
    values['to-datetime'] !== undefined || values['from-file'] !== undefined) {
    throw new KafkaProtocolError('--list accepts only --state and --state-filter');
  }
}

function validateDescribeOptions(groups: readonly string[], topics: readonly TopicSelection[]): void {
  const values = parsed.values;
  if ((groups.length === 0 && !values['all-groups']) || (groups.length > 0 && values['all-groups'])) {
    throw new KafkaProtocolError('--describe requires one or more --group values or --all-groups');
  }
  if (topics.length > 0 || values['all-topics'] || values['dry-run'] || values.execute || values.export ||
    values['to-current'] || values['to-earliest'] || values['to-latest'] || values['to-offset'] !== undefined ||
    values['to-datetime'] !== undefined || values['from-file'] !== undefined) {
    throw new KafkaProtocolError('--describe does not accept reset-offset options');
  }
  if ([values.state, values.members, values.offsets].filter(Boolean).length > 1) {
    throw new KafkaProtocolError('--state, --members, and --offsets are mutually exclusive');
  }
  rejectListFilters();
}

function validateDeleteOptions(groups: readonly string[], topics: readonly TopicSelection[]): void {
  const values = parsed.values;
  if ((groups.length === 0 && !values['all-groups']) || (groups.length > 0 && values['all-groups'])) {
    throw new KafkaProtocolError('--delete requires one or more --group values or --all-groups');
  }
  if (topics.length > 0 || values['all-topics'] || values.state || values.members || values.offsets || values.verbose ||
    values['dry-run'] || values.execute || values.export || values['to-current'] || values['to-earliest'] ||
    values['to-latest'] || values['to-offset'] !== undefined || values['to-datetime'] !== undefined ||
    values['from-file'] !== undefined) {
    throw new KafkaProtocolError('--delete accepts only --group values or --all-groups');
  }
  rejectListFilters();
}

function validateDeleteOffsetsOptions(groups: readonly string[], topics: readonly TopicSelection[]): void {
  const values = parsed.values;
  requireSingleGroup(groups, 'delete-offsets');
  if (topics.length === 0 || topics.some(({ partition }) => partition !== null) || values['all-groups'] ||
    values['all-topics'] || values.state || values.members || values.offsets || values.verbose || values['dry-run'] ||
    values.execute || values.export || values['to-current'] || values['to-earliest'] || values['to-latest'] ||
    values['to-offset'] !== undefined || values['to-datetime'] !== undefined || values['from-file'] !== undefined) {
    throw new KafkaProtocolError('--delete-offsets requires --group and one or more whole --topic values');
  }
  rejectListFilters();
}

function validateResetOptions(
  groups: readonly string[],
  topics: readonly TopicSelection[],
  target: ResetTarget,
): void {
  const values = parsed.values;
  requireSingleGroup(groups, 'reset-offsets');
  const fromFile = target.kind === 'file';
  if ((topics.length === 0 && !values['all-topics'] && !fromFile) ||
    (topics.length > 0 && values['all-topics']) || (fromFile && (topics.length > 0 || values['all-topics']))) {
    throw new KafkaProtocolError('--reset-offsets requires exactly one of --all-topics, --topic, or --from-file');
  }
  if (values['dry-run'] === values.execute) {
    throw new KafkaProtocolError('--reset-offsets requires exactly one of --dry-run or --execute');
  }
  if (values['all-groups'] || values.state || values.members || values.offsets || values.verbose) {
    throw new KafkaProtocolError('--reset-offsets accepts one share group and an offset target');
  }
  rejectListFilters();
}

function rejectListFilters(): void {
  if (parsed.values['state-filter'] !== undefined) {
    throw new KafkaProtocolError('--state-filter is available with --list');
  }
}

function requireSingleGroup(groups: readonly string[], command: ShareGroupCommand): void {
  if (groups.length !== 1) {
    throw new KafkaProtocolError(`--${command} requires exactly one --group`);
  }
}

function bootstrapAddresses(values: readonly string[]): string[] {
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0 || addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('kafka-share-groups requires --bootstrap-server');
  }
  const unique = new Map<string, KafkaBrokerAddress>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    unique.set(`${host}:${parsedAddress.port}`, parsedAddress);
  }
  return [...unique.keys()];
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  if (parsed.positionals.length > 0) {
    throw new KafkaProtocolError('kafka-share-groups does not accept positional arguments');
  }
  const command = selectedCommand();
  const groups = parseGroups();
  const topics = parseTopicSelections(parsed.values.topic ?? []);
  const target = command === 'reset-offsets' ? parseResetTarget() : undefined;
  const stateFilters = command === 'list' ? parseStateFilters() : [];
  const timeoutMs = parseTimeoutMs();
  validateOptions(command, groups, topics, target);

  const brokers = bootstrapAddresses(parsed.values['bootstrap-server'] ?? []);
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = new KafkaClient({
    brokers,
    ...connectionOptions,
    clientId: 'kafka-share-groups',
    requestTimeoutMs: timeoutMs,
    enableMetricsPush: false,
  });
  try {
    switch (command) {
      case 'list': await listShareGroupsCommand(client, stateFilters); return;
      case 'describe': await describeShareGroups(client, groups); return;
      case 'delete': await deleteShareGroups(client, groups); return;
      case 'delete-offsets': await deleteShareGroupOffsets(client, groups[0]!, topics); return;
      case 'reset-offsets': await resetShareGroupOffsets(client, groups[0]!, topics, target!); return;
    }
  } finally {
    client.disconnect();
  }
}

async function listShareGroups(client: KafkaClient, statesFilter: readonly string[] = []): Promise<readonly KafkaListedGroup[]> {
  return (await client.admin.groups.listGroups({
    typesFilter: ['share'],
    ...(statesFilter.length === 0 ? {} : { statesFilter }),
  })).filter(isShareGroup).sort((left, right) => left.groupId.localeCompare(right.groupId));
}

function isShareGroup(group: KafkaListedGroup): boolean {
  return group.type === 'share';
}

async function listShareGroupsCommand(client: KafkaClient, stateFilters: readonly string[]): Promise<void> {
  const groups = await listShareGroups(client, stateFilters);
  if (parsed.values.state || stateFilters.length > 0) {
    process.stdout.write('GROUP\tSTATE\n');
    for (const group of groups) {
      process.stdout.write(`${group.groupId}\t${group.state ?? 'Unknown'}\n`);
    }
    return;
  }
  for (const group of groups) {
    process.stdout.write(`${group.groupId}\n`);
  }
}

async function describeShareGroups(client: KafkaClient, requestedGroups: readonly string[]): Promise<void> {
  const available = await listShareGroups(client);
  const availableById = new Map(available.map((group) => [group.groupId, group]));
  const groupIds = parsed.values['all-groups']
    ? [...availableById.keys()]
    : [...requestedGroups];
  if (groupIds.length === 0) {
    process.stdout.write('No share groups found\n');
    return;
  }
  const validGroupIds = groupIds.filter((groupId) => {
    if (availableById.has(groupId)) {
      return true;
    }
    process.stderr.write(`Group ${groupId} is not a share group\n`);
    process.exitCode = 1;
    return false;
  });
  if (validGroupIds.length === 0) {
    return;
  }

  const descriptions = await client.admin.groups.describeShareGroups({ groupIds: validGroupIds });
  const descriptionById = new Map<string, KafkaDescribedShareGroup>();
  for (const group of descriptions) {
    if (group.errorCode !== 0) {
      reportBrokerError(`Unable to describe share group ${group.groupId}`, group.errorCode, group.errorMessage);
      continue;
    }
    descriptionById.set(group.groupId, group);
  }

  if (parsed.values.state) {
    printShareGroupStates(descriptionById);
    return;
  }
  if (parsed.values.members) {
    printShareGroupMembers(descriptionById);
    return;
  }
  await printShareGroupOffsets(client, descriptionById);
}

function printShareGroupStates(groups: ReadonlyMap<string, KafkaDescribedShareGroup>): void {
  process.stdout.write(parsed.values.verbose
    ? 'GROUP\tSTATE\t#MEMBERS\tGROUP-EPOCH\tASSIGNMENT-EPOCH\tASSIGNOR\n'
    : 'GROUP\tSTATE\t#MEMBERS\n');
  for (const [groupId, group] of [...groups].sort(([left], [right]) => left.localeCompare(right))) {
    const row = `${groupId}\t${group.groupState}\t${group.members.length}`;
    process.stdout.write(parsed.values.verbose
      ? `${row}\t${group.groupEpoch}\t${group.assignmentEpoch}\t${group.assignorName || '-'}\n`
      : `${row}\n`);
  }
}

function printShareGroupMembers(groups: ReadonlyMap<string, KafkaDescribedShareGroup>): void {
  process.stdout.write(parsed.values.verbose
    ? 'GROUP\tMEMBER-ID\tHOST\tCLIENT-ID\tRACK-ID\tMEMBER-EPOCH\t#PARTITIONS\tSUBSCRIBED-TOPICS\tASSIGNMENT\n'
    : 'GROUP\tMEMBER-ID\tHOST\tCLIENT-ID\t#PARTITIONS\tASSIGNMENT\n');
  for (const [groupId, group] of [...groups].sort(([left], [right]) => left.localeCompare(right))) {
    const members = [...group.members].sort((left, right) => left.memberId.localeCompare(right.memberId));
    for (const member of members) {
      const assignment = member.assignment.topicPartitions
        .flatMap(({ topicName, partitions }) => partitions.map((partition) => ({ topicName, partition })))
        .sort((left, right) => left.topicName.localeCompare(right.topicName) || left.partition - right.partition)
        .map(({ topicName, partition }) => `${topicName}:${partition}`)
        .join(',') || '-';
      const row = `${groupId}\t${member.memberId}\t${member.clientHost}\t${member.clientId}`;
      process.stdout.write(parsed.values.verbose
        ? `${row}\t${member.rackId ?? '-'}\t${member.memberEpoch}\t${member.assignment.topicPartitions.reduce((sum, topic) => sum + topic.partitions.length, 0)}\t${member.subscribedTopicNames.join(',') || '-'}\t${assignment}\n`
        : `${row}\t${member.assignment.topicPartitions.reduce((sum, topic) => sum + topic.partitions.length, 0)}\t${assignment}\n`);
    }
  }
}

async function printShareGroupOffsets(
  client: KafkaClient,
  descriptions: ReadonlyMap<string, KafkaDescribedShareGroup>,
): Promise<void> {
  const groupIds = [...descriptions.keys()].sort((left, right) => left.localeCompare(right));
  const response = await client.admin.groups.describeShareGroupOffsets({
    groups: groupIds.map((groupId) => ({ groupId, topics: null })),
  });
  const offsetsByGroup = new Map(response.groups.map((group) => [group.groupId, group]));
  const topicsNeedingBounds = new Set<string>();
  for (const group of response.groups) {
    if (group.errorCode !== 0) {
      reportBrokerError(`Unable to describe offsets for share group ${group.groupId}`, group.errorCode, group.errorMessage);
      continue;
    }
    for (const topic of group.topics) {
      if (topic.partitions.some((partition) => partition.lag === undefined || partition.lag < 0n)) {
        topicsNeedingBounds.add(topic.topicName);
      }
    }
  }
  const bounds = await loadTopicBounds(client, [...topicsNeedingBounds]);
  process.stdout.write(parsed.values.verbose
    ? 'GROUP\tTOPIC\tPARTITION\tSTART-OFFSET\tLAG\tLEADER-EPOCH\tLOG-END-OFFSET\n'
    : 'GROUP\tTOPIC\tPARTITION\tSTART-OFFSET\tLAG\n');
  for (const groupId of groupIds) {
    const group = offsetsByGroup.get(groupId);
    if (!group) {
      reportError(`DescribeShareGroupOffsets response omitted group ${groupId}`, new KafkaProtocolError('Incomplete response'));
      continue;
    }
    if (group.errorCode !== 0) {
      continue;
    }
    const rows = group.topics.flatMap((topic) => topic.partitions.map((partition) => ({
      topic: topic.topicName,
      partition,
    }))).sort((left, right) => left.topic.localeCompare(right.topic) ||
      left.partition.partitionIndex - right.partition.partitionIndex);
    for (const { topic, partition } of rows) {
      if (partition.errorCode !== 0) {
        reportBrokerError(`Unable to describe ${topic} partition ${partition.partitionIndex}`, partition.errorCode, partition.errorMessage);
        continue;
      }
      const high = bounds.get(topic)?.get(partition.partitionIndex)?.high;
      let lag: bigint | undefined;
      if (partition.lag !== undefined && partition.lag >= 0n) {
        lag = partition.lag;
      } else if (partition.startOffset >= 0n && high !== undefined) {
        lag = high > partition.startOffset ? high - partition.startOffset : 0n;
      }
      const row = `${groupId}\t${topic}\t${partition.partitionIndex}\t${formatOffset(partition.startOffset)}\t${formatOffset(lag)}`;
      process.stdout.write(parsed.values.verbose
        ? `${row}\t${partition.leaderEpoch}\t${formatOffset(high)}\n`
        : `${row}\n`);
    }
  }
}

async function deleteShareGroups(client: KafkaClient, requestedGroups: readonly string[]): Promise<void> {
  const available = await listShareGroups(client);
  const availableById = new Map(available.map((group) => [group.groupId, group]));
  const groupIds = parsed.values['all-groups'] ? [...availableById.keys()] : [...requestedGroups];
  const deletable: string[] = [];
  for (const groupId of groupIds) {
    const group = availableById.get(groupId);
    if (!group) {
      process.stderr.write(`Group ${groupId} is not a share group\n`);
      process.exitCode = 1;
      continue;
    }
    if (group.state && group.state.toLowerCase() !== 'empty') {
      process.stderr.write(`Share group ${groupId} must be EMPTY before it can be deleted (state: ${group.state})\n`);
      process.exitCode = 1;
      continue;
    }
    deletable.push(groupId);
  }
  if (deletable.length === 0) {
    if (groupIds.length === 0) {
      process.stdout.write('No share groups found\n');
    }
    return;
  }
  const results = await client.admin.groups.deleteShareGroups({ groupIds: deletable });
  for (const result of results) {
    if (result.errorCode !== 0) {
      reportBrokerError(`Unable to delete share group ${result.groupId}`, result.errorCode, result.errorMessage);
    } else {
      process.stdout.write(`Deleted share group ${result.groupId}\n`);
    }
  }
}

async function deleteShareGroupOffsets(
  client: KafkaClient,
  groupId: string,
  selections: readonly TopicSelection[],
): Promise<void> {
  const available = await listShareGroups(client);
  if (!available.some(({ groupId: listedGroupId }) => listedGroupId === groupId)) {
    process.stderr.write(`Group ${groupId} is not a share group\n`);
    process.exitCode = 1;
    return;
  }
  await ensureShareGroupInactive(client, groupId);
  const topicNames = [...new Set(selections.map(({ topic }) => topic))].sort((left, right) => left.localeCompare(right));
  const response = await client.admin.groups.deleteShareGroupOffsets({
    groupId,
    topics: topicNames.map((topicName) => ({ topicName })),
  });
  if (response.errorCode !== 0) {
    reportBrokerError(`Unable to delete offsets for share group ${groupId}`, response.errorCode, response.errorMessage);
  }
  const resultsByTopic = new Map(response.responses.map((result) => [result.topicName, result]));
  process.stdout.write('TOPIC\tSTATUS\n');
  for (const topic of topicNames) {
    const result = resultsByTopic.get(topic);
    if (!result) {
      reportError(`DeleteShareGroupOffsets response omitted topic ${topic}`, new KafkaProtocolError('Incomplete response'));
    } else if (result.errorCode !== 0) {
      reportBrokerError(`Unable to delete offsets for ${groupId} topic ${topic}`, result.errorCode, result.errorMessage);
      process.stdout.write(`${topic}\tError: ${result.errorMessage ?? kafkaErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`}\n`);
    } else {
      process.stdout.write(`${topic}\tSuccessful\n`);
    }
  }
}

async function resetShareGroupOffsets(
  client: KafkaClient,
  groupId: string,
  selections: readonly TopicSelection[],
  target: ResetTarget,
): Promise<void> {
  await ensureShareGroupInactive(client, groupId);
  const currentOffsets = new Map<string, bigint>();
  const fileOffsets = target.kind === 'file' ? await readResetFile(target.path, groupId) : undefined;
  let scope: readonly TopicSelection[];
  let currentResponse: KafkaDescribeShareGroupOffsetsResponse['groups'][number] | undefined;

  if (target.kind === 'current' || parsed.values['all-topics']) {
    const response = await client.admin.groups.describeShareGroupOffsets({
      groups: [{ groupId, topics: null }],
    });
    currentResponse = response.groups[0];
    if (!currentResponse) {
      throw new KafkaProtocolError(`DescribeShareGroupOffsets response omitted group ${groupId}`);
    }
    if (currentResponse.errorCode !== 0 && currentResponse.errorCode !== groupIdNotFoundErrorCode) {
      throw new KafkaBrokerError(currentResponse.errorCode,
        `Unable to read offsets for share group ${groupId}: ${currentResponse.errorMessage ?? kafkaErrorNames.get(currentResponse.errorCode) ?? 'Kafka error'}`);
    }
    if (currentResponse.errorCode === 0) {
      collectCurrentShareOffsets(currentResponse, currentOffsets);
    }
  }

  if (target.kind === 'file') {
    scope = fileOffsets!.map(({ topic, partition }) => ({ topic, partition }));
  } else if (parsed.values['all-topics']) {
    scope = currentResponse?.errorCode === 0
      ? currentResponse.topics.flatMap((topic) => topic.partitions
        .filter(({ errorCode }) => errorCode === 0)
        .map(({ partitionIndex }) => ({ topic: topic.topicName, partition: partitionIndex })))
      : [];
  } else {
    scope = selections;
  }
  if (scope.length === 0) {
    throw new KafkaProtocolError('No share-group topic partitions matched the reset scope');
  }

  const bounds = await loadTopicBounds(client, [...new Set(scope.map(({ topic }) => topic))]);
  const partitions = expandTopicSelections(scope, bounds);
  const fileOffsetsByPartition = new Map(fileOffsets?.map((entry) => [offsetKey(entry.topic, entry.partition), entry.offset]));
  const timestampOffsets = target.kind === 'timestamp'
    ? await loadTimestampOffsets(client, [...new Set(partitions.map(({ topic }) => topic))], target.value)
    : undefined;

  const planned = partitions.map(({ topic, partition }) => {
    const topicBounds = bounds.get(topic)?.get(partition);
    if (!topicBounds) {
      throw new KafkaProtocolError(`Offset bounds are unavailable for ${topic} partition ${partition}`);
    }
    const key = offsetKey(topic, partition);
    const current = currentOffsets.get(key) ?? null;
    let offset: bigint;
    switch (target.kind) {
      case 'current': offset = current ?? topicBounds.high; break;
      case 'earliest': offset = topicBounds.low; break;
      case 'latest': offset = topicBounds.high; break;
      case 'offset': offset = clampOffset(target.value, topicBounds.low, topicBounds.high); break;
      case 'timestamp': {
        const atTimestamp = timestampOffsets?.get(key);
        offset = atTimestamp === undefined || atTimestamp < 0n ? topicBounds.high : atTimestamp;
        break;
      }
      case 'file': {
        const requested = fileOffsetsByPartition.get(key);
        if (requested === undefined) {
          throw new KafkaProtocolError(`Reset file has no offset for ${topic} partition ${partition}`);
        }
        offset = clampOffset(requested, topicBounds.low, topicBounds.high);
        break;
      }
    }
    return { groupId, topic, partition, offset, current, low: topicBounds.low, high: topicBounds.high };
  }).sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition);

  if (parsed.values.execute) {
    await applyShareGroupOffsetPlan(client, groupId, planned);
  }
  printOffsetPlan(planned);
}

async function ensureShareGroupInactive(client: KafkaClient, groupId: string): Promise<void> {
  const listed = await listShareGroups(client);
  if (!listed.some(({ groupId: listedGroupId }) => listedGroupId === groupId)) {
    return;
  }
  const [group] = await client.admin.groups.describeShareGroups({ groupIds: [groupId] });
  if (!group) {
    throw new KafkaProtocolError(`ShareGroupDescribe response omitted group ${groupId}`);
  }
  if (group.errorCode === groupIdNotFoundErrorCode) {
    return;
  }
  if (group.errorCode !== 0) {
    throw new KafkaBrokerError(group.errorCode,
      `Unable to describe share group ${groupId}: ${group.errorMessage ?? kafkaErrorNames.get(group.errorCode) ?? 'Kafka error'}`);
  }
  if (!isInactiveState(group.groupState)) {
    throw new KafkaProtocolError(`Share group ${groupId} must be EMPTY before changing offsets (state: ${group.groupState})`);
  }
}

function isInactiveState(state: string): boolean {
  return state.toLowerCase() === 'empty' || state.toLowerCase() === 'dead';
}

function collectCurrentShareOffsets(
  group: KafkaDescribeShareGroupOffsetsResponse['groups'][number],
  currentOffsets: Map<string, bigint>,
): void {
  for (const topic of group.topics) {
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        throw new KafkaBrokerError(partition.errorCode,
          `Unable to read ${topic.topicName} partition ${partition.partitionIndex}: ${partition.errorMessage ?? kafkaErrorNames.get(partition.errorCode) ?? 'Kafka error'}`);
      }
      if (partition.startOffset >= 0n) {
        currentOffsets.set(offsetKey(topic.topicName, partition.partitionIndex), partition.startOffset);
      }
    }
  }
}

async function loadTopicBounds(
  client: KafkaClient,
  topicNames: readonly string[],
): Promise<Map<string, Map<number, TopicBounds>>> {
  const results = await Promise.all([...new Set(topicNames)].map(async (topic) => ({
    topic,
    bounds: await client.admin.topics.fetchOffsetBounds(topic),
  })));
  const byTopic = new Map<string, Map<number, TopicBounds>>();
  for (const result of results) {
    byTopic.set(result.topic, new Map(result.bounds.map(({ partition, low, high }) => [partition, { low, high }])));
  }
  return byTopic;
}

function expandTopicSelections(
  selections: readonly TopicSelection[],
  bounds: ReadonlyMap<string, ReadonlyMap<number, TopicBounds>>,
): Array<{ readonly topic: string; readonly partition: number }> {
  const partitions: Array<{ readonly topic: string; readonly partition: number }> = [];
  for (const selection of selections) {
    const topicBounds = bounds.get(selection.topic);
    if (!topicBounds) {
      throw new KafkaProtocolError(`Topic ${selection.topic} was not found`);
    }
    if (selection.partition === null) {
      partitions.push(...[...topicBounds.keys()].map((partition) => ({ topic: selection.topic, partition })));
      continue;
    }
    if (!topicBounds.has(selection.partition)) {
      throw new KafkaProtocolError(`Topic ${selection.topic} has no partition ${selection.partition}`);
    }
    partitions.push({ topic: selection.topic, partition: selection.partition });
  }
  const unique = new Map(partitions.map((partition) => [offsetKey(partition.topic, partition.partition), partition]));
  return [...unique.values()];
}

async function loadTimestampOffsets(
  client: KafkaClient,
  topicNames: readonly string[],
  timestamp: bigint,
): Promise<Map<string, bigint>> {
  const results = await Promise.all(topicNames.map(async (topic) => ({
    topic,
    offsets: await client.admin.topics.fetchOffsetsAtTimestamp(topic, timestamp),
  })));
  const offsets = new Map<string, bigint>();
  for (const result of results) {
    for (const entry of result.offsets) {
      offsets.set(offsetKey(result.topic, entry.partition), entry.offset);
    }
  }
  return offsets;
}

async function readResetFile(path: string, groupId: string): Promise<ResetFileOffset[]> {
  let contents: string;
  try {
    contents = await readFile(path, 'utf8');
  } catch (cause) {
    throw new KafkaProtocolError(`Reset offset file ${path} could not be read`, { cause });
  }
  const offsets: ResetFileOffset[] = [];
  const seen = new Set<string>();
  for (const [lineIndex, line] of contents.split(/\r?\n/u).entries()) {
    if (line.trim().length === 0) {
      continue;
    }
    const fields = parseCsvLine(line).map((field) => field.trim());
    const normalizedHeader = fields.map((field) => field.toUpperCase());
    if ((normalizedHeader[0] === 'GROUP' && normalizedHeader[1] === 'TOPIC') ||
      (normalizedHeader[0] === 'TOPIC' && normalizedHeader[1] === 'PARTITION')) {
      continue;
    }
    if (fields.length !== 3 && fields.length !== 4) {
      throw new KafkaProtocolError(`Reset offset file line ${lineIndex + 1} must have 3 or 4 CSV columns`);
    }
    const hasGroup = fields.length === 4;
    const rowGroupId = hasGroup ? fields[0]! : undefined;
    const topic = fields[hasGroup ? 1 : 0]!;
    const partition = parseInteger(fields[hasGroup ? 2 : 1]!, `reset file line ${lineIndex + 1} partition`, 0, 0x7fff_ffff);
    const offset = parseOffset(fields[hasGroup ? 3 : 2]!, `reset file line ${lineIndex + 1} offset`);
    if (!topic) {
      throw new KafkaProtocolError(`Reset offset file line ${lineIndex + 1} has an empty topic`);
    }
    if (rowGroupId !== undefined && rowGroupId !== groupId) {
      continue;
    }
    const key = offsetKey(topic, partition);
    if (seen.has(key)) {
      throw new KafkaProtocolError(`Reset offset file repeats ${topic} partition ${partition}`);
    }
    seen.add(key);
    offsets.push({ ...(rowGroupId === undefined ? {} : { groupId: rowGroupId }), topic, partition, offset });
  }
  if (offsets.length === 0) {
    throw new KafkaProtocolError(`Reset offset file has no rows for share group ${groupId}`);
  }
  return offsets;
}

function parseCsvLine(line: string): string[] {
  const fields: string[] = [];
  let value = '';
  let quoted = false;
  for (let index = 0; index < line.length; index += 1) {
    const character = line[index]!;
    if (quoted) {
      if (character === '"' && line[index + 1] === '"') {
        value += '"';
        index += 1;
      } else if (character === '"') {
        quoted = false;
      } else {
        value += character;
      }
    } else if (character === ',') {
      fields.push(value);
      value = '';
    } else if (character === '"' && value.length === 0) {
      quoted = true;
    } else {
      value += character;
    }
  }
  if (quoted) {
    throw new KafkaProtocolError('Reset offset file contains an unterminated quoted CSV value');
  }
  fields.push(value);
  return fields;
}

function clampOffset(offset: bigint, low: bigint, high: bigint): bigint {
  if (offset < low) {
    return low;
  }
  if (offset > high) {
    return high;
  }
  return offset;
}

function offsetKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}

function formatOffset(offset: bigint | undefined): string {
  return offset === undefined || offset < 0n ? '-' : offset.toString();
}

async function applyShareGroupOffsetPlan(
  client: KafkaClient,
  groupId: string,
  planned: readonly PlannedOffset[],
): Promise<void> {
  const byTopic = new Map<string, PlannedOffset[]>();
  for (const entry of planned) {
    const partitions = byTopic.get(entry.topic) ?? [];
    partitions.push(entry);
    byTopic.set(entry.topic, partitions);
  }
  const response = await client.admin.groups.alterShareGroupOffsets({
    groupId,
    topics: [...byTopic].sort(([left], [right]) => left.localeCompare(right)).map(([topicName, partitions]) => ({
      topicName,
      partitions: partitions.sort((left, right) => left.partition - right.partition).map(({ partition, offset }) => ({
        partitionIndex: partition,
        startOffset: offset,
      })),
    })),
  });
  if (response.errorCode !== 0) {
    reportBrokerError(`Unable to reset offsets for share group ${groupId}`, response.errorCode, response.errorMessage);
    return;
  }
  const results = new Map<string, { readonly errorCode: number; readonly errorMessage: string | null }>();
  for (const topic of response.responses) {
    for (const partition of topic.partitions) {
      results.set(offsetKey(topic.topicName, partition.partitionIndex), {
        errorCode: partition.errorCode,
        errorMessage: partition.errorMessage,
      });
    }
  }
  for (const entry of planned) {
    const result = results.get(offsetKey(entry.topic, entry.partition));
    if (result === undefined) {
      reportError(`AlterShareGroupOffsets response omitted ${entry.topic} partition ${entry.partition}`,
        new KafkaProtocolError('Incomplete response'));
    } else if (result.errorCode !== 0) {
      reportBrokerError(`Unable to reset ${entry.topic} partition ${entry.partition}`,
        result.errorCode, result.errorMessage);
    }
  }
}

function printOffsetPlan(planned: readonly PlannedOffset[]): void {
  if (parsed.values.export) {
    for (const entry of planned) {
      process.stdout.write(`${entry.topic},${entry.partition},${entry.offset}\n`);
    }
    return;
  }
  process.stdout.write('GROUP\tTOPIC\tPARTITION\tNEW-OFFSET\n');
  for (const entry of planned) {
    process.stdout.write(`${entry.groupId}\t${entry.topic}\t${entry.partition}\t${entry.offset}\n`);
  }
}

function reportBrokerError(operation: string, errorCode: number, message?: string | null): void {
  const errorName = kafkaErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
  const detail = message && message !== errorName ? `${message} (${errorName})` : errorName;
  process.stderr.write(`${operation}: ${detail}\n`);
  process.exitCode = 1;
}

function reportError(operation: string, error: unknown): void {
  if (error instanceof KafkaBrokerError) {
    reportBrokerError(operation, error.errorCode, error.message);
    return;
  }
  const detail = error instanceof Error ? error.message : String(error);
  process.stderr.write(`${operation}: ${detail}\n`);
  process.exitCode = 1;
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-share-groups --bootstrap-server <host:port> <action> [options]\n\n' +
    'Example:\n' +
    '  kafka-share-groups --bootstrap-server localhost:9092 --list\n\n' +
    'List, inspect, reset, and delete Kafka share groups and their offsets.\n\n' +
    'Actions:\n' +
    '  --list                            List share groups\n' +
    '  --describe                        Describe share groups\n' +
    '  --delete                          Delete empty share groups\n' +
    '  --delete-offsets                  Delete offsets for selected topics\n' +
    '  --reset-offsets                   Preview or apply a share-group offset reset\n\n' +
    'Options:\n' +
    '  --bootstrap-server <host:port>    Broker address (repeat or comma-separated)\n' +
    '  --command-config <path>           Kafka TLS and SASL connection properties\n' +
    '  --group <id>                      Share group ID (repeat for describe/delete)\n' +
    '  --all-groups                      Select every share group for describe/delete\n' +
    '  --topic <topic[:partition,...]>   Select a topic or its partitions\n' +
    '  --all-topics                      Select every topic partition in the group\n' +
    '  --state [state[,state]]           Show or filter group state\n' +
    '  --state-filter <state[,state]>    Filter --list by Empty, Stable, or Dead\n' +
    '  --members                         Show group members with --describe\n' +
    '  --offsets                         Show share offsets with --describe (default)\n' +
    '  --verbose                         Include epoch, rack, and assignment details\n' +
    '  --dry-run                         Preview --reset-offsets without applying it\n' +
    '  --execute                         Apply --reset-offsets\n' +
    '  --export                          Print the reset plan as topic,partition,offset CSV\n' +
    '  --to-current | --to-earliest | --to-latest\n' +
    '  --to-offset <offset>              Reset to a specific offset\n' +
    '  --to-datetime <datetime>          Reset to the offset at a timestamp\n' +
    '  --from-file <path>                Read a 3- or 4-column offset CSV file\n' +
    '  --timeout <ms>                    Request timeout (default: 30000)\n' +
    '  --version                         Print the installed version\n' +
    '  -h, --help                        Show this help\n',
  );
}

main().catch((error: unknown) => reportError('Kafka share-group command failed', error));
