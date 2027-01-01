#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress, type KafkaBrokerAddress } from '../client/index.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import type { KafkaListedGroup } from '../protocol/group-admin.js';
import { listOffsetsEarliestTimestamp, listOffsetsLatestTimestamp } from '../protocol/list-offsets.js';
import type { KafkaStreamsGroupDescribedGroup, KafkaStreamsGroupTaskIds } from '../protocol/streams-group.js';
import { kafkaErrorNames } from '../protocol/error-codes.js';
import { kafkaPlatformVersion } from '../version.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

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
    'all-input-topics': { type: 'boolean', default: false },
    'input-topic': { type: 'string', multiple: true },
    topic: { type: 'string', multiple: true },
    state: { type: 'boolean', default: false },
    members: { type: 'boolean', default: false },
    offsets: { type: 'boolean', default: false },
    topology: { type: 'boolean', default: false },
    verbose: { type: 'boolean', default: false },
    'state-filter': { type: 'string', multiple: true },
    'to-current': { type: 'boolean', default: false },
    'to-earliest': { type: 'boolean', default: false },
    'to-latest': { type: 'boolean', default: false },
    'shift-by': { type: 'string' },
    'to-offset': { type: 'string' },
    'to-datetime': { type: 'string' },
    'by-duration': { type: 'string' },
    'from-file': { type: 'string' },
    'dry-run': { type: 'boolean', default: false },
    execute: { type: 'boolean', default: false },
    export: { type: 'boolean', default: false },
    'delete-internal-topic': { type: 'string', multiple: true },
    'delete-all-internal-topics': { type: 'boolean', default: false },
    timeout: { type: 'string', default: '30000' },
    version: { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

type StreamsCommand = 'list' | 'describe' | 'delete' | 'delete-offsets' | 'reset-offsets';
type ResetTarget =
  | { readonly kind: 'current' }
  | { readonly kind: 'earliest' }
  | { readonly kind: 'latest' }
  | { readonly kind: 'shift'; readonly value: bigint }
  | { readonly kind: 'offset'; readonly value: bigint }
  | { readonly kind: 'timestamp'; readonly value: bigint }
  | { readonly kind: 'file'; readonly path: string };

interface TopicPartitionRef {
  readonly topic: string;
  readonly partition: number;
}

interface FileOffset extends TopicPartitionRef {
  readonly offset: bigint;
}

interface PlannedOffset extends TopicPartitionRef {
  readonly current: bigint | null;
  readonly low: bigint;
  readonly high: bigint;
  readonly offset: bigint;
}

const maxInt64 = 0x7fff_ffff_ffff_ffffn;

function usage(): string {
  return [
    'Usage: kafka-streams-groups --bootstrap-server HOST:PORT [command] [options]',
    '',
    'Example:',
    '  kafka-streams-groups --bootstrap-server localhost:9092 --list',
    '',
    'Commands:',
    '  --list                         List Streams groups',
    '  --describe                     Describe Streams group state, members, offsets, or topology',
    '  --reset-offsets                Preview or apply input-topic offset changes',
    '  --delete-offsets               Remove input-topic offsets',
    '  --delete                       Delete Streams group metadata',
    '',
    'Scope and display:',
    '  --group ID                     Streams group (repeat for describe/delete)',
    '  --all-groups                   Include every Streams group with --describe or --delete',
    '  --state                        Show group state and epochs',
    '  --members                      Show current and target task assignments',
    '  --offsets                      Show task offsets and lag',
    '  --topology                     Show the broker-recorded processing topology',
    '  --verbose                      Include member epochs and assignment details',
    '  --state-filter STATE           Filter --list results (repeatable or comma-separated)',
    '  --all-input-topics             Select every source topic in the Streams topology',
    '  --input-topic NAME             Select a source topic (repeatable)',
    '',
    'Offset reset:',
    '  --to-current | --to-earliest | --to-latest | --to-offset N',
    '  --shift-by N | --to-datetime TIME | --by-duration ISO-8601 | --from-file CSV',
    '  --dry-run                      Preview reset changes',
    '  --execute                      Apply reset changes',
    '  --export                       Print the preview as topic,partition,offset CSV',
    '',
    'Cleanup:',
    '  --delete-internal-topic NAME  Delete selected changelog or repartition topic',
    '  --delete-all-internal-topics  Delete every internal topic in the topology',
    '',
    '  --command-config FILE         Kafka client properties',
    '  --timeout MS                  Request timeout (default: 30000)',
    '  --version                     Print the installed version',
    '  -h, --help                    Show this help',
    '',
  ].join('\n');
}

function selectedCommand(): StreamsCommand {
  const selected = (['list', 'describe', 'delete', 'delete-offsets', 'reset-offsets'] as const)
    .filter((command) => parsed.values[command]);
  if (selected.length !== 1) {
    throw new KafkaProtocolError('Choose exactly one Streams group command');
  }
  return selected[0]!;
}

function selectedGroups(): string[] {
  const groups = parsed.values.group ?? [];
  if (groups.some((group) => group.trim().length === 0) || new Set(groups).size !== groups.length) {
    throw new KafkaProtocolError('--group values must be non-empty and unique');
  }
  return [...groups];
}

function selectedInputTopics(): string[] {
  const topics = [...(parsed.values['input-topic'] ?? []), ...(parsed.values.topic ?? [])];
  if (topics.some((topic) => topic.trim().length === 0) || new Set(topics).size !== topics.length) {
    throw new KafkaProtocolError('--input-topic values must be non-empty and unique');
  }
  return topics;
}

function parseTarget(): ResetTarget {
  const values = parsed.values;
  const targets = [
    values['to-current'] && 'current',
    values['to-earliest'] && 'earliest',
    values['to-latest'] && 'latest',
    values['shift-by'] !== undefined && 'shift',
    values['to-offset'] !== undefined && 'offset',
    values['to-datetime'] !== undefined && 'datetime',
    values['by-duration'] !== undefined && 'duration',
    values['from-file'] !== undefined && 'file',
  ].filter((value): value is string => Boolean(value));
  if (targets.length !== 1) {
    throw new KafkaProtocolError('Choose exactly one offset target');
  }
  switch (targets[0]) {
    case 'current': return { kind: 'current' };
    case 'earliest': return { kind: 'earliest' };
    case 'latest': return { kind: 'latest' };
    case 'shift': return { kind: 'shift', value: parseSignedInteger(values['shift-by']!, '--shift-by') };
    case 'offset': return { kind: 'offset', value: parseOffset(values['to-offset']!, '--to-offset') };
    case 'datetime': {
      const timestamp = Date.parse(values['to-datetime']!);
      if (!Number.isSafeInteger(timestamp) || timestamp < 0) {
        throw new KafkaProtocolError('--to-datetime must be a valid date and time');
      }
      return { kind: 'timestamp', value: BigInt(timestamp) };
    }
    case 'duration': {
      const timestamp = Date.now() - parseDurationMs(values['by-duration']!);
      if (!Number.isSafeInteger(timestamp) || timestamp < 0) {
        throw new KafkaProtocolError('--by-duration resolves to an invalid timestamp');
      }
      return { kind: 'timestamp', value: BigInt(timestamp) };
    }
    case 'file': return { kind: 'file', path: values['from-file']! };
    default: throw new KafkaProtocolError('Unsupported offset target');
  }
}

function parseSignedInteger(value: string, option: string): bigint {
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError(`${option} must be an integer`);
  }
  const result = BigInt(value);
  if (result < -maxInt64 || result > maxInt64) {
    throw new KafkaProtocolError(`${option} is outside the supported INT64 range`);
  }
  return result;
}

function parseOffset(value: string, option: string): bigint {
  const offset = parseSignedInteger(value, option);
  if (offset < 0n) {
    throw new KafkaProtocolError(`${option} must not be negative`);
  }
  return offset;
}

function parseDurationMs(value: string): number {
  const match = /^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$/u.exec(value);
  if (!match || !match.slice(1).some((part) => part !== undefined)) {
    throw new KafkaProtocolError('--by-duration must use an ISO-8601 duration such as PT5M or P1DT2H');
  }
  const milliseconds = Number(match[1] ?? 0) * 86_400_000 + Number(match[2] ?? 0) * 3_600_000 +
    Number(match[3] ?? 0) * 60_000 + Number(match[4] ?? 0) * 1_000;
  if (!Number.isSafeInteger(milliseconds) || milliseconds <= 0) {
    throw new KafkaProtocolError('--by-duration must be a positive safe duration');
  }
  return milliseconds;
}

function parseTimeoutMs(): number {
  const value = Number(parsed.values.timeout);
  if (!Number.isSafeInteger(value) || value < 1 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError('--timeout must be between 1 and 2147483647 milliseconds');
  }
  return value;
}

function validateOptions(command: StreamsCommand, groups: readonly string[], topics: readonly string[]): ResetTarget | undefined {
  if (command !== 'reset-offsets' && hasResetTargetOption()) {
    throw new KafkaProtocolError('Offset target options are available only with --reset-offsets');
  }
  if (command === 'list') {
    parseStateFilters();
  }
  const target = command === 'reset-offsets' ? parseTarget() : undefined;
  switch (command) {
    case 'list': validateListOptions(groups, topics); break;
    case 'describe': validateDescribeOptions(groups, topics); break;
    case 'delete': validateDeleteOptions(groups, topics); break;
    case 'delete-offsets': validateDeleteOffsetsOptions(groups, topics); break;
    case 'reset-offsets': validateResetOptions(groups, topics, target!); break;
  }
  return target;
}

function hasResetTargetOption(): boolean {
  const values = parsed.values;
  return values['to-current'] || values['to-earliest'] || values['to-latest'] ||
    values['shift-by'] !== undefined || values['to-offset'] !== undefined ||
    values['to-datetime'] !== undefined || values['by-duration'] !== undefined ||
    values['from-file'] !== undefined;
}

function parseStateFilters(): string[] {
  const normalized = new Map([
    ['empty', 'Empty'],
    ['not ready', 'Not Ready'],
    ['assigning', 'Assigning'],
    ['reconciling', 'Reconciling'],
    ['stable', 'Stable'],
    ['dead', 'Dead'],
  ]);
  const result = new Set<string>();
  for (const value of parsed.values['state-filter'] ?? []) {
    for (const state of value.split(',').map((entry) => entry.trim().toLowerCase())) {
      const canonical = normalized.get(state);
      if (!canonical) {
        throw new KafkaProtocolError('--state-filter accepts Empty, Not Ready, Assigning, Reconciling, Stable, or Dead');
      }
      result.add(canonical);
    }
  }
  return [...result];
}

function validateListOptions(groups: readonly string[], topics: readonly string[]): void {
  const values = parsed.values;
  if (groups.length > 0 || topics.length > 0 || values['all-input-topics'] || values.members || values.offsets ||
    values.topology || values.verbose || values['all-groups'] || values['delete-internal-topic']?.length ||
    values['delete-all-internal-topics'] || values.export || values.execute || values['dry-run']) {
    throw new KafkaProtocolError('--list accepts only --state and --state-filter');
  }
}

function validateDescribeOptions(groups: readonly string[], topics: readonly string[]): void {
  const values = parsed.values;
  if ((groups.length === 0 && !values['all-groups']) || (groups.length > 0 && values['all-groups']) ||
    topics.length > 0 || values['all-input-topics'] || values['delete-internal-topic']?.length ||
    values['delete-all-internal-topics'] || values['state-filter']?.length || values.export ||
    values.execute || values['dry-run']) {
    throw new KafkaProtocolError('--describe requires --group or --all-groups and accepts display options');
  }
  if ([values.state, values.members, values.offsets, values.topology].filter(Boolean).length > 1) {
    throw new KafkaProtocolError('--state, --members, --offsets, and --topology are mutually exclusive');
  }
}

function validateDeleteOptions(groups: readonly string[], topics: readonly string[]): void {
  const values = parsed.values;
  if ((groups.length === 0 && !values['all-groups']) || (groups.length > 0 && values['all-groups']) ||
    topics.length > 0 || values['all-input-topics'] || values.state || values.members || values.offsets ||
    values.topology || values.verbose || values['state-filter']?.length || values.export || values.execute ||
    values['dry-run']) {
    throw new KafkaProtocolError('--delete requires --group or --all-groups');
  }
}

function validateDeleteOffsetsOptions(groups: readonly string[], topics: readonly string[]): void {
  const values = parsed.values;
  requireSingleGroup(groups, 'delete-offsets');
  requireTopicScope(topics);
  if (values['all-groups'] || values.state || values.members || values.offsets || values.topology || values.verbose ||
    values['state-filter']?.length || values['delete-internal-topic']?.length || values['delete-all-internal-topics'] ||
    values.export || values.execute || values['dry-run']) {
    throw new KafkaProtocolError('--delete-offsets accepts one group and an input-topic scope');
  }
}

function validateResetOptions(groups: readonly string[], topics: readonly string[], target: ResetTarget): void {
  const values = parsed.values;
  requireSingleGroup(groups, 'reset-offsets');
  const fromFile = target.kind === 'file';
  const missingScope = topics.length === 0 && !values['all-input-topics'] && !fromFile;
  const conflictingScope = topics.length > 0 && values['all-input-topics'] ||
    fromFile && (topics.length > 0 || values['all-input-topics']);
  if (missingScope || conflictingScope) {
    throw new KafkaProtocolError('--reset-offsets requires --all-input-topics, --input-topic, or --from-file');
  }
  if (values['dry-run'] === values.execute) {
    throw new KafkaProtocolError('--reset-offsets requires exactly one of --dry-run or --execute');
  }
  if (values.export && values.execute) {
    throw new KafkaProtocolError('--export is available only with --dry-run');
  }
  if (values['all-groups'] || values.state || values.members || values.offsets || values.topology || values.verbose ||
    values['state-filter']?.length) {
    throw new KafkaProtocolError('--reset-offsets accepts one Streams group and an input-topic scope');
  }
  if ((values['delete-internal-topic']?.length || values['delete-all-internal-topics']) && !values.execute) {
    throw new KafkaProtocolError('Internal topics can be deleted only with --execute');
  }
}

function requireSingleGroup(groups: readonly string[], command: string): void {
  if (groups.length !== 1) {
    throw new KafkaProtocolError(`--${command} requires exactly one --group`);
  }
}

function requireTopicScope(topics: readonly string[]): void {
  if (topics.length === 0 && !parsed.values['all-input-topics']) {
    throw new KafkaProtocolError('Choose --all-input-topics or one or more --input-topic values');
  }
  if (topics.length > 0 && parsed.values['all-input-topics']) {
    throw new KafkaProtocolError('Choose either --all-input-topics or --input-topic');
  }
}

function bootstrapAddresses(values: readonly string[]): string[] {
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0 || addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('kafka-streams-groups requires --bootstrap-server');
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
  try {
    if (parsed.values.help) {
      process.stdout.write(usage());
      return;
    }
    if (parsed.values.version) {
      process.stdout.write(`${kafkaPlatformVersion}\n`);
      return;
    }
    if (parsed.positionals.length > 0) {
      throw new KafkaProtocolError('kafka-streams-groups does not accept positional arguments');
    }
    const command = selectedCommand();
    const groups = selectedGroups();
    const topics = selectedInputTopics();
    const target = validateOptions(command, groups, topics);
    const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
    const client = new KafkaClient({
      brokers: bootstrapAddresses(parsed.values['bootstrap-server'] ?? []),
      ...connectionOptions,
      clientId: 'kafka-streams-groups',
      requestTimeoutMs: parseTimeoutMs(),
      enableMetricsPush: false,
    });
    try {
      switch (command) {
        case 'list': await listStreamsGroups(client); return;
        case 'describe': await describeStreamsGroups(client, groups); return;
        case 'delete': await deleteStreamsGroups(client, groups); return;
        case 'delete-offsets': await deleteStreamsGroupOffsets(client, groups[0]!, topics); return;
        case 'reset-offsets': await resetStreamsGroupOffsets(client, groups[0]!, topics, target!); return;
      }
    } finally {
      client.disconnect();
    }
  } catch (cause) {
    process.stderr.write(`kafka-streams-groups: ${errorMessage(cause)}\n`);
    process.exitCode = 1;
  }
}

async function listStreamsGroups(client: KafkaClient): Promise<readonly KafkaListedGroup[]> {
  const states = parseStateFilters();
  const streams = await queryStreamsGroups(client, states);
  printStreamsGroupList(streams, (parsed.values.state ?? false) || states.length > 0);
  return streams;
}

async function queryStreamsGroups(
  client: KafkaClient,
  states: readonly string[] = [],
): Promise<KafkaListedGroup[]> {
  const groups = await client.admin.groups.listGroups({
    typesFilter: ['streams'],
    ...(states.length === 0 ? {} : { statesFilter: states }),
  });
  return groups.filter(isStreamsGroup).sort((left, right) => left.groupId.localeCompare(right.groupId));
}

function printStreamsGroupList(streams: readonly KafkaListedGroup[], showState: boolean): void {
  if (showState) {
    process.stdout.write('GROUP\tSTATE\n');
    for (const group of streams) {
      process.stdout.write(`${group.groupId}\t${group.state ?? 'Unknown'}\n`);
    }
  } else {
    for (const group of streams) {
      process.stdout.write(`${group.groupId}\n`);
    }
  }
}

function isStreamsGroup(group: KafkaListedGroup): boolean {
  return group.type === 'streams';
}

async function describeStreamsGroups(client: KafkaClient, requestedGroups: readonly string[]): Promise<void> {
  const available = await queryStreamsGroups(client);
  const availableById = new Map(available.map((group) => [group.groupId, group]));
  const groupIds = parsed.values['all-groups'] ? [...availableById.keys()] : [...requestedGroups];
  if (groupIds.length === 0) {
    process.stdout.write('No Streams groups found\n');
    return;
  }
  const validIds = groupIds.filter((groupId) => {
    if (availableById.has(groupId)) {
      return true;
    }
    reportError(`Group ${groupId} is not a Streams group`);
    return false;
  });
  if (validIds.length === 0) {
    return;
  }
  const groups = await client.admin.groups.describeStreamsGroups({
    groupIds: validIds,
    includeTopologyDescription: parsed.values.topology ?? false,
  });
  const failed = new Set<string>();
  const valid = groups.filter((group) => {
    if (group.errorCode !== 0) {
      reportBrokerError(`Unable to describe Streams group ${group.groupId}`, group.errorCode, group.errorMessage);
      failed.add(group.groupId);
      return false;
    }
    return true;
  });
  if (parsed.values.members) {
    printMembers(valid);
  } else if (parsed.values.offsets) {
    printOffsets(valid);
  } else if (parsed.values.topology) {
    printTopologies(valid);
  } else {
    printStates(valid);
  }
  if (failed.size > 0) {
    process.exitCode = 1;
  }
}

function printStates(groups: readonly KafkaStreamsGroupDescribedGroup[]): void {
  process.stdout.write(parsed.values.verbose
    ? 'GROUP\tSTATE\tGROUP-EPOCH\tASSIGNMENT-EPOCH\t#MEMBERS\tASSIGNOR\n'
    : 'GROUP\tSTATE\tGROUP-EPOCH\tASSIGNMENT-EPOCH\t#MEMBERS\n');
  for (const group of sortGroups(groups)) {
    const row = `${group.groupId}\t${group.groupState}\t${group.groupEpoch}\t${group.assignmentEpoch}\t${group.members.length}`;
    process.stdout.write(parsed.values.verbose ? `${row}\t${group.assignorName ?? '-'}\n` : `${row}\n`);
  }
}

function printMembers(groups: readonly KafkaStreamsGroupDescribedGroup[]): void {
  process.stdout.write(parsed.values.verbose
    ? 'GROUP\tMEMBER-ID\tCLIENT-ID\tHOST\tINSTANCE-ID\tRACK-ID\tMEMBER-EPOCH\tTOPOLOGY-EPOCH\tACTIVE\tSTANDBY\tWARMUP\tCURRENT\tTARGET\n'
    : 'GROUP\tMEMBER-ID\tCLIENT-ID\tHOST\tACTIVE\tSTANDBY\tWARMUP\n');
  for (const group of sortGroups(groups)) {
    for (const member of [...group.members].sort((left, right) => left.memberId.localeCompare(right.memberId))) {
      const counts = [
        countTasks(member.assignment.activeTasks),
        countTasks(member.assignment.standbyTasks),
        countTasks(member.assignment.warmupTasks),
      ];
      const row = `${group.groupId}\t${member.memberId}\t${member.clientId}\t${member.clientHost}`;
      if (parsed.values.verbose) {
        process.stdout.write(`${row}\t${member.instanceId ?? '-'}\t${member.rackId ?? '-'}\t${member.memberEpoch}\t${member.topologyEpoch}\t${counts.join('\t')}\t${formatTasks(member.assignment.activeTasks)}\t${formatTasks(member.targetAssignment.activeTasks)}\n`);
      } else {
        process.stdout.write(`${row}\t${counts.join('\t')}\n`);
      }
    }
  }
}

function printOffsets(groups: readonly KafkaStreamsGroupDescribedGroup[]): void {
  process.stdout.write('GROUP\tSUBTOPOLOGY\tPARTITION\tOFFSET\tEND-OFFSET\tLAG\n');
  for (const group of sortGroups(groups)) {
    const endOffsets = new Map<string, bigint>();
    for (const member of group.members) {
      for (const offset of member.taskEndOffsets) {
        endOffsets.set(taskKey(offset.subtopologyId, offset.partition), offset.offset);
      }
    }
    const offsets = group.members.flatMap(({ taskOffsets }) => taskOffsets)
      .sort((left, right) => left.subtopologyId.localeCompare(right.subtopologyId) || left.partition - right.partition);
    for (const offset of offsets) {
      const endOffset = endOffsets.get(taskKey(offset.subtopologyId, offset.partition));
      const lag = endOffset === undefined ? '-' : String(endOffset > offset.offset ? endOffset - offset.offset : 0n);
      process.stdout.write(`${group.groupId}\t${offset.subtopologyId}\t${offset.partition}\t${offset.offset}\t${endOffset ?? '-'}\t${lag}\n`);
    }
  }
}

function printTopologies(groups: readonly KafkaStreamsGroupDescribedGroup[]): void {
  for (const group of sortGroups(groups)) {
    process.stdout.write(`Topology for Streams group ${group.groupId}:\n`);
    const topology = group.topologyDescription;
    if (!topology) {
      reportError(`No topology description is stored for Streams group '${group.groupId}'`);
      continue;
    }
    for (const subtopology of topology.subtopologies) {
      process.stdout.write(`  Sub-topology: ${subtopology.subtopologyId}\n`);
      for (const node of subtopology.nodes) {
        let kind = 'Processor';
        if (node.sinkTopic !== null) {
          kind = 'Sink';
        } else if (node.sourceTopics.length > 0) {
          kind = 'Source';
        }
        const details = [
          node.sourceTopics.length === 0 ? '' : ` (topics: [${node.sourceTopics.join(', ')}])`,
          node.sinkTopic === null ? '' : ` (topic: ${node.sinkTopic})`,
          node.stores.length === 0 ? '' : ` (stores: [${node.stores.join(', ')}])`,
        ].join('');
        process.stdout.write(`    ${kind}: ${node.name}${details}\n`);
        if (node.successors.length > 0) {
          process.stdout.write(`      -> ${node.successors.join(', ')}\n`);
        }
      }
    }
    for (const store of topology.globalStores) {
      process.stdout.write(`  Global store: ${store.source.name} -> ${store.processor.name}\n`);
    }
  }
}

function sortGroups(groups: readonly KafkaStreamsGroupDescribedGroup[]): KafkaStreamsGroupDescribedGroup[] {
  return [...groups].sort((left, right) => left.groupId.localeCompare(right.groupId));
}

function countTasks(tasks: readonly KafkaStreamsGroupTaskIds[]): number {
  return tasks.reduce((total, task) => total + task.partitions.length, 0);
}

function formatTasks(tasks: readonly KafkaStreamsGroupTaskIds[]): string {
  return tasks.map((task) => `${task.subtopologyId}[${task.partitions.join(',')}]`).join(',') || '-';
}

function taskKey(subtopologyId: string, partition: number): string {
  return `${subtopologyId}\u0000${partition}`;
}

async function deleteStreamsGroups(client: KafkaClient, requestedGroups: readonly string[]): Promise<void> {
  const available = await queryStreamsGroups(client);
  const groupIds = parsed.values['all-groups'] ? available.map(({ groupId }) => groupId) : [...requestedGroups];
  if (groupIds.length === 0) {
    process.stdout.write('No Streams groups found\n');
    return;
  }
  const descriptions = await describeForMutation(client, groupIds);
  const deleteInternal = parsed.values['delete-all-internal-topics'] ||
    (parsed.values['delete-internal-topic']?.length ?? 0) > 0;
  const requestedInternalTopics = deleteInternal
    ? resolveRequestedInternalTopics(
      descriptions.flatMap((group) => [...selectedInternalTopics(group)]),
      parsed.values['delete-internal-topic'] ?? [],
      parsed.values['delete-all-internal-topics'] ?? false,
    )
    : [];
  const deletedGroups: KafkaStreamsGroupDescribedGroup[] = [];
  const internalTopics = new Set<string>();
  for (const group of descriptions) {
    if (!isEmptyGroup(group)) {
      reportError(`Streams group ${group.groupId} must be EMPTY before deletion (state: ${group.groupState})`);
      continue;
    }
    const result = await client.admin.groups.deleteGroups({ groupIds: [group.groupId] });
    const deletion = result.find(({ groupId }) => groupId === group.groupId);
    if (!deletion || deletion.errorCode !== 0) {
      reportBrokerError(`Unable to delete Streams group ${group.groupId}`, deletion?.errorCode ?? -1, deletion?.errorMessage);
      continue;
    }
    deletedGroups.push(group);
    process.stdout.write(`Deleted Streams group ${group.groupId}\n`);
    for (const name of selectedInternalTopics(group)) {
      internalTopics.add(name);
    }
  }
  if (deletedGroups.length > 0 && deleteInternal) {
    await deleteInternalTopics(client, requestedInternalTopics.filter((name) => internalTopics.has(name)));
  }
}

async function deleteStreamsGroupOffsets(
  client: KafkaClient,
  groupId: string,
  requestedTopics: readonly string[],
): Promise<void> {
  const group = await describeForMutation(client, [groupId]).then((groups) => groups[0]!);
  const topicNames = await resolveInputTopicNames(group, requestedTopics);
  const partitions = await discoverTopicPartitions(client, topicNames);
  const request = topicsByName(partitions);
  const response = await client.admin.groups.deleteOffsets({ groupId, topics: request });
  if (response.errorCode !== 0) {
    reportBrokerError(`Unable to delete offsets for Streams group ${groupId}`, response.errorCode);
    return;
  }
  for (const topic of response.topics) {
    for (const partition of topic.partitions) {
      if (partition.errorCode === 0) {
        process.stdout.write(`Deleted offsets for ${topic.name}:${partition.partitionIndex}\n`);
      } else {
        reportBrokerError(`Unable to delete ${topic.name}:${partition.partitionIndex}`, partition.errorCode);
      }
    }
  }
}

async function resetStreamsGroupOffsets(
  client: KafkaClient,
  groupId: string,
  requestedTopics: readonly string[],
  target: ResetTarget,
): Promise<void> {
  const group = await describeForMutation(client, [groupId]).then((groups) => groups[0]!);
  const deleteInternal = parsed.values['delete-all-internal-topics'] ||
    (parsed.values['delete-internal-topic']?.length ?? 0) > 0;
  const internalTopics = deleteInternal
    ? resolveRequestedInternalTopics(
      selectedInternalTopics(group),
      parsed.values['delete-internal-topic'] ?? [],
      parsed.values['delete-all-internal-topics'] ?? false,
    )
    : [];
  const fileOffsets = target.kind === 'file' ? await readOffsetFile(target.path) : undefined;
  const topicNames = fileOffsets === undefined ? await resolveInputTopicNames(group, requestedTopics) :
    await resolveFileTopicNames(group, fileOffsets);
  const discovered = await discoverTopicPartitions(client, topicNames);
  const selected = fileOffsets ?? discovered;
  const plan = await createOffsetPlan(client, groupId, selected, target, fileOffsets);
  if (plan.length === 0) {
    process.stdout.write('No Streams group offsets matched the selected input topics\n');
    return;
  }
  printOffsetPlan(groupId, plan, parsed.values.export ?? false);
  if (parsed.values.execute) {
    const applied = await applyOffsetPlan(client, groupId, plan);
    if (applied && deleteInternal) {
      await deleteInternalTopics(client, internalTopics);
    }
  }
}

async function describeForMutation(
  client: KafkaClient,
  groupIds: readonly string[],
): Promise<KafkaStreamsGroupDescribedGroup[]> {
  const available = await queryStreamsGroups(client);
  const availableIds = new Set(available.map(({ groupId }) => groupId));
  const missing = groupIds.filter((groupId) => !availableIds.has(groupId));
  if (missing.length > 0) {
    throw new KafkaProtocolError(`Group ${missing[0]} is not a Streams group`);
  }
  const groups = await client.admin.groups.describeStreamsGroups({ groupIds });
  const described = groups.filter((group) => group.errorCode === 0);
  for (const group of groups) {
    if (group.errorCode !== 0) {
      reportBrokerError(`Unable to describe Streams group ${group.groupId}`, group.errorCode, group.errorMessage);
    }
  }
  if (described.length !== groupIds.length) {
    throw new KafkaProtocolError('Unable to inspect every selected Streams group');
  }
  const active = described.find((group) => !isEmptyGroup(group));
  if (active) {
    throw new KafkaProtocolError(`Streams group ${active.groupId} must be EMPTY before this operation (state: ${active.groupState})`);
  }
  return described;
}

function isEmptyGroup(group: KafkaStreamsGroupDescribedGroup): boolean {
  return group.groupState.toLowerCase() === 'empty';
}

async function resolveInputTopicNames(
  group: KafkaStreamsGroupDescribedGroup,
  requestedTopics: readonly string[],
): Promise<string[]> {
  const sourceTopics = sourceTopicNames(group);
  if (requestedTopics.length > 0) {
    if (sourceTopics.size > 0) {
      const unknown = requestedTopics.find((topic) => !sourceTopics.has(topic));
      if (unknown) {
        throw new KafkaProtocolError(`${unknown} is not a source topic in Streams group ${group.groupId}`);
      }
    }
    return [...requestedTopics];
  }
  if (sourceTopics.size === 0) {
    throw new KafkaProtocolError(`Streams group ${group.groupId} has no recorded source-topic topology`);
  }
  return [...sourceTopics].sort((left, right) => left.localeCompare(right));
}

function sourceTopicNames(group: KafkaStreamsGroupDescribedGroup): Set<string> {
  return new Set(group.topology?.subtopologies?.flatMap(({ sourceTopics }) => sourceTopics) ?? []);
}

async function resolveFileTopicNames(
  group: KafkaStreamsGroupDescribedGroup,
  offsets: readonly TopicPartitionRef[],
): Promise<string[]> {
  const topics = [...new Set(offsets.map(({ topic }) => topic))];
  return resolveInputTopicNames(group, topics);
}

async function discoverTopicPartitions(client: KafkaClient, topicNames: readonly string[]): Promise<TopicPartitionRef[]> {
  const metadata = await client.fetchMetadata(topicNames);
  const results: TopicPartitionRef[] = [];
  for (const name of topicNames) {
    const topic = metadata.topics.find((entry) => entry.name === name);
    if (!topic || topic.errorCode !== 0) {
      throw new KafkaProtocolError(`Could not load partitions for input topic ${name}`);
    }
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        throw new KafkaProtocolError(`Could not load ${name} partition ${partition.partitionIndex}`);
      }
      results.push({ topic: name, partition: partition.partitionIndex });
    }
  }
  return results;
}

function topicsByName(partitions: readonly TopicPartitionRef[]): { readonly name: string; readonly partitions: number[] }[] {
  const grouped = new Map<string, Set<number>>();
  for (const { topic, partition } of partitions) {
    const topicPartitions = grouped.get(topic) ?? new Set<number>();
    topicPartitions.add(partition);
    grouped.set(topic, topicPartitions);
  }
  return [...grouped].sort(([left], [right]) => left.localeCompare(right)).map(([name, values]) => ({
    name,
    partitions: [...values].sort((left, right) => left - right),
  }));
}

async function createOffsetPlan(
  client: KafkaClient,
  groupId: string,
  selected: readonly TopicPartitionRef[],
  target: ResetTarget,
  fileOffsets: readonly FileOffset[] | undefined,
): Promise<PlannedOffset[]> {
  const [currentOffsets, earliest, latest] = await Promise.all([
    currentGroupOffsets(client, groupId),
    offsetsAt(client, selected, listOffsetsEarliestTimestamp),
    offsetsAt(client, selected, listOffsetsLatestTimestamp),
  ]);
  const timestampOffsets = target.kind === 'timestamp' ? await offsetsAt(client, selected, target.value) : undefined;
  const fileOffsetsByPartition = new Map((fileOffsets ?? []).map((entry) => [partitionKey(entry), entry.offset]));
  const plans: PlannedOffset[] = [];
  for (const partition of selected) {
    const key = partitionKey(partition);
    const low = earliest.get(key);
    const high = latest.get(key);
    if (low === undefined || high === undefined) {
      throw new KafkaProtocolError(`Could not load offset bounds for ${partition.topic}:${partition.partition}`);
    }
    const current = currentOffsets.get(key) ?? null;
    let offset = targetOffset(target, partition, current, low, high,
      timestampOffsets?.get(key), fileOffsetsByPartition.get(key));
    if (offset < low) {
      offset = low;
    } else if (offset > high) {
      offset = high;
    }
    plans.push({ ...partition, current, low, high, offset });
  }
  return plans.sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition);
}

function missingFileOffset(partition: TopicPartitionRef): bigint {
  throw new KafkaProtocolError(`No offset-file value was loaded for ${partition.topic}:${partition.partition}`);
}

function targetOffset(
  target: ResetTarget,
  partition: TopicPartitionRef,
  current: bigint | null,
  low: bigint,
  high: bigint,
  timestampOffset: bigint | undefined,
  fileOffset: bigint | undefined,
): bigint {
  switch (target.kind) {
    case 'current': return current ?? low;
    case 'earliest': return low;
    case 'latest': return high;
    case 'offset': return target.value;
    case 'shift': return (current ?? low) + target.value;
    case 'timestamp': return timestampOffset === undefined || timestampOffset < 0n ? high : timestampOffset;
    case 'file': return fileOffset ?? missingFileOffset(partition);
  }
}

async function currentGroupOffsets(client: KafkaClient, groupId: string): Promise<Map<string, bigint>> {
  const response = await client.admin.groups.fetchOffsets({ groupId });
  if (response.errorCode !== 0) {
    throw new KafkaBrokerError(response.errorCode, `Could not fetch Streams group offsets for ${groupId}`);
  }
  const offsets = new Map<string, bigint>();
  for (const topic of response.topics) {
    if (topic.name === null || topic.name === undefined) {
      continue;
    }
    for (const partition of topic.partitions) {
      if (partition.errorCode === 0 && partition.committedOffset >= 0n) {
        offsets.set(partitionKey({ topic: topic.name, partition: partition.partitionIndex }), partition.committedOffset);
      }
    }
  }
  return offsets;
}

async function offsetsAt(
  client: KafkaClient,
  partitions: readonly TopicPartitionRef[],
  timestamp: bigint,
): Promise<Map<string, bigint>> {
  if (partitions.length === 0) {
    return new Map();
  }
  const response = await client.admin.topics.listOffsets({
    partitions: partitions.map(({ topic, partition }) => ({ topic, partition, timestamp })),
  });
  const offsets = new Map<string, bigint>();
  for (const topic of response.topics) {
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        throw new KafkaProtocolError(`Could not load offset for ${topic.name}:${partition.partitionIndex}`);
      }
      offsets.set(partitionKey({ topic: topic.name, partition: partition.partitionIndex }), partition.offset);
    }
  }
  return offsets;
}

async function readOffsetFile(path: string): Promise<FileOffset[]> {
  const contents = await readFile(path, 'utf8');
  const entries: FileOffset[] = [];
  for (const [lineIndex, raw] of contents.split(/\r?\n/u).entries()) {
    const line = raw.trim();
    if (line.length === 0 || line.startsWith('#')) {
      continue;
    }
    const fields = parseOffsetCsvLine(line, lineIndex + 1);
    if (fields[0]?.toLowerCase() === 'topic' && fields[1]?.toLowerCase() === 'partition' &&
      fields[2]?.toLowerCase() === 'offset') {
      continue;
    }
    const [topic = '', partitionText = '', offsetText = ''] = fields;
    if (fields.length !== 3 || topic.trim().length === 0 || !/^\d+$/u.test(partitionText) || !/^\d+$/u.test(offsetText)) {
      throw new KafkaProtocolError(`Invalid offset CSV at line ${lineIndex + 1}; expected topic,partition,offset`);
    }
    const partition = Number(partitionText);
    if (!Number.isSafeInteger(partition) || partition < 0 || partition > 0x7fff_ffff) {
      throw new KafkaProtocolError(`Invalid partition at offset CSV line ${lineIndex + 1}`);
    }
    const offset = parseOffset(offsetText, `offset CSV line ${lineIndex + 1}`);
    entries.push({ topic, partition, offset });
  }
  if (entries.length === 0) {
    throw new KafkaProtocolError('Offset CSV has no data rows');
  }
  if (new Set(entries.map(partitionKey)).size !== entries.length) {
    throw new KafkaProtocolError('Offset CSV repeats a topic partition');
  }
  return entries;
}

function parseOffsetCsvLine(line: string, lineNumber: number): string[] {
  const fields: string[] = [];
  let index = 0;
  while (index <= line.length) {
    const quoted = line[index] === '"';
    let value = '';
    if (quoted) {
      index += 1;
      let closed = false;
      while (index < line.length) {
        if (line[index] !== '"') {
          value += line[index];
          index += 1;
          continue;
        }
        if (line[index + 1] === '"') {
          value += '"';
          index += 2;
          continue;
        }
        index += 1;
        closed = true;
        break;
      }
      if (!closed) {
        throw new KafkaProtocolError(`Invalid offset CSV at line ${lineNumber}; unclosed quoted field`);
      }
      while (line[index] === ' ' || line[index] === '\t') {
        index += 1;
      }
      if (index < line.length && line[index] !== ',') {
        throw new KafkaProtocolError(`Invalid offset CSV at line ${lineNumber}; expected a comma after quoted field`);
      }
    } else {
      const start = index;
      while (index < line.length && line[index] !== ',') {
        index += 1;
      }
      value = line.slice(start, index).trim();
      if (value.includes('"')) {
        throw new KafkaProtocolError(`Invalid offset CSV at line ${lineNumber}; quote fields that contain quotes`);
      }
    }
    fields.push(value);
    if (index >= line.length) {
      break;
    }
    index += 1;
    if (index === line.length) {
      fields.push('');
      break;
    }
  }
  return fields;
}

function partitionKey(partition: TopicPartitionRef): string {
  return `${partition.topic}\u0000${partition.partition}`;
}

function selectedInternalTopics(group: KafkaStreamsGroupDescribedGroup): Set<string> {
  const names = new Set<string>();
  for (const topology of group.topology?.subtopologies ?? []) {
    for (const info of [...topology.stateChangelogTopics, ...topology.repartitionSourceTopics]) {
      names.add(info.name);
    }
    for (const name of topology.repartitionSinkTopics) {
      names.add(name);
    }
  }
  return names;
}

function resolveRequestedInternalTopics(
  available: readonly string[] | Set<string>,
  requested: readonly string[],
  all: boolean,
): string[] {
  const names = new Set(available);
  if (all) {
    return [...names].sort((left, right) => left.localeCompare(right));
  }
  const unknown = requested.find((name) => !names.has(name));
  if (unknown) {
    throw new KafkaProtocolError(`${unknown} is not an internal topic in the selected Streams topology`);
  }
  return [...new Set(requested)].sort((left, right) => left.localeCompare(right));
}

async function deleteInternalTopics(client: KafkaClient, topics: readonly string[]): Promise<void> {
  if (topics.length === 0) {
    return;
  }
  const response = await client.admin.topics.deleteTopics({ topics });
  for (const result of response.topics) {
    if (result.errorCode === 0) {
      process.stdout.write(`Deleted internal topic ${result.name}\n`);
    } else {
        reportBrokerError(`Unable to delete internal topic ${result.name}`, result.errorCode);
    }
  }
}

function printOffsetPlan(groupId: string, plan: readonly PlannedOffset[], exportCsv: boolean): void {
  if (exportCsv) {
    process.stdout.write('topic,partition,offset\n');
    for (const item of plan) {
      process.stdout.write(`${csv(item.topic)},${item.partition},${item.offset}\n`);
    }
    return;
  }
  process.stdout.write('GROUP\tTOPIC\tPARTITION\tCURRENT-OFFSET\tNEW-OFFSET\tLOG-START\tLOG-END\n');
  for (const item of plan) {
    process.stdout.write(`${groupId}\t${item.topic}\t${item.partition}\t${item.current ?? '-'}\t${item.offset}\t${item.low}\t${item.high}\n`);
  }
}

async function applyOffsetPlan(client: KafkaClient, groupId: string, plan: readonly PlannedOffset[]): Promise<boolean> {
  const topics = new Map<string, PlannedOffset[]>();
  for (const item of plan) {
    const partitions = topics.get(item.topic) ?? [];
    partitions.push(item);
    topics.set(item.topic, partitions);
  }
  const response = await client.admin.groups.alterOffsets({
    groupId,
    topics: [...topics].map(([name, partitions]) => ({
      name,
      partitions: partitions.map(({ partition, offset }) => ({
        partitionIndex: partition,
        committedOffset: offset,
        committedLeaderEpoch: -1,
        committedMetadata: null,
      })),
    })),
  });
  let success = true;
  const expected = new Set(plan.map(partitionKey));
  const returned = new Set<string>();
  for (const topic of response.topics) {
    if (topic.name === null || topic.name === undefined) {
      success = false;
      reportError('Broker returned offset results without a topic name');
      continue;
    }
    for (const partition of topic.partitions) {
      const key = partitionKey({ topic: topic.name, partition: partition.partitionIndex });
      if (!expected.has(key)) {
        success = false;
        reportError(`Broker returned an unexpected offset result for ${topic.name}:${partition.partitionIndex}`);
        continue;
      }
      if (returned.has(key)) {
        success = false;
        reportError(`Broker returned duplicate offset results for ${topic.name}:${partition.partitionIndex}`);
        continue;
      }
      returned.add(key);
      if (partition.errorCode === 0) {
        process.stdout.write(`Updated ${topic.name}:${partition.partitionIndex}\n`);
      } else {
        success = false;
        reportBrokerError(`Unable to update ${topic.name}:${partition.partitionIndex}`, partition.errorCode);
      }
    }
  }
  for (const item of plan) {
    if (!returned.has(partitionKey(item))) {
      success = false;
      reportError(`Broker returned no offset result for ${item.topic}:${item.partition}`);
    }
  }
  return success;
}

function csv(value: string): string {
  return /[",\r\n]/u.test(value) ? `"${value.replaceAll('"', '""')}"` : value;
}

function reportBrokerError(message: string, errorCode: number, errorMessage?: string | null): void {
  const errorName = kafkaErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
  reportError(`${message}: ${errorMessage ?? errorName}`);
}

function reportError(message: string): void {
  process.stderr.write(`${message}\n`);
  process.exitCode = 1;
}

function errorMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

void main();
