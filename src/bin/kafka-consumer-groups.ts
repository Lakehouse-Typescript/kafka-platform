#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { parseArgs } from './cli-arguments.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { KafkaClient, parseBrokerAddress, type KafkaBrokerAddress } from '../client/index.js';
import { decodeConsumerAssignment } from '../protocol/consumer.js';
import { kafkaErrorNames } from '../protocol/error-codes.js';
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
    'all-topics': { type: 'boolean', default: false },
    topic: { type: 'string', multiple: true },
    type: { type: 'string', multiple: true },
    'state-filter': { type: 'string', multiple: true },
    state: { type: 'boolean', default: false },
    members: { type: 'boolean', default: false },
    offsets: { type: 'boolean', default: false },
    'dry-run': { type: 'boolean', default: false },
    execute: { type: 'boolean', default: false },
    export: { type: 'boolean', default: false },
    'to-current': { type: 'boolean', default: false },
    'to-earliest': { type: 'boolean', default: false },
    'to-latest': { type: 'boolean', default: false },
    'shift-by': { type: 'string' },
    'to-offset': { type: 'string' },
    'to-datetime': { type: 'string' },
    'by-duration': { type: 'string' },
    'from-file': { type: 'string' },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

type GroupCommand = 'list' | 'describe' | 'delete' | 'delete-offsets' | 'reset-offsets';
type TopicSelection = { readonly topic: string; readonly partition: number | null };
type ResetTarget =
  | { readonly kind: 'current' }
  | { readonly kind: 'earliest' }
  | { readonly kind: 'latest' }
  | { readonly kind: 'shift'; readonly value: bigint }
  | { readonly kind: 'offset'; readonly value: bigint }
  | { readonly kind: 'timestamp'; readonly value: bigint }
  | { readonly kind: 'file'; readonly offsets: readonly ResetOffset[] };
interface ResetOffset {
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
}
interface PlannedOffset extends ResetOffset {
  readonly current: bigint | null;
  readonly logEnd: bigint;
}
interface DescribedMember {
  readonly memberId: string;
  readonly clientId: string;
  readonly clientHost: string;
  readonly assigned: readonly TopicSelection[];
}

const maxInt64 = 0x7fff_ffff_ffff_ffffn;

function selectedCommand(): GroupCommand {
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

function parseTopicSelections(values: readonly string[]): TopicSelection[] {
  const selections = values.map((value): TopicSelection => {
    const separator = value.lastIndexOf(':');
    if (separator > 0 && /^\d+$/u.test(value.slice(separator + 1))) {
      return {
        topic: value.slice(0, separator),
        partition: parseInteger(value.slice(separator + 1), '--topic partition', 0, 0x7fff_ffff),
      };
    }
    if (value.includes(':')) {
      throw new KafkaProtocolError(`Invalid --topic value '${value}'. Use topic or topic:partition`);
    }
    return { topic: value, partition: null };
  });
  if (selections.some(({ topic }) => topic.length === 0)) {
    throw new KafkaProtocolError('--topic values must include a topic name');
  }
  const seen = new Set<string>();
  for (const selection of selections) {
    const key = `${selection.topic}\u0000${selection.partition ?? '*'}`;
    if (seen.has(key)) {
      throw new KafkaProtocolError(`--topic repeats ${selection.topic}${selection.partition === null ? '' : `:${selection.partition}`}`);
    }
    seen.add(key);
  }
  return selections;
}

function parseInteger(value: string, option: string, minimum: number, maximum: number): number {
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError(`${option} must be an integer`);
  }
  const parsedValue = Number(value);
  if (!Number.isSafeInteger(parsedValue) || parsedValue < minimum || parsedValue > maximum) {
    throw new KafkaProtocolError(`${option} must be between ${minimum} and ${maximum}`);
  }
  return parsedValue;
}

function parseOffset(value: string, option: string): bigint {
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError(`${option} must be an integer`);
  }
  const parsedValue = BigInt(value);
  if (parsedValue < 0n || parsedValue > maxInt64) {
    throw new KafkaProtocolError(`${option} must be between 0 and ${maxInt64}`);
  }
  return parsedValue;
}

function parseTarget(): ResetTarget {
  const values = parsed.values;
  const selected = [
    values['to-current'] && 'current',
    values['to-earliest'] && 'earliest',
    values['to-latest'] && 'latest',
    values['shift-by'] !== undefined && 'shift',
    values['to-offset'] !== undefined && 'offset',
    values['to-datetime'] !== undefined && 'datetime',
    values['by-duration'] !== undefined && 'duration',
    values['from-file'] !== undefined && 'file',
  ].filter((value): value is string => Boolean(value));
  if (selected.length !== 1) {
    throw new KafkaProtocolError('Choose exactly one offset target: --to-current, --to-earliest, --to-latest, --shift-by, --to-offset, --to-datetime, --by-duration, or --from-file');
  }
  switch (selected[0]) {
    case 'current': return { kind: 'current' };
    case 'earliest': return { kind: 'earliest' };
    case 'latest': return { kind: 'latest' };
    case 'shift': return { kind: 'shift', value: parseShift(values['shift-by']!) };
    case 'offset': return { kind: 'offset', value: parseOffset(values['to-offset']!, '--to-offset') };
    case 'datetime': {
      const timestamp = Date.parse(values['to-datetime']!);
      if (!Number.isSafeInteger(timestamp) || timestamp < 0) {
        throw new KafkaProtocolError('--to-datetime must be a valid date and time');
      }
      return { kind: 'timestamp', value: BigInt(timestamp) };
    }
    case 'duration': {
      const durationMs = parseDurationMs(values['by-duration']!);
      const timestamp = Date.now() - durationMs;
      if (!Number.isSafeInteger(timestamp) || timestamp < 0) {
        throw new KafkaProtocolError('--by-duration resolves to an invalid timestamp');
      }
      return { kind: 'timestamp', value: BigInt(timestamp) };
    }
    case 'file': return { kind: 'file', offsets: [] };
    default: throw new KafkaProtocolError('Unsupported offset target');
  }
}

function parseShift(value: string): bigint {
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError('--shift-by must be an integer');
  }
  const shift = BigInt(value);
  if (shift < -maxInt64 || shift > maxInt64) {
    throw new KafkaProtocolError(`--shift-by must be between ${-maxInt64} and ${maxInt64}`);
  }
  return shift;
}

function parseDurationMs(value: string): number {
  const match = /^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$/u.exec(value);
  if (!match || !match.slice(1).some((part) => part !== undefined)) {
    throw new KafkaProtocolError('--by-duration must use an ISO-8601 duration such as PT5M or P1DT2H');
  }
  const milliseconds = Number(match[1] ?? 0) * 86_400_000 +
    Number(match[2] ?? 0) * 3_600_000 + Number(match[3] ?? 0) * 60_000 +
    Number(match[4] ?? 0) * 1_000;
  if (!Number.isSafeInteger(milliseconds) || milliseconds <= 0) {
    throw new KafkaProtocolError('--by-duration must be a positive, safe ISO-8601 duration');
  }
  return milliseconds;
}

function validateOptions(command: GroupCommand, groups: readonly string[], topics: readonly TopicSelection[]): void {
  switch (command) {
    case 'list': validateListOptions(groups, topics); return;
    case 'describe': validateDescribeOptions(groups, topics); return;
    case 'delete': validateDeleteOptions(groups, topics); return;
    case 'delete-offsets': validateDeleteOffsetsOptions(groups, topics); return;
    case 'reset-offsets': validateResetOptions(groups, topics); return;
  }
}

function validateListOptions(groups: readonly string[], topics: readonly TopicSelection[]): void {
  const values = parsed.values;
  if (groups.length > 0 || topics.length > 0 || values['all-groups'] || values['all-topics'] ||
    values.state || values.members || values.offsets || values['dry-run'] || values.execute || values.export ||
    values['reset-offsets']) {
    throw new KafkaProtocolError('--list accepts only --state-filter and --type filters');
  }
  for (const groupType of values.type ?? []) {
    if (!['classic', 'consumer'].includes(groupType.toLowerCase())) {
      throw new KafkaProtocolError('--type must be classic or consumer');
    }
  }
}

function validateDescribeOptions(groups: readonly string[], topics: readonly TopicSelection[]): void {
  const values = parsed.values;
  if ((groups.length === 0 && !values['all-groups']) || (groups.length > 0 && values['all-groups'])) {
    throw new KafkaProtocolError('--describe requires one or more --group values or --all-groups');
  }
  if (topics.length > 0 || values['all-topics'] || values.execute || values.export || values['dry-run']) {
    throw new KafkaProtocolError('--describe does not accept offset-reset options');
  }
  if ([values.state, values.members, values.offsets].filter(Boolean).length > 1) {
    throw new KafkaProtocolError('--state, --members, and --offsets are mutually exclusive');
  }
  rejectListFilters();
}

function validateDeleteOptions(groups: readonly string[], topics: readonly TopicSelection[]): void {
  requireGroups(groups, 'delete');
  const values = parsed.values;
  if (topics.length > 0 || values['all-groups'] || values['all-topics'] || values.state || values.members ||
    values.offsets || values['dry-run'] || values.execute || values.export) {
    throw new KafkaProtocolError('--delete accepts only --group values');
  }
  rejectListFilters();
}

function validateDeleteOffsetsOptions(groups: readonly string[], topics: readonly TopicSelection[]): void {
  requireSingleGroup(groups, 'delete-offsets');
  const values = parsed.values;
  if (topics.length === 0 || values['all-groups'] || values['all-topics'] || values.state || values.members ||
    values.offsets || values['dry-run'] || values.execute || values.export) {
    throw new KafkaProtocolError('--delete-offsets requires --group and one or more --topic values');
  }
  rejectListFilters();
}

function validateResetOptions(groups: readonly string[], topics: readonly TopicSelection[]): void {
  requireSingleGroup(groups, 'reset-offsets');
  const values = parsed.values;
  const fromFile = parseTarget().kind === 'file';
  if ((topics.length === 0 && !values['all-topics'] && !fromFile) ||
    (topics.length > 0 && values['all-topics'])) {
    throw new KafkaProtocolError('--reset-offsets requires exactly one of --all-topics, --topic, or --from-file');
  }
  if (fromFile && (topics.length > 0 || values['all-topics'])) {
    throw new KafkaProtocolError('--from-file supplies its own topic and partition scope');
  }
  if (values['dry-run'] && values.execute) {
    throw new KafkaProtocolError('--dry-run and --execute cannot be combined');
  }
  if (values.export && values.execute) {
    throw new KafkaProtocolError('--export is a preview mode and cannot be combined with --execute');
  }
  if (values['all-groups'] || values.state || values.members || values.offsets) {
    throw new KafkaProtocolError('--reset-offsets accepts one consumer group and an offset target');
  }
  rejectListFilters();
}

function rejectListFilters(): void {
  if (parsed.values['state-filter'] !== undefined || parsed.values.type !== undefined) {
    throw new KafkaProtocolError('--state-filter and --type are available with --list');
  }
}

function requireGroups(groups: readonly string[], command: GroupCommand): void {
  if (groups.length === 0) {
    throw new KafkaProtocolError(`--${command} requires at least one --group`);
  }
}

function requireSingleGroup(groups: readonly string[], command: GroupCommand): void {
  if (groups.length !== 1) {
    throw new KafkaProtocolError(`--${command} requires exactly one --group`);
  }
}

function bootstrapAddresses(values: readonly string[]): string[] {
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0 || addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('kafka-consumer-groups requires --bootstrap-server');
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
    throw new KafkaProtocolError('kafka-consumer-groups does not accept positional arguments');
  }
  const command = selectedCommand();
  const groups = parseGroups();
  const topics = parseTopicSelections(parsed.values.topic ?? []);
  validateOptions(command, groups, topics);
  const brokers = bootstrapAddresses(parsed.values['bootstrap-server'] ?? []);
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = new KafkaClient({
    brokers,
    ...connectionOptions,
    clientId: 'kafka-consumer-groups',
    enableMetricsPush: false,
  });
  try {
    switch (command) {
      case 'list': await listGroups(client); return;
      case 'describe': await describeGroups(client, groups); return;
      case 'delete': await deleteGroups(client, groups); return;
      case 'delete-offsets': await deleteGroupOffsets(client, groups[0]!, topics); return;
      case 'reset-offsets': await resetGroupOffsets(client, groups[0]!, topics); return;
    }
  } finally {
    client.disconnect();
  }
}

async function listGroups(client: KafkaClient): Promise<void> {
  const requestedTypes = new Set((parsed.values.type ?? []).map((type) => type.toLowerCase()));
  const requestedStates = new Set((parsed.values['state-filter'] ?? []).map((state) => state.toLowerCase()));
  const groups = (await client.admin.groups.listGroups())
    .filter(isConsumerGroup)
    .filter(({ type, protocolType }) => requestedTypes.size === 0 || requestedTypes.has(type ?? protocolType))
    .filter(({ state }) => requestedStates.size === 0 || requestedStates.has(state?.toLowerCase() ?? ''))
    .sort((left, right) => left.groupId.localeCompare(right.groupId));
  process.stdout.write('GROUP\tTYPE\tSTATE\tPROTOCOL\n');
  for (const group of groups) {
    process.stdout.write(`${group.groupId}\t${group.type ?? 'classic'}\t${group.state ?? 'Unknown'}\t${group.protocolType || '-'}\n`);
  }
}

function isConsumerGroup(group: { readonly type?: string; readonly protocolType: string }): boolean {
  return group.type === 'consumer' || (group.type === 'classic' &&
      (group.protocolType === 'consumer' || group.protocolType === '')) ||
    (group.type === undefined && (group.protocolType === 'consumer' || group.protocolType === ''));
}

async function describeGroups(client: KafkaClient, requestedGroups: readonly string[]): Promise<void> {
  const listed = await client.admin.groups.listGroups();
  const available = new Map(listed.filter(isConsumerGroup).map((group) => [group.groupId, group]));
  const groupIds = parsed.values['all-groups']
    ? [...available.keys()].sort((left, right) => left.localeCompare(right))
    : requestedGroups;
  if (groupIds.length === 0) {
    process.stdout.write('No consumer groups found\n');
    return;
  }
  const mode = describeMode();
  if (mode === 'state') {
    process.stdout.write('GROUP\tSTATE\tASSIGNMENT-STRATEGY\tMEMBERS\n');
  } else if (mode === 'members') {
    process.stdout.write('GROUP\tCONSUMER-ID\tHOST\tCLIENT-ID\t#PARTITIONS\tASSIGNMENT\n');
  }
  const descriptions = await mapConcurrent(groupIds, 4, async (groupId) => {
    const listedGroup = available.get(groupId);
    try {
      if (listedGroup?.type === 'consumer') {
        const [group] = await client.admin.groups.describeConsumerGroups({ groupIds: [groupId] });
        return { groupId, group, modern: true as const };
      }
      const [group] = await client.admin.groups.describeGroups({ groupIds: [groupId] });
      return { groupId, group, modern: false as const };
    } catch (error) {
      reportError(`Unable to describe group ${groupId}`, error);
      return undefined;
    }
  });
  for (const description of descriptions) {
    if (!description?.group) {
      continue;
    }
    if (description.group.errorCode !== 0) {
      reportBrokerError(`Unable to describe group ${description.groupId}`, description.group.errorCode,
        'errorMessage' in description.group ? description.group.errorMessage : undefined);
      continue;
    }
    const members = groupMembers(description.group, description.modern);
    const state = description.group.groupState;
    if (mode === 'state') {
      const strategy = description.modern ? description.group.assignorName : description.group.protocolData;
      process.stdout.write(`${description.groupId}\t${state}\t${strategy || '-'}\t${members.length}\n`);
    } else if (mode === 'members') {
      for (const member of members) {
        process.stdout.write(
          `${description.groupId}\t${member.memberId}\t${member.clientHost}\t${member.clientId}\t` +
          `${member.assigned.length}\t` +
          `${formatAssignment(member.assigned)}\n`,
        );
      }
    } else {
      process.stdout.write(`GROUP ${description.groupId}\tSTATE ${state}\n`);
      await describeGroupOffsets(client, description.groupId, members);
    }
  }
}

function describeMode(): 'state' | 'members' | 'offsets' {
  if (parsed.values.state) {
    return 'state';
  }
  if (parsed.values.members) {
    return 'members';
  }
  return 'offsets';
}

function groupMembers(
  group: Awaited<ReturnType<KafkaClient['admin']['groups']['describeGroups']>>[number] |
    Awaited<ReturnType<KafkaClient['admin']['groups']['describeConsumerGroups']>>[number],
  modern: boolean,
): DescribedMember[] {
  if (modern) {
    const consumerGroup = group as Awaited<ReturnType<KafkaClient['admin']['groups']['describeConsumerGroups']>>[number];
    return consumerGroup.members.map((member) => ({
      memberId: member.memberId,
      clientId: member.clientId,
      clientHost: member.clientHost,
      assigned: member.assignment.topicPartitions.flatMap(({ topicName, partitions }) =>
        partitions.map((partition) => ({ topic: topicName, partition }))),
    }));
  }
  const classicGroup = group as Awaited<ReturnType<KafkaClient['admin']['groups']['describeGroups']>>[number];
  return classicGroup.members.map((member) => {
    let assigned: TopicSelection[] = [];
    try {
      assigned = decodeConsumerAssignment(member.memberAssignment)
        .flatMap(({ topic, partitions }) => partitions.map((partition) => ({ topic, partition })));
    } catch {
      assigned = [];
    }
    return {
      memberId: member.memberId,
      clientId: member.clientId,
      clientHost: member.clientHost,
      assigned,
    };
  });
}

function formatAssignment(assignment: readonly TopicSelection[]): string {
  return assignment.map(({ topic, partition }) => `${topic}:${partition ?? '*'}`).join(',') || '-';
}

async function describeGroupOffsets(
  client: KafkaClient,
  groupId: string,
  members: readonly DescribedMember[],
): Promise<void> {
  let response;
  try {
    response = await client.admin.groups.fetchOffsets({ groupId });
  } catch (error) {
    reportError(`Unable to fetch offsets for group ${groupId}`, error);
    return;
  }
  if (response.errorCode !== 0) {
    reportBrokerError(`Unable to fetch offsets for group ${groupId}`, response.errorCode);
    return;
  }
  const offsets = response.topics.flatMap((topic) => (topic.name === null ? [] : topic.partitions.map((partition) => ({
    topic: topic.name!,
    partition: partition.partitionIndex,
    offset: partition.committedOffset,
    errorCode: partition.errorCode,
  }))));
  const bounds = await fetchGroupLogEnds(client, offsets);
  const memberByPartition = assignedMembersByPartition(members);
  process.stdout.write('GROUP\tTOPIC\tPARTITION\tCURRENT-OFFSET\tLOG-END-OFFSET\tLAG\tCONSUMER-ID\tHOST\tCLIENT-ID\n');
  for (const entry of offsets.sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition)) {
    if (entry.errorCode !== 0) {
      reportBrokerError(`Unable to fetch ${entry.topic} partition ${entry.partition}`, entry.errorCode);
      continue;
    }
    const current = entry.offset < 0n ? null : entry.offset;
    const logEnd = bounds.get(`${entry.topic}\u0000${entry.partition}`) ?? null;
    let lag: bigint | null = null;
    if (current !== null && logEnd !== null) {
      lag = logEnd > current ? logEnd - current : 0n;
    }
    const member = memberByPartition.get(`${entry.topic}\u0000${entry.partition}`);
    process.stdout.write(
      `${groupId}\t${entry.topic}\t${entry.partition}\t${current?.toString() ?? '-'}\t${logEnd?.toString() ?? '-'}\t` +
      `${lag?.toString() ?? '-'}\t${member?.memberId ?? '-'}\t${member?.clientHost ?? '-'}\t${member?.clientId ?? '-'}\n`,
    );
  }
}

async function fetchGroupLogEnds(
  client: KafkaClient,
  offsets: readonly { readonly topic: string }[],
): Promise<Map<string, bigint>> {
  const topics = new Set(offsets.map(({ topic }) => topic));
  const bounds = new Map<string, bigint>();
  await Promise.all([...topics].map(async (topic) => {
    try {
      const topicBounds = await client.admin.topics.fetchOffsetBounds(topic);
      for (const entry of topicBounds) {
        bounds.set(`${topic}\u0000${entry.partition}`, entry.high);
      }
    } catch (error) {
      reportError(`Unable to fetch log end offsets for ${topic}`, error);
    }
  }));
  return bounds;
}

function assignedMembersByPartition(members: readonly DescribedMember[]): Map<string, DescribedMember> {
  const memberByPartition = new Map<string, DescribedMember>();
  for (const member of members) {
    for (const entry of member.assigned) {
      if (entry.partition !== null) {
        memberByPartition.set(`${entry.topic}\u0000${entry.partition}`, member);
      }
    }
  }
  return memberByPartition;
}

async function deleteGroups(client: KafkaClient, groupIds: readonly string[]): Promise<void> {
  const response = await client.admin.groups.deleteGroups({ groupIds });
  for (const result of response) {
    if (result.errorCode !== 0) {
      reportBrokerError(`Unable to delete group ${result.groupId}`, result.errorCode, result.errorMessage);
    } else {
      process.stdout.write(`Deleted group ${result.groupId}\n`);
    }
  }
}

async function deleteGroupOffsets(
  client: KafkaClient,
  groupId: string,
  selections: readonly TopicSelection[],
): Promise<void> {
  const current = await client.admin.groups.fetchOffsets({ groupId });
  if (current.errorCode !== 0) {
    reportBrokerError(`Unable to fetch offsets for group ${groupId}`, current.errorCode);
    return;
  }
  const selected = new Map<string, Set<number>>();
  for (const selection of selections) {
    const topic = current.topics.find(({ name }) => name === selection.topic);
    if (!topic) {
      process.stderr.write(`Group ${groupId} has no committed offsets for ${selection.topic}\n`);
      process.exitCode = 1;
      continue;
    }
    const partitions = selected.get(selection.topic) ?? new Set<number>();
    const matched = topic.partitions.filter((partition) =>
      selection.partition === null || partition.partitionIndex === selection.partition);
    if (matched.length === 0) {
      process.stderr.write(`Group ${groupId} has no committed offset for ${selection.topic}${selection.partition === null ? '' : `:${selection.partition}`}\n`);
      process.exitCode = 1;
    }
    for (const partition of matched) {
      partitions.add(partition.partitionIndex);
    }
    selected.set(selection.topic, partitions);
  }
  const topics = [...selected].map(([name, partitions]) => ({ name, partitions: [...partitions].sort((left, right) => left - right) }))
    .filter(({ partitions }) => partitions.length > 0);
  if (topics.length === 0) {
    throw new KafkaProtocolError(`Group ${groupId} has no committed offsets in the selected topics`);
  }
  const response = await client.admin.groups.deleteOffsets({ groupId, topics });
  if (response.errorCode !== 0) {
    reportBrokerError(`Unable to delete offsets for group ${groupId}`, response.errorCode);
  }
  for (const topic of response.topics) {
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        reportBrokerError(`Unable to delete ${topic.name} partition ${partition.partitionIndex}`, partition.errorCode);
      } else {
        process.stdout.write(`Deleted offsets for ${groupId} ${topic.name}:${partition.partitionIndex}\n`);
      }
    }
  }
}

async function resetGroupOffsets(
  client: KafkaClient,
  groupId: string,
  selections: readonly TopicSelection[],
): Promise<void> {
  const target = await resolvedTarget(groupId);
  const current = await client.admin.groups.fetchOffsets({ groupId });
  if (current.errorCode !== 0) {
    reportBrokerError(`Unable to fetch offsets for group ${groupId}`, current.errorCode);
    return;
  }
  const currentOffsets = currentGroupOffsets(current.topics);
  const selected = target.kind === 'file'
    ? target.offsets.map(({ topic, partition }) => ({ topic, partition }))
    : await selectPartitions(client, selections, parsed.values['all-topics'], currentOffsets);
  const timestampOffsets = await timestampGroupOffsets(client, target, selected);
  const planned = await planGroupOffsets(client, target, selected, currentOffsets, timestampOffsets);
  planned.sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition);
  printOffsetPlan(planned);
  if (parsed.values.execute && planned.length > 0) {
    await applyOffsetPlan(client, groupId, planned);
  }
}

async function resolvedTarget(groupId: string): Promise<ResetTarget> {
  const target = parseTarget();
  if (target.kind !== 'file') {
    return target;
  }
  return { ...target, offsets: await readOffsetFile(parsed.values['from-file']!, groupId) };
}

function currentGroupOffsets(
  topics: Awaited<ReturnType<KafkaClient['admin']['groups']['fetchOffsets']>>['topics'],
): Map<string, bigint> {
  const offsets = new Map<string, bigint>();
  for (const topic of topics) {
    if (topic.name === null) {
      continue;
    }
    for (const partition of topic.partitions) {
      if (partition.errorCode === 0 && partition.committedOffset >= 0n) {
        offsets.set(`${topic.name}\u0000${partition.partitionIndex}`, partition.committedOffset);
      }
    }
  }
  return offsets;
}

async function timestampGroupOffsets(
  client: KafkaClient,
  target: ResetTarget,
  selections: readonly TopicSelection[],
): Promise<Map<string, bigint>> {
  const offsets = new Map<string, bigint>();
  if (target.kind !== 'timestamp') {
    return offsets;
  }
  const topics = [...new Set(selections.map(({ topic }) => topic))];
  await Promise.all(topics.map(async (topic) => {
    const results = await client.admin.topics.fetchOffsetsAtTimestamp(topic, target.value);
    for (const result of results) {
      offsets.set(`${topic}\u0000${result.partition}`, result.offset);
    }
  }));
  return offsets;
}

async function planGroupOffsets(
  client: KafkaClient,
  target: ResetTarget,
  selections: readonly TopicSelection[],
  currentOffsets: ReadonlyMap<string, bigint>,
  timestampOffsets: ReadonlyMap<string, bigint>,
): Promise<PlannedOffset[]> {
  const planned: PlannedOffset[] = [];
  const boundsByTopic = new Map<string, Awaited<ReturnType<KafkaClient['admin']['topics']['fetchOffsetBounds']>>>();
  for (const selection of selections) {
    if (selection.partition === null) {
      throw new KafkaProtocolError(`Offset selection for ${selection.topic} did not resolve to a partition`);
    }
    const bounds = boundsByTopic.get(selection.topic) ??
      await client.admin.topics.fetchOffsetBounds(selection.topic);
    boundsByTopic.set(selection.topic, bounds);
    const partitionBounds = bounds.find(({ partition }) => partition === selection.partition);
    if (!partitionBounds) {
      reportError(`Unable to find ${selection.topic} partition ${selection.partition}`, new Error('partition is not present in topic metadata'));
      continue;
    }
    const key = `${selection.topic}\u0000${selection.partition}`;
    const oldOffset = currentOffsets.get(key) ?? null;
    const requested = offsetForTarget(target, selection, partitionBounds.low, partitionBounds.high,
      oldOffset, timestampOffsets.get(key));
    if (requested === null) {
      process.stderr.write(`Skipped ${selection.topic}:${selection.partition}; the group has no current offset\n`);
      continue;
    }
    const newOffset = clampOffset(requested, partitionBounds.low, partitionBounds.high);
    planned.push({
      topic: selection.topic,
      partition: selection.partition,
      offset: newOffset,
      current: oldOffset,
      logEnd: partitionBounds.high,
    });
  }
  return planned;
}

function offsetForTarget(
  target: ResetTarget,
  selection: TopicSelection,
  low: bigint,
  high: bigint,
  current: bigint | null,
  atTimestamp: bigint | undefined,
): bigint | null {
  switch (target.kind) {
    case 'current': return current;
    case 'earliest': return low;
    case 'latest': return high;
    case 'shift': return current === null ? null : current + target.value;
    case 'offset': return target.value;
    case 'timestamp': return atTimestamp === undefined || atTimestamp < 0n ? high : atTimestamp;
    case 'file': return target.offsets.find((entry) =>
      entry.topic === selection.topic && entry.partition === selection.partition)?.offset ?? null;
  }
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

function printOffsetPlan(planned: readonly PlannedOffset[]): void {
  if (parsed.values.export) {
    for (const entry of planned) {
      process.stdout.write(`${entry.topic},${entry.partition},${entry.offset}\n`);
    }
    return;
  }
  process.stdout.write('TOPIC\tPARTITION\tCURRENT-OFFSET\tLOG-END-OFFSET\tNEW-OFFSET\n');
  for (const entry of planned) {
    process.stdout.write(`${entry.topic}\t${entry.partition}\t${entry.current?.toString() ?? '-'}\t${entry.logEnd}\t${entry.offset}\n`);
  }
}

async function applyOffsetPlan(client: KafkaClient, groupId: string, planned: readonly PlannedOffset[]): Promise<void> {
  const listedGroups = await client.admin.groups.listGroups();
  const group = listedGroups.find(({ groupId: listedId }) => listedId === groupId);
  if (group?.state && !['empty', 'dead'].includes(group.state.toLowerCase())) {
    throw new KafkaProtocolError(`Consumer group ${groupId} must be inactive before applying offset changes`);
  }
  const response = await client.admin.groups.alterOffsets({
    groupId,
    topics: [...new Map(planned.map((entry) => [entry.topic, entry])).keys()].map((topic) => ({
      name: topic,
      partitions: planned.filter((entry) => entry.topic === topic).map((entry) => ({
        partitionIndex: entry.partition,
        committedOffset: entry.offset,
        committedLeaderEpoch: -1,
        committedMetadata: null,
      })),
    })),
  });
  for (const topic of response.topics) {
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        reportBrokerError(`Unable to reset ${topic.name ?? '<unknown>'} partition ${partition.partitionIndex}`, partition.errorCode);
      }
    }
  }
  if (response.topics.every((topic) => topic.partitions.every(({ errorCode }) => errorCode === 0))) {
    process.stdout.write(`Reset ${planned.length} offsets for group ${groupId}\n`);
  }
}

async function selectPartitions(
  client: KafkaClient,
  selections: readonly TopicSelection[],
  allTopics: boolean,
  currentOffsets: ReadonlyMap<string, bigint>,
): Promise<TopicSelection[]> {
  if (allTopics) {
    return [...currentOffsets.keys()].map((key) => {
      const [topic, partition] = key.split('\u0000');
      return { topic: topic!, partition: Number(partition) };
    });
  }
  const byTopic = new Map<string, Set<number | null>>();
  for (const selection of selections) {
    const partitions = byTopic.get(selection.topic) ?? new Set<number | null>();
    partitions.add(selection.partition);
    byTopic.set(selection.topic, partitions);
  }
  const results = await Promise.all([...byTopic].map(async ([topic, partitions]) => {
    const bounds = await client.admin.topics.fetchOffsetBounds(topic);
    const selectedPartitions = [...partitions].some((partition) => partition === null)
      ? bounds.map(({ partition }) => partition)
      : [...partitions].filter((partition): partition is number => partition !== null);
    return selectedPartitions.map((partition) => ({ topic, partition }));
  }));
  return results.flat();
}

async function readOffsetFile(path: string, groupId: string): Promise<ResetOffset[]> {
  let content: string;
  try {
    content = await readFile(path, 'utf8');
  } catch (cause) {
    throw new KafkaProtocolError(`Offset file ${path} could not be read`, { cause });
  }
  const offsets: ResetOffset[] = [];
  const seen = new Set<string>();
  for (const [lineIndex, rawLine] of content.split(/\r?\n/u).entries()) {
    const line = rawLine.trim();
    if (!line) {
      continue;
    }
    const fields = line.split(',').map((field) => field.trim());
    if (lineIndex === 0 && fields[0]?.toLowerCase() === 'topic') {
      continue;
    }
    let topic: string | undefined;
    let partitionValue: string | undefined;
    let offsetValue: string | undefined;
    if (fields.length === 3) {
      [topic, partitionValue, offsetValue] = fields;
    } else if (fields.length === 4) {
      const [fileGroup, fileTopic, filePartition, fileOffset] = fields;
      if (fileGroup !== groupId) {
        throw new KafkaProtocolError(`Offset file line ${lineIndex + 1} belongs to group ${fileGroup}, not ${groupId}`);
      }
      topic = fileTopic;
      partitionValue = filePartition;
      offsetValue = fileOffset;
    } else {
      throw new KafkaProtocolError(`Offset file line ${lineIndex + 1} must contain topic,partition,offset`);
    }
    if (!topic) {
      throw new KafkaProtocolError(`Offset file line ${lineIndex + 1} has an empty topic`);
    }
    const partition = parseInteger(partitionValue!, `offset file line ${lineIndex + 1} partition`, 0, 0x7fff_ffff);
    const offset = parseOffset(offsetValue!, `offset file line ${lineIndex + 1} offset`);
    const key = `${topic}\u0000${partition}`;
    if (seen.has(key)) {
      throw new KafkaProtocolError(`Offset file repeats ${topic}:${partition}`);
    }
    seen.add(key);
    offsets.push({ topic, partition, offset });
  }
  if (offsets.length === 0) {
    throw new KafkaProtocolError('Offset file contains no offsets');
  }
  return offsets;
}

function reportBrokerError(operation: string, errorCode: number, message?: string | null): void {
  const errorName = kafkaErrorNames.get(errorCode) ?? `KAFKA_ERROR_${errorCode}`;
  process.stderr.write(`${operation}: ${errorName}${message ? `: ${message}` : ''}\n`);
  process.exitCode = 1;
}

function reportError(operation: string, error: unknown): void {
  if (error instanceof KafkaBrokerError) {
    reportBrokerError(operation, error.errorCode, error.message);
    return;
  }
  process.stderr.write(`${operation}: ${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
}

async function mapConcurrent<Input, Output>(
  values: readonly Input[],
  concurrency: number,
  operation: (value: Input) => Promise<Output>,
): Promise<Output[]> {
  const results = new Array<Output>(values.length);
  let nextIndex = 0;
  const workers = Array.from({ length: Math.min(concurrency, values.length) }, async () => {
    while (true) {
      const index = nextIndex;
      nextIndex += 1;
      const value = values[index];
      if (value === undefined) {
        return;
      }
      results[index] = await operation(value);
    }
  });
  await Promise.all(workers);
  return results;
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-consumer-groups --bootstrap-server <host:port> [command] [options]\n\n' +
    'Example:\n' +
    '  kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group orders\n\n' +
    'Commands:\n' +
    '  --list                         List consumer groups\n' +
    '  --describe                     Describe group offsets, members, or state\n' +
    '  --delete                       Delete one or more inactive groups\n' +
    '  --delete-offsets               Delete selected committed topic offsets\n' +
    '  --reset-offsets                Preview or apply offset changes\n\n' +
    'Options:\n' +
    '  --group <id>                   Consumer group (repeat for list, describe, or delete)\n' +
    '  --all-groups                   Describe every consumer group\n' +
    '  --state                        Show group state and assignment strategy\n' +
    '  --members                      Show group members and assignments\n' +
    '  --offsets                      Show committed offsets and lag\n' +
    '  --state-filter <state>         Filter --list results (repeatable)\n' +
    '  --type <classic|consumer>      Filter --list results (repeatable)\n' +
    '  --topic <name[:partition]>     Select topics and partitions (repeatable)\n' +
    '  --all-topics                   Select every topic with a committed group offset\n' +
    '  --to-current                   Reset to each committed offset\n' +
    '  --to-earliest                  Reset to each topic partition start\n' +
    '  --to-latest                    Reset to each topic partition end\n' +
    '  --shift-by <offsets>           Move each committed offset by this amount\n' +
    '  --to-offset <offset>           Set the selected partitions to this offset\n' +
    '  --to-datetime <date>           Reset to the first offset at or after this time\n' +
    '  --by-duration <duration>       Reset to an ISO-8601 duration before now\n' +
    '  --from-file <path>             Read topic,partition,offset CSV values\n' +
    '  --dry-run                      Preview offsets (the default)\n' +
    '  --execute                      Apply the offset changes\n' +
    '  --export                       Write preview offsets as CSV\n' +
    '  --command-config <path>        Kafka client connection properties\n' +
    '  --bootstrap-server <address>   Broker address (repeat or comma-separated)\n' +
    '  --version                      Print the installed version\n' +
    '  -h, --help                     Show this help\n',
  );
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
