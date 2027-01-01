#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { parseArgs } from './cli-arguments.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { KafkaClient, parseBrokerAddress, type KafkaBrokerAddress } from '../client/index.js';
import { kafkaErrorNames } from '../protocol/error-codes.js';
import { kafkaPlatformVersion } from '../version.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'application-id': { type: 'string' },
    'bootstrap-server': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    'config-file': { type: 'string' },
    'input-topics': { type: 'string', multiple: true },
    'intermediate-topics': { type: 'string', multiple: true },
    'internal-topics': { type: 'string', multiple: true },
    'to-earliest': { type: 'boolean', default: false },
    'to-latest': { type: 'boolean', default: false },
    'to-offset': { type: 'string' },
    'to-datetime': { type: 'string' },
    'by-duration': { type: 'string' },
    'shift-by': { type: 'string' },
    'from-file': { type: 'string' },
    'dry-run': { type: 'boolean', default: false },
    force: { type: 'boolean', default: false },
    timeout: { type: 'string', default: '30000' },
    version: { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

type ResetTarget =
  | { readonly kind: 'earliest' }
  | { readonly kind: 'latest' }
  | { readonly kind: 'offset'; readonly value: bigint }
  | { readonly kind: 'shift'; readonly value: bigint }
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
  readonly source: 'input' | 'intermediate';
}

const maxInt64 = 0x7fff_ffff_ffff_ffffn;
const minInt64 = -0x8000_0000_0000_0000n;

function usage(): string {
  return [
    'Usage: kafka-streams-application-reset --application-id ID [options]',
    '',
    'Example:',
    '  kafka-streams-application-reset --application-id orders-app --input-topics orders --dry-run',
    '',
    'Reset classic-protocol Kafka Streams offsets and internal topics.',
    '',
    'Scope:',
    '  --application-id ID            Kafka Streams application.id (required)',
    '  --input-topics A,B             Reset input topic offsets (repeatable)',
    '  --intermediate-topics A,B      Skip intermediate topic offsets to the end',
    '  --internal-topics A,B          Delete a subset of discovered internal topics',
    '',
    'Input offset target (defaults to --to-earliest when --input-topics is set):',
    '  --to-earliest | --to-latest | --to-offset N',
    '  --to-datetime TIME | --by-duration ISO-8601 | --shift-by N | --from-file CSV',
    '',
    'Execution:',
    '  --dry-run                       Preview offset changes and topic deletion',
    '  --force                         Remove listed consumer group members before reset',
    '  --timeout MS                    Request and group wait timeout (default: 30000)',
    '',
    'Connection:',
    '  --bootstrap-server HOST:PORT    Broker address (default: localhost:9092)',
    '  --command-config FILE           Kafka client properties',
    '  --config-file FILE              Alias for --command-config',
    '  --version                       Print the installed version',
    '  -h, --help                      Show this help',
    '',
    'The reset applies offsets to the application.id group, deletes selected',
    'application internal topics, and leaves application input and output data intact.',
    '',
  ].join('\n');
}

function parseTopicList(values: readonly string[] | undefined, option: string): string[] {
  const topics = (values ?? []).flatMap((value) => value.split(',').map((topic) => topic.trim()));
  if (topics.some((topic) => topic.length === 0) || new Set(topics).size !== topics.length) {
    throw new KafkaProtocolError(`${option} values must be non-empty and unique`);
  }
  return topics;
}

function parseResetTarget(): ResetTarget | undefined {
  const values = parsed.values;
  const selected = [
    values['to-earliest'] && 'earliest',
    values['to-latest'] && 'latest',
    values['to-offset'] !== undefined && 'offset',
    values['to-datetime'] !== undefined && 'datetime',
    values['by-duration'] !== undefined && 'duration',
    values['shift-by'] !== undefined && 'shift',
    values['from-file'] !== undefined && 'file',
  ].filter((value): value is string => Boolean(value));
  if (selected.length > 1) {
    throw new KafkaProtocolError('Choose one input offset target');
  }
  switch (selected[0]) {
    case undefined: return undefined;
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
    case 'duration': {
      const timestamp = Date.now() - parseDurationMs(values['by-duration']!);
      if (!Number.isSafeInteger(timestamp) || timestamp < 0) {
        throw new KafkaProtocolError('--by-duration resolves to an invalid timestamp');
      }
      return { kind: 'timestamp', value: BigInt(timestamp) };
    }
    case 'shift': return { kind: 'shift', value: parseSignedInteger(values['shift-by']!, '--shift-by') };
    case 'file': return { kind: 'file', path: values['from-file']! };
    default: throw new KafkaProtocolError('Unsupported input offset target');
  }
}

function parseSignedInteger(value: string, option: string): bigint {
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError(`${option} must be an integer`);
  }
  const result = BigInt(value);
  if (result < minInt64 || result > maxInt64) {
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

function bootstrapAddresses(values: readonly string[] | undefined): string[] {
  const addresses = (values?.length ? values : ['localhost:9092'])
    .flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('--bootstrap-server values must not be empty');
  }
  const unique = new Map<string, KafkaBrokerAddress>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    unique.set(`${host}:${parsedAddress.port}`, parsedAddress);
  }
  return [...unique.keys()];
}

function validateScope(
  applicationId: string | undefined,
  inputTopics: readonly string[],
  intermediateTopics: readonly string[],
  target: ResetTarget | undefined,
  configFile: string | undefined,
): string {
  if (!applicationId || applicationId.trim().length === 0) {
    throw new KafkaProtocolError('--application-id is required');
  }
  if (applicationId.includes('\u0000')) {
    throw new KafkaProtocolError('--application-id must not contain a null character');
  }
  if (inputTopics.some((topic) => intermediateTopics.includes(topic))) {
    throw new KafkaProtocolError('A topic cannot be both an input topic and an intermediate topic');
  }
  if (target?.kind === 'file' && parsed.values['input-topics'] && inputTopics.length === 0) {
    throw new KafkaProtocolError('--input-topics must include at least one topic');
  }
  if (configFile && parsed.values['command-config']) {
    throw new KafkaProtocolError('Choose either --command-config or --config-file');
  }
  return applicationId;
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
      throw new KafkaProtocolError('kafka-streams-application-reset does not accept positional arguments');
    }
    const inputTopics = parseTopicList(parsed.values['input-topics'], '--input-topics');
    const intermediateTopics = parseTopicList(parsed.values['intermediate-topics'], '--intermediate-topics');
    const target = parseResetTarget();
    const applicationId = validateScope(parsed.values['application-id'], inputTopics, intermediateTopics,
      target, parsed.values['config-file']);
    const timeoutMs = parseTimeoutMs();
    const configPath = parsed.values['command-config'] ?? parsed.values['config-file'];
    const connectionOptions = await loadKafkaCommandConnectionOptions(configPath);
    const client = new KafkaClient({
      brokers: bootstrapAddresses(parsed.values['bootstrap-server']),
      ...connectionOptions,
      clientId: 'kafka-streams-application-reset',
      requestTimeoutMs: timeoutMs,
      enableMetricsPush: false,
    });
    try {
      await resetApplication(client, applicationId, inputTopics, intermediateTopics, target, timeoutMs);
    } finally {
      client.disconnect();
    }
  } catch (cause) {
    process.stderr.write(`kafka-streams-application-reset: ${errorMessage(cause)}\n`);
    process.exitCode = 1;
  }
}

async function resetApplication(
  client: KafkaClient,
  applicationId: string,
  inputTopics: readonly string[],
  intermediateTopics: readonly string[],
  requestedTarget: ResetTarget | undefined,
  timeoutMs: number,
): Promise<void> {
  const fileOffsets = requestedTarget?.kind === 'file' ? await readOffsetFile(requestedTarget.path, applicationId) : [];
  const target = requestedTarget ?? { kind: 'earliest' as const };
  const selectedInputTopics = inputTopics.length > 0
    ? [...inputTopics]
    : [...new Set(fileOffsets.map(({ topic }) => topic))];
  const fileTopicSet = new Set(fileOffsets.map(({ topic }) => topic));
  const inputScope = target.kind === 'file' && selectedInputTopics.length === 0
    ? [...fileTopicSet]
    : selectedInputTopics;
  if (target.kind === 'file' && inputTopics.length > 0) {
    const unselected = fileOffsets.find(({ topic }) => !inputTopics.includes(topic));
    if (unselected) {
      throw new KafkaProtocolError(`Offset file topic ${unselected.topic} is outside --input-topics`);
    }
  }
  const allSelectedTopics = [...new Set([...inputScope, ...intermediateTopics])];
  const metadata = allSelectedTopics.length === 0 ? await client.fetchMetadata() :
    await client.fetchMetadata(allSelectedTopics);
  const topicPartitions = topicPartitionsFromMetadata(metadata.topics, allSelectedTopics);
  const inputPartitions = topicPartitions.filter(({ topic }) => inputScope.includes(topic));
  const intermediatePartitions = topicPartitions.filter(({ topic }) => intermediateTopics.includes(topic));
  validateOffsetFilePartitions(fileOffsets, inputPartitions);
  const currentOffsets = await currentGroupOffsets(client, applicationId);
  const inputPlan = await planOffsets(client, target, inputPartitions, currentOffsets, fileOffsets, 'input');
  const intermediatePlan = await planOffsets(client, { kind: 'latest' }, intermediatePartitions,
    currentOffsets, [], 'intermediate');
  const plan = [...inputPlan, ...intermediatePlan]
    .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition);
  const internalCandidates = await discoverInternalTopics(client, applicationId);
  const requestedInternalTopics = parseTopicList(parsed.values['internal-topics'], '--internal-topics');
  if (parsed.values['internal-topics'] !== undefined && requestedInternalTopics.length === 0) {
    throw new KafkaProtocolError('--internal-topics requires at least one topic');
  }
  const internalTopics = parsed.values['internal-topics'] === undefined
    ? internalCandidates
    : selectInternalTopics(internalCandidates, requestedInternalTopics);
  if (internalTopics.some((topic) => allSelectedTopics.includes(topic))) {
    throw new KafkaProtocolError('An input or intermediate topic cannot also be selected for deletion');
  }
  if (plan.length === 0 && internalTopics.length === 0) {
    process.stdout.write(`No reset actions were selected for ${applicationId}\n`);
    return;
  }
  const groupPlan = await prepareGroupForReset(client, applicationId, timeoutMs);
  printPlan(applicationId, plan, internalTopics, groupPlan);
  if (parsed.values['dry-run']) {
    return;
  }
  await prepareGroupForReset(client, applicationId, timeoutMs, true);
  if (plan.length > 0) {
    await applyOffsetPlan(client, applicationId, plan);
    process.stdout.write(`Reset ${plan.length} offsets for group ${applicationId}\n`);
  }
  if (internalTopics.length > 0) {
    await deleteInternalTopics(client, internalTopics);
  }
}

function topicPartitionsFromMetadata(
  topics: Awaited<ReturnType<KafkaClient['fetchMetadata']>>['topics'],
  requestedTopics: readonly string[],
): TopicPartitionRef[] {
  const result: TopicPartitionRef[] = [];
  for (const name of requestedTopics) {
    const topic = topics.find((entry) => entry.name === name);
    if (!topic || topic.errorCode !== 0) {
      throw new KafkaProtocolError(`Could not load partitions for topic ${name}`);
    }
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        throw new KafkaProtocolError(`Could not load ${name} partition ${partition.partitionIndex}`);
      }
      result.push({ topic: name, partition: partition.partitionIndex });
    }
  }
  return result;
}

async function currentGroupOffsets(client: KafkaClient, groupId: string): Promise<Map<string, bigint>> {
  const response = await client.admin.groups.fetchOffsets({ groupId });
  if (response.errorCode !== 0) {
    throw new KafkaBrokerError(response.errorCode, `Could not fetch application offsets for ${groupId}`);
  }
  const offsets = new Map<string, bigint>();
  for (const topic of response.topics) {
    if (topic.name === null || topic.name === undefined) {
      continue;
    }
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        throw new KafkaBrokerError(partition.errorCode,
          `Could not fetch application offset for ${topic.name}:${partition.partitionIndex}`);
      }
      if (partition.committedOffset >= 0n) {
        offsets.set(partitionKey({ topic: topic.name, partition: partition.partitionIndex }), partition.committedOffset);
      }
    }
  }
  return offsets;
}

async function planOffsets(
  client: KafkaClient,
  target: ResetTarget,
  partitions: readonly TopicPartitionRef[],
  currentOffsets: ReadonlyMap<string, bigint>,
  fileOffsets: readonly FileOffset[],
  source: PlannedOffset['source'],
): Promise<PlannedOffset[]> {
  const boundsByTopic = new Map<string, Awaited<ReturnType<KafkaClient['admin']['topics']['fetchOffsetBounds']>>>();
  const timestamps = new Map<string, bigint>();
  if (target.kind === 'timestamp') {
    const topics = [...new Set(partitions.map(({ topic }) => topic))];
    await Promise.all(topics.map(async (topic) => {
      for (const result of await client.admin.topics.fetchOffsetsAtTimestamp(topic, target.value)) {
        timestamps.set(partitionKey({ topic, partition: result.partition }), result.offset);
      }
    }));
  }
  const fileOffsetsByKey = new Map(fileOffsets.map((entry) => [partitionKey(entry), entry.offset]));
  const plan: PlannedOffset[] = [];
  for (const partition of partitions) {
    const bounds = boundsByTopic.get(partition.topic) ??
      await client.admin.topics.fetchOffsetBounds(partition.topic);
    boundsByTopic.set(partition.topic, bounds);
    const range = bounds.find(({ partition: index }) => index === partition.partition);
    if (!range) {
      throw new KafkaProtocolError(`Could not load offset bounds for ${partition.topic}:${partition.partition}`);
    }
    const key = partitionKey(partition);
    const current = currentOffsets.get(key) ?? null;
    let requested: bigint | null;
    switch (target.kind) {
      case 'earliest': requested = range.low; break;
      case 'latest': requested = range.high; break;
      case 'offset': requested = target.value; break;
      case 'shift': requested = current === null ? null : current + target.value; break;
      case 'timestamp': {
        const timestampOffset = timestamps.get(key);
        requested = timestampOffset === undefined || timestampOffset < 0n ? range.high : timestampOffset;
        break;
      }
      case 'file': requested = fileOffsetsByKey.get(key) ?? null; break;
    }
    if (requested === null) {
      continue;
    }
    let offset = requested;
    if (offset < range.low) {
      offset = range.low;
    } else if (offset > range.high) {
      offset = range.high;
    }
    plan.push({ ...partition, current, low: range.low, high: range.high, offset, source });
  }
  return plan;
}

function validateOffsetFilePartitions(
  offsets: readonly FileOffset[],
  topicPartitions: readonly TopicPartitionRef[],
): void {
  const available = new Set(topicPartitions.map(partitionKey));
  const missing = offsets.find((entry) => !available.has(partitionKey(entry)));
  if (missing) {
    throw new KafkaProtocolError(`Offset file partition ${missing.topic}:${missing.partition} is not available`);
  }
}

async function readOffsetFile(path: string, applicationId: string): Promise<FileOffset[]> {
  let content: string;
  try {
    content = await readFile(path, 'utf8');
  } catch (cause) {
    throw new KafkaProtocolError(`Offset file ${path} could not be read`, { cause });
  }
  const offsets: FileOffset[] = [];
  const seen = new Set<string>();
  for (const [lineIndex, rawLine] of content.split(/\r?\n/u).entries()) {
    const line = rawLine.trim();
    if (line.length === 0 || line.startsWith('#')) {
      continue;
    }
    const fields = parseCsvLine(line, lineIndex + 1);
    const header = fields.map((field) => field.toLowerCase());
    if ((header[0] === 'topic' && header[1] === 'partition' && header[2] === 'offset') ||
      (header[0] === 'group' && header[1] === 'topic' && header[2] === 'partition' && header[3] === 'offset')) {
      continue;
    }
    let topic: string;
    let partitionText: string;
    let offsetText: string;
    if (fields.length === 3) {
      [topic = '', partitionText = '', offsetText = ''] = fields;
    } else if (fields.length >= 4 && fields[0] === applicationId) {
      [, topic = '', partitionText = '', offsetText = ''] = fields;
      if (fields.length > 5) {
        throw new KafkaProtocolError(`Invalid offset CSV at line ${lineIndex + 1}; expected group,topic,partition,offset[,metadata]`);
      }
    } else if (fields.length >= 4) {
      continue;
    } else {
      throw new KafkaProtocolError(`Invalid offset CSV at line ${lineIndex + 1}; expected topic,partition,offset`);
    }
    if (topic.trim().length === 0 || !/^\d+$/u.test(partitionText) || !/^\d+$/u.test(offsetText)) {
      throw new KafkaProtocolError(`Invalid offset CSV at line ${lineIndex + 1}; expected topic,partition,offset`);
    }
    const partition = Number(partitionText);
    if (!Number.isSafeInteger(partition) || partition < 0 || partition > 0x7fff_ffff) {
      throw new KafkaProtocolError(`Invalid partition at offset CSV line ${lineIndex + 1}`);
    }
    const offset = parseOffset(offsetText, `offset CSV line ${lineIndex + 1}`);
    const entry = { topic, partition, offset };
    const key = partitionKey(entry);
    if (seen.has(key)) {
      throw new KafkaProtocolError(`Offset CSV repeats ${topic}:${partition}`);
    }
    seen.add(key);
    offsets.push(entry);
  }
  if (offsets.length === 0) {
    throw new KafkaProtocolError(`Offset CSV contains no rows for application ${applicationId}`);
  }
  return offsets;
}

function parseCsvLine(line: string, lineNumber: number): string[] {
  const fields: string[] = [];
  let index = 0;
  while (index <= line.length) {
    let value = '';
    if (line[index] === '"') {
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

async function discoverInternalTopics(client: KafkaClient, applicationId: string): Promise<string[]> {
  const metadata = await client.fetchMetadata();
  return metadata.topics
    .flatMap(({ name }) => name === null ? [] : [name])
    .filter((name) => name.startsWith(`${applicationId}-`))
    .sort((left, right) => left.localeCompare(right));
}

function selectInternalTopics(available: readonly string[], requested: readonly string[]): string[] {
  const names = new Set(available);
  const unknown = requested.find((topic) => !names.has(topic));
  if (unknown) {
    throw new KafkaProtocolError(`${unknown} is not an internal topic for this application ID`);
  }
  return [...requested].sort((left, right) => left.localeCompare(right));
}

async function prepareGroupForReset(
  client: KafkaClient,
  groupId: string,
  timeoutMs: number,
  execute = false,
): Promise<number> {
  const listed = (await client.admin.groups.listGroups()).find((group) => group.groupId === groupId);
  if (!listed) {
    return 0;
  }
  if (listed.type === 'streams') {
    throw new KafkaProtocolError(`Group ${groupId} uses the Streams rebalance protocol; use kafka-streams-groups`);
  }
  if ((listed.type !== undefined && listed.type !== 'classic') ||
    (listed.protocolType.length > 0 && listed.protocolType !== 'consumer')) {
    throw new KafkaProtocolError(`Group ${groupId} is not a classic Kafka Streams consumer group`);
  }
  if (['empty', 'dead'].includes(listed.state?.toLowerCase() ?? '')) {
    return 0;
  }
  const [group] = await client.admin.groups.describeGroups({ groupIds: [groupId] });
  if (!group || group.errorCode !== 0) {
    throw new KafkaBrokerError(group?.errorCode ?? -1,
      `Could not describe application group ${groupId}: ${group?.errorMessage ?? 'no response'}`);
  }
  if (['empty', 'dead'].includes(group.groupState.toLowerCase())) {
    return 0;
  }
  const force = parsed.values.force ?? false;
  if (!force) {
    throw new KafkaProtocolError(`Application group ${groupId} has active members; stop the application or select --force`);
  }
  if (!execute) {
    return group.members.length;
  }
  if (group.members.length === 0) {
    return 0;
  }
  const response = await client.admin.groups.removeMembersFromConsumerGroup({
    groupId,
    members: group.members.map((member) => ({
      memberId: member.memberId,
      groupInstanceId: member.groupInstanceId ?? null,
      reason: 'Kafka Streams application reset',
    })),
  });
  if (response.errorCode !== 0) {
    throw new KafkaBrokerError(response.errorCode, `Unable to remove members from ${groupId}`);
  }
  const failed = response.members.find((member) => member.errorCode !== 0 && member.errorCode !== 25);
  if (failed) {
    throw new KafkaBrokerError(failed.errorCode, `Unable to remove member ${failed.memberId}`);
  }
  await waitForInactiveGroup(client, groupId, timeoutMs);
  process.stdout.write(`Removed ${group.members.length} active members from ${groupId}\n`);
  return group.members.length;
}

async function waitForInactiveGroup(client: KafkaClient, groupId: string, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() <= deadline) {
    const group = (await client.admin.groups.listGroups()).find((entry) => entry.groupId === groupId);
    if (!group || ['empty', 'dead'].includes(group.state?.toLowerCase() ?? '')) {
      return;
    }
    await delay(100);
  }
  throw new KafkaProtocolError(`Application group ${groupId} remained active after ${timeoutMs} milliseconds`);
}

function printPlan(
  groupId: string,
  plan: readonly PlannedOffset[],
  internalTopics: readonly string[],
  activeMembers: number,
): void {
  process.stdout.write(parsed.values['dry-run'] ? `Reset preview for ${groupId}\n` : `Reset plan for ${groupId}\n`);
  if (activeMembers > 0) {
    process.stdout.write(`  ${parsed.values['dry-run'] ? 'Would remove' : 'Will remove'} ${activeMembers} active members with --force\n`);
  }
  if (plan.length > 0) {
    process.stdout.write('ACTION\tTOPIC\tPARTITION\tCURRENT-OFFSET\tNEW-OFFSET\tLOG-START\tLOG-END\n');
    for (const item of plan) {
      process.stdout.write(`Reset ${item.source}\t${item.topic}\t${item.partition}\t${item.current ?? '-'}\t${item.offset}\t${item.low}\t${item.high}\n`);
    }
  }
  if (internalTopics.length > 0) {
    process.stdout.write('DELETE-INTERNAL-TOPIC\n');
    for (const topic of internalTopics) {
      process.stdout.write(`${topic}\n`);
    }
  }
  if (parsed.values['dry-run']) {
    process.stdout.write('No Kafka state was changed\n');
  }
}

async function applyOffsetPlan(client: KafkaClient, groupId: string, plan: readonly PlannedOffset[]): Promise<void> {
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
  const expected = new Set(plan.map(partitionKey));
  const returned = new Set<string>();
  let success = true;
  for (const topic of response.topics) {
    if (topic.name === null || topic.name === undefined) {
      success = false;
      reportError('Broker returned offset results without a topic name');
      continue;
    }
    for (const partition of topic.partitions) {
      const key = partitionKey({ topic: topic.name, partition: partition.partitionIndex });
      if (!expected.has(key) || returned.has(key)) {
        success = false;
        reportError(`Broker returned an unexpected or duplicate offset result for ${topic.name}:${partition.partitionIndex}`);
        continue;
      }
      returned.add(key);
      if (partition.errorCode !== 0) {
        success = false;
        reportBrokerError(`Unable to reset ${topic.name}:${partition.partitionIndex}`, partition.errorCode);
      }
    }
  }
  for (const item of plan) {
    if (!returned.has(partitionKey(item))) {
      success = false;
      reportError(`Broker returned no offset result for ${item.topic}:${item.partition}`);
    }
  }
  if (!success) {
    throw new KafkaProtocolError(`The offset reset for ${groupId} did not complete successfully`);
  }
}

async function deleteInternalTopics(client: KafkaClient, topics: readonly string[]): Promise<void> {
  const response = await client.admin.topics.deleteTopics({ topics });
  const results = new Map(response.topics.map((topic) => [topic.name, topic.errorCode]));
  let success = true;
  for (const topic of topics) {
    const errorCode = results.get(topic);
    if (errorCode === undefined) {
      success = false;
      reportError(`Broker returned no result for internal topic ${topic}`);
    } else if (errorCode !== 0) {
      success = false;
      reportBrokerError(`Unable to delete internal topic ${topic}`, errorCode);
    } else {
      process.stdout.write(`Deleted internal topic ${topic}\n`);
    }
  }
  if (!success) {
    throw new KafkaProtocolError('One or more internal topics could not be deleted');
  }
}

function partitionKey(partition: TopicPartitionRef): string {
  return `${partition.topic}\u0000${partition.partition}`;
}

function reportBrokerError(message: string, errorCode: number): void {
  const errorName = kafkaErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
  reportError(`${message}: ${errorName}`);
}

function reportError(message: string): void {
  process.stderr.write(`${message}\n`);
  process.exitCode = 1;
}

function errorMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

void main();
