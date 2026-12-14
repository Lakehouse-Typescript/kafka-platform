import { KafkaProtocolError } from '../errors.js';
import type { KafkaClient } from '../client/kafka-client.js';
import type { KafkaConsumerClassicGroupAssignor, KafkaConsumerOptions, KafkaConsumerPartition, KafkaConsumerRebalanceListener } from '../client/kafka-consumer.js';
import type { KafkaStreamsOptions, KafkaStreamsProcessingGuarantee } from './kafka-streams.js';
import type { KafkaStreamsTopology } from './streams-builder.js';
import {
  KafkaStreamsGroupMembership,
  type KafkaStreamsGroupMembershipOptions,
} from './streams-group-runtime.js';
import {
  compileKafkaStreamsTopicPattern,
  type KafkaStreamsPatternBranch,
} from './streams-pattern.js';
import { validateKafkaStreamsProcessingGuarantee } from './streams-processor-runtime.js';

export interface KafkaStreamsGroupSettings {
  readonly applicationConfig: Readonly<Record<string, unknown>>;
  readonly groupProtocol: 'classic' | 'streams';
  readonly numStandbyReplicas: number;
  readonly clientTags: readonly { readonly key: string; readonly value: string }[];
  readonly rackAwareAssignmentTags: readonly string[];
  readonly topologyDescriptionPushEnabled: boolean;
}

export interface KafkaStreamsClassicRebalanceCallbacks {
  readonly onAssigned?: () => void;
  readonly onRevoked?: () => void;
}

export function resolveKafkaStreamsThreadCount(
  applicationConfig: Readonly<Record<string, unknown>> | undefined,
): number {
  const value = applicationConfig?.['num.stream.threads'];
  if (value === undefined) {
    return 1;
  }
  let threadCount: number;
  if (typeof value === 'number') {
    threadCount = value;
  } else if (typeof value === 'string' && /^[+-]?\d+$/.test(value)) {
    threadCount = Number(value);
  } else {
    throw new KafkaProtocolError('Kafka Streams num.stream.threads must be a positive INT32');
  }
  if (!Number.isSafeInteger(threadCount) || threadCount < 1 || threadCount > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka Streams num.stream.threads must be a positive INT32');
  }
  return threadCount;
}

export function resolveKafkaStreamsGroupSettings(options: KafkaStreamsOptions): KafkaStreamsGroupSettings {
  const configuredProtocol = options.applicationConfig?.['group.protocol'];
  const applicationProtocol = parseKafkaStreamsGroupProtocol(configuredProtocol);
  const optionProtocol = parseKafkaStreamsGroupProtocol(options.groupProtocol);
  if (applicationProtocol !== undefined && optionProtocol !== undefined && applicationProtocol !== optionProtocol) {
    throw new KafkaProtocolError('Kafka Streams groupProtocol conflicts with applicationConfig group.protocol');
  }
  const groupProtocol = optionProtocol ?? applicationProtocol ?? 'classic';
  const configuredPush = options.applicationConfig?.['topology.description.push.enabled'];
  const topologyDescriptionPushEnabled = options.topologyDescriptionPushEnabled ??
    parseKafkaStreamsBooleanSetting(configuredPush, 'topology.description.push.enabled') ?? true;
  const numStandbyReplicas = parseKafkaStreamsNonNegativeInt(
    options.applicationConfig?.['num.standby.replicas'],
    'num.standby.replicas',
  ) ?? 0;
  const applicationConfig = Object.freeze({ ...options.applicationConfig });
  const clientTags = parseKafkaStreamsClientTags(applicationConfig);
  const rackAwareAssignmentTags = parseKafkaStreamsRackAwareAssignmentTags(
    applicationConfig['rack.aware.assignment.tags'],
    clientTags,
  );
  return {
    applicationConfig,
    groupProtocol,
    numStandbyReplicas,
    clientTags,
    rackAwareAssignmentTags,
    topologyDescriptionPushEnabled,
  };
}

export function createKafkaStreamsTopicPatternBranches(
  topology: KafkaStreamsTopology,
): readonly KafkaStreamsPatternBranch[] {
  return topology.branches.flatMap((branch) => {
    const patterns = branch.sourceTopicPatterns ?? [];
    return patterns.length === 0 ? [] : [{
      branch,
      matchers: patterns.map(compileKafkaStreamsTopicPattern),
    }];
  });
}

export function streamsIsolationLevel(
  guarantee: KafkaStreamsProcessingGuarantee,
): 'read_committed' | 'read_uncommitted' {
  return guarantee === 'exactly_once_v2' ? 'read_committed' : 'read_uncommitted';
}

export function resolveKafkaStreamsProcessingGuarantee(
  guarantee: KafkaStreamsProcessingGuarantee | undefined,
): KafkaStreamsProcessingGuarantee {
  const resolvedGuarantee = guarantee ?? 'at_least_once';
  validateKafkaStreamsProcessingGuarantee(resolvedGuarantee);
  return resolvedGuarantee;
}

export function createKafkaStreamsGroupMembership(
  groupProtocol: KafkaStreamsGroupSettings['groupProtocol'],
  options: KafkaStreamsGroupMembershipOptions,
): KafkaStreamsGroupMembership | undefined {
  return groupProtocol === 'streams' ? new KafkaStreamsGroupMembership(options) : undefined;
}

export function createKafkaStreamsControlConsumer(
  client: KafkaClient,
  applicationId: string,
  consumerOptions: KafkaStreamsOptions['consumer'],
  autoOffsetReset: KafkaStreamsOptions['autoOffsetReset'],
  processingGuarantee: KafkaStreamsProcessingGuarantee,
): ReturnType<KafkaClient['consumer']> {
  const safeConsumerOptions = { ...consumerOptions } as Record<string, unknown>;
  delete safeConsumerOptions.groupInstanceId;
  delete safeConsumerOptions.rebalanceListener;
  return client.consumer({
    ...safeConsumerOptions,
    groupId: applicationId,
    groupProtocol: 'consumer',
    autoOffsetReset: autoOffsetReset ?? 'earliest',
    isolationLevel: streamsIsolationLevel(processingGuarantee),
    enableAutoCommit: false,
  } as KafkaConsumerOptions);
}

function createKafkaStreamsQueryableRebalanceListener(
  groupProtocol: KafkaStreamsGroupSettings['groupProtocol'],
  listener: KafkaConsumerRebalanceListener | undefined,
  clearQueryablePartitions: () => void,
  applyPause: (partitions: readonly KafkaConsumerPartition[]) => void,
  classicRebalanceCallbacks?: KafkaStreamsClassicRebalanceCallbacks,
): KafkaConsumerRebalanceListener | undefined {
  if (groupProtocol === 'streams') {
    return listener;
  }
  return {
    ...listener,
    onPartitionsAssigned: async (partitions) => {
      applyPause(partitions);
      classicRebalanceCallbacks?.onAssigned?.();
      await listener?.onPartitionsAssigned?.(partitions);
    },
    onPartitionsRevoked: async (partitions) => {
      clearQueryablePartitions();
      classicRebalanceCallbacks?.onRevoked?.();
      await listener?.onPartitionsRevoked?.(partitions);
    },
    onPartitionsLost: async (partitions) => {
      clearQueryablePartitions();
      classicRebalanceCallbacks?.onRevoked?.();
      await listener?.onPartitionsLost?.(partitions);
    },
  };
}

export function createKafkaStreamsConsumer(
  client: KafkaClient,
  applicationId: string,
  groupProtocol: KafkaStreamsGroupSettings['groupProtocol'],
  consumerOptions: KafkaStreamsOptions['consumer'],
  autoOffsetReset: KafkaStreamsOptions['autoOffsetReset'],
  isolationLevel: 'read_committed' | 'read_uncommitted',
  clearQueryablePartitions: () => void,
  applyPause: (partitions: readonly KafkaConsumerPartition[]) => void,
  classicGroupAssignor?: KafkaConsumerClassicGroupAssignor,
  classicRebalanceCallbacks?: KafkaStreamsClassicRebalanceCallbacks,
): ReturnType<KafkaClient['consumer']> {
  const safeConsumerOptions = { ...consumerOptions } as Record<string, unknown>;
  delete safeConsumerOptions.groupProtocol;
  delete safeConsumerOptions.enableAutoCommit;
  delete safeConsumerOptions.autoCommitIntervalMs;
  delete safeConsumerOptions.classicGroupAssignor;
  if (groupProtocol === 'classic') {
    delete safeConsumerOptions.partitionAssignmentStrategy;
    delete safeConsumerOptions.partitionAssignmentStrategies;
  }
  const rebalanceListener = createKafkaStreamsQueryableRebalanceListener(
    groupProtocol,
    consumerOptions?.rebalanceListener,
    clearQueryablePartitions,
    applyPause,
    classicRebalanceCallbacks,
  );
  return client.consumer({
    ...safeConsumerOptions,
    ...(rebalanceListener === undefined ? {} : { rebalanceListener }),
    groupId: applicationId,
    groupProtocol: groupProtocol === 'streams' ? 'consumer' : 'classic',
    ...(groupProtocol === 'classic' && classicGroupAssignor !== undefined
      ? { classicGroupAssignor }
      : {}),
    autoOffsetReset: autoOffsetReset ?? 'earliest',
    isolationLevel,
    enableAutoCommit: false,
  } as KafkaConsumerOptions);
}

export function createKafkaStreamsStateRestoreConsumer(
  client: KafkaClient,
  stateStoreCount: number,
): ReturnType<KafkaClient['consumer']> | undefined {
  return stateStoreCount === 0
    ? undefined
    : client.consumer({ autoOffsetReset: 'earliest', isolationLevel: 'read_committed' });
}

function parseKafkaStreamsGroupProtocol(value: unknown): 'classic' | 'streams' | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (typeof value !== 'string') {
    throw new KafkaProtocolError('Kafka Streams groupProtocol must be classic or streams');
  }
  const protocol = value.toLowerCase();
  if (protocol !== 'classic' && protocol !== 'streams') {
    throw new KafkaProtocolError('Kafka Streams groupProtocol must be classic or streams');
  }
  return protocol;
}

function parseKafkaStreamsBooleanSetting(value: unknown, name: string): boolean | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (typeof value === 'boolean') {
    return value;
  }
  if (typeof value === 'string' && /^(true|false)$/i.test(value)) {
    return value.toLowerCase() === 'true';
  }
  throw new KafkaProtocolError(`Kafka Streams ${name} must be a boolean`);
}

function parseKafkaStreamsNonNegativeInt(value: unknown, name: string): number | undefined {
  if (value === undefined) {
    return undefined;
  }
  let parsed: number;
  if (typeof value === 'number') {
    parsed = value;
  } else if (typeof value === 'string' && /^[+-]?\d+$/.test(value)) {
    parsed = Number(value);
  } else {
    parsed = Number.NaN;
  }
  if (!Number.isSafeInteger(parsed) || parsed < 0 || parsed > 0x7fff_ffff) {
    throw new KafkaProtocolError(`Kafka Streams ${name} must be a non-negative INT32`);
  }
  return parsed;
}

function parseKafkaStreamsClientTags(
  applicationConfig: Readonly<Record<string, unknown>>,
): readonly { readonly key: string; readonly value: string }[] {
  const entries = Object.entries(applicationConfig).filter(([name]) => name.startsWith('client.tag.'));
  if (entries.length > 5) {
    throw new KafkaProtocolError('Kafka Streams supports at most 5 client.tag.* entries');
  }
  return entries.map(([name, rawValue]) => {
    const key = name.slice('client.tag.'.length);
    if (key.trim().length === 0 || key.length > 20 || rawValue === null || rawValue === undefined) {
      throw new KafkaProtocolError('Kafka Streams client.tag.* keys must be non-empty and at most 20 characters');
    }
    const value = String(rawValue);
    if (value.trim().length === 0 || value.length > 30) {
      throw new KafkaProtocolError(`Kafka Streams client.tag.${key} values must be non-empty and at most 30 characters`);
    }
    return { key, value };
  }).sort((left, right) => {
    if (left.key < right.key) {
      return -1;
    }
    if (left.key > right.key) {
      return 1;
    }
    return 0;
  });
}

function parseKafkaStreamsRackAwareAssignmentTags(
  value: unknown,
  clientTags: readonly { readonly key: string; readonly value: string }[],
): readonly string[] {
  if (value === undefined) {
    return [];
  }
  let tags: string[];
  if (typeof value === 'string') {
    tags = value.length === 0 ? [] : value.split(',').map((tag) => tag.trim());
  } else if (Array.isArray(value) && value.every((tag): tag is string => typeof tag === 'string')) {
    tags = value.map((tag) => tag.trim());
  } else {
    throw new KafkaProtocolError('Kafka Streams rack.aware.assignment.tags must be a list of client tag keys');
  }
  if (tags.length > 5 || tags.some((tag) => tag.length === 0)) {
    throw new KafkaProtocolError('Kafka Streams rack.aware.assignment.tags must contain up to 5 non-empty keys');
  }
  const availableTags = new Set(clientTags.map(({ key }) => key));
  for (const tag of tags) {
    if (!availableTags.has(tag)) {
      throw new KafkaProtocolError(
        `Kafka Streams rack.aware.assignment.tags entry ${JSON.stringify(tag)} requires a matching client.tag.${tag}`,
      );
    }
  }
  return tags;
}
