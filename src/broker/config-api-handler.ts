import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import { validateKafkaAutoOffsetReset } from '../client/kafka-consumer-shared.js';
import {
  decodeAlterConfigsRequest,
  decodeDescribeConfigsRequest,
  decodeIncrementalAlterConfigsRequest,
  encodeAlterConfigsResponse,
  encodeDescribeConfigsResponse,
  encodeIncrementalAlterConfigsResponse,
} from '../protocol/configs.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { validateKafkaClientMetricsSubscription } from './client-telemetry-manager.js';
import { clientMetricsList, validateRemoteStorageTopicConfig, validateTopicConfigs } from './config-topic-validation.js';
import { describeGroupConfigResource } from './streams-group-config-api.js';
import {
  alterIncrementalBrokerLoggerResource,
  describeBrokerConfigResource,
  describeBrokerLoggerConfigResource,
} from './broker-config-api.js';
import type { KafkaBrokerLoggerManager } from './runtime-logger-manager.js';
export { validateRemoteStorageTopicConfig, validateTopicConfigs } from './config-topic-validation.js';
interface KafkaDescribeConfigsBrokerOptions {
  readonly nodeId?: number;
  readonly autoCreateTopics?: boolean; readonly autoLeaderRebalanceEnable?: boolean;
  readonly leaderImbalanceCheckIntervalSeconds?: number;
  readonly controlledShutdownEnable?: boolean;
  readonly numReplicaFetchers?: number; readonly replicaFetchMaxBytes?: number;
  readonly replicaFetchResponseMaxBytes?: number; readonly replicaFetchMinBytes?: number;
  readonly replicaFetchWaitMaxMs?: number; readonly replicaFetchBackoffMs?: number;
  readonly replicaSocketTimeoutMs?: number;
  readonly replicaHighWatermarkCheckpointIntervalMs?: number;
  readonly defaultPartitions?: number;
  readonly defaultReplicationFactor?: number;
  readonly offsetsTopicReplicationFactor?: number;
  readonly offsetsTopicPartitions?: number;
  readonly transactionStateTopicPartitions?: number;
  readonly minInSyncReplicas?: number; readonly uncleanLeaderElectionEnable?: boolean | undefined;
  readonly replicaLagTimeMaxMs?: number;
  readonly maxRequestBytes?: number;
  readonly maxBatchBytes?: number;
  readonly maxDecompressedMessageBytes?: number;
  readonly producerIdExpirationMs?: number;
  readonly maxTransactionTimeoutMs?: number;
  readonly transaction2PcEnabled?: boolean;
  readonly transactionPartitionVerificationEnabled?: boolean;
  readonly clientTelemetryMaxBytes?: number;
  readonly logSegmentBytes?: number;
  readonly logIndexIntervalBytes?: number;
  readonly logIndexSizeMaxBytes?: number;
  readonly logSegmentMs?: bigint;
  readonly logSegmentJitterMs?: bigint;
  readonly logSegmentDeleteDelayMs?: bigint;
  readonly logRetentionMs?: bigint;
  readonly logRetentionBytes?: bigint;
  readonly logLocalRetentionMs?: bigint;
  readonly logLocalRetentionBytes?: bigint;
  readonly logRemoteCopyLagMs?: bigint;
  readonly logRemoteCopyLagBytes?: bigint;
  readonly compressionType?: string;
  readonly compressionGzipLevel?: number;
  readonly compressionLz4Level?: number;
  readonly compressionZstdLevel?: number;
  readonly logMessageTimestampType?: 'CreateTime' | 'LogAppendTime';
  readonly logMessageTimestampBeforeMaxMs?: bigint;
  readonly logMessageTimestampAfterMaxMs?: bigint;
  readonly logRetentionCheckIntervalMs?: number;
  readonly logAppendSyncIntervalMs?: number;
  readonly logFlushSchedulerIntervalMs?: bigint;
  readonly logFlushIntervalMessages?: bigint;
  readonly logFlushIntervalMs?: bigint;
  readonly groupStreamsAssignors?: readonly { readonly name: string }[];
  readonly groupConsumerRackAwareAssignmentEnabled?: boolean;
  readonly groupShareDeliveryCountLimit?: number;
  readonly groupShareRecordLockDurationMs?: number;
  readonly groupSharePartitionMaxRecordLocks?: number;
  readonly groupShareMaxSessions?: number;
  readonly groupStreamsNumStandbyReplicas?: number;
  readonly groupStreamsMaxStandbyReplicas?: number;
  readonly groupStreamsRackAwareAssignmentTags?: readonly string[];
}

export interface KafkaDescribeConfigsApiContext {
  readonly clusterResourceName: string;
  readonly errors: {
    readonly invalidRequest: number;
    readonly resourceNotFound: number;
    readonly clusterAuthorizationFailed: number;
    readonly brokerNotAvailable: number;
    readonly invalidTopic: number;
    readonly unknownTopicOrPartition: number;
    readonly topicAuthorizationFailed: number;
    readonly groupAuthorizationFailed: number;
  };
  readonly logManager: KafkaLogManager;
  readonly brokerLoggerManager: KafkaBrokerLoggerManager;
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly isValidTopicName: (name: string) => boolean;
  readonly broker: {
    readonly nodeId: number;
    readonly logDirectories: readonly string[];
    readonly autoCreateTopics: boolean;
    readonly defaultPartitions: number;
    readonly defaultReplicationFactor: number;
    readonly offsetsTopicReplicationFactor: number;
    readonly offsetsTopicPartitions: number;
    readonly transactionStateTopicPartitions: number;
    readonly minInSyncReplicas: number;
    readonly replicaLagTimeMaxMs: number;
    readonly maxRequestBytes: number;
    readonly maxBatchBytes: number;
    readonly messageMaxBytes: number;
    readonly maxDecompressedMessageBytes: number;
    readonly producerIdExpirationMs: number;
    readonly maxTransactionTimeoutMs: number;
    readonly transaction2PcEnabled: boolean;
    readonly transactionPartitionVerificationEnabled: boolean;
    readonly clientTelemetryMaxBytes: number;
    readonly logSegmentBytes: number;
    readonly logSegmentMs: bigint;
    readonly logRetentionMs: bigint;
    readonly logRetentionBytes: bigint;
    readonly logLocalRetentionMs: bigint;
    readonly logLocalRetentionBytes: bigint;
    readonly logRemoteCopyLagMs: bigint;
    readonly logRemoteCopyLagBytes: bigint;
    readonly logRetentionCheckIntervalMs: number;
    readonly logAppendSyncIntervalMs: number;
    readonly logFlushSchedulerIntervalMs: bigint;
    readonly logFlushIntervalMessages: bigint;
    readonly logFlushIntervalMs: bigint;
    readonly groupStreamsAssignorNames: readonly string[];
    readonly groupShareDeliveryCountLimit: number;
    readonly groupShareRecordLockDurationMs: number;
    readonly groupSharePartitionMaxRecordLocks: number;
    readonly groupShareMaxSessions: number;
    readonly groupStreamsNumStandbyReplicas: number;
    readonly groupStreamsMaxStandbyReplicas: number;
    readonly groupStreamsRackAwareAssignmentTags: readonly string[];
    readonly options: KafkaDescribeConfigsBrokerOptions;
  };
}

export type KafkaDescribeConfigsRequest = ReturnType<typeof decodeDescribeConfigsRequest>;
export type KafkaDescribeConfigResource = KafkaDescribeConfigsRequest['resources'][number];

function failedDescribeConfigResource(
  resource: KafkaDescribeConfigResource,
  errorCode: number,
  errorMessage: string,
) {
  return {
    errorCode,
    errorMessage,
    resourceType: resource.resourceType,
    resourceName: resource.resourceName,
    configs: [],
  };
}

function clientMetricsConfigDocumentation(name: string): string {
  if (name === 'interval.ms') {
    return 'The interval in milliseconds between client telemetry pushes.';
  }
  if (name === 'metrics') {
    return 'Comma-separated metric prefixes requested from matching clients.';
  }
  return 'Comma-separated client matching patterns for this subscription.';
}

function describeClientMetricsConfigResource(
  context: KafkaDescribeConfigsApiContext,
  request: KafkaDescribeConfigsRequest,
  resource: KafkaDescribeConfigResource,
  apiVersion: number,
  principal: string,
  clientHost: string,
) {
  const logManager = context.logManager;
  if (resource.resourceType !== kafkaConfigResourceTypes.clientMetrics) {
    return failedDescribeConfigResource(resource, context.errors.invalidRequest,
      `Resource type ${resource.resourceType} is not supported.`);
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.clientMetrics,
    resource.resourceName,
    kafkaAclOperations.describeConfigs,
  )) {
    return failedDescribeConfigResource(resource, context.errors.clusterAuthorizationFailed,
      'The authenticated principal is not authorized to describe this client metrics subscription.');
  }
  if (resource.resourceName.length === 0) {
    return failedDescribeConfigResource(resource, context.errors.invalidRequest,
      'Client metrics subscription name must not be empty.');
  }
  if (!logManager.listClientMetricsConfigResources().includes(resource.resourceName)) {
    return failedDescribeConfigResource(resource, context.errors.resourceNotFound,
      `Client metrics subscription '${resource.resourceName}' does not exist.`);
  }
  const explicitConfigs = logManager.getClientMetricsConfigs(resource.resourceName);
  const defaults = new Map([
    ['metrics', ''],
    ['interval.ms', '300000'],
    ['match', ''],
  ]);
  const requestedNames = resource.configurationKeys ?? [...defaults.keys()];
  const configs = requestedNames.flatMap((name) => {
    const defaultValue = defaults.get(name);
    if (defaultValue === undefined) {
      return [];
    }
    const isExplicit = explicitConfigs.has(name);
    const value = explicitConfigs.get(name) ?? defaultValue;
    const source = isExplicit ? 7 : 5;
    let documentation: string | null = null;
    if (apiVersion >= 3 && request.includeDocumentation) {
      documentation = clientMetricsConfigDocumentation(name);
    }
    return [{
      name,
      value,
      readOnly: false,
      configSource: source,
      isSensitive: false,
      synonyms: request.includeSynonyms ? [{ name, value, source }] : [],
      configType: name === 'interval.ms' ? 3 : 7,
      documentation,
    }];
  });
  return {
    errorCode: 0,
    errorMessage: null,
    resourceType: resource.resourceType,
    resourceName: resource.resourceName,
    configs,
  };
}

function describeTopicConfigResource(
  context: KafkaDescribeConfigsApiContext,
  request: KafkaDescribeConfigsRequest,
  resource: KafkaDescribeConfigResource,
  apiVersion: number,
  principal: string,
  clientHost: string,
) {
  const logManager = context.logManager;
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.topic,
    resource.resourceName,
    kafkaAclOperations.describeConfigs,
  )) {
    return failedDescribeConfigResource(resource, context.errors.topicAuthorizationFailed,
      'The authenticated principal is not authorized to describe configuration for this topic.');
  }
  if (!context.isValidTopicName(resource.resourceName)) {
    return failedDescribeConfigResource(resource, context.errors.invalidTopic,
      `Topic name '${resource.resourceName}' is invalid.`);
  }
  if (!logManager.getTopic(resource.resourceName)) {
    return failedDescribeConfigResource(resource, context.errors.unknownTopicOrPartition,
      `Topic '${resource.resourceName}' does not exist.`);
  }
  const configValues = logManager.getTopicConfigValues(resource.resourceName);
  const requestedNames = resource.configurationKeys ?? [...configValues.keys()];
  const configTypes: Readonly<Record<string, number>> = {
    'cleanup.policy': 7, 'max.message.bytes': 3, 'max.decompressed.message.bytes': 3, 'compression.type': 7,
    'compression.gzip.level': 3, 'compression.lz4.level': 3, 'compression.zstd.level': 3,
    'index.interval.bytes': 3, 'segment.index.bytes': 3,
    'segment.bytes': 3, 'segment.ms': 5, 'segment.jitter.ms': 5, 'file.delete.delay.ms': 5,
    'retention.ms': 5, 'retention.bytes': 5,
    'delete.retention.ms': 5, 'local.retention.ms': 5, 'local.retention.bytes': 5,
    'remote.copy.lag.ms': 5, 'remote.copy.lag.bytes': 5,
    'min.insync.replicas': 3, 'unclean.leader.election.enable': 1, 'min.cleanable.dirty.ratio': 6,
    'min.compaction.lag.ms': 5, 'max.compaction.lag.ms': 5, 'remote.storage.enable': 1,
    'remote.log.copy.disable': 1, 'remote.log.delete.on.disable': 1,
    'message.timestamp.type': 7, 'message.timestamp.after.max.ms': 5, 'message.timestamp.before.max.ms': 5,
    'errors.deadletterqueue.group.enable': 1,
  };
  const configDocumentation: Readonly<Record<string, string>> = {
    'cleanup.policy': 'The topic cleanup policy: delete, compact, both policies, or empty.',
    'max.message.bytes': 'The largest record batch size accepted for this topic, after compression.',
    'max.decompressed.message.bytes': 'The maximum decompressed size in bytes of a single record accepted for this topic.',
    'compression.type': 'The final record batch compression type for this topic; producer retains the codec selected by the producer.',
    'compression.gzip.level': 'The gzip compression level used when the topic is configured to use gzip.',
    'compression.lz4.level': 'The LZ4 compression level used when the topic is configured to use LZ4.',
    'compression.zstd.level': 'The Zstandard compression level used when the topic is configured to use Zstandard.',
    'index.interval.bytes': 'The approximate number of log bytes between offset and time index entries.',
    'segment.index.bytes': 'The maximum size in bytes of each segment index.',
    'segment.bytes': 'The maximum size of a log segment file in bytes.',
    'segment.ms': 'The maximum time in milliseconds before a log segment is rolled.',
    'segment.jitter.ms': 'The maximum random time subtracted from the scheduled log segment roll time.',
    'file.delete.delay.ms': 'The time in milliseconds to wait before removing deleted log files.',
    'retention.ms': 'The maximum time in milliseconds to retain log segments.',
    'retention.bytes': 'The maximum retained log size in bytes per partition.',
    'local.retention.ms': 'The maximum time in milliseconds to retain log segments locally. The default follows retention.ms.',
    'local.retention.bytes': 'The maximum retained local log size in bytes per partition. The default follows retention.bytes.',
    'remote.copy.lag.ms': 'Upload a sealed segment after this much time has passed since its latest record. Zero uploads immediately; -1 follows local.retention.ms.',
    'remote.copy.lag.bytes': 'Upload a sealed segment after this many bytes of newer local log data exist. Zero uploads immediately; -1 follows local.retention.bytes.',
    'delete.retention.ms': 'The time to retain tombstone records before compaction removes them.',
    'min.insync.replicas': 'The minimum number of in-sync replicas required for a successful all-replica write.',
    'unclean.leader.election.enable': 'Whether automatic leader election may promote an out-of-sync replica when no in-sync replica is available.',
    'message.timestamp.type': 'Whether record timestamps use producer create time or broker log append time.',
    'message.timestamp.after.max.ms': 'The maximum time a CreateTime timestamp may be ahead of broker time.',
    'message.timestamp.before.max.ms': 'The maximum time a CreateTime timestamp may be behind broker time.',
    'min.cleanable.dirty.ratio': 'The minimum dirty log ratio for compaction eligibility.',
    'min.compaction.lag.ms': 'The minimum message age before compaction eligibility.',
    'max.compaction.lag.ms': 'The maximum message age before compaction eligibility.',
    'remote.storage.enable': 'Enable remote segment storage for this topic.',
    'remote.log.copy.disable': 'Pause remote segment uploads while keeping existing remote segments available. Topic retention continues to apply while copying is paused.',
    'remote.log.delete.on.disable': 'Delete tracked remote segments when remote storage is disabled for this topic.',
    'errors.deadletterqueue.group.enable': 'Allow share groups to use this topic as a dead-letter queue.',
  };
  const configs = requestedNames.flatMap((name) => {
    const value = configValues.get(name);
    const configType = configTypes[name];
    if (value === undefined || configType === undefined) {
      return [];
    }
    const source = logManager.getTopicConfigSource(resource.resourceName, name);
    let documentation: string | null = null;
    if (apiVersion >= 3 && request.includeDocumentation) {
      documentation = configDocumentation[name] ?? null;
    }
    return [{
      name,
      value,
      readOnly: false,
      configSource: source,
      isSensitive: false,
      synonyms: request.includeSynonyms ? [{ name, value, source }] : [],
      configType,
      documentation,
    }];
  });
  return {
    errorCode: 0,
    errorMessage: null,
    resourceType: resource.resourceType,
    resourceName: resource.resourceName,
    configs,
  };
}

function describeConfigResource(
  context: KafkaDescribeConfigsApiContext,
  request: KafkaDescribeConfigsRequest,
  resource: KafkaDescribeConfigResource,
  apiVersion: number,
  principal: string,
  clientHost: string,
) {
  if (resource.resourceType === kafkaConfigResourceTypes.clientMetrics) {
    return describeClientMetricsConfigResource(context, request, resource, apiVersion, principal, clientHost);
  }
  if (resource.resourceType === kafkaConfigResourceTypes.broker) {
    return describeBrokerConfigResource(context, request, resource, apiVersion, principal, clientHost);
  }
  if (resource.resourceType === kafkaConfigResourceTypes.brokerLogger) {
    return describeBrokerLoggerConfigResource(context, resource, principal, clientHost);
  }
  if (resource.resourceType === kafkaConfigResourceTypes.group) {
    return describeGroupConfigResource(context, request, resource, apiVersion, principal, clientHost);
  }
  if (resource.resourceType === kafkaConfigResourceTypes.topic) {
    return describeTopicConfigResource(context, request, resource, apiVersion, principal, clientHost);
  }
  return failedDescribeConfigResource(resource, context.errors.invalidRequest,
    `Resource type ${resource.resourceType} is not supported.`);
}

export function describeConfigsApiResponse(
  context: KafkaDescribeConfigsApiContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Uint8Array {
  const request = decodeDescribeConfigsRequest(apiVersion, body);
  const results = request.resources.map((resource) =>
    describeConfigResource(context, request, resource, apiVersion, principal, clientHost));
  return encodeDescribeConfigsResponse(apiVersion, { throttleTimeMs: 0, results });
}

export interface KafkaAlterConfigsApiContext {
  readonly clusterResourceName: string;
  readonly errors: {
    readonly invalidRequest: number;
    readonly invalidTopic: number;
    readonly unknownTopicOrPartition: number;
    readonly notController: number;
    readonly brokerNotAvailable: number;
    readonly invalidConfig: number;
    readonly kafkaStorageError: number;
    readonly requestTimedOut: number;
    readonly clusterAuthorizationFailed: number;
    readonly topicAuthorizationFailed: number;
    readonly groupAuthorizationFailed: number;
  };
  readonly requireLogManager: () => KafkaLogManager;
  readonly requireControllerIsLeader: () => boolean;
  readonly streamsGroupAssignorNames: readonly string[];
  readonly streamsGroupMaxStandbyReplicas: number;
  readonly brokerNodeId: number;
  readonly brokerLoggerManager: KafkaBrokerLoggerManager;
  readonly isAuthorized: (principal: string, clientHost: string, resourceType: number, resourceName: string, operation: number) => boolean;
  readonly isValidTopicName: (name: string) => boolean;
}

type KafkaAlterConfigsRequest = ReturnType<typeof decodeAlterConfigsRequest>;
type KafkaAlterConfigsResource = KafkaAlterConfigsRequest['resources'][number];

function validateAlterClientMetricsResource(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaAlterConfigsResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): KafkaAlterConfigResourceResult | null {
  const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
  if ((counts.get(resourceKey) ?? 0) > 1) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest, 'Each resource must appear at most once.');
  }
  if (resource.resourceName.length === 0) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest,
      'Client metrics subscription name must not be empty.');
  }
  if (!controllerIsLeader) {
    return alterConfigResourceResult(resource, context.errors.notController,
      'This node is not the active Kafka controller.');
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.clientMetrics,
    resource.resourceName,
    kafkaAclOperations.alterConfigs,
  )) {
    return alterConfigResourceResult(resource, context.errors.clusterAuthorizationFailed,
      'The authenticated principal is not authorized to alter this client metrics subscription.');
  }
  return null;
}

function buildClientMetricsAlterReplacement(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaAlterConfigsResource,
): { readonly replacement: Map<string, string>; readonly error: KafkaAlterConfigResourceResult | null } {
  const replacement = new Map<string, string>();
  const names = new Set<string>();
  for (const config of resource.configs) {
    if (names.has(config.name)) {
      return {
        replacement,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' appears more than once.`),
      };
    }
    names.add(config.name);
    if (config.value === null) {
      return {
        replacement,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' requires a value.`),
      };
    }
    replacement.set(config.name, config.value);
  }
  try {
    validateKafkaClientMetricsSubscription({ name: resource.resourceName, configs: replacement });
  } catch (cause) {
    return {
      replacement,
      error: alterConfigResourceResult(resource, context.errors.invalidConfig,
        cause instanceof Error ? cause.message : 'Client metrics configuration is invalid.'),
    };
  }
  return { replacement, error: null };
}

async function alterClientMetricsConfigResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  request: KafkaAlterConfigsRequest,
  resource: KafkaAlterConfigsResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): Promise<KafkaAlterConfigResourceResult> {
  const validationError = validateAlterClientMetricsResource(
    context, resource, counts, controllerIsLeader, principal, clientHost,
  );
  if (validationError) {
    return validationError;
  }
  const { replacement, error } = buildClientMetricsAlterReplacement(context, resource);
  if (error) {
    return error;
  }
  const current = logManager.getClientMetricsConfigs(resource.resourceName);
  try {
    const result = await logManager.alterClientMetricsConfigs(
      resource.resourceName,
      createClientMetricsConfigUpdates(current, replacement),
      request.validateOnly,
    );
    if (result === 'timeout') {
      return alterConfigResourceResult(resource, context.errors.requestTimedOut,
        `Timed out waiting for client metrics subscription '${resource.resourceName}' to commit.`);
    }
  } catch (cause) {
    return alterConfigResourceResult(resource, context.errors.kafkaStorageError,
      cause instanceof Error ? cause.message : 'Client metrics configuration update failed.');
  }
  return alterConfigResourceResult(resource);
}

function dynamicConfigNames(resourceType: 4 | 32): ReadonlySet<string> {
  return resourceType === kafkaConfigResourceTypes.broker
    ? new Set([
      'compression.type',
      'compression.gzip.level',
      'compression.lz4.level',
      'compression.zstd.level',
      'errors.deadletterqueue.auto.create.topics.enable',
      'errors.deadletterqueue.topic.name.prefix',
      'log.cleaner.delete.retention.ms',
      'log.cleaner.max.compaction.lag.ms',
      'log.cleaner.min.cleanable.ratio',
      'log.cleaner.min.compaction.lag.ms',
      'log.cleanup.policy',
      'log.flush.interval.messages',
      'log.flush.interval.ms',
      'log.segment.delete.delay.ms',
      'log.index.interval.bytes',
      'log.index.size.max.bytes',
      'log.message.timestamp.after.max.ms',
      'log.message.timestamp.before.max.ms',
      'log.message.timestamp.type',
      'log.roll.jitter.ms',
      'log.local.retention.bytes',
      'log.local.retention.ms',
      'log.roll.ms',
      'log.remote.copy.lag.bytes',
      'log.remote.copy.lag.ms',
      'log.retention.bytes',
      'log.retention.ms',
      'log.segment.bytes',
      'message.max.bytes',
      'max.decompressed.message.bytes',
      'min.insync.replicas',
      'unclean.leader.election.enable',
    ])
    : new Set([
      'errors.deadletterqueue.topic.name',
      'errors.deadletterqueue.copy.record.enable',
      'share.auto.offset.reset',
      'streams.assignor.name',
      'streams.num.standby.replicas',
      'streams.rack.aware.assignment.tags',
    ]);
}

const dynamicBrokerTopicConfigNames: ReadonlyMap<string, string> = new Map([
  ['compression.type', 'compression.type'],
  ['compression.gzip.level', 'compression.gzip.level'],
  ['compression.lz4.level', 'compression.lz4.level'],
  ['compression.zstd.level', 'compression.zstd.level'],
  ['log.cleaner.delete.retention.ms', 'delete.retention.ms'],
  ['log.cleaner.max.compaction.lag.ms', 'max.compaction.lag.ms'],
  ['log.cleaner.min.cleanable.ratio', 'min.cleanable.dirty.ratio'],
  ['log.cleaner.min.compaction.lag.ms', 'min.compaction.lag.ms'],
  ['log.cleanup.policy', 'cleanup.policy'],
  ['log.flush.interval.messages', 'flush.messages'],
  ['log.flush.interval.ms', 'flush.ms'],
  ['log.segment.delete.delay.ms', 'file.delete.delay.ms'],
  ['log.index.interval.bytes', 'index.interval.bytes'],
  ['log.index.size.max.bytes', 'segment.index.bytes'],
  ['log.message.timestamp.after.max.ms', 'message.timestamp.after.max.ms'],
  ['log.message.timestamp.before.max.ms', 'message.timestamp.before.max.ms'],
  ['log.message.timestamp.type', 'message.timestamp.type'],
  ['log.roll.jitter.ms', 'segment.jitter.ms'],
  ['log.local.retention.bytes', 'local.retention.bytes'],
  ['log.local.retention.ms', 'local.retention.ms'],
  ['log.remote.copy.lag.bytes', 'remote.copy.lag.bytes'],
  ['log.remote.copy.lag.ms', 'remote.copy.lag.ms'],
  ['log.retention.bytes', 'retention.bytes'],
  ['log.retention.ms', 'retention.ms'],
  ['log.segment.bytes', 'segment.bytes'],
  ['log.roll.ms', 'segment.ms'],
  ['message.max.bytes', 'max.message.bytes'],
  ['max.decompressed.message.bytes', 'max.decompressed.message.bytes'],
  ['min.insync.replicas', 'min.insync.replicas'],
  ['unclean.leader.election.enable', 'unclean.leader.election.enable'],
]);
const dynamicBrokerTopicRelationshipConfigNames = new Set([
  'log.cleanup.policy',
  'log.local.retention.bytes',
  'log.local.retention.ms',
  'log.remote.copy.lag.bytes',
  'log.remote.copy.lag.ms',
  'log.retention.bytes',
  'log.retention.ms',
]);

function validateDynamicConfigResource(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaConfigResourceIdentity,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): KafkaAlterConfigResourceResult | null {
  if (resource.resourceType !== kafkaConfigResourceTypes.broker &&
    resource.resourceType !== kafkaConfigResourceTypes.group) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest,
      `Resource type ${resource.resourceType} is not supported.`);
  }
  const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
  if ((counts.get(resourceKey) ?? 0) > 1) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest, 'Each resource must appear at most once.');
  }
  if (resource.resourceType === kafkaConfigResourceTypes.group && resource.resourceName.length === 0) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest,
      'Group configuration requires a non-empty group ID.');
  }
  if (resource.resourceType === kafkaConfigResourceTypes.broker && resource.resourceName.length > 0) {
    if (!/^\d+$/u.test(resource.resourceName) || Number(resource.resourceName) > 0x7fff_ffff ||
      !context.requireLogManager().getConfiguredBrokerIds().includes(Number(resource.resourceName))) {
      return alterConfigResourceResult(resource, context.errors.brokerNotAvailable,
        `Broker '${resource.resourceName}' is not configured in this cluster.`);
    }
  }
  if (!controllerIsLeader) {
    return alterConfigResourceResult(resource, context.errors.notController,
      'This node is not the active Kafka controller.');
  }
  const groupResource = resource.resourceType === kafkaConfigResourceTypes.group;
  const authorized = context.isAuthorized(
    principal,
    clientHost,
    groupResource ? kafkaAclResourceTypes.group : kafkaAclResourceTypes.cluster,
    groupResource ? resource.resourceName : context.clusterResourceName,
    kafkaAclOperations.alterConfigs,
  );
  if (!authorized) {
    return alterConfigResourceResult(
      resource,
      groupResource ? context.errors.groupAuthorizationFailed : context.errors.clusterAuthorizationFailed,
      groupResource
        ? 'The authenticated principal is not authorized to alter configuration for this group.'
        : 'The authenticated principal is not authorized to alter broker configuration.',
    );
  }
  return null;
}

function validateDynamicConfigValue(
  context: KafkaAlterConfigsApiContext,
  resourceType: 4 | 32,
  name: string,
  value: string,
): string | null {
  if (!dynamicConfigNames(resourceType).has(name)) {
    return `Config '${name}' is not supported for this resource.`;
  }
  if (name === 'share.auto.offset.reset') {
    try {
      if (validateKafkaAutoOffsetReset(value) === 'none') {
        return "Config 'share.auto.offset.reset' must be earliest, latest, or by_duration:<duration>.";
      }
    } catch {
      return "Config 'share.auto.offset.reset' must be earliest, latest, or by_duration:<duration>.";
    }
  }
  if (name === 'streams.assignor.name') {
    if (!context.streamsGroupAssignorNames.includes(value)) {
      return `Config 'streams.assignor.name' must name a registered Streams task assignor.`;
    }
  }
  if (name === 'streams.num.standby.replicas') {
    if (!/^\d+$/u.test(value) || !Number.isSafeInteger(Number(value)) ||
      Number(value) > context.streamsGroupMaxStandbyReplicas) {
      return `Config 'streams.num.standby.replicas' must be between 0 and ${context.streamsGroupMaxStandbyReplicas}.`;
    }
  }
  const topicConfigName = dynamicBrokerTopicConfigNames.get(name);
  if (topicConfigName !== undefined) {
    const error = validateTopicConfigs([{ name: topicConfigName, value }]).error;
    if (error) {
      return error.replace(`Topic config '${topicConfigName}'`, `Config '${name}'`);
    }
  }
  if (name === 'streams.rack.aware.assignment.tags') {
    const tags = value.length === 0 ? [] : value.split(',').map((tag) => tag.trim());
    if (tags.some((tag) => tag.length === 0) || new Set(tags).size !== tags.length) {
      return "Config 'streams.rack.aware.assignment.tags' must contain unique, non-empty tag keys.";
    }
  }
  if (name.endsWith('.enable') || name.endsWith('topics.enable')) {
    if (value.trim().toLowerCase() !== 'true' && value.trim().toLowerCase() !== 'false') {
      return `Config '${name}' must be 'true' or 'false'.`;
    }
  }
  if (name === 'errors.deadletterqueue.topic.name' && value.length > 0) {
    return validateDeadLetterQueueTopicName(context, value);
  }
  return null;
}

function validateDeadLetterQueueTopicName(context: KafkaAlterConfigsApiContext, value: string): string | null {
  if (value.startsWith('__') || !context.isValidTopicName(value)) {
    return "Config 'errors.deadletterqueue.topic.name' must name a valid non-internal topic.";
  }
  const prefix = context.requireLogManager()
    .getDynamicConfigs(kafkaConfigResourceTypes.broker, '')
    .get('errors.deadletterqueue.topic.name.prefix') ?? 'dlq.';
  return value.startsWith(prefix) ? null : `Config 'errors.deadletterqueue.topic.name' must start with '${prefix}'.`;
}

function validateDynamicConfigValues(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaConfigResourceIdentity,
  values: ReadonlyMap<string, string>,
): KafkaAlterConfigResourceResult | null {
  const resourceType = resource.resourceType as 4 | 32;
  if (resourceType === kafkaConfigResourceTypes.broker && resource.resourceName.length > 0) {
    const clusterWideConfigName = [...values.keys()].find((name) =>
      name === 'compression.gzip.level' || name === 'compression.lz4.level' || name === 'compression.zstd.level' ||
      name === 'max.decompressed.message.bytes' || name === 'unclean.leader.election.enable');
    if (clusterWideConfigName !== undefined) {
      return alterConfigResourceResult(resource, context.errors.invalidConfig,
        `Config '${clusterWideConfigName}' is updated at the cluster default level.`);
    }
  }
  for (const [name, value] of values) {
    const error = validateDynamicConfigValue(context, resourceType, name, value);
    if (error) {
      return alterConfigResourceResult(resource, context.errors.invalidConfig, error);
    }
  }
  if (resourceType === kafkaConfigResourceTypes.broker) {
    const error = validateDynamicBrokerTopicConfigRelationships(context, resource, values);
    if (error) {
      return alterConfigResourceResult(resource, context.errors.invalidConfig, error);
    }
  }
  return null;
}

function validateDynamicBrokerTopicConfigRelationships(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaConfigResourceIdentity,
  replacement: ReadonlyMap<string, string>,
): string | null {
  const logManager = context.requireLogManager();
  const brokerId = String(context.brokerNodeId);
  if (resource.resourceName.length > 0 && resource.resourceName !== brokerId) {
    return null;
  }
  const current = logManager.getDynamicConfigs(kafkaConfigResourceTypes.broker, resource.resourceName);
  const changedRelatedTopicConfig = [...new Set([...current.keys(), ...replacement.keys()])]
    .some((name) => dynamicBrokerTopicRelationshipConfigNames.has(name) &&
      current.get(name) !== replacement.get(name));
  if (!changedRelatedTopicConfig) {
    return null;
  }
  const brokerOverrides = logManager.getDynamicConfigs(kafkaConfigResourceTypes.broker, brokerId);
  const clusterDefaults = logManager.getDynamicConfigs(kafkaConfigResourceTypes.broker, '');
  for (const { name: topicName } of logManager.listTopics()) {
    const configs = new Map(logManager.getStaticTopicDefaultConfigValues(topicName));
    for (const [brokerConfigName, topicConfigName] of dynamicBrokerTopicConfigNames) {
      if (brokerConfigName === 'log.cleanup.policy' && topicName.startsWith('__')) {
        continue;
      }
      const brokerValue = resource.resourceName === brokerId
        ? replacement.get(brokerConfigName)
        : brokerOverrides.get(brokerConfigName);
      const clusterValue = resource.resourceName.length === 0
        ? replacement.get(brokerConfigName)
        : clusterDefaults.get(brokerConfigName);
      const value = brokerValue ?? clusterValue;
      if (value !== undefined) {
        configs.set(topicConfigName, value);
      }
    }
    for (const [name, value] of logManager.getTopicConfigs(topicName)) {
      configs.set(name, value);
    }
    const error = validateRemoteStorageTopicConfig(configs, true);
    if (error) {
      return `Dynamic broker configuration is invalid for topic '${topicName}': ${error}`;
    }
  }
  return null;
}

function buildFullDynamicConfigReplacement(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaAlterConfigsResource,
): { readonly replacement: Map<string, string>; readonly error: KafkaAlterConfigResourceResult | null } {
  const replacement = new Map<string, string>();
  const names = new Set<string>();
  for (const config of resource.configs) {
    if (names.has(config.name)) {
      return {
        replacement,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' appears more than once.`),
      };
    }
    names.add(config.name);
    if (config.value === null) {
      return {
        replacement,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' requires a value.`),
      };
    }
    const valueError = validateDynamicConfigValue(context, resource.resourceType as 4 | 32, config.name, config.value);
    if (valueError) {
      return {
        replacement,
        error: alterConfigResourceResult(resource, context.errors.invalidConfig, valueError),
      };
    }
    replacement.set(config.name, config.value);
  }
  return { replacement, error: validateDynamicConfigValues(context, resource, replacement) };
}

function dynamicConfigUpdates(
  current: ReadonlyMap<string, string>,
  replacement: ReadonlyMap<string, string>,
): Map<string, string | null> {
  const updates = new Map<string, string | null>();
  for (const name of current.keys()) {
    if (!replacement.has(name)) {
      updates.set(name, null);
    }
  }
  for (const [name, value] of replacement) {
    if (current.get(name) !== value) {
      updates.set(name, value);
    }
  }
  return updates;
}

async function alterDynamicConfigResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  request: KafkaAlterConfigsRequest,
  resource: KafkaAlterConfigsResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): Promise<KafkaAlterConfigResourceResult> {
  const resourceError = validateDynamicConfigResource(
    context, resource, counts, controllerIsLeader, principal, clientHost,
  );
  if (resourceError) {
    return resourceError;
  }
  const { replacement, error } = buildFullDynamicConfigReplacement(context, resource);
  if (error) {
    return error;
  }
  try {
    const result = await logManager.alterDynamicConfigs(
      resource.resourceType as 4 | 32,
      resource.resourceName,
      dynamicConfigUpdates(logManager.getDynamicConfigs(resource.resourceType as 4 | 32, resource.resourceName), replacement),
      request.validateOnly,
    );
    if (result === 'timeout') {
      return alterConfigResourceResult(resource, context.errors.requestTimedOut,
        `Timed out waiting for configuration for resource '${resource.resourceName}' to commit.`);
    }
  } catch (cause) {
    return alterConfigResourceResult(resource, context.errors.kafkaStorageError,
      cause instanceof Error ? cause.message : 'Kafka dynamic configuration update failed.');
  }
  return alterConfigResourceResult(resource);
}

function validateAlterTopicResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  resource: KafkaAlterConfigsResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
): KafkaAlterConfigResourceResult | null {
  const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
  if ((counts.get(resourceKey) ?? 0) > 1) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest, 'Each resource must appear at most once.');
  }
  if (resource.resourceType !== 2) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest,
      `Resource type ${resource.resourceType} is not supported.`);
  }
  if (!context.isValidTopicName(resource.resourceName)) {
    return alterConfigResourceResult(resource, context.errors.invalidTopic,
      `Topic name '${resource.resourceName}' is invalid.`);
  }
  if (!logManager.getTopic(resource.resourceName)) {
    return alterConfigResourceResult(resource, context.errors.unknownTopicOrPartition,
      `Topic '${resource.resourceName}' does not exist.`);
  }
  if (!controllerIsLeader) {
    return alterConfigResourceResult(resource, context.errors.notController,
      'This node is not the active Kafka controller.');
  }
  return null;
}

function buildAlterTopicConfigValues(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaAlterConfigsResource,
): { readonly validation: ReturnType<typeof validateTopicConfigs> | null; readonly error: KafkaAlterConfigResourceResult | null } {
  const names = new Set<string>();
  for (const config of resource.configs) {
    if (names.has(config.name)) {
      return {
        validation: null,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' appears more than once.`),
      };
    }
    names.add(config.name);
    if (config.value === null) {
      return {
        validation: null,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' requires a value.`),
      };
    }
  }
  const validation = validateTopicConfigs(resource.configs);
  if (validation.error) {
    return {
      validation,
      error: alterConfigResourceResult(resource, context.errors.invalidConfig, validation.error),
    };
  }
  return { validation, error: null };
}

async function alterTopicConfigResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  request: KafkaAlterConfigsRequest,
  resource: KafkaAlterConfigsResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): Promise<KafkaAlterConfigResourceResult> {
  const resourceError = validateAlterTopicResource(context, logManager, resource, counts, controllerIsLeader);
  if (resourceError) {
    return resourceError;
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.topic,
    resource.resourceName,
    kafkaAclOperations.alterConfigs,
  )) {
    return alterConfigResourceResult(resource, context.errors.topicAuthorizationFailed,
      'The authenticated principal is not authorized to alter configuration for this topic.');
  }
  const { validation, error } = buildAlterTopicConfigValues(context, resource);
  if (error || !validation) {
    return error ?? alterConfigResourceResult(resource, context.errors.invalidConfig, 'Topic configuration is invalid.');
  }
  const remoteStorageConfigError = validateRemoteStorageTopicConfig(
    new Map([...logManager.getTopicDefaultConfigValues(resource.resourceName), ...validation.values]),
    logManager.remoteLogStorageProvider !== undefined,
  );
  if (remoteStorageConfigError) {
    return alterConfigResourceResult(resource, context.errors.invalidConfig, remoteStorageConfigError);
  }
  const updates = new Map<string, string | null>();
  for (const name of logManager.getTopicConfigs(resource.resourceName).keys()) {
    if (!validation.values.has(name)) {
      updates.set(name, null);
    }
  }
  for (const [name, value] of validation.values) {
    updates.set(name, value);
  }
  try {
    const result = await logManager.alterTopicConfigs(resource.resourceName, updates, request.validateOnly);
    if (result === 'missing') {
      return alterConfigResourceResult(resource, context.errors.unknownTopicOrPartition,
        `Topic '${resource.resourceName}' does not exist.`);
    }
    if (result === 'timeout') {
      return alterConfigResourceResult(resource, context.errors.requestTimedOut,
        `Timed out waiting for configuration for topic '${resource.resourceName}' to commit.`);
    }
  } catch (cause) {
    return alterConfigResourceResult(resource, context.errors.kafkaStorageError,
      cause instanceof Error ? cause.message : 'Kafka topic configuration update failed.');
  }
  return alterConfigResourceResult(resource);
}

export async function alterConfigsApiResponse(
  context: KafkaAlterConfigsApiContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Promise<Uint8Array> {
  const request = decodeAlterConfigsRequest(apiVersion, body);
  const needsBrokerState = request.resources.some((resource) =>
    resource.resourceType !== kafkaConfigResourceTypes.brokerLogger);
  const logManager = needsBrokerState ? context.requireLogManager() : undefined;
  const controllerIsLeader = needsBrokerState ? context.requireControllerIsLeader() : false;
  const resourceCounts = countAlterConfigResources(request.resources);
  const responses: KafkaAlterConfigResourceResult[] = [];
  for (const resource of request.resources) {
    let response: KafkaAlterConfigResourceResult;
    if (resource.resourceType === kafkaConfigResourceTypes.clientMetrics) {
      response = await alterClientMetricsConfigResource(
        context, logManager!, request, resource, resourceCounts, controllerIsLeader, principal, clientHost,
      );
    } else if (resource.resourceType === kafkaConfigResourceTypes.broker ||
      resource.resourceType === kafkaConfigResourceTypes.group) {
      response = await alterDynamicConfigResource(
        context, logManager!, request, resource, resourceCounts, controllerIsLeader, principal, clientHost,
      );
    } else if (resource.resourceType === kafkaConfigResourceTypes.brokerLogger) {
      response = alterConfigResourceResult(resource, context.errors.invalidRequest,
        'Broker logger resources require IncrementalAlterConfigs.');
    } else {
      response = await alterTopicConfigResource(
        context, logManager!, request, resource, resourceCounts, controllerIsLeader, principal, clientHost,
      );
    }
    responses.push(response);
  }
  return encodeAlterConfigsResponse(apiVersion, { throttleTimeMs: 0, responses });
}

interface KafkaConfigResourceIdentity {
  readonly resourceType: number;
  readonly resourceName: string;
}

type KafkaIncrementalConfigsRequest = ReturnType<typeof decodeIncrementalAlterConfigsRequest>;
type KafkaIncrementalConfigResource = KafkaIncrementalConfigsRequest['resources'][number];

interface KafkaAlterConfigResourceResult {
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly resourceType: number;
  readonly resourceName: string;
}

function alterConfigResourceResult(
  resource: KafkaConfigResourceIdentity,
  errorCode = 0,
  errorMessage: string | null = null,
): KafkaAlterConfigResourceResult {
  return {
    errorCode,
    errorMessage,
    resourceType: resource.resourceType,
    resourceName: resource.resourceName,
  };
}

function countAlterConfigResources(resources: readonly KafkaConfigResourceIdentity[]): Map<string, number> {
  const counts = new Map<string, number>();
  for (const resource of resources) {
    const key = `${resource.resourceType}:${resource.resourceName}`;
    counts.set(key, (counts.get(key) ?? 0) + 1);
  }
  return counts;
}

function validateIncrementalClientMetricsResource(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaIncrementalConfigResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): KafkaAlterConfigResourceResult | null {
  const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
  if ((counts.get(resourceKey) ?? 0) > 1) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest, 'Each resource must appear at most once.');
  }
  if (resource.resourceName.length === 0) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest,
      'Client metrics subscription name must not be empty.');
  }
  if (!controllerIsLeader) {
    return alterConfigResourceResult(resource, context.errors.notController,
      'This node is not the active Kafka controller.');
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.clientMetrics,
    resource.resourceName,
    kafkaAclOperations.alterConfigs,
  )) {
    return alterConfigResourceResult(resource, context.errors.clusterAuthorizationFailed,
      'The authenticated principal is not authorized to alter this client metrics subscription.');
  }
  return null;
}

function applyIncrementalClientMetricsOperations(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaIncrementalConfigResource,
  current: ReadonlyMap<string, string>,
  replacement: Map<string, string>,
): KafkaAlterConfigResourceResult | null {
  const names = new Set<string>();
  for (const config of resource.configs) {
    if (names.has(config.name)) {
      return alterConfigResourceResult(resource, context.errors.invalidRequest,
        `Config '${config.name}' appears more than once.`);
    }
    names.add(config.name);
    if (![0, 1, 2, 3].includes(config.operation)) {
      return alterConfigResourceResult(resource, context.errors.invalidRequest,
        `Config '${config.name}' has an unknown operation.`);
    }
    if (config.operation === 0) {
      if (config.value === null) {
        return alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' requires a value for SET.`);
      }
      replacement.set(config.name, config.value);
      continue;
    }
    if (config.operation === 1) {
      replacement.delete(config.name);
      continue;
    }
    if (config.name !== 'metrics' && config.name !== 'match') {
      return alterConfigResourceResult(resource, context.errors.invalidConfig,
        `Config '${config.name}' supports only SET and DELETE operations.`);
    }
    if (config.value === null) {
      return alterConfigResourceResult(resource, context.errors.invalidRequest,
        `Config '${config.name}' requires a value for APPEND or SUBTRACT.`);
    }
    const isMetricsConfig = config.name === 'metrics';
    const existing = clientMetricsList(current.get(config.name), isMetricsConfig);
    const requested = clientMetricsList(config.value, isMetricsConfig);
    const values = config.operation === 2
      ? [...new Set([...existing, ...requested])]
      : existing.filter((value) => !requested.includes(value));
    if (values.length === 0) {
      replacement.delete(config.name);
    } else {
      replacement.set(config.name, values.join(','));
    }
  }
  try {
    validateKafkaClientMetricsSubscription({ name: resource.resourceName, configs: replacement });
  } catch (cause) {
    return alterConfigResourceResult(resource, context.errors.invalidConfig,
      cause instanceof Error ? cause.message : 'Client metrics configuration is invalid.');
  }
  return null;
}

function createClientMetricsConfigUpdates(
  current: ReadonlyMap<string, string>,
  replacement: ReadonlyMap<string, string>,
): Map<string, string | null> {
  const updates = new Map<string, string | null>();
  for (const name of current.keys()) {
    if (!replacement.has(name)) {
      updates.set(name, null);
    }
  }
  for (const [name, value] of replacement) {
    if (current.get(name) !== value) {
      updates.set(name, value);
    }
  }
  return updates;
}

async function alterIncrementalClientMetricsResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  request: KafkaIncrementalConfigsRequest,
  resource: KafkaIncrementalConfigResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): Promise<KafkaAlterConfigResourceResult> {
  const validationError = validateIncrementalClientMetricsResource(
    context, resource, counts, controllerIsLeader, principal, clientHost,
  );
  if (validationError) {
    return validationError;
  }
  const current = new Map(logManager.getClientMetricsConfigs(resource.resourceName));
  const replacement = new Map(current);
  const operationError = applyIncrementalClientMetricsOperations(context, resource, current, replacement);
  if (operationError) {
    return operationError;
  }
  try {
    const result = await logManager.alterClientMetricsConfigs(
      resource.resourceName,
      createClientMetricsConfigUpdates(current, replacement),
      request.validateOnly,
    );
    if (result === 'timeout') {
      return alterConfigResourceResult(resource, context.errors.requestTimedOut,
        `Timed out waiting for client metrics subscription '${resource.resourceName}' to commit.`);
    }
  } catch (cause) {
    return alterConfigResourceResult(resource, context.errors.kafkaStorageError,
      cause instanceof Error ? cause.message : 'Client metrics configuration update failed.');
  }
  return alterConfigResourceResult(resource);
}

function buildIncrementalDynamicConfigUpdates(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaIncrementalConfigResource,
  current: ReadonlyMap<string, string>,
  replacement: Map<string, string>,
): { readonly updates: Map<string, string | null>; readonly error: KafkaAlterConfigResourceResult | null } {
  const seen = new Set<string>();
  const updates = new Map<string, string | null>();
  for (const config of resource.configs) {
    if (seen.has(config.name)) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' appears more than once.`),
      };
    }
    seen.add(config.name);
    if (config.operation !== 0 && config.operation !== 1) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidConfig,
          `Config '${config.name}' supports only SET and DELETE operations.`),
      };
    }
    if (config.operation === 1) {
      replacement.delete(config.name);
      updates.set(config.name, null);
      continue;
    }
    if (config.value === null) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' requires a value for SET.`),
      };
    }
    const valueError = validateDynamicConfigValue(context, resource.resourceType as 4 | 32, config.name, config.value);
    if (valueError) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidConfig, valueError),
      };
    }
    replacement.set(config.name, config.value);
    if (current.get(config.name) !== config.value) {
      updates.set(config.name, config.value);
    }
  }
  return { updates, error: validateDynamicConfigValues(context, resource, replacement) };
}

async function alterIncrementalDynamicConfigResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  request: KafkaIncrementalConfigsRequest,
  resource: KafkaIncrementalConfigResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): Promise<KafkaAlterConfigResourceResult> {
  const resourceError = validateDynamicConfigResource(
    context, resource, counts, controllerIsLeader, principal, clientHost,
  );
  if (resourceError) {
    return resourceError;
  }
  const resourceType = resource.resourceType as 4 | 32;
  const current = logManager.getDynamicConfigs(resourceType, resource.resourceName);
  const replacement = new Map(current);
  const { updates, error } = buildIncrementalDynamicConfigUpdates(context, resource, current, replacement);
  if (error) {
    return error;
  }
  try {
    const result = await logManager.alterDynamicConfigs(
      resourceType,
      resource.resourceName,
      updates,
      request.validateOnly,
    );
    if (result === 'timeout') {
      return alterConfigResourceResult(resource, context.errors.requestTimedOut,
        `Timed out waiting for configuration for resource '${resource.resourceName}' to commit.`);
    }
  } catch (cause) {
    return alterConfigResourceResult(resource, context.errors.kafkaStorageError,
      cause instanceof Error ? cause.message : 'Kafka dynamic configuration update failed.');
  }
  return alterConfigResourceResult(resource);
}

function validateIncrementalTopicResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  resource: KafkaIncrementalConfigResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): KafkaAlterConfigResourceResult | null {
  const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
  if ((counts.get(resourceKey) ?? 0) > 1) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest, 'Each resource must appear at most once.');
  }
  if (resource.resourceType !== 2) {
    return alterConfigResourceResult(resource, context.errors.invalidRequest,
      `Resource type ${resource.resourceType} is not supported.`);
  }
  if (!context.isValidTopicName(resource.resourceName)) {
    return alterConfigResourceResult(resource, context.errors.invalidTopic,
      `Topic name '${resource.resourceName}' is invalid.`);
  }
  if (!logManager.getTopic(resource.resourceName)) {
    return alterConfigResourceResult(resource, context.errors.unknownTopicOrPartition,
      `Topic '${resource.resourceName}' does not exist.`);
  }
  if (!controllerIsLeader) {
    return alterConfigResourceResult(resource, context.errors.notController,
      'This node is not the active Kafka controller.');
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.topic,
    resource.resourceName,
    kafkaAclOperations.alterConfigs,
  )) {
    return alterConfigResourceResult(resource, context.errors.topicAuthorizationFailed,
      'The authenticated principal is not authorized to alter configuration for this topic.');
  }
  return null;
}

function buildIncrementalTopicConfigUpdates(
  context: KafkaAlterConfigsApiContext,
  resource: KafkaIncrementalConfigResource,
): { readonly updates: Map<string, string | null>; readonly error: KafkaAlterConfigResourceResult | null } {
  const seenConfigNames = new Set<string>();
  const updates = new Map<string, string | null>();
  for (const config of resource.configs) {
    if (seenConfigNames.has(config.name)) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' appears more than once.`),
      };
    }
    seenConfigNames.add(config.name);
    if (config.operation !== 0 && config.operation !== 1 && config.operation !== 2 && config.operation !== 3) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' has an unknown operation.`),
      };
    }
    if (config.operation === 2 || config.operation === 3) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidConfig,
          `Config '${config.name}' only supports SET and DELETE operations.`),
      };
    }
    if (config.operation === 0 && config.value === null) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidRequest,
          `Config '${config.name}' requires a value for SET.`),
      };
    }
    const validation = validateTopicConfigs([{
      name: config.name,
      value: config.operation === 1 ? null : config.value,
    }]);
    if (validation.error) {
      return {
        updates,
        error: alterConfigResourceResult(resource, context.errors.invalidConfig, validation.error),
      };
    }
    updates.set(config.name, config.operation === 1 ? null : config.value);
  }
  return { updates, error: null };
}

async function alterIncrementalTopicResource(
  context: KafkaAlterConfigsApiContext,
  logManager: KafkaLogManager,
  request: KafkaIncrementalConfigsRequest,
  resource: KafkaIncrementalConfigResource,
  counts: ReadonlyMap<string, number>,
  controllerIsLeader: boolean,
  principal: string,
  clientHost: string,
): Promise<KafkaAlterConfigResourceResult> {
  const validationError = validateIncrementalTopicResource(
    context, logManager, resource, counts, controllerIsLeader, principal, clientHost,
  );
  if (validationError) {
    return validationError;
  }
  const { updates, error } = buildIncrementalTopicConfigUpdates(context, resource);
  if (error) {
    return error;
  }
  const effectiveConfigs = new Map(logManager.getTopicDefaultConfigValues(resource.resourceName));
  for (const [name, value] of logManager.getTopicConfigs(resource.resourceName)) {
    effectiveConfigs.set(name, value);
  }
  for (const [name, value] of updates) {
    if (value === null) {
      effectiveConfigs.delete(name);
    } else {
      effectiveConfigs.set(name, value);
    }
  }
  const remoteStorageConfigError = validateRemoteStorageTopicConfig(
    effectiveConfigs,
    logManager.remoteLogStorageProvider !== undefined,
  );
  if (remoteStorageConfigError) {
    return alterConfigResourceResult(resource, context.errors.invalidConfig, remoteStorageConfigError);
  }
  try {
    const result = await logManager.alterTopicConfigs(
      resource.resourceName,
      updates,
      request.validateOnly,
    );
    if (result === 'missing') {
      return alterConfigResourceResult(resource, context.errors.unknownTopicOrPartition,
        `Topic '${resource.resourceName}' does not exist.`);
    }
    if (result === 'timeout') {
      return alterConfigResourceResult(resource, context.errors.requestTimedOut,
        `Timed out waiting for configuration for topic '${resource.resourceName}' to commit.`);
    }
  } catch (cause) {
    return alterConfigResourceResult(resource, context.errors.kafkaStorageError,
      cause instanceof Error ? cause.message : 'Kafka topic configuration update failed.');
  }
  return alterConfigResourceResult(resource);
}

export async function incrementalAlterConfigsApiResponse(
  context: KafkaAlterConfigsApiContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Promise<Uint8Array> {
  const request = decodeIncrementalAlterConfigsRequest(apiVersion, body);
  const needsBrokerState = request.resources.some((resource) =>
    resource.resourceType !== kafkaConfigResourceTypes.brokerLogger);
  const logManager = needsBrokerState ? context.requireLogManager() : undefined;
  const controllerIsLeader = needsBrokerState ? context.requireControllerIsLeader() : false;
  const resourceCounts = countAlterConfigResources(request.resources);
  const responses: KafkaAlterConfigResourceResult[] = [];
  for (const resource of request.resources) {
    let response: KafkaAlterConfigResourceResult;
    if (resource.resourceType === kafkaConfigResourceTypes.clientMetrics) {
      response = await alterIncrementalClientMetricsResource(
        context, logManager!, request, resource, resourceCounts, controllerIsLeader, principal, clientHost,
      );
    } else if (resource.resourceType === kafkaConfigResourceTypes.broker ||
      resource.resourceType === kafkaConfigResourceTypes.group) {
      response = await alterIncrementalDynamicConfigResource(
        context, logManager!, request, resource, resourceCounts, controllerIsLeader, principal, clientHost,
      );
    } else if (resource.resourceType === kafkaConfigResourceTypes.brokerLogger) {
      response = alterIncrementalBrokerLoggerResource(
        context, request, resource, resourceCounts, principal, clientHost,
      );
    } else {
      response = await alterIncrementalTopicResource(
        context, logManager!, request, resource, resourceCounts, controllerIsLeader, principal, clientHost,
      );
    }
    responses.push(response);
  }
  return encodeIncrementalAlterConfigsResponse(apiVersion, { throttleTimeMs: 0, responses });
}
