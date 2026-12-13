import type { decodeIncrementalAlterConfigsRequest } from '../protocol/configs.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import type {
  KafkaAlterConfigsApiContext,
  KafkaDescribeConfigsApiContext,
  KafkaDescribeConfigResource,
  KafkaDescribeConfigsRequest,
} from './config-api-handler.js';
import { kafkaBrokerLoggerConfigSource, type KafkaBrokerLoggerChange } from './runtime-logger-manager.js';

interface BrokerDescribeConfigValue {
  readonly value: string;
  readonly configType: number;
  readonly documentation: string;
  readonly isExplicit: boolean;
  readonly readOnly?: boolean;
  readonly configSource?: number;
}

interface KafkaAlterConfigResourceResult {
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly resourceType: number;
  readonly resourceName: string;
}

const dynamicBrokerConfigDescriptors: ReadonlyMap<string, {
  readonly value: string;
  readonly documentation: string;
  readonly configType: number;
  readonly readOnly: boolean;
}> = new Map([
  ['errors.deadletterqueue.auto.create.topics.enable', {
    value: 'false', documentation: 'Whether share group dead-letter queue topics are created automatically.',
    configType: 1, readOnly: false,
  }],
  ['errors.deadletterqueue.topic.name.prefix', {
    value: 'dlq.', documentation: 'The required name prefix for share group dead-letter queue topics.',
    configType: 7, readOnly: false,
  }],
]);

function failedBrokerConfigResource(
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

export function describeBrokerConfigResource(
  context: KafkaDescribeConfigsApiContext,
  request: KafkaDescribeConfigsRequest,
  resource: KafkaDescribeConfigResource,
  apiVersion: number,
  principal: string,
  clientHost: string,
) {
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.cluster,
    context.clusterResourceName,
    kafkaAclOperations.describeConfigs,
  )) {
    return failedBrokerConfigResource(resource, context.errors.clusterAuthorizationFailed,
      'The authenticated principal is not authorized to describe broker configuration.');
  }
  let brokerConfigs: Map<string, BrokerDescribeConfigValue>;
  if (resource.resourceName.length === 0) {
    brokerConfigs = createDefaultBrokerDescribeConfigValues(context);
  } else {
    if (!/^\d+$/.test(resource.resourceName)) {
      return failedBrokerConfigResource(resource, context.errors.invalidRequest,
        `Broker ID '${resource.resourceName}' is invalid.`);
    }
    const brokerId = Number(resource.resourceName);
    if (!Number.isSafeInteger(brokerId) || brokerId > 0x7fff_ffff) {
      return failedBrokerConfigResource(resource, context.errors.invalidRequest,
        `Broker ID '${resource.resourceName}' is invalid.`);
    }
    if (brokerId !== context.broker.nodeId) {
      return failedBrokerConfigResource(resource, context.errors.brokerNotAvailable,
        `Broker ${resource.resourceName} is not available on this node.`);
    }
    brokerConfigs = createBrokerDescribeConfigValues(context, brokerId);
  }
  const requestedNames = resource.configurationKeys ?? [...brokerConfigs.keys()];
  const configs = requestedNames.flatMap((name) => {
    const config = brokerConfigs.get(name);
    if (!config) {
      return [];
    }
    const source = config.configSource ?? (config.isExplicit ? 4 : 5);
    return [{
      name,
      value: config.value,
      readOnly: config.readOnly ?? true,
      configSource: source,
      isSensitive: false,
      synonyms: request.includeSynonyms ? [{ name, value: config.value, source }] : [],
      configType: config.configType,
      documentation: apiVersion >= 3 && request.includeDocumentation ? config.documentation : null,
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

export function describeBrokerLoggerConfigResource(
  context: KafkaDescribeConfigsApiContext,
  resource: KafkaDescribeConfigResource,
  principal: string,
  clientHost: string,
) {
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.cluster,
    context.clusterResourceName,
    kafkaAclOperations.describeConfigs,
  )) {
    return failedBrokerConfigResource(resource, context.errors.clusterAuthorizationFailed,
      'The authenticated principal is not authorized to describe broker logger configuration.');
  }
  if (!/^\d+$/u.test(resource.resourceName)) {
    return failedBrokerConfigResource(resource, context.errors.invalidRequest,
      `Broker ID '${resource.resourceName}' is invalid.`);
  }
  const brokerId = Number(resource.resourceName);
  if (!Number.isSafeInteger(brokerId) || brokerId > 0x7fff_ffff || brokerId !== context.broker.nodeId) {
    return failedBrokerConfigResource(resource, context.errors.invalidRequest,
      `Broker logger resource '${resource.resourceName}' does not identify broker ${context.broker.nodeId}.`);
  }
  const loggerConfigs = context.brokerLoggerManager.list();
  const requestedNames = resource.configurationKeys ?? loggerConfigs.map(({ name }) => name);
  const configs = requestedNames.flatMap((name) => {
    const logger = loggerConfigs.find((entry) => entry.name === name);
    if (!logger) {
      return [];
    }
    return [{
      name,
      value: logger.value,
      readOnly: false,
      configSource: kafkaBrokerLoggerConfigSource,
      isSensitive: false,
      synonyms: [],
      configType: 0,
      documentation: null,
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

function createBrokerDescribeConfigValues(
  context: KafkaDescribeConfigsApiContext,
  brokerId: number,
): Map<string, BrokerDescribeConfigValue> {
  const brokerConfigs = new Map<string, BrokerDescribeConfigValue>([
    ['node.id', {
      value: String(context.broker.nodeId), configType: 3, documentation: 'The unique broker identifier.',
      isExplicit: context.broker.options.nodeId !== undefined,
    }],
    ['log.dirs', {
      value: context.broker.logDirectories.join(','), configType: 7,
      documentation: 'The directories where this broker stores log data.', isExplicit: true,
    }],
    ['auto.create.topics.enable', {
      value: String(context.broker.autoCreateTopics), configType: 1,
      documentation: 'Whether the broker creates topics when they are first used.',
      isExplicit: context.broker.options.autoCreateTopics !== undefined,
    }],
    ['num.partitions', {
      value: String(context.broker.defaultPartitions), configType: 3,
      documentation: 'The default number of partitions for automatically created topics.',
      isExplicit: context.broker.options.defaultPartitions !== undefined,
    }],
    ['default.replication.factor', {
      value: String(context.broker.defaultReplicationFactor), configType: 3,
      documentation: 'The default replication factor for automatically created topics.',
      isExplicit: context.broker.options.defaultReplicationFactor !== undefined,
    }],
    ['offsets.topic.replication.factor', {
      value: String(context.broker.offsetsTopicReplicationFactor), configType: 4,
      documentation: 'The replication factor used when creating the consumer offsets topic.',
      isExplicit: context.broker.options.offsetsTopicReplicationFactor !== undefined,
    }],
    ['min.insync.replicas', {
      value: String(context.broker.minInSyncReplicas), configType: 3,
      documentation: 'The minimum number of in-sync replicas required for a successful all-replica write.',
      isExplicit: context.broker.options.minInSyncReplicas !== undefined,
    }],
    ['replica.lag.time.max.ms', {
      value: String(context.broker.replicaLagTimeMaxMs), configType: 5,
      documentation: 'The time in milliseconds before a lagging follower is removed from the ISR.',
      isExplicit: context.broker.options.replicaLagTimeMaxMs !== undefined,
    }],
    ['socket.request.max.bytes', {
      value: String(context.broker.maxRequestBytes), configType: 3,
      documentation: 'The maximum size of a request the broker accepts.',
      isExplicit: context.broker.options.maxRequestBytes !== undefined,
    }],
    ['message.max.bytes', {
      value: String(context.broker.maxBatchBytes), configType: 3,
      documentation: 'The maximum size of a record batch the broker accepts.',
      isExplicit: context.broker.options.maxBatchBytes !== undefined,
    }],
    ['producer.id.expiration.ms', {
      value: String(context.broker.producerIdExpirationMs), configType: 3,
      documentation: 'The time in milliseconds before an inactive producer ID expires.',
      isExplicit: context.broker.options.producerIdExpirationMs !== undefined,
    }],
    ['transaction.max.timeout.ms', {
      value: String(context.broker.maxTransactionTimeoutMs), configType: 3,
      documentation: 'The maximum transaction timeout accepted from a producer.',
      isExplicit: context.broker.options.maxTransactionTimeoutMs !== undefined,
    }],
    ['transaction.two.phase.commit.enable', {
      value: String(context.broker.transaction2PcEnabled), configType: 1,
      documentation: 'Whether transactions may participate in two-phase commit with an external coordinator.',
      isExplicit: context.broker.options.transaction2PcEnabled !== undefined,
    }],
    ['transaction.partition.verification.enable', {
      value: String(context.broker.transactionPartitionVerificationEnabled), configType: 1,
      documentation: 'Whether legacy transactional Produce requests verify partition enrollment.',
      isExplicit: context.broker.options.transactionPartitionVerificationEnabled !== undefined,
    }],
    ['telemetry.max.bytes', {
      value: String(context.broker.clientTelemetryMaxBytes), configType: 3,
      documentation: 'The maximum size in bytes of a client telemetry payload after compression.',
      isExplicit: context.broker.options.clientTelemetryMaxBytes !== undefined,
    }],
    ['log.segment.bytes', {
      value: String(context.broker.logSegmentBytes), configType: 3,
      documentation: 'The maximum size of a log segment file in bytes.',
      isExplicit: context.broker.options.logSegmentBytes !== undefined,
    }],
    ['log.roll.ms', {
      value: String(context.broker.logSegmentMs), configType: 5,
      documentation: 'The maximum time in milliseconds before a log segment is rolled.',
      isExplicit: context.broker.options.logSegmentMs !== undefined,
    }],
    ['log.retention.ms', {
      value: String(context.broker.logRetentionMs), configType: 5,
      documentation: 'The maximum time in milliseconds to retain log segments.',
      isExplicit: context.broker.options.logRetentionMs !== undefined,
    }],
    ['log.retention.bytes', {
      value: String(context.broker.logRetentionBytes), configType: 5,
      documentation: 'The maximum retained log size in bytes per partition.',
      isExplicit: context.broker.options.logRetentionBytes !== undefined,
    }],
    ['log.local.retention.ms', {
      value: String(context.broker.logLocalRetentionMs), configType: 5,
      documentation: 'The maximum time in milliseconds to retain log segments locally.',
      isExplicit: context.broker.options.logLocalRetentionMs !== undefined,
    }],
    ['log.local.retention.bytes', {
      value: String(context.broker.logLocalRetentionBytes), configType: 5,
      documentation: 'The maximum local log size in bytes per partition.',
      isExplicit: context.broker.options.logLocalRetentionBytes !== undefined,
    }],
    ['log.remote.copy.lag.ms', {
      value: String(context.broker.logRemoteCopyLagMs), configType: 5,
      documentation: 'The default time lag before sealed segments are eligible for remote storage. Zero uploads immediately; -1 follows local retention.',
      isExplicit: context.broker.options.logRemoteCopyLagMs !== undefined,
    }],
    ['log.remote.copy.lag.bytes', {
      value: String(context.broker.logRemoteCopyLagBytes), configType: 5,
      documentation: 'The default size lag before sealed segments are eligible for remote storage. Zero uploads immediately; -1 follows local retention.',
      isExplicit: context.broker.options.logRemoteCopyLagBytes !== undefined,
    }],
    ['log.retention.check.interval.ms', {
      value: String(context.broker.logRetentionCheckIntervalMs), configType: 5,
      documentation: 'The interval in milliseconds between log retention checks.',
      isExplicit: context.broker.options.logRetentionCheckIntervalMs !== undefined,
    }],
    ['log.append.sync.interval.ms', {
      value: String(context.broker.logAppendSyncIntervalMs), configType: 5,
      documentation: 'The maximum delay in milliseconds for grouping concurrent appends into a durable sync.',
      isExplicit: context.broker.options.logAppendSyncIntervalMs !== undefined,
    }],
    ['group.streams.assignors', {
      value: context.broker.groupStreamsAssignorNames.join(','), configType: 7,
      documentation: 'The ordered list of task assignors available to Streams groups. The first assignor is the default.',
      isExplicit: context.broker.options.groupStreamsAssignors !== undefined,
    }],
    ['group.share.delivery.count.limit', {
      value: String(context.broker.groupShareDeliveryCountLimit), configType: 3,
      documentation: 'The maximum number of delivery attempts for each record in a share group.',
      isExplicit: context.broker.options.groupShareDeliveryCountLimit !== undefined,
    }],
    ['group.share.record.lock.duration.ms', {
      value: String(context.broker.groupShareRecordLockDurationMs), configType: 3,
      documentation: 'The default record acquisition lock duration for share groups.',
      isExplicit: context.broker.options.groupShareRecordLockDurationMs !== undefined,
    }],
    ['group.share.partition.max.record.locks', {
      value: String(context.broker.groupSharePartitionMaxRecordLocks), configType: 3,
      documentation: 'The maximum record locks held per share partition.',
      isExplicit: context.broker.options.groupSharePartitionMaxRecordLocks !== undefined,
    }],
    ['group.share.max.share.sessions', {
      value: String(context.broker.groupShareMaxSessions), configType: 3,
      documentation: 'The maximum number of share sessions maintained by this broker.',
      isExplicit: context.broker.options.groupShareMaxSessions !== undefined,
    }],
    ['group.streams.num.standby.replicas', {
      value: String(context.broker.groupStreamsNumStandbyReplicas), configType: 3,
      documentation: 'The default number of standby task replicas for each Streams group.',
      isExplicit: context.broker.options.groupStreamsNumStandbyReplicas !== undefined,
    }],
    ['group.streams.max.standby.replicas', {
      value: String(context.broker.groupStreamsMaxStandbyReplicas), configType: 3,
      documentation: 'The maximum standby replica count allowed in a Streams group override.',
      isExplicit: context.broker.options.groupStreamsMaxStandbyReplicas !== undefined,
    }],
    ['group.streams.rack.aware.assignment.tags', {
      value: context.broker.groupStreamsRackAwareAssignmentTags.join(','), configType: 7,
      documentation: 'The default client tag keys used for rack-aware standby assignment.',
      isExplicit: context.broker.options.groupStreamsRackAwareAssignmentTags !== undefined,
    }],
  ]);
  const dynamicDefaults = context.logManager.getDynamicConfigs(kafkaConfigResourceTypes.broker, '');
  const dynamicOverrides = context.logManager.getDynamicConfigs(kafkaConfigResourceTypes.broker, String(brokerId));
  for (const [name, config] of dynamicBrokerConfigDescriptors) {
    const brokerValue = dynamicOverrides.get(name);
    const defaultValue = dynamicDefaults.get(name);
    let configSource = 5;
    if (defaultValue !== undefined) {
      configSource = 3;
    }
    if (brokerValue !== undefined) {
      configSource = 2;
    }
    brokerConfigs.set(name, {
      ...config,
      value: brokerValue ?? defaultValue ?? config.value,
      isExplicit: brokerValue !== undefined || defaultValue !== undefined,
      configSource,
    });
  }
  return brokerConfigs;
}

function createDefaultBrokerDescribeConfigValues(
  context: KafkaDescribeConfigsApiContext,
): Map<string, BrokerDescribeConfigValue> {
  const dynamicDefaults = context.logManager.getDynamicConfigs(kafkaConfigResourceTypes.broker, '');
  const configs = new Map<string, BrokerDescribeConfigValue>();
  for (const [name, descriptor] of dynamicBrokerConfigDescriptors) {
    const value = dynamicDefaults.get(name);
    if (value !== undefined) {
      configs.set(name, { ...descriptor, value, isExplicit: true, configSource: 3 });
    }
  }
  return configs;
}

export function alterIncrementalBrokerLoggerResource(
  context: KafkaAlterConfigsApiContext,
  request: ReturnType<typeof decodeIncrementalAlterConfigsRequest>,
  resource: ReturnType<typeof decodeIncrementalAlterConfigsRequest>['resources'][number],
  counts: ReadonlyMap<string, number>,
  principal: string,
  clientHost: string,
): KafkaAlterConfigResourceResult {
  const resourceKey = `${resource.resourceType}:${resource.resourceName}`;
  if ((counts.get(resourceKey) ?? 0) > 1) {
    return failedAlterConfigResource(resource, context.errors.invalidRequest,
      'Each resource must appear at most once.');
  }
  const seenNames = new Set<string>();
  for (const config of resource.configs) {
    if (seenNames.has(config.name)) {
      return failedAlterConfigResource(resource, context.errors.invalidRequest,
        `Config '${config.name}' appears more than once.`);
    }
    seenNames.add(config.name);
    if (config.operation !== 1 && config.value === null) {
      return failedAlterConfigResource(resource, context.errors.invalidRequest,
        `Config '${config.name}' requires a value.`);
    }
  }
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.cluster,
    context.clusterResourceName,
    kafkaAclOperations.alterConfigs,
  )) {
    return failedAlterConfigResource(resource, context.errors.clusterAuthorizationFailed,
      'The authenticated principal is not authorized to alter broker logger configuration.');
  }
  if (!/^\d+$/u.test(resource.resourceName)) {
    return failedAlterConfigResource(resource, context.errors.invalidRequest,
      `Broker ID '${resource.resourceName}' is invalid.`);
  }
  const brokerId = Number(resource.resourceName);
  if (!Number.isSafeInteger(brokerId) || brokerId > 0x7fff_ffff || brokerId !== context.brokerNodeId) {
    return failedAlterConfigResource(resource, context.errors.invalidRequest,
      `Broker logger resource '${resource.resourceName}' does not identify broker ${context.brokerNodeId}.`);
  }
  const changes: KafkaBrokerLoggerChange[] = resource.configs.map(({ name, operation, value }) => ({
    name,
    operation,
    value,
  }));
  for (const change of changes) {
    const validation = context.brokerLoggerManager.validateChange(change);
    if (validation) {
      const errorCode = validation.kind === 'invalidRequest'
        ? context.errors.invalidRequest
        : context.errors.invalidConfig;
      return failedAlterConfigResource(resource, errorCode, validation.message);
    }
  }
  if (!request.validateOnly) {
    context.brokerLoggerManager.apply(changes);
  }
  return failedAlterConfigResource(resource);
}

function failedAlterConfigResource(
  resource: { readonly resourceType: number; readonly resourceName: string },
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
