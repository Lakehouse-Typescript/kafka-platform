import type { decodeIncrementalAlterConfigsRequest } from '../protocol/configs.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import { defaultKafkaMaxDecompressedMessageBytes } from '../protocol/record-limits.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import { defaultReplicaHighWatermarkCheckpointIntervalMs } from '../storage/log-manager-internal.js';
import {
  defaultNumReplicaFetchers,
  defaultReplicaFetchBackoffMs,
  defaultReplicaFetchMaxBytes,
  defaultReplicaFetchMinBytes,
  defaultReplicaFetchResponseMaxBytes,
  defaultReplicaFetchWaitMaxMs,
  defaultReplicaSocketTimeoutMs,
} from './server-api-constants.js';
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
  ['compression.type', {
    value: 'producer', documentation: 'The default record batch compression type for topics.',
    configType: 7, readOnly: false,
  }],
  ['compression.gzip.level', {
    value: '-1', documentation: 'The default gzip compression level for topics.',
    configType: 3, readOnly: false,
  }],
  ['compression.lz4.level', {
    value: '9', documentation: 'The default LZ4 compression level for topics.',
    configType: 3, readOnly: false,
  }],
  ['compression.zstd.level', {
    value: '3', documentation: 'The default Zstandard compression level for topics.',
    configType: 3, readOnly: false,
  }],
  ['log.cleaner.delete.retention.ms', {
    value: '86400000', documentation: 'The default time in milliseconds to retain delete markers on compacted topics.',
    configType: 5, readOnly: false,
  }],
  ['log.cleaner.max.compaction.lag.ms', {
    value: '9223372036854775807', documentation: 'The default maximum time in milliseconds before a dirty compacted segment is eligible for compaction.',
    configType: 5, readOnly: false,
  }],
  ['log.cleaner.min.cleanable.ratio', {
    value: '0.5', documentation: 'The default minimum dirty ratio required before a compacted segment is eligible for compaction.',
    configType: 6, readOnly: false,
  }],
  ['log.cleaner.min.compaction.lag.ms', {
    value: '0', documentation: 'The default minimum age in milliseconds before a record becomes eligible for compaction.',
    configType: 5, readOnly: false,
  }],
  ['log.cleanup.policy', {
    value: 'delete', documentation: 'The default cleanup policy for topics without an explicit topic-level cleanup policy.',
    configType: 7, readOnly: false,
  }],
  ['log.flush.interval.messages', {
    value: '9223372036854775807',
    documentation: 'The default number of appended records per partition before a log flush.',
    configType: 5, readOnly: false,
  }],
  ['log.flush.interval.ms', {
    value: '9223372036854775807',
    documentation: 'The default time in milliseconds before a log flush.',
    configType: 5, readOnly: false,
  }],
  ['log.segment.delete.delay.ms', {
    value: '60000', documentation: 'The time in milliseconds to wait before removing deleted log files.',
    configType: 5, readOnly: false,
  }],
  ['log.index.interval.bytes', {
    value: '4096', documentation: 'The approximate number of log bytes between index entries.',
    configType: 3, readOnly: false,
  }],
  ['log.index.size.max.bytes', {
    value: '10485760', documentation: 'The maximum size in bytes of each segment index.',
    configType: 3, readOnly: false,
  }],
  ['log.local.retention.bytes', {
    value: '-2', documentation: 'The default maximum local log size before segments become eligible for deletion.',
    configType: 5, readOnly: false,
  }],
  ['log.local.retention.ms', {
    value: '-2', documentation: 'The default local segment retention time in milliseconds.',
    configType: 5, readOnly: false,
  }],
  ['log.message.timestamp.after.max.ms', {
    value: '3600000', documentation: 'The default maximum amount of time in milliseconds a CreateTime timestamp may be ahead of broker time.',
    configType: 5, readOnly: false,
  }],
  ['log.message.timestamp.before.max.ms', {
    value: '9223372036854775807', documentation: 'The default maximum amount of time in milliseconds a CreateTime timestamp may be behind broker time.',
    configType: 5, readOnly: false,
  }],
  ['log.message.timestamp.type', {
    value: 'CreateTime', documentation: 'The default timestamp type for topics without an explicit timestamp type.',
    configType: 7, readOnly: false,
  }],
  ['log.roll.jitter.ms', {
    value: '0', documentation: 'The maximum random time in milliseconds subtracted from the scheduled segment roll time.',
    configType: 5, readOnly: false,
  }],
  ['log.roll.ms', {
    value: '604800000', documentation: 'The maximum time in milliseconds before a new log segment is rolled.',
    configType: 5, readOnly: false,
  }],
  ['log.remote.copy.lag.bytes', {
    value: '-1', documentation: 'The default size lag before local segments are eligible for remote storage.',
    configType: 5, readOnly: false,
  }],
  ['log.remote.copy.lag.ms', {
    value: '0', documentation: 'The default time lag before local segments are eligible for remote storage.',
    configType: 5, readOnly: false,
  }],
  ['log.retention.bytes', {
    value: '-1', documentation: 'The default maximum log size in bytes per partition before deletion.',
    configType: 5, readOnly: false,
  }],
  ['log.retention.ms', {
    value: '604800000', documentation: 'The default log retention time in milliseconds.',
    configType: 5, readOnly: false,
  }],
  ['log.segment.bytes', {
    value: '1073741824', documentation: 'The maximum size in bytes of a log segment.',
    configType: 3, readOnly: false,
  }],
  ['message.max.bytes', {
    value: '1048588', documentation: 'The largest record batch size accepted by the broker. The cluster default can be overridden per broker.',
    configType: 3, readOnly: false,
  }],
  ['max.decompressed.message.bytes', {
    value: String(defaultKafkaMaxDecompressedMessageBytes), documentation: 'The maximum decompressed size in bytes of a record accepted by the broker and its topics.',
    configType: 3, readOnly: false,
  }],
  ['min.insync.replicas', {
    value: '1', documentation: 'The default minimum number of in-sync replicas required for an all-replica write. The cluster default can be overridden per broker.',
    configType: 3, readOnly: false,
  }],
  ['unclean.leader.election.enable', {
    value: 'false',
    documentation: 'Whether automatic leader election may promote an out-of-sync replica when no in-sync replica is available.',
    configType: 1, readOnly: false,
  }],
]);

const readOnlyBrokerConfigDescriptors: ReadonlyMap<string, {
  readonly value: string;
  readonly documentation: string;
  readonly configType: number;
}> = new Map([
  ['auto.leader.rebalance.enable', {
    value: 'true',
    documentation: 'Whether the controller periodically elects available preferred replicas as partition leaders.',
    configType: 1,
  }],
  ['leader.imbalance.check.interval.seconds', {
    value: '300',
    documentation: 'The interval in seconds between checks for partitions whose leaders are not their preferred replicas.',
    configType: 5,
  }],
  ['controlled.shutdown.enable', {
    value: 'true',
    documentation: 'Whether broker shutdown waits for the controller to move partition leadership.',
    configType: 1,
  }],
  ['num.replica.fetchers', {
    value: String(defaultNumReplicaFetchers),
    documentation: 'The number of independent follower fetch workers for each source broker.',
    configType: 3,
  }],
  ['replica.fetch.max.bytes', {
    value: String(defaultReplicaFetchMaxBytes),
    documentation: 'The per-partition bytes requested by each follower Fetch. The first batch may exceed this limit to allow replication progress.',
    configType: 3,
  }],
  ['replica.fetch.response.max.bytes', {
    value: String(defaultReplicaFetchResponseMaxBytes),
    documentation: 'The bytes requested for a full follower Fetch response. The first batch may exceed this limit to allow replication progress.',
    configType: 3,
  }],
  ['replica.fetch.min.bytes', {
    value: String(defaultReplicaFetchMinBytes),
    documentation: 'The minimum bytes requested for each follower Fetch response.',
    configType: 3,
  }],
  ['replica.fetch.wait.max.ms', {
    value: String(defaultReplicaFetchWaitMaxMs),
    documentation: 'The maximum time a leader waits for follower Fetch data. Keep this below replica.lag.time.max.ms.',
    configType: 3,
  }],
  ['replica.fetch.backoff.ms', {
    value: String(defaultReplicaFetchBackoffMs),
    documentation: 'The delay before retrying after a follower Fetch error.',
    configType: 3,
  }],
  ['replica.socket.timeout.ms', {
    value: String(defaultReplicaSocketTimeoutMs),
    documentation: 'The timeout for follower network requests. Keep this at least replica.fetch.wait.max.ms.',
    configType: 3,
  }],
  ['replica.high.watermark.checkpoint.interval.ms', {
    value: String(defaultReplicaHighWatermarkCheckpointIntervalMs),
    documentation: 'The interval in milliseconds between saving partition high watermarks to disk.',
    configType: 5,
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

function uncleanLeaderElectionBrokerConfig(context: KafkaDescribeConfigsApiContext): BrokerDescribeConfigValue {
  return {
    value: String(context.broker.options.uncleanLeaderElectionEnable ?? false),
    configType: 1,
    documentation: 'Whether automatic leader election may promote an out-of-sync replica when no in-sync replica is available.',
    isExplicit: context.broker.options.uncleanLeaderElectionEnable !== undefined,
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
    ...internalTopicConfigValues(context),
    ['min.insync.replicas', {
      value: String(context.broker.minInSyncReplicas), configType: 3,
      documentation: 'The minimum number of in-sync replicas required for a successful all-replica write.',
      isExplicit: context.broker.options.minInSyncReplicas !== undefined,
    }],
    ['unclean.leader.election.enable', uncleanLeaderElectionBrokerConfig(context)],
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
      value: String(context.broker.messageMaxBytes), configType: 3,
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
    ...brokerLogDefaultDescribeConfigs(context), ...brokerLeaderRebalanceDescribeConfigs(context),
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
    ['group.consumer.rack.aware.assignment.enable', {
      value: String(context.broker.options.groupConsumerRackAwareAssignmentEnabled ?? false),
      configType: 1,
      documentation: 'Whether rack-aware assignment is enabled for consumer groups.',
      isExplicit: context.broker.options.groupConsumerRackAwareAssignmentEnabled !== undefined,
      readOnly: true,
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
    const currentConfig = brokerConfigs.get(name);
    let configSource = currentConfig?.configSource ?? (currentConfig?.isExplicit ? 4 : 5);
    if (defaultValue !== undefined) {
      configSource = 3;
    }
    if (brokerValue !== undefined) {
      configSource = 2;
    }
    brokerConfigs.set(name, {
      ...config,
      value: brokerValue ?? defaultValue ?? currentConfig?.value ?? config.value,
      isExplicit: brokerValue !== undefined || defaultValue !== undefined || currentConfig?.isExplicit === true,
      configSource,
    });
  }
  return brokerConfigs;
}

function brokerLogDefaultDescribeConfigs(
  context: KafkaDescribeConfigsApiContext,
): readonly (readonly [string, BrokerDescribeConfigValue])[] {
  const options = context.broker.options;
  return [
    ['log.flush.scheduler.interval.ms', {
      value: String(context.broker.logFlushSchedulerIntervalMs), configType: 5,
      documentation: 'The interval in milliseconds between scheduled checks for log flushes.',
      isExplicit: options.logFlushSchedulerIntervalMs !== undefined,
      readOnly: true,
    }],
    ['log.flush.interval.messages', {
      value: String(context.broker.logFlushIntervalMessages), configType: 5,
      documentation: 'The default number of appended records per partition before a log flush.',
      isExplicit: options.logFlushIntervalMessages !== undefined,
    }],
    ['log.flush.interval.ms', {
      value: String(context.broker.logFlushIntervalMs), configType: 5,
      documentation: 'The default time in milliseconds before a log flush.',
      isExplicit: options.logFlushIntervalMs !== undefined,
    }],
    ['compression.type', {
      value: options.compressionType ?? 'producer', configType: 7,
      documentation: 'The default record batch compression type for topics without an explicit topic setting.',
      isExplicit: options.compressionType !== undefined,
    }],
    ['compression.gzip.level', {
      value: String(options.compressionGzipLevel ?? -1), configType: 3,
      documentation: 'The default gzip compression level for topics without an explicit topic setting.',
      isExplicit: options.compressionGzipLevel !== undefined,
    }],
    ['compression.lz4.level', {
      value: String(options.compressionLz4Level ?? 9), configType: 3,
      documentation: 'The default LZ4 compression level for topics without an explicit topic setting.',
      isExplicit: options.compressionLz4Level !== undefined,
    }],
    ['compression.zstd.level', {
      value: String(options.compressionZstdLevel ?? 3), configType: 3,
      documentation: 'The default Zstandard compression level for topics without an explicit topic setting.',
      isExplicit: options.compressionZstdLevel !== undefined,
    }],
    ['max.decompressed.message.bytes', {
      value: String(context.broker.maxDecompressedMessageBytes), configType: 3,
      documentation: 'The maximum decompressed size in bytes of a record accepted by the broker and its topics.',
      isExplicit: options.maxDecompressedMessageBytes !== undefined,
    }],
    ['log.index.interval.bytes', {
      value: String(options.logIndexIntervalBytes ?? 4096), configType: 3,
      documentation: 'The approximate number of log bytes between index entries.',
      isExplicit: options.logIndexIntervalBytes !== undefined,
    }],
    ['log.index.size.max.bytes', {
      value: String(options.logIndexSizeMaxBytes ?? 10 * 1024 * 1024), configType: 3,
      documentation: 'The maximum size in bytes of each segment index.',
      isExplicit: options.logIndexSizeMaxBytes !== undefined,
    }],
    ['log.roll.jitter.ms', {
      value: String(options.logSegmentJitterMs ?? 0n), configType: 5,
      documentation: 'The maximum random time in milliseconds subtracted from the scheduled segment roll time.',
      isExplicit: options.logSegmentJitterMs !== undefined,
    }],
    ['log.segment.delete.delay.ms', {
      value: String(options.logSegmentDeleteDelayMs ?? 60_000n), configType: 5,
      documentation: 'The time in milliseconds to wait before removing deleted log files.',
      isExplicit: options.logSegmentDeleteDelayMs !== undefined,
    }],
    ['log.message.timestamp.type', {
      value: options.logMessageTimestampType ?? 'CreateTime', configType: 7,
      documentation: 'The default timestamp type for topics without an explicit timestamp type.',
      isExplicit: options.logMessageTimestampType !== undefined,
    }],
    ['log.message.timestamp.before.max.ms', {
      value: String(options.logMessageTimestampBeforeMaxMs ?? 0x7fff_ffff_ffff_ffffn), configType: 5,
      documentation: 'The maximum time in milliseconds a CreateTime timestamp may precede broker time.',
      isExplicit: options.logMessageTimestampBeforeMaxMs !== undefined,
    }],
    ['log.message.timestamp.after.max.ms', {
      value: String(options.logMessageTimestampAfterMaxMs ?? 3_600_000n), configType: 5,
      documentation: 'The maximum time in milliseconds a CreateTime timestamp may follow broker time.',
      isExplicit: options.logMessageTimestampAfterMaxMs !== undefined,
    }],
  ];
}

function brokerLeaderRebalanceDescribeConfigs(
  context: KafkaDescribeConfigsApiContext,
): readonly (readonly [string, BrokerDescribeConfigValue])[] {
  const options = context.broker.options;
  return [
    ['auto.leader.rebalance.enable', {
      value: String(options.autoLeaderRebalanceEnable ?? true), configType: 1,
      documentation: 'Whether the controller periodically elects available preferred replicas as partition leaders.',
      isExplicit: options.autoLeaderRebalanceEnable !== undefined, readOnly: true,
    }],
    ['leader.imbalance.check.interval.seconds', {
      value: String(options.leaderImbalanceCheckIntervalSeconds ?? 300), configType: 5,
      documentation: 'The interval in seconds between checks for partitions whose leaders are not their preferred replicas.',
      isExplicit: options.leaderImbalanceCheckIntervalSeconds !== undefined, readOnly: true,
    }],
    ['controlled.shutdown.enable', {
      value: String(options.controlledShutdownEnable ?? true), configType: 1,
      documentation: 'Whether broker shutdown waits for the controller to transfer partition leadership.',
      isExplicit: options.controlledShutdownEnable !== undefined, readOnly: true,
    }],
    ['num.replica.fetchers', {
      value: String(options.numReplicaFetchers ?? defaultNumReplicaFetchers), configType: 3,
      documentation: 'The number of independent follower fetch workers for each source broker.',
      isExplicit: options.numReplicaFetchers !== undefined, readOnly: true,
    }],
    ['replica.fetch.max.bytes', {
      value: String(options.replicaFetchMaxBytes ?? defaultReplicaFetchMaxBytes), configType: 3,
      documentation: 'The per-partition bytes requested by each follower Fetch. The first batch may exceed this limit to allow replication progress.',
      isExplicit: options.replicaFetchMaxBytes !== undefined, readOnly: true,
    }],
    ['replica.fetch.response.max.bytes', {
      value: String(options.replicaFetchResponseMaxBytes ?? defaultReplicaFetchResponseMaxBytes), configType: 3,
      documentation: 'The bytes requested for a full follower Fetch response. The first batch may exceed this limit to allow replication progress.',
      isExplicit: options.replicaFetchResponseMaxBytes !== undefined, readOnly: true,
    }],
    ['replica.fetch.min.bytes', {
      value: String(options.replicaFetchMinBytes ?? defaultReplicaFetchMinBytes), configType: 3,
      documentation: 'The minimum bytes requested for each follower Fetch response.',
      isExplicit: options.replicaFetchMinBytes !== undefined, readOnly: true,
    }],
    ['replica.fetch.wait.max.ms', {
      value: String(options.replicaFetchWaitMaxMs ?? defaultReplicaFetchWaitMaxMs), configType: 3,
      documentation: 'The maximum time a leader waits for follower Fetch data. Keep this below replica.lag.time.max.ms.',
      isExplicit: options.replicaFetchWaitMaxMs !== undefined, readOnly: true,
    }],
    ['replica.fetch.backoff.ms', {
      value: String(options.replicaFetchBackoffMs ?? defaultReplicaFetchBackoffMs), configType: 3,
      documentation: 'The delay before retrying after a follower Fetch error.',
      isExplicit: options.replicaFetchBackoffMs !== undefined, readOnly: true,
    }],
    ['replica.socket.timeout.ms', {
      value: String(options.replicaSocketTimeoutMs ?? defaultReplicaSocketTimeoutMs), configType: 3,
      documentation: 'The timeout for follower network requests. Keep this at least replica.fetch.wait.max.ms.',
      isExplicit: options.replicaSocketTimeoutMs !== undefined, readOnly: true,
    }],
    ['replica.high.watermark.checkpoint.interval.ms', {
      value: String(options.replicaHighWatermarkCheckpointIntervalMs ??
        defaultReplicaHighWatermarkCheckpointIntervalMs), configType: 5,
      documentation: 'The interval in milliseconds between saving partition high watermarks to disk.',
      isExplicit: options.replicaHighWatermarkCheckpointIntervalMs !== undefined, readOnly: true,
    }],
  ];
}

function createDefaultBrokerDescribeConfigValues(
  context: KafkaDescribeConfigsApiContext,
): Map<string, BrokerDescribeConfigValue> {
  const dynamicDefaults = context.logManager.getDynamicConfigs(kafkaConfigResourceTypes.broker, '');
  const configs = new Map<string, BrokerDescribeConfigValue>();
  for (const [name, descriptor] of dynamicBrokerConfigDescriptors) {
    const value = dynamicDefaults.get(name);
    if (value !== undefined || name === 'unclean.leader.election.enable') {
      const isStaticUncleanElection = name === 'unclean.leader.election.enable' &&
        context.broker.options.uncleanLeaderElectionEnable !== undefined;
      const configuredValue = isStaticUncleanElection
        ? String(context.broker.options.uncleanLeaderElectionEnable)
        : descriptor.value;
      let configSource = 5;
      if (value !== undefined) {
        configSource = 3;
      } else if (isStaticUncleanElection) {
        configSource = 4;
      }
      configs.set(name, {
        ...descriptor,
        value: value ?? configuredValue,
        isExplicit: value !== undefined || isStaticUncleanElection,
        configSource,
      });
    }
  }
  const staticValues = new Map([
    ['auto.leader.rebalance.enable', {
      value: String(context.broker.options.autoLeaderRebalanceEnable ?? true),
      isExplicit: context.broker.options.autoLeaderRebalanceEnable !== undefined,
    }],
    ['leader.imbalance.check.interval.seconds', {
      value: String(context.broker.options.leaderImbalanceCheckIntervalSeconds ?? 300),
      isExplicit: context.broker.options.leaderImbalanceCheckIntervalSeconds !== undefined,
    }],
    ['controlled.shutdown.enable', {
      value: String(context.broker.options.controlledShutdownEnable ?? true),
      isExplicit: context.broker.options.controlledShutdownEnable !== undefined,
    }],
    ['num.replica.fetchers', {
      value: String(context.broker.options.numReplicaFetchers ?? defaultNumReplicaFetchers),
      isExplicit: context.broker.options.numReplicaFetchers !== undefined,
    }],
    ['replica.fetch.max.bytes', {
      value: String(context.broker.options.replicaFetchMaxBytes ?? defaultReplicaFetchMaxBytes),
      isExplicit: context.broker.options.replicaFetchMaxBytes !== undefined,
    }],
    ['replica.fetch.response.max.bytes', {
      value: String(context.broker.options.replicaFetchResponseMaxBytes ?? defaultReplicaFetchResponseMaxBytes),
      isExplicit: context.broker.options.replicaFetchResponseMaxBytes !== undefined,
    }],
    ['replica.fetch.min.bytes', {
      value: String(context.broker.options.replicaFetchMinBytes ?? defaultReplicaFetchMinBytes),
      isExplicit: context.broker.options.replicaFetchMinBytes !== undefined,
    }],
    ['replica.fetch.wait.max.ms', {
      value: String(context.broker.options.replicaFetchWaitMaxMs ?? defaultReplicaFetchWaitMaxMs),
      isExplicit: context.broker.options.replicaFetchWaitMaxMs !== undefined,
    }],
    ['replica.fetch.backoff.ms', {
      value: String(context.broker.options.replicaFetchBackoffMs ?? defaultReplicaFetchBackoffMs),
      isExplicit: context.broker.options.replicaFetchBackoffMs !== undefined,
    }],
    ['replica.socket.timeout.ms', {
      value: String(context.broker.options.replicaSocketTimeoutMs ?? defaultReplicaSocketTimeoutMs),
      isExplicit: context.broker.options.replicaSocketTimeoutMs !== undefined,
    }],
    ['replica.high.watermark.checkpoint.interval.ms', {
      value: String(context.broker.options.replicaHighWatermarkCheckpointIntervalMs ??
        defaultReplicaHighWatermarkCheckpointIntervalMs),
      isExplicit: context.broker.options.replicaHighWatermarkCheckpointIntervalMs !== undefined,
    }],
  ]);
  for (const [name, descriptor] of readOnlyBrokerConfigDescriptors) {
    const configured = staticValues.get(name);
    if (!configured) {
      continue;
    }
    configs.set(name, {
      ...descriptor,
      value: configured.value,
      readOnly: true,
      isExplicit: configured.isExplicit,
      configSource: configured.isExplicit ? 4 : 5,
    });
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

function internalTopicConfigValues(context: KafkaDescribeConfigsApiContext): [string, BrokerDescribeConfigValue][] {
  return [
    ['offsets.topic.num.partitions', {
      value: String(context.broker.offsetsTopicPartitions), configType: 3, readOnly: true,
      documentation: 'The number of partitions used when creating the consumer offsets topic.',
      isExplicit: context.broker.options.offsetsTopicPartitions !== undefined,
    }],
    ['transaction.state.log.num.partitions', {
      value: String(context.broker.transactionStateTopicPartitions), configType: 3, readOnly: true,
      documentation: 'The number of partitions used when creating the transaction state topic.',
      isExplicit: context.broker.options.transactionStateTopicPartitions !== undefined,
    }],
    ['offsets.topic.replication.factor', {
      value: String(context.broker.offsetsTopicReplicationFactor), configType: 4,
      documentation: 'The replication factor used when creating the consumer offsets topic.',
      isExplicit: context.broker.options.offsetsTopicReplicationFactor !== undefined,
    }],
  ];
}
