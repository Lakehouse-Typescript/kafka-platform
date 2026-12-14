import { isKafkaCompressionType, type KafkaCompressionType } from '../protocol/compression.js';
import type { KafkaBrokerServerOptions } from '../broker/server.js';
import {
  defaultNumReplicaFetchers,
  defaultReplicaFetchBackoffMs,
  defaultReplicaFetchMaxBytes,
  defaultReplicaFetchMinBytes,
  defaultReplicaFetchResponseMaxBytes,
  defaultReplicaFetchWaitMaxMs,
  defaultReplicaSocketTimeoutMs,
} from '../broker/server-api-constants.js';
import { booleanProperty } from './controller-quorum-options.js';
import { defaultReplicaHighWatermarkCheckpointIntervalMs } from '../storage/log-manager-internal.js';

export function integerOption(name: string, value: string): number {
  if (!/^-?\d+$/.test(value)) {
    throw new Error(`--${name} must be an integer`);
  }
  const parsedValue = Number(value);
  if (!Number.isSafeInteger(parsedValue)) {
    throw new Error(`--${name} must be an integer`);
  }
  return parsedValue;
}

export function brokerOption(value: string): {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
  readonly rack?: string;
} {
  const parts = value.split(',');
  if ((parts.length !== 3 && parts.length !== 4) || !parts[1]) {
    throw new Error('--broker must use nodeId,host,port[,rack]');
  }
  return {
    nodeId: integerOption('broker node ID', parts[0] ?? ''),
    host: parts[1],
    port: integerOption('broker port', parts[2] ?? ''),
    ...(parts[3] === undefined ? {} : { rack: parts[3] }),
  };
}

export function bigintOption(name: string, value: string, minimum = -1n): bigint {
  if (!/^-?\d+$/.test(value)) {
    throw new Error(`--${name} must be an integer`);
  }
  const parsedValue = BigInt(value);
  if (parsedValue < minimum || parsedValue > 0x7fff_ffff_ffff_ffffn) {
    throw new Error(`--${name} is outside the supported INT64 range`);
  }
  return parsedValue;
}

export const kafkaLogFlushDirectProperties: [
  'log-flush-scheduler-interval-ms' | 'log-flush-interval-messages' | 'log-flush-interval-ms' |
    'unclean-leader-election-enable',
  string,
  ('boolean')?,
][] = [
  ['log-flush-scheduler-interval-ms', 'log.flush.scheduler.interval.ms'],
  ['log-flush-interval-messages', 'log.flush.interval.messages'],
  ['log-flush-interval-ms', 'log.flush.interval.ms'],
  ['unclean-leader-election-enable', 'unclean.leader.election.enable', 'boolean'],
];

export function kafkaUncleanLeaderElectionOptionDefinitions() {
  const value = booleanProperty(
    process.env.KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE,
    'KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE',
  );
  return {
    'unclean-leader-election-enable': {
      type: 'boolean' as const,
      ...(value === undefined ? {} : { default: value }),
    },
  };
}

export const kafkaLeaderRebalanceDirectProperties: [
  'auto-leader-rebalance-enable' | 'leader-imbalance-check-interval-seconds',
  string,
  ('boolean')?,
][] = [
  ['auto-leader-rebalance-enable', 'auto.leader.rebalance.enable', 'boolean'],
  ['leader-imbalance-check-interval-seconds', 'leader.imbalance.check.interval.seconds'],
];

export function kafkaLeaderRebalanceOptionDefinitions() {
  return {
    'auto-leader-rebalance-enable': {
      type: 'boolean' as const,
      default: booleanProperty(
        process.env.KAFKA_AUTO_LEADER_REBALANCE_ENABLE,
        'KAFKA_AUTO_LEADER_REBALANCE_ENABLE',
      ) ?? true,
    },
    'leader-imbalance-check-interval-seconds': {
      type: 'string' as const,
      default: process.env.KAFKA_LEADER_IMBALANCE_CHECK_INTERVAL_SECONDS ?? '300',
    },
  };
}

export function kafkaLeaderElectionOptionDefinitions() {
  return {
    ...kafkaLeaderRebalanceOptionDefinitions(),
    ...kafkaUncleanLeaderElectionOptionDefinitions(),
  };
}

export function kafkaLeaderRebalanceServerOptions(values: {
  readonly 'auto-leader-rebalance-enable': boolean;
  readonly 'leader-imbalance-check-interval-seconds': string;
}, integerOption: (name: string, value: string) => number): Pick<
  KafkaBrokerServerOptions,
  'autoLeaderRebalanceEnable' | 'leaderImbalanceCheckIntervalSeconds'
> {
  return {
    autoLeaderRebalanceEnable: values['auto-leader-rebalance-enable'],
    leaderImbalanceCheckIntervalSeconds: integerOption(
      'leader-imbalance-check-interval-seconds', values['leader-imbalance-check-interval-seconds'],
    ),
  };
}

export const kafkaControlledShutdownDirectProperties: [
  'controlled-shutdown-enable', string, 'boolean'
][] = [
  ['controlled-shutdown-enable', 'controlled.shutdown.enable', 'boolean'],
];

export function kafkaControlledShutdownOptionDefinitions() {
  return {
    'controlled-shutdown-enable': {
      type: 'boolean' as const,
      default: booleanProperty(
        process.env.KAFKA_CONTROLLED_SHUTDOWN_ENABLE,
        'KAFKA_CONTROLLED_SHUTDOWN_ENABLE',
      ) ?? true,
    },
  };
}

export function kafkaControlledShutdownServerOptions(values: {
  readonly 'controlled-shutdown-enable': boolean;
}): Pick<KafkaBrokerServerOptions, 'controlledShutdownEnable'> {
  return { controlledShutdownEnable: values['controlled-shutdown-enable'] };
}

type KafkaReplicaFetchOptionName =
  'num-replica-fetchers' | 'replica-fetch-max-bytes' | 'replica-fetch-response-max-bytes' |
  'replica-fetch-min-bytes' | 'replica-fetch-wait-max-ms' | 'replica-fetch-backoff-ms' |
  'replica-socket-timeout-ms';

export const kafkaReplicaFetchDirectProperties: [KafkaReplicaFetchOptionName, string][] = [
  ['num-replica-fetchers', 'num.replica.fetchers'],
  ['replica-fetch-max-bytes', 'replica.fetch.max.bytes'],
  ['replica-fetch-response-max-bytes', 'replica.fetch.response.max.bytes'],
  ['replica-fetch-min-bytes', 'replica.fetch.min.bytes'],
  ['replica-fetch-wait-max-ms', 'replica.fetch.wait.max.ms'],
  ['replica-fetch-backoff-ms', 'replica.fetch.backoff.ms'],
  ['replica-socket-timeout-ms', 'replica.socket.timeout.ms'],
];

export function kafkaReplicaFetchOptionDefinitions() {
  return {
    'num-replica-fetchers': {
      type: 'string' as const,
      default: process.env.KAFKA_NUM_REPLICA_FETCHERS ?? String(defaultNumReplicaFetchers),
    },
    'replica-fetch-max-bytes': {
      type: 'string' as const,
      default: process.env.KAFKA_REPLICA_FETCH_MAX_BYTES ?? String(defaultReplicaFetchMaxBytes),
    },
    'replica-fetch-response-max-bytes': {
      type: 'string' as const,
      default: process.env.KAFKA_REPLICA_FETCH_RESPONSE_MAX_BYTES ?? String(defaultReplicaFetchResponseMaxBytes),
    },
    'replica-fetch-min-bytes': {
      type: 'string' as const,
      default: process.env.KAFKA_REPLICA_FETCH_MIN_BYTES ?? String(defaultReplicaFetchMinBytes),
    },
    'replica-fetch-wait-max-ms': {
      type: 'string' as const,
      default: process.env.KAFKA_REPLICA_FETCH_WAIT_MAX_MS ?? String(defaultReplicaFetchWaitMaxMs),
    },
    'replica-fetch-backoff-ms': {
      type: 'string' as const,
      default: process.env.KAFKA_REPLICA_FETCH_BACKOFF_MS ?? String(defaultReplicaFetchBackoffMs),
    },
    'replica-socket-timeout-ms': {
      type: 'string' as const,
      default: process.env.KAFKA_REPLICA_SOCKET_TIMEOUT_MS ?? String(defaultReplicaSocketTimeoutMs),
    },
  };
}

export function kafkaReplicaFetchServerOptions(
  values: Record<KafkaReplicaFetchOptionName, string>,
  parseInteger: (name: string, value: string) => number,
): Pick<KafkaBrokerServerOptions,
  'numReplicaFetchers' | 'replicaFetchMaxBytes' | 'replicaFetchResponseMaxBytes' |
  'replicaFetchMinBytes' | 'replicaFetchWaitMaxMs' | 'replicaFetchBackoffMs' | 'replicaSocketTimeoutMs'> {
  return {
    numReplicaFetchers: parseInteger('num-replica-fetchers', values['num-replica-fetchers']),
    replicaFetchMaxBytes: parseInteger('replica-fetch-max-bytes', values['replica-fetch-max-bytes']),
    replicaFetchResponseMaxBytes: parseInteger(
      'replica-fetch-response-max-bytes', values['replica-fetch-response-max-bytes'],
    ),
    replicaFetchMinBytes: parseInteger('replica-fetch-min-bytes', values['replica-fetch-min-bytes']),
    replicaFetchWaitMaxMs: parseInteger('replica-fetch-wait-max-ms', values['replica-fetch-wait-max-ms']),
    replicaFetchBackoffMs: parseInteger('replica-fetch-backoff-ms', values['replica-fetch-backoff-ms']),
    replicaSocketTimeoutMs: parseInteger('replica-socket-timeout-ms', values['replica-socket-timeout-ms']),
  };
}

type KafkaReplicaHighWatermarkCheckpointOptionName = 'replica-high-watermark-checkpoint-interval-ms';

export const kafkaReplicaHighWatermarkCheckpointDirectProperties: [
  KafkaReplicaHighWatermarkCheckpointOptionName,
  string,
][] = [
  ['replica-high-watermark-checkpoint-interval-ms', 'replica.high.watermark.checkpoint.interval.ms'],
];

export function kafkaReplicaHighWatermarkCheckpointOptionDefinitions() {
  return {
    'replica-high-watermark-checkpoint-interval-ms': {
      type: 'string' as const,
      default: process.env.KAFKA_REPLICA_HIGH_WATERMARK_CHECKPOINT_INTERVAL_MS ??
        String(defaultReplicaHighWatermarkCheckpointIntervalMs),
    },
  };
}

export function kafkaReplicaHighWatermarkCheckpointServerOptions(
  values: Record<KafkaReplicaHighWatermarkCheckpointOptionName, string>,
  parseInteger: (name: string, value: string) => number,
): Pick<KafkaBrokerServerOptions, 'replicaHighWatermarkCheckpointIntervalMs'> {
  return {
    replicaHighWatermarkCheckpointIntervalMs: parseInteger(
      'replica-high-watermark-checkpoint-interval-ms',
      values['replica-high-watermark-checkpoint-interval-ms'],
    ),
  };
}

export function kafkaLogFlushOptionDefinitions() {
  return {
    'log-flush-scheduler-interval-ms': {
      type: 'string' as const,
      default: process.env.KAFKA_LOG_FLUSH_SCHEDULER_INTERVAL_MS ?? '9223372036854775807',
    },
    'log-flush-interval-messages': {
      type: 'string' as const,
      ...(process.env.KAFKA_LOG_FLUSH_INTERVAL_MESSAGES === undefined ? {} : {
        default: process.env.KAFKA_LOG_FLUSH_INTERVAL_MESSAGES,
      }),
    },
    'log-flush-interval-ms': {
      type: 'string' as const,
      ...(process.env.KAFKA_LOG_FLUSH_INTERVAL_MS === undefined ? {} : {
        default: process.env.KAFKA_LOG_FLUSH_INTERVAL_MS,
      }),
    },
  };
}

export function kafkaLogFlushServerOptions(values: {
  readonly 'log-flush-scheduler-interval-ms': string;
  readonly 'log-flush-interval-messages'?: string;
  readonly 'log-flush-interval-ms'?: string;
}) {
  return {
    logFlushSchedulerIntervalMs: bigintOption(
      'log-flush-scheduler-interval-ms', values['log-flush-scheduler-interval-ms'], 0n,
    ),
    ...(values['log-flush-interval-messages'] === undefined ? {} : {
      logFlushIntervalMessages: bigintOption(
        'log-flush-interval-messages', values['log-flush-interval-messages'], 1n,
      ),
    }),
    ...(values['log-flush-interval-ms'] === undefined ? {} : {
      logFlushIntervalMs: bigintOption('log-flush-interval-ms', values['log-flush-interval-ms'], 0n),
    }),
  };
}

export function logMessageTimestampTypeOption(value: string): 'CreateTime' | 'LogAppendTime' {
  if (value !== 'CreateTime' && value !== 'LogAppendTime') {
    throw new Error('--log-message-timestamp-type must be CreateTime or LogAppendTime');
  }
  return value;
}

export function compressionTypeOption(value: string): KafkaCompressionType {
  if (!isKafkaCompressionType(value)) {
    throw new Error('compression.type must be producer, uncompressed, gzip, snappy, lz4, or zstd');
  }
  return value;
}

export const compressionLevelOptionDefinitions = {
  'compression-gzip-level': { type: 'string', ...(process.env.KAFKA_COMPRESSION_GZIP_LEVEL === undefined ? {} : { default: process.env.KAFKA_COMPRESSION_GZIP_LEVEL }) },
  'compression-lz4-level': { type: 'string', ...(process.env.KAFKA_COMPRESSION_LZ4_LEVEL === undefined ? {} : { default: process.env.KAFKA_COMPRESSION_LZ4_LEVEL }) },
  'compression-zstd-level': { type: 'string', ...(process.env.KAFKA_COMPRESSION_ZSTD_LEVEL === undefined ? {} : { default: process.env.KAFKA_COMPRESSION_ZSTD_LEVEL }) },
} as const;

export const compressionConfigDirectProperties: Array<[
  'compression-type' | 'compression-gzip-level' | 'compression-lz4-level' | 'compression-zstd-level',
  string,
]> = [
  ['compression-type', 'compression.type'],
  ['compression-gzip-level', 'compression.gzip.level'],
  ['compression-lz4-level', 'compression.lz4.level'],
  ['compression-zstd-level', 'compression.zstd.level'],
];

export function brokerCompressionOptions(values: {
  readonly 'compression-type'?: string;
  readonly 'compression-gzip-level'?: string;
  readonly 'compression-lz4-level'?: string;
  readonly 'compression-zstd-level'?: string;
}): Pick<KafkaBrokerServerOptions,
  'compressionType' | 'compressionGzipLevel' | 'compressionLz4Level' | 'compressionZstdLevel'> {
  return {
    ...(values['compression-type'] === undefined ? {} : {
      compressionType: compressionTypeOption(values['compression-type']),
    }),
    ...(values['compression-gzip-level'] === undefined ? {} : {
      compressionGzipLevel: integerOption('compression-gzip-level', values['compression-gzip-level']),
    }),
    ...(values['compression-lz4-level'] === undefined ? {} : {
      compressionLz4Level: integerOption('compression-lz4-level', values['compression-lz4-level']),
    }),
    ...(values['compression-zstd-level'] === undefined ? {} : {
      compressionZstdLevel: integerOption('compression-zstd-level', values['compression-zstd-level']),
    }),
  };
}

export function brokerMaxDecompressedMessageBytesOption(
  value: string | undefined,
): Pick<KafkaBrokerServerOptions, 'maxDecompressedMessageBytes'> {
  return value === undefined ? {} : {
    maxDecompressedMessageBytes: integerOption('max-decompressed-message-bytes', value),
  };
}
