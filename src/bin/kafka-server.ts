#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { parseArgs } from 'node:util';
import {
  KafkaBrokerServer,
  type KafkaBrokerServerOptions,
  type KafkaBrokerTlsOptions,
} from '../broker/server.js';
import {
  configuredKafkaListenerBindHost,
  resolveKafkaBrokerListenerOptions,
} from './kafka-listeners.js';
import { KafkaStreamsStickyTaskAssignor } from '../broker/streams-group-assignor.js';
import type {
  KafkaOAuthBearerAuthenticator,
  KafkaPlainSaslAuthenticator,
} from '../broker/scram-authenticator.js';
import {
  loadSaslModuleExport,
  parseInterBrokerSasl,
  parseSaslMechanisms,
  type KafkaOAuthBearerTokenProvider,
} from './sasl-options.js';
import { kafkaStorageDirectoriesFromProperties, loadKafkaPropertiesFile } from '../storage/storage-tool.js';
import { parseKafkaStaticControllerVoters } from '../storage/static-controller-voters.js';
import { parseKafkaControllerBootstrapServers } from '../storage/controller-bootstrap-servers.js';
import {
  kafkaConsumerGroupMigrationPolicies,
  type KafkaConsumerGroupMigrationPolicy,
} from '../broker/consumer-group-migration.js';

const parsed = parseArgs({
  tokens: true,
  allowPositionals: true,
  options: {
    config: { type: 'string', short: 'c' },
    'log-dir': { type: 'string', multiple: true },
    host: { type: 'string', default: process.env.KAFKA_HOST ?? '127.0.0.1' },
    'advertised-host': { type: 'string', default: process.env.KAFKA_ADVERTISED_HOST },
    'advertised-port': { type: 'string', default: process.env.KAFKA_ADVERTISED_PORT },
    port: { type: 'string', default: process.env.KAFKA_PORT ?? '9092' },
    'controller-bind-host': {
      type: 'string',
      default: process.env.KAFKA_CONTROLLER_BIND_HOST,
    },
    'tls-cert-file': { type: 'string', default: process.env.KAFKA_TLS_CERT_FILE },
    'tls-key-file': { type: 'string', default: process.env.KAFKA_TLS_KEY_FILE },
    'tls-ca-file': { type: 'string', default: process.env.KAFKA_TLS_CA_FILE },
    'controller-tls-cert-file': {
      type: 'string',
      default: process.env.KAFKA_CONTROLLER_TLS_CERT_FILE,
    },
    'controller-tls-key-file': {
      type: 'string',
      default: process.env.KAFKA_CONTROLLER_TLS_KEY_FILE,
    },
    'controller-tls-ca-file': {
      type: 'string',
      default: process.env.KAFKA_CONTROLLER_TLS_CA_FILE,
    },
    'controller-sasl-mechanism': {
      type: 'string', default: process.env.KAFKA_CONTROLLER_SASL_MECHANISM,
    },
    'controller-sasl-username': {
      type: 'string', default: process.env.KAFKA_CONTROLLER_SASL_USERNAME,
    },
    'controller-sasl-password': {
      type: 'string', default: process.env.KAFKA_CONTROLLER_SASL_PASSWORD,
    },
    'controller-oauth-token-provider-module': {
      type: 'string', default: process.env.KAFKA_CONTROLLER_OAUTH_TOKEN_PROVIDER_MODULE,
    },
    'sasl-mechanisms': { type: 'string', default: process.env.KAFKA_SASL_MECHANISMS },
    'plain-sasl-authenticator-module': {
      type: 'string', default: process.env.KAFKA_PLAIN_SASL_AUTHENTICATOR_MODULE,
    },
    'oauth-bearer-authenticator-module': {
      type: 'string', default: process.env.KAFKA_OAUTH_BEARER_AUTHENTICATOR_MODULE,
    },
    'sasl-kerberos-service-name': {
      type: 'string', default: process.env.KAFKA_SASL_KERBEROS_SERVICE_NAME,
    },
    'sasl-kerberos-service-host': {
      type: 'string', default: process.env.KAFKA_SASL_KERBEROS_SERVICE_HOST,
    },
    'sasl-kerberos-keytab-path': {
      type: 'string', default: process.env.KAFKA_SASL_KERBEROS_KEYTAB_PATH,
    },
    'delegation-token-secret-key': {
      type: 'string',
      default: process.env.KAFKA_DELEGATION_TOKEN_SECRET_KEY,
    },
    'delegation-token-max-lifetime-ms': {
      type: 'string',
      default: process.env.KAFKA_DELEGATION_TOKEN_MAX_LIFETIME_MS,
    },
    'delegation-token-expiry-time-ms': {
      type: 'string',
      default: process.env.KAFKA_DELEGATION_TOKEN_EXPIRY_TIME_MS,
    },
    'delegation-token-expiry-check-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_DELEGATION_TOKEN_EXPIRY_CHECK_INTERVAL_MS,
    },
    'inter-broker-sasl-mechanism': {
      type: 'string',
      default: process.env.KAFKA_INTER_BROKER_SASL_MECHANISM,
    },
    'inter-broker-sasl-username': {
      type: 'string',
      default: process.env.KAFKA_INTER_BROKER_SASL_USERNAME,
    },
    'inter-broker-sasl-password': {
      type: 'string',
      default: process.env.KAFKA_INTER_BROKER_SASL_PASSWORD,
    },
    'inter-broker-oauth-token-provider-module': {
      type: 'string', default: process.env.KAFKA_INTER_BROKER_OAUTH_TOKEN_PROVIDER_MODULE,
    },
    'inter-broker-principal': {
      type: 'string', default: process.env.KAFKA_INTER_BROKER_PRINCIPAL,
    },
    'acl-authorizer': {
      type: 'boolean',
      default: process.env.KAFKA_ACL_AUTHORIZER === 'true',
    },
    'allow-everyone-if-no-acl-found': {
      type: 'boolean',
      default: process.env.KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND === 'true',
    },
    'super-users': {
      type: 'string',
      default: process.env.KAFKA_SUPER_USERS,
    },
    'node-id': { type: 'string', default: process.env.KAFKA_NODE_ID },
    'controller-quorum-voters': {
      type: 'string',
      default: process.env.KAFKA_CONTROLLER_QUORUM_VOTERS,
    },
    'default-partitions': {
      type: 'string',
      default: process.env.KAFKA_DEFAULT_PARTITIONS ?? '1',
    },
    'default-replication-factor': {
      type: 'string',
      default: process.env.KAFKA_DEFAULT_REPLICATION_FACTOR ?? '1',
    },
    'offsets-topic-replication-factor': {
      type: 'string',
      ...(process.env.KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR === undefined ? {} : {
        default: process.env.KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR,
      }),
    },
    'replica-lag-time-max-ms': {
      type: 'string',
      default: process.env.KAFKA_REPLICA_LAG_TIME_MAX_MS ?? '30000',
    },
    'min-in-sync-replicas': {
      type: 'string',
      default: process.env.KAFKA_MIN_IN_SYNC_REPLICAS,
    },
    broker: { type: 'string', multiple: true },
    'auto-create-topics': {
      type: 'boolean',
      default: process.env.KAFKA_AUTO_CREATE_TOPICS !== 'false',
    },
    'transaction-partition-verification-enabled': {
      type: 'boolean',
      ...(process.env.KAFKA_TRANSACTION_PARTITION_VERIFICATION_ENABLED === undefined ? {} : {
        default: process.env.KAFKA_TRANSACTION_PARTITION_VERIFICATION_ENABLED === 'true',
      }),
    },
    'transaction-two-phase-commit-enabled': {
      type: 'boolean',
      ...(process.env.KAFKA_TRANSACTION_TWO_PHASE_COMMIT_ENABLED === undefined ? {} : {
        default: booleanProperty(
          process.env.KAFKA_TRANSACTION_TWO_PHASE_COMMIT_ENABLED,
          'KAFKA_TRANSACTION_TWO_PHASE_COMMIT_ENABLED',
        ) ?? false,
      }),
    },
    'max-request-bytes': {
      type: 'string',
      default: process.env.KAFKA_MAX_REQUEST_BYTES ?? `${100 * 1024 * 1024}`,
    },
    'max-unauthenticated-request-bytes': {
      type: 'string',
      default: process.env.KAFKA_MAX_UNAUTHENTICATED_REQUEST_BYTES,
    },
    'max-buffered-request-bytes': {
      type: 'string',
      default: process.env.KAFKA_MAX_BUFFERED_REQUEST_BYTES ?? `${512 * 1024 * 1024}`,
    },
    'max-buffered-request-bytes-per-ip': {
      type: 'string',
      ...(process.env.KAFKA_MAX_BUFFERED_REQUEST_BYTES_PER_IP === undefined ? {} : {
        default: process.env.KAFKA_MAX_BUFFERED_REQUEST_BYTES_PER_IP,
      }),
    },
    'max-buffered-response-bytes': {
      type: 'string',
      default: process.env.KAFKA_MAX_BUFFERED_RESPONSE_BYTES ?? `${512 * 1024 * 1024}`,
    },
    'max-buffered-response-bytes-per-ip': {
      type: 'string',
      ...(process.env.KAFKA_MAX_BUFFERED_RESPONSE_BYTES_PER_IP === undefined ? {} : {
        default: process.env.KAFKA_MAX_BUFFERED_RESPONSE_BYTES_PER_IP,
      }),
    },
    'max-response-bytes': {
      type: 'string',
      default: process.env.KAFKA_MAX_RESPONSE_BYTES ?? `${100 * 1024 * 1024}`,
    },
    'max-batch-bytes': {
      type: 'string',
      default: process.env.KAFKA_MAX_BATCH_BYTES ?? `${100 * 1024 * 1024}`,
    },
    'telemetry-max-bytes': {
      type: 'string',
      default: process.env.KAFKA_TELEMETRY_MAX_BYTES ?? `${1024 * 1024}`,
    },
    'max-connections': {
      type: 'string',
      default: process.env.KAFKA_MAX_CONNECTIONS ?? '10000',
    },
    'max-connections-per-ip': {
      type: 'string',
      default: process.env.KAFKA_MAX_CONNECTIONS_PER_IP ?? '1000',
    },
    'connections-max-idle-ms': {
      type: 'string',
      default: process.env.KAFKA_CONNECTIONS_MAX_IDLE_MS ?? '600000',
    },
    'connections-max-reauth-ms': {
      type: 'string',
      default: process.env.KAFKA_CONNECTIONS_MAX_REAUTH_MS ?? '0',
    },
    'request-receive-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_REQUEST_RECEIVE_TIMEOUT_MS ?? '300000',
    },
    'response-write-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_RESPONSE_WRITE_TIMEOUT_MS ?? '30000',
    },
    'producer-id-expiration-ms': {
      type: 'string',
      default: process.env.KAFKA_PRODUCER_ID_EXPIRATION_MS ?? '86400000',
    },
    'max-transaction-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_MAX_TRANSACTION_TIMEOUT_MS ?? '900000',
    },
    'log-segment-bytes': {
      type: 'string',
      default: process.env.KAFKA_LOG_SEGMENT_BYTES ?? `${1024 * 1024 * 1024}`,
    },
    'log-segment-ms': {
      type: 'string',
      default: process.env.KAFKA_LOG_SEGMENT_MS ?? '604800000',
    },
    'log-retention-ms': {
      type: 'string',
      default: process.env.KAFKA_LOG_RETENTION_MS ?? '604800000',
    },
    'log-retention-bytes': {
      type: 'string',
      default: process.env.KAFKA_LOG_RETENTION_BYTES ?? '-1',
    },
    'log-local-retention-ms': {
      type: 'string',
      ...(process.env.KAFKA_LOG_LOCAL_RETENTION_MS === undefined ? {} : {
        default: process.env.KAFKA_LOG_LOCAL_RETENTION_MS,
      }),
    },
    'log-local-retention-bytes': {
      type: 'string',
      ...(process.env.KAFKA_LOG_LOCAL_RETENTION_BYTES === undefined ? {} : {
        default: process.env.KAFKA_LOG_LOCAL_RETENTION_BYTES,
      }),
    },
    'log-remote-copy-lag-ms': {
      type: 'string',
      ...(process.env.KAFKA_LOG_REMOTE_COPY_LAG_MS === undefined ? {} : {
        default: process.env.KAFKA_LOG_REMOTE_COPY_LAG_MS,
      }),
    },
    'log-remote-copy-lag-bytes': {
      type: 'string',
      ...(process.env.KAFKA_LOG_REMOTE_COPY_LAG_BYTES === undefined ? {} : {
        default: process.env.KAFKA_LOG_REMOTE_COPY_LAG_BYTES,
      }),
    },
    'log-retention-check-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS ?? '300000',
    },
    'log-append-sync-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_LOG_APPEND_SYNC_INTERVAL_MS ?? '1',
    },
    'metadata-snapshot-max-record-bytes-between-snapshots': {
      type: 'string',
      default: process.env.KAFKA_METADATA_SNAPSHOT_MAX_RECORD_BYTES_BETWEEN_SNAPSHOTS ?? `${20 * 1024 * 1024}`,
    },
    'metadata-snapshot-max-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_METADATA_SNAPSHOT_MAX_INTERVAL_MS ?? '3600000',
    },
    'share-coordinator-snapshot-update-records-per-snapshot': {
      type: 'string',
      default: process.env.KAFKA_SHARE_COORDINATOR_SNAPSHOT_UPDATE_RECORDS_PER_SNAPSHOT ?? '500',
    },
    'share-coordinator-state-topic-prune-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_SHARE_COORDINATOR_STATE_TOPIC_PRUNE_INTERVAL_MS ?? '300000',
    },
    'share-coordinator-cold-partition-snapshot-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_SHARE_COORDINATOR_COLD_PARTITION_SNAPSHOT_INTERVAL_MS ?? '300000',
    },
    'share-coordinator-write-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_SHARE_COORDINATOR_WRITE_TIMEOUT_MS ?? '5000',
    },
    'group-consumer-heartbeat-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS,
    },
    'group-initial-rebalance-delay-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS ?? '3000',
    },
    'group-consumer-session-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_CONSUMER_SESSION_TIMEOUT_MS,
    },
    'group-consumer-assignors': {
      type: 'string',
      default: process.env.KAFKA_GROUP_CONSUMER_ASSIGNORS,
    },
    'group-consumer-migration-policy': {
      type: 'string',
      default: process.env.KAFKA_GROUP_CONSUMER_MIGRATION_POLICY,
    },
    'group-consumer-max-size': {
      type: 'string',
      default: process.env.KAFKA_GROUP_CONSUMER_MAX_SIZE,
    },
    'group-classic-max-size': {
      type: 'string',
      default: process.env.KAFKA_GROUP_CLASSIC_MAX_SIZE,
    },
    'group-share-heartbeat-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_SHARE_HEARTBEAT_INTERVAL_MS,
    },
    'group-share-session-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_SHARE_SESSION_TIMEOUT_MS,
    },
    'group-share-max-size': {
      type: 'string',
      default: process.env.KAFKA_GROUP_SHARE_MAX_SIZE,
    },
    'group-share-delivery-count-limit': {
      type: 'string',
      default: process.env.KAFKA_GROUP_SHARE_DELIVERY_COUNT_LIMIT,
    },
    'group-share-record-lock-duration-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_SHARE_RECORD_LOCK_DURATION_MS,
    },
    'group-share-partition-max-record-locks': {
      type: 'string',
      default: process.env.KAFKA_GROUP_SHARE_PARTITION_MAX_RECORD_LOCKS,
    },
    'group-share-max-sessions': {
      type: 'string',
      default: process.env.KAFKA_GROUP_SHARE_MAX_SESSIONS,
    },
    'group-streams-heartbeat-interval-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_STREAMS_HEARTBEAT_INTERVAL_MS,
    },
    'group-streams-session-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_STREAMS_SESSION_TIMEOUT_MS,
    },
    'group-streams-max-size': {
      type: 'string',
      default: process.env.KAFKA_GROUP_STREAMS_MAX_SIZE,
    },
    'group-streams-internal-topic-creation-timeout-ms': {
      type: 'string',
      default: process.env.KAFKA_GROUP_STREAMS_INTERNAL_TOPIC_CREATION_TIMEOUT_MS,
    },
    'group-streams-num-standby-replicas': {
      type: 'string',
      default: process.env.KAFKA_GROUP_STREAMS_NUM_STANDBY_REPLICAS,
    },
    'group-streams-assignors': {
      type: 'string',
      default: process.env.KAFKA_GROUP_STREAMS_ASSIGNORS,
    },
    'group-streams-max-standby-replicas': {
      type: 'string',
      default: process.env.KAFKA_GROUP_STREAMS_MAX_STANDBY_REPLICAS,
    },
    'group-streams-rack-aware-assignment-tags': {
      type: 'string',
      default: process.env.KAFKA_GROUP_STREAMS_RACK_AWARE_ASSIGNMENT_TAGS,
    },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowNegative: true,
});

function integerOption(name: string, value: string): number {
  if (!/^-?\d+$/.test(value)) {
    throw new Error(`--${name} must be an integer`);
  }
  const parsedValue = Number(value);
  if (!Number.isSafeInteger(parsedValue)) {
    throw new Error(`--${name} must be an integer`);
  }
  return parsedValue;
}

function advertisedPortOption(value: string): number {
  const port = integerOption('advertised-port', value);
  if (port < 1 || port > 65535) {
    throw new Error('--advertised-port must be between 1 and 65535');
  }
  return port;
}

function booleanProperty(value: string | undefined, name: string): boolean | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (value.toLowerCase() === 'true') {
    return true;
  }
  if (value.toLowerCase() === 'false') {
    return false;
  }
  throw new Error(`${name} must be true or false`);
}

type ServerOptionName = keyof typeof parsed.values;

const explicitlyConfiguredOptions = new Set<string>(
  parsed.tokens.filter((token) => token.kind === 'option').map((token) => token.name),
);

function environmentVariableForOption(option: ServerOptionName): string {
  return `KAFKA_${String(option).replaceAll('-', '_').toUpperCase()}`;
}

function resolvePropertyBackedValues(
  values: typeof parsed.values,
  properties: ReadonlyMap<string, string>,
): typeof parsed.values {
  const resolvedValues: Record<string, unknown> = { ...values };
  const directProperties: readonly [ServerOptionName, string, ('string' | 'boolean')?][] = [
    ['node-id', 'node.id'],
    ['default-partitions', 'num.partitions'],
    ['default-replication-factor', 'default.replication.factor'],
    ['offsets-topic-replication-factor', 'offsets.topic.replication.factor'],
    ['replica-lag-time-max-ms', 'replica.lag.time.max.ms'],
    ['min-in-sync-replicas', 'min.insync.replicas'],
    ['auto-create-topics', 'auto.create.topics.enable', 'boolean'],
    ['max-transaction-timeout-ms', 'transaction.max.timeout.ms'],
    ['transaction-two-phase-commit-enabled', 'transaction.two.phase.commit.enable', 'boolean'],
    ['transaction-partition-verification-enabled', 'transaction.partition.verification.enable', 'boolean'],
    ['max-request-bytes', 'socket.request.max.bytes'],
    ['max-batch-bytes', 'message.max.bytes'],
    ['telemetry-max-bytes', 'telemetry.max.bytes'],
    ['max-connections', 'max.connections'],
    ['max-connections-per-ip', 'max.connections.per.ip'],
    ['connections-max-idle-ms', 'connections.max.idle.ms'],
    ['connections-max-reauth-ms', 'connections.max.reauth.ms'],
    ['producer-id-expiration-ms', 'producer.id.expiration.ms'],
    ['log-segment-bytes', 'log.segment.bytes'],
    ['log-retention-bytes', 'log.retention.bytes'],
    ['log-local-retention-ms', 'log.local.retention.ms'],
    ['log-local-retention-bytes', 'log.local.retention.bytes'],
    ['log-remote-copy-lag-ms', 'log.remote.copy.lag.ms'],
    ['log-remote-copy-lag-bytes', 'log.remote.copy.lag.bytes'],
    ['log-retention-check-interval-ms', 'log.retention.check.interval.ms'],
    ['log-append-sync-interval-ms', 'log.append.sync.interval.ms'],
    ['metadata-snapshot-max-record-bytes-between-snapshots', 'metadata.log.max.record.bytes.between.snapshots'],
    ['metadata-snapshot-max-interval-ms', 'metadata.log.max.snapshot.interval.ms'],
    ['share-coordinator-snapshot-update-records-per-snapshot', 'share.coordinator.snapshot.update.records.per.snapshot'],
    ['share-coordinator-state-topic-prune-interval-ms', 'share.coordinator.state.topic.prune.interval.ms'],
    ['share-coordinator-cold-partition-snapshot-interval-ms', 'share.coordinator.cold.partition.snapshot.interval.ms'],
    ['share-coordinator-write-timeout-ms', 'share.coordinator.write.timeout.ms'],
    ['group-consumer-heartbeat-interval-ms', 'group.consumer.heartbeat.interval.ms'],
    ['group-initial-rebalance-delay-ms', 'group.initial.rebalance.delay.ms'],
    ['group-consumer-session-timeout-ms', 'group.consumer.session.timeout.ms'],
    ['group-consumer-assignors', 'group.consumer.assignors'],
    ['group-consumer-migration-policy', 'group.consumer.migration.policy'],
    ['group-consumer-max-size', 'group.consumer.max.size'],
    ['group-classic-max-size', 'group.max.size'],
    ['group-share-heartbeat-interval-ms', 'group.share.heartbeat.interval.ms'],
    ['group-share-session-timeout-ms', 'group.share.session.timeout.ms'],
    ['group-share-max-size', 'group.share.max.size'],
    ['group-share-delivery-count-limit', 'group.share.delivery.count.limit'],
    ['group-share-record-lock-duration-ms', 'group.share.record.lock.duration.ms'],
    ['group-share-partition-max-record-locks', 'group.share.partition.max.record.locks'],
    ['group-share-max-sessions', 'group.share.max.share.sessions'],
    ['group-streams-heartbeat-interval-ms', 'group.streams.heartbeat.interval.ms'],
    ['group-streams-session-timeout-ms', 'group.streams.session.timeout.ms'],
    ['group-streams-max-size', 'group.streams.max.size'],
    ['group-streams-internal-topic-creation-timeout-ms', 'group.streams.internal.topic.creation.timeout.ms'],
    ['group-streams-num-standby-replicas', 'group.streams.num.standby.replicas'],
    ['group-streams-assignors', 'group.streams.assignors'],
    ['group-streams-max-standby-replicas', 'group.streams.max.standby.replicas'],
    ['group-streams-rack-aware-assignment-tags', 'group.streams.rack.aware.assignment.tags'],
    ['sasl-mechanisms', 'sasl.enabled.mechanisms'],
    ['plain-sasl-authenticator-module', 'kafka.platform.sasl.plain.authenticator.module'],
    ['oauth-bearer-authenticator-module', 'kafka.platform.sasl.oauthbearer.authenticator.module'],
    ['sasl-kerberos-service-name', 'sasl.kerberos.service.name'],
    ['sasl-kerberos-service-host', 'sasl.kerberos.service.host'],
    ['sasl-kerberos-keytab-path', 'sasl.kerberos.keytab.path'],
    ['inter-broker-sasl-mechanism', 'sasl.mechanism.inter.broker.protocol'],
    ['inter-broker-oauth-token-provider-module', 'kafka.platform.sasl.inter.broker.oauth.token.provider.module'],
    ['controller-sasl-mechanism', 'sasl.mechanism.controller.protocol'],
    ['controller-sasl-username', 'sasl.controller.username'],
    ['controller-sasl-password', 'sasl.controller.password'],
    ['controller-oauth-token-provider-module', 'kafka.platform.sasl.controller.oauth.token.provider.module'],
    ['inter-broker-principal', 'kafka.platform.inter.broker.principal'],
    ['delegation-token-secret-key', 'delegation.token.secret.key'],
    ['delegation-token-max-lifetime-ms', 'delegation.token.max.lifetime.ms'],
    ['delegation-token-expiry-time-ms', 'delegation.token.expiry.time.ms'],
    ['delegation-token-expiry-check-interval-ms', 'delegation.token.expiry.check.interval.ms'],
    ['super-users', 'super.users'],
    ['allow-everyone-if-no-acl-found', 'allow.everyone.if.no.acl.found', 'boolean'],
  ];

  for (const [option, propertyName, valueType = 'string'] of directProperties) {
    if (explicitlyConfiguredOptions.has(String(option)) ||
      process.env[environmentVariableForOption(option)] !== undefined) {
      continue;
    }
    const propertyValue = properties.get(propertyName);
    if (propertyValue === undefined) {
      continue;
    }
    resolvedValues[String(option)] = valueType === 'boolean'
      ? booleanProperty(propertyValue, propertyName)
      : propertyValue;
  }

  const retentionMsProperty = canUsePropertyValue('log-retention-ms')
    ? durationProperty(properties, 'log.retention.ms', [
      ['log.retention.minutes', 60_000n],
      ['log.retention.hours', 3_600_000n],
    ])
    : undefined;
  setDurationOption(resolvedValues, 'log-retention-ms', retentionMsProperty);
  const segmentMsProperty = canUsePropertyValue('log-segment-ms')
    ? durationProperty(properties, 'log.roll.ms', [['log.roll.hours', 3_600_000n]])
    : undefined;
  setDurationOption(resolvedValues, 'log-segment-ms', segmentMsProperty);

  const authorizerClass = properties.get('authorizer.class.name');
  const aclEnabledByOption = explicitlyConfiguredOptions.has('acl-authorizer') ||
    process.env.KAFKA_ACL_AUTHORIZER !== undefined;
  if (!aclEnabledByOption && authorizerClass !== undefined) {
    const supportedAuthorizers = new Set(['org.apache.kafka.metadata.authorizer.StandardAuthorizer']);
    if (!supportedAuthorizers.has(authorizerClass.trim())) {
      throw new Error(`authorizer.class.name=${authorizerClass} is not supported by kafka-server`);
    }
    resolvedValues['acl-authorizer'] = true;
  }

  return resolvedValues as typeof parsed.values;
}

function durationProperty(
  properties: ReadonlyMap<string, string>,
  millisecondProperty: string,
  aliases: readonly (readonly [string, bigint])[],
): string | undefined {
  const primary = properties.get(millisecondProperty);
  if (primary !== undefined) {
    return primary;
  }
  for (const [propertyName, multiplier] of aliases) {
    const value = properties.get(propertyName);
    if (value === undefined) {
      continue;
    }
    if (!/^-?\d+$/.test(value)) {
      throw new Error(`${propertyName} must be an integer`);
    }
    const converted = value === '-1' ? -1n : BigInt(value) * multiplier;
    if (converted < -1n || converted > 0x7fff_ffff_ffff_ffffn) {
      throw new Error(`${propertyName} is outside the supported INT64 range`);
    }
    return converted.toString();
  }
  return undefined;
}

function setDurationOption(
  values: Record<string, unknown>,
  option: ServerOptionName,
  propertyValue: string | undefined,
): void {
  if (propertyValue === undefined || explicitlyConfiguredOptions.has(String(option)) ||
    process.env[environmentVariableForOption(option)] !== undefined) {
    return;
  }
  values[String(option)] = propertyValue;
}

function canUsePropertyValue(option: ServerOptionName): boolean {
  return !explicitlyConfiguredOptions.has(String(option)) &&
    process.env[environmentVariableForOption(option)] === undefined;
}

function bigintOption(name: string, value: string, minimum = -1n): bigint {
  if (!/^-?\d+$/.test(value)) {
    throw new Error(`--${name} must be an integer`);
  }
  const parsedValue = BigInt(value);
  if (parsedValue < minimum || parsedValue > 0x7fff_ffff_ffff_ffffn) {
    throw new Error(`--${name} is outside the supported INT64 range`);
  }
  return parsedValue;
}

function brokerOption(value: string): { readonly nodeId: number; readonly host: string; readonly port: number } {
  const parts = value.split(',');
  if (parts.length !== 3 || !parts[1]) {
    throw new Error('--broker must use nodeId,host,port');
  }
  return {
    nodeId: integerOption('broker node ID', parts[0] ?? ''),
    host: parts[1],
    port: integerOption('broker port', parts[2] ?? ''),
  };
}

function environmentBrokers(value: string | undefined): readonly string[] | undefined {
  if (!value) {
    return undefined;
  }
  const brokers = value.split(';').map((entry) => entry.trim()).filter(Boolean);
  return brokers.length > 0 ? brokers : undefined;
}

function resolveCliListenerOptions(
  values: typeof parsed.values,
  properties: ReadonlyMap<string, string>,
  processRoles: readonly ('broker' | 'controller')[],
  configPath: string | undefined,
  tls: KafkaBrokerTlsOptions | undefined,
  controllerTls: KafkaBrokerTlsOptions | undefined,
) {
  const saslMechanisms = parseSaslMechanisms(values['sasl-mechanisms']) ??
    (configPath !== undefined && !properties.has('sasl.enabled.mechanisms') ? ['GSSAPI'] as const : undefined);
  const controllerTlsFileOptions = serverTlsOptionsApplyToAllControllerListeners(values);
  const controllerOverrides = values['controller-bind-host'] === undefined
    ? {}
    : { controllerBindHost: values['controller-bind-host'] };
  const listenerOptions = resolveKafkaBrokerListenerOptions(properties, tls, saslMechanisms, {
    ...(canUsePropertyValue('host') ? {} : { bindHost: values.host }),
    ...(canUsePropertyValue('port') ? {} : { bindPort: integerOption('port', values.port) }),
    ...(!canUsePropertyValue('advertised-host') && values['advertised-host'] !== undefined ? {
      advertisedHost: values['advertised-host'],
    } : {}),
    ...(canUsePropertyValue('advertised-port') || values['advertised-port'] === undefined ? {} : {
      advertisedPort: advertisedPortOption(values['advertised-port']),
    }),
  }, processRoles.includes('controller') && configPath !== undefined,
  controllerTlsFileOptions ? controllerTls : undefined, controllerOverrides);
  return { listenerOptions, saslMechanisms };
}

function isSaslSecurityProtocol(protocol: string | undefined): boolean {
  return protocol === 'SASL_PLAINTEXT' || protocol === 'SASL_SSL';
}

function listenerSaslJaasConfig(
  properties: ReadonlyMap<string, string>,
  listenerName: string | undefined,
  mechanism: string | undefined,
): string | undefined {
  if (listenerName === undefined || mechanism === undefined) {
    return undefined;
  }
  return properties.get(
    `listener.name.${listenerName.toLowerCase()}.${mechanism.toLowerCase()}.sasl.jaas.config`,
  );
}

async function resolveControllerSasl(
  values: typeof parsed.values,
  properties: ReadonlyMap<string, string>,
  serverValues: ReturnType<typeof resolveServerConfiguration>['serverValues'],
  listenerOptions: ReturnType<typeof resolveCliListenerOptions>['listenerOptions'],
): Promise<ReturnType<typeof parseInterBrokerSasl>> {
  const listener = listenerOptions.controllerListeners?.[0];
  const usesSasl = listener === undefined
    ? values['controller-sasl-mechanism'] !== undefined || values['controller-sasl-username'] !== undefined ||
      values['controller-sasl-password'] !== undefined || values['controller-oauth-token-provider-module'] !== undefined
    : isSaslSecurityProtocol(listener.securityProtocol);
  if (!usesSasl) {
    return undefined;
  }
  const mechanism = values['controller-sasl-mechanism'] ??
    properties.get('sasl.mechanism.controller.protocol') ?? 'GSSAPI';
  const tokenProvider = await loadSaslModuleExport(
    values['controller-oauth-token-provider-module'],
    'tokenProvider',
    '--controller-oauth-token-provider-module',
  ) as KafkaOAuthBearerTokenProvider | undefined;
  return parseInterBrokerSasl(
    mechanism,
    values['controller-sasl-username'],
    values['controller-sasl-password'],
    serverValues['sasl-kerberos-service-name'] || undefined,
    serverValues['sasl-kerberos-keytab-path'] || undefined,
    tokenProvider,
    'Controller',
    listenerSaslJaasConfig(properties, listener?.name, mechanism),
  );
}

async function resolveInterBrokerSasl(
  values: typeof parsed.values,
  properties: ReadonlyMap<string, string>,
  serverValues: ReturnType<typeof resolveServerConfiguration>['serverValues'],
  listenerOptions: ReturnType<typeof resolveCliListenerOptions>['listenerOptions'],
  saslMechanisms: ReturnType<typeof resolveCliListenerOptions>['saslMechanisms'],
  processRoles: readonly ('broker' | 'controller')[],
): Promise<ReturnType<typeof parseInterBrokerSasl>> {
  const listener = listenerOptions.listeners?.find(({ name }) => name === listenerOptions.interBrokerListenerName);
  const usesSasl = processRoles.includes('broker') && (listener === undefined
    ? (saslMechanisms?.length ?? 0) > 0 || values['inter-broker-sasl-mechanism'] !== undefined ||
      values['inter-broker-sasl-username'] !== undefined || values['inter-broker-sasl-password'] !== undefined ||
      values['inter-broker-oauth-token-provider-module'] !== undefined
    : isSaslSecurityProtocol(listener.securityProtocol));
  if (!usesSasl) {
    return undefined;
  }
  const mechanism = values['inter-broker-sasl-mechanism'] ??
    properties.get('sasl.mechanism.inter.broker.protocol') ?? 'GSSAPI';
  const tokenProvider = await loadSaslModuleExport(
    values['inter-broker-oauth-token-provider-module'],
    'tokenProvider',
    '--inter-broker-oauth-token-provider-module',
  ) as KafkaOAuthBearerTokenProvider | undefined;
  return parseInterBrokerSasl(
    mechanism,
    values['inter-broker-sasl-username'],
    values['inter-broker-sasl-password'],
    serverValues['sasl-kerberos-service-name'] || undefined,
    serverValues['sasl-kerberos-keytab-path'] || undefined,
    tokenProvider,
    'Inter-broker',
    listenerSaslJaasConfig(properties, listener?.name, mechanism),
  );
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    printHelp();
    return;
  }

  const { values: parsedValues } = parsed;
  if (parsed.positionals.length > 1 || (parsedValues.config !== undefined && parsed.positionals.length > 0)) {
    throw new Error('Specify one server properties file as a positional argument or with --config');
  }
  const configPath = parsedValues.config ?? parsed.positionals[0];
  const properties = configPath ? await loadKafkaPropertiesFile(configPath) : new Map<string, string>();
  const { serverValues, staticControllerVoters, bootstrapControllerEndpoints, processRoles } = resolveServerConfiguration(
    parsedValues,
    properties,
    configPath !== undefined,
  );
  const values = serverValues;
  const brokerValues = values.broker ?? environmentBrokers(process.env.KAFKA_BROKERS);
  const tls = await readServerTlsOptions(
    values['tls-cert-file'],
    values['tls-key-file'],
    values['tls-ca-file'],
    'broker',
    properties,
  );
  const controllerTls = await readServerTlsOptions(
    values['controller-tls-cert-file'],
    values['controller-tls-key-file'],
    values['controller-tls-ca-file'],
    'controller',
    properties,
  );
  const { listenerOptions, saslMechanisms } = resolveCliListenerOptions(
    serverValues,
    properties,
    processRoles,
    configPath,
    tls,
    controllerTls,
  );
  const plainSaslAuthenticator = await loadSaslModuleExport(
    values['plain-sasl-authenticator-module'],
    'plainSaslAuthenticator',
    '--plain-sasl-authenticator-module',
  ) as KafkaPlainSaslAuthenticator | undefined;
  const oauthBearerAuthenticator = await loadSaslModuleExport(
    values['oauth-bearer-authenticator-module'],
    'oauthBearerAuthenticator',
    '--oauth-bearer-authenticator-module',
  ) as KafkaOAuthBearerAuthenticator | undefined;
  const [controllerSasl, interBrokerSasl] = await Promise.all([
    resolveControllerSasl(values, properties, serverValues, listenerOptions),
    resolveInterBrokerSasl(values, properties, serverValues, listenerOptions, saslMechanisms, processRoles),
  ]);
  const groupConsumerAssignors = parseGroupConsumerAssignors(values['group-consumer-assignors']);
  const groupConsumerMigrationPolicy = parseGroupConsumerMigrationPolicy(values['group-consumer-migration-policy']);
  const groupStreamsAssignors = parseGroupStreamsAssignors(serverValues['group-streams-assignors']);
  const superUsers = parseSuperUsers(values['super-users']);
  if (!values['acl-authorizer'] && (superUsers.length > 0 || values['allow-everyone-if-no-acl-found'])) {
    throw new Error('--super-users and --allow-everyone-if-no-acl-found require --acl-authorizer');
  }
  const options = createBrokerServerOptions(
    serverValues,
    brokerValues,
    tls,
    controllerTls,
    saslMechanisms,
    interBrokerSasl,
    controllerSasl,
    groupConsumerAssignors,
    groupConsumerMigrationPolicy,
    groupStreamsAssignors,
    superUsers,
    plainSaslAuthenticator,
    oauthBearerAuthenticator,
  );
  const broker = new KafkaBrokerServer({
    ...options,
    ...listenerOptions,
    processRoles,
    ...(staticControllerVoters === undefined ? {} : { staticControllerVoters }),
    ...(bootstrapControllerEndpoints === undefined ? {} : { bootstrapControllerEndpoints }),
  });
  const address = await broker.start();
  if (processRoles.includes('broker')) {
    process.stdout.write(`Kafka broker listening on ${address.host}:${address.port}\n`);
  }
  printControllerListenerAddresses(broker);

  let closing = false;
  const close = (): void => {
    if (closing) {
      return;
    }
    closing = true;
    void broker.close().catch((error: unknown) => {
      process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
      process.exitCode = 1;
    });
  };
  process.once('SIGINT', close);
  process.once('SIGTERM', close);
}

function serverTlsOptionsApplyToAllControllerListeners(values: typeof parsed.values): boolean {
  return values['controller-tls-cert-file'] !== undefined ||
    values['controller-tls-key-file'] !== undefined || values['controller-tls-ca-file'] !== undefined;
}

function printControllerListenerAddresses(broker: KafkaBrokerServer): void {
  const [primary, ...additional] = broker.controllerListenerAddresses;
  if (!primary) {
    return;
  }
  process.stdout.write(`Kafka controller listening on ${primary.host}:${primary.port}\n`);
  for (const listener of additional) {
    process.stdout.write(
      `Kafka controller listener ${listener.name} listening on ${listener.host}:${listener.port}\n`,
    );
  }
}

function resolveServerConfiguration(
  values: typeof parsed.values,
  properties: ReadonlyMap<string, string>,
  hasConfig: boolean,
) {
  const resolvedValues = resolvePropertyBackedValues(values, properties);
  const processRoles = serverProcessRoles(properties, hasConfig);
  const listenerNames = properties.get('controller.listener.names')?.split(',').map((value) => value.trim()) ?? [];
  const controllerListenerName = listenerNames[0] ?? 'CONTROLLER';
  const quorum = resolveServerControllerQuorum(resolvedValues, properties, controllerListenerName, processRoles);
  const controllerListenerBindHost = configuredKafkaListenerBindHost(
    properties.get('listeners'), controllerListenerName,
  );
  let logDirectories = resolvedValues['log-dir'];
  if (!logDirectories?.length) {
    const environmentLogDirectory = process.env.KAFKA_LOG_DIR;
    if (environmentLogDirectory !== undefined) {
      logDirectories = [environmentLogDirectory];
    } else if (hasConfig) {
      logDirectories = kafkaStorageDirectoriesFromProperties(properties);
    } else {
      logDirectories = ['./data/kafka'];
    }
  }
  const serverValues = {
    ...resolvedValues,
    'sasl-mechanisms': resolvedValues['sasl-mechanisms'] ?? '',
    'sasl-kerberos-service-name': resolvedValues['sasl-kerberos-service-name'] ??
      properties.get('sasl.kerberos.service.name') ?? '',
    'sasl-kerberos-service-host': resolvedValues['sasl-kerberos-service-host'] ??
      properties.get('sasl.kerberos.service.host') ?? '',
    'sasl-kerberos-keytab-path': resolvedValues['sasl-kerberos-keytab-path'] ??
      properties.get('sasl.kerberos.keytab') ?? '',
    'node-id': resolvedValues['node-id'] ?? properties.get('broker.id') ?? '1',
    'controller-bind-host': resolvedValues['controller-bind-host'] ?? controllerListenerBindHost ?? '127.0.0.1',
    'log-dir': logDirectories,
    ...resolveStreamsGroupServerValues(resolvedValues, properties),
  };
  return { serverValues, ...quorum, processRoles };
}

function resolveServerControllerQuorum(
  values: typeof parsed.values,
  properties: ReadonlyMap<string, string>,
  listenerName: string,
  processRoles: readonly ('broker' | 'controller')[],
) {
  const configuredVoters = properties.get('controller.quorum.voters');
  const staticVoterProperty = values['controller-quorum-voters'] ?? configuredVoters;
  const staticControllerVoters = staticVoterProperty?.trim()
    ? parseKafkaStaticControllerVoters(staticVoterProperty, listenerName)
    : undefined;
  const bootstrapServersProperty = properties.get('controller.quorum.bootstrap.servers');
  if (staticControllerVoters !== undefined && bootstrapServersProperty?.trim()) {
    throw new Error('Use either controller.quorum.voters or controller.quorum.bootstrap.servers');
  }
  const bootstrapControllerEndpoints = bootstrapServersProperty?.trim()
    ? parseKafkaControllerBootstrapServers(bootstrapServersProperty, listenerName)
    : undefined;
  if (processRoles.length === 1 && processRoles[0] === 'broker' &&
    staticControllerVoters === undefined && bootstrapControllerEndpoints === undefined) {
    throw new Error(
      'A broker-only process requires controller.quorum.voters or controller.quorum.bootstrap.servers',
    );
  }
  return { staticControllerVoters, bootstrapControllerEndpoints };
}

function serverProcessRoles(
  properties: ReadonlyMap<string, string>,
  hasConfig: boolean,
): readonly ('broker' | 'controller')[] {
  if (!hasConfig) {
    return ['broker', 'controller'];
  }
  const roles = properties.get('process.roles')?.split(',').map((role) => role.trim()).filter(Boolean) ?? [];
  if (roles.length === 0 || roles.some((role) => role !== 'broker' && role !== 'controller') ||
    new Set(roles).size !== roles.length) {
    throw new Error('Kafka server configuration requires process.roles=broker, controller, or both');
  }
  return roles as ('broker' | 'controller')[];
}

function resolveStreamsGroupServerValues(
  values: typeof parsed.values,
  properties: ReadonlyMap<string, string>,
) {
  const assignors = values['group-streams-assignors'] ?? properties.get('group.streams.assignors');
  const standbyReplicas = values['group-streams-num-standby-replicas'] ??
    properties.get('group.streams.num.standby.replicas');
  const maxStandbyReplicas = values['group-streams-max-standby-replicas'] ??
    properties.get('group.streams.max.standby.replicas');
  const rackAwareAssignmentTags = values['group-streams-rack-aware-assignment-tags'] ??
    properties.get('group.streams.rack.aware.assignment.tags');
  return {
    ...(assignors === undefined ? {} : { 'group-streams-assignors': assignors }),
    ...(standbyReplicas === undefined ? {} : { 'group-streams-num-standby-replicas': standbyReplicas }),
    ...(maxStandbyReplicas === undefined ? {} : { 'group-streams-max-standby-replicas': maxStandbyReplicas }),
    ...(rackAwareAssignmentTags === undefined ? {} : { 'group-streams-rack-aware-assignment-tags': rackAwareAssignmentTags }),
  };
}

function createBrokerStorageOptions(values: typeof parsed.values): Partial<KafkaBrokerServerOptions> {
  return {
    producerIdExpirationMs: integerOption('producer-id-expiration-ms', values['producer-id-expiration-ms']),
    maxTransactionTimeoutMs: integerOption('max-transaction-timeout-ms', values['max-transaction-timeout-ms']),
    clientTelemetryMaxBytes: integerOption('telemetry-max-bytes', values['telemetry-max-bytes']),
    ...(values['transaction-two-phase-commit-enabled'] === undefined ? {} : {
      transaction2PcEnabled: values['transaction-two-phase-commit-enabled'],
    }),
    ...(values['transaction-partition-verification-enabled'] === undefined ? {} : {
      transactionPartitionVerificationEnabled: values['transaction-partition-verification-enabled'],
    }),
    logSegmentBytes: integerOption('log-segment-bytes', values['log-segment-bytes']),
    logSegmentMs: bigintOption('log-segment-ms', values['log-segment-ms']),
    logRetentionMs: bigintOption('log-retention-ms', values['log-retention-ms']),
    logRetentionBytes: bigintOption('log-retention-bytes', values['log-retention-bytes']),
    ...(values['log-local-retention-ms'] === undefined ? {} : {
      logLocalRetentionMs: bigintOption('log-local-retention-ms', values['log-local-retention-ms'], -2n),
    }),
    ...(values['log-local-retention-bytes'] === undefined ? {} : {
      logLocalRetentionBytes: bigintOption('log-local-retention-bytes', values['log-local-retention-bytes'], -2n),
    }),
    ...(values['log-remote-copy-lag-ms'] === undefined ? {} : {
      logRemoteCopyLagMs: bigintOption('log-remote-copy-lag-ms', values['log-remote-copy-lag-ms']),
    }),
    ...(values['log-remote-copy-lag-bytes'] === undefined ? {} : {
      logRemoteCopyLagBytes: bigintOption('log-remote-copy-lag-bytes', values['log-remote-copy-lag-bytes']),
    }),
    logRetentionCheckIntervalMs: integerOption(
      'log-retention-check-interval-ms', values['log-retention-check-interval-ms'],
    ),
    logAppendSyncIntervalMs: integerOption('log-append-sync-interval-ms', values['log-append-sync-interval-ms']),
    metadataSnapshotMaxRecordBytesBetweenSnapshots: bigintOption(
      'metadata-snapshot-max-record-bytes-between-snapshots',
      values['metadata-snapshot-max-record-bytes-between-snapshots'],
    ),
    metadataSnapshotMaxIntervalMs: bigintOption(
      'metadata-snapshot-max-interval-ms', values['metadata-snapshot-max-interval-ms'],
    ),
    shareCoordinatorSnapshotUpdateRecordsPerSnapshot: integerOption(
      'share-coordinator-snapshot-update-records-per-snapshot',
      values['share-coordinator-snapshot-update-records-per-snapshot'],
    ),
    shareCoordinatorStateTopicPruneIntervalMs: integerOption(
      'share-coordinator-state-topic-prune-interval-ms', values['share-coordinator-state-topic-prune-interval-ms'],
    ),
    shareCoordinatorColdPartitionSnapshotIntervalMs: integerOption(
      'share-coordinator-cold-partition-snapshot-interval-ms',
      values['share-coordinator-cold-partition-snapshot-interval-ms'],
    ),
    shareCoordinatorWriteTimeoutMs: integerOption(
      'share-coordinator-write-timeout-ms', values['share-coordinator-write-timeout-ms'],
    ),
  };
}

function createBrokerGroupOptions(
  values: typeof parsed.values,
  groupConsumerAssignors: ReturnType<typeof parseGroupConsumerAssignors>,
  groupConsumerMigrationPolicy: ReturnType<typeof parseGroupConsumerMigrationPolicy>,
  groupStreamsAssignors: ReturnType<typeof parseGroupStreamsAssignors>,
): Partial<KafkaBrokerServerOptions> {
  return {
    groupInitialRebalanceDelayMs: integerOption(
      'group-initial-rebalance-delay-ms', values['group-initial-rebalance-delay-ms'],
    ),
    ...(values['group-consumer-heartbeat-interval-ms'] === undefined ? {} : {
      groupConsumerHeartbeatIntervalMs: integerOption(
        'group-consumer-heartbeat-interval-ms', values['group-consumer-heartbeat-interval-ms'],
      ),
    }),
    ...(values['group-consumer-session-timeout-ms'] === undefined ? {} : {
      groupConsumerSessionTimeoutMs: integerOption(
        'group-consumer-session-timeout-ms', values['group-consumer-session-timeout-ms'],
      ),
    }),
    ...(groupConsumerAssignors === undefined ? {} : { groupConsumerAssignors }),
    ...(groupConsumerMigrationPolicy === undefined ? {} : { groupConsumerMigrationPolicy }),
    ...(values['group-consumer-max-size'] === undefined ? {} : {
      groupConsumerMaxSize: integerOption('group-consumer-max-size', values['group-consumer-max-size']),
    }),
    ...(values['group-classic-max-size'] === undefined ? {} : {
      groupClassicMaxSize: integerOption('group-classic-max-size', values['group-classic-max-size']),
    }),
    ...(values['group-share-heartbeat-interval-ms'] === undefined ? {} : {
      groupShareHeartbeatIntervalMs: integerOption(
        'group-share-heartbeat-interval-ms', values['group-share-heartbeat-interval-ms'],
      ),
    }),
    ...(values['group-share-session-timeout-ms'] === undefined ? {} : {
      groupShareSessionTimeoutMs: integerOption(
        'group-share-session-timeout-ms', values['group-share-session-timeout-ms'],
      ),
    }),
    ...(values['group-share-max-size'] === undefined ? {} : {
      groupShareMaxSize: integerOption('group-share-max-size', values['group-share-max-size']),
    }),
    ...(values['group-share-delivery-count-limit'] === undefined ? {} : {
      groupShareDeliveryCountLimit: integerOption(
        'group-share-delivery-count-limit', values['group-share-delivery-count-limit'],
      ),
    }),
    ...(values['group-share-record-lock-duration-ms'] === undefined ? {} : {
      groupShareRecordLockDurationMs: integerOption(
        'group-share-record-lock-duration-ms', values['group-share-record-lock-duration-ms'],
      ),
    }),
    ...(values['group-share-partition-max-record-locks'] === undefined ? {} : {
      groupSharePartitionMaxRecordLocks: integerOption(
        'group-share-partition-max-record-locks', values['group-share-partition-max-record-locks'],
      ),
    }),
    ...(values['group-share-max-sessions'] === undefined ? {} : {
      groupShareMaxSessions: integerOption('group-share-max-sessions', values['group-share-max-sessions']),
    }),
    ...(values['group-streams-heartbeat-interval-ms'] === undefined ? {} : {
      groupStreamsHeartbeatIntervalMs: integerOption(
        'group-streams-heartbeat-interval-ms', values['group-streams-heartbeat-interval-ms'],
      ),
    }),
    ...(values['group-streams-session-timeout-ms'] === undefined ? {} : {
      groupStreamsSessionTimeoutMs: integerOption(
        'group-streams-session-timeout-ms', values['group-streams-session-timeout-ms'],
      ),
    }),
    ...(values['group-streams-max-size'] === undefined ? {} : {
      groupStreamsMaxSize: integerOption('group-streams-max-size', values['group-streams-max-size']),
    }),
    ...(values['group-streams-internal-topic-creation-timeout-ms'] === undefined ? {} : {
      groupStreamsInternalTopicCreationTimeoutMs: integerOption(
        'group-streams-internal-topic-creation-timeout-ms',
        values['group-streams-internal-topic-creation-timeout-ms'],
      ),
    }),
    ...(values['group-streams-num-standby-replicas'] === undefined ? {} : {
      groupStreamsNumStandbyReplicas: integerOption(
        'group-streams-num-standby-replicas', values['group-streams-num-standby-replicas'],
      ),
    }),
    ...(groupStreamsAssignors === undefined ? {} : { groupStreamsAssignors }),
    ...(values['group-streams-max-standby-replicas'] === undefined ? {} : {
      groupStreamsMaxStandbyReplicas: integerOption(
        'group-streams-max-standby-replicas', values['group-streams-max-standby-replicas'],
      ),
    }),
    ...(values['group-streams-rack-aware-assignment-tags'] === undefined ? {} : {
      groupStreamsRackAwareAssignmentTags: parseGroupStreamsRackAwareAssignmentTags(
        values['group-streams-rack-aware-assignment-tags'],
      ),
    }),
  };
}

function parseGroupStreamsRackAwareAssignmentTags(value: string): readonly string[] {
  if (value.length === 0) {
    return [];
  }
  const tags = value.split(',').map((tag) => tag.trim());
  if (tags.some((tag) => tag.length === 0) || new Set(tags).size !== tags.length) {
    throw new Error('--group-streams-rack-aware-assignment-tags requires unique, non-empty tag keys');
  }
  return tags;
}

function parseGroupStreamsAssignors(value: string | undefined): readonly KafkaStreamsStickyTaskAssignor[] | undefined {
  if (value === undefined) {
    return undefined;
  }
  const names = value.split(',').map((name) => name.trim());
  if (names.length === 0 || names.some((name) => name !== 'sticky') || new Set(names).size !== names.length) {
    throw new Error('--group-streams-assignors accepts the built-in sticky assignor; register custom assignors through KafkaBrokerServerOptions');
  }
  return names.map(() => new KafkaStreamsStickyTaskAssignor());
}

function createBrokerSecurityOptions(
  values: typeof parsed.values,
  tls: Awaited<ReturnType<typeof readServerTlsOptions>>,
  controllerTls: Awaited<ReturnType<typeof readServerTlsOptions>>,
  saslMechanisms: ReturnType<typeof parseSaslMechanisms>,
  interBrokerSasl: ReturnType<typeof parseInterBrokerSasl>,
  controllerSasl: ReturnType<typeof parseInterBrokerSasl>,
  superUsers: ReturnType<typeof parseSuperUsers>,
  plainSaslAuthenticator: KafkaPlainSaslAuthenticator | undefined,
  oauthBearerAuthenticator: KafkaOAuthBearerAuthenticator | undefined,
): Partial<KafkaBrokerServerOptions> {
  const saslKerberosServiceName = values['sasl-kerberos-service-name']?.trim();
  const saslKerberosServiceHost = values['sasl-kerberos-service-host']?.trim();
  const saslKerberosKeytabPath = values['sasl-kerberos-keytab-path']?.trim();
  const saslGssapi = {
    ...(saslKerberosServiceName === undefined || saslKerberosServiceName.length === 0 ? {} : {
      serviceName: saslKerberosServiceName,
    }),
    ...(saslKerberosServiceHost === undefined || saslKerberosServiceHost.length === 0 ? {} : {
      serviceHost: saslKerberosServiceHost,
    }),
    ...(saslKerberosKeytabPath === undefined || saslKerberosKeytabPath.length === 0 ? {} : {
      keytabPath: saslKerberosKeytabPath,
    }),
  };
  const hasSaslGssapiOptions = Object.keys(saslGssapi).length > 0;
  return {
    ...(tls === undefined ? {} : { tls }),
    ...(controllerTls === undefined ? {} : { controllerTls }),
    ...(saslMechanisms === undefined ? {} : { saslMechanisms }),
    ...(plainSaslAuthenticator === undefined ? {} : { plainSaslAuthenticator }),
    ...(oauthBearerAuthenticator === undefined ? {} : { oauthBearerAuthenticator }),
    ...(values['inter-broker-principal'] === undefined ? {} : {
      interBrokerPrincipal: values['inter-broker-principal'],
    }),
    ...(hasSaslGssapiOptions ? { saslGssapi } : {}),
    ...(values['delegation-token-secret-key'] === undefined ? {} : {
      delegationTokenSecretKey: values['delegation-token-secret-key'],
    }),
    ...(values['delegation-token-max-lifetime-ms'] === undefined ? {} : {
      delegationTokenMaxLifetimeMs: integerOption(
        'delegation-token-max-lifetime-ms', values['delegation-token-max-lifetime-ms'],
      ),
    }),
    ...(values['delegation-token-expiry-time-ms'] === undefined ? {} : {
      delegationTokenExpiryTimeMs: integerOption(
        'delegation-token-expiry-time-ms', values['delegation-token-expiry-time-ms'],
      ),
    }),
    ...(values['delegation-token-expiry-check-interval-ms'] === undefined ? {} : {
      delegationTokenExpiryCheckIntervalMs: integerOption(
        'delegation-token-expiry-check-interval-ms', values['delegation-token-expiry-check-interval-ms'],
      ),
    }),
    ...(interBrokerSasl === undefined ? {} : { interBrokerSasl }),
    ...(controllerSasl === undefined ? {} : { controllerSasl }),
    ...(values['acl-authorizer'] ? {
      aclAuthorizer: {
        superUsers,
        allowEveryoneIfNoAclFound: values['allow-everyone-if-no-acl-found'],
      },
    } : {}),
    ...(values['advertised-host'] === undefined ? {} : { advertisedHost: values['advertised-host'] }),
  };
}

function createBrokerServerOptions(
  values: typeof parsed.values,
  brokerValues: ReturnType<typeof environmentBrokers>,
  tls: Awaited<ReturnType<typeof readServerTlsOptions>>,
  controllerTls: Awaited<ReturnType<typeof readServerTlsOptions>>,
  saslMechanisms: ReturnType<typeof parseSaslMechanisms>,
  interBrokerSasl: ReturnType<typeof parseInterBrokerSasl>,
  controllerSasl: ReturnType<typeof parseInterBrokerSasl>,
  groupConsumerAssignors: ReturnType<typeof parseGroupConsumerAssignors>,
  groupConsumerMigrationPolicy: ReturnType<typeof parseGroupConsumerMigrationPolicy>,
  groupStreamsAssignors: ReturnType<typeof parseGroupStreamsAssignors>,
  superUsers: ReturnType<typeof parseSuperUsers>,
  plainSaslAuthenticator: KafkaPlainSaslAuthenticator | undefined,
  oauthBearerAuthenticator: KafkaOAuthBearerAuthenticator | undefined,
): KafkaBrokerServerOptions {
  return {
    logDirectory: values['log-dir']?.[0] ?? './data/kafka',
    logDirectories: values['log-dir']?.slice(1) ?? [],
    host: values.host,
    port: integerOption('port', values.port),
    ...(values['advertised-port'] === undefined ? {} : {
      advertisedPort: advertisedPortOption(values['advertised-port']),
    }),
    controllerBindHost: values['controller-bind-host'] ?? '127.0.0.1',
    nodeId: integerOption('node-id', values['node-id'] ?? '1'),
    defaultPartitions: integerOption('default-partitions', values['default-partitions']),
    defaultReplicationFactor: integerOption('default-replication-factor', values['default-replication-factor']),
    ...(values['offsets-topic-replication-factor'] === undefined ? {} : {
      offsetsTopicReplicationFactor: integerOption(
        'offsets-topic-replication-factor', values['offsets-topic-replication-factor'],
      ),
    }),
    replicaLagTimeMaxMs: integerOption('replica-lag-time-max-ms', values['replica-lag-time-max-ms']),
    ...(values['min-in-sync-replicas'] === undefined ? {} : {
      minInSyncReplicas: integerOption('min-in-sync-replicas', values['min-in-sync-replicas']),
    }),
    ...(brokerValues === undefined ? {} : { brokers: brokerValues.map(brokerOption) }),
    autoCreateTopics: values['auto-create-topics'],
    maxRequestBytes: integerOption('max-request-bytes', values['max-request-bytes']),
    ...(values['max-unauthenticated-request-bytes'] === undefined ? {} : {
      maxUnauthenticatedRequestBytes: integerOption(
        'max-unauthenticated-request-bytes', values['max-unauthenticated-request-bytes'],
      ),
    }),
    maxBufferedRequestBytes: integerOption('max-buffered-request-bytes', values['max-buffered-request-bytes']),
    ...(values['max-buffered-request-bytes-per-ip'] === undefined ? {} : {
      maxBufferedRequestBytesPerIp: integerOption(
        'max-buffered-request-bytes-per-ip', values['max-buffered-request-bytes-per-ip'],
      ),
    }),
    maxBufferedResponseBytes: integerOption('max-buffered-response-bytes', values['max-buffered-response-bytes']),
    ...(values['max-buffered-response-bytes-per-ip'] === undefined ? {} : {
      maxBufferedResponseBytesPerIp: integerOption(
        'max-buffered-response-bytes-per-ip', values['max-buffered-response-bytes-per-ip'],
      ),
    }),
    maxResponseBytes: integerOption('max-response-bytes', values['max-response-bytes']),
    maxBatchBytes: integerOption('max-batch-bytes', values['max-batch-bytes']),
    maxConnections: integerOption('max-connections', values['max-connections']),
    maxConnectionsPerIp: integerOption('max-connections-per-ip', values['max-connections-per-ip']),
    connectionsMaxIdleMs: integerOption('connections-max-idle-ms', values['connections-max-idle-ms']),
    connectionsMaxReauthMs: integerOption('connections-max-reauth-ms', values['connections-max-reauth-ms']),
    requestReceiveTimeoutMs: integerOption('request-receive-timeout-ms', values['request-receive-timeout-ms']),
    responseWriteTimeoutMs: integerOption('response-write-timeout-ms', values['response-write-timeout-ms']),
    ...createBrokerStorageOptions(values),
    ...createBrokerGroupOptions(values, groupConsumerAssignors, groupConsumerMigrationPolicy, groupStreamsAssignors),
    ...createBrokerSecurityOptions(
      values, tls, controllerTls, saslMechanisms, interBrokerSasl, controllerSasl, superUsers,
      plainSaslAuthenticator, oauthBearerAuthenticator,
    ),
  };
}

function printHelp(): void {
  const lines = [
    'Usage: kafka-server [options]',
    '       kafka-server-start [properties-file] [options]',
    '',
    '  --log-dir <path>                 Persistent data directory (repeat for more)',
    '  --host <host>                    Listener address (default: 127.0.0.1)',
    '  --advertised-host <host>         Host returned to Kafka clients',
    '  --advertised-port <number>       Port returned to Kafka clients',
    '  --port <number>                  Listener port (default: 9092)',
    '  --controller-bind-host <host>     Controller listener bind address (default: 127.0.0.1)',
    '  --tls-cert-file <path>            Broker listener certificate (PEM)',
    '  --tls-key-file <path>             Broker listener private key (PEM)',
    '  --tls-ca-file <path>              Broker trusted certificate authority (PEM)',
    '  --controller-tls-cert-file <path> Controller listener certificate (PEM)',
    '  --controller-tls-key-file <path>  Controller listener private key (PEM)',
    '  --controller-tls-ca-file <path>   Controller trusted authority (PEM; required for mutual TLS)',
    '  --sasl-mechanisms <names>          Enable SCRAM, PLAIN, OAUTHBEARER, or GSSAPI',
    '  --plain-sasl-authenticator-module <path> Load the PLAIN callback module',
    '  --oauth-bearer-authenticator-module <path> Load the OAUTHBEARER callback module',
    '  --sasl-kerberos-service-name <name> Kerberos service name (default: kafka)',
    '  --sasl-kerberos-service-host <host> Kerberos service principal host',
    '  --sasl-kerberos-keytab-path <path>  Kerberos acceptor keytab path',
    '  --delegation-token-secret-key <text> Secret used to sign delegation tokens',
    '  --delegation-token-max-lifetime-ms <ms> (default: 604800000)',
    '  --delegation-token-expiry-time-ms <ms> (default: 86400000)',
    '  --delegation-token-expiry-check-interval-ms <ms> (default: 3600000)',
    '  --inter-broker-sasl-mechanism <name> Inter-broker SCRAM, PLAIN, OAUTHBEARER, or GSSAPI mechanism',
    '  --inter-broker-sasl-username <name> Inter-broker PLAIN/SCRAM user',
    '  --inter-broker-sasl-password <text> Inter-broker SCRAM password',
    '  --inter-broker-oauth-token-provider-module <path> Load inter-broker OAuth token provider',
    '  --controller-sasl-mechanism <name> Controller SCRAM, PLAIN, OAUTHBEARER, or GSSAPI mechanism',
    '  --controller-sasl-username <name> Controller PLAIN/SCRAM user',
    '  --controller-sasl-password <text> Controller PLAIN/SCRAM password',
    '  --controller-oauth-token-provider-module <path> Load controller OAuth token provider',
    '  --inter-broker-principal <principal> Kafka principal used for inter-broker OAuth',
    '  --acl-authorizer                  Enable ACL authorization (default: disabled)',
    '  --allow-everyone-if-no-acl-found  Allow access when a resource has no ACLs',
    '  --super-users <principals>        Semicolon-separated principal names',
    '  --node-id <number>               Broker node ID (default: 1)',
    '  --config <path>                   Kafka properties file (server, storage, and controller settings)',
    '  --controller-quorum-voters <voters> Static voters as id@host:port entries',
    '  Named listeners use listeners, advertised.listeners, listener.security.protocol.map,',
    '  inter.broker.listener.name, and listener.name.<name>.sasl.enabled.mechanisms in the file.',
    '  --default-partitions <number>    Partitions for new topics (default: 1)',
    '  --default-replication-factor <number> Replicas for new topics (default: 1)',
    '  --offsets-topic-replication-factor <number> Replicas for new consumer offsets topic (default: up to 3)',
    '  --replica-lag-time-max-ms <ms>   Follower lag time before ISR removal (default: 30000)',
    '  --min-in-sync-replicas <number>  Minimum ISR required for all-replica writes (default: 1)',
    '  --broker <id,host,port>          Static broker endpoint (repeat for each broker)',
    '  --auto-create-topics             Create topics when first requested',
    '  --no-auto-create-topics          Require topics to exist before use',
    '  --max-request-bytes <number>     Maximum request frame size',
    '  --max-unauthenticated-request-bytes <number> Maximum request size before SASL authentication (default: 1048576)',
    '  --max-buffered-request-bytes <number> Aggregate in-flight request budget (default: 536870912)',
    '  --max-buffered-request-bytes-per-ip <number> Per-IP in-flight request budget (default: derived)',
    '  --max-buffered-response-bytes <number> Aggregate in-flight response budget (default: 536870912)',
    '  --max-buffered-response-bytes-per-ip <number> Per-IP in-flight response budget (default: derived)',
    '  --max-response-bytes <number>    Maximum response frame size',
    '  --max-batch-bytes <number>       Maximum record batch size',
    '  --telemetry-max-bytes <number>   Maximum client telemetry payload size (default: 1048576)',
    '  --max-connections <number>       Maximum simultaneous connections (default: 10000)',
    '  --max-connections-per-ip <number> Maximum simultaneous connections per IP (default: 1000)',
    '  --connections-max-idle-ms <ms>   Idle connection timeout (default: 600000; 0 disables)',
    '  --connections-max-reauth-ms <ms> Maximum SASL session lifetime (default: 0; 0 disables)',
    '  --request-receive-timeout-ms <ms> Incomplete frame deadline (default: 300000; 0 disables)',
    '  --response-write-timeout-ms <ms> Response write deadline (default: 30000; 0 disables)',
    '  --producer-id-expiration-ms <ms> Producer ID idle expiration (default: one day)',
    '  --max-transaction-timeout-ms <ms> Maximum client transaction timeout (default: 900000)',
    '  --transaction-two-phase-commit-enabled Enable transactions with an external coordinator (default: disabled)',
    '  --no-transaction-two-phase-commit-enabled Disable two-phase commit transactions',
    '  --transaction-partition-verification-enabled Verify legacy transactional writes (default: enabled)',
    '  --no-transaction-partition-verification-enabled Disable legacy transaction verification',
    '  --log-segment-bytes <number>     Maximum bytes per log segment',
    '  --log-segment-ms <number>        Maximum segment age before rolling',
    '  --log-retention-ms <number>      Retention age in milliseconds (-1 disables)',
    '  --log-retention-bytes <number>   Retention size per partition (-1 disables)',
    '  --log-local-retention-ms <number> Local retention age in milliseconds (-2 inherits retention.ms)',
    '  --log-local-retention-bytes <number> Local retention size per partition (-2 inherits retention.bytes)',
    '  --log-remote-copy-lag-ms <number> Segment upload age lag in milliseconds (default: 0; -1 follows local retention)',
    '  --log-remote-copy-lag-bytes <number> Newer local bytes before upload (default: -1; follows local retention)',
    '  --log-retention-check-interval-ms <number> Retention check interval',
    '  --log-append-sync-interval-ms <ms> Append sync batching delay (default: 1; set 0 to sync immediately)',
    '  --metadata-snapshot-max-record-bytes-between-snapshots <bytes> (default: 20971520)',
    '  --metadata-snapshot-max-interval-ms <ms> (default: 3600000)',
    '  --share-coordinator-snapshot-update-records-per-snapshot <number> (default: 500)',
    '  --share-coordinator-state-topic-prune-interval-ms <ms> (default: 300000)',
    '  --share-coordinator-cold-partition-snapshot-interval-ms <ms> (default: 300000)',
    '  --share-coordinator-write-timeout-ms <ms> (default: 5000)',
    '  --group-consumer-heartbeat-interval-ms <ms> (default: 5000)',
    '  --group-initial-rebalance-delay-ms <ms> (default: 3000)',
    '  --group-consumer-session-timeout-ms <ms> (default: 45000)',
    '  --group-consumer-assignors <names> (default: uniform,range)',
    '  --group-consumer-migration-policy <policy> (default: bidirectional)',
    '  --group-consumer-max-size <number> (default: 2147483647)',
    '  --group-classic-max-size <number> (default: 2147483647)',
    '  --group-share-heartbeat-interval-ms <ms> (default: 5000)',
    '  --group-share-session-timeout-ms <ms> (default: 45000)',
    '  --group-share-max-size <number> (default: 200)',
    '  --group-share-delivery-count-limit <number> (default: 5)',
    '  --group-share-record-lock-duration-ms <ms> (default: 30000)',
    '  --group-share-partition-max-record-locks <number> (default: 2000)',
    '  --group-share-max-sessions <number> (default: 2000)',
    '  --group-streams-heartbeat-interval-ms <ms> (default: 5000)',
    '  --group-streams-session-timeout-ms <ms> (default: 45000)',
    '  --group-streams-max-size <number> (default: 2147483647)',
    '  --group-streams-internal-topic-creation-timeout-ms <ms> (default: 5000)',
    '  --group-streams-num-standby-replicas <number> (default: 0)',
    '  --group-streams-max-standby-replicas <number> (default: 2)',
    '  --group-streams-rack-aware-assignment-tags <names> Comma-separated client tag keys',
    '  -h, --help                       Show this help',
  ];
  process.stdout.write(`${lines.join('\n')}\n`);
}

function parseGroupConsumerAssignors(
  value: string | undefined,
): readonly ('uniform' | 'range')[] | undefined {
  if (value === undefined) {
    return undefined;
  }
  const assignors = value.split(',').map((assignor) => assignor.trim());
  if (assignors.length === 0 || assignors.some((assignor) => assignor !== 'uniform' && assignor !== 'range')) {
    throw new Error('--group-consumer-assignors accepts uniform and range');
  }
  return assignors as ('uniform' | 'range')[];
}

function parseGroupConsumerMigrationPolicy(value: string | undefined): KafkaConsumerGroupMigrationPolicy | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (!kafkaConsumerGroupMigrationPolicies.includes(value as KafkaConsumerGroupMigrationPolicy)) {
    throw new Error(`--group-consumer-migration-policy accepts ${kafkaConsumerGroupMigrationPolicies.join(', ')}`);
  }
  return value as KafkaConsumerGroupMigrationPolicy;
}

function parseSuperUsers(value: string | undefined): readonly string[] {
  if (value === undefined || value.trim().length === 0) {
    return [];
  }
  const principals = value.split(';').map((principal) => principal.trim()).filter(Boolean);
  if (principals.some((principal) => principal.indexOf(':') <= 0)) {
    throw new Error('--super-users entries must use a principal type and name separated by a colon');
  }
  return principals;
}

async function readServerTlsOptions(
  certificatePath: string | undefined,
  privateKeyPath: string | undefined,
  caPath: string | undefined,
  listener: string,
  properties: ReadonlyMap<string, string>,
): Promise<KafkaBrokerTlsOptions | undefined> {
  const material = serverTlsPropertyMaterial(listener, properties);
  if (!hasTlsMaterial(certificatePath, privateKeyPath, caPath, material)) {
    return undefined;
  }
  validateTlsKeyPair(certificatePath, privateKeyPath, listener, material);
  const [cert, key, ca] = await Promise.all([
    readTlsValue(certificatePath, material.certificate),
    readTlsValue(privateKeyPath, material.privateKey),
    readTlsValue(caPath, material.ca),
  ]);
  if (cert === undefined || key === undefined) {
    throw new Error('TLS requires a certificate and private key');
  }
  return {
    cert,
    key,
    ...(ca === undefined ? {} : { ca }),
    ...(material.passphrase === undefined ? {} : { passphrase: material.passphrase }),
    ...(listener === 'controller' && ca !== undefined ? { requestCert: true, rejectUnauthorized: true } : {}),
  };
}

interface ServerTlsPropertyMaterial {
  readonly certificate: string | undefined;
  readonly privateKey: string | undefined;
  readonly ca: string | undefined;
  readonly passphrase: string | undefined;
}

function serverTlsPropertyMaterial(
  listener: string,
  properties: ReadonlyMap<string, string>,
): ServerTlsPropertyMaterial {
  const listenerName = listener === 'controller'
    ? properties.get('controller.listener.names')?.split(',')[0]?.trim().toLowerCase() ?? 'controller'
    : undefined;
  const prefix = listenerName === undefined ? '' : `listener.name.${listenerName}.`;
  return {
    certificate: tlsProperty(properties, prefix, 'ssl.keystore.certificate.chain'),
    privateKey: tlsProperty(properties, prefix, 'ssl.keystore.key'),
    ca: tlsProperty(properties, prefix, 'ssl.truststore.certificates'),
    passphrase: tlsProperty(properties, prefix, 'ssl.key.password') ??
      tlsProperty(properties, prefix, 'ssl.keystore.password'),
  };
}

function tlsProperty(properties: ReadonlyMap<string, string>, prefix: string, name: string): string | undefined {
  return (prefix.length === 0 ? undefined : properties.get(`${prefix}${name}`)) ?? properties.get(name);
}

function hasTlsMaterial(
  certificatePath: string | undefined,
  privateKeyPath: string | undefined,
  caPath: string | undefined,
  material: ServerTlsPropertyMaterial,
): boolean {
  return certificatePath !== undefined || privateKeyPath !== undefined || caPath !== undefined ||
    material.certificate !== undefined || material.privateKey !== undefined || material.ca !== undefined;
}

function validateTlsKeyPair(
  certificatePath: string | undefined,
  privateKeyPath: string | undefined,
  listener: string,
  material: ServerTlsPropertyMaterial,
): void {
  if ((certificatePath !== undefined || material.certificate !== undefined) &&
    (privateKeyPath !== undefined || material.privateKey !== undefined)) {
    return;
  }
  const optionPrefix = listener === 'broker' ? 'tls' : 'controller-tls';
  throw new Error(`--${optionPrefix}-cert-file and --${optionPrefix}-key-file must be provided together`);
}

async function readTlsValue(path: string | undefined, propertyValue: string | undefined): Promise<Buffer | undefined> {
  return path === undefined ? pemBuffer(propertyValue) : readFile(path);
}

function pemBuffer(value: string | undefined): Buffer | undefined {
  return value === undefined ? undefined : Buffer.from(value.replaceAll('\\n', '\n'));
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
