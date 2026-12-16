import { resolve } from 'node:path';
import { KafkaProtocolError } from '../errors.js';
import { defaultPerIpRequestBufferBytes, defaultPerIpResponseBufferBytes } from './resource-limits.js';
import { clientTlsOptions, validateServerTlsOptions, defaultPort, defaultDelegationTokenMaxLifetimeMs, defaultDelegationTokenExpiryTimeMs, defaultDelegationTokenExpiryCheckIntervalMs, defaultKafkaMessageMaxBytes, defaultMaxRequestBytes, defaultMaxUnauthenticatedRequestBytes, defaultMaxBufferedRequestBytes, defaultMaxBufferedResponseBytes, defaultMaxResponseBytes, defaultEncodedResponseBytes, defaultMaxConnections, defaultMaxConnectionsPerIp, defaultConnectionsMaxIdleMs, defaultRequestReceiveTimeoutMs, defaultResponseWriteTimeoutMs, defaultReplicaLagTimeMaxMs, defaultNumReplicaFetchers, defaultReplicaFetchMaxBytes, defaultReplicaFetchResponseMaxBytes, defaultReplicaFetchMinBytes, defaultReplicaFetchWaitMaxMs, defaultReplicaFetchBackoffMs, defaultReplicaSocketTimeoutMs, isLoopbackBindHost, saslMechanismName } from './server-api-constants.js';
import { defaultShareStateColdPartitionSnapshotIntervalMs, defaultShareStateSnapshotUpdateRecordsPerSnapshot, defaultShareStateTopicPruneIntervalMs, defaultShareStateWriteTimeoutMs } from './share-state-manager.js';
import type {
  KafkaBrokerListenerOptions,
  KafkaBrokerListenerSecurityProtocol,
  KafkaBrokerListenerSettings,
  KafkaBrokerServerAddress,
  KafkaBrokerServerOptions,
} from './server.js';
import type { KafkaSaslMechanismName } from './scram-authenticator.js';
import type { KafkaReplicaManagerOptions } from './replica-manager.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import { isWildcardNetworkHost } from '../utils/network-address.js';
import { defaultKafkaMaxDecompressedMessageBytes, maxKafkaDecompressedMessageBytes } from '../protocol/record-limits.js';
import { defaultReplicaHighWatermarkCheckpointIntervalMs } from '../storage/log-manager-internal.js';

export interface KafkaBrokerServerSettings {
  readonly processRoles: readonly ('broker' | 'controller')[];
  readonly host: string;
  readonly port: number;
  readonly controllerBindHost: string;
  readonly advertisedHost: string;
  readonly brokerRack: string | null;
  readonly replicaSelector: 'leader' | 'rack-aware';
  readonly numReplicaFetchers: number;
  readonly replicaFetchMaxBytes: number;
  readonly replicaFetchResponseMaxBytes: number;
  readonly replicaFetchMinBytes: number;
  readonly replicaFetchWaitMaxMs: number;
  readonly replicaFetchBackoffMs: number;
  readonly replicaSocketTimeoutMs: number;
  readonly replicaHighWatermarkCheckpointIntervalMs: number;
  readonly brokerListeners: readonly KafkaBrokerListenerSettings[];
  readonly controllerListeners: readonly KafkaBrokerListenerSettings[];
  readonly interBrokerListenerName: string;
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
  readonly autoLeaderRebalanceEnable: boolean;
  readonly leaderImbalanceCheckIntervalSeconds: number;
  readonly controlledShutdownEnable: boolean;
  readonly brokers: readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  readonly maxRequestBytes: number;
  readonly maxUnauthenticatedRequestBytes: number;
  readonly maxBufferedRequestBytes: number;
  readonly maxBufferedRequestBytesPerIp: number;
  readonly maxBufferedResponseBytes: number;
  readonly maxBufferedResponseBytesPerIp: number;
  readonly maxResponseBytes: number;
  readonly maxBatchBytes: number;
  readonly messageMaxBytes: number;
  readonly maxDecompressedMessageBytes: number;
  readonly maxConnections: number;
  readonly maxConnectionsPerIp: number;
  readonly connectionsMaxIdleMs: number;
  readonly connectionsMaxReauthMs: number;
  readonly requestReceiveTimeoutMs: number;
  readonly responseWriteTimeoutMs: number;
  readonly producerIdExpirationMs: number;
  readonly maxTransactionTimeoutMs: number;
  readonly transaction2PcEnabled: boolean;
  readonly transactionPartitionVerificationEnabled: boolean;
  readonly logSegmentBytes: number;
  readonly logIndexIntervalBytes: number;
  readonly logIndexSizeMaxBytes: number;
  readonly logSegmentMs: bigint;
  readonly logSegmentJitterMs: bigint;
  readonly logRetentionMs: bigint;
  readonly logRetentionBytes: bigint;
  readonly logLocalRetentionMs: bigint;
  readonly logLocalRetentionBytes: bigint;
  readonly logRemoteCopyLagMs: bigint;
  readonly logRemoteCopyLagBytes: bigint;
  readonly logMessageTimestampType: 'CreateTime' | 'LogAppendTime';
  readonly logMessageTimestampBeforeMaxMs: bigint;
  readonly logMessageTimestampAfterMaxMs: bigint;
  readonly logRetentionCheckIntervalMs: number;
  readonly logAppendSyncIntervalMs: number;
  readonly logFlushSchedulerIntervalMs: bigint;
  readonly logFlushIntervalMessages: bigint;
  readonly logFlushIntervalMs: bigint;
  readonly shareCoordinatorSnapshotUpdateRecordsPerSnapshot: number;
  readonly shareCoordinatorStateTopicPruneIntervalMs: number;
  readonly shareCoordinatorColdPartitionSnapshotIntervalMs: number;
  readonly shareCoordinatorWriteTimeoutMs: number;
  readonly groupShareDeliveryCountLimit: number;
  readonly groupShareRecordLockDurationMs: number;
  readonly groupSharePartitionMaxRecordLocks: number;
  readonly groupShareMaxSessions: number;
  readonly brokerTls: KafkaTLSOptions | undefined;
  readonly controllerTls: KafkaTLSOptions | undefined;
  readonly saslMechanisms: readonly KafkaSaslMechanismName[];
  readonly delegationTokenSecretKey: string | undefined;
  readonly delegationTokenMaxLifetimeMs: number;
  readonly delegationTokenExpiryTimeMs: number;
  readonly delegationTokenExpiryCheckIntervalMs: number;
}

type SettingsFor<Keys extends keyof KafkaBrokerServerSettings> = Pick<KafkaBrokerServerSettings, Keys>;

export interface KafkaBrokerLogFlushOptions {
  readonly logFlushSchedulerIntervalMs?: bigint;
  readonly logFlushIntervalMessages?: bigint;
  readonly logFlushIntervalMs?: bigint;
}

function createProcessRoleSettings(options: KafkaBrokerServerOptions): SettingsFor<'processRoles'> {
  const processRoles = [...(options.processRoles ?? ['broker', 'controller'])];
  if (processRoles.length === 0 || processRoles.some((role) => role !== 'broker' && role !== 'controller') ||
    new Set(processRoles).size !== processRoles.length) {
    throw new KafkaProtocolError('Kafka process roles must contain broker, controller, or both exactly once');
  }
  return { processRoles };
}

function createNetworkSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'host' | 'port' | 'controllerBindHost' | 'nodeId' | 'logDirectories' | 'advertisedHost' | 'brokers' |
  'brokerRack' |
  'brokerListeners' | 'controllerListeners' | 'interBrokerListenerName'
> {
  const controllerBindHost = options.controllerBindHost ?? '127.0.0.1';
  const nodeId = options.nodeId ?? 1;
  const logDirectories = resolveLogDirectories(options);
  const listenerOptions = options.listeners ?? [{ name: 'BROKER' }];
  validateListenerOptions(listenerOptions);
  const localBroker = options.brokers?.find((broker) => broker.nodeId === nodeId);
  const interBrokerListenerName = options.interBrokerListenerName === undefined
    ? normalizeKafkaListenerName(listenerOptions[0]?.name ?? 'BROKER')
    : normalizeKafkaListenerName(options.interBrokerListenerName);
  const brokerListeners = listenerOptions.map((listener) => createBrokerListenerSettings(
    listener,
    options,
    localBroker,
    interBrokerListenerName,
  ));
  const controllerListenerOptions = options.controllerListeners ?? [];
  if (!Array.isArray(controllerListenerOptions) || controllerListenerOptions.length > 64) {
    throw new KafkaProtocolError('Kafka controller listeners must contain at most 64 entries');
  }
  const controllerListeners = controllerListenerOptions.map((listener) => createControllerListenerSettings(
    listener,
    options,
  ));
  validateBrokerListeners(brokerListeners);
  validateBrokerListeners(controllerListeners);
  if (new Set([...brokerListeners, ...controllerListeners].map(({ name }) => name)).size !==
    brokerListeners.length + controllerListeners.length) {
    throw new KafkaProtocolError('Kafka broker and controller listener names must be unique');
  }
  validateUniqueListenerBindings([...brokerListeners, ...controllerListeners]);
  const interBrokerListener = brokerListeners.find(({ name }) => name === interBrokerListenerName);
  if (!interBrokerListener) {
    throw new KafkaProtocolError(
      `Kafka inter-broker listener ${interBrokerListenerName} is not present in the broker listener list`,
    );
  }
  return {
    host: interBrokerListener.bindHost,
    port: interBrokerListener.bindPort,
    controllerBindHost,
    nodeId,
    logDirectories,
    advertisedHost: interBrokerListener.advertisedHost,
    brokerRack: options.brokerRack ?? null,
    brokers: resolveBrokerMembership(options, nodeId, interBrokerListener, brokerListeners),
    brokerListeners,
    controllerListeners,
    interBrokerListenerName,
  };
}

function createControllerListenerSettings(
  listener: KafkaBrokerListenerOptions,
  options: KafkaBrokerServerOptions,
): KafkaBrokerListenerSettings {
  const name = normalizeKafkaListenerName(listener.name);
  const bindHost = listener.host ?? options.controllerBindHost ?? '127.0.0.1';
  const bindPort = listener.port ?? 0;
  const advertisedHost = listener.advertisedHost ?? options.advertisedHost ??
    (isWildcardNetworkHost(bindHost) ? '127.0.0.1' : bindHost);
  const advertisedPort = listener.advertisedPort ?? (bindPort === 0 ? undefined : bindPort);
  if (isWildcardNetworkHost(advertisedHost)) {
    throw new KafkaProtocolError(`Kafka controller listener ${name} cannot advertise a wildcard host`);
  }
  return {
    name,
    bindHost,
    bindPort,
    advertisedHost,
    ...(advertisedPort === undefined ? {} : { advertisedPort }),
    ...resolveListenerSecuritySettings(listener, options),
  };
}

function resolveLogDirectories(options: KafkaBrokerServerOptions): readonly string[] {
  if (options.logDirectories !== undefined && (!Array.isArray(options.logDirectories) ||
    options.logDirectories.length > 999 || options.logDirectories.some((directory) =>
      typeof directory !== 'string' || directory.length === 0))) {
    throw new KafkaProtocolError('Kafka log directories must be a list of non-empty paths');
  }
  const configuredLogDirectories = [options.logDirectory, ...(options.logDirectories ?? [])];
  if (configuredLogDirectories.length > 1_000 || configuredLogDirectories.some((directory) =>
    typeof directory !== 'string' || directory.length === 0)) {
    throw new KafkaProtocolError('Kafka log directories must be a list of non-empty paths');
  }
  const logDirectories = configuredLogDirectories.map((directory) => resolve(directory));
  if (new Set(logDirectories).size !== logDirectories.length) {
    throw new KafkaProtocolError('Kafka log directories must not repeat a path');
  }
  return logDirectories;
}

function validateListenerOptions(listenerOptions: readonly KafkaBrokerListenerOptions[]): void {
  if (!Array.isArray(listenerOptions) || listenerOptions.length === 0 || listenerOptions.length > 64) {
    throw new KafkaProtocolError('Kafka broker listeners must contain between 1 and 64 entries');
  }
}

function createBrokerListenerSettings(
  listener: KafkaBrokerListenerOptions,
  options: KafkaBrokerServerOptions,
  localBroker: (KafkaBrokerServerAddress & { readonly nodeId: number }) | undefined,
  interBrokerListenerName: string,
): KafkaBrokerListenerSettings {
  return {
    ...resolveListenerAddressSettings(listener, options, localBroker, interBrokerListenerName),
    ...resolveListenerSecuritySettings(listener, options),
  };
}

function resolveListenerAddressSettings(
  listener: KafkaBrokerListenerOptions,
  options: KafkaBrokerServerOptions,
  localBroker: (KafkaBrokerServerAddress & { readonly nodeId: number }) | undefined,
  interBrokerListenerName: string,
): Pick<KafkaBrokerListenerSettings, 'name' | 'bindHost' | 'bindPort' | 'advertisedHost' | 'advertisedPort'> {
  const name = normalizeKafkaListenerName(listener.name);
  const registeredEndpoint = localBroker?.listeners?.find((endpoint) =>
    normalizeKafkaListenerName(endpoint.name) === name);
  const bindHost = listener.host ?? options.host ?? '127.0.0.1';
  const bindPort = listener.port ?? options.port ?? defaultPort;
  const advertisedHost = listener.advertisedHost ?? options.advertisedHost ?? registeredEndpoint?.host ??
    (interBrokerListenerName === name ? localBroker?.host : undefined) ??
    (isWildcardNetworkHost(bindHost) ? '127.0.0.1' : bindHost);
  const advertisedPort = listener.advertisedPort ?? options.advertisedPort ?? registeredEndpoint?.port ??
    (interBrokerListenerName === name ? localBroker?.port : undefined) ?? (bindPort === 0 ? undefined : bindPort);
  if (isWildcardNetworkHost(advertisedHost)) {
    throw new KafkaProtocolError(`Kafka listener ${name} cannot advertise a wildcard host`);
  }
  return {
    name,
    bindHost,
    bindPort,
    advertisedHost,
    ...(advertisedPort === undefined ? {} : { advertisedPort }),
  };
}

function resolveListenerSecuritySettings(
  listener: KafkaBrokerListenerOptions,
  options: KafkaBrokerServerOptions,
): Pick<KafkaBrokerListenerSettings, 'securityProtocolName' | 'securityProtocol' | 'tls' | 'saslMechanisms' | 'tlsClientPrincipalMapper'> {
  const tls = listener.tls ?? defaultListenerTls(listener, options);
  const saslMechanisms = listener.saslMechanisms ?? defaultListenerSaslMechanisms(listener, options) ?? [];
  if (new Set(saslMechanisms).size !== saslMechanisms.length) {
    throw new KafkaProtocolError(
      'Kafka SASL mechanisms must be unique SCRAM-SHA-256, SCRAM-SHA-512, PLAIN, OAUTHBEARER, or GSSAPI values',
    );
  }
  const securityProtocolName = listener.securityProtocol ?? inferredListenerSecurityProtocol(tls, saslMechanisms);
  validateListenerSecurityProtocol(listener.name, securityProtocolName, tls, saslMechanisms);
  return {
    securityProtocolName,
    securityProtocol: listenerSecurityProtocolId(securityProtocolName),
    ...(tls === undefined ? {} : { tls }),
    saslMechanisms: [...saslMechanisms],
    ...(listener.tlsClientPrincipalMapper === undefined ? {} : { tlsClientPrincipalMapper: listener.tlsClientPrincipalMapper }),
  };
}

function defaultListenerTls(
  listener: KafkaBrokerListenerOptions,
  options: KafkaBrokerServerOptions,
): KafkaBrokerListenerOptions['tls'] {
  if (listener.securityProtocol === 'PLAINTEXT' || listener.securityProtocol === 'SASL_PLAINTEXT') {
    return undefined;
  }
  return options.tls;
}

function defaultListenerSaslMechanisms(
  listener: KafkaBrokerListenerOptions,
  options: KafkaBrokerServerOptions,
): KafkaBrokerListenerOptions['saslMechanisms'] {
  if (listener.securityProtocol === 'PLAINTEXT' || listener.securityProtocol === 'SSL') {
    return [];
  }
  return options.saslMechanisms ?? [];
}

function validateListenerSecurityProtocol(
  name: string,
  protocol: KafkaBrokerListenerSecurityProtocol,
  tls: KafkaBrokerListenerOptions['tls'],
  saslMechanisms: KafkaBrokerListenerOptions['saslMechanisms'],
): void {
  const usesSasl = protocol === 'SASL_PLAINTEXT' || protocol === 'SASL_SSL';
  const usesTls = protocol === 'SSL' || protocol === 'SASL_SSL';
  if (usesTls !== (tls !== undefined) || usesSasl !== ((saslMechanisms?.length ?? 0) > 0)) {
    throw new KafkaProtocolError(
      `Kafka listener ${name} security protocol ${protocol} does not match its TLS and SASL settings`,
    );
  }
}

function validateBrokerListeners(brokerListeners: readonly KafkaBrokerListenerSettings[]): void {
  if (new Set(brokerListeners.map(({ name }) => name)).size !== brokerListeners.length) {
    throw new KafkaProtocolError('Kafka broker listener names must be unique');
  }
  for (const listener of brokerListeners) {
    if (listener.bindHost.length === 0 || listener.advertisedHost.length === 0 ||
      !Number.isSafeInteger(listener.bindPort) || listener.bindPort < 0 || listener.bindPort > 65535 ||
      (listener.advertisedPort !== undefined && (!Number.isSafeInteger(listener.advertisedPort) ||
        listener.advertisedPort < 1 || listener.advertisedPort > 65535))) {
      throw new KafkaProtocolError(`Kafka listener ${listener.name} has an invalid address`);
    }
  }
  validateUniqueListenerBindings(brokerListeners);
}

function validateUniqueListenerBindings(brokerListeners: readonly KafkaBrokerListenerSettings[]): void {
  for (let index = 0; index < brokerListeners.length; index += 1) {
    const listener = brokerListeners[index];
    if (!listener || listener.bindPort === 0) {
      continue;
    }
    const overlaps = brokerListeners.slice(index + 1).some((candidate) =>
      candidate.bindPort === listener.bindPort && candidate.bindPort !== 0 &&
      (candidate.bindHost === listener.bindHost || isWildcardNetworkHost(candidate.bindHost) ||
        isWildcardNetworkHost(listener.bindHost)));
    if (overlaps) {
      throw new KafkaProtocolError(
        `Kafka broker listeners cannot share the same bound port ${listener.bindPort}`,
      );
    }
  }
}

function resolveBrokerMembership(
  options: KafkaBrokerServerOptions,
  nodeId: number,
  interBrokerListener: KafkaBrokerListenerSettings,
  brokerListeners: readonly KafkaBrokerListenerSettings[],
): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[] {
  const localEndpoints = brokerListeners.map((listener) => ({
    name: listener.name,
    host: listener.advertisedHost,
    port: listener.advertisedPort ?? listener.bindPort,
    securityProtocol: listener.securityProtocol,
  }));
  const localAdvertisedPort = interBrokerListener.advertisedPort ?? interBrokerListener.bindPort;
  const defaultBroker = {
    nodeId,
    host: interBrokerListener.advertisedHost,
    port: localAdvertisedPort,
    listeners: localEndpoints,
    ...(options.brokerRack === undefined ? {} : { rack: options.brokerRack }),
  };
  return (options.brokers ?? [defaultBroker]).map((configuredBroker) => {
    const broker = configuredBroker.nodeId === nodeId && options.brokerRack !== undefined
      ? { ...configuredBroker, rack: options.brokerRack }
      : configuredBroker;
    const isLocalBroker = broker.nodeId === nodeId;
    const interBrokerEndpoint = broker.listeners?.find((endpoint) =>
      normalizeKafkaListenerName(endpoint.name) === interBrokerListener.name);
    if (!isLocalBroker && broker.listeners === undefined) {
      return broker;
    }
    if (isLocalBroker) {
      return {
        ...broker,
        host: interBrokerListener.advertisedHost,
        port: localAdvertisedPort,
        listeners: localEndpoints,
      };
    }
    return interBrokerEndpoint === undefined
      ? broker
      : { ...broker, host: interBrokerEndpoint.host, port: interBrokerEndpoint.port };
  });
}

function normalizeKafkaListenerName(name: string): string {
  const normalized = name.trim().toUpperCase();
  if (!/^[A-Z][A-Z0-9_-]*$/.test(normalized)) {
    throw new KafkaProtocolError(`Kafka listener name '${name}' is invalid`);
  }
  return normalized;
}

function inferredListenerSecurityProtocol(
  tls: KafkaBrokerListenerOptions['tls'],
  saslMechanisms: KafkaBrokerListenerOptions['saslMechanisms'],
): KafkaBrokerListenerSecurityProtocol {
  const usesSasl = saslMechanisms !== undefined && saslMechanisms.length > 0;
  if (tls !== undefined) {
    return usesSasl ? 'SASL_SSL' : 'SSL';
  }
  return usesSasl ? 'SASL_PLAINTEXT' : 'PLAINTEXT';
}

function listenerSecurityProtocolId(protocol: KafkaBrokerListenerSecurityProtocol): number {
  switch (protocol) {
    case 'PLAINTEXT': return 0;
    case 'SSL': return 1;
    case 'SASL_PLAINTEXT': return 2;
    case 'SASL_SSL': return 3;
  }
}

function createTopicSettings(options: KafkaBrokerServerOptions, brokerCount: number): SettingsFor<
  'autoCreateTopics' | 'defaultPartitions' | 'defaultReplicationFactor' | 'offsetsTopicReplicationFactor' | 'offsetsTopicPartitions' | 'transactionStateTopicPartitions' |
  'minInSyncReplicas' | 'replicaLagTimeMaxMs'
> {
  return {
    autoCreateTopics: options.autoCreateTopics ?? true,
    defaultPartitions: options.defaultPartitions ?? 1,
    defaultReplicationFactor: options.defaultReplicationFactor ?? 1,
    offsetsTopicReplicationFactor: options.offsetsTopicReplicationFactor ?? Math.min(3, brokerCount),
    offsetsTopicPartitions: options.offsetsTopicPartitions ?? 50,
    transactionStateTopicPartitions: options.transactionStateTopicPartitions ?? 50,
    minInSyncReplicas: options.minInSyncReplicas ?? 1,
    replicaLagTimeMaxMs: options.replicaLagTimeMaxMs ?? defaultReplicaLagTimeMaxMs,
  };
}

function createFetchSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'replicaSelector' | 'numReplicaFetchers' | 'replicaFetchMaxBytes' | 'replicaFetchResponseMaxBytes' |
  'replicaFetchMinBytes' | 'replicaFetchWaitMaxMs' | 'replicaFetchBackoffMs' | 'replicaSocketTimeoutMs'
> {
  return {
    replicaSelector: options.replicaSelector ?? 'leader',
    numReplicaFetchers: options.numReplicaFetchers ?? defaultNumReplicaFetchers,
    replicaFetchMaxBytes: options.replicaFetchMaxBytes ?? defaultReplicaFetchMaxBytes,
    replicaFetchResponseMaxBytes: options.replicaFetchResponseMaxBytes ?? defaultReplicaFetchResponseMaxBytes,
    replicaFetchMinBytes: options.replicaFetchMinBytes ?? defaultReplicaFetchMinBytes,
    replicaFetchWaitMaxMs: options.replicaFetchWaitMaxMs ?? defaultReplicaFetchWaitMaxMs,
    replicaFetchBackoffMs: options.replicaFetchBackoffMs ?? defaultReplicaFetchBackoffMs,
    replicaSocketTimeoutMs: options.replicaSocketTimeoutMs ?? defaultReplicaSocketTimeoutMs,
  };
}

function createLeaderRebalanceSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'autoLeaderRebalanceEnable' | 'leaderImbalanceCheckIntervalSeconds'
> {
  return {
    autoLeaderRebalanceEnable: options.autoLeaderRebalanceEnable ?? true,
    leaderImbalanceCheckIntervalSeconds: options.leaderImbalanceCheckIntervalSeconds ?? 300,
  };
}

function createBrokerShutdownSettings(options: KafkaBrokerServerOptions): SettingsFor<'controlledShutdownEnable'> {
  return { controlledShutdownEnable: options.controlledShutdownEnable ?? true };
}

function createLogFlushSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'logFlushSchedulerIntervalMs' | 'logFlushIntervalMessages' | 'logFlushIntervalMs'
> {
  const schedulerIntervalMs = options.logFlushSchedulerIntervalMs ?? 0x7fff_ffff_ffff_ffffn;
  return {
    logFlushSchedulerIntervalMs: schedulerIntervalMs,
    logFlushIntervalMessages: options.logFlushIntervalMessages ?? 0x7fff_ffff_ffff_ffffn,
    logFlushIntervalMs: options.logFlushIntervalMs ?? schedulerIntervalMs,
  };
}

export function kafkaLogFlushManagerOptions(
  options: KafkaBrokerServerOptions,
  settings: KafkaBrokerServerSettings,
): Pick<KafkaBrokerLogFlushOptions, 'logFlushSchedulerIntervalMs'> &
  Partial<Pick<KafkaBrokerLogFlushOptions, 'logFlushIntervalMessages' | 'logFlushIntervalMs'>> {
  return {
    logFlushSchedulerIntervalMs: settings.logFlushSchedulerIntervalMs,
    ...(options.logFlushIntervalMessages === undefined ? {} : {
      logFlushIntervalMessages: settings.logFlushIntervalMessages,
    }),
    ...(options.logFlushIntervalMs === undefined ? {} : {
      logFlushIntervalMs: settings.logFlushIntervalMs,
    }),
  };
}

export function kafkaLeaderRebalanceControllerOptions(settings: KafkaBrokerServerSettings) {
  return {
    autoLeaderRebalanceEnabled: settings.autoLeaderRebalanceEnable,
    leaderImbalanceCheckIntervalMs: settings.leaderImbalanceCheckIntervalSeconds * 1_000,
  };
}

export function kafkaReplicaFetchManagerOptions(settings: KafkaBrokerServerSettings): Pick<
  KafkaReplicaManagerOptions,
  'numReplicaFetchers' | 'replicaFetchMaxBytes' | 'replicaFetchResponseMaxBytes' |
  'replicaFetchMinBytes' | 'replicaFetchWaitMaxMs' | 'replicaFetchBackoffMs' | 'replicaSocketTimeoutMs'
> {
  return {
    numReplicaFetchers: settings.numReplicaFetchers,
    replicaFetchMaxBytes: settings.replicaFetchMaxBytes,
    replicaFetchResponseMaxBytes: settings.replicaFetchResponseMaxBytes,
    replicaFetchMinBytes: settings.replicaFetchMinBytes,
    replicaFetchWaitMaxMs: settings.replicaFetchWaitMaxMs,
    replicaFetchBackoffMs: settings.replicaFetchBackoffMs,
    replicaSocketTimeoutMs: settings.replicaSocketTimeoutMs,
  };
}

function createRequestSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'maxRequestBytes' | 'maxUnauthenticatedRequestBytes' | 'maxBufferedRequestBytes' |
  'maxBufferedRequestBytesPerIp' | 'maxBufferedResponseBytes' | 'maxResponseBytes' |
  'maxBufferedResponseBytesPerIp' | 'maxBatchBytes' | 'messageMaxBytes'
> {
  const maxRequestBytes = options.maxRequestBytes ?? defaultMaxRequestBytes;
  const maxUnauthenticatedRequestBytes = options.maxUnauthenticatedRequestBytes ??
    Math.min(defaultMaxUnauthenticatedRequestBytes, maxRequestBytes);
  const maxBufferedRequestBytes = options.maxBufferedRequestBytes ?? defaultMaxBufferedRequestBytes;
  const maxBufferedRequestBytesPerIp = options.maxBufferedRequestBytesPerIp ??
    defaultPerIpRequestBufferBytes(maxBufferedRequestBytes, maxRequestBytes);
  const maxBufferedResponseBytes = options.maxBufferedResponseBytes ?? defaultMaxBufferedResponseBytes;
  const maxResponseBytes = options.maxResponseBytes ?? defaultMaxResponseBytes;
  const maxBufferedResponseBytesPerIp = options.maxBufferedResponseBytesPerIp ??
    defaultPerIpResponseBufferBytes(maxBufferedResponseBytes, Math.min(maxResponseBytes, defaultEncodedResponseBytes) * 2);
  const maxBatchBytes = defaultMaxRequestBytes;
  const messageMaxBytes = options.maxBatchBytes ?? defaultKafkaMessageMaxBytes;
  return {
    maxRequestBytes,
    maxUnauthenticatedRequestBytes,
    maxBufferedRequestBytes,
    maxBufferedRequestBytesPerIp,
    maxBufferedResponseBytes,
    maxResponseBytes,
    maxBufferedResponseBytesPerIp,
    maxBatchBytes,
    messageMaxBytes,
  };
}

function createConnectionSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'maxConnections' | 'maxConnectionsPerIp' | 'connectionsMaxIdleMs' | 'connectionsMaxReauthMs' |
  'requestReceiveTimeoutMs' | 'responseWriteTimeoutMs'
> {
  return {
    maxConnections: options.maxConnections ?? defaultMaxConnections,
    maxConnectionsPerIp: options.maxConnectionsPerIp ?? defaultMaxConnectionsPerIp,
    connectionsMaxIdleMs: options.connectionsMaxIdleMs ?? defaultConnectionsMaxIdleMs,
    connectionsMaxReauthMs: options.connectionsMaxReauthMs ?? 0,
    requestReceiveTimeoutMs: options.requestReceiveTimeoutMs ?? defaultRequestReceiveTimeoutMs,
    responseWriteTimeoutMs: options.responseWriteTimeoutMs ?? defaultResponseWriteTimeoutMs,
  };
}

function createStorageSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'producerIdExpirationMs' | 'maxTransactionTimeoutMs' | 'transaction2PcEnabled' |
  'transactionPartitionVerificationEnabled' | 'logSegmentBytes' |
  'maxDecompressedMessageBytes' |
  'logIndexIntervalBytes' | 'logIndexSizeMaxBytes' | 'logSegmentMs' | 'logSegmentJitterMs' |
  'logRetentionMs' | 'logRetentionBytes' | 'logLocalRetentionMs' | 'logLocalRetentionBytes' |
  'logRemoteCopyLagMs' | 'logRemoteCopyLagBytes' | 'logMessageTimestampType' |
  'logMessageTimestampBeforeMaxMs' | 'logMessageTimestampAfterMaxMs' |
  'logRetentionCheckIntervalMs' | 'logAppendSyncIntervalMs' |
  'replicaHighWatermarkCheckpointIntervalMs' |
  'logFlushSchedulerIntervalMs' | 'logFlushIntervalMessages' | 'logFlushIntervalMs'
> {
  return {
    producerIdExpirationMs: options.producerIdExpirationMs ?? 86_400_000,
    maxTransactionTimeoutMs: options.maxTransactionTimeoutMs ?? 900_000,
    transaction2PcEnabled: options.transaction2PcEnabled ?? false,
    transactionPartitionVerificationEnabled: options.transactionPartitionVerificationEnabled ?? true,
    logSegmentBytes: options.logSegmentBytes ?? 1024 * 1024 * 1024,
    maxDecompressedMessageBytes: options.maxDecompressedMessageBytes ?? defaultKafkaMaxDecompressedMessageBytes,
    logIndexIntervalBytes: options.logIndexIntervalBytes ?? 4096,
    logIndexSizeMaxBytes: options.logIndexSizeMaxBytes ?? 10 * 1024 * 1024,
    logSegmentMs: options.logSegmentMs ?? 604_800_000n,
    logSegmentJitterMs: options.logSegmentJitterMs ?? 0n,
    logRetentionMs: options.logRetentionMs ?? 604_800_000n,
    logRetentionBytes: options.logRetentionBytes ?? -1n,
    logLocalRetentionMs: options.logLocalRetentionMs ?? -2n,
    logLocalRetentionBytes: options.logLocalRetentionBytes ?? -2n,
    logRemoteCopyLagMs: options.logRemoteCopyLagMs ?? 0n,
    logRemoteCopyLagBytes: options.logRemoteCopyLagBytes ?? -1n,
    logMessageTimestampType: options.logMessageTimestampType ?? 'CreateTime',
    logMessageTimestampBeforeMaxMs: options.logMessageTimestampBeforeMaxMs ?? 0x7fff_ffff_ffff_ffffn,
    logMessageTimestampAfterMaxMs: options.logMessageTimestampAfterMaxMs ?? 3_600_000n,
    logRetentionCheckIntervalMs: options.logRetentionCheckIntervalMs ?? 300_000,
    replicaHighWatermarkCheckpointIntervalMs: options.replicaHighWatermarkCheckpointIntervalMs ??
      defaultReplicaHighWatermarkCheckpointIntervalMs,
    logAppendSyncIntervalMs: options.logAppendSyncIntervalMs ?? 1,
    ...createLogFlushSettings(options),
  };
}

function createShareCoordinatorSettings(options: KafkaBrokerServerOptions): SettingsFor<
  'shareCoordinatorSnapshotUpdateRecordsPerSnapshot' | 'shareCoordinatorStateTopicPruneIntervalMs' |
  'shareCoordinatorColdPartitionSnapshotIntervalMs' | 'shareCoordinatorWriteTimeoutMs' |
  'groupShareDeliveryCountLimit' | 'groupShareRecordLockDurationMs' |
  'groupSharePartitionMaxRecordLocks' | 'groupShareMaxSessions'
> {
  return {
    shareCoordinatorSnapshotUpdateRecordsPerSnapshot: options.shareCoordinatorSnapshotUpdateRecordsPerSnapshot ??
      defaultShareStateSnapshotUpdateRecordsPerSnapshot,
    shareCoordinatorStateTopicPruneIntervalMs: options.shareCoordinatorStateTopicPruneIntervalMs ??
      defaultShareStateTopicPruneIntervalMs,
    shareCoordinatorColdPartitionSnapshotIntervalMs: options.shareCoordinatorColdPartitionSnapshotIntervalMs ??
      defaultShareStateColdPartitionSnapshotIntervalMs,
    shareCoordinatorWriteTimeoutMs: options.shareCoordinatorWriteTimeoutMs ?? defaultShareStateWriteTimeoutMs,
    groupShareDeliveryCountLimit: options.groupShareDeliveryCountLimit ?? 5,
    groupShareRecordLockDurationMs: options.groupShareRecordLockDurationMs ?? 30_000,
    groupSharePartitionMaxRecordLocks: options.groupSharePartitionMaxRecordLocks ?? 2_000,
    groupShareMaxSessions: options.groupShareMaxSessions ?? 2_000,
  };
}

function createSecuritySettings(
  options: KafkaBrokerServerOptions,
  networkSettings: Pick<KafkaBrokerServerSettings,
    'brokerListeners' | 'controllerListeners' | 'interBrokerListenerName'>,
): SettingsFor<
  'brokerTls' | 'controllerTls' | 'saslMechanisms' | 'delegationTokenSecretKey' |
  'delegationTokenMaxLifetimeMs' | 'delegationTokenExpiryTimeMs' | 'delegationTokenExpiryCheckIntervalMs'
> {
  const interBrokerListener = networkSettings.brokerListeners.find(({ name }) =>
    name === networkSettings.interBrokerListenerName);
  const controllerListener = networkSettings.controllerListeners[0];
  return {
    brokerTls: clientTlsOptions(interBrokerListener?.tls),
    controllerTls: clientTlsOptions(controllerListener?.tls ?? options.controllerTls ?? options.tls),
    saslMechanisms: [...new Set([
      ...networkSettings.brokerListeners.flatMap(({ saslMechanisms }) => saslMechanisms),
      ...networkSettings.controllerListeners.flatMap(({ saslMechanisms }) => saslMechanisms),
    ])],
    delegationTokenSecretKey: options.delegationTokenSecretKey || undefined,
    delegationTokenMaxLifetimeMs: options.delegationTokenMaxLifetimeMs ?? defaultDelegationTokenMaxLifetimeMs,
    delegationTokenExpiryTimeMs: options.delegationTokenExpiryTimeMs ?? defaultDelegationTokenExpiryTimeMs,
    delegationTokenExpiryCheckIntervalMs: options.delegationTokenExpiryCheckIntervalMs ??
      defaultDelegationTokenExpiryCheckIntervalMs,
  };
}

export function createKafkaBrokerServerSettings(options: KafkaBrokerServerOptions): KafkaBrokerServerSettings {
  const networkSettings = createNetworkSettings(options);
  const fetchSettings = createFetchSettings(options);
  const topicSettings = createTopicSettings(options, networkSettings.brokers.length);
  const requestSettings = createRequestSettings(options);
  const connectionSettings = createConnectionSettings(options);
  const storageSettings = createStorageSettings(options);
  const shareCoordinatorSettings = createShareCoordinatorSettings(options);
  for (const listener of networkSettings.brokerListeners) {
    validateServerTlsOptions(`Kafka broker listener ${listener.name}`, listener.tls);
  }
  for (const listener of networkSettings.controllerListeners) {
    validateServerTlsOptions(`Kafka controller listener ${listener.name}`, listener.tls);
  }
  validateServerTlsOptions('Kafka controller', options.controllerTls);
  return {
    ...createProcessRoleSettings(options),
    ...networkSettings,
    ...fetchSettings,
    ...createLeaderRebalanceSettings(options),
    ...createBrokerShutdownSettings(options),
    ...topicSettings,
    ...requestSettings,
    ...connectionSettings,
    ...storageSettings,
    ...shareCoordinatorSettings,
    ...createSecuritySettings(options, networkSettings),
  };
}



export function validateKafkaBrokerHostAndDefaults(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (typeof options.logDirectory !== 'string' || options.logDirectory.length === 0) {
      throw new KafkaProtocolError('Kafka log directory must not be empty');
    }
if (settings.host.length === 0 || settings.advertisedHost.length === 0 || settings.controllerBindHost.length === 0 ||
      settings.brokerListeners.some((listener) => listener.bindHost.length === 0 || listener.advertisedHost.length === 0)) {
      throw new KafkaProtocolError('Kafka listener host names must not be empty');
    }
if (!Number.isSafeInteger(settings.port) || settings.port < 0 || settings.port > 65535) {
      throw new KafkaProtocolError('Kafka broker port must be between 0 and 65535');
    }
if (!Number.isSafeInteger(settings.nodeId) || settings.nodeId < 0 || settings.nodeId > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka broker node ID must be a non-negative INT32');
    }
if (settings.brokerRack !== null && (typeof settings.brokerRack !== 'string' || settings.brokerRack.length === 0)) {
      throw new KafkaProtocolError('Kafka broker rack must be a non-empty string');
    }
if (settings.replicaSelector !== 'leader' && settings.replicaSelector !== 'rack-aware') {
      throw new KafkaProtocolError('Kafka replica selector must be leader or rack-aware');
    }
if (!Number.isSafeInteger(settings.defaultPartitions) || settings.defaultPartitions < 1 ||
      settings.defaultPartitions > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka default partition count must be a positive INT32');
    }
if (!Number.isSafeInteger(settings.minInSyncReplicas) || settings.minInSyncReplicas < 1 ||
      settings.minInSyncReplicas > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka minimum in-sync replica count must be a positive INT32');
    }
}

export function validateKafkaBrokerMembership(settings: KafkaBrokerServerSettings): void {
if (settings.brokers.length === 0 || new Set(settings.brokers.map(({ nodeId }) => nodeId)).size !== settings.brokers.length ||
      !settings.brokers.some(({ nodeId }) => nodeId === settings.nodeId)) {
      throw new KafkaProtocolError('Kafka broker membership must contain unique IDs and include this node');
    }
for (const broker of settings.brokers) {
      if (!Number.isSafeInteger(broker.nodeId) || broker.nodeId < 0 || broker.nodeId > 0x7fff_ffff ||
        typeof broker.host !== 'string' || broker.host.length === 0 ||
        !Number.isSafeInteger(broker.port) || broker.port < (broker.nodeId === settings.nodeId ? 0 : 1) ||
        broker.port > 65535 ||
        (broker.rack !== undefined && broker.rack !== null && typeof broker.rack !== 'string')) {
        throw new KafkaProtocolError('Kafka broker membership contains an invalid node address');
      }
    }
if (new Set(settings.brokers.map((broker) => `${broker.host}\u0000${broker.port}`)).size !== settings.brokers.length) {
      throw new KafkaProtocolError('Kafka broker membership repeats a listener address');
    }
if (!Number.isSafeInteger(settings.defaultReplicationFactor) || settings.defaultReplicationFactor < 1 ||
      settings.defaultReplicationFactor > settings.brokers.length) {
      throw new KafkaProtocolError('Kafka default replication factor must fit the configured broker set');
    }
validateInternalTopicPartitionCounts(settings);
if (!Number.isSafeInteger(settings.offsetsTopicReplicationFactor) || settings.offsetsTopicReplicationFactor < 1 ||
      settings.offsetsTopicReplicationFactor > settings.brokers.length) {
      throw new KafkaProtocolError('Kafka offsets topic replication factor must fit the configured broker set');
    }
}

export function validateKafkaBrokerAddress(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
  validateKafkaBrokerHostAndDefaults(options, settings);
  if (settings.processRoles.includes('broker')) {
    validateKafkaBrokerMembership(settings);
  }
}

export function validateKafkaTransactionSettings(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (!Number.isSafeInteger(settings.replicaLagTimeMaxMs) || settings.replicaLagTimeMaxMs < 1) {
      throw new KafkaProtocolError('Kafka replica lag time max must be a positive safe integer');
    }
if (!Number.isSafeInteger(settings.maxTransactionTimeoutMs) || settings.maxTransactionTimeoutMs < 1 ||
      settings.maxTransactionTimeoutMs > 0x7fff_ffff || typeof settings.transaction2PcEnabled !== 'boolean') {
      throw new KafkaProtocolError('Kafka transaction coordinator options contain invalid values');
    }
if (typeof settings.transactionPartitionVerificationEnabled !== 'boolean') {
      throw new KafkaProtocolError('Kafka transaction partition verification setting must be a boolean');
    }
if ((settings.delegationTokenSecretKey !== undefined && typeof settings.delegationTokenSecretKey !== 'string') ||
      !Number.isSafeInteger(settings.delegationTokenMaxLifetimeMs) || settings.delegationTokenMaxLifetimeMs < 1 ||
      !Number.isSafeInteger(settings.delegationTokenExpiryTimeMs) || settings.delegationTokenExpiryTimeMs < 1 ||
      !Number.isSafeInteger(settings.delegationTokenExpiryCheckIntervalMs) ||
      settings.delegationTokenExpiryCheckIntervalMs < 1 || settings.delegationTokenExpiryCheckIntervalMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka delegation token settings contain invalid values');
    }
if (new Set(settings.saslMechanisms).size !== settings.saslMechanisms.length ||
      settings.saslMechanisms.some((mechanism) => mechanism !== 'SCRAM-SHA-256' &&
        mechanism !== 'SCRAM-SHA-512' && mechanism !== 'PLAIN' && mechanism !== 'OAUTHBEARER' &&
        mechanism !== 'GSSAPI')) {
      throw new KafkaProtocolError(
        'Kafka SASL mechanisms must be unique SCRAM-SHA-256, SCRAM-SHA-512, PLAIN, OAUTHBEARER, or GSSAPI values',
      );
    }
}

export function validateKafkaSaslAuthenticators(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (options.plainSaslAuthenticator !== undefined && typeof options.plainSaslAuthenticator !== 'function') {
      throw new KafkaProtocolError('Kafka PLAIN SASL authenticator must be a function');
    }
if (options.oauthBearerAuthenticator !== undefined && typeof options.oauthBearerAuthenticator !== 'function') {
      throw new KafkaProtocolError('Kafka OAUTHBEARER authenticator must be a function');
    }
if (options.gssapiAuthenticator !== undefined && typeof options.gssapiAuthenticator !== 'function') {
      throw new KafkaProtocolError('Kafka GSSAPI authenticator must be a function');
    }
for (const listener of [...settings.brokerListeners, ...settings.controllerListeners]) {
      if (listener.saslMechanisms.includes('PLAIN')) {
        if (options.plainSaslAuthenticator === undefined) {
          throw new KafkaProtocolError(
            `Kafka PLAIN SASL listener ${listener.name} requires a plainSaslAuthenticator callback`,
          );
        }
        if (listener.tls === undefined) {
          throw new KafkaProtocolError(`Kafka PLAIN SASL listener ${listener.name} requires TLS`);
        }
      }
      if (listener.saslMechanisms.includes('OAUTHBEARER')) {
        if (options.oauthBearerAuthenticator === undefined) {
          throw new KafkaProtocolError(
            `Kafka OAUTHBEARER listener ${listener.name} requires an oauthBearerAuthenticator callback`,
          );
        }
        if (listener.tls === undefined) {
          throw new KafkaProtocolError(`Kafka OAUTHBEARER listener ${listener.name} requires TLS`);
        }
      }
    }
}

export function validateKafkaListenerSecurity(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
  validateGlobalTlsPrincipalMapper(options, settings);
  validateBrokerListenerPrincipalMappers(options, settings);
  for (const listener of settings.controllerListeners) {
    const principalMapper = listener.tlsClientPrincipalMapper ?? options.controllerTlsClientPrincipalMapper;
    if (principalMapper !== undefined) {
      validateListenerPrincipalMapper(listener);
    }
  }
  validateControllerTlsPrincipalMapper(options, settings.controllerListeners[0]?.tls ?? options.controllerTls ?? options.tls);
  validateControllerListenerTls(options, settings);
}

function validateGlobalTlsPrincipalMapper(
  options: KafkaBrokerServerOptions,
  settings: KafkaBrokerServerSettings,
): void {
  if (options.tlsClientPrincipalMapper === undefined) {
    return;
  }
  if (options.tls === undefined || options.tls.requestCert !== true || options.tls.rejectUnauthorized === false) {
    throw new KafkaProtocolError(
      'Kafka TLS client principal mapping requires broker TLS with verified client certificates',
    );
  }
  if (settings.saslMechanisms.length > 0) {
    throw new KafkaProtocolError('Kafka TLS client principal mapping requires SASL mechanisms to be disabled');
  }
}

function validateBrokerListenerPrincipalMappers(
  options: KafkaBrokerServerOptions,
  settings: KafkaBrokerServerSettings,
): void {
  for (const listener of settings.brokerListeners) {
    const principalMapper = listener.tlsClientPrincipalMapper ?? options.tlsClientPrincipalMapper;
    if (principalMapper !== undefined) {
      validateListenerPrincipalMapper(listener);
    }
    const verifiedClientCertificateIdentity = listener.tls?.requestCert === true &&
      listener.tls.rejectUnauthorized !== false;
    if (settings.processRoles.includes('broker') && !isLoopbackBindHost(listener.bindHost) &&
      listener.saslMechanisms.length === 0 && !verifiedClientCertificateIdentity && principalMapper === undefined) {
      throw new KafkaProtocolError(
        `Kafka broker listener ${listener.name} requires SASL or verified client certificate identity for non-loopback access`,
      );
    }
  }
}

function validateListenerPrincipalMapper(listener: KafkaBrokerListenerSettings): void {
  if (listener.tls === undefined || listener.tls.requestCert !== true || listener.tls.rejectUnauthorized === false) {
    throw new KafkaProtocolError(
      `Kafka TLS principal mapping on listener ${listener.name} requires verified client certificates`,
    );
  }
  if (listener.saslMechanisms.length > 0) {
    throw new KafkaProtocolError(
      `Kafka TLS principal mapping on listener ${listener.name} requires SASL mechanisms to be disabled`,
    );
  }
}

function validateControllerTlsPrincipalMapper(
  options: KafkaBrokerServerOptions,
  controllerTlsOptions: KafkaBrokerServerOptions['controllerTls'],
): void {
  if (options.controllerTlsClientPrincipalMapper === undefined) {
    return;
  }
  if (controllerTlsOptions === undefined || controllerTlsOptions.requestCert !== true ||
    controllerTlsOptions.rejectUnauthorized === false || controllerTlsOptions.ca === undefined) {
    throw new KafkaProtocolError(
      'Kafka controller TLS principal mapping requires a trusted CA and verified client certificates',
    );
  }
}

function validateControllerListenerTls(
  options: KafkaBrokerServerOptions,
  settings: KafkaBrokerServerSettings,
): void {
  const hasAuthenticatedBrokerListener = settings.brokerListeners.some((listener) =>
    listener.saslMechanisms.length > 0 ||
    (listener.tls?.requestCert === true && listener.tls.rejectUnauthorized !== false) ||
    listener.tlsClientPrincipalMapper !== undefined || options.tlsClientPrincipalMapper !== undefined);
  const listeners = settings.controllerListeners.length > 0
    ? settings.controllerListeners
    : [{
      name: 'CONTROLLER',
      bindHost: settings.controllerBindHost,
      tls: options.controllerTls ?? options.tls,
      saslMechanisms: [],
    }];
  for (const listener of listeners) {
    if ((isLoopbackBindHost(listener.bindHost) && !hasAuthenticatedBrokerListener) ||
      listener.saslMechanisms.length > 0) {
      continue;
    }
    const controllerTlsOptions = listener.tls;
    if (controllerTlsOptions === undefined || controllerTlsOptions.requestCert !== true ||
      controllerTlsOptions.rejectUnauthorized === false || controllerTlsOptions.ca === undefined) {
      throw new KafkaProtocolError(
        `Kafka controller listener ${listener.name} requires mutual TLS with a trusted CA for remote access or authenticated broker configurations`,
      );
    }
  }
}

export function kafkaControllerRequiresMutualTls(
  options: KafkaBrokerServerOptions,
  settings: KafkaBrokerServerSettings,
): boolean {
  if (!settings.processRoles.includes('controller')) {
    return false;
  }
  const hasAuthenticatedBrokerListener = settings.brokerListeners.some((listener) =>
    listener.saslMechanisms.length > 0 ||
    (listener.tls?.requestCert === true && listener.tls.rejectUnauthorized !== false) ||
    listener.tlsClientPrincipalMapper !== undefined || options.tlsClientPrincipalMapper !== undefined);
  const controllerListeners = settings.controllerListeners.length > 0
    ? settings.controllerListeners
    : [{ bindHost: settings.controllerBindHost, saslMechanisms: [] }];
  return controllerListeners.some((listener) => listener.saslMechanisms.length === 0 &&
    (!isLoopbackBindHost(listener.bindHost) || hasAuthenticatedBrokerListener));
}

export function validateKafkaInterBrokerSettings(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
    const interBrokerListener = settings.brokerListeners.find(({ name }) =>
      name === settings.interBrokerListenerName);
    if (options.interBrokerSasl !== undefined) {
      const mechanism = saslMechanismName(options.interBrokerSasl.mechanism);
      if (!mechanism || !interBrokerListener?.saslMechanisms.includes(mechanism)) {
        throw new KafkaProtocolError('Kafka inter-broker SASL must use a mechanism enabled on the inter-broker listener');
      }
    }
if (options.interBrokerPrincipal !== undefined &&
      (typeof options.interBrokerPrincipal !== 'string' || options.interBrokerPrincipal.length === 0)) {
      throw new KafkaProtocolError('Kafka inter-broker principal must not be empty');
    }
if (options.interBrokerSasl?.mechanism === 'oauthbearer' && options.interBrokerPrincipal === undefined) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER inter-broker SASL requires an interBrokerPrincipal');
    }
if (interBrokerListener?.saslMechanisms.length && settings.brokers.length > 1 && options.interBrokerSasl === undefined) {
      throw new KafkaProtocolError('Kafka inter-broker SASL credentials are required when securing multiple brokers');
    }
    const controllerListener = settings.controllerListeners[0];
    const controllerSaslMechanism = options.controllerSasl === undefined
      ? undefined
      : saslMechanismName(options.controllerSasl.mechanism);
    if (options.controllerSasl !== undefined &&
      (!controllerSaslMechanism || !controllerListener?.saslMechanisms.includes(controllerSaslMechanism))) {
      throw new KafkaProtocolError(
        'Kafka controller SASL must use a mechanism enabled on the first controller listener',
      );
    }
    if (options.controllerSasl === undefined && controllerListener?.saslMechanisms.length) {
      throw new KafkaProtocolError('Kafka SASL controller listeners require controllerSasl credentials');
    }
}

export function validateKafkaRequestBudgets(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (!Number.isSafeInteger(settings.maxRequestBytes) || settings.maxRequestBytes < 1 ||
      settings.maxRequestBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka request size limit must be a positive INT32');
    }
if (!Number.isSafeInteger(settings.maxUnauthenticatedRequestBytes) || settings.maxUnauthenticatedRequestBytes < 1 ||
      settings.maxUnauthenticatedRequestBytes > settings.maxRequestBytes) {
      throw new KafkaProtocolError(
        'Kafka unauthenticated request size limit must be a positive INT32 no greater than the request size limit',
      );
    }
if (!Number.isSafeInteger(settings.maxBufferedRequestBytes) || settings.maxBufferedRequestBytes < 1 ||
      settings.maxBufferedRequestBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka aggregate buffered request limit must be a positive INT32');
    }
if (!Number.isSafeInteger(settings.maxBufferedRequestBytesPerIp) || settings.maxBufferedRequestBytesPerIp < 1 ||
      settings.maxBufferedRequestBytesPerIp > settings.maxBufferedRequestBytes) {
      throw new KafkaProtocolError(
        'Kafka per-IP buffered request limit must be a positive INT32 no greater than the aggregate limit',
      );
    }
}

export function validateKafkaResponseBudgets(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (!Number.isSafeInteger(settings.maxBufferedResponseBytes) || settings.maxBufferedResponseBytes < 1 ||
      settings.maxBufferedResponseBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka aggregate buffered response limit must be a positive INT32');
    }
if (!Number.isSafeInteger(settings.maxBufferedResponseBytesPerIp) || settings.maxBufferedResponseBytesPerIp < 1 ||
      settings.maxBufferedResponseBytesPerIp > settings.maxBufferedResponseBytes) {
      throw new KafkaProtocolError(
        'Kafka per-IP buffered response limit must be a positive INT32 no greater than the aggregate limit',
      );
    }
if (!Number.isSafeInteger(settings.maxResponseBytes) || settings.maxResponseBytes < 1 ||
      settings.maxResponseBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka response size limit must be a positive INT32');
    }
if (settings.maxBufferedResponseBytes < Math.min(settings.maxResponseBytes, defaultEncodedResponseBytes) * 2) {
      throw new KafkaProtocolError('Kafka aggregate buffered response limit must fit one maximum response');
    }
if ((options.maxBatchBytes !== undefined &&
      (!Number.isSafeInteger(options.maxBatchBytes) || options.maxBatchBytes < 61 ||
        options.maxBatchBytes > 0x7fff_ffff)) ||
      !Number.isSafeInteger(settings.maxBatchBytes) || settings.maxBatchBytes < 61 ||
      settings.maxBatchBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka record batch size limit must be between 61 and INT32_MAX');
    }
if (!Number.isSafeInteger(settings.messageMaxBytes) || settings.messageMaxBytes < 0 ||
      settings.messageMaxBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka message.max.bytes must be a non-negative INT32');
    }
if (!Number.isSafeInteger(settings.maxDecompressedMessageBytes) || settings.maxDecompressedMessageBytes < 1 ||
      settings.maxDecompressedMessageBytes > maxKafkaDecompressedMessageBytes) {
      throw new KafkaProtocolError('Kafka max.decompressed.message.bytes must be between 1 and 2147483639');
    }
}

export function validateKafkaConnectionSettings(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
if (!Number.isSafeInteger(settings.maxConnections) || settings.maxConnections < 0 ||
      settings.maxConnections > 0x7fff_ffff || !Number.isSafeInteger(settings.maxConnectionsPerIp) ||
      settings.maxConnectionsPerIp < 0 || settings.maxConnectionsPerIp > 0x7fff_ffff ||
      !Number.isSafeInteger(settings.connectionsMaxIdleMs) || settings.connectionsMaxIdleMs < 0 ||
      settings.connectionsMaxIdleMs > 0x7fff_ffff || !Number.isSafeInteger(settings.requestReceiveTimeoutMs) ||
      settings.requestReceiveTimeoutMs < 0 || settings.requestReceiveTimeoutMs > 0x7fff_ffff ||
      !Number.isSafeInteger(settings.responseWriteTimeoutMs) || settings.responseWriteTimeoutMs < 0 ||
      settings.responseWriteTimeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka connection limits must be non-negative INT32 values');
    }
if (!Number.isSafeInteger(settings.connectionsMaxReauthMs) || settings.connectionsMaxReauthMs < 0) {
      throw new KafkaProtocolError('Kafka SASL re-authentication lifetime must be a non-negative safe integer');
    }
if (options.groupInitialRebalanceDelayMs !== undefined &&
      (!Number.isSafeInteger(options.groupInitialRebalanceDelayMs) ||
        options.groupInitialRebalanceDelayMs < 0 || options.groupInitialRebalanceDelayMs > 0x7fff_ffff)) {
      throw new KafkaProtocolError('Kafka group initial rebalance delay must be a non-negative INT32');
    }
if (!Number.isSafeInteger(settings.producerIdExpirationMs) || settings.producerIdExpirationMs < 1 ||
      settings.producerIdExpirationMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka producer ID expiration must be a positive INT32');
    }
}

export function validateKafkaLogSegmentBytes(settings: KafkaBrokerServerSettings): void {
if (!Number.isSafeInteger(settings.logSegmentBytes) || settings.logSegmentBytes < 1024 * 1024 ||
      settings.logSegmentBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka log segment size must be at least 1 MiB and fit an INT32');
    }
}

function validateKafkaLogIndexSettings(settings: KafkaBrokerServerSettings): void {
  if (!Number.isSafeInteger(settings.logIndexIntervalBytes) || settings.logIndexIntervalBytes < 0 ||
      settings.logIndexIntervalBytes > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka log index interval must be a non-negative INT32');
  }
  if (!Number.isSafeInteger(settings.logIndexSizeMaxBytes) || settings.logIndexSizeMaxBytes < 4 ||
      settings.logIndexSizeMaxBytes > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka log index size must be at least 4 bytes and fit an INT32');
  }
}

function hasInvalidKafkaLogRetentionBounds(settings: KafkaBrokerServerSettings): boolean {
  const limits: readonly (readonly [bigint, bigint])[] = [
    [settings.logSegmentMs, 1n],
    [settings.logSegmentJitterMs, 0n],
    [settings.logRetentionMs, -1n],
    [settings.logRetentionBytes, -1n],
    [settings.logLocalRetentionMs, -2n],
    [settings.logLocalRetentionBytes, -2n],
    [settings.logRemoteCopyLagMs, -1n],
    [settings.logRemoteCopyLagBytes, -1n],
  ];
  return limits.some(([value, minimum]) => value < minimum || value > 0x7fff_ffff_ffff_ffffn);
}

function hasInvalidKafkaLogTimestampSettings(settings: KafkaBrokerServerSettings): boolean {
  return (settings.logMessageTimestampType !== 'CreateTime' &&
      settings.logMessageTimestampType !== 'LogAppendTime') ||
    settings.logMessageTimestampBeforeMaxMs < 0n ||
    settings.logMessageTimestampBeforeMaxMs > 0x7fff_ffff_ffff_ffffn ||
    settings.logMessageTimestampAfterMaxMs < 0n ||
    settings.logMessageTimestampAfterMaxMs > 0x7fff_ffff_ffff_ffffn;
}

function hasInvalidKafkaLogTimingSettings(settings: KafkaBrokerServerSettings): boolean {
  return !Number.isSafeInteger(settings.logRetentionCheckIntervalMs) ||
    settings.logRetentionCheckIntervalMs < 1 || settings.logRetentionCheckIntervalMs > 0x7fff_ffff ||
    !Number.isSafeInteger(settings.replicaHighWatermarkCheckpointIntervalMs) ||
    !Number.isSafeInteger(settings.logAppendSyncIntervalMs) ||
    settings.logAppendSyncIntervalMs < 0 || settings.logAppendSyncIntervalMs > 1000 ||
    settings.logFlushSchedulerIntervalMs < 0n || settings.logFlushSchedulerIntervalMs > 0x7fff_ffff_ffff_ffffn ||
    settings.logFlushIntervalMessages < 1n || settings.logFlushIntervalMessages > 0x7fff_ffff_ffff_ffffn ||
    settings.logFlushIntervalMs < 0n || settings.logFlushIntervalMs > 0x7fff_ffff_ffff_ffffn;
}

export function validateKafkaLogRetention(settings: KafkaBrokerServerSettings): void {
  if (hasInvalidKafkaLogRetentionBounds(settings) || hasInvalidKafkaLogTimingSettings(settings) ||
    hasInvalidKafkaLogTimestampSettings(settings)) {
    throw new KafkaProtocolError('Kafka log segment, retention, and timestamp settings are invalid');
  }
  const effectiveLocalRetentionMs = settings.logLocalRetentionMs === -2n
    ? settings.logRetentionMs
    : settings.logLocalRetentionMs;
  const effectiveLocalRetentionBytes = settings.logLocalRetentionBytes === -2n
    ? settings.logRetentionBytes
    : settings.logLocalRetentionBytes;
  if ((settings.logRemoteCopyLagMs > 0n && effectiveLocalRetentionMs >= 0n &&
      settings.logRemoteCopyLagMs > effectiveLocalRetentionMs) ||
    (settings.logRemoteCopyLagBytes > 0n && effectiveLocalRetentionBytes >= 0n &&
      settings.logRemoteCopyLagBytes > effectiveLocalRetentionBytes)) {
    throw new KafkaProtocolError('Kafka remote copy lag must fit within effective local retention');
  }
}

export function validateKafkaShareCoordinator(settings: KafkaBrokerServerSettings): void {
if (!Number.isSafeInteger(settings.shareCoordinatorSnapshotUpdateRecordsPerSnapshot) ||
      settings.shareCoordinatorSnapshotUpdateRecordsPerSnapshot < 0 ||
      settings.shareCoordinatorSnapshotUpdateRecordsPerSnapshot > 500 ||
      !Number.isSafeInteger(settings.shareCoordinatorStateTopicPruneIntervalMs) ||
      settings.shareCoordinatorStateTopicPruneIntervalMs < 1 ||
      settings.shareCoordinatorStateTopicPruneIntervalMs > 0x7fff_ffff ||
      !Number.isSafeInteger(settings.shareCoordinatorColdPartitionSnapshotIntervalMs) ||
      settings.shareCoordinatorColdPartitionSnapshotIntervalMs < 1 ||
      settings.shareCoordinatorColdPartitionSnapshotIntervalMs > 0x7fff_ffff ||
      !Number.isSafeInteger(settings.shareCoordinatorWriteTimeoutMs) ||
      settings.shareCoordinatorWriteTimeoutMs < 1 || settings.shareCoordinatorWriteTimeoutMs > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka share-state snapshot, prune, and write limits are invalid');
    }
if (!Number.isSafeInteger(settings.groupShareDeliveryCountLimit) ||
      settings.groupShareDeliveryCountLimit < 2 || settings.groupShareDeliveryCountLimit > 10 ||
      !Number.isSafeInteger(settings.groupShareRecordLockDurationMs) ||
      settings.groupShareRecordLockDurationMs < 1_000 || settings.groupShareRecordLockDurationMs > 3_600_000 ||
      !Number.isSafeInteger(settings.groupSharePartitionMaxRecordLocks) ||
      settings.groupSharePartitionMaxRecordLocks < 100 || settings.groupSharePartitionMaxRecordLocks > 10_000 ||
      !Number.isSafeInteger(settings.groupShareMaxSessions) || settings.groupShareMaxSessions < 1 ||
      settings.groupShareMaxSessions > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka share-group fetch limits contain invalid values');
    }
}

export function validateKafkaStorageAndConnectionSettings(options: KafkaBrokerServerOptions, settings: KafkaBrokerServerSettings): void {
  validateKafkaConnectionSettings(options, settings);
  validateKafkaLogSegmentBytes(settings);
  validateKafkaLogIndexSettings(settings);
  validateKafkaLogRetention(settings);
  validateKafkaShareCoordinator(settings);
  if (typeof settings.autoLeaderRebalanceEnable !== 'boolean' ||
      !Number.isSafeInteger(settings.leaderImbalanceCheckIntervalSeconds) ||
      settings.leaderImbalanceCheckIntervalSeconds < 1 ||
      settings.leaderImbalanceCheckIntervalSeconds > Math.floor(Number.MAX_SAFE_INTEGER / 1_000)) {
    throw new KafkaProtocolError('Kafka preferred leader rebalance settings are invalid');
  }
  if (typeof settings.controlledShutdownEnable !== 'boolean') {
    throw new KafkaProtocolError('Kafka controlled shutdown setting must be a boolean');
  }
  const replicaFetchSettings = [settings.replicaFetchMaxBytes, settings.replicaFetchResponseMaxBytes,
    settings.replicaFetchMinBytes, settings.replicaFetchWaitMaxMs, settings.replicaFetchBackoffMs];
  if (replicaFetchSettings.some((value) => !Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) ||
      !Number.isSafeInteger(settings.numReplicaFetchers) || settings.numReplicaFetchers < 1 ||
      settings.numReplicaFetchers > 0x7fff_ffff ||
      !Number.isSafeInteger(settings.replicaSocketTimeoutMs) || settings.replicaSocketTimeoutMs < 1 ||
      settings.replicaSocketTimeoutMs > 0x7fff_ffff ||
      settings.replicaSocketTimeoutMs < settings.replicaFetchWaitMaxMs) {
    throw new KafkaProtocolError('Kafka replica fetch settings contain invalid limits or timeouts');
  }
}

function validateInternalTopicPartitionCounts(settings: KafkaBrokerServerSettings): void {
  for (const [name, count] of [['offsets topic', settings.offsetsTopicPartitions],
    ['transaction state topic', settings.transactionStateTopicPartitions]] as const) {
    if (!Number.isSafeInteger(count) || count < 1 || count > 0x7fff_ffff) {
      throw new KafkaProtocolError(`Kafka ${name} partition count must be a positive INT32`);
    }
  }
}
