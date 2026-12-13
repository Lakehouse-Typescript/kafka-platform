import { KafkaConnectRestError } from './rest-client.js';
import type {
  KafkaConnectRestClient,
  KafkaConnectConnectorConfig,
  KafkaConnectConnectorStatus,
  KafkaConnectCreateConnectorRequest,
  KafkaConnectRequestOptions,
  KafkaConnectRestartOptions,
} from './rest-client.js';

export interface KafkaMirrorMaker2Cluster {
  readonly alias: string;
  readonly bootstrapServers: readonly string[];
  /** Kafka client settings shared by this cluster's MM2 clients. */
  readonly clientConfig?: KafkaConnectConnectorConfig;
  readonly adminConfig?: KafkaConnectConnectorConfig;
  readonly consumerConfig?: KafkaConnectConnectorConfig;
  readonly producerConfig?: KafkaConnectConnectorConfig;
}

export interface KafkaMirrorMaker2ConnectorConfigOverrides {
  readonly source?: KafkaConnectConnectorConfig;
  readonly checkpoint?: KafkaConnectConnectorConfig;
  readonly heartbeat?: KafkaConnectConnectorConfig;
}

export interface KafkaMirrorMaker2FlowOptions {
  readonly source: KafkaMirrorMaker2Cluster;
  readonly target: KafkaMirrorMaker2Cluster;
  readonly namePrefix?: string;
  readonly initialState?: 'PAUSED' | 'RUNNING' | 'STOPPED';
  readonly tasksMax?: number;
  readonly topics?: string;
  readonly topicsExclude?: string;
  readonly groups?: string;
  readonly groupsExclude?: string;
  readonly replicationFactor?: number;
  readonly offsetSyncsTopicReplicationFactor?: number;
  readonly offsetSyncsTopicLocation?: 'source' | 'target';
  readonly checkpointsTopicReplicationFactor?: number;
  readonly heartbeatsTopicReplicationFactor?: number;
  readonly offsetLagMax?: number;
  readonly topicRefreshIntervalSeconds?: number;
  readonly groupRefreshIntervalSeconds?: number;
  readonly checkpointIntervalSeconds?: number;
  readonly heartbeatIntervalSeconds?: number;
  readonly emitOffsetSyncs?: boolean;
  readonly emitCheckpoints?: boolean;
  readonly emitHeartbeats?: boolean;
  readonly syncGroupOffsets?: boolean;
  readonly syncTopicConfigs?: boolean;
  readonly syncTopicAcls?: boolean;
  readonly replicationPolicyClass?: string;
  readonly replicationPolicySeparator?: string;
  readonly replicationPolicyInternalTopicSeparatorEnabled?: boolean;
  readonly connectorConfigOverrides?: KafkaMirrorMaker2ConnectorConfigOverrides;
}

export interface KafkaMirrorMaker2Flow {
  readonly sourceAlias: string;
  readonly targetAlias: string;
  readonly connectorNames: KafkaMirrorMaker2ConnectorNames;
}

export interface KafkaMirrorMaker2ConnectorNames {
  readonly source: string;
  readonly checkpoint: string;
  readonly heartbeat: string;
}

export interface KafkaMirrorMaker2ConnectorRequests {
  readonly names: KafkaMirrorMaker2ConnectorNames;
  readonly source: KafkaConnectCreateConnectorRequest;
  readonly checkpoint: KafkaConnectCreateConnectorRequest;
  readonly heartbeat: KafkaConnectCreateConnectorRequest;
}

export interface KafkaMirrorMaker2FlowStatus {
  readonly flow: KafkaMirrorMaker2Flow;
  readonly connectors: {
    readonly source?: KafkaConnectConnectorStatus;
    readonly checkpoint?: KafkaConnectConnectorStatus;
    readonly heartbeat?: KafkaConnectConnectorStatus;
  };
}

export type KafkaMirrorMaker2RestartOptions = KafkaConnectRestartOptions;

const connectorClasses = {
  source: 'org.apache.kafka.connect.mirror.MirrorSourceConnector',
  checkpoint: 'org.apache.kafka.connect.mirror.MirrorCheckpointConnector',
  heartbeat: 'org.apache.kafka.connect.mirror.MirrorHeartbeatConnector',
} as const;

const reservedConnectorConfigKeys = new Set([
  'connector.class',
  'tasks.max',
  'source.cluster.alias',
  'target.cluster.alias',
  'source.cluster.bootstrap.servers',
  'target.cluster.bootstrap.servers',
]);

const connectorStates = new Set(['PAUSED', 'RUNNING', 'STOPPED']);
const offsetSyncsTopicLocations = new Set(['source', 'target']);

function hasControlCharacters(value: string): boolean {
  for (const character of value) {
    const codePoint = character.codePointAt(0);
    if (codePoint !== undefined && (codePoint <= 0x1f || codePoint === 0x7f)) {
      return true;
    }
  }
  return false;
}

function validateLabel(value: string, label: string): string {
  if (typeof value !== 'string' || value.trim().length === 0 || hasControlCharacters(value)) {
    throw new TypeError(`Kafka MirrorMaker ${label} must be a non-empty string without control characters`);
  }
  return value.trim();
}

function validatePositiveInteger(
  value: number | undefined,
  fallback: number,
  label: string,
  maximum = Number.MAX_SAFE_INTEGER,
): number {
  const resolved = value ?? fallback;
  if (!Number.isSafeInteger(resolved) || resolved < 1 || resolved > maximum) {
    throw new TypeError(`Kafka MirrorMaker ${label} must be a positive integer no greater than ${maximum}`);
  }
  return resolved;
}

function validateNonNegativeInteger(
  value: number | undefined,
  fallback: number,
  label: string,
  maximum = Number.MAX_SAFE_INTEGER,
): number {
  const resolved = value ?? fallback;
  if (!Number.isSafeInteger(resolved) || resolved < 0 || resolved > maximum) {
    throw new TypeError(`Kafka MirrorMaker ${label} must be a non-negative integer no greater than ${maximum}`);
  }
  return resolved;
}

function validateBoolean(value: boolean | undefined, fallback: boolean, label: string): boolean {
  const resolved = value ?? fallback;
  if (typeof resolved !== 'boolean') {
    throw new TypeError(`Kafka MirrorMaker ${label} must be a boolean`);
  }
  return resolved;
}

function validateInitialState(value: KafkaMirrorMaker2FlowOptions['initialState']): void {
  if (value !== undefined && !connectorStates.has(value)) {
    throw new TypeError('Kafka MirrorMaker initialState must be PAUSED, RUNNING, or STOPPED');
  }
}

function validateOffsetSyncsTopicLocation(value: KafkaMirrorMaker2FlowOptions['offsetSyncsTopicLocation']):
  'source' | 'target' {
  const resolved = value ?? 'source';
  if (!offsetSyncsTopicLocations.has(resolved)) {
    throw new TypeError('Kafka MirrorMaker offsetSyncsTopicLocation must be source or target');
  }
  return resolved;
}

function validateConnectorConfigOverrides(
  overrides: KafkaMirrorMaker2ConnectorConfigOverrides | undefined,
): void {
  if (overrides === undefined) {
    return;
  }
  if (typeof overrides !== 'object' || overrides === null || Array.isArray(overrides)) {
    throw new TypeError('Kafka MirrorMaker connectorConfigOverrides must be an object');
  }
  configEntries(overrides.source, 'source connectorConfigOverrides');
  configEntries(overrides.checkpoint, 'checkpoint connectorConfigOverrides');
  configEntries(overrides.heartbeat, 'heartbeat connectorConfigOverrides');
}

function configEntries(config: KafkaConnectConnectorConfig | undefined, label: string): [string, string][] {
  if (config === undefined) {
    return [];
  }
  if (typeof config !== 'object' || config === null || Array.isArray(config)) {
    throw new TypeError(`Kafka MirrorMaker ${label} must be a string map`);
  }
  const entries = Object.entries(config);
  for (const [key, value] of entries) {
    validateLabel(key, `${label} key`);
    if (typeof value !== 'string') {
      throw new TypeError(`Kafka MirrorMaker ${label} values must be strings`);
    }
  }
  return entries;
}

function addPrefixedConfig(
  target: Record<string, string>,
  prefix: string,
  config: KafkaConnectConnectorConfig | undefined,
  label: string,
): void {
  for (const [key, value] of configEntries(config, label)) {
    if (key === 'bootstrap.servers' || (prefix.endsWith('cluster.') && key === 'alias')) {
      throw new TypeError(`Set Kafka MirrorMaker ${label} ${key} with the cluster settings`);
    }
    target[`${prefix}${key}`] = value;
  }
}

function addConnectorOverrides(
  target: Record<string, string>,
  config: KafkaConnectConnectorConfig | undefined,
  label: string,
): void {
  for (const [key, value] of configEntries(config, label)) {
    if (reservedConnectorConfigKeys.has(key)) {
      throw new TypeError(`Kafka MirrorMaker ${label} cannot override ${key}`);
    }
    target[key] = value;
  }
}

function validateCluster(cluster: KafkaMirrorMaker2Cluster, role: 'source' | 'target'): void {
  if (typeof cluster !== 'object' || cluster === null || Array.isArray(cluster)) {
    throw new TypeError(`Kafka MirrorMaker ${role} cluster settings are required`);
  }
  validateLabel(cluster.alias, `${role} cluster alias`);
  if (!Array.isArray(cluster.bootstrapServers) || cluster.bootstrapServers.length === 0 ||
    cluster.bootstrapServers.some((server) => typeof server !== 'string' || server.trim().length === 0 ||
      server.includes(',') || hasControlCharacters(server))) {
    throw new TypeError(
      `Kafka MirrorMaker ${role} bootstrapServers must contain non-empty addresses without commas or control characters`,
    );
  }
  if (role === 'source' && cluster.producerConfig !== undefined) {
    throw new TypeError('Kafka MirrorMaker source cluster cannot have producerConfig');
  }
  if (role === 'target' && cluster.consumerConfig !== undefined) {
    throw new TypeError('Kafka MirrorMaker target cluster cannot have consumerConfig');
  }
  configEntries(cluster.clientConfig, `${role} clientConfig`);
  configEntries(cluster.adminConfig, `${role} adminConfig`);
  configEntries(cluster.consumerConfig, `${role} consumerConfig`);
  configEntries(cluster.producerConfig, `${role} producerConfig`);
}

function validateFlow(options: KafkaMirrorMaker2FlowOptions): {
  readonly sourceAlias: string;
  readonly targetAlias: string;
  readonly namePrefix: string;
  readonly tasksMax: number;
} {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new TypeError('Kafka MirrorMaker flow options are required');
  }
  validateCluster(options.source, 'source');
  validateCluster(options.target, 'target');
  const sourceAlias = validateLabel(options.source.alias, 'source cluster alias');
  const targetAlias = validateLabel(options.target.alias, 'target cluster alias');
  if (sourceAlias === targetAlias) {
    throw new TypeError('Kafka MirrorMaker source and target aliases must be different');
  }
  const namePrefix = validateLabel(options.namePrefix ?? `${sourceAlias}-to-${targetAlias}`, 'connector name prefix');
  validateInitialState(options.initialState);
  validateOffsetSyncsTopicLocation(options.offsetSyncsTopicLocation);
  validateConnectorConfigOverrides(options.connectorConfigOverrides);
  if (options.replicationPolicySeparator !== undefined &&
    (typeof options.replicationPolicySeparator !== 'string' ||
      hasControlCharacters(options.replicationPolicySeparator))) {
    throw new TypeError('Kafka MirrorMaker replicationPolicySeparator must be a string without control characters');
  }
  return {
    sourceAlias,
    targetAlias,
    namePrefix,
    tasksMax: validatePositiveInteger(options.tasksMax, 1, 'tasksMax', 2_147_483_647),
  };
}

function connectorNames(namePrefix: string): KafkaMirrorMaker2ConnectorNames {
  return {
    source: `${namePrefix}.mirror-source`,
    checkpoint: `${namePrefix}.mirror-checkpoint`,
    heartbeat: `${namePrefix}.mirror-heartbeat`,
  };
}

function commonConnectorConfig(
  options: KafkaMirrorMaker2FlowOptions,
  validated: ReturnType<typeof validateFlow>,
): Record<string, string> {
  const source = options.source;
  const target = options.target;
  const config = Object.create(null) as Record<string, string>;
  config['source.cluster.alias'] = validated.sourceAlias;
  config['target.cluster.alias'] = validated.targetAlias;
  config['source.cluster.bootstrap.servers'] = source.bootstrapServers.map((server) => server.trim()).join(',');
  config['target.cluster.bootstrap.servers'] = target.bootstrapServers.map((server) => server.trim()).join(',');
  addPrefixedConfig(config, 'source.cluster.', source.clientConfig, 'source clientConfig');
  addPrefixedConfig(config, 'target.cluster.', target.clientConfig, 'target clientConfig');
  addPrefixedConfig(config, 'source.admin.', source.adminConfig, 'source adminConfig');
  addPrefixedConfig(config, 'target.admin.', target.adminConfig, 'target adminConfig');
  addPrefixedConfig(config, 'source.consumer.', source.consumerConfig, 'source consumerConfig');
  addPrefixedConfig(config, 'target.producer.', target.producerConfig, 'target producerConfig');
  if (options.replicationPolicyClass !== undefined) {
    config['replication.policy.class'] = validateLabel(options.replicationPolicyClass, 'replication policy class');
  }
  if (options.replicationPolicySeparator !== undefined) {
    config['replication.policy.separator'] = options.replicationPolicySeparator;
  }
  if (options.replicationPolicyInternalTopicSeparatorEnabled !== undefined) {
    config['replication.policy.internal.topic.separator.enabled'] = String(
      validateBoolean(options.replicationPolicyInternalTopicSeparatorEnabled, false,
        'replicationPolicyInternalTopicSeparatorEnabled'),
    );
  }
  return config;
}

function createConnectorRequest(
  name: string,
  connectorClass: string,
  tasksMax: number,
  common: Record<string, string>,
  specific: Record<string, string>,
  overrides: KafkaConnectConnectorConfig | undefined,
  initialState: KafkaMirrorMaker2FlowOptions['initialState'],
  label: string,
): KafkaConnectCreateConnectorRequest {
  const config = Object.assign(Object.create(null) as Record<string, string>, common, specific);
  config['connector.class'] = connectorClass;
  config['tasks.max'] = String(tasksMax);
  addConnectorOverrides(config, overrides, `${label} connectorConfigOverrides`);
  return {
    name,
    config,
    ...(initialState === undefined ? {} : { initial_state: initialState }),
  };
}

export function buildKafkaMirrorMaker2ConnectorRequests(
  options: KafkaMirrorMaker2FlowOptions,
): KafkaMirrorMaker2ConnectorRequests {
  const validated = validateFlow(options);
  return buildConnectorRequests(options, validated);
}

function buildConnectorRequests(
  options: KafkaMirrorMaker2FlowOptions,
  validated: ReturnType<typeof validateFlow>,
): KafkaMirrorMaker2ConnectorRequests {
  const names = connectorNames(validated.namePrefix);
  const common = commonConnectorConfig(options, validated);
  const topics = options.topics ?? '.*';
  const topicsExclude = options.topicsExclude ?? 'mm2.*\\.internal,.*\\.replica,__.*';
  const groups = options.groups ?? '.*';
  const groupsExclude = options.groupsExclude ?? 'console-consumer-.*,connect-.*,__.*';
  for (const [name, value] of Object.entries({ topics, topicsExclude, groups, groupsExclude })) {
    validateLabel(value, name);
  }
  const emitOffsetSyncs = validateBoolean(options.emitOffsetSyncs, true, 'emitOffsetSyncs');
  const emitCheckpoints = validateBoolean(options.emitCheckpoints, true, 'emitCheckpoints');
  const syncGroupOffsets = validateBoolean(options.syncGroupOffsets, false, 'syncGroupOffsets');
  if (!emitOffsetSyncs && (emitCheckpoints || syncGroupOffsets)) {
    throw new TypeError(
      'Kafka MirrorMaker emitOffsetSyncs must be enabled when checkpoints or group offset sync are enabled',
    );
  }
  const offsetSyncsTopicLocation = validateOffsetSyncsTopicLocation(options.offsetSyncsTopicLocation);
  const tasksMax = validated.tasksMax;
  const initialState = options.initialState;
  const source = createConnectorRequest(
    names.source,
    connectorClasses.source,
    tasksMax,
    common,
    {
      topics,
      'topics.exclude': topicsExclude,
      'replication.factor': String(validatePositiveInteger(
        options.replicationFactor,
        2,
        'replicationFactor',
        2_147_483_647,
      )),
      'offset-syncs.topic.replication.factor': String(validatePositiveInteger(
        options.offsetSyncsTopicReplicationFactor,
        3,
        'offsetSyncsTopicReplicationFactor',
        32_767,
      )),
      'offset-syncs.topic.location': offsetSyncsTopicLocation,
      'offset.lag.max': String(validateNonNegativeInteger(options.offsetLagMax, 100, 'offsetLagMax')),
      'refresh.topics.enabled': 'true',
      'refresh.topics.interval.seconds': String(validatePositiveInteger(
        options.topicRefreshIntervalSeconds,
        600,
        'topicRefreshIntervalSeconds',
      )),
      'emit.offset-syncs.enabled': String(emitOffsetSyncs),
      'sync.topic.configs.enabled': String(validateBoolean(options.syncTopicConfigs, true, 'syncTopicConfigs')),
      'sync.topic.acls.enabled': String(validateBoolean(options.syncTopicAcls, true, 'syncTopicAcls')),
    },
    options.connectorConfigOverrides?.source,
    initialState,
    'source',
  );
  const checkpoint = createConnectorRequest(
    names.checkpoint,
    connectorClasses.checkpoint,
    tasksMax,
    common,
    {
      groups,
      'groups.exclude': groupsExclude,
      'checkpoints.topic.replication.factor': String(validatePositiveInteger(
        options.checkpointsTopicReplicationFactor,
        3,
        'checkpointsTopicReplicationFactor',
        32_767,
      )),
      'offset-syncs.topic.location': offsetSyncsTopicLocation,
      'emit.checkpoints.enabled': String(emitCheckpoints),
      'emit.checkpoints.interval.seconds': String(validatePositiveInteger(
        options.checkpointIntervalSeconds,
        60,
        'checkpointIntervalSeconds',
      )),
      'refresh.groups.enabled': 'true',
      'refresh.groups.interval.seconds': String(validatePositiveInteger(
        options.groupRefreshIntervalSeconds,
        600,
        'groupRefreshIntervalSeconds',
      )),
      'sync.group.offsets.enabled': String(syncGroupOffsets),
    },
    options.connectorConfigOverrides?.checkpoint,
    initialState,
    'checkpoint',
  );
  const heartbeat = createConnectorRequest(
    names.heartbeat,
    connectorClasses.heartbeat,
    tasksMax,
    common,
    {
      'heartbeats.topic.replication.factor': String(validatePositiveInteger(
        options.heartbeatsTopicReplicationFactor,
        3,
        'heartbeatsTopicReplicationFactor',
        32_767,
      )),
      'emit.heartbeats.enabled': String(validateBoolean(options.emitHeartbeats, true, 'emitHeartbeats')),
      'emit.heartbeats.interval.seconds': String(validatePositiveInteger(
        options.heartbeatIntervalSeconds,
        1,
        'heartbeatIntervalSeconds',
      )),
    },
    options.connectorConfigOverrides?.heartbeat,
    initialState,
    'heartbeat',
  );
  return { names, source, checkpoint, heartbeat };
}

export async function createKafkaMirrorMaker2Flow(
  client: KafkaConnectRestClient,
  options: KafkaMirrorMaker2FlowOptions,
  requestOptions: KafkaConnectRequestOptions = {},
): Promise<KafkaMirrorMaker2Flow> {
  const validated = validateFlow(options);
  const requests = buildConnectorRequests(options, validated);
  const createdNames: string[] = [];
  const orderedRequests = [requests.source, requests.checkpoint, requests.heartbeat];
  try {
    for (const request of orderedRequests) {
      await client.createConnector(request, requestOptions);
      createdNames.push(request.name);
    }
  } catch (error) {
    const rollbackErrors: unknown[] = [];
    for (const name of createdNames.reverse()) {
      try {
        const cleanupOptions = requestOptions.signal?.aborted ? {} : requestOptions;
        await client.deleteConnector(name, cleanupOptions);
      } catch (rollbackError) {
        rollbackErrors.push(rollbackError);
      }
    }
    if (rollbackErrors.length > 0) {
      throw new AggregateError(
        [error, ...rollbackErrors],
        'Kafka MirrorMaker flow creation failed and some created connectors could not be removed',
        { cause: error },
      );
    }
    throw error;
  }
  return {
    sourceAlias: validated.sourceAlias,
    targetAlias: validated.targetAlias,
    connectorNames: requests.names,
  };
}

function validateFlowReference(flow: KafkaMirrorMaker2Flow): void {
  if (typeof flow !== 'object' || flow === null || Array.isArray(flow)) {
    throw new TypeError('Kafka MirrorMaker flow is required');
  }
  const sourceAlias = validateLabel(flow.sourceAlias, 'source cluster alias');
  const targetAlias = validateLabel(flow.targetAlias, 'target cluster alias');
  if (sourceAlias === targetAlias) {
    throw new TypeError('Kafka MirrorMaker source and target aliases must be different');
  }
  if (typeof flow.connectorNames !== 'object' || flow.connectorNames === null || Array.isArray(flow.connectorNames)) {
    throw new TypeError('Kafka MirrorMaker flow connector names are required');
  }
  const names = [
    validateLabel(flow.connectorNames.source, 'source connector name'),
    validateLabel(flow.connectorNames.checkpoint, 'checkpoint connector name'),
    validateLabel(flow.connectorNames.heartbeat, 'heartbeat connector name'),
  ];
  if (new Set(names).size !== names.length) {
    throw new TypeError('Kafka MirrorMaker flow connector names must be different');
  }
}

type KafkaMirrorMaker2FlowOperation = 'pause' | 'resume' | 'stop' | 'restart';

async function applyFlowOperation(
  client: KafkaConnectRestClient,
  flow: KafkaMirrorMaker2Flow,
  operation: KafkaMirrorMaker2FlowOperation,
  requestOptions: KafkaConnectRequestOptions | KafkaConnectRestartOptions,
): Promise<void> {
  validateFlowReference(flow);
  const names = [
    flow.connectorNames.source,
    flow.connectorNames.checkpoint,
    flow.connectorNames.heartbeat,
  ];
  const errors: Error[] = [];
  for (const name of names) {
    try {
      switch (operation) {
        case 'pause':
          await client.pauseConnector(name, requestOptions);
          break;
        case 'resume':
          await client.resumeConnector(name, requestOptions);
          break;
        case 'stop':
          await client.stopConnector(name, requestOptions);
          break;
        case 'restart':
          await client.restartConnector(name, {
            includeTasks: true,
            ...requestOptions,
          });
          break;
      }
    } catch (error) {
      errors.push(new Error(`Could not ${operation} Kafka MirrorMaker connector ${name}`, { cause: error }));
    }
  }
  if (errors.length > 0) {
    throw new AggregateError(errors, `Could not ${operation} every Kafka MirrorMaker flow connector`);
  }
}

export function pauseKafkaMirrorMaker2Flow(
  client: KafkaConnectRestClient,
  flow: KafkaMirrorMaker2Flow,
  requestOptions: KafkaConnectRequestOptions = {},
): Promise<void> {
  return applyFlowOperation(client, flow, 'pause', requestOptions);
}

export function resumeKafkaMirrorMaker2Flow(
  client: KafkaConnectRestClient,
  flow: KafkaMirrorMaker2Flow,
  requestOptions: KafkaConnectRequestOptions = {},
): Promise<void> {
  return applyFlowOperation(client, flow, 'resume', requestOptions);
}

export function stopKafkaMirrorMaker2Flow(
  client: KafkaConnectRestClient,
  flow: KafkaMirrorMaker2Flow,
  requestOptions: KafkaConnectRequestOptions = {},
): Promise<void> {
  return applyFlowOperation(client, flow, 'stop', requestOptions);
}

export function restartKafkaMirrorMaker2Flow(
  client: KafkaConnectRestClient,
  flow: KafkaMirrorMaker2Flow,
  requestOptions: KafkaMirrorMaker2RestartOptions = {},
): Promise<void> {
  return applyFlowOperation(client, flow, 'restart', requestOptions);
}

async function connectorStatusOrMissing(
  client: KafkaConnectRestClient,
  name: string,
  requestOptions: KafkaConnectRequestOptions,
): Promise<KafkaConnectConnectorStatus | undefined> {
  try {
    return await client.getConnectorStatus(name, requestOptions);
  } catch (error) {
    if (error instanceof KafkaConnectRestError && error.status === 404) {
      return undefined;
    }
    throw error;
  }
}

export async function getKafkaMirrorMaker2FlowStatus(
  client: KafkaConnectRestClient,
  flow: KafkaMirrorMaker2Flow,
  requestOptions: KafkaConnectRequestOptions = {},
): Promise<KafkaMirrorMaker2FlowStatus> {
  validateFlowReference(flow);
  const [source, checkpoint, heartbeat] = await Promise.all([
    connectorStatusOrMissing(client, flow.connectorNames.source, requestOptions),
    connectorStatusOrMissing(client, flow.connectorNames.checkpoint, requestOptions),
    connectorStatusOrMissing(client, flow.connectorNames.heartbeat, requestOptions),
  ]);
  return {
    flow,
    connectors: {
      ...(source === undefined ? {} : { source }),
      ...(checkpoint === undefined ? {} : { checkpoint }),
      ...(heartbeat === undefined ? {} : { heartbeat }),
    },
  };
}

export async function deleteKafkaMirrorMaker2Flow(
  client: KafkaConnectRestClient,
  flow: KafkaMirrorMaker2Flow,
  requestOptions: KafkaConnectRequestOptions = {},
): Promise<void> {
  validateFlowReference(flow);
  const names = [
    flow.connectorNames.heartbeat,
    flow.connectorNames.checkpoint,
    flow.connectorNames.source,
  ];
  const errors: unknown[] = [];
  for (const name of names) {
    try {
      await client.deleteConnector(name, requestOptions);
    } catch (error) {
      if (!(error instanceof KafkaConnectRestError && error.status === 404)) {
        errors.push(error);
      }
    }
  }
  if (errors.length > 0) {
    throw new AggregateError(errors, 'Kafka MirrorMaker flow cleanup could not remove every connector');
  }
}
