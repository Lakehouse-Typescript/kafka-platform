import { KafkaProtocolError } from '../errors.js';
import type { KafkaConsumerOptions } from '../client/kafka-consumer.js';
import type {
  KafkaStreamsGlobalStateStore,
  KafkaStreamsOperation,
  KafkaStreamsRepartitionTopic,
  KafkaStreamsStateStore,
  KafkaStreamsTopology,
  KafkaStreamsTopologyBranch,
} from './streams-builder.js';
import type { KafkaStreamsWindowType } from './streams-types.js';
import type { KafkaStreamsOptions } from './kafka-streams.js';
import {
  stateStoreTopicName,
  validateKafkaStreamsInternalTopicName,
  validateKafkaStreamsRepartitionTopicDefinition,
} from './streams-runtime-utils.js';
import {
  compileKafkaStreamsTopicPattern,
  sourceTopicPatternsForTopology,
} from './streams-pattern.js';
import { validateKafkaStreamsCoPartitionTopology } from './streams-cogrouped-runtime.js';

const defaultTransactionalStateStoreMaxBytes = 64 * 1024 * 1024;
const defaultWindowStoreChangelogAdditionalRetentionMs = 24n * 60n * 60n * 1000n;
const maxKafkaInt64 = (1n << 63n) - 1n;

export function stateStoresForPosition(operation: KafkaStreamsOperation): readonly KafkaStreamsStateStore[] {
  switch (operation.kind) {
    case 'aggregate':
    case 'table-update':
    case 'table-transform':
    case 'table-group-by':
    case 'table-group-aggregate':
      return [operation.stateStore];
    case 'windowed-aggregate':
      return [operation.stateStore, operation.streamTimeStore];
    case 'table-table-join':
      return operation.side === 'left'
        ? [operation.leftStateStore, operation.resultStateStore]
        : [operation.rightStateStore, operation.resultStateStore];
    case 'stream-stream-join':
      return [
        operation.side === 'left' ? operation.leftStateStore : operation.rightStateStore,
        operation.streamTimeStore,
      ];
    case 'processor':
      return [...operation.stateStores, ...operation.streamTimeStores];
    default:
      return [];
  }
}

export function stateStoreSourceBranches(
  topology: KafkaStreamsTopology,
): ReadonlyMap<string, readonly KafkaStreamsTopologyBranch[]> {
  const branchesByStore = new Map<string, Set<KafkaStreamsTopologyBranch>>();
  for (const branch of topology.branches) {
    for (const operation of branch.operations) {
      for (const stateStore of stateStoresForPosition(operation)) {
        const branches = branchesByStore.get(stateStore.name) ?? new Set<KafkaStreamsTopologyBranch>();
        branches.add(branch);
        branchesByStore.set(stateStore.name, branches);
      }
    }
  }
  return new Map([...branchesByStore].map(([name, branches]) => [name, [...branches]]));
}

export interface KafkaStreamsStateStoreSettings {
  readonly enabled: boolean;
  readonly maxUncommittedBytes: number;
  readonly queryIsolationLevel: 'READ_UNCOMMITTED' | 'READ_COMMITTED';
  readonly dslStoreFormat: 'DEFAULT' | 'HEADERS';
}

export function kafkaStreamsUncommittedStateStoreBytesPerThread(
  maxBytes: number,
  threadCount: number,
): number {
  if (maxBytes === -1) {
    return -1;
  }
  return threadCount === 0 ? maxBytes : Math.floor(maxBytes / threadCount);
}

export function kafkaStreamsStateStoreSettings(
  applicationConfig: Readonly<Record<string, unknown>> | undefined,
): KafkaStreamsStateStoreSettings {
  const config = applicationConfig ?? {};
  const enabledValue = config['enable.transactional.statestores'];
  let enabled = false;
  if (enabledValue === undefined) {
    enabled = false;
  } else if (typeof enabledValue === 'boolean') {
    enabled = enabledValue;
  } else if (typeof enabledValue === 'string' && /^(true|false)$/i.test(enabledValue)) {
    enabled = enabledValue.toLowerCase() === 'true';
  } else {
    throw new KafkaProtocolError('Kafka Streams enable.transactional.statestores must be a boolean');
  }

  const maxBytesValue = config['statestore.uncommitted.max.bytes'];
  let maxUncommittedBytes = defaultTransactionalStateStoreMaxBytes;
  if (maxBytesValue !== undefined) {
    if (typeof maxBytesValue === 'number') {
      maxUncommittedBytes = maxBytesValue;
    } else if (typeof maxBytesValue === 'string' && /^-?\d+$/.test(maxBytesValue)) {
      maxUncommittedBytes = Number(maxBytesValue);
    } else {
      maxUncommittedBytes = Number.NaN;
    }
    if (!Number.isSafeInteger(maxUncommittedBytes) || maxUncommittedBytes < -1) {
      throw new KafkaProtocolError('Kafka Streams statestore.uncommitted.max.bytes must be -1 or a non-negative safe integer');
    }
  }

  const isolationValue = config['default.interactive.query.isolation.level'] ?? 'READ_UNCOMMITTED';
  if (typeof isolationValue !== 'string') {
    throw new KafkaProtocolError(
      'Kafka Streams default.interactive.query.isolation.level must be READ_UNCOMMITTED or READ_COMMITTED',
    );
  }
  const queryIsolationLevel = isolationValue.toUpperCase();
  if (queryIsolationLevel !== 'READ_UNCOMMITTED' && queryIsolationLevel !== 'READ_COMMITTED') {
    throw new KafkaProtocolError(
      'Kafka Streams default.interactive.query.isolation.level must be READ_UNCOMMITTED or READ_COMMITTED',
    );
  }
  const dslStoreFormatValue = config['dsl.store.format'] ?? 'DEFAULT';
  if (typeof dslStoreFormatValue !== 'string') {
    throw new KafkaProtocolError('Kafka Streams dsl.store.format must be DEFAULT or HEADERS');
  }
  const dslStoreFormat = dslStoreFormatValue.toUpperCase();
  if (dslStoreFormat !== 'DEFAULT' && dslStoreFormat !== 'HEADERS') {
    throw new KafkaProtocolError('Kafka Streams dsl.store.format must be DEFAULT or HEADERS');
  }
  return {
    enabled,
    maxUncommittedBytes,
    queryIsolationLevel,
    dslStoreFormat,
  };
}

export function validateRepartitionTopology(
  topology: KafkaStreamsTopology,
  applicationId: string,
): { readonly topics: readonly KafkaStreamsRepartitionTopic[]; readonly names: ReadonlySet<string> } {
  const topics = topology.repartitionTopics ?? [];
  const names = new Set(topics.map(({ name }) => name));
  const sourceTopicPatterns = sourceTopicPatternsForTopology(topology);
  const knownSourcePatterns = new Set(sourceTopicPatterns);
  if (names.size !== topics.length) {
    throw new KafkaProtocolError('Kafka Streams repartition topic names must be unique');
  }
  for (const topic of topics) {
    validateKafkaStreamsInternalTopicName(`${applicationId}-${topic.name}`, 'repartition');
    validateKafkaStreamsRepartitionTopicDefinition(topic);
    if (topic.sourceTopics.some((sourceTopic) => !topology.sourceTopics.includes(sourceTopic))) {
      throw new KafkaProtocolError(`Kafka Streams repartition topic ${topic.name} references unknown sources`);
    }
    if ((topic.sourceTopicPatterns ?? []).some((pattern) => !knownSourcePatterns.has(pattern))) {
      throw new KafkaProtocolError(`Kafka Streams repartition topic ${topic.name} references unknown source patterns`);
    }
    if (topic.partitionCountSourceTopic !== undefined &&
      !topology.sourceTopics.includes(topic.partitionCountSourceTopic) &&
      !sourceTopicPatterns.some((pattern) => compileKafkaStreamsTopicPattern(pattern)
        .matches(topic.partitionCountSourceTopic!))) {
      throw new KafkaProtocolError(
        `Kafka Streams repartition topic ${topic.name} references an unknown partition-count source`,
      );
    }
  }
  const physicalNames = new Set(topics.map(({ name }) => `${applicationId}-${name}`));
  const externalSourceTopics = [
    ...topology.sourceTopics,
    ...(topology.globalStores ?? []).map(({ sourceTopic }) => sourceTopic),
  ];
  const hasExternalSourceCollision = externalSourceTopics.some((sourceTopic) =>
    !names.has(sourceTopic) && physicalNames.has(sourceTopic));
  const hasGlobalSourceCollision = (topology.globalStores ?? []).some(({ sourceTopic }) =>
    names.has(sourceTopic) || physicalNames.has(sourceTopic));
  const hasExternalSinkCollision = topology.branches.some((branch) => branch.sinkTopic !== null &&
    branch.internalSink !== true && physicalNames.has(branch.sinkTopic));
  const hasUnknownInternalSink = topology.branches.some((branch) => branch.internalSink === true &&
    (branch.sinkTopic === null || !names.has(branch.sinkTopic)));
  if (hasExternalSourceCollision || hasGlobalSourceCollision || hasExternalSinkCollision || hasUnknownInternalSink) {
    throw new KafkaProtocolError('Kafka Streams repartition topics conflict with an external source or sink');
  }
  return { topics, names };
}

export function stateStoresForTopology(topology: KafkaStreamsTopology): readonly KafkaStreamsStateStore[] {
  if (topology.stateStores !== undefined) {
    return topology.stateStores;
  }
  const stateStores = new Map<string, KafkaStreamsStateStore>();
  for (const branch of topology.branches) {
    for (const operation of branch.operations) {
      let stores: readonly KafkaStreamsStateStore[];
      switch (operation.kind) {
        case 'aggregate':
        case 'table-update':
        case 'table-transform':
        case 'table-group-aggregate':
        case 'table-join':
          stores = [operation.stateStore];
          break;
        case 'windowed-aggregate':
          stores = [operation.stateStore, operation.streamTimeStore];
          break;
        case 'table-table-join':
          stores = [operation.leftStateStore, operation.rightStateStore, operation.resultStateStore];
          break;
        case 'stream-stream-join':
          stores = [operation.leftStateStore, operation.rightStateStore, operation.streamTimeStore];
          break;
        case 'processor':
          stores = [...operation.stateStores, ...operation.streamTimeStores];
          break;
        default:
          stores = [];
      }
      for (const stateStore of stores) {
        const existing = stateStores.get(stateStore.name);
        if (existing !== undefined && existing !== stateStore) {
          throw new KafkaProtocolError(`Kafka Streams state store name ${stateStore.name} is used more than once`);
        }
        stateStores.set(stateStore.name, stateStore);
      }
    }
  }
  return [...stateStores.values()];
}

export function configureKafkaStreamsStateStores(
  topology: KafkaStreamsTopology,
  dslStoreFormat: 'DEFAULT' | 'HEADERS',
  additionalWindowStoreRetentionMs?: unknown,
): KafkaStreamsTopology {
  const windowedLogConfigs = windowedStateStoreChangelogLogConfigs(topology, additionalWindowStoreRetentionMs);
  const resolvedStores = new Map<KafkaStreamsStateStore, KafkaStreamsStateStore>();
  for (const stateStore of stateStoresForTopology(topology)) {
    const storeFormat = stateStore.storeFormat ?? 'DSL';
    resolvedStores.set(stateStore, Object.freeze({
      ...stateStore,
      logConfig: Object.freeze({
        'cleanup.policy': 'compact',
        ...windowedLogConfigs.get(stateStore.name),
        ...stateStore.logConfig,
      }),
      headersAware: storeFormat === 'HEADERS' || (storeFormat === 'DSL' && dslStoreFormat === 'HEADERS'),
    }));
  }
  const clonedReferences = new WeakMap<object, unknown>();
  const replaceStateStoreReferences = (value: unknown): unknown => {
    if (value === null || typeof value !== 'object') {
      return value;
    }
    const resolvedStore = resolvedStores.get(value as KafkaStreamsStateStore);
    if (resolvedStore !== undefined) {
      return resolvedStore;
    }
    const existing = clonedReferences.get(value);
    if (existing !== undefined) {
      return existing;
    }
    if (Array.isArray(value)) {
      const clone: unknown[] = [];
      clonedReferences.set(value, clone);
      for (const child of value) {
        clone.push(replaceStateStoreReferences(child));
      }
      return Object.freeze(clone);
    }
    const prototype = Object.getPrototypeOf(value) as unknown;
    if (prototype !== Object.prototype && prototype !== null) {
      return value;
    }
    const clone = Object.create(prototype) as Record<string, unknown>;
    clonedReferences.set(value, clone);
    for (const [key, child] of Object.entries(value)) {
      Object.defineProperty(clone, key, {
        value: replaceStateStoreReferences(child), enumerable: true, configurable: true, writable: true,
      });
    }
    return Object.freeze(clone);
  };
  return Object.freeze({
    ...topology,
    branches: Object.freeze(topology.branches.map((branch) =>
      replaceStateStoreReferences(branch) as KafkaStreamsTopology['branches'][number])),
    stateStores: Object.freeze([...resolvedStores.values()]),
  });
}

export function queryableStateStoreNames(topology: KafkaStreamsTopology): ReadonlySet<string> {
  const names = new Set<string>();
  for (const branch of topology.branches) {
    for (const operation of branch.operations) {
      switch (operation.kind) {
        case 'aggregate':
        case 'table-update':
        case 'table-transform':
        case 'table-join':
          names.add(operation.stateStore.name);
          break;
        case 'windowed-aggregate':
          names.add(operation.stateStore.name);
          break;
        case 'processor':
          for (const stateStore of operation.stateStores) {
            names.add(stateStore.name);
          }
          break;
        case 'table-table-join':
          names.add(operation.leftStateStore.name);
          names.add(operation.rightStateStore.name);
          names.add(operation.resultStateStore.name);
          break;
        default:
          break;
      }
    }
  }
  return names;
}

export function windowedStateStoreTypes(topology: KafkaStreamsTopology): ReadonlyMap<string, KafkaStreamsWindowType> {
  const types = new Map<string, KafkaStreamsWindowType>();
  for (const branch of topology.branches) {
    for (const operation of branch.operations) {
      if (operation.kind !== 'windowed-aggregate') {
        continue;
      }
      const previous = types.get(operation.stateStore.name);
      if (previous !== undefined && previous !== operation.windowType) {
        throw new KafkaProtocolError(
          `Kafka Streams state store ${operation.stateStore.name} is used for incompatible window types`,
        );
      }
      types.set(operation.stateStore.name, operation.windowType);
    }
  }
  return types;
}

export function windowedStateStoreChangelogLogConfigs(
  topology: KafkaStreamsTopology,
  additionalRetentionValue: unknown,
): ReadonlyMap<string, Readonly<Record<string, string>>> {
  let additionalRetentionMs = defaultWindowStoreChangelogAdditionalRetentionMs;
  if (additionalRetentionValue !== undefined) {
    if (typeof additionalRetentionValue === 'number' && Number.isSafeInteger(additionalRetentionValue) &&
      additionalRetentionValue >= 0) {
      additionalRetentionMs = BigInt(additionalRetentionValue);
    } else if (typeof additionalRetentionValue === 'string' && /^\d+$/.test(additionalRetentionValue)) {
      additionalRetentionMs = BigInt(additionalRetentionValue);
    } else {
      throw new KafkaProtocolError(
        'Kafka Streams windowstore.changelog.additional.retention.ms must be a non-negative INT64',
      );
    }
    if (additionalRetentionMs > maxKafkaInt64) {
      throw new KafkaProtocolError(
        'Kafka Streams windowstore.changelog.additional.retention.ms must be a non-negative INT64',
      );
    }
  }

  const retentionByStore = new Map<string, bigint>();
  const registerRetention = (storeName: string, retentionMs: bigint): void => {
    const existing = retentionByStore.get(storeName);
    if (existing !== undefined && existing !== retentionMs) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${storeName} has incompatible changelog retention settings`,
      );
    }
    retentionByStore.set(storeName, retentionMs);
  };

  for (const branch of topology.branches) {
    for (const operation of branch.operations) {
      if (operation.kind === 'windowed-aggregate') {
        let retentionMs: bigint;
        switch (operation.windowType) {
          case 'time':
            retentionMs = BigInt(operation.windows.sizeMs) + BigInt(operation.windows.graceMs);
            break;
          case 'session':
            retentionMs = BigInt(operation.windows.inactivityGapMs) + BigInt(operation.windows.graceMs);
            break;
          case 'sliding':
            retentionMs = BigInt(operation.windows.timeDifferenceMs) + BigInt(operation.windows.graceMs);
            break;
        }
        registerRetention(operation.stateStore.name, retentionMs);
      } else if (operation.kind === 'stream-stream-join') {
        const retentionMs = BigInt(operation.windows.beforeMs) + BigInt(operation.windows.afterMs) +
          BigInt(operation.windows.graceMs);
        registerRetention(operation.leftStateStore.name, retentionMs);
        registerRetention(operation.rightStateStore.name, retentionMs);
      }
    }
  }

  return new Map([...retentionByStore].map(([storeName, retentionMs]) => [storeName, Object.freeze({
    'cleanup.policy': 'compact,delete',
    'retention.ms': (retentionMs + additionalRetentionMs > maxKafkaInt64
      ? maxKafkaInt64
      : retentionMs + additionalRetentionMs).toString(),
  })]));
}

export function validateStateStoreTopics(
  topology: KafkaStreamsTopology,
  applicationId: string,
  stateStores: readonly KafkaStreamsStateStore[],
  globalStores: readonly KafkaStreamsGlobalStateStore[],
  repartitionTopics: readonly KafkaStreamsRepartitionTopic[],
  repartitionTopicNames: ReadonlySet<string>,
): void {
  const stateTopics = new Set<string>();
  const physicalTopicName = (name: string): string =>
    repartitionTopicNames.has(name) ? `${applicationId}-${name}` : name;
  for (const store of stateStores) {
    if (!topology.sourceTopics.includes(store.sourceTopic)) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${store.name} references unknown source topic ${store.sourceTopic}`,
      );
    }
    if (store.loggingEnabled === false) {
      continue;
    }
    const changelogTopic = stateStoreTopicName(applicationId, store);
    const conflicts = stateTopics.has(changelogTopic) ||
      topology.sourceTopics.some((sourceTopic) => physicalTopicName(sourceTopic) === changelogTopic) ||
      repartitionTopics.some(({ name }) => physicalTopicName(name) === changelogTopic) ||
      globalStores.some(({ sourceTopic }) => sourceTopic === changelogTopic) ||
      topology.branches.some((branch) => branch.sinkTopic !== null &&
        physicalTopicName(branch.sinkTopic) === changelogTopic);
    if (conflicts) {
      throw new KafkaProtocolError(`Kafka Streams changelog topic ${changelogTopic} conflicts with the topology`);
    }
    stateTopics.add(changelogTopic);
  }
}

export function validateTopologyRuntimeOptions(
  topology: KafkaStreamsTopology,
  options: KafkaStreamsOptions,
  consumerOptions: KafkaStreamsOptions['consumer'],
): void {
  if (!Array.isArray(options.brokers) || options.brokers.length === 0 ||
    options.brokers.some((broker) => typeof broker !== 'string' || broker.trim().length === 0)) {
    throw new KafkaProtocolError('Kafka Streams requires one or more bootstrap broker addresses');
  }
  const sourceTopicPatterns = sourceTopicPatternsForTopology(topology);
  if ((topology.sourceTopics.length === 0 && sourceTopicPatterns.length === 0) || topology.branches.length === 0) {
    throw new KafkaProtocolError('Kafka Streams requires a built source-to-sink topology');
  }
  for (const pattern of sourceTopicPatterns) {
    compileKafkaStreamsTopicPattern(pattern);
  }
  validateKafkaStreamsCoPartitionTopology(topology, consumerOptions);
}

export function selectGlobalConsumerOptions(
  consumerOptions: KafkaStreamsOptions['consumer'],
): Pick<KafkaConsumerOptions, 'rackId' | 'fetchMaxWaitMs' | 'fetchMinBytes' | 'fetchMaxBytes' | 'partitionFetchMaxBytes' | 'maxPollRecords'> {
  return {
    ...(consumerOptions?.rackId === undefined ? {} : { rackId: consumerOptions.rackId }),
    ...(consumerOptions?.fetchMaxWaitMs === undefined ? {} : { fetchMaxWaitMs: consumerOptions.fetchMaxWaitMs }),
    ...(consumerOptions?.fetchMinBytes === undefined ? {} : { fetchMinBytes: consumerOptions.fetchMinBytes }),
    ...(consumerOptions?.fetchMaxBytes === undefined ? {} : { fetchMaxBytes: consumerOptions.fetchMaxBytes }),
    ...(consumerOptions?.partitionFetchMaxBytes === undefined
      ? {}
      : { partitionFetchMaxBytes: consumerOptions.partitionFetchMaxBytes }),
    ...(consumerOptions?.maxPollRecords === undefined ? {} : { maxPollRecords: consumerOptions.maxPollRecords }),
  };
}
