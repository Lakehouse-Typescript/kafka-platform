import { KafkaProtocolError } from '../errors.js';
import type { KafkaClientOptions, KafkaTransactionalOffset } from '../client/kafka-client-shared.js';
import { KafkaClient } from '../client/kafka-client.js';
import type { KafkaConsumerOptions, KafkaConsumerPartition, KafkaConsumerRecord } from '../client/kafka-consumer.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import type {
  KafkaStreamsOperation,
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
  KafkaStreamsGlobalStateStore,
  KafkaStreamsRepartitionTopic,
  KafkaStreamsStateStore,
  KafkaStreamsTopology,
  KafkaStreamsTopologyBranch,
} from './streams-builder.js';
import {
  KafkaStreamsWindowJoinProcessor,
  type KafkaStreamsWindowJoinBatch as KafkaStreamsSinkBatch,
  type KafkaStreamsWindowJoinStoredValue as KafkaStreamsStoredValue,
} from './streams-window-join-runtime.js';
import { processKafkaStreamsStatelessOperation } from './streams-stateless-runtime.js';
import { serializeKafkaStreamsBranchSink } from './streams-sink-runtime.js';
import { emitKafkaLog } from '../observability.js';
import { KafkaStreamsGlobalStoreRuntime } from './streams-global-store-runtime.js';
import { KafkaStreamsRepartitionManager } from './streams-repartition-manager.js';
import { createKafkaStreamsLocalReadOnlyStore } from './streams-local-store-runtime.js';
import { KafkaStreamsWindowedAggregateProcessor } from './streams-windowed-aggregate-runtime.js';
import { KafkaStreamsTableGroupByProcessor } from './streams-table-groupby-runtime.js';
import {
  createKafkaStreamsProcessorBindings,
  KafkaStreamsProcessorRuntime,
  resolveKafkaStreamsStateDirectory,
  validateKafkaStreamsApplicationId,
  validateKafkaStreamsProcessingGuarantee,
  validateKafkaStreamsReplicationFactor,
  type KafkaStreamsProcessorPunctuationResult,
} from './streams-processor-runtime.js';
import {
  validateKafkaStreamsCoPartitionTopology,
  validateKafkaStreamsCoPartitionedSources,
} from './streams-cogrouped-runtime.js';
import {
  createRunController,
  cloneStateStoreValue,
  decodeTimestampedValue,
  offsetKey,
  stateKeyId,
  stateStoreTopicName,
  timestampedValue,
  transactionIdForAssignment,
  validateKafkaStreamsInternalTopicName,
  validateKafkaStreamsRepartitionTopicDefinition,
  validateGlobalStoreDefinitions,
} from './streams-runtime-utils.js';
import type { KafkaStreamsReadOnlyKeyValueStore } from './streams-table.js';
import { topicAlreadyExists } from '../protocol/error-codes.js';
import {
  KafkaStreamsMetricsRegistry,
  type KafkaStreamsMetricObserver,
} from './streams-metrics.js';
import {
  compileKafkaStreamsTopicPattern,
  kafkaStreamsBranchesForTopic,
  kafkaStreamsSubscriptionPattern,
  sourceTopicPatternsForTopology,
  validateKafkaStreamsPatternSourceAssignments,
  type KafkaStreamsPatternBranch,
} from './streams-pattern.js';

export type KafkaStreamsProcessingGuarantee = 'at_least_once' | 'exactly_once_v2';

export type KafkaStreamsState = 'created' | 'running' | 'stopping' | 'stopped' | 'failed';

export interface KafkaStreamsOptions extends Omit<KafkaClientOptions, 'brokers' | 'transactionalId' | 'enable2Pc'> {
  readonly applicationId: string;
  readonly applicationConfig?: Readonly<Record<string, unknown>>;
  readonly brokers: readonly string[];
  readonly onStreamsMetric?: KafkaStreamsMetricObserver;
  readonly stateDir?: string;
  readonly autoOffsetReset?: NonNullable<KafkaConsumerOptions['autoOffsetReset']>;
  readonly consumer?: Omit<KafkaConsumerOptions,
    'groupId' | 'isolationLevel' | 'enableAutoCommit' | 'autoCommitIntervalMs' | 'autoOffsetReset'>;
  readonly processingGuarantee?: KafkaStreamsProcessingGuarantee;
  readonly stateChangelogReplicationFactor?: number;
  readonly repartitionTopicReplicationFactor?: number;
}

export interface KafkaStreamsRunOptions {
  readonly signal?: AbortSignal;
}

type KafkaStreamsAggregateOperation = Extract<
  KafkaStreamsTopologyBranch['operations'][number],
  { readonly kind: 'aggregate' }
>;

type KafkaStreamsTableTableJoinOperation = Extract<
  KafkaStreamsTopologyBranch['operations'][number],
  { readonly kind: 'table-table-join' }
>;

const defaultExactlyOnceTransactionTimeoutMs = 10_000;

function validateRepartitionTopology(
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

function stateStoresForTopology(topology: KafkaStreamsTopology): readonly KafkaStreamsStateStore[] {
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

function queryableStateStoreNames(topology: KafkaStreamsTopology): ReadonlySet<string> {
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

function validateStateStoreTopics(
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

function validateTopologyRuntimeOptions(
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

export class KafkaStreams {
  private readonly clientOptions: KafkaClientOptions;
  private readonly globalConsumerOptions: Pick<
    KafkaConsumerOptions,
    'fetchMaxWaitMs' | 'fetchMinBytes' | 'fetchMaxBytes' | 'partitionFetchMaxBytes'
  >;
  private readonly client: KafkaClient;
  private readonly consumer: ReturnType<KafkaClient['consumer']>;
  private readonly stateRestoreConsumer: ReturnType<KafkaClient['consumer']> | undefined;
  private readonly stateStores: readonly KafkaStreamsStateStore[];
  private readonly queryableStateStoreNames: ReadonlySet<string>;
  private readonly globalStores: readonly KafkaStreamsGlobalStateStore[];
  private readonly globalStoreRuntime: KafkaStreamsGlobalStoreRuntime;
  private readonly windowedAggregateProcessor = new KafkaStreamsWindowedAggregateProcessor();
  private readonly tableGroupByProcessor = new KafkaStreamsTableGroupByProcessor();
  private readonly repartitionManager: KafkaStreamsRepartitionManager;
  private readonly repartitionTopics: readonly KafkaStreamsRepartitionTopic[];
  private readonly repartitionTopicNames: ReadonlySet<string>;
  private readonly sourceTopicPatterns: readonly string[];
  private readonly topicPatternBranches: readonly KafkaStreamsPatternBranch[];
  private readonly internalPhysicalTopicNames: ReadonlySet<string>;
  private readonly stateChangelogReplicationFactor: number;
  private readonly repartitionTopicReplicationFactor: number;
  private readonly stateValues = new Map<string, Map<number, Map<string, KafkaStreamsStoredValue>>>();
  private readonly windowJoinProcessor = new KafkaStreamsWindowJoinProcessor();
  private readonly processorRuntime: KafkaStreamsProcessorRuntime;
  private readonly processorMetrics: KafkaStreamsMetricsRegistry;
  private readonly stateStorePartitionCounts = new Map<string, number>();
  private readonly repartitionPartitionCounts = new Map<string, number>();
  private readonly sinkPartitionCounts = new Map<string, number>();
  private restoredStateAssignment = '';
  private transactionClient: KafkaClient | undefined;
  private transactionClientId: string | undefined;
  private readonly applicationId: string;
  private readonly stateDirectory: string;
  private readonly processingGuarantee: KafkaStreamsProcessingGuarantee;
  private stateValue: KafkaStreamsState = 'created';
  private runController: AbortController | undefined;
  private runTask: Promise<void> | undefined;
  private cleanupTask: Promise<void> | undefined;
  private transactionActive = false;
  private readonly readinessPromise: Promise<void>;
  private resolveReadiness!: () => void;
  private rejectReadiness!: (cause: unknown) => void;
  private readinessSettled = false;

  constructor(
    private readonly topology: KafkaStreamsTopology,
    options: KafkaStreamsOptions,
  ) {
    this.readinessPromise = new Promise<void>((resolve, reject) => {
      this.resolveReadiness = resolve;
      this.rejectReadiness = reject;
    });
    void this.readinessPromise.catch(() => undefined);
    validateKafkaStreamsApplicationId(options.applicationId);
    this.applicationId = options.applicationId;
    this.stateDirectory = resolveKafkaStreamsStateDirectory(options.stateDir);
    this.processorMetrics = new KafkaStreamsMetricsRegistry(options.applicationConfig, options.onStreamsMetric);
    this.processingGuarantee = options.processingGuarantee ?? 'at_least_once';
    validateKafkaStreamsProcessingGuarantee(this.processingGuarantee);
    this.stateStores = stateStoresForTopology(topology);
    this.queryableStateStoreNames = queryableStateStoreNames(topology);
    this.globalStores = topology.globalStores ?? [];
    const repartitionValidation = validateRepartitionTopology(topology, this.applicationId);
    this.repartitionTopics = repartitionValidation.topics;
    this.repartitionTopicNames = repartitionValidation.names;
    this.sourceTopicPatterns = sourceTopicPatternsForTopology(topology);
    this.topicPatternBranches = topology.branches.flatMap((branch) => {
      const patterns = branch.sourceTopicPatterns ?? [];
      return patterns.length === 0 ? [] : [{
        branch,
        matchers: patterns.map(compileKafkaStreamsTopicPattern),
      }];
    });
    this.internalPhysicalTopicNames = new Set([
      ...this.repartitionTopics.map(({ name }) => this.physicalTopicName(name)),
      ...this.stateStores.filter(({ loggingEnabled }) => loggingEnabled !== false)
        .map((stateStore) => stateStoreTopicName(this.applicationId, stateStore)),
    ]);
    this.stateChangelogReplicationFactor = options.stateChangelogReplicationFactor ?? -1;
    validateKafkaStreamsReplicationFactor(this.stateChangelogReplicationFactor, 'state changelog');
    this.repartitionTopicReplicationFactor = options.repartitionTopicReplicationFactor ?? 1;
    validateKafkaStreamsReplicationFactor(this.repartitionTopicReplicationFactor, 'repartition topic');
    validateGlobalStoreDefinitions(this.globalStores, this.stateStores);
    validateStateStoreTopics(
      topology,
      this.applicationId,
      this.stateStores,
      this.globalStores,
      this.repartitionTopics,
      this.repartitionTopicNames,
    );
    const {
      applicationId: _applicationId,
      applicationConfig: _applicationConfig,
      onStreamsMetric: _onStreamsMetric,
      stateDir: _stateDir,
      brokers,
      autoOffsetReset,
      consumer: consumerOptions,
      processingGuarantee: _processingGuarantee,
      stateChangelogReplicationFactor: _stateChangelogReplicationFactor,
      repartitionTopicReplicationFactor: _repartitionTopicReplicationFactor,
      ...clientOptions
    } = options;
    validateTopologyRuntimeOptions(topology, options, consumerOptions);
    // These controls stay owned by the Streams runtime even for untyped callers.
    const safeClientOptions = { ...clientOptions } as Record<string, unknown>;
    delete safeClientOptions.transactionalId;
    delete safeClientOptions.enable2Pc;
    this.clientOptions = {
      ...(safeClientOptions as KafkaClientOptions),
      brokers,
      clientId: (safeClientOptions.clientId as string | undefined) ?? this.applicationId + '-streams',
    };
    this.globalConsumerOptions = {
      ...(consumerOptions?.fetchMaxWaitMs === undefined ? {} : { fetchMaxWaitMs: consumerOptions.fetchMaxWaitMs }),
      ...(consumerOptions?.fetchMinBytes === undefined ? {} : { fetchMinBytes: consumerOptions.fetchMinBytes }),
      ...(consumerOptions?.fetchMaxBytes === undefined ? {} : { fetchMaxBytes: consumerOptions.fetchMaxBytes }),
      ...(consumerOptions?.partitionFetchMaxBytes === undefined
        ? {}
        : { partitionFetchMaxBytes: consumerOptions.partitionFetchMaxBytes }),
    };
    this.client = new KafkaClient(this.clientOptions);
    this.globalStoreRuntime = new KafkaStreamsGlobalStoreRuntime(
      this.client,
      this.globalStores,
      this.globalConsumerOptions,
      this.processingGuarantee === 'exactly_once_v2' ? 'read_committed' : 'read_uncommitted',
    );
    const bindings = createKafkaStreamsProcessorBindings(this.topology, (topic) => this.physicalTopicName(topic));
    this.processorRuntime = new KafkaStreamsProcessorRuntime(
      this.applicationId, this.stateValues,
      bindings,
      options.applicationConfig,
      Object.freeze({
        'application.id': this.applicationId,
        'bootstrap.servers': Object.freeze([...brokers]),
        'processing.guarantee': this.processingGuarantee,
        'state.dir': this.stateDirectory,
        'metrics.recording.level': options.applicationConfig?.['metrics.recording.level'] ?? 'INFO',
        'metrics.sample.window.ms': options.applicationConfig?.['metrics.sample.window.ms'] ?? 30_000,
        'metrics.num.samples': options.applicationConfig?.['metrics.num.samples'] ?? 2,
      }),
      this.stateDirectory,
      this.processorMetrics,
      this.globalStoreRuntime,
      () => this.stateValue === 'running',
    );
    const safeConsumerOptions = { ...consumerOptions } as Record<string, unknown>;
    delete safeConsumerOptions.enableAutoCommit;
    delete safeConsumerOptions.autoCommitIntervalMs;
    this.consumer = this.client.consumer({
      ...safeConsumerOptions,
      groupId: this.applicationId,
      autoOffsetReset: autoOffsetReset ?? 'earliest',
      isolationLevel: this.processingGuarantee === 'exactly_once_v2' ? 'read_committed' : 'read_uncommitted',
      enableAutoCommit: false,
    } as KafkaConsumerOptions);
    this.repartitionManager = new KafkaStreamsRepartitionManager(
      this.client,
      this.consumer,
      this.applicationId,
      this.repartitionTopicReplicationFactor,
      this.repartitionTopics,
      this.internalPhysicalTopicNames,
      this.topology.coPartitionGroups ?? [],
    );
    this.stateRestoreConsumer = this.stateStores.length === 0
      ? undefined
      : this.client.consumer({ autoOffsetReset: 'earliest', isolationLevel: 'read_committed' });
  }

  get state(): KafkaStreamsState {
    return this.stateValue;
  }

  get guarantee(): KafkaStreamsProcessingGuarantee {
    return this.processingGuarantee;
  }

  waitUntilReady(): Promise<void> {
    if (this.stateValue === 'created') {
      throw new KafkaProtocolError('Kafka Streams must be running before waiting for readiness');
    }
    return this.readinessPromise;
  }

  store<Key, Value>(storeName: string): KafkaStreamsReadOnlyKeyValueStore<Key, Value> {
    if (this.globalStores.some((store) => store.name === storeName)) {
      return this.globalStoreRuntime.store(storeName, () => this.stateValue === 'running');
    }
    const stateStore = this.stateStores.find((store) => store.name === storeName);
    if (stateStore === undefined) {
      throw new KafkaProtocolError(`Kafka Streams state store ${storeName} does not exist`);
    }
    if (!this.queryableStateStoreNames.has(storeName)) {
      throw new KafkaProtocolError(`Kafka Streams state store ${storeName} does not expose key-value queries`);
    }
    return createKafkaStreamsLocalReadOnlyStore(
      stateStore,
      () => this.stateValues.get(storeName),
      () => {
        if (!this.readinessSettled || this.stateValue !== 'running') {
          throw new KafkaProtocolError(`Kafka Streams state store ${storeName} is not available`);
        }
      },
    );
  }

  private physicalTopicName(topicName: string): string {
    return this.repartitionTopicNames.has(topicName) ? `${this.applicationId}-${topicName}` : topicName;
  }

  private async sinkPartitionCount(topicName: string): Promise<number> {
    const cached = this.sinkPartitionCounts.get(topicName);
    if (cached !== undefined) {
      return cached;
    }
    const partitionCount = (await this.consumer.partitionsFor(topicName)).length;
    if (partitionCount === 0) {
      throw new KafkaProtocolError(`Kafka Streams sink topic ${topicName} has no partitions`);
    }
    this.sinkPartitionCounts.set(topicName, partitionCount);
    return partitionCount;
  }

  private isInternalTopic(topicName: string): boolean {
    return this.repartitionTopics.some(({ name }) => this.physicalTopicName(name) === topicName) ||
      this.stateStores.some((store) =>
        store.loggingEnabled !== false && stateStoreTopicName(this.applicationId, store) === topicName);
  }

  run(options: KafkaStreamsRunOptions = {}): Promise<void> {
    if (this.stateValue !== 'created') {
      throw new KafkaProtocolError('Kafka Streams runtime can only run once');
    }
    const { controller, removeExternalAbortListener } = createRunController(options.signal);
    this.runController = controller;
    const task = this.runLoop(controller, removeExternalAbortListener);
    this.runTask = task;
    return task;
  }

  async close(): Promise<void> {
    if (this.stateValue === 'created') {
      this.stateValue = 'stopped';
      await this.closeResources();
      return;
    }
    if (this.stateValue === 'running') {
      this.stateValue = 'stopping';
      this.runController?.abort();
    }
    if (this.runTask !== undefined) {
      await this.runTask;
    } else {
      await this.closeResources();
    }
  }

  private async runLoop(
    controller: AbortController,
    removeExternalAbortListener: () => void,
  ): Promise<void> {
    this.stateValue = 'running';
    let failed = false;
    let failure: unknown;
    try {
      await this.prepareStateStores(controller.signal);
      await this.globalStoreRuntime.prepare(controller.signal);
      this.globalStoreRuntime.start(controller);
      const sourceTopics = this.topology.sourceTopics.map((topic) => this.physicalTopicName(topic));
      if (this.sourceTopicPatterns.length === 0) {
        await this.consumer.subscribe(sourceTopics);
      } else {
        this.consumer.subscribePattern(kafkaStreamsSubscriptionPattern(sourceTopics, this.sourceTopicPatterns));
      }
      while (!controller.signal.aborted) {
        const records = await this.consumer.poll({ signal: controller.signal });
        const assignment = this.consumer.assignment;
        validateKafkaStreamsPatternSourceAssignments(
          assignment.map(({ topic }) => topic),
          this.topicPatternBranches,
          this.internalPhysicalTopicNames,
        );
        await this.processorRuntime.syncAssignment(assignment);
        await this.restoreAssignedState(controller.signal);
        const currentSystemTimeMs = BigInt(Date.now());
        this.processorRuntime.updateSystemTime(currentSystemTimeMs);
        if (!this.readinessSettled) {
          this.globalStoreRuntime.markReady();
          this.readinessSettled = true;
          this.resolveReadiness();
        }
        if (records.length > 0 || this.processorRuntime.needsInitialization ||
          this.processorRuntime.hasDueWallClockPunctuation(currentSystemTimeMs)) {
          await this.processBatch(records);
        }
      }
    } catch (cause) {
      if (controller.signal.aborted && cause === controller.signal.reason) {
        if (this.globalStoreRuntime.error !== undefined) {
          failed = true;
          failure = this.globalStoreRuntime.error;
        }
      } else {
        failed = true;
        failure = cause;
      }
    } finally {
      removeExternalAbortListener();
      if (!this.readinessSettled) {
        this.readinessSettled = true;
        this.rejectReadiness(failed ? failure : new KafkaProtocolError(
          'Kafka Streams stopped before global state stores were ready',
        ));
      }
      if (!controller.signal.aborted) {
        controller.abort(failure);
      }
      try {
        await this.abortActiveTransaction();
      } catch (cause) {
        if (!failed) {
          failed = true;
          failure = cause;
        }
      }
      try {
        await this.closeResources();
      } catch (cause) {
        if (!failed) {
          failed = true;
          failure = cause;
        }
      }
      this.stateValue = failed ? 'failed' : 'stopped';
    }
    if (failed) {
      throw failure;
    }
  }

  private async prepareStateStores(signal: AbortSignal): Promise<void> {
    await this.prepareRepartitionTopics(signal);
    await validateKafkaStreamsCoPartitionedSources({
      topology: this.topology,
      consumer: this.consumer,
      physicalTopicName: (topicName) => this.physicalTopicName(topicName),
      repartitionPartitionCounts: this.repartitionPartitionCounts,
      signal,
    });
    for (const stateStore of this.stateStores) {
      const sourceTopic = this.physicalTopicName(stateStore.sourceTopic);
      const sourcePartitions = await this.consumer.partitionsFor(sourceTopic, { signal });
      if (sourcePartitions.length === 0) {
        throw new KafkaProtocolError(`Kafka Streams source topic ${sourceTopic} has no partitions`);
      }
      if (this.stateStorePartitionCounts.get(stateStore.name) === sourcePartitions.length) {
        continue;
      }
      if (stateStore.loggingEnabled === false) {
        this.stateStorePartitionCounts.set(stateStore.name, sourcePartitions.length);
        continue;
      }
      const changelogTopic = stateStoreTopicName(this.applicationId, stateStore);
      if (changelogTopic.length > 249 || !/^[a-zA-Z0-9._-]+$/.test(changelogTopic) ||
        changelogTopic === '.' || changelogTopic === '..') {
        throw new KafkaProtocolError(`Kafka Streams changelog topic name ${changelogTopic} is invalid`);
      }
      await this.ensureChangelogTopic(
        changelogTopic,
        sourcePartitions.length,
        sourceTopic,
        signal,
        stateStore.logConfig,
      );
      await this.assertChangelogTopicCompacted(changelogTopic);
      this.stateStorePartitionCounts.set(stateStore.name, sourcePartitions.length);
    }
    for (const branch of this.topology.branches) {
      for (const operation of branch.operations) {
        if (operation.kind === 'table-table-join') {
          const leftPartitionCount = this.stateStorePartitionCounts.get(operation.leftStateStore.name);
          const rightPartitionCount = this.stateStorePartitionCounts.get(operation.rightStateStore.name);
          if (leftPartitionCount === undefined || rightPartitionCount === undefined ||
            leftPartitionCount !== rightPartitionCount) {
            throw new KafkaProtocolError(
              'Kafka Streams table joins require both tables to have the same partition count',
            );
          }
          continue;
        }
        if (operation.kind !== 'stream-stream-join') {
          continue;
        }
        const partitionCounts = [
          operation.leftStateStore,
          operation.rightStateStore,
          operation.streamTimeStore,
        ].map(({ name }) => this.stateStorePartitionCounts.get(name));
        if (partitionCounts.some((count) => count === undefined || count !== partitionCounts[0])) {
          throw new KafkaProtocolError(
            'Kafka Streams window joins require both input streams to have the same partition count',
          );
        }
      }
    }
  }

  private async prepareRepartitionTopics(signal: AbortSignal): Promise<void> {
    const partitionCounts = await this.repartitionManager.prepare(
      signal,
      (topicName) => this.physicalTopicName(topicName),
    );
    for (const [topicName, partitionCount] of partitionCounts) {
      this.repartitionPartitionCounts.set(topicName, partitionCount);
    }
  }

  private async ensureChangelogTopic(
    changelogTopic: string,
    partitionCount: number,
    sourceTopic: string,
    signal: AbortSignal,
    logConfig: Readonly<Record<string, string>> | undefined,
  ): Promise<void> {
    let changelogPartitions = await this.consumer.partitionsFor(changelogTopic, { signal });
    if (changelogPartitions.length === 0) {
      const created = await this.client.admin.topics.createTopics({
        topics: [{
          name: changelogTopic,
          numPartitions: partitionCount,
          replicationFactor: this.stateChangelogReplicationFactor,
          configs: Object.entries({
            'cleanup.policy': 'compact',
            ...logConfig,
          }).map(([name, value]) => ({ name, value })),
        }],
      });
      const result = created.topics.find((topic) => topic.name === changelogTopic);
      if (result === undefined || (result.errorCode !== 0 && result.errorCode !== topicAlreadyExists)) {
        throw new KafkaProtocolError(
          `Kafka Streams could not create changelog topic ${changelogTopic}: ${result?.errorMessage ??
            `Kafka error ${result?.errorCode ?? 'unknown'}`}`,
        );
      }
      changelogPartitions = await this.consumer.partitionsFor(changelogTopic, { signal });
    }
    if (changelogPartitions.length !== partitionCount) {
      throw new KafkaProtocolError(
        `Kafka Streams internal topic ${changelogTopic} has invalid partitions: expected ${partitionCount}; ` +
          `actual ${changelogPartitions.length}. Run kafka-streams-application-reset and restart the application ` +
          'to rebuild its internal topics.',
      );
    }
  }

  private async assertChangelogTopicCompacted(changelogTopic: string): Promise<void> {
    const configs = await this.client.admin.configs.describeConfigs({
        resources: [{
          resourceType: kafkaConfigResourceTypes.topic,
          resourceName: changelogTopic,
          configurationKeys: ['cleanup.policy'],
        }],
      });
    const config = configs.results.find((resource) => resource.resourceName === changelogTopic);
    if (config === undefined || config.errorCode !== 0) {
      throw new KafkaProtocolError(
        `Kafka Streams could not inspect changelog topic ${changelogTopic}: ${config?.errorMessage ??
          `Kafka error ${config?.errorCode ?? 'unknown'}`}`,
      );
    }
    const cleanupPolicy = config.configs.find(({ name }) => name === 'cleanup.policy')?.value ?? '';
    if (!cleanupPolicy.split(',').map((policy) => policy.trim()).includes('compact')) {
      throw new KafkaProtocolError(
        `Kafka Streams changelog topic ${changelogTopic} must include compact in cleanup.policy`,
      );
    }
  }

  private async restoreAssignedState(signal: AbortSignal): Promise<void> {
    if (this.stateStores.length === 0 && this.sourceTopicPatterns.length === 0) {
      return;
    }
    const assignment = this.consumer.assignment;
    const stateAssignment = this.stateStores.map((stateStore) => [
      stateStore.name,
      assignment
        .filter((partition) => partition.topic === this.physicalTopicName(stateStore.sourceTopic))
        .map(({ partition }) => partition)
        .sort((left, right) => left - right),
    ]);
    const patternAssignment = this.sourceTopicPatterns.length === 0
      ? null
      : assignment
        .map(({ topic, partition }) => ({ topic, partition }))
        .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition);
    const signature = JSON.stringify({ stateAssignment, patternAssignment });
    if (signature === this.restoredStateAssignment) {
      return;
    }
    await this.prepareStateStores(signal);
    if (this.stateStores.length === 0) {
      this.restoredStateAssignment = signature;
      return;
    }
    this.windowJoinProcessor.reset();
    for (const stateStore of this.stateStores) {
      const sourcePartitions = assignment
        .filter((partition) => partition.topic === this.physicalTopicName(stateStore.sourceTopic))
        .map(({ partition }) => partition);
      this.stateValues.set(stateStore.name, new Map());
      if (sourcePartitions.length > 0 && stateStore.loggingEnabled !== false) {
        await this.restoreStateStore(
          stateStore,
          sourcePartitions.map((partition) => ({
            topic: stateStoreTopicName(this.applicationId, stateStore),
            partition,
          })),
          signal,
        );
      }
    }
    this.restoredStateAssignment = signature;
  }

  private async restoreStateStore(
    stateStore: KafkaStreamsStateStore,
    partitions: readonly KafkaConsumerPartition[],
    signal: AbortSignal,
  ): Promise<void> {
    const restoreConsumer = this.stateRestoreConsumer;
    if (restoreConsumer === undefined) {
      throw new KafkaProtocolError('Kafka Streams state restore consumer is not available');
    }
    const valuesByPartition = this.stateValues.get(stateStore.name)!;
    for (const { partition } of partitions) {
      valuesByPartition.set(partition, new Map());
    }
    await restoreConsumer.assign(partitions);
    await restoreConsumer.seekToBeginning(partitions, { signal });
    const endOffsets = await restoreConsumer.endOffsets(partitions, { signal });
    const targets = new Map(endOffsets.map(({ topic, partition, offset }) => [
      offsetKey(topic, partition),
      offset,
    ]));
    while (true) {
      let complete = true;
      for (const partition of partitions) {
        const key = offsetKey(partition.topic, partition.partition);
        if (await restoreConsumer.position(partition, { signal }) < (targets.get(key) ?? 0n)) {
          complete = false;
          break;
        }
      }
      if (complete) {
        return;
      }
      const records = await restoreConsumer.poll({ signal });
      for (const record of records) {
        const recordKey = offsetKey(record.topic, record.partition);
        const target = targets.get(recordKey);
        if (target === undefined || record.offset >= target) {
          continue;
        }
        if (record.key === null) {
          throw new KafkaProtocolError(`Kafka Streams changelog ${record.topic} contains a null key`);
        }
        const partitionValues = valuesByPartition.get(record.partition)!;
        const keyId = stateKeyId(record.key);
        if (record.value === null) {
          partitionValues.delete(keyId);
          continue;
        }
        const decoded = decodeTimestampedValue(record.value);
        const value = stateStore.valueSerde.deserialize(decoded.value);
        if (value === null) {
          partitionValues.delete(keyId);
          continue;
        }
        partitionValues.set(keyId, { value, timestamp: decoded.timestamp });
      }
    }
  }

  private async purgeCommittedRepartitionRecords(
    committedOffsets: readonly KafkaTransactionalOffset[],
  ): Promise<void> {
    const physicalRepartitionTopics = new Set(
      this.repartitionTopics.map(({ name }) => this.physicalTopicName(name)),
    );
    const partitions = committedOffsets
      .filter(({ topic }) => physicalRepartitionTopics.has(topic))
      .map(({ topic, partition, offset }) => ({ topic, partition, offset }));
    if (partitions.length === 0) {
      return;
    }
    try {
      await this.client.admin.topics.deleteRecords({ partitions });
    } catch (cause) {
      emitKafkaLog(this.clientOptions.onLog, {
        level: 'warn',
        component: 'client',
        loggerName: 'KafkaStreams',
        message: 'Kafka Streams could not purge committed repartition records',
        cause,
      });
    }
  }

  private async processBatch(records: readonly KafkaConsumerRecord[]): Promise<void> {
    const exactlyOnce = this.processingGuarantee === 'exactly_once_v2';
    if (exactlyOnce) {
      const producer = await this.getTransactionClient();
      producer.beginTransaction();
      this.transactionActive = true;
    }
    const producer = exactlyOnce ? this.transactionClient! : this.client;
    try {
      this.sinkPartitionCounts.clear();
      const branchesBySourceTopic = new Map<string, KafkaStreamsTopologyBranch[]>();
      for (const branch of this.topology.branches) {
        for (const topic of branch.sourceTopics) {
          const physicalTopic = this.physicalTopicName(topic);
          const branches = branchesBySourceTopic.get(physicalTopic) ?? [];
          branches.push(branch);
          branchesBySourceTopic.set(physicalTopic, branches);
        }
      }

      const outputBatches = new Map<string, KafkaStreamsSinkBatch>();
      const offsets = new Map<string, KafkaTransactionalOffset>();
      await this.processorRuntime.initializeAssigned(this.consumer.assignment, outputBatches);
      for (const source of records) {
        this.processorRuntime.advanceStreamTime(source.topic, source.partition, source.timestamp, outputBatches);
        offsets.set(offsetKey(source.topic, source.partition), {
          topic: source.topic,
          partition: source.partition,
          offset: source.offset + 1n,
          leaderEpoch: source.leaderEpoch,
        });
        const context: KafkaStreamsRecordContext = {
          topic: source.topic,
          partition: source.partition,
          offset: source.offset,
          leaderEpoch: source.leaderEpoch,
        };
        const operationResults = new Map<object, readonly KafkaStreamsRecord<unknown, unknown>[]>();
        const branchResults = new Map<object, readonly number[]>();
        const sourceBranches = kafkaStreamsBranchesForTopic(
          source.topic,
          branchesBySourceTopic,
          this.topicPatternBranches,
          this.internalPhysicalTopicNames,
        );
        for (const branch of sourceBranches) {
          const outputs = await this.processBranch(
            branch,
            source,
            context,
            operationResults,
            branchResults,
            outputBatches,
          );
          for (const output of outputs) {
            const batch = outputBatches.get(output.topic) ?? { topic: output.topic, messages: [] };
            batch.messages.push(...output.messages);
            outputBatches.set(output.topic, batch);
          }
        }
        await this.processorRuntime.punctuatePendingStreamTime(source.partition, source, outputBatches);
        await this.processorRuntime.processPendingStreamTimePunctuations((result) =>
          this.processPunctuationResult(result, outputBatches));
      }

      const punctuationResults = await this.processorRuntime.punctuateWallClock(BigInt(Date.now()), outputBatches);
      for (const result of punctuationResults) {
        await this.processPunctuationResult(result, outputBatches);
      }
      await this.processorRuntime.processPendingStreamTimePunctuations((result) =>
        this.processPunctuationResult(result, outputBatches));

      for (const batch of outputBatches.values()) {
        await producer.send({ topic: batch.topic, messages: batch.messages });
      }
      const committedOffsets = [...offsets.values()];
      if (exactlyOnce) {
        if (committedOffsets.length > 0) {
          await producer.sendOffsetsToTransaction(
            this.applicationId,
            committedOffsets,
            this.consumer.groupMetadata(),
          );
        }
        await producer.commitTransaction();
        this.transactionActive = false;
      } else if (committedOffsets.length > 0) {
        await this.consumer.commit(committedOffsets);
      }
      await this.purgeCommittedRepartitionRecords(committedOffsets);
    } catch (cause) {
      try {
        await this.abortActiveTransaction();
      } catch {}
      throw cause;
    }
  }

  private async processBranch(
    branch: KafkaStreamsTopologyBranch,
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    operationResults: Map<object, readonly KafkaStreamsRecord<unknown, unknown>[]>,
    branchResults: Map<object, readonly number[]>,
    outputBatches: Map<string, KafkaStreamsSinkBatch>,
  ): Promise<readonly KafkaStreamsSinkBatch[]> {
    const messages: KafkaStreamsRecord<unknown, unknown>[] = [{
      key: branch.sourceKeySerde.deserialize(source.key),
      value: branch.sourceValueSerde.deserialize(source.value),
      timestamp: source.timestamp,
      headers: source.headers,
      recordContext: context,
    }];
    return this.processBranchMessages(
      branch,
      messages,
      source,
      context,
      operationResults,
      branchResults,
      outputBatches,
      0,
    );
  }

  private async processBranchMessages(
    branch: KafkaStreamsTopologyBranch,
    initialMessages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    operationResults: Map<object, readonly KafkaStreamsRecord<unknown, unknown>[]>,
    branchResults: Map<object, readonly number[]>,
    outputBatches: Map<string, KafkaStreamsSinkBatch>,
    startIndex: number,
  ): Promise<readonly KafkaStreamsSinkBatch[]> {
    let messages = [...initialMessages];
    for (let index = startIndex; index < branch.operations.length; index += 1) {
      const operation = branch.operations[index]!;
      const previousResult = operationResults.get(operation);
      if (previousResult !== undefined) {
        messages = [...previousResult];
        continue;
      }
      if (operation.kind === 'processor') {
        const processorMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
        for (const message of messages) {
          processorMessages.push(...await this.processorRuntime.process(
            operation,
            [message],
            source,
            outputBatches,
            context !== null,
          ));
        }
        messages = processorMessages;
        operationResults.set(operation, messages);
        continue;
      }
      const tableMessages = await this.tableGroupByProcessor.process(
        operation,
        messages,
        source,
        context,
        outputBatches,
        this.stateValues,
        this.applicationId,
        (topicName) => this.physicalTopicName(topicName),
      );
      messages = tableMessages ?? await this.processNonTableOperation(
        operation,
        messages,
        source,
        context,
        outputBatches,
        branchResults,
      );
      operationResults.set(operation, messages);
    }
    return serializeKafkaStreamsBranchSink(branch, messages, context, {
      repartitionTopics: this.repartitionTopics,
      repartitionPartitionCounts: this.repartitionPartitionCounts,
      physicalTopicName: (topicName) => this.physicalTopicName(topicName),
      partitionCountForTopic: (topicName) => this.sinkPartitionCount(topicName),
      isInternalTopic: (topicName) => this.isInternalTopic(topicName),
    });
  }

  private async processPunctuationResult(
    result: KafkaStreamsProcessorPunctuationResult,
    outputBatches: Map<string, KafkaStreamsSinkBatch>,
  ): Promise<void> {
    const operationResults = new Map<object, readonly KafkaStreamsRecord<unknown, unknown>[]>([
      [result.operation, result.records],
    ]);
    const branchResults = new Map<object, readonly number[]>();
    for (const branch of this.topology.branches) {
      const operationIndex = branch.operations.indexOf(result.operation);
      if (operationIndex < 0 || result.records.length === 0) {
        continue;
      }
      const source: KafkaConsumerRecord = result.source ?? {
        topic: this.physicalTopicName(branch.sourceTopics[0]!),
        partition: result.partition,
        offset: 0n,
        leaderEpoch: 0,
        timestamp: result.timestampMs,
        key: null,
        value: null,
        headers: [],
      };
      const outputs = await this.processBranchMessages(
        branch,
        result.records,
        source,
        null,
        operationResults,
        branchResults,
        outputBatches,
        operationIndex + 1,
      );
      for (const output of outputs) {
        const batch = outputBatches.get(output.topic) ?? { topic: output.topic, messages: [] };
        batch.messages.push(...output.messages);
        outputBatches.set(output.topic, batch);
      }
    }
  }

  private async processNonTableOperation(
    operation: KafkaStreamsOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: Map<string, KafkaStreamsSinkBatch>,
    branchResults: Map<object, readonly number[]>,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const statelessResult = await processKafkaStreamsStatelessOperation(
      operation,
      messages,
      context,
      branchResults,
    );
    if (statelessResult !== null) {
      return statelessResult;
    }
    switch (operation.kind) {
      case 'processor':
        return this.processorRuntime.process(operation, messages, source, outputBatches, context !== null);
      case 'aggregate':
        return this.processAggregate(operation, messages, source, context, outputBatches);
      case 'windowed-aggregate':
        return this.windowedAggregateProcessor.process(
          operation,
          messages,
          source,
          context,
          outputBatches,
          this.stateValues,
          this.applicationId,
          (topicName) => this.physicalTopicName(topicName),
        );
      case 'table-join':
        return this.processTableJoin(operation, messages, source, context);
      case 'global-table-join':
        return this.processGlobalTableJoin(operation, messages, context);
      case 'table-table-join':
        return this.processTableTableJoin(operation, messages, source, context, outputBatches);
      case 'stream-stream-join':
        return this.windowJoinProcessor.process(
          operation,
          messages,
          source,
          context,
          outputBatches,
          {
            applicationId: this.applicationId,
            stateValues: this.stateValues,
            physicalTopicName: (topicName) => this.physicalTopicName(topicName),
          },
        );
      default:
        throw new KafkaProtocolError(`Kafka Streams could not process operation ${operation.kind}`);
    }
  }

  private async processAggregate(
    operation: KafkaStreamsAggregateOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: Map<string, KafkaStreamsSinkBatch>,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const stateStore = operation.stateStore;
    if (source.topic !== this.physicalTopicName(stateStore.sourceTopic)) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${stateStore.name} received a record from ${source.topic}`,
      );
    }
    const valuesByPartition = this.stateValues.get(stateStore.name) ?? new Map();
    const partitionValues = valuesByPartition.get(source.partition) ?? new Map<string, KafkaStreamsStoredValue>();
    valuesByPartition.set(source.partition, partitionValues);
    this.stateValues.set(stateStore.name, valuesByPartition);
    const nextMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
    const changelogTopic = stateStoreTopicName(this.applicationId, stateStore);
    for (const message of messages) {
      if (message.key === null || message.value === null) {
        continue;
      }
      const recordContext = message.recordContext === undefined ? context : message.recordContext;
      const keyBytes = stateStore.keySerde.serialize(message.key);
      if (keyBytes === null) {
        throw new KafkaProtocolError(
          `Kafka Streams state store ${stateStore.name} serialized a non-null key to null`,
        );
      }
      const keyId = stateKeyId(keyBytes);
      const previous = partitionValues.get(keyId);
      const currentValue = previous === undefined
        ? await operation.initialize()
        : cloneStateStoreValue(stateStore, previous.value);
      const value = await operation.aggregate(message.key, message.value, currentValue, recordContext);
      const timestamp = previous === undefined || message.timestamp > previous.timestamp
        ? message.timestamp
        : previous.timestamp;
      const encodedValue = stateStore.valueSerde.serialize(value);
      const batch = outputBatches.get(changelogTopic) ?? { topic: changelogTopic, messages: [] };
      batch.messages.push({
        key: keyBytes,
        value: timestampedValue(encodedValue, timestamp),
        timestamp,
        headers: [],
        partition: source.partition,
      });
      outputBatches.set(changelogTopic, batch);
      if (value === null || encodedValue === null) {
        partitionValues.delete(keyId);
      } else {
        partitionValues.set(keyId, { value, timestamp });
      }
      nextMessages.push({ ...message, value, timestamp });
    }
    return nextMessages;
  }

  private async processTableJoin(
    operation: Extract<KafkaStreamsTopologyBranch['operations'][number], { readonly kind: 'table-join' }>,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const partitionValues = this.stateValues.get(operation.stateStore.name)?.get(source.partition);
    const joinedMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
    for (const message of messages) {
      if (message.value === null || (message.key === null && !operation.left)) {
        continue;
      }
      const recordContext = message.recordContext === undefined ? context : message.recordContext;
      let storedValue: KafkaStreamsStoredValue | undefined;
      if (message.key !== null) {
        const keyBytes = operation.stateStore.keySerde.serialize(message.key);
        if (keyBytes === null) {
          throw new KafkaProtocolError(
            `Kafka Streams state store ${operation.stateStore.name} serialized a non-null join key to null`,
          );
        }
        storedValue = partitionValues?.get(stateKeyId(keyBytes));
      }
      if (storedValue === undefined && !operation.left) {
        continue;
      }
      joinedMessages.push({
        ...message,
        value: await operation.joiner(message.key, message.value, storedValue?.value ?? null, recordContext),
      });
    }
    return joinedMessages;
  }

  private async processGlobalTableJoin(
    operation: Extract<
      KafkaStreamsTopologyBranch['operations'][number],
      { readonly kind: 'global-table-join' }
    >,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    context: KafkaStreamsRecordContext | null,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const joinedMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
    for (const message of messages) {
      if (message.value === null) {
        continue;
      }
      const recordContext = message.recordContext === undefined ? context : message.recordContext;
      const tableKey = await operation.keySelector(message.key, message.value, recordContext);
      if (tableKey === null && !operation.left) {
        continue;
      }
      let storedValue: KafkaStreamsStoredValue | undefined;
      if (tableKey !== null) {
        const keyBytes = operation.stateStore.keySerde.serialize(tableKey);
        if (keyBytes === null) {
          throw new KafkaProtocolError(
            `Kafka Streams global store ${operation.stateStore.name} serialized a non-null lookup key to null`,
          );
        }
        storedValue = this.globalStoreRuntime.lookup(operation.stateStore.name, keyBytes);
      }
      if (storedValue === undefined && !operation.left) {
        continue;
      }
      joinedMessages.push({
        ...message,
        value: await operation.joiner(
          message.key,
          tableKey,
          message.value,
          storedValue?.value ?? null,
          recordContext,
        ),
      });
    }
    return joinedMessages;
  }

  private async processTableTableJoin(
    operation: KafkaStreamsTableTableJoinOperation,
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: Map<string, KafkaStreamsSinkBatch>,
  ): Promise<KafkaStreamsRecord<unknown, unknown>[]> {
    const expectedSourceTopic = operation.side === 'left'
      ? operation.leftStateStore.sourceTopic
      : operation.rightStateStore.sourceTopic;
    if (source.topic !== this.physicalTopicName(expectedSourceTopic)) {
      throw new KafkaProtocolError(
        `Kafka Streams table join received a record from unexpected source ${source.topic}`,
      );
    }
    const resultValuesByPartition = this.stateValues.get(operation.resultStateStore.name) ?? new Map();
    const resultValues = resultValuesByPartition.get(source.partition) ?? new Map<string, KafkaStreamsStoredValue>();
    resultValuesByPartition.set(source.partition, resultValues);
    this.stateValues.set(operation.resultStateStore.name, resultValuesByPartition);

    const joinedMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
    const changelogTopic = stateStoreTopicName(this.applicationId, operation.resultStateStore);
    for (const message of messages) {
      if (message.key === null) {
        continue;
      }
      const recordContext = message.recordContext === undefined ? context : message.recordContext;
      const resultKeyBytes = this.serializeTableJoinKey(operation.resultStateStore, message.key);
      const keyId = stateKeyId(resultKeyBytes);
      const leftValue = this.getTableJoinStateValue(operation.leftStateStore, source.partition, message.key);
      const rightValue = this.getTableJoinStateValue(operation.rightStateStore, source.partition, message.key);
      const hasLeft = leftValue !== undefined;
      const hasRight = rightValue !== undefined;
      const shouldJoin = this.shouldProduceTableJoin(operation.joinType, hasLeft, hasRight);
      const previousResult = resultValues.get(keyId);
      if (!shouldJoin && previousResult === undefined) {
        continue;
      }
      const oppositeValue = operation.side === 'left' ? rightValue : leftValue;
      const resultTimestamp = oppositeValue === undefined || message.timestamp >= oppositeValue.timestamp
        ? message.timestamp
        : oppositeValue.timestamp;

      const value = shouldJoin
        ? await operation.joiner(
          message.key,
          leftValue?.value ?? null,
          rightValue?.value ?? null,
          recordContext,
        )
        : null;
      const encodedValue = operation.resultStateStore.valueSerde.serialize(value);
      const emittedValue = value === null || encodedValue === null ? null : value;
      if (!this.writeTableJoinResult(
        resultValues,
        keyId,
        resultKeyBytes,
        emittedValue,
        encodedValue,
        resultTimestamp,
        source.partition,
        changelogTopic,
        outputBatches,
        previousResult,
      )) {
        continue;
      }
      joinedMessages.push({ ...message, value: emittedValue, timestamp: resultTimestamp });
    }
    return joinedMessages;
  }

  private serializeTableJoinKey(stateStore: KafkaStreamsStateStore, key: unknown): Uint8Array {
    const keyBytes = stateStore.keySerde.serialize(key);
    if (keyBytes === null) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${stateStore.name} serialized a non-null join key to null`,
      );
    }
    return keyBytes;
  }

  private getTableJoinStateValue(
    stateStore: KafkaStreamsStateStore,
    partition: number,
    key: unknown,
  ): KafkaStreamsStoredValue | undefined {
    const keyBytes = this.serializeTableJoinKey(stateStore, key);
    return this.stateValues.get(stateStore.name)?.get(partition)?.get(stateKeyId(keyBytes));
  }

  private shouldProduceTableJoin(
    joinType: KafkaStreamsTableTableJoinOperation['joinType'],
    hasLeft: boolean,
    hasRight: boolean,
  ): boolean {
    if (joinType === 'inner') {
      return hasLeft && hasRight;
    }
    if (joinType === 'left') {
      return hasLeft;
    }
    return hasLeft || hasRight;
  }

  private writeTableJoinResult(
    resultValues: Map<string, KafkaStreamsStoredValue>,
    keyId: string,
    keyBytes: Uint8Array,
    value: unknown | null,
    encodedValue: Uint8Array | null,
    timestamp: bigint,
    partition: number,
    changelogTopic: string,
    outputBatches: Map<string, KafkaStreamsSinkBatch>,
    previousResult: KafkaStreamsStoredValue | undefined,
  ): boolean {
    if ((value === null || encodedValue === null) && previousResult === undefined) {
      return false;
    }
    const batch = outputBatches.get(changelogTopic) ?? { topic: changelogTopic, messages: [] };
    batch.messages.push({
      key: keyBytes,
      value: timestampedValue(encodedValue, timestamp),
      timestamp,
      headers: [],
      partition,
    });
    outputBatches.set(changelogTopic, batch);
    if (value === null || encodedValue === null) {
      resultValues.delete(keyId);
    } else {
      resultValues.set(keyId, { value, timestamp });
    }
    return true;
  }

  private async abortActiveTransaction(): Promise<void> {
    if (!this.transactionActive) {
      return;
    }
    try {
      await this.transactionClient?.abortTransaction();
    } finally {
      this.transactionActive = false;
    }
  }

  private async getTransactionClient(): Promise<KafkaClient> {
    const assignment = this.consumer.assignment;
    if (assignment.length === 0) {
      throw new KafkaProtocolError('Kafka Streams cannot open a transaction without assigned source partitions');
    }
    const transactionId = transactionIdForAssignment(this.applicationId, assignment);
    if (this.transactionClient !== undefined && this.transactionClientId === transactionId) {
      return this.transactionClient;
    }
    if (this.transactionClient !== undefined) {
      await this.transactionClient.disconnectAsync();
    }
    this.transactionClient = new KafkaClient({
      ...this.clientOptions,
      clientId: this.clientOptions.clientId + '-producer',
      transactionalId: transactionId,
      transactionTimeoutMs: this.clientOptions.transactionTimeoutMs ?? defaultExactlyOnceTransactionTimeoutMs,
      idempotent: true,
    });
    this.transactionClientId = transactionId;
    return this.transactionClient;
  }

  private closeResources(): Promise<void> {
    if (this.cleanupTask !== undefined) {
      return this.cleanupTask;
    }
    const cleanup = (async (): Promise<void> => {
      let failed = false;
      let failure: unknown;
      try {
        await this.processorRuntime.close();
      } catch (cause) {
        failed = true;
        failure = cause;
      }
      try {
        await this.globalStoreRuntime.close();
      } catch (cause) {
        if (!failed) {
          failed = true;
          failure = cause;
        }
      }
      if (this.transactionClient !== undefined) {
        try {
          await this.transactionClient.disconnectAsync();
        } catch (cause) {
          if (!failed) {
            failed = true;
            failure = cause;
          }
        }
      }
      if (this.stateRestoreConsumer !== undefined) {
        try {
          await this.stateRestoreConsumer.close();
        } catch (cause) {
          if (!failed) {
            failed = true;
            failure = cause;
          }
        }
      }
      try {
        await this.consumer.close();
      } catch (cause) {
        if (!failed) {
          failed = true;
          failure = cause;
        }
      }
      try {
        await this.client.disconnectAsync();
      } catch (cause) {
        if (!failed) {
          failed = true;
          failure = cause;
        }
      }
      if (failed) {
        throw failure;
      }
    })();
    this.cleanupTask = cleanup;
    return cleanup;
  }
}
