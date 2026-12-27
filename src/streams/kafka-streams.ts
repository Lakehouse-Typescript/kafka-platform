import { KafkaProtocolError } from '../errors.js';
import { defaultRequestTimeoutMs, type KafkaClientOptions, type KafkaTransactionalOffset } from '../client/kafka-client-shared.js';
import { KafkaClient } from '../client/kafka-client.js';
import type {
  KafkaConsumerGroupMembershipOperation,
  KafkaConsumerOptions,
  KafkaConsumerPartition,
  KafkaConsumerRecord,
} from '../client/kafka-consumer.js';
import type {
  KafkaStreamsRecordContext,
  KafkaStreamsGlobalStateStore, KafkaStreamsRepartitionTopic, KafkaStreamsStateStore,
  KafkaStreamsTopology, KafkaStreamsTopologyBranch,
} from './streams-builder.js';
import {
  KafkaStreamsWindowJoinProcessor,
  type KafkaStreamsWindowJoinBatch as KafkaStreamsSinkBatch,
  type KafkaStreamsWindowJoinStoredValue as KafkaStreamsStoredValue,
} from './streams-window-join-runtime.js';
import { emitKafkaLog } from '../observability.js';
import { KafkaStreamsGlobalStoreRuntime } from './streams-global-store-runtime.js';
import { sendKafkaStreamsOutputBatch } from './streams-output-batches.js';
import { KafkaStreamsRepartitionManager } from './streams-repartition-manager.js';
import { KafkaStreamsSinkPartitionCounts } from './streams-sink-metadata.js';
import { createKafkaStreamsLocalReadOnlyStore } from './streams-local-store-runtime.js';
import {
  createKafkaStreamsProcessorBindings, KafkaStreamsProcessorRuntime,
  resolveKafkaStreamsStateDirectory, validateKafkaStreamsApplicationId,
  validateKafkaStreamsReplicationFactor,
} from './streams-processor-runtime.js';
import {
  validateKafkaStreamsCoPartitionedSources,
} from './streams-cogrouped-runtime.js';
import {
  createRunController,
  offsetKey,
  stateStoreTopicName,
  validateGlobalStoreDefinitions,
} from './streams-runtime-utils.js';
import type { KafkaStreamsReadOnlyKeyValueStore, KafkaStreamsReadOnlyKeyValueStoreWithHeaders } from './streams-table.js';
import type { KafkaStreamsPartitioner, KafkaStreamsWindowType } from './streams-types.js';
import { parseKafkaStreamsApplicationServer } from './streams-metadata.js';
import type { KafkaStreamsHostInfo, KafkaStreamsKeyQueryMetadata, KafkaStreamsKeyQueryOptions, KafkaStreamsMetadata } from './streams-metadata.js';
import { KafkaStreamsMetadataRuntime } from './streams-metadata-runtime.js';
import {
  KafkaStreamsMetricsRegistry,
  type KafkaStreamsMetricName,
  type KafkaStreamsMetric,
  type KafkaStreamsMetricObserver,
} from './streams-metrics.js';
import {
  KafkaStreamsClientMetricsRuntime,
  registerKafkaStreamsStateStoreMetrics,
} from './streams-metrics-runtime.js';
import { KafkaStreamsTaskMetricsRuntime } from './streams-task-metrics-runtime.js';
import { abortKafkaStreamsTransaction, abortKafkaStreamsTransactions } from './streams-transaction-runtime.js';
import { KafkaStreamsStateStoreBuffer } from './streams-state-store-buffer.js';
import { persistCommittedKafkaStreamsStateStoreSnapshots } from './streams-local-state-store.js';
import {
  configureKafkaStreamsStateStores, kafkaStreamsStateStoreSettings, queryableStateStoreNames,
  kafkaStreamsUncommittedStateStoreBytesPerThread,
  selectGlobalConsumerOptions, stateStoreSourceBranches, validateRepartitionTopology,
  validateStateStoreTopics, validateTopologyRuntimeOptions, windowedStateStoreTypes,
} from './streams-runtime-validation.js';
import {
  kafkaStreamsBranchesForTopic,
  kafkaStreamsSubscriptionPattern,
  sourceTopicPatternsForTopology,
  type KafkaStreamsPatternBranch,
} from './streams-pattern.js';
import {
  createKafkaStreamsGroupMembership,
  createKafkaStreamsStateRestoreConsumer,
  createKafkaStreamsTopicPatternBranches,
  resolveKafkaStreamsGroupSettings,
  resolveKafkaStreamsProcessingGuarantee,
  resolveKafkaStreamsThreadCount,
  createKafkaStreamsControlConsumer,
  streamsIsolationLevel,
} from './streams-runtime-options.js';
import {
  KafkaStreamsClassicGroupMembership,
  kafkaStreamsClassicTaskIdsForAssignment,
} from './streams-classic-assignor.js';
import type { KafkaStreamsClassicAssignorOptions } from './streams-classic-assignor.js';
import type { KafkaStreamsQueryRequest, KafkaStreamsStateQueryResult } from './streams-query.js';
import { executeKafkaStreamsStateQuery, KafkaStreamsStateStorePositionTracker } from './streams-query-runtime.js';
import { assertKafkaStreamsChangelogTopicCompacted, ensureKafkaStreamsChangelogTopic } from './streams-changelog-runtime.js';
import {
  createKafkaStreamsSubtopologyMapping,
  type KafkaStreamsGroupMembership,
  type KafkaStreamsSubtopologyMapping,
  type KafkaStreamsTaskAssignmentMembership,
} from './streams-group-runtime.js';
import {
  kafkaStreamsLocalTaskOffsetSums,
  readKafkaStreamsGroupTaskOffsets,
  type KafkaStreamsTaskOffsetRuntimeOptions,
} from './streams-task-offsets-runtime.js';
import { readKafkaStreamsLocalStorePartitionLags, type KafkaStreamsLagInfo } from './streams-lags-runtime.js';
import type { KafkaStreamsTaskId } from './streams-task-id.js';
import {
  mergeKafkaStreamsOutputBatches,
  processKafkaStreamsRecordsInLanes,
} from './streams-processing-lanes.js';
import { KafkaStreamsProcessingControl } from './streams-processing-control.js';
import { createKafkaStreamsWorkerConsumer } from './streams-worker-consumer-runtime.js';
import {
  claimKafkaStreamsStateDirectory,
  cleanUpKafkaStreamsStateDirectory,
  initializeKafkaStreamsProcessId,
} from './streams-state-directory-runtime.js';
import { KafkaStreamsStateRuntime } from './streams-state-runtime.js';
import { KafkaStreamsAssignedStateRuntime } from './streams-assigned-state-runtime.js';
import { KafkaStreamsTopologyExecutor } from './streams-topology-executor.js';
import { KafkaStreamsThreadRuntime } from './streams-thread-runtime.js';
import { KafkaStreamsThreadScalingRuntime } from './streams-thread-scaling-runtime.js';
import { KafkaStreamsApplicationShutdownError, throwKafkaStreamsOffsetCommitError } from './streams-errors.js';
import { closeKafkaStreamsResources } from './streams-close-runtime.js';
import { kafkaStreamsLocalThreadMetadata } from './streams-thread-metadata.js';
import {
  createKafkaStreamsClientPools,
  readKafkaStreamsClientInstanceIds,
  type KafkaStreamsClientInstanceIds,
} from './streams-client-runtime.js';
import {
  KafkaStreamsRestoreListenerRuntime,
  type KafkaStreamsStandbyUpdateListener,
  type KafkaStreamsStateRestoreListener,
} from './streams-restore-listener-runtime.js';

export type KafkaStreamsProcessingGuarantee = 'at_least_once' | 'exactly_once_v2';

export type KafkaStreamsQueryIsolationLevel = 'READ_UNCOMMITTED' | 'READ_COMMITTED';

export interface KafkaStreamsStoreOptions {
  readonly isolationLevel?: KafkaStreamsQueryIsolationLevel;
}

export type KafkaStreamsState = 'created' | 'rebalancing' | 'running' | 'stopping' | 'stopped' | 'failed';

export type KafkaStreamsStateListener = (newState: KafkaStreamsState, oldState: KafkaStreamsState) => void;

export type KafkaStreamsThreadExceptionResponse =
  | 'REPLACE_THREAD'
  | 'SHUTDOWN_CLIENT'
  | 'SHUTDOWN_APPLICATION';

export type KafkaStreamsUncaughtExceptionHandler = (cause: unknown) => KafkaStreamsThreadExceptionResponse;
export type KafkaStreamsDeserializationExceptionHandler = (
  cause: unknown, record: KafkaConsumerRecord,
) => 'CONTINUE' | 'FAIL';

export interface KafkaStreamsThreadMetadata {
  readonly threadName: string;
  readonly threadState: KafkaStreamsState;
  readonly activeTasks: readonly KafkaStreamsTaskId[];
  readonly standbyTasks: readonly KafkaStreamsTaskId[];
  readonly warmupTasks: readonly KafkaStreamsTaskId[];
}

export interface KafkaStreamsOptions extends Omit<KafkaClientOptions, 'brokers' | 'transactionalId' | 'enable2Pc'> {
  readonly applicationId: string;
  readonly applicationConfig?: Readonly<Record<string, unknown>>;
  readonly brokers: readonly string[];
  readonly groupProtocol?: 'classic' | 'streams';
  readonly topologyDescriptionPushEnabled?: boolean;
  readonly onStreamsMetric?: KafkaStreamsMetricObserver;
  readonly stateDir?: string;
  readonly autoOffsetReset?: NonNullable<KafkaConsumerOptions['autoOffsetReset']>;
  readonly consumer?: Omit<KafkaConsumerOptions,
    'groupId' | 'groupProtocol' | 'isolationLevel' | 'enableAutoCommit' | 'autoCommitIntervalMs' | 'autoOffsetReset'>;
  readonly processingGuarantee?: KafkaStreamsProcessingGuarantee;
  readonly stateChangelogReplicationFactor?: number;
  readonly repartitionTopicReplicationFactor?: number;
}

export interface KafkaStreamsRunOptions {
  readonly signal?: AbortSignal;
}

export interface KafkaStreamsCloseOptions {
  readonly timeoutMs?: number;
  readonly groupMembershipOperation?: KafkaConsumerGroupMembershipOperation;
}

const defaultExactlyOnceTransactionTimeoutMs = 10_000;

export class KafkaStreams {
  private readonly topology: KafkaStreamsTopology;
  private readonly applicationConfig: Readonly<Record<string, unknown>>;
  private readonly groupProtocol: 'classic' | 'streams';
  private readonly topologyDescriptionPushEnabled: boolean;
  private readonly groupInstanceId: string | null;
  private readonly subtopologyMapping: KafkaStreamsSubtopologyMapping;
  private readonly numStandbyReplicas: number;
  private readonly clientTags: readonly { readonly key: string; readonly value: string }[];
  private readonly rackAwareAssignmentTags: readonly string[];
  private readonly classicAssignmentMembership: KafkaStreamsClassicGroupMembership | undefined;
  private readonly streamsGroupMembership: KafkaStreamsGroupMembership | undefined;
  private readonly metadataRuntime: KafkaStreamsMetadataRuntime;
  private readonly clientOptions: KafkaClientOptions;
  private readonly globalConsumerOptions: Pick<
    KafkaConsumerOptions,
    'rackId' | 'fetchMaxWaitMs' | 'fetchMinBytes' | 'fetchMaxBytes' | 'partitionFetchMaxBytes' | 'maxPollRecords'
  >;
  private readonly client: KafkaClient;
  private readonly workerClients: KafkaClient[];
  private readonly producerClients: KafkaClient[];
  private readonly globalStoreClients: ReadonlyMap<string, KafkaClient>;
  private readonly stateRestoreClient: KafkaClient | undefined;
  private readonly consumers: ReturnType<KafkaClient['consumer']>[];
  private readonly consumer: ReturnType<KafkaClient['consumer']>;
  private readonly processingControl: KafkaStreamsProcessingControl;
  private readonly threadRuntime: KafkaStreamsThreadRuntime;
  private readonly threadScalingRuntime: KafkaStreamsThreadScalingRuntime;
  private readonly stateRestoreConsumer: ReturnType<KafkaClient['consumer']> | undefined;
  private readonly stateStores: readonly KafkaStreamsStateStore[];
  private readonly queryableStateStoreNames: ReadonlySet<string>;
  private readonly windowedStoreTypes: ReadonlyMap<string, KafkaStreamsWindowType>;
  private readonly stateStoreSourceBranches: ReadonlyMap<string, readonly KafkaStreamsTopologyBranch[]>;
  private readonly globalStores: readonly KafkaStreamsGlobalStateStore[];
  private readonly globalStoreRuntime: KafkaStreamsGlobalStoreRuntime;
  private readonly repartitionManager: KafkaStreamsRepartitionManager;
  private readonly repartitionTopics: readonly KafkaStreamsRepartitionTopic[];
  private readonly repartitionTopicNames: ReadonlySet<string>;
  private readonly sourceTopicPatterns: readonly string[];
  private readonly topicPatternBranches: readonly KafkaStreamsPatternBranch[];
  private readonly internalPhysicalTopicNames: ReadonlySet<string>;
  private readonly stateChangelogReplicationFactor: number;
  private readonly repartitionTopicReplicationFactor: number;
  private readonly committedStateValues = new Map<string, Map<number, Map<string, KafkaStreamsStoredValue>>>();
  private readonly stateValues: Map<string, Map<number, Map<string, KafkaStreamsStoredValue>>>;
  private readonly stateStoreBuffer: KafkaStreamsStateStoreBuffer;
  private readonly windowJoinProcessor = new KafkaStreamsWindowJoinProcessor();
  private readonly topologyExecutor: KafkaStreamsTopologyExecutor;
  private readonly processorRuntime: KafkaStreamsProcessorRuntime;
  private readonly processorMetrics: KafkaStreamsMetricsRegistry;
  private readonly clientMetrics: KafkaStreamsClientMetricsRuntime;
  private readonly taskMetrics: KafkaStreamsTaskMetricsRuntime;
  private readonly stateStorePartitionCounts = new Map<string, number>();
  private readonly stateStoreTopicIds = new Map<string, string | null>();
  private readonly stateStoreChangelogOffsets = new Map<string, Map<number, bigint>>();
  private readonly stateStoreSnapshotOffsets = new Map<string, Map<number, bigint>>();
  private readonly stateStorePositionTracker = new KafkaStreamsStateStorePositionTracker();
  private readonly repartitionPartitionCounts = new Map<string, number>();
  private readonly sinkPartitionCounts = new KafkaStreamsSinkPartitionCounts(
    () => this.client.metadataSnapshot,
    (topic) => this.consumer.partitionsFor(topic),
  );
  private readonly transactionClients = new Map<number, {
    readonly client: KafkaClient;
    readonly id: string;
    active: boolean;
  }>();
  private readonly applicationId: string;
  private processId: string | undefined;
  private readonly configuredStreamThreadCount: number;
  private streamThreadCount: number;
  private streamConsumerOptions: KafkaStreamsOptions['consumer'];
  private streamAutoOffsetReset: KafkaStreamsOptions['autoOffsetReset'];
  private readonly applicationServer: KafkaStreamsHostInfo | null;
  private readonly stateDirectory: string;
  private readonly stateDirectoryClaimToken = Symbol();
  private readonly processingGuarantee: KafkaStreamsProcessingGuarantee;
  private readonly enableTransactionalStateStores: boolean;
  private readonly maxUncommittedStateStoreBytes: number;
  private maxUncommittedStateStoreBytesPerThread: number;
  private readonly defaultQueryIsolationLevel: KafkaStreamsQueryIsolationLevel;
  private streamsGroupHeartbeatTask: Promise<void> | undefined;
  private readonly stateRuntime: KafkaStreamsStateRuntime;
  private readonly restoreListenerRuntime: KafkaStreamsRestoreListenerRuntime;
  private readonly assignedStateRuntime: KafkaStreamsAssignedStateRuntime;
  private runController: AbortController | undefined;
  private runTask: Promise<void> | undefined;
  private cleanupTask: Promise<void> | undefined;
  private closeMembershipOperation: KafkaConsumerGroupMembershipOperation = 'DEFAULT';
  private closeMembershipOperationChosen = false;
  private readonly readinessPromise: Promise<void>;
  private resolveReadiness!: () => void;
  private rejectReadiness!: (cause: unknown) => void;
  private readinessSettled = false;
  private uncaughtExceptionHandler: KafkaStreamsUncaughtExceptionHandler | undefined;
  private deserializationExceptionHandler: KafkaStreamsDeserializationExceptionHandler | undefined;
  private shutdownApplicationRequested = false;
  private readonly requestApplicationShutdown = (): void => {
    this.shutdownApplicationRequested = true;
    this.streamsGroupMembership?.requestApplicationShutdown();
  };

  constructor(
    topology: KafkaStreamsTopology,
    options: KafkaStreamsOptions,
  ) {
    this.readinessPromise = new Promise<void>((resolve, reject) => {
      this.resolveReadiness = resolve;
      this.rejectReadiness = reject;
    });
    void this.readinessPromise.catch(() => undefined);
    validateKafkaStreamsApplicationId(options.applicationId);
    this.applicationId = options.applicationId;
    const groupSettings = resolveKafkaStreamsGroupSettings(options);
    this.groupProtocol = groupSettings.groupProtocol; this.applicationConfig = groupSettings.applicationConfig;
    this.numStandbyReplicas = groupSettings.numStandbyReplicas; this.clientTags = groupSettings.clientTags;
    this.rackAwareAssignmentTags = groupSettings.rackAwareAssignmentTags;
    this.configuredStreamThreadCount = resolveKafkaStreamsThreadCount(this.applicationConfig);
    this.streamThreadCount = this.configuredStreamThreadCount;
    this.applicationServer = parseKafkaStreamsApplicationServer(this.applicationConfig['application.server']);
    this.topologyDescriptionPushEnabled = groupSettings.topologyDescriptionPushEnabled;
    this.groupInstanceId = options.consumer?.groupInstanceId ?? null;
    this.subtopologyMapping = createKafkaStreamsSubtopologyMapping(topology);
    this.stateDirectory = resolveKafkaStreamsStateDirectory(options.stateDir);
    this.processorMetrics = new KafkaStreamsMetricsRegistry(options.applicationConfig, options.onStreamsMetric);
    this.processingGuarantee = resolveKafkaStreamsProcessingGuarantee(options.processingGuarantee);
    const stateStoreSettings = kafkaStreamsStateStoreSettings(options.applicationConfig);
    this.topology = configureKafkaStreamsStateStores(topology, stateStoreSettings.dslStoreFormat, options.applicationConfig?.['windowstore.changelog.additional.retention.ms']);
    this.classicAssignmentMembership = this.groupProtocol === 'classic'
      ? new KafkaStreamsClassicGroupMembership(this.topology, this.subtopologyMapping)
      : undefined;
    this.stateStores = this.topology.stateStores ?? [];
    this.enableTransactionalStateStores = stateStoreSettings.enabled;
    this.maxUncommittedStateStoreBytes = stateStoreSettings.maxUncommittedBytes;
    this.maxUncommittedStateStoreBytesPerThread = kafkaStreamsUncommittedStateStoreBytesPerThread(
      this.maxUncommittedStateStoreBytes,
      this.streamThreadCount,
    );
    this.defaultQueryIsolationLevel = stateStoreSettings.queryIsolationLevel;
    this.stateStoreBuffer = new KafkaStreamsStateStoreBuffer(this.stateStores);
    this.stateValues = this.stateStoreBuffer.wrap(this.committedStateValues);
    registerKafkaStreamsStateStoreMetrics(this.processorMetrics, this.applicationId, this.stateStores, this.stateStoreBuffer);
    this.queryableStateStoreNames = queryableStateStoreNames(this.topology);
    this.windowedStoreTypes = windowedStateStoreTypes(this.topology);
    this.stateStoreSourceBranches = stateStoreSourceBranches(this.topology);
    this.globalStores = this.topology.globalStores ?? [];
    const repartitionValidation = validateRepartitionTopology(this.topology, this.applicationId);
    this.repartitionTopics = repartitionValidation.topics;
    this.repartitionTopicNames = repartitionValidation.names;
    this.sourceTopicPatterns = sourceTopicPatternsForTopology(this.topology);
    this.topicPatternBranches = createKafkaStreamsTopicPatternBranches(this.topology);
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
      this.topology,
      this.applicationId,
      this.stateStores,
      this.globalStores,
      this.repartitionTopics,
      this.repartitionTopicNames,
    );
    const {
      applicationId: _applicationId,
      applicationConfig: _applicationConfig,
      groupProtocol: _groupProtocol,
      topologyDescriptionPushEnabled: _topologyDescriptionPushEnabled,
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
    this.streamConsumerOptions = consumerOptions; this.streamAutoOffsetReset = autoOffsetReset;
    validateTopologyRuntimeOptions(this.topology, options, consumerOptions);
    // These controls stay owned by the Streams runtime even for untyped callers.
    const safeClientOptions = { ...clientOptions } as Record<string, unknown>;
    delete safeClientOptions.transactionalId;
    delete safeClientOptions.enable2Pc;
    this.clientOptions = {
      ...(safeClientOptions as Partial<KafkaClientOptions>),
      brokers,
      clientId: (safeClientOptions.clientId as string | undefined) ?? this.applicationId + '-streams',
    };
    this.clientMetrics = new KafkaStreamsClientMetricsRuntime(
      this.processorMetrics,
      this.applicationId,
      this.clientOptions.clientId ?? `${this.applicationId}-streams`,
      () => this.processId,
      () => this.stateRuntime.state,
      () => this.threadRuntime.liveWorkerCount,
      (this.applicationConfig['metrics.recording.level'] ?? 'INFO') as 'INFO' | 'DEBUG' | 'TRACE',
    );
    this.taskMetrics = new KafkaStreamsTaskMetricsRuntime({
      registry: this.processorMetrics,
      clientId: this.clientOptions.clientId ?? `${this.applicationId}-streams`,
      topology: this.topology,
      mapping: this.subtopologyMapping,
      topicPatternBranches: this.topicPatternBranches,
      internalPhysicalTopicNames: this.internalPhysicalTopicNames,
      getConsumers: () => this.consumers, getMembership: () => this.taskAssignmentMembership(),
      getClassicMembership: () => this.classicAssignmentMembership,
      physicalTopicName: (topicName) => this.physicalTopicName(topicName),
    });
    this.stateRuntime = new KafkaStreamsStateRuntime(this.clientOptions.onLog, () => this.clientMetrics.recordState());
    this.restoreListenerRuntime = new KafkaStreamsRestoreListenerRuntime();
    this.globalConsumerOptions = selectGlobalConsumerOptions(consumerOptions);
    const clientPools = createKafkaStreamsClientPools({
      clientOptions: this.clientOptions,
      streamThreadCount: this.configuredStreamThreadCount,
      processingGuarantee: this.processingGuarantee,
      globalStoreTopics: this.globalStores.map(({ sourceTopic }) => sourceTopic),
      hasStateStores: this.stateStores.length > 0,
    });
    this.client = clientPools.client; this.workerClients = [...clientPools.workerClients];
    this.producerClients = [...clientPools.producerClients]; this.globalStoreClients = clientPools.globalStoreClients;
    this.stateRestoreClient = clientPools.stateRestoreClient;
    this.globalStoreRuntime = new KafkaStreamsGlobalStoreRuntime(
      this.globalStoreClients,
      this.globalStores,
      this.globalConsumerOptions,
      streamsIsolationLevel(this.processingGuarantee),
      this.restoreListenerRuntime,
    );
    this.processorRuntime = this.createProcessorRuntime(options, brokers, stateStoreSettings.dslStoreFormat);
    this.topologyExecutor = this.createTopologyExecutor();
    this.consumer = createKafkaStreamsControlConsumer(
      this.client,
      this.applicationId,
      this.streamConsumerOptions,
      this.streamAutoOffsetReset,
      this.processingGuarantee,
    );
    this.consumers = this.workerClients.map((workerClient, threadIndex) => this.createConsumer(workerClient, threadIndex));
    this.processingControl = new KafkaStreamsProcessingControl(this.consumers);
    this.streamsGroupMembership = this.createGroupMembership(consumerOptions);
    this.metadataRuntime = new KafkaStreamsMetadataRuntime({
      isReady: () => this.readinessSettled && this.stateValue === 'running',
      endpointPartitions: () => this.streamsGroupMembership?.partitionsByUserEndpoint ??
        this.classicAssignmentMembership?.partitionsByUserEndpoint ?? [],
      stateStores: this.stateStores,
      globalStores: this.globalStores,
      stateStorePartitionCounts: this.stateStorePartitionCounts,
      applicationServer: this.applicationServer,
      physicalTopicName: (topicName) => this.physicalTopicName(topicName),
    });
    this.repartitionManager = this.createRepartitionManager();
    this.stateRestoreConsumer = createKafkaStreamsStateRestoreConsumer(
      this.stateRestoreClient ?? this.client,
      this.stateStores.length,
    );
    this.assignedStateRuntime = this.createAssignedStateRuntime();
    this.threadRuntime = this.createThreadRuntime();
    this.threadScalingRuntime = new KafkaStreamsThreadScalingRuntime(this.configuredStreamThreadCount, {
      applicationId: this.applicationId,
      clientOptions: this.clientOptions,
      groupProtocol: this.groupProtocol,
      processingGuarantee: this.processingGuarantee,
      sourceTopics: this.topology.sourceTopics,
      sourceTopicPatterns: this.sourceTopicPatterns,
      physicalTopicName: (topicName) => this.physicalTopicName(topicName),
      workerClients: this.workerClients,
      producerClients: this.producerClients,
      consumers: this.consumers,
      transactionClients: this.transactionClients,
      processingControl: this.processingControl,
      threadRuntime: this.threadRuntime,
      groupMembership: this.streamsGroupMembership,
      canScale: () => (this.stateValue === 'running' || this.stateValue === 'rebalancing') &&
        this.threadRuntime.isRunning,
      getUncaughtExceptionHandler: () => this.uncaughtExceptionHandler,
      createConsumer: (workerClient, threadIndex) => this.createConsumer(workerClient, threadIndex),
      consumerAssignments: () => this.consumerAssignments(),
      createTransactionClient: (threadIndex) => this.createTransactionClient(threadIndex),
      abortTransaction: (threadIndex) => abortKafkaStreamsTransaction(this.transactionClients, threadIndex),
      requestApplicationShutdown: this.requestApplicationShutdown,
      onThreadCountChanged: (threadCount) => {
        this.streamThreadCount = threadCount;
        this.maxUncommittedStateStoreBytesPerThread =
          kafkaStreamsUncommittedStateStoreBytesPerThread(this.maxUncommittedStateStoreBytes, threadCount);
      },
    });
    this.clientMetrics.recordAll();
  }

  private createRepartitionManager(): KafkaStreamsRepartitionManager {
    return new KafkaStreamsRepartitionManager(
      this.client,
      this.consumer,
      this.applicationId,
      this.repartitionTopicReplicationFactor,
      this.repartitionTopics,
      this.internalPhysicalTopicNames,
      this.topology.coPartitionGroups ?? [],
      this.clientOptions.requestTimeoutMs,
    );
  }

  private createThreadRuntime(): KafkaStreamsThreadRuntime {
    return new KafkaStreamsThreadRuntime({
      consumers: this.consumers,
      getMembership: () => this.streamsGroupMembership,
      consumerAssignments: () => this.consumerAssignments(),
      applyGroupAssignment: (signal) => this.applyStreamsGroupAssignment(signal),
      processorRuntime: this.processorRuntime,
      assignedStateRuntime: this.assignedStateRuntime,
      processingControl: this.processingControl,
      topicPatternBranches: this.topicPatternBranches,
      internalPhysicalTopicNames: this.internalPhysicalTopicNames,
      processBatch: (records, consumer, threadIndex, assignment) =>
        this.processBatch(records, consumer, threadIndex, assignment),
      handleThreadException: (cause, threadIndex) => this.threadScalingRuntime.handleThreadException(cause, threadIndex),
      replaceThread: (threadIndex) => this.threadScalingRuntime.replaceThread(threadIndex),
      onWorkerCountChanged: () => this.clientMetrics.recordLiveThreads(),
      recordThreadLatency: (threadIndex, operation, durationMs) =>
        this.clientMetrics.recordThreadLatency(threadIndex, operation, durationMs),
      recordThreadRecords: (threadIndex, operation, recordCount) =>
        this.clientMetrics.recordThreadRecords(threadIndex, operation, recordCount),
      onThreadFailure: () => this.clientMetrics.recordFailedThread(),
      onThreadStateChanged: (threadIndex, state) => {
        this.clientMetrics.setThreadState(threadIndex, state);
        this.taskMetrics.setThreadState(threadIndex, state);
      },
      onAssignmentUpdated: () => {
        this.taskMetrics.syncAssignments();
        this.clientMetrics.setThreadStates('PARTITIONS_REVOKED');
        this.stateRuntime.transition('rebalancing');
        this.stateStorePositionTracker.clearQueryablePartitions();
        this.assignedStateRuntime.invalidateAssignment();
      },
      onAssignmentRestoring: () => this.taskMetrics.syncAssignments(), onAssignmentRestored: () => {
        this.taskMetrics.syncAssignments();
        this.clientMetrics.setThreadStates('PARTITIONS_ASSIGNED');
      },
      markReady: () => {
        this.clientMetrics.setThreadStates('RUNNING');
        this.markRuntimeReady();
      },
    });
  }

  private createProcessorRuntime(
    options: KafkaStreamsOptions,
    brokers: readonly string[],
    storeFormat: string,
  ): KafkaStreamsProcessorRuntime {
    const bindings = createKafkaStreamsProcessorBindings(
      this.topology,
      (topic) => this.physicalTopicName(topic),
      this.groupProtocol === 'streams' ? this.subtopologyMapping.branchIds : undefined,
    );
    return new KafkaStreamsProcessorRuntime(
      this.applicationId,
      this.stateValues,
      bindings,
      options.applicationConfig,
      Object.freeze({
        'application.id': this.applicationId,
        'bootstrap.servers': Object.freeze([...brokers]),
        'num.stream.threads': this.configuredStreamThreadCount,
        'processing.guarantee': this.processingGuarantee,
        'enable.transactional.statestores': this.enableTransactionalStateStores,
        'statestore.uncommitted.max.bytes': this.maxUncommittedStateStoreBytes,
        'default.interactive.query.isolation.level': this.defaultQueryIsolationLevel,
        'dsl.store.format': storeFormat,
        'state.dir': this.stateDirectory,
        'metrics.recording.level': options.applicationConfig?.['metrics.recording.level'] ?? 'INFO',
        'metrics.sample.window.ms': options.applicationConfig?.['metrics.sample.window.ms'] ?? 30_000,
        'metrics.num.samples': options.applicationConfig?.['metrics.num.samples'] ?? 2,
      }),
      this.stateDirectory,
      this.processorMetrics,
      this.globalStoreRuntime, () => this.stateValue === 'running', this.taskMetrics,
    );
  }

  private createTopologyExecutor(): KafkaStreamsTopologyExecutor {
    return new KafkaStreamsTopologyExecutor({
      applicationId: this.applicationId,
      topology: this.topology,
      stateValues: this.stateValues,
      processorRuntime: this.processorRuntime,
      stateStorePositionTracker: this.stateStorePositionTracker,
      globalStoreRuntime: this.globalStoreRuntime,
      windowJoinProcessor: this.windowJoinProcessor,
      repartitionTopics: this.repartitionTopics,
      repartitionPartitionCounts: this.repartitionPartitionCounts,
      physicalTopicName: (topicName) => this.physicalTopicName(topicName),
      sinkPartitionCount: (topicName) => this.sinkPartitionCounts.forTopic(topicName),
      isInternalTopic: (topicName) => this.isInternalTopic(topicName),
    });
  }

  private createConsumer(
    workerClient: KafkaClient,
    threadIndex: number,
  ): ReturnType<KafkaClient['consumer']> {
    const classicAssignorOptions: Omit<KafkaStreamsClassicAssignorOptions, 'uniqueField'> = {
        shutdownRequested: () => this.shutdownApplicationRequested,
        processId: () => this.processId,
        onRebalanceStart: () => this.classicAssignmentMembership?.clearThreadAssignment(threadIndex),
        previousActiveTasks: () => this.classicAssignmentMembership?.previousActiveTasksForThread(threadIndex) ?? [],
        previousStandbyTasks: () => this.classicAssignmentMembership?.previousStandbyTasksForThread(threadIndex) ?? [],
        previousStandbyTaskOffsetSums: () => kafkaStreamsLocalTaskOffsetSums(
          this.taskOffsetRuntimeOptions(),
          this.classicAssignmentMembership?.previousStandbyTasksForThread(threadIndex) ?? [],
        ),
        numStandbyReplicas: this.numStandbyReplicas,
        clientTags: this.clientTags,
        rackAwareAssignmentTags: this.rackAwareAssignmentTags,
        applicationServer: this.applicationServer,
        topology: this.topology,
        mapping: this.subtopologyMapping,
        topicPatternBranches: this.topicPatternBranches,
        internalPhysicalTopicNames: this.internalPhysicalTopicNames,
        physicalTopicName: (topicName) => this.physicalTopicName(topicName),
    };
    return createKafkaStreamsWorkerConsumer({
      workerClient,
      threadIndex,
      applicationId: this.applicationId,
      groupProtocol: this.groupProtocol,
      consumerOptions: this.streamConsumerOptions,
      autoOffsetReset: this.streamAutoOffsetReset,
      processingGuarantee: this.processingGuarantee,
      classicAssignorOptions,
      stateRuntime: this.stateRuntime,
      clearQueryablePartitions: () => this.stateStorePositionTracker.clearQueryablePartitions(),
      getProcessingControl: () => this.processingControl,
      classicAssignmentMembership: this.classicAssignmentMembership,
    });
  }

  private createGroupMembership(
    consumerOptions: KafkaStreamsOptions['consumer'],
  ): KafkaStreamsGroupMembership | undefined {
    return createKafkaStreamsGroupMembership(this.groupProtocol, {
        client: this.client,
        consumer: this.consumer,
        getConsumer: () => this.consumer,
        getProcessId: () => this.processId,
        getAssignment: () => this.consumerAssignments(),
        assignPartitions: async (partitions) => {
          await Promise.all(this.consumers.map((consumer, threadIndex) =>
            consumer.assign(partitions.filter(({ partition }) =>
              partition % this.streamThreadCount === threadIndex))));
        },
        setConsumerGroupMetadata: (memberId, memberEpoch) => {
          for (const consumer of this.consumers) {
            consumer.setStreamsGroupMetadata(memberId, memberEpoch);
          }
        },
        clearConsumerGroupMetadata: () => {
          for (const consumer of this.consumers) {
            consumer.clearStreamsGroupMetadata();
          }
        },
        applicationId: this.applicationId,
        topology: this.topology,
        mapping: this.subtopologyMapping,
        topicPatternBranches: this.topicPatternBranches,
        internalPhysicalTopicNames: this.internalPhysicalTopicNames,
        stateChangelogReplicationFactor: this.stateChangelogReplicationFactor,
        rebalanceTimeoutMs: consumerOptions?.rebalanceTimeoutMs ?? consumerOptions?.maxPollIntervalMs ?? 300_000,
        groupInstanceId: this.groupInstanceId,
        rackId: this.globalConsumerOptions.rackId ?? null,
        applicationServer: this.applicationServer,
        applicationConfig: this.applicationConfig,
        topologyDescriptionPushEnabled: this.topologyDescriptionPushEnabled,
        readTaskOffsets: (signal) => readKafkaStreamsGroupTaskOffsets(this.taskOffsetRuntimeOptions(), signal),
        physicalTopicName: (topicName) => this.physicalTopicName(topicName),
        onLog: this.clientOptions.onLog,
        onApplicationShutdown: () => this.runController?.abort(new KafkaStreamsApplicationShutdownError()),
      });
  }

  get state(): KafkaStreamsState { return this.stateRuntime.state; }
  get guarantee(): KafkaStreamsProcessingGuarantee { return this.processingGuarantee; }
  metrics(): ReadonlyMap<KafkaStreamsMetricName, KafkaStreamsMetric> { return this.processorMetrics.metrics(); }

  setUncaughtExceptionHandler(handler: KafkaStreamsUncaughtExceptionHandler): void {
    if (this.stateValue !== 'created') {
      throw new KafkaProtocolError('Kafka Streams uncaught exception handler must be set before run');
    }
    if (typeof handler !== 'function') {
      throw new KafkaProtocolError('Kafka Streams uncaught exception handler must be a function');
    }
    this.uncaughtExceptionHandler = handler;
  }

  setDeserializationExceptionHandler(handler: KafkaStreamsDeserializationExceptionHandler): void {
    if (this.stateValue !== 'created') {
      throw new KafkaProtocolError('Kafka Streams deserialization exception handler must be set before run');
    }
    if (typeof handler !== 'function') {
      throw new KafkaProtocolError('Kafka Streams deserialization exception handler must be a function');
    }
    this.deserializationExceptionHandler = handler;
  }

  async clientInstanceIds(
    timeoutMs = this.clientOptions.requestTimeoutMs ?? defaultRequestTimeoutMs,
  ): Promise<KafkaStreamsClientInstanceIds> {
    return readKafkaStreamsClientInstanceIds({
      state: this.stateValue,
      clientId: this.clientOptions.clientId ?? `${this.applicationId}-streams`,
      timeoutMs,
      processingGuarantee: this.processingGuarantee,
      client: this.client,
      workerClients: this.workerClients,
      producerClients: this.producerClients,
      globalStoreClients: this.globalStoreClients,
      stateRestoreClient: this.stateRestoreClient,
      transactionClients: this.transactionClients,
    });
  }

  setStateListener(listener: KafkaStreamsStateListener): void { this.stateRuntime.setListener(listener); }

  setGlobalStateRestoreListener(listener: KafkaStreamsStateRestoreListener): void {
    if (this.stateValue !== 'created') {
      throw new KafkaProtocolError('Kafka Streams state restore listener must be set before run');
    }
    this.restoreListenerRuntime.setStateRestoreListener(listener);
  }

  setStandbyUpdateListener(listener: KafkaStreamsStandbyUpdateListener): void {
    if (this.stateValue !== 'created') {
      throw new KafkaProtocolError('Kafka Streams standby update listener must be set before run');
    }
    this.restoreListenerRuntime.setStandbyUpdateListener(listener);
  }

  private createAssignedStateRuntime(): KafkaStreamsAssignedStateRuntime {
    return new KafkaStreamsAssignedStateRuntime({
      applicationId: this.applicationId,
      stateStores: this.stateStores,
      sourceTopicPatterns: this.sourceTopicPatterns,
      stateStoreSourceBranches: this.stateStoreSourceBranches,
      topicPatternBranches: this.topicPatternBranches,
      consumer: this.consumer,
      getConsumer: () => this.consumer,
      getAssignment: () => this.consumerAssignments(),
      stateRestoreConsumer: this.stateRestoreConsumer,
      stateDirectory: this.stateDirectory,
      topicIds: this.stateStoreTopicIds,
      stateValues: this.stateValues,
      stateStoreChangelogOffsets: this.stateStoreChangelogOffsets,
      stateStoreSnapshotOffsets: this.stateStoreSnapshotOffsets,
      positionTracker: this.stateStorePositionTracker,
      windowJoinProcessor: this.windowJoinProcessor, restoreListeners: this.restoreListenerRuntime,
      onLog: this.clientOptions.onLog,
      isPaused: () => this.processingControl.isPaused,
      getMembership: () => this.taskAssignmentMembership(),
      taskOffsetRuntimeOptions: () => this.taskOffsetRuntimeOptions(),
      onTaskRestoreBatch: (taskId, recordCount) => this.taskMetrics.recordTaskRestoration(taskId, recordCount), onTaskUpdateBatch: (taskId, recordCount) => this.taskMetrics.recordTaskUpdate(taskId, recordCount),
      onTaskRestoreOffsetProgress: (taskId, offsetSlotsDelta) => this.taskMetrics.recordTaskRestoreOffsetProgress(taskId, offsetSlotsDelta),
      physicalTopicName: (topicName) => this.physicalTopicName(topicName),
      isStateStorePartitionAssigned: (storeName, partition) =>
        this.isStateStorePartitionAssigned(storeName, partition),
      inputPartitionsForStateStore: (storeName, topicName) =>
        this.inputPartitionsForStateStore(storeName, topicName),
      prepareStateStores: (signal) => this.prepareStateStores(signal),
    });
  }

  private get stateValue(): KafkaStreamsState { return this.stateRuntime.state; }

  waitUntilReady(): Promise<void> {
    if (this.stateValue === 'created') {
      throw new KafkaProtocolError('Kafka Streams must be running before waiting for readiness');
    }
    return this.readinessPromise;
  }

  store<Key, Value>(
    storeName: string,
    options: KafkaStreamsStoreOptions = {},
  ): KafkaStreamsReadOnlyKeyValueStore<Key, Value> {
    if (options === null || typeof options !== 'object' || Array.isArray(options)) {
      throw new KafkaProtocolError('Kafka Streams store options must be a property record');
    }
    const isolationLevel = options.isolationLevel ?? this.defaultQueryIsolationLevel;
    if (isolationLevel !== 'READ_COMMITTED' && isolationLevel !== 'READ_UNCOMMITTED') {
      throw new KafkaProtocolError('Kafka Streams store isolationLevel must be READ_UNCOMMITTED or READ_COMMITTED');
    }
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
    const assertAvailable = (): void => {
      if (!this.readinessSettled || this.stateValue !== 'running') {
        throw new KafkaProtocolError(`Kafka Streams state store ${storeName} is not available`);
      }
    };
    const createReadOnlyStore = (storeIsolationLevel: KafkaStreamsQueryIsolationLevel): KafkaStreamsReadOnlyKeyValueStore<Key, Value> =>
      createKafkaStreamsLocalReadOnlyStore(
        stateStore,
        () => storeIsolationLevel === 'READ_COMMITTED'
          ? this.committedStateValues.get(storeName)
          : this.stateValues.get(storeName),
        assertAvailable,
        createReadOnlyStore,
      );
    return createReadOnlyStore(isolationLevel);
  }

  storeWithHeaders<Key, Value>(
    storeName: string,
    options: KafkaStreamsStoreOptions = {},
  ): KafkaStreamsReadOnlyKeyValueStoreWithHeaders<Key, Value> {
    const stateStore = this.stateStores.find((store) => store.name === storeName);
    if (stateStore === undefined) {
      throw new KafkaProtocolError(`Kafka Streams headers-aware state store ${storeName} does not exist`);
    }
    if (stateStore.headersAware !== true) {
      throw new KafkaProtocolError(`Kafka Streams state store ${storeName} is not headers-aware`);
    }
    return this.store<Key, Value>(storeName, options) as KafkaStreamsReadOnlyKeyValueStoreWithHeaders<Key, Value>;
  }

  query<Result>(request: KafkaStreamsQueryRequest<Result>): KafkaStreamsStateQueryResult<Result> {
    return executeKafkaStreamsStateQuery(request, {
      isReady: this.readinessSettled && this.stateValue === 'running',
      stateStores: this.stateStores,
      queryableStateStoreNames: this.queryableStateStoreNames,
      stateStorePartitionCounts: this.stateStorePartitionCounts,
      windowedStateStoreTypes: this.windowedStoreTypes,
      globalStoreNames: this.globalStores.map(({ name }) => name),
      getGlobalStore: (storeName) => this.globalStoreRuntime.store(
        storeName,
        () => this.stateValue === 'running',
      ),
      getGlobalStorePosition: (storeName) => this.globalStoreRuntime.position(storeName),
      queryablePartitionsForStore: (storeName) => this.stateStorePositionTracker.queryablePartitions(storeName),
      defaultIsolationLevel: this.defaultQueryIsolationLevel,
      committedStateValues: this.committedStateValues,
      stateValues: this.stateValues,
      committedStateStorePositions: this.stateStorePositionTracker.committedStateStorePositions,
      stateStorePositions: this.stateStorePositionTracker.stateStorePositions,
    });
  }

  allLocalStorePartitionLags(): Promise<ReadonlyMap<string, ReadonlyMap<number, KafkaStreamsLagInfo>>> {
    if (!this.readinessSettled || this.stateValue !== 'running') {
      return Promise.resolve(new Map());
    }
    return readKafkaStreamsLocalStorePartitionLags({
      applicationId: this.applicationId,
      stateStores: this.stateStores,
      stateStoreChangelogOffsets: this.stateStoreChangelogOffsets,
      client: this.client,
      queryablePartitionsForStore: (storeName) => this.stateStorePositionTracker.queryablePartitions(storeName),
    });
  }

  metadataForAllStreamsClients(): readonly KafkaStreamsMetadata[] { return this.metadataRuntime.metadataForAllStreamsClients(); }
  metadataForLocalThreads(): readonly KafkaStreamsThreadMetadata[] {
    return kafkaStreamsLocalThreadMetadata({
      state: this.stateValue,
      clientId: this.clientOptions.clientId ?? `${this.applicationId}-streams`,
      threadCount: this.streamThreadCount,
      consumers: this.consumers,
      membership: this.streamsGroupMembership,
      classicMembership: this.classicAssignmentMembership,
      activeClassicTaskIds: (assignment) => kafkaStreamsClassicTaskIdsForAssignment({
        assignment,
        topology: this.topology,
        mapping: this.subtopologyMapping,
        topicPatternBranches: this.topicPatternBranches,
        internalPhysicalTopicNames: this.internalPhysicalTopicNames,
        physicalTopicName: (topicName) => this.physicalTopicName(topicName),
      }),
    });
  }
  streamsMetadataForStore(storeName: string): readonly KafkaStreamsMetadata[] { return this.metadataRuntime.streamsMetadataForStore(storeName); }
  queryMetadataForKey<Key, Value = unknown>(storeName: string, key: Key, options?: KafkaStreamsKeyQueryOptions<Key, Value> | KafkaStreamsPartitioner<Key, Value>): KafkaStreamsKeyQueryMetadata { return this.metadataRuntime.queryMetadataForKey(storeName, key, options); }
  cleanUp(): Promise<void> { return cleanUpKafkaStreamsStateDirectory(this.stateDirectory, this.applicationId, this.stateValue, this.cleanupTask); }
  private physicalTopicName(topicName: string): string {
    return this.repartitionTopicNames.has(topicName) ? `${this.applicationId}-${topicName}` : topicName;
  }

  private taskOffsetRuntimeOptions(): KafkaStreamsTaskOffsetRuntimeOptions {
    return {
      applicationId: this.applicationId,
      topology: this.topology,
      mapping: this.subtopologyMapping,
      membership: this.taskAssignmentMembership(),
      stateStores: this.stateStores,
      stateStoreSourceBranches: this.stateStoreSourceBranches,
      stateStoreChangelogOffsets: this.stateStoreChangelogOffsets,
      client: this.client,
      physicalTopicName: (topicName) => this.physicalTopicName(topicName),
    };
  }

  private taskAssignmentMembership(): KafkaStreamsTaskAssignmentMembership | undefined { return this.streamsGroupMembership ?? this.classicAssignmentMembership; }

  private consumerAssignments(): readonly KafkaConsumerPartition[] {
    const assignments = new Map<string, KafkaConsumerPartition>();
    for (const consumer of this.consumers) {
      for (const partition of consumer.assignment) {
        assignments.set(offsetKey(partition.topic, partition.partition), partition);
      }
    }
    return [...assignments.values()].sort((left, right) =>
      left.topic.localeCompare(right.topic) || left.partition - right.partition);
  }

  private isInternalTopic(topicName: string): boolean {
    return this.repartitionTopics.some(({ name }) => this.physicalTopicName(name) === topicName) ||
      this.stateStores.some((store) =>
        store.loggingEnabled !== false && stateStoreTopicName(this.applicationId, store) === topicName);
  }

  pause(): void { this.processingControl.pause(); }
  resume(): void { this.processingControl.resume(); }
  isPaused(): boolean { return this.processingControl.isPaused; }

  addStreamThread(): Promise<string | undefined> {
    return this.threadScalingRuntime.addStreamThread();
  }

  removeStreamThread(): Promise<string | undefined>;
  removeStreamThread(timeoutMs: number): Promise<string | undefined>;
  removeStreamThread(timeoutMs?: number): Promise<string | undefined> {
    return timeoutMs === undefined
      ? this.threadScalingRuntime.removeStreamThread()
      : this.threadScalingRuntime.removeStreamThread(timeoutMs);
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

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void>;
  close(timeoutMs: number): Promise<boolean>;
  close(options: KafkaStreamsCloseOptions): Promise<boolean>;
  async close(timeoutOrOptions?: number | KafkaStreamsCloseOptions): Promise<void | boolean> {
    const optionsProvided = typeof timeoutOrOptions === 'object' && timeoutOrOptions !== null;
    let timeoutMs: number | undefined;
    let groupMembershipOperation: KafkaConsumerGroupMembershipOperation = 'DEFAULT';
    if (typeof timeoutOrOptions === 'number') {
      timeoutMs = timeoutOrOptions;
    } else if (timeoutOrOptions !== undefined) {
      if (timeoutOrOptions === null || typeof timeoutOrOptions !== 'object' || Array.isArray(timeoutOrOptions)) {
        throw new KafkaProtocolError('Kafka Streams close options must be an object');
      }
      timeoutMs = timeoutOrOptions.timeoutMs;
      groupMembershipOperation = timeoutOrOptions.groupMembershipOperation ?? 'DEFAULT';
      if (groupMembershipOperation !== 'DEFAULT' && groupMembershipOperation !== 'LEAVE_GROUP' &&
        groupMembershipOperation !== 'REMAIN_IN_GROUP') {
        throw new KafkaProtocolError(
          'Kafka Streams groupMembershipOperation must be DEFAULT, LEAVE_GROUP, or REMAIN_IN_GROUP',
        );
      }
    }
    if (timeoutMs !== undefined &&
      (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff)) {
      throw new KafkaProtocolError('Kafka Streams close timeout must be a non-negative INT32');
    }
    const closeTask = this.requestClose(groupMembershipOperation);
    if (timeoutMs === undefined) {
      await closeTask;
      return optionsProvided ? true : undefined;
    }
    return this.waitForClose(closeTask, timeoutMs);
  }

  private requestClose(groupMembershipOperation: KafkaConsumerGroupMembershipOperation): Promise<void> {
    if (!this.closeMembershipOperationChosen && this.cleanupTask === undefined) {
      this.closeMembershipOperation = groupMembershipOperation;
      this.closeMembershipOperationChosen = true;
    }
    if (this.stateValue === 'created') {
      this.stateRuntime.transition('stopped');
      return this.closeResources();
    }
    if (this.stateValue === 'running' || this.stateValue === 'rebalancing') {
      this.stateRuntime.transition('stopping');
      this.runController?.abort();
    }
    if (this.runTask !== undefined) {
      return this.runTask;
    }
    return this.closeResources();
  }

  private waitForClose(closeTask: Promise<void>, timeoutMs: number): Promise<boolean> {
    return new Promise((resolve, reject) => {
      let timedOut = false;
      const timer = setTimeout(() => {
        timedOut = true;
        resolve(false);
      }, timeoutMs);
      void closeTask.then(() => {
        if (!timedOut) {
          clearTimeout(timer);
          resolve(true);
        }
      }, (cause: unknown) => {
        if (timedOut) {
          emitKafkaLog(this.clientOptions.onLog, {
            level: 'error',
            component: 'client',
            loggerName: 'KafkaStreams',
            message: 'Kafka Streams shutdown failed after close timed out',
            cause,
          });
          return;
        }
        clearTimeout(timer);
        reject(cause);
      });
    });
  }

  private async runLoop(
    controller: AbortController,
    removeExternalAbortListener: () => void,
  ): Promise<void> {
    let failed = false;
    let failure: unknown;
    try {
      this.stateRuntime.transition('rebalancing');
      claimKafkaStreamsStateDirectory(this.stateDirectory, this.applicationId, this.stateDirectoryClaimToken);
      this.processId = await initializeKafkaStreamsProcessId(this.stateDirectory, this.applicationId);
      if (this.processingGuarantee === 'exactly_once_v2') {
        await Promise.all(this.workerClients.map((_, threadIndex) => this.createTransactionClient(threadIndex)));
      }
      await this.initializeRun(controller);
      await this.threadRuntime.run(controller);
      if (controller.signal.reason instanceof KafkaStreamsApplicationShutdownError) {
        throw controller.signal.reason;
      }
    } catch (cause) {
      if (controller.signal.aborted && cause === controller.signal.reason) {
        if (cause instanceof KafkaStreamsApplicationShutdownError) {
          failed = true;
          failure = cause;
        } else if (this.globalStoreRuntime.error !== undefined) {
          failed = true;
          failure = this.globalStoreRuntime.error;
        }
      } else {
        failed = true;
        failure = cause;
      }
    } finally {
      removeExternalAbortListener();
      await this.threadScalingRuntime.waitForPendingScaleChanges();
      if (!this.readinessSettled) {
        this.readinessSettled = true;
        this.rejectReadiness(failed ? failure : new KafkaProtocolError(
          'Kafka Streams stopped before global state stores were ready',
        ));
      }
      if (!controller.signal.aborted) {
        controller.abort(failure);
      }
      if (this.streamsGroupHeartbeatTask !== undefined) {
        try {
          await this.streamsGroupHeartbeatTask;
        } catch (cause) {
          if (!failed) {
            failed = true;
            failure = cause;
          }
        }
        this.streamsGroupHeartbeatTask = undefined;
      }
      try {
        await abortKafkaStreamsTransactions(this.transactionClients);
      } catch (cause) {
        if (!failed) {
          failed = true;
          failure = cause;
        }
      }
      try {
        this.restoreListenerRuntime.suspendAllStandbyUpdates();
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
      this.stateRuntime.transition(failed ? 'failed' : 'stopped');
    }
    if (failed) {
      throw failure;
    }
  }

  private async initializeRun(controller: AbortController): Promise<void> {
    const signal = controller.signal;
    await this.prepareStateStores(signal);
    await this.globalStoreRuntime.prepare(signal);
    this.globalStoreRuntime.start(controller);
    const membership = this.streamsGroupMembership;
    if (membership !== undefined) {
      await membership.prepare(signal);
      await membership.join(signal);
      await this.applyStreamsGroupAssignment(signal);
      this.streamsGroupHeartbeatTask = membership.startHeartbeatLoop(signal);
      return;
    }
    const sourceTopics = this.topology.sourceTopics.map((topic) => this.physicalTopicName(topic));
    if (this.sourceTopicPatterns.length === 0) {
      await Promise.all(this.consumers.map((consumer) => consumer.subscribe(sourceTopics)));
    } else {
      const pattern = kafkaStreamsSubscriptionPattern(sourceTopics, this.sourceTopicPatterns);
      for (const consumer of this.consumers) {
        consumer.subscribePattern(pattern);
      }
    }
  }

  private markRuntimeReady(): void {
    if (!this.readinessSettled) {
      this.globalStoreRuntime.markReady();
      this.readinessSettled = true;
      this.resolveReadiness();
    }
    if (this.stateValue === 'rebalancing') {
      this.stateRuntime.transition('running');
    }
  }

  private async applyStreamsGroupAssignment(signal: AbortSignal): Promise<boolean> {
    const membership = this.streamsGroupMembership;
    if (membership === undefined) {
      return false;
    }
    const assignmentChanged = await membership.applyAssignment(signal);
    if (assignmentChanged) {
      this.stateRuntime.transition('rebalancing');
      this.stateStorePositionTracker.clearQueryablePartitions();
      this.assignedStateRuntime.invalidateAssignment();
    }
    return assignmentChanged;
  }

  private isStreamsGroupBranchTaskActive(branch: KafkaStreamsTopologyBranch, partition: number): boolean {
    return this.streamsGroupMembership?.isBranchTaskActive(branch, partition) ?? true;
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
      await ensureKafkaStreamsChangelogTopic({
        client: this.client,
        consumer: this.consumer,
        changelogTopic,
        partitionCount: sourcePartitions.length,
        replicationFactor: this.stateChangelogReplicationFactor,
        requestTimeoutMs: this.clientOptions.requestTimeoutMs ?? defaultRequestTimeoutMs,
        signal,
        ...(stateStore.logConfig === undefined ? {} : { logConfig: stateStore.logConfig }),
      });
      await assertKafkaStreamsChangelogTopicCompacted(this.client, changelogTopic);
      this.stateStorePartitionCounts.set(stateStore.name, sourcePartitions.length);
    }
    const loggedStateStores = this.stateStores.filter(({ loggingEnabled }) => loggingEnabled !== false);
    if (loggedStateStores.length > 0) {
      const changelogTopics = loggedStateStores.map((stateStore) => stateStoreTopicName(this.applicationId, stateStore));
      const metadata = await this.client.fetchMetadata(changelogTopics);
      for (const [index, stateStore] of loggedStateStores.entries()) {
        const topic = metadata.topics.find(({ name }) => name === changelogTopics[index]);
        if (topic === undefined || topic.errorCode !== 0) {
          throw new KafkaProtocolError(
            `Kafka Streams could not read metadata for changelog topic ${changelogTopics[index]}`,
          );
        }
        this.stateStoreTopicIds.set(stateStore.name, topic.topicId ?? null);
      }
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

  private inputPartitionsForStateStore(
    storeName: string,
    fallbackTopic: string,
  ): readonly KafkaConsumerPartition[] {
    const branches = this.stateStoreSourceBranches.get(storeName);
    if (branches === undefined) {
      return this.consumerAssignments().filter((partition) => partition.topic === fallbackTopic);
    }
    return this.consumerAssignments().filter(({ topic, partition }) => branches.some((branch) =>
      this.isStreamsGroupBranchTaskActive(branch, partition) && (
        branch.sourceTopics.some((sourceTopic) => this.physicalTopicName(sourceTopic) === topic) ||
        this.topicPatternBranches.some(({ branch: patternBranch, matchers }) =>
          patternBranch === branch && matchers.some((matcher) => matcher.matches(topic))))));
  }

  private isStateStorePartitionAssigned(storeName: string, partition: number): boolean {
    const branches = this.stateStoreSourceBranches.get(storeName);
    return branches === undefined || branches.some((branch) =>
      this.isStreamsGroupBranchTaskActive(branch, partition));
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

  private processBatch(
    records: readonly KafkaConsumerRecord[],
    consumer: ReturnType<KafkaClient['consumer']>,
    threadIndex: number,
    assignment: readonly KafkaConsumerPartition[],
  ): Promise<void> {
    return this.taskMetrics.measureProcessBatch(threadIndex, () =>
      this.clientMetrics.measureThreadOperation(threadIndex, 'process', () =>
        this.stateStoreBuffer.runInTransaction(() => this.stateStorePositionTracker.runInTransaction(
          () => this.processBatchInTransaction(records, consumer, threadIndex, assignment))), records.length));
  }

  private async processBatchInTransaction(
    records: readonly KafkaConsumerRecord[],
    consumer: ReturnType<KafkaClient['consumer']>,
    threadIndex: number,
    assignment: readonly KafkaConsumerPartition[],
  ): Promise<void> {
    const exactlyOnce = this.processingGuarantee === 'exactly_once_v2';
    try {
      const beginSegment = async (): Promise<void> => {
        if (exactlyOnce) {
          const producer = await this.getTransactionClient(threadIndex, assignment);
          producer.beginTransaction();
          this.transactionClients.get(threadIndex)!.active = true;
        }
        this.stateStoreBuffer.begin(!this.enableTransactionalStateStores);
      };

      const outputBatches = new Map<string, KafkaStreamsSinkBatch>();
      const offsets = new Map<string, KafkaTransactionalOffset>();
      const commitSegment = async (): Promise<void> => this.clientMetrics.measureThreadOperation(
        threadIndex,
        'commit',
        async () => {
        const transaction = this.transactionClients.get(threadIndex);
        const producer = exactlyOnce ? transaction!.client : this.producerClients[threadIndex];
        if (producer === undefined) {
          throw new KafkaProtocolError(`Kafka Streams producer for stream thread ${threadIndex + 1} is unavailable`);
        }
        const committedChangelogOffsets = new Map<string, Map<number, bigint>>();
        for (const batch of outputBatches.values()) {
          const stateStore = this.stateStores.find((candidate) => candidate.loggingEnabled !== false &&
            stateStoreTopicName(this.applicationId, candidate) === batch.topic);
          await sendKafkaStreamsOutputBatch(
            producer, batch, stateStore?.name, committedChangelogOffsets, this.clientOptions.maxFrameBytes,
            this.clientOptions.batchSizeBytes, this.clientOptions.bufferMemoryBytes,
          );
        }
        const committedOffsets = [...offsets.values()];
        if (exactlyOnce) {
          if (committedOffsets.length > 0) {
            await producer.sendOffsetsToTransaction(
              this.applicationId, committedOffsets, consumer.groupMetadata(),
            ).catch(throwKafkaStreamsOffsetCommitError);
          }
          await producer.commitTransaction();
          transaction!.active = false;
        } else if (committedOffsets.length > 0) {
          await consumer.commit(committedOffsets);
        }
        this.stateStoreBuffer.commit();
        this.stateStorePositionTracker.commit();
        try {
          await persistCommittedKafkaStreamsStateStoreSnapshots({
            consumer: this.stateRestoreConsumer, stateDirectory: this.stateDirectory,
            applicationId: this.applicationId,
            stateStores: this.stateStores,
            topicIds: this.stateStoreTopicIds,
            committedStateValues: this.committedStateValues,
            stateStoreChangelogOffsets: this.stateStoreChangelogOffsets,
            stateStoreSnapshotOffsets: this.stateStoreSnapshotOffsets,
            committedOffsets: committedChangelogOffsets,
          });
        } catch (cause) {
          emitKafkaLog(this.clientOptions.onLog, {
            level: 'warn',
            component: 'client',
            loggerName: 'KafkaStreams',
            message: 'Kafka Streams could not write local state-store snapshots',
            cause,
          });
        }
        await this.purgeCommittedRepartitionRecords(committedOffsets);
        outputBatches.clear();
        offsets.clear();
        },
      );
    const uncommittedLimitExceeded = (): boolean =>
        this.enableTransactionalStateStores && this.maxUncommittedStateStoreBytesPerThread !== -1 &&
        this.stateStoreBuffer.uncommittedBytes > this.maxUncommittedStateStoreBytesPerThread;

      await beginSegment();
      const branchesBySourceTopic = new Map<string, KafkaStreamsTopologyBranch[]>();
      for (const branch of this.topology.branches) {
        for (const topic of branch.sourceTopics) {
          const physicalTopic = this.physicalTopicName(topic);
          const branches = branchesBySourceTopic.get(physicalTopic) ?? [];
          branches.push(branch);
          branchesBySourceTopic.set(physicalTopic, branches);
        }
      }
      const sourceBranchesForRecord = (source: KafkaConsumerRecord) =>
        kafkaStreamsBranchesForTopic(source.topic, branchesBySourceTopic, this.topicPatternBranches, this.internalPhysicalTopicNames);
      this.taskMetrics.beginRecordBatch(threadIndex, records.map((source) => [...sourceBranchesForRecord(source)]
        .filter((branch) => this.isStreamsGroupBranchTaskActive(branch, source.partition))
        .map((branch) => this.taskMetrics.taskIdForBranch(branch, source.partition))));
      await this.processorRuntime.initializeAssigned(assignment, outputBatches);
      if (uncommittedLimitExceeded()) {
        await commitSegment();
        await beginSegment();
      }
      const processSourceRecord = async (
        source: KafkaConsumerRecord,
      ): Promise<Map<string, KafkaStreamsSinkBatch>> => {
        const sourceOutputBatches = new Map<string, KafkaStreamsSinkBatch>();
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
        const sourceBranches = sourceBranchesForRecord(source);
        await this.topologyExecutor.processSourceBranches({
          source,
          sourceBranches,
          context,
          threadIndex,
          assignment,
          isBranchTaskActive: (branch, partition) => this.isStreamsGroupBranchTaskActive(branch, partition),
          taskMetrics: this.taskMetrics,
          outputBatches: sourceOutputBatches,
          ...(this.deserializationExceptionHandler === undefined ? {} : {
            onDeserializationError: this.deserializationExceptionHandler,
          }),
          onRecordDeserialized: () => this.processorRuntime.advanceStreamTime(
            source.topic, source.partition, source.timestamp, sourceOutputBatches,
          ),
        });
        return sourceOutputBatches;
      };
      await processKafkaStreamsRecordsInLanes(
        records,
        1,
        processSourceRecord,
        async (waveOutputs) => {
          mergeKafkaStreamsOutputBatches(outputBatches, waveOutputs);
          if (uncommittedLimitExceeded()) {
            await commitSegment();
            await beginSegment();
          }
        },
      );

      const punctuationResults = await this.processorRuntime.punctuateWallClock(
        BigInt(Date.now()),
        outputBatches,
        threadIndex,
        assignment,
      );
      for (const result of punctuationResults) {
        await this.topologyExecutor.processPunctuationResult(result, outputBatches, threadIndex);
      }
      await this.processorRuntime.processPendingStreamTimePunctuations((result) =>
        this.topologyExecutor.processPunctuationResult(result, outputBatches, threadIndex), assignment);

      await commitSegment();
    } catch (cause) {
      try {
        await abortKafkaStreamsTransaction(this.transactionClients, threadIndex);
      } catch {}
      this.stateStoreBuffer.abort();
      this.stateStorePositionTracker.rollback();
      throw cause;
    }
  }

  private async getTransactionClient(
    threadIndex: number,
    assignment: readonly KafkaConsumerPartition[],
  ): Promise<KafkaClient> {
    if (assignment.length === 0) {
      throw new KafkaProtocolError('Kafka Streams cannot open a transaction without assigned source partitions');
    }
    return this.createTransactionClient(threadIndex);
  }

  private async createTransactionClient(threadIndex: number): Promise<KafkaClient> {
    const processId = this.processId;
    if (processId === undefined) {
      throw new KafkaProtocolError('Kafka Streams process identity is not initialized');
    }
    const transactionId = `${this.applicationId}-${processId}-${threadIndex + 1}`;
    const existing = this.transactionClients.get(threadIndex);
    if (existing?.id === transactionId) {
      return existing.client;
    }
    if (existing?.active === true) {
      throw new KafkaProtocolError('Kafka Streams cannot change a stream-thread transaction during an active transaction');
    }
    if (existing !== undefined) {
      await existing.client.disconnectAsync();
    }
    const client = new KafkaClient({
      ...this.clientOptions,
      clientId: `${this.clientOptions.clientId}-producer-StreamThread-${threadIndex + 1}`,
      transactionalId: transactionId,
      transactionTimeoutMs: this.clientOptions.transactionTimeoutMs ?? defaultExactlyOnceTransactionTimeoutMs,
      idempotent: true,
    });
    this.transactionClients.set(threadIndex, { client, id: transactionId, active: false });
    return client;
  }

  private closeResources(): Promise<void> {
    if (this.cleanupTask !== undefined) {
      return this.cleanupTask;
    }
    const cleanup = closeKafkaStreamsResources({
      processorRuntime: this.processorRuntime,
      globalStoreRuntime: this.globalStoreRuntime,
      stateRestoreConsumer: this.stateRestoreConsumer,
      controlConsumer: this.consumer,
      groupProtocol: this.groupProtocol,
      closeMembershipOperation: this.closeMembershipOperation,
      groupMembership: this.streamsGroupMembership,
      consumers: this.consumers,
      transactionClients: this.transactionClients,
      workerClients: this.workerClients,
      producerClients: this.producerClients,
      globalStoreClients: this.globalStoreClients,
      stateRestoreClient: this.stateRestoreClient,
      client: this.client,
      clientOptions: this.clientOptions,
      stateDirectory: this.stateDirectory,
      applicationId: this.applicationId,
      stateDirectoryClaimToken: this.stateDirectoryClaimToken,
    });
    this.cleanupTask = cleanup;
    return cleanup;
  }
}
