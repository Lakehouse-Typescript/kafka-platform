import { KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { randomUUID } from 'node:crypto';
import { RE2JS } from 're2js';
import type { KafkaClient } from './kafka-client.js';
import type { KafkaClientTelemetryMetric } from './kafka-client-telemetry.js';
import type { KafkaBroker, KafkaPartitionMetadata, KafkaTopicMetadata } from '../protocol/metadata.js';
import { unknownTopicOrPartition } from '../protocol/error-codes.js';
import { type KafkaConsumerGroupTopicPartitions } from '../protocol/consumer-group.js';
import { brokerError, decodeFindCoordinatorResponseV0, encodeFindCoordinatorRequestV0, findCoordinatorApiKey, type KafkaCoordinator } from '../protocol/consumer.js';
import type { KafkaLogHandler } from '../observability.js';
import { coordinatorErrorCodes, defaultHeartbeatIntervalMs, isKafkaTransportFailure, partitionKey, throwIfAborted, validateConsumerPartitionKey, validateKafkaConsumerOptions, waitForAbort } from './kafka-consumer-shared.js';
import type { KafkaAutoOffsetReset, KafkaConsumerGroupMetadata, KafkaConsumerMetadataOptions, KafkaConsumerMetrics, KafkaConsumerOptions, KafkaConsumerPartition, KafkaConsumerPartitionLag, KafkaConsumerRebalanceListener } from './kafka-consumer-shared.js';

function snapshotKafkaPartitionMetadata(partition: KafkaPartitionMetadata): KafkaPartitionMetadata {
  return {
    ...partition,
    replicas: [...partition.replicas],
    inSyncReplicas: [...partition.inSyncReplicas],
    ...(partition.offlineReplicas === undefined ? {} : { offlineReplicas: [...partition.offlineReplicas] }),
  };
}

function snapshotKafkaTopicMetadata(topic: KafkaTopicMetadata): KafkaTopicMetadata {
  return {
    ...topic,
    partitions: topic.partitions.map(snapshotKafkaPartitionMetadata),
  };
}

export abstract class KafkaConsumerBase {
  protected abstract loadPositions(retryUnknownTopicId?: boolean, signal?: AbortSignal): Promise<void>;

  protected abstract commitOffsetsForClose(): Promise<void>;

  abstract unsubscribe(): Promise<void>;
  protected readonly connectionScope: object = {};

  private readonly telemetryMetricUnregisters: Array<() => void> = [];

  protected readonly groupId: string;

  protected readonly hasGroupId: boolean;

  protected readonly groupProtocol: 'classic' | 'consumer';

  protected readonly rebalanceListener: KafkaConsumerRebalanceListener | undefined;

  protected readonly groupInstanceId: string | null;

  protected readonly rackId: string | null;

  protected readonly groupRemoteAssignor: string | null;

  protected readonly sessionTimeoutMs: number;

  protected readonly rebalanceTimeoutMs: number;

  protected readonly maxPollIntervalMs: number;

  protected readonly joinGroupMinimumTimeoutMs: number;

  protected readonly heartbeatIntervalMs: number;

  protected readonly fetchMaxWaitMs: number;

  protected readonly fetchRetryTimeoutMs: number;

  protected readonly fetchMinBytes: number;

  protected readonly fetchMaxBytes: number;

  protected readonly partitionFetchMaxBytes: number;

  protected readonly maxPollRecords: number;

  protected readonly autoOffsetReset: KafkaAutoOffsetReset;

  protected partitionAssignmentStrategy: NonNullable<KafkaConsumerOptions['partitionAssignmentStrategy']>;

  protected readonly partitionAssignmentStrategies:
    readonly NonNullable<KafkaConsumerOptions['partitionAssignmentStrategy']>[];

  protected readonly classicGroupAssignor: KafkaConsumerOptions['classicGroupAssignor'];

  protected readonly cooperativeClassicGroupProtocol: boolean;

  protected readonly isolationLevel: 'read_uncommitted' | 'read_committed';

  protected readonly autoCommitEnabled: boolean;

  protected readonly autoCommitIntervalMs: number;

  protected lastSuccessfulCommitMs = Date.now();

  protected subscribedTopics: readonly string[] = [];

  protected subscribedTopicRegex: string | null = null;

  protected localTopicPattern: {
    readonly pattern: string;
    readonly matcher: ReturnType<typeof RE2JS.compile>;
    readonly lastRefreshMs?: number;
    readonly metadataSignature?: string;
  } | undefined;

  protected lastReportedConsumerGroupTopicRegex: string | null | undefined;

  protected currentCoordinator: KafkaCoordinator | undefined;

  protected memberId = '';

  protected generationId = -1;

  protected memberEpoch = 0;

  protected streamsGroupMetadataActive = false;

  protected consumerGroupAssignment: KafkaConsumerGroupTopicPartitions[] = [];

  protected unresolvedConsumerGroupAssignment: KafkaConsumerGroupTopicPartitions[] = [];

  protected consumerGroupJoined = false;

  protected consumerHeartbeatIntervalMs = defaultHeartbeatIntervalMs;

  protected currentAssignment: readonly KafkaConsumerPartition[] = [];

  protected currentAssignmentUserData: Uint8Array | null = null;

  protected assignmentRevision = 0;

  protected readonly positions = new Map<string, bigint>();

  protected readonly positionLeaderEpochs = new Map<string, number>();

  protected readonly endOffsetsByPartition = new Map<string, bigint>();

  protected readonly lagOffsetQueriesPending = new Set<string>();

  protected recordsFetchedCount = 0;

  protected recordsDeliveredCount = 0;

  private completedRebalanceCount = 0;

  private commitLatencyCount = 0;

  private commitLatencyFailures = 0;

  private commitLatencyTotalMs = 0;

  private commitLatencyMaxMs = 0;

  protected readonly seekRevisions = new Map<string, number>();

  protected readonly pausedPartitions = new Set<string>();

  protected readonly abortedProducerOffsets = new Map<string, Map<bigint, bigint>>();

  protected needsRejoin = true;

  protected rejoinReason: string | null = null;

  protected closed = false;

  protected manualAssignmentActive = false;

  protected manualAssignmentPendingCount = 0;

  protected unsubscribePending = false;

  protected closing = false;

  protected rebalanceCallbackDepth = 0;

  protected lostCallbackDepth = 0;

  protected pendingConsumerGroupAssignment: readonly KafkaConsumerGroupTopicPartitions[] | undefined;

  protected pendingLostPartitions: readonly KafkaConsumerPartition[] = [];

  protected heartbeatTimer: ReturnType<typeof setInterval> | undefined;

  protected heartbeatTask: Promise<void> | undefined;

  protected heartbeatError: Error | undefined;

  protected pollQueue: Promise<void> = Promise.resolve();

  constructor(
    protected readonly client: KafkaClient,
    options: KafkaConsumerOptions,
    protected readonly logHandler?: KafkaLogHandler,
  ) {
    const validated = validateKafkaConsumerOptions(options);
    this.groupId = validated.groupId;
    this.hasGroupId = validated.hasGroupId;
    this.groupProtocol = validated.groupProtocol;
    this.partitionAssignmentStrategy = validated.partitionAssignmentStrategy;
    this.partitionAssignmentStrategies = validated.partitionAssignmentStrategies;
    this.classicGroupAssignor = validated.classicGroupAssignor;
    this.cooperativeClassicGroupProtocol = this.groupProtocol === 'classic' &&
      this.partitionAssignmentStrategies.length === 1 &&
      this.partitionAssignmentStrategies[0] === 'cooperative-sticky';
    this.rebalanceListener = validated.rebalanceListener;
    this.groupInstanceId = validated.groupInstanceId;
    this.rackId = validated.rackId;
    this.groupRemoteAssignor = validated.groupRemoteAssignor;
    if (this.groupProtocol === 'consumer') {
      this.memberId = randomUUID();
    }
    this.sessionTimeoutMs = validated.sessionTimeoutMs;
    this.rebalanceTimeoutMs = validated.rebalanceTimeoutMs;
    this.maxPollIntervalMs = validated.maxPollIntervalMs;
    this.joinGroupMinimumTimeoutMs = validated.joinGroupMinimumTimeoutMs;
    this.heartbeatIntervalMs = validated.heartbeatIntervalMs;
    this.fetchMaxWaitMs = validated.fetchMaxWaitMs;
    this.fetchRetryTimeoutMs = validated.fetchRetryTimeoutMs;
    this.fetchMinBytes = validated.fetchMinBytes;
    this.fetchMaxBytes = validated.fetchMaxBytes;
    this.partitionFetchMaxBytes = validated.partitionFetchMaxBytes;
    this.maxPollRecords = validated.maxPollRecords;
    this.autoOffsetReset = validated.autoOffsetReset;
    this.isolationLevel = validated.isolationLevel;
    this.autoCommitEnabled = validated.autoCommitEnabled;
    this.autoCommitIntervalMs = validated.autoCommitIntervalMs;
    const assignedPartitionsAttributes: Record<string, string> = {};
    if (this.hasGroupId) {
      assignedPartitionsAttributes.group_id = this.groupId;
    }
    if (this.groupInstanceId !== null) {
      assignedPartitionsAttributes.group_instance_id = this.groupInstanceId;
    }
    this.registerTelemetryMetric({
      name: 'org.apache.kafka.consumer.coordinator.assigned.partitions',
      type: 'gauge',
      description: 'Number of partitions currently assigned to this consumer.',
      unit: '{partition}',
      value: () => this.currentAssignment.length,
      attributes: assignedPartitionsAttributes,
    });
  }

  protected registerTelemetryMetric(metric: KafkaClientTelemetryMetric): void {
    this.telemetryMetricUnregisters.push(this.client.registerBuiltinTelemetryMetric(metric));
  }

  protected releaseTelemetryMetrics(): void {
    for (const unregister of this.telemetryMetricUnregisters) {
      unregister();
    }
    this.telemetryMetricUnregisters.length = 0;
  }

  get assignment(): readonly KafkaConsumerPartition[] {
    return this.currentAssignment.map(({ topic, partition }) => ({ topic, partition }));
  }

  metrics(): KafkaConsumerMetrics {
    const assignedPartitions = this.assignment;
    const fetchLag: KafkaConsumerPartitionLag[] = assignedPartitions.map(({ topic, partition }) => {
      const key = partitionKey(topic, partition);
      const position = this.positions.get(key) ?? null;
      const endOffset = this.endOffsetsByPartition.get(key) ?? null;
      let lag: bigint | null = null;
      if (position !== null && endOffset !== null) {
        lag = endOffset > position ? endOffset - position : 0n;
      }
      return {
        topic,
        partition,
        position,
        endOffset,
        lag,
      };
    });
    return {
      rebalances: this.completedRebalanceCount,
      recordsFetched: this.recordsFetchedCount,
      recordsDelivered: this.recordsDeliveredCount,
      commitLatency: {
        count: this.commitLatencyCount,
        failures: this.commitLatencyFailures,
        totalMs: this.commitLatencyTotalMs,
        averageMs: this.commitLatencyCount === 0
          ? null
          : this.commitLatencyTotalMs / this.commitLatencyCount,
        maxMs: this.commitLatencyMaxMs,
      },
      assignedPartitions,
      fetchLag,
    };
  }

  protected recordCompletedRebalance(): void {
    this.completedRebalanceCount += 1;
  }

  protected recordCommitLatency(durationMs: number, failed: boolean): void {
    const duration = Math.max(0, durationMs);
    this.commitLatencyCount += 1;
    this.commitLatencyFailures += Number(failed);
    this.commitLatencyTotalMs += duration;
    this.commitLatencyMaxMs = Math.max(this.commitLatencyMaxMs, duration);
  }

  get assignmentUserData(): Uint8Array | null {
    return this.currentAssignmentUserData?.slice() ?? null;
  }

  clientInstanceId(timeoutMs?: number): Promise<string | null> {
    this.assertOpen();
    return this.client.telemetry.clientInstanceId(timeoutMs);
  }

  subscription(): readonly string[] {
    this.assertOpen();
    return [...this.subscribedTopics];
  }

  async listTopics(options: KafkaConsumerMetadataOptions = {}): Promise<readonly KafkaTopicMetadata[]> {
    this.assertOpen();
    throwIfAborted(options.signal);
    const metadata = await waitForAbort(
      this.client.fetchMetadata(undefined, options.requestTimeoutMs),
      options.signal,
    );
    return metadata.topics
      .filter((topic) => topic.name !== null)
      .map(snapshotKafkaTopicMetadata);
  }

  protected async refreshLocalTopicPattern(signal?: AbortSignal): Promise<void> {
    const patternSubscription = this.localTopicPattern;
    if (patternSubscription === undefined) {
      return;
    }
    const refreshIntervalMs = this.client.getMetadataRefreshIntervalMs();
    const now = Date.now();
    if (refreshIntervalMs > 0 && patternSubscription.lastRefreshMs !== undefined &&
      now - patternSubscription.lastRefreshMs < refreshIntervalMs) {
      return;
    }
    const topics = await this.listTopics(signal === undefined ? {} : { signal });
    if (this.localTopicPattern !== patternSubscription) {
      return;
    }
    const matchingTopics = topics
      .filter((topic) => topic.name !== null && patternSubscription.matcher.matches(topic.name))
      .sort((left, right) => left.name!.localeCompare(right.name!));
    const nextTopics = matchingTopics.map((topic) => topic.name!);
    const metadataSignature = JSON.stringify(matchingTopics.map(({ name, errorCode, partitions }) => [
      name,
      errorCode,
      partitions.length,
    ]));
    const changed = metadataSignature !== patternSubscription.metadataSignature;
    this.localTopicPattern = {
      ...patternSubscription,
      lastRefreshMs: Date.now(),
      metadataSignature,
    };
    if (changed) {
      this.subscribedTopics = nextTopics;
      this.needsRejoin = true;
    }
  }

  async partitionsFor(
    topic: string,
    options: KafkaConsumerMetadataOptions = {},
  ): Promise<readonly KafkaPartitionMetadata[]> {
    this.assertOpen();
    if (typeof topic !== 'string' || topic.trim().length === 0) {
      throw new KafkaProtocolError('Kafka consumer topic must not be blank');
    }
    throwIfAborted(options.signal);
    const metadata = await waitForAbort(
      this.client.fetchMetadata([topic], options.requestTimeoutMs, options.allowAutoTopicCreation),
      options.signal,
    );
    const topicMetadata = metadata.topics.find((entry) => entry.name === topic);
    if (!topicMetadata) {
      return [];
    }
    if (topicMetadata.errorCode === unknownTopicOrPartition) {
      return [];
    }
    if (topicMetadata.errorCode !== 0) {
      throw brokerError(topicMetadata.errorCode, `Kafka metadata for topic ${topic}`);
    }
    const partitionError = topicMetadata.partitions.find(({ errorCode }) => errorCode !== 0);
    if (partitionError?.errorCode === unknownTopicOrPartition) {
      return [];
    }
    if (partitionError) {
      throw brokerError(
        partitionError.errorCode,
        `Kafka metadata for partition ${topic}-${partitionError.partitionIndex}`,
      );
    }
    return topicMetadata.partitions.map(snapshotKafkaPartitionMetadata);
  }

  get paused(): readonly KafkaConsumerPartition[] {
    return this.currentAssignment
      .filter(({ topic, partition }) => this.pausedPartitions.has(partitionKey(topic, partition)))
      .map(({ topic, partition }) => ({ topic, partition }));
  }

  enforceRebalance(reason?: string | null): void {
    this.assertOpen();
    if (this.groupProtocol === 'consumer' || this.manualAssignmentActive || !this.hasGroupId ||
      (this.subscribedTopics.length === 0 && this.subscribedTopicRegex === null && this.localTopicPattern === undefined)) {
      return;
    }
    if (reason !== undefined && reason !== null && typeof reason !== 'string') {
      throw new KafkaProtocolError('Kafka consumer rebalance reason must be a string');
    }
    this.rejoinReason = reason === undefined || reason === null || reason.length === 0
      ? 'rebalance enforced by user'
      : reason;
    this.needsRejoin = true;
  }

  groupMetadata(): KafkaConsumerGroupMetadata {
    this.assertOpen();
    if (!this.hasGroupId) {
      throw new KafkaTransportError('Kafka consumer group metadata requires groupId');
    }
    const generationIdOrMemberEpoch = this.groupProtocol === 'consumer'
      ? this.memberEpoch
      : this.generationId;
    if (this.memberId.length === 0 || generationIdOrMemberEpoch < 0 ||
      (this.groupProtocol === 'consumer' && generationIdOrMemberEpoch === 0)) {
      throw new KafkaTransportError('Join a Kafka consumer group before reading group metadata');
    }
    return {
      groupId: this.groupId,
      generationIdOrMemberEpoch,
      memberId: this.memberId,
      groupInstanceId: this.groupInstanceId,
    };
  }

  /** @internal */
  setStreamsGroupMetadata(memberId: string, memberEpoch: number): void {
    this.assertOpen();
    if (this.groupProtocol !== 'consumer' || !this.hasGroupId || typeof memberId !== 'string' ||
      memberId.length === 0 || !Number.isSafeInteger(memberEpoch) || memberEpoch <= 0 ||
      memberEpoch > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka Streams group membership metadata is invalid');
    }
    this.memberId = memberId;
    this.memberEpoch = memberEpoch;
    this.streamsGroupMetadataActive = true;
  }

  /** @internal */
  clearStreamsGroupMetadata(): void {
    if (!this.streamsGroupMetadataActive) {
      return;
    }
    this.memberId = '';
    this.memberEpoch = 0;
    this.streamsGroupMetadataActive = false;
  }

  async seek(partition: KafkaConsumerPartition, offset: bigint, leaderEpoch = -1): Promise<void> {
    this.assertOpen();
    if (this.lostCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot seek partitions that have been lost');
    }
    validateConsumerPartitionKey(partition);
    if (typeof offset !== 'bigint' || offset < 0n || offset > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError('Kafka consumer seek offset must be a non-negative INT64');
    }
    if (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < -1 || leaderEpoch > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka consumer seek leader epoch must be -1 or a non-negative INT32');
    }
    const seekPosition = (): void => {
      this.assertOpen();
      this.setConsumerPosition(partition, offset, leaderEpoch);
    };
    if (this.rebalanceCallbackDepth > 0) {
      seekPosition();
      return;
    }
    const operation = this.pollQueue.then(seekPosition);
    this.pollQueue = operation.then(() => undefined, () => undefined);
    await operation;
  }

  protected setConsumerPosition(
    partition: KafkaConsumerPartition,
    offset: bigint,
    leaderEpoch = -1,
  ): void {
    const key = partitionKey(partition.topic, partition.partition);
    if (!this.currentAssignment.some(({ topic, partition: partitionIndex }) =>
      partitionKey(topic, partitionIndex) === key)) {
      throw new KafkaProtocolError(
        `Kafka consumer cannot seek unassigned partition ${partition.topic}-${partition.partition}`,
      );
    }
    this.positions.set(key, offset);
    this.positionLeaderEpochs.set(key, leaderEpoch);
    this.seekRevisions.set(key, (this.seekRevisions.get(key) ?? 0) + 1);
    this.abortedProducerOffsets.delete(key);
  }

  pause(partitions: readonly KafkaConsumerPartition[]): void {
    this.updatePausedPartitions(partitions, true);
  }

  resume(partitions: readonly KafkaConsumerPartition[]): void {
    this.updatePausedPartitions(partitions, false);
  }

  protected updatePausedPartitions(partitions: readonly KafkaConsumerPartition[], pause: boolean): void {
    this.assertOpen();
    if (!Array.isArray(partitions)) {
      throw new KafkaProtocolError('Kafka consumer partitions must be an array');
    }
    const keys = partitions.map(validateConsumerPartitionKey);
    const assignedKeys = new Set(this.currentAssignment.map(({ topic, partition }) =>
      partitionKey(topic, partition)));
    for (let index = 0; index < keys.length; index += 1) {
      const key = keys[index];
      if (key !== undefined && !assignedKeys.has(key)) {
        const partition = partitions[index];
        throw new KafkaProtocolError(
          `Kafka consumer cannot ${pause ? 'pause' : 'resume'} unassigned partition ` +
          `${partition?.topic ?? ''}-${partition?.partition ?? -1}`,
        );
      }
    }
    for (const key of keys) {
      if (pause) {
        this.pausedPartitions.add(key);
      } else {
        this.pausedPartitions.delete(key);
      }
    }
  }

  subscribe(topics: readonly string[]): Promise<void> {
    this.assertOpen();
    if (!Array.isArray(topics)) {
      throw new KafkaProtocolError('Kafka consumer topics must be an array');
    }
    const uniqueTopics = [...new Set(topics)];
    if (uniqueTopics.length === 0) {
      return this.unsubscribe();
    }
    if (!this.hasGroupId) {
      throw new KafkaProtocolError('Kafka consumer group ID is required for topic subscription');
    }
    if (this.manualAssignmentActive || this.manualAssignmentPendingCount > 0 || this.unsubscribePending) {
      throw new KafkaProtocolError('Unsubscribe before switching to group topic subscription');
    }
    if (uniqueTopics.some((topic) => typeof topic !== 'string' || topic.trim().length === 0)) {
      throw new KafkaProtocolError('Kafka consumer topics must not be blank');
    }
    const previous = [...this.subscribedTopics].sort();
    const next = [...uniqueTopics].sort();
    const changed = this.subscribedTopicRegex !== null || this.localTopicPattern !== undefined ||
      previous.length !== next.length ||
      previous.some((topic, index) => topic !== next[index]);
    this.subscribedTopics = next;
    this.subscribedTopicRegex = null;
    this.localTopicPattern = undefined;
    if (changed) {
      this.needsRejoin = true;
    }
    return Promise.resolve();
  }

  subscribePattern(pattern: string): void {
    this.assertOpen();
    if (!this.hasGroupId) {
      throw new KafkaProtocolError('Kafka consumer group ID is required for topic subscription');
    }
    if (this.manualAssignmentActive || this.manualAssignmentPendingCount > 0 || this.unsubscribePending) {
      throw new KafkaProtocolError('Unsubscribe before switching to group topic subscription');
    }
    let matcher: ReturnType<typeof RE2JS.compile>;
    try {
      matcher = RE2JS.compile(pattern);
    } catch (cause) {
      throw new KafkaProtocolError('Kafka topic subscription pattern must be a valid RE2 expression', { cause });
    }
    if (this.groupProtocol === 'consumer') {
      const changed = this.subscribedTopicRegex !== pattern || this.localTopicPattern !== undefined ||
        this.subscribedTopics.length > 0;
      this.subscribedTopics = [];
      this.subscribedTopicRegex = pattern;
      this.localTopicPattern = undefined;
      if (changed) {
        this.needsRejoin = true;
      }
      return;
    }
    const changed = this.localTopicPattern?.pattern !== pattern || this.subscribedTopicRegex !== null;
    this.subscribedTopicRegex = null;
    if (changed) {
      this.subscribedTopics = [];
      this.localTopicPattern = { pattern, matcher };
    }
    if (changed) {
      this.needsRejoin = true;
    }
  }

  protected async findCoordinator(
    deadline = Date.now() + this.sessionTimeoutMs,
    signal?: AbortSignal,
  ): Promise<KafkaCoordinator> {
    let backoffMs = 25;
    let lastCoordinatorError: Error | undefined;
    for (let attempt = 0; ; attempt += 1) {
      if (attempt > 0 && Date.now() >= deadline) {
        break;
      }
      let response: Awaited<ReturnType<KafkaClient['requestBootstrapBroker']>>;
      try {
        response = await this.client.requestBootstrapBroker(
          findCoordinatorApiKey,
          { minimum: 0, maximum: 0 },
          encodeFindCoordinatorRequestV0(this.groupId),
          signal === undefined ? {} : { signal },
        );
      } catch (cause) {
        throwIfAborted(signal);
        if (!isKafkaTransportFailure(cause)) {
          throw cause;
        }
        lastCoordinatorError = cause instanceof Error
          ? cause
          : new KafkaTransportError('Kafka coordinator lookup failed', { cause });
        const remainingMs = deadline - Date.now();
        if (remainingMs <= 0) {
          break;
        }
        await waitForAbort(
          new Promise<void>((resolve) => setTimeout(resolve, Math.min(backoffMs, remainingMs))),
          signal,
        );
        backoffMs = Math.min(backoffMs * 2, 1_000);
        continue;
      }
      const result = decodeFindCoordinatorResponseV0(response.body);
      if (result.errorCode === 0) {
        return result.coordinator;
      }
      if (!coordinatorErrorCodes.has(result.errorCode)) {
        throw brokerError(result.errorCode, 'FindCoordinator');
      }
      lastCoordinatorError = brokerError(result.errorCode, 'FindCoordinator');
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        break;
      }
      await waitForAbort(
        new Promise<void>((resolve) => setTimeout(resolve, Math.min(backoffMs, remainingMs))),
        signal,
      );
      backoffMs = Math.min(backoffMs * 2, 1_000);
    }
    throw lastCoordinatorError ?? new KafkaProtocolError('Kafka coordinator lookup timed out');
  }

  protected async resolveTopicIds(
    topicNames: readonly string[],
    signal?: AbortSignal,
  ): Promise<ReadonlyMap<string, string>> {
    const uniqueTopicNames = [...new Set(topicNames)];
    if (uniqueTopicNames.length === 0) {
      return new Map();
    }
    const snapshot = this.client.metadataSnapshot;
    const snapshotIds = new Map((snapshot?.topics ?? []).flatMap((topic) =>
      topic.name === null || topic.topicId === undefined ? [] : [[topic.name, topic.topicId] as const]));
    if (uniqueTopicNames.every((topicName) => snapshotIds.has(topicName))) {
      return snapshotIds;
    }
    const metadata = await waitForAbort(this.client.fetchMetadata(uniqueTopicNames), signal);
    return new Map(metadata.topics.flatMap((topic) =>
      topic.name === null || topic.topicId === undefined ? [] : [[topic.name, topic.topicId] as const]));
  }

  protected requestBroker(
    broker: KafkaBroker,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    body: Uint8Array,
    signal?: AbortSignal,
  ) {
    return this.client.requestBroker(
      broker,
      apiKey,
      supportedVersions,
      body,
      {
        connectionRole: 'consumer',
        connectionScope: this.connectionScope,
        ...(signal === undefined ? {} : { signal }),
      },
    );
  }

  protected requestBrokerWithVersion(
    broker: KafkaBroker,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    minimumTimeoutMs?: number,
    signal?: AbortSignal,
  ) {
    return this.client.requestBrokerWithVersion(
      broker,
      apiKey,
      supportedVersions,
      bodyForVersion,
      {
        connectionRole: 'consumer',
        connectionScope: this.connectionScope,
        ...(minimumTimeoutMs === undefined ? {} : { minimumTimeoutMs }),
        ...(signal === undefined ? {} : { signal }),
      },
    );
  }

  protected async requestCoordinator(apiKey: number, version: number, body: Uint8Array) {
    if (!this.currentCoordinator) {
      this.currentCoordinator = await this.findCoordinator();
    }
    return this.requestBroker(
      this.currentCoordinator,
      apiKey,
      { minimum: version, maximum: version },
      body,
    );
  }

  protected async requestCoordinatorWithVersion(
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    signal?: AbortSignal,
  ) {
    if (!this.currentCoordinator) {
      this.currentCoordinator = await this.findCoordinator(undefined, signal);
    }
    return this.requestBrokerWithVersion(
      this.currentCoordinator,
      apiKey,
      supportedVersions,
      bodyForVersion,
      undefined,
      signal,
    );
  }

  protected assertOpen(): void {
    if (this.closed || (this.closing && this.rebalanceCallbackDepth === 0)) {
      throw new KafkaTransportError('Kafka consumer is closed');
    }
  }
}
