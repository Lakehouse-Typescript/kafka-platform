import { randomUUID } from 'node:crypto';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import {
  coordinatorLoadInProgress,
  coordinatorNotAvailable,
  fencedMemberEpoch,
  groupIdNotFound,
  invalidRequest,
  notCoordinator,
  unknownMemberId,
} from '../protocol/error-codes.js';
import type {
  KafkaStreamsGroupCopartitionGroup,
  KafkaStreamsGroupKeyValue,
  KafkaStreamsGroupSubtopology,
  KafkaStreamsGroupTaskIds,
  KafkaStreamsGroupTaskOffset,
  KafkaStreamsGroupDescribeTopology,
  KafkaStreamsGroupTopology,
  KafkaStreamsGroupTopologyDescription,
  KafkaStreamsGroupTopologyDescriptionGlobalStore,
  KafkaStreamsGroupTopologyDescriptionNode,
  KafkaStreamsGroupTopologyDescriptionSubtopology,
  KafkaStreamsGroupTopicInfo,
  KafkaStreamsGroupEndpoint,
  KafkaStreamsGroupEndpointPartitions,
  KafkaStreamsGroupHeartbeatRequest,
  KafkaStreamsGroupHeartbeatResponse,
} from '../protocol/streams-group.js';
import { stateStoresForOperation, type KafkaStreamsOperation, type KafkaStreamsTopology } from './streams-types.js';
import { stateStoreTopicName } from './streams-runtime-utils.js';
import type { KafkaClient } from '../client/kafka-client.js';
import type {
  KafkaConsumerGroupMembershipOperation,
  KafkaConsumerPartition,
} from '../client/kafka-consumer.js';
import type { KafkaLogHandler } from '../observability.js';
import { emitKafkaLog } from '../observability.js';
import { compileKafkaStreamsTopicPattern, type KafkaStreamsPatternBranch } from './streams-pattern.js';

export interface KafkaStreamsSubtopologyGroup {
  readonly id: number;
  readonly branchIndices: readonly number[];
}

export interface KafkaStreamsSubtopologyMapping {
  readonly branchIds: readonly number[];
  readonly groups: readonly KafkaStreamsSubtopologyGroup[];
}

export interface KafkaStreamsGroupMembershipOptions {
  readonly client: KafkaClient;
  readonly consumer: ReturnType<KafkaClient['consumer']>;
  readonly getConsumer?: () => ReturnType<KafkaClient['consumer']>;
  readonly getProcessId?: () => string | undefined;
  readonly getAssignment?: () => readonly KafkaConsumerPartition[];
  readonly assignPartitions?: (partitions: readonly KafkaConsumerPartition[]) => Promise<void>;
  readonly setConsumerGroupMetadata?: (memberId: string, memberEpoch: number) => void;
  readonly clearConsumerGroupMetadata?: () => void;
  readonly applicationId: string;
  readonly topology: KafkaStreamsTopology;
  readonly mapping: KafkaStreamsSubtopologyMapping;
  readonly topicPatternBranches: readonly KafkaStreamsPatternBranch[];
  readonly internalPhysicalTopicNames: ReadonlySet<string>;
  readonly stateChangelogReplicationFactor: number;
  readonly rebalanceTimeoutMs: number;
  readonly groupInstanceId: string | null;
  readonly rackId: string | null;
  readonly applicationServer: KafkaStreamsGroupEndpoint | null;
  readonly applicationConfig: Readonly<Record<string, unknown>>;
  readonly topologyDescriptionPushEnabled: boolean;
  readonly readTaskOffsets: (signal: AbortSignal) => Promise<{
    readonly taskOffsets: readonly KafkaStreamsGroupTaskOffset[];
    readonly taskEndOffsets: readonly KafkaStreamsGroupTaskOffset[];
  }>;
  readonly onLog: KafkaLogHandler | undefined;
  readonly onApplicationShutdown?: () => void;
  readonly physicalTopicName: (topicName: string) => string;
}

export interface KafkaStreamsTaskAssignmentMembership {
  readonly activeTasks: ReadonlySet<string>;
  readonly standbyTasks: ReadonlySet<string>;
  readonly warmupTasks: ReadonlySet<string>;
  readonly assignedTaskIds: ReadonlySet<string>;
  readonly stateTaskOffsetIntervalMs: number;
  isBranchTaskActive(branch: KafkaStreamsTopology['branches'][number], partition: number): boolean;
  isBranchTaskAssigned(branch: KafkaStreamsTopology['branches'][number], partition: number): boolean;
}

interface KafkaStreamsHeartbeatSendState {
  readonly request: KafkaStreamsGroupHeartbeatRequest;
  readonly assignmentSignature: string;
  readonly taskOffsetSignature: string | undefined;
  readonly taskEndOffsetSignature: string | undefined;
  readonly assignmentSent: boolean;
  readonly taskOffsetsSent: boolean;
  readonly taskEndOffsetsSent: boolean;
  readonly taskOffsetReportChecked: boolean;
  readonly sentAtMs: number;
}

type KafkaStreamsTaskOffsetSnapshot = Awaited<ReturnType<KafkaStreamsGroupMembershipOptions['readTaskOffsets']>>;

export class KafkaStreamsGroupMembership implements KafkaStreamsTaskAssignmentMembership {
  private static readonly shutdownApplicationStatusCode = 4;
  private readonly memberId = randomUUID();
  private readonly processId = randomUUID();
  private memberEpoch = 0;
  private heartbeatIntervalMs = 1_000;
  private topology: KafkaStreamsGroupTopology | undefined;
  private describedTopology: KafkaStreamsGroupDescribeTopology | null = null;
  private patternTopology: KafkaStreamsGroupTopology | undefined;
  private topologyDescription: KafkaStreamsGroupTopologyDescription | undefined;
  private pendingTaskIds: Set<string> | undefined;
  private pendingStandbyTaskIds: Set<string> | undefined;
  private pendingWarmupTaskIds: Set<string> | undefined;
  private activeTaskIds = new Set<string>();
  private standbyTaskIds = new Set<string>();
  private warmupTaskIds = new Set<string>();
  private lastSentAssignment: string | undefined;
  private lastSentTaskOffsets: string | undefined;
  private lastSentTaskEndOffsets: string | undefined;
  private lastTaskOffsetSnapshot: KafkaStreamsTaskOffsetSnapshot | undefined;
  private lastTaskOffsetSnapshotAssignment: string | undefined;
  private lastTaskOffsetReportMs = 0;
  private taskOffsetIntervalMs = 30_000;
  private heartbeatError: unknown;
  private topologyDescriptionRequired = false;
  private topologyDescriptionPushedEpoch = -1;
  private lastPatternAssignmentRefreshMs = 0;
  private endpointInformationEpoch = -1;
  private endpointPartitions: readonly KafkaStreamsGroupEndpointPartitions[] = [];
  private shutdownApplicationRequested = false;
  private assignmentRefreshRequested = false;

  constructor(private readonly options: KafkaStreamsGroupMembershipOptions) {}

  get activeTasks(): ReadonlySet<string> {
    return this.activeTaskIds;
  }

  get standbyTasks(): ReadonlySet<string> {
    return this.standbyTaskIds;
  }

  get warmupTasks(): ReadonlySet<string> {
    return this.warmupTaskIds;
  }

  get isJoined(): boolean {
    return this.memberEpoch > 0;
  }

  requestApplicationShutdown(): void {
    this.shutdownApplicationRequested = true;
  }

  requestAssignmentRefresh(): void {
    this.assignmentRefreshRequested = true;
  }

  refreshWorkerConsumerMetadata(): void {
    this.syncConsumerGroupMetadata();
  }

  get assignedTaskIds(): ReadonlySet<string> {
    return new Set([...this.activeTaskIds, ...this.standbyTaskIds, ...this.warmupTaskIds]);
  }

  get stateTaskOffsetIntervalMs(): number {
    return this.taskOffsetIntervalMs;
  }

  private currentProcessId(): string {
    const processId = this.options.getProcessId === undefined
      ? this.processId
      : this.options.getProcessId();
    if (processId === undefined || processId.length === 0) {
      throw new KafkaProtocolError('Kafka Streams process identity is not initialized');
    }
    return processId;
  }

  get partitionsByUserEndpoint(): readonly KafkaStreamsGroupEndpointPartitions[] {
    return this.endpointPartitions;
  }

  async prepare(signal: AbortSignal): Promise<void> {
    const {
      client,
      applicationId,
      topology,
      mapping,
      internalPhysicalTopicNames,
      stateChangelogReplicationFactor,
      physicalTopicName,
    } = this.options;
    const internalTopicNames = [...internalPhysicalTopicNames];
    const metadata = internalTopicNames.length === 0
      ? { topics: [] }
      : await client.fetchMetadata(internalTopicNames);
    const topicInfoByName = new Map<string, KafkaStreamsGroupTopicInfo>();
    for (const topicName of internalTopicNames) {
      const topic = metadata.topics.find(({ name }) => name === topicName);
      if (topic === undefined || topic.errorCode !== 0) {
        throw new KafkaProtocolError(`Kafka Streams could not read metadata for internal topic ${topicName}`);
      }
      const replicationFactor = topic.partitions[0]?.replicas.length ??
        (stateChangelogReplicationFactor > 0 ? stateChangelogReplicationFactor : 1);
      topicInfoByName.set(topicName, {
        name: topicName,
        partitions: topic.partitions.length,
        replicationFactor,
        topicConfigs: [],
      });
    }
    const candidateTopology = createKafkaStreamsGroupTopology(
      topology,
      mapping,
      applicationId,
      0,
      physicalTopicName,
      topicInfoByName,
    );
    const deadline = Date.now() + Math.max(30_000, this.options.rebalanceTimeoutMs);
    let retryDelayMs = 100;
    let existingGroup: Awaited<ReturnType<typeof client.admin.groups.describeStreamsGroups>>[number] | undefined;
    for (;;) {
      signal.throwIfAborted();
      try {
        [existingGroup] = await client.admin.groups.describeStreamsGroups({
          groupIds: [applicationId],
          includeAuthorizedOperations: false,
        });
        if (existingGroup === undefined ||
          ![coordinatorLoadInProgress, coordinatorNotAvailable, notCoordinator].includes(existingGroup.errorCode)) {
          break;
        }
        throw new KafkaBrokerError(existingGroup.errorCode, existingGroup.errorMessage ?? 'Kafka Streams group description failed');
      } catch (cause) {
        if (!(cause instanceof KafkaBrokerError) ||
          ![coordinatorLoadInProgress, coordinatorNotAvailable, notCoordinator].includes(cause.errorCode) ||
          Date.now() >= deadline) {
          throw cause;
        }
      }
      await waitForKafkaStreamsGroupInterval(retryDelayMs, signal);
      retryDelayMs = Math.min(retryDelayMs * 2, 1_000);
    }
    if (existingGroup === undefined) {
      throw new KafkaProtocolError('Kafka Streams group description omitted the application group');
    }
    if (existingGroup.errorCode !== 0 && existingGroup.errorCode !== groupIdNotFound) {
      throw new KafkaBrokerError(
        existingGroup.errorCode,
        existingGroup.errorMessage ?? 'Kafka Streams group description failed',
      );
    }
    const epoch = topologyEpochForExistingGroup(existingGroup.topology, candidateTopology);
    this.describedTopology = existingGroup.topology;
    this.topology = { ...candidateTopology, epoch };
    if (this.options.topologyDescriptionPushEnabled) {
      this.topologyDescription = createKafkaStreamsGroupTopologyDescription(
        topology,
        mapping,
        physicalTopicName,
      );
    }
  }

  async join(signal: AbortSignal): Promise<void> {
    while (!signal.aborted && this.memberEpoch === 0) {
      try {
        await this.sendHeartbeat(signal);
      } catch (cause) {
        if (cause instanceof KafkaBrokerError || cause instanceof KafkaProtocolError) {
          throw cause;
        }
        emitKafkaLog(this.options.onLog, {
          level: 'warn',
          component: 'client',
          loggerName: 'KafkaStreams',
          message: 'Kafka Streams group join will retry after a connection error',
          cause,
        });
      }
      if (this.memberEpoch === 0) {
        await waitForKafkaStreamsGroupInterval(this.heartbeatIntervalMs, signal);
      }
    }
  }

  startHeartbeatLoop(signal: AbortSignal): Promise<void> {
    return this.runHeartbeatLoop(signal);
  }

  async applyAssignment(signal: AbortSignal): Promise<boolean> {
    const pendingActive = this.pendingTaskIds;
    const pendingStandby = this.pendingStandbyTaskIds;
    const pendingWarmup = this.pendingWarmupTaskIds;
    const activeTasksChanged = pendingActive !== undefined && !sameStringSet(this.activeTaskIds, pendingActive);
    const standbyTasksChanged = pendingStandby !== undefined && !sameStringSet(this.standbyTaskIds, pendingStandby);
    const warmupTasksChanged = pendingWarmup !== undefined && !sameStringSet(this.warmupTaskIds, pendingWarmup);
    const assignmentRefreshRequested = this.assignmentRefreshRequested;
    const refreshPatternAssignment = this.options.topicPatternBranches.length > 0 &&
      Date.now() - this.lastPatternAssignmentRefreshMs >= 300_000;
    if (refreshPatternAssignment) {
      await this.verifyResolvedPatternTopics(signal);
    }
    let assignmentChanged = activeTasksChanged || standbyTasksChanged || warmupTasksChanged;
    if (activeTasksChanged || refreshPatternAssignment || assignmentRefreshRequested) {
      const targetTasks = pendingActive ?? this.activeTaskIds;
      const partitions = await this.partitionsForTasks(targetTasks, signal);
      const consumer = this.currentConsumer();
      const currentAssignment = this.options.getAssignment?.() ?? consumer.assignment;
      if (assignmentRefreshRequested || !sameKafkaConsumerPartitionSet(currentAssignment, partitions)) {
        if (this.options.assignPartitions === undefined) {
          await consumer.assign(partitions);
        } else {
          await this.options.assignPartitions(partitions);
        }
        assignmentChanged = true;
      }
    }
    if (this.pendingTaskIds === pendingActive) {
      this.pendingTaskIds = undefined;
    }
    if (this.pendingStandbyTaskIds === pendingStandby) {
      this.pendingStandbyTaskIds = undefined;
    }
    if (this.pendingWarmupTaskIds === pendingWarmup) {
      this.pendingWarmupTaskIds = undefined;
    }
    if (pendingActive !== undefined) {
      this.activeTaskIds = new Set(pendingActive);
    }
    if (pendingStandby !== undefined) {
      this.standbyTaskIds = new Set(pendingStandby);
    }
    if (pendingWarmup !== undefined) {
      this.warmupTaskIds = new Set(pendingWarmup);
    }
    if (refreshPatternAssignment) {
      this.lastPatternAssignmentRefreshMs = Date.now();
    }
    if (assignmentRefreshRequested) {
      this.assignmentRefreshRequested = false;
    }
    this.syncConsumerGroupMetadata();
    return assignmentChanged;
  }

  isBranchTaskActive(branch: KafkaStreamsTopology['branches'][number], partition: number): boolean {
    const branchIndex = this.options.topology.branches.indexOf(branch);
    const subtopologyId = this.options.mapping.branchIds[branchIndex];
    return subtopologyId !== undefined && this.activeTaskIds.has(`${subtopologyId}_${partition}`);
  }

  isBranchTaskAssigned(branch: KafkaStreamsTopology['branches'][number], partition: number): boolean {
    const branchIndex = this.options.topology.branches.indexOf(branch);
    const subtopologyId = this.options.mapping.branchIds[branchIndex];
    return subtopologyId !== undefined && this.assignedTaskIds.has(`${subtopologyId}_${partition}`);
  }

  throwHeartbeatError(): void {
    if (this.heartbeatError !== undefined) {
      const error = this.heartbeatError;
      this.heartbeatError = undefined;
      throw error;
    }
  }

  async leave(groupMembershipOperation: KafkaConsumerGroupMembershipOperation = 'DEFAULT'): Promise<void> {
    const { client, applicationId, groupInstanceId, rackId } = this.options;
    if (this.memberEpoch <= 0) {
      this.clearConsumerGroupMetadata();
      return;
    }
    const remainsInGroup = groupMembershipOperation === 'REMAIN_IN_GROUP' ||
      (groupMembershipOperation === 'DEFAULT' && groupInstanceId !== null);
    let membershipEpoch: number | null;
    if (!remainsInGroup) {
      membershipEpoch = -1;
    } else if (groupInstanceId !== null) {
      membershipEpoch = -2;
    } else {
      membershipEpoch = null;
    }
    if (membershipEpoch !== null) {
      const response = await client.admin.groups.streamsGroupHeartbeat({
        groupId: applicationId,
        memberId: this.memberId,
        memberEpoch: membershipEpoch,
        endpointInformationEpoch: this.endpointInformationEpoch,
        instanceId: groupInstanceId,
        rackId,
        rebalanceTimeoutMs: -1,
        topology: null,
        activeTasks: createKafkaStreamsGroupTaskIds(this.activeTaskIds),
        standbyTasks: createKafkaStreamsGroupTaskIds(this.standbyTaskIds),
        warmupTasks: createKafkaStreamsGroupTaskIds(this.warmupTaskIds),
        processId: this.currentProcessId(),
        userEndpoint: null,
        clientTags: [],
        taskOffsets: null,
        taskEndOffsets: null,
        shutdownApplication: false,
      });
      if (response.errorCode !== 0 && response.errorCode !== unknownMemberId &&
        response.errorCode !== groupIdNotFound) {
        throw new KafkaBrokerError(
          response.errorCode,
          response.errorMessage ?? 'Kafka Streams group leave failed',
        );
      }
    }
    this.memberEpoch = 0;
    this.activeTaskIds.clear();
    this.standbyTaskIds.clear();
    this.warmupTaskIds.clear();
    this.lastSentAssignment = undefined;
    this.lastSentTaskOffsets = undefined;
    this.lastSentTaskEndOffsets = undefined;
    this.lastTaskOffsetSnapshot = undefined;
    this.lastTaskOffsetSnapshotAssignment = undefined;
    this.lastTaskOffsetReportMs = 0;
    this.endpointInformationEpoch = -1;
    this.endpointPartitions = [];
    this.clearConsumerGroupMetadata();
  }

  private async sendHeartbeat(signal: AbortSignal): Promise<void> {
    if (signal.aborted) {
      return;
    }
    const sendState = await this.createHeartbeatRequest(signal);
    if (signal.aborted) {
      return;
    }
    const response = await this.options.client.admin.groups.streamsGroupHeartbeat(sendState.request);
    if (response.errorCode === invalidRequest &&
      response.errorMessage?.includes('Regular expressions for source topics are not supported') &&
      sendState.request.topology?.subtopologies.some(({ sourceTopicRegex }) => sourceTopicRegex.length > 0)) {
      const resolved = await this.resolvePatternTopics(sendState.request.topology, signal);
      const epoch = topologyEpochForExistingGroup(this.describedTopology, resolved);
      if (this.describedTopology !== null && epoch !== this.describedTopology.epoch) {
        throw new KafkaProtocolError(
          'Kafka Streams source patterns differ from the existing group. Coordinate a restart with a new application ID or use classic groups for dynamic discovery.',
        );
      }
      this.topology = { ...resolved, epoch };
      this.patternTopology = sendState.request.topology;
      this.lastPatternAssignmentRefreshMs = Date.now();
      this.updateResolvedTopologyDescription(resolved);
      return this.sendHeartbeat(signal);
    }
    if (this.handleHeartbeatError(response)) {
      return;
    }
    this.validateHeartbeatResponse(response);
    this.memberEpoch = response.memberEpoch;
    this.heartbeatIntervalMs = response.heartbeatIntervalMs;
    this.endpointInformationEpoch = response.endpointInformationEpoch;
    if (response.partitionsByUserEndpoint !== null) {
      this.endpointPartitions = response.partitionsByUserEndpoint.map(({ userEndpoint, activePartitions, standbyPartitions }) => ({
        userEndpoint: { ...userEndpoint },
        activePartitions: activePartitions.map(({ topic, partitions }) => ({ topic, partitions: [...partitions] })),
        standbyPartitions: standbyPartitions.map(({ topic, partitions }) => ({ topic, partitions: [...partitions] })),
      }));
    }
    if (response.taskOffsetIntervalMs >= 1) {
      this.taskOffsetIntervalMs = response.taskOffsetIntervalMs;
    }
    this.syncConsumerGroupMetadata();
    this.receiveHeartbeatAssignment(response);
    if (sendState.assignmentSent) {
      this.lastSentAssignment = sendState.assignmentSignature;
    }
    if (sendState.taskOffsetsSent) {
      this.lastSentTaskOffsets = sendState.taskOffsetSignature;
    }
    if (sendState.taskEndOffsetsSent) {
      this.lastSentTaskEndOffsets = sendState.taskEndOffsetSignature;
    }
    if (sendState.taskOffsetReportChecked) {
      this.lastTaskOffsetReportMs = sendState.sentAtMs;
    }
    this.topologyDescriptionRequired = response.topologyDescriptionRequired ?? false;
    if (response.status?.some(({ statusCode }) =>
      statusCode === KafkaStreamsGroupMembership.shutdownApplicationStatusCode)) {
      this.options.onApplicationShutdown?.();
    }
    await this.pushTopologyDescription();
  }

  private async createHeartbeatRequest(signal: AbortSignal): Promise<KafkaStreamsHeartbeatSendState> {
    const topology = this.topology;
    if (topology === undefined) {
      throw new KafkaProtocolError('Kafka Streams group topology has not been prepared');
    }
    const {
      applicationId,
      groupInstanceId,
      rackId,
      applicationConfig,
    } = this.options;
    const clientTags = Object.entries(applicationConfig)
      .filter(([name]) => name.startsWith('client.tag.'))
      .map(([name, value]) => ({ key: name.slice('client.tag.'.length), value: String(value) }))
      .filter(({ key, value }) => key.length > 0 && value.length > 0)
      .sort((left, right) => left.key.localeCompare(right.key));
    const assignmentSignature = taskAssignmentSignature(
      this.activeTaskIds,
      this.standbyTaskIds,
      this.warmupTaskIds,
    );
    const sendAssignment = this.memberEpoch === 0 || this.lastSentAssignment !== assignmentSignature;
    const sentAtMs = Date.now();
    const checkTaskOffsets = this.memberEpoch === 0 || sendAssignment ||
      this.lastSentTaskOffsets === undefined || this.lastSentTaskEndOffsets === undefined ||
      sentAtMs - this.lastTaskOffsetReportMs >= this.taskOffsetIntervalMs;
    let taskOffsetSnapshot: KafkaStreamsTaskOffsetSnapshot | undefined;
    if (checkTaskOffsets) {
      try {
        taskOffsetSnapshot = await this.options.readTaskOffsets(signal);
        this.lastTaskOffsetSnapshot = taskOffsetSnapshot;
        this.lastTaskOffsetSnapshotAssignment = assignmentSignature;
      } catch (cause) {
        emitKafkaLog(this.options.onLog, {
          level: 'warn',
          component: 'client',
          loggerName: 'KafkaStreams',
          message: 'Kafka Streams could not read task changelog offsets for its group heartbeat',
          cause,
        });
        if (this.lastTaskOffsetSnapshotAssignment === assignmentSignature) {
          taskOffsetSnapshot = this.lastTaskOffsetSnapshot;
        } else if (this.memberEpoch === 0) {
          taskOffsetSnapshot = { taskOffsets: [], taskEndOffsets: [] };
        }
      }
    }
    const taskOffsetSignature = taskOffsetSnapshot === undefined
      ? undefined
      : taskOffsetsSignature(taskOffsetSnapshot.taskOffsets);
    const taskEndOffsetSignature = taskOffsetSnapshot === undefined
      ? undefined
      : taskOffsetsSignature(taskOffsetSnapshot.taskEndOffsets);
    const sendTaskOffsets = taskOffsetSnapshot !== undefined &&
      (this.memberEpoch === 0 || taskOffsetSignature !== this.lastSentTaskOffsets);
    const sendTaskEndOffsets = taskOffsetSnapshot !== undefined &&
      (this.memberEpoch === 0 || taskEndOffsetSignature !== this.lastSentTaskEndOffsets);
    return {
      request: {
        groupId: applicationId,
        memberId: this.memberId,
        memberEpoch: this.memberEpoch,
        endpointInformationEpoch: this.endpointInformationEpoch,
        instanceId: groupInstanceId,
        rackId,
        rebalanceTimeoutMs: this.memberEpoch === 0 ? this.options.rebalanceTimeoutMs : -1,
        topology: this.memberEpoch === 0 ? topology : null,
        activeTasks: sendAssignment ? createKafkaStreamsGroupTaskIds(this.activeTaskIds) : null,
        standbyTasks: sendAssignment ? createKafkaStreamsGroupTaskIds(this.standbyTaskIds) : null,
        warmupTasks: sendAssignment ? createKafkaStreamsGroupTaskIds(this.warmupTaskIds) : null,
        processId: this.currentProcessId(),
        userEndpoint: this.memberEpoch === 0 ? this.options.applicationServer : null,
        clientTags,
        taskOffsets: sendTaskOffsets ? taskOffsetSnapshot!.taskOffsets : null,
        taskEndOffsets: sendTaskEndOffsets ? taskOffsetSnapshot!.taskEndOffsets : null,
        shutdownApplication: this.shutdownApplicationRequested,
      },
      assignmentSignature,
      taskOffsetSignature,
      taskEndOffsetSignature,
      assignmentSent: sendAssignment,
      taskOffsetsSent: sendTaskOffsets,
      taskEndOffsetsSent: sendTaskEndOffsets,
      taskOffsetReportChecked: checkTaskOffsets,
      sentAtMs,
    };
  }

  private handleHeartbeatError(response: KafkaStreamsGroupHeartbeatResponse): boolean {
    if (response.errorCode !== 0) {
      if ([coordinatorLoadInProgress, coordinatorNotAvailable, notCoordinator].includes(response.errorCode)) {
        return true;
      }
      if (response.errorCode === unknownMemberId || response.errorCode === fencedMemberEpoch) {
        this.fenceMember();
        return true;
      }
      throw new KafkaBrokerError(
        response.errorCode,
        response.errorMessage ?? 'Kafka Streams group heartbeat failed',
      );
    }
    return false;
  }

  private syncConsumerGroupMetadata(): void {
    if (this.memberEpoch <= 0) {
      this.clearConsumerGroupMetadata();
      return;
    }
    if (this.options.setConsumerGroupMetadata === undefined) {
      this.currentConsumer().setStreamsGroupMetadata(this.memberId, this.memberEpoch);
    } else {
      this.options.setConsumerGroupMetadata(this.memberId, this.memberEpoch);
    }
  }

  private clearConsumerGroupMetadata(): void {
    if (this.options.clearConsumerGroupMetadata === undefined) {
      this.currentConsumer().clearStreamsGroupMetadata();
    } else {
      this.options.clearConsumerGroupMetadata();
    }
  }

  private currentConsumer(): ReturnType<KafkaClient['consumer']> {
    return this.options.getConsumer?.() ?? this.options.consumer;
  }

  private validateHeartbeatResponse(response: KafkaStreamsGroupHeartbeatResponse): void {
    if (!response.memberId || response.memberEpoch < 0 || response.heartbeatIntervalMs < 1 ||
      response.endpointInformationEpoch < 0) {
      throw new KafkaProtocolError('Kafka Streams group heartbeat returned invalid member metadata');
    }
    if (response.memberId !== this.memberId) {
      throw new KafkaProtocolError('Kafka Streams group coordinator changed the member ID unexpectedly');
    }
  }

  private receiveHeartbeatAssignment(response: KafkaStreamsGroupHeartbeatResponse): void {
    if (response.activeTasks !== null) {
      this.pendingTaskIds = kafkaStreamsTaskKeys(response.activeTasks);
    }
    if (response.standbyTasks !== null) {
      this.pendingStandbyTaskIds = kafkaStreamsTaskKeys(response.standbyTasks);
    }
    if (response.warmupTasks !== null) {
      this.pendingWarmupTaskIds = kafkaStreamsTaskKeys(response.warmupTasks);
    }
  }

  private async pushTopologyDescription(): Promise<void> {
    const topology = this.topology;
    const topologyDescription = this.topologyDescription;
    if (!this.topologyDescriptionRequired || topology === undefined || topologyDescription === undefined ||
      this.topologyDescriptionPushedEpoch === topology.epoch || this.memberEpoch <= 0) {
      return;
    }
    try {
      const response = await this.options.client.admin.groups.streamsGroupTopologyDescriptionUpdate({
        groupId: this.options.applicationId,
        memberId: this.memberId,
        topologyEpoch: topology.epoch,
        topologyDescription,
      });
      if (response.errorCode === 0) {
        this.topologyDescriptionPushedEpoch = topology.epoch;
      } else if (response.errorCode === unknownMemberId) {
        this.fenceMember();
        return;
      } else {
        this.logTopologyUpdateFailure(new KafkaBrokerError(
          response.errorCode,
          response.errorMessage ?? 'Kafka Streams topology description update failed',
        ));
      }
    } catch (cause) {
      this.logTopologyUpdateFailure(cause);
    }
  }

  private async runHeartbeatLoop(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      try {
        await waitForKafkaStreamsGroupInterval(this.memberEpoch === 0 ? 1 : this.heartbeatIntervalMs, signal);
        if (!signal.aborted) {
          await this.sendHeartbeat(signal);
        }
      } catch (cause) {
        if (signal.aborted) {
          return;
        }
        if (cause instanceof KafkaBrokerError || cause instanceof KafkaProtocolError) {
          this.heartbeatError = cause;
          return;
        }
        emitKafkaLog(this.options.onLog, {
          level: 'warn',
          component: 'client',
          loggerName: 'KafkaStreams',
          message: 'Kafka Streams group heartbeat will retry after a connection error',
          cause,
        });
      }
    }
  }

  private async partitionsForTasks(taskKeys: ReadonlySet<string>, signal: AbortSignal): Promise<KafkaConsumerPartition[]> {
    if (taskKeys.size === 0) {
      return [];
    }
    const { consumer, topology, mapping, topicPatternBranches, internalPhysicalTopicNames, physicalTopicName } =
      this.options;
    const topicsByTask = new Map<string, Set<string>>();
    const requiresTopicList = this.patternTopology === undefined && [...taskKeys].some((taskKey) => {
      const subtopologyId = Number(taskKey.slice(0, taskKey.lastIndexOf('_')));
      const group = mapping.groups[subtopologyId];
      return group?.branchIndices.some((index) =>
        (topology.branches[index]?.sourceTopicPatterns?.length ?? 0) > 0) ?? false;
    });
    const listedTopics = requiresTopicList ? await consumer.listTopics({ signal }) : [];
    const partitionCounts = new Map<string, number>();
    for (const taskKey of taskKeys) {
      const separator = taskKey.lastIndexOf('_');
      const subtopologyId = Number(taskKey.slice(0, separator));
      const partition = Number(taskKey.slice(separator + 1));
      const group = mapping.groups[subtopologyId];
      if (group === undefined || !Number.isSafeInteger(partition) || partition < 0) {
        throw new KafkaProtocolError(`Kafka Streams group assigned invalid task ${taskKey}`);
      }
      const taskTopics = topicsByTask.get(taskKey) ?? new Set<string>();
      if (this.patternTopology !== undefined) {
        for (const topic of this.topology?.subtopologies.find((entry) => entry.subtopologyId === String(subtopologyId))
          ?.sourceTopics ?? []) {
          taskTopics.add(topic);
        }
      }
      for (const branchIndex of group.branchIndices) {
        const branch = topology.branches[branchIndex]!;
        for (const topic of branch.sourceTopics) {
          taskTopics.add(physicalTopicName(topic));
        }
        const patternBranch = topicPatternBranches.find(({ branch: candidate }) => candidate === branch);
        if (this.patternTopology === undefined && (branch.sourceTopicPatterns?.length ?? 0) > 0 && patternBranch !== undefined) {
          addPatternTopics(taskTopics, listedTopics, internalPhysicalTopicNames, patternBranch);
        }
      }
      topicsByTask.set(taskKey, taskTopics);
    }
    const assignments = new Map<string, KafkaConsumerPartition>();
    const countForTopic = async (topicName: string): Promise<number> => {
      const cached = partitionCounts.get(topicName);
      if (cached !== undefined) {
        return cached;
      }
      const partitions = await consumer.partitionsFor(topicName, { signal });
      partitionCounts.set(topicName, partitions.length);
      return partitions.length;
    };
    for (const [taskKey, topicNames] of topicsByTask) {
      const partition = Number(taskKey.slice(taskKey.lastIndexOf('_') + 1));
      for (const topicName of topicNames) {
        if (partition < await countForTopic(topicName)) {
          assignments.set(`${topicName}\u0000${partition}`, { topic: topicName, partition });
        }
      }
    }
    return [...assignments.values()];
  }

  private async verifyResolvedPatternTopics(signal: AbortSignal): Promise<void> {
    if (this.patternTopology === undefined || this.topology === undefined) {
      return;
    }
    const refreshed = await this.resolvePatternTopics(this.patternTopology, signal);
    if (refreshed.subtopologies.some((subtopology, index) =>
      !sameStringSet(new Set(subtopology.sourceTopics), new Set(this.topology!.subtopologies[index]!.sourceTopics)))) {
      throw new KafkaProtocolError(
        'Kafka Streams source pattern matches changed. Coordinate a restart with a new application ID or use classic groups for dynamic discovery.',
      );
    }
  }

  private updateResolvedTopologyDescription(topology: KafkaStreamsGroupTopology): void {
    const description = this.topologyDescription;
    if (description === undefined) {
      return;
    }
    const sources = new Map(topology.subtopologies.map(({ subtopologyId, sourceTopics }) => [subtopologyId, sourceTopics]));
    this.topologyDescription = {
      ...description,
      subtopologies: description.subtopologies.map((subtopology) => ({
        ...subtopology,
        nodes: subtopology.nodes.map((node) => node.nodeType === 1 ? {
          ...node,
          sourceTopics: unique([...node.sourceTopics, ...(sources.get(subtopology.subtopologyId) ?? [])]),
        } : node),
      })),
    };
  }

  private async resolvePatternTopics(topology: KafkaStreamsGroupTopology, signal: AbortSignal): Promise<KafkaStreamsGroupTopology> {
    const listedTopics = await this.currentConsumer().listTopics({ signal });
    const names = listedTopics.flatMap(({ name }) => name === null || this.options.internalPhysicalTopicNames.has(name)
      ? [] : [name]).sort();
    return {
      ...topology,
      subtopologies: topology.subtopologies.map((subtopology) => {
        if (subtopology.sourceTopicRegex.length === 0) {
          return subtopology;
        }
        const sourceTopics = [...subtopology.sourceTopics];
        const indexes = new Map(sourceTopics.map((topic, index) => [topic, index]));
        const patternIndexes = subtopology.sourceTopicRegex.map((pattern) => {
          const matcher = compileKafkaStreamsTopicPattern(pattern);
          return names.filter((name) => matcher.matches(name)).map((name) => {
            let index = indexes.get(name);
            if (index === undefined) {
              index = sourceTopics.length;
              sourceTopics.push(name);
              indexes.set(name, index);
            }
            return index;
          });
        });
        if (sourceTopics.length === 0 && subtopology.repartitionSourceTopics.length === 0) {
          throw new KafkaProtocolError(
            'Kafka Streams source patterns matched no topics. Create a matching topic or use classic groups for dynamic discovery.',
          );
        }
        return {
          ...subtopology,
          sourceTopics,
          sourceTopicRegex: [],
          copartitionGroups: subtopology.copartitionGroups.map((group) => ({
            ...group,
            sourceTopics: [...new Set([...group.sourceTopics, ...group.sourceTopicRegex.flatMap((index) => patternIndexes[index] ?? [])])],
            sourceTopicRegex: [],
          })),
        };
      }),
    };
  }

  private logTopologyUpdateFailure(cause: unknown): void {
    emitKafkaLog(this.options.onLog, {
      level: 'warn',
      component: 'client',
      loggerName: 'KafkaStreams',
      message: 'Kafka Streams could not publish its topology description',
      cause,
    });
  }

  private fenceMember(): void {
    this.memberEpoch = 0;
    this.pendingTaskIds = new Set();
    this.pendingStandbyTaskIds = new Set();
    this.pendingWarmupTaskIds = new Set();
    this.activeTaskIds.clear();
    this.standbyTaskIds.clear();
    this.warmupTaskIds.clear();
    this.lastSentAssignment = undefined;
    this.lastSentTaskOffsets = undefined;
    this.lastSentTaskEndOffsets = undefined;
    this.lastTaskOffsetSnapshot = undefined;
    this.lastTaskOffsetSnapshotAssignment = undefined;
    this.lastTaskOffsetReportMs = 0;
    this.topologyDescriptionRequired = false;
    this.topologyDescriptionPushedEpoch = -1;
    this.endpointInformationEpoch = -1;
    this.endpointPartitions = [];
  }
}

function taskAssignmentSignature(
  active: ReadonlySet<string>,
  standby: ReadonlySet<string>,
  warmup: ReadonlySet<string>,
): string {
  return JSON.stringify({
    active: [...active].sort(),
    standby: [...standby].sort(),
    warmup: [...warmup].sort(),
  });
}

function taskOffsetsSignature(offsets: readonly KafkaStreamsGroupTaskOffset[]): string {
  return JSON.stringify([...offsets]
    .map(({ subtopologyId, partition, offset }) => ({ subtopologyId, partition, offset: offset.toString() }))
    .sort((left, right) => left.subtopologyId.localeCompare(right.subtopologyId) || left.partition - right.partition));
}

export function createKafkaStreamsSubtopologyMapping(
  topology: KafkaStreamsTopology,
): KafkaStreamsSubtopologyMapping {
  const parents = topology.branches.map((_, index) => index);
  const connections = new Map<string, number>();
  const internalTopics = new Set((topology.repartitionTopics ?? []).map(({ name }) => name));
  const externalTopics = new Set(topology.branches.flatMap(({ sourceTopics }) => sourceTopics)
    .filter((topic) => !internalTopics.has(topic)));
  const findRoot = (index: number): number => {
    let root = index;
    while (parents[root] !== root) {
      root = parents[root]!;
    }
    while (parents[index] !== index) {
      const parent = parents[index]!;
      parents[index] = root;
      index = parent;
    }
    return root;
  };
  const connect = (key: string, index: number): void => {
    const previous = connections.get(key);
    if (previous === undefined) {
      connections.set(key, index);
      return;
    }
    const left = findRoot(previous);
    const right = findRoot(index);
    if (left !== right) {
      parents[Math.max(left, right)] = Math.min(left, right);
    }
  };
  topology.branches.forEach((branch, index) => {
    if (branch.sourceGroupId !== undefined) {
      connect(`source:${branch.sourceGroupId}`, index);
    }
    for (const topic of branch.sourceTopics) {
      connect(`topic:${topic}`, index);
    }
    for (const pattern of branch.sourceTopicPatterns ?? []) {
      connect(`pattern:${pattern}`, index);
      const matcher = compileKafkaStreamsTopicPattern(pattern);
      for (const topic of externalTopics) {
        if (matcher.matches(topic)) {
          connect(`topic:${topic}`, index);
        }
      }
    }
    for (const operation of branch.operations) {
      for (const store of stateStoresForOperation(operation)) {
        connect(`store:${store.name}`, index);
      }
    }
  });
  const groupIndices = new Map<number, number>();
  const branchesByGroup = new Map<number, number[]>();
  const branchIds = topology.branches.map((_, branchIndex) => {
    const key = findRoot(branchIndex);
    let id = groupIndices.get(key);
    if (id === undefined) {
      id = groupIndices.size;
      groupIndices.set(key, id);
      branchesByGroup.set(id, []);
    }
    branchesByGroup.get(id)!.push(branchIndex);
    return id;
  });
  return {
    branchIds,
    groups: [...branchesByGroup.entries()].map(([id, branchIndices]) => ({ id, branchIndices })),
  };
}

export function createKafkaStreamsGroupTopology(
  topology: KafkaStreamsTopology,
  mapping: KafkaStreamsSubtopologyMapping,
  applicationId: string,
  epoch: number,
  physicalTopicName: (topicName: string) => string,
  topicInfoByName: ReadonlyMap<string, KafkaStreamsGroupTopicInfo>,
): KafkaStreamsGroupTopology {
  const repartitionTopicNames = new Set((topology.repartitionTopics ?? []).map(({ name }) => name));
  const subtopologies: KafkaStreamsGroupSubtopology[] = mapping.groups.map(({ id, branchIndices }) => {
    const branches = branchIndices.flatMap((index) => {
      const branch = topology.branches[index];
      return branch === undefined ? [] : [branch];
    });
    const sourceTopics = unique(branches.flatMap(({ sourceTopics: topics }) => topics)
      .filter((topic) => !repartitionTopicNames.has(topic)).map(physicalTopicName));
    const sourceTopicRegex = unique(branches.flatMap(({ sourceTopicPatterns: patterns = [] }) => patterns));
    const stateStores = new Map<string, ReturnType<typeof stateStoresForOperation>[number]>();
    for (const branch of branches) {
      for (const operation of branch.operations) {
        for (const stateStore of stateStoresForOperation(operation)) {
          if (stateStore.loggingEnabled !== false) {
            stateStores.set(stateStore.name, stateStore);
          }
        }
      }
    }
    const stateChangelogTopics = [...stateStores.values()].map((stateStore) => {
      const name = stateStoreTopicName(applicationId, stateStore);
      const topicInfo = requireTopicInfo(topicInfoByName, name);
      return {
        ...topicInfo,
        partitions: 0,
        topicConfigs: keyValues(stateStore.logConfig),
      };
    });
    const repartitionSourceNames = unique(branches.flatMap(({ sourceTopics: topics }) => topics)
      .filter((topic) => repartitionTopicNames.has(topic)).map(physicalTopicName));
    const repartitionSourceTopics = repartitionSourceNames.map((name) => requireTopicInfo(topicInfoByName, name));
    const repartitionSinkTopics = unique(branches
      .filter((branch) => branch.internalSink === true && branch.sinkTopic !== null)
      .map((branch) => physicalTopicName(branch.sinkTopic!)));
    const copartitionGroups = createCopartitionGroups(
      topology,
      branches,
      sourceTopics,
      repartitionSourceNames,
      physicalTopicName,
    );
    return {
      subtopologyId: String(id),
      sourceTopics,
      sourceTopicRegex,
      stateChangelogTopics,
      repartitionSinkTopics,
      repartitionSourceTopics,
      copartitionGroups,
    };
  });
  return { epoch, subtopologies };
}

export function createKafkaStreamsGroupTaskIds(
  taskKeys: ReadonlySet<string>,
): readonly KafkaStreamsGroupTaskIds[] {
  const partitionsBySubtopology = new Map<string, number[]>();
  for (const taskKey of taskKeys) {
    const separator = taskKey.lastIndexOf('_');
    const subtopologyId = taskKey.slice(0, separator);
    const partition = Number(taskKey.slice(separator + 1));
    const partitions = partitionsBySubtopology.get(subtopologyId) ?? [];
    partitions.push(partition);
    partitionsBySubtopology.set(subtopologyId, partitions);
  }
  return [...partitionsBySubtopology.entries()]
    .sort(([left], [right]) => Number(left) - Number(right))
    .map(([subtopologyId, partitions]) => ({
      subtopologyId,
      partitions: partitions.sort((left, right) => left - right),
    }));
}

export function kafkaStreamsTaskKeys(tasks: readonly KafkaStreamsGroupTaskIds[] | null): Set<string> {
  return new Set((tasks ?? []).flatMap(({ subtopologyId, partitions }) =>
    partitions.map((partition) => `${subtopologyId}_${partition}`)));
}

export function createKafkaStreamsGroupTopologyDescription(
  topology: KafkaStreamsTopology,
  mapping: KafkaStreamsSubtopologyMapping,
  physicalTopicName: (topicName: string) => string,
): KafkaStreamsGroupTopologyDescription {
  let nextNodeId = 0;
  const subtopologies: KafkaStreamsGroupTopologyDescriptionSubtopology[] = mapping.groups.map(({ id, branchIndices }) => {
  const branches = branchIndices.flatMap((index) => {
    const branch = topology.branches[index];
    return branch === undefined ? [] : [branch];
  });
    const nodes = new Map<string, MutableNode>();
    const sourceName = nodeName('KSTREAM-SOURCE', nextNodeId++);
    nodes.set(sourceName, {
      name: sourceName,
      nodeType: 1,
      sourceTopics: unique(branches.flatMap(({ sourceTopics: topics }) => topics).map(physicalTopicName)),
      sinkTopic: null,
      stores: [],
      successors: new Set(),
    });
    const operationNodes = new Map<KafkaStreamsOperation, string>();
    const getOperationNode = (operation: KafkaStreamsOperation): string => {
      const existing = operationNodes.get(operation);
      if (existing !== undefined) {
        return existing;
      }
      const name = nodeName(operationPrefix(operation), nextNodeId++);
      operationNodes.set(operation, name);
      nodes.set(name, {
        name,
        nodeType: 2,
        sourceTopics: [],
        sinkTopic: null,
        stores: [...new Set(stateStoresForOperation(operation).map(({ name: storeName }) => storeName))],
        successors: new Set(),
      });
      return name;
    };
    for (const branch of branches) {
      let previousName = sourceName;
      for (const operation of branch.operations) {
        const currentName = getOperationNode(operation);
        nodes.get(previousName)!.successors.add(currentName);
        previousName = currentName;
      }
      if (branch.sinkTopic !== null || branch.sinkTopicExtractor !== undefined) {
        const sinkName = nodeName('KSTREAM-SINK', nextNodeId++);
        nodes.set(sinkName, {
          name: sinkName,
          nodeType: 3,
          sourceTopics: [],
          sinkTopic: branch.sinkTopic === null ? null : physicalTopicName(branch.sinkTopic),
          stores: [],
          successors: new Set(),
        });
        nodes.get(previousName)!.successors.add(sinkName);
      }
    }
    return {
      subtopologyId: String(id),
      nodes: [...nodes.values()].map(freezeNode),
    };
  });
  const globalStores: KafkaStreamsGroupTopologyDescriptionGlobalStore[] =
    (topology.globalStores ?? []).map((store) => {
      const sourceName = nodeName('KTABLE-SOURCE', nextNodeId++);
      const processorName = nodeName('KTABLE-PROCESSOR', nextNodeId++);
      return {
        source: {
          name: sourceName,
          nodeType: 1,
          sourceTopics: [physicalTopicName(store.sourceTopic)],
          sinkTopic: null,
          stores: [],
          successors: [processorName],
        },
        processor: {
          name: processorName,
          nodeType: 2,
          sourceTopics: [],
          sinkTopic: null,
          stores: [store.name],
          successors: [],
        },
      };
    });
  return { subtopologies, globalStores };
}

export function topologyEpochForExistingGroup(
  existingTopology: KafkaStreamsGroupDescribeTopology | null,
  nextTopology: KafkaStreamsGroupTopology,
): number {
  if (existingTopology === null) {
    return 0;
  }
  if (existingTopology.subtopologies !== null && sameDescribedTopology(existingTopology, nextTopology)) {
    return existingTopology.epoch;
  }
  return existingTopology.epoch + 1;
}

function createCopartitionGroups(
  topology: KafkaStreamsTopology,
  branches: KafkaStreamsTopology['branches'],
  sourceTopics: readonly string[],
  repartitionSourceTopics: readonly string[],
  physicalTopicName: (topicName: string) => string,
): readonly KafkaStreamsGroupCopartitionGroup[] {
  const branchNames = new Set(branches.flatMap(({ sourceTopics: topics }) => topics));
  return (topology.coPartitionGroups ?? []).flatMap((names) => {
    const localNames = names.filter((name) => branchNames.has(name));
    const sourceTopicIndexes: number[] = [];
    const repartitionIndexes: number[] = [];
    for (const name of localNames) {
      const physicalName = physicalTopicName(name);
      const sourceIndex = sourceTopics.indexOf(physicalName);
      if (sourceIndex >= 0) {
        sourceTopicIndexes.push(sourceIndex);
      }
      const repartitionIndex = repartitionSourceTopics.indexOf(physicalName);
      if (repartitionIndex >= 0) {
        repartitionIndexes.push(repartitionIndex);
      }
    }
    const uniqueSourceIndexes = [...new Set(sourceTopicIndexes)];
    const uniqueRepartitionIndexes = [...new Set(repartitionIndexes)];
    return uniqueSourceIndexes.length + uniqueRepartitionIndexes.length > 1
      ? [{
        sourceTopics: uniqueSourceIndexes,
        sourceTopicRegex: [],
        repartitionSourceTopics: uniqueRepartitionIndexes,
      }]
      : [];
  });
}

function sameDescribedTopology(
  left: KafkaStreamsGroupDescribeTopology,
  right: KafkaStreamsGroupTopology,
): boolean {
  const existingSubtopologies = left.subtopologies;
  if (existingSubtopologies === null) {
    return false;
  }
  const normalize = (subtopologies: readonly {
    readonly subtopologyId: string;
    readonly sourceTopics: readonly string[];
    readonly repartitionSinkTopics: readonly string[];
    readonly stateChangelogTopics: readonly KafkaStreamsGroupTopicInfo[];
    readonly repartitionSourceTopics: readonly KafkaStreamsGroupTopicInfo[];
  }[]) => JSON.stringify([...subtopologies].map((subtopology) => ({
    subtopologyId: subtopology.subtopologyId,
    sourceTopics: [...subtopology.sourceTopics].sort(),
    repartitionSinkTopics: [...subtopology.repartitionSinkTopics].sort(),
    stateChangelogTopics: sortTopicInfo(subtopology.stateChangelogTopics)
      .map((topic) => ({ ...topic, partitions: 0 })),
    repartitionSourceTopics: sortTopicInfo(subtopology.repartitionSourceTopics),
  })).sort((a, b) => a.subtopologyId.localeCompare(b.subtopologyId)));
  return normalize(existingSubtopologies) === normalize(right.subtopologies);
}

function sortTopicInfo(topics: readonly KafkaStreamsGroupTopicInfo[]): readonly KafkaStreamsGroupTopicInfo[] {
  return [...topics].map((topic) => ({
    ...topic,
    topicConfigs: [...topic.topicConfigs].sort((left, right) => left.key.localeCompare(right.key)),
  })).sort((left, right) => left.name.localeCompare(right.name));
}

function requireTopicInfo(
  topicInfoByName: ReadonlyMap<string, KafkaStreamsGroupTopicInfo>,
  topicName: string,
): KafkaStreamsGroupTopicInfo {
  const topicInfo = topicInfoByName.get(topicName);
  if (topicInfo === undefined) {
    throw new KafkaProtocolError(`Kafka Streams group topology is missing metadata for internal topic ${topicName}`);
  }
  return topicInfo;
}

function keyValues(config: Readonly<Record<string, string>> | undefined): readonly KafkaStreamsGroupKeyValue[] {
  return Object.entries(config ?? {})
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([key, value]) => ({ key, value }));
}

function unique(values: readonly string[]): string[] {
  return [...new Set(values)];
}

interface MutableNode {
  readonly name: string;
  readonly nodeType: number;
  readonly sourceTopics: readonly string[];
  readonly sinkTopic: string | null;
  readonly stores: readonly string[];
  readonly successors: Set<string>;
}

function freezeNode(node: MutableNode): KafkaStreamsGroupTopologyDescriptionNode {
  return {
    name: node.name,
    nodeType: node.nodeType,
    sourceTopics: node.sourceTopics,
    sinkTopic: node.sinkTopic,
    stores: node.stores,
    successors: [...node.successors],
  };
}

function nodeName(prefix: string, id: number): string {
  return `${prefix}-${String(id).padStart(10, '0')}`;
}

function operationPrefix(operation: KafkaStreamsOperation): string {
  switch (operation.kind) {
    case 'map': return 'KSTREAM-MAP';
    case 'flat-map': return 'KSTREAM-FLATMAP';
    case 'filter': return 'KSTREAM-FILTER';
    case 'branch': return 'KSTREAM-BRANCH';
    case 'peek': return 'KSTREAM-PEEK';
    case 'foreach': return 'KSTREAM-FOREACH';
    case 'aggregate': return 'KSTREAM-AGGREGATE';
    case 'windowed-aggregate': return 'KSTREAM-WINDOWED-AGGREGATE';
    case 'table-update': return 'KTABLE-TOSTREAM';
    case 'table-transform': return 'KTABLE-TRANSFORM';
    case 'table-group-by': return 'KTABLE-GROUPBY';
    case 'table-group-aggregate': return 'KTABLE-AGGREGATE';
    case 'table-join': return 'KSTREAM-TABLE-JOIN';
    case 'global-table-join': return 'KSTREAM-GLOBALTABLE-JOIN';
    case 'table-table-join': return 'KTABLE-JOIN';
    case 'stream-stream-join': return 'KSTREAM-JOIN';
    default: return 'KSTREAM-PROCESSOR';
  }
}

function sameStringSet(left: ReadonlySet<string>, right: ReadonlySet<string>): boolean {
  return left.size === right.size && [...left].every((value) => right.has(value));
}

function sameKafkaConsumerPartitionSet(
  left: readonly KafkaConsumerPartition[],
  right: readonly KafkaConsumerPartition[],
): boolean {
  if (left.length !== right.length) {
    return false;
  }
  const rightKeys = new Set(right.map(({ topic, partition }) => `${topic}\u0000${partition}`));
  return left.every(({ topic, partition }) => rightKeys.has(`${topic}\u0000${partition}`));
}

export function waitForKafkaStreamsGroupInterval(intervalMs: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener('abort', finish);
      resolve();
    };
    const timer = setTimeout(finish, Math.max(1, intervalMs));
    signal.addEventListener('abort', finish, { once: true });
  });
}

function addPatternTopics(
  taskTopics: Set<string>,
  listedTopics: readonly { readonly name: string | null }[],
  internalPhysicalTopicNames: ReadonlySet<string>,
  patternBranch: KafkaStreamsPatternBranch,
): void {
  for (const topic of listedTopics) {
    if (topic.name === null || internalPhysicalTopicNames.has(topic.name) ||
      !patternBranch.matchers.some((matcher) => matcher.matches(topic.name!))) {
      continue;
    }
    taskTopics.add(topic.name);
  }
}
