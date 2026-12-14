import { KafkaProtocolError } from '../errors.js';
import type { KafkaClient } from '../client/kafka-client.js';
import type { KafkaStreamsSensor, KafkaStreamsMetricsRegistry } from './streams-metrics.js';
import type { KafkaStreamsTopology, KafkaStreamsTopologyBranch } from './streams-builder.js';
import type {
  KafkaStreamsSubtopologyMapping,
  KafkaStreamsTaskAssignmentMembership,
} from './streams-group-runtime.js';
import type { KafkaStreamsPatternBranch } from './streams-pattern.js';
import type { KafkaStreamsClassicGroupMembership } from './streams-classic-assignor.js';
import type { KafkaStreamsThreadState } from './streams-thread-runtime.js';
import { groupKafkaStreamsTasksByLane } from './streams-processing-lanes.js';
import { kafkaStreamsClassicTaskIdsForAssignment } from './streams-classic-assignor.js';
import { createKafkaStreamsGroupTopologyDescription } from './streams-group-runtime.js';

interface KafkaStreamsTaskMetricsOptions {
  readonly registry: KafkaStreamsMetricsRegistry;
  readonly clientId: string;
  readonly topology: KafkaStreamsTopology;
  readonly mapping: KafkaStreamsSubtopologyMapping;
  readonly topicPatternBranches: readonly KafkaStreamsPatternBranch[];
  readonly internalPhysicalTopicNames: ReadonlySet<string>;
  readonly getConsumers: () => readonly ReturnType<KafkaClient['consumer']>[];
  readonly getMembership: () => KafkaStreamsTaskAssignmentMembership | undefined;
  readonly getClassicMembership: () => KafkaStreamsClassicGroupMembership | undefined;
  readonly physicalTopicName: (topicName: string) => string;
}

interface KafkaStreamsTaskMetrics {
  readonly processLatency: KafkaStreamsSensor;
  readonly processRecords: KafkaStreamsSensor;
  readonly processRatio: KafkaStreamsSensor;
  readonly punctuateLatency: KafkaStreamsSensor;
  readonly punctuateCalls: KafkaStreamsSensor;
  readonly recordLateness: KafkaStreamsSensor;
  readonly activeBufferCount: KafkaStreamsSensor;
  readonly restoreRecords: KafkaStreamsSensor;
  readonly restoreRemainingRecords: KafkaStreamsSensor;
  readonly sourceNodeRecords: KafkaStreamsSensor;
  activeBufferedRecordCount: number;
}

interface KafkaStreamsStandbyTaskMetrics {
  readonly updateRecords: KafkaStreamsSensor;
}

interface KafkaStreamsThreadMetrics {
  readonly created: KafkaStreamsSensor;
  readonly closed: KafkaStreamsSensor;
  readonly punctuate: KafkaStreamsSensor;
}

export class KafkaStreamsTaskMetricsRuntime {
  private readonly taskMetricsByThread = new Map<number, Map<string, KafkaStreamsTaskMetrics>>();
  private readonly standbyTaskMetricsByThread = new Map<number, Map<string, KafkaStreamsStandbyTaskMetrics>>();
  private readonly processTimesByThread = new Map<number, Map<string, number>>();
  private readonly threadMetricsByThread = new Map<number, KafkaStreamsThreadMetrics>();
  private readonly latestStreamTimesByTask = new Map<string, bigint>();
  private readonly subtopologyIdsByBranch = new Map<KafkaStreamsTopologyBranch, number>();
  private readonly sourceNodeIdsBySubtopology = new Map<string, string>();

  constructor(private readonly options: KafkaStreamsTaskMetricsOptions) {
    for (const subtopology of createKafkaStreamsGroupTopologyDescription(
      options.topology,
      options.mapping,
      options.physicalTopicName,
    ).subtopologies) {
      const sourceNode = subtopology.nodes.find(({ nodeType }) => nodeType === 1);
      if (sourceNode !== undefined) {
        this.sourceNodeIdsBySubtopology.set(subtopology.subtopologyId, sourceNode.name);
      }
    }
    for (const [branchIndex, branch] of options.topology.branches.entries()) {
      const subtopologyId = options.mapping.branchIds[branchIndex];
      if (subtopologyId !== undefined) {
        this.subtopologyIdsByBranch.set(branch, subtopologyId);
      }
    }
  }

  taskIdForBranch(branch: KafkaStreamsTopologyBranch, partition: number): string {
    const subtopologyId = this.subtopologyIdsByBranch.get(branch);
    if (subtopologyId === undefined) {
      throw new KafkaProtocolError('Kafka Streams source branch is missing its subtopology task mapping');
    }
    return `${subtopologyId}_${partition}`;
  }

  syncAssignments(): void {
    const consumers = this.options.getConsumers();
    if (consumers.length === 0) {
      this.latestStreamTimesByTask.clear();
      return;
    }
    const membership = this.options.getMembership();
    const classicMembership = this.options.getClassicMembership();
    const tasksByThread = membership === undefined || classicMembership !== undefined
      ? undefined
      : new Map(groupKafkaStreamsTasksByLane(consumers.length, {
        active: membership.activeTasks,
        standby: membership.standbyTasks,
        warmup: membership.warmupTasks,
      }).map((lane) => [lane.laneIndex, lane]));
    const assignedTaskIds = new Set<string>();
    for (const [threadIndex, consumer] of consumers.entries()) {
      const lane = tasksByThread?.get(threadIndex);
      const taskIds = new Set(classicMembership?.activeTasksForThread(threadIndex) ??
        lane?.activeTaskIds ?? (membership === undefined
        ? kafkaStreamsClassicTaskIdsForAssignment({
          assignment: consumer.assignment,
          topology: this.options.topology,
          mapping: this.options.mapping,
          topicPatternBranches: this.options.topicPatternBranches,
          internalPhysicalTopicNames: this.options.internalPhysicalTopicNames,
          physicalTopicName: this.options.physicalTopicName,
        })
        : []));
      const standbyTaskIds = new Set(classicMembership?.standbyTasksForThread(threadIndex) ?? [
        ...(lane?.standbyTaskIds ?? []),
        ...(lane?.warmupTaskIds ?? []),
      ]);
      for (const taskId of taskIds) {
        assignedTaskIds.add(taskId);
      }
      this.syncThreadTasks(threadIndex, taskIds);
      this.syncThreadStandbyTasks(threadIndex, standbyTaskIds);
    }
    for (const taskId of this.latestStreamTimesByTask.keys()) {
      if (!assignedTaskIds.has(taskId)) {
        this.latestStreamTimesByTask.delete(taskId);
      }
    }
  }

  setThreadState(threadIndex: number, state: KafkaStreamsThreadState): void {
    if (state === 'DEAD') {
      this.syncThreadTasks(threadIndex, []);
      this.syncThreadStandbyTasks(threadIndex, []);
    }
  }

  recordTaskRestoration(taskId: string, recordCount: bigint): void {
    const count = this.metricRecordCount(recordCount, taskId, 'restore');
    const taskMetrics = [...this.taskMetricsByThread.values()]
      .map((metricsByTask) => metricsByTask.get(taskId))
      .find((metrics) => metrics !== undefined);
    if (taskMetrics === undefined) {
      throw new KafkaProtocolError(`Kafka Streams active task ${taskId} metrics are not registered for restoration`);
    }
    taskMetrics.restoreRecords.record(count);
  }

  recordTaskRestoreOffsetProgress(taskId: string, offsetSlotsDelta: bigint): void {
    const offsetSlots = Number(offsetSlotsDelta);
    if (!Number.isFinite(offsetSlots)) {
      throw new KafkaProtocolError(`Kafka Streams task ${taskId} restore offset progress exceeds metric range`);
    }
    const taskMetrics = [...this.taskMetricsByThread.values()]
      .map((metricsByTask) => metricsByTask.get(taskId))
      .find((metrics) => metrics !== undefined);
    if (taskMetrics === undefined) {
      throw new KafkaProtocolError(`Kafka Streams active task ${taskId} metrics are not registered for restoration`);
    }
    taskMetrics.restoreRemainingRecords.record(offsetSlots);
  }

  recordTaskUpdate(taskId: string, recordCount: bigint): void {
    const count = this.metricRecordCount(recordCount, taskId, 'update');
    const taskMetrics = [...this.standbyTaskMetricsByThread.values()]
      .map((metricsByTask) => metricsByTask.get(taskId))
      .find((metrics) => metrics !== undefined);
    if (taskMetrics === undefined) {
      throw new KafkaProtocolError(`Kafka Streams standby task ${taskId} metrics are not registered for updates`);
    }
    taskMetrics.updateRecords.record(count);
  }

  async measureProcessBatch<Result>(threadIndex: number, operation: () => Promise<Result>): Promise<Result> {
    if (this.processTimesByThread.has(threadIndex)) {
      throw new KafkaProtocolError(`Kafka Streams thread ${threadIndex + 1} is already measuring task process time`);
    }
    this.processTimesByThread.set(threadIndex, new Map());
    try {
      return await operation();
    } finally {
      const taskProcessTimes = this.processTimesByThread.get(threadIndex);
      this.processTimesByThread.delete(threadIndex);
      if (taskProcessTimes !== undefined) {
        const totalProcessTime = [...taskProcessTimes.values()].reduce((total, duration) => total + duration, 0);
        if (totalProcessTime > 0) {
          for (const [taskId, metrics] of this.taskMetricsByThread.get(threadIndex) ?? []) {
            metrics.processRatio.record((taskProcessTimes.get(taskId) ?? 0) / totalProcessTime);
          }
        }
      }
    }
  }

  recordSourceNodeProcess(threadIndex: number, taskId: string): void {
    const sourceNodeRecords = this.taskMetricsByThread.get(threadIndex)?.get(taskId)?.sourceNodeRecords;
    if (sourceNodeRecords === undefined) {
      throw new KafkaProtocolError(`Kafka Streams task ${taskId} metrics are not registered on thread ${threadIndex + 1}`);
    }
    sourceNodeRecords.record(1);
  }

  recordTaskPunctuation(threadIndex: number, taskId: string, durationNanoseconds: number): void {
    if (!Number.isSafeInteger(durationNanoseconds) || durationNanoseconds < 0) {
      throw new KafkaProtocolError('Kafka Streams task punctuation latency must be a non-negative safe integer');
    }
    const taskMetrics = this.taskMetricsByThread.get(threadIndex)?.get(taskId);
    if (taskMetrics === undefined) {
      throw new KafkaProtocolError(`Kafka Streams task ${taskId} metrics are not registered on thread ${threadIndex + 1}`);
    }
    taskMetrics.punctuateLatency.record(durationNanoseconds);
    taskMetrics.punctuateCalls.record();
    this.threadMetricsFor(threadIndex).punctuate.record(durationNanoseconds / 1_000_000);
  }

  recordTaskRecordLateness(
    threadIndex: number,
    taskId: string,
    streamTimeMs: bigint,
    recordTimestampMs: bigint,
  ): void {
    const taskMetrics = this.taskMetricsByThread.get(threadIndex)?.get(taskId);
    if (taskMetrics === undefined) {
      throw new KafkaProtocolError(`Kafka Streams task ${taskId} metrics are not registered on thread ${threadIndex + 1}`);
    }
    const previousStreamTimeMs = this.latestStreamTimesByTask.get(taskId);
    const latestStreamTimeMs = previousStreamTimeMs === undefined || streamTimeMs > previousStreamTimeMs
      ? streamTimeMs
      : previousStreamTimeMs;
    this.latestStreamTimesByTask.set(taskId, latestStreamTimeMs);
    const latenessMs = latestStreamTimeMs > recordTimestampMs ? latestStreamTimeMs - recordTimestampMs : 0n;
    taskMetrics.recordLateness.record(Number(latenessMs));
  }

  beginRecordBatch(threadIndex: number, taskIdsByRecord: Iterable<Iterable<string>>): void {
    const bufferedRecordsByTask = new Map<string, number>();
    for (const taskIds of taskIdsByRecord) {
      for (const taskId of new Set(taskIds)) {
        bufferedRecordsByTask.set(taskId, (bufferedRecordsByTask.get(taskId) ?? 0) + 1);
      }
    }
    const metricsByTask = this.taskMetricsByThread.get(threadIndex);
    for (const taskId of bufferedRecordsByTask.keys()) {
      if (metricsByTask?.has(taskId) !== true) {
        throw new KafkaProtocolError(
          `Kafka Streams task ${taskId} metrics are not registered on thread ${threadIndex + 1}`,
        );
      }
    }
    for (const [taskId, metrics] of metricsByTask ?? []) {
      const count = bufferedRecordsByTask.get(taskId) ?? 0;
      metrics.activeBufferedRecordCount = count;
      metrics.activeBufferCount.record(count);
    }
  }

  syncThreadTasks(threadIndex: number, taskIds: Iterable<string>): void {
    if (!Number.isSafeInteger(threadIndex) || threadIndex < 0) {
      throw new KafkaProtocolError('Kafka Streams task metrics require a non-negative thread index');
    }
    const activeTaskIds = new Set(taskIds);
    const threadMetricsForThread = this.threadMetricsFor(threadIndex);
    let threadMetrics = this.taskMetricsByThread.get(threadIndex);
    if (threadMetrics === undefined) {
      threadMetrics = new Map();
      this.taskMetricsByThread.set(threadIndex, threadMetrics);
    }
    let closedCount = 0;
    for (const [taskId, metrics] of threadMetrics) {
      if (!activeTaskIds.has(taskId)) {
        this.options.registry.removeSensor(metrics.processLatency);
        this.options.registry.removeSensor(metrics.processRecords);
        this.options.registry.removeSensor(metrics.processRatio);
        this.options.registry.removeSensor(metrics.punctuateLatency);
        this.options.registry.removeSensor(metrics.punctuateCalls);
        this.options.registry.removeSensor(metrics.recordLateness);
        this.options.registry.removeSensor(metrics.activeBufferCount);
        this.options.registry.removeSensor(metrics.restoreRecords);
        this.options.registry.removeSensor(metrics.restoreRemainingRecords);
        this.options.registry.removeSensor(metrics.sourceNodeRecords);
        threadMetrics.delete(taskId);
        closedCount += 1;
      }
    }
    let createdCount = 0;
    for (const taskId of activeTaskIds) {
      if (!threadMetrics.has(taskId)) {
        threadMetrics.set(taskId, this.registerTaskMetrics(threadIndex, taskId));
        createdCount += 1;
      }
    }
    if (createdCount > 0 || closedCount > 0) {
      if (createdCount > 0) {
        threadMetricsForThread.created.record(createdCount);
      }
      if (closedCount > 0) {
        threadMetricsForThread.closed.record(closedCount);
      }
    }
    if (threadMetrics.size === 0) {
      this.taskMetricsByThread.delete(threadIndex);
    }
  }

  async measureTaskRecord<Result>(
    threadIndex: number,
    taskIds: Iterable<string>,
    operation: (
      measureBranch: <Value>(taskId: string, action: () => Promise<Value>) => Promise<Value>,
    ) => Promise<Result>,
  ): Promise<Result> {
    const taskDurations = new Map([...new Set(taskIds)].map((taskId) => [taskId, 0]));
    const measureBranch = async <Value>(taskId: string, action: () => Promise<Value>): Promise<Value> => {
      if (!taskDurations.has(taskId)) {
        throw new KafkaProtocolError(`Kafka Streams task ${taskId} is not part of the current source record`);
      }
      const startedAt = process.hrtime.bigint();
      try {
        return await action();
      } finally {
        const elapsedNanoseconds = Number(process.hrtime.bigint() - startedAt);
        taskDurations.set(taskId, taskDurations.get(taskId)! + elapsedNanoseconds);
      }
    };
    let completed = false;
    try {
      const result = await operation(measureBranch);
      completed = true;
      return result;
    } finally {
      for (const [taskId, durationNanoseconds] of taskDurations) {
        this.recordTaskProcessing(threadIndex, taskId, durationNanoseconds, completed ? 1 : 0);
      }
    }
  }

  private recordTaskProcessing(
    threadIndex: number,
    taskId: string,
    durationNanoseconds: number,
    recordCount: number,
  ): void {
    if (!Number.isSafeInteger(durationNanoseconds) || durationNanoseconds < 0 ||
      !Number.isSafeInteger(recordCount) || recordCount < 0) {
      throw new KafkaProtocolError('Kafka Streams task metrics require non-negative safe integer values');
    }
    const metrics = this.taskMetricsByThread.get(threadIndex)?.get(taskId);
    if (metrics === undefined) {
      throw new KafkaProtocolError(`Kafka Streams task ${taskId} metrics are not registered on thread ${threadIndex + 1}`);
    }
    if (recordCount > metrics.activeBufferedRecordCount) {
      throw new KafkaProtocolError(`Kafka Streams task ${taskId} active buffer count would become negative`);
    }
    metrics.processLatency.record(durationNanoseconds);
    metrics.processRecords.record(recordCount);
    const processTimes = this.processTimesByThread.get(threadIndex);
    if (processTimes !== undefined) {
      processTimes.set(taskId, (processTimes.get(taskId) ?? 0) + durationNanoseconds);
    }
    if (recordCount > 0) {
      metrics.activeBufferedRecordCount -= recordCount;
      metrics.activeBufferCount.record(metrics.activeBufferedRecordCount);
    }
  }

  private metricRecordCount(recordCount: bigint, taskId: string, operation: string): number {
    if (recordCount < 0n || recordCount > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new KafkaProtocolError(`Kafka Streams task ${taskId} ${operation} record count exceeds metric precision`);
    }
    return Number(recordCount);
  }

  private syncThreadStandbyTasks(threadIndex: number, taskIds: Iterable<string>): void {
    const assignedTaskIds = new Set(taskIds);
    let standbyMetricsByTask = this.standbyTaskMetricsByThread.get(threadIndex);
    if (standbyMetricsByTask === undefined) {
      standbyMetricsByTask = new Map();
      this.standbyTaskMetricsByThread.set(threadIndex, standbyMetricsByTask);
    }
    for (const [taskId, metrics] of standbyMetricsByTask) {
      if (!assignedTaskIds.has(taskId)) {
        this.options.registry.removeSensor(metrics.updateRecords);
        standbyMetricsByTask.delete(taskId);
      }
    }
    const threadId = `${this.options.clientId}-StreamThread-${threadIndex + 1}`;
    for (const taskId of assignedTaskIds) {
      if (!standbyMetricsByTask.has(taskId)) {
        standbyMetricsByTask.set(taskId, {
          updateRecords: this.options.registry.addWeightedRateTotalSensor(
            'task', taskId, 'update', 'DEBUG', 'thread-id', threadId,
          ),
        });
      }
    }
    if (standbyMetricsByTask.size === 0) {
      this.standbyTaskMetricsByThread.delete(threadIndex);
    }
  }

  private registerTaskMetrics(threadIndex: number, taskId: string): KafkaStreamsTaskMetrics {
    const threadId = `${this.options.clientId}-StreamThread-${threadIndex + 1}`;
    const subtopologyId = taskId.slice(0, taskId.lastIndexOf('_'));
    const sourceNodeId = this.sourceNodeIdsBySubtopology.get(subtopologyId);
    if (sourceNodeId === undefined) {
      throw new KafkaProtocolError(`Kafka Streams task ${taskId} has no source processor node`);
    }
    return {
      processLatency: this.options.registry.addNanosecondLatencySensor(
        'task', taskId, 'process', 'DEBUG', 'thread-id', threadId,
      ),
      processRecords: this.options.registry.addWeightedRateTotalSensor(
        'task', taskId, 'process', 'DEBUG', 'thread-id', threadId,
      ),
      processRatio: this.options.registry.addValueSensor(
        'task', taskId, 'active-process-ratio', 'INFO',
        'The fraction of time the stream thread spent processing this task among all assigned active tasks',
        'thread-id', threadId,
      ),
      punctuateLatency: this.options.registry.addNanosecondLatencySensor(
        'task', taskId, 'punctuate', 'DEBUG', 'thread-id', threadId,
      ),
      punctuateCalls: this.options.registry.addRateTotalSensor(
        'task', taskId, 'punctuate', 'DEBUG', 'thread-id', threadId,
      ),
      recordLateness: this.options.registry.addAverageMaxSensor(
        'task', taskId, 'record-lateness', 'DEBUG', 'record lateness in milliseconds', 'thread-id', threadId,
      ),
      activeBufferCount: this.options.registry.addValueSensor(
        'task', taskId, 'active-buffer-count', 'DEBUG',
        'The count of buffered records polled from the consumer and not yet processed for this active task',
        'thread-id', threadId,
      ),
      restoreRecords: this.options.registry.addWeightedRateTotalSensor(
        'task', taskId, 'restore', 'DEBUG', 'thread-id', threadId,
      ),
      restoreRemainingRecords: this.options.registry.addSumSensor(
        'task', taskId, 'restore-remaining-records-total', 'INFO',
        'The total number of records remaining to be restored', 'thread-id', threadId,
      ),
      activeBufferedRecordCount: 0,
      sourceNodeRecords: this.options.registry.addWeightedRateTotalSensor(
        'processor-node', sourceNodeId, 'process', 'DEBUG', 'thread-id', threadId, 'task-id', taskId,
      ),
    };
  }

  private threadMetricsFor(threadIndex: number): KafkaStreamsThreadMetrics {
    const existing = this.threadMetricsByThread.get(threadIndex);
    if (existing !== undefined) {
      return existing;
    }
    const threadId = `${this.options.clientId}-StreamThread-${threadIndex + 1}`;
    const sensors = {
      created: this.options.registry.addWeightedRateTotalSensor('thread', threadId, 'task-created', 'INFO'),
      closed: this.options.registry.addWeightedRateTotalSensor('thread', threadId, 'task-closed', 'INFO'),
      punctuate: this.options.registry.addLatencyRateTotalSensor('thread', threadId, 'punctuate', 'INFO'),
    };
    this.threadMetricsByThread.set(threadIndex, sensors);
    return sensors;
  }
}
