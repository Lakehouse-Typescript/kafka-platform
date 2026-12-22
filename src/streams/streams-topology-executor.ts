import { KafkaProtocolError } from '../errors.js';
import { appendArray } from '../utils/array.js';
import type { KafkaConsumerPartition, KafkaConsumerRecord } from '../client/kafka-consumer.js';
import type {
  KafkaStreamsRepartitionTopic,
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
  KafkaStreamsTopology,
  KafkaStreamsTopologyBranch,
} from './streams-builder.js';
import { processKafkaStreamsAggregate } from './streams-aggregate-runtime.js';
import { processKafkaStreamsStatelessOperation } from './streams-stateless-runtime.js';
import { serializeKafkaStreamsBranchSink } from './streams-sink-runtime.js';
import type { KafkaStreamsGlobalStoreRuntime } from './streams-global-store-runtime.js';
import { KafkaStreamsTableJoinRuntime } from './streams-table-join-runtime.js';
import { KafkaStreamsWindowedAggregateProcessor } from './streams-windowed-aggregate-runtime.js';
import { KafkaStreamsTableGroupByProcessor } from './streams-table-groupby-runtime.js';
import type { KafkaStreamsProcessorPunctuationResult, KafkaStreamsProcessorRuntime } from './streams-processor-runtime.js';
import type { KafkaStreamsTaskMetricsRuntime } from './streams-task-metrics-runtime.js';
import type { KafkaStreamsStateStorePositionTracker } from './streams-query-runtime.js';
import type { KafkaStreamsWindowJoinBatch, KafkaStreamsWindowJoinProcessor, KafkaStreamsWindowJoinStoredValue } from './streams-window-join-runtime.js';

export interface KafkaStreamsTopologyExecutorOptions {
  readonly applicationId: string;
  readonly topology: KafkaStreamsTopology;
  readonly stateValues: Map<string, Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>>;
  readonly processorRuntime: KafkaStreamsProcessorRuntime;
  readonly stateStorePositionTracker: KafkaStreamsStateStorePositionTracker;
  readonly globalStoreRuntime: KafkaStreamsGlobalStoreRuntime;
  readonly windowJoinProcessor: KafkaStreamsWindowJoinProcessor;
  readonly repartitionTopics: readonly KafkaStreamsRepartitionTopic[];
  readonly repartitionPartitionCounts: ReadonlyMap<string, number>;
  readonly physicalTopicName: (topicName: string) => string;
  readonly sinkPartitionCount: (topicName: string) => Promise<number>;
  readonly isInternalTopic: (topicName: string) => boolean;
}

export interface KafkaStreamsSourceBranchProcessingOptions {
  readonly source: KafkaConsumerRecord;
  readonly sourceBranches: ReadonlySet<KafkaStreamsTopologyBranch>;
  readonly context: KafkaStreamsRecordContext;
  readonly threadIndex: number;
  readonly assignment: readonly KafkaConsumerPartition[];
  readonly isBranchTaskActive: (branch: KafkaStreamsTopologyBranch, partition: number) => boolean;
  readonly taskMetrics: KafkaStreamsTaskMetricsRuntime;
  readonly outputBatches: Map<string, KafkaStreamsWindowJoinBatch>;
  readonly onDeserializationError?: (cause: unknown, source: KafkaConsumerRecord) => 'CONTINUE' | 'FAIL';
  readonly onRecordDeserialized?: () => void;
}

export class KafkaStreamsTopologyExecutor {
  private readonly tableGroupByProcessor = new KafkaStreamsTableGroupByProcessor();
  private readonly windowedAggregateProcessor = new KafkaStreamsWindowedAggregateProcessor();
  private readonly tableJoinRuntime: KafkaStreamsTableJoinRuntime;

  constructor(private readonly options: KafkaStreamsTopologyExecutorOptions) {
    this.tableJoinRuntime = new KafkaStreamsTableJoinRuntime({
      applicationId: options.applicationId,
      stateValues: options.stateValues,
      globalStoreRuntime: options.globalStoreRuntime,
      physicalTopicName: options.physicalTopicName,
    });
  }

  async processBranch(
    branch: KafkaStreamsTopologyBranch,
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    operationResults: Map<object, readonly KafkaStreamsRecord<unknown, unknown>[]>,
    branchResults: Map<object, readonly number[]>,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
    threadIndex: number,
    deserialized?: KafkaStreamsRecord<unknown, unknown>,
  ): Promise<readonly KafkaStreamsWindowJoinBatch[]> {
    const messages: KafkaStreamsRecord<unknown, unknown>[] = [deserialized ?? this.deserializeSource(branch, source, context)];
    return this.processBranchMessages(
      branch,
      messages,
      source,
      context,
      operationResults,
      branchResults,
      outputBatches,
      0,
      threadIndex,
    );
  }

  private deserializeSource(
    branch: KafkaStreamsTopologyBranch,
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
  ): KafkaStreamsRecord<unknown, unknown> {
    return {
      key: branch.sourceKeySerde.deserialize(source.key, source.headers),
      value: branch.sourceValueSerde.deserialize(source.value, source.headers),
      timestamp: source.timestamp,
      headers: source.headers,
      recordContext: context,
    };
  }

  async processSourceBranches(options: KafkaStreamsSourceBranchProcessingOptions): Promise<void> {
    const { source, context, outputBatches } = options;
    const activeBranches = [...options.sourceBranches].filter((branch) =>
      options.isBranchTaskActive(branch, source.partition));
    const deserialized = new Map<KafkaStreamsTopologyBranch, KafkaStreamsRecord<unknown, unknown>>();
    try {
      for (const branch of activeBranches) {
        deserialized.set(branch, this.deserializeSource(branch, source, context));
      }
    } catch (cause) {
      const response = options.onDeserializationError?.(cause, source) ?? 'FAIL';
      if (response === 'CONTINUE') {
        return;
      }
      if (response !== 'FAIL') {
        throw new KafkaProtocolError('Kafka Streams deserialization exception handler returned an unsupported response');
      }
      throw cause;
    }
    options.onRecordDeserialized?.();
    const taskIds = new Set(activeBranches.map((branch) =>
      options.taskMetrics.taskIdForBranch(branch, source.partition)));
    for (const taskId of taskIds) {
      options.taskMetrics.recordSourceNodeProcess(options.threadIndex, taskId);
      options.taskMetrics.recordTaskRecordLateness(
        options.threadIndex,
        taskId,
        this.options.processorRuntime.getTaskStreamTime(taskId) ?? source.timestamp,
        source.timestamp,
      );
    }
    const operationResults = new Map<object, readonly KafkaStreamsRecord<unknown, unknown>[]>();
    const branchResults = new Map<object, readonly number[]>();
    await options.taskMetrics.measureTaskRecord(options.threadIndex, taskIds, async (measureBranch) => {
      for (const branch of activeBranches) {
        const taskId = options.taskMetrics.taskIdForBranch(branch, source.partition);
        const outputs = await measureBranch(taskId, () => this.processBranch(
          branch,
          source,
          context,
          operationResults,
          branchResults,
          outputBatches,
          options.threadIndex,
          deserialized.get(branch),
        ));
        for (const output of outputs) {
          const batch = outputBatches.get(output.topic) ?? { topic: output.topic, messages: [] };
          appendArray(batch.messages, output.messages);
          outputBatches.set(output.topic, batch);
        }
      }
      await this.options.processorRuntime.punctuatePendingStreamTime(
        source.partition, source, outputBatches, options.threadIndex,
      );
      await this.options.processorRuntime.processPendingStreamTimePunctuations((result) =>
        this.processPunctuationResult(result, outputBatches, options.threadIndex), options.assignment);
    });
  }

  async processPunctuationResult(
    result: KafkaStreamsProcessorPunctuationResult,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
    threadIndex: number,
  ): Promise<void> {
    const operationResults = new Map<object, readonly KafkaStreamsRecord<unknown, unknown>[]>([
      [result.operation, result.records],
    ]);
    const branchResults = new Map<object, readonly number[]>();
    for (const branch of this.options.topology.branches) {
      const operationIndex = branch.operations.indexOf(result.operation);
      if (operationIndex < 0 || result.records.length === 0) {
        continue;
      }
      const source: KafkaConsumerRecord = result.source ?? {
        topic: this.options.physicalTopicName(branch.sourceTopics[0]!),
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
        threadIndex,
      );
      for (const output of outputs) {
        const batch = outputBatches.get(output.topic) ?? { topic: output.topic, messages: [] };
        appendArray(batch.messages, output.messages);
        outputBatches.set(output.topic, batch);
      }
    }
  }

  private async processBranchMessages(
    branch: KafkaStreamsTopologyBranch,
    initialMessages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    operationResults: Map<object, readonly KafkaStreamsRecord<unknown, unknown>[]>,
    branchResults: Map<object, readonly number[]>,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
    startIndex: number,
    threadIndex: number,
  ): Promise<readonly KafkaStreamsWindowJoinBatch[]> {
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
          appendArray(processorMessages, await this.options.processorRuntime.process(
            operation,
            [message],
            source,
            outputBatches,
            threadIndex,
            context !== null,
          ));
        }
        messages = processorMessages;
        operationResults.set(operation, messages);
        if (context !== null) {
          this.options.stateStorePositionTracker.advance(operation, source);
        }
        continue;
      }
      const tableMessages = await this.tableGroupByProcessor.process(
        operation,
        messages,
        source,
        context,
        outputBatches,
        this.options.stateValues,
        this.options.applicationId,
        this.options.physicalTopicName,
      );
      messages = tableMessages ?? await this.processNonTableOperation(
        operation,
        messages,
        source,
        context,
        outputBatches,
        branchResults,
        threadIndex,
      );
      operationResults.set(operation, messages);
      if (context !== null) {
        this.options.stateStorePositionTracker.advance(operation, source);
      }
    }
    return serializeKafkaStreamsBranchSink(branch, messages, context, {
      repartitionTopics: this.options.repartitionTopics,
      repartitionPartitionCounts: this.options.repartitionPartitionCounts,
      physicalTopicName: this.options.physicalTopicName,
      partitionCountForTopic: this.options.sinkPartitionCount,
      isInternalTopic: this.options.isInternalTopic,
    });
  }

  private async processNonTableOperation(
    operation: KafkaStreamsTopologyBranch['operations'][number],
    messages: readonly KafkaStreamsRecord<unknown, unknown>[],
    source: KafkaConsumerRecord,
    context: KafkaStreamsRecordContext | null,
    outputBatches: Map<string, KafkaStreamsWindowJoinBatch>,
    branchResults: Map<object, readonly number[]>,
    threadIndex: number,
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
        return this.options.processorRuntime.process(
          operation, messages, source, outputBatches, threadIndex, context !== null,
        );
      case 'aggregate':
        return processKafkaStreamsAggregate({
          operation,
          messages,
          source,
          context,
          outputBatches,
          stateValues: this.options.stateValues,
          applicationId: this.options.applicationId,
          physicalTopicName: this.options.physicalTopicName,
        });
      case 'windowed-aggregate':
        return this.windowedAggregateProcessor.process(
          operation,
          messages,
          source,
          context,
          outputBatches,
          this.options.stateValues,
          this.options.applicationId,
          this.options.physicalTopicName,
        );
      case 'table-join':
        return this.tableJoinRuntime.processTableJoin(operation, messages, source, context);
      case 'global-table-join':
        return this.tableJoinRuntime.processGlobalTableJoin(operation, messages, context);
      case 'table-table-join':
        return this.tableJoinRuntime.processTableTableJoin(operation, messages, source, context, outputBatches);
      case 'stream-stream-join':
        return this.options.windowJoinProcessor.process(
          operation,
          messages,
          source,
          context,
          outputBatches,
          {
            applicationId: this.options.applicationId,
            stateValues: this.options.stateValues,
            physicalTopicName: this.options.physicalTopicName,
          },
        );
      default:
        throw new KafkaProtocolError(`Kafka Streams could not process operation ${operation.kind}`);
    }
  }
}
