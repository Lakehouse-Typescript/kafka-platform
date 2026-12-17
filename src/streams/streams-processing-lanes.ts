import type { KafkaConsumerRecord } from '../client/kafka-consumer.js';
import { appendArray } from '../utils/array.js';
import { KafkaStreamsTaskId } from './streams-task-id.js';
import type { KafkaStreamsWindowJoinBatch } from './streams-window-join-runtime.js';

export interface KafkaStreamsTaskLane {
  readonly laneIndex: number;
  readonly activeTaskIds: readonly string[];
  readonly standbyTaskIds: readonly string[];
  readonly warmupTaskIds: readonly string[];
}

export function groupKafkaStreamsTasksByLane(
  threadCount: number,
  tasksByKind: {
    readonly active: Iterable<string>;
    readonly standby: Iterable<string>;
    readonly warmup: Iterable<string>;
  },
): readonly KafkaStreamsTaskLane[] {
  const lanes = new Map<number, {
    readonly activeTaskIds: string[];
    readonly standbyTaskIds: string[];
    readonly warmupTaskIds: string[];
  }>();
  for (const kind of ['active', 'standby', 'warmup'] as const) {
    const laneKey = `${kind}TaskIds` as const;
    for (const taskId of tasksByKind[kind]) {
      const laneIndex = KafkaStreamsTaskId.parse(taskId).partition % threadCount;
      let lane = lanes.get(laneIndex);
      if (lane === undefined) {
        lane = { activeTaskIds: [], standbyTaskIds: [], warmupTaskIds: [] };
        lanes.set(laneIndex, lane);
      }
      lane[laneKey].push(taskId);
    }
  }
  return [...lanes.entries()]
    .sort(([left], [right]) => left - right)
    .map(([laneIndex, lane]) => ({ laneIndex, ...lane }));
}

export async function processKafkaStreamsRecordsInLanes<Result>(
  records: readonly KafkaConsumerRecord[],
  threadCount: number,
  processRecord: (source: KafkaConsumerRecord) => Promise<Result>,
  onWaveCompleted: (results: readonly Result[]) => void | Promise<void>,
): Promise<void> {
  const laneRecords = new Map<number, { readonly source: KafkaConsumerRecord; readonly recordIndex: number }[]>();
  records.forEach((source, recordIndex) => {
    const laneIndex = source.partition % threadCount;
    const lane = laneRecords.get(laneIndex) ?? [];
    lane.push({ source, recordIndex });
    laneRecords.set(laneIndex, lane);
  });
  const lanes = [...laneRecords.values()];
  let maxLaneLength = 0;
  for (const lane of lanes) {
    maxLaneLength = Math.max(maxLaneLength, lane.length);
  }
  for (let waveIndex = 0; waveIndex < maxLaneLength; waveIndex += 1) {
    const wave = lanes
      .flatMap((lane) => lane[waveIndex] === undefined ? [] : [lane[waveIndex]!])
      .sort((left, right) => left.recordIndex - right.recordIndex);
    const outcomes = await Promise.allSettled(
      wave.map(({ source }) => processRecord(source)),
    );
    const failedOutcome = outcomes.find((outcome): outcome is PromiseRejectedResult =>
      outcome.status === 'rejected');
    if (failedOutcome !== undefined) {
      throw failedOutcome.reason;
    }
    await onWaveCompleted(outcomes.flatMap((outcome) =>
      outcome.status === 'fulfilled' ? [outcome.value] : []));
  }
}

export function mergeKafkaStreamsOutputBatches(
  target: Map<string, KafkaStreamsWindowJoinBatch>,
  sources: readonly ReadonlyMap<string, KafkaStreamsWindowJoinBatch>[],
): void {
  for (const source of sources) {
    for (const [topic, batch] of source) {
      const combinedBatch = target.get(topic) ?? { topic, messages: [] };
      appendArray(combinedBatch.messages, batch.messages);
      target.set(topic, combinedBatch);
    }
  }
}
