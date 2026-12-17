import { KafkaProtocolError } from '../errors.js';
import { KafkaKGroupedStream } from './streams-grouped-stream.js';
import { KafkaKStream, type KafkaStreamsBuilder, type KafkaStreamsPath } from './streams-builder.js';
import { KafkaKTable } from './streams-table.js';
import { KafkaKSessionWindowedCoGroupedStream, KafkaKSlidingWindowedCoGroupedStream, KafkaKTimeWindowedCoGroupedStream } from './streams-cogrouped-windowed-builder.js';
import type { KafkaStreamsSerde } from './serde.js';
import type {
  KafkaStreamsAggregateOptions,
  KafkaStreamsOperation,
  KafkaStreamsRecordContext,
} from './streams-types.js';
import {
  KafkaStreamsSessionWindows,
  KafkaStreamsSlidingWindows,
  KafkaStreamsTimeWindows,
} from './streams-windows.js';
import { sourceTopicPatternsForPaths } from './streams-topology-utils.js';

type MaybePromise<Value> = Value | Promise<Value>;

/** @internal */
export interface KafkaStreamsCogroupInput<Key, AggregateValue> {
  readonly paths: readonly KafkaStreamsPath[];
  readonly keySerde: KafkaStreamsSerde<Key>;
  readonly valueSerde: KafkaStreamsSerde<unknown>;
  readonly repartitionRequired: boolean;
  readonly aggregate: (
    key: unknown,
    value: unknown,
    aggregate: AggregateValue | null,
    context: KafkaStreamsRecordContext | null,
  ) => MaybePromise<AggregateValue | null>;
}

function sourceTopicsForPaths(paths: readonly KafkaStreamsPath[]): readonly string[] {
  return [...new Set(paths.flatMap(({ sourceTopics }) => sourceTopics))];
}

function appendAggregateToPaths(
  paths: readonly KafkaStreamsPath[],
  operation: KafkaStreamsOperation,
): KafkaStreamsPath[] {
  return paths.map((path) => ({
    ...path,
    operations: [...path.operations, paths.length > 1 ? { ...operation } : operation],
  }));
}

export class KafkaKCoGroupedStream<Key, AggregateValue> {
  /** @internal */
  constructor(
    private readonly builder: KafkaStreamsBuilder,
    private readonly inputs: readonly KafkaStreamsCogroupInput<Key, AggregateValue>[],
  ) {}

  cogroup<Value>(
    groupedStream: KafkaKGroupedStream<Key, Value>,
    aggregator: (
      key: Key,
      value: Value,
      aggregate: AggregateValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<AggregateValue | null>,
  ): KafkaKCoGroupedStream<Key, AggregateValue> {
    if (!(groupedStream instanceof KafkaKGroupedStream) || !groupedStream.belongsToBuilder(this.builder)) {
      throw new KafkaProtocolError('Kafka Streams cogroup requires grouped streams from the same builder');
    }
    if (typeof aggregator !== 'function') {
      throw new KafkaProtocolError('Kafka Streams cogroup requires an aggregator function');
    }
    return new KafkaKCoGroupedStream(this.builder, [
      ...this.inputs,
      groupedStream.toCogroupInput(aggregator),
    ]);
  }

  windowedBy(windows: KafkaStreamsTimeWindows): KafkaKTimeWindowedCoGroupedStream<Key, AggregateValue>;
  windowedBy(windows: KafkaStreamsSlidingWindows): KafkaKSlidingWindowedCoGroupedStream<Key, AggregateValue>;
  windowedBy(windows: KafkaStreamsSessionWindows): KafkaKSessionWindowedCoGroupedStream<Key, AggregateValue>;
  windowedBy(
    windows: KafkaStreamsTimeWindows | KafkaStreamsSessionWindows | KafkaStreamsSlidingWindows,
  ): KafkaKTimeWindowedCoGroupedStream<Key, AggregateValue> |
    KafkaKSlidingWindowedCoGroupedStream<Key, AggregateValue> |
    KafkaKSessionWindowedCoGroupedStream<Key, AggregateValue> {
    if (windows instanceof KafkaStreamsTimeWindows) {
      return new KafkaKTimeWindowedCoGroupedStream(this.builder, this.inputs, windows);
    }
    if (windows instanceof KafkaStreamsSlidingWindows) {
      return new KafkaKSlidingWindowedCoGroupedStream(this.builder, this.inputs, windows);
    }
    if (windows instanceof KafkaStreamsSessionWindows) {
      return new KafkaKSessionWindowedCoGroupedStream(this.builder, this.inputs, windows);
    }
    throw new KafkaProtocolError('Kafka Streams cogroup windowedBy requires a supported window definition');
  }

  aggregate(
    initializer: () => MaybePromise<AggregateValue | null>,
    options: KafkaStreamsAggregateOptions<AggregateValue>,
  ): KafkaKTable<Key, AggregateValue> {
    if (typeof initializer !== 'function' || options === null || typeof options !== 'object' ||
      options.valueSerde === undefined) {
      throw new KafkaProtocolError('Kafka Streams cogroup aggregate requires an initializer and value serde');
    }
    if (this.inputs.length < 2) {
      throw new KafkaProtocolError('Kafka Streams cogroup aggregate requires at least two grouped streams');
    }
    const inputTopics = this.inputs.map(({ paths }) => sourceTopicsForPaths(paths));
    const inputPatterns = this.inputs.map(({ paths }) => sourceTopicPatternsForPaths(paths));
    if (inputTopics.some((topics, index) => topics.length === 0 && inputPatterns[index]!.length === 0)) {
      throw new KafkaProtocolError('Kafka Streams cogroup inputs require source topics');
    }
    const keySerde = this.inputs[0]!.keySerde;
    const initialSourceTopic = inputTopics[0]![0] ?? inputPatterns[0]![0]!;
    let stateStore = this.builder.createStateStore(
      initialSourceTopic,
      keySerde as KafkaStreamsSerde<unknown>,
      options.valueSerde as KafkaStreamsSerde<unknown>,
      options.storeName,
      'KSTREAM-COGROUP-AGGREGATE-STATE-STORE',
    );
    const aggregatePaths: KafkaStreamsPath[] = [];
    const coPartitionTopics: string[] = [];
    let alignmentSourceTopic = inputTopics[0]![0];

    for (const [index, input] of this.inputs.entries()) {
      let paths = input.paths;
      if (input.repartitionRequired) {
        const topic = this.builder.createRepartitionTopic(
          input.paths,
          input.keySerde,
          input.valueSerde,
          { name: `${stateStore.name}-cogroup-${index + 1}` },
          undefined,
          alignmentSourceTopic,
        );
        if (index === 0) {
          stateStore = Object.freeze({ ...stateStore, sourceTopic: topic });
        }
        if (index === 0) {
          alignmentSourceTopic = topic;
        }
        paths = [{
          sourceTopics: [topic],
          sourceKeySerde: input.keySerde as KafkaStreamsSerde<unknown>,
          sourceValueSerde: input.valueSerde,
          operations: [],
          keyPartitioned: true,
        }];
      }
      coPartitionTopics.push(...sourceTopicsForPaths(paths));
      const operation: KafkaStreamsOperation = {
        kind: 'aggregate',
        stateStore,
        sourceTopics: sourceTopicsForPaths(paths),
        initialize: initializer,
        aggregate: (key, value, current, context) => input.aggregate(
          key,
          value,
          current as AggregateValue | null,
          context,
        ),
      };
      aggregatePaths.push(...appendAggregateToPaths(paths, operation));
    }
    this.builder.registerCoPartitionGroup(coPartitionTopics);

    const firstPath = aggregatePaths[0]!;
    const stream = new KafkaKStream(
      this.builder,
      sourceTopicsForPaths(aggregatePaths),
      firstPath.sourceKeySerde,
      firstPath.sourceValueSerde,
      keySerde,
      options.valueSerde,
      firstPath.operations,
      aggregatePaths.every((path) => path.keyPartitioned),
      aggregatePaths,
    );
    return new KafkaKTable(stream, stateStore);
  }
}
