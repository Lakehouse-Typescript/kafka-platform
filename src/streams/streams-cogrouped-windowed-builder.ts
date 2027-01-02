import type { KafkaStreamsPath } from './stream-path.js';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaStreamsBuilder } from './streams-builder.js';
import type { KafkaStreamsCogroupInput } from './streams-cogrouped-builder.js';
import { KafkaKTable } from './streams-table.js';
import {
  kafkaStreamsLongSerde,
  kafkaStreamsStringSerde,
  type KafkaStreamsSerde,
} from './serde.js';
import type {
  KafkaStreamsAggregateOptions,
  KafkaStreamsOperation,
  KafkaStreamsRecordContext,
  KafkaStreamsSessionMerger,
  KafkaStreamsWindowedKey,
} from './streams-types.js';
import { appendOperationToPaths, sourceTopicPatternsForPaths, sourceTopicsForPaths } from './streams-topology-utils.js';
import {
  kafkaStreamsWindowedKeySerde,
  KafkaStreamsSlidingWindows,
  KafkaStreamsTimeWindows,
} from './streams-windows.js';
import type { KafkaStreamsSessionWindows } from './streams-windows.js';

type MaybePromise<Value> = Value | Promise<Value>;
type CogroupedWindows = KafkaStreamsTimeWindows | KafkaStreamsSessionWindows | KafkaStreamsSlidingWindows;

function createWindowedCoGroupTable<Key, AggregateValue>(
  builder: KafkaStreamsBuilder,
  inputs: readonly KafkaStreamsCogroupInput<Key, AggregateValue>[],
  windows: CogroupedWindows,
  initializer: () => MaybePromise<AggregateValue | null>,
  options: KafkaStreamsAggregateOptions<AggregateValue>,
  sessionMerger?: KafkaStreamsSessionMerger<Key, AggregateValue>,
): KafkaKTable<KafkaStreamsWindowedKey<Key>, AggregateValue> {
  if (typeof initializer !== 'function' || options === null || typeof options !== 'object' ||
    options.valueSerde === undefined) {
    throw new KafkaProtocolError('Kafka Streams windowed cogroup requires an initializer and value serde');
  }
  if (inputs.length < 2) {
    throw new KafkaProtocolError('Kafka Streams windowed cogroup requires at least two grouped streams');
  }
  const inputTopics = inputs.map(({ paths }) => sourceTopicsForPaths(paths));
  const inputPatterns = inputs.map(({ paths }) => sourceTopicPatternsForPaths(paths));
  if (inputTopics.some((topics, index) => topics.length === 0 && inputPatterns[index]!.length === 0)) {
    throw new KafkaProtocolError('Kafka Streams windowed cogroup inputs require source topics');
  }
  const firstSourceTopic = inputTopics[0]![0] ?? inputPatterns[0]![0]!;
  let alignmentSourceTopic = inputTopics[0]![0];
  const keySerde = inputs[0]!.keySerde;
  const windowedKeySerde = kafkaStreamsWindowedKeySerde(keySerde);
  let stateStore = builder.createStateStore(
    firstSourceTopic,
    windowedKeySerde as KafkaStreamsSerde<unknown>,
    options.valueSerde as KafkaStreamsSerde<unknown>,
    options.storeName,
    'KSTREAM-COGROUP-WINDOW-AGGREGATE-STATE-STORE',
  );
  let streamTimeStore = builder.createStateStore(
    firstSourceTopic,
    kafkaStreamsStringSerde as KafkaStreamsSerde<unknown>,
    kafkaStreamsLongSerde as KafkaStreamsSerde<unknown>,
    `${stateStore.name}-stream-time`,
  );
  const aggregatePaths: KafkaStreamsPath[] = [];
  const coPartitionTopics: string[] = [];

  for (const [index, input] of inputs.entries()) {
    let paths = input.paths;
    if (input.repartitionRequired) {
      const topic = builder.createRepartitionTopic(
        input.paths,
        input.keySerde,
        input.valueSerde,
        { name: `${stateStore.name}-cogroup-${index + 1}` },
        undefined,
        alignmentSourceTopic,
      );
      if (index === 0) {
        stateStore = Object.freeze({ ...stateStore, sourceTopic: topic });
        streamTimeStore = Object.freeze({ ...streamTimeStore, sourceTopic: topic });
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
    const operation = createWindowedAggregateOperation(
      stateStore,
      streamTimeStore,
      windows,
      initializer,
      input.aggregate,
      sourceTopicsForPaths(paths),
      sessionMerger,
    );
    aggregatePaths.push(...appendOperationToPaths(paths, operation, true));
  }
  builder.registerCoPartitionGroup(coPartitionTopics);

  const stream = builder.streamFromPaths(aggregatePaths, windowedKeySerde, options.valueSerde);
  return new KafkaKTable(stream, stateStore);
}

function createWindowedAggregateOperation<Key, AggregateValue>(
  stateStore: ReturnType<KafkaStreamsBuilder['createStateStore']>,
  streamTimeStore: ReturnType<KafkaStreamsBuilder['createStateStore']>,
  windows: CogroupedWindows,
  initializer: () => MaybePromise<AggregateValue | null>,
  aggregator: KafkaStreamsCogroupInput<Key, AggregateValue>['aggregate'],
  sourceTopics: readonly string[],
  sessionMerger: KafkaStreamsSessionMerger<Key, AggregateValue> | undefined,
): KafkaStreamsOperation {
  const common = {
    kind: 'windowed-aggregate' as const,
    stateStore,
    sourceTopics,
    streamTimeStore,
    initialize: initializer,
    aggregate: (key: unknown, value: unknown, current: unknown, context: KafkaStreamsRecordContext | null) =>
      aggregator(key, value, current as AggregateValue | null, context),
  };
  if (windows instanceof KafkaStreamsTimeWindows) {
    return { ...common, windowType: 'time', windows };
  }
  if (windows instanceof KafkaStreamsSlidingWindows) {
    return { ...common, windowType: 'sliding', windows };
  }
  if (sessionMerger === undefined) {
    throw new KafkaProtocolError('Kafka Streams session cogroup requires a session merger');
  }
  return {
    ...common,
    windowType: 'session',
    windows,
    merge: (key, aggregate, otherAggregate, context) => sessionMerger(
      key as Key,
      aggregate as AggregateValue | null,
      otherAggregate as AggregateValue | null,
      context,
    ),
  };
}

export class KafkaKTimeWindowedCoGroupedStream<Key, AggregateValue> {
  /** @internal */
  static fromInputs<Key, AggregateValue>(
    builder: KafkaStreamsBuilder,
    inputs: readonly KafkaStreamsCogroupInput<Key, AggregateValue>[],
    windows: KafkaStreamsTimeWindows,
  ): KafkaKTimeWindowedCoGroupedStream<Key, AggregateValue> {
    return new KafkaKTimeWindowedCoGroupedStream<Key, AggregateValue>(builder, inputs, windows);
  }

  private constructor(
    private readonly builder: KafkaStreamsBuilder,
    private readonly inputs: readonly KafkaStreamsCogroupInput<Key, AggregateValue>[],
    private readonly windows: KafkaStreamsTimeWindows,
  ) {}

  aggregate(
    initializer: () => MaybePromise<AggregateValue | null>,
    options: KafkaStreamsAggregateOptions<AggregateValue>,
  ): KafkaKTable<KafkaStreamsWindowedKey<Key>, AggregateValue> {
    return createWindowedCoGroupTable(this.builder, this.inputs, this.windows, initializer, options);
  }
}

export class KafkaKSlidingWindowedCoGroupedStream<Key, AggregateValue> {
  /** @internal */
  static fromInputs<Key, AggregateValue>(
    builder: KafkaStreamsBuilder,
    inputs: readonly KafkaStreamsCogroupInput<Key, AggregateValue>[],
    windows: KafkaStreamsSlidingWindows,
  ): KafkaKSlidingWindowedCoGroupedStream<Key, AggregateValue> {
    return new KafkaKSlidingWindowedCoGroupedStream<Key, AggregateValue>(builder, inputs, windows);
  }

  private constructor(
    private readonly builder: KafkaStreamsBuilder,
    private readonly inputs: readonly KafkaStreamsCogroupInput<Key, AggregateValue>[],
    private readonly windows: KafkaStreamsSlidingWindows,
  ) {}

  aggregate(
    initializer: () => MaybePromise<AggregateValue | null>,
    options: KafkaStreamsAggregateOptions<AggregateValue>,
  ): KafkaKTable<KafkaStreamsWindowedKey<Key>, AggregateValue> {
    return createWindowedCoGroupTable(this.builder, this.inputs, this.windows, initializer, options);
  }
}

export class KafkaKSessionWindowedCoGroupedStream<Key, AggregateValue> {
  /** @internal */
  static fromInputs<Key, AggregateValue>(
    builder: KafkaStreamsBuilder,
    inputs: readonly KafkaStreamsCogroupInput<Key, AggregateValue>[],
    windows: KafkaStreamsSessionWindows,
  ): KafkaKSessionWindowedCoGroupedStream<Key, AggregateValue> {
    return new KafkaKSessionWindowedCoGroupedStream<Key, AggregateValue>(builder, inputs, windows);
  }

  private constructor(
    private readonly builder: KafkaStreamsBuilder,
    private readonly inputs: readonly KafkaStreamsCogroupInput<Key, AggregateValue>[],
    private readonly windows: KafkaStreamsSessionWindows,
  ) {}

  aggregate(
    initializer: () => MaybePromise<AggregateValue | null>,
    sessionMerger: KafkaStreamsSessionMerger<Key, AggregateValue>,
    options: KafkaStreamsAggregateOptions<AggregateValue>,
  ): KafkaKTable<KafkaStreamsWindowedKey<Key>, AggregateValue> {
    if (typeof sessionMerger !== 'function') {
      throw new KafkaProtocolError('Kafka Streams session cogroup requires a session merger');
    }
    return createWindowedCoGroupTable(
      this.builder,
      this.inputs,
      this.windows,
      initializer,
      options,
      sessionMerger,
    );
  }
}
