import { KafkaProtocolError } from '../errors.js';
import { kafkaStreamsLongSerde, type KafkaStreamsSerde } from './serde.js';
import { KafkaKTable } from './streams-table.js';
import { KafkaKCoGroupedStream, type KafkaStreamsCogroupInput } from './streams-cogrouped-builder.js';
import { KafkaKSessionWindowedStream } from './streams-session-windowed-builder.js';
import { KafkaKSlidingWindowedStream } from './streams-sliding-windowed-builder.js';
import { KafkaKTimeWindowedStream } from './streams-windowed-builder.js';
import {
  KafkaStreamsSessionWindows,
  KafkaStreamsSlidingWindows,
  KafkaStreamsTimeWindows,
} from './streams-windows.js';
import {
  KafkaKStream,
  type KafkaStreamsAggregateOptions,
  type KafkaStreamsBuilder,
  type KafkaStreamsOperation,
  type KafkaStreamsPath,
  type KafkaStreamsRecordContext,
} from './streams-builder.js';
import {
  appendOperationToPaths,
  sourceTopicPatternsForPaths,
  sourceTopicsForPaths,
} from './streams-topology-utils.js';

type MaybePromise<Value> = Value | Promise<Value>;

export class KafkaKGroupedStream<Key, Value> {
  constructor(
    private readonly builder: KafkaStreamsBuilder,
    private readonly paths: readonly KafkaStreamsPath[],
    private readonly keySerde: KafkaStreamsSerde<Key>,
    private readonly valueSerde: KafkaStreamsSerde<Value>,
    private readonly repartitionRequired: boolean,
    private readonly name?: string,
  ) {}

  cogroup<AggregateValue>(
    aggregator: (
      key: Key,
      value: Value,
      aggregate: AggregateValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<AggregateValue | null>,
  ): KafkaKCoGroupedStream<Key, AggregateValue> {
    if (typeof aggregator !== 'function') {
      throw new KafkaProtocolError('Kafka Streams cogroup requires an aggregator function');
    }
    return new KafkaKCoGroupedStream(this.builder, [this.toCogroupInput(aggregator)]);
  }

  /** @internal */
  toCogroupInput<AggregateValue>(
    aggregator: (
      key: Key,
      value: Value,
      aggregate: AggregateValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<AggregateValue | null>,
  ): KafkaStreamsCogroupInput<Key, AggregateValue> {
    return {
      paths: this.paths,
      keySerde: this.keySerde,
      valueSerde: this.valueSerde,
      repartitionRequired: this.repartitionRequired,
      aggregate: (key, value, current, context) => aggregator(
        key as Key,
        value as Value,
        current,
        context,
      ),
    };
  }

  /** @internal */
  belongsToBuilder(builder: KafkaStreamsBuilder): boolean {
    return this.builder === builder;
  }

  windowedBy(windows: KafkaStreamsTimeWindows): KafkaKTimeWindowedStream<Key, Value>;
  windowedBy(windows: KafkaStreamsSessionWindows): KafkaKSessionWindowedStream<Key, Value>;
  windowedBy(windows: KafkaStreamsSlidingWindows): KafkaKSlidingWindowedStream<Key, Value>;
  windowedBy(
    windows: KafkaStreamsTimeWindows | KafkaStreamsSessionWindows | KafkaStreamsSlidingWindows,
  ): KafkaKTimeWindowedStream<Key, Value> | KafkaKSessionWindowedStream<Key, Value> |
    KafkaKSlidingWindowedStream<Key, Value> {
    if (windows instanceof KafkaStreamsTimeWindows) {
      return new KafkaKTimeWindowedStream(
        this.builder,
        this.paths,
        this.keySerde,
        this.valueSerde,
        this.repartitionRequired,
        this.name,
        windows,
      );
    }
    if (windows instanceof KafkaStreamsSessionWindows) {
      return new KafkaKSessionWindowedStream(
        this.builder,
        this.paths,
        this.keySerde,
        this.valueSerde,
        this.repartitionRequired,
        this.name,
        windows,
      );
    }
    if (windows instanceof KafkaStreamsSlidingWindows) {
      return new KafkaKSlidingWindowedStream(
        this.builder,
        this.paths,
        this.keySerde,
        this.valueSerde,
        this.repartitionRequired,
        this.name,
        windows,
      );
    }
    throw new KafkaProtocolError('Kafka Streams windowedBy requires a supported window definition');
  }

  aggregate<AggregateValue>(
    initializer: () => MaybePromise<AggregateValue | null>,
    aggregator: (
      key: Key,
      value: Value,
      aggregate: AggregateValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<AggregateValue | null>,
    options: KafkaStreamsAggregateOptions<AggregateValue>,
  ): KafkaKTable<Key, AggregateValue> {
    if (typeof initializer !== 'function' || typeof aggregator !== 'function') {
      throw new KafkaProtocolError('Kafka Streams aggregate requires initializer and aggregator functions');
    }
    if (options === null || typeof options !== 'object' || options.valueSerde === undefined) {
      throw new KafkaProtocolError('Kafka Streams aggregate requires a value serde');
    }
    const sourceTopics = sourceTopicsForPaths(this.paths);
    const sourceTopicPatterns = sourceTopicPatternsForPaths(this.paths);
    if (sourceTopics.length === 0 && sourceTopicPatterns.length === 0) {
      throw new KafkaProtocolError('Kafka Streams aggregation requires one or more source topics');
    }
    let stateStore = this.builder.createStateStore(
      sourceTopics[0] ?? sourceTopicPatterns[0]!,
      this.keySerde as KafkaStreamsSerde<unknown>,
      options.valueSerde as KafkaStreamsSerde<unknown>,
      options.storeName,
    );
    let aggregatePaths: readonly KafkaStreamsPath[];
    if (this.repartitionRequired || sourceTopicPatterns.length > 0) {
      const topic = this.builder.createRepartitionTopic(
        this.paths,
        this.keySerde,
        this.valueSerde,
        this.name === undefined ? {} : { name: this.name },
        options.storeName ?? stateStore.name,
      );
      stateStore = Object.freeze({ ...stateStore, sourceTopic: topic });
      aggregatePaths = [{
        sourceTopics: [topic],
        sourceKeySerde: this.keySerde as KafkaStreamsSerde<unknown>,
        sourceValueSerde: this.valueSerde as KafkaStreamsSerde<unknown>,
        operations: [],
        keyPartitioned: true,
      }];
    } else {
      aggregatePaths = this.paths;
    }
    const operation: KafkaStreamsOperation = {
      kind: 'aggregate',
      stateStore,
      initialize: initializer,
      aggregate: (key, value, current, context) => aggregator(
        key as Key,
        value as Value,
        current as AggregateValue | null,
        context,
      ),
    };
    const paths = appendOperationToPaths(aggregatePaths, operation, true);
    const firstPath = paths[0]!;
    const stream = new KafkaKStream(
      this.builder,
      sourceTopicsForPaths(paths),
      firstPath.sourceKeySerde,
      firstPath.sourceValueSerde,
      this.keySerde,
      options.valueSerde,
      firstPath.operations,
      paths.every((path) => path.keyPartitioned),
      paths,
    );
    return new KafkaKTable(stream, stateStore);
  }

  reduce(
    reducer: (
      previous: Value,
      next: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<Value>,
    options: Pick<KafkaStreamsAggregateOptions<Value>, 'storeName'> = {},
  ): KafkaKTable<Key, Value> {
    if (typeof reducer !== 'function') {
      throw new KafkaProtocolError('Kafka Streams reduce requires a reducer function');
    }
    return this.aggregate<Value>(
      () => null,
      (key, value, previous, context) => previous === null
        ? value
        : reducer(previous, value, context),
      { ...options, valueSerde: this.valueSerde },
    );
  }

  count(
    options: Pick<KafkaStreamsAggregateOptions<bigint>, 'storeName'> = {},
  ): KafkaKTable<Key, bigint> {
    return this.aggregate<bigint>(
      () => 0n,
      (_key, _value, previous) => BigInt.asIntN(64, (previous ?? 0n) + 1n),
      { ...options, valueSerde: kafkaStreamsLongSerde },
    );
  }
}
