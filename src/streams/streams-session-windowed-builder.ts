import { KafkaProtocolError } from '../errors.js';
import { KafkaKStream, type KafkaStreamsBuilder, type KafkaStreamsPath } from './streams-builder.js';
import { KafkaKTable } from './streams-table.js';
import {
  kafkaStreamsLongSerde,
  kafkaStreamsStringSerde,
  type KafkaStreamsSerde,
} from './serde.js';
import { kafkaStreamsWindowedKeySerde, type KafkaStreamsSessionWindows } from './streams-windows.js';
import type {
  KafkaStreamsAggregateOptions,
  KafkaStreamsOperation,
  KafkaStreamsRecordContext,
  KafkaStreamsSessionMerger,
  KafkaStreamsWindowedKey,
} from './streams-types.js';
import { sourceTopicPatternsForPaths } from './streams-topology-utils.js';

type MaybePromise<Value> = Value | Promise<Value>;

function sourceTopicsForPaths(paths: readonly KafkaStreamsPath[]): readonly string[] {
  return [...new Set(paths.flatMap(({ sourceTopics }) => sourceTopics))];
}

function appendOperationToPaths(
  paths: readonly KafkaStreamsPath[],
  operation: KafkaStreamsOperation,
): KafkaStreamsPath[] {
  return paths.map((path) => ({
    ...path,
    operations: [...path.operations, paths.length > 1 ? { ...operation } : operation],
    keyPartitioned: false,
  }));
}

export class KafkaKSessionWindowedStream<Key, Value> {
  constructor(
    private readonly builder: KafkaStreamsBuilder,
    private readonly paths: readonly KafkaStreamsPath[],
    private readonly keySerde: KafkaStreamsSerde<Key>,
    private readonly valueSerde: KafkaStreamsSerde<Value>,
    private readonly repartitionRequired: boolean,
    private readonly name: string | undefined,
    private readonly windows: KafkaStreamsSessionWindows,
  ) {}

  aggregate<AggregateValue>(
    initializer: () => MaybePromise<AggregateValue | null>,
    aggregator: (
      key: Key,
      value: Value,
      aggregate: AggregateValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<AggregateValue | null>,
    sessionMerger: KafkaStreamsSessionMerger<Key, AggregateValue>,
    options: KafkaStreamsAggregateOptions<AggregateValue>,
  ): KafkaKTable<KafkaStreamsWindowedKey<Key>, AggregateValue> {
    if (typeof initializer !== 'function' || typeof aggregator !== 'function' ||
      typeof sessionMerger !== 'function') {
      throw new KafkaProtocolError('Kafka Streams session aggregate requires initializer, aggregator, and merger functions');
    }
    if (options === null || typeof options !== 'object' || options.valueSerde === undefined) {
      throw new KafkaProtocolError('Kafka Streams session aggregate requires a value serde');
    }
    const sourceTopics = sourceTopicsForPaths(this.paths);
    const sourceTopicPatterns = sourceTopicPatternsForPaths(this.paths);
    if (sourceTopics.length === 0 && sourceTopicPatterns.length === 0) {
      throw new KafkaProtocolError('Kafka Streams session aggregation requires source topics');
    }
    const windowedKeySerde = kafkaStreamsWindowedKeySerde(this.keySerde);
    let stateStore = this.builder.createStateStore(
      sourceTopics[0] ?? sourceTopicPatterns[0]!,
      windowedKeySerde as KafkaStreamsSerde<unknown>,
      options.valueSerde as KafkaStreamsSerde<unknown>,
      options.storeName,
      'KSTREAM-SESSION-WINDOW-AGGREGATE-STATE-STORE',
    );
    let streamTimeStore = this.builder.createStateStore(
      sourceTopics[0] ?? sourceTopicPatterns[0]!,
      kafkaStreamsStringSerde as KafkaStreamsSerde<unknown>,
      kafkaStreamsLongSerde as KafkaStreamsSerde<unknown>,
      `${stateStore.name}-stream-time`,
    );
    let aggregatePaths: readonly KafkaStreamsPath[] = this.paths;
    if (this.repartitionRequired || sourceTopicPatterns.length > 0) {
      const topic = this.builder.createRepartitionTopic(
        this.paths,
        this.keySerde,
        this.valueSerde,
        this.name === undefined ? {} : { name: this.name },
        options.storeName ?? stateStore.name,
      );
      stateStore = Object.freeze({ ...stateStore, sourceTopic: topic });
      streamTimeStore = Object.freeze({ ...streamTimeStore, sourceTopic: topic });
      aggregatePaths = [{
        sourceTopics: [topic],
        sourceKeySerde: this.keySerde as KafkaStreamsSerde<unknown>,
        sourceValueSerde: this.valueSerde as KafkaStreamsSerde<unknown>,
        operations: [],
        keyPartitioned: true,
      }];
    }
    const operation: KafkaStreamsOperation = {
      kind: 'windowed-aggregate',
      windowType: 'session',
      stateStore,
      streamTimeStore,
      windows: this.windows,
      initialize: initializer,
      aggregate: (key, value, current, context) => aggregator(
        key as Key,
        value as Value,
        current as AggregateValue | null,
        context,
      ),
      merge: (key, current, other, context) => sessionMerger(
        key as Key,
        current as AggregateValue | null,
        other as AggregateValue | null,
        context,
      ),
    };
    const paths = appendOperationToPaths(aggregatePaths, operation);
    const firstPath = paths[0]!;
    const stream = new KafkaKStream(
      this.builder,
      sourceTopicsForPaths(paths),
      firstPath.sourceKeySerde,
      firstPath.sourceValueSerde,
      windowedKeySerde as KafkaStreamsSerde<KafkaStreamsWindowedKey<Key>>,
      options.valueSerde,
      firstPath.operations,
      false,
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
  ): KafkaKTable<KafkaStreamsWindowedKey<Key>, Value> {
    if (typeof reducer !== 'function') {
      throw new KafkaProtocolError('Kafka Streams session reduce requires a reducer function');
    }
    return this.aggregate<Value>(
      () => null,
      (_key, value, previous, context) => previous === null
        ? value
        : reducer(previous, value, context),
      (_key, aggregate, other, context) => {
        if (aggregate === null) {
          return other;
        }
        if (other === null) {
          return aggregate;
        }
        return reducer(aggregate, other, context);
      },
      { ...options, valueSerde: this.valueSerde },
    );
  }

  count(
    options: Pick<KafkaStreamsAggregateOptions<bigint>, 'storeName'> = {},
  ): KafkaKTable<KafkaStreamsWindowedKey<Key>, bigint> {
    return this.aggregate<bigint>(
      () => 0n,
      (_key, _value, previous) => BigInt.asIntN(64, (previous ?? 0n) + 1n),
      (_key, aggregate, other) => BigInt.asIntN(64, (aggregate ?? 0n) + (other ?? 0n)),
      { ...options, valueSerde: kafkaStreamsLongSerde },
    );
  }
}
