import { KafkaProtocolError } from '../errors.js';
import type { KafkaRecordHeader } from '../protocol/produce.js';
import type { KafkaStreamsSerde } from './serde.js';
import type { KafkaStreamsQueryIsolationLevel } from './streams-query.js';
import type {
  KafkaStreamsOperation,
  KafkaStreamsBuilder,
  KafkaKStream,
  KafkaStreamsRecordContext,
  KafkaStreamsProcessorContext,
  KafkaStreamsGlobalStateStore,
  KafkaStreamsStateStore,
  KafkaStreamsTableJoinOptions,
  KafkaStreamsTableJoinType,
  KafkaStreamsTableOptions,
  KafkaStreamsTableGroupedOptions,
  KafkaStreamsTableTransformOptions,
  KafkaStreamsKeyValue,
  KafkaStreamsTransformOptions,
  KafkaStreamsValueTransformerWithKey,
} from './streams-builder.js';
import type { KafkaKGroupedTable } from './streams-grouped-table.js';
import type { KafkaStreamsTableSourceOptions } from './streams-types.js';
import { createKafkaStreamsForeignKeyTableJoin } from './streams-foreign-key-table-join.js';
import {
  createKafkaStreamsSuppressionProcessor,
  kafkaStreamsSuppressionStateSerde,
  KafkaStreamsSuppressed,
} from './streams-suppression.js';

type MaybePromise<Value> = Value | Promise<Value>;

type KafkaStreamsForeignKeyExtractor<Key, Value, ForeignKey> = (
  key: Key,
  value: Value,
  context: KafkaStreamsRecordContext | null,
) => MaybePromise<ForeignKey | null>;

type KafkaStreamsTableJoiner<Key, LeftValue, RightValue, OutputValue> = (
  key: Key,
  leftValue: LeftValue,
  rightValue: RightValue,
  context: KafkaStreamsRecordContext | null,
) => MaybePromise<OutputValue | null>;

type KafkaStreamsTableLeftJoiner<Key, LeftValue, RightValue, OutputValue> = (
  key: Key,
  leftValue: LeftValue,
  rightValue: RightValue | null,
  context: KafkaStreamsRecordContext | null,
) => MaybePromise<OutputValue | null>;

export class KafkaKTable<Key, Value> {
  private stateAttached = false;

  constructor(
    private readonly stream: KafkaKStream<Key, Value>,
    private readonly stateStore?: KafkaStreamsStateStore,
  ) {
    this.stream.registerStateBranches();
  }

  toStream(): KafkaKStream<Key, Value>;
  toStream<NextKey>(
    mapper: (
      key: Key | null,
      value: Value | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<NextKey | null>,
    options?: Pick<KafkaStreamsTransformOptions<NextKey, Value>, 'keySerde'>,
  ): KafkaKStream<NextKey, Value>;
  toStream<NextKey>(
    mapper?: (
      key: Key | null,
      value: Value | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<NextKey | null>,
    options: Pick<KafkaStreamsTransformOptions<NextKey, Value>, 'keySerde'> = {},
  ): KafkaKStream<Key, Value> | KafkaKStream<NextKey, Value> {
    if (mapper === undefined) {
      return this.stream;
    }
    if (typeof mapper !== 'function') {
      throw new KafkaProtocolError('Kafka Streams table toStream requires a key mapper function');
    }
    if (options === null || typeof options !== 'object') {
      throw new KafkaProtocolError('Kafka Streams table toStream options must be an object');
    }
    return this.stream.selectKey(mapper, options);
  }

  queryableStoreName(): string {
    return this.stateStoreForJoin().name;
  }

  groupBy<GroupKey, GroupValue>(
    selector: (
      key: Key,
      value: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<KafkaStreamsKeyValue<GroupKey, GroupValue> | null>,
    options: KafkaStreamsTableGroupedOptions<GroupKey, GroupValue> = {},
  ): KafkaKGroupedTable<GroupKey, GroupValue> {
    if (typeof selector !== 'function') {
      throw new KafkaProtocolError('Kafka Streams table groupBy requires a selector function');
    }
    return this.stream.groupTableBy(selector, options);
  }

  join<RightValue, OutputValue>(
    other: KafkaKTable<Key, RightValue>,
    joiner: (
      key: Key,
      leftValue: Value,
      rightValue: RightValue,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    options?: KafkaStreamsTableJoinOptions<Key, OutputValue>,
  ): KafkaKTable<Key, OutputValue>;
  join<ForeignKey, RightValue, OutputValue>(
    other: KafkaKTable<ForeignKey, RightValue>,
    foreignKeyExtractor: KafkaStreamsForeignKeyExtractor<Key, Value, ForeignKey>,
    joiner: KafkaStreamsTableJoiner<Key, Value, RightValue, OutputValue>,
    options?: KafkaStreamsTableJoinOptions<Key, OutputValue>,
  ): KafkaKTable<Key, OutputValue>;
  join<OtherKey, RightValue, OutputValue>(
    other: KafkaKTable<OtherKey, RightValue>,
    joinerOrExtractor: (
      key: Key,
      leftValue: Value,
      rightValue: RightValue,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null> | MaybePromise<OtherKey | null>,
    optionsOrJoiner: KafkaStreamsTableJoinOptions<Key, OutputValue> | KafkaStreamsTableJoiner<
      Key,
      Value,
      RightValue,
      OutputValue
    > = {},
    foreignKeyOptions: KafkaStreamsTableJoinOptions<Key, OutputValue> = {},
  ): KafkaKTable<Key, OutputValue> {
    if (!(other instanceof KafkaKTable) || typeof joinerOrExtractor !== 'function') {
      throw new KafkaProtocolError('Kafka Streams table join requires another table and a joiner function');
    }
    if (typeof optionsOrJoiner === 'function') {
      this.validateTableJoinOptions(foreignKeyOptions);
      const joined = createKafkaStreamsForeignKeyTableJoin({
        leftTable: this,
        rightTable: other,
        foreignKeyExtractor: joinerOrExtractor as KafkaStreamsForeignKeyExtractor<Key, Value, OtherKey>,
        joiner: optionsOrJoiner as unknown as KafkaStreamsTableLeftJoiner<Key, Value, RightValue, OutputValue>,
        joinType: 'inner',
        options: foreignKeyOptions,
      });
      return new KafkaKTable(joined.stream, joined.stateStore);
    }
    this.validateTableJoinOptions(optionsOrJoiner);
    return this.joinTables(
      other as unknown as KafkaKTable<Key, RightValue>,
      (key, leftValue, rightValue, context) => (joinerOrExtractor as (
        key: Key,
        leftValue: Value,
        rightValue: RightValue,
        context: KafkaStreamsRecordContext | null,
      ) => MaybePromise<OutputValue | null>)(
        key,
        leftValue as Value,
        rightValue as RightValue,
        context,
      ),
      'inner',
      optionsOrJoiner,
    );
  }

  leftJoin<RightValue, OutputValue>(
    other: KafkaKTable<Key, RightValue>,
    joiner: (
      key: Key,
      leftValue: Value,
      rightValue: RightValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    options?: KafkaStreamsTableJoinOptions<Key, OutputValue>,
  ): KafkaKTable<Key, OutputValue>;
  leftJoin<ForeignKey, RightValue, OutputValue>(
    other: KafkaKTable<ForeignKey, RightValue>,
    foreignKeyExtractor: KafkaStreamsForeignKeyExtractor<Key, Value, ForeignKey>,
    joiner: KafkaStreamsTableLeftJoiner<Key, Value, RightValue, OutputValue>,
    options?: KafkaStreamsTableJoinOptions<Key, OutputValue>,
  ): KafkaKTable<Key, OutputValue>;
  leftJoin<OtherKey, RightValue, OutputValue>(
    other: KafkaKTable<OtherKey, RightValue>,
    joinerOrExtractor: (
      key: Key,
      leftValue: Value,
      rightValue: RightValue,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null> | MaybePromise<OtherKey | null>,
    optionsOrJoiner: KafkaStreamsTableJoinOptions<Key, OutputValue> | KafkaStreamsTableLeftJoiner<
      Key,
      Value,
      RightValue,
      OutputValue
    > = {},
    foreignKeyOptions: KafkaStreamsTableJoinOptions<Key, OutputValue> = {},
  ): KafkaKTable<Key, OutputValue> {
    if (!(other instanceof KafkaKTable) || typeof joinerOrExtractor !== 'function') {
      throw new KafkaProtocolError('Kafka Streams table leftJoin requires another table and a joiner function');
    }
    if (typeof optionsOrJoiner === 'function') {
      this.validateTableJoinOptions(foreignKeyOptions);
      const joined = createKafkaStreamsForeignKeyTableJoin({
        leftTable: this,
        rightTable: other,
        foreignKeyExtractor: joinerOrExtractor as KafkaStreamsForeignKeyExtractor<Key, Value, OtherKey>,
        joiner: optionsOrJoiner,
        joinType: 'left',
        options: foreignKeyOptions,
      });
      return new KafkaKTable(joined.stream, joined.stateStore);
    }
    this.validateTableJoinOptions(optionsOrJoiner);
    return this.joinTables(
      other as unknown as KafkaKTable<Key, RightValue>,
      (key, leftValue, rightValue, context) => (joinerOrExtractor as (
        key: Key,
        leftValue: Value,
        rightValue: RightValue | null,
        context: KafkaStreamsRecordContext | null,
      ) => MaybePromise<OutputValue | null>)(
        key,
        leftValue as Value,
        rightValue as RightValue | null,
        context,
      ),
      'left',
      optionsOrJoiner,
    );
  }

  outerJoin<RightValue, OutputValue>(
    other: KafkaKTable<Key, RightValue>,
    joiner: (
      key: Key,
      leftValue: Value | null,
      rightValue: RightValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    options: KafkaStreamsTableJoinOptions<Key, OutputValue> = {},
  ): KafkaKTable<Key, OutputValue> {
    if (!(other instanceof KafkaKTable) || typeof joiner !== 'function') {
      throw new KafkaProtocolError('Kafka Streams table outerJoin requires another table and a joiner function');
    }
    this.validateTableJoinOptions(options);
    return this.joinTables(other, joiner, 'outer', options);
  }

  filter(
    predicate: (
      key: Key,
      value: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<boolean>,
    options: KafkaStreamsTableOptions<Key, Value> = {},
  ): KafkaKTable<Key, Value> {
    return this.filterTable(predicate, false, options);
  }

  filterNot(
    predicate: (
      key: Key,
      value: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<boolean>,
    options: KafkaStreamsTableOptions<Key, Value> = {},
  ): KafkaKTable<Key, Value> {
    return this.filterTable(predicate, true, options);
  }

  mapValues<NextValue>(
    mapper: (
      value: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<NextValue | null>,
    options: KafkaStreamsTableOptions<Key, NextValue> = {},
  ): KafkaKTable<Key, NextValue> {
    if (typeof mapper !== 'function') {
      throw new KafkaProtocolError('Kafka Streams table mapValues requires a mapper function');
    }
    return this.stream.toTableWithTransform(
      (_key, value, context) => mapper(value, context),
      options,
    );
  }

  mapValuesWithKey<NextValue>(
    mapper: (
      key: Key,
      value: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<NextValue | null>,
    options: KafkaStreamsTableOptions<Key, NextValue> = {},
  ): KafkaKTable<Key, NextValue> {
    if (typeof mapper !== 'function') {
      throw new KafkaProtocolError('Kafka Streams table mapValuesWithKey requires a mapper function');
    }
    return this.stream.toTableWithTransform(
      (key, value, context) => mapper(key, value, context),
      options,
    );
  }

  transformValues<NextValue>(
    supplier: () => KafkaStreamsValueTransformerWithKey<Key, Value, NextValue>,
    options: KafkaStreamsTableTransformOptions<Key, NextValue> = {},
  ): KafkaKTable<Key, NextValue> {
    if (typeof supplier !== 'function') {
      throw new KafkaProtocolError('Kafka Streams table transformValues requires a transformer supplier');
    }
    if (options === null || typeof options !== 'object') {
      throw new KafkaProtocolError('Kafka Streams table transformValues options must be an object');
    }
    const inputStateStore = this.stateStoreForJoin();
    const keySerde = options.keySerde ?? inputStateStore.keySerde as KafkaStreamsSerde<Key>;
    const valueSerde = options.valueSerde ??
      inputStateStore.valueSerde as unknown as KafkaStreamsSerde<NextValue>;
    const transformedStream = this.stream.processValues<NextValue>(() => {
      const transformer = supplier();
      if (transformer === null || typeof transformer !== 'object' ||
        typeof transformer.transform !== 'function') {
        throw new KafkaProtocolError('Kafka Streams table transformValues supplier must return a transformer');
      }
      let processorContext: KafkaStreamsProcessorContext<Key, NextValue> | undefined;
      return {
        init(context) {
          processorContext = context;
          return transformer.init?.(context);
        },
        async process(record) {
          if (record.key === null) {
            return;
          }
          if (processorContext === undefined) {
            throw new KafkaProtocolError('Kafka Streams table transformValues processor was not initialized');
          }
          const key = record.key;
          const value = await transformer.transform(key, record.value, processorContext.recordMetadata());
          processorContext.forward({ ...record, key, value });
        },
        close: () => transformer.close?.(),
      };
    }, {
      valueSerde,
      ...(options.stateStores === undefined ? {} : { stateStores: options.stateStores }),
    });
    const { name, storeName, partitionCountSourceTopic } = options;
    return transformedStream.toTable({
      ...(name === undefined ? {} : { name }),
      ...(storeName === undefined ? {} : { storeName }),
      keySerde,
      valueSerde,
      ...(partitionCountSourceTopic === undefined ? {} : { partitionCountSourceTopic }),
    });
  }

  suppress(suppressed: KafkaStreamsSuppressed): KafkaKTable<Key, Value> {
    if (!(suppressed instanceof KafkaStreamsSuppressed)) {
      throw new KafkaProtocolError('Kafka Streams table suppress requires a KafkaStreamsSuppressed configuration');
    }
    const windowGraceMs = this.stream.windowGraceMs();
    if (suppressed.kind === 'window-close' && windowGraceMs === undefined) {
      throw new KafkaProtocolError(
        'Kafka Streams window-close suppression requires a table from a windowed aggregation',
      );
    }
    const inputStateStore = this.stateStoreForJoin();
    const stateValueSerde = kafkaStreamsSuppressionStateSerde(inputStateStore.valueSerde);
    const bufferStore = this.stream.createTableJoinStateStore(
      inputStateStore.sourceTopic,
      inputStateStore.keySerde,
      stateValueSerde,
      suppressed.name === undefined ? undefined : suppressed.name + '-store',
      'KTABLE-SUPPRESS-STATE-STORE',
    );
    const storeName = bufferStore.name;
    const suppressedStream = this.stream.processPreservingKeys<Value>(
      createKafkaStreamsSuppressionProcessor<Key, Value>({
        storeName,
        keySerde: inputStateStore.keySerde as KafkaStreamsSerde<Key>,
        valueSerde: inputStateStore.valueSerde as KafkaStreamsSerde<Value>,
        bufferConfig: suppressed.bufferConfig,
        kind: suppressed.kind,
        durationMs: suppressed.durationMs,
        windowGraceMs,
      }),
      {
        valueSerde: inputStateStore.valueSerde as KafkaStreamsSerde<Value>,
        stateStores: [{
          name: storeName,
          keySerde: inputStateStore.keySerde,
          valueSerde: stateValueSerde,
          loggingEnabled: suppressed.bufferConfig.loggingEnabled,
          ...(suppressed.bufferConfig.logConfig === undefined
            ? {}
            : { logConfig: suppressed.bufferConfig.logConfig }),
        }],
      },
    );
    return suppressedStream.toTable();
  }

  private filterTable(
    predicate: (
      key: Key,
      value: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<boolean>,
    negate: boolean,
    options: KafkaStreamsTableOptions<Key, Value>,
  ): KafkaKTable<Key, Value> {
    if (typeof predicate !== 'function') {
      throw new KafkaProtocolError('Kafka Streams table filter requires a predicate function');
    }
    return this.stream.toTableWithTransform(async (key, value, context) => {
      const matches = await predicate(key, value, context);
      if (typeof matches !== 'boolean') {
        throw new KafkaProtocolError('Kafka Streams table filter predicate must return a boolean');
      }
      return matches === negate ? null : value;
    }, options);
  }

  private validateTableJoinOptions<OutputValue>(
    options: KafkaStreamsTableJoinOptions<Key, OutputValue>,
  ): void {
    if (options === null || typeof options !== 'object') {
      throw new KafkaProtocolError('Kafka Streams table join options must be an object');
    }
  }

  private joinTables<RightValue, OutputValue>(
    other: KafkaKTable<Key, RightValue>,
    joiner: (
      key: Key,
      leftValue: Value | null,
      rightValue: RightValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    joinType: KafkaStreamsTableJoinType,
    options: KafkaStreamsTableJoinOptions<Key, OutputValue>,
  ): KafkaKTable<Key, OutputValue> {
    if (!this.stream.belongsToSameBuilder(other.stream)) {
      throw new KafkaProtocolError('Kafka Streams table joins require tables from the same builder');
    }
    this.stream.registerCoPartitionWith(other.stream);
    const leftStateStore = this.stateStoreForJoin();
    const rightStateStore = other.stateStoreForJoin();
    const keySerde = options.keySerde ?? leftStateStore.keySerde as KafkaStreamsSerde<Key>;
    const valueSerde = options.valueSerde ??
      leftStateStore.valueSerde as KafkaStreamsSerde<OutputValue>;
    const resultStateStore = this.stream.createTableJoinStateStore(
      leftStateStore.sourceTopic,
      keySerde as KafkaStreamsSerde<unknown>,
      valueSerde,
      options.storeName,
    );
    this.attachState();
    other.attachState();
    const leftOperation: Extract<KafkaStreamsOperation, { readonly kind: 'table-table-join' }> = {
      kind: 'table-table-join',
      leftStateStore,
      rightStateStore,
      resultStateStore,
      joinType,
      side: 'left',
      joiner: joiner as (
        key: unknown,
        leftValue: unknown | null,
        rightValue: unknown | null,
        context: KafkaStreamsRecordContext | null,
      ) => MaybePromise<unknown>,
    };
    const leftStream = this.stream.appendTableTableJoin(leftOperation, valueSerde);
    if ((other as unknown) === this) {
      return new KafkaKTable(leftStream, resultStateStore);
    }
    const rightStream = other.stream.appendTableTableJoin({
      ...leftOperation,
      side: 'right',
    }, valueSerde);
    return new KafkaKTable(leftStream.merge(rightStream), resultStateStore);
  }

  /** @internal */
  stateStoreForJoin(): KafkaStreamsStateStore {
    const stateStore = this.stateStore ?? this.stream.stateStoreForTable();
    if (stateStore === undefined) {
      throw new KafkaProtocolError('Kafka Streams table joins require a state-backed table');
    }
    return stateStore;
  }

  /** @internal */
  attachState(): void {
    if (this.stateAttached) {
      return;
    }
    this.stream.addStateBranch();
    this.stateAttached = true;
  }

  /** @internal */
  belongsToBuilder(builder: KafkaStreamsBuilder): boolean {
    return this.stream.belongsToBuilder(builder);
  }

  /** @internal */
  belongsToSameBuilder<OtherKey, OtherValue>(other: KafkaKTable<OtherKey, OtherValue>): boolean {
    return other instanceof KafkaKTable && this.stream.belongsToSameBuilder(other.stream);
  }
}

export class KafkaKGlobalTable<_Key, _Value> {
  constructor(
    private readonly builder: KafkaStreamsBuilder,
    private readonly stateStore: KafkaStreamsGlobalStateStore,
  ) {}

  queryableStoreName(): string {
    return this.stateStore.name;
  }

  /** @internal */
  stateStoreForJoin(): KafkaStreamsGlobalStateStore {
    return this.stateStore;
  }

  /** @internal */
  belongsToBuilder(builder: KafkaStreamsBuilder): boolean {
    return this.builder === builder;
  }
}

export interface KafkaStreamsKeyValueStoreEntry<Key, Value> {
  readonly key: Key;
  readonly value: KafkaStreamsValueAndTimestamp<Value>;
}

export interface KafkaStreamsValueAndTimestamp<Value> {
  readonly value: Value;
  readonly timestamp: bigint;
  readonly headers?: readonly KafkaRecordHeader[];
}

export interface KafkaStreamsReadOnlyKeyValueStore<Key, Value> {
  readOnly(isolationLevel: KafkaStreamsQueryIsolationLevel): KafkaStreamsReadOnlyKeyValueStore<Key, Value>;
  get(key: Key): KafkaStreamsValueAndTimestamp<Value> | null;
  all(): readonly KafkaStreamsKeyValueStoreEntry<Key, Value>[];
  range(from: Key | null, to: Key | null): readonly KafkaStreamsKeyValueStoreEntry<Key, Value>[];
  reverseAll(): readonly KafkaStreamsKeyValueStoreEntry<Key, Value>[];
  reverseRange(from: Key | null, to: Key | null): readonly KafkaStreamsKeyValueStoreEntry<Key, Value>[];
  prefixScan<Prefix>(
    prefix: Prefix,
    prefixSerde: KafkaStreamsSerde<Prefix>,
  ): readonly KafkaStreamsKeyValueStoreEntry<Key, Value>[];
  approximateNumEntries(): bigint;
}

export interface KafkaStreamsValueTimestampHeaders<Value> extends KafkaStreamsValueAndTimestamp<Value> {
  readonly headers: readonly KafkaRecordHeader[];
}

export interface KafkaStreamsKeyValueStoreEntryWithHeaders<Key, Value> {
  readonly key: Key;
  readonly value: KafkaStreamsValueTimestampHeaders<Value>;
}

export interface KafkaStreamsReadOnlyKeyValueStoreWithHeaders<Key, Value> {
  readOnly(
    isolationLevel: KafkaStreamsQueryIsolationLevel,
  ): KafkaStreamsReadOnlyKeyValueStoreWithHeaders<Key, Value>;
  get(key: Key): KafkaStreamsValueTimestampHeaders<Value> | null;
  all(): readonly KafkaStreamsKeyValueStoreEntryWithHeaders<Key, Value>[];
  range(from: Key | null, to: Key | null): readonly KafkaStreamsKeyValueStoreEntryWithHeaders<Key, Value>[];
  reverseAll(): readonly KafkaStreamsKeyValueStoreEntryWithHeaders<Key, Value>[];
  reverseRange(
    from: Key | null,
    to: Key | null,
  ): readonly KafkaStreamsKeyValueStoreEntryWithHeaders<Key, Value>[];
  prefixScan<Prefix>(
    prefix: Prefix,
    prefixSerde: KafkaStreamsSerde<Prefix>,
  ): readonly KafkaStreamsKeyValueStoreEntryWithHeaders<Key, Value>[];
  approximateNumEntries(): bigint;
}

/** @internal */
export function createKafkaStreamsTableSource<Key, Value>(
  builder: KafkaStreamsBuilder,
  topic: string,
  options: KafkaStreamsTableSourceOptions<Key, Value>,
): KafkaKTable<Key, Value> {
  if (options === null || typeof options !== 'object') {
    throw new KafkaProtocolError('Kafka Streams table source options must be an object');
  }
  const source = builder.stream(topic, options);
  const table = source.toTable(options);
  table.attachState();
  return table;
}
