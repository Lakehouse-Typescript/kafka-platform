import type { KafkaRecordHeader } from '../protocol/produce.js';
import type { KafkaStreamsSerde } from './serde.js';
import type { KafkaStreamsReadOnlyKeyValueStore } from './streams-table.js';
import type { KafkaStreamsTaskId } from './streams-task-id.js';
import type { KafkaStreamsMetrics } from './streams-metrics.js';
import type {
  KafkaStreamsJoinWindows,
  KafkaStreamsSessionWindows,
  KafkaStreamsSlidingWindows,
  KafkaStreamsTimeWindows,
} from './streams-windows.js';

export type KafkaStreamsWindowType = 'time' | 'session' | 'sliding';

export interface KafkaStreamsWindowBounds {
  readonly type: KafkaStreamsWindowType;
  readonly start: bigint;
  readonly end: bigint;
}

export interface KafkaStreamsWindowedKey<Key> {
  readonly key: Key;
  readonly window: KafkaStreamsWindowBounds;
}

export interface KafkaStreamsRecord<Key, Value> {
  readonly key: Key | null;
  readonly value: Value | null;
  readonly timestamp: bigint;
  readonly headers: readonly KafkaRecordHeader[];
  /** @internal */
  readonly recordContext?: KafkaStreamsRecordContext | null;
}

export type KafkaStreamsMappedRecord<Key, Value> =
  Pick<KafkaStreamsRecord<Key, Value>, 'key' | 'value'> &
  Partial<Pick<KafkaStreamsRecord<Key, Value>, 'timestamp' | 'headers'>>;

export interface KafkaStreamsKeyValue<Key, Value> {
  readonly key: Key | null;
  readonly value: Value | null;
}

/** @internal */
export interface KafkaStreamsTableGroupChange {
  readonly oldValue: unknown | null;
  readonly newValue: unknown | null;
}

export interface KafkaStreamsRecordContext {
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
  readonly leaderEpoch: number;
}

type MaybePromise<Value> = Value | Promise<Value>;
type UntypedRecord = KafkaStreamsRecord<unknown, unknown>;

export type KafkaStreamsPunctuationType = 'stream_time' | 'wall_clock_time';

export interface KafkaStreamsCancellable {
  cancel(): void;
}

export type KafkaStreamsPunctuator = (timestampMs: bigint) => MaybePromise<void>;

export interface KafkaStreamsProcessorKeyValue<Key, Value> {
  readonly key: Key;
  readonly value: Value;
}

export interface KafkaStreamsProcessorStateStore<Key, Value> {
  get(key: Key): Value | null;
  getWithHeaders(key: Key): KafkaStreamsProcessorStateValueWithHeaders<Value> | null;
  put(key: Key, value: Value | null): void;
  putWithHeaders(key: Key, value: Value | null, headers: readonly KafkaRecordHeader[]): void;
  delete(key: Key): Value | null;
  all(): readonly KafkaStreamsProcessorKeyValue<Key, Value>[];
  range(from: Key | null, to: Key | null): readonly KafkaStreamsProcessorKeyValue<Key, Value>[];
  approximateNumEntries(): bigint;
}

export interface KafkaStreamsProcessorStateValueWithHeaders<Value> {
  readonly value: Value;
  readonly timestamp: bigint;
  readonly headers: readonly KafkaRecordHeader[];
}

export interface KafkaStreamsProcessorContext<Key, Value> {
  readonly applicationId: string;
  taskId(): KafkaStreamsTaskId;
  stateDir(): string;
  appConfigs(): Readonly<Record<string, unknown>>;
  appConfigsWithPrefix(prefix: string): Readonly<Record<string, unknown>>;
  recordMetadata(): KafkaStreamsRecordContext | null;
  headers(): readonly KafkaRecordHeader[];
  currentStreamTimeMs(): bigint;
  currentSystemTimeMs(): bigint;
  keySerde(): KafkaStreamsSerde<Key>;
  valueSerde(): KafkaStreamsSerde<Value>;
  metrics(): KafkaStreamsMetrics;
  getStateStore<StoreKey, StoreValue>(name: string): KafkaStreamsProcessorStateStore<StoreKey, StoreValue>;
  getGlobalStore<StoreKey, StoreValue>(name: string): KafkaStreamsReadOnlyKeyValueStore<StoreKey, StoreValue>;
  schedule(
    intervalMs: bigint,
    type: KafkaStreamsPunctuationType,
    punctuate: KafkaStreamsPunctuator,
  ): KafkaStreamsCancellable;
  schedule(
    startTimeMs: bigint,
    intervalMs: bigint,
    type: KafkaStreamsPunctuationType,
    punctuate: KafkaStreamsPunctuator,
  ): KafkaStreamsCancellable;
  commit(): void;
  forward(record: KafkaStreamsRecord<Key, Value>): void;
}

export interface KafkaStreamsProcessor<KeyIn, ValueIn, KeyOut, ValueOut> {
  init?(context: KafkaStreamsProcessorContext<KeyOut, ValueOut>): MaybePromise<void>;
  process(record: KafkaStreamsRecord<KeyIn, ValueIn>): MaybePromise<void>;
  close?(): MaybePromise<void>;
}

export interface KafkaStreamsFixedKeyProcessor<Key, ValueIn, ValueOut> {
  init?(context: KafkaStreamsProcessorContext<Key, ValueOut>): MaybePromise<void>;
  process(record: KafkaStreamsRecord<Key, ValueIn>): MaybePromise<void>;
  close?(): MaybePromise<void>;
}

export interface KafkaStreamsValueTransformerWithKey<Key, ValueIn, ValueOut> {
  init?(context: KafkaStreamsProcessorContext<Key, ValueOut>): MaybePromise<void>;
  transform(
    key: Key,
    value: ValueIn | null,
    context: KafkaStreamsRecordContext | null,
  ): MaybePromise<ValueOut | null>;
  close?(): MaybePromise<void>;
}

export interface KafkaStreamsProcessorSerde {
  serialize(value: null): Uint8Array | null;
  deserialize(value: Uint8Array | null): unknown | null;
}

export interface KafkaStreamsProcessorStoreOptions {
  readonly name: string;
  readonly keySerde: KafkaStreamsProcessorSerde;
  readonly valueSerde: KafkaStreamsProcessorSerde;
  readonly storeFormat?: 'TIMESTAMPED' | 'HEADERS';
  readonly loggingEnabled?: boolean;
  readonly logConfig?: Readonly<Record<string, string>>;
}

export interface KafkaStreamsProcessOptions<Key, Value> {
  readonly keySerde?: KafkaStreamsSerde<Key>;
  readonly valueSerde?: KafkaStreamsSerde<Value>;
  readonly stateStores?: readonly KafkaStreamsProcessorStoreOptions[];
}

export interface KafkaStreamsStateStore {
  readonly name: string;
  readonly sourceTopic: string;
  readonly keySerde: KafkaStreamsSerde<unknown>;
  readonly valueSerde: KafkaStreamsSerde<unknown>;
  readonly storeFormat?: 'DSL' | 'TIMESTAMPED' | 'HEADERS';
  readonly headersAware?: boolean;
  readonly loggingEnabled?: boolean;
  readonly logConfig?: Readonly<Record<string, string>>;
}

/** @internal */
export interface KafkaStreamsGlobalStateStore {
  readonly name: string;
  readonly sourceTopic: string;
  readonly keySerde: KafkaStreamsSerde<unknown>;
  readonly valueSerde: KafkaStreamsSerde<unknown>;
}

export type KafkaStreamsTableJoinType = 'inner' | 'left' | 'outer';
export type KafkaStreamsWindowJoinType = 'inner' | 'left' | 'outer';

/** @internal */
export type KafkaStreamsOperation =
  | {
    readonly kind: 'map';
    readonly apply: (record: UntypedRecord, context: KafkaStreamsRecordContext | null) =>
      MaybePromise<KafkaStreamsMappedRecord<unknown, unknown> | null>;
  }
  | {
    readonly kind: 'flat-map';
    readonly apply: (record: UntypedRecord, context: KafkaStreamsRecordContext | null) =>
      MaybePromise<Iterable<KafkaStreamsMappedRecord<unknown, unknown>>>;
  }
  | {
    readonly kind: 'filter';
    readonly apply: (record: UntypedRecord, context: KafkaStreamsRecordContext | null) => MaybePromise<boolean>;
    readonly negate: boolean;
  }
  | {
    readonly kind: 'branch';
    readonly router: {
      readonly predicates: readonly ((
        record: UntypedRecord,
        context: KafkaStreamsRecordContext | null,
      ) => MaybePromise<boolean>)[];
      readonly defaultBranchIndex: number | null;
    };
    readonly branchIndex: number;
  }
  | {
    readonly kind: 'peek';
    readonly apply: (record: UntypedRecord, context: KafkaStreamsRecordContext | null) => MaybePromise<void>;
  }
  | {
    readonly kind: 'foreach';
    readonly apply: (record: UntypedRecord, context: KafkaStreamsRecordContext | null) => MaybePromise<void>;
  }
  | {
    readonly kind: 'processor';
    readonly fixedKey: boolean;
    readonly create: () => unknown;
    readonly keySerde: KafkaStreamsSerde<unknown>;
    readonly valueSerde: KafkaStreamsSerde<unknown>;
    readonly stateStores: readonly KafkaStreamsStateStore[];
    readonly streamTimeStores: readonly KafkaStreamsStateStore[];
  }
  | {
    readonly kind: 'aggregate';
    readonly stateStore: KafkaStreamsStateStore;
    readonly sourceTopics?: readonly string[];
    readonly initialize: () => MaybePromise<unknown>;
    readonly aggregate: (
      key: unknown,
      value: unknown,
      aggregate: unknown,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown>;
  }
  | {
    readonly kind: 'windowed-aggregate';
    readonly windowType: 'time';
    readonly stateStore: KafkaStreamsStateStore;
    readonly sourceTopics?: readonly string[];
    readonly streamTimeStore: KafkaStreamsStateStore;
    readonly windows: KafkaStreamsTimeWindows;
    readonly initialize: () => MaybePromise<unknown>;
    readonly aggregate: (
      key: unknown,
      value: unknown,
      aggregate: unknown,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown>;
  }
  | {
    readonly kind: 'windowed-aggregate';
    readonly windowType: 'session';
    readonly stateStore: KafkaStreamsStateStore;
    readonly sourceTopics?: readonly string[];
    readonly streamTimeStore: KafkaStreamsStateStore;
    readonly windows: KafkaStreamsSessionWindows;
    readonly initialize: () => MaybePromise<unknown>;
    readonly aggregate: (
      key: unknown,
      value: unknown,
      aggregate: unknown,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown>;
    readonly merge: (
      key: unknown,
      aggregate: unknown,
      otherAggregate: unknown,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown>;
  }
  | {
    readonly kind: 'windowed-aggregate';
    readonly windowType: 'sliding';
    readonly stateStore: KafkaStreamsStateStore;
    readonly sourceTopics?: readonly string[];
    readonly streamTimeStore: KafkaStreamsStateStore;
    readonly windows: KafkaStreamsSlidingWindows;
    readonly initialize: () => MaybePromise<unknown>;
    readonly aggregate: (
      key: unknown,
      value: unknown,
      aggregate: unknown,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown>;
  }
  | {
    readonly kind: 'table-update';
    readonly stateStore: KafkaStreamsStateStore;
  }
  | {
    readonly kind: 'table-transform';
    readonly stateStore: KafkaStreamsStateStore;
    readonly transform: (
      key: unknown,
      value: unknown,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown>;
  }
  | {
    readonly kind: 'table-group-by';
    readonly stateStore: KafkaStreamsStateStore;
    readonly groupKeySerde: KafkaStreamsSerde<unknown>;
    readonly groupValueSerde: KafkaStreamsSerde<unknown>;
    readonly select: (
      key: unknown,
      value: unknown,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<KafkaStreamsKeyValue<unknown, unknown> | null>;
  }
  | {
    readonly kind: 'table-group-aggregate';
    readonly stateStore: KafkaStreamsStateStore;
    readonly initialize: () => MaybePromise<unknown>;
    readonly add: (
      key: unknown,
      value: unknown,
      aggregate: unknown,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown>;
    readonly subtract: (
      key: unknown,
      value: unknown,
      aggregate: unknown,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown>;
  }
  | {
    readonly kind: 'table-join';
    readonly stateStore: KafkaStreamsStateStore;
    readonly left: boolean;
    readonly joiner: (
      key: unknown,
      streamValue: unknown,
      tableValue: unknown | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown>;
  }
  | {
    readonly kind: 'global-table-join';
    readonly stateStore: KafkaStreamsGlobalStateStore;
    readonly left: boolean;
    readonly keySelector: (
      streamKey: unknown,
      streamValue: unknown,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown | null>;
    readonly joiner: (
      streamKey: unknown,
      tableKey: unknown | null,
      streamValue: unknown,
      tableValue: unknown | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown>;
  }
  | {
    readonly kind: 'table-table-join';
    readonly leftStateStore: KafkaStreamsStateStore;
    readonly rightStateStore: KafkaStreamsStateStore;
    readonly resultStateStore: KafkaStreamsStateStore;
    readonly sourceTopics?: readonly string[];
    readonly joinType: KafkaStreamsTableJoinType;
    readonly side: 'left' | 'right';
    readonly joiner: (
      key: unknown,
      leftValue: unknown | null,
      rightValue: unknown | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown>;
  }
  | {
    readonly kind: 'stream-stream-join';
    readonly leftStateStore: KafkaStreamsStateStore;
    readonly rightStateStore: KafkaStreamsStateStore;
    readonly streamTimeStore: KafkaStreamsStateStore;
    readonly joinType: KafkaStreamsWindowJoinType;
    readonly side: 'left' | 'right';
    readonly leftInputTopic: string;
    readonly rightInputTopic: string;
    readonly windows: KafkaStreamsJoinWindows;
    readonly joiner: (
      key: unknown,
      leftValue: unknown | null,
      rightValue: unknown | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown>;
  };

export interface KafkaStreamsTopologyBranch {
  readonly sourceTopics: readonly string[];
  readonly sourceTopicPatterns?: readonly string[];
  /** @internal */
  readonly sourceGroupId?: number;
  readonly sourceKeySerde: KafkaStreamsSerde<unknown>;
  readonly sourceValueSerde: KafkaStreamsSerde<unknown>;
  readonly operations: readonly KafkaStreamsOperation[];
  readonly sinkTopic: string | null;
  readonly sinkTopicExtractor?: KafkaStreamsTopicNameExtractor<unknown, unknown>;
  readonly sinkPartitioner?: KafkaStreamsPartitioner<unknown, unknown>;
  readonly internalSink?: boolean;
  readonly sinkKeySerde: KafkaStreamsSerde<unknown>;
  readonly sinkValueSerde: KafkaStreamsSerde<unknown>;
}

export interface KafkaStreamsTopology {
  readonly sourceTopics: readonly string[];
  readonly sourceTopicPatterns?: readonly string[];
  readonly branches: readonly KafkaStreamsTopologyBranch[];
  readonly stateStores?: readonly KafkaStreamsStateStore[];
  readonly globalStores?: readonly KafkaStreamsGlobalStateStore[];
  readonly repartitionTopics?: readonly KafkaStreamsRepartitionTopic[];
  /** @internal */
  readonly coPartitionGroups?: readonly (readonly string[])[];
}

export interface KafkaStreamsSourceOptions<Key, Value> {
  readonly keySerde?: KafkaStreamsSerde<Key>;
  readonly valueSerde?: KafkaStreamsSerde<Value>;
}

export type KafkaStreamsTopicSelector = string | RegExp;

export interface KafkaStreamsSinkOptions<Key, Value> {
  readonly keySerde?: KafkaStreamsSerde<Key>;
  readonly valueSerde?: KafkaStreamsSerde<Value>;
  readonly partitioner?: KafkaStreamsPartitioner<Key, Value>;
}

export interface KafkaStreamsTransformOptions<Key, Value> {
  readonly keySerde?: KafkaStreamsSerde<Key>;
  readonly valueSerde?: KafkaStreamsSerde<Value>;
}

export interface KafkaStreamsJoinOptions<Value> {
  readonly name?: string;
  readonly valueSerde?: KafkaStreamsSerde<Value>;
}

export interface KafkaStreamsWindowJoinOptions<Key, Value> extends KafkaStreamsJoinOptions<Value> {
  readonly numberOfPartitions?: number;
  readonly storeName?: string;
  readonly keySerde?: KafkaStreamsSerde<Key>;
}

export interface KafkaStreamsAggregateOptions<Value> {
  readonly storeName?: string;
  readonly valueSerde: KafkaStreamsSerde<Value>;
}

export type KafkaStreamsSessionMerger<Key, AggregateValue> = (
  key: Key,
  aggregate: AggregateValue | null,
  otherAggregate: AggregateValue | null,
  context: KafkaStreamsRecordContext | null,
) => MaybePromise<AggregateValue | null>;

export interface KafkaStreamsTableOptions<Key, Value> {
  readonly name?: string;
  readonly storeName?: string;
  readonly keySerde?: KafkaStreamsSerde<Key>;
  readonly valueSerde?: KafkaStreamsSerde<Value>;
  readonly partitionCountSourceTopic?: string;
}

export interface KafkaStreamsTableTransformOptions<Key, Value> extends KafkaStreamsTableOptions<Key, Value> {
  readonly stateStores?: readonly KafkaStreamsProcessorStoreOptions[];
}

export interface KafkaStreamsTableJoinOptions<Key, Value> {
  readonly storeName?: string;
  readonly keySerde?: KafkaStreamsSerde<Key>;
  readonly valueSerde?: KafkaStreamsSerde<Value>;
}

export interface KafkaStreamsGlobalTableOptions<Key, Value> {
  readonly storeName?: string;
  readonly keySerde?: KafkaStreamsSerde<Key>;
  readonly valueSerde?: KafkaStreamsSerde<Value>;
}

export interface KafkaStreamsTableSourceOptions<Key, Value> {
  readonly storeName?: string;
  readonly keySerde?: KafkaStreamsSerde<Key>;
  readonly valueSerde?: KafkaStreamsSerde<Value>;
}

export type KafkaStreamsToTableOptions<Key, Value> = KafkaStreamsTableOptions<Key, Value>;

export type KafkaStreamsPartitioner<Key, Value> = (
  topic: string,
  key: Key | null,
  value: Value | null,
  headers: readonly KafkaRecordHeader[],
  numberOfPartitions: number,
) => readonly number[] | null;

export type KafkaStreamsTopicNameExtractor<Key, Value> = (
  record: KafkaStreamsRecord<Key, Value>,
  context: KafkaStreamsRecordContext | null,
) => MaybePromise<string>;

export interface KafkaStreamsGroupedOptions<Key, Value> {
  readonly name?: string;
  readonly keySerde?: KafkaStreamsSerde<Key>;
  readonly valueSerde?: KafkaStreamsSerde<Value>;
}

export interface KafkaStreamsTableGroupedOptions<Key, Value> extends KafkaStreamsGroupedOptions<Key, Value> {
  readonly partitionCountSourceTopic?: string;
}

export interface KafkaStreamsRepartitionOptions<Key, Value> {
  readonly name?: string;
  readonly numberOfPartitions?: number;
  readonly partitionCountSourceTopic?: string;
  readonly keySerde?: KafkaStreamsSerde<Key>;
  readonly valueSerde?: KafkaStreamsSerde<Value>;
  readonly partitioner?: KafkaStreamsPartitioner<Key, Value>;
}

export interface KafkaStreamsRepartitionTopic {
  readonly name: string;
  readonly sourceTopics: readonly string[];
  readonly sourceTopicPatterns?: readonly string[];
  readonly numberOfPartitions?: number;
  readonly partitionCountSourceTopic?: string;
  readonly partitioner?: KafkaStreamsPartitioner<unknown, unknown>;
}

export function stateStoresForOperation(operation: KafkaStreamsOperation): readonly KafkaStreamsStateStore[] {
  switch (operation.kind) {
    case 'aggregate':
    case 'table-update':
    case 'table-transform':
      return [operation.stateStore];
    case 'table-group-by':
      return [operation.stateStore];
    case 'table-group-aggregate':
      return [operation.stateStore];
    case 'windowed-aggregate':
      return [operation.stateStore, operation.streamTimeStore];
    case 'table-join':
      return [operation.stateStore];
    case 'processor':
      return [...operation.stateStores, ...operation.streamTimeStores];
    case 'table-table-join':
      return [operation.leftStateStore, operation.rightStateStore, operation.resultStateStore];
    case 'stream-stream-join':
      return [operation.leftStateStore, operation.rightStateStore, operation.streamTimeStore];
    default:
      return [];
  }
}
