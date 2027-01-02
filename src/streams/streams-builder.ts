import { KafkaProtocolError } from '../errors.js';
import { createKafkaStreamsSplitPaths, KafkaKBranchedStream } from './streams-branching.js';
import { registerKafkaStreamsPrint } from './streams-print-runtime.js';
import type {
  KafkaStreamsBranchPredicate,
  KafkaStreamsSplitOptions,
} from './streams-branching.js';
import type { KafkaStreamsPrintOptions } from './streams-print-runtime.js';
import {
  kafkaStreamsBytesSerde,
  kafkaStreamsLongSerde,
  kafkaStreamsStringSerde,
  type KafkaStreamsSerde,
} from './serde.js';
import { createKafkaStreamsTableSource, KafkaKGlobalTable, KafkaKTable } from './streams-table.js';
import { createKafkaKGroupedTable, type KafkaKGroupedTable } from './streams-grouped-table.js';
import { KafkaKGroupedStream } from './streams-grouped-stream.js';
import {
  appendOperationToPaths,
  isStateBranchCovered,
  requiresWindowJoinRepartition,
  sourceTopicPatternsForPaths,
  sourceTopicsForPaths,
  stateBranchForPath,
  stateStoreForPaths,
} from './streams-topology-utils.js';
import { kafkaStreamsPatternFromRegExp } from './streams-pattern.js';
import {
  createKafkaStreamsProcessorInputPaths,
  createKafkaStreamsProcessorOperation,
} from './streams-processor-builder.js';
import {
  validateJoinOptions,
  validateRepartitionOptions,
  validateStreamsTopicName,
  validateWindowJoinOptions,
} from './streams-options-validation.js';
import {
  createKafkaStreamsFlatMapValuesOperation,
  createKafkaStreamsFlatMapValuesOperationWithoutKey,
  createKafkaStreamsMapValuesOperation,
  createKafkaStreamsMapValuesOperationWithoutKey,
  type KafkaStreamsValueMapper,
  type KafkaStreamsValueMapperWithKey,
} from './streams-stateless-operators.js';
import {
  KafkaStreamsJoinWindows,
  kafkaStreamsWindowJoinEntriesSerde,
} from './streams-windows.js';
import {
  stateStoresForOperation,
  type KafkaStreamsGlobalStateStore,
  type KafkaStreamsGlobalTableOptions,
  type KafkaStreamsGroupedOptions,
  type KafkaStreamsJoinOptions,
  type KafkaStreamsKeyValue,
  type KafkaStreamsMappedRecord,
  type KafkaStreamsOperation,
  type KafkaStreamsPartitioner,
  type KafkaStreamsFixedKeyProcessor,
  type KafkaStreamsProcessOptions,
  type KafkaStreamsProcessor,
  type KafkaStreamsProcessorStoreOptions,
  type KafkaStreamsRecord,
  type KafkaStreamsRecordContext,
  type KafkaStreamsRepartitionOptions,
  type KafkaStreamsRepartitionTopic,
  type KafkaStreamsSinkOptions,
  type KafkaStreamsSourceOptions,
  type KafkaStreamsStateStore,
  type KafkaStreamsTableOptions,
  type KafkaStreamsTableGroupedOptions,
  type KafkaStreamsTableSourceOptions,
  type KafkaStreamsToTableOptions,
  type KafkaStreamsTopology,
  type KafkaStreamsTopologyBranch,
  type KafkaStreamsTopicSelector,
  type KafkaStreamsTransformOptions,
  type KafkaStreamsTopicNameExtractor,
  type KafkaStreamsWindowJoinOptions,
  type KafkaStreamsWindowJoinType,
} from './streams-types.js';
import type { KafkaStreamsPath } from './stream-path.js';
export type { KafkaStreamsPath } from './stream-path.js';

export type {
  KafkaStreamsAggregateOptions,
  KafkaStreamsGlobalStateStore,
  KafkaStreamsGlobalTableOptions,
  KafkaStreamsGroupedOptions,
  KafkaStreamsJoinOptions,
  KafkaStreamsKeyValue,
  KafkaStreamsMappedRecord,
  KafkaStreamsOperation,
  KafkaStreamsPartitioner,
  KafkaStreamsFixedKeyProcessor,
  KafkaStreamsValueTransformerWithKey,
  KafkaStreamsProcessOptions,
  KafkaStreamsProcessor,
  KafkaStreamsCancellable,
  KafkaStreamsProcessorContext,
  KafkaStreamsProcessorKeyValue,
  KafkaStreamsProcessorSerde,
  KafkaStreamsProcessorStateStore,
  KafkaStreamsProcessorStoreOptions,
  KafkaStreamsPunctuationType,
  KafkaStreamsPunctuator,
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
  KafkaStreamsRepartitionOptions,
  KafkaStreamsRepartitionTopic,
  KafkaStreamsSinkOptions,
  KafkaStreamsSourceOptions,
  KafkaStreamsSessionMerger,
  KafkaStreamsStateStore,
  KafkaStreamsTableJoinOptions,
  KafkaStreamsTableGroupedOptions,
  KafkaStreamsTableJoinType,
  KafkaStreamsTableOptions,
  KafkaStreamsTableTransformOptions,
  KafkaStreamsToTableOptions,
  KafkaStreamsTopology,
  KafkaStreamsTopologyBranch,
  KafkaStreamsTopicSelector,
  KafkaStreamsTransformOptions,
  KafkaStreamsTopicNameExtractor,
  KafkaStreamsWindowJoinOptions,
  KafkaStreamsWindowJoinType,
  KafkaStreamsWindowedKey,
} from './streams-types.js';

export { KafkaKBranchedStream } from './streams-branching.js';
export type {
  KafkaStreamsBranchOptions,
  KafkaStreamsBranchPredicate,
  KafkaStreamsSplitOptions,
} from './streams-branching.js';
export type { KafkaStreamsPrintOptions } from './streams-print-runtime.js';

type UntypedRecord = KafkaStreamsRecord<unknown, unknown>;
type MaybePromise<Value> = Value | Promise<Value>;

export class KafkaStreamsBuilder {
  private readonly branches: KafkaStreamsTopologyBranch[] = [];
  private readonly stateBranches: KafkaStreamsTopologyBranch[] = [];
  private readonly repartitionTopics: KafkaStreamsRepartitionTopic[] = [];
  private readonly globalStores: KafkaStreamsGlobalStateStore[] = [];
  private readonly coPartitionGroups: string[][] = [];
  private readonly externalSourceTopics = new Set<string>();
  private built = false;
  private nextSourceGroupId = 0;
  private nextStateStoreId = 0;
  private nextRepartitionId = 0;

  /** @internal */
  ownsGroupedStream(value: unknown): boolean {
    return value instanceof KafkaKGroupedStream && value.belongsToBuilder(this);
  }

  /** @internal */
  streamFromPaths<Key, Value>(
    paths: readonly KafkaStreamsPath[],
    keySerde: KafkaStreamsSerde<Key>,
    valueSerde: KafkaStreamsSerde<Value>,
  ): KafkaKStream<Key, Value> {
    const first = paths[0];
    if (!first) throw new KafkaProtocolError('Kafka Streams require at least one source path');
    return new KafkaKStream(
      this,
      sourceTopicsForPaths(paths),
      first.sourceKeySerde,
      first.sourceValueSerde,
      keySerde,
      valueSerde,
      first.operations,
      paths.every((path) => path.keyPartitioned),
      paths,
    );
  }

  stream<Key = Uint8Array, Value = Uint8Array>(
    topics: KafkaStreamsTopicSelector | readonly KafkaStreamsTopicSelector[],
    options: KafkaStreamsSourceOptions<Key, Value> = {},
  ): KafkaKStream<Key, Value> {
    this.assertMutable();
    const selectors: readonly KafkaStreamsTopicSelector[] = Array.isArray(topics) ? topics : [topics];
    if (selectors.length === 0) {
      throw new KafkaProtocolError('Kafka Streams sources require one or more topic selectors');
    }
    const sourceTopics: string[] = [];
    const sourceTopicPatterns: string[] = [];
    for (const selector of selectors) {
      if (typeof selector === 'string') {
        if (selector.trim().length === 0) {
          throw new KafkaProtocolError('Kafka Streams source topic names must not be blank');
        }
        if (sourceTopics.includes(selector)) {
          throw new KafkaProtocolError('Kafka Streams source topic names must be unique');
        }
        sourceTopics.push(selector);
      } else if (selector instanceof RegExp) {
        const pattern = kafkaStreamsPatternFromRegExp(selector);
        if (sourceTopicPatterns.includes(pattern)) {
          throw new KafkaProtocolError('Kafka Streams source topic patterns must be unique');
        }
        sourceTopicPatterns.push(pattern);
      } else {
        throw new KafkaProtocolError('Kafka Streams sources require topic names or RegExp values');
      }
    }
    if (sourceTopics.some((topic) => this.repartitionTopics.some(({ name }) => name === topic))) {
      throw new KafkaProtocolError('Kafka Streams source topics cannot reuse an internal repartition topic name');
    }
    for (const topic of sourceTopics) {
      this.externalSourceTopics.add(topic);
    }
    const sourceGroupId = this.nextSourceGroupId++;
    const sourceKeySerde = (options.keySerde ?? kafkaStreamsBytesSerde) as KafkaStreamsSerde<Key>;
    const sourceValueSerde = (options.valueSerde ?? kafkaStreamsBytesSerde) as KafkaStreamsSerde<Value>;
    const sourcePath: KafkaStreamsPath = {
      sourceTopics,
      sourceTopicPatterns,
      sourceGroupId,
      sourceKeySerde: sourceKeySerde as KafkaStreamsSerde<unknown>,
      sourceValueSerde: sourceValueSerde as KafkaStreamsSerde<unknown>,
      operations: [],
      keyPartitioned: true,
    };
    return new KafkaKStream(
      this,
      sourceTopics,
      sourcePath.sourceKeySerde,
      sourcePath.sourceValueSerde,
      sourceKeySerde,
      sourceValueSerde,
      [],
      true,
      [sourcePath],
      sourceTopicPatterns,
    );
  }

  table<Key = Uint8Array, Value = Uint8Array>(topic: string, options: KafkaStreamsTableSourceOptions<Key, Value> = {}): KafkaKTable<Key, Value> {
    return createKafkaStreamsTableSource(this, topic, options);
  }

  globalTable<Key = Uint8Array, Value = Uint8Array>(
    topic: string,
    options: KafkaStreamsGlobalTableOptions<Key, Value> = {},
  ): KafkaKGlobalTable<Key, Value> {
    this.assertMutable();
    if (typeof topic !== 'string' || topic.trim().length === 0) {
      throw new KafkaProtocolError('Kafka Streams global table requires a non-empty source topic');
    }
    validateStreamsTopicName(topic, 'global table source topic');
    if (this.repartitionTopics.some(({ name }) => name === topic)) {
      throw new KafkaProtocolError('Kafka Streams global table source cannot reuse an internal repartition topic name');
    }
    if (options === null || typeof options !== 'object') {
      throw new KafkaProtocolError('Kafka Streams global table options must be an object');
    }
    const name = options.storeName ??
      `KTABLE-GLOBAL-STATE-STORE-${String(this.nextStateStoreId++).padStart(10, '0')}`;
    validateStreamsTopicName(name, 'global state store');
    const stateStore: KafkaStreamsGlobalStateStore = Object.freeze({
      name,
      sourceTopic: topic,
      keySerde: (options.keySerde ?? kafkaStreamsBytesSerde) as KafkaStreamsSerde<unknown>,
      valueSerde: (options.valueSerde ?? kafkaStreamsBytesSerde) as KafkaStreamsSerde<unknown>,
    });
    this.globalStores.push(stateStore);
    this.externalSourceTopics.add(topic);
    return new KafkaKGlobalTable(this, stateStore);
  }

  build(): KafkaStreamsTopology {
    this.assertMutable();
    for (const branch of [...this.stateBranches].reverse()) {
      if (!isStateBranchCovered(branch, this.branches)) {
        this.branches.push(branch);
      }
    }
    if (this.branches.length === 0) {
      throw new KafkaProtocolError('Kafka Streams topology requires at least one sink or state store');
    }
    const sourceTopics = [...new Set(this.branches.flatMap(({ sourceTopics: topics }) => topics))];
    const sourceTopicPatterns = [...new Set(this.branches.flatMap(({ sourceTopicPatterns: patterns = [] }) => patterns))];
    const stateStores = new Map<string, KafkaStreamsStateStore>();
    for (const branch of this.branches) {
      for (const operation of branch.operations) {
        for (const stateStore of stateStoresForOperation(operation)) {
          const existing = stateStores.get(stateStore.name);
          if (existing !== undefined && existing !== stateStore) {
            throw new KafkaProtocolError(`Kafka Streams state store name ${stateStore.name} is used more than once`);
          }
          stateStores.set(stateStore.name, stateStore);
        }
      }
    }
    const storeNames = new Set(stateStores.keys());
    for (const globalStore of this.globalStores) {
      if (storeNames.has(globalStore.name)) {
        throw new KafkaProtocolError(`Kafka Streams state store name ${globalStore.name} is used more than once`);
      }
      storeNames.add(globalStore.name);
    }
    this.built = true;
    return Object.freeze({
      sourceTopics: Object.freeze(sourceTopics),
      sourceTopicPatterns: Object.freeze(sourceTopicPatterns),
      branches: Object.freeze(this.branches.map((branch) => Object.freeze(branch))),
      stateStores: Object.freeze([...stateStores.values()]),
      globalStores: Object.freeze([...this.globalStores]),
      repartitionTopics: Object.freeze(this.repartitionTopics.map((topic) => Object.freeze(topic))),
      coPartitionGroups: Object.freeze(this.coPartitionGroups.map((topics) => Object.freeze([...topics]))),
    });
  }

  /** @internal */
  addBranch(branch: KafkaStreamsTopologyBranch): void {
    this.assertMutable();
    this.branches.push(branch);
  }

  /** @internal */
  registerStateBranch(branch: KafkaStreamsTopologyBranch): void {
    this.assertMutable();
    this.stateBranches.push(branch);
  }

  /** @internal */
  registerCoPartitionGroup(topics: readonly string[]): void {
    this.assertMutable();
    const uniqueTopics = [...new Set(topics)];
    if (uniqueTopics.some((topic) => typeof topic !== 'string' || topic.length === 0)) {
      throw new KafkaProtocolError('Kafka Streams co-group inputs require non-empty topic names');
    }
    if (uniqueTopics.length > 1) {
      this.coPartitionGroups.push(uniqueTopics);
    }
  }

  /** @internal */
  createStateStore(
    sourceTopic: string,
    keySerde: KafkaStreamsSerde<unknown>,
    valueSerde: KafkaStreamsSerde<unknown>,
    requestedName?: string,
    defaultNamePrefix = 'KSTREAM-AGGREGATE-STATE-STORE',
    options: Pick<KafkaStreamsProcessorStoreOptions, 'loggingEnabled' | 'logConfig' | 'storeFormat'> = {},
  ): KafkaStreamsStateStore {
    this.assertMutable();
    const name = requestedName ??
      `${defaultNamePrefix}-${String(this.nextStateStoreId++).padStart(10, '0')}`;
    if (typeof name !== 'string' || name.trim().length === 0 || name.length > 249 ||
      !/^[a-zA-Z0-9._-]+$/.test(name) || name === '.' || name === '..') {
      throw new KafkaProtocolError('Kafka Streams state store name must be a valid Kafka topic name');
    }
    return Object.freeze({
      name,
      sourceTopic,
      keySerde,
      valueSerde, storeFormat: options.storeFormat ?? 'DSL', headersAware: options.storeFormat === 'HEADERS',
      ...(options.loggingEnabled === undefined ? {} : { loggingEnabled: options.loggingEnabled }),
      ...(options.logConfig === undefined ? {} : { logConfig: Object.freeze({ ...options.logConfig }) }),
    });
  }

  /** @internal */
  createRepartitionTopic<Key, Value>(
    paths: readonly KafkaStreamsPath[],
    keySerde: KafkaStreamsSerde<Key>,
    valueSerde: KafkaStreamsSerde<Value>,
    options: KafkaStreamsRepartitionOptions<Key, Value> = {},
    defaultName?: string,
    partitionCountSourceTopic?: string,
  ): string {
    this.assertMutable();
    validateRepartitionOptions(options);
    const prefix = options.name ?? defaultName ??
      `KSTREAM-REPARTITION-${String(this.nextRepartitionId++).padStart(10, '0')}`;
    if (typeof prefix !== 'string' || prefix.trim().length === 0) {
      throw new KafkaProtocolError('Kafka Streams repartition name must be a non-empty string');
    }
    const name = `${prefix}-repartition`;
    validateStreamsTopicName(name, 'repartition topic');
    const sourceTopics = sourceTopicsForPaths(paths);
    const sourceTopicPatterns = sourceTopicPatternsForPaths(paths);
    if ((sourceTopics.length === 0 && sourceTopicPatterns.length === 0) ||
      sourceTopics.some((topic) => typeof topic !== 'string' || topic.length === 0)) {
      throw new KafkaProtocolError('Kafka Streams repartition requires one or more source topics');
    }
    if (this.externalSourceTopics.has(name)) {
      throw new KafkaProtocolError(`Kafka Streams repartition topic ${name} conflicts with a source topic`);
    }
    if (this.repartitionTopics.some((topic) => topic.name === name)) {
      throw new KafkaProtocolError(`Kafka Streams repartition topic ${name} is used more than once`);
    }
    const topic: KafkaStreamsRepartitionTopic = Object.freeze({
      name,
      sourceTopics: Object.freeze([...sourceTopics]),
      sourceTopicPatterns: Object.freeze([...sourceTopicPatterns]),
      ...(options.numberOfPartitions === undefined ? {} : { numberOfPartitions: options.numberOfPartitions }),
      ...(partitionCountSourceTopic === undefined ? {} : { partitionCountSourceTopic }),
      ...(options.partitioner === undefined
        ? {}
        : { partitioner: options.partitioner as KafkaStreamsPartitioner<unknown, unknown> }),
    });
    this.repartitionTopics.push(topic);
    for (const path of paths) {
      this.addBranch({
        sourceTopics: path.sourceTopics,
        sourceTopicPatterns: path.sourceTopicPatterns ?? [],
        ...(path.sourceGroupId === undefined ? {} : { sourceGroupId: path.sourceGroupId }),
        sourceKeySerde: path.sourceKeySerde,
        sourceValueSerde: path.sourceValueSerde,
        operations: path.operations,
        sinkTopic: name,
        internalSink: true,
        sinkKeySerde: (options.keySerde ?? keySerde) as KafkaStreamsSerde<unknown>,
        sinkValueSerde: (options.valueSerde ?? valueSerde) as KafkaStreamsSerde<unknown>,
      });
    }
    return name;
  }

  private assertMutable(): void {
    if (this.built) {
      throw new KafkaProtocolError('Kafka Streams builder has already built its topology');
    }
  }
}

export class KafkaKStream<Key, Value> {
  private readonly paths: readonly KafkaStreamsPath[];

  constructor(
    private readonly builder: KafkaStreamsBuilder,
    private readonly sourceTopics: readonly string[],
    private readonly sourceKeySerde: KafkaStreamsSerde<unknown>,
    private readonly sourceValueSerde: KafkaStreamsSerde<unknown>,
    private readonly keySerde: KafkaStreamsSerde<Key>,
    private readonly valueSerde: KafkaStreamsSerde<Value>,
    private readonly operations: readonly KafkaStreamsOperation[],
    private readonly keyPartitioned: boolean,
    paths?: readonly KafkaStreamsPath[],
    sourceTopicPatterns: readonly string[] = [],
  ) {
    this.paths = paths ?? [{
      sourceTopics,
      sourceTopicPatterns,
      sourceKeySerde,
      sourceValueSerde,
      operations,
      keyPartitioned,
    }];
  }

  /** @internal */
  windowGraceMs(): number | undefined {
    const grace = this.paths.map(({ operations }) => [...operations].reverse()
      .find((operation) => operation.kind === 'windowed-aggregate')).map((operation) =>
      operation?.kind === 'windowed-aggregate' ? operation.windows.graceMs : undefined);
    return grace[0] !== undefined && grace.every((period) => period === grace[0]) ? grace[0] : undefined;
  }

  groupByKey(
    options: KafkaStreamsGroupedOptions<Key, Value> = {},
  ): KafkaKGroupedStream<Key, Value> {
    if (options === null || typeof options !== 'object') {
      throw new KafkaProtocolError('Kafka Streams groupByKey options must be an object');
    }
    if (options.name !== undefined && (typeof options.name !== 'string' || options.name.trim().length === 0)) {
      throw new KafkaProtocolError('Kafka Streams grouped stream name must be a non-empty string');
    }
    const keySerde = options.keySerde ?? this.keySerde;
    return new KafkaKGroupedStream(
      this.builder,
      this.paths,
      keySerde,
      options.valueSerde ?? this.valueSerde,
      keySerde !== this.keySerde || this.paths.some((path) => !path.keyPartitioned) ||
        sourceTopicsForPaths(this.paths).length !== 1 || sourceTopicPatternsForPaths(this.paths).length > 0,
      options.name,
    );
  }

  merge(otherStream: KafkaKStream<Key, Value>): KafkaKStream<Key, Value> {
    if (!(otherStream instanceof KafkaKStream) || otherStream.builder !== this.builder) {
      throw new KafkaProtocolError('Kafka Streams merge requires another stream from the same builder');
    }
    const paths = [...this.paths, ...otherStream.paths];
    const firstPath = paths[0]!;
    return new KafkaKStream(
      this.builder,
      sourceTopicsForPaths(paths),
      firstPath.sourceKeySerde,
      firstPath.sourceValueSerde,
      this.keySerde,
      this.valueSerde,
      firstPath.operations,
      paths.every((path) => path.keyPartitioned),
      paths,
    );
  }

  split(options: KafkaStreamsSplitOptions = {}): KafkaKBranchedStream<Key, Value> {
    if (options === null || typeof options !== 'object') {
      throw new KafkaProtocolError('Kafka Streams split options must be an object');
    }
    if (options.prefix !== undefined &&
      (typeof options.prefix !== 'string' || options.prefix.trim().length === 0)) {
      throw new KafkaProtocolError('Kafka Streams split prefix must be a non-empty string');
    }
    return new KafkaKBranchedStream(this, options.prefix ?? '');
  }

  /** @internal */
  createSplitBranches(
    predicates: readonly KafkaStreamsBranchPredicate<Key, Value>[],
    includeDefault: boolean,
  ): KafkaKStream<Key, Value>[] {
    const pathsByBranch = createKafkaStreamsSplitPaths(this.paths, predicates, includeDefault);
    return pathsByBranch.map((paths) => {
      const firstPath = paths[0]!;
      return new KafkaKStream(
        this.builder,
        sourceTopicsForPaths(paths),
        firstPath.sourceKeySerde,
        firstPath.sourceValueSerde,
        this.keySerde,
        this.valueSerde,
        firstPath.operations,
        paths.every((path) => path.keyPartitioned),
        paths,
      );
    });
  }

  /** @internal */
  appendTableTableJoin<OutputValue>(
    operation: Extract<KafkaStreamsOperation, { readonly kind: 'table-table-join' }>,
    valueSerde: KafkaStreamsSerde<OutputValue>,
  ): KafkaKStream<Key, OutputValue> {
    return this.append({ ...operation, sourceTopics: sourceTopicsForPaths(this.paths) }, this.keySerde, valueSerde, true);
  }

  /** @internal */
  registerCoPartitionWith<OtherKey, OtherValue>(other: KafkaKStream<OtherKey, OtherValue>): void {
    if (other.builder !== this.builder) {
      throw new KafkaProtocolError('Kafka Streams co-partitioning requires streams from the same builder');
    }
    this.builder.registerCoPartitionGroup([...this.sourceTopics, ...other.sourceTopics]);
  }

  /** @internal */
  createTableJoinStateStore<OutputValue>(
    sourceTopic: string, keySerde: KafkaStreamsSerde<unknown>, valueSerde: KafkaStreamsSerde<OutputValue>,
    storeName?: string,
    defaultNamePrefix = 'KTABLE-JOIN-STATE-STORE',
  ): KafkaStreamsStateStore {
    return this.builder.createStateStore(
      sourceTopic, keySerde, valueSerde as KafkaStreamsSerde<unknown>, storeName, defaultNamePrefix,
    );
  }

  groupBy<NextKey>(
    mapper: (
      key: Key | null,
      value: Value | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<NextKey | null>,
    options: KafkaStreamsGroupedOptions<NextKey, Value> = {},
  ): KafkaKGroupedStream<NextKey, Value> {
    if (typeof mapper !== 'function') {
      throw new KafkaProtocolError('Kafka Streams groupBy requires a key selector function');
    }
    if (options === null || typeof options !== 'object') {
      throw new KafkaProtocolError('Kafka Streams groupBy options must be an object');
    }
    if (options.name !== undefined && (typeof options.name !== 'string' || options.name.trim().length === 0)) {
      throw new KafkaProtocolError('Kafka Streams grouped stream name must be a non-empty string');
    }
    const operation: KafkaStreamsOperation = {
      kind: 'map',
      apply: async (record, context) => ({
        key: await mapper(record.key as Key | null, record.value as Value | null, context),
        value: record.value,
      }),
    };
    const paths = appendOperationToPaths(this.paths, operation, false);
    return new KafkaKGroupedStream(
      this.builder,
      paths,
      options.keySerde ?? this.keySerde as unknown as KafkaStreamsSerde<NextKey>,
      options.valueSerde ?? this.valueSerde,
      true,
      options.name,
    );
  }

  repartition(
    options: KafkaStreamsRepartitionOptions<Key, Value> = {},
  ): KafkaKStream<Key, Value> {
    const keySerde = options.keySerde ?? this.keySerde;
    const valueSerde = options.valueSerde ?? this.valueSerde;
    const topic = this.builder.createRepartitionTopic(
      this.paths,
      keySerde,
      valueSerde,
      options,
      undefined,
      options.partitionCountSourceTopic,
    );
    return new KafkaKStream(
      this.builder,
      [topic],
      keySerde as KafkaStreamsSerde<unknown>,
      valueSerde as KafkaStreamsSerde<unknown>,
      keySerde,
      valueSerde,
      [],
      true,
    );
  }

  toTable(options: KafkaStreamsToTableOptions<Key, Value> = {}): KafkaKTable<Key, Value> {
    return this.materializeTable(options);
  }

  /** @internal */
  groupTableBy<GroupKey, GroupValue>(
    selector: (
      key: Key,
      value: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<KafkaStreamsKeyValue<GroupKey, GroupValue> | null>,
    options: KafkaStreamsTableGroupedOptions<GroupKey, GroupValue>,
  ): KafkaKGroupedTable<GroupKey, GroupValue> {
    return createKafkaKGroupedTable({
      builder: this.builder,
      paths: this.paths,
      keySerde: this.keySerde,
      valueSerde: this.valueSerde,
      selector,
      options,
    });
  }

  /** @internal */
  toTableWithTransform<OutputValue>(
    transform: (
      key: Key,
      value: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    options: KafkaStreamsTableOptions<Key, OutputValue> = {},
  ): KafkaKTable<Key, OutputValue> {
    if (typeof transform !== 'function') {
      throw new KafkaProtocolError('Kafka Streams table transform requires a function');
    }
    return this.materializeTable(options, transform);
  }

  private materializeTable<OutputValue = Value>(
    options: KafkaStreamsTableOptions<Key, OutputValue>,
    transform?: (
      key: Key,
      value: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
  ): KafkaKTable<Key, OutputValue> {
    if (options === null || typeof options !== 'object') {
      throw new KafkaProtocolError('Kafka Streams toTable options must be an object');
    }
    if (options.name !== undefined && (typeof options.name !== 'string' || options.name.trim().length === 0)) {
      throw new KafkaProtocolError('Kafka Streams toTable name must be a non-empty string');
    }
    const sourceTopics = sourceTopicsForPaths(this.paths);
    const sourceTopicPatterns = sourceTopicPatternsForPaths(this.paths);
    if (sourceTopics.length === 0 && sourceTopicPatterns.length === 0) {
      throw new KafkaProtocolError('Kafka Streams toTable requires one or more source topics');
    }
    const keySerde = options.keySerde ?? this.keySerde;
    const valueSerde = options.valueSerde ?? this.valueSerde as unknown as KafkaStreamsSerde<OutputValue>;
    let stateStore = this.builder.createStateStore(
      sourceTopics[0] ?? sourceTopicPatterns[0]!,
      keySerde as KafkaStreamsSerde<unknown>,
      valueSerde as KafkaStreamsSerde<unknown>,
      options.storeName,
      transform === undefined
        ? 'KSTREAM-TO-TABLE-STATE-STORE'
        : 'KTABLE-TRANSFORM-STATE-STORE',
    );
    let tablePaths: readonly KafkaStreamsPath[] = this.paths;
    const requiresRepartition = sourceTopicPatterns.length > 0 || this.paths.some((path) => !path.keyPartitioned) ||
      sourceTopics.length !== 1 || keySerde !== this.keySerde;
    if (requiresRepartition) {
      const topic = this.builder.createRepartitionTopic(
        this.paths,
        keySerde,
        valueSerde,
        options.name === undefined ? {} : { name: options.name },
        options.storeName ?? stateStore.name,
        options.partitionCountSourceTopic,
      );
      stateStore = Object.freeze({ ...stateStore, sourceTopic: topic });
      tablePaths = [{
        sourceTopics: [topic],
        sourceKeySerde: keySerde as KafkaStreamsSerde<unknown>,
        sourceValueSerde: valueSerde as KafkaStreamsSerde<unknown>,
        operations: [],
        keyPartitioned: true,
      }];
    }
    const operation: KafkaStreamsOperation = transform === undefined
      ? { kind: 'table-update', stateStore }
      : {
        kind: 'table-transform',
        stateStore,
        transform: (key, value, context) => transform(key as Key, value as Value, context),
      };
    const paths = appendOperationToPaths(tablePaths, operation, true);
    const firstPath = paths[0]!;
    const stream = new KafkaKStream(
      this.builder,
      sourceTopicsForPaths(paths),
      firstPath.sourceKeySerde,
      firstPath.sourceValueSerde,
      keySerde,
      valueSerde,
      firstPath.operations,
      paths.every((path) => path.keyPartitioned),
      paths,
    );
    return new KafkaKTable(stream, stateStore);
  }

  join<RightValue, OutputValue>(
    table: KafkaKTable<Key, RightValue>,
    joiner: (
      key: Key,
      streamValue: Value,
      tableValue: RightValue,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    options?: KafkaStreamsJoinOptions<OutputValue>,
  ): KafkaKStream<Key, OutputValue>;
  join<GlobalKey, GlobalValue, OutputValue>(
    table: KafkaKGlobalTable<GlobalKey, GlobalValue>,
    keySelector: (
      streamKey: Key | null,
      streamValue: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<GlobalKey | null>,
    joiner: (
      streamKey: Key | null,
      tableKey: GlobalKey,
      streamValue: Value,
      tableValue: GlobalValue,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    options?: KafkaStreamsJoinOptions<OutputValue>,
  ): KafkaKStream<Key, OutputValue>;
  join<RightValue, OutputValue>(
    stream: KafkaKStream<Key, RightValue>,
    joiner: (
      key: Key,
      leftValue: Value,
      rightValue: RightValue,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    windows: KafkaStreamsJoinWindows,
    options?: KafkaStreamsWindowJoinOptions<Key, OutputValue>,
  ): KafkaKStream<Key, OutputValue>;
  join<RightValue, OutputValue>(
    other: unknown,
    joiner: unknown,
    windowsOrOptions: unknown = {},
    windowOptions: unknown = {},
  ): KafkaKStream<Key, OutputValue> {
    if (typeof joiner !== 'function') {
      throw new KafkaProtocolError('Kafka Streams join requires a joiner function');
    }
    if (other instanceof KafkaKGlobalTable) {
      if (typeof windowsOrOptions !== 'function') {
        throw new KafkaProtocolError('Kafka Streams global table join requires a key selector and joiner');
      }
      if (windowOptions instanceof KafkaStreamsJoinWindows) {
        throw new KafkaProtocolError('Kafka Streams global table joins do not accept join windows');
      }
      const options = windowOptions as KafkaStreamsJoinOptions<OutputValue>;
      validateJoinOptions(options);
      return this.joinGlobalTable(
        other,
        joiner as (
          streamKey: Key | null,
          streamValue: Value,
          context: KafkaStreamsRecordContext | null,
        ) => MaybePromise<unknown | null>,
        windowsOrOptions as (
          streamKey: Key | null,
          tableKey: unknown | null,
          streamValue: Value,
          tableValue: unknown | null,
          context: KafkaStreamsRecordContext | null,
        ) => MaybePromise<OutputValue | null>,
        false,
        options,
      );
    }
    if (other instanceof KafkaKTable) {
      if (windowsOrOptions instanceof KafkaStreamsJoinWindows) {
        throw new KafkaProtocolError('Kafka Streams stream-table joins do not accept join windows');
      }
      const options = windowsOrOptions as KafkaStreamsJoinOptions<OutputValue>;
      validateJoinOptions(options);
      return this.joinTable(other, (key, streamValue, tableValue, context) =>
        (joiner as (
          key: Key,
          streamValue: Value,
          tableValue: RightValue,
          context: KafkaStreamsRecordContext | null,
        ) => MaybePromise<OutputValue | null>)(key as Key, streamValue as Value, tableValue as RightValue, context),
      false, options);
    }
    if (other instanceof KafkaKStream && windowsOrOptions instanceof KafkaStreamsJoinWindows) {
      const options = windowOptions as KafkaStreamsWindowJoinOptions<Key, OutputValue>;
      validateWindowJoinOptions(options);
      return this.joinStreams(other, joiner as unknown as (
        key: Key | null,
        leftValue: Value | null,
        rightValue: RightValue | null,
        context: KafkaStreamsRecordContext | null,
      ) => MaybePromise<OutputValue | null>, 'inner', windowsOrOptions, options);
    }
    throw new KafkaProtocolError('Kafka Streams join requires a table or stream and matching join options');
  }

  leftJoin<RightValue, OutputValue>(
    table: KafkaKTable<Key, RightValue>,
    joiner: (
      key: Key | null,
      streamValue: Value,
      tableValue: RightValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    options?: KafkaStreamsJoinOptions<OutputValue>,
  ): KafkaKStream<Key, OutputValue>;
  leftJoin<GlobalKey, GlobalValue, OutputValue>(
    table: KafkaKGlobalTable<GlobalKey, GlobalValue>,
    keySelector: (
      streamKey: Key | null,
      streamValue: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<GlobalKey | null>,
    joiner: (
      streamKey: Key | null,
      tableKey: GlobalKey | null,
      streamValue: Value,
      tableValue: GlobalValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    options?: KafkaStreamsJoinOptions<OutputValue>,
  ): KafkaKStream<Key, OutputValue>;
  leftJoin<RightValue, OutputValue>(
    stream: KafkaKStream<Key, RightValue>,
    joiner: (
      key: Key | null,
      leftValue: Value,
      rightValue: RightValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    windows: KafkaStreamsJoinWindows,
    options?: KafkaStreamsWindowJoinOptions<Key, OutputValue>,
  ): KafkaKStream<Key, OutputValue>;
  leftJoin<RightValue, OutputValue>(
    other: unknown,
    joiner: unknown,
    windowsOrOptions: unknown = {},
    windowOptions: unknown = {},
  ): KafkaKStream<Key, OutputValue> {
    if (typeof joiner !== 'function') {
      throw new KafkaProtocolError('Kafka Streams leftJoin requires a joiner function');
    }
    if (other instanceof KafkaKGlobalTable) {
      if (typeof windowsOrOptions !== 'function') {
        throw new KafkaProtocolError('Kafka Streams global table leftJoin requires a key selector and joiner');
      }
      if (windowOptions instanceof KafkaStreamsJoinWindows) {
        throw new KafkaProtocolError('Kafka Streams global table joins do not accept join windows');
      }
      const options = windowOptions as KafkaStreamsJoinOptions<OutputValue>;
      validateJoinOptions(options);
      return this.joinGlobalTable(
        other,
        joiner as (
          streamKey: Key | null,
          streamValue: Value,
          context: KafkaStreamsRecordContext | null,
        ) => MaybePromise<unknown | null>,
        windowsOrOptions as (
          streamKey: Key | null,
          tableKey: unknown | null,
          streamValue: Value,
          tableValue: unknown | null,
          context: KafkaStreamsRecordContext | null,
        ) => MaybePromise<OutputValue | null>,
        true,
        options,
      );
    }
    if (other instanceof KafkaKTable) {
      if (windowsOrOptions instanceof KafkaStreamsJoinWindows) {
        throw new KafkaProtocolError('Kafka Streams stream-table joins do not accept join windows');
      }
      const options = windowsOrOptions as KafkaStreamsJoinOptions<OutputValue>;
      validateJoinOptions(options);
      return this.joinTable(other, (key, streamValue, tableValue, context) =>
        (joiner as (
          key: Key | null,
          streamValue: Value,
          tableValue: RightValue | null,
          context: KafkaStreamsRecordContext | null,
        ) => MaybePromise<OutputValue | null>)(
          key as Key | null,
          streamValue as Value,
          tableValue as RightValue | null,
          context,
        ), true, options);
    }
    if (other instanceof KafkaKStream && windowsOrOptions instanceof KafkaStreamsJoinWindows) {
      const options = windowOptions as KafkaStreamsWindowJoinOptions<Key, OutputValue>;
      validateWindowJoinOptions(options);
      return this.joinStreams(other, joiner as unknown as (
        key: Key | null,
        leftValue: Value | null,
        rightValue: RightValue | null,
        context: KafkaStreamsRecordContext | null,
      ) => MaybePromise<OutputValue | null>, 'left', windowsOrOptions, options);
    }
    throw new KafkaProtocolError('Kafka Streams leftJoin requires a table or stream and matching join options');
  }

  outerJoin<RightValue, OutputValue>(
    stream: KafkaKStream<Key, RightValue>,
    joiner: (
      key: Key | null,
      leftValue: Value | null,
      rightValue: RightValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    windows: KafkaStreamsJoinWindows,
    options?: KafkaStreamsWindowJoinOptions<Key, OutputValue>,
  ): KafkaKStream<Key, OutputValue>;
  outerJoin<RightValue, OutputValue>(
    other: unknown,
    joiner: unknown,
    windows: unknown,
    options: unknown = {},
  ): KafkaKStream<Key, OutputValue> {
    if (!(other instanceof KafkaKStream) || typeof joiner !== 'function' ||
      !(windows instanceof KafkaStreamsJoinWindows)) {
      throw new KafkaProtocolError('Kafka Streams outerJoin requires another stream and join windows');
    }
    const joinOptions = options as KafkaStreamsWindowJoinOptions<Key, OutputValue>;
    validateWindowJoinOptions(joinOptions);
    return this.joinStreams(other, joiner as (
      key: Key | null,
      leftValue: Value | null,
      rightValue: RightValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>, 'outer', windows, joinOptions);
  }

  private joinStreams<RightValue, OutputValue>(
    other: KafkaKStream<Key, RightValue>,
    joiner: (
      key: Key | null,
      leftValue: Value | null,
      rightValue: RightValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    joinType: KafkaStreamsWindowJoinType,
    windows: KafkaStreamsJoinWindows,
    options: KafkaStreamsWindowJoinOptions<Key, OutputValue>,
  ): KafkaKStream<Key, OutputValue> {
    if (!other.belongsToBuilder(this.builder)) {
      throw new KafkaProtocolError('Kafka Streams stream joins require streams from the same builder');
    }
    const keySerde = options.keySerde ?? this.keySerde;
    const rightKeySerde = keySerde as KafkaStreamsSerde<Key>;
    const rightValueSerde = other.valueSerde as KafkaStreamsSerde<RightValue>;
    const leftSourceTopics = sourceTopicsForPaths(this.paths);
    const rightSourceTopics = sourceTopicsForPaths(other.paths);
    const leftSourceTopicPatterns = sourceTopicPatternsForPaths(this.paths);
    const rightSourceTopicPatterns = sourceTopicPatternsForPaths(other.paths);
    if ((leftSourceTopics.length === 0 && leftSourceTopicPatterns.length === 0) ||
      (rightSourceTopics.length === 0 && rightSourceTopicPatterns.length === 0)) {
      throw new KafkaProtocolError('Kafka Streams window joins require source topics on both inputs');
    }
    let leftInputTopic = leftSourceTopics[0]!;
    let rightInputTopic = rightSourceTopics[0]!;
    let leftPaths = this.paths;
    let rightPaths = other.paths;
    const hasPatternSources = leftSourceTopicPatterns.length > 0 || rightSourceTopicPatterns.length > 0;
    const leftNeedsRepartition = hasPatternSources || requiresWindowJoinRepartition(
      this.paths,
      leftSourceTopics,
      leftSourceTopicPatterns,
      keySerde !== this.keySerde,
      options.numberOfPartitions !== undefined,
    );
    const rightNeedsRepartition = hasPatternSources || requiresWindowJoinRepartition(
      other.paths,
      rightSourceTopics,
      rightSourceTopicPatterns,
      keySerde !== other.keySerde,
      options.numberOfPartitions !== undefined,
    );
    if (leftNeedsRepartition) {
      leftInputTopic = this.builder.createRepartitionTopic(
        this.paths,
        keySerde,
        this.valueSerde,
        {
          ...(options.name === undefined ? {} : { name: `${options.name}-left` }),
          ...(options.numberOfPartitions === undefined ? {} : { numberOfPartitions: options.numberOfPartitions }),
          keySerde,
          valueSerde: this.valueSerde,
        },
      );
      leftPaths = [{
        sourceTopics: [leftInputTopic],
        sourceKeySerde: keySerde as KafkaStreamsSerde<unknown>,
        sourceValueSerde: this.valueSerde as KafkaStreamsSerde<unknown>,
        operations: [],
        keyPartitioned: true,
      }];
    }
    if (rightNeedsRepartition) {
      rightInputTopic = this.builder.createRepartitionTopic(
        other.paths,
        rightKeySerde,
        rightValueSerde,
        {
          ...(options.name === undefined ? {} : { name: `${options.name}-right` }),
          ...(options.numberOfPartitions === undefined ? {} : { numberOfPartitions: options.numberOfPartitions }),
          keySerde: rightKeySerde,
          valueSerde: rightValueSerde,
        },
      );
      rightPaths = [{
        sourceTopics: [rightInputTopic],
        sourceKeySerde: rightKeySerde as KafkaStreamsSerde<unknown>,
        sourceValueSerde: rightValueSerde as KafkaStreamsSerde<unknown>,
        operations: [],
        keyPartitioned: true,
      }];
    }
    this.builder.registerCoPartitionGroup([leftInputTopic, rightInputTopic]);
    const leftEntriesSerde = kafkaStreamsWindowJoinEntriesSerde(this.valueSerde as KafkaStreamsSerde<unknown>);
    const rightEntriesSerde = kafkaStreamsWindowJoinEntriesSerde(rightValueSerde as KafkaStreamsSerde<unknown>);
    const leftStateStore = this.builder.createStateStore(
      leftInputTopic,
      keySerde as KafkaStreamsSerde<unknown>,
      leftEntriesSerde,
      options.storeName === undefined ? undefined : `${options.storeName}-left`,
      'KSTREAM-WINDOW-LEFT-STATE-STORE',
    );
    const rightStateStore = this.builder.createStateStore(
      rightInputTopic,
      keySerde as KafkaStreamsSerde<unknown>,
      rightEntriesSerde,
      options.storeName === undefined ? undefined : `${options.storeName}-right`,
      'KSTREAM-WINDOW-RIGHT-STATE-STORE',
    );
    const streamTimeStore = this.builder.createStateStore(
      leftInputTopic,
      kafkaStreamsStringSerde as KafkaStreamsSerde<unknown>,
      kafkaStreamsLongSerde as KafkaStreamsSerde<unknown>,
      options.storeName === undefined ? undefined : `${options.storeName}-stream-time`,
      'KSTREAM-WINDOW-STREAM-TIME-STATE-STORE',
    );
    const operation: Omit<
      Extract<KafkaStreamsOperation, { readonly kind: 'stream-stream-join' }>,
      'side'
    > = {
      kind: 'stream-stream-join',
      leftStateStore,
      rightStateStore,
      streamTimeStore,
      joinType,
      leftInputTopic,
      rightInputTopic,
      windows,
      joiner: joiner as (
        key: unknown,
        leftValue: unknown | null,
        rightValue: unknown | null,
        context: KafkaStreamsRecordContext | null,
      ) => MaybePromise<unknown>,
    };
    const paths = [
      ...appendOperationToPaths(leftPaths, { ...operation, side: 'left' }, true),
      ...appendOperationToPaths(rightPaths, { ...operation, side: 'right' }, true),
    ];
    const firstPath = paths[0]!;
    const outputValueSerde = options.valueSerde ?? this.valueSerde as unknown as KafkaStreamsSerde<OutputValue>;
    return new KafkaKStream(
      this.builder,
      sourceTopicsForPaths(paths),
      firstPath.sourceKeySerde,
      firstPath.sourceValueSerde,
      keySerde,
      outputValueSerde,
      firstPath.operations,
      paths.every((path) => path.keyPartitioned),
      paths,
    );
  }

  private joinTable<RightValue, OutputValue>(
    table: KafkaKTable<Key, RightValue>,
    joiner: (
      key: unknown,
      streamValue: unknown,
      tableValue: unknown | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    left: boolean,
    options: KafkaStreamsJoinOptions<OutputValue>,
  ): KafkaKStream<Key, OutputValue> {
    if (!table.belongsToBuilder(this.builder)) {
      throw new KafkaProtocolError('Kafka Streams table joins require streams from the same builder');
    }
    const stateStore = table.stateStoreForJoin();
    const sourceTopics = sourceTopicsForPaths(this.paths);
    const requiresRepartition = sourceTopicPatternsForPaths(this.paths).length > 0 ||
      this.paths.some((path) => !path.keyPartitioned) ||
      sourceTopics.length !== 1 || sourceTopics[0] !== stateStore.sourceTopic ||
      this.keySerde !== stateStore.keySerde;
    let joinPaths: readonly KafkaStreamsPath[] = this.paths;
    if (requiresRepartition) {
      const topic = this.builder.createRepartitionTopic(
        this.paths,
        stateStore.keySerde,
        this.valueSerde,
        options.name === undefined ? {} : { name: options.name },
        undefined,
        stateStore.sourceTopic,
      );
      joinPaths = [{
        sourceTopics: [topic],
        sourceKeySerde: stateStore.keySerde,
        sourceValueSerde: this.valueSerde as KafkaStreamsSerde<unknown>,
        operations: [],
        keyPartitioned: true,
      }];
    }
    table.attachState();
    const operation: KafkaStreamsOperation = {
      kind: 'table-join',
      stateStore,
      left,
      joiner: joiner as (
        key: unknown,
        streamValue: unknown,
        tableValue: unknown | null,
        context: KafkaStreamsRecordContext | null,
      ) => MaybePromise<unknown>,
    };
    const paths = appendOperationToPaths(joinPaths, operation, true);
    const firstPath = paths[0]!;
    return new KafkaKStream(
      this.builder,
      sourceTopicsForPaths(paths),
      firstPath.sourceKeySerde,
      firstPath.sourceValueSerde,
      stateStore.keySerde as KafkaStreamsSerde<Key>,
      options.valueSerde ?? this.valueSerde as unknown as KafkaStreamsSerde<OutputValue>,
      firstPath.operations,
      true,
      paths,
    );
  }

  private joinGlobalTable<OutputValue>(
    table: KafkaKGlobalTable<unknown, unknown>,
    keySelector: (
      streamKey: Key | null,
      streamValue: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<unknown | null>,
    joiner: (
      streamKey: Key | null,
      tableKey: unknown | null,
      streamValue: Value,
      tableValue: unknown | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<OutputValue | null>,
    left: boolean,
    options: KafkaStreamsJoinOptions<OutputValue>,
  ): KafkaKStream<Key, OutputValue> {
    if (!table.belongsToBuilder(this.builder)) {
      throw new KafkaProtocolError('Kafka Streams global table joins require tables from the same builder');
    }
    const operation: KafkaStreamsOperation = {
      kind: 'global-table-join',
      stateStore: table.stateStoreForJoin(),
      left,
      keySelector: (streamKey, streamValue, context) =>
        keySelector(streamKey as Key | null, streamValue as Value, context),
      joiner: (streamKey, tableKey, streamValue, tableValue, context) =>
        joiner(
          streamKey as Key | null,
          tableKey,
          streamValue as Value,
          tableValue,
          context,
        ),
    };
    const paths = appendOperationToPaths(this.paths, operation, true);
    const firstPath = paths[0]!;
    return new KafkaKStream(
      this.builder,
      sourceTopicsForPaths(paths),
      firstPath.sourceKeySerde,
      firstPath.sourceValueSerde,
      this.keySerde,
      options.valueSerde ?? this.valueSerde as unknown as KafkaStreamsSerde<OutputValue>,
      firstPath.operations,
      paths.every((path) => path.keyPartitioned),
      paths,
    );
  }

  map<NextKey, NextValue>(
    mapper: (
      record: KafkaStreamsRecord<Key, Value>,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<KafkaStreamsMappedRecord<NextKey, NextValue> | null>,
    options: KafkaStreamsTransformOptions<NextKey, NextValue> = {},
  ): KafkaKStream<NextKey, NextValue> {
    return this.append<NextKey, NextValue>(
      {
        kind: 'map',
        apply: mapper as (
          record: UntypedRecord,
          context: KafkaStreamsRecordContext | null,
        ) => MaybePromise<KafkaStreamsMappedRecord<unknown, unknown> | null>,
      },
      options.keySerde ?? this.keySerde as unknown as KafkaStreamsSerde<NextKey>,
      options.valueSerde ?? this.valueSerde as unknown as KafkaStreamsSerde<NextValue>,
    );
  }

  flatMap<NextKey, NextValue>(
    mapper: (
      record: KafkaStreamsRecord<Key, Value>,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<Iterable<KafkaStreamsMappedRecord<NextKey, NextValue>>>,
    options: KafkaStreamsTransformOptions<NextKey, NextValue> = {},
  ): KafkaKStream<NextKey, NextValue> {
    return this.append<NextKey, NextValue>(
      {
        kind: 'flat-map',
        apply: mapper as (
          record: UntypedRecord,
          context: KafkaStreamsRecordContext | null,
        ) => MaybePromise<Iterable<KafkaStreamsMappedRecord<unknown, unknown>>>,
      },
      options.keySerde ?? this.keySerde as unknown as KafkaStreamsSerde<NextKey>,
      options.valueSerde ?? this.valueSerde as unknown as KafkaStreamsSerde<NextValue>,
    );
  }

  flatMapValues<NextValue>(
    mapper: KafkaStreamsValueMapper<Value, Iterable<NextValue | null>>,
    options: Pick<KafkaStreamsTransformOptions<Key, NextValue>, 'valueSerde'> = {},
  ): KafkaKStream<Key, NextValue> {
    return this.appendValueOperation<NextValue>(
      createKafkaStreamsFlatMapValuesOperationWithoutKey<Key, Value, NextValue>(mapper),
      options.valueSerde,
    );
  }

  flatMapValuesWithKey<NextValue>(
    mapper: KafkaStreamsValueMapperWithKey<Key, Value, Iterable<NextValue | null>>,
    options: Pick<KafkaStreamsTransformOptions<Key, NextValue>, 'valueSerde'> = {},
  ): KafkaKStream<Key, NextValue> {
    return this.appendValueOperation<NextValue>(
      createKafkaStreamsFlatMapValuesOperation<Key, Value, NextValue>(mapper),
      options.valueSerde,
    );
  }

  mapValues<NextValue>(
    mapper: KafkaStreamsValueMapper<Value, NextValue | null>,
    options: Pick<KafkaStreamsTransformOptions<Key, NextValue>, 'valueSerde'> = {},
  ): KafkaKStream<Key, NextValue> {
    return this.appendValueOperation<NextValue>(
      createKafkaStreamsMapValuesOperationWithoutKey<Key, Value, NextValue>(mapper),
      options.valueSerde,
    );
  }

  mapValuesWithKey<NextValue>(
    mapper: KafkaStreamsValueMapperWithKey<Key, Value, NextValue | null>,
    options: Pick<KafkaStreamsTransformOptions<Key, NextValue>, 'valueSerde'> = {},
  ): KafkaKStream<Key, NextValue> {
    return this.appendValueOperation<NextValue>(
      createKafkaStreamsMapValuesOperation<Key, Value, NextValue>(mapper),
      options.valueSerde,
    );
  }

  selectKey<NextKey>(
    mapper: (
      key: Key | null,
      value: Value | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<NextKey | null>,
    options: Pick<KafkaStreamsTransformOptions<NextKey, Value>, 'keySerde'> = {},
  ): KafkaKStream<NextKey, Value> {
    return this.map(
      async (record, context) => ({
        key: await mapper(record.key, record.value, context),
        value: record.value,
      }),
      {
        keySerde: options.keySerde ?? this.keySerde as unknown as KafkaStreamsSerde<NextKey>,
        valueSerde: this.valueSerde,
      },
    );
  }

  process<NextKey, NextValue>(
    supplier: () => KafkaStreamsProcessor<Key, Value, NextKey, NextValue>,
    options: KafkaStreamsProcessOptions<NextKey, NextValue> = {},
  ): KafkaKStream<NextKey, NextValue> {
    return this.processWithOptions(supplier, options, false, false);
  }

  processValues<NextValue>(
    supplier: () => KafkaStreamsFixedKeyProcessor<Key, Value, NextValue>,
    options: Omit<KafkaStreamsProcessOptions<Key, NextValue>, 'keySerde'> = {},
  ): KafkaKStream<Key, NextValue> {
    return this.processWithOptions(supplier, options, true, true);
  }

  /** @internal */
  processPreservingKeys<NextValue>(
    supplier: () => KafkaStreamsProcessor<Key, Value, Key, NextValue>,
    options: Omit<KafkaStreamsProcessOptions<Key, NextValue>, 'keySerde'> = {},
  ): KafkaKStream<Key, NextValue> {
    return this.processWithOptions(supplier, options, false, true);
  }

  private processWithOptions<NextKey, NextValue>(
    supplier: () => unknown,
    options: KafkaStreamsProcessOptions<NextKey, NextValue>,
    fixedKey: boolean,
    preservesKeyPartitioning: boolean,
  ): KafkaKStream<NextKey, NextValue> {
    const inputPaths = createKafkaStreamsProcessorInputPaths(
      this.builder, this.paths, this.keySerde as KafkaStreamsSerde<unknown>, this.valueSerde as KafkaStreamsSerde<unknown>,
    );
    const operation = createKafkaStreamsProcessorOperation(
      this.builder, inputPaths, supplier, fixedKey, options,
      this.keySerde as KafkaStreamsSerde<unknown>, this.valueSerde as KafkaStreamsSerde<unknown>,
    );
    return this.append<NextKey, NextValue>(
      operation, preservesKeyPartitioning ? this.keySerde as unknown as KafkaStreamsSerde<NextKey>
        : options.keySerde ?? this.keySerde as unknown as KafkaStreamsSerde<NextKey>,
      options.valueSerde ?? this.valueSerde as unknown as KafkaStreamsSerde<NextValue>, preservesKeyPartitioning, inputPaths,
    );
  }

  filter(
    predicate: (
      record: KafkaStreamsRecord<Key, Value>,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<boolean>,
  ): KafkaKStream<Key, Value> {
    return this.append<Key, Value>(
      {
        kind: 'filter',
        apply: predicate as (
          record: UntypedRecord,
          context: KafkaStreamsRecordContext | null,
        ) => MaybePromise<boolean>,
        negate: false,
      },
      this.keySerde,
      this.valueSerde,
      true,
    );
  }

  filterNot(
    predicate: (
      record: KafkaStreamsRecord<Key, Value>,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<boolean>,
  ): KafkaKStream<Key, Value> {
    return this.append<Key, Value>(
      {
        kind: 'filter',
        apply: predicate as (
          record: UntypedRecord,
          context: KafkaStreamsRecordContext | null,
        ) => MaybePromise<boolean>,
        negate: true,
      },
      this.keySerde,
      this.valueSerde,
      true,
    );
  }

  peek(
    observer: (
      record: KafkaStreamsRecord<Key, Value>,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<void>,
  ): KafkaKStream<Key, Value> {
    return this.append<Key, Value>(
      {
        kind: 'peek',
        apply: observer as (
          record: UntypedRecord,
          context: KafkaStreamsRecordContext | null,
        ) => MaybePromise<void>,
      },
      this.keySerde,
      this.valueSerde,
      true,
    );
  }

  foreach(
    action: (
      record: KafkaStreamsRecord<Key, Value>,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<void>,
  ): void {
    const operation: KafkaStreamsOperation = {
      kind: 'foreach',
      apply: action as (
        record: UntypedRecord,
        context: KafkaStreamsRecordContext | null,
      ) => MaybePromise<void>,
    };
    for (const path of this.paths) {
      this.builder.addBranch({
        sourceTopics: path.sourceTopics,
        sourceTopicPatterns: path.sourceTopicPatterns ?? [],
        ...(path.sourceGroupId === undefined ? {} : { sourceGroupId: path.sourceGroupId }),
        sourceKeySerde: path.sourceKeySerde,
        sourceValueSerde: path.sourceValueSerde,
        operations: [...path.operations, this.paths.length > 1 ? { ...operation } : operation],
        sinkTopic: null,
        sinkKeySerde: this.keySerde as KafkaStreamsSerde<unknown>,
        sinkValueSerde: this.valueSerde as KafkaStreamsSerde<unknown>,
      });
    }
  }

  print(options: KafkaStreamsPrintOptions<Key, Value> = {}): void {
    registerKafkaStreamsPrint((action) => this.foreach(action), options);
  }

  to(
    topic: string | KafkaStreamsTopicNameExtractor<Key, Value>,
    options: KafkaStreamsSinkOptions<Key, Value> = {},
  ): void {
    if (typeof topic === 'string') {
      if (topic.trim().length === 0) {
        throw new KafkaProtocolError('Kafka Streams sink requires a non-empty topic name');
      }
    } else if (typeof topic !== 'function') {
      throw new KafkaProtocolError('Kafka Streams sink requires a topic name or topic extractor');
    }
    if (options === null || typeof options !== 'object') {
      throw new KafkaProtocolError('Kafka Streams sink options must be an object');
    }
    if (options.partitioner !== undefined && typeof options.partitioner !== 'function') {
      throw new KafkaProtocolError('Kafka Streams sink partitioner must be a function');
    }
    for (const path of this.paths) {
      this.builder.addBranch({
        sourceTopics: path.sourceTopics,
        sourceTopicPatterns: path.sourceTopicPatterns ?? [],
        ...(path.sourceGroupId === undefined ? {} : { sourceGroupId: path.sourceGroupId }),
        sourceKeySerde: path.sourceKeySerde,
        sourceValueSerde: path.sourceValueSerde,
        operations: path.operations,
        sinkTopic: typeof topic === 'string' ? topic : null,
        ...(typeof topic === 'function' ? {
          sinkTopicExtractor: topic as KafkaStreamsTopicNameExtractor<unknown, unknown>,
        } : {}),
        ...(options.partitioner === undefined ? {} : {
          sinkPartitioner: options.partitioner as KafkaStreamsPartitioner<unknown, unknown>,
        }),
        sinkKeySerde: (options.keySerde ?? this.keySerde) as KafkaStreamsSerde<unknown>,
        sinkValueSerde: (options.valueSerde ?? this.valueSerde) as KafkaStreamsSerde<unknown>,
      });
    }
  }

  private append<NextKey, NextValue>(
    operation: KafkaStreamsOperation,
    keySerde: KafkaStreamsSerde<NextKey>,
    valueSerde: KafkaStreamsSerde<NextValue>,
    preservesKeyPartitioning = false,
    inputPaths: readonly KafkaStreamsPath[] = this.paths,
  ): KafkaKStream<NextKey, NextValue> {
    const paths = appendOperationToPaths(inputPaths, operation, preservesKeyPartitioning);
    const firstPath = paths[0]!;
    return new KafkaKStream(
      this.builder,
      sourceTopicsForPaths(paths),
      firstPath.sourceKeySerde,
      firstPath.sourceValueSerde,
      keySerde,
      valueSerde,
      firstPath.operations,
      paths.every((path) => path.keyPartitioned),
      paths,
    );
  }

  private appendValueOperation<NextValue>(
    operation: KafkaStreamsOperation,
    valueSerde?: KafkaStreamsSerde<NextValue>,
  ): KafkaKStream<Key, NextValue> {
    return this.append<Key, NextValue>(
      operation,
      this.keySerde,
      valueSerde ?? this.valueSerde as unknown as KafkaStreamsSerde<NextValue>,
      true,
    );
  }

  /** @internal */
  addStateBranch(): void {
    this.visitStateBranches((branch) => this.builder.addBranch(branch));
  }

  /** @internal */
  registerStateBranches(): void {
    this.visitStateBranches((branch) => this.builder.registerStateBranch(branch));
  }

  private visitStateBranches(add: (branch: KafkaStreamsTopologyBranch) => void): void {
    for (const path of this.paths) {
      add(stateBranchForPath(path, this.keySerde as KafkaStreamsSerde<unknown>, this.valueSerde as KafkaStreamsSerde<unknown>));
    }
  }

  /** @internal */
  stateStoreForTable(): KafkaStreamsStateStore | undefined {
    return stateStoreForPaths(this.paths);
  }

  /** @internal */
  belongsToBuilder(builder: KafkaStreamsBuilder): boolean {
    return this.builder === builder;
  }

  /** @internal */
  belongsToSameBuilder<OtherKey, OtherValue>(other: KafkaKStream<OtherKey, OtherValue>): boolean {
    return other instanceof KafkaKStream && this.builder === other.builder;
  }
}
