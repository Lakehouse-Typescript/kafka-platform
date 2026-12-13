import { KafkaProtocolError } from '../errors.js';
import { kafkaStreamsLongSerde, type KafkaStreamsSerde } from './serde.js';
import { KafkaKTable } from './streams-table.js';
import type {
  KafkaStreamsAggregateOptions,
  KafkaStreamsTableGroupedOptions,
  KafkaStreamsBuilder,
  KafkaStreamsOperation,
  KafkaStreamsPath,
  KafkaStreamsRecordContext,
} from './streams-builder.js';
import type { KafkaStreamsKeyValue, KafkaStreamsTableGroupChange } from './streams-types.js';
import { KafkaKStream } from './streams-builder.js';
import { sourceTopicPatternsForPaths } from './streams-topology-utils.js';

type MaybePromise<Value> = Value | Promise<Value>;

function serializePair(
  first: unknown | null,
  second: unknown | null,
  firstSerde: KafkaStreamsSerde<unknown>,
  secondSerde: KafkaStreamsSerde<unknown>,
): Uint8Array {
  const firstBytes = first === null ? null : firstSerde.serialize(first);
  const secondBytes = second === null ? null : secondSerde.serialize(second);
  if ((first !== null && firstBytes === null) || (second !== null && secondBytes === null)) {
    throw new KafkaProtocolError('Kafka Streams grouped table serde serialized a non-null value to null');
  }
  if ((firstBytes?.byteLength ?? 0) > 0x7fff_ffff || (secondBytes?.byteLength ?? 0) > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka Streams grouped table serde value exceeds the INT32 length limit');
  }
  const bytes = new Uint8Array(8 + (firstBytes?.byteLength ?? 0) + (secondBytes?.byteLength ?? 0));
  const view = new DataView(bytes.buffer);
  view.setInt32(0, firstBytes?.byteLength ?? -1, false);
  view.setInt32(4, secondBytes?.byteLength ?? -1, false);
  let offset = 8;
  if (firstBytes !== null) {
    bytes.set(firstBytes, offset);
    offset += firstBytes.byteLength;
  }
  if (secondBytes !== null) {
    bytes.set(secondBytes, offset);
  }
  return bytes;
}

function deserializePair(
  bytes: Uint8Array | null,
  firstSerde: KafkaStreamsSerde<unknown>,
  secondSerde: KafkaStreamsSerde<unknown>,
): readonly [unknown | null, unknown | null] | null {
  if (bytes === null) {
    return null;
  }
  if (bytes.byteLength < 8) {
    throw new KafkaProtocolError('Kafka Streams grouped table pair is shorter than its length header');
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const firstLength = view.getInt32(0, false);
  const secondLength = view.getInt32(4, false);
  if (firstLength < -1 || secondLength < -1 ||
    8 + Math.max(firstLength, 0) + Math.max(secondLength, 0) !== bytes.byteLength) {
    throw new KafkaProtocolError('Kafka Streams grouped table pair has invalid lengths');
  }
  let offset = 8;
  const firstBytes = firstLength === -1 ? null : bytes.subarray(offset, offset + firstLength);
  offset += Math.max(firstLength, 0);
  const secondBytes = secondLength === -1 ? null : bytes.subarray(offset, offset + secondLength);
  return [
    firstBytes === null ? null : firstSerde.deserialize(firstBytes),
    secondBytes === null ? null : secondSerde.deserialize(secondBytes),
  ];
}

function kafkaStreamsTableGroupMappingSerde<Key, Value>(
  keySerde: KafkaStreamsSerde<Key>,
  valueSerde: KafkaStreamsSerde<Value>,
): KafkaStreamsSerde<KafkaStreamsKeyValue<Key, Value>> {
  return {
    serialize(value) {
      return value === null ? null : serializePair(value.key, value.value, keySerde, valueSerde);
    },
    deserialize(bytes) {
      const pair = deserializePair(bytes, keySerde, valueSerde);
      return pair === null ? null : { key: pair[0] as Key | null, value: pair[1] as Value | null };
    },
  };
}

function kafkaStreamsTableGroupChangeSerde<Value>(
  valueSerde: KafkaStreamsSerde<Value>,
): KafkaStreamsSerde<KafkaStreamsTableGroupChange> {
  return {
    serialize(change) {
      return change === null ? null : serializePair(change.oldValue, change.newValue, valueSerde, valueSerde);
    },
    deserialize(bytes) {
      const pair = deserializePair(bytes, valueSerde, valueSerde);
      return pair === null ? null : { oldValue: pair[0], newValue: pair[1] };
    },
  };
}

function sourceTopicsForPaths(paths: readonly KafkaStreamsPath[]): readonly string[] {
  return [...new Set(paths.flatMap(({ sourceTopics }) => sourceTopics))];
}

export function createKafkaKGroupedTable<Key, Value, GroupKey, GroupValue>(input: {
  readonly builder: KafkaStreamsBuilder;
  readonly paths: readonly KafkaStreamsPath[];
  readonly keySerde: KafkaStreamsSerde<Key>;
  readonly valueSerde: KafkaStreamsSerde<Value>;
  readonly selector: (
    key: Key,
    value: Value,
    context: KafkaStreamsRecordContext | null,
  ) => MaybePromise<KafkaStreamsKeyValue<GroupKey, GroupValue> | null>;
  readonly options: KafkaStreamsTableGroupedOptions<GroupKey, GroupValue>;
}): KafkaKGroupedTable<GroupKey, GroupValue> {
  const { builder, paths: parentPaths, keySerde, valueSerde, selector, options } = input;
  if (typeof selector !== 'function') {
    throw new KafkaProtocolError('Kafka Streams table groupBy requires a selector function');
  }
  if (options === null || typeof options !== 'object') {
    throw new KafkaProtocolError('Kafka Streams table groupBy options must be an object');
  }
  if (options.name !== undefined && (typeof options.name !== 'string' || options.name.trim().length === 0)) {
    throw new KafkaProtocolError('Kafka Streams grouped table name must be a non-empty string');
  }
  if (options.partitionCountSourceTopic !== undefined &&
    (typeof options.partitionCountSourceTopic !== 'string' || options.partitionCountSourceTopic.trim().length === 0)) {
    throw new KafkaProtocolError('Kafka Streams grouped table partition-count source must be a non-empty topic name');
  }
  const sourceTopics = sourceTopicsForPaths(parentPaths);
  const sourceTopicPatterns = sourceTopicPatternsForPaths(parentPaths);
  if (sourceTopics.length === 0 && sourceTopicPatterns.length === 0) {
    throw new KafkaProtocolError('Kafka Streams table groupBy requires one or more source topics');
  }
  const groupKeySerde = options.keySerde ?? keySerde as unknown as KafkaStreamsSerde<GroupKey>;
  const groupValueSerde = options.valueSerde ?? valueSerde as unknown as KafkaStreamsSerde<GroupValue>;
  let stateStore = builder.createStateStore(
    sourceTopics[0] ?? sourceTopicPatterns[0]!,
    keySerde as KafkaStreamsSerde<unknown>,
    kafkaStreamsTableGroupMappingSerde(groupKeySerde, groupValueSerde) as KafkaStreamsSerde<unknown>,
    undefined,
    'KTABLE-GROUPBY-MAPPER-STATE-STORE',
  );
  let operationPaths = parentPaths;
  if (sourceTopicPatterns.length > 0 || sourceTopics.length !== 1) {
    const topic = builder.createRepartitionTopic(
      parentPaths,
      keySerde,
      valueSerde,
      {},
      stateStore.name,
    );
    stateStore = Object.freeze({ ...stateStore, sourceTopic: topic });
    operationPaths = [{
      sourceTopics: [topic],
      sourceKeySerde: keySerde as KafkaStreamsSerde<unknown>,
      sourceValueSerde: valueSerde as KafkaStreamsSerde<unknown>,
      operations: [],
      keyPartitioned: true,
    }];
  }
  const operation: KafkaStreamsOperation = {
    kind: 'table-group-by',
    stateStore,
    groupKeySerde: groupKeySerde as KafkaStreamsSerde<unknown>,
    groupValueSerde: groupValueSerde as KafkaStreamsSerde<unknown>,
    select: (key, value, context) => selector(key as Key, value as Value, context),
  };
  const paths = operationPaths.map((path) => ({
    ...path,
    operations: [...path.operations, operationPaths.length > 1 ? { ...operation } : operation],
    keyPartitioned: false,
  }));
  return new KafkaKGroupedTable(
    builder,
    paths,
    groupKeySerde,
    groupValueSerde,
    options.name,
    options.partitionCountSourceTopic,
  );
}

export class KafkaKGroupedTable<Key, Value> {
  private repartitionTopic: string | undefined;

  constructor(
    private readonly builder: KafkaStreamsBuilder,
    private readonly paths: readonly KafkaStreamsPath[],
    private readonly keySerde: KafkaStreamsSerde<Key>,
    private readonly valueSerde: KafkaStreamsSerde<Value>,
    private readonly name?: string,
    private readonly partitionCountSourceTopic?: string,
  ) {}

  aggregate<AggregateValue>(
    initializer: () => MaybePromise<AggregateValue | null>,
    adder: (
      key: Key,
      value: Value,
      aggregate: AggregateValue | null,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<AggregateValue | null>,
    subtractor: (
      key: Key,
      value: Value,
      aggregate: AggregateValue,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<AggregateValue | null>,
    options: KafkaStreamsAggregateOptions<AggregateValue>,
  ): KafkaKTable<Key, AggregateValue> {
    if (typeof initializer !== 'function' || typeof adder !== 'function' || typeof subtractor !== 'function') {
      throw new KafkaProtocolError('Kafka Streams grouped table aggregate requires initializer, adder, and subtractor functions');
    }
    if (options === null || typeof options !== 'object' || options.valueSerde === undefined) {
      throw new KafkaProtocolError('Kafka Streams grouped table aggregate requires a value serde');
    }
    const sourceTopics = sourceTopicsForPaths(this.paths);
    const sourceTopicPatterns = sourceTopicPatternsForPaths(this.paths);
    if (sourceTopics.length === 0 && sourceTopicPatterns.length === 0) {
      throw new KafkaProtocolError('Kafka Streams grouped table aggregation requires one or more source topics');
    }
    let stateStore = this.builder.createStateStore(
      sourceTopics[0] ?? sourceTopicPatterns[0]!,
      this.keySerde as KafkaStreamsSerde<unknown>,
      options.valueSerde as KafkaStreamsSerde<unknown>,
      options.storeName,
      'KTABLE-AGGREGATE-STATE-STORE',
    );
    const changeSerde = kafkaStreamsTableGroupChangeSerde(this.valueSerde);
    const topic = this.repartitionTopic ?? this.builder.createRepartitionTopic(
      this.paths,
      this.keySerde,
      changeSerde,
      this.name === undefined ? {} : { name: this.name },
      options.storeName ?? stateStore.name,
      this.partitionCountSourceTopic,
    );
    this.repartitionTopic = topic;
    stateStore = Object.freeze({ ...stateStore, sourceTopic: topic });
    const operation: KafkaStreamsOperation = {
      kind: 'table-group-aggregate',
      stateStore,
      initialize: initializer,
      add: (key, value, aggregate, context) => adder(
        key as Key,
        value as Value,
        aggregate as AggregateValue | null,
        context,
      ),
      subtract: (key, value, aggregate, context) => subtractor(
        key as Key,
        value as Value,
        aggregate as AggregateValue,
        context,
      ),
    };
    const paths: readonly KafkaStreamsPath[] = [{
      sourceTopics: [topic],
      sourceKeySerde: this.keySerde as KafkaStreamsSerde<unknown>,
      sourceValueSerde: changeSerde as KafkaStreamsSerde<unknown>,
      operations: [operation],
      keyPartitioned: true,
    }];
    const stream = new KafkaKStream(
      this.builder,
      [topic],
      this.keySerde as KafkaStreamsSerde<unknown>,
      changeSerde as KafkaStreamsSerde<unknown>,
      this.keySerde,
      options.valueSerde,
      [operation],
      true,
      paths,
    );
    return new KafkaKTable(stream, stateStore);
  }

  reduce(
    adder: (
      previous: Value,
      next: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<Value>,
    subtractor: (
      previous: Value,
      oldValue: Value,
      context: KafkaStreamsRecordContext | null,
    ) => MaybePromise<Value | null>,
    options: Pick<KafkaStreamsAggregateOptions<Value>, 'storeName'> = {},
  ): KafkaKTable<Key, Value> {
    if (typeof adder !== 'function' || typeof subtractor !== 'function') {
      throw new KafkaProtocolError('Kafka Streams grouped table reduce requires adder and subtractor functions');
    }
    return this.aggregate<Value>(
      () => null,
      (_key, value, aggregate, context) => aggregate === null
        ? value
        : adder(aggregate, value, context),
      (_key, oldValue, aggregate, context) => subtractor(aggregate, oldValue, context),
      { ...options, valueSerde: this.valueSerde },
    );
  }

  count(
    options: Pick<KafkaStreamsAggregateOptions<bigint>, 'storeName'> = {},
  ): KafkaKTable<Key, bigint> {
    return this.aggregate<bigint>(
      () => 0n,
      (_key, _value, aggregate) => BigInt.asIntN(64, (aggregate ?? 0n) + 1n),
      (_key, _value, aggregate) => BigInt.asIntN(64, aggregate - 1n),
      { ...options, valueSerde: kafkaStreamsLongSerde },
    );
  }
}
