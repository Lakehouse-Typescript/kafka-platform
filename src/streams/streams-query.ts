import { KafkaProtocolError } from '../errors.js';
import type { KafkaRecordHeader } from '../protocol/produce.js';
import { cloneKafkaRecordHeaders, compareSerializedKeys } from './streams-runtime-utils.js';
import type {
  KafkaStreamsKeyValueStoreEntry,
  KafkaStreamsReadOnlyKeyValueStore,
  KafkaStreamsValueAndTimestamp,
} from './streams-table.js';
import type { KafkaStreamsWindowType, KafkaStreamsWindowedKey } from './streams-types.js';

export type KafkaStreamsQueryFailureReason =
  | 'DOES_NOT_EXIST'
  | 'NOT_ACTIVE'
  | 'NOT_PRESENT'
  | 'NOT_UP_TO_BOUND'
  | 'STORE_EXCEPTION'
  | 'UNKNOWN_QUERY_TYPE';

export type KafkaStreamsQueryResultOrder = 'ANY' | 'ASCENDING' | 'DESCENDING';
export type KafkaStreamsQueryIsolationLevel = 'READ_COMMITTED' | 'READ_UNCOMMITTED';

export interface KafkaStreamsQuery<Result> {
  readonly queryType: string;
  readonly resultType?: Result;
}

export interface KafkaStreamsReadOnlyRecord<Key, Value> {
  readonly key: Key;
  readonly value: Value;
  readonly timestamp: bigint;
  readonly headers: readonly KafkaRecordHeader[];
}

export interface KafkaStreamsKeyValueQueryEntry<Key, Value> {
  readonly key: Key;
  readonly value: Value;
}

export interface KafkaStreamsKeyValueIterator<Value> extends Iterable<Value> {
  hasNext(): boolean;
  next(): Value;
  close(): void;
}

export interface KafkaStreamsReadOnlyRecordIterator<Key, Value>
  extends KafkaStreamsKeyValueIterator<KafkaStreamsReadOnlyRecord<Key, Value>> {}

abstract class KafkaStreamsAbstractWindowQuery<Key, Result> implements KafkaStreamsQuery<Result> {
  abstract readonly queryType: string;

  protected constructor(
    private readonly requestedKey: Key | undefined,
    private readonly requestedTimeFrom: bigint | undefined,
    private readonly requestedTimeTo: bigint | undefined,
  ) {}

  key(): Key | undefined {
    return this.requestedKey;
  }

  timeFrom(): bigint | undefined {
    return this.requestedTimeFrom;
  }

  timeTo(): bigint | undefined {
    return this.requestedTimeTo;
  }
}

function assertWindowQueryKey<Key>(key: Key): void {
  if (key === null || key === undefined) {
    throw new KafkaProtocolError('Kafka Streams window query key must not be null');
  }
}

function assertKeyQueryKey<Key>(key: Key): void {
  if (key === null || key === undefined) {
    throw new KafkaProtocolError('Kafka Streams key query key must not be null');
  }
}

function assertWindowQueryRange(timeFrom: bigint, timeTo: bigint): void {
  const minimumTimestamp = -(1n << 63n);
  const maximumTimestamp = (1n << 63n) - 1n;
  if (typeof timeFrom !== 'bigint' || typeof timeTo !== 'bigint' || timeFrom > timeTo ||
    timeFrom < minimumTimestamp || timeTo > maximumTimestamp) {
    throw new KafkaProtocolError(
      'Kafka Streams window query range must use ordered signed 64-bit bigint timestamps',
    );
  }
}

export class KafkaStreamsWindowKeyQuery<Key, Value> extends KafkaStreamsAbstractWindowQuery<
  Key,
  KafkaStreamsKeyValueIterator<KafkaStreamsKeyValueQueryEntry<bigint, Value>>
> {
  readonly queryType = 'window-key' as const;

  private constructor(key: Key, timeFrom: bigint, timeTo: bigint) {
    super(key, timeFrom, timeTo);
  }

  static withKeyAndWindowStartRange<Key, Value>(
    key: Key,
    timeFrom: bigint,
    timeTo: bigint,
  ): KafkaStreamsWindowKeyQuery<Key, Value> {
    assertWindowQueryKey(key);
    assertWindowQueryRange(timeFrom, timeTo);
    return new KafkaStreamsWindowKeyQuery(key, timeFrom, timeTo);
  }
}

export class KafkaStreamsWindowRangeQuery<Key, Value> extends KafkaStreamsAbstractWindowQuery<
  Key,
  KafkaStreamsKeyValueIterator<KafkaStreamsKeyValueQueryEntry<KafkaStreamsWindowedKey<Key>, Value>>
> {
  readonly queryType = 'window-range' as const;

  private constructor(key?: Key, timeFrom?: bigint, timeTo?: bigint) {
    super(key, timeFrom, timeTo);
  }

  static withKey<Key, Value>(key: Key): KafkaStreamsWindowRangeQuery<Key, Value> {
    assertWindowQueryKey(key);
    return new KafkaStreamsWindowRangeQuery(key);
  }

  static withWindowStartRange<Key, Value>(
    timeFrom: bigint,
    timeTo: bigint,
  ): KafkaStreamsWindowRangeQuery<Key, Value> {
    assertWindowQueryRange(timeFrom, timeTo);
    return new KafkaStreamsWindowRangeQuery<Key, Value>(undefined, timeFrom, timeTo);
  }
}

export class KafkaStreamsTimestampedWindowKeyWithHeadersQuery<Key, Value>
extends KafkaStreamsAbstractWindowQuery<
  Key,
  KafkaStreamsReadOnlyRecordIterator<KafkaStreamsWindowedKey<Key>, Value>
> {
  readonly queryType = 'timestamped-window-key-with-headers' as const;

  private constructor(key: Key, timeFrom: bigint, timeTo: bigint) {
    super(key, timeFrom, timeTo);
  }

  static withKeyAndWindowStartRange<Key, Value>(
    key: Key,
    timeFrom: bigint,
    timeTo: bigint,
  ): KafkaStreamsTimestampedWindowKeyWithHeadersQuery<Key, Value> {
    assertWindowQueryKey(key);
    assertWindowQueryRange(timeFrom, timeTo);
    return new KafkaStreamsTimestampedWindowKeyWithHeadersQuery(key, timeFrom, timeTo);
  }
}

export class KafkaStreamsTimestampedWindowRangeWithHeadersQuery<Key, Value>
extends KafkaStreamsAbstractWindowQuery<
  Key,
  KafkaStreamsReadOnlyRecordIterator<KafkaStreamsWindowedKey<Key>, Value>
> {
  readonly queryType = 'timestamped-window-range-with-headers' as const;

  private constructor(key?: Key, timeFrom?: bigint, timeTo?: bigint) {
    super(key, timeFrom, timeTo);
  }

  static withKey<Key, Value>(key: Key): KafkaStreamsTimestampedWindowRangeWithHeadersQuery<Key, Value> {
    assertWindowQueryKey(key);
    return new KafkaStreamsTimestampedWindowRangeWithHeadersQuery(key);
  }

  static withWindowStartRange<Key, Value>(
    timeFrom: bigint,
    timeTo: bigint,
  ): KafkaStreamsTimestampedWindowRangeWithHeadersQuery<Key, Value> {
    assertWindowQueryRange(timeFrom, timeTo);
    return new KafkaStreamsTimestampedWindowRangeWithHeadersQuery<Key, Value>(undefined, timeFrom, timeTo);
  }
}

class KafkaStreamsArrayIterator<Value> implements KafkaStreamsKeyValueIterator<Value> {
  private index = 0;
  private closed = false;

  constructor(private readonly values: readonly Value[]) {}

  hasNext(): boolean {
    return !this.closed && this.index < this.values.length;
  }

  next(): Value {
    if (!this.hasNext()) {
      throw new KafkaProtocolError('Kafka Streams query iterator is closed or exhausted');
    }
    return this.values[this.index++]!;
  }

  close(): void {
    this.closed = true;
  }

  *[Symbol.iterator](): IterableIterator<Value> {
    try {
      while (this.hasNext()) {
        yield this.next();
      }
    } finally {
      this.close();
    }
  }
}

class KafkaStreamsMappedArrayIterator<Input, Value> implements KafkaStreamsKeyValueIterator<Value> {
  private index = 0;
  private closed = false;

  constructor(
    private readonly values: readonly Input[],
    private readonly map: (value: Input) => Value,
  ) {}

  hasNext(): boolean {
    return !this.closed && this.index < this.values.length;
  }

  next(): Value {
    if (!this.hasNext()) {
      throw new KafkaProtocolError('Kafka Streams query iterator is closed or exhausted');
    }
    const value = this.values[this.index++]!;
    try {
      return this.map(value);
    } catch (cause) {
      this.close();
      throw cause;
    }
  }

  close(): void {
    this.closed = true;
  }

  *[Symbol.iterator](): IterableIterator<Value> {
    try {
      while (this.hasNext()) {
        yield this.next();
      }
    } finally {
      this.close();
    }
  }
}

export class KafkaStreamsPosition {
  private readonly components: Map<string, Map<number, bigint>>;

  private constructor(components?: ReadonlyMap<string, ReadonlyMap<number, bigint>>) {
    this.components = new Map([...components ?? []].map(([topic, partitions]) => [topic, new Map(partitions)]));
  }

  static emptyPosition(): KafkaStreamsPosition {
    return new KafkaStreamsPosition();
  }

  static fromMap(components: ReadonlyMap<string, ReadonlyMap<number, bigint>>): KafkaStreamsPosition {
    if (!isReadonlyMapLike(components)) {
      throw new KafkaProtocolError('Kafka Streams position components must be a map');
    }
    const position = new KafkaStreamsPosition();
    for (const [topic, partitions] of components) {
      if (typeof topic !== 'string' || topic.length === 0 || !isReadonlyMapLike(partitions)) {
        throw new KafkaProtocolError('Kafka Streams position contains invalid topic partitions');
      }
      for (const [partition, offset] of partitions) {
        position.withComponent(topic, partition, offset);
      }
    }
    return position;
  }

  copy(): KafkaStreamsPosition {
    return new KafkaStreamsPosition(this.components);
  }

  withComponent(topic: string, partition: number, offset: bigint): this {
    if (typeof topic !== 'string' || topic.length === 0 || !Number.isSafeInteger(partition) || partition < 0 ||
      typeof offset !== 'bigint' || offset < 0n) {
      throw new KafkaProtocolError('Kafka Streams position component is invalid');
    }
    const partitions = this.components.get(topic) ?? new Map<number, bigint>();
    const previous = partitions.get(partition);
    if (previous === undefined || offset > previous) {
      partitions.set(partition, offset);
      this.components.set(topic, partitions);
    }
    return this;
  }

  merge(other: KafkaStreamsPosition): this {
    if (!(other instanceof KafkaStreamsPosition)) {
      throw new KafkaProtocolError('Kafka Streams positions can only merge with another position');
    }
    for (const [topic, partitions] of other.components) {
      for (const [partition, offset] of partitions) {
        this.withComponent(topic, partition, offset);
      }
    }
    return this;
  }

  getTopics(): ReadonlySet<string> {
    return new Set(this.components.keys());
  }

  getPartitionPositions(topic: string): ReadonlyMap<number, bigint> {
    return new Map(this.components.get(topic) ?? []);
  }

  isEmpty(): boolean {
    return this.components.size === 0;
  }

  /** @internal */
  isAtLeast(bound: KafkaStreamsPosition): boolean {
    for (const [topic, partitions] of bound.components) {
      const currentPartitions = this.components.get(topic);
      for (const [partition, offset] of partitions) {
        if ((currentPartitions?.get(partition) ?? -1n) < offset) {
          return false;
        }
      }
    }
    return true;
  }
}

function isReadonlyMapLike(value: unknown): value is ReadonlyMap<unknown, unknown> {
  if (typeof value !== 'object' || value === null) {
    return false;
  }
  const candidate = value as Partial<ReadonlyMap<unknown, unknown>>;
  return typeof candidate.size === 'number' && typeof candidate.get === 'function' &&
    typeof candidate.has === 'function' && typeof candidate.entries === 'function' &&
    typeof candidate[Symbol.iterator] === 'function';
}

export class KafkaStreamsPositionBound {
  private constructor(private readonly requiredPosition: KafkaStreamsPosition | null) {}

  static unbounded(): KafkaStreamsPositionBound {
    return new KafkaStreamsPositionBound(null);
  }

  static at(position: KafkaStreamsPosition): KafkaStreamsPositionBound {
    if (!(position instanceof KafkaStreamsPosition)) {
      throw new KafkaProtocolError('Kafka Streams position bound requires a position');
    }
    return new KafkaStreamsPositionBound(position.copy());
  }

  isUnbounded(): boolean {
    return this.requiredPosition === null;
  }

  position(): KafkaStreamsPosition {
    return this.requiredPosition?.copy() ?? KafkaStreamsPosition.emptyPosition();
  }

  /** @internal */
  isSatisfiedBy(position: KafkaStreamsPosition): boolean {
    return this.requiredPosition === null || position.isAtLeast(this.requiredPosition);
  }
}

export class KafkaStreamsKeyQuery<Key, Value> implements KafkaStreamsQuery<Value | null> {
  readonly queryType = 'key' as const;

  private constructor(private readonly requestedKey: Key, private readonly skipCacheValue: boolean) {}

  static withKey<Key, Value>(key: Key): KafkaStreamsKeyQuery<Key, Value> {
    assertKeyQueryKey(key);
    return new KafkaStreamsKeyQuery(key, false);
  }

  key(): Key {
    return this.requestedKey;
  }

  getKey(): Key {
    return this.requestedKey;
  }

  skipCache(): KafkaStreamsKeyQuery<Key, Value> {
    return new KafkaStreamsKeyQuery(this.requestedKey, true);
  }

  isSkipCache(): boolean {
    return this.skipCacheValue;
  }
}

export class KafkaStreamsTimestampedKeyQuery<Key, Value>
implements KafkaStreamsQuery<KafkaStreamsValueAndTimestamp<Value> | null> {
  readonly queryType = 'timestamped-key' as const;

  private constructor(private readonly requestedKey: Key, private readonly skipCacheValue: boolean) {}

  static withKey<Key, Value>(key: Key): KafkaStreamsTimestampedKeyQuery<Key, Value> {
    assertKeyQueryKey(key);
    return new KafkaStreamsTimestampedKeyQuery(key, false);
  }

  key(): Key {
    return this.requestedKey;
  }

  skipCache(): KafkaStreamsTimestampedKeyQuery<Key, Value> {
    return new KafkaStreamsTimestampedKeyQuery(this.requestedKey, true);
  }

  isSkipCache(): boolean {
    return this.skipCacheValue;
  }
}

export class KafkaStreamsTimestampedKeyWithHeadersQuery<Key, Value>
implements KafkaStreamsQuery<KafkaStreamsReadOnlyRecord<Key, Value> | null> {
  readonly queryType = 'timestamped-key-with-headers' as const;

  private constructor(private readonly requestedKey: Key, private readonly skipCacheValue: boolean) {}

  static withKey<Key, Value>(key: Key): KafkaStreamsTimestampedKeyWithHeadersQuery<Key, Value> {
    assertKeyQueryKey(key);
    return new KafkaStreamsTimestampedKeyWithHeadersQuery(key, false);
  }

  key(): Key {
    return this.requestedKey;
  }

  skipCache(): KafkaStreamsTimestampedKeyWithHeadersQuery<Key, Value> {
    return new KafkaStreamsTimestampedKeyWithHeadersQuery(this.requestedKey, true);
  }

  isSkipCache(): boolean {
    return this.skipCacheValue;
  }
}

abstract class KafkaStreamsAbstractRangeQuery<Key, Result> implements KafkaStreamsQuery<Result> {
  abstract readonly queryType: string;

  protected constructor(
    private readonly lower: Key | undefined,
    private readonly upper: Key | undefined,
    private readonly order: KafkaStreamsQueryResultOrder,
  ) {}

  lowerBound(): Key | undefined {
    return this.lower;
  }

  upperBound(): Key | undefined {
    return this.upper;
  }

  resultOrder(): KafkaStreamsQueryResultOrder {
    return this.order;
  }

  protected assertLowerBound(lower: Key): void {
    if (lower === null || lower === undefined) {
      throw new KafkaProtocolError('Kafka Streams range query lower bound must not be null');
    }
  }

  protected assertUpperBound(upper: Key): void {
    if (upper === null || upper === undefined) {
      throw new KafkaProtocolError('Kafka Streams range query upper bound must not be null');
    }
  }
}

export class KafkaStreamsRangeQuery<Key, Value> extends KafkaStreamsAbstractRangeQuery<
  Key,
  KafkaStreamsKeyValueIterator<KafkaStreamsKeyValueQueryEntry<Key, Value>>
> {
  readonly queryType = 'range' as const;

  private constructor(lower?: Key, upper?: Key, order: KafkaStreamsQueryResultOrder = 'ANY') {
    super(lower, upper, order);
  }

  static withRange<Key, Value>(lower: Key, upper: Key): KafkaStreamsRangeQuery<Key, Value> {
    return new KafkaStreamsRangeQuery(lower, upper);
  }

  static withLowerBound<Key, Value>(lower: Key): KafkaStreamsRangeQuery<Key, Value> {
    const query = new KafkaStreamsRangeQuery<Key, Value>(lower);
    query.assertLowerBound(lower);
    return query;
  }

  static withUpperBound<Key, Value>(upper: Key): KafkaStreamsRangeQuery<Key, Value> {
    const query = new KafkaStreamsRangeQuery<Key, Value>(undefined, upper);
    query.assertUpperBound(upper);
    return query;
  }

  static withNoBounds<Key, Value>(): KafkaStreamsRangeQuery<Key, Value> {
    return new KafkaStreamsRangeQuery();
  }

  withAscendingKeys(): KafkaStreamsRangeQuery<Key, Value> {
    return new KafkaStreamsRangeQuery(this.lowerBound(), this.upperBound(), 'ASCENDING');
  }

  withDescendingKeys(): KafkaStreamsRangeQuery<Key, Value> {
    return new KafkaStreamsRangeQuery(this.lowerBound(), this.upperBound(), 'DESCENDING');
  }
}

export class KafkaStreamsTimestampedRangeQuery<Key, Value> extends KafkaStreamsAbstractRangeQuery<
  Key,
  KafkaStreamsKeyValueIterator<KafkaStreamsKeyValueQueryEntry<Key, KafkaStreamsValueAndTimestamp<Value>>>
> {
  readonly queryType = 'timestamped-range' as const;

  private constructor(lower?: Key, upper?: Key, order: KafkaStreamsQueryResultOrder = 'ANY') {
    super(lower, upper, order);
  }

  static withRange<Key, Value>(lower: Key, upper: Key): KafkaStreamsTimestampedRangeQuery<Key, Value> {
    return new KafkaStreamsTimestampedRangeQuery(lower, upper);
  }

  static withLowerBound<Key, Value>(lower: Key): KafkaStreamsTimestampedRangeQuery<Key, Value> {
    const query = new KafkaStreamsTimestampedRangeQuery<Key, Value>(lower);
    query.assertLowerBound(lower);
    return query;
  }

  static withUpperBound<Key, Value>(upper: Key): KafkaStreamsTimestampedRangeQuery<Key, Value> {
    const query = new KafkaStreamsTimestampedRangeQuery<Key, Value>(undefined, upper);
    query.assertUpperBound(upper);
    return query;
  }

  static withNoBounds<Key, Value>(): KafkaStreamsTimestampedRangeQuery<Key, Value> {
    return new KafkaStreamsTimestampedRangeQuery();
  }

  withAscendingKeys(): KafkaStreamsTimestampedRangeQuery<Key, Value> {
    return new KafkaStreamsTimestampedRangeQuery(this.lowerBound(), this.upperBound(), 'ASCENDING');
  }

  withDescendingKeys(): KafkaStreamsTimestampedRangeQuery<Key, Value> {
    return new KafkaStreamsTimestampedRangeQuery(this.lowerBound(), this.upperBound(), 'DESCENDING');
  }
}

export class KafkaStreamsTimestampedRangeWithHeadersQuery<Key, Value> extends KafkaStreamsAbstractRangeQuery<
  Key,
  KafkaStreamsReadOnlyRecordIterator<Key, Value>
> {
  readonly queryType = 'timestamped-range-with-headers' as const;

  private constructor(lower?: Key, upper?: Key, order: KafkaStreamsQueryResultOrder = 'ANY') {
    super(lower, upper, order);
  }

  static withRange<Key, Value>(lower: Key, upper: Key): KafkaStreamsTimestampedRangeWithHeadersQuery<Key, Value> {
    return new KafkaStreamsTimestampedRangeWithHeadersQuery(lower, upper);
  }

  static withLowerBound<Key, Value>(lower: Key): KafkaStreamsTimestampedRangeWithHeadersQuery<Key, Value> {
    const query = new KafkaStreamsTimestampedRangeWithHeadersQuery<Key, Value>(lower);
    query.assertLowerBound(lower);
    return query;
  }

  static withUpperBound<Key, Value>(upper: Key): KafkaStreamsTimestampedRangeWithHeadersQuery<Key, Value> {
    const query = new KafkaStreamsTimestampedRangeWithHeadersQuery<Key, Value>(undefined, upper);
    query.assertUpperBound(upper);
    return query;
  }

  static withNoBounds<Key, Value>(): KafkaStreamsTimestampedRangeWithHeadersQuery<Key, Value> {
    return new KafkaStreamsTimestampedRangeWithHeadersQuery();
  }

  withAscendingKeys(): KafkaStreamsTimestampedRangeWithHeadersQuery<Key, Value> {
    return new KafkaStreamsTimestampedRangeWithHeadersQuery(this.lowerBound(), this.upperBound(), 'ASCENDING');
  }

  withDescendingKeys(): KafkaStreamsTimestampedRangeWithHeadersQuery<Key, Value> {
    return new KafkaStreamsTimestampedRangeWithHeadersQuery(this.lowerBound(), this.upperBound(), 'DESCENDING');
  }
}

export class KafkaStreamsQueryRequest<Result> {
  private constructor(
    private readonly requestedStoreName: string,
    private readonly requestedQuery: KafkaStreamsQuery<Result>,
    private readonly requestedPartitions: ReadonlySet<number> | null,
    private readonly requestedPositionBound: KafkaStreamsPositionBound,
    private readonly requestedIsolationLevel: KafkaStreamsQueryIsolationLevel | undefined,
    private readonly requestedRequireActive: boolean,
    private readonly requestedExecutionInfo: boolean,
  ) {}

  static inStore(storeName: string): KafkaStreamsQueryRequestBuilder {
    return new KafkaStreamsQueryRequestBuilder(storeName);
  }

  getStoreName(): string {
    return this.requestedStoreName;
  }

  getQuery(): KafkaStreamsQuery<Result> {
    return this.requestedQuery;
  }

  getPartitions(): ReadonlySet<number> | null {
    return this.requestedPartitions === null ? null : new Set(this.requestedPartitions);
  }

  getPositionBound(): KafkaStreamsPositionBound {
    return this.requestedPositionBound;
  }

  isolationLevel(): KafkaStreamsQueryIsolationLevel | undefined {
    return this.requestedIsolationLevel;
  }

  isAllPartitions(): boolean {
    return this.requestedPartitions === null;
  }

  isRequireActive(): boolean {
    return this.requestedRequireActive;
  }

  executionInfoEnabled(): boolean {
    return this.requestedExecutionInfo;
  }

  withPositionBound(positionBound: KafkaStreamsPositionBound): KafkaStreamsQueryRequest<Result> {
    if (!(positionBound instanceof KafkaStreamsPositionBound)) {
      throw new KafkaProtocolError('Kafka Streams query position bound is invalid');
    }
    return this.copy({ positionBound });
  }

  withAllPartitions(): KafkaStreamsQueryRequest<Result> {
    return this.copy({ partitions: null });
  }

  withPartitions(partitions: Iterable<number>): KafkaStreamsQueryRequest<Result> {
    if (partitions === null || typeof partitions[Symbol.iterator] !== 'function') {
      throw new KafkaProtocolError('Kafka Streams query partitions must be iterable');
    }
    const selected = new Set<number>();
    for (const partition of partitions) {
      if (!Number.isSafeInteger(partition) || partition < 0) {
        throw new KafkaProtocolError('Kafka Streams query partition must be a non-negative safe integer');
      }
      selected.add(partition);
    }
    return this.copy({ partitions: selected });
  }

  withIsolationLevel(isolationLevel: KafkaStreamsQueryIsolationLevel): KafkaStreamsQueryRequest<Result> {
    if (isolationLevel !== 'READ_COMMITTED' && isolationLevel !== 'READ_UNCOMMITTED') {
      throw new KafkaProtocolError('Kafka Streams query isolationLevel must be READ_COMMITTED or READ_UNCOMMITTED');
    }
    return this.copy({ isolationLevel });
  }

  requireActive(): KafkaStreamsQueryRequest<Result> {
    return this.copy({ requireActive: true });
  }

  enableExecutionInfo(): KafkaStreamsQueryRequest<Result> {
    return this.copy({ executionInfo: true });
  }

  /** @internal */
  private copy(changes: {
    readonly partitions?: ReadonlySet<number> | null;
    readonly positionBound?: KafkaStreamsPositionBound;
    readonly isolationLevel?: KafkaStreamsQueryIsolationLevel;
    readonly requireActive?: boolean;
    readonly executionInfo?: boolean;
  }): KafkaStreamsQueryRequest<Result> {
    return new KafkaStreamsQueryRequest(
      this.requestedStoreName,
      this.requestedQuery,
      changes.partitions === undefined ? this.requestedPartitions : changes.partitions,
      changes.positionBound ?? this.requestedPositionBound,
      changes.isolationLevel ?? this.requestedIsolationLevel,
      changes.requireActive ?? this.requestedRequireActive,
      changes.executionInfo ?? this.requestedExecutionInfo,
    );
  }

  /** @internal */
  static create<Result>(
    storeName: string,
    query: KafkaStreamsQuery<Result>,
  ): KafkaStreamsQueryRequest<Result> {
    return new KafkaStreamsQueryRequest(
      storeName,
      query,
      null,
      KafkaStreamsPositionBound.unbounded(),
      undefined,
      false,
      false,
    );
  }
}

export class KafkaStreamsQueryRequestBuilder {
  constructor(private readonly storeName: string) {
    if (typeof storeName !== 'string' || storeName.trim().length === 0) {
      throw new KafkaProtocolError('Kafka Streams query store name must be a non-empty string');
    }
  }

  withQuery<Result>(query: KafkaStreamsQuery<Result>): KafkaStreamsQueryRequest<Result> {
    if (query === null || typeof query !== 'object' || typeof query.queryType !== 'string') {
      throw new KafkaProtocolError('Kafka Streams query request requires a query');
    }
    return KafkaStreamsQueryRequest.create(this.storeName, query);
  }
}

export class KafkaStreamsQueryResult<Result> {
  private currentPosition = KafkaStreamsPosition.emptyPosition();
  private readonly executionInfo: string[] = [];

  private constructor(
    private readonly succeeded: boolean,
    private readonly result: Result | undefined,
    private readonly failureReason: KafkaStreamsQueryFailureReason | undefined,
    private readonly failureMessage: string | undefined,
    private readonly recordExecutionInfo: boolean,
  ) {}

  static forResult<Result>(result: Result, recordExecutionInfo = false): KafkaStreamsQueryResult<Result> {
    return new KafkaStreamsQueryResult(true, result, undefined, undefined, recordExecutionInfo);
  }

  static forFailure<Result>(
    failureReason: KafkaStreamsQueryFailureReason,
    failureMessage: string,
    recordExecutionInfo = false,
  ): KafkaStreamsQueryResult<Result> {
    return new KafkaStreamsQueryResult<Result>(false, undefined, failureReason, failureMessage, recordExecutionInfo);
  }

  static notUpToBound<Result>(
    currentPosition: KafkaStreamsPosition,
    positionBound: KafkaStreamsPositionBound,
    partition: number,
    recordExecutionInfo = false,
  ): KafkaStreamsQueryResult<Result> {
    const result = KafkaStreamsQueryResult.forFailure<Result>(
      'NOT_UP_TO_BOUND',
      `Kafka Streams store partition ${partition} has not reached the requested position bound`,
      recordExecutionInfo,
    );
    result.setPosition(currentPosition);
    result.addExecutionInfo(`Required position: ${JSON.stringify(positionToJson(positionBound.position()))}`);
    return result;
  }

  isSuccess(): boolean {
    return this.succeeded;
  }

  isFailure(): boolean {
    return !this.succeeded;
  }

  getResult(): Result {
    if (!this.succeeded) {
      throw new KafkaProtocolError('Kafka Streams query result is a failure');
    }
    return this.result as Result;
  }

  getFailureReason(): KafkaStreamsQueryFailureReason {
    if (this.succeeded || this.failureReason === undefined) {
      throw new KafkaProtocolError('Kafka Streams query result has no failure reason');
    }
    return this.failureReason;
  }

  getFailureMessage(): string {
    if (this.succeeded || this.failureMessage === undefined) {
      throw new KafkaProtocolError('Kafka Streams query result has no failure message');
    }
    return this.failureMessage;
  }

  getPosition(): KafkaStreamsPosition {
    return this.currentPosition.copy();
  }

  setPosition(position: KafkaStreamsPosition): void {
    if (!(position instanceof KafkaStreamsPosition)) {
      throw new KafkaProtocolError('Kafka Streams query result position is invalid');
    }
    this.currentPosition = position.copy();
  }

  getExecutionInfo(): readonly string[] {
    return Object.freeze([...this.executionInfo]);
  }

  addExecutionInfo(message: string): void {
    if (this.recordExecutionInfo && typeof message === 'string') {
      this.executionInfo.push(message);
    }
  }
}

export class KafkaStreamsStateQueryResult<Result> {
  private readonly partitionResults = new Map<number, KafkaStreamsQueryResult<Result>>();
  private globalResult: KafkaStreamsQueryResult<Result> | null = null;

  addResult(partition: number, result: KafkaStreamsQueryResult<Result>): void {
    if (!Number.isSafeInteger(partition) || partition < 0 || !(result instanceof KafkaStreamsQueryResult)) {
      throw new KafkaProtocolError('Kafka Streams partition query result is invalid');
    }
    this.partitionResults.set(partition, result);
  }

  setGlobalResult(result: KafkaStreamsQueryResult<Result>): void {
    if (!(result instanceof KafkaStreamsQueryResult)) {
      throw new KafkaProtocolError('Kafka Streams global query result is invalid');
    }
    this.globalResult = result;
  }

  getGlobalResult(): KafkaStreamsQueryResult<Result> | null {
    return this.globalResult;
  }

  getPartitionResults(): ReadonlyMap<number, KafkaStreamsQueryResult<Result>> {
    return new Map(this.partitionResults);
  }

  getOnlyPartitionResult(): KafkaStreamsQueryResult<Result> {
    if (this.partitionResults.size !== 1) {
      throw new KafkaProtocolError('Kafka Streams query result does not contain exactly one partition');
    }
    return this.partitionResults.values().next().value as KafkaStreamsQueryResult<Result>;
  }

  getPosition(): KafkaStreamsPosition {
    const position = KafkaStreamsPosition.emptyPosition();
    for (const result of this.partitionResults.values()) {
      position.merge(result.getPosition());
    }
    if (this.globalResult !== null) {
      position.merge(this.globalResult.getPosition());
    }
    return position;
  }
}

/** @internal */
export function copyKafkaStreamsPositions(
  positions: ReadonlyMap<number, KafkaStreamsPosition>,
): Map<number, KafkaStreamsPosition> {
  return new Map([...positions].map(([partition, position]) => [partition, position.copy()]));
}

export function executeKafkaStreamsQuery<Key, Value, Result>(
  store: KafkaStreamsReadOnlyKeyValueStore<Key, Value>,
  query: KafkaStreamsQuery<Result>,
  headersAware: boolean,
  recordExecutionInfo: boolean,
  windowType?: KafkaStreamsWindowType,
  serializeWindowedKey?: (key: KafkaStreamsWindowedKey<unknown>) => Uint8Array | null,
): KafkaStreamsQueryResult<Result> {
  if (windowType !== undefined && !isKafkaStreamsWindowQuery(query)) {
    return KafkaStreamsQueryResult.forFailure(
      'UNKNOWN_QUERY_TYPE',
      'Kafka Streams window stores require a window query',
      recordExecutionInfo,
    );
  }
  if (query instanceof KafkaStreamsKeyQuery) {
    const value = store.get(query.key())?.value ?? null;
    return KafkaStreamsQueryResult.forResult(value as Result, recordExecutionInfo);
  }
  if (query instanceof KafkaStreamsTimestampedKeyQuery) {
    const entry = store.get(query.key());
    const value = entry === null ? null : Object.freeze({ value: entry.value, timestamp: entry.timestamp });
    return KafkaStreamsQueryResult.forResult(value as Result, recordExecutionInfo);
  }
  if (query instanceof KafkaStreamsTimestampedKeyWithHeadersQuery) {
    if (!headersAware) {
      return KafkaStreamsQueryResult.forFailure(
        'UNKNOWN_QUERY_TYPE',
        'Kafka Streams store does not support timestamped key queries with headers',
        recordExecutionInfo,
      );
    }
    const entry = store.get(query.key());
    const record = entry === null ? null : Object.freeze({
      key: query.key(),
      value: entry.value,
      timestamp: entry.timestamp,
      headers: cloneKafkaRecordHeaders(entry.headers ?? []),
    });
    return KafkaStreamsQueryResult.forResult(record as Result, recordExecutionInfo);
  }
  if (query instanceof KafkaStreamsRangeQuery) {
    const entries = sortedRangeEntries(store, query);
    return KafkaStreamsQueryResult.forResult(
      new KafkaStreamsArrayIterator(entries.map(({ key, value }) => Object.freeze({ key, value: value.value }))) as Result,
      recordExecutionInfo,
    );
  }
  if (query instanceof KafkaStreamsTimestampedRangeQuery) {
    return KafkaStreamsQueryResult.forResult(
      new KafkaStreamsArrayIterator(sortedRangeEntries(store, query).map(({ key, value }) => Object.freeze({
        key,
        value: Object.freeze({ value: value.value, timestamp: value.timestamp }),
      }))) as Result,
      recordExecutionInfo,
    );
  }
  if (query instanceof KafkaStreamsTimestampedRangeWithHeadersQuery) {
    if (!headersAware) {
      return KafkaStreamsQueryResult.forFailure(
        'UNKNOWN_QUERY_TYPE',
        'Kafka Streams store does not support timestamped range queries with headers',
        recordExecutionInfo,
      );
    }
    const entries = sortedRangeEntries(store, query).map(({ key, value }) => Object.freeze({
      key,
      value: value.value,
      timestamp: value.timestamp,
      headers: cloneKafkaRecordHeaders(value.headers ?? []),
    }));
    return KafkaStreamsQueryResult.forResult(new KafkaStreamsArrayIterator(entries) as Result, recordExecutionInfo);
  }
  const windowResult = executeKafkaStreamsWindowQuery(
    store,
    query,
    headersAware,
    recordExecutionInfo,
    windowType,
    serializeWindowedKey,
  );
  if (windowResult !== null) {
    return windowResult;
  }
  return KafkaStreamsQueryResult.forFailure(
    'UNKNOWN_QUERY_TYPE',
    'Kafka Streams state store does not support this query type',
    recordExecutionInfo,
  );
}

function isKafkaStreamsWindowQuery(query: KafkaStreamsQuery<unknown>): boolean {
  return query instanceof KafkaStreamsWindowKeyQuery ||
    query instanceof KafkaStreamsWindowRangeQuery ||
    query instanceof KafkaStreamsTimestampedWindowKeyWithHeadersQuery ||
    query instanceof KafkaStreamsTimestampedWindowRangeWithHeadersQuery;
}

function executeKafkaStreamsWindowQuery<Key, Value, Result>(
  store: KafkaStreamsReadOnlyKeyValueStore<Key, Value>,
  query: KafkaStreamsQuery<Result>,
  headersAware: boolean,
  recordExecutionInfo: boolean,
  windowType: KafkaStreamsWindowType | undefined,
  serializeWindowedKey: ((key: KafkaStreamsWindowedKey<unknown>) => Uint8Array | null) | undefined,
): KafkaStreamsQueryResult<Result> | null {
  if (query instanceof KafkaStreamsWindowKeyQuery) {
    if (windowType === undefined || windowType === 'session') {
      return unsupportedWindowQuery(recordExecutionInfo, 'window-key queries require a window store');
    }
    const entries = windowQueryEntries(
      store,
      windowType,
      serializeWindowedKey,
      query.key(),
      query.timeFrom(),
      query.timeTo(),
    );
    return KafkaStreamsQueryResult.forResult(
      new KafkaStreamsArrayIterator(entries.map(({ key, value }) => Object.freeze({
        key: key.window.start,
        value: value.value,
      }))) as Result,
      recordExecutionInfo,
    );
  }
  if (query instanceof KafkaStreamsWindowRangeQuery) {
    if (windowType === undefined || windowType === 'session') {
      return unsupportedWindowQuery(recordExecutionInfo, 'window-range queries require a window store');
    }
    const entries = windowQueryEntries(
      store,
      windowType,
      serializeWindowedKey,
      query.key(),
      query.timeFrom(),
      query.timeTo(),
    );
    return KafkaStreamsQueryResult.forResult(
      new KafkaStreamsArrayIterator(entries.map(({ key, value }) => Object.freeze({
        key,
        value: value.value,
      }))) as Result,
      recordExecutionInfo,
    );
  }
  if (query instanceof KafkaStreamsTimestampedWindowKeyWithHeadersQuery) {
    if (!headersAware) {
      return KafkaStreamsQueryResult.forFailure(
        'UNKNOWN_QUERY_TYPE',
        'Kafka Streams window store does not support timestamped window queries with headers',
        recordExecutionInfo,
      );
    }
    if (windowType === undefined || windowType === 'session') {
      return unsupportedWindowQuery(recordExecutionInfo, 'timestamped window-key queries require a window store');
    }
    const entries = windowQueryEntries(
      store,
      windowType,
      serializeWindowedKey,
      query.key(),
      query.timeFrom(),
      query.timeTo(),
    );
    const iterator = new KafkaStreamsMappedArrayIterator(entries, ({ key, value }) => {
      if (value.timestamp < 0n) {
        throw new KafkaProtocolError('Kafka Streams window query record timestamp must be non-negative');
      }
      return Object.freeze({
        key,
        value: value.value,
        timestamp: value.timestamp,
        headers: cloneKafkaRecordHeaders(value.headers ?? []),
      });
    });
    return KafkaStreamsQueryResult.forResult(iterator as Result, recordExecutionInfo);
  }
  if (query instanceof KafkaStreamsTimestampedWindowRangeWithHeadersQuery) {
    if (!headersAware) {
      return KafkaStreamsQueryResult.forFailure(
        'UNKNOWN_QUERY_TYPE',
        'Kafka Streams window store does not support timestamped window queries with headers',
        recordExecutionInfo,
      );
    }
    const sessionQuery = query.key() !== undefined;
    if (windowType === undefined || (sessionQuery !== (windowType === 'session'))) {
      return unsupportedWindowQuery(
        recordExecutionInfo,
        sessionQuery
          ? 'timestamped window-range key queries require a session store'
          : 'timestamped window-range time queries require a window store',
      );
    }
    const entries = windowQueryEntries(
      store,
      windowType,
      serializeWindowedKey,
      query.key(),
      query.timeFrom(),
      query.timeTo(),
    );
    const iterator = new KafkaStreamsMappedArrayIterator(entries, ({ key, value }) => {
      const timestamp = windowType === 'session' ? key.window.end : value.timestamp;
      if (timestamp < 0n) {
        throw new KafkaProtocolError('Kafka Streams window query record timestamp must be non-negative');
      }
      return Object.freeze({
        key,
        value: value.value,
        timestamp,
        headers: cloneKafkaRecordHeaders(value.headers ?? []),
      });
    });
    return KafkaStreamsQueryResult.forResult(iterator as Result, recordExecutionInfo);
  }
  return null;
}

function unsupportedWindowQuery<Result>(
  recordExecutionInfo: boolean,
  message: string,
): KafkaStreamsQueryResult<Result> {
  return KafkaStreamsQueryResult.forFailure('UNKNOWN_QUERY_TYPE', message, recordExecutionInfo);
}

function windowQueryEntries<Key, Value>(
  store: KafkaStreamsReadOnlyKeyValueStore<Key, Value>,
  windowType: KafkaStreamsWindowType,
  serializeWindowedKey: ((key: KafkaStreamsWindowedKey<unknown>) => Uint8Array | null) | undefined,
  requestedKey: unknown,
  timeFrom: bigint | undefined,
  timeTo: bigint | undefined,
): readonly KafkaStreamsKeyValueStoreEntry<KafkaStreamsWindowedKey<unknown>, Value>[] {
  const keyPrefix = requestedKey === undefined
    ? undefined
    : windowedKeyPrefix(
      Object.freeze({ key: requestedKey, window: Object.freeze({ type: windowType, start: 0n, end: 0n }) }),
      serializeWindowedKey,
    );
  const entries = store.all().filter(({ key }) => {
    if (!isWindowedKey(key) || key.window.type !== windowType) {
      return false;
    }
    if (timeFrom !== undefined && key.window.start < timeFrom) {
      return false;
    }
    if (timeTo !== undefined && key.window.start > timeTo) {
      return false;
    }
    return keyPrefix === undefined || bytesEqual(
      keyPrefix,
      windowedKeyPrefix(key, serializeWindowedKey),
    );
  });
  if (serializeWindowedKey === undefined) {
    return entries as readonly KafkaStreamsKeyValueStoreEntry<KafkaStreamsWindowedKey<unknown>, Value>[];
  }
  const windowEntries = entries as unknown as
    readonly KafkaStreamsKeyValueStoreEntry<KafkaStreamsWindowedKey<unknown>, Value>[];
  return windowEntries.map((entry) => ({
    entry,
    keyPrefix: windowedKeyPrefix(entry.key, serializeWindowedKey),
  })).sort((left, right) => {
    const keyOrder = compareSerializedKeys(left.keyPrefix, right.keyPrefix);
    if (keyOrder !== 0) {
      return keyOrder;
    }
    if (left.entry.key.window.start !== right.entry.key.window.start) {
      return left.entry.key.window.start < right.entry.key.window.start ? -1 : 1;
    }
    if (left.entry.key.window.end !== right.entry.key.window.end) {
      return left.entry.key.window.end < right.entry.key.window.end ? -1 : 1;
    }
    return 0;
  }).map(({ entry }) => entry as unknown as KafkaStreamsKeyValueStoreEntry<KafkaStreamsWindowedKey<unknown>, Value>);
}

function isWindowedKey(value: unknown): value is KafkaStreamsWindowedKey<unknown> {
  if (value === null || typeof value !== 'object') {
    return false;
  }
  const windowedKey = value as Partial<KafkaStreamsWindowedKey<unknown>>;
  return 'key' in windowedKey && windowedKey.window !== null &&
    typeof windowedKey.window === 'object' && typeof windowedKey.window.start === 'bigint' &&
    typeof windowedKey.window.end === 'bigint';
}

function windowedKeyPrefix(
  key: KafkaStreamsWindowedKey<unknown>,
  serializeWindowedKey: ((key: KafkaStreamsWindowedKey<unknown>) => Uint8Array | null) | undefined,
): Uint8Array {
  if (serializeWindowedKey === undefined) {
    throw new KafkaProtocolError('Kafka Streams window query requires a windowed key serde');
  }
  const bytes = serializeWindowedKey(key);
  if (bytes === null || bytes.byteLength < 17) {
    throw new KafkaProtocolError('Kafka Streams window query could not encode a windowed key');
  }
  return bytes.subarray(0, bytes.byteLength - 17);
}

function bytesEqual(left: Uint8Array, right: Uint8Array): boolean {
  if (left.byteLength !== right.byteLength) {
    return false;
  }
  for (let index = 0; index < left.byteLength; index++) {
    if (left[index] !== right[index]) {
      return false;
    }
  }
  return true;
}

function sortedRangeEntries<Key, Value, Result extends object>(
  store: KafkaStreamsReadOnlyKeyValueStore<Key, Value>,
  query: KafkaStreamsAbstractRangeQuery<Key, Result>,
): ReturnType<KafkaStreamsReadOnlyKeyValueStore<Key, Value>['range']> {
  const lower = query.lowerBound() ?? null;
  const upper = query.upperBound() ?? null;
  const entries = store.range(lower, upper);
  return query.resultOrder() === 'DESCENDING' ? [...entries].reverse() : entries;
}

function positionToJson(position: KafkaStreamsPosition): Readonly<Record<string, Readonly<Record<string, string>>>> {
  const result: Record<string, Record<string, string>> = {};
  for (const topic of position.getTopics()) {
    result[topic] = Object.fromEntries(
      [...position.getPartitionPositions(topic)].map(([partition, offset]) => [String(partition), String(offset)]),
    );
  }
  return result;
}

export {
  KafkaStreamsKeyQuery as KeyQuery,
  KafkaStreamsPosition as Position,
  KafkaStreamsPositionBound as PositionBound,
  KafkaStreamsQueryRequest as StateQueryRequest,
  KafkaStreamsQueryResult as QueryResult,
  KafkaStreamsRangeQuery as RangeQuery,
  KafkaStreamsStateQueryResult as StateQueryResult,
  KafkaStreamsTimestampedKeyQuery as TimestampedKeyQuery,
  KafkaStreamsTimestampedKeyWithHeadersQuery as TimestampedKeyWithHeadersQuery,
  KafkaStreamsTimestampedRangeQuery as TimestampedRangeQuery,
  KafkaStreamsTimestampedRangeWithHeadersQuery as TimestampedRangeWithHeadersQuery,
  KafkaStreamsWindowKeyQuery as WindowKeyQuery,
  KafkaStreamsWindowRangeQuery as WindowRangeQuery,
  KafkaStreamsTimestampedWindowKeyWithHeadersQuery as TimestampedWindowKeyWithHeadersQuery,
  KafkaStreamsTimestampedWindowRangeWithHeadersQuery as TimestampedWindowRangeWithHeadersQuery,
};

export type {
  KafkaStreamsQuery as Query,
  KafkaStreamsQueryFailureReason as FailureReason,
  KafkaStreamsQueryResultOrder as ResultOrder,
};
