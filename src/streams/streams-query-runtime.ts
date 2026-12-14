import { AsyncLocalStorage } from 'node:async_hooks';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaConsumerRecord } from '../client/kafka-consumer.js';
import type { KafkaStreamsOperation, KafkaStreamsStateStore } from './streams-builder.js';
import { createKafkaStreamsLocalReadOnlyStore } from './streams-local-store-runtime.js';
import {
  executeKafkaStreamsQuery,
  KafkaStreamsPosition,
  KafkaStreamsQueryRequest,
  KafkaStreamsQueryResult,
  KafkaStreamsStateQueryResult,
  type KafkaStreamsPositionBound,
  type KafkaStreamsQuery,
  type KafkaStreamsQueryIsolationLevel,
} from './streams-query.js';
import type { KafkaStreamsReadOnlyKeyValueStore } from './streams-table.js';
import type { KafkaStreamsWindowType, KafkaStreamsWindowedKey } from './streams-types.js';
import type { KafkaStreamsWindowJoinStoredValue } from './streams-window-join-runtime.js';
import { offsetKey } from './streams-runtime-utils.js';
import { stateStoresForPosition } from './streams-runtime-validation.js';

type StateStoreValues = ReadonlyMap<string, Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>>;
type StorePositions = ReadonlyMap<string, ReadonlyMap<number, KafkaStreamsPosition>>;

interface KafkaStreamsPositionTransaction {
  readonly before: Map<string, Map<number, KafkaStreamsPosition | undefined>>;
}

export type KafkaStreamsQueryablePartitionRole = 'active' | 'standby';

interface KafkaStreamsQueryRuntimeOptions {
  readonly isReady: boolean;
  readonly stateStores: readonly KafkaStreamsStateStore[];
  readonly queryableStateStoreNames: ReadonlySet<string>;
  readonly stateStorePartitionCounts: ReadonlyMap<string, number>;
  readonly windowedStateStoreTypes: ReadonlyMap<string, KafkaStreamsWindowType>;
  readonly globalStoreNames: readonly string[];
  readonly getGlobalStore: (storeName: string) => KafkaStreamsReadOnlyKeyValueStore<unknown, unknown>;
  readonly getGlobalStorePosition: (storeName: string) => KafkaStreamsPosition;
  readonly queryablePartitionsForStore: (storeName: string) => ReadonlyMap<number, KafkaStreamsQueryablePartitionRole>;
  readonly defaultIsolationLevel: KafkaStreamsQueryIsolationLevel;
  readonly committedStateValues: StateStoreValues;
  readonly stateValues: StateStoreValues;
  readonly committedStateStorePositions: StorePositions;
  readonly stateStorePositions: StorePositions;
}

export function executeKafkaStreamsStateQuery<Result>(
  request: KafkaStreamsQueryRequest<Result>,
  options: KafkaStreamsQueryRuntimeOptions,
): KafkaStreamsStateQueryResult<Result> {
  if (!(request instanceof KafkaStreamsQueryRequest)) {
    throw new KafkaProtocolError('Kafka Streams query requires a state query request');
  }
  if (!options.isReady) {
    throw new KafkaProtocolError('Kafka Streams must be running before querying state stores');
  }

  const storeName = request.getStoreName();
  const positionBound = request.getPositionBound();
  if (options.globalStoreNames.includes(storeName)) {
    return executeGlobalQuery(
      request,
      options.getGlobalStore(storeName),
      positionBound,
      options.getGlobalStorePosition(storeName),
    );
  }

  const stateStore = options.stateStores.find((store) => store.name === storeName);
  if (stateStore === undefined) {
    throw new KafkaProtocolError(`Kafka Streams state store ${storeName} does not exist`);
  }
  const isolationLevel = request.isolationLevel() ?? options.defaultIsolationLevel;
  const valuesByPartition = (isolationLevel === 'READ_COMMITTED'
    ? options.committedStateValues
    : options.stateValues).get(storeName);
  const positions = (isolationLevel === 'READ_COMMITTED'
    ? options.committedStateStorePositions
    : options.stateStorePositions).get(storeName);
  const queryablePartitions = options.queryablePartitionsForStore(storeName);
  const localPartitions = queryableLocalPartitions(queryablePartitions);
  const partitions = request.getPartitions() ?? localPartitions;
  const result = new KafkaStreamsStateQueryResult<Result>();

  for (const partition of partitions) {
    result.addResult(partition, executeStateStorePartitionQuery(
      request,
      options,
      stateStore,
      storeName,
      partition,
      valuesByPartition,
      positions,
      queryablePartitions.get(partition),
      positionBound,
    ));
  }
  return result;
}

function queryableLocalPartitions(
  queryablePartitions: ReadonlyMap<number, KafkaStreamsQueryablePartitionRole>,
): Set<number> {
  return new Set(queryablePartitions.keys());
}

function executeStateStorePartitionQuery<Result>(
  request: KafkaStreamsQueryRequest<Result>,
  options: KafkaStreamsQueryRuntimeOptions,
  stateStore: KafkaStreamsStateStore,
  storeName: string,
  partition: number,
  valuesByPartition: Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>> | undefined,
  positions: ReadonlyMap<number, KafkaStreamsPosition> | undefined,
  role: KafkaStreamsQueryablePartitionRole | undefined,
  positionBound: KafkaStreamsPositionBound,
): KafkaStreamsQueryResult<Result> {
  const active = role === 'active';
  const position = positions?.get(partition) ?? KafkaStreamsPosition.emptyPosition();
  const partitionCount = options.stateStorePartitionCounts.get(storeName);
  if (partitionCount !== undefined && partition >= partitionCount) {
    return KafkaStreamsQueryResult.forFailure(
      'DOES_NOT_EXIST',
      `Kafka Streams store partition ${partition} does not exist`,
      request.executionInfoEnabled(),
    );
  }
  if (role === undefined) {
    return KafkaStreamsQueryResult.forFailure(
      'NOT_PRESENT',
      `Kafka Streams store partition ${partition} is not present on this instance`,
      request.executionInfoEnabled(),
    );
  }
  if (request.isRequireActive() && !active) {
    const notActive = KafkaStreamsQueryResult.forFailure<Result>(
      'NOT_ACTIVE',
      `Kafka Streams store partition ${partition} is not an active task on this instance`,
      request.executionInfoEnabled(),
    );
    notActive.setPosition(position);
    return notActive;
  }
  if (!request.isRequireActive() && !positionBound.isSatisfiedBy(position)) {
    return KafkaStreamsQueryResult.notUpToBound(
      position,
      positionBound,
      partition,
      request.executionInfoEnabled(),
    );
  }
  if (!options.queryableStateStoreNames.has(storeName)) {
    const unsupported = KafkaStreamsQueryResult.forFailure<Result>(
      'UNKNOWN_QUERY_TYPE',
      `Kafka Streams state store ${storeName} does not support key-value queries`,
      request.executionInfoEnabled(),
    );
    unsupported.setPosition(position);
    return unsupported;
  }

  const partitionValues = valuesByPartition?.get(partition) ?? new Map<string, KafkaStreamsWindowJoinStoredValue>();
  const partitionState = new Map([[partition, partitionValues]]);
  const store = createKafkaStreamsLocalReadOnlyStore(
    stateStore,
    () => partitionState,
    () => undefined,
  );
  const partitionResult = executePartitionQuery(
    store,
    request.getQuery(),
    stateStore.headersAware === true,
    request.executionInfoEnabled(),
    options.windowedStateStoreTypes.get(storeName),
    (key) => stateStore.keySerde.serialize(key),
  );
  partitionResult.setPosition(position);
  partitionResult.addExecutionInfo(`Queried local store ${storeName} partition ${partition}`);
  return partitionResult;
}

export class KafkaStreamsStateStorePositionTracker {
  readonly stateStorePositions = new Map<string, Map<number, KafkaStreamsPosition>>();
  readonly committedStateStorePositions = new Map<string, Map<number, KafkaStreamsPosition>>();
  private readonly transactionStorage = new AsyncLocalStorage<KafkaStreamsPositionTransaction>();
  private readonly queryablePartitionsByStore = new Map<
    string,
    Map<number, KafkaStreamsQueryablePartitionRole>
  >();

  clearQueryablePartitions(): void {
    this.queryablePartitionsByStore.clear();
  }

  setQueryablePartitions(storeName: string, active: readonly number[], standby: readonly number[]): void {
    const partitions = new Map<number, KafkaStreamsQueryablePartitionRole>();
    for (const partition of active) {
      partitions.set(partition, 'active');
    }
    for (const partition of standby) {
      if (!partitions.has(partition)) {
        partitions.set(partition, 'standby');
      }
    }
    this.queryablePartitionsByStore.set(storeName, partitions);
  }

  queryablePartitions(storeName: string): ReadonlyMap<number, KafkaStreamsQueryablePartitionRole> {
    return this.queryablePartitionsByStore.get(storeName) ?? new Map();
  }

  runInTransaction<Result>(operation: () => Promise<Result>): Promise<Result> {
    const transaction: KafkaStreamsPositionTransaction = { before: new Map() };
    return this.transactionStorage.run(transaction, async () => {
      try {
        return await operation();
      } finally {
        if (transaction.before.size > 0) {
          this.rollback();
        }
      }
    });
  }

  initializeStore(
    storeName: string,
    partitions: readonly number[],
    inputPartitions: readonly { readonly topic: string; readonly partition: number }[],
    committedOffsets: ReadonlyMap<string, bigint | null>,
    canRestore: boolean,
  ): void {
    const positions = this.stateStorePositions.get(storeName) ?? new Map<number, KafkaStreamsPosition>();
    const committedPositions = this.committedStateStorePositions.get(storeName) ??
      new Map<number, KafkaStreamsPosition>();
    for (const partition of partitions) {
      const position = KafkaStreamsPosition.emptyPosition();
      if (canRestore) {
        for (const inputPartition of inputPartitions) {
          if (inputPartition.partition !== partition) {
            continue;
          }
          const committedOffset = committedOffsets.get(offsetKey(inputPartition.topic, inputPartition.partition));
          if (committedOffset !== null && committedOffset !== undefined && committedOffset > 0n) {
            position.withComponent(inputPartition.topic, inputPartition.partition, committedOffset - 1n);
          }
        }
      }
      positions.set(partition, position);
      committedPositions.set(partition, position.copy());
    }
    this.stateStorePositions.set(storeName, positions);
    this.committedStateStorePositions.set(storeName, committedPositions);
  }

  advance(operation: KafkaStreamsOperation, source: KafkaConsumerRecord): void {
    if (source.offset < 0n) {
      return;
    }
    for (const stateStore of stateStoresForPosition(operation)) {
      const byPartition = this.stateStorePositions.get(stateStore.name);
      if (byPartition === undefined) {
        continue;
      }
      const position = byPartition.get(source.partition) ?? KafkaStreamsPosition.emptyPosition();
      const transaction = this.transactionStorage.getStore();
      if (transaction !== undefined) {
        const beforeByPartition = transaction.before.get(stateStore.name) ?? new Map();
        if (!beforeByPartition.has(source.partition)) {
          const previous = byPartition.get(source.partition);
          beforeByPartition.set(source.partition, previous?.copy());
          transaction.before.set(stateStore.name, beforeByPartition);
        }
      }
      position.withComponent(source.topic, source.partition, source.offset);
      byPartition.set(source.partition, position);
    }
  }

  commit(): void {
    const transaction = this.transactionStorage.getStore();
    if (transaction === undefined) {
      return;
    }
    for (const [name, partitions] of transaction.before) {
      const currentPositions = this.stateStorePositions.get(name);
      const committedPositions = this.committedStateStorePositions.get(name) ?? new Map();
      for (const partition of partitions.keys()) {
        const current = currentPositions?.get(partition);
        if (current === undefined) {
          committedPositions.delete(partition);
        } else {
          committedPositions.set(partition, current.copy());
        }
      }
      this.committedStateStorePositions.set(name, committedPositions);
    }
    transaction.before.clear();
  }

  rollback(): void {
    const transaction = this.transactionStorage.getStore();
    if (transaction === undefined) {
      return;
    }
    for (const [name, partitions] of transaction.before) {
      const currentPositions = this.stateStorePositions.get(name) ?? new Map<number, KafkaStreamsPosition>();
      for (const [partition, previous] of partitions) {
        if (previous === undefined) {
          currentPositions.delete(partition);
        } else {
          currentPositions.set(partition, previous);
        }
      }
      this.stateStorePositions.set(name, currentPositions);
    }
    transaction.before.clear();
  }
}

function executePartitionQuery<Result>(
  store: KafkaStreamsReadOnlyKeyValueStore<unknown, unknown>,
  query: KafkaStreamsQuery<Result>,
  headersAware: boolean,
  executionInfoEnabled: boolean,
  windowType?: KafkaStreamsWindowType,
  serializeWindowedKey?: (key: KafkaStreamsWindowedKey<unknown>) => Uint8Array | null,
): KafkaStreamsQueryResult<Result> {
  try {
    return executeKafkaStreamsQuery(store, query, headersAware, executionInfoEnabled, windowType, serializeWindowedKey);
  } catch (cause) {
    return KafkaStreamsQueryResult.forFailure(
      'STORE_EXCEPTION',
      cause instanceof Error ? cause.message : String(cause),
      executionInfoEnabled,
    );
  }
}

function executeGlobalQuery<Result>(
  request: KafkaStreamsQueryRequest<Result>,
  store: KafkaStreamsReadOnlyKeyValueStore<unknown, unknown>,
  positionBound: KafkaStreamsPositionBound,
  position: KafkaStreamsPosition,
): KafkaStreamsStateQueryResult<Result> {
  const result = new KafkaStreamsStateQueryResult<Result>();
  let globalResult: KafkaStreamsQueryResult<Result>;
  if (!positionBound.isSatisfiedBy(position)) {
    globalResult = KafkaStreamsQueryResult.notUpToBound(
      position,
      positionBound,
      0,
      request.executionInfoEnabled(),
    );
  } else {
    globalResult = executePartitionQuery(
      store,
      request.getQuery(),
      false,
      request.executionInfoEnabled(),
    );
  }
  globalResult.setPosition(position);
  result.setGlobalResult(globalResult);
  return result;
}
