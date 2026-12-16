import { Buffer } from 'node:buffer';
import { AsyncLocalStorage } from 'node:async_hooks';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaStreamsStateStore } from './streams-types.js';
import { stateKeyFromId } from './streams-runtime-utils.js';
import type { KafkaStreamsWindowJoinStoredValue } from './streams-window-join-runtime.js';

type StateStoreValues = Map<string, Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>>;

type StateStoreMutation =
  | { readonly kind: 'put'; readonly value: KafkaStreamsWindowJoinStoredValue; readonly bytes: number }
  | { readonly kind: 'delete'; readonly bytes: number };

interface StateStoreTransaction {
  readonly sequence: number;
  readonly overlays: Map<Map<string, KafkaStreamsWindowJoinStoredValue>, Map<string, StateStoreMutation>>;
  readonly pendingBytesByStore: Map<string, number>;
  pendingBytes: number;
  active: boolean;
  unloggedOnly: boolean;
}

const stateStoreDelete = Symbol('kafka-streams-state-store-delete');

function estimateMutationBytes(
  stateStore: KafkaStreamsStateStore,
  keyId: string,
  value: KafkaStreamsWindowJoinStoredValue | typeof stateStoreDelete,
): number {
  const keyBytes = stateKeyFromId(keyId).byteLength;
  if (value === stateStoreDelete) {
    return keyBytes + 16;
  }
  try {
    const serializedValueBytes = stateStore.valueSerde.serialize(value.value)?.byteLength ?? 0;
    const headerBytes = (stateStore.headersAware ? value.headers ?? [] : []).reduce(
      (total, header) => total + Buffer.byteLength(header.key) +
        (typeof header.value === 'string' ? Buffer.byteLength(header.value) : header.value?.byteLength ?? 0) + 8,
      0,
    );
    return keyBytes + serializedValueBytes + headerBytes + 32;
  } catch {
    return keyBytes + 128;
  }
}

function unwrapProxy<T extends object>(value: T, proxies: WeakMap<object, object>): T {
  return (proxies.get(value) as T | undefined) ?? value;
}

/** @internal */
export class KafkaStreamsStateStoreBuffer {
  private readonly stateStoresByName: ReadonlyMap<string, KafkaStreamsStateStore>;
  private readonly hasUnloggedStores: boolean;
  private readonly transactions = new Set<StateStoreTransaction>();
  private readonly transactionStorage = new AsyncLocalStorage<StateStoreTransaction>();
  private readonly pendingBytesByStore = new Map<string, number>();
  private readonly byteObservers = new Map<string, (bytes: number) => void>();
  private nextTransactionSequence = 0;
  private pendingBytes = 0;

  constructor(stateStores: readonly KafkaStreamsStateStore[]) {
    this.stateStoresByName = new Map(stateStores.map((stateStore) => [stateStore.name, stateStore]));
    this.hasUnloggedStores = stateStores.some(({ loggingEnabled }) => loggingEnabled === false);
  }

  get uncommittedBytes(): number {
    return this.transactionStorage.getStore()?.pendingBytes ?? this.pendingBytes;
  }

  bytesForStore(storeName: string): number {
    return this.pendingBytesByStore.get(storeName) ?? 0;
  }

  observeStoreBytes(storeName: string, observer: (bytes: number) => void): void {
    this.byteObservers.set(storeName, observer);
  }

  runInTransaction<Result>(operation: () => Promise<Result>): Promise<Result> {
    const transaction: StateStoreTransaction = {
      sequence: this.nextTransactionSequence++,
      overlays: new Map(),
      pendingBytesByStore: new Map(),
      pendingBytes: 0,
      active: false,
      unloggedOnly: false,
    };
    this.transactions.add(transaction);
    return this.transactionStorage.run(transaction, async () => {
      try {
        return await operation();
      } finally {
        if (transaction.active) {
          this.abort();
        }
        this.transactions.delete(transaction);
      }
    });
  }

  begin(unloggedOnly = false): void {
    const transaction = this.transactionStorage.getStore();
    if (transaction === undefined) {
      throw new KafkaProtocolError('Kafka Streams state-store transaction context is missing');
    }
    if (transaction.active) {
      throw new KafkaProtocolError('Kafka Streams state-store buffer already has an active transaction');
    }
    if (unloggedOnly && !this.hasUnloggedStores) {
      return;
    }
    transaction.unloggedOnly = unloggedOnly;
    transaction.active = true;
  }

  commit(): void {
    const transaction = this.transactionStorage.getStore();
    if (transaction === undefined || !transaction.active) {
      return;
    }
    for (const [base, mutations] of transaction.overlays) {
      for (const [key, mutation] of mutations) {
        if (mutation.kind === 'delete') {
          base.delete(key);
        } else {
          base.set(key, mutation.value);
        }
      }
    }
    this.reset(transaction);
  }

  abort(): void {
    const transaction = this.transactionStorage.getStore();
    if (transaction === undefined || !transaction.active) {
      return;
    }
    this.reset(transaction);
  }

  wrap(base: StateStoreValues): StateStoreValues {
    const proxyTargets = new WeakMap<object, object>();
    const partitionsViews = new WeakMap<Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>, object>();
    const valuesViews = new WeakMap<Map<string, KafkaStreamsWindowJoinStoredValue>, object>();
    const storeNames = this.stateStoresByName;

    const viewValues = (
      storeName: string,
      values: Map<string, KafkaStreamsWindowJoinStoredValue>,
    ): Map<string, KafkaStreamsWindowJoinStoredValue> => {
      const existing = valuesViews.get(values);
      if (existing !== undefined) {
        return existing as Map<string, KafkaStreamsWindowJoinStoredValue>;
      }
      const stateStore = storeNames.get(storeName);
      if (stateStore === undefined) {
        return values;
      }
      const view = new Proxy(values, {
        get: (target, property) => {
          if (property === 'size') {
            return this.visibleEntries(target).size;
          }
          if (property === 'get') {
            return (key: string): KafkaStreamsWindowJoinStoredValue | undefined =>
              this.read(target, key);
          }
          if (property === 'has') {
            return (key: string): boolean => this.read(target, key) !== undefined;
          }
          if (property === 'set') {
            return (key: string, value: KafkaStreamsWindowJoinStoredValue): Map<string, KafkaStreamsWindowJoinStoredValue> => {
              this.write(target, storeName, stateStore, key, value);
              return view;
            };
          }
          if (property === 'delete') {
            return (key: string): boolean => this.delete(target, storeName, stateStore, key);
          }
          if (property === 'clear') {
            return (): void => {
              for (const key of this.visibleEntries(target).keys()) {
                this.delete(target, storeName, stateStore, key);
              }
            };
          }
          if (property === 'entries' || property === Symbol.iterator) {
            return (): IterableIterator<[string, KafkaStreamsWindowJoinStoredValue]> =>
              this.visibleEntries(target).entries();
          }
          if (property === 'keys') {
            return (): IterableIterator<string> => this.visibleEntries(target).keys();
          }
          if (property === 'values') {
            return (): IterableIterator<KafkaStreamsWindowJoinStoredValue> =>
              this.visibleEntries(target).values();
          }
          if (property === 'forEach') {
            return (
              callback: (value: KafkaStreamsWindowJoinStoredValue, key: string, map: Map<string, KafkaStreamsWindowJoinStoredValue>) => void,
              thisArg?: unknown,
            ): void => {
              for (const [key, value] of this.visibleEntries(target)) {
                callback.call(thisArg, value, key, view);
              }
            };
          }
          const value = Reflect.get(target, property, target) as unknown;
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
      valuesViews.set(values, view);
      proxyTargets.set(view, values);
      return view;
    };

    const viewPartitions = (
      storeName: string,
      partitions: Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>,
    ): Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>> => {
      const existing = partitionsViews.get(partitions);
      if (existing !== undefined) {
        return existing as Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>;
      }
      const view = new Proxy(partitions, {
        get: (target, property) => {
          if (property === 'get') {
            return (partition: number): Map<string, KafkaStreamsWindowJoinStoredValue> | undefined => {
              const values = Map.prototype.get.call(target, partition) as
                Map<string, KafkaStreamsWindowJoinStoredValue> | undefined;
              return values === undefined ? undefined : viewValues(storeName, values);
            };
          }
          if (property === 'set') {
            return (
              partition: number,
              values: Map<string, KafkaStreamsWindowJoinStoredValue>,
            ): Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>> => {
              const unwrapped = unwrapProxy(values, proxyTargets);
              Map.prototype.set.call(target, partition, unwrapped);
              return view;
            };
          }
          if (property === 'values') {
            return function* (): IterableIterator<Map<string, KafkaStreamsWindowJoinStoredValue>> {
              for (const values of Map.prototype.values.call(target) as Iterable<Map<string, KafkaStreamsWindowJoinStoredValue>>) {
                yield viewValues(storeName, values);
              }
            };
          }
          if (property === 'entries' || property === Symbol.iterator) {
            return function* (): IterableIterator<[number, Map<string, KafkaStreamsWindowJoinStoredValue>]> {
              for (const [partition, values] of Map.prototype.entries.call(target) as Iterable<
                [number, Map<string, KafkaStreamsWindowJoinStoredValue>]
              >) {
                yield [partition, viewValues(storeName, values)];
              }
            };
          }
          if (property === 'forEach') {
            return (
              callback: (value: Map<string, KafkaStreamsWindowJoinStoredValue>, key: number, map: Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>) => void,
              thisArg?: unknown,
            ): void => {
              for (const [partition, values] of view) {
                callback.call(thisArg, values, partition, view);
              }
            };
          }
          const value = Reflect.get(target, property, target) as unknown;
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
      partitionsViews.set(partitions, view);
      proxyTargets.set(view, partitions);
      return view;
    };

    const stateValuesView = new Proxy(base, {
      get: (target, property) => {
        if (property === 'get') {
          return (storeName: string): Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>> | undefined => {
            const partitions = Map.prototype.get.call(target, storeName) as
              Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>> | undefined;
            return partitions === undefined ? undefined : viewPartitions(storeName, partitions);
          };
        }
        if (property === 'set') {
          return (
            storeName: string,
            partitions: Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>,
          ): StateStoreValues => {
            const unwrapped = unwrapProxy(partitions, proxyTargets);
            Map.prototype.set.call(target, storeName, unwrapped);
            return stateValuesView;
          };
        }
        const value = Reflect.get(target, property, target) as unknown;
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    proxyTargets.set(stateValuesView, base);
    return stateValuesView;
  }

  private read(base: Map<string, KafkaStreamsWindowJoinStoredValue>, key: string): KafkaStreamsWindowJoinStoredValue | undefined {
    const current = this.transactionStorage.getStore();
    if (current?.active) {
      const mutation = current.overlays.get(base)?.get(key);
      if (mutation === undefined) {
        return base.get(key);
      }
      return mutation.kind === 'delete' ? undefined : mutation.value;
    }
    if (current === undefined) {
      let latest: StateStoreMutation | undefined;
      for (const transaction of this.transactions) {
        if (transaction.active) {
          const mutation = transaction.overlays.get(base)?.get(key);
          if (mutation !== undefined) {
            latest = mutation;
          }
        }
      }
      if (latest !== undefined) {
        return latest.kind === 'delete' ? undefined : latest.value;
      }
    }
    return base.get(key);
  }

  private visibleEntries(base: Map<string, KafkaStreamsWindowJoinStoredValue>): Map<string, KafkaStreamsWindowJoinStoredValue> {
    const values = new Map(base);
    const current = this.transactionStorage.getStore();
    let transactions: readonly StateStoreTransaction[];
    if (current === undefined) {
      transactions = [...this.transactions].filter((transaction) => transaction.active);
    } else {
      transactions = current.active ? [current] : [];
    }
    for (const transaction of transactions) {
      for (const [key, mutation] of transaction.overlays.get(base) ?? []) {
        if (mutation.kind === 'delete') {
          values.delete(key);
        } else {
          values.set(key, mutation.value);
        }
      }
    }
    return values;
  }

  private write(
    base: Map<string, KafkaStreamsWindowJoinStoredValue>,
    storeName: string,
    stateStore: KafkaStreamsStateStore,
    key: string,
    value: KafkaStreamsWindowJoinStoredValue,
  ): void {
    const transaction = this.transactionStorage.getStore();
    if (transaction === undefined || !transaction.active || (transaction.unloggedOnly && stateStore.loggingEnabled !== false)) {
      base.set(key, value);
      return;
    }
    const mutations = this.mutationsFor(transaction, base);
    const previous = mutations.get(key);
    const bytes = estimateMutationBytes(stateStore, key, value);
    this.updateByteCounts(transaction, storeName, bytes - (previous?.bytes ?? 0));
    mutations.set(key, { kind: 'put', value, bytes });
  }

  private delete(
    base: Map<string, KafkaStreamsWindowJoinStoredValue>,
    storeName: string,
    stateStore: KafkaStreamsStateStore,
    key: string,
  ): boolean {
    const transaction = this.transactionStorage.getStore();
    if (transaction === undefined || !transaction.active || (transaction.unloggedOnly && stateStore.loggingEnabled !== false)) {
      return base.delete(key);
    }
    if (this.read(base, key) === undefined) {
      return false;
    }
    const mutations = this.mutationsFor(transaction, base);
    const previous = mutations.get(key);
    const bytes = estimateMutationBytes(stateStore, key, stateStoreDelete);
    this.updateByteCounts(transaction, storeName, bytes - (previous?.bytes ?? 0));
    mutations.set(key, { kind: 'delete', bytes });
    return true;
  }

  private mutationsFor(
    transaction: StateStoreTransaction,
    base: Map<string, KafkaStreamsWindowJoinStoredValue>,
  ): Map<string, StateStoreMutation> {
    let mutations = transaction.overlays.get(base);
    if (mutations === undefined) {
      mutations = new Map();
      transaction.overlays.set(base, mutations);
    }
    return mutations;
  }

  private updateByteCounts(transaction: StateStoreTransaction, storeName: string, delta: number): void {
    if (delta === 0) {
      return;
    }
    transaction.pendingBytes += delta;
    const transactionBytes = (transaction.pendingBytesByStore.get(storeName) ?? 0) + delta;
    if (transactionBytes > 0) {
      transaction.pendingBytesByStore.set(storeName, transactionBytes);
    } else {
      transaction.pendingBytesByStore.delete(storeName);
    }
    this.pendingBytes += delta;
    const bytes = (this.pendingBytesByStore.get(storeName) ?? 0) + delta;
    if (bytes > 0) {
      this.pendingBytesByStore.set(storeName, bytes);
    } else {
      this.pendingBytesByStore.delete(storeName);
    }
    this.byteObservers.get(storeName)?.(Math.max(0, bytes));
  }

  private reset(transaction: StateStoreTransaction): void {
    const changedStores = [...transaction.pendingBytesByStore.entries()];
    transaction.active = false;
    transaction.overlays.clear();
    transaction.pendingBytesByStore.clear();
    transaction.pendingBytes = 0;
    for (const storeName of changedStores) {
      const [name, bytes] = storeName;
      this.pendingBytes -= bytes;
      const globalBytes = (this.pendingBytesByStore.get(name) ?? 0) - bytes;
      if (globalBytes > 0) {
        this.pendingBytesByStore.set(name, globalBytes);
      } else {
        this.pendingBytesByStore.delete(name);
      }
      this.byteObservers.get(name)?.(Math.max(0, globalBytes));
    }
  }
}
