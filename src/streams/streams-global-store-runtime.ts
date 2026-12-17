import { KafkaProtocolError } from '../errors.js';
import type { KafkaClient } from '../client/kafka-client.js';
import type { KafkaConsumerOptions, KafkaConsumerRecord } from '../client/kafka-consumer.js';
import type {
  KafkaStreamsGlobalStateStore,
} from './streams-types.js';
import type { KafkaStreamsSerde } from './serde.js';
import type {
  KafkaStreamsWindowJoinStoredValue,
} from './streams-window-join-runtime.js';
import type {
  KafkaStreamsKeyValueStoreEntry,
  KafkaStreamsReadOnlyKeyValueStore,
  KafkaStreamsValueAndTimestamp,
} from './streams-table.js';
import { KafkaStreamsPosition, type KafkaStreamsQueryIsolationLevel } from './streams-query.js';
import type { KafkaStreamsRestoreListenerRuntime } from './streams-restore-listener-runtime.js';
import { cloneStateStoreValue, compareSerializedKeys, offsetKey, stateKeyFromId, stateKeyId } from './streams-runtime-utils.js';

interface KafkaStreamsRestoreBatch {
  endOffset: bigint;
  count: bigint;
}

interface KafkaStreamsGlobalConsumerRuntime {
  readonly topic: string;
  readonly consumer: ReturnType<KafkaClient['consumer']>;
  readonly stores: readonly KafkaStreamsGlobalStateStore[];
  readonly pendingRecords: KafkaConsumerRecord[];
}

export class KafkaStreamsGlobalStoreRuntime {
  private readonly consumers: KafkaStreamsGlobalConsumerRuntime[] = [];
  private readonly values = new Map<string, Map<string, KafkaStreamsWindowJoinStoredValue>>();
  private readonly positions = new Map<string, KafkaStreamsPosition>();
  private ready = false;
  private consumerTask: Promise<void> | undefined;
  private failure: unknown;

  constructor(
    private readonly clients: ReadonlyMap<string, KafkaClient>,
    private readonly stores: readonly KafkaStreamsGlobalStateStore[],
    private readonly consumerOptions: Pick<
      KafkaConsumerOptions,
      'rackId' | 'fetchMaxWaitMs' | 'fetchMinBytes' | 'fetchMaxBytes' | 'partitionFetchMaxBytes' | 'maxPollRecords'
    >,
    private readonly isolationLevel: NonNullable<KafkaConsumerOptions['isolationLevel']>,
    private readonly restoreListeners: KafkaStreamsRestoreListenerRuntime,
  ) {
    for (const store of stores) {
      this.values.set(store.name, new Map());
      this.positions.set(store.name, KafkaStreamsPosition.emptyPosition());
    }
  }

  get error(): unknown {
    return this.failure;
  }

  async prepare(signal: AbortSignal): Promise<void> {
    const storesByTopic = new Map<string, KafkaStreamsGlobalStateStore[]>();
    for (const store of this.stores) {
      const stores = storesByTopic.get(store.sourceTopic) ?? [];
      stores.push(store);
      storesByTopic.set(store.sourceTopic, stores);
      this.values.get(store.name)?.clear();
      this.positions.set(store.name, KafkaStreamsPosition.emptyPosition());
    }
    for (const [topic, stores] of storesByTopic) {
      await this.prepareTopicRestore(topic, stores, signal);
    }
  }

  private async prepareTopicRestore(
    topic: string,
    stores: readonly KafkaStreamsGlobalStateStore[],
    signal: AbortSignal,
  ): Promise<void> {
    const client = this.clients.get(topic);
    if (client === undefined) {
      throw new KafkaProtocolError(`Kafka Streams global table source ${topic} has no client`);
    }
    const consumer = client.consumer({
      ...this.consumerOptions,
      autoOffsetReset: 'earliest',
      isolationLevel: this.isolationLevel,
    });
    const runtime = { topic, consumer, stores, pendingRecords: [] as KafkaConsumerRecord[] };
    this.consumers.push(runtime);
    const topicPartitions = await consumer.partitionsFor(topic, { signal });
    const partitions = topicPartitions
      .map(({ partitionIndex }) => ({ topic, partition: partitionIndex }))
      .sort((left, right) => left.partition - right.partition);
    if (partitions.length === 0) {
      throw new KafkaProtocolError(`Kafka Streams global table source ${topic} has no partitions`);
    }
    await consumer.assign(partitions);
    const starts = offsetMap(await consumer.beginningOffsets(partitions, { signal }));
    for (const partition of partitions) {
      await consumer.seek(partition, starts.get(offsetKey(partition.topic, partition.partition)) ?? 0n);
    }
    const targets = offsetMap(await consumer.endOffsets(partitions, { signal }));
    this.startTopicRestore(stores, partitions, starts, targets);
    await this.restoreTopicToEnd(consumer, stores, partitions, targets, runtime.pendingRecords, signal);
  }

  private startTopicRestore(
    stores: readonly KafkaStreamsGlobalStateStore[],
    partitions: readonly { readonly topic: string; readonly partition: number }[],
    starts: ReadonlyMap<string, bigint>,
    targets: ReadonlyMap<string, bigint>,
  ): void {
    for (const store of stores) {
      for (const partition of partitions) {
        const key = offsetKey(partition.topic, partition.partition);
        this.restoreListeners.startRestore(
          partition,
          store.name,
          starts.get(key) ?? 0n,
          targets.get(key) ?? 0n,
        );
      }
    }
  }

  private async restoreTopicToEnd(
    consumer: ReturnType<KafkaClient['consumer']>,
    stores: readonly KafkaStreamsGlobalStateStore[],
    partitions: readonly { readonly topic: string; readonly partition: number }[],
    targets: ReadonlyMap<string, bigint>,
    pendingRecords: KafkaConsumerRecord[],
    signal: AbortSignal,
  ): Promise<void> {
    const unfinished = new Map(partitions.map((partition) => [
      offsetKey(partition.topic, partition.partition),
      partition,
    ]));
    try {
      while (unfinished.size > 0) {
        await this.finishReachedTopicPartitions(consumer, stores, targets, unfinished, signal);
        if (unfinished.size === 0) {
          break;
        }
        const records = await consumer.poll({ signal });
        for (const record of records) {
          const target = targets.get(offsetKey(record.topic, record.partition));
          if (target !== undefined && record.offset >= target) {
            pendingRecords.push(record);
          }
        }
        this.notifyTopicRestoreBatches(
          stores,
          partitions,
          this.apply(stores, records, targets),
        );
      }
    } catch (cause) {
      if (signal.aborted) {
        for (const store of stores) {
          for (const partition of unfinished.values()) {
            this.restoreListeners.suspendRestore(partition, store.name);
          }
        }
      }
      throw cause;
    }
    consumer.resume(partitions);
  }

  private async finishReachedTopicPartitions(
    consumer: ReturnType<KafkaClient['consumer']>,
    stores: readonly KafkaStreamsGlobalStateStore[],
    targets: ReadonlyMap<string, bigint>,
    unfinished: Map<string, { readonly topic: string; readonly partition: number }>,
    signal: AbortSignal,
  ): Promise<void> {
    for (const [key, partition] of unfinished) {
      const target = targets.get(key) ?? 0n;
      if (await consumer.position(partition, { signal }) >= target) {
        unfinished.delete(key);
        for (const store of stores) {
          this.restoreListeners.finishRestore(partition, store.name);
        }
        consumer.pause([partition]);
      }
    }
  }

  private notifyTopicRestoreBatches(
    stores: readonly KafkaStreamsGlobalStateStore[],
    partitions: readonly { readonly topic: string; readonly partition: number }[],
    batches: ReadonlyMap<string, ReadonlyMap<number, KafkaStreamsRestoreBatch>>,
  ): void {
    for (const store of stores) {
      for (const partition of partitions) {
        const batch = batches.get(store.name)?.get(partition.partition);
        if (batch !== undefined) {
          this.restoreListeners.restoreBatch(partition, store.name, batch.endOffset, batch.count);
        }
      }
    }
  }

  start(controller: AbortController): void {
    if (this.consumers.length === 0) {
      return;
    }
    const task = Promise.all(this.consumers.map(async (runtime) => {
      if (runtime.pendingRecords.length > 0) {
        this.apply(runtime.stores, runtime.pendingRecords.splice(0));
      }
      while (!controller.signal.aborted) {
        const records = await runtime.consumer.poll({ signal: controller.signal });
        this.apply(runtime.stores, records);
      }
    })).then(() => undefined).catch((cause: unknown) => {
      if (controller.signal.aborted) {
        if (this.failure === undefined) {
          return;
        }
      } else {
        this.failure = cause;
        controller.abort(cause);
      }
      throw cause;
    });
    this.consumerTask = task;
    void task.catch(() => undefined);
  }

  markReady(): void {
    this.ready = true;
  }

  lookup(storeName: string, key: Uint8Array): KafkaStreamsWindowJoinStoredValue | undefined {
    const values = this.values.get(storeName);
    if (values === undefined) {
      throw new KafkaProtocolError(`Kafka Streams global store ${storeName} is not registered`);
    }
    const stored = values.get(stateKeyId(key));
    if (stored === undefined) {
      return undefined;
    }
    const store = this.stores.find(({ name }) => name === storeName)!;
    return { value: cloneStateStoreValue(store, stored.value), timestamp: stored.timestamp };
  }

  position(storeName: string): KafkaStreamsPosition {
    const position = this.positions.get(storeName);
    if (position === undefined) {
      throw new KafkaProtocolError(`Kafka Streams global store ${storeName} does not exist`);
    }
    return position.copy();
  }

  store<Key, Value>(storeName: string, isRunning: () => boolean): KafkaStreamsReadOnlyKeyValueStore<Key, Value> {
    const stateStore = this.stores.find((store) => store.name === storeName);
    if (stateStore === undefined) {
      throw new KafkaProtocolError(`Kafka Streams global state store ${storeName} does not exist`);
    }
    const values = this.values.get(storeName)!;
    const assertAvailable = (): void => {
      if (!this.ready || !isRunning()) {
        throw new KafkaProtocolError(`Kafka Streams global state store ${storeName} is not available`);
      }
    };
    const keyBytes = (key: Key): Uint8Array => {
      if (key === null) {
        throw new KafkaProtocolError('Kafka Streams global store lookup key must not be null');
      }
      const serialized = stateStore.keySerde.serialize(key);
      if (serialized === null) {
        throw new KafkaProtocolError(
          `Kafka Streams global store ${storeName} serialized a non-null lookup key to null`,
        );
      }
      return serialized;
    };
    const entries = (): KafkaStreamsKeyValueStoreEntry<Key, Value>[] => [...values.entries()]
      .map(([keyId, stored]) => {
        const key = stateStore.keySerde.deserialize(stateKeyFromId(keyId));
        if (key === null || stored.value === null) {
          throw new KafkaProtocolError(`Kafka Streams global store ${storeName} contains invalid state`);
        }
        return {
          key: key as Key,
          value: Object.freeze({
            value: cloneStateStoreValue(stateStore, stored.value) as Value,
            timestamp: stored.timestamp,
          }),
          serializedKey: stateKeyFromId(keyId),
        };
      })
      .sort((left, right) => compareSerializedKeys(left.serializedKey, right.serializedKey))
      .map(({ key, value }) => Object.freeze({ key, value }));
    const store: KafkaStreamsReadOnlyKeyValueStore<Key, Value> = Object.freeze({
      readOnly: (isolationLevel: KafkaStreamsQueryIsolationLevel) => {
        if (isolationLevel !== 'READ_COMMITTED' && isolationLevel !== 'READ_UNCOMMITTED') {
          throw new KafkaProtocolError('Kafka Streams store isolationLevel must be READ_UNCOMMITTED or READ_COMMITTED');
        }
        return store;
      },
      get: (key: Key): KafkaStreamsValueAndTimestamp<Value> | null => {
        assertAvailable();
        const stored = values.get(stateKeyId(keyBytes(key)));
        return stored === undefined
          ? null
          : Object.freeze({
            value: cloneStateStoreValue(stateStore, stored.value) as Value,
            timestamp: stored.timestamp,
          });
      },
      all: (): readonly KafkaStreamsKeyValueStoreEntry<Key, Value>[] => {
        assertAvailable();
        return Object.freeze(entries());
      },
      range: (from: Key | null, to: Key | null): readonly KafkaStreamsKeyValueStoreEntry<Key, Value>[] => {
        assertAvailable();
        const fromBytes = from === null ? null : keyBytes(from);
        const toBytes = to === null ? null : keyBytes(to);
        if (fromBytes !== null && toBytes !== null && compareSerializedKeys(fromBytes, toBytes) > 0) {
          return Object.freeze([]);
        }
        return Object.freeze(entries().filter(({ key }) => {
          const serialized = keyBytes(key);
          return (fromBytes === null || compareSerializedKeys(serialized, fromBytes) >= 0) &&
            (toBytes === null || compareSerializedKeys(serialized, toBytes) <= 0);
        }));
      },
      reverseAll: (): readonly KafkaStreamsKeyValueStoreEntry<Key, Value>[] => {
        assertAvailable();
        return Object.freeze(entries().reverse());
      },
      reverseRange: (
        from: Key | null,
        to: Key | null,
      ): readonly KafkaStreamsKeyValueStoreEntry<Key, Value>[] => {
        assertAvailable();
        const fromBytes = from === null ? null : keyBytes(from);
        const toBytes = to === null ? null : keyBytes(to);
        if (fromBytes !== null && toBytes !== null && compareSerializedKeys(fromBytes, toBytes) > 0) {
          return Object.freeze([]);
        }
        return Object.freeze(entries().filter(({ key }) => {
          const serialized = keyBytes(key);
          return (fromBytes === null || compareSerializedKeys(serialized, fromBytes) >= 0) &&
            (toBytes === null || compareSerializedKeys(serialized, toBytes) <= 0);
        }).reverse());
      },
      prefixScan: <Prefix>(
        prefix: Prefix,
        prefixSerde: KafkaStreamsSerde<Prefix>,
      ): readonly KafkaStreamsKeyValueStoreEntry<Key, Value>[] => {
        assertAvailable();
        if (prefix === null || prefix === undefined || prefixSerde === null || typeof prefixSerde !== 'object' ||
          typeof prefixSerde.serialize !== 'function') {
          throw new KafkaProtocolError('Kafka Streams prefix scan requires a prefix and its serde');
        }
        const serializedPrefix = prefixSerde.serialize(prefix);
        if (serializedPrefix === null) {
          throw new KafkaProtocolError('Kafka Streams prefix serde returned null for a non-null prefix');
        }
        return Object.freeze(entries().filter(({ key }) => {
          const serializedKey = keyBytes(key);
          return serializedPrefix.byteLength <= serializedKey.byteLength &&
            serializedPrefix.every((byte, index) => serializedKey[index] === byte);
        }));
      },
      approximateNumEntries: (): bigint => {
        assertAvailable();
        return BigInt(values.size);
      },
    });
    return store;
  }

  async close(): Promise<void> {
    this.ready = false;
    let failed = false;
    let failure: unknown;
    if (this.consumerTask !== undefined) {
      try {
        await this.consumerTask;
      } catch (cause) {
        failed = true;
        failure = cause;
      }
    }
    for (const runtime of this.consumers) {
      try {
        await runtime.consumer.close();
      } catch (cause) {
        if (!failed) {
          failed = true;
          failure = cause;
        }
      }
    }
    if (failed) {
      throw failure;
    }
  }

  private apply(
    stores: readonly KafkaStreamsGlobalStateStore[],
    records: readonly KafkaConsumerRecord[],
    targets?: ReadonlyMap<string, bigint>,
  ): Map<string, Map<number, KafkaStreamsRestoreBatch>> {
    const batches = new Map<string, Map<number, KafkaStreamsRestoreBatch>>();
    for (const record of records) {
      const target = targets?.get(offsetKey(record.topic, record.partition));
      if (target !== undefined && record.offset >= target) {
        continue;
      }
      for (const stateStore of stores) {
        let storeBatches = batches.get(stateStore.name);
        if (storeBatches === undefined) {
          storeBatches = new Map();
          batches.set(stateStore.name, storeBatches);
        }
        const batch = storeBatches.get(record.partition);
        if (batch === undefined) {
          storeBatches.set(record.partition, { endOffset: record.offset, count: 1n });
        } else {
          batch.endOffset = record.offset > batch.endOffset ? record.offset : batch.endOffset;
          batch.count++;
        }
        const position = this.positions.get(stateStore.name);
        if (position !== undefined && record.offset >= 0n) {
          position.withComponent(record.topic, record.partition, record.offset);
        }
        if (record.key === null) {
          continue;
        }
        const key = stateStore.keySerde.deserialize(record.key, record.headers);
        if (key === null) {
          continue;
        }
        const keyBytes = stateStore.keySerde.serialize(key);
        if (keyBytes === null) {
          throw new KafkaProtocolError(
            `Kafka Streams global store ${stateStore.name} serialized a non-null source key to null`,
          );
        }
        const values = this.values.get(stateStore.name);
        if (values === undefined) {
          throw new KafkaProtocolError(`Kafka Streams global store ${stateStore.name} is not registered`);
        }
        const keyId = stateKeyId(keyBytes);
        if (record.value === null) {
          values.delete(keyId);
          continue;
        }
        const value = stateStore.valueSerde.deserialize(record.value, record.headers);
        if (value === null) {
          values.delete(keyId);
        } else {
          values.set(keyId, { value, timestamp: record.timestamp });
        }
      }
    }
    return batches;
  }
}

function offsetMap(
  offsets: readonly { readonly topic: string; readonly partition: number; readonly offset: bigint }[],
): Map<string, bigint> {
  return new Map(offsets.map(({ topic, partition, offset }) => [offsetKey(topic, partition), offset]));
}
