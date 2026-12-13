import { KafkaProtocolError } from '../errors.js';
import type { KafkaClient } from '../client/kafka-client.js';
import type { KafkaConsumerOptions, KafkaConsumerRecord } from '../client/kafka-consumer.js';
import type {
  KafkaStreamsGlobalStateStore,
} from './streams-types.js';
import type {
  KafkaStreamsWindowJoinStoredValue,
} from './streams-window-join-runtime.js';
import type {
  KafkaStreamsKeyValueStoreEntry,
  KafkaStreamsReadOnlyKeyValueStore,
  KafkaStreamsValueAndTimestamp,
} from './streams-table.js';
import { cloneStateStoreValue, compareSerializedKeys, offsetKey, stateKeyFromId, stateKeyId } from './streams-runtime-utils.js';

interface KafkaStreamsGlobalConsumerRuntime {
  readonly topic: string;
  readonly consumer: ReturnType<KafkaClient['consumer']>;
  readonly stores: readonly KafkaStreamsGlobalStateStore[];
}

export class KafkaStreamsGlobalStoreRuntime {
  private readonly consumers: KafkaStreamsGlobalConsumerRuntime[] = [];
  private readonly values = new Map<string, Map<string, KafkaStreamsWindowJoinStoredValue>>();
  private ready = false;
  private consumerTask: Promise<void> | undefined;
  private failure: unknown;

  constructor(
    private readonly client: KafkaClient,
    private readonly stores: readonly KafkaStreamsGlobalStateStore[],
    private readonly consumerOptions: Pick<
      KafkaConsumerOptions,
      'fetchMaxWaitMs' | 'fetchMinBytes' | 'fetchMaxBytes' | 'partitionFetchMaxBytes'
    >,
    private readonly isolationLevel: NonNullable<KafkaConsumerOptions['isolationLevel']>,
  ) {
    for (const store of stores) {
      this.values.set(store.name, new Map());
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
    }
    for (const [topic, stores] of storesByTopic) {
      const consumer = this.client.consumer({
        ...this.consumerOptions,
        autoOffsetReset: 'earliest',
        isolationLevel: this.isolationLevel,
      });
      const runtime = { topic, consumer, stores };
      this.consumers.push(runtime);
      const topicPartitions = await consumer.partitionsFor(topic, { signal });
      const partitions = topicPartitions
        .map(({ partitionIndex }) => ({ topic, partition: partitionIndex }))
        .sort((left, right) => left.partition - right.partition);
      if (partitions.length === 0) {
        throw new KafkaProtocolError(`Kafka Streams global table source ${topic} has no partitions`);
      }
      await consumer.assign(partitions);
      await consumer.seekToBeginning(partitions, { signal });
      const endOffsets = await consumer.endOffsets(partitions, { signal });
      const targets = new Map(endOffsets.map(({ topic: endTopic, partition, offset }) => [
        offsetKey(endTopic, partition),
        offset,
      ]));
      while (true) {
        let complete = true;
        for (const partition of partitions) {
          const key = offsetKey(partition.topic, partition.partition);
          if (await consumer.position(partition, { signal }) < (targets.get(key) ?? 0n)) {
            complete = false;
            break;
          }
        }
        if (complete) {
          break;
        }
        const records = await consumer.poll({ signal });
        this.apply(stores, records);
      }
    }
  }

  start(controller: AbortController): void {
    if (this.consumers.length === 0) {
      return;
    }
    const task = Promise.all(this.consumers.map(async (runtime) => {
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
    return Object.freeze({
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
      approximateNumEntries: (): bigint => {
        assertAvailable();
        return BigInt(values.size);
      },
    });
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

  private apply(stores: readonly KafkaStreamsGlobalStateStore[], records: readonly KafkaConsumerRecord[]): void {
    for (const record of records) {
      if (record.key === null) {
        continue;
      }
      for (const stateStore of stores) {
        const key = stateStore.keySerde.deserialize(record.key);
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
        const value = stateStore.valueSerde.deserialize(record.value);
        if (value === null) {
          values.delete(keyId);
        } else {
          values.set(keyId, { value, timestamp: record.timestamp });
        }
      }
    }
  }
}
