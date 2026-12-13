import { KafkaProtocolError } from '../errors.js';
import type { KafkaStreamsStateStore } from './streams-types.js';
import type { KafkaStreamsWindowJoinStoredValue } from './streams-window-join-runtime.js';
import type {
  KafkaStreamsKeyValueStoreEntry,
  KafkaStreamsReadOnlyKeyValueStore,
  KafkaStreamsValueAndTimestamp,
} from './streams-table.js';
import { cloneStateStoreValue, compareSerializedKeys, stateKeyFromId, stateKeyId } from './streams-runtime-utils.js';

interface KafkaStreamsLocalStoreEntry<Key, Value> {
  readonly key: Key;
  readonly value: KafkaStreamsValueAndTimestamp<Value>;
  readonly serializedKey: Uint8Array;
}

export function createKafkaStreamsLocalReadOnlyStore<Key, Value>(
  stateStore: KafkaStreamsStateStore,
  getPartitions: () => ReadonlyMap<number, ReadonlyMap<string, KafkaStreamsWindowJoinStoredValue>> | undefined,
  assertAvailable: () => void,
): KafkaStreamsReadOnlyKeyValueStore<Key, Value> {
  const serializeKey = (key: Key): Uint8Array => {
    if (key === null) {
      throw new KafkaProtocolError('Kafka Streams state store lookup key must not be null');
    }
    const serialized = stateStore.keySerde.serialize(key);
    if (serialized === null) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${stateStore.name} serialized a non-null lookup key to null`,
      );
    }
    return serialized;
  };
  const entries = (): KafkaStreamsLocalStoreEntry<Key, Value>[] => {
    const result: KafkaStreamsLocalStoreEntry<Key, Value>[] = [];
    for (const values of getPartitions()?.values() ?? []) {
      for (const [keyId, stored] of values) {
        const serializedKey = stateKeyFromId(keyId);
        const key = stateStore.keySerde.deserialize(serializedKey);
        if (key === null || stored.value === null) {
          throw new KafkaProtocolError(`Kafka Streams state store ${stateStore.name} contains invalid state`);
        }
        result.push({
          key: key as Key,
          value: Object.freeze({
            value: cloneStateStoreValue(stateStore, stored.value) as Value,
            timestamp: stored.timestamp,
          }),
          serializedKey,
        });
      }
    }
    return result.sort((left, right) => compareSerializedKeys(left.serializedKey, right.serializedKey));
  };
  return Object.freeze({
    get: (key: Key): KafkaStreamsValueAndTimestamp<Value> | null => {
      assertAvailable();
      const keyId = stateKeyId(serializeKey(key));
      for (const values of getPartitions()?.values() ?? []) {
        const stored = values.get(keyId);
        if (stored !== undefined) {
          return Object.freeze({
            value: cloneStateStoreValue(stateStore, stored.value) as Value,
            timestamp: stored.timestamp,
          });
        }
      }
      return null;
    },
    all: (): readonly KafkaStreamsKeyValueStoreEntry<Key, Value>[] => {
      assertAvailable();
      return Object.freeze(entries().map(({ key, value }) => Object.freeze({ key, value })));
    },
    range: (from: Key | null, to: Key | null): readonly KafkaStreamsKeyValueStoreEntry<Key, Value>[] => {
      assertAvailable();
      const fromBytes = from === null ? null : serializeKey(from);
      const toBytes = to === null ? null : serializeKey(to);
      if (fromBytes !== null && toBytes !== null && compareSerializedKeys(fromBytes, toBytes) > 0) {
        return Object.freeze([]);
      }
      return Object.freeze(entries()
        .filter(({ serializedKey }) =>
          (fromBytes === null || compareSerializedKeys(serializedKey, fromBytes) >= 0) &&
          (toBytes === null || compareSerializedKeys(serializedKey, toBytes) <= 0))
        .map(({ key, value }) => Object.freeze({ key, value })));
    },
    approximateNumEntries: (): bigint => {
      assertAvailable();
      let count = 0n;
      for (const values of getPartitions()?.values() ?? []) {
        count += BigInt(values.size);
      }
      return count;
    },
  });
}
