import type { KafkaStreamsOperation, KafkaStreamsRecordContext } from './streams-types.js';

type MaybePromise<Value> = Value | Promise<Value>;

export type KafkaStreamsValueMapper<Value, Output> = (
  value: Value | null,
  context: KafkaStreamsRecordContext | null,
) => MaybePromise<Output>;

export type KafkaStreamsValueMapperWithKey<Key, Value, Output> = (
  key: Key | null,
  value: Value | null,
  context: KafkaStreamsRecordContext | null,
) => MaybePromise<Output>;

export function createKafkaStreamsFlatMapValuesOperation<Key, Value, NextValue>(
  mapper: KafkaStreamsValueMapperWithKey<Key, Value, Iterable<NextValue | null>>,
): KafkaStreamsOperation {
  return {
    kind: 'flat-map',
    apply: async (record, context) => Array.from(
      await mapper(record.key as Key | null, record.value as Value | null, context),
      (value) => ({ key: record.key, value }),
    ),
  };
}

export function createKafkaStreamsFlatMapValuesOperationWithoutKey<Key, Value, NextValue>(
  mapper: KafkaStreamsValueMapper<Value, Iterable<NextValue | null>>,
): KafkaStreamsOperation {
  return createKafkaStreamsFlatMapValuesOperation<Key, Value, NextValue>(
    (_key, value, context) => mapper(value, context),
  );
}

export function createKafkaStreamsMapValuesOperation<Key, Value, NextValue>(
  mapper: KafkaStreamsValueMapperWithKey<Key, Value, NextValue | null>,
): KafkaStreamsOperation {
  return {
    kind: 'map',
    apply: async (record, context) => ({
      key: record.key,
      value: await mapper(record.key as Key | null, record.value as Value | null, context),
    }),
  };
}

export function createKafkaStreamsMapValuesOperationWithoutKey<Key, Value, NextValue>(
  mapper: KafkaStreamsValueMapper<Value, NextValue | null>,
): KafkaStreamsOperation {
  return createKafkaStreamsMapValuesOperation<Key, Value, NextValue>(
    (_key, value, context) => mapper(value, context),
  );
}
