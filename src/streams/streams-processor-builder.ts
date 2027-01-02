import type { KafkaStreamsPath } from './stream-path.js';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaStreamsSerde } from './serde.js';
import { kafkaStreamsLongSerde, kafkaStreamsStringSerde } from './serde.js';
import { validateStreamsTopicName } from './streams-options-validation.js';
import type { KafkaStreamsBuilder } from './streams-builder.js';
import type { KafkaStreamsOperation, KafkaStreamsProcessOptions } from './streams-types.js';
import { sourceTopicPatternsForPaths, sourceTopicsForPaths } from './streams-topology-utils.js';

export function createKafkaStreamsProcessorInputPaths(
  builder: KafkaStreamsBuilder,
  paths: readonly KafkaStreamsPath[],
  keySerde: KafkaStreamsSerde<unknown>,
  valueSerde: KafkaStreamsSerde<unknown>,
): readonly KafkaStreamsPath[] {
  if (sourceTopicPatternsForPaths(paths).length === 0) {
    return paths;
  }
  const topic = builder.createRepartitionTopic(paths, keySerde, valueSerde);
  return [{
    sourceTopics: [topic],
    sourceKeySerde: keySerde,
    sourceValueSerde: valueSerde,
    operations: [],
    keyPartitioned: true,
  }];
}

export function createKafkaStreamsProcessorOperation(
  builder: KafkaStreamsBuilder,
  paths: readonly KafkaStreamsPath[],
  supplier: () => unknown,
  fixedKey: boolean,
  options: KafkaStreamsProcessOptions<unknown, unknown>,
  defaultKeySerde: KafkaStreamsSerde<unknown>,
  defaultValueSerde: KafkaStreamsSerde<unknown>,
): Extract<KafkaStreamsOperation, { readonly kind: 'processor' }> {
  if (typeof supplier !== 'function') {
    throw new KafkaProtocolError('Kafka Streams process requires a processor supplier');
  }
  if (options === null || typeof options !== 'object') {
    throw new KafkaProtocolError('Kafka Streams process options must be an object');
  }
  const keySerde = options.keySerde ?? defaultKeySerde;
  const valueSerde = options.valueSerde ?? defaultValueSerde;
  const sourceTopics = sourceTopicsForPaths(paths);
  const sourceTopicPatterns = sourceTopicPatternsForPaths(paths);
  if (sourceTopics.length === 0 && sourceTopicPatterns.length === 0) {
    throw new KafkaProtocolError('Kafka Streams process requires one or more source topics');
  }
  const requestedStores = options.stateStores ?? [];
  if (!Array.isArray(requestedStores)) {
    throw new KafkaProtocolError('Kafka Streams process stateStores must be an array');
  }
  const storeNames = new Set<string>();
  const stateStores = requestedStores.map((requestedStore) => {
    if (requestedStore === null || typeof requestedStore !== 'object' ||
      typeof requestedStore.name !== 'string') {
      throw new KafkaProtocolError('Kafka Streams processor state stores require a name and serdes');
    }
    validateStreamsTopicName(requestedStore.name, 'processor state store');
    if (storeNames.has(requestedStore.name)) {
      throw new KafkaProtocolError(`Kafka Streams processor state store ${requestedStore.name} is repeated`);
    }
    storeNames.add(requestedStore.name);
    for (const [serdeName, serde] of [
      ['key', requestedStore.keySerde],
      ['value', requestedStore.valueSerde],
    ] as const) {
      if (serde === null || typeof serde !== 'object' ||
        typeof serde.serialize !== 'function' || typeof serde.deserialize !== 'function') {
        throw new KafkaProtocolError(
          `Kafka Streams processor state store ${serdeName} serde must implement serialize and deserialize`,
        );
      }
    }
    if (requestedStore.loggingEnabled !== undefined && typeof requestedStore.loggingEnabled !== 'boolean') {
      throw new KafkaProtocolError('Kafka Streams processor state store loggingEnabled must be a boolean');
    }
    if (requestedStore.storeFormat !== undefined && requestedStore.storeFormat !== 'TIMESTAMPED' &&
      requestedStore.storeFormat !== 'HEADERS') {
      throw new KafkaProtocolError('Kafka Streams processor state store storeFormat must be TIMESTAMPED or HEADERS');
    }
    if (requestedStore.logConfig !== undefined) {
      if (requestedStore.loggingEnabled === false || requestedStore.logConfig === null ||
        typeof requestedStore.logConfig !== 'object' || Array.isArray(requestedStore.logConfig) ||
        Object.entries(requestedStore.logConfig).some(([name, value]) =>
          name.length === 0 || typeof value !== 'string')) {
        throw new KafkaProtocolError(
          'Kafka Streams processor state store logConfig requires enabled logging and string config values',
        );
      }
    }
    return builder.createStateStore(
      sourceTopics[0] ?? sourceTopicPatterns[0]!,
      requestedStore.keySerde as unknown as KafkaStreamsSerde<unknown>,
      requestedStore.valueSerde as unknown as KafkaStreamsSerde<unknown>,
      requestedStore.name,
      'KSTREAM-PROCESSOR-STATE-STORE',
      {
        storeFormat: requestedStore.storeFormat ?? 'TIMESTAMPED',
        ...(requestedStore.loggingEnabled === undefined
          ? {}
          : { loggingEnabled: requestedStore.loggingEnabled }),
        ...(requestedStore.logConfig === undefined ? {} : { logConfig: requestedStore.logConfig }),
      },
    );
  });
  const streamTimeStores = sourceTopics.map((sourceTopic) => builder.createStateStore(
    sourceTopic,
    kafkaStreamsStringSerde as KafkaStreamsSerde<unknown>,
    kafkaStreamsLongSerde as KafkaStreamsSerde<unknown>,
    undefined,
    'KSTREAM-PROCESSOR-STREAM-TIME-STORE',
  ));
  if (stateStores.length > 0 && sourceTopics.length > 1) {
    builder.registerCoPartitionGroup(sourceTopics);
  }
  return {
    kind: 'processor',
    fixedKey,
    create: supplier,
    keySerde,
    valueSerde,
    stateStores,
    streamTimeStores,
  };
}
