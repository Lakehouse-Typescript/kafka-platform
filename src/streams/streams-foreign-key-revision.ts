import { KafkaProtocolError } from '../errors.js';
import { kafkaStreamsLongSerde, kafkaStreamsStringSerde, type KafkaStreamsSerde } from './serde.js';
import {
  kafkaStreamsForeignKeyRevisionSerde,
  type KafkaStreamsForeignKeyRevision,
} from './streams-foreign-key-join.js';
import type {
  KafkaKStream,
  KafkaStreamsProcessorContext,
  KafkaStreamsProcessorStateStore,
  KafkaStreamsStateStore,
  KafkaStreamsTableJoinOptions,
} from './streams-builder.js';
import type { KafkaKTable } from './streams-table.js';

export function createVersionedForeignKeyTable<Key, Value>(
  table: KafkaKTable<Key, Value>,
  store: KafkaStreamsStateStore,
  keySerde: KafkaStreamsSerde<Key>,
  valueSerde: KafkaStreamsSerde<Value>,
): { readonly table: KafkaKTable<Key, KafkaStreamsForeignKeyRevision<Value>>; readonly sequenceStoreName: string } {
  const stream = table.toStream();
  const sequenceStoreName = stream.createTableJoinStateStore(
    store.sourceTopic,
    kafkaStreamsStringSerde as KafkaStreamsSerde<unknown>,
    kafkaStreamsLongSerde,
    undefined,
    'KTABLE-FK-JOIN-SEQUENCE',
  ).name;
  const revisionSerde = kafkaStreamsForeignKeyRevisionSerde(valueSerde);
  const versioned = stream.processValues<KafkaStreamsForeignKeyRevision<Value>>(() => {
    let context: KafkaStreamsProcessorContext<Key, KafkaStreamsForeignKeyRevision<Value>> | undefined;
    let sequence: KafkaStreamsProcessorStateStore<string, bigint> | undefined;
    return {
      init(processorContext) {
        context = processorContext;
        sequence = processorContext.getStateStore(sequenceStoreName);
      },
      process(record) {
        if (record.key === null) {
          return;
        }
        if (context === undefined || sequence === undefined) {
          throw new KafkaProtocolError('Kafka Streams foreign-key sequence processor was not initialized');
        }
        const revision = (sequence.get('sequence') ?? 0n) + 1n;
        sequence.put('sequence', revision);
        context.forward({ ...record, value: record.value === null ? null : { revision, value: record.value } });
      },
    };
  }, {
    valueSerde: revisionSerde,
    stateStores: [{ name: sequenceStoreName, keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsLongSerde }],
  });
  return {
    table: versioned.toTable({ keySerde, valueSerde: revisionSerde, partitionCountSourceTopic: store.sourceTopic }),
    sequenceStoreName,
  };
}

export function createOrderedForeignKeyResult<Key, Value>(input: {
  readonly stream: KafkaKStream<Key, KafkaStreamsForeignKeyRevision<Value>>;
  readonly sequenceStoreName: string;
  readonly keySerde: KafkaStreamsSerde<Key>;
  readonly valueSerde: KafkaStreamsSerde<Value>;
  readonly partitionCountSourceTopic: string;
  readonly options: KafkaStreamsTableJoinOptions<Key, Value>;
}): KafkaKTable<Key, Value> {
  const { stream, sequenceStoreName, keySerde, valueSerde, partitionCountSourceTopic, options } = input;
  const acceptedStoreName = `${sequenceStoreName}-accepted`;
  const aligned = stream.repartition({
    ...(options.storeName === undefined ? {} : { name: options.storeName }),
    keySerde,
    valueSerde: kafkaStreamsForeignKeyRevisionSerde(valueSerde),
    partitionCountSourceTopic,
  });
  const ordered = aligned.processValues<Value>(() => {
    let context: KafkaStreamsProcessorContext<Key, Value> | undefined;
    let accepted: KafkaStreamsProcessorStateStore<Key, bigint> | undefined;
    return {
      init(processorContext) {
        context = processorContext;
        accepted = processorContext.getStateStore(acceptedStoreName);
      },
      process(record) {
        if (record.key === null || record.value === null) {
          return;
        }
        if (context === undefined || accepted === undefined) {
          throw new KafkaProtocolError('Kafka Streams foreign-key ordering processor was not initialized');
        }
        const { revision, value } = record.value;
        const previous = accepted.get(record.key);
        if (previous !== null && revision < previous) {
          return;
        }
        if (previous === null || revision > previous) {
          accepted.put(record.key, revision);
        }
        context.forward({ ...record, value });
      },
    };
  }, {
    valueSerde,
    stateStores: [{ name: acceptedStoreName, keySerde, valueSerde: kafkaStreamsLongSerde }],
  });
  return ordered.toTable({
    ...(options.storeName === undefined ? {} : { storeName: options.storeName }),
    keySerde,
    valueSerde,
  });
}
