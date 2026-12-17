import { createHash } from 'node:crypto';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaStreamsSerde } from './serde.js';
import type {
  KafkaStreamsProcessorContext,
  KafkaStreamsProcessorStateStore,
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
  KafkaStreamsStateStore,
  KafkaStreamsTableJoinOptions,
} from './streams-builder.js';
import type { KafkaKTable } from './streams-table.js';
import {
  kafkaStreamsForeignKeyJoinIndexSerde,
  kafkaStreamsForeignKeyJoinRowSerde,
  kafkaStreamsForeignKeyJoinValueSerde,
  kafkaStreamsForeignKeyRevisionSerde,
  kafkaStreamsSerializedValuesEqual,
  kafkaStreamsTaggedForeignKey,
  kafkaStreamsTaggedForeignKeySerde,
  type KafkaStreamsForeignKeyJoinIndex,
  type KafkaStreamsForeignKeyJoinValue,
  type KafkaStreamsForeignKeyRevision,
  type KafkaStreamsTaggedForeignKey,
} from './streams-foreign-key-join.js';
import { createOrderedForeignKeyResult, createVersionedForeignKeyTable } from './streams-foreign-key-revision.js';

type MaybePromise<Value> = Value | Promise<Value>;
type JoinType = 'inner' | 'left';

export function createKafkaStreamsForeignKeyTableJoin<
  Key,
  LeftValue,
  ForeignKey,
  RightValue,
  OutputValue,
>(input: {
  readonly leftTable: KafkaKTable<Key, LeftValue>;
  readonly rightTable: KafkaKTable<ForeignKey, RightValue>;
  readonly foreignKeyExtractor: (
    key: Key,
    value: LeftValue,
    context: KafkaStreamsRecordContext | null,
  ) => MaybePromise<ForeignKey | null>;
  readonly joiner: (
    key: Key,
    leftValue: LeftValue,
    rightValue: RightValue | null,
    context: KafkaStreamsRecordContext | null,
  ) => MaybePromise<OutputValue | null>;
  readonly joinType: JoinType;
  readonly options: KafkaStreamsTableJoinOptions<Key, OutputValue>;
}): { readonly stateStore: KafkaStreamsStateStore; readonly stream: import('./streams-builder.js').KafkaKStream<Key, OutputValue> } {
  const { leftTable, rightTable, foreignKeyExtractor, joiner, joinType, options } = input;
  if (!leftTable.belongsToSameBuilder(rightTable)) {
    throw new KafkaProtocolError('Kafka Streams foreign-key table joins require tables from the same builder');
  }

  const leftStateStore = leftTable.stateStoreForJoin();
  const rightStateStore = rightTable.stateStoreForJoin();
  const foreignKeySerde = rightStateStore.keySerde as KafkaStreamsSerde<ForeignKey>;
  const taggedKeySerde = kafkaStreamsTaggedForeignKeySerde(foreignKeySerde);
  const leftKeySerde = leftStateStore.keySerde as KafkaStreamsSerde<Key>;
  const leftValueSerde = leftStateStore.valueSerde as KafkaStreamsSerde<LeftValue>;
  const rightValueSerde = rightStateStore.valueSerde as KafkaStreamsSerde<RightValue>;
  const versionedLeft = createVersionedForeignKeyTable(leftTable, leftStateStore, leftKeySerde, leftValueSerde);
  const leftRevisionSerde = versionedLeft.table.stateStoreForJoin().valueSerde as KafkaStreamsSerde<
    KafkaStreamsForeignKeyRevision<LeftValue>
  >;
  const indexSerde = kafkaStreamsForeignKeyJoinIndexSerde(leftKeySerde, leftRevisionSerde);
  const rowSerde = kafkaStreamsForeignKeyJoinRowSerde(leftKeySerde, leftRevisionSerde);

  const leftIndexTable = versionedLeft.table.groupBy(async (key, value, context) => {
    if (value.value === null) {
      throw new KafkaProtocolError('Kafka Streams foreign-key join left revision has no value');
    }
    const foreignKey = await foreignKeyExtractor(key, value.value, context);
    if (foreignKey === undefined) {
      throw new KafkaProtocolError('Kafka Streams foreign-key extractor must return a key or null');
    }
    return {
      key: kafkaStreamsTaggedForeignKey(foreignKey),
      value: { key, value },
    };
  }, {
    keySerde: taggedKeySerde,
    valueSerde: rowSerde,
    partitionCountSourceTopic: rightStateStore.sourceTopic,
  }).aggregate(
    () => new Map<string, { readonly key: Key; readonly value: KafkaStreamsForeignKeyRevision<LeftValue> }>(),
    (_foreignKey, row, aggregate) => {
      const keyBytes = leftKeySerde.serialize(row.key);
      if (keyBytes === null) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join left key serde serialized a key to null');
      }
      const index = new Map(aggregate ?? []);
      index.set(bytesToHex(keyBytes), row);
      return index;
    },
    (_foreignKey, row, aggregate) => {
      const keyBytes = leftKeySerde.serialize(row.key);
      if (keyBytes === null) {
        throw new KafkaProtocolError('Kafka Streams foreign-key join left key serde serialized a key to null');
      }
      const index = new Map(aggregate);
      index.delete(bytesToHex(keyBytes));
      return index.size === 0 ? null : index;
    },
    { valueSerde: indexSerde },
  );

  const rightIndexedTable = rightTable.toStream((key) => {
    if (key === null) {
      throw new KafkaProtocolError('Kafka Streams foreign-key table keys cannot be null');
    }
    return kafkaStreamsTaggedForeignKey(key);
  }, { keySerde: taggedKeySerde }).toTable({
    keySerde: taggedKeySerde,
    valueSerde: rightValueSerde,
    partitionCountSourceTopic: rightStateStore.sourceTopic,
  });

  const joinValueSerde = kafkaStreamsForeignKeyJoinValueSerde(indexSerde, rightValueSerde);
  const joinerForIndex = (
    _foreignKey: KafkaStreamsTaggedForeignKey<ForeignKey>,
    rows: KafkaStreamsForeignKeyJoinIndex<Key, KafkaStreamsForeignKeyRevision<LeftValue>>,
    rightValue: RightValue | null,
  ): KafkaStreamsForeignKeyJoinValue<Key, KafkaStreamsForeignKeyRevision<LeftValue>, RightValue> | null =>
    rows === null ? null : { rows, rightValue };
  const joinedTable = joinType === 'inner'
    ? leftIndexTable.join(rightIndexedTable, joinerForIndex, {
      keySerde: taggedKeySerde,
      valueSerde: joinValueSerde,
    })
    : leftIndexTable.leftJoin(rightIndexedTable, joinerForIndex, {
      keySerde: taggedKeySerde,
      valueSerde: joinValueSerde,
    });

  const processStoreName = `FKJOIN-${createHash('sha256').update(leftIndexTable.queryableStoreName()).digest('hex').slice(0, 24)}`;
  const outputKeySerde = options.keySerde ?? leftKeySerde;
  const outputValueSerde = options.valueSerde ?? leftValueSerde as unknown as KafkaStreamsSerde<OutputValue>;
  const joinedStream = joinedTable.toStream().process<Key, KafkaStreamsForeignKeyRevision<OutputValue>>(() => {
    let context: KafkaStreamsProcessorContext<Key, KafkaStreamsForeignKeyRevision<OutputValue>> | undefined;
    let state: KafkaStreamsProcessorStateStore<
      KafkaStreamsTaggedForeignKey<ForeignKey>,
      KafkaStreamsForeignKeyJoinValue<Key, KafkaStreamsForeignKeyRevision<LeftValue>, RightValue>
    > | undefined;
    return {
      init(processorContext) {
        context = processorContext;
        state = processorContext.getStateStore(processStoreName);
      },
      async process(record: KafkaStreamsRecord<
        KafkaStreamsTaggedForeignKey<ForeignKey>,
        KafkaStreamsForeignKeyJoinValue<Key, KafkaStreamsForeignKeyRevision<LeftValue>, RightValue>
      >) {
        if (record.key === null) {
          return;
        }
        if (context === undefined || state === undefined) {
          throw new KafkaProtocolError('Kafka Streams foreign-key join processor was not initialized');
        }
        const previous = state.get(record.key);
        if (record.value === null) {
          if (previous !== null) {
            for (const row of previous.rows.values()) {
              context.forward({ ...record, key: row.key, value: { revision: row.value.revision, value: null } });
            }
            state.delete(record.key);
          }
          return;
        }

        const nextRows = record.value.rows;
        const rightChanged = previous === null || !kafkaStreamsSerializedValuesEqual(
          nullableSerializedValue(rightValueSerde, previous.rightValue),
          nullableSerializedValue(rightValueSerde, record.value.rightValue),
        );
        if (previous !== null) {
          for (const [rowId, previousRow] of previous.rows) {
            if (!nextRows.has(rowId)) {
              context.forward({
                ...record,
                key: previousRow.key,
                value: { revision: previousRow.value.revision, value: null },
              });
            }
          }
        }
        for (const [rowId, row] of nextRows) {
          const previousRow = previous?.rows.get(rowId);
          const rowChanged = previousRow === undefined || !kafkaStreamsSerializedValuesEqual(
            serializedValue(leftRevisionSerde, previousRow.value),
            serializedValue(leftRevisionSerde, row.value),
          );
          if (rightChanged || rowChanged) {
            if (row.value.value === null) {
              throw new KafkaProtocolError('Kafka Streams foreign-key join left revision has no value');
            }
            const value = await joiner(row.key, row.value.value, record.value.rightValue, context.recordMetadata());
            context.forward({ ...record, key: row.key, value: { revision: row.value.revision, value } });
          }
        }
        state.put(record.key, record.value);
      },
    };
  }, {
    keySerde: outputKeySerde,
    valueSerde: kafkaStreamsForeignKeyRevisionSerde(outputValueSerde),
    stateStores: [{
      name: processStoreName,
      keySerde: taggedKeySerde,
      valueSerde: joinValueSerde,
    }],
  });

  const resultTable = createOrderedForeignKeyResult({
    stream: joinedStream,
    sequenceStoreName: versionedLeft.sequenceStoreName,
    keySerde: outputKeySerde,
    valueSerde: outputValueSerde,
    partitionCountSourceTopic: leftStateStore.sourceTopic,
    options,
  });
  return { stateStore: resultTable.stateStoreForJoin(), stream: resultTable.toStream() };
}

function bytesToHex(bytes: Uint8Array): string {
  let result = '';
  for (const byte of bytes) {
    result += byte.toString(16).padStart(2, '0');
  }
  return result;
}

function serializedValue<Value>(serde: KafkaStreamsSerde<Value>, value: Value): Uint8Array {
  const bytes = serde.serialize(value);
  if (bytes === null) {
    throw new KafkaProtocolError('Kafka Streams foreign-key join value serde serialized a value to null');
  }
  return bytes;
}

function nullableSerializedValue<Value>(
  serde: KafkaStreamsSerde<Value>,
  value: Value | null,
): Uint8Array | null {
  return value === null ? null : serializedValue(serde, value);
}
