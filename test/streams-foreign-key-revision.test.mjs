import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import { kafkaStreamsForeignKeyRevisionSerde } from '../dist/streams/streams-foreign-key-join.js';

test('foreign-key revisions preserve values and tombstones across serialization', () => {
  const serde = kafkaStreamsForeignKeyRevisionSerde(kafkaStreamsStringSerde);
  assert.equal(serde.serialize(null), null);
  assert.equal(serde.deserialize(null), null);
  for (const revision of [{ revision: 1n, value: 'value' }, { revision: 2n, value: null }]) {
    assert.deepEqual(serde.deserialize(serde.serialize(revision)), revision);
  }
  assert.throws(() => serde.serialize({ revision: 0n, value: 'value' }), /positive/u);
  assert.throws(() => serde.serialize({ revision: 1n << 63n, value: 'value' }), /64-bit/u);
  assert.throws(() => serde.deserialize(Buffer.alloc(7)), /header/u);
  const invalid = Buffer.from(serde.serialize({ revision: 1n, value: null }));
  invalid.fill(0, 8, 16);
  assert.throws(() => serde.deserialize(invalid), /revision is invalid/u);
});

test('repartition can follow a source partition count', () => {
  const builder = new KafkaStreamsBuilder();
  const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
  const source = builder.stream('input', serdes);
  assert.throws(() => source.repartition({ partitionCountSourceTopic: '' }), /partition-count source/u);
  source.repartition({ name: 'aligned', partitionCountSourceTopic: 'input' }).to('output');
  assert.equal(builder.build().repartitionTopics[0].partitionCountSourceTopic, 'input');
});
