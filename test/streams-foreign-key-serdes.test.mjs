import assert from 'node:assert/strict';
import test from 'node:test';
import { kafkaStreamsStringSerde as text } from '../dist/streams/index.js';
import {
  kafkaStreamsForeignKeyJoinIndexSerde, kafkaStreamsForeignKeyJoinRowSerde, kafkaStreamsForeignKeyJoinValueSerde,
  kafkaStreamsSerializedValuesEqual, kafkaStreamsTaggedForeignKey, kafkaStreamsTaggedForeignKeySerde,
} from '../dist/streams/streams-foreign-key-join.js';

test('Foreign-key join rows and tagged keys preserve nulls and values', () => {
  const row = kafkaStreamsForeignKeyJoinRowSerde(text, text);
  assert.equal(row.serialize(null), null);
  assert.equal(row.deserialize(null), null);
  assert.deepEqual(row.deserialize(row.serialize({ key: 'a', value: 'one' })), { key: 'a', value: 'one' });
  assert.throws(() => row.serialize({ key: null, value: 'one' }), /key and value/u);
  assert.throws(() => row.deserialize(Buffer.from([255, 255, 255, 255, 0, 0, 0, 0])), /invalid lengths/u);
  const nullValue = Buffer.alloc(8);
  nullValue.writeInt32BE(-1, 4);
  assert.throws(() => row.deserialize(nullValue), /no value bytes/u);
  const tagged = kafkaStreamsTaggedForeignKeySerde(text);
  for (const value of [null, 'customer']) {
    const key = kafkaStreamsTaggedForeignKey(value);
    assert.deepEqual(tagged.deserialize(tagged.serialize(key)), key);
  }
  assert.equal(tagged.serialize(null), null);
  assert.equal(tagged.deserialize(null), null);
  assert.throws(() => tagged.serialize({ kind: 'value', value: null }), /invalid tagged key/u);
  assert.throws(() => tagged.deserialize(Buffer.alloc(0)), /empty/u);
  assert.throws(() => tagged.deserialize(Uint8Array.of(2)), /invalid marker/u);
  assert.throws(() => kafkaStreamsTaggedForeignKeySerde({ deserialize: () => null }).deserialize(Uint8Array.of(1)), /null key/u);
});

test('Foreign-key join indexes serialize deterministically and reject corrupt state', () => {
  const index = kafkaStreamsForeignKeyJoinIndexSerde(text, text);
  const rows = new Map([['62', { key: 'b', value: 'two' }], ['61', { key: 'a', value: 'one' }]]);
  const bytes = Buffer.from(index.serialize(rows));
  assert.deepEqual([...index.deserialize(bytes).keys()], ['61', '62']);
  assert.deepEqual([...index.deserialize(bytes).values()], [rows.get('61'), rows.get('62')]);
  assert.equal(index.serialize(null), null);
  assert.equal(index.deserialize(null), null);
  assert.throws(() => index.serialize({}), /bounded Map/u);
  assert.throws(() => index.serialize(new Map([['61', null]])), /invalid row/u);
  assert.throws(() => index.serialize(new Map([['wrong', { key: 'a', value: 'one' }]])), /key changed/u);
  assert.throws(() => index.deserialize(Buffer.alloc(3)), /entry count/u);
  assert.throws(() => index.deserialize(Buffer.from([0, 0, 0, 2])), /invalid entry count/u);
  const invalidLength = Buffer.alloc(12);
  invalidLength.writeUInt32BE(1, 0);
  invalidLength.writeInt32BE(-1, 4);
  assert.throws(() => index.deserialize(invalidLength), /invalid entry lengths/u);
  const single = Buffer.from(index.serialize(new Map([['61', rows.get('61')]])));
  const duplicate = Buffer.concat([Buffer.from([0, 0, 0, 2]), single.subarray(4), single.subarray(4)]);
  assert.throws(() => index.deserialize(duplicate), /duplicate row key/u);
  const truncated = Buffer.from(index.serialize(new Map([['6162636465666768696a', { key: 'abcdefghij', value: '' }]])));
  truncated.writeUInt32BE(2, 0);
  assert.throws(() => index.deserialize(truncated), /truncated entry header/u);
  assert.throws(() => index.deserialize(Buffer.concat([bytes, Buffer.of(0)])), /trailing bytes/u);
  assert.throws(() => kafkaStreamsForeignKeyJoinIndexSerde({ deserialize: () => null }, text).deserialize(single), /null row/u);
  const value = kafkaStreamsForeignKeyJoinValueSerde(index, text);
  for (const rightValue of [null, 'right']) {
    const decoded = value.deserialize(value.serialize({ rows, rightValue }));
    assert.deepEqual(decoded.rows, rows);
    assert.equal(decoded.rightValue, rightValue);
  }
  assert.equal(value.deserialize(null), null);
  assert.equal(kafkaStreamsSerializedValuesEqual(null, null), true);
  assert.equal(kafkaStreamsSerializedValuesEqual(null, bytes), false);
  assert.equal(kafkaStreamsSerializedValuesEqual(Uint8Array.of(1), Uint8Array.of(2)), false);
  assert.equal(kafkaStreamsSerializedValuesEqual(bytes, bytes.slice()), true);
});

test('Foreign-key join serdes enforce custom serializer contracts', () => {
  const missing = { serialize: () => null, deserialize: () => null };
  const row = { key: 'a', value: 'one' };
  const rows = new Map([['61', row]]);
  const validRow = kafkaStreamsForeignKeyJoinRowSerde(text, text);
  const rowBytes = validRow.serialize(row);
  assert.throws(() => kafkaStreamsForeignKeyJoinRowSerde(missing, text).serialize(row), /row key serde/u);
  assert.throws(() => kafkaStreamsForeignKeyJoinRowSerde(text, missing).serialize(row), /row value serde/u);
  assert.throws(() => kafkaStreamsForeignKeyJoinRowSerde(missing, text).deserialize(rowBytes), /decoded a null/u);
  assert.throws(() => kafkaStreamsForeignKeyJoinRowSerde(text, missing).deserialize(rowBytes), /decoded a null/u);

  const validIndex = kafkaStreamsForeignKeyJoinIndexSerde(text, text);
  const indexBytes = validIndex.serialize(rows);
  assert.throws(() => kafkaStreamsForeignKeyJoinIndexSerde(missing, text).serialize(rows), /row key serde/u);
  assert.throws(() => kafkaStreamsForeignKeyJoinIndexSerde(text, missing).serialize(rows), /row value serde/u);
  assert.throws(() => kafkaStreamsForeignKeyJoinIndexSerde(text, missing).deserialize(indexBytes), /null row/u);

  const value = { rows, rightValue: 'right' };
  const validValue = kafkaStreamsForeignKeyJoinValueSerde(validIndex, text);
  const valueBytes = validValue.serialize(value);
  assert.equal(validValue.serialize(null), null);
  assert.throws(() => kafkaStreamsForeignKeyJoinValueSerde(missing, text).serialize(value), /index serde/u);
  assert.throws(() => kafkaStreamsForeignKeyJoinValueSerde(validIndex, missing).serialize(value), /right value serde/u);
  assert.throws(() => kafkaStreamsForeignKeyJoinValueSerde(missing, text).deserialize(valueBytes), /invalid row set/u);
  assert.throws(() => kafkaStreamsForeignKeyJoinValueSerde(validIndex, missing).deserialize(valueBytes), /invalid row set/u);

  const tagged = kafkaStreamsTaggedForeignKeySerde(missing);
  assert.throws(() => tagged.serialize({ kind: 'value', value: 'a' }), /key serde/u);
});
