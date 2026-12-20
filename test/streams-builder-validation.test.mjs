import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { KafkaStreamsBuilder, KafkaStreamsJoinWindows, kafkaStreamsStringSerde as serde } from '../dist/streams/index.js';

const serdes = { keySerde: serde, valueSerde: serde };
const joiner = (key, left, right) => `${key}:${left}:${right}`;
const windows = KafkaStreamsJoinWindows.ofTimeDifferenceWithNoGrace(10);

test('Streams builders reject invalid source selectors and conflicting internal topics', () => {
  const builder = new KafkaStreamsBuilder();
  for (const selectors of [[], '', '  ', ['orders', 'orders'], [/orders/, /orders/], 42, ['orders', null]]) {
    assert.throws(() => builder.stream(selectors, serdes), KafkaProtocolError);
  }
  for (const topic of ['', ' ', '.', '..', 'bad topic', 'a'.repeat(250)]) {
    assert.throws(() => builder.globalTable(topic, serdes), KafkaProtocolError);
  }
  assert.throws(() => builder.globalTable('customers', null), /options/u);
  assert.throws(() => builder.build(), /sink or state store/u);

  const source = builder.stream('orders', serdes);
  source.repartition({ name: 'derived' }).to('out');
  assert.throws(() => builder.stream('derived-repartition', serdes), /internal repartition/u);
  assert.throws(() => builder.globalTable('derived-repartition', serdes), /internal repartition/u);
  assert.throws(() => source.repartition({ name: 'derived' }), /more than once/u);
  assert.throws(() => source.repartition({ name: '' }), /non-empty/u);
  assert.throws(() => source.repartition({ name: 'bad name' }), /valid Kafka topic/u);
  builder.stream('conflict-repartition', serdes);
  assert.throws(() => source.repartition({ name: 'conflict' }), /conflicts with a source/u);
  builder.build();
  assert.throws(() => builder.stream('another', serdes), /already built/u);
  assert.throws(() => builder.globalTable('another', serdes), /already built/u);
});

test('Streams builders validate grouping, splitting, and materialization options', () => {
  const builder = new KafkaStreamsBuilder();
  const stream = builder.stream('orders', serdes);
  const other = new KafkaStreamsBuilder().stream('other', serdes);
  for (const action of [
    () => stream.groupByKey(null), () => stream.groupByKey({ name: '' }),
    () => stream.groupBy(null), () => stream.groupBy(() => '', null), () => stream.groupBy(() => '', { name: 1 }),
    () => stream.split(null), () => stream.split({ prefix: ' ' }), () => stream.merge(other),
    () => stream.toTable(null), () => stream.toTable({ name: '' }), () => stream.toTable({ storeName: 'bad name' }),
  ]) {
    assert.throws(action, KafkaProtocolError);
  }
  stream.toTable({ storeName: 'shared' }).toStream().to('out');
  builder.stream('payments', serdes).toTable({ storeName: 'shared' }).toStream().to('payments-out');
  assert.throws(() => builder.build(), /state store name shared is used more than once/u);
});

test('Streams joins validate the join shape and builder ownership', () => {
  const builder = new KafkaStreamsBuilder();
  const stream = builder.stream('orders', serdes);
  const other = new KafkaStreamsBuilder().stream('other', serdes);
  const table = builder.table('customers', { ...serdes, storeName: 'customers-store' });
  const global = builder.globalTable('regions', { ...serdes, storeName: 'regions-store' });
  const otherTable = new KafkaStreamsBuilder().table('other-table', serdes);
  const otherGlobal = new KafkaStreamsBuilder().globalTable('other-global', serdes);
  for (const action of [
    () => stream.join(table, null), () => stream.leftJoin(table, null),
    () => stream.join(global, joiner), () => stream.leftJoin(global, joiner),
    () => stream.join(global, () => 'key', joiner, windows),
    () => stream.leftJoin(global, () => 'key', joiner, windows),
    () => stream.join(table, joiner, windows), () => stream.leftJoin(table, joiner, windows),
    () => stream.join(other, joiner, windows), () => stream.leftJoin(other, joiner, windows),
    () => stream.outerJoin(other, joiner, windows), () => stream.outerJoin(stream, joiner, null),
    () => stream.join(otherTable, joiner), () => stream.leftJoin(otherTable, joiner),
    () => stream.join(otherGlobal, () => 'key', joiner), () => stream.leftJoin(otherGlobal, () => 'key', joiner),
    () => stream.join({}, joiner), () => stream.leftJoin({}, joiner),
    () => stream.join(table, joiner, null), () => stream.outerJoin(stream, joiner, windows, { numberOfPartitions: 0 }),
  ]) {
    assert.throws(action, KafkaProtocolError);
  }
});
