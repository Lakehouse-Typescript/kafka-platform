import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import {
  KafkaKTable, KafkaStreamsBuilder, KafkaStreamsJoinWindows, KafkaStreamsMetricName, KafkaStreamsMetricsRegistry,
  KafkaStreamsSessionWindows, KafkaStreamsSlidingWindows, KafkaStreamsTimeWindows,
  kafkaStreamsStringSerde as serde,
} from '../dist/streams/index.js';

const serdes = { keySerde: serde, valueSerde: serde };

test('table sources and joins validate their public arguments', () => {
  const builder = new KafkaStreamsBuilder();
  for (const options of [null, false, 'invalid']) {
    assert.throws(() => builder.table('orders', options), /table source options/u);
  }
  const orders = builder.table('orders', serdes);
  const customers = builder.table('customers', serdes);
  const joiner = (_key, left, right) => `${left}:${right ?? ''}`;
  for (const [action, message] of [
    [() => orders.leftJoin({}, joiner), /leftJoin requires another table/u],
    [() => orders.outerJoin(customers, null), /outerJoin requires another table/u],
    [() => orders.filter(null), /filter requires a predicate/u],
    [() => orders.filterNot(null), /filter requires a predicate/u],
    [() => new KafkaKTable(builder.stream('unmaterialized', serdes)).join(orders, joiner), /state-backed table/u],
  ]) {
    assert.throws(action, (error) => error instanceof KafkaProtocolError && message.test(error.message));
  }
  orders.leftJoin(customers, joiner).toStream().to('joined');
  assert.ok(builder.build().branches.some(({ sinkTopic }) => sinkTopic === 'joined'));
});

test('stream joins require sources from the same builder and matching windows', () => {
  const builder = new KafkaStreamsBuilder();
  const other = new KafkaStreamsBuilder();
  const stream = builder.stream('orders', serdes);
  const foreignStream = other.stream('items', serdes);
  const foreignTable = other.table('customers', serdes);
  const foreignGlobal = other.globalTable('countries', serdes);
  const windows = KafkaStreamsJoinWindows.ofTimeDifferenceWithNoGrace(10);
  const join = () => '';
  const key = () => 'key';
  for (const action of [
    () => stream.join(foreignStream, join, windows),
    () => stream.leftJoin(foreignStream, join, windows),
    () => stream.outerJoin(foreignStream, join, windows),
    () => stream.join(foreignTable, join),
    () => stream.leftJoin(foreignTable, join),
    () => stream.join(foreignGlobal, key, join),
    () => stream.leftJoin(foreignGlobal, key, join),
  ]) {assert.throws(action, /same builder/u);}
  for (const action of [
    () => stream.join(foreignTable, join, windows),
    () => stream.leftJoin(foreignTable, join, windows),
    () => stream.join(foreignGlobal, key, join, windows),
    () => stream.leftJoin(foreignGlobal, key, join, windows),
  ]) {assert.throws(action, /do not accept join windows/u);}
  stream.to('out');
  const topology = builder.build();
  assert.equal(topology.globalStores.length, 0);
  assert.equal(topology.branches.length, 1);
});

test('windowed cogroups validate the number of inputs and session merger', () => {
  const builder = new KafkaStreamsBuilder();
  const grouped = builder.stream('orders', serdes).groupByKey();
  const cogroup = grouped.cogroup((_key, _value, current) => current ?? '');
  const initialize = () => '';
  const options = { valueSerde: serde };
  assert.throws(() => cogroup.aggregate(initialize, options), /at least two grouped streams/u);
  for (const windows of [KafkaStreamsTimeWindows.ofSizeAndGrace(10, 0),
    KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(10, 0)]) {
    assert.throws(() => cogroup.windowedBy(windows).aggregate(initialize, options), /at least two grouped streams/u);
  }
  const sessions = cogroup.windowedBy(KafkaStreamsSessionWindows.ofInactivityGapAndGrace(10, 0));
  assert.throws(() => sessions.aggregate(initialize, null, options), /session merger/u);
  assert.throws(() => sessions.aggregate(initialize, () => '', options), /at least two grouped streams/u);
});

test('metrics reject invalid gauge timestamps and changes to removed sensors', () => {
  const registry = new KafkaStreamsMetricsRegistry();
  const name = new KafkaStreamsMetricName('ready', 'group');
  registry.addGaugeMetric(name, () => 1);
  assert.throws(() => registry.recordGaugeMetric(name, 1.5), /timestamps must be safe/u);
  const sensor = registry.addSensor('temporary', 'INFO');
  registry.removeSensor(sensor);
  assert.throws(() => sensor.add(new KafkaStreamsMetricName('count', 'group'), {
    record() {}, measure: () => 0,
  }), /sensor has been removed/u);
});
