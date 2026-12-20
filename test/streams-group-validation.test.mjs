import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import {
  KafkaKGroupedTable, KafkaKStream, KafkaStreamsBuilder, KafkaStreamsJoinWindows, KafkaStreamsSessionWindows,
  KafkaStreamsSlidingWindows, KafkaStreamsTimeWindows,
  kafkaStreamsLongSerde, kafkaStreamsStringSerde,
} from '../dist/streams/index.js';

const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
const initialize = () => 0n;
const aggregate = (_key, _value, current) => (current ?? 0n) + 1n;
const options = { valueSerde: kafkaStreamsLongSerde };

test('grouped streams validate aggregation and co-group inputs', () => {
  const builder = new KafkaStreamsBuilder();
  const left = builder.stream('left', serdes).groupByKey();
  const right = builder.stream('right', serdes).groupByKey();
  const foreign = new KafkaStreamsBuilder().stream('foreign', serdes).groupByKey();
  assert.throws(() => left.aggregate(null, aggregate, options), KafkaProtocolError);
  assert.throws(() => left.aggregate(initialize, aggregate, {}), /value serde/u);
  assert.throws(() => left.cogroup(null), /aggregator/u);
  assert.throws(() => left.windowedBy({}), /window definition/u);
  const grouped = left.cogroup(aggregate);
  assert.throws(() => grouped.cogroup(foreign, aggregate), /same builder/u);
  assert.throws(() => grouped.cogroup(right, null), /aggregator/u);
  assert.throws(() => grouped.windowedBy({}), /window definition/u);
  assert.throws(() => grouped.aggregate(null, options), /initializer/u);
  assert.throws(() => grouped.aggregate(initialize, {}), /value serde/u);
  assert.throws(() => grouped.aggregate(initialize, options), /at least two/u);
});

test('windowed groups validate functions and serdes for every window type', () => {
  const builder = new KafkaStreamsBuilder();
  const left = builder.stream('left', serdes).groupByKey();
  const right = builder.stream('right', serdes).groupByKey();
  const grouped = left.cogroup(aggregate).cogroup(right, aggregate);
  const windows = [
    KafkaStreamsTimeWindows.ofSizeWithNoGrace(10),
    KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 0),
    KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 0),
  ];
  for (const window of windows) {
    const stream = left.windowedBy(window);
    const cogroup = grouped.windowedBy(window);
    if (window instanceof KafkaStreamsSessionWindows) {
      assert.throws(() => stream.aggregate(initialize, aggregate, null, options), /merger/u);
      assert.throws(() => stream.aggregate(initialize, aggregate, aggregate, {}), /value serde/u);
      assert.throws(() => cogroup.aggregate(initialize, null, options), /session merger/u);
    } else {
      assert.throws(() => stream.aggregate(null, aggregate, options), /initializer/u);
      assert.throws(() => stream.aggregate(initialize, aggregate, {}), /value serde/u);
      assert.throws(() => cogroup.aggregate(null, options), /initializer/u);
    }
    assert.throws(() => stream.reduce(null), /reducer/u);
  }
});

test('streams without sources cannot be materialized, grouped, or joined', () => {
  const builder = new KafkaStreamsBuilder();
  const empty = new KafkaKStream(builder, [], serdes.keySerde, serdes.valueSerde,
    serdes.keySerde, serdes.valueSerde, [], true);
  const source = builder.stream('orders', serdes);
  const grouped = empty.groupByKey();
  const cogrouped = grouped.cogroup(aggregate).cogroup(source.groupByKey(), aggregate);
  const windows = KafkaStreamsJoinWindows.ofTimeDifferenceWithNoGrace(10);
  const joiner = () => '';
  for (const [action, message] of [
    [() => empty.toTable(), /toTable requires one or more source topics/u],
    [() => empty.toTableWithTransform(null), /table transform requires a function/u],
    [() => empty.groupTableBy((key, value) => ({ key, value }), serdes), /groupBy requires one or more source topics/u],
    [() => empty.repartition({ name: 'empty' }), /repartition requires one or more source topics/u],
    [() => empty.join(source, joiner, windows), /window joins require source topics/u],
    [() => source.join(empty, joiner, windows), /window joins require source topics/u],
    [() => grouped.aggregate(initialize, aggregate, options), /aggregation requires one or more source topics/u],
    [() => cogrouped.aggregate(initialize, options), /cogroup inputs require source topics/u],
    [() => cogrouped.windowedBy(KafkaStreamsTimeWindows.ofSizeWithNoGrace(10))
      .aggregate(initialize, options), /windowed cogroup inputs require source topics/u],
    [() => new KafkaKGroupedTable(builder, [], serdes.keySerde, serdes.valueSerde)
      .aggregate(initialize, aggregate, aggregate, options), /grouped table aggregation requires one or more source topics/u],
  ]) {
    assert.throws(action, (error) => error instanceof KafkaProtocolError && message.test(error.message));
  }
});
