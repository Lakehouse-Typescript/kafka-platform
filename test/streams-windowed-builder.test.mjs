import assert from 'node:assert/strict';
import test from 'node:test';
import {
  KafkaStreamsBuilder, KafkaStreamsSessionWindows, KafkaStreamsSlidingWindows, KafkaStreamsTimeWindows,
  kafkaStreamsStringSerde as serde,
} from '../dist/streams/index.js';
import { KafkaKTimeWindowedStream } from '../dist/streams/streams-windowed-builder.js';
import { KafkaKSessionWindowedStream } from '../dist/streams/streams-session-windowed-builder.js';
import { KafkaKSlidingWindowedStream } from '../dist/streams/streams-sliding-windowed-builder.js';

const serdes = { keySerde: serde, valueSerde: serde };
const windows = [KafkaStreamsTimeWindows.ofSizeAndGrace(10, 5),
  KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10), KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10)];
const builders = [KafkaKTimeWindowedStream, KafkaKSessionWindowedStream, KafkaKSlidingWindowedStream];

test('windowed builders validate aggregation and source requirements', () => {
  const builder = new KafkaStreamsBuilder();
  for (const [index, window] of windows.entries()) {
    const grouped = builder.stream('events', serdes).groupByKey().windowedBy(window);
    const args = index === 1 ? [() => '', () => '', () => ''] : [() => '', () => ''];
    assert.throws(() => grouped.reduce(null), /reducer/u);
    assert.throws(() => grouped.aggregate(null, ...args.slice(1), { valueSerde: serde }), /requires/u);
    assert.throws(() => grouped.aggregate(...args, null), /value serde/u);
    const empty = new builders[index](builder, [], serde, serde, false, undefined, window);
    assert.throws(() => empty.aggregate(...args, { valueSerde: serde }), /source topics/u);
  }
});

test('windowed reductions repartition changed keys and preserve session merge semantics', async () => {
  for (const [index, window] of windows.entries()) {
    const builder = new KafkaStreamsBuilder();
    const grouped = builder.stream(/^events-/, serdes).selectKey((_key, value) => value, { keySerde: serde })
      .groupByKey({ name: 'group' }).windowedBy(window);
    grouped.reduce((a, b) => a + b, { storeName: 'reduced' }).toStream().to('out');
    const topology = builder.build();
    assert.equal(topology.repartitionTopics[0].name, 'group-repartition');
    const operation = topology.branches.find(({ sinkTopic }) => sinkTopic === 'out').operations.at(-1);
    assert.equal(operation.windowType, ['time', 'session', 'sliding'][index]);
    assert.equal(operation.stateStore.sourceTopic, 'group-repartition');
    assert.equal(operation.streamTimeStore.sourceTopic, 'group-repartition');
    assert.equal(await operation.aggregate('key', 'a', null, null), 'a');
    assert.equal(await operation.aggregate('key', 'b', 'a', null), 'ab');
    if (index === 1) {
      assert.equal(await operation.merge('key', null, 'b', null), 'b');
      assert.equal(await operation.merge('key', 'a', null, null), 'a');
      assert.equal(await operation.merge('key', 'a', 'b', null), 'ab');
    }
  }
});
