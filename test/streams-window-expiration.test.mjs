import assert from 'node:assert/strict';
import test from 'node:test';
import {
  KafkaStreamsBuilder, KafkaStreamsSessionWindows, KafkaStreamsSlidingWindows, KafkaStreamsTimeWindows,
  kafkaStreamsStringSerde,
} from '../dist/streams/index.js';
import { KafkaStreamsWindowedAggregateProcessor } from '../dist/streams/streams-windowed-aggregate-runtime.js';

function fixture(windows) {
  const builder = new KafkaStreamsBuilder();
  builder.stream('input', { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde })
    .groupByKey().windowedBy(windows).count({ storeName: 'counts' }).toStream().to('output');
  const operation = builder.build().branches[0].operations.find(({ kind }) => kind === 'windowed-aggregate');
  const processor = new KafkaStreamsWindowedAggregateProcessor();
  const state = new Map();
  const batches = new Map();
  const process = (timestamp, partition = 0, op = operation, topic = 'input') => processor.process(op,
    [{ key: 'k', value: 'v', timestamp, headers: [] }], { topic, partition, offset: 0n },
    null, batches, state, 'app', (name) => name);
  return { operation, state, batches, process };
}

const windows = () => [
  KafkaStreamsTimeWindows.ofSizeAndGrace(10, 5),
  KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10),
  KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10),
];

test('window expiry removes old state and writes tombstones per partition', async () => {
  for (const window of windows()) {
    const f = fixture(window);
    await f.process(1n);
    await f.process(1n, 1);
    const byPartition = f.state.get(f.operation.stateStore.name);
    const oldKeys = [...byPartition.get(0).keys()];
    assert.ok(oldKeys.length > 0);
    f.batches.clear();
    await f.process(100n);
    for (const key of oldKeys) {
      assert.equal(byPartition.get(0).has(key), false);
      assert.equal(byPartition.get(1).has(key), true);
    }
    const messages = [...f.batches.values()].flatMap(({ messages }) => messages);
    const tombstones = messages.filter(({ value, partition }) => value === null && partition === 0)
      .map(({ key }) => Buffer.from(key).toString('hex')).sort();
    assert.deepEqual(tombstones, oldKeys.sort());
    assert.deepEqual(await f.process(1n), []);
  }
});

test('window processors report invalid restored state and delete null aggregates', async () => {
  for (const window of windows()) {
    const f = fixture(window);
    await assert.rejects(f.process(1n, 0, f.operation, 'other'), /unexpected source/u);
    const invalidTime = { ...f.operation, streamTimeStore: { ...f.operation.streamTimeStore,
      valueSerde: { serialize: () => null } } };
    await assert.rejects(f.process(1n, 0, invalidTime), /stream-time store.*serialized to null/u);
    await f.process(1n);
    const deleted = await f.process(1n, 0, { ...f.operation, aggregate: async () => null });
    assert.ok(deleted.length > 0 && deleted.every(({ value }) => value === null));
    assert.equal(f.state.get(f.operation.stateStore.name).get(0).size, 0);
    await f.process(2n);
    const serde = f.operation.stateStore.keySerde;
    const invalidState = { ...f.operation, stateStore: { ...f.operation.stateStore, keySerde: {
      serialize: (key) => serde.serialize(key), deserialize: () => null,
    } } };
    await assert.rejects(f.process(100n, 0, invalidState), /contains invalid state/u);
  }
});
