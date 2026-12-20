import assert from 'node:assert/strict';
import test from 'node:test';
import {
  KafkaStreamsBuilder,
  KafkaStreamsSessionWindows,
  KafkaStreamsSlidingWindows,
  KafkaStreamsTimeWindows,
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
  const process = (timestamp, selected = operation, value = 'value') => processor.process(
    selected, [{ key: 'key', value, timestamp, headers: [] }],
    { topic: 'input', partition: 0, offset: 0n }, null, batches, state, 'app', (name) => name,
  );
  const withKeySerde = (changes) => ({ ...operation, stateStore: { ...operation.stateStore,
    keySerde: { ...operation.stateStore.keySerde, ...changes } } });
  return { operation, process, withKeySerde, state, batches };
}

test('sliding and session aggregates reject invalid restored window keys', async () => {
  for (const [windows, name] of [
    [KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10), 'sliding'],
    [KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10), 'session'],
  ]) {
    const { process, withKeySerde } = fixture(windows);
    await process(100n);
    for (const decoded of [null, 'invalid', { window: null },
      { window: { type: name, start: 100n, end: 99n } }]) {
      await assert.rejects(process(100n, withKeySerde({ deserialize: () => decoded })),
        new RegExp(`${name} store counts contains invalid state`, 'u'));
    }
    const updated = await process(101n);
    assert.ok(updated.some(({ value }) => value === 2n));
  }
});

test('sliding windows enforce signed timestamp boundaries', async () => {
  const { process, state, batches } = fixture(KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10));
  await assert.rejects(process(-1n), /timestamps must be non-negative/u);
  await process(100n);
  const previousState = structuredClone(state);
  batches.clear();
  await assert.rejects(process((1n << 63n) - 1n), /boundary must fit a signed 64-bit timestamp/u);
  assert.deepEqual(state, previousState);
  assert.equal(batches.size, 0);
  assert.ok((await process(101n)).some(({ value }) => value === 2n));
});

test('late sliding records report failures while copying a right window', async () => {
  const { operation, process, withKeySerde } = fixture(KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10));
  await process(110n);
  const serde = operation.stateStore.keySerde;
  const selected = withKeySerde({
    serialize(key) {
      if (key.window.start === 109n && key.window.end === 114n) {return null;}
      return serde.serialize(key);
    },
  });
  await assert.rejects(process(108n, selected), /serialized a non-null sliding key to null/u);
});

test('an invalid fixed-window boundary leaves existing state intact', async () => {
  const { process, state, batches } = fixture(KafkaStreamsTimeWindows.ofSizeAndGrace(10, 5));
  await process(100n);
  const previousState = structuredClone(state);
  batches.clear();
  await assert.rejects(process((1n << 63n) - 1n), /boundary must fit a signed 64-bit timestamp/u);
  assert.deepEqual(state, previousState);
  assert.equal(batches.size, 0);
  assert.equal((await process(101n))[0].value, 2n);
});
