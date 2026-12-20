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
  const process = (timestamp, key = 'k', value = 'v') => processor.process(operation,
    [{ key, value, timestamp, headers: [] }], { topic: 'input', partition: 0, offset: 0n },
    null, batches, state, 'app', (name) => name);
  const windowsInStore = () => [...(state.get(operation.stateStore.name)?.get(0) ?? [])].map(([key, stored]) => ({
    ...operation.stateStore.keySerde.deserialize(Buffer.from(key, 'hex')),
    ...stored,
  }));
  return { process, batches, windowsInStore };
}

test('fixed windows close at the exact end of the grace period', async () => {
  const f = fixture(KafkaStreamsTimeWindows.ofSizeAndGrace(10, 5));
  await f.process(1n);
  await f.process(14n, 'clock');
  assert.equal((await f.process(2n))[0].value, 2n);
  f.batches.clear();
  await f.process(15n, 'clock');
  assert.equal(f.windowsInStore().some(({ key }) => key === 'k'), false);
  assert.ok([...f.batches.values()].some(({ messages }) => messages.some(({ value }) => value === null)));
  assert.deepEqual(await f.process(2n), []);
});

test('hopping windows accept a late record only into windows still open', async () => {
  const f = fixture(KafkaStreamsTimeWindows.ofSizeWithNoGrace(10).advanceBy(5));
  await f.process(6n);
  await f.process(10n, 'clock');
  const late = await f.process(6n);
  assert.deepEqual(late.map(({ key, value }) => [key.window.start, key.window.end, value]), [[5n, 15n, 2n]]);
});

test('null keys do not advance fixed-window stream time', async () => {
  const f = fixture(KafkaStreamsTimeWindows.ofSizeWithNoGrace(10));
  await f.process(1n);
  f.batches.clear();
  assert.deepEqual(await f.process(100n, null), []);
  assert.equal(f.batches.size, 0);
  assert.equal((await f.process(2n))[0].value, 2n);
});

test('session aggregates ignore null keys and expire state when a null value advances time', async () => {
  const f = fixture(KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10));
  await f.process(1n);
  f.batches.clear();
  assert.deepEqual(await f.process(100n, null), []);
  assert.equal(f.batches.size, 0);
  assert.equal((await f.process(2n))[0].value, 2n);

  f.batches.clear();
  assert.deepEqual(await f.process(100n, 'k', null), []);
  assert.deepEqual(f.windowsInStore(), []);
  assert.ok([...f.batches.values()].some(({ messages }) => messages.some(({ value }) => value === null)));
  assert.deepEqual(await f.process(3n), []);
});

test('inclusive sliding and session windows remain open at their grace boundary', async () => {
  for (const [windows, first, boundary] of [
    [KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10), 0n, 15n],
    [KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10), 1n, 16n],
  ]) {
    const f = fixture(windows);
    await f.process(first);
    await f.process(boundary, 'clock');
    const late = await f.process(first);
    assert.ok(late.some(({ value }) => value === 2n));
  }
});
