import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { KafkaStreamsBuilder, KafkaStreamsSlidingWindows, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import { KafkaStreamsWindowedAggregateProcessor } from '../dist/streams/streams-windowed-aggregate-runtime.js';

function fixture(grace = 10) {
  const builder = new KafkaStreamsBuilder();
  builder.stream('input', { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde })
    .groupByKey().windowedBy(KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, grace))
    .count({ storeName: 'sliding' }).toStream().to('output');
  const operation = builder.build().branches[0].operations.find(({ kind }) => kind === 'windowed-aggregate');
  const processor = new KafkaStreamsWindowedAggregateProcessor();
  const state = new Map();
  const batches = new Map();
  const process = (timestamp, key = 'k', value = 'v', topic = 'input') => processor.process(operation,
    [{ key, value, timestamp, headers: [] }], { topic, partition: 0, offset: 0n }, null, batches, state, 'app', (name) => name);
  return { operation, process, state, batches };
}

test('sliding windows include early and out-of-order records in each matching range', async () => {
  const { operation, process, state, batches } = fixture();
  const timestamps = [2n, 4n, 1n, 3n, 0n, 6n, 5n];
  for (const timestamp of timestamps) {await process(timestamp);}
  const values = state.get(operation.stateStore.name).get(0);
  const windows = [...values].map(([key, stored]) => {
    const decoded = operation.stateStore.keySerde.deserialize(Buffer.from(key, 'hex'));
    return [decoded.window.start, decoded.window.end, stored.value];
  }).sort(([left], [right]) => Number(left - right));
  assert.deepEqual(windows, Array.from({ length: 7 }, (_, index) => {
    const start = BigInt(index);
    const end = start + 5n;
    return [start, end, BigInt(timestamps.filter((time) => time >= start && time <= end).length)];
  }));
  assert.ok(batches.size > 0);
  assert.deepEqual(await process(7n, null), []);
  assert.deepEqual(await process(7n, 'k', null), []);
  await assert.rejects(process(-1n), KafkaProtocolError);
  await assert.rejects(process(1n, 'k', 'v', 'other'), KafkaProtocolError);
  await assert.rejects(process(0x7fff_ffff_ffff_ffffn), KafkaProtocolError);
});

test('sliding windows count each record once at the right and left boundary', async () => {
  let seed = 42;
  const nextTimestamp = () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return (seed >>> 16) % 18;
  };
  for (const timestamps of [[0, 0, 6], [7, 16, 1, 6, 13, 12, 3, 0],
    ...Array.from({ length: 60 }, () => Array.from({ length: 8 }, nextTimestamp))]) {
    const { operation, process, state } = fixture(100);
    for (const timestamp of timestamps) {await process(BigInt(timestamp));}
    const actual = [...state.get(operation.stateStore.name).get(0)].map(([key, { value }]) => {
      const { window } = operation.stateStore.keySerde.deserialize(Buffer.from(key, 'hex'));
      return [Number(window.start), Number(value)];
    }).sort(([left], [right]) => left - right);
    const starts = new Set(timestamps.map((timestamp) => Math.max(0, timestamp - 5)));
    for (const timestamp of timestamps) {
      if (timestamps.some((other) => other > timestamp && other <= timestamp + 6)) {starts.add(timestamp + 1);}
    }
    const expected = [...starts].sort((left, right) => left - right).map((start) =>
      [start, timestamps.filter((timestamp) => timestamp >= start && timestamp <= start + 5).length]);
    assert.deepEqual(actual, expected, `timestamps ${timestamps.join(', ')}`);
  }
});

test('sliding windows reject invalid keys restored from their state store', async () => {
  const { operation, process, state, batches } = fixture();
  await process(2n);
  const processor = new KafkaStreamsWindowedAggregateProcessor();
  const original = operation.stateStore.keySerde;
  for (const decoded of [null, 'invalid', {}, { window: null },
    { window: { type: 'time', start: 0n, end: 5n } },
    { window: { type: 'sliding', start: 0n, end: 6n } }]) {
    const invalid = { ...operation, stateStore: { ...operation.stateStore,
      keySerde: { ...original, deserialize: () => decoded } } };
    await assert.rejects(processor.process(invalid, [{ key: 'k', value: 'v', timestamp: 3n, headers: [] }],
      { topic: 'input', partition: 0, offset: 1n }, null, batches, state, 'app', (name) => name),
    /contains invalid state/u);
  }
});

test('sliding windows reject a restored timestamp that would overflow a window boundary', async () => {
  const { operation, process, state } = fixture();
  await process(2n);
  const values = state.get(operation.stateStore.name).get(0);
  const [key, stored] = [...values][0];
  values.set(key, { ...stored, timestamp: 0x7fff_ffff_ffff_ffffn });
  await assert.rejects(process(6n), /boundary must fit a signed 64-bit timestamp/u);
});

test('sliding windows report invalid key serdes and remove tombstoned aggregates', async () => {
  const { operation } = fixture();
  const process = (current, state, timestamp = 2n) => new KafkaStreamsWindowedAggregateProcessor().process(
    current, [{ key: 'k', value: 'v', timestamp, headers: [] }], { topic: 'input', partition: 0, offset: 0n },
    null, new Map(), state, 'app', (name) => name,
  );
  const streamTimeStore = { ...operation.streamTimeStore, keySerde: { serialize: () => null } };
  await assert.rejects(process({ ...operation, streamTimeStore }, new Map()), /stream-time key/u);

  const keySerde = operation.stateStore.keySerde;
  for (const initialKeyOnly of [false, true]) {
    const stateStore = { ...operation.stateStore, keySerde: { ...keySerde, serialize(key) {
      return initialKeyOnly && key.window.start === key.window.end ? keySerde.serialize(key) : null;
    } } };
    await assert.rejects(process({ ...operation, stateStore }, new Map()), /serialized a non-null sliding key/u);
  }

  const state = new Map();
  const first = await process(operation, state);
  assert.ok(first.length > 0);
  const tombstones = await process({ ...operation, aggregate: () => null }, state);
  assert.ok(tombstones.length > 0);
  assert.ok(tombstones.every(({ value }) => value === null));
  assert.equal(state.get(operation.stateStore.name).get(0).size, 0);
});
