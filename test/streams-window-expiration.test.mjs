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

test('window processors reject null serialized keys and out-of-range sliding timestamps', async () => {
  for (const window of windows()) {
    const f = fixture(window);
    const operation = { ...f.operation, stateStore: { ...f.operation.stateStore, keySerde: {
      serialize: () => null,
    } } };
    await assert.rejects(f.process(1n, 0, operation), /serialized a non-null .*key to null/u);
  }

  const sliding = () => fixture(KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10));
  await assert.rejects(sliding().process(-1n), /timestamps must be non-negative/u);
  await assert.rejects(sliding().process((1n << 63n) - 1n), /sliding window boundary/u);
});

test('sliding and session aggregates reject malformed restored window keys', async () => {
  const cases = [
    [KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10), [
      null, { type: 'session', start: 5n, end: 10n }, { type: 'sliding', start: 5, end: 10n },
      { type: 'sliding', start: 5n, end: 11n },
    ]],
    [KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10), [
      null, { type: 'sliding', start: 5n, end: 10n }, { type: 'session', start: 5n, end: 4n },
      { type: 'session', start: 5n, end: '10' },
    ]],
  ];
  for (const [window, invalidWindows] of cases) {
    const f = fixture(window);
    await f.process(10n);
    const serde = f.operation.stateStore.keySerde;
    for (const invalid of invalidWindows) {
      const operation = { ...f.operation, stateStore: { ...f.operation.stateStore, keySerde: {
        serialize: (key) => serde.serialize(key),
        deserialize: (bytes) => ({ ...serde.deserialize(bytes), window: invalid }),
      } } };
      await assert.rejects(f.process(10n, 0, operation), /contains invalid state/u);
    }
  }
});

test('session aggregates reject a key that cannot encode a merged window', async () => {
  const f = fixture(KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10));
  await f.process(10n);
  const serde = f.operation.stateStore.keySerde;
  const operation = { ...f.operation, stateStore: { ...f.operation.stateStore, keySerde: {
    serialize: (key) => key.window.start === key.window.end ? serde.serialize(key) : null,
    deserialize: (bytes) => serde.deserialize(bytes),
  } } };
  await assert.rejects(f.process(12n, 0, operation), /serialized a non-null session key to null/u);
});

test('window aggregates remove state when the value serde emits a tombstone', async () => {
  for (const window of windows()) {
    const f = fixture(window);
    const operation = { ...f.operation, stateStore: { ...f.operation.stateStore,
      valueSerde: { serialize: () => null } } };
    const outputs = await f.process(10n, 0, operation);
    assert.ok(outputs.length > 0 && outputs.every(({ value }) => value !== null));
    assert.equal(f.state.get(f.operation.stateStore.name).get(0).size, 0);
    const messages = [...f.batches.values()].flatMap(({ messages }) => messages);
    assert.ok(messages.some(({ value }) => value === null));
  }
});

test('sliding windows preserve counts and timestamps for out-of-order and repeated records', async () => {
  const f = fixture(KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10));
  for (const timestamp of [1n, 3n, 2n, 6n, 4n, 4n, 0n]) {
    await f.process(timestamp);
  }
  const windows = f.state.get(f.operation.stateStore.name).get(0);
  const actual = [...windows].map(([key, { value, timestamp }]) => {
    const { window } = f.operation.stateStore.keySerde.deserialize(Buffer.from(key, 'hex'));
    return [Number(window.start), Number(window.end), Number(value), Number(timestamp)];
  }).sort(([left], [right]) => left - right);
  assert.deepEqual(actual, [
    [0, 5, 6, 4], [1, 6, 6, 6], [2, 7, 5, 6], [3, 8, 4, 6], [4, 9, 3, 6], [5, 10, 1, 6],
  ]);
  await f.process(20n);
  assert.deepEqual(await f.process(2n), []);
});

test('late sliding records update open windows without recreating closed windows', async () => {
  const f = fixture(KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10));
  await f.process(12n);
  await f.process(20n);
  const late = await f.process(7n);
  assert.ok(late.some(({ key, value }) => key.window.start === 7n && value === 2n));
  assert.ok(late.every(({ key }) => key.window.end >= 10n));
});

test('sliding window counts match the records inside each restored boundary', async () => {
  for (let seed = 1; seed <= 12; seed += 1) {
    const f = fixture(KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 1_000));
    let random = seed;
    const timestamps = [];
    for (let index = 0; index < 18; index += 1) {
      random = (random * 48_271) % 2_147_483_647;
      const timestamp = BigInt(random % 25);
      timestamps.push(timestamp);
      await f.process(timestamp);
    }
    const windows = f.state.get(f.operation.stateStore.name).get(0);
    assert.ok(windows.size > 0);
    for (const [key, { value, timestamp }] of windows) {
      const { window } = f.operation.stateStore.keySerde.deserialize(Buffer.from(key, 'hex'));
      const matching = timestamps.filter((record) => record >= window.start && record <= window.end);
      assert.equal(value, BigInt(matching.length), `seed ${seed}, window ${window.start}-${window.end}`);
      assert.equal(timestamp, matching.reduce((latest, record) => record > latest ? record : latest));
    }
  }
});

test('session windows merge out-of-order records across inactivity gaps', async () => {
  for (let seed = 1; seed <= 12; seed += 1) {
    const f = fixture(KafkaStreamsSessionWindows.ofInactivityGapAndGrace(3, 1_000));
    let random = seed;
    const timestamps = [];
    for (let index = 0; index < 15; index += 1) {
      random = (random * 48_271) % 2_147_483_647;
      const timestamp = BigInt(random % 35);
      timestamps.push(timestamp);
      await f.process(timestamp);
    }
    const sessions = [];
    for (const timestamp of timestamps.sort((left, right) => Number(left - right))) {
      const previous = sessions.at(-1);
      if (previous && timestamp - previous.end <= 3n) {
        previous.end = timestamp;
        previous.count += 1n;
      } else {
        sessions.push({ start: timestamp, end: timestamp, count: 1n });
      }
    }
    const actual = [...f.state.get(f.operation.stateStore.name).get(0)].map(([key, { value }]) => {
      const { window } = f.operation.stateStore.keySerde.deserialize(Buffer.from(key, 'hex'));
      return { start: window.start, end: window.end, count: value };
    }).sort((left, right) => Number(left.start - right.start));
    assert.deepEqual(actual, sessions, `seed ${seed}`);
  }
});

test('session restoration merges overlapping windows with the same start', async () => {
  const window = KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10);
  const restored = fixture(window);
  const other = fixture(window);
  await restored.process(10n);
  await other.process(10n);
  await other.process(12n);
  const sessions = restored.state.get(restored.operation.stateStore.name).get(0);
  for (const [key, value] of other.state.get(other.operation.stateStore.name).get(0)) {
    sessions.set(key, value);
  }
  assert.equal(sessions.size, 2);

  const merged = await restored.process(11n);
  assert.deepEqual(merged.map(({ key, value }) => [key.window, value]), [
    [{ type: 'session', start: 10n, end: 12n }, 4n],
  ]);
  assert.equal(sessions.size, 1);
});

test('session stream time persists the minimum signed timestamp', async () => {
  const f = fixture(KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10));
  const minimum = -(1n << 63n);
  const outputs = await f.process(minimum);
  assert.deepEqual(outputs.map(({ key, value }) => [key.window, value]), [
    [{ type: 'session', start: minimum, end: minimum }, 1n],
  ]);
  const timeStore = f.state.get(f.operation.streamTimeStore.name).get(0);
  assert.deepEqual([...timeStore.values()].map(({ value }) => value), [minimum]);
  assert.ok([...f.batches.values()].some(({ messages }) => messages.some(({ value }) => value !== null)));
});

test('sliding windows reject keys that fail only when writing a window', async () => {
  const f = fixture(KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10));
  const serde = f.operation.stateStore.keySerde;
  const operation = { ...f.operation, stateStore: { ...f.operation.stateStore, keySerde: {
    serialize: (key) => key.window.start === 5n && key.window.end === 10n ? null : serde.serialize(key),
    deserialize: (bytes) => serde.deserialize(bytes),
  } } };
  await assert.rejects(f.process(10n, 0, operation), /serialized a non-null sliding key to null/u);
});
