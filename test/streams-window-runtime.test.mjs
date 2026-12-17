import assert from 'node:assert/strict';
import test from 'node:test';
import {
  KafkaStreamsBuilder,
  KafkaStreamsJoinWindows,
  KafkaStreamsSessionWindows,
  KafkaStreamsSlidingWindows,
  KafkaStreamsTimeWindows,
  kafkaStreamsJsonSerde,
  kafkaStreamsStringSerde,
} from '../dist/streams/index.js';
import { KafkaStreamsWindowJoinProcessor } from '../dist/streams/streams-window-join-runtime.js';
import { KafkaStreamsWindowedAggregateProcessor } from '../dist/streams/streams-windowed-aggregate-runtime.js';

const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
const record = (key, value, timestamp) => ({ key, value, timestamp, headers: [] });

function joinOperations(type) {
  const builder = new KafkaStreamsBuilder();
  const left = builder.stream('left', serdes);
  const right = builder.stream('right', serdes);
  left[type](right, (_key, l, r) => [l, r],
    KafkaStreamsJoinWindows.ofTimeDifferenceAndGrace(10, 5), { storeName: 'pairs', valueSerde: kafkaStreamsJsonSerde() })
    .to('output');
  const operations = builder.build().branches.map((branch) => branch.operations.find(({ kind }) => kind === 'stream-stream-join'));
  return Object.fromEntries(operations.map((operation) => [operation.side, operation]));
}

test('window joins match boundaries and restore delayed outer results', async () => {
  const operations = joinOperations('outerJoin');
  const processor = new KafkaStreamsWindowJoinProcessor();
  const stateValues = new Map();
  const batches = new Map();
  const environment = { applicationId: 'app', stateValues, physicalTopicName: (name) => name };
  let offset = 0n;
  const process = (side, key, value, timestamp) => processor.process(
    operations[side], [record(key, value, timestamp)],
    { topic: side, partition: 0, offset: offset++ }, null, batches, environment,
  );
  assert.deepEqual(await process('left', 'k', 'L', 100n), []);
  assert.deepEqual((await process('right', 'k', 'R', 110n)).map(({ value, timestamp }) => [value, timestamp]),
    [[['L', 'R'], 110n]]);
  assert.deepEqual(await process('left', 'other', 'unmatched', 120n), []);
  processor.reset();
  assert.deepEqual((await process('right', 'clock', 'tick', 136n)).map(({ key, value, timestamp }) => [key, value, timestamp]),
    [['other', ['unmatched', null], 120n]]);
  assert.deepEqual((await process('left', 'clock2', 'tick2', 200n)).map(({ key, value }) => [key, value]),
    [['clock', [null, 'tick']]]);
  assert.ok(batches.size >= 3);
  await assert.rejects(processor.process(operations.left, [], { topic: 'wrong', partition: 0, offset: 0n },
    null, batches, environment), /unexpected source/u);
});

test('window joins handle null keys and tombstones on both sides', async () => {
  for (const type of ['join', 'leftJoin', 'outerJoin']) {
    const operations = joinOperations(type);
    const processor = new KafkaStreamsWindowJoinProcessor();
    const stateValues = new Map();
    const batches = new Map();
    const environment = { applicationId: 'app', stateValues, physicalTopicName: (name) => name };
    const process = (side, value) => processor.process(
      operations[side], [record(null, value, 100n)],
      { topic: side, partition: 0, offset: 0n }, null, batches, environment,
    );
    assert.deepEqual((await process('left', 'L')).map(({ key, value }) => [key, value]),
      type === 'join' ? [] : [[null, ['L', null]]]);
    assert.deepEqual((await process('right', 'R')).map(({ key, value }) => [key, value]),
      type === 'outerJoin' ? [[null, [null, 'R']]] : []);
    assert.deepEqual(await process('left', null), []);
    assert.deepEqual(await process('right', null), []);
  }
});

test('window joins preserve large fan-out in order', async () => {
  const operations = joinOperations('join');
  const operation = {
    ...operations.left,
    rightStateStore: { ...operations.left.rightStateStore, valueSerde: { serialize: () => new Uint8Array() } },
  };
  const entries = Array.from({ length: 140_000 }, (_, index) => ({
    id: String(index), timestamp: 100n, value: index, matched: false, outerEmitted: false,
  }));
  const stateValues = new Map([[operation.rightStateStore.name, new Map([
    [0, new Map([['6b', { value: entries, timestamp: 100n }]])],
  ])]]);
  const outputs = await new KafkaStreamsWindowJoinProcessor().process(
    operation, [record('k', 'left', 100n)], { topic: 'left', partition: 0, offset: 0n }, null, new Map(),
    { applicationId: 'app', stateValues, physicalTopicName: (name) => name },
  );
  assert.equal(outputs.length, entries.length);
  assert.deepEqual(outputs[0].value, ['left', 0]);
  assert.deepEqual(outputs.at(-1).value, ['left', entries.length - 1]);
});

test('window aggregates handle late records, session merges and sliding windows', async () => {
  const cases = [
    ['time', KafkaStreamsTimeWindows.ofSizeAndGrace(10, 5).advanceBy(5)],
    ['session', KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10)],
    ['sliding', KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10)],
  ];
  for (const [type, windows] of cases) {
    const builder = new KafkaStreamsBuilder();
    builder.stream('input', serdes).groupByKey().windowedBy(windows).count({ storeName: type }).toStream().to('output');
    const operation = builder.build().branches[0].operations.find(({ kind }) => kind === 'windowed-aggregate');
    const processor = new KafkaStreamsWindowedAggregateProcessor();
    const state = new Map();
    const batches = new Map();
    const process = (timestamp) => processor.process(operation, [record('k', 'v', timestamp)],
      { topic: 'input', partition: 0, offset: timestamp }, null, batches, state, 'app', (name) => name);
    await process(10n);
    await process(20n);
    const late = await process(15n);
    if (type === 'session') {
      assert.deepEqual(late.map(({ key, value }) => [key.window, value]),
        [[{ type: 'session', start: 10n, end: 20n }, 3n]]);
      assert.ok([...batches.values()].some(({ messages }) => messages.some(({ value }) => value === null)));
    } else {
      assert.ok(late.length >= 2);
      assert.ok(late.every(({ key }) => key.window.type === type));
    }
    await process(40n);
    assert.deepEqual(await process(10n), []);
  }
});

test('window aggregates report invalid key serdes and restored window state', async () => {
  const cases = [
    ['time', KafkaStreamsTimeWindows.ofSizeAndGrace(10, 5)],
    ['session', KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10)],
    ['sliding', KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10)],
  ];
  for (const [type, windows] of cases) {
    const builder = new KafkaStreamsBuilder();
    builder.stream('input', serdes).groupByKey().windowedBy(windows).count({ storeName: type }).toStream().to('out');
    const operation = builder.build().branches[0].operations.find(({ kind }) => kind === 'windowed-aggregate');
    const processor = new KafkaStreamsWindowedAggregateProcessor();
    const state = new Map();
    const batches = new Map();
    const process = (op, timestamp) => processor.process(op, [record('k', 'v', timestamp)],
      { topic: 'input', partition: 0, offset: 0n }, null, batches, state, 'app', (name) => name);
    await assert.rejects(process({ ...operation, streamTimeStore: { ...operation.streamTimeStore,
      keySerde: { serialize: () => null } } }, 10n), /could not encode its stream-time key/u);
    await assert.rejects(process({ ...operation, stateStore: { ...operation.stateStore,
      keySerde: { serialize: () => null } } }, 10n), /serialized a non-null/u);
    await process(operation, 10n);
    if (type !== 'time') {
      const keySerde = operation.stateStore.keySerde;
      const invalid = { ...operation, stateStore: { ...operation.stateStore, keySerde: {
        serialize: (key) => keySerde.serialize(key), deserialize: () => null,
      } } };
      await assert.rejects(process(invalid, 11n), /contains invalid state/u);
    }
  }
});
