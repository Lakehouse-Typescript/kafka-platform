import assert from 'node:assert/strict';
import test from 'node:test';
import {
  KafkaStreamsBuilder,
  KafkaStreamsJoinWindows,
  KafkaStreamsTimeWindows,
  kafkaStreamsJsonSerde,
  kafkaStreamsStringSerde,
} from '../dist/streams/index.js';
import { KafkaStreamsWindowJoinProcessor } from '../dist/streams/streams-window-join-runtime.js';
import { KafkaStreamsWindowedAggregateProcessor } from '../dist/streams/streams-windowed-aggregate-runtime.js';

const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
const record = (key, value, timestamp) => ({ key, value, timestamp, headers: [] });
const source = (topic, offset = 0n) => ({ topic, partition: 0, offset });

function joinOperations() {
  const builder = new KafkaStreamsBuilder();
  const left = builder.stream('left', serdes);
  const right = builder.stream('right', serdes);
  left.outerJoin(right, (_key, l, r) => [l, r],
    KafkaStreamsJoinWindows.ofTimeDifferenceAndGrace(10, 5),
    { storeName: 'pairs', valueSerde: kafkaStreamsJsonSerde() }).to('output');
  return Object.fromEntries(builder.build().branches.map(({ operations }) => {
    const operation = operations.find(({ kind }) => kind === 'stream-stream-join');
    return [operation.side, operation];
  }));
}

test('time windows preserve stream time at the signed timestamp boundary', async () => {
  const builder = new KafkaStreamsBuilder();
  builder.stream('input', serdes).groupByKey()
    .windowedBy(KafkaStreamsTimeWindows.ofSizeAndGrace(10, 5))
    .count({ storeName: 'counts' }).toStream().to('output');
  const operation = builder.build().branches[0].operations.find(({ kind }) => kind === 'windowed-aggregate');
  const processor = new KafkaStreamsWindowedAggregateProcessor();
  const state = new Map();
  const batches = new Map();
  const process = (key, timestamp, value = 'value') => processor.process(operation, [record(key, value, timestamp)],
    source('input'), null, batches, state, 'app', (name) => name);

  const minimum = -(1n << 63n);
  assert.deepEqual(await process('key', minimum), []);
  assert.deepEqual(await process('key', -1n), []);
  const first = await process('key', 0n);
  assert.deepEqual(first.map(({ key, value }) => [key.window.start, key.window.end, value]), [[0n, 10n, 1n]]);
  await process('clock', 14n, null);
  const atGrace = await process('key', 9n);
  assert.deepEqual(atGrace.map(({ value }) => value), [2n]);
  await process('clock', 15n, null);
  assert.deepEqual(await process('key', 9n), []);
  assert.equal(state.get(operation.stateStore.name).get(0).size, 0);
});

test('window joins validate restored state before processing records', async () => {
  const operations = joinOperations();
  const leftStore = operations.left.leftStateStore;
  const run = (operation, state, topic, timestamp) => new KafkaStreamsWindowJoinProcessor().process(
    operation, [record('clock', 'tick', timestamp)], source(topic), null, new Map(),
    { applicationId: 'app', stateValues: state, physicalTopicName: (name) => name },
  );
  const restored = (key, value) => new Map([[leftStore.name, new Map([
    [0, new Map([[key, { value, timestamp: 100n }]])],
  ])]]);
  await assert.rejects(run(operations.left, restored('6b', 'invalid'), 'left', 100n),
    /invalid restored value/u);
  const entries = [{ id: 'entry', value: 'left', timestamp: 100n, matched: false, outerEmitted: false }];
  await assert.rejects(run(operations.left, restored('invalid', entries), 'left', 120n),
    /invalid encoded key/u);
  const invalidKey = { ...operations.left, leftStateStore: { ...leftStore,
    keySerde: { ...leftStore.keySerde, deserialize: () => null } } };
  await assert.rejects(run(invalidKey, restored('6b', entries), 'left', 120n), /restored a null key/u);
  const invalidSerializer = { ...operations.left, leftStateStore: { ...leftStore,
    keySerde: { ...leftStore.keySerde, serialize: () => null } } };
  await assert.rejects(run(invalidSerializer, new Map(), 'left', 100n), /serialized a non-null key to null/u);
});

test('window joins reject invalid state encountered after initialization', async () => {
  const operations = joinOperations();
  const processor = new KafkaStreamsWindowJoinProcessor();
  const stateValues = new Map();
  const environment = { applicationId: 'app', stateValues, physicalTopicName: (name) => name };
  const process = (operation, key, timestamp) => processor.process(operation,
    [record(key, 'value', timestamp)], source(operation.side), null, new Map(), environment);

  await process(operations.left, 'clock', 100n);
  stateValues.get(operations.left.leftStateStore.name).get(0).set('6b', { value: 'invalid', timestamp: 100n });
  await assert.rejects(process(operations.left, 'k', 100n), /invalid value/u);

  const invalidTimeStore = { ...operations.left.streamTimeStore, valueSerde: { serialize: () => Uint8Array.of(1) } };
  await assert.rejects(process({ ...operations.left, streamTimeStore: invalidTimeStore }, 'clock', 1n << 63n),
    /timestamp must fit a signed 64-bit integer/u);
});
