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
import { configureKafkaStreamsStateStores } from '../dist/streams/streams-runtime-validation.js';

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

test('outer joins expire restored out-of-order records once and emit late unmatched records', async () => {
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
  const timestamps = [100n, 108n, 104n, 101n, 106n, 103n];
  for (const timestamp of timestamps) {
    assert.deepEqual(await process('left', `key-${timestamp}`, 'left', timestamp), []);
  }
  processor.reset();
  const expired = await process('right', 'clock', 'right', 150n);
  assert.equal(expired.length, timestamps.length);
  assert.deepEqual(expired.map(({ timestamp }) => timestamp).sort((left, right) => Number(left - right)),
    [...timestamps].sort((left, right) => Number(left - right)));
  assert.ok(expired.every(({ value }) => value[0] === 'left' && value[1] === null));

  const late = await process('left', 'late', 'late-left', 134n);
  assert.deepEqual(late.map(({ key, value, timestamp }) => [key, value, timestamp]),
    [['late', ['late-left', null], 134n]]);
  processor.reset();
  const later = await process('right', 'next-clock', 'next-right', 200n);
  assert.deepEqual(later.map(({ key, value }) => [key, value]), [['clock', [null, 'right']]]);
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

test('window joins discard records beyond retention and accept the boundary', async () => {
  for (const type of ['join', 'leftJoin', 'outerJoin']) {
    const operations = joinOperations(type);
    const processor = new KafkaStreamsWindowJoinProcessor();
    const stateValues = new Map();
    const batches = new Map();
    const environment = { applicationId: 'app', stateValues, physicalTopicName: (name) => name };
    let offset = 0n;
    const process = (side, key, timestamp) => processor.process(operations[side], [record(key, side, timestamp)],
      { topic: side, partition: 0, offset: offset++ }, null, batches, environment);
    await process('left', 'clock', 100n);
    for (const side of ['left', 'right']) {
      assert.deepEqual(await process(side, 'too-late', 74n), []);
      const store = side === 'left' ? operations.left.leftStateStore : operations.right.rightStateStore;
      const values = stateValues.get(store.name).get(0);
      assert.equal(values.has(Buffer.from('too-late').toString('hex')), false);
      const boundaryKey = `boundary-${side}`;
      const boundary = await process(side, boundaryKey, 75n);
      assert.equal(values.has(Buffer.from(boundaryKey).toString('hex')), true);
      const emits = type === 'outerJoin' || (type === 'leftJoin' && side === 'left');
      assert.equal(boundary.length, Number(emits));
    }
  }
});

test('header-aware window joins retain headers for matched and inner records', async () => {
  for (const type of ['join', 'outerJoin']) {
    const builder = new KafkaStreamsBuilder();
    const left = builder.stream('left', serdes);
    const right = builder.stream('right', serdes);
    left[type](right, (_key, l, r) => [l, r], KafkaStreamsJoinWindows.ofTimeDifferenceAndGrace(10, 5),
      { storeName: 'pairs', valueSerde: kafkaStreamsJsonSerde() }).to('output');
    const topology = configureKafkaStreamsStateStores(builder.build(), 'HEADERS');
    const operations = Object.fromEntries(topology.branches.map(({ operations: branch }) => {
      const operation = branch.find(({ kind }) => kind === 'stream-stream-join');
      return [operation.side, operation];
    }));
    const processor = new KafkaStreamsWindowJoinProcessor();
    const stateValues = new Map();
    const batches = new Map();
    const environment = { applicationId: 'app', stateValues, physicalTopicName: (name) => name };
    const bytes = Uint8Array.of(1, 2);
    const process = (side) => processor.process(operations[side], [{ ...record('k', side, 100n),
      headers: [{ key: 'source', value: bytes }] }], { topic: side, partition: 0, offset: 0n }, null, batches, environment);
    await process('left');
    await process('right');
    bytes[0] = 9;
    const stored = (store) => stateValues.get(store.name).get(0).get('6b').value[0].headers;
    assert.deepEqual(stored(operations.left.leftStateStore),
      type === 'join' ? [{ key: 'source', value: Uint8Array.of(1, 2) }] : []);
    assert.deepEqual(stored(operations.right.rightStateStore), [{ key: 'source', value: Uint8Array.of(1, 2) }]);
  }
});

test('window joins match a reference across partitions and restored state', async () => {
  for (const [before, after] of [[3, 8], [-2, 8], [8, -2]]) {
    const builder = new KafkaStreamsBuilder();
    const left = builder.stream('left', serdes);
    const right = builder.stream('right', serdes);
    left.join(right, (_key, l, r) => [l, r],
      KafkaStreamsJoinWindows.ofTimeDifferenceAndGrace(8, 7).before(before).after(after),
      { storeName: 'pairs', valueSerde: kafkaStreamsJsonSerde() }).to('output');
    const operations = Object.fromEntries(builder.build().branches.map(({ operations: branch }) => {
      const operation = branch.find(({ kind }) => kind === 'stream-stream-join');
      return [operation.side, operation];
    }));
    const stateValues = new Map();
    const batches = new Map();
    const environment = { applicationId: 'app', stateValues, physicalTopicName: (name) => name };
    const history = Array.from({ length: 4 }, () => []);
    const times = Array(4).fill(100n);
    const keys = ['', 'blue', 'red', 'ñ', '花束'];
    let seed = 0x54b17;
    const random = (limit) => {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      return (seed >>> 8) % limit;
    };
    const processor = new KafkaStreamsWindowJoinProcessor();
    for (let index = 0; index < 240; index += 1) {
      const partition = random(history.length);
      const side = random(2) === 0 ? 'left' : 'right';
      const key = keys[random(keys.length)];
      const timestamp = times[partition] += BigInt(random(4));
      const value = `${side}-${index}`;
      const expected = history[partition].filter((previous) => {
        if (previous.side === side || previous.key !== key) {return false;}
        const leftTime = side === 'left' ? timestamp : previous.timestamp;
        const rightTime = side === 'right' ? timestamp : previous.timestamp;
        return rightTime >= leftTime - BigInt(before) && rightTime <= leftTime + BigInt(after);
      }).map((previous) => [key, side === 'left' ? [value, previous.value] : [previous.value, value],
        timestamp > previous.timestamp ? timestamp : previous.timestamp]);
      if (index % 17 === 0) {processor.reset();}
      const outputs = await processor.process(operations[side], [record(key, value, timestamp)],
        { topic: side, partition, offset: BigInt(index) }, null, batches, environment);
      assert.deepEqual(outputs.map(({ key: joinedKey, value: joinedValue, timestamp: joinedTime }) =>
        [joinedKey, joinedValue, joinedTime]), expected, `window ${before}/${after}, record ${index}`);
      history[partition].push({ side, key, value, timestamp });
    }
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

test('sliding counts retain correct windows across out-of-order records and restored state', async () => {
  const builder = new KafkaStreamsBuilder();
  builder.stream('input', serdes).groupByKey()
    .windowedBy(KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 20))
    .count({ storeName: 'counts' }).toStream().to('output');
  const operation = builder.build().branches[0].operations.find(({ kind }) => kind === 'windowed-aggregate');
  const state = new Map();
  const batches = new Map();
  const timestamps = new Map([['key', []], ['other', []]]);
  let processor = new KafkaStreamsWindowedAggregateProcessor();
  for (const [key, timestamp] of [
    ['key', 0n], ['key', 3n], ['other', 2n], ['key', 1n], ['key', 4n], ['key', 7n],
    ['key', 5n], ['key', 2n], ['other', 8n], ['key', 10n], ['key', 9n],
  ]) {
    if (timestamp === 7n) {processor = new KafkaStreamsWindowedAggregateProcessor();}
    timestamps.get(key).push(timestamp);
    await processor.process(operation, [record(key, 'value', timestamp)],
      { topic: 'input', partition: 0, offset: timestamp }, null, batches, state, 'app', (name) => name);
  }
  const windows = [...state.get('counts').get(0)].map(([encoded, stored]) => ({
    ...operation.stateStore.keySerde.deserialize(Buffer.from(encoded, 'hex')), count: stored.value,
  }));
  assert.deepEqual(windows.filter(({ key }) => key === 'key').map(({ window }) => window.start)
    .sort((a, b) => Number(a - b)), [0n, 1n, 2n, 3n, 4n, 5n, 6n, 8n, 10n]);
  for (const { key, window, count } of windows) {
    assert.equal(window.type, 'sliding');
    const matching = timestamps.get(key).filter((timestamp) => timestamp >= window.start && timestamp <= window.end);
    assert.equal(count, BigInt(matching.length), `${key} ${window.start}..${window.end}`);
  }
  assert.ok(windows.some(({ key }) => key === 'other'));
  assert.ok(batches.has('app-counts-changelog'));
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
    const keySerde = operation.stateStore.keySerde;
    const invalidWindow = { ...operation, stateStore: { ...operation.stateStore, keySerde: {
      serialize: (key) => keySerde.serialize(key), deserialize: () => ({ window: { type: 'invalid' } }),
    } } };
    await assert.rejects(process(invalidWindow, 11n), /contains invalid state/u);
    if (type !== 'time') {
      const invalid = { ...operation, stateStore: { ...operation.stateStore, keySerde: {
        serialize: (key) => keySerde.serialize(key), deserialize: () => null,
      } } };
      await assert.rejects(process(invalid, 11n), /contains invalid state/u);
    }
    if (type === 'sliding') {
      await assert.rejects(process(operation, -1n), /timestamps must be non-negative/u);
      await assert.rejects(process(operation, (1n << 63n) - 1n), /boundary must fit/u);
    }
  }
});
