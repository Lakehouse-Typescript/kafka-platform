import assert from 'node:assert/strict';
import test from 'node:test';
import {
  KafkaStreamsBuilder,
  KafkaStreamsSessionWindows,
  KafkaStreamsSlidingWindows,
  KafkaStreamsTimeWindows,
  kafkaStreamsLongSerde,
  kafkaStreamsStringSerde,
} from '../dist/streams/index.js';
import { processKafkaStreamsAggregate } from '../dist/streams/streams-aggregate-runtime.js';
import {
  validateKafkaStreamsCoPartitionedSources, validateKafkaStreamsCoPartitionTopology,
} from '../dist/streams/streams-cogrouped-runtime.js';
import { KafkaStreamsWindowedAggregateProcessor } from '../dist/streams/streams-windowed-aggregate-runtime.js';

const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
const physicalTopicName = (name) => 'physical-' + name;

function topology(windowType) {
  const builder = new KafkaStreamsBuilder();
  const left = builder.stream('left', serdes).groupByKey();
  const right = builder.stream('right', serdes).groupByKey();
  const grouped = left.cogroup((_key, _value, current) => (current ?? 0n) + 1n)
    .cogroup(right, (_key, _value, current) => (current ?? 0n) + 10n);
  const options = { storeName: 'sum', valueSerde: kafkaStreamsLongSerde };
  const initialize = () => 0n;
  const windows = {
    time: KafkaStreamsTimeWindows.ofSizeAndGrace(10, 5),
    sliding: KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10),
    session: KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10),
  };
  let table;
  if (windowType === 'plain') {
    table = grouped.aggregate(initialize, options);
  } else {
    const windowed = grouped.windowedBy(windows[windowType]);
    table = windowType === 'session'
      ? windowed.aggregate(initialize, (_key, first, second) => (first ?? 0n) + (second ?? 0n), options)
      : windowed.aggregate(initialize, options);
  }
  table.toStream().to('out');
  return builder.build();
}

test('co-group source validation checks physical and repartitioned partition counts', async () => {
  const built = topology('plain');
  const signal = new AbortController().signal;
  const calls = [];
  let count = 2;
  const consumer = { async partitionsFor(topic, options) {
    calls.push([topic, options.signal]);
    return Array.from({ length: count }, (_, partitionIndex) => ({ partitionIndex }));
  } };
  const validate = (repartitionCount) => validateKafkaStreamsCoPartitionedSources({
    topology: built, consumer, physicalTopicName, signal,
    repartitionPartitionCounts: new Map([['right', repartitionCount]]),
  });
  await validate(2);
  assert.deepEqual(calls, [['physical-left', signal]]);
  await assert.rejects(validate(3), /same partition count/u);
  count = 0;
  await assert.rejects(validate(2), /at least one partition/u);
});

test('co-group aggregates share state across their inputs and window types', async () => {
  for (const type of ['plain', 'time', 'sliding', 'session']) {
    const built = topology(type);
    assert.deepEqual(built.coPartitionGroups, [['left', 'right']]);
    validateKafkaStreamsCoPartitionTopology(built, { groupProtocol: 'classic' });
    assert.throws(() => validateKafkaStreamsCoPartitionTopology(built, { groupProtocol: 'consumer' }), /range/u);
    const operations = new Map(built.branches.map((branch) => [
      branch.sourceTopics[0], branch.operations.find(({ kind }) => kind === 'aggregate' || kind === 'windowed-aggregate'),
    ]));
    const stateValues = new Map();
    const outputBatches = new Map();
    const windowProcessor = new KafkaStreamsWindowedAggregateProcessor();
    const process = (side, sourceTopic = side) => {
      const operation = operations.get(side);
      const source = { topic: physicalTopicName(sourceTopic), partition: 0, offset: 0n };
      const messages = [{ key: 'key', value: 'value', timestamp: 100n, headers: [] }];
      if (type === 'plain') {
        return processKafkaStreamsAggregate({
          operation, messages, source, context: null, outputBatches, stateValues, applicationId: 'app', physicalTopicName,
        });
      }
      return windowProcessor.process(operation, messages, source, null, outputBatches, stateValues, 'app', physicalTopicName);
    };
    assert.ok((await process('left')).some(({ value }) => value === 1n), type);
    assert.ok((await process('right')).some(({ value }) => value === 11n), type);
    await assert.rejects(process('right', 'left'), /source|received a record/u);
    assert.ok(outputBatches.has('app-sum-changelog'));
  }
});

test('co-group accepts repartitioned inputs while retaining a shared store', async () => {
  const builder = new KafkaStreamsBuilder();
  const left = builder.stream('left', serdes).selectKey(() => 'key').groupByKey();
  const right = builder.stream('right', serdes).selectKey(() => 'key').groupByKey();
  left.cogroup((_key, _value, current) => (current ?? 0n) + 1n)
    .cogroup(right, (_key, _value, current) => (current ?? 0n) + 10n)
    .aggregate(() => 0n, { storeName: 'sum', valueSerde: kafkaStreamsLongSerde })
    .toStream().to('out');
  const built = builder.build();
  assert.equal(built.repartitionTopics.length, 2);
  const branches = built.branches.filter((branch) => branch.operations.some(({ kind }) => kind === 'aggregate'));
  assert.equal(branches.length, 2);
  const stateValues = new Map();
  const outputBatches = new Map();
  const results = [];
  for (const branch of branches) {
    const operation = branch.operations.find(({ kind }) => kind === 'aggregate');
    const source = { topic: physicalTopicName(branch.sourceTopics[0]), partition: 0, offset: 0n };
    const messages = [{ key: 'key', value: 'value', timestamp: 100n, headers: [] }];
    const output = await processKafkaStreamsAggregate({
      operation, messages, source, context: null, outputBatches, stateValues, applicationId: 'app', physicalTopicName,
    });
    results.push(output[0].value);
  }
  assert.deepEqual(results, [1n, 11n]);
});

test('windowed co-groups align repartitioned inputs and share window state', async () => {
  const windows = [
    KafkaStreamsTimeWindows.ofSizeAndGrace(10, 5),
    KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10),
    KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5, 10),
  ];
  for (const window of windows) {
    for (const repartitionLeft of [false, true]) {
      const builder = new KafkaStreamsBuilder();
      const leftStream = builder.stream('left', serdes);
      const rightStream = builder.stream('right', serdes);
      const left = (repartitionLeft ? leftStream.selectKey(() => 'key') : leftStream).groupByKey();
      const right = rightStream.selectKey(() => 'key').groupByKey();
      const grouped = left.cogroup((_key, _value, current) => (current ?? 0n) + 1n)
        .cogroup(right, (_key, _value, current) => (current ?? 0n) + 10n).windowedBy(window);
      const options = { storeName: 'sum', valueSerde: kafkaStreamsLongSerde };
      const table = window instanceof KafkaStreamsSessionWindows
        ? grouped.aggregate(() => 0n, (_key, a, b) => (a ?? 0n) + (b ?? 0n), options)
        : grouped.aggregate(() => 0n, options);
      table.toStream().to('out');
      const built = builder.build();
      const topics = built.repartitionTopics;
      assert.equal(topics.length, repartitionLeft ? 2 : 1);
      assert.equal(topics.at(-1).partitionCountSourceTopic, repartitionLeft ? topics[0].name : 'left');
      const branches = built.branches.filter((branch) =>
        branch.operations.some(({ kind }) => kind === 'windowed-aggregate'));
      const state = new Map();
      const batches = new Map();
      const processor = new KafkaStreamsWindowedAggregateProcessor();
      const results = [];
      for (const branch of branches) {
        const operation = branch.operations.find(({ kind }) => kind === 'windowed-aggregate');
        const storeSource = repartitionLeft ? topics[0].name : 'left';
        assert.equal(operation.stateStore.sourceTopic, storeSource);
        assert.equal(operation.streamTimeStore.sourceTopic, storeSource);
        const source = { topic: physicalTopicName(branch.sourceTopics[0]), partition: 0, offset: 0n };
        const messages = [{ key: 'key', value: 'value', timestamp: 100n, headers: [] }];
        const output = await processor.process(operation, messages, source, null, batches, state, 'app', physicalTopicName);
        results.push(output.at(-1).value);
      }
      assert.deepEqual(results, [1n, 11n]);
    }
  }
});

test('plain aggregates skip tombstones and reject keys their serde cannot encode', async () => {
  const branch = topology('plain').branches.find((entry) => entry.sourceTopics.includes('left'));
  const operation = branch.operations.find(({ kind }) => kind === 'aggregate');
  const source = { topic: physicalTopicName('left'), partition: 0, offset: 0n };
  const options = { operation, source, context: null, outputBatches: new Map(), stateValues: new Map(),
    applicationId: 'app', physicalTopicName };
  const record = { key: 'key', value: 'value', timestamp: 1n, headers: [] };
  assert.deepEqual(await processKafkaStreamsAggregate({ ...options,
    messages: [{ ...record, key: null }, { ...record, value: null }] }), []);
  const invalid = { ...operation, stateStore: { ...operation.stateStore, keySerde: { serialize: () => null } } };
  await assert.rejects(processKafkaStreamsAggregate({ ...options, operation: invalid, messages: [record] }),
    /serialized a non-null key to null/u);
  const tombstone = { ...operation, aggregate: () => null };
  const output = await processKafkaStreamsAggregate({ ...options, operation: tombstone, messages: [record] });
  assert.equal(output[0].value, null);
  assert.equal(options.stateValues.get(operation.stateStore.name).get(0).size, 0);
});
