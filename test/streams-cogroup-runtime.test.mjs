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
import { validateKafkaStreamsCoPartitionTopology } from '../dist/streams/streams-cogrouped-runtime.js';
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
