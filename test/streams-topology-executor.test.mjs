import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  KafkaStreamsBuilder, KafkaStreamsJoinWindows, KafkaStreamsTimeWindows,
  KafkaStreamsSuppressed, KafkaStreamsSuppressionBufferConfig,
  kafkaStreamsLongSerde, kafkaStreamsStringSerde as serde,
} from '../dist/streams/index.js';
import { KafkaStreamsGlobalStoreRuntime } from '../dist/streams/streams-global-store-runtime.js';
import { createKafkaStreamsProcessorBindings, KafkaStreamsProcessorRuntime } from '../dist/streams/streams-processor-runtime.js';
import { KafkaStreamsRestoreListenerRuntime } from '../dist/streams/streams-restore-listener-runtime.js';
import { configureKafkaStreamsStateStores } from '../dist/streams/streams-runtime-validation.js';
import { KafkaStreamsTopologyExecutor } from '../dist/streams/streams-topology-executor.js';
import { KafkaStreamsWindowJoinProcessor } from '../dist/streams/streams-window-join-runtime.js';

test('source branches share processor results and forward stream-time punctuation to each sink', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-topology-executor-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const serdes = { keySerde: serde, valueSerde: serde };
  const builder = new KafkaStreamsBuilder();
  let processed = 0;
  const stream = builder.stream('orders', serdes).process(() => {
    let context;
    return {
      init(ctx) {
        context = ctx;
        ctx.schedule(10n, 'stream_time', (timestamp) => ctx.forward({ key: 'tick', value: 'tick', timestamp }));
      },
      process(record) {processed += 1; context.forward(record);},
    };
  }, serdes);
  stream.mapValues((value) => value.toUpperCase()).to('upper');
  stream.mapValues((value) => value + '!').to('suffix');
  builder.stream('other', serdes).to('other-output');
  const topology = builder.build();
  const bindings = createKafkaStreamsProcessorBindings(topology, (name) => name);
  const stateValues = new Map();
  for (const { operation } of bindings) {
    for (const store of operation.streamTimeStores) {
      stateValues.set(store.name, new Map([[0, new Map()]]));
    }
  }
  const processorRuntime = new KafkaStreamsProcessorRuntime('app', stateValues, bindings, undefined, {},
    directory, {}, {}, () => true, { recordTaskPunctuation() {} });
  t.after(() => processorRuntime.close());
  const assignment = [{ topic: 'orders', partition: 0 }];
  const outputBatches = new Map();
  await processorRuntime.syncAssignment(assignment);
  await processorRuntime.initializeAssigned(assignment, outputBatches);
  processorRuntime.advanceStreamTime('orders', 0, 15n, outputBatches);
  const advanced = [];
  const executor = new KafkaStreamsTopologyExecutor({
    applicationId: 'app', topology, stateValues, processorRuntime,
    stateStorePositionTracker: { advance: (operation, source) => advanced.push([operation.kind, source.offset]) },
    globalStoreRuntime: {}, windowJoinProcessor: {}, repartitionTopics: [], repartitionPartitionCounts: new Map(),
    physicalTopicName: (name) => name, sinkPartitionCount: async () => 1, isInternalTopic: () => false,
  });
  const source = { topic: 'orders', partition: 0, offset: 7n, leaderEpoch: 1, timestamp: 15n,
    key: Buffer.from('id'), value: Buffer.from('new'), headers: [] };
  const metrics = [];
  const taskMetrics = {
    taskIdForBranch: () => '0_0',
    recordSourceNodeProcess: (...args) => metrics.push(args),
    recordTaskRecordLateness() {},
    measureTaskRecord: (_thread, _ids, run) => run((_id, process) => process()),
  };
  const branches = topology.branches.filter(({ sourceTopics }) => sourceTopics.includes('orders'));
  await executor.processSourceBranches({
    source, sourceBranches: new Set(branches), context: {}, threadIndex: 0, assignment,
    isBranchTaskActive: () => true, taskMetrics, outputBatches,
  });
  const values = (topic) => outputBatches.get(topic).messages.map(({ value }) => Buffer.from(value).toString());
  assert.deepEqual(values('upper'), ['NEW', 'TICK']);
  assert.deepEqual(values('suffix'), ['new!', 'tick!']);
  assert.equal(processed, 1);
  assert.equal(metrics.length, 1);
  assert.ok(advanced.some(([kind, offset]) => kind === 'processor' && offset === 7n));

  const result = { operation: bindings[0].operation, partition: 0, timestampMs: 25n,
    records: [{ key: 'fallback', value: 'fallback', timestamp: 25n, headers: [] }] };
  await executor.processPunctuationResult(result, outputBatches, 0);
  assert.deepEqual(values('upper'), ['NEW', 'TICK', 'FALLBACK']);
  assert.deepEqual(values('suffix'), ['new!', 'tick!', 'fallback!']);
  await executor.processPunctuationResult({ ...result, records: [] }, outputBatches, 0);
  await executor.processPunctuationResult({ ...result, operation: {} }, outputBatches, 0);
  assert.equal(outputBatches.has('other-output'), false);
});

function createExecutor(t, topology, globalStoreRuntime = {}) {
  const stateValues = new Map();
  const processorRuntime = new KafkaStreamsProcessorRuntime('app', stateValues, [], undefined, {},
    '/tmp', {}, globalStoreRuntime, () => true, { recordTaskPunctuation() {} });
  t.after(() => processorRuntime.close());
  const advanced = [];
  const executor = new KafkaStreamsTopologyExecutor({
    applicationId: 'app', topology, stateValues, processorRuntime, globalStoreRuntime,
    stateStorePositionTracker: { advance: (operation, source) => advanced.push([operation.kind, source.topic]) },
    windowJoinProcessor: new KafkaStreamsWindowJoinProcessor(),
    repartitionTopics: topology.repartitionTopics, repartitionPartitionCounts: new Map(),
    physicalTopicName: (name) => name, sinkPartitionCount: async () => 1, isInternalTopic: () => false,
  });
  const offsets = new Map();
  const assignment = [];
  const taskMetrics = {
    taskIdForBranch: () => '0_0', recordSourceNodeProcess() {}, recordTaskRecordLateness() {},
    measureTaskRecord: (_thread, _ids, run) => run((_id, process) => process()),
  };
  const process = async (topic, key, value, timestamp) => {
    const offset = offsets.get(topic) ?? 0n;
    offsets.set(topic, offset + 1n);
    const source = { topic, partition: 0, offset, leaderEpoch: 1, timestamp,
      key: key === null ? null : Buffer.from(key), value: value === null ? null : Buffer.from(value), headers: [] };
    const context = { topic, partition: 0, offset, leaderEpoch: 1 };
    const sourceBranches = new Set(topology.branches.filter(({ sourceTopics }) => sourceTopics.includes(topic)));
    const outputBatches = new Map();
    await executor.processSourceBranches({ source, sourceBranches, context, threadIndex: 0, assignment,
      isBranchTaskActive: () => true, taskMetrics, outputBatches });
    return outputBatches;
  };
  return { process, stateValues, advanced };
}

function outputValues(batches, topic) {
  return (batches.get(topic)?.messages ?? []).map(({ value }) => value === null ? null : Buffer.from(value).toString());
}

test('state-only tables update their changelog and shared aggregate branches update once', async (t) => {
  const builder = new KafkaStreamsBuilder();
  const strings = { keySerde: serde, valueSerde: serde };
  builder.stream('state-only', strings).groupByKey().count({ storeName: 'state-only-counts' });
  const shared = builder.stream('shared', strings).groupByKey().count({ storeName: 'shared-counts' });
  shared.toStream().to('first');
  shared.toStream().to('second');
  const { process, stateValues } = createExecutor(t, configureKafkaStreamsStateStores(builder.build(), 'DEFAULT'));

  const first = await process('state-only', 'key', 'value', 1n);
  const second = await process('state-only', 'key', 'value', 2n);
  assert.ok(first.has('app-state-only-counts-changelog'));
  assert.ok(second.has('app-state-only-counts-changelog'));
  assert.equal([...stateValues.get('state-only-counts').get(0).values()][0].value, 2n);

  const outputs = await process('shared', 'key', 'value', 3n);
  assert.equal(kafkaStreamsLongSerde.deserialize(outputs.get('first').messages[0].value), 1n);
  assert.equal(kafkaStreamsLongSerde.deserialize(outputs.get('second').messages[0].value), 1n);
  assert.equal(outputs.get('app-shared-counts-changelog').messages.length, 1);
  const next = await process('shared', 'key', 'value', 4n);
  assert.equal(kafkaStreamsLongSerde.deserialize(next.get('first').messages[0].value), 2n);
  assert.equal(kafkaStreamsLongSerde.deserialize(next.get('second').messages[0].value), 2n);
});

test('suppression forwards the stored key when a later record advances time', async (t) => {
  const builder = new KafkaStreamsBuilder();
  builder.table('orders', { keySerde: serde, valueSerde: serde, storeName: 'orders' })
    .suppress(KafkaStreamsSuppressed.untilTimeLimit(10, KafkaStreamsSuppressionBufferConfig.unbounded()))
    .toStream().to('output');
  const topology = configureKafkaStreamsStateStores(builder.build(), 'DEFAULT');
  const bindings = createKafkaStreamsProcessorBindings(topology, (name) => name);
  const stateValues = new Map();
  for (const { operation } of bindings) {
    for (const store of [...operation.stateStores, ...operation.streamTimeStores]) {
      stateValues.set(store.name, new Map([[0, new Map()]]));
    }
  }
  const runtime = new KafkaStreamsProcessorRuntime('app', stateValues, bindings, undefined, {},
    '/tmp', {}, {}, () => true, { recordTaskPunctuation() {} });
  t.after(() => runtime.close());
  const assignment = [{ topic: 'orders', partition: 0 }];
  const outputBatches = new Map();
  await runtime.syncAssignment(assignment);
  await runtime.initializeAssigned(assignment, outputBatches);
  const executor = new KafkaStreamsTopologyExecutor({
    applicationId: 'app', topology, stateValues, processorRuntime: runtime,
    stateStorePositionTracker: { advance() {} }, globalStoreRuntime: {}, windowJoinProcessor: {},
    repartitionTopics: [], repartitionPartitionCounts: new Map(), physicalTopicName: (name) => name,
    sinkPartitionCount: async () => 1, isInternalTopic: () => false,
  });
  const taskMetrics = {
    taskIdForBranch: () => '0_0', recordSourceNodeProcess() {}, recordTaskRecordLateness() {},
    measureTaskRecord: (_thread, _ids, run) => run((_id, process) => process()),
  };
  for (const [offset, key, timestamp] of [[0n, 'first', 1n], [1n, 'clock', 11n]]) {
    runtime.advanceStreamTime('orders', 0, timestamp, outputBatches);
    await executor.processSourceBranches({
      source: { ...assignment[0], offset, leaderEpoch: 1, timestamp,
        key: Buffer.from(key), value: Buffer.from('value'), headers: [] },
      sourceBranches: new Set(topology.branches.filter(({ sourceTopics }) => sourceTopics.includes('orders'))),
      context: { ...assignment[0], offset, leaderEpoch: 1 },
      threadIndex: 0, assignment, isBranchTaskActive: () => true, taskMetrics, outputBatches,
    });
  }
  const output = outputBatches.get('output').messages;
  assert.deepEqual(output.map(({ key, value }) => [Buffer.from(key).toString(), Buffer.from(value).toString()]),
    [['first', 'value']]);
});

test('deserialization failures can be skipped before any branch processes the record', async () => {
  const failure = new Error('invalid value');
  const valid = { sourceKeySerde: serde, sourceValueSerde: serde };
  const invalid = { sourceKeySerde: serde, sourceValueSerde: { deserialize() { throw failure; } } };
  const source = { topic: 'orders', partition: 0, offset: 1n, leaderEpoch: 0, timestamp: 1n,
    key: Buffer.from('key'), value: Buffer.from('bad'), headers: [] };
  const executor = new KafkaStreamsTopologyExecutor({});
  let processed = false;
  executor.processBranch = async () => {processed = true; return [];};
  const options = { source, sourceBranches: new Set([valid, invalid]), context: null,
    isBranchTaskActive: () => true, onRecordDeserialized: () => {processed = true;} };
  await assert.rejects(executor.processSourceBranches(options), (error) => error === failure);
  await executor.processSourceBranches({ ...options, onDeserializationError: (error, record) => {
    assert.equal(error, failure);
    assert.equal(record, source);
    return 'CONTINUE';
  } });
  assert.equal(processed, false);
  await assert.rejects(executor.processSourceBranches({ ...options, onDeserializationError: () => 'invalid' }),
    /unsupported response/u);
});

test('table and global joins route updates through source branches and sinks', async (t) => {
  const builder = new KafkaStreamsBuilder();
  const strings = { keySerde: serde, valueSerde: serde };
  const left = builder.table('a', strings);
  const right = builder.table('b', strings);
  left.outerJoin(right, (_key, a, b) => `${a ?? '-'}+${b ?? '-'}`, { storeName: 'ab' }).toStream().to('joined');
  const global = builder.globalTable('catalog', { ...strings, storeName: 'catalog-store' });
  builder.stream('events', strings).leftJoin(global, (_key, value) => value,
    (_key, _lookup, value, item) => `${value}:${item ?? '-'}`).to('enriched');
  const topology = builder.build();
  const partition = { topic: 'catalog', partition: 0 };
  let position = 0n;
  const consumer = {
    async partitionsFor() {return [{ partitionIndex: 0 }];}, async assign() {},
    async beginningOffsets() {return [{ ...partition, offset: 0n }];},
    async seek(_partition, offset) {position = offset;}, async endOffsets() {return [{ ...partition, offset: 1n }];},
    async position() {return position;}, pause() {}, resume() {}, async close() {},
    async poll() {
      position = 1n;
      return [{ ...partition, offset: 0n, timestamp: 1n, key: Buffer.from('item'), value: Buffer.from('stock'), headers: [] }];
    },
  };
  const globalStoreRuntime = new KafkaStreamsGlobalStoreRuntime(new Map([['catalog', { consumer: () => consumer }]]),
    topology.globalStores, {}, 'read_committed', new KafkaStreamsRestoreListenerRuntime());
  t.after(() => globalStoreRuntime.close());
  await globalStoreRuntime.prepare(new AbortController().signal);
  const { process, advanced } = createExecutor(t, topology, globalStoreRuntime);
  assert.deepEqual(outputValues(await process('a', 'key', 'A', 2n), 'joined'), ['A+-']);
  assert.deepEqual(outputValues(await process('b', 'key', 'B', 3n), 'joined'), ['A+B']);
  assert.deepEqual(outputValues(await process('b', 'key', null, 4n), 'joined'), ['A+-']);
  assert.deepEqual(outputValues(await process('events', 'event', 'item', 5n), 'enriched'), ['item:stock']);
  assert.deepEqual(outputValues(await process('events', 'event', 'missing', 6n), 'enriched'), ['missing:-']);
  assert.deepEqual(outputValues(await process('events', 'event', null, 7n), 'enriched'), []);
  assert.ok(advanced.some(([kind]) => kind === 'table-table-join'));
  assert.ok(advanced.some(([kind]) => kind === 'global-table-join'));
});

test('window joins and aggregates emit records and changelogs through the executor', async (t) => {
  const builder = new KafkaStreamsBuilder();
  const strings = { keySerde: serde, valueSerde: serde };
  const left = builder.stream('left', strings);
  const right = builder.stream('right', strings);
  left.join(right, (_key, a, b) => `${a}:${b}`, KafkaStreamsJoinWindows.ofTimeDifferenceWithNoGrace(10),
    { storeName: 'pairs', valueSerde: serde }).to('pairs-out');
  builder.stream('counts', strings).groupByKey().count({ storeName: 'counts', valueSerde: kafkaStreamsLongSerde })
    .toStream().to('counts-out');
  builder.stream('windows', strings).groupByKey().windowedBy(KafkaStreamsTimeWindows.ofSizeWithNoGrace(10))
    .count({ storeName: 'windows' }).toStream().to('windows-out');
  const { process, advanced } = createExecutor(t, builder.build());
  assert.deepEqual(outputValues(await process('left', 'key', 'L', 10n), 'pairs-out'), []);
  const joined = await process('right', 'key', 'R', 20n);
  assert.deepEqual(outputValues(joined, 'pairs-out'), ['L:R']);
  assert.ok([...joined.keys()].some((topic) => topic.endsWith('-changelog')));
  for (const timestamp of [1n, 2n]) {
    const batches = await process('counts', 'key', 'value', timestamp);
    const [message] = batches.get('counts-out').messages;
    assert.equal(kafkaStreamsLongSerde.deserialize(message.value), timestamp);
    assert.ok(batches.has('app-counts-changelog'));
  }
  const first = await process('windows', 'key', 'value', 1n);
  const second = await process('windows', 'key', 'value', 2n);
  const next = await process('windows', 'key', 'value', 11n);
  assert.equal(kafkaStreamsLongSerde.deserialize(first.get('windows-out').messages[0].value), 1n);
  assert.equal(kafkaStreamsLongSerde.deserialize(second.get('windows-out').messages[0].value), 2n);
  assert.equal(kafkaStreamsLongSerde.deserialize(next.get('windows-out').messages[0].value), 1n);
  for (const kind of ['stream-stream-join', 'aggregate', 'windowed-aggregate']) {
    assert.ok(advanced.some(([recorded]) => recorded === kind), kind);
  }
});
