import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde as serde } from '../dist/streams/index.js';
import { createKafkaStreamsProcessorBindings, KafkaStreamsProcessorRuntime } from '../dist/streams/streams-processor-runtime.js';
import { KafkaStreamsTopologyExecutor } from '../dist/streams/streams-topology-executor.js';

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
