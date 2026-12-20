import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import { createKafkaStreamsSubtopologyMapping } from '../dist/streams/streams-group-runtime.js';
import { KafkaStreamsMetricsRegistry } from '../dist/streams/streams-metrics.js';
import { KafkaStreamsTaskMetricsRuntime } from '../dist/streams/streams-task-metrics-runtime.js';

function fixture() {
  const builder = new KafkaStreamsBuilder();
  const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
  builder.stream('orders', serdes).to('out');
  builder.stream('payments', serdes).to('paid');
  const topology = builder.build();
  const mapping = createKafkaStreamsSubtopologyMapping(topology);
  const events = [];
  const registry = new KafkaStreamsMetricsRegistry({ 'metrics.recording.level': 'DEBUG' }, (event) => events.push(event));
  const state = { consumers: [], membership: undefined, classic: undefined };
  const runtime = new KafkaStreamsTaskMetricsRuntime({
    registry, clientId: 'client', topology, mapping, topicPatternBranches: [],
    internalPhysicalTopicNames: new Set(), getConsumers: () => state.consumers,
    getMembership: () => state.membership, getClassicMembership: () => state.classic,
    physicalTopicName: (name) => name,
  });
  return { runtime, topology, registry, events, state };
}

test('task metrics track assignments, processing, lateness and restoration', async () => {
  const { runtime, topology, events, state } = fixture();
  assert.equal(runtime.taskIdForBranch(topology.branches[0], 3), '0_3');
  assert.throws(() => runtime.taskIdForBranch({}, 0), /missing its subtopology/u);
  runtime.syncAssignments();
  state.consumers = [{ assignment: [{ topic: 'orders', partition: 0 }, { topic: 'payments', partition: 0 }] }];
  runtime.syncAssignments();
  runtime.beginRecordBatch(0, [['0_0', '0_0'], ['0_0', '1_0']]);
  await runtime.measureProcessBatch(0, async () => {
    await assert.rejects(runtime.measureProcessBatch(0, async () => {}), /already measuring/u);
    const value = await runtime.measureTaskRecord(0, ['0_0', '1_0'], async (measure) => {
      await measure('0_0', async () => runtime.recordSourceNodeProcess(0, '0_0'));
      await measure('1_0', async () => runtime.recordSourceNodeProcess(0, '1_0'));
      return 'done';
    });
    assert.equal(value, 'done');
  });
  await runtime.measureTaskRecord(0, ['0_0'], async (measure) => measure('0_0', async () => {}));
  runtime.recordTaskPunctuation(0, '0_0', 1000);
  runtime.recordTaskRecordLateness(0, '0_0', 20n, 20n);
  runtime.recordTaskRecordLateness(0, '0_0', 15n, 12n);
  runtime.recordTaskRestoration('0_0', 3n);
  runtime.recordTaskRestoreOffsetProgress('0_0', 4n);
  assert.ok(events.some(({ metricName, value }) => metricName.name === 'record-lateness-max' && value === 8));
  assert.ok(events.some(({ metricName }) => metricName.name === 'active-process-ratio'));
  state.consumers = [];
  runtime.syncAssignments();
  state.consumers = [{ assignment: [] }, { assignment: [] }];
  state.membership = { activeTasks: new Set(['0_1']), standbyTasks: new Set(['0_2']), warmupTasks: new Set(['1_3']) };
  runtime.syncAssignments();
  runtime.recordTaskUpdate('0_2', 2n);
  runtime.recordTaskUpdate('1_3', 1n);
  runtime.recordTaskPunctuation(1, '0_1', 0);
  state.membership = undefined;
  state.classic = { activeTasksForThread: (thread) => thread === 0 ? ['0_0'] : [],
    standbyTasksForThread: (thread) => thread === 1 ? ['0_1'] : [] };
  runtime.syncAssignments();
  runtime.recordTaskUpdate('0_1', 1n);
  runtime.setThreadState(0, 'DEAD');
  runtime.setThreadState(1, 'DEAD');
  assert.throws(() => runtime.recordTaskRestoration('0_0', 1n), /not registered/u);
  assert.throws(() => runtime.recordTaskUpdate('0_1', 1n), /not registered/u);
});

test('task metrics reject unknown tasks and invalid measurements', async () => {
  const { runtime, state } = fixture();
  assert.throws(() => runtime.syncThreadTasks(-1, []), /thread index/u);
  assert.throws(() => runtime.syncThreadTasks(0, ['9_0']), /no source processor node/u);
  state.consumers = [{ assignment: [{ topic: 'orders', partition: 0 }] }];
  runtime.syncAssignments();
  for (const count of [-1n, BigInt(Number.MAX_SAFE_INTEGER) + 1n]) {
    assert.throws(() => runtime.recordTaskRestoration('0_0', count), /exceeds metric precision/u);
    assert.throws(() => runtime.recordTaskUpdate('0_0', count), /exceeds metric precision/u);
  }
  assert.throws(() => runtime.recordTaskRestoreOffsetProgress('0_0', 10n ** 400n), /exceeds metric range/u);
  assert.throws(() => runtime.recordTaskRestoreOffsetProgress('missing', 1n), /not registered/u);
  assert.throws(() => runtime.recordTaskUpdate('missing', 1n), /not registered/u);
  assert.throws(() => runtime.recordSourceNodeProcess(0, 'missing'), /not registered/u);
  assert.throws(() => runtime.recordTaskPunctuation(0, '0_0', -1), /non-negative safe integer/u);
  assert.throws(() => runtime.recordTaskPunctuation(0, 'missing', 1), /not registered/u);
  assert.throws(() => runtime.recordTaskRecordLateness(0, 'missing', 0n, 0n), /not registered/u);
  assert.throws(() => runtime.beginRecordBatch(0, [['missing']]), /not registered/u);
  await assert.rejects(runtime.measureTaskRecord(0, ['0_0'], async (measure) => measure('missing', async () => {})),
    /not part of the current source record/u);
  await assert.rejects(runtime.measureTaskRecord(0, ['0_0'], async () => {}), /buffer count would become negative/u);
});

test('task metrics report an assignment removed during processing', async () => {
  const { runtime, state } = fixture();
  state.consumers = [{ assignment: [{ topic: 'orders', partition: 0 }] }];
  runtime.syncAssignments();
  runtime.beginRecordBatch(0, [['0_0']]);

  let finish;
  const processing = runtime.measureTaskRecord(0, ['0_0'], async (measure) => {
    await measure('0_0', () => new Promise((resolve) => {finish = resolve;}));
  });
  state.consumers = [{ assignment: [] }];
  runtime.syncAssignments();
  finish();

  await assert.rejects(processing, /task 0_0 metrics are not registered on thread 1/u);
});
