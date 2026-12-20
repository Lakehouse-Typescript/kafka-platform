import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsAssignedStateRuntime } from '../dist/streams/streams-assigned-state-runtime.js';

test('pattern-only assignments prepare state once per distinct assignment', async () => {
  const consumer = { assignment: [
    { topic: 'orders-b', partition: 0 },
    { topic: 'orders-a', partition: 1 },
  ] };
  const events = [];
  const signal = new AbortController().signal;
  const runtime = new KafkaStreamsAssignedStateRuntime({
    stateStores: [],
    sourceTopicPatterns: ['orders-.*'],
    consumer,
    getMembership: () => undefined,
    taskOffsetRuntimeOptions: () => ({}),
    isPaused: () => false,
    positionTracker: { clearQueryablePartitions: () => events.push('clear') },
    prepareStateStores: async (receivedSignal) => {
      assert.equal(receivedSignal, signal);
      events.push('prepare');
    },
  });

  await runtime.restore(signal);
  consumer.assignment.reverse();
  await runtime.restore(signal);
  assert.deepEqual(events, ['clear', 'prepare']);

  consumer.assignment.push({ topic: 'orders-a', partition: 2 });
  await runtime.restore(signal);
  runtime.discardUncommittedState();
  await runtime.restore(signal);
  assert.deepEqual(events, ['clear', 'prepare', 'clear', 'prepare', 'clear', 'prepare']);
});

test('unlogged source stores retain state while a group temporarily has no assignment', async () => {
  const consumer = {
    assignment: [{ topic: 'orders', partition: 0 }, { topic: 'orders', partition: 2 }],
    committed: async (partitions) => partitions.map((partition) => ({ ...partition, offset: 0n })),
  };
  const membership = { activeTasks: new Set(['0_0', '0_2']), standbyTasks: new Set(), warmupTasks: new Set() };
  const stateValues = new Map([['local', new Map([[0, new Map([['61', { value: 'saved' }]])]])]]);
  const queryable = [];
  const taskOptions = {
    stateStores: [{ name: 'local', sourceTopic: 'orders', loggingEnabled: false }],
    stateStoreSourceBranches: new Map(), membership, topology: { branches: [] }, mapping: { branchIds: [] },
    physicalTopicName: (topic) => topic,
  };
  const runtime = new KafkaStreamsAssignedStateRuntime({
    ...taskOptions, consumer, sourceTopicPatterns: [], getMembership: () => membership,
    taskOffsetRuntimeOptions: () => taskOptions, isPaused: () => false, stateValues,
    stateStoreChangelogOffsets: new Map(), stateStoreSnapshotOffsets: new Map(),
    isStateStorePartitionAssigned: () => true, inputPartitionsForStateStore: () => [],
    physicalTopicName: (topic) => topic, prepareStateStores: async () => {},
    windowJoinProcessor: { reset() {} }, restoreListeners: { suspendStandbyUpdates() {} },
    positionTracker: {
      clearQueryablePartitions() {}, initializeStore() {},
      setQueryablePartitions: (name, active, standby) => queryable.push([name, active, standby]),
    },
  });
  const signal = new AbortController().signal;
  await runtime.restore(signal);
  assert.deepEqual(queryable.at(-1), ['local', [0, 2], []]);
  runtime.discardUncommittedState();
  const assignment = consumer.assignment;
  consumer.assignment = [];
  await runtime.restore(signal);
  consumer.assignment = assignment;
  await runtime.restore(signal);
  assert.equal(stateValues.get('local').get(0).get('61').value, 'saved');
  assert.deepEqual(queryable.at(-1), ['local', [0, 2], []]);
});
