import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { kafkaStreamsStringSerde as serde } from '../dist/streams/serde.js';
import { timestampedValue } from '../dist/streams/streams-runtime-utils.js';
import {
  kafkaStreamsLocalStateStoreSnapshotPath, restoreKafkaStreamsLocalStateStorePartitions,
} from '../dist/streams/streams-local-state-store.js';
import { KafkaStreamsRestoreListenerRuntime } from '../dist/streams/streams-restore-listener-runtime.js';
import {
  prepareKafkaStreamsStateStoreRestoreWithLogging, refreshKafkaStreamsInactiveTaskState,
  restoreKafkaStreamsStateStoreWithLogging,
} from '../dist/streams/streams-task-restoration-runtime.js';

test('restoration reports missing consumers and invalid in-memory checkpoints', async () => {
  const events = [];
  const stateStore = { name: 'counts', keySerde: serde, valueSerde: serde };
  const options = {
    stateStore, topicIds: new Map(), applicationId: 'app', stateDirectory: '/unused',
    partitions: [{ topic: 'app-counts-changelog', partition: 0 }], signal: new AbortController().signal,
    onLog: (event) => events.push(event), resumeState: new Map([[0, { nextOffset: 4n, values: new Map() }]]),
  };
  await assert.rejects(prepareKafkaStreamsStateStoreRestoreWithLogging(options), /consumer is not available/u);
  await assert.rejects(restoreKafkaStreamsStateStoreWithLogging(options), /consumer is not available/u);
  options.consumer = {
    endOffsets: async () => [{ ...options.partitions[0], offset: 3n }],
    beginningOffsets: async () => [{ ...options.partitions[0], offset: 1n }],
  };
  const plan = await prepareKafkaStreamsStateStoreRestoreWithLogging(options);
  assert.deepEqual(plan.restoreFromBeginning, options.partitions);
  assert.equal(plan.startOffsets.get(0), 1n);
  assert.equal(events[0].level, 'warn');
  assert.match(events[0].message, /ahead of the changelog/u);
  options.resumeState.get(0).nextOffset = 0n;
  await prepareKafkaStreamsStateStoreRestoreWithLogging(options);
  assert.match(events[1].message, /behind the retained changelog/u);
});

test('inactive tasks resume and update their own changelog partitions', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-inactive-tasks-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const branch = {};
  const stateStore = { name: 'counts', sourceTopic: 'orders', keySerde: serde, valueSerde: serde };
  const topic = 'app-counts-changelog';
  const positions = new Map();
  const actions = [];
  const updates = [];
  const logs = [];
  const listeners = new KafkaStreamsRestoreListenerRuntime();
  listeners.setStandbyUpdateListener({
    onUpdateStart: (part, store, offset) => actions.push(['start', part.partition, store, offset]),
    onBatchLoaded: (part, store, task, end, count, target) => actions.push(['batch', part.partition, task.toString(), end, count, target]),
    onUpdateSuspended() {},
  });
  const consumer = {
    endOffsets: async (parts) => parts.map((part) => ({ ...part, offset: part.partition === 1 ? 2n : 1n })),
    beginningOffsets: async (parts) => parts.map((part) => ({ ...part, offset: 0n })),
    assign: async (parts) => actions.push(['assign', parts.map(({ partition }) => partition)]),
    seek: async ({ partition }, offset) => positions.set(partition, offset),
    seekToBeginning: async (parts) => parts.forEach(({ partition }) => positions.set(partition, 0n)),
    position: async ({ partition }) => positions.get(partition),
    poll: async () => {
      positions.set(1, 2n);
      positions.set(2, 1n);
      return [
        { topic, partition: 1, offset: 1n, key: Buffer.from('a'), value: timestampedValue(Buffer.from('new'), 9n), headers: [] },
        { topic, partition: 2, offset: 0n, key: Buffer.from('b'), value: timestampedValue(Buffer.from('other'), 10n), headers: [] },
      ];
    },
  };
  const options = {
    applicationId: 'app', stateDirectory: directory, stateStores: [
      stateStore, { ...stateStore, name: 'unlogged', loggingEnabled: false }, { ...stateStore, name: 'unassigned' },
    ],
    topology: { branches: [branch] }, mapping: { branchIds: [0] },
    stateStoreSourceBranches: new Map([['counts', [branch]], ['unlogged', [branch]], ['unassigned', []]]),
    membership: { standbyTasks: new Set(['0_1']), warmupTasks: new Set(['0_2']), assignedTaskIds: new Set() },
    stateStoreChangelogOffsets: new Map([['counts', new Map([[1, 1n]])]]),
    stateStoreSnapshotOffsets: new Map(),
    stateValues: new Map([['counts', new Map([[1, new Map([['61', { value: 'old', timestamp: 1n }]])]])]]),
    topicIds: new Map(), consumer, restoreListeners: listeners, onLog: (event) => logs.push(event),
    physicalTopicName: (name) => name, onTaskUpdateBatch: (id, count) => updates.push([id, count]),
  };
  const signal = new AbortController().signal;
  await refreshKafkaStreamsInactiveTaskState({ ...options, membership: undefined }, signal);
  await refreshKafkaStreamsInactiveTaskState({ ...options, membership: { standbyTasks: new Set(), warmupTasks: new Set() } }, signal);
  await refreshKafkaStreamsInactiveTaskState(options, signal);
  assert.deepEqual(logs, []);
  assert.deepEqual(updates, [['0_1', 1n], ['0_2', 1n]]);
  assert.deepEqual(options.stateStoreChangelogOffsets.get('counts'), new Map([[1, 2n], [2, 1n]]));
  assert.deepEqual(options.stateStoreSnapshotOffsets.get('counts'), new Map([[1, 2n], [2, 1n]]));
  assert.equal(options.stateValues.get('counts').get(1).get('61').value, 'new');
  assert.equal(options.stateValues.get('counts').get(2).get('62').value, 'other');
  assert.deepEqual(actions.filter(([kind]) => kind === 'batch').map((entry) => entry.slice(1)),
    [[1, '0_1', 1n, 1n, 2n], [2, '0_2', 0n, 1n, 1n]]);
});

test('active and standby tasks restore from the changelog when local snapshots fail', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-restore-fallback-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const standby of [false, true]) {
    const stateDirectory = join(root, standby ? 'standby' : 'active');
    const stateStore = { name: 'counts', sourceTopic: 'orders', keySerde: serde,
      valueSerde: { ...serde, serialize: () => null } };
    const path = kafkaStreamsLocalStateStoreSnapshotPath(stateDirectory, 'app', 'counts', 0);
    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, '{');
    const topic = 'app-counts-changelog';
    const partition = { topic, partition: 0 };
    let position = 0n;
    const consumer = {
      async endOffsets() { return [{ ...partition, offset: 1n }]; },
      async beginningOffsets() { return [{ ...partition, offset: 0n }]; },
      async assign() {},
      async seekToBeginning() { position = 0n; },
      async seek(_partition, offset) { position = offset; },
      async position() { return position; },
      async poll() {
        position = 1n;
        return [{ ...partition, offset: 0n, key: Buffer.from('a'),
          value: timestampedValue(Buffer.from('value'), 5n), headers: [] }];
      },
    };
    const branch = {};
    const logs = [];
    const options = {
      applicationId: 'app', stateDirectory, stateStore, stateStores: [stateStore], partitions: [partition],
      topology: { branches: [branch] }, mapping: { branchIds: [0] },
      stateStoreSourceBranches: new Map([['counts', [branch]]]),
      membership: { standbyTasks: new Set(['0_0']), warmupTasks: new Set(), assignedTaskIds: new Set() },
      stateValues: new Map(), stateStoreChangelogOffsets: new Map(), stateStoreSnapshotOffsets: new Map(),
      topicIds: new Map(), consumer, restoreListeners: new KafkaStreamsRestoreListenerRuntime(),
      onLog: (event) => logs.push(event), physicalTopicName: (name) => name, signal: new AbortController().signal,
    };
    if (standby) {
      await refreshKafkaStreamsInactiveTaskState(options, options.signal);
    } else {
      await restoreKafkaStreamsStateStoreWithLogging(options);
    }
    assert.equal(options.stateValues.get('counts').get(0).get('61').value, 'value');
    assert.equal(options.stateStoreChangelogOffsets.get('counts').get(0), 1n);
    assert.equal(logs.length, 2);
    assert.match(logs[0].message, /snapshot JSON is malformed/u);
    assert.match(logs[1].message, /could not write the local snapshot/u);
    assert.match(logs[1].cause.message, /serialized a live snapshot value to null/u);
  }
});

test('cancelled restoration suspends each active partition with its restored count', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-restore-cancel-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const partitions = [0, 1].map((partition) => ({ topic: 'app-counts-changelog', partition }));
  const positions = new Map([[0, 0n], [1, 0n]]);
  const controller = new AbortController();
  const failure = new Error('restore cancelled');
  const events = [];
  const listeners = new KafkaStreamsRestoreListenerRuntime();
  listeners.setStateRestoreListener({
    onRestoreStart: ({ partition }) => events.push(['start', partition]),
    onBatchRestored: ({ partition }, _store, _offset, count) => events.push(['batch', partition, count]),
    onRestoreEnd: ({ partition }) => events.push(['end', partition]),
    onRestoreSuspended: ({ partition }, _store, count) => events.push(['suspend', partition, count]),
  });
  let polls = 0;
  const consumer = {
    endOffsets: async (parts) => parts.map((part) => ({ ...part, offset: 2n })),
    beginningOffsets: async (parts) => parts.map((part) => ({ ...part, offset: 0n })),
    assign: async () => {},
    seekToBeginning: async () => {},
    position: async ({ partition }) => positions.get(partition),
    poll: async () => {
      if (polls++ > 0) {
        controller.abort(failure);
        throw failure;
      }
      positions.set(0, 1n);
      return [{ ...partitions[0], offset: 0n, key: Buffer.from('a'),
        value: timestampedValue(Buffer.from('value'), 1n), headers: [] }];
    },
  };
  await assert.rejects(restoreKafkaStreamsLocalStateStorePartitions({
    consumer, stateDirectory: directory, applicationId: 'app', stateStore: { name: 'counts', keySerde: serde, valueSerde: serde },
    changelogTopicId: null, partitions, signal: controller.signal, restoreListeners: listeners,
    onInvalidSnapshot: () => assert.fail('Unexpected invalid snapshot'),
  }), (error) => error === failure);
  assert.deepEqual(events, [
    ['start', 0], ['start', 1], ['batch', 0, 1n], ['suspend', 0, 1n], ['suspend', 1, 0n],
  ]);
});
