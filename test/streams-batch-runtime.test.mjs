import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaStreams, KafkaStreamsBuilder, kafkaStreamsStringSerde as serde } from '../dist/streams/index.js';

const assignment = [{ topic: 'orders', partition: 0 }];
const record = (offset, key) => ({
  topic: 'orders', partition: 0, offset, leaderEpoch: 2, timestamp: 10n + offset,
  key: Buffer.from(key), value: Buffer.from('item'), headers: [],
});

async function createStreams(t, options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'streams-batch-'));
  const builder = new KafkaStreamsBuilder();
  builder.stream('orders', { keySerde: serde, valueSerde: serde })
    .groupByKey().count({ storeName: 'counts' }).toStream().to('output');
  const logs = [];
  const streams = new KafkaStreams(builder.build(), {
    applicationId: 'app', brokers: ['localhost:9092'], stateDir: directory,
    applicationConfig: { 'enable.transactional.statestores': true, 'statestore.uncommitted.max.bytes': 0 },
    onLog: (event) => logs.push(event), ...options,
  });
  streams.sinkPartitionCounts.forTopic = async () => 1;
  t.after(async () => {await streams.close(); await rm(directory, { recursive: true, force: true });});
  streams.processId = 'process';
  streams.clientMetrics.setThreadState(0, 'RUNNING');
  streams.taskMetrics.syncThreadTasks(0, streams.topology.branches.map((branch) =>
    streams.taskMetrics.taskIdForBranch(branch, 0)));
  streams.stateValues.set('counts', new Map([[0, new Map()]]));
  await streams.processorRuntime.syncAssignment(assignment);
  return { streams, logs };
}

test('Streams commits each state-store segment and continues when a snapshot fails', async (t) => {
  const { streams, logs } = await createStreams(t);
  const events = [];
  let changelogOffset = 0n;
  const failure = new Error('snapshot unavailable');
  streams.producerClients[0].send = async ({ topic, messages }) => {
    events.push(['send', topic, messages.length]);
    if (topic === 'app-counts-changelog') {
      return [{ partition: 0, baseOffset: changelogOffset++ }];
    }
    return [{ partition: 0, baseOffset: 0n }];
  };
  streams.stateRestoreConsumer.endOffsets = async (partitions) => {
    if (changelogOffset === 1n) {throw failure;}
    return partitions.map((partition) => ({ ...partition, offset: changelogOffset }));
  };
  const consumer = { async commit(offsets) {events.push(['commit', offsets.map(({ offset }) => offset)]);} };
  await streams.processBatch([record(0n, 'a'), record(1n, 'a')], consumer, 0, assignment);
  assert.deepEqual(events.filter(([kind]) => kind === 'commit'), [['commit', [1n]], ['commit', [2n]]]);
  assert.deepEqual(events.filter(([kind, topic]) => kind === 'send' && topic === 'app-counts-changelog'),
    [['send', 'app-counts-changelog', 1], ['send', 'app-counts-changelog', 1]]);
  assert.equal(logs.filter(({ cause }) => cause === failure).length, 1);
  assert.match(logs.find(({ cause }) => cause === failure).message, /local state-store snapshots/u);
  const values = streams.committedStateValues.get('counts').get(0);
  assert.equal([...values.values()][0].value, 2n);
});

test('Streams commits processor initialization writes before processing records', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'streams-init-writes-'));
  const builder = new KafkaStreamsBuilder();
  const events = [];
  builder.stream('orders', {keySerde: serde, valueSerde: serde}).process(() => {
    let store;
    return {
      init(ctx) {
        store = ctx.getStateStore('lookup');
        store.put('seed', 'ready');
      },
      process() {
        events.push('process');
        assert.equal(store.get('seed'), 'ready');
        assert.equal(streams.committedStateValues.get('lookup').get(0).size, 1);
        store.put('item', 'processed');
      },
    };
  }, {keySerde: serde, valueSerde: serde, stateStores: [{name: 'lookup', keySerde: serde, valueSerde: serde}]}).to('output');
  const streams = new KafkaStreams(builder.build(), {
    applicationId: 'init-writes', brokers: ['localhost:9092'], stateDir: directory,
    applicationConfig: {'enable.transactional.statestores': true, 'statestore.uncommitted.max.bytes': 0},
  });
  t.after(async () => {await streams.close(); await rm(directory, {recursive: true, force: true});});
  streams.processId = 'process';
  streams.clientMetrics.setThreadState(0, 'RUNNING');
  streams.taskMetrics.syncThreadTasks(0, streams.topology.branches.map((branch) =>
    streams.taskMetrics.taskIdForBranch(branch, 0)));
  streams.stateValues.set('lookup', new Map([[0, new Map()]]));
  await streams.processorRuntime.syncAssignment(assignment);
  let changelogOffset = 0n;
  streams.producerClients[0].send = async ({topic, messages}) => {
    events.push(['send', topic, messages.length]);
    return [{partition: 0, baseOffset: changelogOffset++}];
  };
  streams.stateRestoreConsumer.endOffsets = async (partitions) =>
    partitions.map((partition) => ({...partition, offset: changelogOffset}));
  await streams.processBatch([record(0n, 'a')], {
    async commit(offsets) {events.push(['commit', offsets.map(({offset}) => offset)]);},
  }, 0, assignment);
  assert.deepEqual(events, [
    ['send', 'init-writes-lookup-changelog', 1], 'process',
    ['send', 'init-writes-lookup-changelog', 1], ['commit', [1n]],
  ]);
  assert.equal(streams.committedStateValues.get('lookup').get(0).size, 2);
});

test('Streams aborts a failed transaction and retries from committed state', async (t) => {
  const { streams } = await createStreams(t, { processingGuarantee: 'exactly_once_v2' });
  const events = [];
  const failure = new Error('offset commit unavailable');
  let fail = true;
  let changelogOffset = 0n;
  const producer = {
    beginTransaction() {events.push('begin');},
    async send({ topic }) {
      events.push(`send ${topic}`);
      return [{ partition: 0, baseOffset: topic === 'app-counts-changelog' ? changelogOffset : 0n }];
    },
    async sendOffsetsToTransaction(_group, offsets, metadata) {
      events.push(['offsets', offsets[0].offset, metadata]);
      if (fail) {throw failure;}
    },
    async commitTransaction() {events.push('commit'); changelogOffset++;},
    async abortTransaction() {events.push('abort');},
    async disconnectAsync() {},
  };
  streams.processId = 'process';
  streams.transactionClients.set(0, { id: 'app-process-1', client: producer, active: false });
  streams.stateRestoreConsumer.endOffsets = async (partitions) =>
    partitions.map((partition) => ({ ...partition, offset: changelogOffset }));
  const consumer = { groupMetadata: () => 'group' };
  await assert.rejects(streams.processBatch([record(0n, 'a')], consumer, 0, assignment),
    (cause) => cause === failure || cause.cause === failure);
  assert.equal(events.at(-1), 'abort');
  assert.equal(streams.transactionClients.get(0).active, false);
  assert.equal(streams.committedStateValues.get('counts')?.get(0)?.size ?? 0, 0);
  fail = false;
  await streams.processBatch([record(0n, 'a')], consumer, 0, assignment);
  const values = streams.committedStateValues.get('counts').get(0);
  assert.equal([...values.values()][0].value, 1n);
  assert.ok(events.includes('commit'));
});

test('Streams routes wall-clock punctuation through downstream operations', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'streams-wall-clock-'));
  const builder = new KafkaStreamsBuilder();
  const serdes = {keySerde: serde, valueSerde: serde};
  builder.stream('orders', serdes).process(() => {
    let context;
    return {
      init(ctx) {
        context = ctx;
        ctx.schedule(0n, 1n, 'wall_clock_time', (timestamp) => {
          ctx.forward({key: 'tick', value: 'tick', timestamp});
        });
      },
      process(record) {context.forward(record);},
    };
  }, serdes).mapValues((value) => value.toUpperCase()).to('output');
  const streams = new KafkaStreams(builder.build(), {
    applicationId: 'wall-clock', brokers: ['localhost:9092'], stateDir: directory,
  });
  t.after(async () => {await streams.close(); await rm(directory, {recursive: true, force: true});});
  streams.sinkPartitionCounts.forTopic = async () => 1;
  streams.processId = 'process';
  streams.clientMetrics.setThreadState(0, 'RUNNING');
  streams.taskMetrics.syncThreadTasks(0, streams.topology.branches.map((branch) =>
    streams.taskMetrics.taskIdForBranch(branch, 0)));
  await streams.processorRuntime.syncAssignment(assignment);
  const sent = [];
  streams.producerClients[0].send = async ({topic, messages}) => {
    sent.push([topic, ...messages.map(({value}) => Buffer.from(value).toString())]);
    return [{partition: 0, baseOffset: 0n}];
  };
  const commits = [];
  await streams.processBatch([record(0n, 'a')], {async commit(offsets) {commits.push(offsets[0].offset);}}, 0, assignment);
  assert.deepEqual(sent, [['output', 'ITEM', 'TICK']]);
  assert.deepEqual(commits, [1n]);
});
