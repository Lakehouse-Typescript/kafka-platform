import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import {
  KafkaStreams, KafkaStreamsBuilder, KeyQuery, StateQueryRequest, kafkaStreamsStringSerde,
} from '../dist/streams/index.js';
import {
  disconnectKafkaStreamsClients, readKafkaStreamsClientInstanceIds,
} from '../dist/streams/streams-client-runtime.js';
import { KafkaStreamsApplicationShutdownError } from '../dist/streams/streams-errors.js';
import { claimKafkaStreamsStateDirectory, releaseKafkaStreamsStateDirectory } from '../dist/streams/streams-state-directory-runtime.js';

test('Streams validates store access and closes an unstarted application', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-lifecycle-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const builder = new KafkaStreamsBuilder();
  const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
  builder.stream('orders', serdes).toTable({ storeName: 'headers' }).toStream().to('output');
  builder.stream('customers', serdes).process(() => ({ process() {} }), {
    stateStores: [{ name: 'customers', ...serdes, storeFormat: 'TIMESTAMPED' }],
  }).to('output');
  const streams = new KafkaStreams(builder.build(), {
    applicationId: 'lifecycle', brokers: ['127.0.0.1:1'], stateDir: root,
    applicationConfig: { 'dsl.store.format': 'HEADERS' },
  });
  const transitions = [];
  streams.setStateListener((next, previous) => transitions.push([previous, next]));
  assert.equal(streams.state, 'created');
  assert.equal(streams.guarantee, 'at_least_once');
  assert.throws(() => streams.waitUntilReady(), /before waiting/u);
  assert.throws(() => streams.setStateListener(null), KafkaProtocolError);
  assert.throws(() => streams.setUncaughtExceptionHandler(null), KafkaProtocolError);
  assert.throws(() => streams.setGlobalStateRestoreListener({}), KafkaProtocolError);
  assert.throws(() => streams.setStandbyUpdateListener({}), KafkaProtocolError);
  assert.throws(() => streams.store('missing'), /does not exist/u);
  assert.throws(() => streams.store('customers', null), /property record/u);
  assert.throws(() => streams.store('customers', { isolationLevel: 'invalid' }), /isolationLevel/u);
  assert.throws(() => streams.storeWithHeaders('missing'), /does not exist/u);
  assert.throws(() => streams.storeWithHeaders('customers'), /not headers-aware/u);
  const headers = streams.storeWithHeaders('headers');
  assert.throws(() => headers.get('a'), /not available/u);
  assert.throws(() => streams.query(StateQueryRequest.inStore('customers').withQuery(KeyQuery.withKey('a'))), /running/u);
  assert.equal((await streams.allLocalStorePartitionLags()).size, 0);
  assert.equal(await streams.addStreamThread(), undefined);
  assert.equal(await streams.removeStreamThread(10), undefined);
  await assert.rejects(streams.removeStreamThread(-1), KafkaProtocolError);
  await assert.rejects(streams.clientInstanceIds(), /before client instance IDs/u);
  for (const options of [null, [], -1, 0x8000_0000, { groupMembershipOperation: 'invalid' }]) {
    await assert.rejects(streams.close(options), KafkaProtocolError);
  }
  assert.equal(await streams.close({ timeoutMs: 100 }), true);
  assert.equal(streams.state, 'stopped');
  assert.deepEqual(transitions, [['created', 'stopped']]);
  assert.throws(() => streams.run(), /only run once/u);
  assert.throws(() => streams.setStateListener(() => {}), /before run/u);
  assert.throws(() => streams.setGlobalStateRestoreListener({}), /before run/u);
  await assert.rejects(streams.clientInstanceIds(), /after shutdown/u);
  await streams.close();
});

test('Streams collects client IDs by role and omits unavailable IDs', async () => {
  const calls = [];
  const client = (id) => ({ telemetry: { async clientInstanceId(timeout) {calls.push([id, timeout]); return id;} } });
  const options = {
    state: 'running', clientId: 'app', timeoutMs: 100, processingGuarantee: 'at_least_once',
    client: client('admin'), workerClients: [client('worker'), client(null)], producerClients: [client('producer')],
    globalStoreClients: new Map([['global', client('global')]]), stateRestoreClient: client('restore'),
    transactionClients: new Map([[1, { client: client('transaction') }]]),
  };
  const ids = await readKafkaStreamsClientInstanceIds(options);
  assert.equal(ids.adminInstanceId, 'admin');
  assert.deepEqual([...ids.consumerInstanceIds], [
    ['app-StreamThread-1-consumer', 'worker'], ['app-StateRestoreThread-1-restore-consumer', 'restore'],
    ['app-GlobalThread-1-global-consumer', 'global'],
  ]);
  assert.deepEqual([...ids.producerInstanceIds], [['app-StreamThread-1-producer', 'producer']]);
  assert.ok(calls.every(([, timeout]) => timeout === 100));
  const transactional = await readKafkaStreamsClientInstanceIds({ ...options, processingGuarantee: 'exactly_once_v2' });
  assert.deepEqual([...transactional.producerInstanceIds], [['app-StreamThread-2-producer', 'transaction']]);
  for (const changes of [{ state: 'created' }, { state: 'stopped' }, { timeoutMs: -1 }]) {
    await assert.rejects(readKafkaStreamsClientInstanceIds({ ...options, ...changes }), KafkaProtocolError);
  }
  const slow = { telemetry: { async clientInstanceId() {
    await new Promise((resolve) => setTimeout(resolve, 30));
    return null;
  } } };
  await assert.rejects(readKafkaStreamsClientInstanceIds({ ...options, client: slow, timeoutMs: 1 }), /timed out/u);
});

test('Streams disconnects each client once and reports individual failures', async () => {
  const closed = [];
  const failures = [];
  const first = { async disconnectAsync() {closed.push('first');} };
  const second = { async disconnectAsync() {closed.push('second'); throw new Error('close failed');} };
  await disconnectKafkaStreamsClients([first, second, first], (error) => failures.push(error.message));
  assert.deepEqual(closed, ['first', 'second']);
  assert.deepEqual(failures, ['close failed']);
});

test('Streams preserves the first run or shutdown failure and releases its state directory', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-run-close-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const stage of ['normal', 'abort', 'global', 'application', 'run', 'heartbeat', 'transaction', 'standby', 'close']) {
    const builder = new KafkaStreamsBuilder();
    builder.stream('input', { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde }).to('output');
    const app = `app-${stage}`;
    const streams = new KafkaStreams(builder.build(), { applicationId: app, brokers: ['127.0.0.1:1'], stateDir: root });
    const failure = stage === 'application' ? new KafkaStreamsApplicationShutdownError() : new Error(stage);
    const transitions = [];
    streams.setStateListener((state) => transitions.push(state));
    streams.initializeRun = async () => streams.stateRuntime.transition('running');
    streams.threadRuntime.run = async (controller) => {
      if (stage === 'run') {throw failure;}
      if (stage === 'heartbeat') {streams.streamsGroupHeartbeatTask = Promise.reject(failure);}
      if (stage === 'global') {streams.globalStoreRuntime.failure = failure;}
      if (stage === 'abort' || stage === 'global' || stage === 'application') {
        const reason = stage === 'global' ? new Error('global stopped') : failure;
        controller.abort(reason);
        if (stage !== 'application') {throw reason;}
      }
    };
    if (stage === 'transaction') {
      streams.transactionClients.set(0, { active: true, client: {
        async abortTransaction() {throw failure;}, async disconnectAsync() {},
      } });
    }
    if (stage === 'standby' || stage === 'run') {
      streams.restoreListenerRuntime.suspendAllStandbyUpdates = () => {throw stage === 'run' ? new Error('later') : failure;};
    }
    if (stage === 'close') {
      const close = streams.closeResources.bind(streams);
      streams.closeResources = async () => {await close(); throw failure;};
    }
    const running = streams.run();
    if (stage === 'normal' || stage === 'abort') {await running;}
    else {await assert.rejects(running, (cause) => cause === failure);}
    const finalState = stage === 'normal' || stage === 'abort' ? 'stopped' : 'failed';
    assert.equal(streams.state, finalState);
    assert.deepEqual(transitions, ['rebalancing', 'running', finalState]);
    const token = Symbol();
    claimKafkaStreamsStateDirectory(root, app, token);
    releaseKafkaStreamsStateDirectory(root, app, token);
  }
});
