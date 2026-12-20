import assert from 'node:assert/strict';
import { access, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import {
  KafkaStreams, KafkaStreamsBuilder, KafkaStreamsJoinWindows, KeyQuery, Position, PositionBound, StateQueryRequest,
  kafkaStreamsStringSerde,
} from '../dist/streams/index.js';
import {
  disconnectKafkaStreamsClients, readKafkaStreamsClientInstanceIds,
} from '../dist/streams/streams-client-runtime.js';
import { KafkaStreamsApplicationShutdownError } from '../dist/streams/streams-errors.js';
import { claimKafkaStreamsStateDirectory, releaseKafkaStreamsStateDirectory } from '../dist/streams/streams-state-directory-runtime.js';
import { KafkaStreamsStateRuntime } from '../dist/streams/streams-state-runtime.js';

test('internal window join stores are not exposed as key-value stores', async (t) => {
  const builder = new KafkaStreamsBuilder();
  const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
  const left = builder.stream('orders', serdes);
  const right = builder.stream('payments', serdes);
  left.join(right, (_key, a, b) => `${a}:${b}`, KafkaStreamsJoinWindows.ofTimeDifferenceWithNoGrace(10),
    { storeName: 'joined', valueSerde: kafkaStreamsStringSerde }).to('output');
  const topology = builder.build();
  const streams = new KafkaStreams(topology, { applicationId: 'join-stores', brokers: ['127.0.0.1:1'] });
  t.after(() => streams.close());
  for (const name of ['joined-left', 'joined-right', 'joined-stream-time']) {
    assert.ok(topology.stateStores.some((store) => store.name === name));
    assert.throws(() => streams.store(name), /does not expose key-value queries/u);
  }
});

test('Streams state changes survive metric and listener failures independently', () => {
  const logs = [];
  const metricFailure = new Error('metrics unavailable');
  const listenerFailure = new Error('listener unavailable');
  const runtime = new KafkaStreamsStateRuntime((event) => logs.push(event), () => {throw metricFailure;});
  assert.throws(() => runtime.setListener(null), KafkaProtocolError);
  runtime.setListener(() => {throw listenerFailure;});
  runtime.transition('rebalancing');
  runtime.transition('rebalancing');
  assert.equal(runtime.state, 'rebalancing');
  assert.deepEqual(logs.map(({ cause }) => cause), [metricFailure, listenerFailure]);
  assert.throws(() => runtime.setListener(() => {}), /before run/u);
  runtime.transition('failed');
  assert.equal(runtime.state, 'failed');
  assert.ok(logs.slice(2).every(({ message }) => /rebalancing -> failed/u.test(message)));
});

test('Streams exposes pause, metadata and cleanup through its public lifecycle', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-public-lifecycle-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const builder = new KafkaStreamsBuilder();
  const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
  builder.table('orders', { ...serdes, storeName: 'orders-store' }).toStream().to('output');
  builder.globalTable('catalog', { ...serdes, storeName: 'catalog-store' });
  const streams = new KafkaStreams(builder.build(), {
    applicationId: 'lifecycle-api', brokers: ['127.0.0.1:1'], stateDir: root,
  });
  t.after(() => streams.close());
  assert.ok(streams.metrics() instanceof Map);
  assert.deepEqual(streams.metadataForLocalThreads(), []);
  for (const call of [() => streams.metadataForAllStreamsClients(),
    () => streams.streamsMetadataForStore('orders-store'), () => streams.queryMetadataForKey('orders-store', 'a')]) {
    assert.throws(call, /runtime is ready/u);
  }
  assert.equal(streams.isPaused(), false);
  streams.pause();
  assert.equal(streams.isPaused(), true);
  streams.resume();
  assert.equal(streams.isPaused(), false);
  const catalog = streams.store('catalog-store');
  assert.throws(() => catalog.get('a'), /not available/u);
  const own = join(root, 'lifecycle-api');
  const other = join(root, 'other');
  await mkdir(own);
  await mkdir(other);
  await writeFile(join(own, 'state'), 'saved');
  await streams.cleanUp();
  await assert.rejects(access(own), { code: 'ENOENT' });
  await access(other);
});

test('Streams subscribes every thread to patterns and literal topics at startup', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-pattern-startup-'));
  const builder = new KafkaStreamsBuilder();
  const serdes = {keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde};
  builder.stream('prices.v1', serdes).to('prices-out');
  builder.stream(/^orders-[0-9]+$/, serdes).to('orders-out');
  const streams = new KafkaStreams(builder.build(), {
    applicationId: 'patterns', brokers: ['127.0.0.1:1'], stateDir: root,
    applicationConfig: {'num.stream.threads': 2},
  });
  t.after(async () => {await streams.close(); await rm(root, {recursive: true, force: true});});
  const subscriptions = [];
  for (const consumer of streams.consumers) {
    consumer.subscribePattern = (pattern) => subscriptions.push(pattern);
  }
  await streams.initializeRun(new AbortController());
  assert.equal(subscriptions.length, 2);
  assert.equal(subscriptions[0], subscriptions[1]);
  const pattern = new RegExp(subscriptions[0]);
  assert.ok(pattern.test('prices.v1'));
  assert.ok(pattern.test('orders-42'));
  assert.equal(pattern.test('pricesXv1'), false);
  assert.equal(pattern.test('other'), false);
});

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
  assert.throws(() => streams.setUncaughtExceptionHandler(() => {}), /before run/u);
  assert.throws(() => streams.setGlobalStateRestoreListener({}), /before run/u);
  assert.throws(() => streams.setStandbyUpdateListener({}), /before run/u);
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

test('Streams queries global state and its position through the public API', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-global-query-'));
  const builder = new KafkaStreamsBuilder();
  const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
  builder.stream('orders', serdes).to('output');
  builder.globalTable('catalog', { ...serdes, storeName: 'catalog-store' });
  const streams = new KafkaStreams(builder.build(), {
    applicationId: 'global-query', brokers: ['127.0.0.1:1'], stateDir: root,
  });
  t.after(async () => {await streams.close(); await rm(root, { recursive: true, force: true });});
  streams.globalStoreRuntime.apply(streams.globalStores, [{
    topic: 'catalog', partition: 0, offset: 5n, timestamp: 10n,
    key: Buffer.from('a'), value: Buffer.from('apple'), headers: [],
  }]);
  streams.globalStoreRuntime.markReady();
  streams.stateRuntime.transition('running');
  streams.readinessSettled = true;
  const request = StateQueryRequest.inStore('catalog-store').withQuery(KeyQuery.withKey('a'));
  const result = streams.query(request).getGlobalResult();
  assert.equal(result.getResult(), 'apple');
  assert.equal(result.getPosition().getPartitionPositions('catalog').get(0), 5n);
  const bound = PositionBound.at(Position.emptyPosition().withComponent('catalog', 0, 6n));
  assert.equal(streams.query(request.withPositionBound(bound)).getGlobalResult().getFailureReason(), 'NOT_UP_TO_BOUND');
});

test('Streams scales its thread budget and requests application shutdown', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-scaling-api-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const groupProtocol of ['classic', 'streams']) {
    const builder = new KafkaStreamsBuilder();
    builder.stream('orders', { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde })
      .groupByKey().count({ storeName: 'counts' }).toStream().to('output');
    const streams = new KafkaStreams(builder.build(), {
      applicationId: `scaling-${groupProtocol}`, brokers: ['127.0.0.1:1'], stateDir: root, groupProtocol, onLog: () => {},
      applicationConfig: { 'enable.transactional.statestores': true, 'statestore.uncommitted.max.bytes': 100 },
    });
    const controller = new AbortController();
    try {
      const events = [];
      streams.setUncaughtExceptionHandler(() => 'SHUTDOWN_APPLICATION');
      streams.stateRuntime.transition('running');
      streams.threadRuntime.rootController = controller;
      if (groupProtocol === 'classic') {
        t.mock.method(streams.threadRuntime, 'startWorker', (_, index) => events.push(['start', index]));
        t.mock.method(streams.threadRuntime, 'stopWorker', async (index) => events.push(['stop', index]));
        t.mock.method(streams, 'createConsumer', () => ({
          assignment: [], paused: [],
          async subscribe(topics) {events.push(['subscribe', topics]);},
          async close() {events.push(['close']);},
        }));
        assert.equal(await streams.addStreamThread(), 'scaling-classic-streams-StreamThread-2');
        assert.equal(streams.maxUncommittedStateStoreBytesPerThread, 50);
        assert.equal(await streams.removeStreamThread(), 'scaling-classic-streams-StreamThread-2');
        assert.equal(streams.maxUncommittedStateStoreBytesPerThread, 100);
        assert.deepEqual(events.slice(0, 4), [
          ['subscribe', ['orders']], ['start', 1], ['stop', 1], ['close'],
        ]);
        t.mock.method(streams.consumers[0], 'enforceRebalance', (reason) => events.push(['rebalance', reason]));
      }
      assert.equal(streams.isInternalTopic(`scaling-${groupProtocol}-counts-changelog`), true);
      assert.equal(streams.isInternalTopic('orders'), false);
      assert.equal(streams.threadScalingRuntime.handleThreadException(new Error('failed'), 0), 'SHUTDOWN_APPLICATION');
      assert.equal(streams.shutdownApplicationRequested, true);
      if (groupProtocol === 'classic') {assert.ok(events.some(([kind]) => kind === 'rebalance'));}
      else {assert.equal(streams.streamsGroupMembership.shutdownApplicationRequested, true);}
    } finally {
      controller.abort();
      streams.threadRuntime.rootController = undefined;
      await streams.close();
    }
  }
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
