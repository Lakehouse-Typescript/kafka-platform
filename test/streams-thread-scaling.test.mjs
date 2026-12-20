import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { KafkaStreamsThreadScalingRuntime } from '../dist/streams/streams-thread-scaling-runtime.js';

function scalingFixture({ protocol = 'classic', guarantee = 'at_least_once', patterns = [] } = {}) {
  const events = [];
  const state = { running: true, handler: undefined, failSubscribe: false, failRefresh: false };
  const client = (name) => ({ disconnectAsync: async () => { events.push(['disconnect', name]); } });
  const makeConsumer = (index) => ({
    subscribe: async (topics) => {
      events.push(['subscribe', index, topics]);
      if (state.failSubscribe) { throw new Error('subscribe failed'); }
    },
    subscribePattern: (pattern) => events.push(['pattern', index, pattern]),
    assign: async (partitions) => events.push(['assign', index, partitions]),
    enforceRebalance: (reason) => events.push(['rebalance', index, reason]),
    close: async (options) => {
      events.push(['close', index, options]);
      if (state.failClose) { throw new Error('close failed'); }
    },
  });
  const consumers = [makeConsumer(0)];
  const workerClients = [client('worker-0')];
  const producerClients = guarantee === 'at_least_once' ? [client('producer-0')] : [];
  const transactionClients = new Map();
  const threadRuntime = {
    currentWorkerThreadIndex: undefined,
    startWorker: (_, index) => events.push(['start', index]),
    stopWorker: async (index) => { events.push(['stop', index]); await state.stopGate; },
    refreshAssignments: async () => {
      events.push(['refresh']);
      if (state.failRefresh) { throw new Error('refresh failed'); }
    },
    failExternally: (error) => { events.push(['failure', error.message]); state.running = false; },
  };
  const options = {
    applicationId: 'orders', clientOptions: { brokers: ['127.0.0.1:9092'], clientId: 'client', onLog() {} },
    groupProtocol: protocol, processingGuarantee: guarantee, sourceTopics: ['orders'], sourceTopicPatterns: patterns,
    physicalTopicName: (name) => `physical-${name}`, consumers, workerClients, producerClients, transactionClients,
    threadRuntime, canScale: () => state.running,
    groupMembership: protocol === 'streams' ? {
      refreshWorkerConsumerMetadata: () => events.push(['metadata']),
      requestAssignmentRefresh: () => events.push(['request']),
    } : undefined,
    processingControl: {
      addConsumer: () => events.push(['add']), removeLastConsumer: (index) => events.push(['remove', index]),
      replaceConsumer: (index) => events.push(['replace', index]),
    },
    onThreadCountChanged: (count) => events.push(['count', count]),
    getUncaughtExceptionHandler: () => state.handler,
    createConsumer: (_, index) => makeConsumer(index),
    consumerAssignments: () => [{ topic: 'orders', partition: 0 }, { topic: 'orders', partition: 1 }],
    abortTransaction: async (index) => events.push(['abort', index]),
    createTransactionClient: async (index) => {
      const result = client(`transaction-${index}`);
      transactionClients.set(index, { client: result, id: `tx-${index}`, active: false });
      events.push(['transaction', index]);
      return result;
    },
    requestApplicationShutdown: () => events.push(['shutdown']),
  };
  return { runtime: new KafkaStreamsThreadScalingRuntime(1, options), options, state, events };
}

test('classic threads subscribe, scale down and release their resources', async () => {
  const { runtime, options, events, state } = scalingFixture();
  assert.equal(await runtime.addStreamThread(), 'client-StreamThread-2');
  assert.equal(runtime.threadCount, 2);
  assert.equal(options.producerClients.length, 2);
  assert.deepEqual(events.slice(0, 4), [
    ['subscribe', 1, ['physical-orders']], ['add'], ['count', 2], ['start', 1],
  ]);
  assert.equal(await runtime.removeStreamThread(100), 'client-StreamThread-2');
  assert.equal(runtime.threadCount, 1);
  assert.deepEqual(events.find(([kind]) => kind === 'close'),
    ['close', 1, { groupMembershipOperation: 'LEAVE_GROUP', timeoutMs: 100 }]);
  assert.equal(options.producerClients.length, 1);
  assert.ok(events.some(([kind]) => kind === 'abort'));
  state.running = false;
  assert.equal(await runtime.addStreamThread(), undefined);
  assert.equal(await runtime.removeStreamThread(), undefined);
  await runtime.waitForPendingScaleChanges();
});

test('pattern subscriptions and Streams protocol transactions follow their own paths', async () => {
  const classic = scalingFixture({ patterns: ['orders-.*'] });
  await classic.runtime.addStreamThread();
  assert.ok(classic.events.some(([kind, index, pattern]) => kind === 'pattern' && index === 1 && typeof pattern === 'string'));
  await classic.runtime.removeStreamThread();
  const { runtime, options, events } = scalingFixture({ protocol: 'streams', guarantee: 'exactly_once_v2' });
  assert.equal(await runtime.addStreamThread(), 'client-StreamThread-2');
  assert.equal(options.producerClients.length, 0);
  assert.ok(options.transactionClients.has(1));
  assert.deepEqual(events.slice(0, 7), [
    ['transaction', 1], ['add'], ['count', 2], ['metadata'], ['request'], ['start', 1], ['refresh'],
  ]);
  await runtime.removeStreamThread();
  assert.equal(options.transactionClients.has(1), false);
  assert.ok(events.some(([kind, name]) => kind === 'disconnect' && name === 'transaction-1'));
});

test('worker calls queue changes and replacement restores the assigned partitions', async () => {
  const { runtime, options, events } = scalingFixture({ protocol: 'streams', guarantee: 'exactly_once_v2' });
  options.threadRuntime.currentWorkerThreadIndex = 0;
  assert.equal(await runtime.addStreamThread(), 'client-StreamThread-2');
  await runtime.waitForPendingScaleChanges();
  assert.equal(runtime.threadCount, 2);
  await runtime.replaceThread(1);
  assert.deepEqual(events.find(([kind]) => kind === 'assign'), ['assign', 1, [{ topic: 'orders', partition: 1 }]]);
  assert.ok(events.some(([kind]) => kind === 'replace'));
  assert.equal(await runtime.removeStreamThread(), 'client-StreamThread-2');
  await runtime.waitForPendingScaleChanges();
  assert.equal(runtime.threadCount, 1);
  await assert.rejects(runtime.replaceThread(9), /could not be replaced/);
});

test('scaling failures clean up resources and report the original failure', async () => {
  const subscribe = scalingFixture();
  subscribe.state.failSubscribe = true;
  await assert.rejects(subscribe.runtime.addStreamThread(), /subscribe failed/);
  await subscribe.runtime.waitForPendingScaleChanges();
  assert.equal(subscribe.runtime.threadCount, 1);
  assert.ok(subscribe.events.some(([kind]) => kind === 'close'));
  assert.ok(subscribe.events.some(([kind]) => kind === 'failure'));
  const refresh = scalingFixture({ protocol: 'streams', guarantee: 'exactly_once_v2' });
  refresh.state.failRefresh = true;
  await assert.rejects(refresh.runtime.addStreamThread(), /refresh failed/);
  await refresh.runtime.waitForPendingScaleChanges();
  assert.equal(refresh.runtime.threadCount, 1);
  assert.equal(refresh.options.transactionClients.size, 0);
  assert.ok(refresh.events.some(([kind]) => kind === 'stop'));
});

test('removal validates timeouts and completes cleanup after a timed out caller', async () => {
  const { runtime, state, events } = scalingFixture();
  for (const timeout of [-1, 0.5, 0x8000_0000, NaN]) {
    await assert.rejects(runtime.removeStreamThread(timeout), KafkaProtocolError);
  }
  let release;
  state.stopGate = new Promise((resolve) => { release = resolve; });
  await assert.rejects(runtime.removeStreamThread(0), /timed out/);
  release();
  await runtime.waitForPendingScaleChanges();
  assert.equal(runtime.threadCount, 0);
  assert.equal(await runtime.removeStreamThread(), undefined);
  assert.ok(events.some(([kind]) => kind === 'close'));
});

test('removal releases every resource and reports the first failure', async () => {
  const { runtime, options, state, events } = scalingFixture({ protocol: 'streams', guarantee: 'exactly_once_v2' });
  await runtime.addStreamThread();
  state.failRefresh = true;
  state.failClose = true;
  options.workerClients[1].disconnectAsync = async () => {
    events.push(['disconnect', 'worker-1']);
    throw new Error('disconnect failed');
  };
  await assert.rejects(runtime.removeStreamThread(), /refresh failed/u);
  await runtime.waitForPendingScaleChanges();
  assert.equal(runtime.threadCount, 1);
  assert.equal(options.transactionClients.has(1), false);
  assert.ok(events.some(([kind, name]) => kind === 'disconnect' && name === 'worker-1'));
  assert.ok(events.some(([kind, name]) => kind === 'disconnect' && name === 'transaction-1'));
  assert.ok(events.some(([kind, message]) => kind === 'failure' && message === 'refresh failed'));
});

test('scaling stops cleanly when shutdown begins during an operation', async () => {
  const adding = scalingFixture();
  const createConsumer = adding.options.createConsumer;
  adding.options.createConsumer = (client, index) => {
    const consumer = createConsumer(client, index);
    consumer.subscribe = async () => {adding.state.running = false;};
    return consumer;
  };
  assert.equal(await adding.runtime.addStreamThread(), undefined);
  assert.equal(adding.runtime.threadCount, 1);
  assert.deepEqual(adding.events.find(([kind]) => kind === 'close'),
    ['close', 1, { groupMembershipOperation: 'LEAVE_GROUP' }]);

  const removing = scalingFixture();
  let release;
  removing.state.stopGate = new Promise((resolve) => {release = resolve;});
  const pending = removing.runtime.removeStreamThread();
  await Promise.resolve();
  removing.state.running = false;
  release();
  assert.equal(await pending, undefined);
  assert.equal(removing.runtime.threadCount, 1);
  assert.equal(removing.events.some(([kind]) => kind === 'close'), false);
});

test('failed worker startup rolls back the pool and preserves the startup error', async () => {
  const { runtime, options, state, events } = scalingFixture();
  const failure = new Error('worker startup failed');
  options.threadRuntime.startWorker = () => {throw failure;};
  const createConsumer = options.createConsumer;
  options.createConsumer = (client, index) => {
    const consumer = createConsumer(client, index);
    consumer.close = async () => {throw new Error('close failed');};
    return consumer;
  };
  await assert.rejects(runtime.addStreamThread(), (cause) => cause === failure);
  await runtime.waitForPendingScaleChanges();
  assert.equal(runtime.threadCount, 1);
  assert.equal(options.consumers.length, 1);
  assert.equal(options.producerClients.length, 1);
  assert.equal(state.running, false);
  assert.ok(events.some(([kind, index]) => kind === 'remove' && index === 1));
  assert.ok(events.some(([kind, message]) => kind === 'failure' && message === failure.message));
});

test('shutdown during transaction client creation releases the unstarted worker', async () => {
  const { runtime, options, state, events } = scalingFixture({ guarantee: 'exactly_once_v2' });
  const createTransactionClient = options.createTransactionClient;
  options.createTransactionClient = async (index) => {
    const client = await createTransactionClient(index);
    state.running = false;
    return client;
  };
  assert.equal(await runtime.addStreamThread(), undefined);
  await runtime.waitForPendingScaleChanges();
  assert.equal(runtime.threadCount, 1);
  assert.equal(options.transactionClients.size, 0);
  assert.ok(events.some(([kind, name]) => kind === 'disconnect' && name === 'transaction-1'));
  assert.deepEqual(events.find(([kind]) => kind === 'close'),
    ['close', 1, { groupMembershipOperation: 'LEAVE_GROUP' }]);
  assert.equal(events.some(([kind]) => kind === 'start'), false);
});

test('thread exception handling requests application shutdown and validates actions', () => {
  const { runtime, state, events } = scalingFixture();
  const failure = new Error('worker failed');
  assert.equal(runtime.handleThreadException(failure, 0), 'SHUTDOWN_CLIENT');
  state.handler = (cause) => { assert.equal(cause, failure); return 'SHUTDOWN_APPLICATION'; };
  assert.equal(runtime.handleThreadException(failure, 0), 'SHUTDOWN_APPLICATION');
  assert.ok(events.some(([kind]) => kind === 'shutdown'));
  assert.ok(events.some(([kind]) => kind === 'rebalance'));
  state.handler = () => 'REPLACE_THREAD';
  assert.equal(runtime.handleThreadException(failure, 0), 'REPLACE_THREAD');
  state.handler = () => 'invalid';
  assert.throws(() => runtime.handleThreadException(failure, 0), KafkaProtocolError);
});

test('queued scaling and transaction cleanup respect shutdown', async () => {
  for (const operation of ['add', 'remove']) {
    const {runtime, state, events} = scalingFixture();
    const pending = operation === 'add' ? runtime.addStreamThread() : runtime.removeStreamThread();
    state.running = false;
    assert.equal(await pending, undefined);
    await runtime.waitForPendingScaleChanges();
    assert.deepEqual(events, []);
  }

  const {runtime, options, state, events} = scalingFixture();
  options.abortTransaction = async () => {state.running = false;};
  assert.equal(await runtime.removeStreamThread(), undefined);
  assert.equal(runtime.threadCount, 1);
  assert.deepEqual(events, [['stop', 0]]);
});

test('timed removal reports cleanup failures before its deadline', async () => {
  const {runtime, state, events} = scalingFixture({protocol: 'streams'});
  state.failClose = true;
  await assert.rejects(runtime.removeStreamThread(60_000), /close failed/u);
  await runtime.waitForPendingScaleChanges();
  assert.equal(runtime.threadCount, 0);
  assert.ok(events.some(([kind]) => kind === 'disconnect'));
});
