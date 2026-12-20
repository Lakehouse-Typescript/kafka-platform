import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaBrokerError } from '../dist/errors.js';
import { staleMemberEpoch } from '../dist/protocol/error-codes.js';
import { KafkaStreamsApplicationShutdownError, KafkaStreamsTaskMigrationError } from '../dist/streams/streams-errors.js';
import { KafkaStreamsThreadRuntime } from '../dist/streams/streams-thread-runtime.js';

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((complete, fail) => {resolve = complete; reject = fail;});
  return {promise, resolve, reject};
}

function controlledConsumer(assignment = [{topic: 'orders', partition: 0}]) {
  const queued = [];
  const waiting = [];
  return {
    assignment, paused: [],
    poll({signal}) {
      const result = deferred();
      const abort = () => result.resolve([]);
      signal.addEventListener('abort', abort, {once: true});
      const finish = (method, value) => {
        signal.removeEventListener('abort', abort);
        result[method](value);
      };
      const poll = {resolve: (value) => finish('resolve', value), reject: (error) => finish('reject', error)};
      if (waiting.length > 0) {waiting.shift().resolve(poll);}
      else {queued.push(poll);}
      if (signal.aborted) {abort();}
      return result.promise;
    },
    nextPoll() {
      if (queued.length > 0) {return Promise.resolve(queued.shift());}
      const next = deferred();
      waiting.push(next);
      return next.promise;
    },
  };
}

function fixture(consumer, overrides = {}) {
  const events = [];
  const options = {
    consumers: [consumer],
    getMembership: () => undefined,
    consumerAssignments: () => consumer.assignment,
    applyGroupAssignment: async () => false,
    processorRuntime: {
      syncAssignment: async (assignment, tasks) => events.push(['sync', assignment, tasks]),
      updateSystemTime: () => {},
      hasDueWallClockPunctuation: () => false,
      needsInitialization: false,
    },
    assignedStateRuntime: {
      restore: async () => events.push(['restore']),
      discardUncommittedState: () => events.push(['discard']),
    },
    processingControl: {applyPause() {}, isPaused: false},
    topicPatternBranches: [],
    internalPhysicalTopicNames: new Set(),
    processBatch: async (records, _consumer, index) => events.push(['batch', index, records]),
    handleThreadException: () => 'SHUTDOWN_CLIENT',
    replaceThread: async () => {throw new Error('replacement unavailable');},
    onWorkerCountChanged: (count) => events.push(['workers', count]),
    recordThreadLatency() {},
    recordThreadRecords: (index, operation, count) => events.push(['records', index, operation, count]),
    onThreadFailure: () => events.push(['failure']),
    onThreadStateChanged: (index, state) => events.push(['state', index, state]),
    onAssignmentUpdated: () => events.push(['updated']),
    onAssignmentRestoring: () => events.push(['restoring']),
    onAssignmentRestored: () => events.push(['restored']),
    markReady: () => events.push(['ready']),
    ...overrides,
  };
  return {runtime: new KafkaStreamsThreadRuntime(options), options, events};
}

test('stream workers synchronize assignments around active batches and stop independently', {timeout: 10_000}, async () => {
  const consumer = controlledConsumer();
  const {runtime, options, events} = fixture(consumer);
  const started = deferred();
  const release = deferred();
  options.processBatch = async (records, _consumer, index) => {
    assert.equal(runtime.currentWorkerThreadIndex, index);
    events.push(['batch', records]);
    started.resolve();
    await release.promise;
  };
  assert.throws(() => runtime.startWorker(consumer, 0), /must be running/u);
  await runtime.refreshAssignments();
  const controller = new AbortController();
  const running = runtime.run(controller);
  try {
    assert.equal(runtime.isRunning, true);
    assert.equal(runtime.liveWorkerCount, 1);
    assert.throws(() => runtime.startWorker(consumer, 0), /already running/u);
    const poll = await consumer.nextPoll();
    const accepted = {topic: 'orders', partition: 0, offset: 0n};
    poll.resolve([accepted, {topic: 'other', partition: 0, offset: 0n}]);
    await started.promise;
    consumer.assignment = [{topic: 'orders', partition: 1}];
    const refresh = runtime.refreshAssignments();
    release.resolve();
    await refresh;
    assert.ok(events.some(([event]) => event === 'updated'));
    assert.deepEqual(events.find(([event]) => event === 'batch'), ['batch', [accepted]]);
    await consumer.nextPoll();
    await runtime.stopWorker(0);
    assert.equal(runtime.liveWorkerCount, 0);
    await runtime.stopWorker(0);
    runtime.startWorker(consumer, 0);
    await consumer.nextPoll();
  } finally {
    release.resolve();
    controller.abort();
    await running;
  }
  assert.equal(runtime.isRunning, false);
  assert.equal(runtime.liveWorkerCount, 0);
  assert.ok(events.some(([event, , state]) => event === 'state' && state === 'DEAD'));
});

test('stream workers replace failed and migrated tasks and restore assignments', {timeout: 10_000}, async () => {
  for (const failure of [new Error('worker failed'), new KafkaStreamsTaskMigrationError(new Error('epoch changed'))]) {
    const consumer = controlledConsumer();
    const replacement = controlledConsumer();
    const {runtime, events} = fixture(consumer, {
      handleThreadException: () => 'REPLACE_THREAD',
      replaceThread: async () => replacement,
    });
    const controller = new AbortController();
    const running = runtime.run(controller);
    try {
      (await consumer.nextPoll()).reject(failure);
      await replacement.nextPoll();
      assert.ok(events.some(([event, assignment]) => event === 'sync' && assignment.length === 0));
      assert.ok(events.some(([event]) => event === 'discard'));
      assert.equal(runtime.liveWorkerCount, 1);
    } finally {
      controller.abort();
      await running;
    }
  }
});

test('stopping during thread replacement leaves the replacement idle', {timeout: 10_000}, async () => {
  for (const failure of [new Error('worker failed'), new KafkaStreamsTaskMigrationError(new Error('epoch changed'))]) {
    const consumer = controlledConsumer();
    const replacement = controlledConsumer();
    const entered = deferred();
    const release = deferred();
    const {runtime, events} = fixture(consumer, {
      handleThreadException: () => 'REPLACE_THREAD',
      replaceThread: async () => {entered.resolve(); return release.promise;},
    });
    const controller = new AbortController();
    const running = runtime.run(controller);
    try {
      (await consumer.nextPoll()).reject(failure);
      await entered.promise;
      const startsBeforeShutdown = events.filter(([event, , state]) => event === 'state' && state === 'STARTING').length;
      controller.abort();
      release.resolve(replacement);
      await running;
      assert.equal(runtime.liveWorkerCount, 0);
      assert.equal(events.filter(([event, , state]) => event === 'state' && state === 'STARTING').length, startsBeforeShutdown);
    } finally {
      controller.abort();
      release.resolve(replacement);
      await running;
    }
  }
});

test('stream workers propagate fatal failures and wait during application shutdown', {timeout: 10_000}, async () => {
  const consumer = controlledConsumer();
  const {runtime} = fixture(consumer);
  const controller = new AbortController();
  const result = runtime.run(controller).then(() => undefined, (error) => error);
  await consumer.nextPoll();
  const failure = new Error('fatal');
  runtime.failExternally(failure);
  assert.equal(await result, failure);

  const shuttingDown = controlledConsumer();
  const shutdown = fixture(shuttingDown, {handleThreadException: () => 'SHUTDOWN_APPLICATION'});
  const shutdownController = new AbortController();
  const stopped = shutdown.runtime.run(shutdownController);
  (await shuttingDown.nextPoll()).reject(new Error('shutdown requested'));
  await shuttingDown.nextPoll();
  shutdownController.abort();
  await stopped;

  const application = controlledConsumer();
  const applicationRuntime = fixture(application).runtime;
  const applicationController = new AbortController();
  const applicationResult = applicationRuntime.run(applicationController).then(() => undefined, (error) => error);
  const shutdownError = new KafkaStreamsApplicationShutdownError();
  (await application.nextPoll()).reject(shutdownError);
  assert.equal(await applicationResult, shutdownError);
});

test('a client shutdown decision propagates the original worker failure', {timeout: 10_000}, async () => {
  const consumer = controlledConsumer();
  const failure = new Error('processing failed');
  const {runtime, events} = fixture(consumer);
  const controller = new AbortController();
  const result = runtime.run(controller).then(() => undefined, (error) => error);
  (await consumer.nextPoll()).reject(failure);
  assert.equal(await result, failure);
  assert.equal(controller.signal.aborted, true);
  assert.equal(runtime.liveWorkerCount, 0);
  assert.ok(events.some(([event]) => event === 'failure'));
});

test('stream workers retry stale epochs, initialize, pause and punctuate', {timeout: 10_000}, async () => {
  const consumer = controlledConsumer();
  const membership = {activeTasks: new Set(['0_0']), throwHeartbeatError() {}};
  const {runtime, options, events} = fixture(consumer, {getMembership: () => membership});
  options.processorRuntime.needsInitialization = true;
  options.processorRuntime.hasDueWallClockPunctuation = () => true;
  options.processBatch = async (records, _consumer, index) => {
    events.push(['process', records, index]);
    options.processorRuntime.needsInitialization = false;
  };
  const controller = new AbortController();
  const running = runtime.run(controller);
  try {
    (await consumer.nextPoll()).reject(new KafkaBrokerError(staleMemberEpoch, 'membership changed'));
    options.processingControl.isPaused = true;
    (await consumer.nextPoll()).resolve([{topic: 'orders', partition: 0, offset: 0n}]);
    const resumed = await consumer.nextPoll();
    assert.equal(events.filter(([event]) => event === 'process').length, 1);
    options.processingControl.isPaused = false;
    resumed.resolve([]);
    await consumer.nextPoll();
    assert.deepEqual(events.filter(([event]) => event === 'process'), [
      ['process', [], 0], ['process', [], 0],
    ]);
  } finally {
    controller.abort();
    await running;
  }
});

test('stream workers surface handler and replacement failures', {timeout: 10_000}, async () => {
  for (const mode of ['handler', 'replacement', 'shutdown']) {
    const consumer = controlledConsumer();
    const failure = new Error(`${mode} failed`);
    const {runtime} = fixture(consumer, {
      handleThreadException() {
        if (mode === 'handler') {throw failure;}
        return mode === 'replacement' ? 'REPLACE_THREAD' : 'SHUTDOWN_APPLICATION';
      },
      async replaceThread() {throw failure;},
    });
    const controller = new AbortController();
    const result = runtime.run(controller).then(() => undefined, (error) => error);
    (await consumer.nextPoll()).reject(new Error('worker failed'));
    if (mode === 'shutdown') {(await consumer.nextPoll()).reject(failure);}
    assert.equal(await result, failure);
    assert.equal(runtime.liveWorkerCount, 0);
  }
});

test('stream assignment restoration stops cleanly when shutdown interrupts it', {timeout: 10_000}, async () => {
  const consumer = controlledConsumer([]);
  const restored = deferred();
  const release = deferred();
  const membership = {activeTasks: new Set(), throwHeartbeatError() {}};
  const {runtime, options, events} = fixture(consumer, {getMembership: () => membership});
  options.assignedStateRuntime.restore = async () => {restored.resolve(); await release.promise;};
  await runtime.refreshAssignments();
  const controller = new AbortController();
  const running = runtime.run(controller);
  try {
    await restored.promise;
    controller.abort();
    release.resolve();
    await running;
    assert.equal(events.some(([event]) => event === 'ready'), false);
    await runtime.refreshAssignments();
  } finally {
    controller.abort();
    release.resolve();
    await running;
  }
});

test('concurrent assignment refreshes wait for restoration and stop on shutdown', {timeout: 10_000}, async () => {
  for (const shutdown of [false, true]) {
    const consumer = controlledConsumer();
    const {runtime, options} = fixture(consumer);
    const controller = new AbortController();
    const running = runtime.run(controller);
    const entered = deferred();
    const release = deferred();
    let restores = 0;
    try {
      await consumer.nextPoll();
      options.assignedStateRuntime.restore = async () => {
        restores += 1;
        if (restores === 1) {entered.resolve(); await release.promise;}
      };
      const first = runtime.refreshAssignments();
      await entered.promise;
      const second = runtime.refreshAssignments();
      if (shutdown) {controller.abort();}
      release.resolve();
      await Promise.all([first, second]);
      assert.equal(restores, shutdown ? 1 : 2);
    } finally {
      controller.abort();
      release.resolve();
      await running;
    }
  }
});

test('worker batches wait for assignment restoration and skip work after cancellation', {timeout: 10_000}, async () => {
  for (const cancel of [false, true]) {
    const consumer = controlledConsumer();
    const {runtime, options} = fixture(consumer);
    const controller = new AbortController();
    const running = runtime.run(controller);
    const restoring = deferred();
    const release = deferred();
    let batches = 0;
    try {
      await consumer.nextPoll();
      options.assignedStateRuntime.restore = async () => {restoring.resolve(); await release.promise;};
      const refresh = runtime.refreshAssignments();
      await restoring.promise;
      const batch = runtime.runWorkerBatch(async () => {
        assert.equal(runtime.currentWorkerThreadIndex, 0);
        batches += 1;
      }, controller.signal, 0);
      assert.equal(batches, 0);
      if (cancel) {controller.abort();}
      release.resolve();
      await Promise.all([refresh, batch]);
      assert.equal(batches, cancel ? 0 : 1);
    } finally {
      controller.abort();
      release.resolve();
      await running;
    }
  }
});

test('a replacement arriving after shutdown does not restart the worker', {timeout: 10_000}, async () => {
  const consumer = controlledConsumer();
  const replacement = controlledConsumer();
  const replacing = deferred();
  const release = deferred();
  const {runtime, events} = fixture(consumer, {
    handleThreadException: () => 'REPLACE_THREAD',
    replaceThread: async () => {replacing.resolve(); return release.promise;},
  });
  const controller = new AbortController();
  const running = runtime.run(controller);
  try {
    (await consumer.nextPoll()).reject(new Error('worker failed'));
    await replacing.promise;
    controller.abort();
    release.resolve(replacement);
    await running;
    assert.equal(runtime.liveWorkerCount, 0);
    assert.equal(events.some(([event]) => event === 'discard'), false);
  } finally {
    controller.abort();
    release.resolve(replacement);
    await running;
  }
});

test('shutdown during assignment synchronization skips the polled records', {timeout: 10_000}, async () => {
  const consumer = controlledConsumer();
  const {runtime, options, events} = fixture(consumer);
  const restoring = deferred();
  const release = deferred();
  options.assignedStateRuntime.restore = async () => {restoring.resolve(); await release.promise;};
  const controller = new AbortController();
  const running = runtime.run(controller);
  try {
    (await consumer.nextPoll()).resolve([{topic: 'orders', partition: 0, offset: 0n}]);
    await restoring.promise;
    controller.abort();
    release.resolve();
    await running;
    assert.equal(events.some(([event]) => event === 'batch'), false);
    assert.equal(events.some(([event]) => event === 'ready'), false);
  } finally {
    controller.abort();
    release.resolve();
    await running;
  }
});

test('shutdown while a batch is active cancels the waiting assignment refresh', {timeout: 10_000}, async () => {
  const consumer = controlledConsumer();
  const {runtime, events} = fixture(consumer);
  const entered = deferred();
  const release = deferred();
  const controller = new AbortController();
  const running = runtime.run(controller);
  try {
    await consumer.nextPoll();
    const batch = runtime.runWorkerBatch(async () => {entered.resolve(); await release.promise;}, controller.signal, 0);
    await entered.promise;
    const refresh = runtime.refreshAssignments();
    controller.abort();
    release.resolve();
    await Promise.all([batch, refresh, running]);
    assert.equal(events.some(([event]) => event === 'restore'), false);
  } finally {
    controller.abort();
    release.resolve();
    await running;
  }
});
