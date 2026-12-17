import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setImmediate as nextTurn } from 'node:timers/promises';
import test from 'node:test';
import { KafkaStreams, KafkaStreamsBuilder } from '../dist/streams/index.js';

async function createStreams(t, onLog) {
  const root = await mkdtemp(join(tmpdir(), 'streams-close-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const builder = new KafkaStreamsBuilder();
  builder.stream('orders').to('output');
  return new KafkaStreams(builder.build(), {
    applicationId: 'close-recovery', brokers: ['127.0.0.1:1'], stateDir: root, onLog,
  });
}

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

test('Streams reports shutdown failures that arrive after the close deadline', async (t) => {
  const logs = [];
  const streams = await createStreams(t, (event) => logs.push(event));
  const originalClose = streams.closeResources.bind(streams);
  const shutdown = deferred();
  streams.closeResources = () => shutdown.promise;
  assert.equal(await streams.close({ timeoutMs: 1, groupMembershipOperation: 'LEAVE_GROUP' }), false);
  const failure = new Error('shutdown failed');
  shutdown.reject(failure);
  await nextTurn();
  assert.equal(logs.length, 1);
  assert.match(logs[0].message, /shutdown failed after close timed out/u);
  assert.equal(logs[0].cause, failure);
  await originalClose();
  assert.equal(streams.closeMembershipOperation, 'LEAVE_GROUP');
});

test('Streams propagates a shutdown failure before the close deadline', async (t) => {
  const streams = await createStreams(t);
  const originalClose = streams.closeResources.bind(streams);
  const failure = new Error('shutdown failed immediately');
  streams.closeResources = () => Promise.reject(failure);
  await assert.rejects(streams.close(1000), (error) => error === failure);
  await originalClose();
});

test('Streams preserves the startup failure when shutdown also fails', async (t) => {
  const logs = [];
  const streams = await createStreams(t, (event) => logs.push(event));
  const startupFailure = new Error('state preparation failed');
  streams.prepareStateStores = async () => { throw startupFailure; };
  streams.restoreListenerRuntime.suspendAllStandbyUpdates = () => { throw new Error('listener failed'); };
  streams.setStateListener(() => { throw new Error('state listener failed'); });
  const run = streams.run();
  const ready = streams.waitUntilReady();
  await Promise.all([
    assert.rejects(run, (error) => error === startupFailure),
    assert.rejects(ready, (error) => error === startupFailure),
  ]);
  assert.equal(streams.state, 'failed');
  assert.ok(logs.some(({ message }) => /state listener failed/u.test(message)));
});
