import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { KafkaStreamsRestoreListenerRuntime } from '../dist/streams/streams-restore-listener-runtime.js';

const partition = { topic: 'counts-changelog', partition: 2 };
const task = (id) => ({ toString: () => id });

test('restore listeners receive independent progress and suspension totals', () => {
  const runtime = new KafkaStreamsRestoreListenerRuntime();
  const events = [];
  runtime.startRestore(partition, 'ignored', 0n, 10n);
  runtime.restoreBatch(partition, 'ignored', 1n, 1n);
  runtime.finishRestore(partition, 'ignored');
  runtime.suspendRestore(partition, 'ignored');
  runtime.setStateRestoreListener({
    onRestoreStart: (...args) => events.push(['start', ...args]),
    onBatchRestored: (...args) => events.push(['batch', ...args]),
    onRestoreEnd: (...args) => events.push(['end', ...args]),
    onRestoreSuspended: (...args) => events.push(['suspend', ...args]),
  });
  runtime.startRestore(partition, 'a', 0n, 10n);
  runtime.startRestore(partition, 'b', 3n, 12n);
  runtime.restoreBatch(partition, 'a', 4n, 5n);
  runtime.restoreBatch(partition, 'a', 8n, 4n);
  runtime.restoreBatch(partition, 'b', 5n, 3n);
  runtime.finishRestore(partition, 'a');
  runtime.finishRestore(partition, 'a');
  runtime.suspendRestore(partition, 'b');
  assert.deepEqual(events, [
    ['start', partition, 'a', 0n, 10n], ['start', partition, 'b', 3n, 12n],
    ['batch', partition, 'a', 4n, 5n], ['batch', partition, 'a', 8n, 4n],
    ['batch', partition, 'b', 5n, 3n], ['end', partition, 'a', 9n],
    ['suspend', partition, 'b', 3n],
  ]);
});

test('standby listeners track offsets through promotion, migration and continued updates', () => {
  const runtime = new KafkaStreamsRestoreListenerRuntime();
  const events = [];
  const first = task('0_0');
  const second = task('0_1');
  runtime.setStandbyUpdateListener({
    onUpdateStart: (...args) => events.push(['start', ...args]),
    onBatchLoaded: (...args) => events.push(['batch', ...args]),
    onUpdateSuspended: (...args) => events.push(['suspend', ...args]),
  });
  runtime.startStandbyUpdate(partition, 'a', first, 4n, 20n);
  runtime.startStandbyUpdate(partition, 'a', first, 4n, 22n);
  runtime.startStandbyUpdate(partition, 'b', second, 0n, 8n);
  runtime.standbyBatch(partition, 'a', first, 9n, 6n, 23n);
  runtime.updateStandbyEndOffset('a', first, 25n);
  runtime.suspendStandbyUpdates(new Set(['0_0']), new Set(['0_1']), 'a');
  runtime.suspendStandbyUpdates(new Set(), new Set(['0_1']));
  runtime.suspendAllStandbyUpdates();
  runtime.suspendAllStandbyUpdates();
  assert.deepEqual(events, [
    ['start', partition, 'a', 4n], ['start', partition, 'b', 0n],
    ['batch', partition, 'a', first, 9n, 6n, 23n],
    ['suspend', partition, 'a', 9n, 25n, 'PROMOTED'],
    ['suspend', partition, 'b', -1n, 8n, 'MIGRATED'],
  ]);
});

test('listener validation and failures retain the original cause and store context', () => {
  const runtime = new KafkaStreamsRestoreListenerRuntime();
  for (const listener of [null, [], {}, { onRestoreStart() {} }]) {
    assert.throws(() => runtime.setStateRestoreListener(listener), KafkaProtocolError);
  }
  assert.throws(() => runtime.setStandbyUpdateListener({ onUpdateStart() {} }), /onBatchLoaded/);
  const failure = new Error('callback failed');
  runtime.setStateRestoreListener({
    onRestoreStart() {}, onBatchRestored() { throw failure; }, onRestoreEnd() {},
  });
  runtime.startRestore(partition, 'counts', 0n, 4n);
  assert.throws(() => runtime.restoreBatch(partition, 'counts', 2n, 3n), (error) =>
    error instanceof KafkaProtocolError && error.cause === failure && /counts-changelog\[2\]/.test(error.message));
  runtime.suspendRestore(partition, 'counts');
  runtime.setStandbyUpdateListener({
    onUpdateStart() { throw failure; }, onBatchLoaded() {}, onUpdateSuspended() {},
  });
  assert.throws(() => runtime.startStandbyUpdate(partition, 'counts', task('0_0'), 0n, 1n),
    (error) => error instanceof KafkaProtocolError && error.cause === failure);
});
