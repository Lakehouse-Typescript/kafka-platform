import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaAppendSyncCoordinator } from '../../dist/storage/append-sync-coordinator.js';

for (const trigger of ['timer', 'immediate', 'close']) {
  test(`append sync ${trigger} cancels the other scheduled flush`, async (t) => {
    const timers = [];
    const immediates = [];
    const cancelledTimers = [];
    const cancelledImmediates = [];
    const mocks = [
      t.mock.method(globalThis, 'setTimeout', (callback) => {
        const handle = { callback };
        timers.push(handle);
        return handle;
      }),
      t.mock.method(globalThis, 'setImmediate', (callback) => {
        const handle = { callback };
        immediates.push(handle);
        return handle;
      }),
      t.mock.method(globalThis, 'clearTimeout', (handle) => {cancelledTimers.push(handle);}),
      t.mock.method(globalThis, 'clearImmediate', (handle) => {cancelledImmediates.push(handle);}),
    ];
    const coordinator = new KafkaAppendSyncCoordinator(1000);
    let syncs = 0;
    const file = {async datasync() {syncs += 1;}};
    let first;
    let second;
    let closing;
    try {
      first = coordinator.sync([file]);
      second = coordinator.sync([file], true);
      assert.equal(timers.length, 1);
      assert.equal(immediates.length, 1);
      if (trigger === 'timer') {timers[0].callback();}
      if (trigger === 'immediate') {immediates[0].callback();}
      if (trigger === 'close') {closing = coordinator.close();}
      assert.deepEqual(cancelledTimers, trigger === 'timer' ? [] : timers);
      assert.deepEqual(cancelledImmediates, trigger === 'immediate' ? [] : immediates);
    } finally {
      for (const mock of mocks.reverse()) {mock.mock.restore();}
    }
    await Promise.all([first, second, closing]);
    assert.equal(syncs, 1);
    await coordinator.close();
  });
}
