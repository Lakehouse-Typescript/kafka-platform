import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../../dist/storage/storage-format.js';

async function openManager(t, options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-flush-scheduler-'));
  await formatKafkaStorage({ logDirectory: directory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1 });
  const manager = await KafkaLogManager.open({
    logDirectory: directory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
    ...options,
  });
  t.after(async () => {
    await manager.close();
    await rm(directory, { recursive: true, force: true });
  });
  return manager;
}

test('scheduled flushes retry failures and avoid overlapping checks', async (t) => {
  const events = [];
  const manager = await openManager(t, { logFlushSchedulerIntervalMs: 60_000n, onLog: (event) => events.push(event) });
  let calls = 0;
  let release;
  const blocked = new Promise((resolve) => {release = resolve;});
  manager.futureLogs.set('test', {
    async checkpointHighWatermark() {},
    async flushIfDue() {
      calls += 1;
      if (calls === 1) {
        await blocked;
        throw new Error('disk unavailable');
      }
    },
  });
  try {
    manager.scheduleLogFlushCleanup();
    const first = manager.logFlushTask;
    manager.scheduleLogFlushCleanup();
    assert.equal(manager.logFlushTask, first);
    release();
    await first;
    assert.equal(calls, 1);
    assert.equal(events.length, 1);
    assert.match(events[0].message, /scheduled log flush failed/);
    assert.match(events[0].cause.errors[0].message, /disk unavailable/);
    manager.scheduleLogFlushCleanup();
    await manager.logFlushTask;
    assert.equal(calls, 2);
    assert.equal(events.length, 1);
  } finally {
    manager.futureLogs.delete('test');
  }
});

test('flush scheduler runs at its target and stops after close', async (t) => {
  const manager = await openManager(t, { logFlushSchedulerIntervalMs: 60_000n });
  clearTimeout(manager.logFlushTimer);
  let signal;
  const fired = new Promise((resolve) => {signal = resolve;});
  manager.futureLogs.set('test', {
    async checkpointHighWatermark() {},
    async flushIfDue() {signal();},
  });
  const watchdog = setTimeout(() => signal('timeout'), 5_000);
  try {
    manager.scheduleLogFlushCheckAt(BigInt(Date.now()) + 5n);
    assert.notEqual(await fired, 'timeout');
    await manager.logFlushTask;
  } finally {
    clearTimeout(watchdog);
    manager.futureLogs.delete('test');
  }
  await manager.close();
  manager.scheduleLogFlushCheckAt(BigInt(Date.now()) + 1n);
  manager.scheduleLogFlushCleanup();
  assert.equal(manager.logFlushTimer, undefined);
  assert.equal(manager.logFlushTask, undefined);
});
