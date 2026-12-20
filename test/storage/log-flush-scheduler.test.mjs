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

test('long scheduler delays are split and early callbacks wait for the target', async (t) => {
  const manager = await openManager(t, {
    logFlushSchedulerIntervalMs: 60_000n,
    replicaHighWatermarkCheckpointIntervalMs: 30_000,
  });
  clearTimeout(manager.logFlushTimer);
  clearTimeout(manager.highWatermarkCheckpointTimer);
  manager.logFlushTimer = undefined;
  manager.highWatermarkCheckpointTimer = undefined;

  const originalNow = Date.now;
  const originalSetTimeout = globalThis.setTimeout;
  let now = originalNow();
  const target = now + 0x8000_0000 + 100;
  const timers = [];
  Date.now = () => now;
  globalThis.setTimeout = (callback, delay) => {
    const timer = { callback, delay, unref() {} };
    timers.push(timer);
    return timer;
  };
  try {
    manager.scheduleLogFlushCheckAt(BigInt(target));
    manager.scheduleHighWatermarkCheckpointAt(BigInt(target));
    assert.deepEqual(timers.map(({ delay }) => delay), [0x7fff_ffff, 0x7fff_ffff]);

    now = target - 12;
    timers[0].callback();
    timers[1].callback();
    assert.deepEqual(timers.slice(2).map(({ delay }) => delay), [12, 12]);
    assert.equal(manager.logFlushTask, undefined);
    assert.equal(manager.highWatermarkCheckpointTask, undefined);

    now = target;
    timers[2].callback();
    timers[3].callback();
    assert.deepEqual(timers.slice(4).map(({ delay }) => delay), [60_000, 30_000]);
    await Promise.all([manager.logFlushTask, manager.highWatermarkCheckpointTask]);
  } finally {
    Date.now = originalNow;
    globalThis.setTimeout = originalSetTimeout;
    manager.logFlushTimer = undefined;
    manager.highWatermarkCheckpointTimer = undefined;
  }
  await manager.close();
  timers[4].callback();
  timers[5].callback();
  assert.equal(manager.logFlushTimer, undefined);
  assert.equal(manager.highWatermarkCheckpointTimer, undefined);
  assert.equal(manager.logFlushTask, undefined);
  assert.equal(manager.highWatermarkCheckpointTask, undefined);
});

test('scheduled high watermark checkpoints retry failures without overlapping or repeating warnings', async (t) => {
  const events = [];
  const manager = await openManager(t, { onLog: (event) => events.push(event) });
  let release;
  const blocked = new Promise((resolve) => {release = resolve;});
  const failure = new Error('checkpoint unavailable');
  let calls = 0;
  manager.futureLogs.set('checkpoint', {
    async checkpointHighWatermark() {
      calls += 1;
      if (calls === 1) {await blocked;}
      if (calls <= 2) {throw failure;}
    },
  });
  try {
    manager.scheduleHighWatermarkCheckpoint();
    const first = manager.highWatermarkCheckpointTask;
    manager.scheduleHighWatermarkCheckpoint();
    assert.equal(manager.highWatermarkCheckpointTask, first);
    release();
    await first;
    assert.equal(calls, 1);
    assert.equal(events.length, 1);
    assert.match(events[0].message, /high watermark checkpoint failed/u);
    assert.equal(events[0].cause.errors[0], failure);
    manager.scheduleHighWatermarkCheckpoint();
    await manager.highWatermarkCheckpointTask;
    assert.equal(calls, 2);
    assert.equal(events.length, 1);
    manager.scheduleHighWatermarkCheckpoint();
    await manager.highWatermarkCheckpointTask;
    assert.equal(calls, 3);
    assert.equal(events.length, 1);
  } finally {
    release();
    manager.futureLogs.delete('checkpoint');
  }
});

test('checkpoint and retention scheduling stop after close and retry failed passes', async (t) => {
  const events = [];
  const manager = await openManager(t, { onLog: (event) => events.push(event) });
  const cleanup = manager.cleanupRetentionOnce.bind(manager);
  const failure = new Error('retention unavailable');
  let calls = 0;
  let release;
  const blocked = new Promise((resolve) => {release = resolve;});
  manager.cleanupRetentionOnce = async () => {
    calls += 1;
    if (calls === 1) {await blocked;}
    if (calls <= 2) {throw failure;}
    await cleanup();
  };
  try {
    manager.scheduleRetentionCleanup();
    const first = manager.retentionTask;
    manager.scheduleRetentionCleanup();
    assert.equal(manager.retentionTask, first);
    release();
    await first;
    assert.equal(calls, 1);
    assert.equal(events.length, 1);
    assert.match(events[0].message, /retention cleanup failed/u);
    assert.equal(events[0].cause, failure);
    manager.scheduleRetentionCleanup();
    await manager.retentionTask;
    assert.equal(calls, 2);
    assert.equal(events.length, 1);
    manager.scheduleRetentionCleanup();
    await manager.retentionTask;
    assert.equal(calls, 3);
    assert.equal(events.length, 1);
  } finally {
    release();
    manager.cleanupRetentionOnce = cleanup;
  }
  await manager.close();
  manager.scheduleHighWatermarkCheckpointAt(BigInt(Date.now()) + 1n);
  manager.scheduleHighWatermarkCheckpoint();
  manager.scheduleRetentionCleanup();
  assert.equal(manager.highWatermarkCheckpointTimer, undefined);
  assert.equal(manager.highWatermarkCheckpointTask, undefined);
  assert.equal(manager.retentionTask, undefined);
});
