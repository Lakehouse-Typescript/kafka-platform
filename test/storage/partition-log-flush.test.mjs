import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

function batch(value) {
  return encodeRecordBatch([{ value, timestamp: 100 }], 1_000_000);
}

test('lowering the flush threshold syncs existing dirty records', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-flush-config-'));
  let syncs = 0;
  const log = await KafkaPartitionLog.open({
    path: join(root, 'orders.log'), topic: 'orders', partition: 0,
    maxBatchBytes: 1_000_000, flushMessages: 10n, flushMs: 0n,
  }, async (files) => {
    syncs += 1;
    await Promise.all(files.map((file) => file.datasync()));
  });
  t.after(async () => {await log.close(); await rm(root, { recursive: true, force: true });});
  await log.append(batch('first'));
  assert.equal(syncs, 0);
  await log.updateRuntimeConfig({
    maxDecompressedMessageBytes: 1_000_000, logSegmentBytes: 1_000_000, logSegmentMs: 60_000n,
    logSegmentJitterMs: 0n, fileDeleteDelayMs: 0n, retentionMs: -1n, retentionBytes: -1n,
    localRetentionMs: -1n, localRetentionBytes: -1n, remoteCopyLagMs: 0n, remoteCopyLagBytes: 0n,
    remoteStorageEnabled: false, compactionEnabled: false, minCleanableDirtyRatio: 0.5,
    minCompactionLagMs: 0n, maxCompactionLagMs: 1n, flushMessages: 1n, flushMs: 0n,
  });
  assert.equal(syncs, 1);
});

test('time-based flushes retry failed writes and honor the configured interval', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-flush-'));
  const failure = new Error('disk unavailable');
  let calls = 0;
  const log = await KafkaPartitionLog.open({
    path: join(root, 'orders.log'), topic: 'orders', partition: 0,
    maxBatchBytes: 1_000_000, flushMessages: 10n, flushMs: 60_000n,
  }, async (files) => {
    calls += 1;
    if (calls === 1) {throw failure;}
    await Promise.all(files.map((file) => file.datasync()));
  });
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  for (const time of [-1, 1.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    await assert.rejects(log.flushIfDue(time), RangeError);
  }
  assert.equal(await log.flushIfDue(), false);
  await log.append(batch('first'));
  assert.equal(calls, 0);
  assert.equal(await log.flushIfDue(), false);
  const due = Date.now() + 60_000;
  await assert.rejects(log.flushIfDue(due), (error) => error === failure);
  assert.equal(calls, 1);
  assert.equal(await log.flushIfDue(due), true);
  assert.equal(calls, 2);
  assert.equal(await log.flushIfDue(due), false);
  await log.close();
  assert.equal(await log.flushIfDue(due), false);
});

test('message-based flushes include earlier dirty segments', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-flush-segments-'));
  const synced = [];
  const log = await KafkaPartitionLog.open({
    path: join(root, 'orders.log'), topic: 'orders', partition: 0,
    maxBatchBytes: 1_000_000, logSegmentBytes: 1, flushMessages: 3n,
  }, async (files) => {
    synced.push(files.length);
    await Promise.all(files.map((file) => file.datasync()));
  });
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  await log.append(batch('first'));
  await log.append(batch('second'));
  assert.deepEqual(synced, []);
  await log.append(batch('third'));
  assert.deepEqual(synced, [3]);
  assert.equal(await log.flushIfDue(), false);
});

test('flush checks follow a log redirect after the source closes', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-flush-redirect-'));
  const options = { topic: 'orders', partition: 0, maxBatchBytes: 1_000_000, flushMessages: 10n, flushMs: 0n };
  const source = await KafkaPartitionLog.open({ ...options, path: join(root, 'source.log') });
  const target = await KafkaPartitionLog.open({ ...options, path: join(root, 'target.log') });
  t.after(async () => {
    source.finishRedirect(target);
    await Promise.all([source.close(), target.close()]);
    await rm(root, { recursive: true, force: true });
  });
  await target.append(batch('first'));
  source.beginRedirect();
  await source.close();
  const flushing = source.flushIfDue();
  source.finishRedirect(target);
  assert.equal(await flushing, true);
  assert.equal(await source.flushIfDue(), false);
});
