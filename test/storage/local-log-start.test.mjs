import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { crc32c } from '../../dist/protocol/crc32c.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

const options = (path, remoteStorageEnabled = true) => ({
  path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000, logSegmentBytes: 1,
  remoteStorageEnabled, fileDeleteDelayMs: 0n,
});

function checkpoint(offset) {
  const bytes = Buffer.alloc(16);
  bytes.write('KLS1', 0, 'ascii');
  bytes.writeBigInt64BE(offset, 4);
  bytes.writeUInt32BE(crc32c(bytes.subarray(0, 12)), 12);
  return bytes;
}

test('local log start checkpoints recover retained offsets and reject invalid files', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-local-start-'));
  const path = join(root, 'orders.log');
  let log;
  t.after(async () => { await log?.close(); await rm(root, { recursive: true, force: true }); });
  log = await KafkaPartitionLog.open(options(path));
  for (const value of ['one', 'two', 'three']) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(3n);
  await assert.rejects(log.advanceLocalLogStartOffset(-1n), /non-negative/u);
  await assert.rejects(log.advanceLocalLogStartOffset(4n), /stable log bounds/u);
  await log.advanceLocalLogStartOffset(2n);
  await log.advanceLocalLogStartOffset(1n);
  await log.close();
  log = undefined;
  const saved = await readFile(`${path}.localstart`);
  assert.deepEqual(saved, checkpoint(2n));

  for (const [bytes, message] of [
    [Buffer.of(1, 2, 3), /local log start offset .*invalid format/u],
    [Buffer.from(saved).fill(0, 12), /local log start offset .*invalid format/u],
    [checkpoint(-1n), /local log start offset .*outside the stable log bounds/u],
    [checkpoint(4n), /local log start offset .*outside the stable log bounds/u],
  ]) {
    await writeFile(`${path}.localstart`, bytes);
    await assert.rejects(KafkaPartitionLog.open(options(path)), message);
  }
  await rm(`${path}.localstart`);
  await mkdir(`${path}.localstart`);
  await assert.rejects(KafkaPartitionLog.open(options(path)), /local log start offset .*could not be read/u);
  await rm(`${path}.localstart`, { recursive: true });
  await writeFile(`${path}.localstart`, saved);
  log = await KafkaPartitionLog.open(options(path));
  assert.equal(log.logStartOffset, 0n);
  assert.equal(log.localLogStartOffset, 2n);
  assert.equal(log.highWatermark, 3n);
});

test('local retention requires remote storage and an open log', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-local-start-disabled-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders.log'), false));
  t.after(async () => { await log.close(); await rm(root, { recursive: true, force: true }); });
  await log.cleanupLocalSegments([{ baseOffset: 0n, endOffset: 0n }], 1000);
  assert.equal(log.localLogStartOffset, 0n);
  await assert.rejects(log.advanceLocalLogStartOffset(0n), /requires remote storage/u);
  await log.close();
  await assert.rejects(log.advanceLocalLogStartOffset(0n), /closed/u);
});

test('local retention waits until copied segments pass the time limit', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-local-retention-time-'));
  const logOptions = {
    ...options(join(root, 'orders.log')), retentionMs: -1n, retentionBytes: -1n,
    localRetentionMs: 10n, localRetentionBytes: -1n,
  };
  let log = await KafkaPartitionLog.open(logOptions);
  t.after(async () => { await log.close(); await rm(root, { recursive: true, force: true }); });
  for (const timestamp of [100, 200, 300]) {
    await log.append(encodeRecordBatch([{ value: String(timestamp), timestamp }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(3n);
  const copied = [{ baseOffset: 0n, endOffset: 0n }, { baseOffset: 1n, endOffset: 1n }];
  await log.cleanupLocalSegments(copied, 110);
  assert.equal(log.localLogStartOffset, 0n);
  await log.cleanupLocalSegments(copied, 111);
  assert.equal(log.localLogStartOffset, 1n);
  await log.cleanupLocalSegments(copied, 210);
  assert.equal(log.localLogStartOffset, 1n);
  await log.cleanupLocalSegments(copied, 211);
  assert.equal(log.localLogStartOffset, 2n);
  assert.equal(log.logStartOffset, 0n);
  await log.close();
  log = await KafkaPartitionLog.open(logOptions);
  assert.equal(log.localLogStartOffset, 2n);
  assert.equal(log.logStartOffset, 0n);
});

test('recovery retains the snapshot boundary when the local checkpoint lags', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-local-start-recovery-'));
  const path = join(root, 'orders.log');
  const logOptions = { ...options(path), logSegmentBytes: 220 };
  let log;
  t.after(async () => { await log?.close(); await rm(root, { recursive: true, force: true }); });
  log = await KafkaPartitionLog.open(logOptions);
  for (const value of ['x'.repeat(200), 'two', 'three', 'four']) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(4n);
  await log.advanceLocalLogStartOffset(2n);
  await log.close();
  log = undefined;

  // The state snapshot is durable before the local checkpoint is replaced.
  await writeFile(`${path}.localstart`, checkpoint(0n));
  log = await KafkaPartitionLog.open(logOptions);
  assert.equal(log.logStartOffset, 0n);
  assert.equal(log.localLogStartOffset, 2n);
  assert.equal(log.highWatermark, 4n);
  assert.equal(log.logEndOffset, 4n);
});

test('local retention preserves the global checkpoint after a local checkpoint is lost', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-local-checkpoint-loss-'));
  const path = join(root, 'orders.log');
  const logOptions = { ...options(path), logSegmentBytes: 320, localRetentionMs: 0n };
  let log = await KafkaPartitionLog.open(logOptions);
  t.after(async () => { await log?.close(); await rm(root, { recursive: true, force: true }); });
  for (let index = 0; index < 6; index += 1) {
    await log.append(encodeRecordBatch([{ value: 'x'.repeat(80), timestamp: 1 }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(6n);
  await log.advanceLogStartOffset(2n);
  await log.advanceLocalLogStartOffset(3n);
  await log.close();
  log = undefined;
  await rm(`${path}.localstart`);

  log = await KafkaPartitionLog.open(logOptions);
  assert.equal(log.logStartOffset, 2n);
  assert.equal(log.localLogStartOffset, 3n);
  await log.cleanupLocalSegments([{ baseOffset: 2n, endOffset: 3n }], 1000);
  assert.equal(log.localLogStartOffset, 4n);
  await log.close();
  log = await KafkaPartitionLog.open(logOptions);
  assert.equal(log.logStartOffset, 2n);
  assert.equal(log.localLogStartOffset, 4n);
  assert.equal(log.logEndOffset, 6n);
});

test('local retention preserves remote leader epochs while global retention trims them on recovery', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-retained-epochs-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  for (const remote of [false, true]) {
    const logOptions = options(join(root, `${remote}.log`), remote);
    let log = await KafkaPartitionLog.open(logOptions);
    try {
      for (let epoch = 1; epoch <= 4; epoch += 1) {
        await log.append(encodeRecordBatch([{value: String(epoch), timestamp: epoch}], 1_000_000), epoch);
      }
      await log.advanceHighWatermark(4n);
      if (remote) {
        await log.advanceLocalLogStartOffset(2n);
      } else {
        await log.advanceLogStartOffset(2n);
      }
      await log.close();
      log = await KafkaPartitionLog.open(logOptions);
      assert.equal(log.logStartOffset, remote ? 0n : 2n);
      assert.equal(log.localLogStartOffset, 2n);
      assert.equal(log.hasLeaderEpoch(1), remote);
      assert.deepEqual(log.endOffsetForEpoch(2), {epoch: 2, endOffset: 2n});
      assert.deepEqual(log.endOffsetForEpoch(4), {epoch: 4, endOffset: 4n});
    } finally {
      await log.close();
    }
  }
});
