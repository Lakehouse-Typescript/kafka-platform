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
  remoteStorageEnabled, segmentDeleteDelayMs: 0,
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
  await assert.rejects(log.advanceLocalLogStartOffset(0n), /requires remote storage/u);
  await log.close();
  await assert.rejects(log.advanceLocalLogStartOffset(0n), /closed/u);
});
