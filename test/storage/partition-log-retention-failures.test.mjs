import assert from 'node:assert/strict';
import fs, { mkdtemp, rm } from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

test('retention retries a failed segment move and tolerates index cleanup failures', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-retention-retry-'));
  const options = { path: join(root, 'orders.log'), topic: 'orders', partition: 0,
    maxBatchBytes: 1_000_000, logSegmentBytes: 1, fileDeleteDelayMs: 60_000n };
  let log = await KafkaPartitionLog.open(options);
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  for (const value of ['first', 'second', 'third']) {
    await log.append(encodeRecordBatch([{ key: 'key', value, timestamp: 100 }], options.maxBatchBytes));
  }
  await log.advanceHighWatermark(3n);
  assert.equal(log.segments.length, 3);
  const second = log.segments[1];
  const rename = fs.rename;
  const open = fs.open;
  let failedMove = false;
  let moved = false;
  let failedIndex = false;
  let failedDirectoryOpens = 0;
  fs.rename = async (from, to) => {
    if (from === second.path && !failedMove) {
      failedMove = true;
      throw Object.assign(new Error('segment busy'), { code: 'EIO' });
    }
    if (from === log.offsetIndexPath(second)) {
      failedIndex = true;
      throw Object.assign(new Error('index busy'), { code: 'EIO' });
    }
    await rename(from, to);
    if (from === second.path) {moved = true;}
  };
  fs.open = async (path, flags, ...args) => {
    if (moved && path === root && flags === 'r') {
      failedDirectoryOpens += 1;
      throw Object.assign(new Error('directory unavailable'), { code: 'EIO' });
    }
    return open(path, flags, ...args);
  };
  syncBuiltinESMExports();
  try {
    await log.advanceLogStartOffset(2n);
    assert.equal(failedMove, true);
    assert.equal(log.logStartOffset, 2n);
    assert.deepEqual(log.segments.map(({ baseOffset }) => baseOffset), [1n, 2n]);
    await log.advanceLogStartOffset(2n);
    assert.equal(moved, true);
    assert.equal(failedIndex, true);
    assert.equal(failedDirectoryOpens, 2);
    assert.deepEqual(log.segments.map(({ baseOffset }) => baseOffset), [2n]);
  } finally {
    fs.rename = rename;
    fs.open = open;
    syncBuiltinESMExports();
  }
  await log.close();
  log = await KafkaPartitionLog.open(options);
  const records = decodeRecordSetWithPosition((await log.fetch(2n, options.maxBatchBytes)).records).records;
  assert.deepEqual(records.map(({ value }) => Buffer.from(value).toString()), ['third']);
});
