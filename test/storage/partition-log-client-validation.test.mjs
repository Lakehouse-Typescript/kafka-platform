import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProduceError, KafkaProtocolError } from '../../dist/errors.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

test('client appends reject malformed batches and continue processing valid requests', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-client-batch-'));
  const log = await KafkaPartitionLog.open({
    path: join(root, 'orders-0.log'), topic: 'orders', partition: 0, maxBatchBytes: 1_000_000,
    logSegmentBytes: 1_000_000, appendBatchWindowMs: 10,
  });
  t.after(async () => {await log.close(); await rm(root, { recursive: true, force: true });});
  const batch = () => Buffer.from(encodeRecordBatch([{ key: 'k', value: 'v', timestamp: 1 }], 1_000_000));
  const changed = (position, value) => {
    const bytes = batch();
    bytes.writeInt32BE(value, position);
    return bytes;
  };
  for (const [bytes, error] of [
    [Buffer.alloc(0), KafkaProtocolError], [Buffer.alloc(11), KafkaProtocolError],
    [changed(8, -1), KafkaProtocolError], [changed(8, 1_000_000), KafkaProduceError],
    [batch().subarray(0, -1), KafkaProtocolError], [changed(23, -1), KafkaProduceError],
    [changed(57, 0), KafkaProduceError], [changed(57, 2), KafkaProduceError],
  ]) {
    await assert.rejects(log.append(bytes, 1), error);
    await assert.rejects(log.appendTransactional(bytes, 1n, 0, 1), error);
  }
  const modified = batch();
  const invalid = log.append(modified, 1);
  modified.writeInt32BE(0, 57);
  const valid = log.append(batch(), 1);
  const [rejected, accepted] = await Promise.allSettled([invalid, valid]);
  assert.equal(rejected.status, 'rejected');
  assert.ok(rejected.reason instanceof KafkaProduceError);
  assert.deepEqual(accepted, { status: 'fulfilled', value: 0n });
  assert.equal(log.logEndOffset, 1n);
  assert.equal(await log.append(batch(), 1), 1n);
});

test('append batching falls back for incomplete and producer-managed record sets', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-append-planning-'));
  const log = await KafkaPartitionLog.open({
    path: join(root, 'orders-0.log'), topic: 'orders', partition: 0, maxBatchBytes: 1_000_000,
    logSegmentBytes: 1_000_000,
  });
  t.after(async () => {await log.close(); await rm(root, { recursive: true, force: true });});
  const batch = () => Buffer.from(encodeRecordBatch([{ value: 'order', timestamp: 1 }], 1_000_000));
  const changed = (change) => {const bytes = batch(); change(bytes); return bytes;};
  assert.equal(log.batchableAppendOffsetSpan(Buffer.concat([batch(), batch()]), 1), 2n);
  for (const [bytes, epoch] of [
    [Buffer.alloc(0), 1], [Buffer.alloc(3), 1], [batch().subarray(0, -1), 1], [batch(), -1],
    [changed((bytes) => bytes.writeInt32BE(-1, 8)), 1],
    [changed((bytes) => bytes.writeInt32BE(1_000_000, 8)), 1],
    [changed((bytes) => bytes.writeBigInt64BE(7n, 43)), 1],
    [changed((bytes) => bytes.writeInt16BE(0x10, 21)), 1],
    [changed((bytes) => bytes.writeInt32BE(-1, 23)), 1],
  ]) {
    assert.equal(log.batchableAppendOffsetSpan(bytes, epoch), undefined);
  }
  assert.equal(await log.append(batch(), 1), 0n);
});

