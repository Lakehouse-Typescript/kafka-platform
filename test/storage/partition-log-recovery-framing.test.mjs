import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

const batch = (value) => encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000);

test('recovery preserves committed records when framing is damaged', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-recovery-framing-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  for (const damage of ['length', 'offset', 'partial', 'checksum']) {
    const path = join(root, damage + '.log');
    const options = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
    const first = batch('first');
    const log = await KafkaPartitionLog.open(options);
    await log.append(first, 1);
    await log.append(batch('second'), 1);
    await log.advanceHighWatermark(2n);
    await log.close();
    await rm(path + '.clean', { force: true });

    const original = await readFile(path);
    let damaged = Buffer.from(original);
    if (damage === 'partial') { damaged = damaged.subarray(0, damaged.length - 1); }
    else if (damage === 'length') { damaged.writeInt32BE(0, first.length + 8); }
    else if (damage === 'offset') { damaged.writeBigInt64BE(42n, first.length); }
    else { damaged[damaged.length - 1] ^= 0xff; }
    await writeFile(path, damaged);
    await assert.rejects(KafkaPartitionLog.open(options));
    assert.deepEqual(await readFile(path), damaged);
    await writeFile(path, original);
    const recovered = await KafkaPartitionLog.open(options);
    try {
      assert.equal(recovered.logEndOffset, 2n);
      assert.equal(recovered.highWatermark, 2n);
      const records = decodeRecordSetWithPosition((await recovered.fetch(0n, 1_000_000)).records).records;
      assert.deepEqual(records.map(({ value }) => Buffer.from(value).toString()), ['first', 'second']);
    } finally {
      await recovered.close();
    }
  }
});

test('recovery truncates an incomplete uncommitted tail', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-recovery-tail-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'orders.log');
  const options = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
  const first = batch('first');
  const log = await KafkaPartitionLog.open(options);
  await log.append(first, 1);
  await log.append(batch('second'), 1);
  await log.advanceHighWatermark(1n);
  await log.close();
  await rm(path + '.clean', { force: true });
  const original = await readFile(path);
  await writeFile(path, original.subarray(0, original.length - 1));
  const recovered = await KafkaPartitionLog.open(options);
  try {
    assert.equal(recovered.logEndOffset, 1n);
    assert.equal(recovered.highWatermark, 1n);
    assert.equal((await readFile(path)).length, first.length);
  } finally {
    await recovered.close();
  }
});

test('recovery preserves damaged older segments', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-recovery-older-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const damage of ['length', 'offset', 'partial', 'checksum']) {
    const path = join(root, damage + '.log');
    const options = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000, logSegmentBytes: 1 };
    const log = await KafkaPartitionLog.open(options);
    await log.append(batch('first'), 1);
    await log.append(batch('second'), 1);
    await log.advanceHighWatermark(2n);
    await log.close();
    await rm(path + '.clean', { force: true });
    const original = await readFile(path);
    let damaged = Buffer.from(original);
    if (damage === 'partial') { damaged = damaged.subarray(0, damaged.length - 1); }
    else if (damage === 'length') { damaged.writeInt32BE(0, 8); }
    else if (damage === 'offset') { damaged.writeBigInt64BE(42n, 0); }
    else { damaged[damaged.length - 1] ^= 0xff; }
    await writeFile(path, damaged);
    await assert.rejects(KafkaPartitionLog.open(options));
    assert.deepEqual(await readFile(path), damaged);
    await writeFile(path, original);
    const recovered = await KafkaPartitionLog.open(options);
    try {
      assert.equal(recovered.logEndOffset, 2n);
      assert.equal(recovered.highWatermark, 2n);
    } finally {
      await recovered.close();
    }
  }
});
