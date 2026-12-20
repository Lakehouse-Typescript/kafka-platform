import assert from 'node:assert/strict';
import { mkdtemp, readFile, rename, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { decodeCleanShutdownMarker, encodeCleanShutdownMarker } from '../../dist/storage/partition-log-format.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

const options = (path, overrides = {}) => ({
  path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000, ...overrides,
});
const batch = (value) => encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000);

test('recovery requires checkpoints that cover retained segments', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-checkpoint-loss-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'orders.log');
  const config = options(path, { logSegmentBytes: 1 });
  const log = await KafkaPartitionLog.open(config);
  for (const value of ['removed', 'retained', 'latest']) {await log.append(batch(value), 1);}
  await log.advanceHighWatermark(3n);
  await log.advanceLogStartOffset(1n);
  await log.close();

  const snapshot = await readFile(path + '.producer-state');
  await rm(path + '.producer-state');
  await assert.rejects(KafkaPartitionLog.open(config), /producer state .*does not cover its retained log/u);
  await writeFile(path + '.producer-state', snapshot);

  const checkpoints = ['.highwatermark', '.logstart'];
  const saved = await Promise.all(checkpoints.map((suffix) => readFile(path + suffix)));
  for (const suffix of checkpoints) {await rm(path + suffix);}
  await assert.rejects(KafkaPartitionLog.open(config), /log start offset .*exceeds its high watermark/u);
  for (const [index, suffix] of checkpoints.entries()) {await writeFile(path + suffix, saved[index]);}

  const recovered = await KafkaPartitionLog.open(config);
  try {
    assert.equal(recovered.logStartOffset, 1n);
    assert.equal(recovered.highWatermark, 3n);
    const records = decodeRecordSetWithPosition((await recovered.fetch(1n, 1_000_000)).records).records;
    assert.deepEqual(records.map(({ value }) => Buffer.from(value).toString()), ['retained', 'latest']);
  } finally {
    await recovered.close();
  }
});

test('a clean index that does not cover the segment falls back to log recovery', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-index-coverage-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'orders.log');
  const config = options(path);
  const log = await KafkaPartitionLog.open(config);
  await log.append(batch('retained'), 1);
  await log.advanceHighWatermark(1n);
  await log.close();

  const index = await readFile(path + '.batch-index');
  const entryLengthOffset = 28 + 44;
  index.writeUInt32BE(index.readUInt32BE(entryLengthOffset) - 1, entryLengthOffset);
  await writeFile(path + '.batch-index', index);
  const recover = t.mock.method(KafkaPartitionLog.prototype, 'recover');
  const restored = await KafkaPartitionLog.open(config);
  try {
    assert.equal(recover.mock.callCount(), 1);
    assert.equal(restored.logEndOffset, 1n);
    const records = decodeRecordSetWithPosition((await restored.fetch(0n, 1_000_000)).records).records;
    assert.equal(Buffer.from(records[0].value).toString(), 'retained');
  } finally {
    await restored.close();
  }
});

test('recovery skips a gap covered by the retained state snapshot', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-snapshot-covered-gap-'));
  const path = join(root, 'orders.log');
  const config = options(path, { logSegmentBytes: 1, fileDeleteDelayMs: 0n });
  let log = await KafkaPartitionLog.open(config);
  t.after(async () => {
    await log?.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });

  for (const value of ['first', 'stale', 'removed', 'retained']) {await log.append(batch(value), 1);}
  await log.advanceHighWatermark(4n);
  const stalePath = `${path}.segment.${'1'.padStart(20, '0')}`;
  const staleSegment = await readFile(stalePath);
  await log.advanceLogStartOffset(3n);
  await log.close();
  await writeFile(stalePath, staleSegment);
  await rm(`${path}.clean`, { force: true });

  log = await KafkaPartitionLog.open(config);
  assert.equal(log.logStartOffset, 3n);
  assert.equal(log.logEndOffset, 4n);
  const records = decodeRecordSetWithPosition((await log.fetch(3n, 1_000_000)).records).records;
  assert.deepEqual(records.map(({ offset, value }) => [offset, Buffer.from(value).toString()]), [[3n, 'retained']]);
  await assert.rejects(readFile(stalePath), { code: 'ENOENT' });
});

test('clean markers cannot hide gaps or empty intermediate segments', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-clean-segment-sequence-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const recover = t.mock.method(KafkaPartitionLog.prototype, 'recover');

  for (const damage of ['gap', 'empty']) {
    const path = join(root, damage + '.log');
    const config = options(path, { logSegmentBytes: 1 });
    const log = await KafkaPartitionLog.open(config);
    for (const value of ['first', 'second', 'third']) {await log.append(batch(value), 1);}
    await log.advanceHighWatermark(3n);
    await log.close();

    const marker = decodeCleanShutdownMarker(await readFile(path + '.clean'));
    const index = damage === 'gap' ? 2 : 1;
    const segmentPath = (offset) => path + '.segment.' + String(offset).padStart(20, '0');
    const originalPath = segmentPath(index);
    const changedPath = damage === 'gap' ? segmentPath(5) : originalPath;
    if (damage === 'gap') {await rename(originalPath, changedPath);}
    else {await writeFile(changedPath, new Uint8Array());}
    const changed = await stat(changedPath, { bigint: true });
    marker[index] = {
      ...marker[index],
      baseOffset: damage === 'gap' ? 5n : BigInt(index),
      dataSize: Number(changed.size),
      mtimeNs: changed.mtimeNs,
      ctimeNs: changed.ctimeNs,
      ...(damage === 'empty' ? { batchCount: 0, batchIndexChecksum: 0 } : {}),
    };
    await writeFile(path + '.clean', encodeCleanShutdownMarker(marker));
    const previousRecoveries = recover.mock.callCount();
    await assert.rejects(KafkaPartitionLog.open(config),
      damage === 'gap' ? /discontinuous segment sequence/u : /empty non-final segment/u);
    assert.equal(recover.mock.callCount(), previousRecoveries + 1, damage);
  }
});
