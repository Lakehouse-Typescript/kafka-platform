import assert from 'node:assert/strict';
import { mkdir, mkdtemp, open, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { hasLogFiles, removeLogFiles } from '../../dist/storage/log-manager-internal.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

test('log file removal is scoped to the exact log stem and propagates filesystem errors', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-files-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'orders.log');
  const missing = join(root, 'missing', 'orders.log');
  assert.equal(await hasLogFiles(missing), false);
  await removeLogFiles(missing);

  for (const name of ['orders.log', 'orders.log.offset-index', 'orders.log.segment.1', 'orders.log2', 'other.log']) {
    await writeFile(join(root, name), name);
  }
  assert.equal(await hasLogFiles(path), true);
  await removeLogFiles(path);
  assert.equal(await hasLogFiles(path), false);
  assert.deepEqual((await readdir(root)).sort(), ['orders.log2', 'other.log']);

  const invalidParent = join(root, 'other.log', 'orders.log');
  await assert.rejects(hasLogFiles(invalidParent), { code: 'ENOTDIR' });
  await assert.rejects(removeLogFiles(invalidParent), { code: 'ENOTDIR' });
  await mkdir(path);
  await assert.rejects(removeLogFiles(path), (error) => ['EISDIR', 'EPERM'].includes(error.code));
});

test('clean shutdown markers require existing segments with matching sizes and indexes', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-clean-segment-'));
  const path = join(root, 'orders.log');
  const log = await KafkaPartitionLog.open({ path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 });
  t.after(async () => {await log.close(); await rm(root, { recursive: true, force: true });});
  await log.append(encodeRecordBatch([{ value: 'record', timestamp: 1 }], 1_000_000), 1);
  const segment = log.segments[0];
  await log.close();
  assert.ok(segment.batchIndexChecksum !== undefined);
  await rm(`${path}.clean`);

  for (const segments of [
    [], [{ ...segment, batchIndexChecksum: undefined }],
    [{ ...segment, path: join(root, 'missing.log') }], [{ ...segment, size: segment.size + 1 }],
  ]) {
    assert.equal(await log.writeCleanShutdownMarker(segments), false);
    await assert.rejects(readFile(`${path}.clean`), { code: 'ENOENT' });
  }
  assert.equal(await log.writeCleanShutdownMarker([segment]), true);
  assert.equal((await readFile(`${path}.clean`)).subarray(0, 4).toString(), 'KCL1');
});

test('index reads report premature EOF and index cleanup propagates filesystem failures', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-index-io-'));
  const path = join(root, 'orders.log');
  const log = await KafkaPartitionLog.open({ path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 });
  t.after(async () => {await log.close(); await rm(root, { recursive: true, force: true });});
  const data = join(root, 'index-data');
  await writeFile(data, Buffer.from([1, 2, 3]));
  const file = await open(data, 'r');
  try {
    const target = Buffer.alloc(2);
    await log.readExactFileRegion(file, target, 1);
    assert.deepEqual(target, Buffer.from([2, 3]));
    await assert.rejects(log.readExactFileRegion(file, Buffer.alloc(3), 1), /ended unexpectedly/u);
  } finally {
    await file.close();
  }

  const segment = log.segments[0];
  await rm(`${path}.offset-index`, { force: true });
  await mkdir(`${path}.offset-index`);
  try {
    await assert.rejects(log.deleteSegmentIndexes(segment), (cause) => ['EISDIR', 'EPERM'].includes(cause.code));
  } finally {
    await rm(`${path}.offset-index`, { recursive: true });
  }
});
