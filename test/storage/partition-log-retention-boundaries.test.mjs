import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

const options = (path, overrides = {}) => ({
  path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000, ...overrides,
});

test('segments without timestamps roll using their creation time', async (t) => {
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const root = await mkdtemp(join(tmpdir(), 'kafka-timestamp-free-segments-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders.log'), {
    logSegmentMs: 10n, logSegmentJitterMs: 0n, retentionMs: -1n,
  }));
  t.after(async () => {await log.close(); await rm(root, {recursive: true, force: true});});

  now = log.segments[0].createdAtMs;
  await append(log, 'first', 'one', -1);
  now += 9;
  await append(log, 'second', 'two', -1);
  assert.deepEqual(log.segments.map(({baseOffset}) => baseOffset), [0n]);
  now += 1;
  await append(log, 'third', 'three', -1);
  assert.deepEqual(log.segments.map(({baseOffset}) => baseOffset), [0n, 2n]);
  assert.equal(log.logEndOffset, 3n);
});

async function append(log, key, value, timestamp) {
  await log.append(encodeRecordBatch([{key, value, timestamp}], 1_000_000), 1);
}

test('local retention validates ranges and preserves segments without a matching remote copy', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-local-retention-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders.log'), {
    logSegmentBytes: 1, remoteStorageEnabled: true, localRetentionMs: 0n, fileDeleteDelayMs: 0n,
  }));
  t.after(async () => {await log.close(); await rm(root, {recursive: true, force: true});});
  for (const value of ['one', 'two', 'three']) {await append(log, value, value, 1);}
  await log.advanceHighWatermark(3n);

  for (const [segments, now] of [
    [null, 1000], [[], -1], [[null], 1000],
    [[{baseOffset: -1n, endOffset: 0n}], 1000],
    [[{baseOffset: 1n, endOffset: 0n}], 1000],
    [[{baseOffset: 0n, endOffset: 0n, customMetadata: 'invalid'}], 1000],
  ]) {
    await assert.rejects(log.cleanupLocalSegments(segments, now), /retention input is invalid/u);
  }
  await log.cleanupLocalSegments([{baseOffset: 0n, endOffset: 0n, customMetadata: Uint8Array.of(0)}], 1000);
  assert.equal(log.localLogStartOffset, 0n);
  await log.cleanupLocalSegments([{baseOffset: 0n, endOffset: 0n}], 1000);
  assert.equal(log.localLogStartOffset, 1n);
  assert.equal(log.logStartOffset, 0n);
  await log.close();
  await assert.rejects(log.cleanupLocalSegments([], 1000), /closed/u);
});

test('compaction respects a retained start inside a segment', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-compaction-start-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders.log'), {
    logSegmentBytes: 1_000_000, compactionEnabled: true, minCleanableDirtyRatio: 0, maxCompactionLagMs: 1n,
  }));
  t.after(async () => {await log.close(); await rm(root, {recursive: true, force: true});});
  await append(log, 'order', 'expired', 100);
  await append(log, 'order', 'current', 200);
  await append(log, 'other', 'kept', 300);
  await log.advanceHighWatermark(3n);
  await log.advanceLogStartOffset(1n);
  await log.compactSegments(10n, 1000);
  const records = decodeRecordSetWithPosition((await log.fetch(1n, 1_000_000)).records).records;
  assert.deepEqual(records.map(({offset, value}) => [offset, Buffer.from(value).toString()]), [
    [1n, 'current'], [2n, 'kept'],
  ]);
  assert.equal(log.logStartOffset, 1n);
});

test('compaction preserves records before the retained start inside a batch', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-compaction-batch-start-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders.log'), {
    logSegmentBytes: 1_000_000, compactionEnabled: true, minCleanableDirtyRatio: 0, maxCompactionLagMs: 1n,
  }));
  t.after(async () => {await log.close(); await rm(root, {recursive: true, force: true});});
  await log.append(encodeRecordBatch([
    {key: 'expired', value: 'before start', timestamp: 100},
    {key: 'order', value: 'old', timestamp: 100},
  ], 1_000_000), 1);
  await append(log, 'order', 'current', 200);
  await append(log, 'other', 'kept', 300);
  await log.advanceHighWatermark(4n);
  await log.advanceLogStartOffset(1n);
  await log.compactSegments(10n, 1000);
  const records = decodeRecordSetWithPosition((await log.fetch(1n, 1_000_000)).records).records;
  assert.deepEqual(records.map(({offset, value}) => [offset, Buffer.from(value).toString()]), [
    [2n, 'current'], [3n, 'kept'],
  ]);
  assert.equal(log.logStartOffset, 1n);
});

test('a fetch queued behind retention does not block retained segment pruning', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-retention-fetch-race-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders.log'), {
    logSegmentBytes: 1,
    retentionMs: 10n,
    fileDeleteDelayMs: 0n,
  }));
  t.after(async () => {await log.close(); await rm(root, {recursive: true, force: true});});

  await append(log, 'old-a', 'a', 1);
  await append(log, 'old-b', 'b', 2);
  await append(log, 'fresh', 'c', 100);
  await log.advanceHighWatermark(3n);

  let releaseSnapshot;
  let enterSnapshot;
  const snapshotEntered = new Promise((resolve) => {enterSnapshot = resolve;});
  const originalAdvanceStateSnapshot = log.advanceStateSnapshot.bind(log);
  log.advanceStateSnapshot = async (...args) => {
    enterSnapshot();
    await new Promise((resolve) => {releaseSnapshot = resolve;});
    return originalAdvanceStateSnapshot(...args);
  };

  const retention = log.cleanupExpiredSegments(100);
  await snapshotEntered;
  const fetch = log.fetch(2n, 1_000_000);
  releaseSnapshot();

  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error('Fetch blocked retention pruning')), 2_000);
  });
  try {
    const [, fetched] = await Promise.race([Promise.all([retention, fetch]), timeout]);
    assert.equal(log.logStartOffset, 2n);
    assert.deepEqual(decodeRecordSetWithPosition(fetched.records).records.map(({offset}) => offset), [2n]);
  } finally {
    clearTimeout(timer);
  }
});

test('retention operations wait for a relocated log', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-retention-redirect-'));
  const source = await KafkaPartitionLog.open(options(join(root, 'source.log')));
  const target = await KafkaPartitionLog.open(options(join(root, 'target.log'), {remoteStorageEnabled: true}));
  t.after(async () => {
    await Promise.all([source.close(), target.close()]);
    await rm(root, {recursive: true, force: true});
  });
  source.beginRedirect();
  await source.close();
  const operations = Promise.all([
    source.advanceLogStartOffset(0n), source.advanceLocalLogStartOffset(0n),
    source.cleanupExpiredSegments(1000), source.cleanupLocalSegments([], 1000), source.compactSegments(0n, 1000),
  ]);
  source.finishRedirect(target);
  await operations;
  assert.equal(target.logStartOffset, 0n);
  assert.equal(target.localLogStartOffset, 0n);
});

test('fetch skips compacted gaps and respects the byte limit for a partial batch', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-compacted-fetch-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders.log'), {
    logSegmentBytes: 1, compactionEnabled: true, minCleanableDirtyRatio: 0, maxCompactionLagMs: 1n,
  }));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  const write = (entries, timestamp) => log.append(encodeRecordBatch(
    entries.map(([key, value]) => ({ key, value, timestamp })), 1_000_000,
  ), 1);
  await write([['a', 'kept'], ['b', 'old'], ['c', 'old']], 100);
  await write([['b', 'new'], ['c', 'new']], 200);
  await write([['d', 'new']], 300);
  await log.advanceHighWatermark(6n);
  await log.compactSegments(0n, 1000);

  const offsets = (fetched) => fetched.records === null
    ? []
    : decodeRecordSetWithPosition(fetched.records).records.map(({ offset }) => offset);
  assert.deepEqual(offsets(await log.fetch(1n, 1_000_000)), [3n, 4n, 5n]);
  assert.deepEqual(offsets(await log.fetch(4n, 1_000_000)), [4n, 5n]);
  assert.deepEqual(offsets(await log.fetch(4n, 1, false)), []);
});

test('retention keeps an open transaction until its marker is stable', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-retention-transaction-'));
  const path = join(root, 'orders.log');
  let log = await KafkaPartitionLog.open(options(path, {
    logSegmentBytes: 1, retentionMs: 1n, fileDeleteDelayMs: 0n,
  }));
  t.after(async () => {await log.close(); await rm(root, {recursive: true, force: true});});
  const transaction = encodeRecordBatch([{key: 'order', value: 'pending', timestamp: 1}], 1_000_000, {
    producerId: 31n, producerEpoch: 0, baseSequence: 0, isTransactional: true,
  });
  const marker = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 0), value: Uint8Array.of(0, 1, 0, 0, 0, 7), timestamp: 1,
  }], 1_000_000, {producerId: 31n, producerEpoch: 0, isTransactional: true, isControlBatch: true});

  await append(log, 'old', 'expired', 1);
  assert.equal(await log.appendTransactional(transaction, 31n, 0, 1), 1n);
  await append(log, 'later', 'record', 1);
  await log.advanceHighWatermark(3n);
  assert.equal(log.lastStableOffset, 1n);
  await log.cleanupExpiredSegments(1000);
  assert.equal(log.logStartOffset, 1n);

  await log.appendTransactionMarker(marker, 31n, 0, false, 1);
  await append(log, 'after', 'record', 1);
  await log.advanceHighWatermark(5n);
  assert.equal(log.lastStableOffset, 5n);
  await log.cleanupExpiredSegments(1000);
  assert.equal(log.logStartOffset, 4n);
  await log.close();
  log = await KafkaPartitionLog.open(options(path, {
    logSegmentBytes: 1, retentionMs: 1n, fileDeleteDelayMs: 0n,
  }));
  assert.equal(log.logStartOffset, 4n);
  assert.equal(log.logEndOffset, 5n);
});

test('remote export and retention process a long sequence of segments in order', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-many-segments-'));
  const config = options(join(root, 'orders.log'), {
    logSegmentBytes: 1, retentionMs: 1n, fileDeleteDelayMs: 0n,
  });
  let log = await KafkaPartitionLog.open(config);
  t.after(async () => {await log.close(); await rm(root, {recursive: true, force: true});});
  for (let index = 0; index < 67; index += 1) {
    await append(log, String(index), String(index), 1);
  }
  await log.advanceHighWatermark(67n);

  const exported = [];
  const count = await log.withCompletedRemoteLogSegments(async ({baseOffset, endOffset}) => {
    exported.push([baseOffset, endOffset]);
  });
  assert.equal(count, 66);
  assert.deepEqual(exported, Array.from({length: 66}, (_, index) => [BigInt(index), BigInt(index)]));

  await log.cleanupExpiredSegments(1000);
  assert.equal(log.logStartOffset, 66n);
  await log.close();
  log = await KafkaPartitionLog.open(config);
  assert.equal(log.logStartOffset, 66n);
  assert.equal(log.logEndOffset, 67n);
  const records = decodeRecordSetWithPosition((await log.fetch(66n, 1_000_000)).records).records;
  assert.deepEqual(records.map(({offset, value}) => [offset, Buffer.from(value).toString()]), [[66n, '66']]);
});
