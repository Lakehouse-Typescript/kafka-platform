import assert from 'node:assert/strict';
import test from 'node:test';
import fsPromises, { appendFile, mkdir, mkdtemp, readFile, readdir, rename, rm, unlink, writeFile } from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { KafkaCorruptMessageError, KafkaProtocolError } from '../../dist/errors.js';
import { crc32c } from '../../dist/protocol/crc32c.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { decodeCleanShutdownMarker, encodeCleanShutdownMarker } from '../../dist/storage/partition-log-format.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

function options(path, overrides = {}) {
  return {
    path,
    topic: 'orders',
    partition: 0,
    maxBatchBytes: 1_000_000,
    logSegmentBytes: 100,
    ...overrides,
  };
}

function batch(key, value, timestamp) {
  return encodeRecordBatch([{ key, value, timestamp }], 1_000_000, {
    baseTimestamp: timestamp,
  });
}

function transactionalBatch(key, value, timestamp, options = {}) {
  return encodeRecordBatch([{ key, value, timestamp }], 1_000_000, {
    baseTimestamp: timestamp,
    producerId: 31n,
    producerEpoch: 0,
    baseSequence: 0,
    isTransactional: true,
    ...options,
  });
}

function transactionMarker(producerId, producerEpoch, controlType, timestamp) {
  return encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, controlType),
    value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], 1_000_000, {
    baseTimestamp: timestamp,
    producerId,
    producerEpoch,
    isTransactional: true,
    isControlBatch: true,
  });
}

test('transaction verification releases the append queue for markers and rechecks after a marker', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-verification-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders-0.log'), { logSegmentBytes: 1_000_000 }));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  const timestamp = Date.now();
  await log.appendTransactional(transactionalBatch('first', 'value', timestamp), 31n, 0, 1);
  let verifications = 0;
  const verify = async () => {
    verifications += 1;
    if (verifications === 1) {
      let timer;
      try {
        await Promise.race([
          log.appendTransactionMarker(transactionMarker(31n, 0, 1, timestamp + 1), 31n, 0, true, 1),
          new Promise((_, reject) => {
            timer = setTimeout(() => reject(new Error('Marker blocked by transaction verification')), 2_000);
          }),
        ]);
      } finally {
        clearTimeout(timer);
      }
    }
  };
  const nextBatch = transactionalBatch('second', 'value', timestamp + 2, { producerId: 32n });
  assert.equal(await log.appendTransactional(nextBatch, 32n, 0, 1, verify), 2n);
  assert.equal(verifications, 2);
  const followingBatch = transactionalBatch('third', 'value', timestamp + 3, { producerId: 32n, baseSequence: 1 });
  assert.equal(await log.appendTransactional(followingBatch, 32n, 0, 1, verify), 3n);
  assert.equal(verifications, 2);
});

test('partition log batches concurrent non-idempotent appends into one durable write', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-append-batch-'));
  const path = join(root, 'orders-0.log');
  let syncCalls = 0;
  const log = await KafkaPartitionLog.open(options(path, { logSegmentBytes: 1_000_000 }), async (files) => {
    syncCalls += 1;
    await Promise.all(files.map((file) => file.datasync()));
  });
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  const appends = ['one', 'two', 'three', 'four'].map((value, index) =>
    log.append(batch(value, value, 100 + index), 1));

  assert.deepEqual(await Promise.all(appends), [0n, 1n, 2n, 3n]);
  assert.equal(syncCalls, 1);
  assert.equal(log.logEndOffset, 4n);
  const fetched = await log.fetch(0n, 1_000_000);
  assert.deepEqual(decodeRecordSetWithPosition(fetched.records).records.map(({ offset }) => offset), [0n, 1n, 2n, 3n]);
});

test('partition log batches appends that arrive on different turns inside the configured window', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-append-window-'));
  const path = join(root, 'orders-0.log');
  let syncCalls = 0;
  const log = await KafkaPartitionLog.open(options(path, {
    logSegmentBytes: 1_000_000,
    appendBatchWindowMs: 100,
  }), async (files) => {
    syncCalls += 1;
    await Promise.all(files.map((file) => file.datasync()));
  });
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  const first = log.append(batch('first', 'value', 100), 1);
  await new Promise((resolve) => setTimeout(resolve, 0));
  const second = log.append(batch('second', 'value', 200), 1);

  assert.deepEqual(await Promise.all([first, second]), [0n, 1n]);
  assert.equal(syncCalls, 1);
  assert.equal(log.logEndOffset, 2n);
});

test('partition log coalesces large record sets without the default append delay', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-large-append-'));
  const logs = [];
  t.after(async () => {
    await Promise.all(logs.map((log) => log.close()));
    await rm(root, { recursive: true, force: true });
  });

  const recordSet = encodeRecordBatch(Array.from({ length: 100 }, (_, index) => ({
    key: null,
    value: Buffer.alloc(100, 0x61),
    timestamp: Date.now() + index,
  })), 1_000_000);
  assert.ok(recordSet.byteLength >= 8 * 1024);

  for (const { appendBatchWindowMs, effectiveWindowMs } of [
    { appendBatchWindowMs: 1, effectiveWindowMs: 0 },
    { appendBatchWindowMs: 100, effectiveWindowMs: 100 },
  ]) {
    let syncCalls = 0;
    let appendWindowElapsed;
    const log = await KafkaPartitionLog.open(options(join(root, `window-${appendBatchWindowMs}.log`), {
      logSegmentBytes: 1_000_000,
      appendBatchWindowMs,
    }), async (files, windowElapsed) => {
      syncCalls += 1;
      appendWindowElapsed = windowElapsed;
      await Promise.all(files.map((file) => file.datasync()));
    });
    logs.push(log);

    const appends = [log.append(recordSet), log.append(recordSet)];
    assert.equal(log.pendingAppendGroup?.windowMs, effectiveWindowMs);
    assert.deepEqual(await Promise.all(appends), [0n, 100n]);
    assert.equal(syncCalls, 1);
    assert.equal(appendWindowElapsed, true);
    assert.equal(log.logEndOffset, 200n);
  }
});

test('partition log isolates a malformed append from a queued append group', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-append-batch-invalid-'));
  const path = join(root, 'orders-0.log');
  let syncCalls = 0;
  const log = await KafkaPartitionLog.open(options(path, { logSegmentBytes: 1_000_000 }), async (files) => {
    syncCalls += 1;
    await Promise.all(files.map((file) => file.datasync()));
  });
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  const invalid = Buffer.from(batch('invalid', 'record', 200));
  invalid[17] = (invalid[17] ?? 0) ^ 1;

  const first = log.append(batch('first', 'valid', 100), 1);
  const rejected = log.append(invalid, 1);
  const last = log.append(batch('last', 'valid', 300), 1);

  assert.equal(await first, 0n);
  await assert.rejects(rejected, /CRC-32C validation/u);
  assert.equal(await last, 1n);
  assert.equal(syncCalls, 2);
  assert.equal(log.logEndOffset, 2n);
});

test('partition log drains a queued append before closing', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-append-batch-close-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders-0.log')));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  const append = log.append(batch('closing', 'record', 100), 1);

  await log.close();

  assert.equal(await append, 0n);
  assert.equal(log.logEndOffset, 1n);
});

test('partition log appends, fetches, indexes, retains, and recovers records', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-'));
  const path = join(root, 'orders-0.log');
  let log = await KafkaPartitionLog.open(options(path));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  assert.equal(log.topic, 'orders');
  assert.equal(log.partition, 0);
  assert.equal(log.logEndOffset, 0n);
  assert.equal(log.highWatermark, 0n);
  assert.equal(log.lastStableOffset, 0n);
  await assert.rejects(log.truncateTo(-1n), /must be non-negative/u);
  await assert.rejects(log.advanceLogStartOffset(-1n), /must be non-negative/u);

  assert.equal(await log.append(batch('first', 'a', 100), 1), 0n);
  assert.equal(await log.append(batch('second', 'b', 200), 2), 1n);
  assert.equal(log.logEndOffset, 2n);
  assert.equal(log.lastContainedLogTimestamp, 200n);
  assert.equal(log.latestLeaderEpoch, 2);
  assert.equal(log.lastFetchedEpoch, 2);
  assert.equal(log.hasLeaderEpoch(1), true);
  assert.deepEqual(log.endOffsetForEpoch(1), { epoch: 1, endOffset: 1n });
  assert.equal(log.endOffsetForLeaderEpoch(-1, 2), undefined);
  assert.equal(log.endOffsetForLeaderEpoch(3, 2), undefined);
  assert.deepEqual(log.endOffsetForLeaderEpoch(1, 2), { epoch: 1, endOffset: 1n });
  assert.deepEqual(log.endOffsetForLeaderEpoch(2, 2), { epoch: 2, endOffset: 2n });
  assert.equal(log.validateOffsetAndEpoch(0n, 0), undefined);
  assert.equal(log.validateOffsetAndEpoch(1n, 1), undefined);
  assert.equal(log.leaderEpochForOffset(0n), 1);
  await assert.rejects(log.findOffsetByTimestamp(-1n), /non-negative timestamp/u);
  assert.equal(await log.findOffsetByTimestamp(100n, 0n), null);
  assert.equal(await log.findOffsetByMaxTimestamp(0n), null);

  await log.advanceHighWatermark(2n);
  assert.equal(log.highWatermark, 2n);
  const byTimestamp = await log.findOffsetByTimestamp(150n);
  assert.deepEqual(byTimestamp, { timestamp: 200n, offset: 1n, leaderEpoch: 2 });
  assert.deepEqual(await log.findOffsetByMaxTimestamp(), { timestamp: 200n, offset: 1n, leaderEpoch: 2 });
  assert.equal(await log.findOffsetByTimestamp(500n), null);
  assert.equal(await log.findOffsetByMaxTimestamp(1n).then(({ offset }) => offset), 0n);

  assert.equal((await log.fetch(0n, 1, false)).records, null);
  assert.ok((await log.fetch(0n, 1)).records?.byteLength > 1);
  const fetched = await log.fetch(0n, 1_000_000);
  assert.equal(fetched.highWatermark, 2n);
  assert.deepEqual(decodeRecordSetWithPosition(fetched.records).records.map(({ offset }) => offset), [0n, 1n]);
  assert.deepEqual(decodeRecordSetWithPosition((await log.fetch(0n, 1_000_000, true, 0, 1n)).records)
    .records.map(({ offset }) => offset), [0n]);
  await assert.rejects(log.fetch(0n, 1_000_000, true, 2), KafkaProtocolError);
  await assert.rejects(log.advanceHighWatermark(3n), KafkaProtocolError);
  await log.resetHighWatermark(1n);
  assert.equal(log.highWatermark, 1n);
  await log.advanceLogStartOffset(1n);
  assert.equal(log.logStartOffset, 1n);
  await log.advanceLogStartOffset(0n);
  assert.equal(log.logStartOffset, 1n);
  assert.deepEqual(decodeRecordSetWithPosition((await log.fetch(0n, 1_000_000)).records).records.map(({ offset }) => offset), [1n]);
  await assert.rejects(log.advanceLogStartOffset(2n), /monotonic/u);
  await log.close();
  assert.equal(log.closed, true);
  await assert.rejects(log.append(batch('closed', 'x', 300)), /closed/u);
  await assert.rejects(log.fetch(0n, 1_000_000), /closed/u);
  const closedBatch = batch('closed', 'x', 300);
  const closedConfig = {
    logSegmentBytes: 100,
    logSegmentMs: 1n,
    retentionMs: -1n,
    retentionBytes: -1n,
    compactionEnabled: false,
    minCleanableDirtyRatio: 0.5,
    minCompactionLagMs: 0n,
    maxCompactionLagMs: 1n,
  };
  await assert.rejects(log.appendAsFollower(closedBatch, 1), /closed/u);
  await assert.rejects(log.appendInternalControlBatch(closedBatch), /closed/u);
  await assert.rejects(log.appendTransactional(closedBatch, 1n, 0), /closed/u);
  await assert.rejects(log.appendCoordinatorGeneratedTransactionalBatch(closedBatch, 1n, 0), /closed/u);
  await assert.rejects(log.appendTransactionMarker(closedBatch, 1n, 0, false), /closed/u);
  await assert.rejects(log.updateRuntimeConfig(closedConfig), /closed/u);
  await assert.rejects(log.advanceLogStartOffset(1n), /closed/u);
  await assert.rejects(log.cleanupExpiredSegments(), /closed/u);
  await assert.rejects(log.compactSegments(0n), /closed/u);
  await assert.rejects(log.truncateTo(1n), /closed/u);
  await assert.rejects(log.findOffsetByTimestamp(0n), /closed/u);
  await assert.rejects(log.findOffsetByMaxTimestamp(), /closed/u);

  log = await KafkaPartitionLog.open(options(path));
  assert.equal(log.logEndOffset, 2n);
  assert.equal(log.logStartOffset, 1n);
  assert.equal(log.highWatermark, 1n);
  assert.deepEqual(decodeRecordSetWithPosition((await log.fetch(0n, 1_000_000)).records).records.map(({ offset }) => offset), [1n]);
  await log.close();
});

test('partition log rejects an over-limit first batch before reading its bytes', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-fetch-limit-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders-0.log')));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  const recordBatch = batch('bounded-fetch', 'payload', 100);
  await log.append(recordBatch, 1);

  let readCount = 0;
  const readAt = log.readAt;
  log.readAt = async (...args) => {
    readCount += 1;
    return readAt.apply(log, args);
  };
  const fetched = await log.fetch(0n, 1_000_000, true, 0, undefined, recordBatch.byteLength - 1);

  assert.equal(fetched.records, null);
  assert.equal(fetched.oversizedBatch, true);
  assert.equal(readCount, 0);
});

test('partition log validates options and append request metadata', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-invalid-'));
  const invalidOptions = [
    [{ logSegmentBytes: 0 }, /positive INT32/u],
    [{ logSegmentBytes: 0x8000_0000 }, /positive INT32/u],
    [{ producerIdExpirationMs: 0 }, /limits are invalid/u],
    [{ producerIdExpirationMs: 0x8000_0000 }, /limits are invalid/u],
    [{ logSegmentMs: 0n }, /limits are invalid/u],
    [{ logSegmentMs: 0x8000_0000_0000_0000n }, /limits are invalid/u],
    [{ retentionMs: -2n }, /limits are invalid/u],
    [{ retentionMs: 0x8000_0000_0000_0000n }, /limits are invalid/u],
    [{ retentionBytes: -2n }, /limits are invalid/u],
    [{ retentionBytes: 0x8000_0000_0000_0000n }, /limits are invalid/u],
    [{ minCleanableDirtyRatio: Number.NaN }, /limits are invalid/u],
    [{ minCleanableDirtyRatio: -0.1 }, /limits are invalid/u],
    [{ minCleanableDirtyRatio: 1.1 }, /limits are invalid/u],
    [{ minCompactionLagMs: -1n }, /limits are invalid/u],
    [{ minCompactionLagMs: 0x8000_0000_0000_0000n }, /limits are invalid/u],
    [{ maxCompactionLagMs: 0n }, /limits are invalid/u],
    [{ maxCompactionLagMs: 0x8000_0000_0000_0000n }, /limits are invalid/u],
    [{ initialLogStartOffset: -1n }, /limits are invalid/u],
    [{ initialLogStartOffset: 0x8000_0000_0000_0000n }, /limits are invalid/u],
  ];
  for (const [overrides, message] of invalidOptions) {
    await assert.rejects(KafkaPartitionLog.open(options(join(root, 'bad'), overrides)), message);
  }
  const path = join(root, 'valid.log');
  const log = await KafkaPartitionLog.open(options(path));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  await assert.rejects(log.append(new Uint8Array()), /empty record set/u);
  await assert.rejects(log.append(batch('key', 'value', 100), -1), /leader epoch/u);
  await assert.rejects(log.advanceHighWatermark(1n), /within the log bounds/u);
  await assert.rejects(log.resetHighWatermark(1n), /within the log bounds/u);
  const runtimeConfig = {
    logSegmentBytes: 100,
    logSegmentMs: 1n,
    retentionMs: -1n,
    retentionBytes: -1n,
    compactionEnabled: false,
    minCleanableDirtyRatio: 0.5,
    minCompactionLagMs: 0n,
    maxCompactionLagMs: 1n,
  };
  for (const invalidConfig of [
    { ...runtimeConfig, logSegmentBytes: 0 },
    { ...runtimeConfig, logSegmentBytes: 0x8000_0000 },
    { ...runtimeConfig, logSegmentMs: 0n },
    { ...runtimeConfig, retentionMs: -2n },
    { ...runtimeConfig, retentionBytes: -2n },
    { ...runtimeConfig, logSegmentMs: 0x8000_0000_0000_0000n },
    { ...runtimeConfig, retentionMs: 0x8000_0000_0000_0000n },
    { ...runtimeConfig, retentionBytes: 0x8000_0000_0000_0000n },
    { ...runtimeConfig, minCleanableDirtyRatio: Number.NaN },
    { ...runtimeConfig, minCleanableDirtyRatio: -0.1 },
    { ...runtimeConfig, minCleanableDirtyRatio: 1.1 },
    { ...runtimeConfig, minCompactionLagMs: -1n },
    { ...runtimeConfig, minCompactionLagMs: 0x8000_0000_0000_0000n },
    { ...runtimeConfig, maxCompactionLagMs: 0n },
    { ...runtimeConfig, maxCompactionLagMs: 0x8000_0000_0000_0000n },
  ]) {
    await assert.rejects(log.updateRuntimeConfig(invalidConfig), /limits are invalid/u);
  }
  await log.updateRuntimeConfig(runtimeConfig);
  await log.updateRuntimeConfig(runtimeConfig);
  await log.updateRuntimeConfig({ ...runtimeConfig, compactionEnabled: true });
  await assert.rejects(log.cleanupExpiredSegments(-1), /retention check time/u);
  await assert.rejects(log.compactSegments(-1n), /compaction limits/u);
  await log.close();
  await assert.rejects(log.updateRuntimeConfig(runtimeConfig), /closed/u);
  await assert.rejects(log.compactSegments(0n), /closed/u);
});

test('partition log reports segment sync failures while closing the file', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-close-failure-'));
  const path = join(root, 'orders-0.log');
  const log = await KafkaPartitionLog.open(options(path));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  const segment = log.activeSegment;
  assert.ok(segment);
  segment.file.sync = async () => { throw new Error('segment sync failed'); };

  await assert.rejects(log.close(), (cause) => {
    assert.ok(cause instanceof AggregateError);
    assert.match(cause.message, /could not close cleanly/u);
    assert.equal(cause.errors.length, 1);
    return true;
  });
  assert.equal(log.closed, true);
});

test('partition log reports checkpoint persistence and combined close failures', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-durable-failures-'));
  const openLogs = [];
  t.after(async () => {
    await Promise.all(openLogs.map((log) => log.close().catch(() => undefined)));
    await rm(root, { recursive: true, force: true });
  });

  const highWatermarkPath = join(root, 'high-watermark.log');
  const highWatermarkLog = await KafkaPartitionLog.open(options(highWatermarkPath));
  openLogs.push(highWatermarkLog);
  await highWatermarkLog.append(batch('one', 'value', 1));
  await highWatermarkLog.append(batch('two', 'value', 2));
  await highWatermarkLog.advanceHighWatermark(1n);
  await unlink(`${highWatermarkPath}.highwatermark`);
  await mkdir(`${highWatermarkPath}.highwatermark`);
  await assert.rejects(highWatermarkLog.advanceHighWatermark(2n), /high watermark .*could not be persisted/u);
  assert.equal(highWatermarkLog.highWatermark, 1n);

  const logStartPath = join(root, 'log-start.log');
  const logStartLog = await KafkaPartitionLog.open(options(logStartPath));
  openLogs.push(logStartLog);
  await logStartLog.append(batch('one', 'value', 1));
  await logStartLog.append(batch('two', 'value', 2));
  await logStartLog.advanceHighWatermark(2n);
  await unlink(`${logStartPath}.logstart`);
  await mkdir(`${logStartPath}.logstart`);
  await assert.rejects(logStartLog.advanceLogStartOffset(2n), /log start offset .*could not be persisted/u);
  assert.equal(logStartLog.logStartOffset, 0n);

  const cleanerPath = join(root, 'cleaner.log');
  const cleanerLog = await KafkaPartitionLog.open(options(cleanerPath));
  openLogs.push(cleanerLog);
  await mkdir(`${cleanerPath}.cleaner-offset-checkpoint`);
  await assert.rejects(cleanerLog.writeCleanerOffset(0n), /cleaner offset checkpoint .*could not be persisted/u);

  const closePath = join(root, 'close.log');
  const closeLog = await KafkaPartitionLog.open(options(closePath, { logSegmentBytes: 1 }));
  openLogs.push(closeLog);
  await closeLog.append(batch('one', 'value', 1));
  await closeLog.append(batch('two', 'value', 2));
  assert.ok(closeLog.segments.length > 1);
  const activeSegment = closeLog.activeSegment;
  assert.ok(activeSegment);
  const originalPersist = closeLog.persistSegmentIndexes;
  const originalSync = activeSegment.file.sync;
  const originalClose = activeSegment.file.close;
  const activeIndexFailure = new Error('active indexes failed');
  const olderIndexFailure = new Error('older indexes failed');
  const syncFailure = new Error('segment sync failed');
  const closeFailure = new Error('segment close failed');
  closeLog.indexPersistenceFailed = true;
  closeLog.persistSegmentIndexes = async (segment) => {
    throw segment === activeSegment ? activeIndexFailure : olderIndexFailure;
  };
  activeSegment.file.sync = async (...args) => {
    await originalSync.apply(activeSegment.file, args);
    throw syncFailure;
  };
  activeSegment.file.close = async (...args) => {
    await originalClose.apply(activeSegment.file, args);
    throw closeFailure;
  };
  try {
    await assert.rejects(closeLog.close(), (cause) => {
      assert.ok(cause instanceof AggregateError);
      assert.deepEqual(cause.errors.slice(0, 2), [activeIndexFailure, olderIndexFailure]);
      assert.ok(cause.errors[2] instanceof AggregateError);
      assert.deepEqual(cause.errors[2].errors, [syncFailure, closeFailure]);
      return true;
    });
  } finally {
    closeLog.persistSegmentIndexes = originalPersist;
    activeSegment.file.sync = originalSync;
    activeSegment.file.close = originalClose;
  }
  await assert.rejects(readFile(closePath + '.clean'), { code: 'ENOENT' });
});

test('partition log persists and uses offset and timestamp indexes for large batches', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-indexes-'));
  const path = join(root, 'indexed.log');
  let log = await KafkaPartitionLog.open(options(path, { logSegmentBytes: 1_000_000 }));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  await log.append(batch('first', 'a'.repeat(5_000), 100));
  await log.append(batch('second', 'b'.repeat(5_000), 200));
  assert.ok(log.segments[0]?.offsetIndexEntries.length);
  assert.ok(log.segments[0]?.timeIndexEntries.length);
  await log.advanceHighWatermark(2n);
  assert.deepEqual(await log.findOffsetByTimestamp(150n), { timestamp: 200n, offset: 1n });
  assert.deepEqual(decodeRecordSetWithPosition((await log.fetch(1n, 1_000_000)).records)
    .records.map(({ offset }) => offset), [1n]);
  await log.close();

  log = await KafkaPartitionLog.open(options(path, { logSegmentBytes: 1_000_000 }));
  assert.ok(log.segments[0]?.offsetIndexEntries.length);
  assert.ok(log.segments[0]?.timeIndexEntries.length);
  assert.deepEqual(await log.findOffsetByTimestamp(150n), { timestamp: 200n, offset: 1n });
});

test('partition log rolls back append failures and reports rollback failures', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-append-rollback-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'rollback.log')));
  const rollbackFailureLog = await KafkaPartitionLog.open(options(join(root, 'rollback-failure.log')));
  t.after(async () => {
    await Promise.all([log.close(), rollbackFailureLog.close()]);
    await rm(root, { recursive: true, force: true });
  });

  const originalSegmentCount = log.segments.length;
  const segment = log.segments.at(-1);
  assert.ok(segment);
  const originalWrite = segment.file.writev;
  const writeFailure = new Error('segment write failed');
  segment.file.writev = async () => { throw writeFailure; };
  try {
    await assert.rejects(log.append(batch('first', 'rolled back', 1), 1), (error) => error === writeFailure);
  } finally {
    segment.file.writev = originalWrite;
  }
  assert.equal(log.logEndOffset, 0n);
  assert.equal(log.segments.length, originalSegmentCount);
  assert.equal((await log.fetch(0n, 1_000_000)).records, null);

  assert.equal(await log.append(batch('checkpoint', 'retry', 2), 1), 0n);
  const originalWriteHighWatermark = log.writeHighWatermark;
  const highWatermarkFailure = new Error('high watermark write failed');
  log.writeHighWatermark = async () => { throw highWatermarkFailure; };
  try {
    await assert.rejects(log.advanceHighWatermark(1n), (error) => error === highWatermarkFailure);
  } finally {
    log.writeHighWatermark = originalWriteHighWatermark;
  }
  assert.equal(log.highWatermark, 0n);
  await log.advanceHighWatermark(1n);

  const originalWriteLogStart = log.writeLogStartOffset;
  const logStartFailure = new Error('log start write failed');
  log.writeLogStartOffset = async () => { throw logStartFailure; };
  try {
    await assert.rejects(log.advanceLogStartOffset(1n), (error) => error === logStartFailure);
  } finally {
    log.writeLogStartOffset = originalWriteLogStart;
  }
  assert.equal(log.logStartOffset, 0n);
  await log.advanceLogStartOffset(1n);
  assert.equal(log.logStartOffset, 1n);

  const activeSegment = rollbackFailureLog.segments.at(-1);
  assert.ok(activeSegment);
  const originalWriteFailureWrite = activeSegment.file.writev;
  const originalTruncate = activeSegment.file.truncate;
  const appendFailure = new Error('primary write failed');
  const truncateFailure = new Error('rollback truncate failed');
  activeSegment.file.writev = async () => { throw appendFailure; };
  activeSegment.file.truncate = async () => { throw truncateFailure; };
  try {
    await assert.rejects(rollbackFailureLog.append(batch('failure', 'failure', 3)), (error) => {
      assert.ok(error instanceof AggregateError);
      assert.deepEqual(error.errors, [appendFailure, truncateFailure]);
      return true;
    });
  } finally {
    activeSegment.file.writev = originalWriteFailureWrite;
    activeSegment.file.truncate = originalTruncate;
  }
  assert.equal(rollbackFailureLog.closed, true);
});

test('partition log cleans up rolled segments and reports cleanup failures', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-append-cleanup-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const failCleanup of [false, true]) {
    const log = await KafkaPartitionLog.open(options(join(root, `orders-${failCleanup}.log`), { logSegmentBytes: 1 }));
    await log.append(batch('first', 'saved', 1), 1);
    const create = log.createAppendOutputSegments;
    const write = log.writeAppendOutputSegments;
    const writeFailure = new Error('write failed');
    const closeFailure = new Error('close failed');
    log.createAppendOutputSegments = async function (...args) {
      await create.apply(this, args);
      const created = args[2];
      assert.equal(created.length, 1);
      const segment = created[0];
      await unlink(segment.path);
      if (failCleanup) {
        await mkdir(segment.path);
        const close = segment.file.close.bind(segment.file);
        segment.file.close = async () => {await close(); throw closeFailure;};
      }
    };
    log.writeAppendOutputSegments = async () => {throw writeFailure;};
    try {
      await assert.rejects(log.append(batch('second', 'retry', 2), 1), (error) => {
        if (!failCleanup) {return error === writeFailure;}
        assert.ok(error instanceof AggregateError);
        assert.equal(error.errors[0], writeFailure);
        assert.equal(error.errors[1], closeFailure);
        assert.ok(['EISDIR', 'EPERM'].includes(error.errors[2]?.code));
        return true;
      });
    } finally {
      log.createAppendOutputSegments = create;
      log.writeAppendOutputSegments = write;
    }
    assert.equal(log.closed, failCleanup);
    if (!failCleanup) {assert.equal(await log.append(batch('second', 'retry', 2), 1), 1n);}
    await log.close();
  }
});

test('partition log rolls back a partial segment write after ENOSPC and resumes after space returns', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-enospc-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'enospc.log'), { logSegmentBytes: 1_000_000 }));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  const segment = log.segments.at(-1);
  assert.ok(segment);
  const originalWrite = segment.file.writev;
  const diskFull = Object.assign(new Error('no space left on device'), { code: 'ENOSPC' });
  let writeCalls = 0;
  segment.file.writev = async (buffers, position) => {
    writeCalls += 1;
    if (writeCalls === 1) {
      const first = buffers[0];
      assert.ok(first && first.byteLength > 8);
      return originalWrite.call(segment.file, [first.subarray(0, 8)], position);
    }
    throw diskFull;
  };
  try {
    await assert.rejects(log.append(batch('disk-full', 'uncommitted', 1)), (cause) => cause === diskFull);
  } finally {
    segment.file.writev = originalWrite;
  }

  assert.equal(writeCalls, 2);
  assert.equal(log.logEndOffset, 0n);
  assert.equal(segment.size, 0);
  assert.equal(log.closed, false);
  assert.equal((await log.fetch(0n, 1_000_000)).records, null);

  assert.equal(await log.append(batch('space-restored', 'committed', 2)), 0n);
  assert.deepEqual(decodeRecordSetWithPosition((await log.fetch(0n, 1_000_000)).records).records
    .map(({ key, offset }) => ({ key: Buffer.from(key ?? []).toString(), offset })),
  [{ key: 'space-restored', offset: 0n }]);
});

test('partition log restores clean shutdowns from batch indexes without scanning segment data', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-clean-start-'));
  const path = join(root, 'orders-0.log');
  const logOptions = options(path, { logSegmentBytes: 1 });
  let log = await KafkaPartitionLog.open(logOptions);
  t.after(async () => {
    await log?.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });

  await log.appendTransactional(transactionalBatch('pending', 'transaction', 100), 31n, 0, 1);
  await log.append(batch('ordinary', 'record', 200), 2);
  assert.equal(log.segments.length, 2);
  await log.advanceHighWatermark(2n);
  await log.close();

  const cleanMarkerPath = path + '.clean';
  const batchIndexPath = path + '.batch-index';
  assert.equal((await readFile(cleanMarkerPath)).subarray(0, 4).toString(), 'KCL1');
  assert.equal((await readFile(batchIndexPath)).subarray(0, 4).toString(), 'KBI1');

  const originalRecover = KafkaPartitionLog.prototype.recover;
  KafkaPartitionLog.prototype.recover = async () => {
    throw new Error('full recovery ran during a clean start');
  };
  try {
    log = await KafkaPartitionLog.open(logOptions);
  } finally {
    KafkaPartitionLog.prototype.recover = originalRecover;
  }
  assert.equal(log.logEndOffset, 2n);
  assert.equal(log.latestLeaderEpoch, 2);
  assert.equal(log.lastStableOffset, 0n);
  assert.deepEqual(log.getActiveProducerStates().map((state) => state.currentTxnStartOffset), [0n]);
  await assert.rejects(readFile(cleanMarkerPath), { code: 'ENOENT' });
  await log.close();
});

test('partition log falls back to full recovery when a batch index is corrupt', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-clean-start-fallback-'));
  const path = join(root, 'orders-0.log');
  const logOptions = options(path, { logSegmentBytes: 1_000_000 });
  let log = await KafkaPartitionLog.open(logOptions);
  t.after(async () => {
    await log?.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });

  await log.append(batch('recover', 'from-data', 100), 1);
  await log.close();
  const batchIndexPath = path + '.batch-index';
  const damagedIndex = await readFile(batchIndexPath);
  damagedIndex[damagedIndex.length - 1] ^= 0xff;
  await writeFile(batchIndexPath, damagedIndex);

  let recoveryCalls = 0;
  const originalRecover = KafkaPartitionLog.prototype.recover;
  KafkaPartitionLog.prototype.recover = async function (...args) {
    recoveryCalls += 1;
    return originalRecover.apply(this, args);
  };
  try {
    log = await KafkaPartitionLog.open(logOptions);
  } finally {
    KafkaPartitionLog.prototype.recover = originalRecover;
  }
  assert.equal(recoveryCalls, 1);
  assert.equal(log.logEndOffset, 1n);
  assert.deepEqual(decodeRecordSetWithPosition((await log.fetch(0n, 1_000_000)).records)
    .records.map(({ value }) => Buffer.from(value ?? []).toString()), ['from-data']);
  await assert.rejects(readFile(path + '.clean'), { code: 'ENOENT' });
});

test('partition log restores batch indexes spanning multiple chunks', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-index-chunks-'));
  const path = join(root, 'orders-0.log');
  const logOptions = options(path, { logSegmentBytes: 1_000_000 });
  let log = await KafkaPartitionLog.open(logOptions);
  t.after(async () => {
    await log.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });

  const batches = Array.from({ length: 513 }, (_, index) => batch(String(index), String(index), 100 + index));
  const offsets = await Promise.all(batches.map((recordSet) => log.append(recordSet, 1)));
  assert.deepEqual(offsets, Array.from({ length: batches.length }, (_, index) => BigInt(index)));
  await log.advanceHighWatermark(log.logEndOffset);
  await log.close();

  const recover = t.mock.method(KafkaPartitionLog.prototype, 'recover', async () => {
    throw new Error('Full recovery ran during a clean start');
  });
  try {
    log = await KafkaPartitionLog.open(logOptions);
    assert.equal(log.logEndOffset, 513n);
    const fetched = await log.fetch(510n, 1_000_000);
    assert.deepEqual(decodeRecordSetWithPosition(fetched.records).records
      .map(({ value }) => Buffer.from(value).toString()), ['510', '511', '512']);
    assert.equal(recover.mock.callCount(), 0);
  } finally {
    recover.mock.restore();
  }
});

test('partition log recovers from damaged clean-start indexes and markers', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-index-recovery-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const cases = {
    truncated: async (path, index) => writeFile(path + '.batch-index', index.subarray(0, -1)),
    header: async (path, index) => {
      index[0] ^= 0xff;
      await writeFile(path + '.batch-index', index);
    },
    offset: async (path, index) => {
      index.writeBigInt64BE(1n, 28);
      await writeFile(path + '.batch-index', index);
    },
    length: async (path, index) => {
      index.writeUInt32BE(index.readUInt32BE(28 + 44) + 1, 28 + 44);
      await writeFile(path + '.batch-index', index);
    },
    missing: async (path) => unlink(path + '.batch-index'),
    marker: async (path) => {
      const marker = decodeCleanShutdownMarker(await readFile(path + '.clean'));
      marker[0] = { ...marker[0], mtimeNs: marker[0].mtimeNs + 1n };
      await writeFile(path + '.clean', encodeCleanShutdownMarker(marker));
    },
    segment: async (path) => {
      const marker = decodeCleanShutdownMarker(await readFile(path + '.clean'));
      marker[0] = { ...marker[0], baseOffset: 1n };
      await writeFile(path + '.clean', encodeCleanShutdownMarker(marker));
    },
  };
  const originalRecover = KafkaPartitionLog.prototype.recover;
  let recoveries = 0;
  KafkaPartitionLog.prototype.recover = async function (...args) {
    recoveries += 1;
    return originalRecover.apply(this, args);
  };
  try {
    for (const [name, damage] of Object.entries(cases)) {
      const path = join(root, `${name}.log`);
      const logOptions = options(path, { logSegmentBytes: 1_000_000 });
      const initial = await KafkaPartitionLog.open(logOptions);
      await initial.append(batch('recover', name, 100), 1);
      await initial.close();
      await damage(path, await readFile(path + '.batch-index'));
      const before = recoveries;
      const recovered = await KafkaPartitionLog.open(logOptions);
      try {
        assert.equal(recoveries, before + 1, name);
        const records = decodeRecordSetWithPosition((await recovered.fetch(0n, 1_000_000)).records).records;
        assert.deepEqual(records.map(({ value }) => Buffer.from(value).toString()), [name]);
      } finally {
        await recovered.close();
      }
    }
  } finally {
    KafkaPartitionLog.prototype.recover = originalRecover;
  }
});

test('partition log removes segment indexes and tolerates missing index files', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-index-cleanup-'));
  const path = join(root, 'orders-0.log');
  const log = await KafkaPartitionLog.open(options(path));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  await log.append(batch('index-cleanup', 'value', 100), 1);
  const segment = log.segments[0];
  assert.ok(segment);
  await log.persistSegmentIndexes(segment);
  assert.equal((await readdir(root)).filter((name) => name.includes('index')).length, 4);

  await log.deleteSegmentIndexes(segment);
  await log.deleteSegmentIndexes(segment);
  assert.deepEqual((await readdir(root)).filter((name) => name.includes('index')), []);
});

test('partition log removes orphaned temporary indexes during recovery', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-orphan-indexes-'));
  const path = join(root, 'orders-0.log');
  let log;
  t.after(async () => {
    await log?.close();
    await rm(root, { recursive: true, force: true });
  });

  const orphanIndexes = ['.offset-index', '.time-index', '.transaction-index', '.batch-index']
    .map((suffix) => `${path}${suffix}.tmp.interrupted`);
  await Promise.all(orphanIndexes.map((orphan) => writeFile(orphan, 'incomplete index')));

  log = await KafkaPartitionLog.open(options(path));
  const files = await readdir(root);
  assert.equal(orphanIndexes.some((orphan) => files.includes(orphan.slice(root.length + 1))), false);
});

test('partition log rejects malformed batches, duplicate sequences, and invalid transaction epochs', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-batch-validation-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders-0.log')));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  const validBatch = batch('key', 'value', 100);
  const badLength = Buffer.from(validBatch);
  new DataView(badLength.buffer, badLength.byteOffset, badLength.byteLength).setInt32(8, 1, false);
  const oversizedBatch = Buffer.from(validBatch);
  new DataView(oversizedBatch.buffer, oversizedBatch.byteOffset, oversizedBatch.byteLength)
    .setInt32(8, 1_000_000, false);
  const wrongOffsetRange = Buffer.from(validBatch);
  const wrongOffsetView = new DataView(wrongOffsetRange.buffer, wrongOffsetRange.byteOffset, wrongOffsetRange.byteLength);
  wrongOffsetView.setInt32(23, -1, false);
  wrongOffsetView.setUint32(17, crc32c(wrongOffsetRange.subarray(21)), false);
  const producerBatch = encodeRecordBatch([{ key: 'producer', value: 'value', timestamp: 100 }], 1_000_000, {
    baseTimestamp: 100,
    producerId: 31n,
    producerEpoch: 0,
    baseSequence: 0,
  });
  const sequenceLessBatch = Buffer.from(producerBatch);
  const sequenceLessView = new DataView(sequenceLessBatch.buffer, sequenceLessBatch.byteOffset, sequenceLessBatch.byteLength);
  sequenceLessView.setInt32(53, -1, false);
  sequenceLessView.setUint32(17, crc32c(sequenceLessBatch.subarray(21)), false);

  await assert.rejects(log.appendBatches(new Uint8Array(11)), /incomplete record batch/u);
  await assert.rejects(log.appendBatches(badLength), /invalid length/u);
  await assert.rejects(log.append(oversizedBatch), /configured limit/u);
  await assert.rejects(log.appendBatches(validBatch.subarray(0, validBatch.byteLength - 1)), /incomplete record batch/u);
  await assert.rejects(log.appendBatches(wrongOffsetRange), /invalid producer metadata or offset fields/u);
  await assert.rejects(log.appendBatches(sequenceLessBatch), /non-negative sequence number/u);
  await assert.rejects(log.appendBatches(transactionalBatch('transaction', 'value', 200), true), /transactions are not enabled/u);
  await assert.rejects(log.appendBatches(encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 1),
    value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], 1_000_000, { baseTimestamp: 200, isControlBatch: true }), true), /cannot append control batches/u);
  assert.equal(log.logEndOffset, 0n);

  const repeatedSequenceBatch = encodeRecordBatch([{ key: 'repeat', value: 'value', timestamp: 300 }], 1_000_000, {
    baseTimestamp: 300,
    producerId: 42n,
    producerEpoch: 0,
    baseSequence: 0,
  });
  await assert.rejects(log.appendBatches(Buffer.concat([repeatedSequenceBatch, repeatedSequenceBatch])),
    /repeats a producer sequence/u);
  assert.equal(log.logEndOffset, 0n);

  await log.appendTransactional(transactionalBatch('transaction', 'first', 400, {
    producerId: 52n,
  }), 52n, 0, 1);
  await assert.rejects(log.appendBatches(transactionalBatch('transaction', 'second', 500, {
    producerId: 52n,
    producerEpoch: 1,
    baseSequence: 0,
  }), false, 1), /producer epoch changed during an open transaction/u);
  assert.equal(log.logEndOffset, 1n);

  const sequenceTimestamp = Date.now();
  const sequenceBatch = (producerEpoch, baseSequence) => encodeRecordBatch([{
    key: 'sequence-boundary', value: 'value', timestamp: sequenceTimestamp + baseSequence,
  }], 1_000_000, {
    baseTimestamp: sequenceTimestamp + baseSequence,
    producerId: 62n,
    producerEpoch,
    baseSequence,
  });
  await log.append(sequenceBatch(1, 0), 1);
  await assert.rejects(log.append(sequenceBatch(0, 1), 1), /older than the current epoch/u);
  await assert.rejects(log.append(sequenceBatch(2, 1), 2), /must begin with sequence zero/u);
  assert.equal(log.logEndOffset, 2n);
});

test('partition log tracks producer state and aborted transactions through truncation', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-transaction-'));
  const path = join(root, 'orders-0.log');
  const log = await KafkaPartitionLog.open(options(path, { logSegmentBytes: 1_000_000 }));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  await assert.rejects(log.appendTransactional(batch('ordinary', 'record', 100), 31n, 0), /metadata is invalid/u);
  await assert.rejects(log.appendTransactionMarker(
    transactionMarker(31n, 0, 0, 200), 31n, 0, false, 1, -1,
  ), /version is invalid/u);
  await assert.rejects(log.appendTransactionMarker(
    transactionMarker(32n, 0, 0, 200), 31n, 0, false, 1,
  ), /metadata is invalid/u);
  await assert.rejects(log.appendTransactionMarker(
    transactionMarker(31n, 0, 1, 200), 31n, 0, false, 1,
  ), /metadata is invalid/u);
  await assert.rejects(log.appendTransactionMarker(
    Buffer.concat([transactionMarker(31n, 0, 0, 200), transactionMarker(31n, 0, 0, 201)]),
    31n, 0, false, 1,
  ), /metadata is invalid/u);
  const markerWithoutCoordinatorEpoch = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 0),
    value: Uint8Array.of(0, 0),
  }], 1_000_000, {
    baseTimestamp: 200,
    producerId: 31n,
    producerEpoch: 0,
    isTransactional: true,
    isControlBatch: true,
  });
  await assert.rejects(log.appendTransactionMarker(
    markerWithoutCoordinatorEpoch, 31n, 0, false, 1,
  ), /coordinator epoch is missing/u);
  const staleCoordinatorMarker = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 0),
    value: Uint8Array.of(0, 0, 0, 0, 0, 4),
  }], 1_000_000, {
    baseTimestamp: 200,
    producerId: 31n,
    producerEpoch: 0,
    isTransactional: true,
    isControlBatch: true,
  });
  log.producerStates.set(31n, {
    epoch: 0,
    lastSequence: -1,
    lastTimestamp: -1n,
    coordinatorEpoch: 5,
    recentBatches: [],
  });
  try {
    await assert.rejects(log.appendTransactionMarker(
      staleCoordinatorMarker, 31n, 0, false, 1,
    ), /coordinator epoch is stale/u);
  } finally {
    log.producerStates.delete(31n);
  }

  assert.equal(await log.appendTransactional(transactionalBatch('txn-key', 'txn-value', 100), 31n, 0, 1), 0n);
  assert.equal(log.lastStableOffset, 0n);
  assert.deepEqual(log.getActiveProducerStates().map(({ producerId, lastSequence, currentTxnStartOffset }) => ({
    producerId, lastSequence, currentTxnStartOffset,
  })), [{ producerId: 31n, lastSequence: 0, currentTxnStartOffset: 0n }]);
  const hidden = await log.fetch(0n, 1_000_000, true, 1);
  assert.equal(hidden.records, null);

  assert.equal(await log.appendTransactionMarker(
    transactionMarker(31n, 0, 0, 200), 31n, 0, false, 1,
  ), 1n);
  await log.advanceHighWatermark(2n);
  assert.equal(log.lastStableOffset, 2n);
  const fetched = await log.fetch(0n, 1_000_000, true, 1);
  assert.deepEqual(fetched.abortedTransactions, [{ producerId: 31n, firstOffset: 0n, markerOffset: 1n }]);
  assert.deepEqual(decodeRecordSetWithPosition(fetched.records).records.map(({ offset }) => offset), [0n]);

  await log.truncateTo(1n);
  assert.equal(log.logEndOffset, 1n);
  assert.equal(log.highWatermark, 1n);
  assert.equal(log.lastStableOffset, 0n);
  assert.equal(log.getActiveProducerStates()[0]?.currentTxnStartOffset, 0n);
  await assert.rejects(log.truncateTo(2n), /outside the local log range/u);
  await log.truncateTo(0n);
  assert.equal(log.logEndOffset, 0n);
  assert.equal(log.getActiveProducerStates().length, 0);
});

test('partition log expires old producer state while preserving recent producers', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-producer-expiration-'));
  const path = join(root, 'orders-0.log');
  const logOptions = options(path, {
    producerIdExpirationMs: 20_000,
  });
  let log = await KafkaPartitionLog.open(logOptions);
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  const now = Date.now();
  let clock = now - 10_000;
  t.mock.method(Date, 'now', () => clock);
  for (const [producerId, timestamp] of [[31n, now - 10_000], [32n, now - 1_000]]) {
    clock = timestamp;
    await log.append(encodeRecordBatch([{ key: `producer-${producerId}`, value: 'value', timestamp }], 1_000_000, {
      baseTimestamp: timestamp,
      producerId,
      producerEpoch: 0,
      baseSequence: 0,
    }));
  }
  clock = now + 15_000;
  await log.expireProducerStates(now + 15_000);
  assert.deepEqual(log.getActiveProducerStates().map(({ producerId }) => producerId), [32n]);
  assert.equal(log.producerStates.has(31n), true);
  assert.equal(log.producerStateBase.has(31n), false);
  assert.equal(log.producerStateBase.has(32n), false);
  await log.close();
  log = await KafkaPartitionLog.open(logOptions);
  await log.expireProducerStates(now + 15_000);
  assert.deepEqual(log.getActiveProducerStates().map(({ producerId }) => producerId), [31n, 32n]);
});

test('partition log retains sequence validation for expired producers in the log', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-producer-expiration-index-'));
  const path = join(root, 'orders-0.log');
  const expirationMs = 60_000;
  let log = await KafkaPartitionLog.open(options(path, { producerIdExpirationMs: expirationMs }));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  const timestamp = Date.now() - 100_000;
  const encoded = encodeRecordBatch([{ key: 'producer', value: 'value', timestamp }], 1_000_000, {
    baseTimestamp: timestamp,
    producerId: 80n,
    producerEpoch: 0,
    baseSequence: 0,
  });
  await log.append(encoded);
  await log.expireProducerStates(Date.now());
  assert.deepEqual(log.getActiveProducerStates().map(({ producerId }) => producerId), [80n]);
  await log.expireProducerStates(Date.now() + expirationMs + 1);
  await assert.rejects(log.append(encoded), /already appended/u);
  assert.equal(log.logEndOffset, 1n);
  await log.close();
  log = await KafkaPartitionLog.open(options(path, { producerIdExpirationMs: expirationMs }));
  assert.equal(log.logEndOffset, 1n);
  await assert.rejects(log.append(encoded), /already appended/u);
});

test('partition log reopens after producer expiration follows retention', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-retention-producer-expiration-'));
  const path = join(root, 'orders-0.log');
  const logOptions = options(path, {
    logSegmentBytes: 1,
    retentionMs: 1n,
    producerIdExpirationMs: 1_000,
  });
  let log = await KafkaPartitionLog.open(logOptions);
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  const now = Date.now();
  await log.append(encodeRecordBatch([{ key: 'old-producer', value: 'old', timestamp: now - 10_000 }], 1_000_000, {
    baseTimestamp: now - 10_000,
    producerId: 75n,
    producerEpoch: 0,
    baseSequence: 0,
  }));
  await log.append(batch('recent', 'value', now));
  await log.advanceHighWatermark(log.logEndOffset);
  await log.cleanupExpiredSegments(now + 20_000);
  assert.equal(log.logStartOffset, 1n);

  await log.expireProducerStates(now + 25_000);
  assert.equal(log.producerStates.has(75n), false);
  assert.equal(log.stateSnapshotOffset, log.logStartOffset);
  await log.close();

  log = await KafkaPartitionLog.open(logOptions);
  assert.equal(log.logStartOffset, 1n);
  assert.equal(log.logEndOffset, 2n);
  assert.equal(log.producerStates.has(75n), false);
  assert.equal(log.stateSnapshotOffset, log.logStartOffset);
});

test('partition log truncates only on batch boundaries and removes trailing segments', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-batch-truncation-'));
  const path = join(root, 'orders-0.log');
  const log = await KafkaPartitionLog.open(options(path, { logSegmentBytes: 100 }));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  const firstBatch = encodeRecordBatch([
    { key: 'first-a', value: 'x'.repeat(200), timestamp: 100 },
    { key: 'first-b', value: 'y'.repeat(200), timestamp: 101 },
  ], 1_000_000, { baseTimestamp: 100 });
  assert.equal(await log.append(firstBatch), 0n);
  assert.equal(log.logEndOffset, 2n);
  await assert.rejects(log.truncateTo(1n), /record batch boundary/u);
  await log.truncateTo(2n);

  assert.equal(await log.append(batch('second', 'z'.repeat(200), 200)), 2n);
  assert.equal(await log.append(batch('third', 'w'.repeat(200), 300)), 3n);
  assert.equal((await readdir(root)).filter((name) => name === 'orders-0.log' ||
    /^orders-0\.log\.segment\.\d{20}$/u.test(name)).length, 3);

  await log.truncateTo(3n);
  assert.equal(log.logEndOffset, 3n);
  assert.equal((await readdir(root)).filter((name) => name === 'orders-0.log' ||
    /^orders-0\.log\.segment\.\d{20}$/u.test(name)).length, 2);
  await log.truncateTo(0n);
  assert.equal(log.logEndOffset, 0n);
  assert.equal((await log.fetch(0n, 1_000_000)).records, null);
});

test('partition log completes an interrupted multi-segment truncation during recovery', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-truncation-recovery-'));
  const path = join(root, 'orders-0.log');
  let log = await KafkaPartitionLog.open(options(path, { logSegmentBytes: 1 }));
  t.after(async () => {
    await log.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });

  await log.append(batch('first', 'a', 100));
  await log.append(batch('second', 'b', 200));
  await log.append(batch('third', 'c', 300));
  await log.advanceHighWatermark(3n);
  assert.equal(log.segments.length, 3);

  const target = log.segments[0];
  assert.ok(target);
  const originalTruncate = target.file.truncate;
  target.file.truncate = async (position) => {
    await originalTruncate.call(target.file, position);
    throw new Error('simulated interruption after target truncate');
  };
  await assert.rejects(log.truncateTo(1n), (cause) => {
    assert.match(cause.message, /could not be truncated/u);
    assert.match(cause.cause.message, /simulated interruption/u);
    return true;
  });
  assert.equal(log.closed, true);
  await assert.doesNotReject(readFile(`${path}.truncate`));

  log = await KafkaPartitionLog.open(options(path, { logSegmentBytes: 1 }));
  assert.equal(log.logEndOffset, 1n);
  assert.equal(log.highWatermark, 1n);
  assert.equal(log.segments.length, 1);
  assert.deepEqual(decodeRecordSetWithPosition((await log.fetch(0n, 1_000_000)).records).records
    .map(({ offset }) => offset), [0n]);
  await assert.rejects(readFile(`${path}.truncate`), { code: 'ENOENT' });
  assert.equal((await readdir(root)).some((name) => name === 'orders-0.log.segment.00000000000000000001' ||
    name === 'orders-0.log.segment.00000000000000000002'), false);
});

test('partition log appends coordinator-generated transactional batches and validates marker epochs', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-coordinator-transaction-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders-0.log'), { logSegmentBytes: 1_000_000 }));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  await log.appendTransactional(transactionalBatch('user-record', 'value', 100), 31n, 0, 1);
  const coordinatorBatch = encodeRecordBatch([{ key: 'offset', value: 'committed', timestamp: 200 }], 1_000_000, {
    baseTimestamp: 200,
    producerId: 31n,
    producerEpoch: 0,
    baseSequence: -1,
    isTransactional: true,
    coordinatorGenerated: true,
  });
  const invalidCoordinatorBatch = encodeRecordBatch([{ key: 'offset', value: 'invalid', timestamp: 200 }], 1_000_000, {
    baseTimestamp: 200,
    producerId: 31n,
    producerEpoch: 0,
    baseSequence: 0,
    isTransactional: true,
  });
  await assert.rejects(log.appendCoordinatorGeneratedTransactionalBatch(invalidCoordinatorBatch, 31n, 0),
    /coordinator-generated transaction batch metadata is invalid/u);
  assert.equal(await log.appendCoordinatorGeneratedTransactionalBatch(coordinatorBatch, 31n, 0), 1n);

  await assert.rejects(log.appendTransactionMarker(
    transactionMarker(31n, 0, 0, 300), 31n, 0, false, 1, 2,
  ), /producer epoch is stale/u);
  assert.equal(await log.appendTransactionMarker(
    transactionMarker(31n, 0, 0, 300), 31n, 0, false, 1,
  ), 2n);
  await log.advanceHighWatermark(3n);
  assert.deepEqual((await log.fetch(0n, 1_000_000, true, 1)).abortedTransactions, [
    { producerId: 31n, firstOffset: 0n, markerOffset: 2n },
  ]);
});

test('partition log validates follower batches, appends internal control batches, and redirects operations', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-follower-'));
  const follower = await KafkaPartitionLog.open(options(join(root, 'follower.log'), { singleReplica: true }));
  t.after(() => follower.close());
  await assert.rejects(follower.appendAsFollower(batch('follower', 'x', 100), -1), /leader epoch/u);
  await assert.rejects(follower.appendAsFollower(new Uint8Array(), 1), /must not be empty/u);
  assert.equal(await follower.appendAsFollower(encodeRecordBatch([{ key: 'k', value: 'v' }], 1_000_000, {
    baseTimestamp: 100,
    partitionLeaderEpoch: 1,
  }), 1), 0n);
  assert.equal(follower.highWatermark, 1n);
  assert.equal(await follower.appendAsFollower(encodeRecordBatch([{ key: 'later', value: 'v' }], 1_000_000, {
    baseOffset: 1n,
    baseTimestamp: 200,
    partitionLeaderEpoch: 3,
  }), 1), 1n);
  await assert.rejects(follower.appendAsFollower(encodeRecordBatch([{ key: 'gap', value: 'v' }], 1_000_000, {
    baseOffset: 5n,
    baseTimestamp: 300,
    partitionLeaderEpoch: 1,
  }), 1), /do not continue/u);
  await assert.rejects(follower.appendInternalControlBatch(batch('ordinary', 'record', 400)), /non-transactional control/u);

  const control = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 1),
    value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], 1_000_000, { baseTimestamp: 500, isControlBatch: true });
  assert.equal(await follower.appendInternalControlBatch(control, 1), 1n);
  await follower.close();

  const source = await KafkaPartitionLog.open(options(join(root, 'source.log')));
  const target = await KafkaPartitionLog.open(options(join(root, 'target.log')));
  t.after(async () => {
    await source.close();
    await target.close();
  });
  await source.copyRetainedStateTo(target);
  assert.equal(await source.synchronizeOngoingTransactionsTo(target), true);
  source.beginRedirect();
  const pendingAppend = source.append(batch('redirected', 'value', 600));
  source.finishRedirect(target);
  assert.equal(await pendingAppend, 0n);
  assert.equal(source.logEndOffset, 1n);
  assert.equal(decodeRecordSetWithPosition((await source.fetch(0n, 1_000_000)).records).records.length, 1);
  assert.equal(source.lastContainedLogTimestamp, target.lastContainedLogTimestamp);
  assert.equal(source.lastStableOffset, target.lastStableOffset);
  assert.equal(source.logStartOffset, target.logStartOffset);
  assert.deepEqual(source.getActiveProducerStates(), target.getActiveProducerStates());
  assert.equal(source.lastFetchedEpoch, target.lastFetchedEpoch);
  assert.equal(source.latestLeaderEpoch, target.latestLeaderEpoch);
  assert.equal(source.hasLeaderEpoch(1), target.hasLeaderEpoch(1));
  assert.deepEqual(source.endOffsetForEpoch(1), target.endOffsetForEpoch(1));
  assert.deepEqual(source.endOffsetForLeaderEpoch(1, 2), target.endOffsetForLeaderEpoch(1, 2));
  assert.deepEqual(source.validateOffsetAndEpoch(1n, 1), target.validateOffsetAndEpoch(1n, 1));
  assert.equal(source.leaderEpochForOffset(0n), target.leaderEpochForOffset(0n));
  assert.deepEqual(await source.findOffsetByTimestamp(600n), await target.findOffsetByTimestamp(600n));
  assert.deepEqual(await source.findOffsetByMaxTimestamp(), await target.findOffsetByMaxTimestamp());
  assert.equal(await source.appendInternalControlBatch(control, 1), 1n);
  const redirectedTransactionalBatch = encodeRecordBatch([
    { key: 'redirected-transaction', value: 'data', timestamp: 700 },
  ], 1_000_000, {
    baseTimestamp: 700,
    producerId: 70n,
    producerEpoch: 0,
    baseSequence: 0,
    isTransactional: true,
  });
  assert.equal(await source.appendTransactional(redirectedTransactionalBatch, 70n, 0, 1), 2n);
  const redirectedCoordinatorBatch = encodeRecordBatch([
    { key: 'redirected-offset', value: 'data', timestamp: 800 },
  ], 1_000_000, {
    baseTimestamp: 800,
    producerId: 70n,
    producerEpoch: 0,
    baseSequence: -1,
    isTransactional: true,
    coordinatorGenerated: true,
  });
  assert.equal(await source.appendCoordinatorGeneratedTransactionalBatch(
    redirectedCoordinatorBatch, 70n, 0, 1,
  ), 3n);
  assert.equal(await source.appendTransactionMarker(
    transactionMarker(70n, 0, 0, 900), 70n, 0, false, 1,
  ), 4n);
  await source.updateRuntimeConfig({
    logSegmentBytes: 100,
    logSegmentMs: 1n,
    retentionMs: -1n,
    retentionBytes: -1n,
    compactionEnabled: false,
    minCleanableDirtyRatio: 0.5,
    minCompactionLagMs: 0n,
    maxCompactionLagMs: 1n,
  });
  await source.advanceHighWatermark(1n);
  assert.equal(source.highWatermark, 1n);
  await source.resetHighWatermark(0n);
  assert.equal(source.highWatermark, 0n);
  await source.advanceLogStartOffset(0n);
  await source.cleanupExpiredSegments(1_000);
  await source.compactSegments(1n, 1_000);
  await source.truncateTo(1n);
  assert.equal(await source.synchronizeOngoingTransactionsTo(target), false);
  assert.throws(() => source.finishRedirect({ topic: 'other', partition: 1 }), /does not match/u);
  source.cancelRedirect();

  const local = await KafkaPartitionLog.open(options(join(root, 'cancelled.log')));
  t.after(() => local.close());
  local.beginRedirect();
  assert.throws(() => local.beginRedirect(), /another redirect/u);
  const localAppend = local.append(batch('cancelled', 'value', 700));
  local.cancelRedirect();
  assert.equal(await localAppend, 0n);
  t.after(() => rm(root, { recursive: true, force: true }));
});

test('partition log resolves queued operations when a redirect is cancelled', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-cancel-redirect-'));
  const source = await KafkaPartitionLog.open(options(join(root, 'source.log')));
  const target = await KafkaPartitionLog.open(options(join(root, 'target.log')));
  t.after(async () => {
    await Promise.all([source.close(), target.close()]);
    await rm(root, { recursive: true, force: true });
  });

  source.cancelRedirect();
  source.beginRedirect();
  const pendingOperations = [
    source.appendInternalControlBatch(new Uint8Array()),
    source.appendTransactional(transactionalBatch('transaction', 'payload', 100, { producerId: 2n }), 1n, 0),
    source.appendCoordinatorGeneratedTransactionalBatch(new Uint8Array(), 1n, 0),
    source.appendTransactionMarker(new Uint8Array(), 1n, 0, false),
    source.appendAsFollower(new Uint8Array(), 0),
  ];
  const pendingCopy = source.copyRetainedStateTo(target);
  source.cancelRedirect();

  await assert.rejects(pendingOperations[0], /non-transactional control batches/u);
  await assert.rejects(pendingOperations[1], /transactional Produce batch metadata/u);
  await assert.rejects(pendingOperations[2], /coordinator-generated transaction batch metadata/u);
  await assert.rejects(pendingOperations[3], /transaction marker batch metadata/u);
  await assert.rejects(pendingOperations[4], /replicated record set must not be empty/u);
  await pendingCopy;
});

test('partition log preserves a non-empty target when copying retained state', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-copy-existing-target-'));
  const source = await KafkaPartitionLog.open(options(join(root, 'source.log')));
  const target = await KafkaPartitionLog.open(options(join(root, 'target.log')));
  t.after(async () => {
    await Promise.all([source.close(), target.close()]);
    await rm(root, { recursive: true, force: true });
  });

  await source.append(batch('source', 'source-value', 100));
  await target.append(batch('target', 'target-value', 200));
  await source.copyRetainedStateTo(target);
  const records = decodeRecordSetWithPosition((await target.fetch(0n, 1_000_000)).records).records;
  assert.deepEqual(records.map(({ key, value }) => [Buffer.from(key ?? []).toString(), Buffer.from(value ?? []).toString()]), [
    ['target', 'target-value'],
  ]);
});

test('partition log expires old segments, compacts duplicate keys, and installs a snapshot base', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-maintenance-'));
  const retention = await KafkaPartitionLog.open(options(join(root, 'retention.log'), {
    logSegmentBytes: 1,
    retentionMs: 10n,
  }));
  const compacted = await KafkaPartitionLog.open(options(join(root, 'compacted.log'), {
    logSegmentBytes: 1,
    compactionEnabled: true,
    minCleanableDirtyRatio: 0,
    maxCompactionLagMs: 1n,
  }));
  let snapshotted = await KafkaPartitionLog.open(options(join(root, 'snapshot.log')));
  t.after(async () => {
    await Promise.all([retention.close(), compacted.close(), snapshotted.close()]);
    await rm(root, { recursive: true, force: true });
  });

  await retention.append(batch('old-a', 'a', 1));
  await retention.append(batch('old-b', 'b', 2));
  await retention.append(batch('fresh', 'c', 100));
  await retention.advanceHighWatermark(3n);
  await retention.cleanupExpiredSegments(100);
  assert.equal(retention.logStartOffset, 2n);
  assert.deepEqual(decodeRecordSetWithPosition((await retention.fetch(0n, 1_000_000)).records)
    .records.map(({ offset }) => offset), [2n]);

  await compacted.append(batch('same', 'old', 100));
  await compacted.append(batch('same', 'latest', 200));
  await compacted.append(batch('other', 'kept', 300));
  await compacted.advanceHighWatermark(3n);
  await compacted.compactSegments(1n, 1_000);
  const compactedRecords = decodeRecordSetWithPosition((await compacted.fetch(0n, 1_000_000)).records).records;
  assert.deepEqual(compactedRecords.map(({ offset, key, value }) => ({
    offset,
    key: Buffer.from(key ?? []).toString(),
    value: Buffer.from(value ?? []).toString(),
  })), [
    { offset: 1n, key: 'same', value: 'latest' },
    { offset: 2n, key: 'other', value: 'kept' },
  ]);
  await compacted.truncateTo(1n);
  assert.equal(compacted.cleanerOffsetValue, 1n);

  await snapshotted.append(batch('before', 'snapshot', 400), 2);
  await snapshotted.advanceHighWatermark(1n);
  await assert.rejects(snapshotted.installSnapshotBase(0n, 3), /cannot replace this log/u);
  await assert.rejects(snapshotted.installSnapshotBase(10n, -1), /cannot replace this log/u);
  await assert.rejects(snapshotted.truncateFullyAndStartAt(-1n), /reset offset/u);
  snapshotted = await snapshotted.installSnapshotBase(10n, 3);
  assert.equal(snapshotted.logStartOffset, 10n);
  assert.equal(snapshotted.logEndOffset, 10n);
  assert.equal(snapshotted.latestLeaderEpoch, 3);
  assert.equal((await snapshotted.fetch(10n, 1_000_000)).records, null);
});

test('partition log applies size retention and compaction tombstone horizons', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-maintenance-edges-'));
  const sizeRetained = await KafkaPartitionLog.open(options(join(root, 'size-retained.log'), {
    logSegmentBytes: 1,
    retentionBytes: 0n,
  }));
  const compacted = await KafkaPartitionLog.open(options(join(root, 'tombstones.log'), {
    logSegmentBytes: 1,
    compactionEnabled: true,
    minCleanableDirtyRatio: 0,
    maxCompactionLagMs: 1n,
  }));
  const thresholded = await KafkaPartitionLog.open(options(join(root, 'threshold.log'), {
    logSegmentBytes: 1,
    compactionEnabled: true,
    minCleanableDirtyRatio: 1,
    maxCompactionLagMs: 100_000n,
  }));
  const transactionalCompacted = await KafkaPartitionLog.open(options(join(root, 'aborted-transactions.log'), {
    logSegmentBytes: 1,
    compactionEnabled: true,
    minCleanableDirtyRatio: 0,
    maxCompactionLagMs: 1n,
  }));
  const retainedByCutoffs = await KafkaPartitionLog.open(options(join(root, 'retained-by-cutoffs.log'), {
    logSegmentBytes: 1,
    retentionMs: 100_000n,
    retentionBytes: 1_000_000n,
  }));
  const retainedByTransaction = await KafkaPartitionLog.open(options(join(root, 'retained-by-transaction.log'), {
    logSegmentBytes: 1,
    retentionMs: 0n,
  }));
  t.after(async () => {
    await Promise.all([
      sizeRetained.close(), compacted.close(), thresholded.close(), transactionalCompacted.close(),
      retainedByCutoffs.close(), retainedByTransaction.close(),
    ]);
    await rm(root, { recursive: true, force: true });
  });

  await sizeRetained.append(batch('retained-a', 'a', 10));
  await sizeRetained.append(batch('retained-b', 'b', 20));
  await sizeRetained.append(batch('retained-c', 'c', 30));
  await sizeRetained.advanceHighWatermark(3n);
  await sizeRetained.cleanupExpiredSegments(100);
  assert.ok(sizeRetained.logStartOffset > 0n);

  await compacted.append(batch(null, 'unkeyed', 50));
  await compacted.append(batch('removed', 'old', 100));
  await compacted.append(batch('removed', null, 200));
  await compacted.append(batch('kept', 'value', 300));
  await compacted.advanceHighWatermark(4n);
  await compacted.compactSegments(10n, 1_000);
  let records = decodeRecordSetWithPosition((await compacted.fetch(0n, 1_000_000)).records).records;
  assert.deepEqual(records.map(({ key, value }) => [
    Buffer.from(key ?? []).toString(), value === null ? null : Buffer.from(value).toString(),
  ]), [['removed', null], ['kept', 'value']]);

  compacted.cleanerOffsetValue = 0n;
  await compacted.compactSegments(0n, 1_010);
  records = decodeRecordSetWithPosition((await compacted.fetch(0n, 1_000_000)).records).records;
  assert.deepEqual(records.map(({ key, value }) => [
    Buffer.from(key ?? []).toString(), value === null ? null : Buffer.from(value).toString(),
  ]), [['kept', 'value']]);

  await thresholded.append(batch('duplicate', 'old', 100));
  await thresholded.append(batch('duplicate', 'new', 200));
  await thresholded.append(batch('other', 'value', 300));
  await thresholded.advanceHighWatermark(3n);
  await thresholded.compactSegments(0n, 1_000);
  assert.deepEqual(decodeRecordSetWithPosition((await thresholded.fetch(0n, 1_000_000)).records)
    .records.map(({ offset }) => offset), [0n, 1n, 2n]);

  await transactionalCompacted.appendTransactional(transactionalBatch('aborted-key', 'discarded', 100, {
    producerId: 88n,
  }), 88n, 0);
  await transactionalCompacted.appendTransactionMarker(transactionMarker(88n, 0, 0, 200), 88n, 0, false);
  await transactionalCompacted.append(batch('retained-key', 'retained', 300));
  await transactionalCompacted.advanceHighWatermark(3n);
  await transactionalCompacted.compactSegments(10n, 1_000);
  const transactionRecords = decodeRecordSetWithPosition(
    (await transactionalCompacted.fetch(0n, 1_000_000)).records,
  ).records;
  assert.deepEqual(transactionRecords.map(({ key, value }) => [
    Buffer.from(key ?? []).toString(), value === null ? null : Buffer.from(value).toString(),
  ]), [['retained-key', 'retained']]);

  await retainedByCutoffs.append(batch('recent-a', 'a', 1));
  await retainedByCutoffs.append(batch('recent-b', 'b', 2));
  await retainedByCutoffs.advanceHighWatermark(2n);
  await retainedByCutoffs.cleanupExpiredSegments(1_000);
  assert.equal(retainedByCutoffs.logStartOffset, 0n);

  await retainedByTransaction.appendTransactional(transactionalBatch('open', 'transaction', 1, {
    producerId: 89n,
  }), 89n, 0);
  await retainedByTransaction.append(batch('after-open', 'record', 2));
  await retainedByTransaction.advanceHighWatermark(2n);
  await retainedByTransaction.cleanupExpiredSegments(1_000);
  assert.equal(retainedByTransaction.logStartOffset, 0n);
});

test('partition log compaction revisits cleaned values before expiring tombstones', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-clean-prefix-'));
  const logOptions = options(join(root, 'orders.log'), {
    logSegmentBytes: 1,
    compactionEnabled: true,
    minCleanableDirtyRatio: 0,
    maxCompactionLagMs: 1n,
  });
  let log = await KafkaPartitionLog.open(logOptions);
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  const valuesForKey = async (key) => {
    const fetched = await log.fetch(0n, 1_000_000);
    return decodeRecordSetWithPosition(fetched.records).records
      .filter((record) => record.key !== null && Buffer.from(record.key).toString() === key)
      .map(({ value }) => value === null ? null : Buffer.from(value).toString());
  };

  await log.append(batch('order', 'old', 100));
  await log.append(batch('other', 'first', 200));
  await log.advanceHighWatermark(2n);
  await log.compactSegments(10n, 1_000);
  assert.deepEqual(await valuesForKey('order'), ['old']);

  await log.append(batch('order', null, 300));
  await log.append(batch('other', 'second', 400));
  await log.advanceHighWatermark(4n);
  await log.compactSegments(10n, 2_000);
  assert.deepEqual(await valuesForKey('order'), [null]);

  await log.close();
  log = await KafkaPartitionLog.open(logOptions);
  await log.append(batch('trigger', 'next pass', 500));
  await log.advanceHighWatermark(5n);
  await log.compactSegments(10n, 2_010);
  assert.deepEqual(await valuesForKey('order'), []);
});

test('partition log compaction respects the minimum lag when choosing newer values', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-compaction-lag-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders.log'), {
    logSegmentBytes: 1,
    compactionEnabled: true,
    minCleanableDirtyRatio: 0,
    minCompactionLagMs: 100n,
    maxCompactionLagMs: 10_000n,
  }));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  const values = async () => decodeRecordSetWithPosition((await log.fetch(0n, 1_000_000)).records).records
    .filter((record) => record.key !== null && Buffer.from(record.key).toString() === 'order')
    .map(({ value }) => value === null ? null : Buffer.from(value).toString());
  await log.append(batch('order', 'old', 100));
  await log.append(batch('order', 'new', 1_000));
  await log.append(batch('other', 'tail', 1_100));
  await log.advanceHighWatermark(3n);
  await log.compactSegments(10n, 500);
  assert.deepEqual(await values(), ['old', 'new']);
  await log.compactSegments(10n, 1_200);
  assert.deepEqual(await values(), ['new']);
});

test('partition log compaction preserves the latest values across repeated passes and restarts', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-compaction-model-'));
  const logOptions = options(join(root, 'orders.log'), {
    logSegmentBytes: 1, compactionEnabled: true, minCleanableDirtyRatio: 0, maxCompactionLagMs: 1n,
  });
  let log = await KafkaPartitionLog.open(logOptions);
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  const expected = new Map();
  let seed = 3917;
  let offset = 0n;
  for (let round = 0; round < 12; round += 1) {
    for (let index = 0; index < 3; index += 1) {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      const key = `key-${(seed >>> 16) % 6}`;
      const value = (seed >>> 24) % 4 === 0 ? null : `value-${offset}`;
      await log.append(batch(key, value, 100 + Number(offset) * 10));
      offset += 1n;
      if (value === null) {
        expected.delete(key);
      } else {
        expected.set(key, value);
      }
    }
    await log.advanceHighWatermark(offset);
    await log.compactSegments(5n, 10_000 + round * 10);
    const records = decodeRecordSetWithPosition((await log.fetch(0n, 10_000_000)).records).records;
    const actual = new Map();
    for (const record of records) {
      if (record.key === null) {
        continue;
      }
      const key = Buffer.from(record.key).toString();
      if (record.value === null) {
        actual.delete(key);
      } else {
        actual.set(key, Buffer.from(record.value).toString());
      }
    }
    assert.deepEqual([...actual].sort(), [...expected].sort(), `compaction round ${round}`);
    if (round % 3 === 2) {
      await log.close();
      log = await KafkaPartitionLog.open(logOptions);
    }
  }
});

test('partition log compaction respects cleaner progress, stable bounds, and missing indexes', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-compaction-edges-'));
  const pending = await KafkaPartitionLog.open(options(join(root, 'pending.log'), {
    logSegmentBytes: 1,
    compactionEnabled: true,
    minCleanableDirtyRatio: 0,
    maxCompactionLagMs: 10_000n,
  }));
  const lagged = await KafkaPartitionLog.open(options(join(root, 'lagged.log'), {
    logSegmentBytes: 1,
    compactionEnabled: true,
    minCleanableDirtyRatio: 0,
    minCompactionLagMs: 100n,
    maxCompactionLagMs: 10_000n,
  }));
  const cleaned = await KafkaPartitionLog.open(options(join(root, 'cleaned.log'), {
    logSegmentBytes: 1,
    compactionEnabled: true,
    minCleanableDirtyRatio: 0,
    maxCompactionLagMs: 10_000n,
  }));
  const stable = await KafkaPartitionLog.open(options(join(root, 'stable.log'), {
    logSegmentBytes: 1,
    compactionEnabled: true,
    minCleanableDirtyRatio: 0,
    maxCompactionLagMs: 10_000n,
  }));
  const missingIndex = await KafkaPartitionLog.open(options(join(root, 'missing-index.log'), {
    logSegmentBytes: 1,
    compactionEnabled: true,
    minCleanableDirtyRatio: 0,
    maxCompactionLagMs: 10_000n,
  }));
  t.after(async () => {
    await Promise.all([pending.close(), lagged.close(), cleaned.close(), stable.close(), missingIndex.close()]);
    await rm(root, { recursive: true, force: true });
  });

  await pending.append(batch('pending', 'value', 100));
  await pending.compactSegments(0n, 100);
  assert.equal(pending.logEndOffset, 1n);

  for (const [log, key, timestamp] of [
    [lagged, 'lagged-a', 100], [lagged, 'lagged-b', 200], [lagged, 'lagged-c', 300],
  ]) {
    await log.append(batch(key, 'value', timestamp));
  }
  await lagged.advanceHighWatermark(3n);
  await lagged.compactSegments(0n, 100);
  assert.equal(lagged.cleanerOffsetValue, 0n);

  for (const [log, key, timestamp] of [
    [cleaned, 'clean-a', 100], [cleaned, 'clean-b', 200], [cleaned, 'clean-c', 300],
  ]) {
    await log.append(batch(key, 'value', timestamp));
  }
  await cleaned.advanceHighWatermark(3n);
  cleaned.cleanerOffsetValue = 1n;
  await cleaned.compactSegments(0n, 1_000);
  assert.ok(cleaned.cleanerOffsetValue >= 2n);
  cleaned.cleanerOffsetValue = cleaned.logEndOffset + 1n;
  await cleaned.compactSegments(0n, 1_000);
  assert.ok(cleaned.cleanerOffsetValue >= 2n);

  for (const [log, key, timestamp] of [
    [stable, 'stable-a', 100], [stable, 'stable-b', 200], [stable, 'stable-c', 300],
  ]) {
    await log.append(batch(key, 'value', timestamp));
  }
  await stable.advanceHighWatermark(2n);
  await stable.compactSegments(0n, 1_000);
  assert.equal(stable.highWatermark, 2n);

  for (const [log, key, timestamp] of [
    [missingIndex, 'indexed-a', 100], [missingIndex, 'indexed-b', 200], [missingIndex, 'indexed-c', 300],
  ]) {
    await log.append(batch(key, 'value', timestamp));
  }
  await missingIndex.advanceHighWatermark(3n);
  const segments = [...missingIndex.segments];
  missingIndex.segments = segments.filter((segment) => segment.baseOffset !== 0n);
  await assert.rejects(missingIndex.compactSegments(0n, 1_000), /has no segment at offset 0/u);
  missingIndex.segments = segments;
});

test('partition log repairs incomplete tails and removes stale segment artifacts on recovery', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-recovery-artifacts-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  const path = join(root, 'orders-0.log');
  let log = await KafkaPartitionLog.open(options(path));
  await log.append(batch('retained', 'value', 1), 1);
  await log.close();
  await appendFile(path, Uint8Array.of(0, 1, 2, 3, 4));
  const nonce = 'a'.repeat(16);
  const staleFiles = [
    [`${path}.deleted.${nonce}`, 'stale'],
    [`${path}.cleaning.${nonce}`, 'stale'],
    [`${path}.segment.${'0'.repeat(20)}.deleted.${nonce}`, 'stale'],
    [`${path}.segment.${'0'.repeat(20)}.cleaning.${nonce}`, 'stale'],
    [`${path}.segment.${'9'.repeat(20)}`, ''],
  ];
  await Promise.all(staleFiles.map(([file, contents]) => writeFile(file, contents)));

  log = await KafkaPartitionLog.open(options(path, { fileDeleteDelayMs: 0n }));
  assert.equal(log.logEndOffset, 1n);
  assert.equal((await log.fetch(0n, 1_000_000)).records !== null, true);
  let remaining = await readdir(root);
  const deadline = Date.now() + 2000;
  while (remaining.some((entry) => entry.includes('.deleted.')) && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
    remaining = await readdir(root);
  }
  assert.equal(remaining.some((entry) => entry.includes('.deleted.') || entry.includes('.cleaning.')), false,
    `Unexpected artifacts: ${remaining.join(', ')}`);
  assert.equal(remaining.includes(`${basename(path)}.segment.${'9'.repeat(20)}`), false);
  await log.close();

  const singleReplicaPath = join(root, 'single-replica.log');
  let singleReplica = await KafkaPartitionLog.open(options(singleReplicaPath, { singleReplica: true }));
  await singleReplica.append(batch('single', 'replicated', 2), 1);
  await singleReplica.close();
  await unlink(`${singleReplicaPath}.highwatermark`);
  singleReplica = await KafkaPartitionLog.open(options(singleReplicaPath, { singleReplica: true }));
  assert.equal(singleReplica.highWatermark, singleReplica.logEndOffset);
  await singleReplica.close();

  const legacyCheckpoint = (offset) => {
    const checkpoint = Buffer.alloc(12);
    checkpoint.write('KHW1', 0, 'ascii');
    checkpoint.writeBigInt64BE(offset, 4);
    return checkpoint;
  };
  await writeFile(`${singleReplicaPath}.highwatermark`, legacyCheckpoint(0n));
  singleReplica = await KafkaPartitionLog.open(options(singleReplicaPath, { singleReplica: true }));
  assert.equal(singleReplica.highWatermark, singleReplica.logEndOffset);
  assert.equal((await readFile(`${singleReplicaPath}.highwatermark`)).subarray(0, 4).toString(), 'KHW2');
  await singleReplica.close();

  const legacyPath = join(root, 'legacy-high-watermark.log');
  let legacyLog = await KafkaPartitionLog.open(options(legacyPath));
  await legacyLog.append(batch('legacy', 'checkpoint', 3));
  await legacyLog.close();
  await writeFile(`${legacyPath}.highwatermark`, legacyCheckpoint(0n));
  legacyLog = await KafkaPartitionLog.open(options(legacyPath));
  assert.equal(legacyLog.highWatermark, 0n);
  assert.equal((await readFile(`${legacyPath}.highwatermark`)).subarray(0, 4).toString(), 'KHW2');
  await legacyLog.close();

  for (const offset of [-1n, 2n]) {
    const invalidPath = join(root, `invalid-high-watermark-${offset}.log`);
    const invalidLog = await KafkaPartitionLog.open(options(invalidPath));
    await invalidLog.append(batch('invalid', 'offset', 4));
    await invalidLog.close();
    const checkpoint = Buffer.alloc(16);
    checkpoint.write('KHW2', 0, 'ascii');
    checkpoint.writeBigInt64BE(offset, 4);
    checkpoint.writeUInt32BE(crc32c(checkpoint.subarray(0, 12)), 12);
    await writeFile(`${invalidPath}.highwatermark`, checkpoint);
    await assert.rejects(KafkaPartitionLog.open(options(invalidPath)), /outside the log bounds/u);
  }
});

test('partition log preserves a corrupt committed tail and its watermark across repeated opens', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-corrupt-tail-'));
  const path = join(root, 'active-tail.log');
  const settings = options(path, { logSegmentBytes: 1_000_000 });
  let log = await KafkaPartitionLog.open(settings);
  t.after(async () => {
    await log.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });

  await log.append(batch('valid', 'prefix', 1), 1);
  await log.append(batch('corrupt', 'tail', 2), 1);
  await log.advanceHighWatermark(2n);
  await log.close();

  const original = await readFile(path);
  const checkpoint = await readFile(`${path}.highwatermark`);
  const damaged = Buffer.from(original);
  damaged[damaged.byteLength - 1] ^= 0xff;
  await writeFile(path, damaged);
  await rm(`${path}.clean`, { force: true });

  for (let attempt = 0; attempt < 2; attempt += 1) {
    await assert.rejects(KafkaPartitionLog.open(settings), KafkaCorruptMessageError);
    assert.deepEqual(await readFile(path), damaged);
    assert.deepEqual(await readFile(`${path}.highwatermark`), checkpoint);
  }

  await writeFile(path, original);
  log = await KafkaPartitionLog.open(settings);
  assert.equal(log.logEndOffset, 2n);
  assert.equal(log.highWatermark, 2n);
  assert.deepEqual(decodeRecordSetWithPosition((await log.fetch(0n, 1_000_000)).records)
    .records.map(({ offset }) => offset), [0n, 1n]);
});

test('partition log keeps failing on corruption in an older segment', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-corrupt-older-segment-'));
  const path = join(root, 'older-segment.log');
  const log = await KafkaPartitionLog.open(options(path, { logSegmentBytes: 1 }));
  t.after(async () => {
    await log.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });

  await log.append(batch('first', 'segment', 1), 1);
  await log.append(batch('second', 'segment', 2), 1);
  await log.close();

  const damaged = await readFile(path);
  damaged[damaged.byteLength - 1] ^= 0xff;
  await writeFile(path, damaged);
  await assert.rejects(KafkaPartitionLog.open(options(path, { logSegmentBytes: 1 })), /failed CRC-32C validation/u);
});

test('partition log rolls a retained tail during recovery after its start checkpoint commits', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-retained-tail-'));
  const path = join(root, 'orders-0.log');
  let log = await KafkaPartitionLog.open(options(path));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  await log.append(batch('retained', 'value', 100));
  await log.advanceHighWatermark(1n);
  await log.writeLogStartOffset(1n);
  await log.close();

  log = await KafkaPartitionLog.open(options(path));
  assert.equal(log.logStartOffset, 1n);
  assert.equal(log.logEndOffset, 1n);
  assert.equal(log.segments.length, 1);
  assert.equal(log.activeSegment?.baseOffset, 1n);
  assert.equal(log.activeSegment?.size, 0);
});

test('partition log reports high-watermark persistence failure when its directory disappears', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-missing-directory-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders-0.log')));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  await log.append(batch('persist', 'value', 100));
  await rm(root, { recursive: true, force: true });
  await assert.rejects(log.advanceHighWatermark(1n), /high watermark .*could not be persisted/u);
  assert.equal(log.highWatermark, 0n);
  await mkdir(root, { recursive: true });
});

test('partition log recovery removes empty tail segments and skips an empty legacy base', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-empty-segments-'));
  let legacy;
  t.after(async () => {
    await legacy?.close();
    await rm(root, { recursive: true, force: true });
  });

  const trailingPath = join(root, 'trailing-empty.log');
  let trailing = await KafkaPartitionLog.open(options(trailingPath));
  await trailing.append(batch('tail', 'record', 1));
  await trailing.close();
  const emptyTailPath = `${trailingPath}.segment.${'1'.padStart(20, '0')}`;
  await writeFile(emptyTailPath, new Uint8Array());
  trailing = await KafkaPartitionLog.open(options(trailingPath));
  assert.equal(trailing.logEndOffset, 1n);
  await assert.rejects(readFile(emptyTailPath), { code: 'ENOENT' });
  await trailing.close();

  const legacyPath = join(root, 'legacy-empty-base.log');
  legacy = await KafkaPartitionLog.open(options(legacyPath, { logSegmentBytes: 1 }));
  await legacy.append(batch('first', 'record', 1));
  await legacy.append(batch('second', 'record', 2));
  const emptyLegacySegment = legacy.segments[0];
  assert.ok(emptyLegacySegment);
  assert.equal(emptyLegacySegment.baseOffset, 0n);
  await emptyLegacySegment.file.truncate(0);
  emptyLegacySegment.size = 0;
  legacy.batches.truncate(0);
  legacy.leaderEpochEndOffsets.length = 0;
  legacy.nextOffsetValue = 0n;
  for (const segment of legacy.segments) {
    segment.offsetIndexEntries.length = 0;
    segment.timeIndexEntries.length = 0;
    segment.transactionIndexEntries.length = 0;
    segment.firstBatchTimestamp = undefined;
    segment.maxTimestampSoFar = -1n;
    segment.maxTimestampOffset = -1n;
    segment.maxTimestampPosition = 0;
  }
  await legacy.recover();
  assert.equal(legacy.logEndOffset, 2n);
  assert.deepEqual(legacy.segments.map(({ baseOffset }) => baseOffset), [1n]);
  const fetched = await legacy.fetch(0n, 1_000_000);
  assert.ok(fetched.records);
  assert.deepEqual(decodeRecordSetWithPosition(fetched.records).records.map(({ offset }) => offset), [1n]);
  await legacy.close();
});

test('partition log rejects duplicate segment bases and incomplete non-final tails', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-segment-validation-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  const duplicatePath = join(root, 'duplicate.log');
  await writeFile(duplicatePath, new Uint8Array());
  await writeFile(`${duplicatePath}.segment.${'0'.repeat(20)}`, new Uint8Array());
  await assert.rejects(KafkaPartitionLog.open(options(duplicatePath)), /repeats a segment base offset/u);

  const path = join(root, 'incomplete-non-final.log');
  const log = await KafkaPartitionLog.open(options(path, { logSegmentBytes: 1 }));
  await log.append(batch('first', 'value', 1));
  await log.append(batch('second', 'value', 2));
  await log.close();
  await appendFile(path, Uint8Array.of(0, 1));
  await assert.rejects(KafkaPartitionLog.open(options(path, { logSegmentBytes: 1 })),
    /incomplete non-final tail/u);
});

test('partition log rejects negative cleaner offsets and resets offsets outside stable bounds', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-cleaner-offset-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  const checkpointFor = (offset) => {
    const checkpoint = Buffer.alloc(16);
    checkpoint.write('KCC1', 0, 'ascii');
    checkpoint.writeBigInt64BE(offset, 4);
    checkpoint.writeUInt32BE(crc32c(checkpoint.subarray(0, 12)), 12);
    return checkpoint;
  };
  const negativePath = join(root, 'negative.log');
  let log = await KafkaPartitionLog.open(options(negativePath));
  await log.writeCleanerOffset(0n);
  await log.close();
  await writeFile(`${negativePath}.cleaner-offset-checkpoint`, checkpointFor(-1n));
  await assert.rejects(KafkaPartitionLog.open(options(negativePath)), /cleaner offset .*negative/u);

  const stalePath = join(root, 'stale.log');
  log = await KafkaPartitionLog.open(options(stalePath));
  await log.append(batch('retained', 'value', 1));
  await log.advanceHighWatermark(1n);
  await log.advanceLogStartOffset(1n);
  await log.close();
  await writeFile(`${stalePath}.cleaner-offset-checkpoint`, checkpointFor(0n));
  log = await KafkaPartitionLog.open(options(stalePath));
  assert.equal(log.cleanerOffsetValue, log.logStartOffset);
  assert.equal(log.cleanerOffsetValue, 1n);
  await log.close();
});

test('partition log rejects damaged durable checkpoints with the checkpoint-specific error', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-checkpoints-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  const damagedCheckpoints = [
    ['.highwatermark', /high watermark .*invalid format/u],
    ['.logstart', /log start offset .*invalid format/u],
    ['.cleaner-offset-checkpoint', /cleaner offset .*invalid format/u],
    ['.producer-state', /producer state .*invalid format/u],
  ];
  for (const [suffix, message] of damagedCheckpoints) {
    const path = join(root, `damaged-${suffix.slice(1)}.log`);
    let valid = await KafkaPartitionLog.open(options(path));
    await valid.append(batch('checkpoint', 'base', 1), 1);
    await valid.advanceHighWatermark(1n);
    valid = await valid.installSnapshotBase(10n, 3);
    await valid.close();
    await writeFile(`${path}${suffix}`, Uint8Array.of(0, 1, 2, 3));
    await assert.rejects(KafkaPartitionLog.open(options(path)), message, suffix);
  }
});

test('partition log reports checkpoint read failures during recovery', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-checkpoint-read-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  for (const [suffix, description] of [
    ['.highwatermark', 'high watermark'],
    ['.logstart', 'log start offset'],
    ['.cleaner-offset-checkpoint', 'cleaner offset'],
  ]) {
    const path = join(root, `${description.replaceAll(' ', '-')}.log`);
    await mkdir(`${path}${suffix}`);
    await assert.rejects(KafkaPartitionLog.open(options(path)), new RegExp(`${description} .*could not be read`, 'u'));
  }

  const statePath = join(root, 'producer-state.log');
  let log = await KafkaPartitionLog.open(options(statePath));
  log = await log.installSnapshotBase(10n, 3);
  await log.close();
  await unlink(`${statePath}.producer-state`);
  await mkdir(`${statePath}.producer-state`);
  await assert.rejects(KafkaPartitionLog.open(options(statePath)), /producer state .*could not be read/u);
});

test('partition log reports a short segment read while fetching', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-short-read-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders-0.log')));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  await log.append(batch('short-read', 'value', 100));
  const segment = log.activeSegment;
  assert.ok(segment);
  const originalRead = segment.file.read;
  segment.file.read = async (buffer) => ({ bytesRead: 0, buffer });
  try {
    await assert.rejects(log.fetch(0n, 1_000_000), /ended while reading a record batch/u);
  } finally {
    segment.file.read = originalRead;
  }
});

test('partition log validates follower framing and rejects discontinuous or empty non-final segments', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-follower-recovery-'));
  const logs = [];
  t.after(async () => {
    await Promise.all(logs.map((log) => log.close().catch(() => undefined)));
    await rm(root, { recursive: true, force: true });
  });

  const followerPath = join(root, 'follower.log');
  const followerLog = await KafkaPartitionLog.open(options(followerPath));
  logs.push(followerLog);
  await assert.rejects(followerLog.appendAsFollower(new Uint8Array(), 1), /must not be empty/u);
  await assert.rejects(followerLog.appendAsFollower(Uint8Array.of(1, 2), 1), /incomplete record batch/u);

  const invalidLength = Buffer.alloc(61);
  invalidLength.writeInt32BE(0, 8);
  await assert.rejects(followerLog.appendAsFollower(invalidLength, 1), /invalid length/u);
  const incompleteBatch = batch('incomplete', 'batch', 1);
  await assert.rejects(followerLog.appendAsFollower(incompleteBatch.subarray(0, incompleteBatch.byteLength - 1), 1),
    /incomplete record batch/u);

  const futureEpochBatch = encodeRecordBatch([{ key: 'future', value: 'epoch', timestamp: 2 }], 1_000_000, {
    partitionLeaderEpoch: 2,
    baseTimestamp: 2,
  });
  assert.equal(await followerLog.appendAsFollower(futureEpochBatch, 1), 0n);
  assert.equal(followerLog.logEndOffset, 0n);

  const discontinuousPath = join(root, 'discontinuous.log');
  await writeFile(discontinuousPath, batch('base', 'record', 1));
  await writeFile(`${discontinuousPath}.segment.${'5'.padStart(20, '0')}`, batch('gap', 'record', 2));
  await assert.rejects(KafkaPartitionLog.open(options(discontinuousPath)), /discontinuous segment sequence/u);

  const emptyMiddlePath = join(root, 'empty-middle.log');
  const emptyMiddle = await KafkaPartitionLog.open(options(emptyMiddlePath, { logSegmentBytes: 1 }));
  logs.push(emptyMiddle);
  await emptyMiddle.append(batch('first', 'value', 1));
  await emptyMiddle.append(batch('second', 'value', 2));
  await emptyMiddle.append(batch('third', 'value', 3));
  await emptyMiddle.close();
  const middleSegmentPath = `${emptyMiddlePath}.segment.${'1'.padStart(20, '0')}`;
  await writeFile(middleSegmentPath, new Uint8Array());
  await assert.rejects(KafkaPartitionLog.open(options(emptyMiddlePath, { logSegmentBytes: 1 })),
    /empty non-final segment/u);
});

test('partition log preserves snapshot replacement failures and closes after truncate errors', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-replacement-failure-'));
  const logs = [];
  t.after(async () => {
    await Promise.all(logs.map((log) => log.close().catch(() => undefined)));
    await rm(root, { recursive: true, force: true });
  });

  const replacementLog = await KafkaPartitionLog.open(options(join(root, 'replacement.log')));
  logs.push(replacementLog);
  const originalOpen = KafkaPartitionLog.open;
  const originalClose = replacementLog.close;
  const closeFailure = new Error('replacement close failed');
  const reopenFailure = new Error('replacement reopen failed');
  replacementLog.close = async () => { throw closeFailure; };
  KafkaPartitionLog.open = async () => { throw reopenFailure; };
  try {
    await assert.rejects(replacementLog.installSnapshotBase(10n, 3), (cause) => {
      assert.ok(cause instanceof AggregateError);
      assert.deepEqual(cause.errors, [closeFailure, reopenFailure]);
      return true;
    });
  } finally {
    replacementLog.close = originalClose;
    KafkaPartitionLog.open = originalOpen;
  }

  const markerFailurePath = join(root, 'marker-failure.log');
  const markerFailureLog = await KafkaPartitionLog.open(options(markerFailurePath));
  logs.push(markerFailureLog);
  await mkdir(`${markerFailurePath}.snapshot-install`);
  await assert.rejects(markerFailureLog.installSnapshotBase(10n, 3), /EISDIR|directory/u);
  const stagingDirectory = `${markerFailurePath}.snapshot-install.${'10'.padStart(20, '0')}`;
  await unlink(stagingDirectory);
  await mkdir(stagingDirectory);
  await assert.rejects(markerFailureLog.installSnapshotBase(10n, 3), /EISDIR/u);
  await rm(stagingDirectory, { recursive: true, force: true });

  const truncateLog = await KafkaPartitionLog.open(options(join(root, 'truncate.log')));
  logs.push(truncateLog);
  await truncateLog.append(batch('truncate', 'failure', 1));
  const segment = truncateLog.activeSegment;
  assert.ok(segment);
  const originalTruncate = segment.file.truncate;
  const truncateFailure = new Error('segment truncate failed');
  segment.file.truncate = async () => { throw truncateFailure; };
  try {
    await assert.rejects(truncateLog.truncateTo(0n), (cause) => {
      assert.match(cause.message, /could not be truncated/u);
      assert.equal(cause.cause, truncateFailure);
      return true;
    });
  } finally {
    segment.file.truncate = originalTruncate;
  }
  assert.equal(truncateLog.closed, true);
});

test('partition log preserves readable records when snapshot staging cannot be created', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-snapshot-stage-failure-'));
  const logDirectory = join(root, 'data');
  await mkdir(logDirectory);
  const path = join(logDirectory, 'orders-0.log');
  const log = await KafkaPartitionLog.open(options(path));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  await log.append(batch('survives', 'staging failure', 100));
  await log.advanceHighWatermark(1n);
  await rm(logDirectory, { recursive: true, force: true });
  await assert.rejects(log.installSnapshotBase(10n, 3), /staging segment could not be written/u);
  assert.equal(log.logEndOffset, 1n);
  assert.deepEqual(decodeRecordSetWithPosition((await log.fetch(0n, 1_000_000)).records)
    .records.map(({ key }) => Buffer.from(key ?? []).toString()), ['survives']);
  await mkdir(logDirectory);
});

test('partition log completes interrupted snapshot installs and removes orphan staging files', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-snapshot-recovery-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const markerFor = (offset, epoch) => {
    const marker = Buffer.alloc(22);
    marker.write('KSI1', 0, 'ascii');
    marker.writeUInt16BE(1, 4);
    marker.writeBigInt64BE(offset, 6);
    marker.writeInt32BE(epoch, 14);
    marker.writeUInt32BE(crc32c(marker.subarray(0, 18)), 18);
    return marker;
  };

  const orphanPath = join(root, 'orphan.log');
  const orphanStagingPath = `${orphanPath}.snapshot-install.${'10'.padStart(20, '0')}`;
  await writeFile(orphanStagingPath, 'uncommitted snapshot staging data');
  const orphanLog = await KafkaPartitionLog.open(options(orphanPath));
  assert.equal((await readdir(root)).includes('orphan.log.snapshot-install.00000000000000000010'), false);
  await orphanLog.close();

  const path = join(root, 'installed.log');
  let log = await KafkaPartitionLog.open(options(path));
  log = await log.installSnapshotBase(10n, 3);
  await log.close();
  await writeFile(`${path}.snapshot-install`, markerFor(10n, 3));

  log = await KafkaPartitionLog.open(options(path));
  assert.equal(log.logStartOffset, 10n);
  assert.equal(log.highWatermark, 10n);
  await log.close();

  await writeFile(`${path}.segment.${'10'.padStart(20, '0')}`, 'unexpected bytes');
  await writeFile(`${path}.snapshot-install`, markerFor(10n, 3));
  await assert.rejects(KafkaPartitionLog.open(options(path)), /contains unexpected data/u);

  await writeFile(`${path}.snapshot-install`, Buffer.alloc(22));
  await assert.rejects(KafkaPartitionLog.open(options(path)), /install marker has an invalid format/u);
  await writeFile(`${path}.snapshot-install`, markerFor(-1n, 3));
  await assert.rejects(KafkaPartitionLog.open(options(path)), /invalid snapshot ID/u);
});

test('partition log reports cleanup failures for interrupted install directories', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-cleanup-failure-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const nonce = 'b'.repeat(16);

  const deletedPath = join(root, 'deleted.log');
  await mkdir(`${deletedPath}.deleted.${nonce}`);
  const deletedLog = await KafkaPartitionLog.open(options(deletedPath));
  await deletedLog.close();

  const cleaningPath = join(root, 'cleaning.log');
  await mkdir(`${cleaningPath}.cleaning.${nonce}`);
  await assert.rejects(KafkaPartitionLog.open(options(cleaningPath)), { code: 'EISDIR' });

  const markerPath = join(root, 'marker.log');
  await mkdir(`${markerPath}.snapshot-install`);
  await assert.rejects(KafkaPartitionLog.open(options(markerPath)), /install marker could not be read/u);

  const orphanPath = join(root, 'orphan.log');
  await mkdir(`${orphanPath}.snapshot-install.${'1'.padStart(20, '0')}`);
  await assert.rejects(KafkaPartitionLog.open(options(orphanPath)), { code: 'EISDIR' });

  const stagedPath = join(root, 'staged.log');
  const offset = 2n;
  const marker = Buffer.alloc(22);
  marker.write('KSI1', 0, 'ascii');
  marker.writeUInt16BE(1, 4);
  marker.writeBigInt64BE(offset, 6);
  marker.writeInt32BE(0, 14);
  marker.writeUInt32BE(crc32c(marker.subarray(0, 18)), 18);
  await writeFile(`${stagedPath}.snapshot-install.${offset.toString().padStart(20, '0')}`, new Uint8Array());
  await mkdir(`${stagedPath}.segment.${offset.toString().padStart(20, '0')}`);
  await writeFile(`${stagedPath}.snapshot-install`, marker);
  await assert.rejects(KafkaPartitionLog.open(options(stagedPath)), { code: 'EISDIR' });
});

test('partition log restores producer sequence history after advancing its retained start', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-producer-recovery-'));
  const path = join(root, 'producer-recovery.log');
  let log = await KafkaPartitionLog.open(options(path, { logSegmentBytes: 1_000_000 }));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  const timestampBase = Date.now();
  const producerBatch = (baseSequence, timestamp) => encodeRecordBatch([{
    key: 'producer-state',
    value: `sequence-${baseSequence}`,
    timestamp,
  }], 1_000_000, {
    baseTimestamp: timestamp,
    producerId: 31n,
    producerEpoch: 2,
    baseSequence,
  });

  assert.equal(await log.append(producerBatch(0, timestampBase), 2), 0n);
  await log.advanceHighWatermark(1n);
  await log.advanceLogStartOffset(1n);
  await log.writePartitionStateSnapshot(1n, new Map([
    [31n, {
      epoch: 2,
      lastSequence: 0,
      lastTimestamp: BigInt(timestampBase),
      coordinatorEpoch: -1,
      recentBatches: [{ firstSequence: 0, lastSequence: 0, baseOffset: 0n }],
    }],
    [32n, {
      epoch: 0,
      lastSequence: -1,
      lastTimestamp: -1n,
      coordinatorEpoch: -1,
      recentBatches: [],
    }],
  ]), [{ epoch: 2, endOffset: 1n }]);
  await log.close();

  log = await KafkaPartitionLog.open(options(path, { logSegmentBytes: 1_000_000 }));
  assert.deepEqual(log.getActiveProducerStates().map(({ producerId, producerEpoch, lastSequence, coordinatorEpoch }) => ({
    producerId, producerEpoch, lastSequence, coordinatorEpoch,
  })), [
    { producerId: 31n, producerEpoch: 2, lastSequence: 0, coordinatorEpoch: -1 },
    { producerId: 32n, producerEpoch: 0, lastSequence: -1, coordinatorEpoch: -1 },
  ]);
  await assert.rejects(log.append(producerBatch(0, timestampBase + 1), 2), (error) => error?.errorCode === 46);
  assert.equal(await log.append(producerBatch(1, timestampBase + 2), 2), 1n);
  assert.equal(log.getActiveProducerStates().find(({ producerId }) => producerId === 31n)?.lastSequence, 1);
});

test('partition log transfers retained producer and transaction state to matching replicas', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-state-transfer-'));
  const sourcePath = join(root, 'source.log');
  const targetPath = join(root, 'target.log');
  const source = await KafkaPartitionLog.open(options(sourcePath, { logSegmentBytes: 1_000_000 }));
  let target = await KafkaPartitionLog.open(options(targetPath, { logSegmentBytes: 1_000_000 }));
  const transactionSource = await KafkaPartitionLog.open(options(join(root, 'transaction-source.log')));
  const transactionTarget = await KafkaPartitionLog.open(options(join(root, 'transaction-target.log')));
  t.after(async () => {
    await source.close();
    await target.close();
    await transactionSource.close();
    await transactionTarget.close();
    await rm(root, { recursive: true, force: true });
  });

  const timestamp = Date.now();
  const producerBatch = encodeRecordBatch([{ key: 'producer', value: 'retained', timestamp }], 1_000_000, {
    baseTimestamp: timestamp,
    producerId: 91n,
    producerEpoch: 2,
    baseSequence: 0,
    partitionLeaderEpoch: 1,
  });
  await source.append(producerBatch, 1);
  await source.advanceHighWatermark(1n);
  await source.advanceLogStartOffset(1n);
  target = await target.installSnapshotBase(1n, 1);

  await source.copyRetainedStateTo(target);
  assert.deepEqual(target.getActiveProducerStates().map(({ producerId, producerEpoch, lastSequence }) => ({
    producerId, producerEpoch, lastSequence,
  })), [{ producerId: 91n, producerEpoch: 2, lastSequence: 0 }]);
  assert.equal(target.endOffsetForEpoch(1).endOffset, 1n);

  await transactionSource.appendTransactional(transactionalBatch('transaction', 'open', timestamp, {
    producerId: 92n,
  }), 92n, 0);
  await transactionTarget.append(batch('placeholder', 'same end offset', timestamp));
  assert.equal(await transactionSource.synchronizeOngoingTransactionsTo(transactionTarget), true);
  assert.equal(transactionTarget.lastStableOffset, 0n);
  assert.equal(await transactionSource.synchronizeOngoingTransactionsTo(target), false);
});

test('partition log keeps records readable after a compaction replacement fails', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-compaction-replacement-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders.log'), {
    logSegmentBytes: 1, compactionEnabled: true, minCleanableDirtyRatio: 0, fileDeleteDelayMs: 0n,
  }));
  t.after(async () => {await log.close(); await rm(root, { recursive: true, force: true });});
  for (const [value, timestamp] of [['old', 100], ['middle', 200], ['latest', 300]]) {
    await log.append(batch('key', value, timestamp));
  }
  await log.advanceHighWatermark(3n);
  const segment = log.segments[0];
  const originalPath = segment.path;
  const blocked = join(root, 'blocked');
  await mkdir(blocked);
  segment.path = blocked;
  try {
    await assert.rejects(log.compactSegments(0n, 1000), /could not be compacted/u);
    assert.equal(log.closed, false);
    assert.equal(log.cleanerOffsetValue, 0n);
    assert.equal((await readdir(root)).some((entry) => entry.startsWith('blocked.cleaning.')), false);
  } finally {
    segment.path = originalPath;
  }
  const values = async () => decodeRecordSetWithPosition((await log.fetch(0n, 1_000_000)).records)
    .records.map(({ value }) => Buffer.from(value ?? []).toString());
  assert.deepEqual(await values(), ['old', 'middle', 'latest']);
  await log.compactSegments(0n, 1000);
  assert.deepEqual(await values(), ['middle', 'latest']);
  await log.append(batch('other', 'other', 400));
  await log.advanceHighWatermark(4n);
  await log.compactSegments(0n, 1000);
  assert.deepEqual(await values(), ['latest', 'other']);
});

test('partition log removes temporary index files after a failed replacement', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-index-replacement-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders.log')));
  t.after(async () => {await log.close(); await rm(root, { recursive: true, force: true });});
  await log.append(batch('key', 'value', 100));
  const segment = log.segments[0];
  const path = log.offsetIndexPath(segment);
  const backup = `${path}.backup`;
  let backedUp = false;
  try {
    await rename(path, backup);
    backedUp = true;
  } catch (error) {
    if (error.code !== 'ENOENT') {throw error;}
  }
  await mkdir(path);
  try {
    await assert.rejects(log.persistSegmentIndexes(segment), /could not be persisted/u);
    assert.equal((await readdir(root)).some((entry) => entry.includes('.tmp.')), false);
  } finally {
    await rm(path, { recursive: true, force: true });
    if (backedUp) {await rename(backup, path);}
  }
  await log.persistSegmentIndexes(segment);
  const fetched = await log.fetch(0n, 1_000_000);
  assert.equal(decodeRecordSetWithPosition(fetched.records).records.length, 1);
});

test('partition log restores delayed indexes or retains them for cleanup after replacement fails', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-delayed-index-'));
  const log = await KafkaPartitionLog.open(options(join(root, 'orders.log')));
  t.after(async () => {await log.close(); await rm(root, { recursive: true, force: true });});
  await log.append(batch('key', 'value', 100));
  const segment = log.segments[0];
  await log.persistBatchIndex(segment);
  for (const kind of ['checkpoint', 'batch']) {
    for (const failRestore of [false, true]) {
      const path = kind === 'batch' ? log.batchIndexPath(segment) : join(root, `checkpoint-${failRestore}`);
      if (kind === 'checkpoint') {await writeFile(path, 'previous');}
      const previous = await readFile(path);
      const originalRename = fsPromises.rename;
      const failure = new Error('replacement failed');
      let delayedPath;
      fsPromises.rename = async (from, to) => {
        if (String(from).startsWith(`${path}.tmp.`) && to === path) {throw failure;}
        if (from === path && String(to).startsWith(`${path}.deleted.`)) {
          await originalRename(from, to);
          delayedPath = to;
          return;
        }
        if (from === delayedPath && to === path && failRestore) {throw new Error('restore failed');}
        return originalRename(from, to);
      };
      syncBuiltinESMExports();
      try {
        const replace = kind === 'batch'
          ? log.persistBatchIndex(segment, 60_000n)
          : log.replaceAtomicFile(path, Buffer.from('new'), 'Checkpoint', 60_000n);
        await assert.rejects(replace, (error) => error instanceof KafkaProtocolError && error.cause === failure);
        assert.ok(delayedPath);
        assert.deepEqual(await readFile(failRestore ? delayedPath : path), previous);
        assert.equal((await readdir(root)).some((entry) => entry.includes('.tmp.')), false);
      } finally {
        fsPromises.rename = originalRename;
        syncBuiltinESMExports();
        if (failRestore && delayedPath) {await originalRename(delayedPath, path).catch(() => undefined);}
      }
    }
  }
});

test('partition log restores or closes safely when a delayed compaction replacement fails', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-delayed-compaction-'));
  const openLogs = [];
  t.after(async () => {
    await Promise.all(openLogs.map((log) => log.close()));
    await rm(root, { recursive: true, force: true });
  });
  for (const failure of ['rename', 'directory-sync']) {
    const path = join(root, `${failure}.log`);
    const settings = options(path, { fileDeleteDelayMs: 60_000n });
    const log = await KafkaPartitionLog.open(settings);
    openLogs.push(log);
    await log.append(batch('key', 'value', 100));
    await log.advanceHighWatermark(1n);
    const segment = log.segments[0];
    const contents = await readFile(segment.path);
    const originalRename = fsPromises.rename;
    const originalOpen = fsPromises.open;
    let renamed = false;
    let injected = false;
    fsPromises.rename = async (from, to) => {
      if (String(from).includes('.cleaning.')) {
        assert.deepEqual(await readFile(to), contents);
        if (failure === 'rename') {injected = true; throw new Error('rename failed');}
        await originalRename(from, to);
        renamed = true;
        return;
      }
      return originalRename(from, to);
    };
    fsPromises.open = async (file, flags, ...args) => {
      if (failure === 'directory-sync' && renamed && file === root && flags === 'r') {
        injected = true;
        throw new Error('directory unavailable');
      }
      return originalOpen(file, flags, ...args);
    };
    syncBuiltinESMExports();
    try {
      await assert.rejects(log.replaceCompactedSegmentFile(segment, contents), /could not be compacted/u);
    } finally {
      fsPromises.rename = originalRename;
      fsPromises.open = originalOpen;
      syncBuiltinESMExports();
    }
    assert.equal(injected, true);
    assert.equal(log.closed, failure === 'directory-sync');
    assert.deepEqual(await readFile(segment.path), contents);
    assert.equal((await readdir(root)).some((entry) => entry.includes('.cleaning.')), false);
    if (failure === 'directory-sync') {
      const reopened = await KafkaPartitionLog.open(settings);
      openLogs.push(reopened);
      const fetched = await reopened.fetch(0n, 1_000_000);
      assert.equal(Buffer.from(decodeRecordSetWithPosition(fetched.records).records[0].value).toString(), 'value');
    } else {
      const fetched = await log.fetch(0n, 1_000_000);
      assert.equal(Buffer.from(decodeRecordSetWithPosition(fetched.records).records[0].value).toString(), 'value');
    }
  }
});

test('partition log validates producer snapshots and persisted time indexes', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-partition-log-snapshot-validation-'));
  const path = join(root, 'validation.log');
  const log = await KafkaPartitionLog.open(options(path));
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  const validEmptyState = {
    epoch: 0,
    lastSequence: -1,
    lastTimestamp: -1n,
    coordinatorEpoch: -1,
    recentBatches: [],
  };
  for (const [producerId, state] of [
    [-1n, validEmptyState],
    [31n, { ...validEmptyState, epoch: -1 }],
    [31n, { ...validEmptyState, lastSequence: -2 }],
    [31n, { ...validEmptyState, lastSequence: 0 }],
    [31n, { ...validEmptyState, lastSequence: 0x8000_0000 }],
    [31n, { ...validEmptyState, lastTimestamp: -2n }],
    [31n, { ...validEmptyState, coordinatorEpoch: -2 }],
    [31n, {
      ...validEmptyState,
      lastSequence: 0,
      recentBatches: Array.from({ length: 6 }, () => ({ firstSequence: 0, lastSequence: 0, baseOffset: 0n })),
    }],
    [31n, {
      ...validEmptyState,
      lastSequence: 1,
      recentBatches: [{ firstSequence: 0, lastSequence: 0, baseOffset: 0n }],
    }],
  ]) {
    await assert.rejects(log.writePartitionStateSnapshot(0n, new Map([[producerId, state]]), []),
      /invalid producer state/u);
  }

  const incompleteHistory = {
    epoch: 0,
    lastSequence: 0,
    lastTimestamp: -1n,
    coordinatorEpoch: -1,
    recentBatches: [undefined, { firstSequence: 0, lastSequence: 0, baseOffset: 0n }],
  };
  await assert.rejects(log.writePartitionStateSnapshot(1n, new Map([[31n, incompleteHistory]]), []),
    /incomplete batch history/u);

  const segment = log.segments[0];
  assert.ok(segment);
  segment.timeIndexEntries.push(undefined);
  await assert.rejects(log.persistSegmentIndexes(segment), /invalid time index entry/u);
  segment.timeIndexEntries.pop();

  const legacyPath = join(root, 'legacy-state.log');
  let legacyLog = await KafkaPartitionLog.open(options(legacyPath));
  legacyLog = await legacyLog.installSnapshotBase(10n, 3);
  await legacyLog.close();

  const encodeLegacyState = ({ snapshotOffset = 10n, producers = [{
    producerId: 31n,
    epoch: 2,
    lastSequence: 0,
    batches: [{ firstSequence: 0, lastSequence: 0, baseOffset: 0n }],
  }], leaderEpochs = [{ epoch: 2, endOffset: 10n }], corruptChecksum = false } = {}) => {
    const legacyProducerEntryBytes = 20 + 5 * 16;
    const contentLength = 24 + producers.length * legacyProducerEntryBytes + leaderEpochs.length * 12;
    const checkpoint = Buffer.alloc(contentLength + 4);
    checkpoint.write('KPS1', 0, 'ascii');
    checkpoint.writeUInt16BE(1, 4);
    checkpoint.writeBigInt64BE(snapshotOffset, 8);
    checkpoint.writeUInt32BE(producers.length, 16);
    checkpoint.writeUInt32BE(leaderEpochs.length, 20);
    let position = 24;
    for (const producer of producers) {
      checkpoint.writeBigInt64BE(producer.producerId, position);
      checkpoint.writeInt32BE(producer.epoch, position + 8);
      checkpoint.writeInt32BE(producer.lastSequence, position + 12);
      checkpoint.writeUInt8(producer.batches.length, position + 16);
      for (let batchIndex = 0; batchIndex < producer.batches.length; batchIndex += 1) {
        const batchPosition = position + 20 + batchIndex * 16;
        const recordBatch = producer.batches[batchIndex];
        checkpoint.writeInt32BE(recordBatch.firstSequence, batchPosition);
        checkpoint.writeInt32BE(recordBatch.lastSequence, batchPosition + 4);
        checkpoint.writeBigInt64BE(recordBatch.baseOffset, batchPosition + 8);
      }
      position += legacyProducerEntryBytes;
    }
    for (const leaderEpoch of leaderEpochs) {
      checkpoint.writeInt32BE(leaderEpoch.epoch, position);
      checkpoint.writeBigInt64BE(leaderEpoch.endOffset, position + 4);
      position += 12;
    }
    checkpoint.writeUInt32BE(crc32c(checkpoint.subarray(0, contentLength)), contentLength);
    if (corruptChecksum) {checkpoint[contentLength] ^= 0xff;}
    return checkpoint;
  };

  const statePath = `${legacyPath}.producer-state`;
  await writeFile(statePath, encodeLegacyState());
  legacyLog = await KafkaPartitionLog.open(options(legacyPath));
  assert.deepEqual(legacyLog.getActiveProducerStates().map(({ producerId, producerEpoch, lastSequence, lastTimestamp, coordinatorEpoch }) => ({
    producerId, producerEpoch, lastSequence, lastTimestamp, coordinatorEpoch,
  })), [{
    producerId: 31n,
    producerEpoch: 2,
    lastSequence: 0,
    lastTimestamp: -1n,
    coordinatorEpoch: -1,
  }]);
  await legacyLog.close();

  for (const [checkpoint, message] of [
    [encodeLegacyState({ corruptChecksum: true }), /invalid checksum or length/u],
    [encodeLegacyState({ snapshotOffset: -1n }), /invalid offset/u],
    [encodeLegacyState({ producers: [{ producerId: 31n, epoch: 2, lastSequence: -1, batches: [] }] }), /invalid producer entry/u],
    [encodeLegacyState({ producers: [
      { producerId: 31n, epoch: 2, lastSequence: 0, batches: [{ firstSequence: -1, lastSequence: 0, baseOffset: 0n }] },
    ] }), /invalid batch history/u],
    [encodeLegacyState({ producers: [
      { producerId: 31n, epoch: 2, lastSequence: 0, batches: [{ firstSequence: 0, lastSequence: 0, baseOffset: 0n }] },
      { producerId: 31n, epoch: 2, lastSequence: 0, batches: [{ firstSequence: 0, lastSequence: 0, baseOffset: 0n }] },
    ], leaderEpochs: [] }), /inconsistent producer history/u],
    [encodeLegacyState({ leaderEpochs: [{ epoch: -1, endOffset: 10n }] }), /invalid leader epoch history/u],
  ]) {
    await writeFile(statePath, checkpoint);
    await assert.rejects(KafkaPartitionLog.open(options(legacyPath)), message);
  }
});
