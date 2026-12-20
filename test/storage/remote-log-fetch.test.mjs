import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, truncate, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { listOffsetsApiResponse } from '../../dist/broker/list-offsets-api-handler.js';
import {
  decodeListOffsetsResponse, encodeListOffsetsRequest, listOffsetsEarliestPendingUploadTimestamp, listOffsetsLatestTieredTimestamp,
} from '../../dist/protocol/list-offsets.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { decodeRecordSetWithPosition, filterRecordBatchFromOffset } from '../../dist/protocol/record-batch.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { KafkaFileSystemRemoteLogStorage } from '../../dist/storage/remote-log-storage.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

function compressionSensitiveBatch() {
  let seed = 1;
  const next = () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed >>> 8;
  };
  const words = Array.from({ length: 32 }, () => Array.from({ length: 12 + next() % 36 },
    () => String.fromCharCode(97 + next() % 26)).join(''));
  const messages = Array.from({ length: 512 }, (_, index) => ({ key: `order-${index}`,
    value: Array.from({ length: 3 + next() % 5 }, () => words[next() % words.length]).join(' '), timestamp: 1 }));
  return encodeRecordBatch(messages, 1_000_000, { compression: 'zstd', compressionZstdLevel: 19 });
}

test('partial fetch limits the recompressed batch size', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-partial-compression-'));
  await formatKafkaStorage({ logDirectory: directory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory: directory, nodeId: 1,
    maxBatchBytes: 1_000_000, defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await rm(directory, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('orders', 1, 1000);
  const log = manager.getTopic('orders')[0];
  const batch = compressionSensitiveBatch();
  const partial = filterRecordBatchFromOffset(batch, 1n);
  assert.ok(partial && partial.byteLength > batch.byteLength);
  await log.append(batch, 1);
  await log.advanceHighWatermark(512n);

  const limited = await log.fetch(1n, 1_000_000, true, 0, 512n, batch.byteLength);
  assert.equal(limited.oversizedBatch, true);
  assert.equal(limited.records, null);
  const fetched = await log.fetch(1n, 1_000_000, true, 0, 512n, partial.byteLength);
  const records = decodeRecordSetWithPosition(fetched.records).records;
  assert.equal(records.length, 511);
  assert.equal(records[0].offset, 1n);
  assert.equal(records.at(-1).offset, 511n);
});

test('remote fetch limits the size of a recompressed partial batch', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-partial-compression-'));
  const logDirectory = join(root, 'broker');
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const provider = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logSegmentBytes: 1, logLocalRetentionMs: 0n, logRemoteCopyLagMs: 0n,
    logRetentionCheckIntervalMs: 60_000, remoteLogStorageProvider: provider });
  t.after(async () => {await manager.close(); await provider.close(); await rm(root, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('tiered', 1, 1000, 1, undefined,
    new Map([['remote.storage.enable', 'true'], ['retention.ms', '-1']]));
  const log = manager.getTopic('tiered')[0];
  const batch = compressionSensitiveBatch();
  const partial = filterRecordBatchFromOffset(batch, 1n);
  assert.ok(partial && partial.byteLength > batch.byteLength);
  await log.append(batch, 1);
  await log.append(encodeRecordBatch([{ value: 'next', timestamp: 1 }], 1_000_000), 1);
  await log.advanceHighWatermark(513n);
  await manager.offloadRemoteLogSegments('tiered', 0, log);
  await manager.cleanupRetentionOnce();
  assert.equal(log.localLogStartOffset, 512n);
  const fetch = (maxFirstBatchBytes) => manager.fetchRemotePartition('tiered', 0, {
    offset: 1n, maxOffset: 512n, maxBytes: 1_000_000, allowOversizedFirstBatch: true,
    isolationLevel: 0, maxFirstBatchBytes, log,
  });
  const limited = await fetch(batch.byteLength);
  assert.equal(limited.oversizedBatch, true);
  assert.equal(limited.records, null);
  assert.equal(limited.nextOffset, 1n);
  const fetched = await fetch(partial.byteLength);
  const records = decodeRecordSetWithPosition(fetched.records).records;
  assert.equal(records.length, 511);
  assert.equal(records[0].offset, 1n);
  assert.equal(records.at(-1).offset, 511n);
  assert.equal(fetched.nextOffset, 512n);
});

test('remote export keeps segments local when their files or indexes are unavailable', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-remote-export-'));
  await formatKafkaStorage({ logDirectory: directory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory: directory, nodeId: 1,
    maxBatchBytes: 1_000_000, defaultPartitions: 1, logSegmentBytes: 1, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await rm(directory, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('segments', 1, 1000);
  const log = manager.getTopic('segments')[0];
  for (const value of ['one', 'two']) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(2n);
  assert.equal(await log.withCompletedRemoteLogSegments(async () => {}), 1);
  const segment = log.segments[0];
  const stat = t.mock.method(segment.file, 'stat', async () => ({ isFile: () => true, size: 0n }));
  try {
    await assert.rejects(log.withCompletedRemoteLogSegments(async () => assert.fail('invalid log exported')),
      /not ready for remote storage/u);
  } finally {
    stat.mock.restore();
  }
  const filePrototype = Object.getPrototypeOf(segment.file);
  const originalStat = filePrototype.stat;
  const indexStat = t.mock.method(filePrototype, 'stat', async function (...args) {
    return this === segment.file ? originalStat.apply(this, args) : { isFile: () => false, size: 0n };
  });
  try {
    await assert.rejects(log.withCompletedRemoteLogSegments(async () => assert.fail('invalid index exported')),
      /batch index.*not ready for remote storage/u);
  } finally {
    indexStat.mock.restore();
  }
  assert.equal(await log.withCompletedRemoteLogSegments(async () => {}), 1);
});

test('completed remote segments expose repeatable bounded reads and leader epochs', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-remote-segments-'));
  await formatKafkaStorage({ logDirectory: directory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const manager = await KafkaLogManager.open({
    logDirectory: directory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1,
    logSegmentBytes: 1024, logRetentionCheckIntervalMs: 60_000,
  });
  t.after(async () => {
    await manager.close();
    await rm(directory, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('segments', 1, 1000);
  const log = manager.getTopic('segments')[0];
  for (const [value, epoch] of [['one', 1], ['two', 1], ['three', 2], ['x'.repeat(1200), 2]]) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), epoch);
  }
  let visited = 0;
  const count = await log.withCompletedRemoteLogSegments(async (segment) => {
    visited += 1;
    assert.equal(segment.baseOffset, 0n);
    assert.equal(segment.endOffset, 2n);
    assert.deepEqual(segment.segmentLeaderEpochs, [
      { epoch: 1, startOffset: 0n }, { epoch: 2, startOffset: 2n },
    ]);
    for (const source of Object.values(segment.files)) {
      assert.ok(source.sizeBytes > 0n);
      const first = await source.read(0n, 1);
      assert.equal(first.byteLength, 1);
      assert.deepEqual(await source.read(0n, 1), first);
      assert.equal((await source.read(source.sizeBytes, 0)).byteLength, 0);
      await assert.rejects(source.read(-1n, 1), /read range is invalid/u);
      await assert.rejects(source.read(0n, -1), /read range is invalid/u);
      await assert.rejects(source.read(source.sizeBytes, 1), /read range is invalid/u);
    }
  });
  assert.equal(count, 1);
  assert.equal(visited, 1);
  await assert.rejects(log.withCompletedRemoteLogSegments(null), /callback must be a function/u);
  await assert.rejects(log.fetch(0n, 1000, true, 0, log.logEndOffset, -1), /size limit must be non-negative/u);
});

test('remote export reports files truncated after the snapshot was opened', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-remote-short-read-'));
  await formatKafkaStorage({ logDirectory: directory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory: directory, nodeId: 1,
    maxBatchBytes: 1_000_000, defaultPartitions: 1, logSegmentBytes: 1, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {
    await manager.close();
    await rm(directory, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('segments', 1, 1000);
  const log = manager.getTopic('segments')[0];
  for (const value of ['one', 'two']) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(2n);
  const segment = log.segments[0];
  for (const [name, path, error] of [
    ['batch-index', log.batchIndexPath(segment), /file ended before the requested range/u],
    ['log', segment.path, /ended while reading a record batch/u],
  ]) {
    const original = await readFile(path);
    const count = await log.withCompletedRemoteLogSegments(async ({ files }) => {
      try {
        await truncate(path, 0);
        await assert.rejects(files[name].read(0n, 1), error);
      } finally {
        await writeFile(path, original);
      }
      assert.deepEqual(await files[name].read(0n, 1), original.subarray(0, 1));
    });
    assert.equal(count, 1);
  }
});

test('remote fetch joins segments, respects byte limits and handles short reads', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-fetch-'));
  const logDirectory = join(root, 'broker');
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const provider = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') });
  const manager = await KafkaLogManager.open({
    logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1,
    logSegmentBytes: 1, logLocalRetentionMs: 0n, logRemoteCopyLagMs: 0n,
    logRetentionCheckIntervalMs: 60_000, remoteLogStorageProvider: provider,
  });
  t.after(async () => {
    await manager.close();
    await provider.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('tiered', 1, 1000, 1, undefined,
    new Map([['remote.storage.enable', 'true'], ['retention.ms', '-1']]));
  const log = manager.getTopic('tiered')[0];
  const firstBatch = encodeRecordBatch([{ value: 'one', timestamp: 1 }, { value: 'two', timestamp: 1 }], 1_000_000);
  await log.append(firstBatch, 1);
  for (const value of ['three', 'four']) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(4n);
  const tieredOffset = async (timestamp) => {
    const request = encodeListOffsetsRequest(11, { replicaId: -1, isolationLevel: 0,
      topics: [{ name: 'tiered', partitions: [{ partitionIndex: 0, timestamp }] }] });
    const response = await listOffsetsApiResponse({ nodeId: 1, logManager: manager, isAuthorized: () => true },
      11, request, 'User:test', 'localhost');
    return decodeListOffsetsResponse(11, response).topics[0].partitions[0];
  };
  for (const timestamp of [listOffsetsLatestTieredTimestamp, listOffsetsEarliestPendingUploadTimestamp]) {
    assert.equal((await tieredOffset(timestamp)).offset, -1n);
  }
  const localSize = log.localLogSizeBytes;
  assert.equal(log.localLogSizeBytesNotInRemoteSegments([]), localSize);
  await manager.offloadRemoteLogSegments('tiered', 0, log);
  const ranges = [];
  let copiedLogBytes = 0n;
  await log.withCompletedRemoteLogSegments(async ({ baseOffset, endOffset, files }) => {
    ranges.push({ baseOffset, endOffset });
    copiedLogBytes += files.log.sizeBytes;
  });
  assert.equal(log.localLogSizeBytesNotInRemoteSegments(ranges), localSize - copiedLogBytes);
  assert.equal(log.localLogSizeBytesNotInRemoteSegments([{ baseOffset: 0n, endOffset: 0n }]), localSize);
  assert.deepEqual([(await tieredOffset(listOffsetsLatestTieredTimestamp)).offset,
    (await tieredOffset(listOffsetsEarliestPendingUploadTimestamp)).offset], [2n, 3n]);
  const list = provider.listSegments.bind(provider);
  provider.listSegments = async (scope) => (await list(scope)).sort((a, b) => a.baseOffset < b.baseOffset ? -1 : 1).slice(0, 1);
  try {
    assert.deepEqual([(await tieredOffset(listOffsetsLatestTieredTimestamp)).offset,
      (await tieredOffset(listOffsetsEarliestPendingUploadTimestamp)).offset], [1n, 2n]);
  } finally {
    provider.listSegments = list;
  }
  await manager.cleanupRetentionOnce();
  assert.ok(log.localLogStartOffset >= 2n);

  const read = provider.readSegmentFile.bind(provider);
  provider.readSegmentFile = (identity, name, position, length) => read(identity, name, position, Math.min(length, 13));
  const fetch = (options = {}) => manager.fetchRemotePartition('tiered', 0, {
    offset: 1n, maxOffset: 4n, maxBytes: 1_000_000, allowOversizedFirstBatch: true,
    isolationLevel: 0, maxFirstBatchBytes: 1_000_000, log, ...options,
  });
  const fetched = await fetch();
  const records = decodeRecordSetWithPosition(fetched.records ?? new Uint8Array()).records;
  assert.deepEqual(records.map(({ offset, value }) => [offset, Buffer.from(value).toString()]),
    ['two', 'three', 'four'].slice(0, Number(log.localLogStartOffset - 1n)).map((value, index) => [BigInt(index + 1), value]));
  assert.equal(fetched.nextOffset, log.localLogStartOffset);
  assert.equal((await fetch({ maxBytes: 0, allowOversizedFirstBatch: false })).records, null);
  assert.equal((await fetch({ maxBytes: 1, allowOversizedFirstBatch: false })).records, null);
  assert.equal((await fetch({ offset: 0n, maxOffset: 1n })).records, null);
  const partial = filterRecordBatchFromOffset(firstBatch, 1n);
  assert.ok(partial && partial.byteLength < firstBatch.byteLength);
  const bounded = await fetch({ maxOffset: 2n, maxBytes: partial.byteLength, allowOversizedFirstBatch: false });
  assert.deepEqual(decodeRecordSetWithPosition(bounded.records).records.map(({ offset }) => offset), [1n]);
  assert.ok((await fetch({ maxBytes: 0 })).records);
  assert.equal((await fetch({ maxFirstBatchBytes: 1 })).oversizedBatch, true);
  assert.deepEqual((await fetch({ isolationLevel: 1 })).abortedTransactions, []);

  await manager.createTopicIfAbsent('transactions', 1, 1000, 1, undefined,
    new Map([['remote.storage.enable', 'true'], ['retention.ms', '-1']]));
  const transactionalLog = manager.getTopic('transactions')[0];
  const transactionalBatch = encodeRecordBatch([{ key: 'k', value: 'aborted', timestamp: 1 }], 1_000_000, {
    producerId: 31n, producerEpoch: 0, baseSequence: 0, isTransactional: true,
  });
  const abortMarker = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 0), value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], 1_000_000, { producerId: 31n, producerEpoch: 0, isTransactional: true, isControlBatch: true });
  await transactionalLog.appendTransactional(transactionalBatch, 31n, 0, 1);
  await transactionalLog.appendTransactionMarker(abortMarker, 31n, 0, false, 1);
  await transactionalLog.append(encodeRecordBatch([{ value: 'next', timestamp: 2 }], 1_000_000), 1);
  await transactionalLog.advanceHighWatermark(3n);
  await manager.offloadRemoteLogSegments('transactions', 0, transactionalLog);
  await manager.cleanupRetentionOnce();
  assert.ok(transactionalLog.localLogStartOffset >= 2n);
  const committed = await manager.fetchRemotePartition('transactions', 0, {
    offset: 0n, maxOffset: 3n, maxBytes: 1_000_000, allowOversizedFirstBatch: true,
    isolationLevel: 1, maxFirstBatchBytes: 1_000_000, log: transactionalLog,
  });
  assert.deepEqual(committed.abortedTransactions, [{ producerId: 31n, firstOffset: 0n, markerOffset: 1n }]);
  assert.deepEqual(decodeRecordSetWithPosition(committed.records).records.map(({ offset }) => offset), [0n]);
});

test('remote fetch seeks through sparse indexes and reports incomplete index reads', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-index-'));
  const logDirectory = join(root, 'broker');
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const provider = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logSegmentBytes: 1024, logIndexIntervalBytes: 0, logLocalRetentionMs: 0n,
    logRemoteCopyLagMs: 0n, logRetentionCheckIntervalMs: 60_000, remoteLogStorageProvider: provider });
  t.after(async () => {await manager.close(); await provider.close(); await rm(root, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('indexed', 1, 1000, 1, undefined,
    new Map([['remote.storage.enable', 'true'], ['retention.ms', '-1']]));
  const log = manager.getTopic('indexed')[0];
  for (const value of ['one', 'two', 'three', 'x'.repeat(1200)]) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(4n);
  await manager.offloadRemoteLogSegments('indexed', 0, log);
  await manager.cleanupRetentionOnce();
  assert.equal(log.localLogStartOffset, 3n);
  const read = provider.readSegmentFile.bind(provider);
  const positions = [];
  let mode = 'normal';
  provider.readSegmentFile = async (identity, name, position, length) => {
    if (name === 'log') {positions.push(position);}
    if (name === 'offset-index' && mode === 'empty') {return new Uint8Array();}
    const bytes = await read(identity, name, position, length);
    if (name === 'offset-index' && mode === 'checksum' && length > 20) {
      const damaged = Buffer.from(bytes);
      damaged[damaged.length - 1] ^= 1;
      return damaged;
    }
    return bytes;
  };
  const fetch = () => manager.fetchRemotePartition('indexed', 0, { offset: 2n, maxOffset: 3n,
    maxBytes: 1_000_000, allowOversizedFirstBatch: true, isolationLevel: 0, maxFirstBatchBytes: 1_000_000, log });
  const result = await fetch();
  assert.deepEqual(decodeRecordSetWithPosition(result.records).records.map(({ offset }) => offset), [2n]);
  assert.ok(positions[0] > 0n);
  mode = 'empty';
  await assert.rejects(fetch(), /offset-index file ended before/u);
  mode = 'checksum';
  await assert.rejects(fetch(), /offset index checksum is invalid/u);
});

test('remote fetch scans earlier batches when the offset index has no nearby entry', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-scan-'));
  const logDirectory = join(root, 'broker');
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const provider = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logSegmentBytes: 1024, logIndexIntervalBytes: 1_000_000,
    logLocalRetentionMs: 0n, logRemoteCopyLagMs: 0n, logRetentionCheckIntervalMs: 60_000,
    remoteLogStorageProvider: provider });
  t.after(async () => {await manager.close(); await provider.close(); await rm(root, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('scanned', 1, 1000, 1, undefined,
    new Map([['remote.storage.enable', 'true'], ['retention.ms', '-1']]));
  const log = manager.getTopic('scanned')[0];
  for (const value of ['one', 'two', 'three', 'x'.repeat(1200)]) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(4n);
  await manager.offloadRemoteLogSegments('scanned', 0, log);
  await manager.cleanupRetentionOnce();
  assert.equal(log.localLogStartOffset, 3n);
  const read = provider.readSegmentFile.bind(provider);
  const positions = [];
  provider.readSegmentFile = (identity, name, position, length) => {
    if (name === 'log') {positions.push(position);}
    return read(identity, name, position, length);
  };
  const result = await manager.fetchRemotePartition('scanned', 0, { offset: 2n, maxOffset: 3n,
    maxBytes: 1_000_000, allowOversizedFirstBatch: true, isolationLevel: 0, maxFirstBatchBytes: 1_000_000, log });
  assert.deepEqual(decodeRecordSetWithPosition(result.records).records.map(({ offset }) => offset), [2n]);
  assert.equal(result.nextOffset, 3n);
  assert.equal(positions[0], 0n);
  assert.ok(positions.some((position) => position > 0n));
});

test('remote segments wait for stable transactions and release files after a failed export', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-stable-segments-'));
  await formatKafkaStorage({ logDirectory: directory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory: directory, nodeId: 1,
    maxBatchBytes: 1_000_000, defaultPartitions: 1, logSegmentBytes: 1, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await rm(directory, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('transactions', 1, 1000);
  const log = manager.getTopic('transactions')[0];
  const batch = encodeRecordBatch([{ value: 'pending', timestamp: 1 }], 1_000_000, {
    producerId: 31n, producerEpoch: 0, baseSequence: 0, isTransactional: true,
  });
  await log.appendTransactional(batch, 31n, 0, 1);
  await log.append(encodeRecordBatch([{ value: 'later', timestamp: 2 }], 1_000_000), 1);
  await log.advanceHighWatermark(2n);
  assert.equal(log.lastStableOffset, 0n);
  assert.equal(await log.withCompletedRemoteLogSegments(async () => assert.fail('unstable segment exported')), 0);

  const marker = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 0), value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], 1_000_000, { producerId: 31n, producerEpoch: 0, isTransactional: true, isControlBatch: true });
  await log.appendTransactionMarker(marker, 31n, 0, false, 1);
  await log.append(encodeRecordBatch([{ value: 'after', timestamp: 3 }], 1_000_000), 2);
  await log.advanceHighWatermark(4n);
  assert.equal(log.lastStableOffset, 4n);
  const failure = new Error('remote storage unavailable');
  await assert.rejects(log.withCompletedRemoteLogSegments(async () => {throw failure;}), (cause) => cause === failure);

  const segments = [];
  const count = await log.withCompletedRemoteLogSegments(async ({ baseOffset, endOffset, files, segmentLeaderEpochs }) => {
    segments.push([baseOffset, endOffset, segmentLeaderEpochs]);
    for (const source of Object.values(files)) {
      await assert.rejects(source.read(0n, 0.5), /read range is invalid/u);
      await assert.rejects(source.read(0, 0), /read range is invalid/u);
      assert.equal((await source.read(0n, Number(source.sizeBytes))).byteLength, Number(source.sizeBytes));
    }
  });
  assert.equal(count, 3);
  assert.deepEqual(segments.map(([start, end]) => [start, end]), [[0n, 0n], [1n, 1n], [2n, 2n]]);
  assert.deepEqual(segments[2][2], [{ epoch: 1, startOffset: 2n }]);
});

test('remote export flushes dirty indexes and leaves segments without leader epochs local', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-remote-epochs-'));
  await formatKafkaStorage({ logDirectory: directory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory: directory, nodeId: 1,
    maxBatchBytes: 1_000_000, defaultPartitions: 1, logSegmentBytes: 1, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await rm(directory, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('epochs', 1, 1000);
  const log = manager.getTopic('epochs')[0];
  for (const value of ['one', 'two']) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000));
  }
  await log.advanceHighWatermark(2n);
  const segment = log.segments[0];
  segment.indexDirty = true;
  segment.indexFailed = true;
  assert.equal(await log.withCompletedRemoteLogSegments(async () => assert.fail('epoch-less segment exported')), 0);
  assert.equal(segment.indexDirty, false);
  assert.equal(segment.indexFailed, false);
});

test('remote export keeps a segment local when its leader epochs go backwards', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-remote-epoch-regression-'));
  await formatKafkaStorage({ logDirectory: directory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory: directory, nodeId: 1,
    maxBatchBytes: 1_000_000, defaultPartitions: 1, logSegmentBytes: 1024, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await rm(directory, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('epochs', 1, 1000);
  const log = manager.getTopic('epochs')[0];
  for (const [value, epoch] of [['first', 2], ['older', 1], ['x'.repeat(1200), 3]]) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), epoch);
  }
  await log.advanceHighWatermark(3n);
  assert.equal(await log.withCompletedRemoteLogSegments(async () => assert.fail('regressed epochs exported')), 0);
  assert.deepEqual(decodeRecordSetWithPosition((await log.fetch(0n, 1_000_000)).records).records
    .map(({ offset }) => offset), [0n, 1n, 2n]);
});
