import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { crc32c } from '../../dist/protocol/crc32c.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { fetchKafkaRemoteLogSegments } from '../../dist/storage/remote-log-fetch.js';
import { KafkaFileSystemRemoteLogStorage } from '../../dist/storage/remote-log-storage.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

async function fixture(t, transactional = false) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-integrity-'));
  const logDirectory = join(root, 'broker');
  const clusterId = generateKafkaUuid();
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const storage = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logSegmentBytes: 1024, logIndexIntervalBytes: 0,
    logLocalRetentionMs: 0n, logRemoteCopyLagMs: 0n,
    logRetentionCheckIntervalMs: 60_000, remoteLogStorageProvider: storage });
  t.after(async () => {await manager.close(); await storage.close(); await rm(root, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('orders', 1, 1000, 1, undefined,
    new Map([['remote.storage.enable', 'true'], ['retention.ms', '-1']]));
  const log = manager.getTopic('orders')[0];
  if (transactional) {
    const batch = encodeRecordBatch([{ key: 'key', value: 'aborted', timestamp: 1 }], 1_000_000, {
      producerId: 31n, producerEpoch: 0, baseSequence: 0, isTransactional: true,
    });
    const marker = encodeRecordBatch([{ key: Uint8Array.of(0, 0, 0, 0),
      value: Uint8Array.of(0, 1, 0, 0, 0, 7), timestamp: 1 }], 1_000_000, {
      producerId: 31n, producerEpoch: 0, isTransactional: true, isControlBatch: true,
    });
    await log.appendTransactional(batch, 31n, 0, 1);
    await log.appendTransactionMarker(marker, 31n, 0, false, 1);
  }
  for (const value of ['one', 'two', 'x'.repeat(1200), 'three', 'x'.repeat(1200), 'four']) {
    await log.append(encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(log.logEndOffset);
  await manager.offloadRemoteLogSegments('orders', 0, log);
  await manager.cleanupRetentionOnce();
  const scope = { clusterId, topicId: manager.getTopicId('orders'), partition: 0 };
  const metadata = await manager.listRemoteLogSegments(scope);
  const storedSegments = await storage.listSegments(scope);
  assert.equal(metadata.length, 4);
  assert.equal(log.localLogStartOffset, transactional ? 7n : 5n);
  return { storage, request: { provider: storage, scope, metadata, storedSegments, offset: 0n,
    localLogStartOffset: log.localLogStartOffset, maxOffset: log.logEndOffset, maxBytes: 1_000_000,
    allowOversizedFirstBatch: true, isolationLevel: 0, maxFirstBatchBytes: 1_000_000,
    highWatermark: log.logEndOffset, lastStableOffset: log.logEndOffset,
    logStartOffset: 0n } };
}

test('remote fetch validates bounds and requires contiguous matching segment metadata', async (t) => {
  const { request } = await fixture(t);
  for (const change of [
    { offset: -1n }, { logStartOffset: -1n }, { localLogStartOffset: -1n },
    { offset: 5n }, { maxOffset: -1n }, { maxOffset: 1n << 63n },
    { highWatermark: -1n }, { lastStableOffset: -1n }, { maxBytes: -1 },
    { maxFirstBatchBytes: 0.5 }, { isolationLevel: 2 },
  ]) {
    await assert.rejects(fetchKafkaRemoteLogSegments({ ...request, ...change }), /fetch request is invalid/u);
  }
  await assert.rejects(fetchKafkaRemoteLogSegments({ ...request, metadata: [...request.metadata, request.metadata[0]] }),
    /overlapping offset ranges/u);
  await assert.rejects(fetchKafkaRemoteLogSegments({ ...request, metadata: request.metadata.slice(1) }),
    /do not cover the requested offset/u);
  await assert.rejects(fetchKafkaRemoteLogSegments({ ...request, storedSegments: [] }),
    /do not contain the requested offset/u);
  const invisible = await fetchKafkaRemoteLogSegments({ ...request, isolationLevel: 1, lastStableOffset: 0n });
  assert.equal(invisible.records, null);
  assert.deepEqual(invisible.abortedTransactions, []);
});

test('remote fetch stops before reading batches beyond its byte budget', async (t) => {
  const { storage, request } = await fixture(t);
  const reads = [];
  const provider = {
    async readSegmentFile(identity, name, position, length) {
      if (name === 'log') {reads.push({position, length});}
      return storage.readSegmentFile(identity, name, position, length);
    },
  };
  const fetch = (options) => fetchKafkaRemoteLogSegments({...request, provider, ...options});
  const first = await fetch({maxOffset: 1n});
  assert.ok(first.records);
  reads.length = 0;
  const empty = await fetch({maxBytes: 1, allowOversizedFirstBatch: false});
  assert.equal(empty.records, null);
  assert.equal(empty.nextOffset, 0n);
  assert.ok(reads.every(({length}) => length <= 27));

  const limited = await fetch({maxBytes: first.records.byteLength + 1, allowOversizedFirstBatch: false});
  assert.deepEqual(decodeRecordSetWithPosition(limited.records).records.map(({offset}) => offset), [0n]);
  assert.equal(limited.nextOffset, 1n);
  const oversized = await fetch({maxFirstBatchBytes: 1});
  assert.equal(oversized.oversizedBatch, true);
  assert.equal(oversized.nextOffset, 0n);
});

test('remote fetch reports corrupt index headers, entries and batch boundaries', async (t) => {
  const { storage, request } = await fixture(t);
  const read = storage.readSegmentFile.bind(storage);
  let corrupt;
  const provider = {
    async readSegmentFile(identity, name, position, length) {
      const bytes = Buffer.from(await read(identity, name, position, length));
      corrupt?.(bytes, name, position, length, identity);
      return bytes;
    },
  };
  const fetch = () => fetchKafkaRemoteLogSegments({ ...request, provider });
  corrupt = (bytes, name) => {if (name === 'offset-index') {bytes[0] ^= 1;}};
  await assert.rejects(fetch(), /offset index header is invalid/u);
  corrupt = (bytes, name, position, length) => {
    if (name === 'offset-index' && position === 0n && length > 20) {
      bytes.writeBigInt64BE(-1n, 20);
      bytes.writeUInt32BE(crc32c(bytes.subarray(0, -4)), bytes.length - 4);
    }
  };
  await assert.rejects(fetch(), /offset index contains invalid entries/u);
  corrupt = (bytes, name, position) => {
    if (name === 'log' && position === 0n) {bytes.writeInt32BE(0, 8);}
  };
  await assert.rejects(fetch(), /record batch with invalid boundaries/u);
  corrupt = (bytes, name, position, length) => {
    if (name === 'log' && position === 0n && length > 27) {bytes.writeBigInt64BE(1n, 0);}
  };
  await assert.rejects(fetch(), /does not match its record boundary/u);
  corrupt = (bytes, name, position) => {
    if (name === 'log' && position === 0n) {bytes.writeBigInt64BE(0x100000n, 0);}
  };
  await assert.rejects(fetch(), /record batch exceeds its segment metadata/u);
  corrupt = (bytes, name, position, length, identity) => {
    if (name !== 'offset-index' || position !== 0n || length <= 20 || identity.baseOffset !== 0n) {return;}
    const count = bytes.readUInt32BE(8);
    assert.ok(count > 0);
    const segmentSize = request.metadata.find(({ startOffset }) => startOffset === 0n).segmentSizeBytes;
    bytes.writeBigInt64BE(0n, 20);
    for (let index = 0; index < count; index += 1) {
      bytes.writeUInt32BE(segmentSize - count + index, 28 + index * 12);
    }
    bytes.writeUInt32BE(crc32c(bytes.subarray(0, -4)), bytes.length - 4);
  };
  await assert.rejects(fetch(), /record batch position is outside its segment/u);
  corrupt = undefined;
  assert.ok((await fetch()).records);
});

test('committed remote fetch validates aborted transaction indexes', async (t) => {
  const { storage, request } = await fixture(t, true);
  const read = storage.readSegmentFile.bind(storage);
  let corrupt;
  const provider = {
    async readSegmentFile(identity, name, position, length) {
      const bytes = Buffer.from(await read(identity, name, position, length));
      if (name === 'transaction-index') {corrupt?.(bytes, length);}
      return bytes;
    },
  };
  const fetch = () => fetchKafkaRemoteLogSegments({ ...request, provider, isolationLevel: 1 });
  assert.deepEqual((await fetch()).abortedTransactions, [{ producerId: 31n, firstOffset: 0n, markerOffset: 1n }]);
  corrupt = (bytes) => {bytes[0] ^= 1;};
  await assert.rejects(fetch(), /transaction index header is invalid/u);
  corrupt = (bytes, length) => {if (length > 20) {bytes[bytes.length - 1] ^= 1;}};
  await assert.rejects(fetch(), /transaction index checksum is invalid/u);
  corrupt = (bytes, length) => {
    if (length > 20) {
      bytes.writeBigInt64BE(-1n, 20);
      bytes.writeUInt32BE(crc32c(bytes.subarray(0, -4)), bytes.length - 4);
    }
  };
  await assert.rejects(fetch(), /transaction index contains invalid entries/u);
});
