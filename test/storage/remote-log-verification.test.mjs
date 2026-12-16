import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, utimes, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { KafkaFileSystemRemoteLogStorage } from '../../dist/storage/remote-log-storage.js';
import { verifyKafkaRemoteLogSegment } from '../../dist/storage/remote-log-verification.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

function source(bytes) {
  return { sizeBytes: BigInt(bytes.length), async read(position, length) {
    return bytes.subarray(Number(position), Number(position) + length);
  } };
}

test('verification checks every byte and accepts short provider reads', async () => {
  const bytes = Buffer.from('segment data');
  const files = { log: source(bytes), 'offset-index': source(Buffer.from('index')) };
  const stored = { log: bytes, 'offset-index': Buffer.from('index') };
  const provider = {
    async readSegmentFile(_descriptor, name, position, length) {
      return stored[name].subarray(Number(position), Number(position) + Math.min(length, 2));
    },
  };
  await verifyKafkaRemoteLogSegment(provider, {}, files);
  stored.log = Buffer.from('Segment data');
  await assert.rejects(verifyKafkaRemoteLogSegment(provider, {}, files), /does not match/u);
  stored.log = bytes.subarray(0, 3);
  await assert.rejects(verifyKafkaRemoteLogSegment(provider, {}, files), /invalid length/u);
  stored.log = Buffer.concat([bytes, Buffer.from('!')]);
  await assert.rejects(verifyKafkaRemoteLogSegment(provider, {}, files), /exceeds/u);
});

test('corrupt remote files keep local segments available until repaired', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-verification-'));
  const clusterId = generateKafkaUuid();
  const logDirectory = join(root, 'broker');
  const remoteDirectory = join(root, 'remote');
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const provider = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: remoteDirectory });
  const events = [];
  const manager = await KafkaLogManager.open({
    logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1,
    logSegmentBytes: 1, logLocalRetentionMs: 0n, logRemoteCopyLagMs: 0n,
    logRetentionCheckIntervalMs: 60_000, remoteLogStorageProvider: provider,
    onLog: (event) => events.push(event),
  });
  t.after(async () => {
    await manager.close();
    await provider.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('tiered', 1, 1000, 1, undefined,
    new Map([['remote.storage.enable', 'true'], ['retention.ms', '-1']]));
  const log = manager.getTopic('tiered')[0];
  for (const value of ['one', 'two', 'three']) {
    await log.append(encodeRecordBatch([{ key: null, value, timestamp: 1 }], 1_000_000), 1);
  }
  await log.advanceHighWatermark(3n);
  await manager.offloadRemoteLogSegments('tiered', 0, log);
  const files = await readdir(remoteDirectory, { recursive: true });
  const remoteLog = files.find((name) => name.endsWith('/log'));
  assert.ok(remoteLog);
  const path = join(remoteDirectory, remoteLog);
  const original = await readFile(path);
  const corrupted = Buffer.from(original);
  corrupted[corrupted.length - 1] ^= 0xff;
  await writeFile(path, corrupted);

  await manager.cleanupRetentionOnce();
  assert.equal(log.localLogStartOffset, 0n);
  assert.ok(events.some((event) => /maintenance failed/u.test(event.message)));
  assert.ok((await log.fetch(0n, 1_000_000)).records);

  await writeFile(path, original);
  const verify = provider.verifySegment.bind(provider);
  let changed = false;
  provider.verifySegment = async (...args) => {
    await verify(...args);
    if (!changed) {
      changed = true;
      await utimes(log.segments[0].path, new Date(), new Date());
    }
  };
  await manager.cleanupRetentionOnce();
  assert.equal(log.localLogStartOffset, 0n);
  provider.verifySegment = verify;
  await manager.cleanupRetentionOnce();
  assert.ok(log.localLogStartOffset > 0n);
});
