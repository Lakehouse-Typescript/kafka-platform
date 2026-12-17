import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaFileSystemRemoteLogStorage } from '../../dist/storage/remote-log-storage.js';
import { generateKafkaUuid } from '../../dist/storage/storage-format.js';

function source(bytes) {
  return {
    sizeBytes: BigInt(bytes.length),
    async read(position, length) {
      return bytes.subarray(Number(position), Number(position) + length);
    },
  };
}

async function storageFixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-storage-'));
  const storage = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: root });
  t.after(async () => {
    await storage.close();
    await rm(root, { recursive: true, force: true });
  });
  const scope = { clusterId: generateKafkaUuid(), topicId: generateKafkaUuid(), partition: 0 };
  const descriptor = { ...scope, segmentId: generateKafkaUuid(), baseOffset: 10n, endOffset: 19n };
  return { root, storage, scope, descriptor };
}

test('remote storage copies, verifies, lists and deletes segments across chunk boundaries', async (t) => {
  const { storage, scope, descriptor } = await storageFixture(t);
  const log = Buffer.alloc(1024 * 1024 + 23, 0x61);
  log.fill(0x62, 1024 * 1024);
  const files = { log: source(log), 'offset-index': source(Buffer.from('index')), 'time-index': source(Buffer.alloc(0)) };
  const earlier = { ...descriptor, segmentId: generateKafkaUuid(), baseOffset: 0n, endOffset: 9n };
  assert.deepEqual(await storage.listSegments(scope), []);
  await Promise.all([storage.storeSegment(descriptor, files), storage.storeSegment(descriptor, files)]);
  await storage.storeSegment(earlier, { log: source(Buffer.from('earlier')) });
  assert.deepEqual(await storage.listSegments(scope), [earlier, descriptor]);
  assert.deepEqual(await storage.listSegments({ ...scope, partition: 1 }), []);
  assert.deepEqual(await storage.readSegmentFile(descriptor, 'log', 1048573n, 12), log.subarray(1048573, 1048585));
  assert.deepEqual(await storage.readSegmentFile(descriptor, 'log', 1048573n, 100), log.subarray(1048573));
  assert.equal((await storage.readSegmentFile(descriptor, 'log', BigInt(log.length), 5)).length, 0);
  assert.equal((await storage.readSegmentFile(descriptor, 'time-index', 0n, 5)).length, 0);
  assert.equal((await storage.readSegmentFile(descriptor, 'log', 0n, 0)).length, 0);
  await storage.verifySegment(descriptor, files);
  await storage.storeSegment(descriptor, files);
  await assert.rejects(storage.storeSegment(descriptor, { log: source(Buffer.from('changed')) }), /different contents/u);
  await assert.rejects(storage.storeSegment({ ...descriptor, endOffset: 20n }, files), /different contents/u);
  await assert.rejects(storage.verifySegment({ ...descriptor, endOffset: 20n }, files), /descriptor/u);
  await assert.rejects(storage.verifySegment(descriptor, { log: source(Buffer.from('short')) }), /size/u);
  await assert.rejects(storage.readSegmentFile(earlier, 'offset-index', 0n, 1), /does not contain/u);
  await storage.deleteSegment(earlier);
  await storage.deleteSegment(earlier);
  assert.deepEqual(await storage.listSegments(scope), [descriptor]);
});

test('remote storage rejects invalid identities, ranges and incomplete sources without leaving uploads', async (t) => {
  const { root, storage, scope, descriptor } = await storageFixture(t);
  await assert.rejects(KafkaFileSystemRemoteLogStorage.open({ rootDirectory: ' ' }), /root directory/u);
  await assert.rejects(storage.listSegments({ ...scope, clusterId: 'bad' }), /identity/u);
  await assert.rejects(storage.deleteSegment({ ...descriptor, partition: -1 }), /identity/u);
  await assert.rejects(storage.storeSegment({ ...descriptor, endOffset: 9n }, { log: source(Buffer.from('a')) }), /offset range/u);
  await assert.rejects(storage.storeSegment(descriptor, {}), /requires a log/u);
  await assert.rejects(storage.storeSegment(descriptor, { log: source(Buffer.alloc(0)) }), /source is invalid/u);
  await assert.rejects(storage.storeSegment(descriptor, { log: source(Buffer.from('a')), extra: source(Buffer.from('b')) }), /not supported/u);
  await assert.rejects(storage.storeSegment(descriptor, { log: { sizeBytes: -1n, async read() {} } }), /source is invalid/u);
  await assert.rejects(storage.storeSegment(descriptor, { log: { sizeBytes: 200000000000n, async read() {} } }), /manifest larger/u);
  await assert.rejects(storage.storeSegment(descriptor, { log: { sizeBytes: 3n, async read() { return Buffer.from('a'); } } }), /incomplete range/u);
  assert.deepEqual(await storage.listSegments(scope), []);
  assert.ok(!(await readdir(root, { recursive: true })).some((entry) => entry.includes('.upload-')));
  await storage.storeSegment(descriptor, { log: source(Buffer.from('abc')) });
  await assert.rejects(storage.storeSegment(descriptor, { log: { sizeBytes: 3n, async read() { return null; } } }), /incomplete range/u);
  for (const [name, position, length, error] of [
    ['bad', 0n, 1, /file name/u], ['log', -1n, 1, /range/u], ['log', 0, 1, /range/u],
    ['log', 0n, -1, /range/u], ['log', 0n, 1.5, /range/u], ['log', 0n, 2 ** 31, /range/u],
  ]) {
    await assert.rejects(storage.readSegmentFile(descriptor, name, position, length), error);
  }
});

test('remote storage detects changed files and invalid manifests after cached reads', async (t) => {
  const { root, storage, scope, descriptor } = await storageFixture(t);
  const files = { log: source(Buffer.from('original data')) };
  await storage.storeSegment(descriptor, files);
  const entries = await readdir(root, { recursive: true });
  const logPath = join(root, entries.find((entry) => entry.endsWith('/log')));
  const manifestPath = join(root, entries.find((entry) => entry.endsWith('/manifest.json')));
  const manifest = JSON.parse(await readFile(manifestPath, 'utf8'));
  await storage.readSegmentFile(descriptor, 'log', 0n, 3);
  await writeFile(logPath, 'modified data');
  await assert.rejects(storage.readSegmentFile(descriptor, 'log', 0n, 3), /checksum/u);
  await assert.rejects(storage.verifySegment(descriptor, files), /checksum/u);
  await writeFile(logPath, 'short');
  await assert.rejects(storage.readSegmentFile(descriptor, 'log', 0n, 3), /size/u);
  await writeFile(manifestPath, '{');
  await assert.rejects(storage.listSegments(scope), /could not be read/u);
  for (const [invalid, error] of [
    [{ ...manifest, version: 1 }, /unsupported format/u],
    [{ ...manifest, descriptor: {} }, /invalid descriptor/u],
    [{ ...manifest, descriptor: { ...manifest.descriptor, baseOffset: 'bad' } }, /invalid offset/u],
    [{ ...manifest, files: {} }, /does not contain a log/u],
    [{ ...manifest, files: { log: { ...manifest.files.log, sha256: 'bad' } } }, /invalid file metadata/u],
    [{ ...manifest, files: { log: { ...manifest.files.log, chunkSha256: [] } } }, /filesystem backend limit/u],
  ]) {
    await writeFile(manifestPath, JSON.stringify(invalid));
    await assert.rejects(storage.listSegments(scope), error);
  }
  await writeFile(manifestPath, JSON.stringify({ ...manifest, descriptor: { ...manifest.descriptor, topicId: generateKafkaUuid() } }));
  await assert.rejects(storage.readSegmentFile(descriptor, 'log', 0n, 1), /does not match its identity/u);
  await assert.rejects(storage.listSegments(scope), /does not match its directory/u);
});
