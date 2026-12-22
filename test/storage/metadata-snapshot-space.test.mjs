import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

test('metadata snapshots retry disk space failures and preserve the metadata log', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-snapshot-space-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
  const events = [];
  const options = {
    logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1,
    metadataSnapshotMaxRecordBytesBetweenSnapshots: 1n, onLog: (event) => events.push(event),
  };
  let manager = await KafkaLogManager.open(options);
  t.after(async () => { await manager.close(); await rm(root, { recursive: true, force: true }); });
  await manager.createTopicIfAbsent('orders', 1);
  const writeSnapshot = manager.writeMetadataSnapshot;
  let attempts = 0;
  for (const code of ['ENOSPC', 'EDQUOT']) {
    manager.metadataSnapshotRetryAfter = 0;
    manager.writeMetadataSnapshot = async () => {
      attempts += 1;
      throw new Error('Snapshot write failed', { cause: Object.assign(new Error(code), { code }) });
    };
    assert.equal(await manager.maybeCreateMetadataSnapshot(), false);
    assert.equal(await manager.maybeCreateMetadataSnapshot(), false);
  }
  assert.equal(attempts, 2);
  assert.equal(events.filter(({ level }) => level === 'warn').length, 2);
  manager.metadataSnapshotRetryAfter = 0;
  const failure = new Error('Unexpected snapshot failure');
  manager.writeMetadataSnapshot = async () => { throw failure; };
  await assert.rejects(manager.maybeCreateMetadataSnapshot(), (cause) => cause === failure);
  manager.writeMetadataSnapshot = writeSnapshot;
  assert.equal(await manager.maybeCreateMetadataSnapshot(), true);
  await manager.close();
  manager = await KafkaLogManager.open(options);
  assert.ok(manager.getTopic('orders'));
});
