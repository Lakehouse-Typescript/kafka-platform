import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

test('reads interrupted by close release their resources', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-close-reads-'));
  const options = { topic: 'orders', partition: 0, maxBatchBytes: 1_000_000, path: join(root, 'orders.log') };
  const log = await KafkaPartitionLog.open(options);
  t.after(async () => {await log.close(); await rm(root, { recursive: true, force: true });});
  await log.append(encodeRecordBatch([{ value: 'first', timestamp: 100 }], options.maxBatchBytes));
  await log.advanceHighWatermark(1n);
  const reads = Promise.allSettled([
    log.fetch(0n, options.maxBatchBytes), log.findOffsetByTimestamp(0n), log.findOffsetByMaxTimestamp(),
    log.withCompletedRemoteLogSegments(async () => assert.fail('closed log was exported')),
  ]);
  const closing = log.close();
  for (const result of await reads) {
    assert.equal(result.status, 'rejected');
    assert.match(result.reason.message, /closed/u);
  }
  await closing;
});

test('reads wait for a closed source log to redirect to its replacement', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-redirect-reads-'));
  const options = { topic: 'orders', partition: 0, maxBatchBytes: 1_000_000, logSegmentBytes: 100 };
  const source = await KafkaPartitionLog.open({ ...options, path: join(root, 'source.log') });
  const target = await KafkaPartitionLog.open({ ...options, path: join(root, 'target.log') });
  t.after(async () => {
    await Promise.all([source.close(), target.close()]);
    await rm(root, { recursive: true, force: true });
  });
  for (const timestamp of [100, 200, 300]) {
    await target.append(encodeRecordBatch([{ value: String(timestamp), timestamp }], 1_000_000), 1);
  }
  await target.advanceHighWatermark(target.logEndOffset);
  source.beginRedirect();
  await source.close();

  const segments = [];
  const reads = Promise.all([
    source.fetch(0n, 1_000_000, true, 0, target.logEndOffset),
    source.findOffsetByTimestamp(200n, target.logEndOffset),
    source.findOffsetByMaxTimestamp(target.logEndOffset),
    source.withCompletedRemoteLogSegments(async (segment) => {segments.push(segment.baseOffset);}),
  ]);
  const checkpoint = source.checkpointHighWatermark();
  let resolved = false;
  void reads.then(() => {resolved = true;});
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(resolved, false);
  source.finishRedirect(target);
  assert.equal(source.localLogStartOffset, target.localLogStartOffset);
  assert.equal(source.localLogSizeBytes, target.localLogSizeBytes);
  const remoteSegments = [{ baseOffset: 0n, endOffset: 1n }];
  assert.equal(source.localLogSizeBytesNotInRemoteSegments(remoteSegments),
    target.localLogSizeBytesNotInRemoteSegments(remoteSegments));
  await checkpoint;
  const [fetched, timestamp, maximum, segmentCount] = await reads;
  assert.deepEqual(fetched, await target.fetch(0n, 1_000_000));
  assert.deepEqual(timestamp, await target.findOffsetByTimestamp(200n));
  assert.deepEqual(maximum, await target.findOffsetByMaxTimestamp());
  assert.ok(segmentCount > 0);
  assert.equal(segments.length, segmentCount);

  await target.close();
  await assert.rejects(target.fetch(0n, 1000), /closed/u);
  await assert.rejects(target.findOffsetByTimestamp(0n), /closed/u);
  await assert.rejects(target.findOffsetByMaxTimestamp(), /closed/u);
  await assert.rejects(target.withCompletedRemoteLogSegments(async () => {}), /closed/u);
});
