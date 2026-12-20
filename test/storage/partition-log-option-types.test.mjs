import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

const integerOptions = [
  'logSegmentMs', 'logSegmentJitterMs', 'fileDeleteDelayMs', 'retentionMs', 'retentionBytes',
  'localRetentionMs', 'localRetentionBytes', 'remoteCopyLagMs', 'remoteCopyLagBytes',
  'minCompactionLagMs', 'maxCompactionLagMs', 'initialLogStartOffset', 'flushMessages', 'flushMs',
];

test('partition log rejects non-bigint limits before opening or updating storage', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-option-types-'));
  let log;
  t.after(async () => {await log?.close(); await rm(root, {recursive: true, force: true});});
  const options = {path: join(root, 'orders.log'), topic: 'orders', partition: 0, maxBatchBytes: 1_000_000};
  for (const name of integerOptions) {
    for (const value of [1, '1', null, Number.NaN]) {
      await assert.rejects(KafkaPartitionLog.open({...options, [name]: value}), KafkaProtocolError, `${name}: ${value}`);
    }
  }

  log = await KafkaPartitionLog.open(options);
  const config = {
    logSegmentBytes: 1, logSegmentMs: 1_000n, logSegmentJitterMs: 0n, fileDeleteDelayMs: 0n,
    retentionMs: -1n, retentionBytes: -1n, localRetentionMs: -1n, localRetentionBytes: -1n,
    remoteCopyLagMs: 0n, remoteCopyLagBytes: -1n, remoteStorageEnabled: false, compactionEnabled: false,
    minCleanableDirtyRatio: 0.5, minCompactionLagMs: 0n, maxCompactionLagMs: 1_000n,
    flushMessages: 1n, flushMs: 1_000n,
  };
  for (const name of integerOptions.filter((option) => option !== 'initialLogStartOffset')) {
    for (const value of [1, '1', null, Number.NaN]) {
      await assert.rejects(log.updateRuntimeConfig({...config, [name]: value}), KafkaProtocolError, `${name}: ${value}`);
    }
  }
  await log.updateRuntimeConfig(config);
  for (const value of ['first', 'second']) {
    await log.append(encodeRecordBatch([{value, timestamp: 1}], 1_000_000));
  }
  await log.advanceHighWatermark(2n);
  await log.advanceLogStartOffset(1n);
  assert.equal(log.logStartOffset, 1n);
  assert.equal(log.segments[0].baseOffset, 1n);
});

test('partition log validates index and message limits and bounds segment jitter', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-limits-'));
  let log;
  t.after(async () => {await log?.close(); await rm(root, {recursive: true, force: true});});
  const options = {path: join(root, 'orders.log'), topic: 'orders', partition: 0, maxBatchBytes: 1_000_000};
  for (const [settings, message] of [
    [{logIndexIntervalBytes: -1}, /index interval/u],
    [{logIndexIntervalBytes: 0x8000_0000}, /index interval/u],
    [{logIndexSizeMaxBytes: 3}, /index interval/u],
    [{logIndexSizeMaxBytes: 0x8000_0000}, /index interval/u],
    [{maxMessageBytes: -1}, /maximum record batch size/u],
    [{maxMessageBytes: 0x8000_0000}, /maximum record batch size/u],
    [{maxDecompressedMessageBytes: 0}, /maximum decompressed record size/u],
    [{maxDecompressedMessageBytes: 0x8000_0000}, /maximum decompressed record size/u],
  ]) {
    await assert.rejects(KafkaPartitionLog.open({...options, ...settings}), message);
  }
  log = await KafkaPartitionLog.open({...options, logIndexIntervalBytes: 0, logSegmentJitterMs: 10n});
  assert.ok(log.segments[0].rollJitterMs >= 0n && log.segments[0].rollJitterMs < 10n);
});
