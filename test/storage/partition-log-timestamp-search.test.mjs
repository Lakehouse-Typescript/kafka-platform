import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

async function checkTimestampSearch(t, logSegmentBytes) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-timestamp-search-'));
  const log = await KafkaPartitionLog.open({
    path: join(root, 'orders.log'), topic: 'orders', partition: 0,
    maxBatchBytes: 1_000_000, logSegmentBytes, logIndexIntervalBytes: 0,
  });
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });

  const batches = [[300, 100, 500], [400, 600, 250], [600, 700]];
  const records = [];
  for (const [index, timestamps] of batches.entries()) {
    const leaderEpoch = index + 1;
    const batch = encodeRecordBatch(timestamps.map((timestamp) => ({ value: String(timestamp), timestamp })),
      1_000_000);
    await log.append(batch, leaderEpoch);
    for (const timestamp of timestamps) {
      records.push({ timestamp: BigInt(timestamp), offset: BigInt(records.length), leaderEpoch });
    }
  }
  await log.advanceHighWatermark(log.logEndOffset);

  for (const start of [0n, 1n, 4n, 6n]) {
    await log.advanceLogStartOffset(start);
    for (const end of [start, start + 1n, 7n, 8n]) {
      const visible = records.filter(({ offset }) => offset >= start && offset < end);
      const maximum = visible.reduce((best, record) =>
        best === null || record.timestamp > best.timestamp ? record : best, null);
      assert.deepEqual(await log.findOffsetByMaxTimestamp(end), maximum, `maximum in [${start}, ${end})`);
      for (const timestamp of [0n, 100n, 250n, 350n, 500n, 600n, 700n, 701n]) {
        const expected = visible.find((record) => record.timestamp >= timestamp) ?? null;
        assert.deepEqual(await log.findOffsetByTimestamp(timestamp, end), expected,
          `timestamp ${timestamp} in [${start}, ${end})`);
      }
    }
  }
}

for (const logSegmentBytes of [1, 1_000_000]) {
  test(`timestamp searches respect retained offsets and bounds with ${logSegmentBytes}-byte segments`,
    (t) => checkTimestampSearch(t, logSegmentBytes));
}
