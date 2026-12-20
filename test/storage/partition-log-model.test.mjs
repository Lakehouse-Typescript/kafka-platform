import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

function random(seed) {
  return (limit) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return Math.floor(seed / 0x1_0000_0000 * limit);
  };
}

test('partition logs preserve records across appends, truncation and reopening', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-log-model-'));
  const openLogs = new Set();
  t.after(async () => {
    await Promise.all([...openLogs].map((log) => log.close()));
    await rm(root, { recursive: true, force: true });
  });
  for (const seed of [1, 7, 29, 137]) {
    const pick = random(seed);
    const options = {
      path: join(root, `orders-${seed}.log`), topic: 'orders', partition: seed,
      maxBatchBytes: 1_000_000, logSegmentBytes: 220,
    };
    let log = await KafkaPartitionLog.open(options);
    openLogs.add(log);
    let watermark = 0;
    const batches = [];
    const records = [];
    for (let step = 0; step < 60; step += 1) {
      const action = pick(6);
      if (action < 3 || !records.length) {
        const size = 1 + pick(3);
        const start = records.length;
        const values = Array.from({ length: size }, (_, index) => ({
          key: `k${(start + index) % 4}`, value: `value-${seed}-${step}-${index}`, timestamp: 1000 + start + index,
        }));
        assert.equal(await log.append(encodeRecordBatch(values, 1_000_000), 1 + Math.floor(step / 20)), BigInt(start));
        batches.push({ start, end: start + size });
        records.push(...values);
      } else if (action === 3) {
        watermark += pick(records.length - watermark + 1);
        await log.advanceHighWatermark(BigInt(watermark));
      } else if (action === 4) {
        const candidates = batches.filter(({ start }) => start >= watermark);
        if (candidates.length) {
          const target = candidates[pick(candidates.length)].start;
          await log.truncateTo(BigInt(target));
          records.length = target;
          while (batches.length && batches.at(-1).start >= target) {batches.pop();}
        }
      } else {
        await log.close();
        openLogs.delete(log);
        log = await KafkaPartitionLog.open(options);
        openLogs.add(log);
      }
      const context = `seed ${seed} step ${step}`;
      assert.equal(log.logEndOffset, BigInt(records.length), context);
      assert.equal(log.highWatermark, BigInt(watermark), context);
      const timestamp = 1000 + pick(records.length + 2);
      const expectedOffset = records.findIndex((record) => record.timestamp >= timestamp);
      const found = await log.findOffsetByTimestamp(BigInt(timestamp));
      assert.equal(found?.offset ?? -1n, expectedOffset < 0 ? -1n : BigInt(expectedOffset), context);
      const startOffset = pick(records.length + 1);
      const partial = await log.fetch(BigInt(startOffset), 1_000_000);
      const partialRecords = partial.records ? decodeRecordSetWithPosition(partial.records).records : [];
      assert.deepEqual(partialRecords.filter(({ offset }) => offset >= BigInt(startOffset))
        .map(({ offset }) => Number(offset)), records.slice(startOffset).map((_, index) => startOffset + index), context);
      const fetched = await log.fetch(0n, 1_000_000);
      const actual = fetched.records ? decodeRecordSetWithPosition(fetched.records).records : [];
      assert.deepEqual(actual.map(({ offset, key, value }) => [Number(offset), Buffer.from(key).toString(), Buffer.from(value).toString()]),
        records.map(({ key, value }, offset) => [offset, key, value]), context);
    }
    await log.close();
    openLogs.delete(log);
  }
});
