import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

const batch = (value) => encodeRecordBatch([{ value, timestamp: 1 }], 1_000_000);

test('recovery rejects damaged framing in older segments and truncates the active tail', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-recovery-framing-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  for (const older of [false, true]) {
    for (const damage of ['length', 'offset', 'partial']) {
      const path = join(root, `${older}-${damage}.log`);
      const options = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000,
        logSegmentBytes: older ? 1 : 1_000_000 };
      const first = batch('first');
      const log = await KafkaPartitionLog.open(options);
      try {
        await log.append(first, 1);
        await log.append(batch('second'), 1);
        await log.advanceHighWatermark(2n);
      } finally {
        await log.close();
      }
      await rm(`${path}.clean`, { force: true });

      const original = await readFile(path);
      const damaged = Buffer.from(original);
      const position = older ? 0 : first.byteLength;
      if (damage === 'partial') {
        await writeFile(path, damaged.subarray(0, damaged.byteLength - 1));
      } else if (damage === 'length') {
        damaged.writeInt32BE(0, position + 8);
      } else {
        damaged.writeBigInt64BE(42n, position);
      }
      if (damage !== 'partial') {await writeFile(path, damaged);}

      if (older) {
        const expected = {
          length: /invalid batch length/u,
          offset: /discontinuous offset sequence/u,
          partial: /incomplete non-final tail/u,
        }[damage];
        await assert.rejects(KafkaPartitionLog.open(options), expected);
        assert.deepEqual(await readFile(path), damage === 'partial' ? damaged.subarray(0, damaged.byteLength - 1) : damaged);
        await writeFile(path, original);
      }

      const recovered = await KafkaPartitionLog.open(options);
      try {
        assert.equal(recovered.logEndOffset, older ? 2n : 1n);
        assert.equal(recovered.highWatermark, older ? 2n : 1n);
        const records = decodeRecordSetWithPosition((await recovered.fetch(0n, 1_000_000)).records).records;
        assert.deepEqual(records.map(({ value }) => Buffer.from(value).toString()),
          older ? ['first', 'second'] : ['first']);
        if (!older) {assert.equal((await readFile(path)).byteLength, first.byteLength);}
      } finally {
        await recovered.close();
      }
    }
  }
});
