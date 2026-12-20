import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

test('transactional appends respect a log replacement or close during verification', { timeout: 10_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-transaction-redirect-'));
  const logs = [];
  t.after(async () => {
    await Promise.all(logs.map((log) => log.close()));
    await rm(root, { recursive: true, force: true });
  });
  for (const replace of [false, true]) {
    const options = { topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
    const source = await KafkaPartitionLog.open({ ...options, path: join(root, `source-${replace}.log`) });
    logs.push(source);
    const target = replace
      ? await KafkaPartitionLog.open({ ...options, path: join(root, `target-${replace}.log`) })
      : undefined;
    if (target) {logs.push(target);}
    const batch = encodeRecordBatch([{ key: 'order', value: 'paid', timestamp: 100 }], options.maxBatchBytes, {
      baseTimestamp: 100, producerId: 31n, producerEpoch: 0, baseSequence: 0, isTransactional: true,
    });
    let startVerification;
    let finishVerification;
    const started = new Promise((resolve) => {startVerification = resolve;});
    const finish = new Promise((resolve) => {finishVerification = resolve;});
    let verifications = 0;
    const append = source.appendTransactional(batch, 31n, 0, 1, async () => {
      verifications += 1;
      if (verifications === 1) {
        startVerification();
        await finish;
      }
    });
    const outcome = append.then((offset) => ({ offset }), (error) => ({ error }));
    await Promise.race([started, outcome.then(({ error }) => {
      throw error ?? new Error('Append completed before verification');
    })]);
    try {
      if (target) {source.beginRedirect();}
      await source.close();
      if (target) {source.finishRedirect(target);}
    } finally {
      finishVerification();
    }
    const result = await outcome;
    if (target) {
      assert.ifError(result.error);
      assert.equal(result.offset, 0n);
      assert.equal(target.logEndOffset, 1n);
      assert.equal(verifications, 2);
    } else {
      assert.match(result.error?.message ?? '', /closed/u);
    }
  }
});
