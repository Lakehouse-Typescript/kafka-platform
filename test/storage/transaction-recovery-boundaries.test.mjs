import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { encodeTransactionLogKey, encodeTransactionLogValue, transactionStatePartition } from '../../dist/protocol/transaction-state.js';
import { KafkaTransactionManager } from '../../dist/storage/transaction-manager.js';

function stateRecord(id) {
  return { key: encodeTransactionLogKey(id), value: encodeTransactionLogValue({
    transactionalId: id, producerId: 10n, producerEpoch: 0, transactionTimeoutMs: 30_000,
    transactionStartTimeMs: null, lastUpdateTimeMs: 100, status: 'empty', partitions: [],
  }) };
}

async function fixture(t, log) {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-transaction-recovery-'));
  let manager;
  const logs = Array.isArray(log) ? log : [log];
  const metadata = logs.map((_, partition) => ({ partition, leaderId: 1, leaderEpoch: 2 }));
  const logManager = {
    maxBatchBytes: 1_000_000,
    getTopic: () => logs,
    getTopicPartitionMetadata: () => metadata.map((entry) => ({ ...entry })),
  };
  t.after(async () => {
    await manager?.close();
    await rm(directory, { recursive: true, force: true });
  });
  return {
    metadata: metadata[0],
    logManager,
    async open() {
      manager = await KafkaTransactionManager.open(directory, logManager, {}, false, {
        brokerId: 1, writeTransactionMarkers: async () => {},
      });
      return manager;
    },
  };
}

test('transaction routing reports changes in state-topic availability and leadership', async (t) => {
  const log = { logStartOffset: 0n, logEndOffset: 0n, highWatermark: 0n };
  const setup = await fixture(t, log);
  const manager = await setup.open();
  const leader = { partition: 0, leaderId: 1, leaderEpoch: 2 };
  for (const scenario of [
    { logs: undefined, metadata: [], error: 15 },
    { logs: [], metadata: [], error: 15 },
    { logs: Array(1), metadata: [leader], error: 15 },
    { logs: [log], metadata: [], error: 15 },
    { logs: [log], metadata: [{ ...leader, leaderId: -1 }], error: 15 },
    { logs: [log], metadata: [{ ...leader, leaderEpoch: undefined }], error: 15 },
    { logs: [log], metadata: [{ ...leader, leaderId: 2 }], error: 16 },
  ]) {
    setup.logManager.getTopic = () => scenario.logs;
    setup.logManager.getTopicPartitionMetadata = () => scenario.metadata;
    assert.equal(manager.transactionCoordinatorError('orders-txn'), scenario.error);
    assert.equal((await manager.initProducerId('orders-txn', 10_000)).errorCode, scenario.error);
  }
  for (const scenario of [
    { logs: [], metadata: [], error: 15 },
    { logs: [log], metadata: [], error: 15 },
    { logs: [log], metadata: [{ ...leader, leaderId: 2 }], error: 16 },
  ]) {
    setup.logManager.getTopic = () => scenario.logs;
    setup.logManager.getTopicPartitionMetadata = () => scenario.metadata;
    await assert.rejects(manager.refreshCoordinatorPartition(0), (cause) => cause.errorCode === scenario.error);
  }
  assert.equal(manager.transactionCoordinatorError(''), 42);
  await assert.rejects(manager.appendTransactional('', 'orders', 0, new Uint8Array(), 0),
    (cause) => cause.errorCode === 48);
  await assert.rejects(manager.appendCoordinatorGeneratedTransactionalBatch('', 1n, 0, 'orders', 0, []),
    (cause) => cause.errorCode === 48);
  setup.logManager.getTopic = () => [log];
  setup.logManager.getTopicPartitionMetadata = () => [leader];
  assert.equal(manager.transactionCoordinatorError('orders-txn'), 0);
});

test('transaction state replay applies updates and tombstones in order', async (t) => {
  const records = encodeRecordBatch([
    stateRecord('old'), stateRecord('current'), { key: encodeTransactionLogKey('old'), value: null },
  ]);
  const log = { logStartOffset: 0n, logEndOffset: 3n, highWatermark: 3n, fetch: async () => ({ records }) };
  const manager = await (await fixture(t, log)).open();
  assert.equal(manager.describeTransaction('old').errorCode, 105);
  assert.equal(manager.describeTransaction('current').producerId, 10n);
});

test('transaction state replay rejects incomplete log ranges', async (t) => {
  const cases = [
    { name: 'watermark beyond log end', log: { logEndOffset: 0n, highWatermark: 1n },
      message: /watermark is outside the log bounds/u },
    { name: 'watermark before log start', log: { logStartOffset: 1n, logEndOffset: 1n, highWatermark: 0n },
      message: /watermark is outside the log bounds/u },
    { name: 'missing records', log: { logEndOffset: 1n, highWatermark: 1n, fetch: async () => ({}) },
      message: /log ended before its high watermark/u },
    { name: 'batch beyond watermark', log: { logEndOffset: 1n, highWatermark: 1n,
      fetch: async () => ({ records: encodeRecordBatch([stateRecord('current')], 1_000_000, { baseOffset: 1n }) }) },
      message: /invalid offset sequence/u },
    { name: 'null key', log: { logEndOffset: 1n, highWatermark: 1n,
      fetch: async () => ({ records: encodeRecordBatch([{ key: null, value: null }]) }) },
      message: /contains a null key/u },
  ];
  for (const scenario of cases) {
    await t.test(scenario.name, async (subtest) => {
      const { open } = await fixture(subtest, { logStartOffset: 0n, ...scenario.log });
      await assert.rejects(open(), (error) => error instanceof KafkaProtocolError && scenario.message.test(error.message));
    });
  }
});

test('transaction state replay retries after a coordinator epoch changes', async (t) => {
  const log = { logStartOffset: 0n, logEndOffset: 0n, highWatermark: 0n };
  const setup = await fixture(t, log);
  const manager = await setup.open();
  const records = encodeRecordBatch([stateRecord('current')]);
  let changeEpoch = true;
  log.logEndOffset = 1n;
  log.highWatermark = 1n;
  log.fetch = async () => {
    if (changeEpoch) {setup.metadata.leaderEpoch += 1; changeEpoch = false;}
    return { records };
  };
  assert.equal((await manager.initProducerId('current', 0)).errorCode, 16);
  assert.equal((await manager.initProducerId('current', 0)).errorCode, 50);
  assert.equal(manager.describeTransaction('current').producerId, 10n);
});

test('transaction state replay retries when the high watermark falls during the read', async (t) => {
  const log = { logStartOffset: 0n, logEndOffset: 0n, highWatermark: 0n };
  const manager = await (await fixture(t, log)).open();
  const records = encodeRecordBatch([stateRecord('current')]);
  log.logEndOffset = 1n;
  log.highWatermark = 1n;
  let truncated = false;
  log.fetch = async () => {
    if (!truncated) {
      truncated = true;
      log.highWatermark = 0n;
    }
    return { records };
  };

  await assert.rejects(manager.refreshCoordinatorPartition(0), (error) => error.errorCode === 7);
  assert.equal(manager.loadedStateOffsets.get(0), 0n);
  log.highWatermark = 1n;
  await manager.refreshCoordinatorPartition(0);
  assert.equal(manager.loadedStateOffsets.get(0), 1n);
  assert.equal(manager.describeTransaction('current').producerId, 10n);
});

test('incremental transaction recovery rejects records in the wrong partition', async (t) => {
  const logs = Array.from({ length: 2 }, () => ({ logStartOffset: 0n, logEndOffset: 0n, highWatermark: 0n }));
  const manager = await (await fixture(t, logs)).open();
  const misplaced = Array.from({ length: 20 }, (_, index) => `transaction-${index}`)
    .find((id) => transactionStatePartition(id, logs.length) === 1);
  assert.ok(misplaced);
  logs[0].logEndOffset = 1n;
  logs[0].highWatermark = 1n;
  logs[0].fetch = async () => ({ records: encodeRecordBatch([stateRecord(misplaced)]) });
  await assert.rejects(manager.refreshCoordinatorPartition(0), /record is stored in the wrong partition/u);
  assert.equal(manager.describeTransaction(misplaced).errorCode, 105);
});

test('transaction startup rejects records in the wrong partition', async (t) => {
  const misplaced = Array.from({ length: 20 }, (_, index) => `transaction-${index}`)
    .find((id) => transactionStatePartition(id, 2) === 1);
  assert.ok(misplaced);
  const records = encodeRecordBatch([stateRecord(misplaced)]);
  const logs = [
    { logStartOffset: 0n, logEndOffset: 1n, highWatermark: 1n, fetch: async () => ({ records }) },
    { logStartOffset: 0n, logEndOffset: 0n, highWatermark: 0n },
  ];
  const { open } = await fixture(t, logs);
  await assert.rejects(open(), /record is stored in the wrong partition/u);
});
