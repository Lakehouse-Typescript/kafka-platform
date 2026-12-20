import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaBrokerError, KafkaMetadataCommitTimeoutError, KafkaProduceError, KafkaProtocolError } from '../../dist/errors.js';
import { notController, notCoordinator, requestTimedOut } from '../../dist/protocol/error-codes.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { KafkaTransactionManager } from '../../dist/storage/transaction-manager.js';

function transactionWait({ watermark = 0n, end = 3n, metadata = { leaderId: 1, leaderEpoch: 4 }, wait } = {}) {
  const manager = Object.create(KafkaTransactionManager.prototype);
  const log = { highWatermark: watermark, logEndOffset: end };
  const calls = [];
  manager.brokerId = 1;
  manager.logManager = {
    getTopicPartitionMetadata: () => metadata === undefined ? [] : [metadata],
    async waitForHighWatermark(targetLog, offset, timeout) {
      calls.push({ offset, timeout });
      if (wait) {await wait(targetLog, calls.length);}
      else {targetLog.highWatermark = offset;}
    },
  };
  return { manager, log, calls, run: () => manager.waitForStatePartitionHighWatermark(0, log, 4) };
}

test('transaction state waits for replication and checks the coordinator epoch', async () => {
  const ready = transactionWait({ wait: async (log, count) => {log.highWatermark = count === 1 ? 1n : 3n;} });
  await ready.run();
  assert.deepEqual(ready.calls.map(({ offset }) => offset), [3n, 3n]);
  assert.ok(ready.calls.every(({ timeout }) => timeout > 0 && timeout <= 30_000));
  const committed = transactionWait({ watermark: 3n });
  await committed.run();
  assert.equal(committed.calls.length, 0);
  await assert.rejects(transactionWait({ watermark: 4n }).run(), KafkaProtocolError);
  for (const metadata of [null, { leaderId: 1, leaderEpoch: 5 }, { leaderId: 2, leaderEpoch: 4 }]) {
    const fixture = transactionWait({ watermark: 3n, metadata });
    await assert.rejects(fixture.run(), (error) => error instanceof KafkaProduceError && error.errorCode === notCoordinator);
  }
  const changed = transactionWait({ wait: async (log) => {log.highWatermark = 3n;} });
  changed.manager.logManager.getTopicPartitionMetadata = () => [{ leaderId: 2, leaderEpoch: 4 }];
  await assert.rejects(changed.run(), (error) => error instanceof KafkaProduceError && error.errorCode === notCoordinator);
});

test('transaction state replication reports its deadline', async (t) => {
  let now = 0;
  t.mock.method(Date, 'now', () => now++ === 0 ? 1000 : 31_001);
  const fixture = transactionWait();
  await assert.rejects(fixture.run(), (error) => error instanceof KafkaProduceError && error.errorCode === requestTimedOut);
  assert.equal(fixture.calls.length, 0);
});

function remoteWait({ watermark = 0n, end = 3n, leader = true, closed = false, wait } = {}) {
  const manager = Object.create(KafkaLogManager.prototype);
  const calls = [];
  manager.metadataLogHighWatermarkValue = watermark;
  Object.defineProperty(manager, 'metadataLogEndOffset', { value: end });
  manager.closed = closed;
  manager.dataGenerationValue = 7;
  manager.isRemoteLogMetadataLeader = () => leader;
  manager.waitForDataAfter = async (generation, timeout) => {
    calls.push({ generation, timeout });
    if (wait) {await wait(manager, calls.length);}
    else {manager.metadataLogHighWatermarkValue = end;}
  };
  return { manager, calls, run: () => manager.waitForRemoteLogMetadataCommit(3n) };
}

test('remote metadata waits for the committed offset and handles leadership changes', async () => {
  const ready = remoteWait({ wait: async (manager, count) => {manager.metadataLogHighWatermarkValue = count === 1 ? 1n : 3n;} });
  await ready.run();
  assert.deepEqual(ready.calls.map(({ generation }) => generation), [7, 7]);
  assert.ok(ready.calls.every(({ timeout }) => timeout > 0 && timeout <= 250));
  await remoteWait({ watermark: 3n, leader: false }).run();
  await assert.rejects(remoteWait({ leader: false }).run(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === notController);
  await assert.rejects(remoteWait({ end: 2n }).run(), KafkaMetadataCommitTimeoutError);
  const closing = remoteWait({ wait: async (manager) => {manager.closed = true;} });
  await assert.rejects(closing.run(), KafkaMetadataCommitTimeoutError);
});

test('remote metadata commit reports its deadline', async (t) => {
  let now = 0;
  t.mock.method(Date, 'now', () => now++ === 0 ? 1000 : 31_001);
  const fixture = remoteWait();
  await assert.rejects(fixture.run(), KafkaMetadataCommitTimeoutError);
  assert.equal(fixture.calls.length, 0);
});

test('topic creation reports an uncommitted metadata change', async () => {
  const manager = Object.create(KafkaLogManager.prototype);
  manager.options = { defaultPartitions: 1 };
  const calls = [];
  manager.createTopicOperation = async (...args) => {
    calls.push(args);
    return { committed: false, partitions: [] };
  };
  for (const operation of [manager.ensureTopic('orders', 1, 0), manager.createTopic('payments', 2)]) {
    await assert.rejects(operation, KafkaMetadataCommitTimeoutError);
  }
  assert.deepEqual(calls, [['orders', 1, true, 0], ['payments', 2, false, 30_000]]);
});
