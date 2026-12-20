import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaShareStateManager } from '../dist/broker/share-state-manager.js';
import { KafkaProtocolError } from '../dist/errors.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';
import { encodeKafkaShareStateKey, encodeKafkaShareStateValue } from '../dist/protocol/share-state-record.js';

const identity = { groupId: 'orders-share', topicId: 'AQEBAQEBAQEBAQEBAQEBAQ', partition: 0 };

function logManagerFor(log) {
  return {
    maxBatchBytes: 1_000_000,
    getTopic: () => [log],
    getTopicPartitionMetadata: () => [{ leaderId: 1, leaderEpoch: 0 }],
  };
}

function record(type, value, key = identity) {
  return {
    key: encodeKafkaShareStateKey({ ...key, type }),
    value: value === null ? null : encodeKafkaShareStateValue(type, value),
  };
}

const snapshot = {
  snapshotEpoch: 2, stateEpoch: 3, leaderEpoch: 4, startOffset: 10n,
  deliveryCompleteCount: 0, createTimestamp: 20n, writeTimestamp: 30n, stateBatches: [],
};

test('share-state recovery rejects incomplete ranges and can retry after repair', async (t) => {
  const valid = encodeRecordBatch([record('snapshot', snapshot)]);
  const cases = [
    { name: 'watermark beyond log end', end: 0n, fetch: async () => ({}), message: /high watermark exceeds/u },
    { name: 'missing records', end: 1n, fetch: async () => ({}), message: /ended before/u },
    { name: 'empty record set', end: 1n, fetch: async () => ({ records: new Uint8Array() }), message: /invalid offset sequence/u },
    { name: 'batch beyond watermark', end: 1n,
      fetch: async () => ({ records: encodeRecordBatch([record('snapshot', snapshot)], 1_000_000, { baseOffset: 1n }) }),
      message: /invalid offset sequence/u },
    { name: 'null key', end: 1n,
      fetch: async () => ({ records: encodeRecordBatch([{ key: null, value: null }]) }), message: /null key/u },
  ];
  for (const scenario of cases) {
    await t.test(scenario.name, async () => {
      const log = { logStartOffset: 0n, logEndOffset: scenario.end, highWatermark: 1n, fetch: scenario.fetch };
      const logManager = logManagerFor(log);
      const isExpected = (error) => error instanceof KafkaProtocolError && scenario.message.test(error.message);
      await assert.rejects(KafkaShareStateManager.open(logManager, 1, false), isExpected);

      log.logEndOffset = 0n;
      log.highWatermark = 0n;
      const manager = await KafkaShareStateManager.open(logManager, 1, false);
      try {
        log.logEndOffset = scenario.end;
        log.highWatermark = 1n;
        await assert.rejects(manager.readState(identity), isExpected);
        log.logEndOffset = 1n;
        log.fetch = async () => ({ records: valid });
        assert.deepEqual(await manager.readState(identity), snapshot);
      } finally {
        await manager.close();
      }
    });
  }
});

test('share-state replay ignores updates without a matching snapshot epoch', async () => {
  const update = { snapshotEpoch: 2, leaderEpoch: 5, startOffset: 12n, deliveryCompleteCount: 1, stateBatches: [] };
  const other = { ...identity, groupId: 'other-share' };
  const records = encodeRecordBatch([
    record('update', update, other),
    record('snapshot', snapshot),
    record('update', { ...update, snapshotEpoch: 1 }),
    record('update', update),
  ]);
  const log = { logStartOffset: 0n, logEndOffset: 4n, highWatermark: 4n, fetch: async () => ({ records }) };
  const manager = await KafkaShareStateManager.open(logManagerFor(log), 1, false);
  try {
    assert.equal(await manager.readState(other), undefined);
    assert.deepEqual(await manager.readState(identity), { ...snapshot, leaderEpoch: 5, startOffset: 12n, deliveryCompleteCount: 1 });
  } finally {
    await manager.close();
  }
});

test('share-state maintenance limits are validated before opening the log', async () => {
  const log = { logStartOffset: 0n, logEndOffset: 0n, highWatermark: 0n };
  for (const options of [
    { snapshotUpdateRecordsPerSnapshot: -1 }, { snapshotUpdateRecordsPerSnapshot: 501 },
    { stateTopicPruneIntervalMs: 0 }, { coldPartitionSnapshotIntervalMs: 0x8000_0000 },
    { writeTimeoutMs: 0 },
  ]) {
    await assert.rejects(KafkaShareStateManager.open(logManagerFor(log), 1, false, options),
      /snapshot, prune, and write limits are invalid/u);
  }
});
