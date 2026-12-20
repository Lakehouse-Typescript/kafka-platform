import assert from 'node:assert/strict';
import test from 'node:test';
import { appendCoordinatorOffsetLogBatch, KafkaGroupOffsetLogRecovery } from '../dist/broker/group-coordinator-offset-log.js';
import { encodeOffsetCommitKey } from '../dist/broker/offset-coordinator.js';
import { KafkaEncoder } from '../dist/protocol/codec.js';
import { encodeConsumerGroupRecordKey } from '../dist/protocol/consumer-group-record.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';

test('offset log writes confirm replication and leadership before succeeding', async () => {
  const batch = encodeRecordBatch([
    { key: 'first', value: 'one', timestamp: 1 },
    { key: 'second', value: 'two', timestamp: 2 },
  ]);
  const broker = { nodeId: 1, host: 'localhost', port: 9092 };
  for (const scenario of [
    { initial: undefined, error: 15, writes: 0 },
    { initial: { leaderId: 2, leaderEpoch: 3 }, error: 15, writes: 0 },
    { invalidBatch: true, error: /invalid offset range/u, writes: 0 },
    { replicated: false, error: 7, writes: 1 },
    { final: { leaderId: 2, leaderEpoch: 4 }, error: 15, writes: 1 },
    { final: { leaderId: 1, leaderEpoch: 4 }, error: 15, writes: 1 },
    { writes: 1 },
  ]) {
    let metadata = 'initial' in scenario ? scenario.initial : { leaderId: 1, leaderEpoch: 3 };
    let writes = 0;
    let notifications = 0;
    let waits = 0;
    const log = {
      async append(records, epoch) {
        assert.equal(records, batch);
        assert.equal(epoch, 3);
        writes += 1;
        return 41n;
      },
    };
    const manager = {
      getTopicPartitionMetadata: () => [metadata],
      notifyRecordsAppended: () => {notifications += 1;},
      async waitForHighWatermark(target, offset, timeoutMs) {
        assert.equal(target, log);
        assert.equal(offset, 43n);
        assert.equal(timeoutMs, 30_000);
        waits += 1;
        if (scenario.final) {metadata = scenario.final;}
        return scenario.replicated !== false;
      },
    };
    const append = () => appendCoordinatorOffsetLogBatch(
      manager, broker, 0, log, scenario.invalidBatch ? new Uint8Array() : batch,
    );
    if (typeof scenario.error === 'number') {
      await assert.rejects(append(), (error) => error.errorCode === scenario.error);
    } else if (scenario.error) {
      await assert.rejects(append(), scenario.error);
    } else {
      await append();
    }
    assert.equal(writes, scenario.writes);
    assert.equal(notifications, writes);
    assert.equal(waits, writes);
  }
});

test('offset log recovery reads legacy expirations and optional topic IDs', async () => {
  const topicId = Buffer.alloc(16, 3);
  const cases = [
    { version: 0, expiry: 100n + 604_800_000n },
    { version: 1, explicitExpiry: -1n, expiry: 100n + 604_800_000n },
    { version: 1, explicitExpiry: 500n, expiry: 500n },
    { version: 2, expiry: 100n + 604_800_000n },
    { version: 3, expiry: 100n + 604_800_000n },
    { version: 4, expiry: 100n + 604_800_000n },
    { version: 4, topicId, expiry: 100n + 604_800_000n },
    { version: 4, topicId: Buffer.alloc(15), invalid: true },
  ];
  for (const scenario of cases) {
    const { version } = scenario;
    const value = new KafkaEncoder().writeInt16(version).writeInt64(12n);
    if (version >= 3) {value.writeInt32(4);}
    if (version >= 4) {value.writeCompactString('metadata');}
    else {value.writeString('metadata');}
    value.writeInt64(100n);
    if (version === 1) {value.writeInt64(scenario.explicitExpiry);}
    if (version >= 4) {value.writeTaggedFields(new Map(scenario.topicId ? [[0, scenario.topicId]] : []));}
    const records = encodeRecordBatch([{key: encodeOffsetCommitKey('group', 'orders', 0), value: value.toUint8Array()}]);
    const offsets = [];
    const context = {
      logManager: {maxBatchBytes: 1_000_000},
      offsetLogCursors: new Map(),
      abortedOffsetTransactions: new Map(),
      createSimpleClassicGroup: () => {},
      setOffset: (...args) => offsets.push(args),
    };
    const recovery = new KafkaGroupOffsetLogRecovery(context);
    const log = {
      logStartOffset: 0n, logEndOffset: 1n,
      fetch: async () => ({records, lastStableOffset: 1n}),
    };
    if (scenario.invalid) {
      await assert.rejects(recovery.readCommittedOffsetLog(0, log), /topic ID tag must contain 16 bytes/u);
      assert.equal(offsets.length, 0);
      continue;
    }
    await recovery.readCommittedOffsetLog(0, log);
    assert.equal(context.offsetLogCursors.get(0), 1n);
    assert.deepEqual(offsets, [['group', 'orders', 0, {
      offset: 12n, leaderEpoch: version >= 3 ? 4 : -1, metadata: 'metadata', committedAt: 100n,
      expiresAt: scenario.expiry, retentionMs: scenario.expiry - 100n,
      ...(scenario.topicId ? {topicId: scenario.topicId.toString('base64url')} : {}),
    }]]);
  }
});

test('aborted offset recovery removes only groups with no other state', async () => {
  const producerId = 19n;
  const options = {producerId, producerEpoch: 0, baseSequence: 0, isTransactional: true};
  const marker = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 0), value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], 1_000_000, {...options, baseOffset: 3n, baseSequence: -1, isControlBatch: true});
  const records = Buffer.concat([
    encodeRecordBatch([{
      key: encodeConsumerGroupRecordKey({type: 'group-metadata', groupId: 'other'}),
      value: null,
    }], 1_000_000, {...options, baseOffset: 0n}),
    encodeRecordBatch([{
      key: encodeOffsetCommitKey('temporary', 'orders', 0), value: Uint8Array.of(1),
    }], 1_000_000, {...options, baseOffset: 1n}),
    encodeRecordBatch([{
      key: encodeOffsetCommitKey('tombstone', 'orders', 0), value: null,
    }], 1_000_000, {...options, baseOffset: 2n}),
    marker,
  ]);
  const groups = new Map([
    ['temporary', {simple: true, persisted: false, members: new Map()}],
    ['committed', {simple: true, persisted: false, members: new Map()}],
    ['pending', {simple: true, persisted: false, members: new Map()}],
    ['persisted', {simple: true, persisted: true, members: new Map()}],
    ['active', {simple: true, persisted: false, members: new Map([['member', {}]])}],
  ]);
  const pending = [];
  const created = [];
  const context = {
    logManager: {maxBatchBytes: 1_000_000}, groups,
    pendingOffsetLogCursors: new Map(), offsetLogCursors: new Map(),
    abortedOffsetTransactions: new Map([[0, new Map([[producerId.toString(), [10n]]])]]),
    createSimpleClassicGroup: (groupId) => created.push(groupId),
    addPendingTransactionalOffset: (_producer, _partition, offset) => pending.push(offset.groupId),
    clearPendingTransactionalOffsets: () => ['temporary', 'committed', 'pending', 'persisted', 'active'],
    hasCommittedOffsets: (groupId) => groupId === 'committed',
    hasPendingTransactionalOffsets: (groupId) => groupId === 'pending',
  };
  const recovery = new KafkaGroupOffsetLogRecovery(context);
  const log = {logStartOffset: 0n, logEndOffset: 4n,
    fetch: async () => ({records, lastStableOffset: 4n})};
  await recovery.readPendingOffsetLogPartition(0, log);
  assert.deepEqual(created, ['temporary']);
  assert.deepEqual(pending, ['temporary', 'tombstone']);
  assert.deepEqual([...groups.keys()], ['committed', 'pending', 'persisted', 'active']);
  await recovery.readCommittedOffsetLog(0, {
    logStartOffset: 3n, logEndOffset: 4n,
    fetch: async () => ({records: marker, lastStableOffset: 4n}),
  });
  assert.deepEqual(context.abortedOffsetTransactions.get(0).get(producerId.toString()), [10n]);
});
