import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KafkaShareStateManager, shareCoordinatorPartition, shareGroupStateTopic } from '../dist/broker/share-state-manager.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';
import { KafkaLogManager } from '../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';

const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const broker = { nodeId: 1, host: 'localhost', port: 9092 };
const fallback = { nodeId: 2, host: 'backup', port: 9093 };

async function openLogManager(root) {
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  return KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
}

test('share state creates the topic with its retention settings in one commit', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-share-create-'));
  const logs = await openLogManager(root);
  t.after(async () => { await logs.close(); await rm(root, { recursive: true, force: true }); });
  logs.alterTopicConfigs = () => assert.fail('new topics must already have the required configs');
  const manager = await KafkaShareStateManager.open(logs, 1, true);
  await manager.close();
  const configs = logs.getTopicConfigValues(shareGroupStateTopic);
  assert.equal(configs.get('retention.ms'), '-1');
  assert.equal(configs.get('cleanup.policy'), 'delete');
});

test('share state starts as a follower when metadata leadership changes during initialization', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-share-step-down-'));
  const logs = await openLogManager(root);
  t.after(async () => { await logs.close(); await rm(root, { recursive: true, force: true }); });
  logs.setLeaderEpoch(2, false);
  const follower = await KafkaShareStateManager.open(logs, 1, true);
  await follower.close();
  assert.equal(logs.getTopic(shareGroupStateTopic), undefined);

  logs.setLeaderEpoch(3, true);
  await logs.createTopicIfAbsent(shareGroupStateTopic, 1, 1000, 1, undefined, new Map([['retention.ms', '60000']]));
  logs.setLeaderEpoch(4, false);
  const reopened = await KafkaShareStateManager.open(logs, 1, true);
  await reopened.close();
  assert.equal(logs.getTopicConfigValues(shareGroupStateTopic).get('retention.ms'), '60000');
});

async function createFixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-share-state-manager-'));
  let logManager = await openLogManager(root);
  await logManager.createTopicIfAbsent('orders', 2, 100);
  let stateManager = await KafkaShareStateManager.open(logManager, 1, true);
  t.after(async () => {
    await stateManager.close();
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });
  return {
    root,
    get logManager() { return logManager; },
    get stateManager() { return stateManager; },
    async reopen() {
      await stateManager.close();
      await logManager.close();
      logManager = await KafkaLogManager.open({
        logDirectory: join(root, 'store'),
        nodeId: 1,
        maxBatchBytes: 1_000_000,
        defaultPartitions: 1,
        logRetentionCheckIntervalMs: 60_000,
      });
      stateManager = await KafkaShareStateManager.open(logManager, 1, false);
    },
  };
}

function snapshot(overrides = {}) {
  return {
    snapshotEpoch: 7,
    stateEpoch: 3,
    leaderEpoch: 2,
    startOffset: 12n,
    deliveryCompleteCount: 1,
    createTimestamp: 100n,
    writeTimestamp: 200n,
    stateBatches: [],
    ...overrides,
  };
}

test('share state merges disjoint and overlapping ranges and restores them after restart', async (t) => {
  const fixture = await createFixture(t);
  const topicId = fixture.logManager.getTopicId('orders');
  const identity = { groupId: 'range-history', topicId, partition: 0 };
  assert.equal(await fixture.stateManager.initializeCoordinatorState(identity, 1, 0n), 0);
  const offsets = new Map();
  let startOffset = 0n;
  const ranges = [[10, 12], [20, 22], [3, 5], [15, 16], [23, 25], [11, 21],
    [0, 2], [4, 8], [7, 11], [16, 18], [2, 6], [25, 28]];
  const expectedBatches = () => {
    const batches = [];
    for (const [offset, value] of [...offsets].sort(([left], [right]) => left - right)) {
      const last = batches.at(-1);
      if (last && last.lastOffset + 1n === BigInt(offset) && last.deliveryState === value.deliveryState &&
        last.deliveryCount === value.deliveryCount) {
        last.lastOffset = BigInt(offset);
      } else {
        batches.push({ firstOffset: BigInt(offset), lastOffset: BigInt(offset), ...value });
      }
    }
    return batches;
  };
  for (const [index, [first, last]] of ranges.entries()) {
    if (index === 8) {
      startOffset = 7n;
      for (const offset of offsets.keys()) {if (BigInt(offset) < startOffset) {offsets.delete(offset);}}
    }
    const value = { deliveryState: [0, 2, 3, 4][index % 4], deliveryCount: index % 2 + 1 };
    for (let offset = Math.max(first, Number(startOffset)); offset <= last; offset += 1) {offsets.set(offset, value);}
    const update = { stateEpoch: 1, leaderEpoch: 1, startOffset, deliveryCompleteCount: 0,
      stateBatches: [{ firstOffset: BigInt(first), lastOffset: BigInt(last), ...value }] };
    assert.equal(await fixture.stateManager.writeCoordinatorState(identity, update), 0);
    assert.deepEqual((await fixture.stateManager.readState(identity)).stateBatches, expectedBatches());
  }
  await fixture.reopen();
  assert.deepEqual((await fixture.stateManager.readState(identity)).stateBatches, expectedBatches());
});

test('share coordinator partition is stable and rejects invalid inputs', () => {
  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const partition = shareCoordinatorPartition('group-a', topicId, 1, 50);
  assert.ok(partition >= 0 && partition < 50);
  assert.equal(shareCoordinatorPartition('group-a', topicId, 1, 50), partition);
  assert.equal(shareCoordinatorPartition('', topicId, 0, 50), -1);
  assert.equal(shareCoordinatorPartition('group-a', topicId, -1, 50), -1);
  assert.equal(shareCoordinatorPartition('group-a', topicId, 0x8000_0000, 50), -1);
  assert.equal(shareCoordinatorPartition('group-a', topicId, 0, 0), -1);
  assert.equal(shareCoordinatorPartition('group-a', topicId, 0, Number.MAX_SAFE_INTEGER + 1), -1);
  assert.equal(shareCoordinatorPartition('group-a', 'invalid-topic-id', 0, 50), -1);
});

test('share state manager initializes, routes, fences epochs, merges ranges, deletes, and recovers state', async (t) => {
  const fixture = await createFixture(t);
  const { logManager, stateManager } = fixture;
  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  const identity = { groupId: 'share-group', topicId, partition: 0 };

  assert.deepEqual(stateManager.findCoordinator(identity, [broker], fallback), { errorCode: 0, broker });
  assert.deepEqual(stateManager.findCoordinator(identity, [], fallback), { errorCode: 15, broker: fallback });
  assert.deepEqual(stateManager.findCoordinator(identity, [{ ...broker, port: 0 }], fallback), {
    errorCode: 15, broker: fallback,
  });
  assert.equal(await stateManager.readState(identity), undefined);

  const updateOnlyIdentity = { ...identity, groupId: 'share-group-from-update' };
  await stateManager.writeSnapshot(updateOnlyIdentity, {
    snapshotEpoch: 4,
    stateEpoch: 0,
    leaderEpoch: -1,
    startOffset: -1n,
    deliveryCompleteCount: 0,
    createTimestamp: 0n,
    writeTimestamp: 0n,
    stateBatches: [],
  });
  await stateManager.writeUpdate(updateOnlyIdentity, {
    snapshotEpoch: 4,
    leaderEpoch: -1,
    startOffset: -1n,
    deliveryCompleteCount: 0,
    stateBatches: [],
  });
  assert.deepEqual(await stateManager.readState(updateOnlyIdentity), {
    snapshotEpoch: 4,
    stateEpoch: 0,
    leaderEpoch: -1,
    startOffset: -1n,
    deliveryCompleteCount: 0,
    createTimestamp: 0n,
    writeTimestamp: 0n,
    stateBatches: [],
  });

  assert.equal(await stateManager.initializeCoordinatorState(identity, -1, 0n), 42);
  assert.equal(await stateManager.initializeCoordinatorState(identity, 1, -2n), 42);
  assert.equal(await stateManager.initializeCoordinatorState(identity, 1, 10n), 0);
  assert.equal(await stateManager.initializeCoordinatorState(identity, 0, 20n), 124);
  assert.deepEqual((await stateManager.readCoordinatorState(identity, -1)), { errorCode: 42 });

  const unknownTopic = { ...identity, topicId: 'AgICAgICAgICAgICAgICAg' };
  assert.equal(await stateManager.initializeCoordinatorState(unknownTopic, 1, 0n), 3);
  assert.equal((await stateManager.readCoordinatorState(unknownTopic, 1)).errorCode, 3);
  assert.equal(await stateManager.writeCoordinatorState(unknownTopic, {
    stateEpoch: 0, leaderEpoch: 1, startOffset: 0n, deliveryCompleteCount: 0, stateBatches: [],
  }), 3);
  const remoteManager = await KafkaShareStateManager.open(logManager, 2, false);
  assert.equal(await remoteManager.initializeCoordinatorState(identity, 1, 10n), 16);
  assert.equal(await remoteManager.deleteCoordinatorState(identity), 16);
  await remoteManager.close();

  const firstRead = await stateManager.readCoordinatorState(identity, 1);
  assert.equal(firstRead.errorCode, 0);
  assert.equal(firstRead.state?.leaderEpoch, 1);
  assert.equal((await stateManager.readCoordinatorState(identity, 0)).errorCode, 74);
  assert.equal(await stateManager.writeCoordinatorState(identity, {
    stateEpoch: -1, leaderEpoch: 1, startOffset: 10n, deliveryCompleteCount: 0, stateBatches: [],
  }), 42);
  assert.equal(await stateManager.writeCoordinatorState(identity, {
    stateEpoch: 1, leaderEpoch: 0, startOffset: 10n, deliveryCompleteCount: 0, stateBatches: [],
  }), 74);
  assert.equal(await stateManager.writeCoordinatorState(identity, {
    stateEpoch: 0, leaderEpoch: 1, startOffset: 10n, deliveryCompleteCount: 0, stateBatches: [],
  }), 124);

  assert.equal(await stateManager.writeCoordinatorState(identity, {
    stateEpoch: 1,
    leaderEpoch: 1,
    startOffset: 10n,
    deliveryCompleteCount: 1,
    stateBatches: [
      { firstOffset: 0n, lastOffset: 4n, deliveryState: 0, deliveryCount: 0 },
      { firstOffset: 5n, lastOffset: 9n, deliveryState: 2, deliveryCount: 1 },
      { firstOffset: 10n, lastOffset: 15n, deliveryState: 2, deliveryCount: 1 },
    ],
  }), 0);
  assert.deepEqual((await stateManager.readState(identity))?.stateBatches, [
    { firstOffset: 10n, lastOffset: 15n, deliveryState: 2, deliveryCount: 1 },
  ]);

  assert.equal(await stateManager.writeCoordinatorState(identity, {
    stateEpoch: 1,
    leaderEpoch: 1,
    startOffset: 12n,
    deliveryCompleteCount: 0,
    stateBatches: [{ firstOffset: 14n, lastOffset: 18n, deliveryState: 2, deliveryCount: 1 }],
  }), 0);
  assert.equal(await stateManager.writeCoordinatorState(identity, {
    stateEpoch: 1,
    leaderEpoch: 1,
    startOffset: -1n,
    deliveryCompleteCount: 0,
    stateBatches: [{ firstOffset: 13n, lastOffset: 14n, deliveryState: 4, deliveryCount: 2 }],
  }), 0);
  assert.deepEqual((await stateManager.readState(identity))?.stateBatches, [
    { firstOffset: 12n, lastOffset: 12n, deliveryState: 2, deliveryCount: 1 },
    { firstOffset: 13n, lastOffset: 14n, deliveryState: 4, deliveryCount: 2 },
    { firstOffset: 15n, lastOffset: 18n, deliveryState: 2, deliveryCount: 1 },
  ]);

  assert.equal(await stateManager.writeCoordinatorState(identity, {
    stateEpoch: 2,
    leaderEpoch: 1,
    startOffset: 13n,
    deliveryCompleteCount: 2,
    stateBatches: [{ firstOffset: 17n, lastOffset: 20n, deliveryState: 2, deliveryCount: 1 }],
  }), 0);
  assert.deepEqual((await stateManager.readState(identity))?.stateBatches, [
    { firstOffset: 13n, lastOffset: 14n, deliveryState: 4, deliveryCount: 2 },
    { firstOffset: 15n, lastOffset: 20n, deliveryState: 2, deliveryCount: 1 },
  ]);

  assert.equal(await stateManager.deleteCoordinatorState(identity), 0);
  assert.equal(await stateManager.readState(identity), undefined);
  await stateManager.writeSnapshot(identity, snapshot({ stateBatches: [
    { firstOffset: 10n, lastOffset: 12n, deliveryState: 2, deliveryCount: 1 },
    { firstOffset: 13n, lastOffset: 14n, deliveryState: 4, deliveryCount: 2 },
    { firstOffset: 15n, lastOffset: 18n, deliveryState: 2, deliveryCount: 1 },
  ] }));
  await stateManager.writeUpdate(identity, {
    snapshotEpoch: 7,
    leaderEpoch: -1,
    startOffset: -1n,
    deliveryCompleteCount: 3,
    stateBatches: [{ firstOffset: 15n, lastOffset: 16n, deliveryState: 2, deliveryCount: 1 }],
  });
  assert.equal((await stateManager.readState(identity))?.deliveryCompleteCount, 3);
  assert.deepEqual((await stateManager.readState(identity))?.stateBatches, [
    { firstOffset: 12n, lastOffset: 12n, deliveryState: 2, deliveryCount: 1 },
    { firstOffset: 13n, lastOffset: 14n, deliveryState: 4, deliveryCount: 2 },
    { firstOffset: 15n, lastOffset: 18n, deliveryState: 2, deliveryCount: 1 },
  ]);

  const secondManager = await KafkaShareStateManager.open(logManager, 1, false);
  assert.equal((await secondManager.readState(identity))?.snapshotEpoch, 7);
  await stateManager.writeUpdate(identity, {
    snapshotEpoch: 7,
    leaderEpoch: 2,
    startOffset: 17n,
    deliveryCompleteCount: 4,
    stateBatches: [{ firstOffset: 17n, lastOffset: 18n, deliveryState: 4, deliveryCount: 2 }],
  });
  assert.equal((await secondManager.readState(identity))?.startOffset, 17n);
  await secondManager.close();

  await fixture.reopen();
  assert.equal((await fixture.stateManager.readState(identity))?.snapshotEpoch, 7);
  assert.equal((await fixture.stateManager.readState(identity))?.deliveryCompleteCount, 4);
  await fixture.stateManager.deleteState(identity);
  assert.equal(await fixture.stateManager.readState(identity), undefined);
});

test('share state manager reports missing topics and rejects work after close', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-share-state-empty-'));
  const logManager = await openLogManager(root);
  t.after(async () => {
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });
  const manager = await KafkaShareStateManager.open(logManager, 1, false);
  const identity = { groupId: 'share-group', topicId: 'AQEBAQEBAQEBAQEBAQEBAQ', partition: 0 };
  assert.deepEqual(manager.findCoordinator(identity, [broker], fallback), { errorCode: 15, broker: fallback });
  await assert.rejects(manager.readState(identity), /not available/u);
  await manager.close();
  await assert.rejects(manager.readState(identity), /closed/u);
  assert.throws(() => manager.writeSnapshot(identity, snapshot()), /closed/u);
});

test('share state manager recovers stale cursors and drains queued work on close', async (t) => {
  const fixture = await createFixture(t);
  const { logManager, stateManager } = fixture;
  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  const identity = { groupId: 'share-group', topicId, partition: 0 };
  const statePartition = shareCoordinatorPartition(
    identity.groupId,
    identity.topicId,
    identity.partition,
    logManager.getTopicPartitionMetadata('__share_group_state').length,
  );
  stateManager.cursors.set(statePartition, -1n);
  assert.equal(await stateManager.readState(identity), undefined);
  assert.equal(stateManager.cursors.get(statePartition), 0n);
  stateManager.cursors.set(statePartition, 0n);

  let releaseQueue;
  const queueBarrier = new Promise((resolve) => { releaseQueue = resolve; });
  stateManager.partitionTails.set(statePartition, queueBarrier);
  const pendingRead = stateManager.readState(identity);
  const closing = stateManager.close();
  releaseQueue();
  await closing;
  await assert.rejects(pendingRead, /state manager is closed/u);
});

test('rewinding a stale share cursor preserves other partition checkpoints', async (t) => {
  const { logManager, stateManager } = await createFixture(t);
  const topicId = logManager.getTopicId('orders');
  const count = logManager.getTopicPartitionMetadata('__share_group_state').length;
  const identityFor = (groupId) => ({ groupId, topicId, partition: 0 });
  const partitionFor = ({ groupId, topicId, partition }) => shareCoordinatorPartition(groupId, topicId, partition, count);
  const first = identityFor('first');
  let other;
  for (let index = 0; index < count * 4; index += 1) {
    const candidate = identityFor(`other-${index}`);
    if (partitionFor(candidate) !== partitionFor(first)) {other = candidate; break;}
  }
  assert.ok(other);
  await stateManager.writeSnapshot(first, snapshot());
  await stateManager.writeSnapshot(other, snapshot({ snapshotEpoch: 8 }));

  const checkpoints = [...stateManager.committedCheckpoints];
  const firstCheckpoint = checkpoints.find(([, checkpoint]) => checkpoint.statePartition === partitionFor(first));
  const otherCheckpoint = checkpoints.find(([, checkpoint]) => checkpoint.statePartition === partitionFor(other));
  assert.ok(firstCheckpoint && otherCheckpoint);
  const pending = (checkpoint) => ({ ...checkpoint, recordOffset: checkpoint.recordEndOffset,
    recordEndOffset: checkpoint.recordEndOffset + 1n });
  stateManager.pendingCheckpoints.set(firstCheckpoint[0], pending(firstCheckpoint[1]));
  const otherPending = pending(otherCheckpoint[1]);
  stateManager.pendingCheckpoints.set(otherCheckpoint[0], otherPending);
  stateManager.cursors.set(partitionFor(first), firstCheckpoint[1].recordEndOffset + 1n);

  assert.equal((await stateManager.readState(first)).snapshotEpoch, 7);
  assert.equal(stateManager.pendingCheckpoints.has(firstCheckpoint[0]), false);
  assert.equal(stateManager.pendingCheckpoints.get(otherCheckpoint[0]), otherPending);
  assert.equal((await stateManager.readState(other)).snapshotEpoch, 8);
});

test('share state manager closes after replaying a malformed state record fails', async (t) => {
  const fixture = await createFixture(t);
  const { logManager } = fixture;
  const stateLog = logManager.getTopic('__share_group_state')?.[0];
  assert.ok(stateLog);
  await stateLog.append(encodeRecordBatch([{ key: Uint8Array.of(1), value: Uint8Array.of(1) }], 1_000_000));
  await stateLog.advanceHighWatermark(stateLog.logEndOffset);

  await assert.rejects(KafkaShareStateManager.open(logManager, 1, false), /ended before a field was complete/u);
});

test('share state manager reports state topic configuration failures and missing state writes', async (t) => {
  const { logManager, stateManager } = await createFixture(t);
  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  const identity = { groupId: 'uninitialized-share-group', topicId, partition: 0 };
  const update = {
    stateEpoch: 0,
    leaderEpoch: 0,
    startOffset: -1n,
    deliveryCompleteCount: -1,
    stateBatches: [],
  };

  assert.equal(await stateManager.writeCoordinatorState(identity, update), 42);

  const originalGetTopicConfigValues = logManager.getTopicConfigValues;
  const originalAlterTopicConfigs = logManager.alterTopicConfigs;
  let outcome = 'timeout';
  let alterCalls = 0;
  logManager.getTopicConfigValues = () => new Map([
    ['cleanup.policy', 'compact'],
    ['retention.ms', '60000'],
  ]);
  logManager.alterTopicConfigs = async () => {
    alterCalls += 1;
    return outcome;
  };
  try {
    await assert.rejects(KafkaShareStateManager.open(logManager, 1, true));
    outcome = 'invalid';
    await assert.rejects(KafkaShareStateManager.open(logManager, 1, true), /configuration could not be committed/u);
    outcome = 'updated';
    const repaired = await KafkaShareStateManager.open(logManager, 1, true);
    await repaired.close();
    assert.equal(alterCalls, 3);
  } finally {
    logManager.getTopicConfigValues = originalGetTopicConfigValues;
    logManager.alterTopicConfigs = originalAlterTopicConfigs;
  }
});

test('share state maintenance snapshots cold partitions, prunes safely, and retries failures', async (t) => {
  const { logManager } = await createFixture(t);
  const manager = await KafkaShareStateManager.open(logManager, 1, false, {
    coldPartitionSnapshotIntervalMs: 1000,
    stateTopicPruneIntervalMs: 1000,
  });
  t.after(() => manager.close());
  clearTimeout(manager.maintenanceTimer);
  manager.maintenanceTimer = undefined;
  const identity = { groupId: 'cold-share-group', topicId: logManager.getTopicId('orders'), partition: 0 };
  const statePartition = shareCoordinatorPartition(identity.groupId, identity.topicId, identity.partition,
    logManager.getTopic('__share_group_state').length);
  const log = logManager.getTopic('__share_group_state')[statePartition];
  const oldTimestamp = BigInt(Date.now() - 10_000);
  await manager.writeSnapshot(identity, snapshot({ writeTimestamp: oldTimestamp }));
  await manager.writeUpdate(identity, {
    snapshotEpoch: 7, leaderEpoch: 2, startOffset: 13n, deliveryCompleteCount: 2, stateBatches: [],
  });
  await manager.runMaintenance();
  assert.equal(log.logStartOffset, 0n);
  manager.lastColdSnapshotAt = 0;
  manager.lastPruneAt = 0;
  await manager.runMaintenance();
  assert.equal((await manager.readState(identity)).snapshotEpoch, 8);
  assert.ok(log.logStartOffset > 0n);

  await manager.writeSnapshot(identity, snapshot({ snapshotEpoch: 9, writeTimestamp: oldTimestamp }));
  const appendRecord = manager.appendRecord;
  manager.appendRecord = async () => {throw new Error('snapshot unavailable');};
  manager.lastColdSnapshotAt = 0;
  try {
    await manager.runMaintenance();
    assert.equal(manager.lastColdSnapshotAt, 0);
    assert.equal((await manager.readState(identity)).snapshotEpoch, 9);
  } finally {
    manager.appendRecord = appendRecord;
  }
  await manager.runMaintenance();
  assert.equal((await manager.readState(identity)).snapshotEpoch, 10);
  assert.ok(manager.lastColdSnapshotAt > 0);
});

test('share state maintenance follows a topic created after the manager opens', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-share-state-late-'));
  const logManager = await openLogManager(root);
  const manager = await KafkaShareStateManager.open(logManager, 1, false, {
    coldPartitionSnapshotIntervalMs: 1000,
    stateTopicPruneIntervalMs: 1000,
  });
  t.after(async () => {
    await manager.close();
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });
  clearTimeout(manager.maintenanceTimer);
  manager.maintenanceTimer = undefined;
  await logManager.createTopicIfAbsent('orders', 1, 1000);
  await logManager.createTopicIfAbsent('__share_group_state', 2, 1000);
  const identity = { groupId: 'late-topic', topicId: logManager.getTopicId('orders'), partition: 0 };
  await manager.writeSnapshot(identity, snapshot({ writeTimestamp: BigInt(Date.now() - 10_000) }));
  manager.lastColdSnapshotAt = 0;
  await manager.runMaintenance();
  assert.equal((await manager.readState(identity)).snapshotEpoch, 8);
});

test('share state pruning keeps the oldest snapshot in each partition', async (t) => {
  const { logManager, stateManager: manager } = await createFixture(t);
  clearTimeout(manager.maintenanceTimer);
  manager.maintenanceTimer = undefined;
  const topicId = logManager.getTopicId('orders');
  const logs = logManager.getTopic('__share_group_state');
  const identityFor = (groupId) => ({ groupId, topicId, partition: 0 });
  const partitionFor = ({ groupId, topicId, partition }) => shareCoordinatorPartition(groupId, topicId, partition, logs.length);
  const first = identityFor('first');
  const partition = partitionFor(first);
  const candidates = Array.from({ length: logs.length * 10 }, (_, index) => identityFor(`group-${index}`));
  const same = candidates.find((identity) => partitionFor(identity) === partition);
  const other = candidates.find((identity) => partitionFor(identity) !== partition);
  assert.ok(same && other);
  await manager.writeSnapshot(first, snapshot());
  await manager.writeSnapshot(same, snapshot({ snapshotEpoch: 8 }));
  await manager.writeSnapshot(other, snapshot({ snapshotEpoch: 9 }));
  await manager.writeSnapshot(first, snapshot({ snapshotEpoch: 10 }));

  manager.lastPruneAt = 0;
  await manager.runMaintenance();
  assert.equal(logs[partition].logStartOffset, 1n);
  assert.equal(logs[partitionFor(other)].logStartOffset, 0n);
  assert.equal((await manager.readState(same)).snapshotEpoch, 8);

  await manager.deleteState(same);
  manager.lastPruneAt = 0;
  await manager.runMaintenance();
  assert.equal(logs[partition].logStartOffset, 2n);
  assert.equal((await manager.readState(first)).snapshotEpoch, 10);
  assert.equal(await manager.readState(same), undefined);
  assert.equal((await manager.readState(other)).snapshotEpoch, 9);
});

test('share state maintenance reschedules after failure and drains on close', async (t) => {
  const { logManager } = await createFixture(t);
  const manager = await KafkaShareStateManager.open(logManager, 1, false, {
    coldPartitionSnapshotIntervalMs: 10,
    stateTopicPruneIntervalMs: 10,
  });
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  let calls = 0;
  manager.runMaintenance = async () => {
    calls += 1;
    if (calls === 1) {throw new Error('maintenance unavailable');}
    started.resolve();
    await release.promise;
  };
  const watchdog = setTimeout(() => started.reject(new Error('Maintenance did not retry')), 5_000);
  try {
    await started.promise;
    let closed = false;
    const closing = manager.close().then(() => {closed = true;});
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(closed, false);
    release.resolve();
    await closing;
    assert.equal(calls, 2);
    assert.equal(manager.maintenanceTimer, undefined);
    assert.equal(manager.maintenanceTask, undefined);
  } finally {
    clearTimeout(watchdog);
    release.resolve();
    await manager.close();
  }
});

test('share state writes report replication timeouts and coordinator changes', async (t) => {
  const { logManager, stateManager } = await createFixture(t);
  const identity = { groupId: 'replication-share-group', topicId: logManager.getTopicId('orders'), partition: 0 };
  const statePartition = shareCoordinatorPartition(identity.groupId, identity.topicId, identity.partition,
    logManager.getTopic('__share_group_state').length);
  const log = logManager.getTopic('__share_group_state')[statePartition];
  await stateManager.writeSnapshot(identity, snapshot());
  const waitForHighWatermark = logManager.waitForHighWatermark;
  Object.defineProperty(log, 'highWatermark', { configurable: true, get: () => 0n });
  logManager.waitForHighWatermark = async () => false;
  try {
    await assert.rejects(stateManager.writeUpdate(identity, {
      snapshotEpoch: 7, leaderEpoch: 2, startOffset: 13n, deliveryCompleteCount: 2, stateBatches: [],
    }), (error) => error.errorCode === 7);
    assert.equal(log.logEndOffset, 1n);
  } finally {
    delete log.highWatermark;
    logManager.waitForHighWatermark = waitForHighWatermark;
  }
  assert.equal((await stateManager.readState(identity)).snapshotEpoch, 7);

  const getMetadata = logManager.getTopicPartitionMetadata;
  let changed = false;
  logManager.waitForHighWatermark = async (...args) => {
    const replicated = await waitForHighWatermark.apply(logManager, args);
    changed = true;
    return replicated;
  };
  logManager.getTopicPartitionMetadata = function changedMetadata(topic) {
    const metadata = getMetadata.call(this, topic);
    return changed && topic === '__share_group_state'
      ? metadata.map((entry) => ({ ...entry, leaderId: 2 })) : metadata;
  };
  try {
    await assert.rejects(stateManager.deleteState(identity), (error) => error.errorCode === 16);
  } finally {
    logManager.waitForHighWatermark = waitForHighWatermark;
    logManager.getTopicPartitionMetadata = getMetadata;
  }
  assert.equal(await stateManager.readState(identity), undefined);
});

test('snapshot writes report a replication timeout and can be retried', async (t) => {
  const { logManager, stateManager } = await createFixture(t);
  const identity = { groupId: 'snapshot-timeout', topicId: logManager.getTopicId('orders'), partition: 0 };
  const waitForHighWatermark = logManager.waitForHighWatermark;
  logManager.waitForHighWatermark = async () => false;
  try {
    await assert.rejects(stateManager.writeSnapshot(identity, snapshot()), (error) => error.errorCode === 7);
  } finally {
    logManager.waitForHighWatermark = waitForHighWatermark;
  }
  await stateManager.writeSnapshot(identity, snapshot({ snapshotEpoch: 8 }));
  assert.equal((await stateManager.readState(identity)).snapshotEpoch, 8);
});

test('share state retries after an earlier write is replicated and checks leadership again', async (t) => {
  for (const changeLeader of [false, true]) {
    await t.test(`leadership changes ${changeLeader}`, async (t) => {
      const { logManager, stateManager } = await createFixture(t);
      const identity = { groupId: 'pending-replication', topicId: logManager.getTopicId('orders'), partition: 0 };
      const logs = logManager.getTopic('__share_group_state');
      const partition = shareCoordinatorPartition(identity.groupId, identity.topicId, identity.partition, logs.length);
      const log = logs[partition];
      const waitForHighWatermark = logManager.waitForHighWatermark;
      const getMetadata = logManager.getTopicPartitionMetadata;
      logManager.waitForHighWatermark = async () => false;
      try {
        await assert.rejects(stateManager.writeSnapshot(identity, snapshot()), (error) => error.errorCode === 7);
        assert.equal(log.logEndOffset, 1n);

        const highWatermark = log.highWatermark;
        Object.defineProperty(log, 'highWatermark', { configurable: true, get: () => 0n });
        let leadershipChanged = false;
        logManager.waitForHighWatermark = async (...args) => {
          delete log.highWatermark;
          const replicated = await waitForHighWatermark.apply(logManager, args);
          leadershipChanged = changeLeader;
          return replicated;
        };
        logManager.getTopicPartitionMetadata = function (topic) {
          const metadata = getMetadata.call(this, topic);
          return leadershipChanged && topic === '__share_group_state'
            ? metadata.map((entry) => ({ ...entry, leaderEpoch: entry.leaderEpoch + 1 })) : metadata;
        };
        assert.equal(highWatermark, 1n);
        await assert.rejects(stateManager.writeSnapshot(identity, snapshot({ snapshotEpoch: 8 })),
          (error) => error.errorCode === (changeLeader ? 16 : 7));
        assert.equal(log.logEndOffset, 1n);
        leadershipChanged = false;
        logManager.waitForHighWatermark = waitForHighWatermark;
        assert.equal((await stateManager.readState(identity)).snapshotEpoch, 7);
        await stateManager.writeSnapshot(identity, snapshot({ snapshotEpoch: 8 }));
        assert.equal((await stateManager.readState(identity)).snapshotEpoch, 8);
      } finally {
        delete log.highWatermark;
        logManager.waitForHighWatermark = waitForHighWatermark;
        logManager.getTopicPartitionMetadata = getMetadata;
      }
    });
  }
});

test('share state rejects a write when leadership changes immediately after append', async (t) => {
  const { logManager, stateManager } = await createFixture(t);
  const identity = { groupId: 'append-leadership', topicId: logManager.getTopicId('orders'), partition: 0 };
  const notify = logManager.notifyRecordsAppended;
  const getMetadata = logManager.getTopicPartitionMetadata;
  const waitForHighWatermark = logManager.waitForHighWatermark;
  let leadershipChanged = false;
  logManager.notifyRecordsAppended = function () {
    notify.call(this);
    leadershipChanged = true;
  };
  logManager.getTopicPartitionMetadata = function (topic) {
    const metadata = getMetadata.call(this, topic);
    return leadershipChanged && topic === '__share_group_state'
      ? metadata.map((entry) => ({ ...entry, leaderId: 2 })) : metadata;
  };
  logManager.waitForHighWatermark = async () => assert.fail('A former leader must not wait for the write');
  try {
    await assert.rejects(stateManager.writeSnapshot(identity, snapshot()), (error) => error.errorCode === 16);
  } finally {
    logManager.notifyRecordsAppended = notify;
    logManager.getTopicPartitionMetadata = getMetadata;
    logManager.waitForHighWatermark = waitForHighWatermark;
  }
  assert.equal((await stateManager.readState(identity)).snapshotEpoch, 7);
});

test('leader epoch changes write updates and then snapshots at the configured threshold', async (t) => {
  const { logManager } = await createFixture(t);
  const manager = await KafkaShareStateManager.open(logManager, 1, false, {
    snapshotUpdateRecordsPerSnapshot: 1,
  });
  const identity = { groupId: 'leader-epochs', topicId: logManager.getTopicId('orders'), partition: 0 };
  try {
    assert.equal(await manager.initializeCoordinatorState(identity, 2, -1n), 0);
    const first = await manager.readCoordinatorState(identity, 0);
    assert.equal(first.errorCode, 0);
    assert.equal(first.state.snapshotEpoch, 0);
    assert.equal(first.state.leaderEpoch, 0);
    assert.equal(first.state.deliveryCompleteCount, -1);

    const second = await manager.readCoordinatorState(identity, 1);
    assert.equal(second.errorCode, 0);
    assert.equal(second.state.snapshotEpoch, 1);
    assert.equal(second.state.leaderEpoch, 1);
    assert.equal((await manager.readCoordinatorState(identity, 0)).errorCode, 74);

    const update = { stateEpoch: 2, leaderEpoch: 1, startOffset: 10n,
      deliveryCompleteCount: 3, stateBatches: [] };
    assert.equal(await manager.writeCoordinatorState(identity, update), 0);
    assert.equal(await manager.writeCoordinatorState(identity, { ...update, deliveryCompleteCount: 1 }), 0);
    assert.equal((await manager.readState(identity)).deliveryCompleteCount, 3);
    assert.equal(await manager.writeCoordinatorState(identity, { ...update, startOffset: 5n }), 0);
    assert.equal((await manager.readState(identity)).startOffset, 10n);
    assert.equal(await manager.writeCoordinatorState(identity, { ...update, stateEpoch: 1 }), 124);
  } finally {
    await manager.close();
  }
});

test('leader epoch changes report timeouts for both update and snapshot writes', async (t) => {
  for (const threshold of [0, 2]) {
    await t.test(`snapshot threshold ${threshold}`, async (t) => {
      const { logManager } = await createFixture(t);
      const manager = await KafkaShareStateManager.open(logManager, 1, false, {
        snapshotUpdateRecordsPerSnapshot: threshold,
      });
      const identity = { groupId: 'leader-timeout', topicId: logManager.getTopicId('orders'), partition: 0 };
      const logs = logManager.getTopic('__share_group_state');
      const partition = shareCoordinatorPartition(identity.groupId, identity.topicId, identity.partition, logs.length);
      const log = logs[partition];
      const waitForHighWatermark = logManager.waitForHighWatermark;
      try {
        assert.equal(await manager.initializeCoordinatorState(identity, 0, 0n), 0);
        const highWatermark = log.highWatermark;
        Object.defineProperty(log, 'highWatermark', { configurable: true, get: () => highWatermark });
        logManager.waitForHighWatermark = async () => false;
        assert.deepEqual(await manager.readCoordinatorState(identity, 1), { errorCode: 7 });
        assert.equal((await manager.readState(identity)).leaderEpoch, -1);
      } finally {
        delete log.highWatermark;
        logManager.waitForHighWatermark = waitForHighWatermark;
        await manager.close();
      }
    });
  }
});
