import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { KafkaBrokerError } from '../../dist/errors.js';
import { notController } from '../../dist/protocol/error-codes.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { remoteLogSegmentMetadataRecord } from '../../dist/storage/log-manager-application-utils.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

test('remote segment metadata follows its lifecycle and survives recovery', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-metadata-'));
  const logDirectory = join(root, 'broker');
  const clusterId = generateKafkaUuid();
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const options = { logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000 };
  let manager = await KafkaLogManager.open(options);
  t.after(async () => {
    await manager.close();
    await rm(root, { recursive: true, force: true });
  });
  await manager.createTopicIfAbsent('orders', 1, 1000);
  const topicId = manager.getTopicId('orders');
  const scope = { clusterId, topicId, partition: 0 };
  assert.equal(await manager.isReady(scope), true);
  assert.equal(await manager.isReady({ ...scope, partition: 1 }), false);
  assert.equal(await manager.isReady({ ...scope, topicId: generateKafkaUuid() }), false);
  await assert.rejects(manager.listRemoteLogSegments({ ...scope, clusterId: generateKafkaUuid() }), /different cluster/u);
  await assert.rejects(manager.listRemoteLogSegments(scope, -1), /leader epoch/u);
  await assert.rejects(manager.getRemoteLogSegmentMetadata(scope, 0, -1n), /lookup offset/u);

  const registration = await manager.appendBrokerRegistrationRecord({ type: 'broker-registration', brokerId: 1,
    incarnationId: generateKafkaUuid(), brokerEpoch: 0n, endpoints: [{ name: 'PLAINTEXT', host: 'localhost',
      port: 9092, securityProtocol: 0 }], features: [], rack: null, fenced: false,
    inControlledShutdown: false, isMigratingZkBroker: false, logDirs: [], cordonedLogDirs: null }, 1000, true);
  const leaderEpoch = manager.getPartitionRecord(topicId, 0).leaderEpoch;
  const expected = { brokerEpoch: registration.brokerEpoch, leaderEpoch };
  const first = { ...scope, segmentId: generateKafkaUuid(), startOffset: 0n, endOffset: 9n,
    maxTimestampMs: 12n, eventTimestampMs: 20n, brokerId: 1, segmentSizeBytes: 100,
    segmentLeaderEpochs: [{ epoch: 0, startOffset: 0n }, { epoch: 1, startOffset: 5n }],
    transactionIndexEmpty: true, customMetadata: Uint8Array.of(1, 2), state: 'COPY_SEGMENT_STARTED' };
  await assert.rejects(manager.addRemoteLogSegmentMetadata(first, { ...expected, brokerEpoch: expected.brokerEpoch + 1n }),
    /stale broker epoch/u);
  await assert.rejects(manager.addRemoteLogSegmentMetadata(first, { ...expected, leaderEpoch: leaderEpoch + 1 }), /stale leader epoch/u);
  const otherBroker = await manager.appendBrokerRegistrationRecord({ type: 'broker-registration', brokerId: 2,
    incarnationId: generateKafkaUuid(), brokerEpoch: 0n, endpoints: [{ name: 'PLAINTEXT', host: 'localhost',
      port: 9093, securityProtocol: 0 }], features: [], rack: null, fenced: false,
    inControlledShutdown: false, isMigratingZkBroker: false, logDirs: [], cordonedLogDirs: null }, 1000, true);
  await assert.rejects(manager.addRemoteLogSegmentMetadata({ ...first, brokerId: 2 },
    { brokerEpoch: otherBroker.brokerEpoch, leaderEpoch }), /not the partition leader/u);
  await manager.commitRemoteLogMetadataFromBroker({ ...expected, record: remoteLogSegmentMetadataRecord(first) });
  await manager.addRemoteLogSegmentMetadata(first, expected);
  await assert.rejects(manager.addRemoteLogSegmentMetadata({ ...first, segmentSizeBytes: 101 }, expected), /different contents/u);
  assert.equal((await manager.listRemoteLogSegments(scope))[0].state, 'COPY_SEGMENT_STARTED');
  assert.equal(await manager.remoteLogSize(scope, 0), 0n);
  assert.equal(await manager.getRemoteLogSegmentMetadata(scope, 0, 1n), undefined);
  const update = (segment, state, eventTimestampMs) => ({ ...scope, segmentId: segment.segmentId,
    brokerId: 1, state, eventTimestampMs });
  await assert.rejects(manager.updateRemoteLogSegmentMetadata(update(first, 'DELETE_SEGMENT_FINISHED', 21n)), /lifecycle transition/u);
  await assert.rejects(manager.updateRemoteLogSegmentMetadata(update(first, 'COPY_SEGMENT_FINISHED', 19n)), /lifecycle transition/u);
  const committedOffset = await manager.commitRemoteLogMetadataFromBroker({ ...expected, record: {
    type: 'remote-log-segment-update', ...update(first, 'COPY_SEGMENT_FINISHED', 21n), customMetadata: Uint8Array.of(3),
  } });
  assert.ok(committedOffset > 0n);
  assert.equal(await manager.remoteLogSize(scope, 0), 100n);
  assert.equal(await manager.highestOffsetForEpoch(scope, 0), 4n);
  assert.equal(await manager.highestOffsetForEpoch(scope, 1), 9n);
  assert.equal(await manager.highestOffsetForEpoch(scope, 2), undefined);
  assert.equal((await manager.nextSegmentWithTxnIndex(scope, 1, 7n)).segmentId, first.segmentId);
  assert.equal(await manager.getRemoteLogSegmentMetadata(scope, 0, 7n), undefined);
  const clone = await manager.getRemoteLogSegmentMetadataById(first);
  clone.customMetadata[0] = 99;
  assert.equal((await manager.getRemoteLogSegmentMetadataById(first)).customMetadata[0], 3);

  const second = { ...first, segmentId: generateKafkaUuid(), startOffset: 10n, endOffset: 19n,
    segmentLeaderEpochs: [{ epoch: 1, startOffset: 10n }], eventTimestampMs: 22n, segmentSizeBytes: 200 };
  await manager.addRemoteLogSegmentMetadata(second, expected);
  await manager.updateRemoteLogSegmentMetadata(update(second, 'COPY_SEGMENT_FINISHED', 23n), expected);
  assert.equal(await manager.remoteLogSize(scope, 1), 300n);
  assert.equal(await manager.highestOffsetForEpoch(scope, 1), 19n);
  await manager.updateRemoteLogSegmentMetadata({ ...update(first, 'DELETE_SEGMENT_STARTED', 24n), customMetadata: null }, expected);
  await manager.updateRemoteLogSegmentMetadata(update(first, 'DELETE_SEGMENT_FINISHED', 25n), expected);
  assert.equal((await manager.listRemoteLogSegments(scope)).length, 1);
  assert.equal((await manager.getRemoteLogSegmentMetadataById(first)).state, 'DELETE_SEGMENT_FINISHED');
  await manager.close();
  manager = await KafkaLogManager.open(options);
  assert.equal(await manager.remoteLogSize(scope, 1), 200n);
  assert.equal((await manager.getRemoteLogSegmentMetadata(scope, 1, 15n)).segmentId, second.segmentId);
});

test('metadata snapshots retain remote segments in topic, partition and offset order', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-snapshot-'));
  const logDirectory = join(root, 'broker');
  const clusterId = generateKafkaUuid();
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const options = { logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000, metadataSnapshotMaxRecordBytesBetweenSnapshots: 1n };
  let manager = await KafkaLogManager.open(options);
  t.after(async () => {await manager.close(); await rm(root, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('alpha', 2, 1000);
  await manager.createTopicIfAbsent('beta', 1, 1000);
  const alpha = manager.getTopicId('alpha');
  const beta = manager.getTopicId('beta');
  const segments = [[beta, 0, 10n], [alpha, 1, 0n], [alpha, 0, 10n], [alpha, 0, 0n], [alpha, 0, 0n]]
    .map(([topicId, partition, startOffset]) => ({ clusterId, topicId, partition, startOffset,
      endOffset: startOffset + 9n, segmentId: generateKafkaUuid(), maxTimestampMs: 12n,
      eventTimestampMs: 20n, brokerId: 1, segmentSizeBytes: 100,
      segmentLeaderEpochs: [{ epoch: 1, startOffset }], transactionIndexEmpty: true, state: 'COPY_SEGMENT_STARTED' }));
  for (const segment of segments) {
    await manager.addRemoteLogSegmentMetadata(segment);
    await manager.updateRemoteLogSegmentMetadata({ clusterId, topicId: segment.topicId, partition: segment.partition,
      segmentId: segment.segmentId, brokerId: 1, eventTimestampMs: 21n, state: 'COPY_SEGMENT_FINISHED' });
  }
  const expected = [...segments].sort((a, b) => {
    const topicOrder = a.topicId.localeCompare(b.topicId);
    if (topicOrder !== 0) {return topicOrder;}
    const partitionOrder = a.partition - b.partition;
    if (partitionOrder !== 0) {return partitionOrder;}
    if (a.startOffset < b.startOffset) {return -1;}
    if (a.startOffset > b.startOffset) {return 1;}
    return a.segmentId.localeCompare(b.segmentId);
  });
  const records = [...manager.metadataImageRecords()].filter(({ type }) => type === 'remote-log-segment');
  assert.deepEqual(records.map(({ segmentId }) => segmentId), expected.map(({ segmentId }) => segmentId));
  assert.equal(await manager.maybeCreateMetadataSnapshot(), true);
  await manager.close();
  manager = await KafkaLogManager.open(options);
  for (const segment of segments) {
    assert.equal((await manager.getRemoteLogSegmentMetadataById(segment)).state, 'COPY_SEGMENT_FINISHED');
  }
});

test('remote metadata forwards from the partition leader and waits for the committed view', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-forward-'));
  const logDirectory = join(root, 'broker');
  const clusterId = generateKafkaUuid();
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  let notifyForward;
  const forwarded = new Promise((resolve) => { notifyForward = resolve; });
  let commitImmediately = false;
  const requests = [];
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000, isMetadataLeader: () => false,
    async forwardRemoteLogMetadata(record, leaderEpoch) {
      requests.push({ record, leaderEpoch });
      const offset = await manager.appendMetadataRecords([record]);
      manager.applyMetadataRecord(record, offset);
      if (commitImmediately) {manager.setMetadataLogHighWatermark(offset);}
      else {notifyForward(offset);}
      return offset;
    },
  });
  t.after(async () => { await manager.close(); await rm(root, { recursive: true, force: true }); });
  await manager.createTopicIfAbsent('orders', 1, 1000);
  const topicId = manager.getTopicId('orders');
  const epoch = manager.getPartitionRecord(topicId, 0).leaderEpoch;
  manager.controllerVotersValue = [];
  const scope = { clusterId, topicId, partition: 0 };
  const metadata = { ...scope, segmentId: generateKafkaUuid(), startOffset: 0n, endOffset: 9n,
    maxTimestampMs: 10n, eventTimestampMs: 20n, brokerId: 1, segmentSizeBytes: 100,
    segmentLeaderEpochs: [{ epoch, startOffset: 0n }], transactionIndexEmpty: true, state: 'COPY_SEGMENT_STARTED' };
  await assert.rejects(manager.addRemoteLogSegmentMetadata({ ...metadata, brokerId: 2 }), /partition leader/u);
  assert.equal(requests.length, 0);
  let completed = false;
  const adding = manager.addRemoteLogSegmentMetadata(metadata).then(() => { completed = true; });
  const offset = await forwarded;
  assert.equal(completed, false);
  assert.deepEqual(await manager.listRemoteLogSegments(scope), []);
  assert.equal(requests[0].leaderEpoch, epoch);
  manager.setMetadataLogHighWatermark(offset);
  await adding;
  assert.equal((await manager.listRemoteLogSegments(scope))[0].state, 'COPY_SEGMENT_STARTED');
  commitImmediately = true;
  await manager.updateRemoteLogSegmentMetadata({ ...scope, segmentId: metadata.segmentId,
    eventTimestampMs: 21n, brokerId: 1, state: 'COPY_SEGMENT_FINISHED' });
  assert.equal(requests[1].record.type, 'remote-log-segment-update');
  assert.equal((await manager.getRemoteLogSegmentMetadata(scope, epoch, 5n)).state, 'COPY_SEGMENT_FINISHED');
});

test('remote metadata mutations stop when leadership changes before commit', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-leadership-'));
  const logDirectory = join(root, 'broker');
  const clusterId = generateKafkaUuid();
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  let leader = true;
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000, isMetadataLeader: () => leader });
  t.after(async () => {await manager.close(); await rm(root, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('orders', 1, 1000);
  const topicId = manager.getTopicId('orders');
  const epoch = manager.getPartitionRecord(topicId, 0).leaderEpoch;
  manager.controllerVotersValue = [];
  let release;
  manager.topicCreationTail = new Promise((resolve) => {release = resolve;});
  const metadata = { clusterId, topicId, partition: 0, segmentId: generateKafkaUuid(), startOffset: 0n,
    endOffset: 9n, maxTimestampMs: 10n, eventTimestampMs: 20n, brokerId: 1, segmentSizeBytes: 100,
    segmentLeaderEpochs: [{ epoch, startOffset: 0n }], transactionIndexEmpty: true, state: 'COPY_SEGMENT_STARTED' };
  const pending = manager.addRemoteLogSegmentMetadata(metadata);
  const rejected = assert.rejects(pending, (error) => error instanceof KafkaBrokerError && error.errorCode === notController);
  await nextTurn();
  leader = false;
  release();
  await rejected;
  await assert.rejects(manager.commitRemoteLogMetadataFromBroker({ brokerEpoch: 0n, leaderEpoch: epoch,
    record: remoteLogSegmentMetadataRecord(metadata) }),
  (error) => error instanceof KafkaBrokerError && error.errorCode === notController);
  assert.equal(await manager.getRemoteLogSegmentMetadataById(metadata), undefined);

  leader = true;
  const wait = t.mock.method(manager, 'waitForDataAfter', async () => {leader = false;});
  try {
    await assert.rejects(manager.addRemoteLogSegmentMetadata(metadata),
      (error) => error instanceof KafkaBrokerError && error.errorCode === notController);
    assert.equal(wait.mock.callCount(), 1);
    assert.ok(manager.metadataLogEndOffset > manager.metadataLogHighWatermark);
    assert.equal(await manager.getRemoteLogSegmentMetadataById(metadata), undefined);
  } finally {
    wait.mock.restore();
  }
  manager.setMetadataLogHighWatermark(manager.metadataLogEndOffset);
  assert.equal((await manager.getRemoteLogSegmentMetadataById(metadata)).state, 'COPY_SEGMENT_STARTED');
});

test('overlapping remote segments use the newest committed copy for lookup and size', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-overlap-'));
  const logDirectory = join(root, 'broker');
  const clusterId = generateKafkaUuid();
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await rm(root, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('orders', 1, 1000);
  const topicId = manager.getTopicId('orders');
  const scope = { clusterId, topicId, partition: 0 };
  const epoch = manager.getPartitionRecord(topicId, 0).leaderEpoch;
  const segments = [
    { startOffset: 0n, segmentSizeBytes: 100, finished: 21n },
    { startOffset: 0n, segmentSizeBytes: 200, finished: 22n },
    { startOffset: 0n, segmentSizeBytes: 300, finished: 22n },
    { startOffset: 5n, segmentSizeBytes: 50, finished: 23n },
  ].map(({ startOffset, segmentSizeBytes, finished }) => ({ finished, metadata: {
    ...scope, segmentId: generateKafkaUuid(), startOffset, endOffset: 9n, segmentSizeBytes,
    maxTimestampMs: 10n, eventTimestampMs: 20n, brokerId: 1,
    segmentLeaderEpochs: [{ epoch, startOffset }], transactionIndexEmpty: true, state: 'COPY_SEGMENT_STARTED',
  } }));
  for (const { metadata, finished } of segments) {
    await manager.addRemoteLogSegmentMetadata(metadata);
    await manager.updateRemoteLogSegmentMetadata({ ...scope, segmentId: metadata.segmentId, brokerId: 1,
      eventTimestampMs: finished, state: 'COPY_SEGMENT_FINISHED' });
  }
  const tied = segments.slice(1, 3).sort((a, b) => a.metadata.segmentId.localeCompare(b.metadata.segmentId));
  assert.equal((await manager.getRemoteLogSegmentMetadata(scope, epoch, 2n)).segmentId, tied[0].metadata.segmentId);
  assert.equal((await manager.getRemoteLogSegmentMetadata(scope, epoch, 6n)).segmentId, segments[3].metadata.segmentId);
  const newest = segments.slice(1, 3).reduce((a, b) => a.metadata.segmentId > b.metadata.segmentId ? a : b);
  assert.equal(await manager.remoteLogSize(scope, epoch), BigInt(newest.metadata.segmentSizeBytes + 50));
  assert.equal(await manager.highestOffsetForEpoch(scope, epoch), 9n);
});

test('remote metadata replay validates creation and update history', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-replay-'));
  const logDirectory = join(root, 'broker');
  const clusterId = generateKafkaUuid();
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await rm(root, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('orders', 1, 1000);
  const topicId = manager.getTopicId('orders');
  const segment = { clusterId, topicId, partition: 0, segmentId: generateKafkaUuid(), startOffset: 0n,
    endOffset: 9n, maxTimestampMs: 10n, eventTimestampMs: 20n, brokerId: 1, segmentSizeBytes: 100,
    segmentLeaderEpochs: [{ epoch: 0, startOffset: 0n }], transactionIndexEmpty: true,
    customMetadata: Uint8Array.of(1), state: 'COPY_SEGMENT_STARTED' };
  const creation = remoteLogSegmentMetadataRecord(segment);
  const update = { type: 'remote-log-segment-update', clusterId, topicId, partition: 0,
    segmentId: segment.segmentId, brokerId: 1, eventTimestampMs: 21n, state: 'COPY_SEGMENT_FINISHED' };
  assert.throws(() => manager.applyMetadataRecord(update), /invalid remote segment state update/u);
  await manager.addRemoteLogSegmentMetadata(segment);
  assert.throws(() => manager.applyMetadataRecord(creation), /invalid remote segment creation/u);
  assert.throws(() => manager.applyMetadataRecord({ ...update, eventTimestampMs: 19n }), /invalid remote segment state update/u);
  await manager.updateRemoteLogSegmentMetadata({ ...update, customMetadata: null });
  assert.equal((await manager.getRemoteLogSegmentMetadataById(segment)).customMetadata, undefined);
});

test('remote metadata stays within its cluster and counts only completed copies', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-remote-scope-'));
  const logDirectory = join(root, 'broker');
  const clusterId = generateKafkaUuid();
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const manager = await KafkaLogManager.open({ logDirectory, nodeId: 1, maxBatchBytes: 1_000_000,
    defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000 });
  t.after(async () => {await manager.close(); await rm(root, { recursive: true, force: true });});
  await manager.createTopicIfAbsent('orders', 1, 1000);
  const topicId = manager.getTopicId('orders');
  const scope = { clusterId, topicId, partition: 0 };
  const epoch = manager.getPartitionRecord(topicId, 0).leaderEpoch;
  const metadata = { ...scope, segmentId: generateKafkaUuid(), startOffset: 0n, endOffset: 9n,
    maxTimestampMs: 10n, eventTimestampMs: 20n, brokerId: 1, segmentSizeBytes: 100,
    segmentLeaderEpochs: [{ epoch, startOffset: 0n }], transactionIndexEmpty: true, state: 'COPY_SEGMENT_STARTED' };
  const update = { ...scope, segmentId: metadata.segmentId, brokerId: 1,
    eventTimestampMs: 21n, state: 'COPY_SEGMENT_FINISHED' };
  await assert.rejects(manager.addRemoteLogSegmentMetadata({ ...metadata, clusterId: generateKafkaUuid() }), /match this cluster/u);
  await assert.rejects(manager.addRemoteLogSegmentMetadata({ ...metadata, state: 'COPY_SEGMENT_FINISHED' }), /begin with a copy/u);
  await assert.rejects(manager.addRemoteLogSegmentMetadata({ ...metadata, topicId: generateKafkaUuid() }), /committed topic/u);
  await assert.rejects(manager.updateRemoteLogSegmentMetadata({ ...update, clusterId: generateKafkaUuid() }), /different cluster/u);
  await manager.addRemoteLogSegmentMetadata(metadata);
  assert.equal(await manager.highestOffsetForEpoch(scope, epoch), undefined);
  await manager.updateRemoteLogSegmentMetadata(update);
  assert.equal(await manager.highestOffsetForEpoch(scope, epoch), 9n);
  await manager.updateRemoteLogSegmentMetadata({ ...update, eventTimestampMs: 22n, state: 'DELETE_SEGMENT_STARTED' });
  assert.equal(await manager.highestOffsetForEpoch(scope, epoch), undefined);
});
