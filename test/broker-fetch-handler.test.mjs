import assert from 'node:assert/strict';
import test from 'node:test';
import { fetchApiResponse } from '../dist/broker/fetch-api-handler.js';
import { KafkaReplicaProgressTracker } from '../dist/broker/replica-progress-tracker.js';
import { encodeFetchRequest, decodeFetchResponse } from '../dist/protocol/fetch.js';
import {
  fencedLeaderEpoch, fetchSessionIdNotFound, kafkaStorageError, leaderNotAvailable, messageTooLarge,
  notLeaderOrFollower, offsetMovedToTieredStorage, offsetOutOfRange, rebootstrapRequired,
  topicAuthorizationFailed, unknownLeaderEpoch, unknownTopicId, unknownTopicOrPartition,
} from '../dist/protocol/error-codes.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const metadata = { leaderId: 1, leaderEpoch: 3, replicas: [1, 2], isr: [1, 2] };
const batch = (records = Uint8Array.of(1, 2), extra = {}) => ({
  records, highWatermark: 10n, lastStableOffset: 8n, logStartOffset: 0n, abortedTransactions: null, ...extra,
});
function fixture() {
  const calls = [];
  const log = {
    highWatermark: 10n, lastStableOffset: 8n, logStartOffset: 0n, localLogStartOffset: 0n, logEndOffset: 12n,
    validateOffsetAndEpoch: () => undefined,
    async fetch(...args) {calls.push(['fetch', ...args]); return batch();},
  };
  const manager = {
    clusterId: 'cluster', dataGeneration: 7,
    getTopicName: (id) => id === topicId ? 'orders' : undefined,
    getTopic: (name) => name === 'orders' ? [log] : undefined,
    getTopicPartitionMetadata: (name) => name === 'orders' ? [metadata] : [],
    fetchRemotePartition: async (...args) => {calls.push(['remote', ...args]); return undefined;},
    waitForDataAfter: async (...args) => {calls.push(['wait', ...args]);},
  };
  const context = {
    nodeId: () => 1, maxResponseBytes: () => 1024, clusterResourceName: 'cluster',
    clientQuotaManager: { recordConsumerBytes: (...args) => {calls.push(['quota', ...args]); return 4;} },
    brokerMetadata: () => [{ nodeId: 1, host: 'one', port: 1, rack: 'a' }, { nodeId: 2, host: 'two', port: 2, rack: 'b' }],
    replicaSelector: () => 'rack-aware', hasCurrentMetadataLeader: () => true, isAuthorized: () => true,
    canServePreferredReadReplica: () => true,
    requireLogManager: () => manager, fetchResponseDataBytesLimit: () => 1000, fetchResponseReservationBytes: () => 1024,
    recordFollowerFetch: async (...args) => {calls.push(['follower', ...args]);},
  };
  const quota = {
    throttleTimeMs: 0, awaitedWaitMs: 0,
    reserveResponseBytes: async (bytes) => {calls.push(['reserve', bytes]);},
    releaseResponseBytes: (bytes) => {calls.push(['release', bytes]);},
  };
  async function fetch(options = {}, version = 12, signal = new AbortController().signal) {
    const partition = { partitionIndex: 0, currentLeaderEpoch: 3, fetchOffset: 0n, maxBytes: 100, ...options.partition };
    const { partition: _partition, ...overrides } = options;
    const request = { maxWaitMs: 0, minBytes: 0, maxBytes: 1000, rackId: '',
      topics: [{ name: 'orders', topicId, partitions: [partition] }], ...overrides };
    const response = await fetchApiResponse(context, encodeFetchRequest(version, request), signal, version, 'user', 'host', 'client', quota);
    return response === null ? null : decodeFetchResponse(version, response);
  }
  return { calls, log, manager, context, quota, fetch };
}
const partition = (response) => response.topics[0].partitions[0];

test('fetch validates topic ownership, epochs, authorization and storage state', async () => {
  const f = fixture();
  const check = async (code, options, version) => assert.equal(partition(await f.fetch(options, version)).errorCode, code);
  await check(unknownTopicOrPartition, { topics: [{ name: 'missing', partitions: [{ partitionIndex: 0, fetchOffset: 0n, maxBytes: 1 }] }] });
  await check(unknownTopicId, { topics: [{ name: null, topicId: 'AgICAgICAgICAgICAgICAg', partitions: [
    { partitionIndex: 0, fetchOffset: 0n, maxBytes: 1 },
  ] }] }, 16);
  f.context.isAuthorized = () => false;
  await check(topicAuthorizationFailed);
  await check(topicAuthorizationFailed, { replicaId: 2 });
  f.context.isAuthorized = () => true;
  f.context.hasCurrentMetadataLeader = () => false;
  await check(notLeaderOrFollower);
  f.context.hasCurrentMetadataLeader = () => true;
  const fenced = partition(await f.fetch({ partition: { currentLeaderEpoch: 2 } }, 16));
  assert.equal(fenced.errorCode, fencedLeaderEpoch);
  assert.deepEqual(fenced.currentLeader, { leaderId: 1, leaderEpoch: 3 });
  await check(unknownLeaderEpoch, { partition: { currentLeaderEpoch: 4 } });
  metadata.leaderId = -1;
  try {await check(leaderNotAvailable);} finally {metadata.leaderId = 1;}
  metadata.replicas = [2];
  try {await check(notLeaderOrFollower);} finally {metadata.replicas = [1, 2];}
  const getTopic = f.manager.getTopic;
  f.manager.getTopic = () => undefined;
  try {
    await check(kafkaStorageError);
    await check(notLeaderOrFollower, {}, 5);
  } finally {f.manager.getTopic = getTopic;}
  await check(offsetOutOfRange, { partition: { fetchOffset: 13n } });
  f.log.logStartOffset = 2n;
  await check(offsetOutOfRange);
  f.log.logStartOffset = 0n;
  f.log.validateOffsetAndEpoch = () => ({ epoch: 2, endOffset: 4n });
  const diverging = partition(await f.fetch({ partition: { lastFetchedEpoch: 2 } }));
  assert.deepEqual(diverging.divergingEpoch, { epoch: 2, endOffset: 4n });
  f.log.validateOffsetAndEpoch = () => undefined;
  f.log.fetch = async () => {throw new Error('storage unavailable');};
  await check(kafkaStorageError);
  f.log.fetch = async () => batch(null, { oversizedBatch: true });
  await check(messageTooLarge);
});

test('fetch handles replica reads, rack selection, sessions and long polling', async () => {
  const f = fixture();
  const response = await f.fetch({ rackId: 'b' });
  assert.equal(partition(response).preferredReadReplica, 2);
  assert.equal(partition(response).records?.byteLength ?? 0, 0);
  assert.equal(f.calls.some(([kind]) => kind === 'fetch'), false);
  assert.equal(f.quota.throttleTimeMs, 4);
  const replica = await f.fetch({ replicaId: 2, replicaEpoch: 9n }, 16);
  assert.equal(partition(replica).errorCode, 0);
  assert.ok(f.calls.some(([kind, topic, index, id, epoch]) => kind === 'follower' && topic === 'orders' && index === 0 && id === 2 && epoch === 9n));
  assert.equal(partition(await f.fetch({ replicaId: 1 })).errorCode, notLeaderOrFollower);
  assert.equal((await f.fetch({ sessionId: 42 })).errorCode, fetchSessionIdNotFound);
  assert.equal((await f.fetch({ clusterId: 'other' })).errorCode, rebootstrapRequired);
  const controller = new AbortController();
  f.manager.waitForDataAfter = async (...args) => {f.calls.push(['wait', ...args]); controller.abort();};
  assert.equal(await f.fetch({ minBytes: 10, maxWaitMs: 1000 }, 12, controller.signal), null);
  assert.ok(f.calls.some(([kind]) => kind === 'release'));
  assert.ok(f.quota.awaitedWaitMs >= 0);
});

test('fetch combines remote and local batches and reports unavailable tiered data', async () => {
  const f = fixture();
  f.log.localLogStartOffset = 5n;
  assert.equal(partition(await f.fetch({ replicaId: 2 }, 14)).errorCode, offsetMovedToTieredStorage);
  assert.equal(partition(await f.fetch({ replicaId: 2 }, 12)).errorCode, offsetOutOfRange);
  assert.equal(partition(await f.fetch()).errorCode, kafkaStorageError);
  const txn = { producerId: 2n, firstOffset: 1n, markerOffset: 4n };
  f.manager.fetchRemotePartition = async () => batch(Uint8Array.of(3), { nextOffset: 5n, abortedTransactions: [txn] });
  f.log.fetch = async () => batch(Uint8Array.of(4), { abortedTransactions: [txn, { producerId: 1n, firstOffset: 0n, markerOffset: 3n }] });
  const combined = partition(await f.fetch({ isolationLevel: 1 }));
  assert.deepEqual(combined.records, Uint8Array.of(3, 4));
  assert.deepEqual(combined.abortedTransactions, [{ producerId: 1n, firstOffset: 0n }, { producerId: 2n, firstOffset: 1n }]);
  f.manager.fetchRemotePartition = async () => batch(Uint8Array.of(3), { nextOffset: 2n });
  assert.deepEqual(partition(await f.fetch()).records, Uint8Array.of(3));
  f.manager.fetchRemotePartition = async () => batch(Uint8Array.of(3), { nextOffset: 5n });
  f.log.fetch = async () => batch(null, { oversizedBatch: true });
  assert.equal(partition(await f.fetch()).errorCode, messageTooLarge);
});

test('fetch respects byte budgets, rack fallback and data arriving during a wait', async () => {
  const f = fixture();
  f.manager.getTopic = () => [f.log, f.log];
  f.manager.getTopicPartitionMetadata = () => [metadata, metadata];
  const response = await f.fetch({ maxBytes: 2, isolationLevel: 1, topics: [{ name: 'orders', partitions: [
    { partitionIndex: 0, fetchOffset: 0n, maxBytes: 100 }, { partitionIndex: 1, fetchOffset: 0n, maxBytes: 100 },
  ] }] });
  assert.deepEqual(response.topics[0].partitions[0].records, Uint8Array.of(1, 2));
  assert.deepEqual(response.topics[0].partitions[1].abortedTransactions, []);
  assert.equal(f.calls.filter(([kind]) => kind === 'fetch').length, 1);
  assert.equal(partition(await f.fetch({ rackId: 'a' })).preferredReadReplica, -1);
  assert.equal(partition(await f.fetch({ rackId: 'missing' })).preferredReadReplica, -1);
  f.context.replicaSelector = () => 'leader';
  assert.equal(partition(await f.fetch({ rackId: 'b' })).preferredReadReplica, -1);
  let ready = false;
  f.log.fetch = async () => batch(ready ? Uint8Array.of(1) : null);
  f.manager.waitForDataAfter = async (generation) => {assert.equal(generation, 7); ready = true;};
  const waited = await f.fetch({ minBytes: 1, maxWaitMs: 1000 });
  assert.deepEqual(partition(waited).records, Uint8Array.of(1));
  assert.ok(f.calls.some(([kind]) => kind === 'release'));
});

test('fetch serves local records without a preferred replica hint', async () => {
  const f = fixture();
  for (const version of [10, 11, 12, 16, 18]) {
    for (const rackId of ['', 'a', 'missing']) {
      const local = partition(await f.fetch({ rackId }, version));
      assert.equal(local.preferredReadReplica, -1);
      assert.deepEqual(local.records, Uint8Array.of(1, 2));
    }
  }

  const replication = partition(await f.fetch({ rackId: 'b', replicaId: 2 }, 16));
  assert.equal(replication.preferredReadReplica, -1);
  assert.deepEqual(replication.records, Uint8Array.of(1, 2));

  f.context.nodeId = () => 2;
  const follower = partition(await f.fetch({ rackId: 'b' }, 16));
  assert.equal(follower.preferredReadReplica, -1);
  assert.deepEqual(follower.records, Uint8Array.of(1, 2));
});

test('fetch returns follower redirects immediately alongside locally served partitions', async () => {
  const f = fixture();
  f.manager.getTopic = () => [f.log, f.log];
  f.manager.getTopicPartitionMetadata = () => [metadata, { ...metadata, isr: [1] }];
  f.manager.waitForDataAfter = async () => {throw new Error('A redirect must not wait for data');};
  const response = await f.fetch({ rackId: 'b', minBytes: 100, maxWaitMs: 5000, isolationLevel: 1,
    topics: [{ name: 'orders', partitions: [
      { partitionIndex: 0, fetchOffset: 0n, maxBytes: 100 },
      { partitionIndex: 1, fetchOffset: 0n, maxBytes: 100 },
    ] }] });
  const [redirect, local] = response.topics[0].partitions;
  assert.equal(redirect.preferredReadReplica, 2);
  assert.equal(redirect.records?.byteLength ?? 0, 0);
  assert.equal(redirect.abortedTransactions, null);
  assert.equal(local.preferredReadReplica, -1);
  assert.deepEqual(local.records, Uint8Array.of(1, 2));
  assert.equal(f.calls.filter(([kind]) => kind === 'fetch').length, 1);
});

test('fetch serves locally when no matching follower can serve the offset', async () => {
  const f = fixture();
  f.context.canServePreferredReadReplica = (topic, index, replica, offset) => {
    assert.deepEqual([topic, index, replica, offset], ['orders', 0, 2, 4n]);
    return false;
  };
  const local = partition(await f.fetch({ rackId: 'b', partition: { fetchOffset: 4n } }));
  assert.equal(local.preferredReadReplica, -1);
  assert.deepEqual(local.records, Uint8Array.of(1, 2));
});

test('preferred replicas require a current, active follower covering the requested offset', async (t) => {
  const registration = { brokerEpoch: 20n, fenced: false, inControlledShutdown: false };
  const manager = {
    getTopicId: () => topicId,
    getBrokerRegistration: () => registration,
    getTopicConfigValues: () => new Map(),
    notifyRecordsAppended: () => {},
  };
  const tracker = new KafkaReplicaProgressTracker({
    nodeId: 1, replicaLagTimeMaxMs: 1000, minInSyncReplicas: 1,
  });
  t.mock.method(tracker, 'refreshInSyncReplicas', async () => {});
  const log = { logEndOffset: 10n, highWatermark: 7n };
  const canServe = (offset, state = metadata) =>
    tracker.canServePreferredReadReplica('orders', 0, 2, offset, state, manager);
  assert.equal(canServe(4n), false);
  await tracker.recordFollowerFetch('orders', 0, 2, 20n, 7n, 3n, metadata, log, manager);
  assert.equal(canServe(3n), true);
  assert.equal(canServe(7n), true);
  assert.equal(canServe(2n), false);
  assert.equal(canServe(8n), false);
  assert.equal(canServe(4n, { ...metadata, leaderEpoch: 4 }), false);
  assert.equal(canServe(4n, { ...metadata, isr: [1] }), false);
  registration.fenced = true;
  assert.equal(canServe(4n), false);
  registration.fenced = false;
  registration.inControlledShutdown = true;
  assert.equal(canServe(4n), false);
  registration.inControlledShutdown = false;
  registration.brokerEpoch = 21n;
  assert.equal(canServe(4n), false);
  registration.brokerEpoch = 20n;
  tracker.replicaFetchContactTimes.get(tracker.partitionKey('orders', 0, manager)).set(2, Date.now() - 1001);
  assert.equal(canServe(4n), false);
});
