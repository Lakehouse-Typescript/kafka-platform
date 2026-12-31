import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaConsumer as KafkaConsumerImplementation } from '../dist/client/kafka-consumer.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import {
  decodeHeartbeatRequest,
  decodeJoinGroupResponse,
  decodeJoinGroupRequest,
  decodeSyncGroupRequest,
  encodeSyncGroupResponse,
  encodeConsumerAssignmentV0,
  encodeConsumerSubscriptionV0,
  encodeHeartbeatResponse,
  encodeJoinGroupResponse,encodeLeaveGroupResponse
} from '../dist/protocol/consumer.js';
import {
  encodeFindCoordinatorResponseV0,
  encodeJoinGroupResponseV1,
  encodeSyncGroupResponseV0,
} from '../dist/broker/protocol.js';
import { crc32c } from '../dist/protocol/crc32c.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';
import {
  decodeOffsetCommitRequest,
  decodeOffsetFetchRequest,
  encodeOffsetCommitResponse,
  encodeOffsetFetchResponse,
} from '../dist/protocol/offset.js';
import { decodeFetchRequest, encodeFetchResponse } from '../dist/protocol/fetch.js';
import { decodeListOffsetsRequest, encodeListOffsetsResponse } from '../dist/protocol/list-offsets.js';
import {
  decodeConsumerGroupHeartbeatRequest,
  encodeConsumerGroupHeartbeatResponse,
} from '../dist/protocol/consumer-group.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const broker = { nodeId: 1, host: 'broker-a', port: 9092 };


test('concurrent consumer closes wait for the same result', async () => {
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const consumer = new KafkaConsumer({ async connect() {} }, { groupId: 'close-race' });
  consumer.pollQueue = gate;
  const failure = new Error('leave failed');
  let leaves = 0;
  consumer.leaveGroup = async () => { leaves += 1; throw failure; };
  const first = consumer.close();
  let secondSettled = false;
  const second = consumer.close().finally(() => { secondSettled = true; });
  const results = Promise.allSettled([first, second]);
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(secondSettled, false);
  } finally {
    release();
  }
  const outcomes = await results;
  assert.deepEqual(outcomes.map(({ status }) => status), ['rejected', 'rejected']);
  assert.equal(outcomes[0].reason, failure);
  assert.equal(outcomes[1].reason, failure);
  assert.equal(leaves, 1);
  await consumer.close();
});

test('a timed-out consumer close releases connections only once', async () => {
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  let releases = 0;
  const consumer = new KafkaConsumer({
    async connect() {},
    releaseConsumerConnections() { releases += 1; },
  }, { groupId: 'close-timeout' });
  consumer.pollQueue = gate;
  try {
    await consumer.close({ timeoutMs: 0 });
    assert.equal(releases, 1);
  } finally {
    release();
  }
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(releases, 1);
});

class KafkaConsumer extends KafkaConsumerImplementation {
  constructor(client, ...args) {
    client.registerBuiltinTelemetryMetric ??= () => () => {};
    client.connectWithRole ??= (...connectArgs) => client.connect?.(...connectArgs);
    client.getMetadataRefreshIntervalMs ??= () => 0;
    client.observeConsumerRebalanceLatency ??= () => {};
    super(client, ...args);
  }
}

function metadata(partitionCount = 3) {
  return {
    brokers: [broker],
    clusterId: 'cluster-a',
    topics: [{
      errorCode: 0,
      name: 'orders',
      topicId,
      partitions: Array.from({ length: partitionCount }, (_, partitionIndex) => ({
        errorCode: 0,
        partitionIndex,
        leaderId: broker.nodeId,
        leaderEpoch: 5,
        replicas: [broker.nodeId],
        inSyncReplicas: [broker.nodeId],
      })),
    }],
  };
}

function makeConsumer({
  assignedPartitions = [0, 1],
  partitionCount = 3,
  requireMemberId = false,
  coordinatorErrors = 0,
  groupInstanceId,
  autoCommitIntervalMs,
  enableAutoCommit,
  rebalanceListener,
} = {}) {
  const requests = [];
  const metadataValue = metadata(partitionCount);
  let joinAttempts = 0;
  const client = {
    metadataSnapshot: metadataValue,
    async connect() {},
    async fetchMetadata() { return metadataValue; },
    async requestBootstrapBroker(apiKey, versions, body) {
      requests.push({ apiKey, versions, body, kind: 'bootstrap' });
      assert.equal(apiKey, 10);
      return { body: encodeFindCoordinatorResponseV0(broker, 0) };
    },
    async requestBroker(coordinator, apiKey, versions, body) {
      requests.push({ apiKey, versions, body, kind: 'broker' });
      if (apiKey === 14) {
        const sync = decodeSyncGroupRequest(0, body);
        assert.deepEqual(sync.assignments.map(({ memberId }) => memberId), ['member-a', 'member-b']);
        const assignment = sync.assignments.find(({ memberId }) => memberId === 'member-a')?.assignment;
        return { body: encodeSyncGroupResponseV0(0, assignment ?? new Uint8Array()) };
      }
      throw new Error(`Unexpected broker API key ${apiKey}`);
    },
    async requestBrokerWithVersion(coordinator, apiKey, versions, bodyForVersion) {
      let apiVersion = 4;
      if ([11, 12, 14].includes(apiKey)) {
        apiVersion = versions.maximum;
      } else if (apiKey === 9 || apiKey === 2) {
        apiVersion = 1;
      } else if (apiKey === 8) {
        apiVersion = groupInstanceId ? versions.maximum : 2;
      } else if (apiKey === 13) {
        apiVersion = 0;
      }
      const body = bodyForVersion(apiVersion);
      requests.push({ apiKey, apiVersion, versions, body, kind: 'versioned' });
      if (apiKey === 11) {
        const join = decodeJoinGroupRequest(apiVersion, body);
        assert.equal(join.groupId, 'group-a');
        joinAttempts += 1;
        if (coordinatorErrors > 0) {
          coordinatorErrors -= 1;
          return { apiVersion, response: { body: encodeJoinGroupResponse(apiVersion, {
            errorCode: 16,
            generationId: -1,
            protocolName: null,
            leader: '',
            memberId: '',
            members: [],
          }) } };
        }
        if (requireMemberId && joinAttempts === 1) {
          assert.equal(join.memberId, '');
          return { apiVersion, response: { body: encodeJoinGroupResponse(apiVersion, {
            errorCode: 79,
            generationId: -1,
            protocolName: null,
            leader: '',
            memberId: 'member-a',
            members: [],
          }) } };
        }
        if (requireMemberId) {
          assert.equal(join.memberId, 'member-a');
        }
        const memberMetadata = encodeConsumerSubscriptionV0(['orders']);
        return { apiVersion, response: { body: encodeJoinGroupResponse(apiVersion, {
          errorCode: 0,
          generationId: 4,
          protocolName: 'range',
          leader: 'member-a',
          memberId: 'member-a',
          members: [
            { memberId: 'member-a', metadata: memberMetadata },
            { memberId: 'member-b', metadata: memberMetadata },
          ],
        }) } };
      }
      if (apiKey === 14) {
        const sync = decodeSyncGroupRequest(apiVersion, body);
        assert.equal(sync.groupInstanceId, groupInstanceId);
        const assignment = sync.assignments.find(({ memberId }) => memberId === 'member-a')?.assignment;
        return { apiVersion, response: { body: encodeSyncGroupResponse(apiVersion, {
          throttleTimeMs: 0,
          errorCode: 0,
          protocolType: null,
          protocolName: null,
          assignment: assignment ?? new Uint8Array(),
        }) } };
      }
      if (apiKey === 9) {
        const fetch = decodeOffsetFetchRequest(apiVersion, body);
        const topics = (fetch.topics ?? []).map(({ name, partitions }) => ({
          name,
          partitions: partitions.map((partitionIndex) => ({
            partitionIndex, committedOffset: -1n, committedLeaderEpoch: -1, metadata: null, errorCode: 0,
          })),
        }));
        return { apiVersion, response: { body: encodeOffsetFetchResponse(apiVersion, topics) } };
      }
      if (apiKey === 2) {
        return { apiVersion, response: { body: encodeListOffsetsResponse(1, {
          throttleTimeMs: 0,
          topics: [{ name: 'orders', partitions: assignedPartitions.map((partitionIndex) => ({
            partitionIndex, errorCode: 0, timestamp: 10n, offset: 10n,
          })) }],
        }) } };
      }
      if (apiKey === 1) {
        const topics = assignedPartitions.length === 0 ? [] : [{
          name: 'orders',
          partitions: assignedPartitions.map((partitionIndex) => ({
            partitionIndex,
            errorCode: 0,
            highWatermark: 11n,
            lastStableOffset: 11n,
            abortedTransactions: null,
            records: encodeRecordBatch([{ key: `key-${partitionIndex}`, value: `value-${partitionIndex}` }], 4096, {
              partitionLeaderEpoch: 5,
              baseOffset: 10n,
              baseTimestamp: 100,
            }),
          })),
        }];
        return { apiVersion, response: { body: encodeFetchResponse(4, topics) } };
      }
      if (apiKey === 8) {
        const commit = decodeOffsetCommitRequest(apiVersion, body);
        const topics = commit.topics.map((topic) => ({
          ...(topic.topicId === undefined ? { name: topic.name } : { topicId: topic.topicId }),
          partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: 0 })),
        }));
        return { apiVersion, response: { body: encodeOffsetCommitResponse(apiVersion, topics) } };
      }
      if (apiKey === 12) {
        return { apiVersion, response: { body: encodeHeartbeatResponse(apiVersion, {
          throttleTimeMs: 0,
          errorCode: 0,
        }) } };
      }
      if (apiKey === 13) {return { apiVersion, response: { body: encodeLeaveGroupResponse(0, { errorCode: 0 }) } };}
      throw new Error(`Unexpected versioned broker API key ${apiKey}`);
    },
  };
  const consumer = new KafkaConsumer(client, {
    groupId: 'group-a',
    ...(groupInstanceId === undefined ? {} : { groupInstanceId }),
    ...(autoCommitIntervalMs === undefined ? {} : { autoCommitIntervalMs }),
    ...(enableAutoCommit === undefined ? {} : { enableAutoCommit }),
    ...(rebalanceListener === undefined ? {} : { rebalanceListener }),
    autoOffsetReset: 'earliest',
    fetchMaxWaitMs: 0,
  });
  return { consumer, requests, client };
}

function makeAssignedConsumer({
  fetchResponse = () => encodeFetchResponse(16, []),
  resetOffset = 3n,
  isolationLevel = 'read_uncommitted',
  metadataValue = metadata(1),
  groupProtocol,
  fetchRetryTimeoutMs,
  enableAutoCommit,
} = {}) {
  const requests = [];
  let fetchCount = 0;
  let metadataFetchCount = 0;
  const client = {
    metadataSnapshot: metadataValue,
    async fetchMetadata() {
      metadataFetchCount += 1;
      return metadataValue;
    },
    async requestBrokerWithVersion(coordinator, apiKey, versions, bodyForVersion) {
      const apiVersion = apiKey === 2 ? 1 : 16;
      const body = bodyForVersion(apiVersion);
      requests.push({ coordinator, apiKey, apiVersion, versions, body });
      if (apiKey === 1) {
        fetchCount += 1;
        return { apiVersion, response: { body: fetchResponse({ fetchCount, requestBody: body }) } };
      }
      if (apiKey === 2) {
        return { apiVersion, response: { body: encodeListOffsetsResponse(1, {
          throttleTimeMs: 0,
          topics: [{ name: 'orders', partitions: [{
            partitionIndex: 0, errorCode: 0, timestamp: 0n, offset: resetOffset,
          }] }],
        }) } };
      }
      throw new Error(`Unexpected API key ${apiKey}`);
    },
  };
  const consumer = new KafkaConsumer(client, {
    groupId: 'group-a', groupProtocol, isolationLevel, autoOffsetReset: 'earliest', fetchRetryTimeoutMs, enableAutoCommit,
  });
  consumer.currentCoordinator = broker;
  consumer.currentAssignment = [{ topic: 'orders', partition: 0 }];
  consumer.assignmentRevision = 1;
  consumer.needsRejoin = false;
  consumer.positions.set('orders\u00000', 0n);
  return { consumer, requests, client, metadataFetchCount: () => metadataFetchCount };
}

test('consumer routes and reads partitions from out-of-order metadata and responses', async (t) => {
  const metadataValue = metadata(4);
  metadataValue.topics[0].partitions.reverse();
  const { consumer, requests } = makeAssignedConsumer({
    metadataValue,
    fetchResponse: () => encodeFetchResponse(16, [{
      topicId,
      partitions: [3, 1].map((partitionIndex) => ({
        partitionIndex,
        errorCode: 0,
        highWatermark: 1n,
        lastStableOffset: 1n,
        abortedTransactions: null,
        records: encodeRecordBatch([{ value: `partition-${partitionIndex}` }], 1024, {
          partitionLeaderEpoch: 5, baseOffset: 0n, baseTimestamp: 1,
        }),
      })),
    }]),
  });
  t.after(() => consumer.close({ timeoutMs: 0 }));
  consumer.currentAssignment = [3, 1].map((partition) => ({ topic: 'orders', partition }));
  consumer.positions.set('orders\u00003', 0n);
  consumer.positions.set('orders\u00001', 0n);
  const batch = await consumer.fetchAssignedPartitionsWithCurrentMetadata();
  assert.equal(requests.filter(({ apiKey }) => apiKey === 1).length, 1);
  consumer.bufferFetchedPartitions(batch);
  assert.deepEqual(consumer.collectPolledRecords().map(({ partition, offset, value }) => [partition, offset, Buffer.from(value).toString()]), [
    [1, 0n, 'partition-1'], [3, 0n, 'partition-3'],
  ]);
  assert.equal(batch.nextOffsets.get('orders\u00001'), 1n);
  assert.equal(batch.nextOffsets.get('orders\u00003'), 1n);
});

test('consumer applies seek revisions per partition and orders offsets before splitting polls', async (t) => {
  const { consumer } = makeAssignedConsumer();
  t.after(() => consumer.close({ timeoutMs: 0 }));
  const first = 'orders\u00000';
  const second = 'orders\u00001';
  consumer.currentAssignment.push({ topic: 'orders', partition: 1 });
  consumer.maxPollRecords = 1;
  const revisions = new Map([[first, 0], [second, 0]]);
  const result = {
    recordsByPartition: new Map(), nextOffsets: new Map(), nextLeaderEpochs: new Map(), resetPartitions: [],
  };
  const records = encodeRecordBatch([{ value: null }, { value: null }], 1024, { baseTimestamp: 1 });
  // Reverse the offset deltas in the two six-byte record bodies.
  const firstOffsetDelta = 61 + 3;
  const secondOffsetDelta = firstOffsetDelta + 7;
  records[firstOffsetDelta] = 2;
  records[secondOffsetDelta] = 0;
  new DataView(records.buffer, records.byteOffset).setUint32(17, crc32c(records.subarray(21)));
  for (const partition of [0, 1]) {
    consumer.collectPartitionFetchRecords({ topic: 'orders', partition, fetchOffset: 0n }, records, {}, result);
  }
  consumer.seekRevisions.set(second, 1);
  const applied = await consumer.applyBrokerFetchResults([result], revisions, 1);
  assert.deepEqual([...applied.recordsByPartition.keys()], [first]);
  assert.deepEqual([...applied.nextOffsets.keys()], [first]);
  assert.deepEqual([...applied.nextLeaderEpochs.keys()], [first]);
  consumer.bufferFetchedPartitions({ ...applied, assignmentRevision: 1, seekRevisionsAtFetch: revisions });
  assert.deepEqual(consumer.collectPolledRecords().map(({ offset }) => offset), [0n]);
  assert.deepEqual(consumer.collectPolledRecords().map(({ offset }) => offset), [1n]);
  assert.equal(consumer.positions.get(first), 2n);
  assert.equal(consumer.positions.has(second), false);
});

test('consumer merges large leader fetches after a replica returns an out-of-range offset', async (t) => {
  const metadataValue = metadata(1);
  const { consumer } = makeAssignedConsumer({
    metadataValue,
    fetchResponse: () => encodeFetchResponse(16, [{
      topicId,
      partitions: [{
        partitionIndex: 0, errorCode: 1, highWatermark: 0n, lastStableOffset: 0n,
        abortedTransactions: null, records: null,
      }],
    }]),
  });
  t.after(() => consumer.close({ timeoutMs: 0 }));
  const record = {
    topic: 'orders', partition: 0, offset: 0n, leaderEpoch: 5,
    timestamp: 0n, key: null, value: null, headers: [],
  };
  const records = Array(150_000).fill(record);
  const fetch = consumer.fetchPartitionsFromBroker.bind(consumer);
  consumer.fetchPartitionsFromBroker = (target, ...args) => target.nodeId === broker.nodeId
    ? Promise.resolve({
      recordsByPartition: new Map([['orders\u00000', records]]), nextOffsets: new Map([['orders\u00000', 150_000n]]),
      nextLeaderEpochs: new Map(), resetPartitions: [],
    })
    : fetch(target, ...args);
  const result = await fetch(
    { nodeId: 2, host: 'replica', port: 9092 },
    [{ topic: 'orders', partition: 0, fetchOffset: 0n, currentLeaderId: 1,
      currentLeaderEpoch: 5, lastFetchedEpoch: -1 }],
    metadataValue,
    new Map([['orders', metadataValue.topics[0]]]),
    new Map([['orders\u00000', 0]]),
    1,
  );
  assert.equal(result.recordsByPartition.get('orders\u00000'), records);
  assert.equal(result.nextOffsets.get('orders\u00000'), 150_000n);
});

test('consumer combines leader retry results for divergent and out-of-range partitions', async (t) => {
  const metadataValue = metadata(3);
  const replica = {nodeId: 2, host: 'replica', port: 9092};
  metadataValue.brokers.push(replica);
  const {consumer, client} = makeAssignedConsumer({metadataValue});
  t.after(() => consumer.close({timeoutMs: 0}));
  const brokers = [];
  client.requestBrokerWithVersion = async (target, apiKey) => {
    assert.equal(apiKey, 1);
    brokers.push(target.nodeId);
    const partitions = [0, 1, 2].map((partitionIndex) => ({
      partitionIndex, errorCode: target.nodeId === 2 || partitionIndex === 1 ? 1 : 0,
      highWatermark: 3n, lastStableOffset: 3n, abortedTransactions: null, records: null,
      ...(target.nodeId === 1 && partitionIndex === 0 ? {divergingEpoch: {epoch: 4, endOffset: 2n}} : {}),
      ...(target.nodeId === 1 && partitionIndex === 2 ? {records: encodeRecordBatch([{value: 'visible'}], 4096,
        {baseOffset: 0n, partitionLeaderEpoch: 5, baseTimestamp: 1})} : {}),
    }));
    return {apiVersion: 16, response: {body: encodeFetchResponse(16, [{topicId, partitions}])}};
  };
  const requested = [0, 1, 2].map((partition) => ({topic: 'orders', partition, fetchOffset: 0n,
    currentLeaderId: 1, currentLeaderEpoch: 5, lastFetchedEpoch: -1}));
  const revisions = new Map(requested.map(({partition}) => [`orders\u0000${partition}`, 0]));
  for (const key of revisions.keys()) {consumer.preferredReadReplicas.set(key, {nodeId: 2, expiresAt: Infinity});}
  const result = await consumer.fetchPartitionsFromBroker(replica, requested, metadataValue,
    new Map([['orders', metadataValue.topics[0]]]), revisions, 1);
  assert.deepEqual(brokers, [2, 1]);
  assert.deepEqual(result.resetPartitions, [{topic: 'orders', partition: 1}]);
  assert.equal(result.nextOffsets.get('orders\u00000'), 2n);
  assert.equal(result.nextLeaderEpochs.get('orders\u00000'), 4);
  const records = result.recordsByPartition.get('orders\u00002');
  assert.deepEqual(records.map(({partition, value}) => [partition, Buffer.from(value).toString()]), [[2, 'visible']]);
  assert.equal(consumer.preferredReadReplicas.size, 0);
});

test('broker waits only when there are no deliverable buffered records', async (t) => {
  const metadataValue = metadata(2);
  const { consumer, requests } = makeAssignedConsumer({
    metadataValue,
    fetchResponse: () => encodeFetchResponse(16, [{ topicId, partitions: [{
      partitionIndex: 0, errorCode: 0, highWatermark: 0n, lastStableOffset: 0n,
      abortedTransactions: null, records: null,
    }] }]),
  });
  t.after(() => consumer.close({ timeoutMs: 0 }));
  const key = 'orders\u00001';
  consumer.currentAssignment.push({ topic: 'orders', partition: 1 });
  const wait = async () => {
    await consumer.fetchPartitionsFromBroker(broker, [{
      topic: 'orders', partition: 0, fetchOffset: 0n, currentLeaderId: 1,
      currentLeaderEpoch: 5, lastFetchedEpoch: -1,
    }], metadataValue, new Map([['orders', metadataValue.topics[0]]]), new Map(), 1);
    return decodeFetchRequest(16, requests.at(-1).body).maxWaitMs;
  };
  const idle = await wait();
  assert.ok(idle > 0);
  const buffer = { records: [{ offset: 0n }], nextRecordIndex: 0 };
  consumer.pendingPartitionFetches.set(key, buffer);
  assert.equal(await wait(), 0);
  consumer.pausedPartitions.add(key);
  assert.equal(await wait(), idle);
  consumer.pausedPartitions.clear();
  buffer.nextRecordIndex++;
  assert.equal(await wait(), idle);
});

test('polling rotates across uneven and paused partition buffers', async (t) => {
  const { consumer } = makeAssignedConsumer();
  t.after(() => consumer.close({ timeoutMs: 0 }));
  consumer.maxPollRecords = 4;
  const key = (partition) => `orders\u0000${partition}`;
  for (const [partition, count] of [4, 1, 2, 3].entries()) {
    consumer.pendingPartitionFetches.set(key(partition), {
      records: Array.from({ length: count }, (_, offset) => ({
        topic: 'orders', partition, offset: BigInt(offset), leaderEpoch: 5,
        timestamp: 0n, key: null, value: null, headers: [],
      })),
      nextRecordIndex: 0,
      nextOffset: BigInt(count), nextLeaderEpoch: 5, assignmentRevision: 1, seekRevision: 0,
    });
  }
  consumer.pausedPartitions.add(key(3));
  const offsets = () => consumer.collectPolledRecords().map(({ partition, offset }) => [partition, offset]);
  assert.deepEqual(offsets(), [[0, 0n], [0, 1n], [1, 0n], [2, 0n]]);
  assert.deepEqual(offsets(), [[0, 2n], [0, 3n], [2, 1n]]);
  assert.equal(consumer.positions.get(key(0)), 4n);
  assert.equal(consumer.positions.get(key(2)), 2n);
  consumer.pausedPartitions.delete(key(3));
  assert.deepEqual(offsets(), [[3, 0n], [3, 1n], [3, 2n]]);
  assert.equal(consumer.pendingPartitionFetches.size, 0);
});

test('fetch buffers discard obsolete results and retain offsets from returned records', async (t) => {
  const { consumer } = makeAssignedConsumer();
  t.after(() => consumer.close({ timeoutMs: 0 }));
  const first = 'orders\u00000';
  const second = 'orders\u00001';
  const record = { topic: 'orders', partition: 0, offset: 5n, leaderEpoch: 7,
    timestamp: 0n, key: null, value: null, headers: [] };
  const batch = {
    recordsByPartition: new Map([[first, [record]], [second, [{ ...record, partition: 1 }]]]),
    nextOffsets: new Map(), nextLeaderEpochs: new Map(),
    assignmentRevision: 1, seekRevisionsAtFetch: new Map([[first, 0], [second, 0]]), resetPartitions: [],
  };
  consumer.bufferFetchedPartitions({ ...batch, assignmentRevision: 0 });
  assert.equal(consumer.pendingPartitionFetches.size, 0);
  consumer.bufferFetchedPartitions(batch);
  assert.deepEqual([...consumer.pendingPartitionFetches.keys()], [first]);
  consumer.bufferFetchedPartitions({ ...batch, recordsByPartition: new Map([[first, [{ ...record, offset: 99n }]]]) });
  assert.deepEqual(consumer.collectPolledRecords(), [record]);
  assert.equal(consumer.positions.get(first), 6n);
  assert.equal(consumer.positionLeaderEpochs.get(first), 7);

  consumer.bufferFetchedPartitions({ ...batch, recordsByPartition: new Map([[first, [record]]]) });
  consumer.seekRevisions.set(first, 1);
  consumer.preferredReadReplicas.set(second, { nodeId: 2, expiresAt: Infinity });
  consumer.discardStalePartitionFetches();
  assert.equal(consumer.pendingPartitionFetches.size, 0);
  assert.equal(consumer.preferredReadReplicas.has(second), false);
  consumer.bufferFetchedPartitions(batch);
  assert.equal(consumer.pendingPartitionFetches.size, 0);
});

test('small polls release consumed records and preserve offsets through compaction', async (t) => {
  const { consumer } = makeAssignedConsumer();
  t.after(() => consumer.close({ timeoutMs: 0 }));
  consumer.maxPollRecords = 1;
  const key = 'orders\u00000';
  const count = 4097;
  const records = Array.from({ length: count }, (_, index) => ({
    topic: 'orders', partition: 0, offset: BigInt(index * 2), leaderEpoch: 5,
    timestamp: 0n, key: null, value: null, headers: [],
  }));
  const buffered = {
    records, nextRecordIndex: 0, nextOffset: BigInt(count * 2 + 1), nextLeaderEpoch: 9,
    assignmentRevision: 1, seekRevision: 0,
  };
  consumer.pendingPartitionFetches.set(key, buffered);

  assert.equal(consumer.collectPolledRecords()[0].offset, 0n);
  assert.equal(records[0], undefined);
  assert.equal(buffered.records, records);
  assert.equal(consumer.positions.get(key), 1n);
  consumer.pausedPartitions.add(key);
  assert.deepEqual(consumer.collectPolledRecords(), []);
  assert.equal(consumer.positions.get(key), 1n);
  consumer.pausedPartitions.delete(key);

  for (let index = 1; index < count; index += 1) {
    const [record] = consumer.collectPolledRecords();
    assert.equal(record.offset, BigInt(index * 2));
    if (index < count - 1) {
      assert.equal(consumer.positions.get(key), BigInt(index * 2 + 1));
    }
    if (index === 2048) {
      assert.notEqual(buffered.records, records);
    }
  }
  assert.equal(consumer.positions.get(key), BigInt(count * 2 + 1));
  assert.equal(consumer.positionLeaderEpochs.get(key), 9);
  assert.equal(consumer.pendingPartitionFetches.size, 0);
});

function makePositionLoader({
  responses,
  metadataValue = metadata(1),
  groupProtocol = 'classic',
  onMetadataFetch,
  onOffsetFetch,
} = {}) {
  const requests = [];
  let metadataFetchCount = 0;
  let offsetFetchCount = 0;
  let consumer;
  const client = {
    metadataSnapshot: metadataValue,
    async fetchMetadata() {
      metadataFetchCount += 1;
      onMetadataFetch?.(consumer);
      return metadataValue;
    },
    async requestBootstrapBroker(apiKey) {
      assert.equal(apiKey, 10);
      return { body: encodeFindCoordinatorResponseV0(broker, 0) };
    },
    async requestBrokerWithVersion(coordinator, apiKey, versions, bodyForVersion) {
      assert.equal(apiKey, 9);
      const apiVersion = versions.maximum;
      const body = bodyForVersion(apiVersion);
      requests.push({ coordinator, apiVersion, body });
      onOffsetFetch?.(consumer, offsetFetchCount);
      const response = responses[offsetFetchCount];
      offsetFetchCount += 1;
      assert.ok(response, `missing OffsetFetch response ${offsetFetchCount}`);
      return { apiVersion, response: { body: response } };
    },
  };
  consumer = new KafkaConsumer(client, { groupId: 'group-a', groupProtocol, enableAutoCommit: false });
  consumer.currentCoordinator = broker;
  consumer.currentAssignment = [{ topic: 'orders', partition: 0 }];
  consumer.assignmentRevision = 1;
  return {
    consumer,
    requests,
    metadataFetchCount: () => metadataFetchCount,
    offsetFetchCount: () => offsetFetchCount,
  };
}

function offsetFetchGroupResponse(topics, errorCode = 0, groupId = 'group-a') {
  return encodeOffsetFetchResponse(10, [], 0, 0, [{ groupId, topics, errorCode }]);
}

test('position loading discards coordinator and stable-offset results after reassignment', async () => {
  const discovering = makePositionLoader();
  discovering.consumer.currentCoordinator = undefined;
  discovering.consumer.findCoordinator = async () => {
    discovering.consumer.assignmentRevision += 1;
    return broker;
  };
  await discovering.consumer.loadPositions();
  assert.equal(discovering.consumer.currentCoordinator, undefined);
  assert.equal(discovering.offsetFetchCount(), 0);

  const unstable = makePositionLoader({ responses: [offsetFetchGroupResponse([{
    topicId, partitions: [{ partitionIndex: 0, committedOffset: 3n, committedLeaderEpoch: 4,
      metadata: null, errorCode: 88 }],
  }])] });
  unstable.consumer.waitForStableOffsetRetry = async () => {
    unstable.consumer.assignmentRevision += 1;
    return true;
  };
  await unstable.consumer.loadPositions();
  assert.equal(unstable.offsetFetchCount(), 1);
  assert.equal(unstable.consumer.positions.size, 0);
});

test('consumer validates options, subscription changes, poll state, and closure', async () => {
  const client = { async connect() {} };
  assert.throws(() => new KafkaConsumer(client, { groupId: '' }), /group ID must not be blank/);
  for (const [option, value] of [
    ['sessionTimeoutMs', 0], ['rebalanceTimeoutMs', -1], ['heartbeatIntervalMs', 45_000],
    ['fetchMaxWaitMs', -1], ['fetchMinBytes', -1], ['fetchMaxBytes', -1], ['partitionFetchMaxBytes', -1],
    ['autoCommitIntervalMs', -1],
  ]) {
    assert.throws(() => new KafkaConsumer(client, { groupId: 'g', [option]: value }));
  }
  assert.throws(() => new KafkaConsumer(client, { groupId: 'g', groupInstanceId: '' }), /must not be empty/);
  assert.throws(() => new KafkaConsumer(client, { groupId: 'g', rackId: '' }), /must not be empty/);
  assert.throws(() => new KafkaConsumer(client, { groupId: 'g', groupRemoteAssignor: '' }), /must not be empty/);
  assert.throws(() => new KafkaConsumer(client, { groupId: 'g', autoOffsetReset: 'smallest' }), /autoOffsetReset/);
  assert.throws(() => new KafkaConsumer(client, { groupId: 'g', isolationLevel: 'serializable' }), /isolationLevel/);
  assert.doesNotThrow(() => new KafkaConsumer(client, { groupId: 'g', groupInstanceId: 'instance' }));
  assert.doesNotThrow(() => new KafkaConsumer(client, { groupId: 'g', rackId: 'rack' }));

  const consumer = new KafkaConsumer(client, { groupId: 'g' });
  consumer.subscribe(['orders']);
  await consumer.subscribe([]);
  assert.deepEqual(consumer.subscription(), []);
  assert.throws(() => consumer.subscribe(['orders', '']), /must not be blank/);
  assert.doesNotThrow(() => consumer.subscribePattern('orders'));
  consumer.subscribe(['orders', 'orders']);
  assert.deepEqual(consumer.assignment, []);
  await assert.rejects(consumer.commit(), /Join a Kafka consumer group/);
  await consumer.close();
  await consumer.close();
  assert.throws(() => consumer.subscribe(['orders']), KafkaTransportError);
  assert.throws(() => consumer.poll(), KafkaTransportError);

  const unconfigured = new KafkaConsumer(client, { groupId: 'g' });
  await assert.rejects(unconfigured.poll(), /Subscribe to Kafka topics/);
  await unconfigured.close();
});

test('consumer records iterator yields records and respects abort without dropping a received batch', async () => {
  const { consumer } = makeConsumer({ assignedPartitions: [0], partitionCount: 1 });
  consumer.subscribe(['orders']);
  const iterator = consumer[Symbol.asyncIterator]();
  try {
    const next = await iterator.next();
    assert.equal(next.done, false);
    assert.equal(next.value.topic, 'orders');
    assert.equal(next.value.partition, 0);
    assert.equal(Buffer.from(next.value.key ?? []).toString('utf8'), 'key-0');
    await iterator.return();
  } finally {
    await consumer.close();
  }

  const assigned = makeAssignedConsumer();
  assigned.client.connect = async () => {};
  assigned.consumer.subscribe(['orders']);
  assigned.consumer.needsRejoin = false;
  let resolveFetchStarted;
  const fetchStarted = new Promise((resolve) => { resolveFetchStarted = resolve; });
  assigned.client.requestBrokerWithVersion = async (_broker, apiKey, _versions, _bodyForVersion, options) => {
    assert.equal(apiKey, 1);
    assert.ok(options.signal instanceof AbortSignal);
    resolveFetchStarted();
    return new Promise((_resolve, reject) => {
      options.signal.addEventListener('abort', () => reject(options.signal.reason), { once: true });
    });
  };
  const controller = new AbortController();
  const abortedIterator = assigned.consumer.records({ signal: controller.signal });
  const pendingRecord = abortedIterator.next();
  await fetchStarted;
  controller.abort();
  await assert.rejects(pendingRecord, (cause) => cause?.name === 'AbortError');
  await abortedIterator.return();

  const delivered = makeAssignedConsumer();
  delivered.client.connect = async () => {};
  delivered.consumer.subscribe(['orders']);
  delivered.consumer.needsRejoin = false;
  const lateController = new AbortController();
  const fetchBody = encodeFetchResponse(16, [{ topicId, partitions: [{
    partitionIndex: 0,
    errorCode: 0,
    highWatermark: 1n,
    lastStableOffset: 1n,
    abortedTransactions: null,
    records: encodeRecordBatch([{ key: 'kept', value: 'delivered' }], 1024, {
      partitionLeaderEpoch: 5,
      baseOffset: 0n,
      baseTimestamp: 1,
    }),
  }] }]);
  delivered.client.requestBrokerWithVersion = async (_broker, apiKey) => {
    assert.equal(apiKey, 1);
    return new Promise((resolve) => {
      queueMicrotask(() => {
        resolve({ apiVersion: 16, response: { body: fetchBody } });
        queueMicrotask(() => lateController.abort());
      });
    });
  };
  const deliveredIterator = delivered.consumer.records({ signal: lateController.signal });
  const deliveredRecord = await deliveredIterator.next();
  assert.equal(deliveredRecord.done, false);
  assert.equal(Buffer.from(deliveredRecord.value.key ?? []).toString('utf8'), 'kept');
  assert.equal(delivered.consumer.positions.get('orders\u00000'), 1n);
  await assert.rejects(deliveredIterator.next(), (cause) => cause?.name === 'AbortError');
});

test('consumer uses automatic offset commits after the configured interval', async () => {
  const { consumer, requests } = makeConsumer({
    assignedPartitions: [0, 1],
    autoCommitIntervalMs: 60_000,
  });
  assert.equal(consumer.autoCommitEnabled, true);
  consumer.subscribe(['orders']);
  await consumer.poll();
  assert.equal(requests.some(({ apiKey }) => apiKey === 8), false);

  consumer.lastSuccessfulCommitMs = Date.now() - 60_001;
  await consumer.poll();
  assert.equal(requests.some(({ apiKey }) => apiKey === 8), true);
  await consumer.close();
});

test('classic rebalance listener can commit the previous assignment before it is revoked', async () => {
  const { requests, client } = makeConsumer();
  const events = [];
  let initialRevocation = true;
  const consumer = new KafkaConsumer(client, {
    groupId: 'group-a',
    autoOffsetReset: 'earliest',
    rebalanceListener: {
      async onPartitionsRevoked(partitions) {
        events.push(['revoked', partitions]);
        if (initialRevocation) {
          assert.deepEqual(consumer.assignment, [{ topic: 'orders', partition: 2 }]);
        }
        await consumer.commit();
      },
      onPartitionsAssigned(partitions) {
        events.push(['assigned', partitions]);
      },
    },
  });
  consumer.currentCoordinator = broker;
  consumer.currentAssignment = [{ topic: 'orders', partition: 2 }];
  consumer.positions.set('orders\u00002', 8n);
  consumer.memberId = 'member-a';
  consumer.generationId = 3;
  consumer.subscribe(['orders']);

  await consumer.joinAndSync();

  assert.deepEqual(events, [
    ['revoked', [{ topic: 'orders', partition: 2 }]],
    ['assigned', [
      { topic: 'orders', partition: 0 },
      { topic: 'orders', partition: 1 },
    ]],
  ]);
  assert.ok(requests.some(({ apiKey }) => apiKey === 8));
  initialRevocation = false;
  await consumer.close();
});

test('rebalance listeners can seek and query positions while poll is running', async () => {
  let consumer;
  const positions = [];
  const rebalanceListener = {
    async onPartitionsAssigned(partitions) {
      let timeout;
      try {
        await Promise.race([
          (async () => {
            await consumer.seekToEnd(partitions);
            for (const partition of partitions) {positions.push(await consumer.position(partition));}
          })(),
          new Promise((_, reject) => {
            timeout = setTimeout(() => reject(new Error('Rebalance offset operations did not finish')), 5_000);
          }),
        ]);
      } finally {
        clearTimeout(timeout);
      }
    },
  };
  ({ consumer } = makeConsumer({ rebalanceListener, enableAutoCommit: false }));
  try {
    consumer.subscribe(['orders']);
    await consumer.poll();
    assert.deepEqual(positions, [10n, 10n]);
  } finally {
    await consumer.close();
  }
});

test('consumer protocol listener reports incremental assignment changes and lost partitions', async () => {
  const events = [];
  const consumer = new KafkaConsumer({ async fetchMetadata() { return metadata(3); } }, {
    groupId: 'group-a',
    groupProtocol: 'consumer',
    rebalanceListener: {
      onPartitionsRevoked(partitions) { events.push(['revoked', partitions]); },
      onPartitionsAssigned(partitions) { events.push(['assigned', partitions]); },
      async onPartitionsLost(partitions) {
        events.push(['lost', partitions]);
        await assert.rejects(consumer.commit(), /partitions that have been lost/u);
      },
    },
  });
  consumer.subscribe(['orders']);
  consumer.currentAssignment = [
    { topic: 'orders', partition: 0 },
    { topic: 'orders', partition: 1 },
  ];

  await consumer.setConsumerGroupAssignment([{ topicId, partitions: [1, 2] }]);
  assert.deepEqual(consumer.assignment, [
    { topic: 'orders', partition: 1 },
    { topic: 'orders', partition: 2 },
  ]);
  assert.deepEqual(events, [
    ['revoked', [{ topic: 'orders', partition: 0 }]],
    ['assigned', [{ topic: 'orders', partition: 2 }]],
  ]);

  await consumer.resetConsumerGroupMembership();
  assert.deepEqual(events.at(-1), ['lost', [
    { topic: 'orders', partition: 1 },
    { topic: 'orders', partition: 2 },
  ]]);
  assert.deepEqual(consumer.assignment, []);
  await consumer.close();
});

test('consumer protocol heartbeat timer defers rebalance callbacks until poll', async () => {
  const events = [];
  let polling = false;
  let heartbeatCount = 0;
  const client = {
    metadataSnapshot: metadata(1),
    async connect() { polling = true; },
    async fetchMetadata() { return metadata(1); },
  };
  const consumer = new KafkaConsumer(client, {
    groupId: 'poll-owned-rebalance',
    groupProtocol: 'consumer',
    enableAutoCommit: false,
    rebalanceListener: {
      onPartitionsAssigned(partitions) {
        events.push({ type: 'assigned', partitions, polling });
      },
    },
  });
  consumer.subscribe(['orders']);
  consumer.requestConsumerGroupHeartbeat = async () => {
    heartbeatCount += 1;
    return {
      errorCode: 0,
      errorMessage: null,
      memberId: 'member-a',
      memberEpoch: heartbeatCount,
      heartbeatIntervalMs: 60_000,
      assignment: heartbeatCount === 1
        ? { topicPartitions: [{ topicId, partitions: [0] }] }
        : null,
    };
  };
  consumer.loadPositions = async () => {
    for (const partition of consumer.assignment) {
      const key = `${partition.topic}\u0000${partition.partition}`;
      if (!consumer.positions.has(key)) {
        consumer.positions.set(key, 0n);
      }
    }
  };
  consumer.fetchAssignedPartitions = async () => [];

  await consumer.runHeartbeatNow(false);
  assert.deepEqual(events, []);
  assert.deepEqual(consumer.assignment, []);

  assert.deepEqual(await consumer.poll(), []);
  assert.deepEqual(consumer.assignment, [{ topic: 'orders', partition: 0 }]);
  assert.deepEqual(events, [{
    type: 'assigned',
    partitions: [{ topic: 'orders', partition: 0 }],
    polling: true,
  }]);
  assert.equal(heartbeatCount, 2);

  consumer.stopHeartbeats();
  consumer.consumerGroupJoined = false;
  await consumer.close();
});

test('classic heartbeat timer defers lost callbacks until poll', async () => {
  const events = [];
  let polling = false;
  const client = {
    async connect() { polling = true; },
    async fetchMetadata() { return metadata(1); },
  };
  const consumer = new KafkaConsumer(client, {
    groupId: 'poll-owned-loss',
    groupInstanceId: 'member-instance',
    enableAutoCommit: false,
    rebalanceListener: {
      onPartitionsLost(partitions) {
        events.push({ partitions, polling });
      },
    },
  });
  consumer.subscribe(['orders']);
  consumer.currentCoordinator = broker;
  consumer.memberId = 'member-a';
  consumer.generationId = 3;
  consumer.currentAssignment = [{ topic: 'orders', partition: 0 }];
  consumer.requestBrokerWithVersion = async () => ({
    apiVersion: 4,
    response: { body: encodeHeartbeatResponse(4, { throttleTimeMs: 0, errorCode: 82, errorMessage: null }) },
  });
  consumer.fetchAssignedPartitions = async () => [];

  await consumer.sendHeartbeat(false);
  assert.deepEqual(events, []);
  assert.deepEqual(consumer.assignment, []);

  await assert.rejects(consumer.poll(), (cause) => cause instanceof KafkaBrokerError && cause.errorCode === 82);
  assert.deepEqual(events, [{
    partitions: [{ topic: 'orders', partition: 0 }],
    polling: true,
  }]);
  await consumer.close();
});

test('consumer joins a classic group, assigns ranges, resets offsets, fetches records, commits, and leaves', async () => {
  const { consumer, requests } = makeConsumer();
  consumer.subscribe(['orders', 'orders']);
  const records = await consumer.poll();
  assert.deepEqual(consumer.assignment, [
    { topic: 'orders', partition: 0 },
    { topic: 'orders', partition: 1 },
  ]);
  assert.deepEqual(records.map(({ topic, partition, offset, leaderEpoch, timestamp, key, value }) => ({
    topic, partition, offset, leaderEpoch, timestamp, key: Buffer.from(key).toString(), value: Buffer.from(value).toString(),
  })), [
    { topic: 'orders', partition: 0, offset: 10n, leaderEpoch: 5, timestamp: 100n, key: 'key-0', value: 'value-0' },
    { topic: 'orders', partition: 1, offset: 10n, leaderEpoch: 5, timestamp: 100n, key: 'key-1', value: 'value-1' },
  ]);

  const offsetFetch = requests.find(({ apiKey }) => apiKey === 9);
  assert.ok(offsetFetch);
  assert.deepEqual(decodeOffsetFetchRequest(offsetFetch.apiVersion, offsetFetch.body), {
    groupId: 'group-a', topics: [
      { name: 'orders', partitions: [0, 1] },
    ], requireStable: false,
  });
  const listOffsets = requests.find(({ apiKey }) => apiKey === 2);
  assert.ok(listOffsets);
  assert.equal(decodeListOffsetsRequest(listOffsets.apiVersion, listOffsets.body).topics[0]?.partitions[0]?.timestamp, -2n);
  const fetchRequest = requests.find(({ apiKey }) => apiKey === 1);
  assert.ok(fetchRequest);
  const decodedFetch = decodeFetchRequest(fetchRequest.apiVersion, fetchRequest.body);
  assert.equal(decodedFetch.topics[0]?.partitions[0]?.fetchOffset, 10n);
  assert.equal(decodedFetch.isolationLevel, 0);

  await consumer.commit();
  const commit = requests.find(({ apiKey }) => apiKey === 8);
  assert.ok(commit);
  const decodedCommit = decodeOffsetCommitRequest(commit.apiVersion, commit.body);
  assert.equal(decodedCommit.groupId, 'group-a');
  assert.equal(decodedCommit.generationId, 4);
  assert.equal(decodedCommit.memberId, 'member-a');
  assert.deepEqual(decodedCommit.topics[0]?.partitions.map(({ partitionIndex, committedOffset }) => ({
    partitionIndex, committedOffset,
  })), [
    { partitionIndex: 0, committedOffset: 11n },
    { partitionIndex: 1, committedOffset: 11n },
  ]);

  await consumer.close();
  assert.deepEqual(consumer.assignment, []);
  assert.equal(requests.some(({ apiKey }) => apiKey === 13), true);
});

test('classic static membership sends instance identity and survives close', async () => {
  const { consumer, requests } = makeConsumer({ groupInstanceId: 'orders-reader-a' });
  consumer.subscribe(['orders']);

  await consumer.poll();
  const join = requests.find(({ apiKey }) => apiKey === 11);
  assert.ok(join);
  assert.equal(join.apiVersion, 8);
  assert.equal(decodeJoinGroupRequest(join.apiVersion, join.body).groupInstanceId, 'orders-reader-a');
  const sync = requests.find(({ apiKey }) => apiKey === 14);
  assert.ok(sync);
  assert.equal(sync.apiVersion, 3);
  assert.equal(decodeSyncGroupRequest(sync.apiVersion, sync.body).groupInstanceId, 'orders-reader-a');

  await consumer.commit();
  const commit = requests.find(({ apiKey }) => apiKey === 8);
  assert.ok(commit);
  assert.equal(decodeOffsetCommitRequest(commit.apiVersion, commit.body).groupInstanceId, 'orders-reader-a');

  await consumer.sendHeartbeat();
  const heartbeat = requests.find(({ apiKey }) => apiKey === 12);
  assert.ok(heartbeat);
  assert.ok(heartbeat.apiVersion >= 3);
  assert.equal(decodeHeartbeatRequest(heartbeat.apiVersion, heartbeat.body).groupInstanceId, 'orders-reader-a');

  await consumer.close();
  assert.equal(requests.some(({ apiKey }) => apiKey === 13), false);
  assert.deepEqual(consumer.assignment, []);
});

test('consumer retries JoinGroup after the broker requires its assigned member ID', async () => {
  const { consumer, requests } = makeConsumer({ requireMemberId: true });
  consumer.subscribe(['orders']);
  const records = await consumer.poll();
  assert.equal(records.length, 2);
  const joins = requests.filter(({ apiKey }) => apiKey === 11);
  assert.equal(joins.length, 2);
  assert.equal(decodeJoinGroupRequest(joins[0].apiVersion, joins[0].body).memberId, '');
  assert.equal(decodeJoinGroupRequest(joins[1].apiVersion, joins[1].body).memberId, 'member-a');
  await consumer.close();
});

test('consumer retries JoinGroup after the group coordinator moves', async () => {
  const { consumer, requests } = makeConsumer({ coordinatorErrors: 1 });
  consumer.subscribe(['orders']);

  const records = await consumer.poll();

  assert.equal(records.length, 2);
  assert.equal(requests.filter(({ apiKey }) => apiKey === 11).length, 2);
  await consumer.close();
});

test('consumer backs off and rediscovers the coordinator after a JoinGroup transport failure', async () => {
  const { consumer, requests } = makeConsumer();
  consumer.subscribe(['orders']);
  const requestBrokerWithVersion = consumer.requestBrokerWithVersion.bind(consumer);
  let joinFailures = 0;
  consumer.requestBrokerWithVersion = async (...args) => {
    if (args[1] === 11 && joinFailures === 0) {
      joinFailures += 1;
      throw new KafkaTransportError('coordinator connection reset');
    }
    return requestBrokerWithVersion(...args);
  };

  assert.equal((await consumer.poll()).length, 2);
  assert.equal(joinFailures, 1);
  assert.equal(requests.filter(({ apiKey }) => apiKey === 10).length, 2);
  assert.equal(requests.filter(({ apiKey }) => apiKey === 11).length, 1);
  await consumer.close();
});

test('consumer leaves a subscription unassigned when metadata has no partitions', async () => {
  const { consumer } = makeConsumer({ assignedPartitions: [], partitionCount: 0 });
  consumer.subscribe(['orders']);

  assert.deepEqual(await consumer.poll(), []);
  assert.deepEqual(consumer.assignment, []);
  await consumer.close();
});

test('consumer protocol stub covers assignment, poll, commit, and leave', async () => {
  const requests = [];
  const metadataValue = metadata(1);
  const client = {
    metadataSnapshot: metadataValue,
    async connect() {},
    async fetchMetadata() { return metadataValue; },
    async requestBootstrapBroker(apiKey, versions, body) {
      requests.push({ apiKey, versions, body, kind: 'bootstrap' });
      assert.equal(apiKey, 10);
      return { body: encodeFindCoordinatorResponseV0(broker, 0) };
    },
    async requestBrokerWithVersion(coordinator, apiKey, versions, bodyForVersion) {
      let apiVersion = 9;
      if (apiKey === 68) {
        apiVersion = versions.maximum;
      } else if (apiKey === 9) {
        apiVersion = 9;
      } else if (apiKey === 2) {
        apiVersion = 1;
      } else if (apiKey === 1) {
        apiVersion = 4;
      }
      const body = bodyForVersion(apiVersion);
      requests.push({ apiKey, apiVersion, versions, body, kind: 'versioned' });
      if (apiKey === 68) {
        const heartbeat = decodeConsumerGroupHeartbeatRequest(apiVersion, body);
        assert.equal(heartbeat.groupId, 'group-a');
        const assignment = requests.filter(({ apiKey: requestKey }) => requestKey === 68).length === 1
          ? { topicPartitions: [{ topicId, partitions: [0] }] }
          : null;
        return { apiVersion, response: { body: encodeConsumerGroupHeartbeatResponse(apiVersion, {
          throttleTimeMs: 0,
          errorCode: 0,
          errorMessage: null,
          memberId: heartbeat.memberId,
          memberEpoch: heartbeat.memberEpoch < 0 ? -1 : 1,
          heartbeatIntervalMs: 60_000,
          assignment,
        }) } };
      }
      if (apiKey === 9) {
        assert.deepEqual(decodeOffsetFetchRequest(apiVersion, body).groups?.map(({ groupId }) => groupId), ['group-a']);
        return { apiVersion, response: { body: encodeOffsetFetchResponse(apiVersion, [], 0, 0, [{
          groupId: 'group-a',
          errorCode: 0,
          topics: [{ name: 'orders', partitions: [{
            partitionIndex: 0, committedOffset: -1n, committedLeaderEpoch: -1, metadata: null, errorCode: 0,
          }] }],
        }]) } };
      }
      if (apiKey === 2) {
        return { apiVersion, response: { body: encodeListOffsetsResponse(apiVersion, {
          throttleTimeMs: 0,
          topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 0, timestamp: 0n, offset: 4n }] }],
        }) } };
      }
      if (apiKey === 1) {
        return { apiVersion, response: { body: encodeFetchResponse(apiVersion, [{
          name: 'orders',
          partitions: [{
            partitionIndex: 0, errorCode: 0, highWatermark: 5n, lastStableOffset: 5n,
            abortedTransactions: null,
            records: encodeRecordBatch([{ key: 'k', value: 'v' }], 1024, {
              partitionLeaderEpoch: 5, baseOffset: 4n, baseTimestamp: 1,
            }),
          }],
        }]) } };
      }
      if (apiKey === 8) {
        return { apiVersion, response: { body: encodeOffsetCommitResponse(apiVersion, [{
          name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 0 }],
        }]) } };
      }
      throw new Error(`Unexpected broker API key ${apiKey}`);
    },
  };
  const consumer = new KafkaConsumer(client, { groupId: 'group-a', groupProtocol: 'consumer', autoOffsetReset: 'earliest' });
  consumer.subscribePattern('orders');
  const records = await consumer.poll();
  assert.deepEqual(consumer.assignment, [{ topic: 'orders', partition: 0 }]);
  assert.equal(records.length, 1);
  assert.equal(records[0]?.offset, 4n);
  assert.equal(requests.filter(({ apiKey }) => apiKey === 68).length, 2);
  const firstHeartbeat = requests.find(({ apiKey }) => apiKey === 68);
  assert.ok(firstHeartbeat);
  assert.equal(decodeConsumerGroupHeartbeatRequest(firstHeartbeat.apiVersion, firstHeartbeat.body).subscribedTopicRegex, 'orders');

  await consumer.commit();
  assert.ok(requests.some(({ apiKey }) => apiKey === 8));
  await consumer.close();
  const leaveHeartbeat = requests.filter(({ apiKey }) => apiKey === 68).at(-1);
  assert.ok(leaveHeartbeat);
  assert.equal(decodeConsumerGroupHeartbeatRequest(leaveHeartbeat.apiVersion, leaveHeartbeat.body).memberEpoch, -1);
  assert.deepEqual(consumer.assignment, []);
});

test('consumer resolves topic ID assignments as metadata becomes available', async () => {
  const assignedTopicId = 'AgICAgICAgICAgICAgICAg';
  const laterTopicId = 'AwMDAwMDAwMDAwMDAwMDAw';
  const metadataValue = metadata(3);
  let heartbeatCount = 0;
  const client = {
    metadataSnapshot: metadataValue,
    async connect() {},
    async fetchMetadata() { return metadataValue; },
    async requestBootstrapBroker(apiKey) {
      assert.equal(apiKey, 10);
      return { body: encodeFindCoordinatorResponseV0(broker, 0) };
    },
    async requestBrokerWithVersion(coordinator, apiKey, versions, bodyForVersion) {
      assert.equal(apiKey, 68);
      const apiVersion = versions.maximum;
      const request = decodeConsumerGroupHeartbeatRequest(apiVersion, bodyForVersion(apiVersion));
      let assignment = null;
      if (request.memberEpoch >= 0 && heartbeatCount === 0) {
        assignment = { topicPartitions: [
          { topicId: assignedTopicId, partitions: [0, 1] },
          { topicId: laterTopicId, partitions: [2] },
        ] };
      }
      heartbeatCount += 1;
      return {
        apiVersion,
        response: { body: encodeConsumerGroupHeartbeatResponse(apiVersion, {
          throttleTimeMs: 0,
          errorCode: 0,
          errorMessage: null,
          memberId: request.memberId,
          memberEpoch: request.memberEpoch < 0 ? -1 : 1,
          heartbeatIntervalMs: 60_000,
          assignment,
        }) },
      };
    },
  };
  const consumer = new KafkaConsumer(client, { groupId: 'topic-id-assignment', groupProtocol: 'consumer' });
  consumer.subscribePattern('orders');
  assert.deepEqual(await consumer.poll(), []);
  assert.deepEqual(consumer.assignment, []);
  assert.equal(consumer.unresolvedConsumerGroupAssignment.length, 2);

  metadataValue.topics[0].topicId = assignedTopicId;
  await consumer.refreshConsumerGroupAssignment();
  assert.deepEqual(consumer.assignment, [
    { topic: 'orders', partition: 0 },
    { topic: 'orders', partition: 1 },
  ]);
  assert.equal(consumer.unresolvedConsumerGroupAssignment.length, 1);

  metadataValue.topics.push({
    errorCode: 0,
    name: 'payments',
    topicId: laterTopicId,
    partitions: [{
      errorCode: 0,
      partitionIndex: 2,
      leaderId: broker.nodeId,
      leaderEpoch: 5,
      replicas: [broker.nodeId],
      inSyncReplicas: [broker.nodeId],
    }],
  });
  await consumer.refreshConsumerGroupAssignment();
  assert.deepEqual(consumer.assignment, [
    { topic: 'orders', partition: 0 },
    { topic: 'orders', partition: 1 },
    { topic: 'payments', partition: 2 },
  ]);
  assert.equal(consumer.unresolvedConsumerGroupAssignment.length, 0);
  await consumer.close();
});

test('consumer rejects unsupported subscription patterns and can poll after a bad pattern', async () => {
  const { consumer } = makeConsumer();
  consumer.subscribe(['orders']);
  assert.throws(() => consumer.subscribePattern('['), KafkaProtocolError);
  await consumer.poll();
  await consumer.close();

  const patternConsumer = new KafkaConsumer({ async connect() {} }, {
    groupId: 'invalid-pattern',
    groupProtocol: 'consumer',
  });
  assert.throws(() => patternConsumer.subscribePattern('['), /valid RE2 expression/u);
  await patternConsumer.close();

  const noSubscription = new KafkaConsumer({ async connect() {} }, { groupId: 'g' });
  await assert.rejects(noSubscription.poll(), /Subscribe to Kafka topics/);
  await noSubscription.close();
});

test('classic consumer heartbeats handle membership, coordinator, and broker errors', async () => {
  const requests = [];
  const consumer = new KafkaConsumer({
    async requestBroker(coordinator, apiKey, versions, body) {
      requests.push({ coordinator, apiKey, versions, body });
      return { body: encodeHeartbeatResponse(0, { throttleTimeMs: 0, errorCode: 0 }) };
    },
  }, { groupId: 'group-a' });
  await consumer.sendHeartbeat();
  assert.equal(requests.length, 0);

  consumer.currentCoordinator = broker;
  consumer.memberId = 'member-a';
  consumer.generationId = 4;
  await consumer.sendHeartbeat();
  assert.equal(requests.length, 1);
  assert.equal(requests[0]?.apiKey, 12);
  assert.deepEqual(requests[0]?.versions, { minimum: 0, maximum: 0 });
  assert.deepEqual(decodeHeartbeatRequest(0, requests[0].body), {
    groupId: 'group-a', generationId: 4, memberId: 'member-a',
  });
  assert.equal(consumer.heartbeatError, undefined);

  for (const errorCode of [27, 22, 25, 14, 15, 16, 5]) {
    const responseConsumer = new KafkaConsumer({
      async requestBroker() {
        return { body: encodeHeartbeatResponse(0, { throttleTimeMs: 0, errorCode }) };
      },
    }, { groupId: 'group-a' });
    responseConsumer.currentCoordinator = broker;
    responseConsumer.memberId = 'member-a';
    responseConsumer.generationId = 4;
    await responseConsumer.sendHeartbeat();
    if (errorCode === 27) {
      assert.equal(responseConsumer.needsRejoin, true);
      assert.equal(responseConsumer.memberId, 'member-a');
    } else if (errorCode === 22 || errorCode === 25) {
      assert.equal(responseConsumer.currentCoordinator, broker);
      assert.equal(responseConsumer.memberId, '');
      assert.equal(responseConsumer.generationId, -1);
      assert.equal(responseConsumer.needsRejoin, true);
    } else if ([14, 15, 16].includes(errorCode)) {
      assert.equal(responseConsumer.currentCoordinator, undefined);
      assert.equal(responseConsumer.needsRejoin, true);
    } else {
      assert.ok(responseConsumer.heartbeatError instanceof KafkaBrokerError);
      assert.equal(responseConsumer.heartbeatError.errorCode, 5);
    }
  }

  const failedTransport = new Error('socket closed');
  for (const cause of [failedTransport, 'closed']) {
    const failed = new KafkaConsumer({
      async requestBroker() { throw cause; },
    }, { groupId: 'group-a' });
    failed.currentCoordinator = broker;
    failed.memberId = 'member-a';
    failed.generationId = 4;
    await failed.sendHeartbeat();
    if (cause instanceof Error) {
      assert.equal(failed.heartbeatError, cause);
    } else {
      assert.ok(failed.heartbeatError instanceof KafkaTransportError);
    }
    assert.equal(failed.needsRejoin, true);
  }
});

test('consumer heartbeat synchronization retries coordinator and membership errors', async () => {
  const makeGroupConsumer = () => {
    const consumer = new KafkaConsumer({
      async fetchMetadata() { return metadata(1); },
    }, { groupId: 'group-a', groupProtocol: 'consumer' });
    consumer.subscribe(['orders']);
    consumer.currentCoordinator = broker;
    return consumer;
  };
  const success = {
    errorCode: 0,
    errorMessage: null,
    memberId: 'member-a',
    memberEpoch: 1,
    heartbeatIntervalMs: 60_000,
    assignment: null,
  };

  for (const recoverableCode of [14, 15, 16, 25, 69, 110, 113]) {
    const consumer = makeGroupConsumer();
    let attempts = 0;
    consumer.requestConsumerGroupHeartbeat = async () => {
      attempts += 1;
      return attempts === 1 ? { ...success, errorCode: recoverableCode } : success;
    };
    await consumer.runConsumerGroupHeartbeats();
    assert.equal(attempts, 2);
    assert.equal(consumer.memberId, 'member-a');
    assert.equal(consumer.memberEpoch, 1);
    assert.equal(consumer.needsRejoin, false);
    consumer.stopHeartbeats();
  }

  const reset = makeGroupConsumer();
  reset.memberEpoch = 9;
  reset.consumerGroupAssignment = [{ topicId, partitions: [0] }];
  reset.currentAssignment = [{ topic: 'orders', partition: 0 }];
  reset.positions.set('orders\u00000', 8n);
  let resetAttempts = 0;
  reset.requestConsumerGroupHeartbeat = async () => {
    resetAttempts += 1;
    return resetAttempts === 1 ? { ...success, errorCode: 25 } : success;
  };
  await reset.runConsumerGroupHeartbeats();
  assert.equal(reset.memberEpoch, 1);
  assert.deepEqual(reset.consumerGroupAssignment, []);
  assert.deepEqual(reset.currentAssignment, []);
  assert.equal(reset.positions.has('orders\u00000'), false);
  reset.stopHeartbeats();

  const assigned = makeGroupConsumer();
  let assignmentAttempts = 0;
  assigned.requestConsumerGroupHeartbeat = async () => {
    assignmentAttempts += 1;
    return assignmentAttempts === 1
      ? { ...success, assignment: { topicPartitions: [{ topicId, partitions: [0] }] } }
      : success;
  };
  await assigned.runConsumerGroupHeartbeats();
  assert.equal(assignmentAttempts, 2);
  assert.deepEqual(assigned.currentAssignment, [{ topic: 'orders', partition: 0 }]);
  assigned.stopHeartbeats();

  const deferred = makeGroupConsumer();
  let deferredAttempts = 0;
  deferred.requestConsumerGroupHeartbeat = async () => {
    deferredAttempts += 1;
    return deferredAttempts === 1
      ? { ...success, assignment: { topicPartitions: [{ topicId, partitions: [0] }] } }
      : success;
  };
  await deferred.runConsumerGroupHeartbeats(false);
  await deferred.runConsumerGroupHeartbeats(false);
  assert.equal(deferredAttempts, 1);
  assert.deepEqual(deferred.currentAssignment, []);
  await deferred.drainPendingRebalanceCallbacks();
  assert.deepEqual(deferred.currentAssignment, [{ topic: 'orders', partition: 0 }]);
  await deferred.runConsumerGroupHeartbeats();
  assert.equal(deferredAttempts, 2);
  deferred.stopHeartbeats();

  const unresolved = makeGroupConsumer();
  unresolved.unresolvedConsumerGroupAssignment = [{ topicId, partitions: [0] }];
  unresolved.requestConsumerGroupHeartbeat = async () => success;
  await unresolved.runConsumerGroupHeartbeats();
  assert.deepEqual(unresolved.currentAssignment, [{ topic: 'orders', partition: 0 }]);
  unresolved.stopHeartbeats();
});

test('consumer heartbeat synchronization reports invalid, exhausted, and failed exchanges', async () => {
  const makeGroupConsumer = () => {
    const consumer = new KafkaConsumer({
      async fetchMetadata() { return metadata(1); },
    }, { groupId: 'group-a', groupProtocol: 'consumer' });
    consumer.subscribe(['orders']);
    consumer.currentCoordinator = broker;
    return consumer;
  };
  const success = {
    errorCode: 0,
    errorMessage: null,
    memberId: 'member-a',
    memberEpoch: 1,
    heartbeatIntervalMs: 60_000,
    assignment: null,
  };

  for (const invalidResponse of [
    { ...success, memberId: null },
    { ...success, memberEpoch: -1 },
    { ...success, heartbeatIntervalMs: 0 },
  ]) {
    const consumer = makeGroupConsumer();
    consumer.requestConsumerGroupHeartbeat = async () => invalidResponse;
    await assert.rejects(consumer.runConsumerGroupHeartbeats(), KafkaProtocolError);
  }

  const exhausted = makeGroupConsumer();
  let exhaustedAttempts = 0;
  exhausted.requestConsumerGroupHeartbeat = async () => {
    exhaustedAttempts += 1;
    return { ...success, errorCode: 113 };
  };
  await assert.rejects(exhausted.runConsumerGroupHeartbeats(), /error code 113/);
  assert.equal(exhaustedAttempts, 5);

  const rejected = makeGroupConsumer();
  rejected.requestConsumerGroupHeartbeat = async () => ({ ...success, errorCode: 5, errorMessage: null });
  await assert.rejects(rejected.runConsumerGroupHeartbeats(), KafkaBrokerError);

  const requestFailure = makeGroupConsumer();
  const requestError = new Error('request failed');
  requestFailure.requestConsumerGroupHeartbeat = async () => { throw requestError; };
  await assert.rejects(requestFailure.runConsumerGroupHeartbeats(), requestError);
  assert.equal(requestFailure.currentCoordinator, undefined);

  const heartbeatFailure = new KafkaConsumer({ async connect() {} }, { groupId: 'group-a' });
  heartbeatFailure.sendHeartbeat = async () => { throw 'bad heartbeat'; };
  await heartbeatFailure.runHeartbeatNow();
  assert.ok(heartbeatFailure.heartbeatError instanceof KafkaTransportError);
  assert.equal(heartbeatFailure.needsRejoin, true);
  await assert.rejects(heartbeatFailure.synchronizeConsumerGroup(), KafkaTransportError);
  assert.equal(heartbeatFailure.heartbeatError, undefined);
});

test('consumer loads committed positions across topic ID, retry, assignment, and coordinator errors', async () => {
  const responseTopic = (apiVersion, {
    responseTopicId = topicId,
    partitionError = 0,
    committedOffset = 7n,
  } = {}) => ({
    ...(apiVersion >= 10 ? { topicId: responseTopicId } : { name: 'orders' }),
    partitions: [{
      partitionIndex: 0,
      committedOffset,
      committedLeaderEpoch: 4,
      metadata: null,
      errorCode: partitionError,
    }],
  });

  const idle = makePositionLoader({ responses: [] });
  idle.consumer.currentCoordinator = undefined;
  idle.consumer.currentAssignment = [];
  await idle.consumer.loadPositions();
  idle.consumer.currentCoordinator = broker;
  idle.consumer.currentAssignment = [];
  await idle.consumer.loadPositions();
  assert.equal(idle.requests.length, 0);

  const metadataWithoutIds = metadata(1);
  metadataWithoutIds.topics[0].topicId = undefined;
  const changedDuringMetadata = makePositionLoader({
    responses: [],
    metadataValue: metadataWithoutIds,
    onMetadataFetch: (consumer) => { consumer.assignmentRevision += 1; },
  });
  await changedDuringMetadata.consumer.loadPositions();
  assert.equal(changedDuringMetadata.metadataFetchCount(), 1);
  assert.equal(changedDuringMetadata.requests.length, 0);

  const changedDuringFetch = makePositionLoader({
    responses: [offsetFetchGroupResponse([responseTopic(10)])],
    onOffsetFetch: (consumer) => { consumer.assignmentRevision += 1; },
  });
  await changedDuringFetch.consumer.loadPositions();
  assert.equal(changedDuringFetch.consumer.positions.size, 0);

  const nameOnlyMetadata = metadata(1);
  nameOnlyMetadata.topics[0].topicId = undefined;
  const nameOnly = makePositionLoader({
    metadataValue: nameOnlyMetadata,
    responses: [encodeOffsetFetchResponse(9, [], 0, 0, [{
      groupId: 'group-a',
      errorCode: 0,
      topics: [{
        name: 'orders',
        partitions: [{
          partitionIndex: 0,
          committedOffset: 6n,
          committedLeaderEpoch: 3,
          metadata: null,
          errorCode: 0,
        }],
      }],
    }])],
  });
  await nameOnly.consumer.loadPositions();
  assert.equal(nameOnly.requests[0]?.apiVersion, 9);
  assert.equal(nameOnly.consumer.positions.get('orders\u00000'), 6n);
  assert.equal(nameOnly.consumer.positionLeaderEpochs.get('orders\u00000'), 3);

  const unknownTopicRetry = makePositionLoader({
    responses: [
      offsetFetchGroupResponse([responseTopic(10, { partitionError: 100 })]),
      offsetFetchGroupResponse([responseTopic(10, { committedOffset: 12n })]),
    ],
  });
  await unknownTopicRetry.consumer.loadPositions();
  assert.equal(unknownTopicRetry.offsetFetchCount(), 2);
  assert.equal(unknownTopicRetry.metadataFetchCount(), 1);
  assert.equal(unknownTopicRetry.consumer.positions.get('orders\u00000'), 12n);

  const reassignedDuringRefresh = makePositionLoader({
    responses: [offsetFetchGroupResponse([responseTopic(10, { partitionError: 100 })])],
    onMetadataFetch: (consumer) => {consumer.assignmentRevision += 1;},
  });
  await reassignedDuringRefresh.consumer.loadPositions();
  assert.equal(reassignedDuringRefresh.offsetFetchCount(), 1);
  assert.equal(reassignedDuringRefresh.consumer.positions.size, 0);

  const missingGroup = makePositionLoader({ responses: [offsetFetchGroupResponse([], 0, 'other-group')] });
  await assert.rejects(missingGroup.consumer.loadPositions(), /omitted group group-a/u);

  const unknownResponseTopic = makePositionLoader({
    responses: [offsetFetchGroupResponse([responseTopic(10, { responseTopicId: 'AwMDAwMDAwMDAwMDAwMDAw' })])],
  });
  await assert.rejects(unknownResponseTopic.consumer.loadPositions(), /unknown topic ID/u);

  const partitionError = makePositionLoader({
    responses: [offsetFetchGroupResponse([responseTopic(10, { partitionError: 3 })])],
  });
  await assert.rejects(partitionError.consumer.loadPositions(), KafkaBrokerError);
  assert.equal(partitionError.consumer.currentCoordinator, broker);

  for (const errorCode of [14, 15, 16, 22, 25, 27, 5]) {
    const failed = makePositionLoader({ responses: [offsetFetchGroupResponse([], errorCode)] });
    failed.consumer.memberId = 'member-a';
    failed.consumer.generationId = 4;
    failed.consumer.needsRejoin = false;
    await assert.rejects(failed.consumer.loadPositions(), KafkaBrokerError);
    assert.equal(failed.consumer.needsRejoin, errorCode !== 5);
    if ([14, 15, 16].includes(errorCode)) {
      assert.equal(failed.consumer.currentCoordinator, undefined);
    } else if ([22, 25].includes(errorCode)) {
      assert.equal(failed.consumer.memberId, '');
      assert.equal(failed.consumer.generationId, -1);
    } else {
      assert.equal(failed.consumer.currentCoordinator, broker);
    }
  }

  for (const errorCode of [14, 15, 16, 25, 69, 110, 113, 5]) {
    const failed = makePositionLoader({
      groupProtocol: 'consumer',
      responses: [offsetFetchGroupResponse([], errorCode)],
    });
    failed.consumer.memberEpoch = 3;
    failed.consumer.consumerGroupAssignment = [{ topicId, partitions: [0] }];
    failed.consumer.needsRejoin = false;
    await assert.rejects(failed.consumer.loadPositions(), KafkaBrokerError);
    assert.equal(failed.consumer.needsRejoin, errorCode !== 5);
    if ([14, 15, 16].includes(errorCode)) {
      assert.equal(failed.consumer.currentCoordinator, undefined);
    } else if ([25, 69, 110].includes(errorCode)) {
      assert.equal(failed.consumer.memberEpoch, 0);
      assert.deepEqual(failed.consumer.consumerGroupAssignment, []);
    } else {
      assert.equal(failed.consumer.currentCoordinator, broker);
    }
  }
});

test('consumer fetch applies diverging epochs and filters aborted transactional batches', async () => {
  let phase = 0;
  const abortedBatch = encodeRecordBatch([{ key: 'aborted', value: 'ignored' }], 4096, {
    partitionLeaderEpoch: 3,
    baseOffset: 0n,
    baseTimestamp: 1,
    producerId: 9n,
    producerEpoch: 0,
    baseSequence: 0,
    isTransactional: true,
  });
  const visibleBatch = encodeRecordBatch([{ key: 'visible', value: 'kept' }], 4096, {
    partitionLeaderEpoch: 3,
    baseOffset: 1n,
    baseTimestamp: 2,
  });
  const markerKey = new Uint8Array([0, 0, 0, 0]);
  const commitMarker = encodeRecordBatch([{ key: markerKey, value: new Uint8Array([0]) }], 4096, {
    partitionLeaderEpoch: 3,
    baseOffset: 2n,
    baseTimestamp: 3,
    producerId: 9n,
    producerEpoch: 0,
    isTransactional: true,
    isControlBatch: true,
  });
  const { consumer } = makeAssignedConsumer({
    isolationLevel: 'read_committed',
    fetchResponse: () => {
      phase += 1;
      if (phase === 1) {
        return encodeFetchResponse(16, [{ topicId, partitions: [{
          partitionIndex: 0, errorCode: 0, highWatermark: 1n, lastStableOffset: 1n,
          abortedTransactions: null, records: null, divergingEpoch: { epoch: 3, endOffset: 0n },
        }] }]);
      }
      if (phase === 2) {
        return encodeFetchResponse(16, [{ topicId, partitions: [{
          partitionIndex: 0, errorCode: 0, highWatermark: 2n, lastStableOffset: 2n,
          abortedTransactions: [{ producerId: 9n, firstOffset: 0n }],
          records: Buffer.concat([abortedBatch, visibleBatch]),
        }] }]);
      }
      return encodeFetchResponse(16, [{ topicId, partitions: [{
        partitionIndex: 0, errorCode: 0, highWatermark: 3n, lastStableOffset: 3n,
        abortedTransactions: [], records: commitMarker,
      }] }]);
    },
  });

  assert.deepEqual(await consumer.fetchAssignedPartitions(), []);
  assert.equal(consumer.positions.get('orders\u00000'), 0n);
  assert.equal(consumer.positionLeaderEpochs.get('orders\u00000'), 3);
  const visible = await consumer.fetchAssignedPartitions();
  assert.deepEqual(visible.map(({ offset, key }) => ({ offset, key: Buffer.from(key).toString() })), [
    { offset: 1n, key: 'visible' },
  ]);
  assert.equal(consumer.positions.get('orders\u00000'), 2n);
  assert.equal(consumer.abortedProducerOffsets.get('orders\u00000')?.get(9n), 0n);

  assert.deepEqual(await consumer.fetchAssignedPartitions(), []);
  assert.equal(consumer.positions.get('orders\u00000'), 3n);
  assert.equal(consumer.abortedProducerOffsets.has('orders\u00000'), false);
});

test('consumer retains aborted transaction markers beyond the fetched records', async () => {
  const records = encodeRecordBatch([{ key: 'visible', value: 'kept' }], 4096, {
    partitionLeaderEpoch: 5,
    baseOffset: 0n,
    baseTimestamp: 1,
  });
  const { consumer } = makeAssignedConsumer({
    isolationLevel: 'read_committed',
    fetchResponse: () => encodeFetchResponse(16, [{ topicId, partitions: [{
      partitionIndex: 0,
      errorCode: 0,
      highWatermark: 1n,
      lastStableOffset: 1n,
      abortedTransactions: [{ producerId: 42n, firstOffset: 2n }],
      records,
    }] }]),
  });

  const fetched = await consumer.fetchAssignedPartitions();
  assert.equal(fetched.length, 1);
  assert.equal(Buffer.from(fetched[0].key).toString(), 'visible');
  assert.equal(consumer.abortedProducerOffsets.get('orders\u00000')?.get(42n), 2n);
});

test('consumer sorts aborted transaction offsets before filtering fetched batches', async () => {
  const batch = (offset, producerId) => encodeRecordBatch([{ value: `record-${offset}` }], 4096, {
    partitionLeaderEpoch: 5, baseOffset: BigInt(offset), baseTimestamp: 1,
    ...(producerId === undefined ? {} : { producerId, producerEpoch: 0, baseSequence: 0, isTransactional: true }),
  });
  const records = Buffer.concat([batch(0, 9n), batch(1), batch(2, 10n), batch(3), batch(4, 11n), batch(5)]);
  const { consumer } = makeAssignedConsumer({
    isolationLevel: 'read_committed',
    fetchResponse: () => encodeFetchResponse(16, [{ topicId, partitions: [{
      partitionIndex: 0, errorCode: 0, highWatermark: 6n, lastStableOffset: 6n,
      abortedTransactions: [
        { producerId: 10n, firstOffset: 2n }, { producerId: 9n, firstOffset: 0n },
        { producerId: 11n, firstOffset: 4n },
      ], records,
    }] }]),
  });
  const fetched = await consumer.fetchAssignedPartitions();
  assert.deepEqual(fetched.map(({ offset, value }) => [offset, Buffer.from(value).toString()]),
    [[1n, 'record-1'], [3n, 'record-3'], [5n, 'record-5']]);
  assert.deepEqual(consumer.abortedProducerOffsets.get('orders\u00000'), new Map([[9n, 0n], [10n, 2n], [11n, 4n]]));
});

test('consumer clears all group assignment state when the target assignment is empty', async () => {
  const { consumer } = makeAssignedConsumer();
  consumer.consumerGroupAssignment = [{ topicId, partitions: [0] }];
  consumer.unresolvedConsumerGroupAssignment = [{ topicId: 'AgICAgICAgICAgICAgICAg', partitions: [1] }];
  consumer.positions.set('orders\u00000', 12n);
  consumer.abortedProducerOffsets.set('orders\u00000', new Map([[42n, 10n]]));

  await consumer.setConsumerGroupAssignment([]);

  assert.deepEqual(consumer.assignment, []);
  assert.deepEqual(consumer.consumerGroupAssignment, []);
  assert.deepEqual(consumer.unresolvedConsumerGroupAssignment, []);
  assert.equal(consumer.positions.has('orders\u00000'), false);
  assert.equal(consumer.abortedProducerOffsets.has('orders\u00000'), false);
});

test('consumer poll consumes a heartbeat failure before trying to rejoin', async () => {
  const consumer = new KafkaConsumer({ async connect() {} }, { groupId: 'heartbeat-failure' });
  consumer.subscribe(['orders']);
  consumer.heartbeatTask = Promise.resolve();
  const failure = new KafkaBrokerError(5, 'Kafka consumer heartbeat failed');
  consumer.heartbeatError = failure;

  await assert.rejects(consumer.poll(), (error) => error === failure);
  assert.equal(consumer.heartbeatError, undefined);
  await consumer.close();
});

test('classic heartbeat transport failures discard the coordinator and request a rejoin', async () => {
  const { consumer, client } = makeAssignedConsumer({ enableAutoCommit: false });
  consumer.needsRejoin = false;
  consumer.memberId = 'member-a';
  consumer.generationId = 1;
  client.requestBroker = async () => { throw new KafkaTransportError('coordinator disconnected'); };
  await consumer.sendHeartbeat();
  assert.equal(consumer.currentCoordinator, undefined);
  assert.equal(consumer.heartbeatError, undefined);
  assert.equal(consumer.needsRejoin, true);
});

test('a rebalance heartbeat while Fetch is in flight defers delivery and preserves the position', async (t) => {
  const { consumer, client, requests } = makeConsumer({
    partitionCount: 1, assignedPartitions: [0], enableAutoCommit: false,
  });
  t.after(() => consumer.close());
  await consumer.subscribe(['orders']);
  const request = client.requestBrokerWithVersion;
  const requestBroker = client.requestBroker;
  client.requestBroker = async (...args) => args[1] === 12
    ? { body: encodeHeartbeatResponse(0, { throttleTimeMs: 0, errorCode: 27 }) }
    : requestBroker(...args);
  client.requestBrokerWithVersion = async (...args) => {
    const response = await request(...args);
    if (args[1] === 1) {
      client.requestBrokerWithVersion = request;
      await consumer.runHeartbeatNow(false);
      assert.equal(consumer.needsRejoin, true);
    }
    return response;
  };

  const records = await consumer.poll();
  assert.equal(consumer.positions.get('orders\u00000'), 10n);
  assert.deepEqual(records, []);
  assert.deepEqual((await consumer.poll()).map(({ offset }) => offset), [10n]);
  assert.equal(requests.filter(({ apiKey }) => apiKey === 11).length, 2);
});

test('a pending consumer group revocation stops leader recovery before refreshing metadata', async (t) => {
  const { consumer, client, metadataFetchCount } = makeAssignedConsumer({
    groupProtocol: 'consumer', enableAutoCommit: false,
  });
  t.after(() => consumer.close({ groupMembershipOperation: 'REMAIN_IN_GROUP' }));
  await consumer.subscribe(['orders']);
  consumer.needsRejoin = false;
  consumer.requestConsumerGroupHeartbeat = async () => ({
    errorCode: 0, errorMessage: null, memberId: 'member-a', memberEpoch: 2, heartbeatIntervalMs: 60_000,
    assignment: { topicPartitions: [] },
  });
  const request = client.requestBrokerWithVersion;
  client.requestBrokerWithVersion = async () => {
    client.requestBrokerWithVersion = request;
    await consumer.runHeartbeatNow(false);
    throw new KafkaBrokerError(6, 'leader changed during revocation');
  };

  assert.deepEqual(await consumer.poll(), []);
  assert.deepEqual(consumer.pendingConsumerGroupAssignment, []);
  assert.equal(consumer.positions.get('orders\u00000'), 0n);
  assert.equal(metadataFetchCount(), 0);
});

test('a rebalance stops a preferred replica fallback before fetching from the leader', async () => {
  const metadataValue = metadata(1);
  metadataValue.brokers.push({ nodeId: 2, host: 'broker-b', port: 9092 });
  const { consumer, requests } = makeAssignedConsumer({
    metadataValue,
    fetchResponse: () => {
      consumer.needsRejoin = true;
      return encodeFetchResponse(16, [{ topicId, partitions: [{
        partitionIndex: 0, errorCode: 1, highWatermark: 4n, lastStableOffset: 4n,
        abortedTransactions: null, records: null,
      }] }]);
    },
  });
  consumer.preferredReadReplicas.set('orders\u00000', { nodeId: 2, expiresAt: Infinity });
  assert.deepEqual(await consumer.fetchAssignedPartitions(), []);
  assert.deepEqual(requests.map(({ coordinator }) => coordinator.nodeId), [2]);
  assert.equal(consumer.positions.get('orders\u00000'), 0n);
});

test('a rebalance during ListOffsets discards the obsolete Fetch offset reset', async () => {
  const { consumer, client } = makeAssignedConsumer({
    fetchResponse: () => encodeFetchResponse(16, [{ topicId, partitions: [{
      partitionIndex: 0, errorCode: 1, highWatermark: 4n, lastStableOffset: 4n, abortedTransactions: null,
      records: null,
    }] }]),
  });
  const request = client.requestBrokerWithVersion;
  client.requestBrokerWithVersion = async (...args) => {
    const response = await request(...args);
    if (args[1] === 2) {consumer.needsRejoin = true;}
    return response;
  };
  assert.deepEqual(await consumer.fetchAssignedPartitions(), []);
  assert.equal(consumer.needsRejoin, true);
  assert.equal(consumer.positions.get('orders\u00000'), 0n);
  assert.equal(consumer.positionLeaderEpochs.has('orders\u00000'), false);
});

test('a rebalance during fetch recovery defers delivery until the next poll', async () => {
  const { consumer, client, requests } = makeAssignedConsumer({
    fetchResponse: () => encodeFetchResponse(16, [{ topicId, partitions: [{
      partitionIndex: 0, errorCode: 0, highWatermark: 1n, lastStableOffset: 1n, abortedTransactions: null,
      records: encodeRecordBatch([{ value: 'ready' }], 1024, { baseOffset: 0n, baseTimestamp: 1 }),
    }] }]),
  });
  const request = client.requestBrokerWithVersion;
  client.requestBrokerWithVersion = async () => {
    client.requestBrokerWithVersion = request;
    throw new KafkaTransportError('disconnected');
  };
  client.fetchMetadata = async () => {
    consumer.needsRejoin = true;
    return client.metadataSnapshot;
  };
  assert.deepEqual(await consumer.fetchAssignedPartitions(), []);
  assert.equal(consumer.positions.get('orders\u00000'), 0n);
  assert.equal(requests.length, 0, 'must rejoin before retrying Fetch');
  consumer.needsRejoin = false;
  assert.deepEqual((await consumer.fetchAssignedPartitions()).map(({ offset }) => offset), [0n]);
});

test('poll survives a broker election and transient metadata failures without skipping a record', async (t) => {
  const { client, consumer } = makeAssignedConsumer({
    enableAutoCommit: false,
    fetchResponse: () => encodeFetchResponse(16, [{ topicId, partitions: [{
      partitionIndex: 0, errorCode: 0, highWatermark: 1n, lastStableOffset: 1n, abortedTransactions: null,
      records: encodeRecordBatch([{ value: 'ready' }], 1024, { baseOffset: 0n, baseTimestamp: 1 }),
    }] }]),
  });
  t.after(() => consumer.close());
  consumer.manualAssignmentActive = true;
  consumer.needsRejoin = false;
  const request = client.requestBrokerWithVersion;
  const offline = new KafkaTransportError('leader disconnected');
  let refreshes = 0;
  client.requestBrokerWithVersion = async (...args) => {
    if (refreshes === 0) {throw offline;}
    if (refreshes === 2) {throw new KafkaBrokerError(6, 'stale leader');}
    return request(...args);
  };
  client.fetchMetadata = async () => {
    assert.equal(consumer.positions.get('orders\u00000'), 0n);
    if (++refreshes === 1) {throw new AggregateError([offline]);}
    return client.metadataSnapshot;
  };

  const records = await consumer.poll();
  assert.equal(refreshes, 3);
  assert.deepEqual(records.map(({ offset }) => offset), [0n]);
  assert.equal(consumer.positions.get('orders\u00000'), 1n);
});

test('fetch recovery bounds stalled refreshes and preserves the last failure', async () => {
  const failure = new KafkaBrokerError(5, 'still electing');
  const { client, consumer } = makeAssignedConsumer({ fetchRetryTimeoutMs: 35 });
  client.requestBrokerWithVersion = async () => { throw failure; };
  client.fetchMetadata = () => new Promise(() => {});
  await assert.rejects(consumer.fetchAssignedPartitions(), (error) => error === failure);
  assert.equal(consumer.positions.get('orders\u00000'), 0n);
});

test('fetch recovery stops for abort, close and permanent errors', async () => {
  for (const action of ['abort', 'close', 'disconnect', 'permanent']) {
    const { client, consumer } = makeAssignedConsumer({ enableAutoCommit: false });
    const disconnect = new AbortController();
    client.disconnectSignal = disconnect.signal;
    const controller = new AbortController();
    const failure = new KafkaProtocolError('bad metadata');
    let attempts = 0;
    client.requestBrokerWithVersion = async () => {
      if (++attempts === 2) {
        if (action === 'permanent') {throw failure;}
        setImmediate(() => {
          if (action === 'abort') {controller.abort(failure);}
          else if (action === 'disconnect') {disconnect.abort(failure);}
          else {void consumer.close();}
        });
      }
      throw new KafkaTransportError('leader unavailable');
    };
    await assert.rejects(consumer.fetchAssignedPartitions(controller.signal),
      (error) => action === 'close' ? /closed/u.test(error.message) : error === failure);
    assert.equal(attempts, 2);
    if (action !== 'close') {
      assert.equal(consumer.positions.get('orders\u00000'), 0n);
    }
  }
});

test('consumer validates fetch metadata and discards responses after assignment changes', async () => {
  const empty = makeAssignedConsumer();
  empty.consumer.currentAssignment = [];
  assert.deepEqual(await empty.consumer.fetchAssignedPartitions(), []);

  const unavailable = makeAssignedConsumer({ fetchRetryTimeoutMs: 0 });
  unavailable.client.metadataSnapshot = undefined;
  await assert.rejects(unavailable.consumer.fetchAssignedPartitions(), KafkaTransportError);

  const noPosition = makeAssignedConsumer();
  noPosition.consumer.positions.clear();
  await assert.rejects(noPosition.consumer.fetchAssignedPartitions(), /has no position/u);

  const noLeaderMetadata = metadata(1);
  noLeaderMetadata.topics[0].partitions[0].leaderId = -1;
  const noLeader = makeAssignedConsumer({ metadataValue: noLeaderMetadata, fetchRetryTimeoutMs: 0 });
  await assert.rejects(noLeader.consumer.fetchAssignedPartitions(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 5);

  const missingLeaderMetadata = metadata(1);
  missingLeaderMetadata.topics[0].partitions[0].leaderId = 9;
  const missingLeader = makeAssignedConsumer({ metadataValue: missingLeaderMetadata });
  await assert.rejects(missingLeader.consumer.fetchAssignedPartitions(), /no address for leader 9/u);

  const omitted = makeAssignedConsumer({ fetchResponse: () => encodeFetchResponse(16, []) });
  await assert.rejects(omitted.consumer.fetchAssignedPartitions(), /Fetch response omitted/u);

  const stale = makeAssignedConsumer({
    fetchResponse: () => encodeFetchResponse(16, [{
      topicId,
      partitions: [{
        partitionIndex: 0,
        errorCode: 0,
        highWatermark: 1n,
        lastStableOffset: 1n,
        abortedTransactions: null,
        records: null,
        divergingEpoch: { epoch: 6, endOffset: 1n },
      }],
    }]),
  });
  const originalRequest = stale.client.requestBrokerWithVersion;
  stale.client.requestBrokerWithVersion = async (...args) => {
    const result = await originalRequest(...args);
    stale.consumer.assignmentRevision += 1;
    return result;
  };
  assert.deepEqual(await stale.consumer.fetchAssignedPartitions(), []);
  assert.equal(stale.consumer.positions.get('orders\u00000'), 0n);
  assert.equal(stale.consumer.positionLeaderEpochs.get('orders\u00000'), undefined);

  const partitionError = makeAssignedConsumer({
    fetchRetryTimeoutMs: 0,
    fetchResponse: () => encodeFetchResponse(16, [{
      topicId,
      partitions: [{
        partitionIndex: 0,
        errorCode: 6,
        highWatermark: 0n,
        lastStableOffset: 0n,
        abortedTransactions: null,
        records: null,
      }],
    }]),
  });
  await assert.rejects(partitionError.consumer.fetchAssignedPartitions(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 6);
});

test('consumer fetch resets out-of-range offsets and refreshes metadata after leader errors', async () => {
  const reset = makeAssignedConsumer({
    fetchResponse: () => encodeFetchResponse(16, [{ topicId, partitions: [{
      partitionIndex: 0, errorCode: 1, highWatermark: 0n, lastStableOffset: 0n,
      abortedTransactions: null, records: null,
    }] }]),
    resetOffset: -1n,
  });
  assert.deepEqual(await reset.consumer.fetchAssignedPartitions(), []);
  assert.equal(reset.consumer.positions.get('orders\u00000'), 0n);
  assert.equal(reset.consumer.positionLeaderEpochs.get('orders\u00000'), -1);
  assert.deepEqual(reset.requests.map(({ apiKey }) => apiKey), [1, 2]);

  let fetchCount = 0;
  const recovered = makeAssignedConsumer({
    fetchResponse: () => {
      fetchCount += 1;
      return fetchCount === 1
        ? encodeFetchResponse(16, [], { throttleTimeMs: 0, errorCode: 5 })
        : encodeFetchResponse(16, [{ topicId, partitions: [{
          partitionIndex: 0, errorCode: 0, highWatermark: 0n, lastStableOffset: 0n,
          abortedTransactions: null, records: null,
        }] }]);
    },
  });
  assert.deepEqual(await recovered.consumer.fetchAssignedPartitions(), []);
  assert.equal(recovered.metadataFetchCount(), 1);
  assert.equal(fetchCount, 2);

  let unknownTopicFetchCount = 0;
  const unknownTopic = makeAssignedConsumer({
    fetchResponse: () => {
      unknownTopicFetchCount += 1;
      return unknownTopicFetchCount === 1
        ? encodeFetchResponse(16, [], { throttleTimeMs: 0, errorCode: 100 })
        : encodeFetchResponse(16, [{ topicId, partitions: [{
          partitionIndex: 0, errorCode: 0, highWatermark: 0n, lastStableOffset: 0n,
          abortedTransactions: null, records: null,
        }] }]);
    },
  });
  assert.deepEqual(await unknownTopic.consumer.fetchAssignedPartitions(), []);
  assert.equal(unknownTopic.metadataFetchCount(), 1);
  assert.equal(unknownTopicFetchCount, 2);

  const networkRetry = makeAssignedConsumer({
    fetchResponse: () => encodeFetchResponse(16, [{ topicId, partitions: [{
      partitionIndex: 0, errorCode: 0, highWatermark: 0n, lastStableOffset: 0n,
      abortedTransactions: null, records: null,
    }] }]),
  });
  const originalRequest = networkRetry.client.requestBrokerWithVersion;
  let networkFailure = true;
  networkRetry.client.requestBrokerWithVersion = async (...args) => {
    if (args[1] === 1 && networkFailure) {
      networkFailure = false;
      throw new KafkaTransportError('temporary Fetch network failure');
    }
    return originalRequest(...args);
  };
  assert.deepEqual(await networkRetry.consumer.fetchAssignedPartitions(), []);
  assert.equal(networkRetry.metadataFetchCount(), 1);
  assert.equal(networkFailure, false);

  const noLeaderMetadata = metadata(1);
  noLeaderMetadata.topics[0].partitions[0].leaderId = -1;
  const noLeader = makeAssignedConsumer({ metadataValue: noLeaderMetadata });
  await assert.rejects(noLeader.consumer.fetchResetPositions([{ topic: 'orders', partition: 0 }]),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 5);

  const missingLeaderAddress = metadata(1);
  missingLeaderAddress.topics[0].partitions[0].leaderId = 9;
  const missingAddress = makeAssignedConsumer({ metadataValue: missingLeaderAddress });
  await assert.rejects(missingAddress.consumer.fetchResetPositions([{ topic: 'orders', partition: 0 }]),
    /no address for leader 9/u);
});

test('consumer skips records returned before its requested fetch offset', async () => {
  const { consumer, requests } = makeAssignedConsumer({
    fetchResponse: () => encodeFetchResponse(16, [{
      topicId,
      partitions: [{
        partitionIndex: 0,
        errorCode: 0,
        highWatermark: 5n,
        lastStableOffset: 5n,
        abortedTransactions: null,
        records: encodeRecordBatch([{ key: 'old', value: 'before-position' }], 1024, {
          partitionLeaderEpoch: 5,
          baseOffset: 4n,
          baseTimestamp: 1,
        }),
      }],
    }]),
  });
  consumer.positions.set('orders\u00000', 5n);

  assert.deepEqual(await consumer.fetchAssignedPartitions(), []);
  const fetchRequest = requests.find(({ apiKey }) => apiKey === 1);
  assert.ok(fetchRequest);
  assert.equal(decodeFetchRequest(fetchRequest.apiVersion, fetchRequest.body).topics[0]?.partitions[0]?.fetchOffset, 5n);
});

test('consumer surfaces group join, sync, commit, and leave protocol errors', async () => {
  const makeJoinConsumer = ({ joinResponse, syncResponse } = {}) => {
    const client = {
      async requestBootstrapBroker() {
        return { body: encodeFindCoordinatorResponseV0(broker, 0) };
      },
      async fetchMetadata() { return metadata(1); },
      async requestBroker(_coordinator, apiKey) {
        if (apiKey === 11) {
          return { body: joinResponse ?? encodeJoinGroupResponseV1({
            errorCode: 0,
            generationId: 4,
            protocolName: 'range',
            leader: 'member-a',
            memberId: 'member-a',
            members: [{ memberId: 'member-a', metadata: encodeConsumerSubscriptionV0(['orders']) }],
          }) };
        }
        assert.equal(apiKey, 14);
        return { body: syncResponse ?? encodeSyncGroupResponseV0(0, new Uint8Array()) };
      },
      async requestBrokerWithVersion(_coordinator, apiKey, versions, bodyForVersion) {
        const apiVersion = versions.maximum;
        bodyForVersion(apiVersion);
        if (apiKey === 11) {
          const legacyResponse = joinResponse ?? encodeJoinGroupResponseV1({
            errorCode: 0,
            generationId: 4,
            protocolName: 'range',
            leader: 'member-a',
            memberId: 'member-a',
            members: [{ memberId: 'member-a', metadata: encodeConsumerSubscriptionV0(['orders']) }],
          });
          return {
            apiVersion,
            response: { body: encodeJoinGroupResponse(apiVersion, decodeJoinGroupResponse(1, legacyResponse)) },
          };
        }
        assert.equal(apiKey, 14);
        return { apiVersion: 0, response: { body: syncResponse ?? encodeSyncGroupResponseV0(0, new Uint8Array()) } };
      },
    };
    const consumer = new KafkaConsumer(client, {
      groupId: 'group-a',
      sessionTimeoutMs: 100,
      heartbeatIntervalMs: 10,
    });
    consumer.subscribe(['orders']);
    return consumer;
  };

  const failedJoin = makeJoinConsumer({ joinResponse: encodeJoinGroupResponseV1({
    errorCode: 14,
    generationId: -1,
    protocolName: null,
    leader: '',
    memberId: '',
    members: [],
  }) });
  await assert.rejects(failedJoin.joinAndSync(), (error) => error instanceof KafkaBrokerError && error.errorCode === 14);

  const unsupportedProtocol = makeJoinConsumer({ joinResponse: encodeJoinGroupResponseV1({
    errorCode: 0,
    generationId: 4,
    protocolName: 'unsupported-strategy',
    leader: 'member-a',
    memberId: 'member-a',
    members: [],
  }) });
  await assert.rejects(unsupportedProtocol.joinAndSync(), /selected unsupported consumer protocol/u);

  const failedSync = makeJoinConsumer({ syncResponse: encodeSyncGroupResponseV0(5, new Uint8Array()) });
  await assert.rejects(failedSync.joinAndSync(), (error) => error instanceof KafkaBrokerError && error.errorCode === 5);

  const commitClient = {
    metadataSnapshot: metadata(1),
    async requestBrokerWithVersion(_coordinator, _apiKey, _versions, bodyForVersion) {
      bodyForVersion(10);
      return { apiVersion: 10, response: { body: encodeOffsetCommitResponse(10, [{
        topicId: 'AwMDAwMDAwMDAwMDAwMDAw',
        partitions: [{ partitionIndex: 0, errorCode: 0 }],
      }]) } };
    },
  };
  const unknownTopicCommit = new KafkaConsumer(commitClient, { groupId: 'group-a' });
  unknownTopicCommit.currentCoordinator = broker;
  unknownTopicCommit.memberId = 'member-a';
  unknownTopicCommit.generationId = 4;
  unknownTopicCommit.currentAssignment = [{ topic: 'orders', partition: 0 }];
  unknownTopicCommit.positions.set('orders\u00000', 11n);
  await assert.rejects(unknownTopicCommit.commit(), /unknown topic ID/u);

  const failedCommitClient = {
    metadataSnapshot: metadata(1),
    async requestBrokerWithVersion(_coordinator, _apiKey, _versions, bodyForVersion) {
      bodyForVersion(2);
      return { apiVersion: 2, response: { body: encodeOffsetCommitResponse(2, [{
        name: 'orders',
        partitions: [{ partitionIndex: 0, errorCode: 5 }],
      }]) } };
    },
  };
  const failedCommit = new KafkaConsumer(failedCommitClient, { groupId: 'group-a' });
  failedCommit.currentCoordinator = broker;
  failedCommit.memberId = 'member-a';
  failedCommit.generationId = 4;
  failedCommit.currentAssignment = [{ topic: 'orders', partition: 0 }];
  failedCommit.positions.set('orders\u00000', 11n);
  await assert.rejects(failedCommit.commit(), (error) => error instanceof KafkaBrokerError && error.errorCode === 5);

  const failedLeave = makeConsumer({ enableAutoCommit: false });
  failedLeave.consumer.subscribe(['orders']);
  await failedLeave.consumer.poll();
  failedLeave.client.requestBrokerWithVersion = async (_coordinator, apiKey) => {
    assert.equal(apiKey, 13);
    return { apiVersion: 0, response: { body: encodeLeaveGroupResponse(0, { errorCode: 5 }) } };
  };
  await assert.rejects(failedLeave.consumer.close(), (error) => error instanceof KafkaBrokerError && error.errorCode === 5);
});

test('consumer commit and reset-offset paths handle empty and omitted responses', async () => {
  const idle = new KafkaConsumer({ async requestBrokerWithVersion() {
    assert.fail('empty positions do not send OffsetCommit');
  } }, { groupId: 'group-a' });
  idle.memberId = 'member-a';
  idle.generationId = 1;
  await idle.commit();

  const unassigned = new KafkaConsumer({ async requestBrokerWithVersion() {
    assert.fail('positions outside the current assignment do not send OffsetCommit');
  } }, { groupId: 'group-a' });
  unassigned.memberId = 'member-a';
  unassigned.generationId = 1;
  unassigned.positions.set('stale\u00000', 9n);
  await unassigned.commit();

  const omittedResponse = makeAssignedConsumer();
  omittedResponse.client.requestBrokerWithVersion = async (_broker, _apiKey, _versions, bodyForVersion) => {
    bodyForVersion(1);
    return { apiVersion: 1, response: { body: encodeListOffsetsResponse(1, { throttleTimeMs: 0, topics: [] }) } };
  };
  await assert.rejects(omittedResponse.consumer.fetchResetPositions([{ topic: 'orders', partition: 0 }]), /ListOffsets response omitted/u);

  const failedResponse = makeAssignedConsumer();
  failedResponse.client.requestBrokerWithVersion = async (_broker, _apiKey, _versions, bodyForVersion) => {
    bodyForVersion(1);
    return { apiVersion: 1, response: { body: encodeListOffsetsResponse(1, {
      throttleTimeMs: 0,
      topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 5, timestamp: -1n, offset: -1n }] }],
    }) } };
  };
  await assert.rejects(failedResponse.consumer.fetchResetPositions([{ topic: 'orders', partition: 0 }]),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 5);
});

test('consumer commits require exactly one acknowledgement per requested partition', async (t) => {
  const ids = {
    orders: topicId,
    payments: 'AgICAgICAgICAgICAgICAg',
    inventory: 'AwMDAwMDAwMDAwMDAwMDAw',
  };
  const topicResponse = (name, partitions) => ({
    name, topicId: ids[name],
    partitions: partitions.map((partitionIndex) => ({ partitionIndex, errorCode: 0 })),
  });
  const metadataSnapshot = {
    topics: Object.entries(ids).map(([name, id]) => ({ name, topicId: id })),
  };
  for (const version of [2, 8, 10]) {
    let responseTopics;
    const consumer = new KafkaConsumer({
      metadataSnapshot,
      async requestBrokerWithVersion(_broker, apiKey, _versions, bodyForVersion) {
        assert.equal(apiKey, 8);
        bodyForVersion(version);
        return { apiVersion: version, response: { body: encodeOffsetCommitResponse(version, responseTopics) } };
      },
    }, { groupId: 'commit-acknowledgements', enableAutoCommit: false });
    t.after(() => consumer.close());
    consumer.currentCoordinator = broker;
    consumer.manualAssignmentActive = true;
    consumer.currentAssignment = [
      { topic: 'orders', partition: 0 }, { topic: 'orders', partition: 1 }, { topic: 'payments', partition: 0 },
    ];
    for (const { topic, partition } of consumer.currentAssignment) {
      consumer.positions.set(`${topic}\u0000${partition}`, 3n);
    }
    consumer.lastSuccessfulCommitMs = 0;
    for (const [topics, expected] of [
      [[], /omitted orders partition 0/u],
      [[topicResponse('orders', [0, 1])], /omitted payments partition 0/u],
      [[topicResponse('orders', [0]), topicResponse('payments', [0])], /omitted orders partition 1/u],
      [[topicResponse('orders', [0, 0])], /unexpected or duplicate orders partition 0/u],
      [[topicResponse('orders', [0]), topicResponse('orders', [1])], /unexpected or duplicate topic orders/u],
      [[topicResponse('orders', [2])], /unexpected or duplicate orders partition 2/u],
      [[topicResponse('inventory', [0])], /unexpected or duplicate topic inventory/u],
    ]) {
      responseTopics = topics;
      await assert.rejects(consumer.commit(), expected);
      assert.equal(consumer.lastSuccessfulCommitMs, 0);
    }
    responseTopics = [topicResponse('payments', [0]), topicResponse('orders', [1, 0])];
    await consumer.commit();
    assert.ok(consumer.lastSuccessfulCommitMs > 0);
  }
});

test('consumer waits for stable offsets when loading positions and querying commits', async () => {
  const response = (errorCode, offset = 7n) => offsetFetchGroupResponse([{
    topicId,
    partitions: [{
      partitionIndex: 0, committedOffset: offset, committedLeaderEpoch: 4, metadata: null, errorCode,
    }],
  }]);
  const partitions = [{ topic: 'orders', partition: 0 }];
  for (const loadPositions of [true, false]) {
    const { consumer, requests, offsetFetchCount } = makePositionLoader({ responses: [response(88, 3n), response(0)] });
    const result = loadPositions ? await consumer.loadPositions() : await consumer.committed(partitions);
    assert.equal(offsetFetchCount(), 2);
    for (const { apiVersion, body } of requests) {
      assert.equal(decodeOffsetFetchRequest(apiVersion, body).requireStable, true);
    }
    if (loadPositions) {
      assert.equal(consumer.positions.get('orders\u00000'), 7n);
    } else {
      assert.equal(result[0]?.offset, 7n);
    }
    await consumer.close({ groupMembershipOperation: 'REMAIN_IN_GROUP' });
  }

  const expired = makePositionLoader({ responses: [response(88)] });
  await assert.rejects(expired.consumer.loadPositions(true, undefined, Date.now() - 1),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 88);
  assert.equal(expired.offsetFetchCount(), 1);
  const expiredQuery = makePositionLoader({ responses: [response(88)] });
  await assert.rejects(expiredQuery.consumer.fetchCommittedOffsets(partitions, true, undefined, Date.now() - 1),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 88);

  const omitted = makePositionLoader({ responses: [offsetFetchGroupResponse([])] });
  omitted.consumer.fetchResetPositions = async () => { assert.fail('missing responses must not reset offsets'); };
  await assert.rejects(omitted.consumer.loadPositions(), /OffsetFetch response omitted orders partition 0/u);
  assert.equal(omitted.consumer.positions.size, 0);

  const controller = new AbortController();
  const reason = new Error('stop waiting');
  const aborted = makePositionLoader({
    responses: [response(88)],
    onOffsetFetch: () => controller.abort(reason),
  });
  await assert.rejects(aborted.consumer.loadPositions(true, controller.signal), (error) => error === reason);
  assert.equal(aborted.offsetFetchCount(), 1);
});

test('offset fetches include active consumer and Streams member identities', async () => {
  const partition = { topic: 'orders', partition: 0 };
  const responseTopic = {
    topicId, partitions: [{ partitionIndex: 0, committedOffset: 7n, committedLeaderEpoch: 4, metadata: null, errorCode: 0 }],
  };
  for (const mode of ['consumer', 'streams', 'manual']) {
    const { consumer, requests } = makePositionLoader({
      groupProtocol: 'consumer', responses: [offsetFetchGroupResponse([responseTopic])],
    });
    consumer.memberId = 'member-a';
    consumer.memberEpoch = 4;
    consumer.consumerGroupJoined = true;
    consumer.manualAssignmentActive = mode !== 'consumer';
    if (mode === 'streams') {consumer.setStreamsGroupMetadata('streams-a', 5);}
    const offsets = await consumer.fetchCommittedOffsets([partition], true);
    assert.equal(offsets.get('orders\u00000').offset, 7n);
    const { apiVersion, body } = requests[0];
    const request = decodeOffsetFetchRequest(apiVersion, body);
    assert.equal(request.requireStable, true);
    const expectedMember = {
      consumer: { memberId: 'member-a', memberEpoch: 4 },
      streams: { memberId: 'streams-a', memberEpoch: 5 },
      manual: { memberId: null, memberEpoch: -1 },
    }[mode];
    assert.deepEqual(request.groups[0], {
      groupId: 'group-a', ...expectedMember,
      topics: [{ name: null, topicId, partitions: [0] }],
    });
    await consumer.close({ groupMembershipOperation: 'REMAIN_IN_GROUP' });
  }
});

test('consumer rejects malformed offset fetch responses before applying or retrying offsets', async () => {
  const partition = (partitionIndex, errorCode = 0) => ({
    partitionIndex, committedOffset: 7n, committedLeaderEpoch: 4, metadata: null, errorCode,
  });
  const topic = (partitions) => ({ topicId, partitions });
  const cases = [
    [[], /omitted orders partition 0/u],
    [[topic([partition(0), partition(0)])], /unexpected or duplicate orders partition 0/u],
    [[topic([partition(0)]), topic([])], /unexpected or duplicate topic orders/u],
    [[topic([partition(1, 88)])], /unexpected or duplicate orders partition 1/u],
    [[{ topicId: 'AwMDAwMDAwMDAwMDAwMDAw', partitions: [] }], /unknown topic ID/u],
  ];
  for (const [topics, expected] of cases) {
    for (const loadPositions of [true, false]) {
      const { consumer, offsetFetchCount } = makePositionLoader({ responses: [offsetFetchGroupResponse(topics)] });
      const operation = loadPositions
        ? consumer.loadPositions()
        : consumer.committed([{ topic: 'orders', partition: 0 }]);
      await assert.rejects(operation, expected);
      assert.equal(offsetFetchCount(), 1);
      assert.equal(consumer.positions.size, 0);
      await consumer.close({ groupMembershipOperation: 'REMAIN_IN_GROUP' });
    }
  }
});

test('consumer skips missing partition positions and ignores reset results after reassignment', async () => {
  const { consumer, requests } = makeConsumer();
  consumer.currentCoordinator = broker;
  consumer.currentAssignment = [
    { topic: 'orders', partition: 0 },
    { topic: 'orders', partition: 1 },
  ];
  consumer.memberId = 'member-a';
  consumer.generationId = 4;
  consumer.positions.set('orders\u00001', 12n);
  await consumer.commit();
  assert.ok(requests.some(({ apiKey }) => apiKey === 8));

  const positionLoader = makeConsumer();
  positionLoader.consumer.currentCoordinator = broker;
  positionLoader.consumer.currentAssignment = [{ topic: 'orders', partition: 0 }];
  positionLoader.consumer.assignmentRevision = 1;
  const requestBrokerWithVersion = positionLoader.client.requestBrokerWithVersion.bind(positionLoader.client);
  positionLoader.client.requestBrokerWithVersion = async (...args) => {
    const result = await requestBrokerWithVersion(...args);
    if (args[1] === 2) {positionLoader.consumer.assignmentRevision += 1;}
    return result;
  };
  await positionLoader.consumer.loadPositions();
  assert.equal(positionLoader.consumer.positions.has('orders\u00000'), false);

  const resetDuringFetch = makeAssignedConsumer({
    fetchResponse: () => encodeFetchResponse(16, [{ topicId, partitions: [{
      partitionIndex: 0, errorCode: 1, highWatermark: 0n, lastStableOffset: 0n,
      abortedTransactions: null, records: null,
    }] }]),
  });
  const fetchBrokerWithVersion = resetDuringFetch.client.requestBrokerWithVersion.bind(resetDuringFetch.client);
  resetDuringFetch.client.requestBrokerWithVersion = async (...args) => {
    const result = await fetchBrokerWithVersion(...args);
    if (args[1] === 2) {resetDuringFetch.consumer.assignmentRevision += 1;}
    return result;
  };
  assert.deepEqual(await resetDuringFetch.consumer.fetchAssignedPartitions(), []);
  assert.equal(resetDuringFetch.consumer.positions.get('orders\u00000'), 0n);
});

test('consumer retries transient coordinator lookup errors within the session timeout', async (t) => {
  let clockMs = 0;
  t.mock.method(Date, 'now', () => clockMs);
  t.mock.method(globalThis, 'setTimeout', (callback, delay, ...args) => {
    clockMs += Number(delay ?? 0);
    queueMicrotask(() => callback(...args));
    return {};
  });

  let attempts = 0;
  const consumer = new KafkaConsumer({
    async requestBootstrapBroker() {
      attempts += 1;
      return { body: encodeFindCoordinatorResponseV0(broker, attempts < 3 ? 15 : 0) };
    },
  }, { groupId: 'coordinator-retry', sessionTimeoutMs: 300, heartbeatIntervalMs: 50 });

  assert.deepEqual(await consumer.findCoordinator(), broker);
  assert.equal(attempts, 3);
  await consumer.close();

  let unavailableAttempts = 0;
  const unavailable = new KafkaConsumer({
    async requestBootstrapBroker() {
      unavailableAttempts += 1;
      return { body: encodeFindCoordinatorResponseV0(broker, 15) };
    },
  }, { groupId: 'missing-coordinator', sessionTimeoutMs: 30, heartbeatIntervalMs: 10 });

  const unavailableLookup = unavailable.findCoordinator();
  await assert.rejects(unavailableLookup,
    (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  assert.equal(unavailableAttempts, 2);
  await unavailable.close();

  let transportAttempts = 0;
  const transportReset = new KafkaConsumer({
    async requestBootstrapBroker() {
      transportAttempts += 1;
      if (transportAttempts < 3) {
        throw new KafkaTransportError('bootstrap connection reset');
      }
      return { body: encodeFindCoordinatorResponseV0(broker, 0) };
    },
  }, { groupId: 'coordinator-transport-retry', sessionTimeoutMs: 500, heartbeatIntervalMs: 50 });
  assert.deepEqual(await transportReset.findCoordinator(), broker);
  assert.equal(transportAttempts, 3);
  await transportReset.close();
});

test('coordinator lookup preserves permanent failures and expired retry deadlines', async () => {
  const permanent = new Error('invalid response');
  const transport = new KafkaTransportError('connection reset');
  const scenarios = [
    [async () => {throw permanent;}, (cause) => cause === permanent],
    [async () => {throw transport;}, (cause) => cause === transport],
    [async () => ({body: encodeFindCoordinatorResponseV0(broker, 42)}),
      (cause) => cause instanceof KafkaBrokerError && cause.errorCode === 42],
    [async () => ({body: encodeFindCoordinatorResponseV0(broker, 15)}),
      (cause) => cause instanceof KafkaBrokerError && cause.errorCode === 15],
  ];
  for (const [requestBootstrapBroker, expected] of scenarios) {
    const consumer = new KafkaConsumer({async connect() {}, requestBootstrapBroker}, {groupId: 'lookup-deadline'});
    try {
      await assert.rejects(consumer.findCoordinator(Date.now() - 1), expected);
    } finally {
      await consumer.close();
    }
  }
});

test('consumer heartbeat and coordinator helpers handle edge paths', async () => {
  const pollConsumer = new KafkaConsumer({ async connect() {} }, { groupId: 'poll-position-error' });
  pollConsumer.subscribe(['orders']);
  pollConsumer.needsRejoin = false;
  pollConsumer.currentAssignment = [{ topic: 'orders', partition: 0 }];
  pollConsumer.loadPositions = async () => {};
  await assert.rejects(pollConsumer.poll(), /could not load positions/u);
  await pollConsumer.refreshConsumerGroupAssignment();
  await pollConsumer.leaveConsumerGroup();
  assert.deepEqual(await pollConsumer.resolveTopicIds([]), new Map());
  await pollConsumer.close();

  const heartbeatConsumer = new KafkaConsumer({ async connect() {} }, {
    groupId: 'heartbeat-convergence',
    groupProtocol: 'consumer',
  });
  heartbeatConsumer.subscribedTopics = ['orders'];
  heartbeatConsumer.memberId = 'member-a';
  heartbeatConsumer.memberEpoch = 1;
  heartbeatConsumer.consumerGroupJoined = true;
  heartbeatConsumer.consumerHeartbeatIntervalMs = 5_000;
  heartbeatConsumer.heartbeatTimer = setInterval(() => {}, 60_000);
  let heartbeatAttempts = 0;
  heartbeatConsumer.requestConsumerGroupHeartbeat = async () => {
    heartbeatConsumer.consumerGroupAssignment = [{
      topicId,
      partitions: [heartbeatAttempts % 2],
    }];
    heartbeatAttempts += 1;
    return {
      errorCode: 0,
      errorMessage: null,
      memberId: 'member-a',
      memberEpoch: heartbeatAttempts,
      heartbeatIntervalMs: 5_000,
      assignment: null,
    };
  };
  await assert.rejects(heartbeatConsumer.runConsumerGroupHeartbeats(), /did not converge/u);
  assert.equal(heartbeatAttempts, 5);
  heartbeatConsumer.memberId = '';
  heartbeatConsumer.consumerGroupJoined = false;
  await heartbeatConsumer.close();

  const timerConsumer = new KafkaConsumer({ async connect() {} }, { groupId: 'heartbeat-timer' });
  const originalRunHeartbeatNow = timerConsumer.runHeartbeatNow;
  let scheduledHeartbeats = 0;
  timerConsumer.runHeartbeatNow = () => {
    scheduledHeartbeats += 1;
    return Promise.resolve();
  };
  timerConsumer.startHeartbeats(2);
  await new Promise((resolve) => setTimeout(resolve, 15));
  timerConsumer.stopHeartbeats();
  assert.ok(scheduledHeartbeats > 0);
  timerConsumer.runHeartbeatNow = originalRunHeartbeatNow;
  const pendingHeartbeat = Promise.resolve();
  timerConsumer.heartbeatTask = pendingHeartbeat;
  assert.equal(timerConsumer.runHeartbeatNow(), pendingHeartbeat);
  timerConsumer.heartbeatTask = undefined;
  await timerConsumer.close();

  const closingConsumer = new KafkaConsumer({ async connect() {} }, { groupId: 'close-heartbeat-race' });
  let heartbeatCallback;
  const originalSetInterval = globalThis.setInterval;
  globalThis.setInterval = (callback, delay, ...args) => {
    heartbeatCallback = callback;
    return Reflect.apply(originalSetInterval, globalThis, [callback, delay, ...args]);
  };
  try {
    closingConsumer.startHeartbeats(60_000);
  } finally {
    globalThis.setInterval = originalSetInterval;
  }
  let releasePollQueue;
  closingConsumer.pollQueue = new Promise((resolve) => {
    releasePollQueue = resolve;
  });
  let closingHeartbeatAttempts = 0;
  closingConsumer.runHeartbeatNow = () => {
    closingHeartbeatAttempts += 1;
    return Promise.resolve();
  };
  const closing = closingConsumer.close();
  try {
    heartbeatCallback?.();
    closingConsumer.startHeartbeats(2);
    assert.equal(closingHeartbeatAttempts, 0);
    assert.equal(closingConsumer.heartbeatTimer, undefined);
    assert.equal(closingConsumer.closed, false);
  } finally {
    releasePollQueue();
    await closing;
    closingConsumer.stopHeartbeats();
  }
  assert.equal(closingConsumer.closed, true);

  const leavingConsumer = new KafkaConsumer({ async connect() {} }, {
    groupId: 'leave-error',
    groupProtocol: 'consumer',
  });
  leavingConsumer.memberId = 'member-a';
  leavingConsumer.consumerGroupJoined = true;
  leavingConsumer.requestConsumerGroupHeartbeat = async () => ({
    errorCode: 15,
    errorMessage: 'coordinator unavailable',
  });
  await assert.rejects(leavingConsumer.leaveConsumerGroup(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 15);
  leavingConsumer.memberId = '';
  leavingConsumer.consumerGroupJoined = false;
  await leavingConsumer.close();

  const routeRequests = [];
  const routedConsumer = new KafkaConsumer({
    async requestBootstrapBroker(apiKey) {
      routeRequests.push(['bootstrap', apiKey]);
      return { body: encodeFindCoordinatorResponseV0(broker, 0) };
    },
    async requestBroker(coordinator, apiKey, versions, body) {
      routeRequests.push(['broker', coordinator, apiKey, versions, body]);
      return { body: new Uint8Array() };
    },
    async requestBrokerWithVersion(coordinator, apiKey, versions, bodyForVersion) {
      routeRequests.push(['versioned', coordinator, apiKey, versions, bodyForVersion(0)]);
      return { apiVersion: 0, response: { body: new Uint8Array() } };
    },
  }, { groupId: 'request-routing' });
  await routedConsumer.requestCoordinator(8, 2, Uint8Array.of(1));
  await routedConsumer.requestCoordinatorWithVersion(8, { minimum: 0, maximum: 0 }, () => Uint8Array.of(2));
  assert.deepEqual(routeRequests.map(([kind]) => kind), ['bootstrap', 'broker', 'versioned']);
  await routedConsumer.close();
});

test('consumer rejoins when SyncGroup reports a rebalance or loses its connection', async () => {
  for (const failure of [27, 22, 25, new KafkaTransportError('connection closed')]) {
    let joins = 0;
    let syncs = 0;
    const client = {
      async requestBootstrapBroker() { return { body: encodeFindCoordinatorResponseV0(broker, 0) }; },
      async requestBrokerWithVersion() {
        joins += 1;
        const joined = encodeJoinGroupResponseV1({
          errorCode: 0, generationId: joins, protocolName: 'range', leader: 'member-a', memberId: 'member-a',
          members: [{ memberId: 'member-a', metadata: encodeConsumerSubscriptionV0(['orders']) }],
        });
        return { apiVersion: 1, response: { body: joined } };
      },
      async requestBroker() {
        syncs += 1;
        if (syncs === 1 && failure instanceof Error) { throw failure; }
        return { body: encodeSyncGroupResponseV0(syncs === 1 ? failure : 0,
          encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0] }])) };
      },
    };
    const consumer = new KafkaConsumer(client, { groupId: 'retry-sync', sessionTimeoutMs: 1000, heartbeatIntervalMs: 100 });
    consumer.subscribe(['orders']);
    consumer.assignClassicGroupPartitions = async () => [];
    consumer.loadPositions = async () => {};
    consumer.startHeartbeats = () => {};
    try {
      await consumer.joinAndSync();
      assert.equal(joins, 2);
      assert.equal(syncs, 2);
      assert.deepEqual(consumer.currentAssignment, [{ topic: 'orders', partition: 0 }]);
    } finally {
      await consumer.close({ timeoutMs: 100, groupMembershipOperation: 'REMAIN_IN_GROUP' }).catch(() => undefined);
    }
  }
});

test('consumer retries transient JoinGroup membership errors', async () => {
  for (const failure of [22, 25, 27]) {
    let joins = 0;
    const client = {
      async requestBootstrapBroker() { return { body: encodeFindCoordinatorResponseV0(broker, 0) }; },
      async requestBrokerWithVersion() {
        joins += 1;
        return { apiVersion: 1, response: { body: encodeJoinGroupResponseV1({
          errorCode: joins === 1 ? failure : 0, generationId: joins, protocolName: 'range',
          leader: 'member-a', memberId: 'member-a',
          members: [{ memberId: 'member-a', metadata: encodeConsumerSubscriptionV0(['orders']) }],
        }) } };
      },
      async requestBroker() {
        return { body: encodeSyncGroupResponseV0(0, encodeConsumerAssignmentV0([])) };
      },
    };
    const consumer = new KafkaConsumer(client, { groupId: 'retry-join', sessionTimeoutMs: 1000, heartbeatIntervalMs: 100 });
    consumer.subscribe(['orders']);
    consumer.assignClassicGroupPartitions = async () => [];
    consumer.loadPositions = async () => {};
    consumer.startHeartbeats = () => {};
    try {
      await consumer.joinAndSync();
      assert.equal(joins, 2);
    } finally {
      await consumer.close({ timeoutMs: 100, groupMembershipOperation: 'REMAIN_IN_GROUP' }).catch(() => undefined);
    }
  }
});

test('committed offset queries join subscriptions and surface coordinator and partition errors', async () => {
  const partitions = [{ topic: 'orders', partition: 0 }];
  const response = (errorCode = 0, partitionError = 0, committedOffset = 7n) => offsetFetchGroupResponse([{
    topicId, partitions: [{ partitionIndex: 0, committedOffset, committedLeaderEpoch: 4,
      metadata: 'checkpoint', errorCode: partitionError }],
  }], errorCode);
  for (const [responses, errorCode, attempts] of [
    [[response(16)], 16, 1],
    [[response(0, 16)], 16, 1],
    [[response(0, 100), response(0, 100)], 100, 2],
  ]) {
    const { consumer, offsetFetchCount, metadataFetchCount } = makePositionLoader({ responses });
    let joins = 0;
    consumer.subscribedTopics = ['orders'];
    consumer.ensureGroupAssignment = async () => {joins += 1;};
    try {
      await assert.rejects(consumer.committed(partitions), (error) =>
        error instanceof KafkaBrokerError && error.errorCode === errorCode);
      assert.equal(joins, 1);
      assert.equal(offsetFetchCount(), attempts);
      assert.equal(metadataFetchCount(), attempts - 1);
      if (errorCode === 16) {assert.equal(consumer.currentCoordinator, undefined);}
    } finally {
      await consumer.close({ groupMembershipOperation: 'REMAIN_IN_GROUP' });
    }
  }

  const { consumer } = makePositionLoader({ responses: [response(0, 0, -1n)] });
  try {
    assert.deepEqual(await consumer.committed(partitions), [{ ...partitions[0],
      offset: null, leaderEpoch: null, metadata: null }]);
  } finally {
    await consumer.close({ groupMembershipOperation: 'REMAIN_IN_GROUP' });
  }
});

test('consumer falls back from unavailable and out-of-range preferred replicas', async (t) => {
  const metadataValue = metadata(1);
  const replica = { nodeId: 2, host: 'broker-b', port: 9092 };
  metadataValue.brokers.push(replica);
  let response = { errorCode: 0, preferredReadReplica: 2 };
  const { consumer, client, requests } = makeAssignedConsumer({
    metadataValue,
    fetchResponse: () => encodeFetchResponse(16, [{ topicId, partitions: [{
      partitionIndex: 0, highWatermark: 0n, lastStableOffset: 0n,
      abortedTransactions: null, records: null, ...response,
    }] }]),
  });
  t.after(() => consumer.close({ timeoutMs: 0 }));
  const key = 'orders\u00000';
  assert.deepEqual(await consumer.fetchAssignedPartitions(), []);
  assert.equal(consumer.preferredReadReplicas.get(key).nodeId, 2);
  response = { errorCode: 1, preferredReadReplica: -1 };
  const request = client.requestBrokerWithVersion;
  client.requestBrokerWithVersion = async (...args) => {
    if (args[0].nodeId === 1) {
      response = { errorCode: 0, preferredReadReplica: -1 };
    }
    return request(...args);
  };
  assert.deepEqual(await consumer.fetchAssignedPartitions(), []);
  assert.deepEqual(requests.map(({ coordinator }) => coordinator.nodeId), [1, 2, 1]);
  assert.equal(consumer.preferredReadReplicas.has(key), false);
  client.requestBrokerWithVersion = request;

  for (const preferred of [
    { nodeId: 2, expiresAt: -1 },
    { nodeId: 1, expiresAt: Infinity },
    { nodeId: 9, expiresAt: Infinity },
  ]) {
    consumer.preferredReadReplicas.set(key, preferred);
    assert.deepEqual(await consumer.fetchAssignedPartitions(), []);
    assert.equal(requests.at(-1).coordinator.nodeId, 1);
    assert.equal(consumer.preferredReadReplicas.has(key), false);
  }

  consumer.preferredReadReplicas.set(key, { nodeId: 2, expiresAt: Infinity });
  const failure = new KafkaProtocolError('replica response failed');
  client.requestBrokerWithVersion = async () => { throw failure; };
  await assert.rejects(consumer.fetchAssignedPartitions(), (cause) => cause === failure);
  assert.equal(consumer.preferredReadReplicas.has(key), false);
});
