import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  KafkaGroupCoordinator,
  KafkaStreamsTopologyDescriptionPermanentFailure,
} from '../dist/broker/group-coordinator.js';
import { decodeConsumerAssignment, encodeConsumerAssignmentV0, encodeConsumerSubscriptionV0 } from '../dist/protocol/consumer.js';
import {
  encodeConsumerGroupClassicMemberMetadata,
  encodeConsumerGroupRecordKey,
  encodeConsumerGroupRecordValue,
} from '../dist/protocol/consumer-group-record.js';
import { KafkaEncoder } from '../dist/protocol/codec.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';
import { encodeShareGroupRecordValue } from '../dist/protocol/share-group-record.js';
import { encodeStreamsGroupRecordValue } from '../dist/protocol/streams-group-record.js';
import { policyViolation } from '../dist/protocol/error-codes.js';
import { KafkaLogManager } from '../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';
import { KafkaProduceError } from '../dist/errors.js';
import { KafkaStreamsStickyTaskAssignor } from '../dist/broker/streams-group-assignor.js';
import { newConsumerGroupMemberState, newConsumerGroupState } from '../dist/broker/consumer-group-state.js';
import { newShareGroupMemberState, newShareGroupState } from '../dist/broker/share-group-state.js';
import { newStreamsGroupMemberState, newStreamsGroupState, streamsGroupMetadataWrite } from '../dist/broker/streams-group-state.js';

const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const broker = { nodeId: 1, host: 'localhost', port: 9092 };

async function createFixture(t, options = {}, additionalTopics = []) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-group-coordinator-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  await logManager.createTopicIfAbsent('orders', 2, 100);
  for (const [name, partitions, replicationFactor] of additionalTopics) {
    await logManager.createTopicIfAbsent(name, partitions, replicationFactor);
  }
  const coordinator = await KafkaGroupCoordinator.open(logManager, broker, true, {
    consumerHeartbeatIntervalMs: 25,
    consumerSessionTimeoutMs: 60_000,
    shareGroupHeartbeatIntervalMs: 25,
    shareGroupSessionTimeoutMs: 60_000,
    streamsGroupHeartbeatIntervalMs: 25,
    streamsGroupSessionTimeoutMs: 60_000,
    streamsGroupInternalTopicCreationTimeoutMs: 100,
    ...options,
  });
  t.after(async () => {
    await coordinator.close();
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });
  return { coordinator, logManager };
}

async function withUnavailableOffsetsPartition(coordinator, partition, operation) {
  const logManager = coordinator.logManager;
  const originalGetTopic = logManager.getTopic;
  const localPartitions = originalGetTopic.call(logManager, '__consumer_offsets');
  assert.ok(localPartitions?.[partition]);
  const unavailablePartitions = [...localPartitions];
  unavailablePartitions[partition] = undefined;
  logManager.getTopic = function getTopicWithUnavailableOffsetsPartition(name) {
    return name === '__consumer_offsets'
      ? unavailablePartitions
      : originalGetTopic.call(this, name);
  };
  try {
    return await operation();
  } finally {
    logManager.getTopic = originalGetTopic;
  }
}

function consumerHeartbeat(groupId, overrides = {}) {
  const memberEpoch = overrides.memberEpoch ?? 0;
  return {
    groupId,
    memberId: '',
    memberEpoch,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 30_000,
    subscribedTopicNames: ['orders'],
    subscribedTopicRegex: null,
    serverAssignor: null,
    topicPartitions: memberEpoch === 0 ? [] : null,
    ...overrides,
  };
}

test('consumer heartbeat retries the previous epoch only for still-owned partitions', async (t) => {
  const { coordinator, logManager } = await createFixture(t, {}, [['payments', 1, 1]]);
  const groupId = 'consumer-previous-epoch';
  const heartbeat = (overrides) => coordinator.consumerGroupHeartbeat(1,
    consumerHeartbeat(groupId, { memberId: 'member', serverAssignor: 'range', ...overrides }), 'client', 'localhost');
  const joined = await heartbeat({});
  assert.equal(joined.errorCode, 0);
  const original = joined.assignment?.topicPartitions;
  assert.ok(original);
  const updated = await heartbeat({ memberEpoch: joined.memberEpoch, subscribedTopicNames: ['orders', 'payments'],
    topicPartitions: original });
  assert.equal(updated.errorCode, 0);
  assert.ok(updated.memberEpoch > joined.memberEpoch);

  const retry = await heartbeat({ memberEpoch: joined.memberEpoch, subscribedTopicNames: null, topicPartitions: original });
  assert.equal(retry.errorCode, 0);
  assert.equal(retry.memberEpoch, updated.memberEpoch);
  const unknownTopic = logManager.getTopicId('payments');
  assert.ok(unknownTopic);
  const rejected = await heartbeat({ memberEpoch: joined.memberEpoch, subscribedTopicNames: null,
    topicPartitions: [{ topicId: unknownTopic, partitions: [99] }] });
  assert.equal(rejected.errorCode, 110);
  assert.equal((await heartbeat({ memberEpoch: joined.memberEpoch, subscribedTopicNames: null, topicPartitions: null }))
    .errorCode, 110);
});

test('group coordinator validates heartbeat, assignment, and topology settings', async () => {
  const logManager = { getTopic: () => [] };
  const invalidOptions = [
    { consumerHeartbeatIntervalMs: 0 },
    { consumerSessionTimeoutMs: 0 },
    { initialRebalanceDelayMs: -1 },
    { initialRebalanceDelayMs: 1.5 },
    { initialRebalanceDelayMs: 0x8000_0000 },
    { consumerMaxGroupSize: 0 },
    { shareGroupHeartbeatIntervalMs: 0 },
    { shareGroupSessionTimeoutMs: 0 },
    { shareGroupMaxSize: 0 },
    { streamsGroupHeartbeatIntervalMs: 0 },
    { streamsGroupSessionTimeoutMs: 0 },
    { streamsGroupMaxSize: 0 },
    { streamsGroupInternalTopicCreationTimeoutMs: -1 },
    { streamsGroupDefaultReplicationFactor: 0 },
    { consumerAssignors: [] },
    { consumerAssignors: ['missing'] },
    { streamsGroupTopologyDescriptionPlugin: {} },
  ];
  for (const options of invalidOptions) {
    await assert.rejects(KafkaGroupCoordinator.open(logManager, broker, false, options),
      /consumer group coordinator settings are invalid/u);
  }
});

test('classic initial rebalance delay defaults to three seconds and accepts a zero delay', async (t) => {
  const { coordinator } = await createFixture(t);
  const nativeSetTimeout = globalThis.setTimeout;
  let defaultDelay;
  globalThis.setTimeout = (callback, delay, ...args) => {
    if (delay === 3000) {
      defaultDelay = delay;
      return nativeSetTimeout(callback, 0, ...args);
    }
    return nativeSetTimeout(callback, delay, ...args);
  };
  try {
    const joined = await coordinator.joinGroup({
      groupId: 'classic-default-initial-delay',
      apiVersion: 1,
      memberId: '',
      sessionTimeoutMs: 10_000,
      rebalanceTimeoutMs: 10_000,
      protocolType: 'consumer',
      protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
    });
    assert.equal(defaultDelay, 3000);
    assert.equal(joined.errorCode, 0);
  } finally {
    globalThis.setTimeout = nativeSetTimeout;
  }

  const { coordinator: zeroDelayCoordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const joined = await zeroDelayCoordinator.joinGroup({
    groupId: 'classic-zero-initial-delay',
    apiVersion: 1,
    memberId: '',
    sessionTimeoutMs: 10_000,
    rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  });
  assert.equal(joined.errorCode, 0);
});

test('group coordinator reports group APIs unavailable before a follower has offsets partitions', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-group-coordinator-follower-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  const coordinator = await KafkaGroupCoordinator.open(logManager, broker, false);
  t.after(async () => {
    await coordinator.close();
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });

  assert.equal(coordinator.findCoordinator('consumer-group').errorCode, 15);
  assert.equal((await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('consumer-group'), 'client-a', '127.0.0.1')).errorCode, 15);
  assert.equal((await coordinator.shareGroupHeartbeat(0, {
    groupId: 'share-group', memberId: 'share-member', memberEpoch: 0,
    rackId: null, subscribedTopicNames: ['orders'],
  }, 'client-a', '127.0.0.1')).errorCode, 15);
  assert.equal((await coordinator.streamsGroupHeartbeat(0, {
    groupId: 'streams-group', memberId: 'streams-member', memberEpoch: 0,
  }, 'client-a', '127.0.0.1')).errorCode, 15);
  assert.equal((await coordinator.streamsGroupTopologyDescriptionUpdate({
    groupId: 'streams-group', memberId: 'streams-member', topologyEpoch: 0,
  })).errorCode, 15);
  assert.equal((await coordinator.alterShareGroupOffsets({
    groupId: 'share-group', topics: [],
  })).errorCode, 15);
  assert.equal((await coordinator.deleteShareGroupOffsets({
    groupId: 'share-group', topics: [],
  })).errorCode, 15);
  const offsetTopic = { name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 1n }] };
  const classicCommit = await coordinator.commitOffsets({ groupId: 'consumer-group', apiVersion: 9, topics: [offsetTopic] });
  assert.equal(classicCommit[0]?.partitions[0]?.errorCode, 15);
  const transactionalCommit = await coordinator.commitTransactionalOffsets({
    groupId: 'consumer-group', apiVersion: 9, topics: [offsetTopic],
  }, undefined);
  assert.equal(transactionalCommit[0]?.partitions[0]?.errorCode, 15);
  assert.equal((await coordinator.deleteOffsets({ groupId: 'consumer-group', topics: [] })).errorCode, 15);
  assert.equal((await coordinator.fetchOffsetsResult('consumer-group', [])).errorCode, 15);

  await logManager.ensureTopic('__consumer_offsets', 3);
  assert.equal(coordinator.findCoordinator('consumer-group').errorCode, 0);
});

test('group listings map classic and consumer states through state filters', async (t) => {
  const { coordinator } = await createFixture(t);
  const classicGroup = (groupId, state) => ({
    groupId,
    members: new Map(),
    joinWaiters: [],
    syncWaiters: [],
    assignments: new Map(),
    state,
    generationId: 1,
    leaderId: '',
    protocolType: 'consumer',
    protocolName: 'range',
    rebalanceTimer: undefined,
    initialRebalanceDelay: false,
  });
  coordinator.groups.set('preparing-listing', classicGroup('preparing-listing', 'preparing'));
  coordinator.groups.set('completing-listing', classicGroup('completing-listing', 'completing'));

  const consumerGroup = (groupId, groupEpoch, assignmentEpoch, state, memberEpoch) => ({
    groupId,
    members: state === 'Empty' ? new Map() : new Map([['member', {
      heartbeatTimer: undefined,
      currentAssignment: { state, memberEpoch },
    }]]),
    groupEpoch,
    assignmentEpoch,
  });
  coordinator.consumerGroups.set('empty-listing', consumerGroup('empty-listing', 0, 0, 'Empty', 0));
  coordinator.consumerGroups.set('assigning-listing', consumerGroup('assigning-listing', 2, 1, 0, 0));
  coordinator.consumerGroups.set('reconciling-listing', consumerGroup('reconciling-listing', 1, 1, 1, 1));

  assert.deepEqual(coordinator.listGroups(['preparingrebalance'], ['classic']).map(({ groupId, state }) => [groupId, state]), [
    ['preparing-listing', 'PreparingRebalance'],
  ]);
  assert.deepEqual(coordinator.describeGroups(['preparing-listing', 'completing-listing'], 6)
    .map(({ groupState }) => groupState), ['PreparingRebalance', 'CompletingRebalance']);
  assert.deepEqual(coordinator.listGroups(['empty', 'assigning', 'reconciling'], ['consumer'])
    .map(({ groupId, state }) => [groupId, state]), [
    ['assigning-listing', 'Assigning'],
    ['empty-listing', 'Empty'],
    ['reconciling-listing', 'Reconciling'],
  ]);

  const shareListing = await coordinator.shareGroupHeartbeat(1, {
    groupId: 'share-listing',
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  }, 'client', '127.0.0.1');
  assert.equal(shareListing.errorCode, 0);
  assert.equal(coordinator.listGroups([], ['classic']).some(({ groupId }) => groupId === 'share-listing'), false);
  assert.deepEqual(coordinator.listGroups(['stable'], ['share']).map(({ groupId, state }) => [groupId, state]), [
    ['share-listing', 'Stable'],
  ]);
});

test('consumer and share assignors keep missing topic subscriptions unassigned', async (t) => {
  const { coordinator } = await createFixture(t);
  const consumer = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat('missing-topic-consumer', {
    memberId: 'consumer-member',
    serverAssignor: 'range',
    subscribedTopicNames: ['not-created'],
  }), 'client-a', '127.0.0.1');
  assert.equal(consumer.errorCode, 0);
  assert.deepEqual(consumer.assignment?.topicPartitions, []);
  assert.deepEqual(coordinator.consumerGroups.get('missing-topic-consumer')?.targetAssignments.get(consumer.memberId), []);

  const share = await coordinator.shareGroupHeartbeat(1, {
    groupId: 'missing-topic-share',
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['not-created'],
  }, 'client-b', '127.0.0.2');
  assert.equal(share.errorCode, 0);
  assert.deepEqual(share.assignment, []);
});

test('share and Streams group heartbeats validate request boundaries', async (t) => {
  const { coordinator } = await createFixture(t);
  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    consumerHeartbeat('consumer-empty-member'), 'client', '127.0.0.1')).errorCode, 42);
  const shareRequest = {
    groupId: 'share-validation',
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  };
  const shareCases = [
    [0, shareRequest, 35],
    [1, { ...shareRequest, groupId: '' }, 42],
    [1, { ...shareRequest, memberId: '' }, 42],
    [1, { ...shareRequest, rackId: '' }, 42],
    [1, { ...shareRequest, memberEpoch: -2 }, 42],
    [1, { ...shareRequest, subscribedTopicNames: [''] }, 42],
    [1, { ...shareRequest, subscribedTopicNames: null }, 42],
    [1, { ...shareRequest, subscribedTopicNames: [] }, 42],
  ];
  for (const [apiVersion, request, errorCode] of shareCases) {
    assert.equal((await coordinator.shareGroupHeartbeat(apiVersion, request, 'client', '127.0.0.1')).errorCode,
      errorCode);
  }
  assert.equal((await coordinator.shareGroupHeartbeat(1, {
    ...shareRequest,
    memberEpoch: 1,
  }, 'client', '127.0.0.1')).errorCode, 69);

  const streamsRequest = {
    groupId: 'streams-validation',
    memberId: 'streams-member',
    memberEpoch: 1,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 1_000,
    topology: null,
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  };
  const streamsCases = [
    [2, streamsRequest, 35],
    [1, { ...streamsRequest, groupId: '' }, 24],
    [1, { ...streamsRequest, memberId: '' }, 24],
    [1, { ...streamsRequest, memberEpoch: -3 }, 42],
    [1, { ...streamsRequest, endpointInformationEpoch: -2 }, 42],
    [1, { ...streamsRequest, instanceId: '' }, 42],
    [1, { ...streamsRequest, rackId: '' }, 42],
    [1, { ...streamsRequest, rebalanceTimeoutMs: -2 }, 42],
    [1, { ...streamsRequest, memberEpoch: -2 }, 42],
    [1, { ...streamsRequest, memberEpoch: 0 }, 42],
    [1, { ...streamsRequest, memberEpoch: 0, topology: { epoch: 1, subtopologies: [] }, rebalanceTimeoutMs: 0 }, 42],
    [1, { ...streamsRequest, activeTasks: [] }, 42],
    [1, { ...streamsRequest, taskOffsets: [{ subtopologyId: '', partition: 0 }] }, 42],
  ];
  for (const [apiVersion, request, errorCode] of streamsCases) {
    assert.equal((await coordinator.streamsGroupHeartbeat(apiVersion, request, 'client', '127.0.0.1')).errorCode,
      errorCode);
  }
});

test('group heartbeat commits report coordinator loss after their group disappears', async (t) => {
  const { coordinator } = await createFixture(t);

  const consumerGroupId = 'consumer-commit-race';
  const consumerJoin = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat(consumerGroupId, { memberId: 'consumer-member' }), 'client-a', '127.0.0.1');
  assert.equal(consumerJoin.errorCode, 0);
  const consumerGroup = coordinator.consumerGroups.get(consumerGroupId);
  assert.ok(consumerGroup);
  const appendConsumerGroupRecords = coordinator.appendConsumerGroupRecords;
  coordinator.appendConsumerGroupRecords = async () => {
    coordinator.consumerGroups.delete(consumerGroupId);
    return true;
  };
  try {
    assert.equal((await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(consumerGroupId, {
      memberId: consumerJoin.memberId,
      memberEpoch: consumerJoin.memberEpoch,
      rackId: 'rack-b',
    }), 'client-b', '127.0.0.2')).errorCode, 15);
  } finally {
    coordinator.appendConsumerGroupRecords = appendConsumerGroupRecords;
    coordinator.consumerGroups.set(consumerGroupId, consumerGroup);
  }

  const shareGroupId = 'share-commit-race';
  const shareRequest = {
    groupId: shareGroupId,
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  };
  const shareJoin = await coordinator.shareGroupHeartbeat(1, shareRequest, 'client-a', '127.0.0.1');
  assert.equal(shareJoin.errorCode, 0);
  const shareGroup = coordinator.shareGroups.get(shareGroupId);
  assert.ok(shareGroup);
  const appendShareGroupRecords = coordinator.appendShareGroupRecords;
  coordinator.appendShareGroupRecords = async () => {
    coordinator.shareGroups.delete(shareGroupId);
    return true;
  };
  try {
    assert.equal((await coordinator.shareGroupHeartbeat(1, {
      ...shareRequest,
      memberEpoch: shareJoin.memberEpoch,
      rackId: 'rack-b',
    }, 'client-b', '127.0.0.2')).errorCode, 15);
  } finally {
    coordinator.appendShareGroupRecords = appendShareGroupRecords;
    coordinator.shareGroups.set(shareGroupId, shareGroup);
  }

  const streamsGroupId = 'streams-commit-race';
  const streamsHeartbeat = {
    groupId: streamsGroupId,
    memberId: 'streams-member',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 10_000,
    topology: {
      epoch: 1,
      subtopologies: [{
        subtopologyId: 'source',
        sourceTopics: ['orders'],
        sourceTopicRegex: [],
        stateChangelogTopics: [],
        repartitionSinkTopics: [],
        repartitionSourceTopics: [],
        copartitionGroups: [],
      }],
    },
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  };
  const streamsJoin = await coordinator.streamsGroupHeartbeat(1, streamsHeartbeat, 'client-a', '127.0.0.1');
  assert.equal(streamsJoin.errorCode, 0);
  const streamsGroup = coordinator.streamsGroups.get(streamsGroupId);
  assert.ok(streamsGroup);
  const appendStreamsGroupRecords = coordinator.appendStreamsGroupRecords;
  coordinator.appendStreamsGroupRecords = async () => {
    coordinator.streamsGroups.delete(streamsGroupId);
    return true;
  };
  try {
    assert.equal((await coordinator.streamsGroupHeartbeat(1, {
      ...streamsHeartbeat,
      memberEpoch: streamsJoin.memberEpoch,
      processId: 'changed-process',
    }, 'client-b', '127.0.0.2')).errorCode, 15);
  } finally {
    coordinator.appendStreamsGroupRecords = appendStreamsGroupRecords;
    coordinator.streamsGroups.set(streamsGroupId, streamsGroup);
  }
});

test('consumer and share heartbeats report members that disappear during persistence', async (t) => {
  const { coordinator } = await createFixture(t);

  const consumerJoinRaceGroupId = 'consumer-join-persist-race';
  const savedConsumerGroupAppend = coordinator.appendConsumerGroupRecords;
  try {
    coordinator.appendConsumerGroupRecords = async () => false;
    const failedJoin = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(consumerJoinRaceGroupId, {
      memberId: 'consumer-member',
    }), 'client-a', '127.0.0.1');
    assert.equal(failedJoin.errorCode, 15);

    coordinator.appendConsumerGroupRecords = async () => true;
    const missingPersistedMember = await coordinator.consumerGroupHeartbeat(1,
      consumerHeartbeat(consumerJoinRaceGroupId, { memberId: 'consumer-member' }), 'client-a', '127.0.0.1');
    assert.equal(missingPersistedMember.errorCode, 15);
  } finally {
    coordinator.appendConsumerGroupRecords = savedConsumerGroupAppend;
  }

  const consumerGroupId = 'consumer-persist-race';
  const consumerJoin = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(consumerGroupId, {
    memberId: 'consumer-member',
  }), 'client-a', '127.0.0.1');
  assert.equal(consumerJoin.errorCode, 0);
  const appendConsumerGroupRecords = coordinator.appendConsumerGroupRecords;
  coordinator.appendConsumerGroupRecords = async () => false;
  let failedConsumerUpdate;
  try {
    failedConsumerUpdate = await coordinator.updateConsumerGroupHeartbeat(1, consumerHeartbeat(consumerGroupId, {
      memberId: consumerJoin.memberId,
      memberEpoch: consumerJoin.memberEpoch,
    }), 'client-b', '127.0.0.2', coordinator.partitionFor(consumerGroupId));
  } finally {
    coordinator.appendConsumerGroupRecords = appendConsumerGroupRecords;
  }
  assert.equal(failedConsumerUpdate.errorCode, 15);
  coordinator.appendConsumerGroupRecords = async () => {
    coordinator.consumerGroups.delete(consumerGroupId);
    return true;
  };
  let consumerUpdate;
  try {
    consumerUpdate = await coordinator.updateConsumerGroupHeartbeat(1, consumerHeartbeat(consumerGroupId, {
      memberId: consumerJoin.memberId,
      memberEpoch: consumerJoin.memberEpoch,
    }), 'client-b', '127.0.0.2', coordinator.partitionFor(consumerGroupId));
  } finally {
    coordinator.appendConsumerGroupRecords = appendConsumerGroupRecords;
  }
  assert.equal(consumerUpdate.errorCode, 15);

  const shareGroupId = 'share-persist-race';
  const shareRequest = {
    groupId: shareGroupId,
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  };
  const shareJoin = await coordinator.shareGroupHeartbeat(1, shareRequest, 'client-a', '127.0.0.1');
  assert.equal(shareJoin.errorCode, 0);
  const appendShareGroupRecords = coordinator.appendShareGroupRecords;
  coordinator.appendShareGroupRecords = async () => false;
  let failedShareUpdate;
  try {
    failedShareUpdate = await coordinator.shareGroupHeartbeat(1, {
      ...shareRequest,
      memberEpoch: shareJoin.memberEpoch,
      subscribedTopicNames: null,
    }, 'client-b', '127.0.0.2');
  } finally {
    coordinator.appendShareGroupRecords = appendShareGroupRecords;
  }
  assert.equal(failedShareUpdate.errorCode, 15);
  coordinator.appendShareGroupRecords = async () => false;
  let failedShareLeave;
  try {
    failedShareLeave = await coordinator.shareGroupHeartbeat(1, {
      ...shareRequest,
      memberEpoch: -1,
      subscribedTopicNames: null,
    }, 'client-a', '127.0.0.1');
  } finally {
    coordinator.appendShareGroupRecords = appendShareGroupRecords;
  }
  assert.equal(failedShareLeave.errorCode, 15);
  const initializeShareGroupStatePartitions = coordinator.initializeShareGroupStatePartitions;
  coordinator.initializeShareGroupStatePartitions = async () => {
    coordinator.shareGroups.get(shareGroupId)?.members.delete(shareRequest.memberId);
    return 0;
  };
  let shareUpdate;
  try {
    shareUpdate = await coordinator.shareGroupHeartbeat(1, {
      ...shareRequest,
      memberEpoch: shareJoin.memberEpoch,
      subscribedTopicNames: null,
    }, 'client-b', '127.0.0.2');
  } finally {
    coordinator.initializeShareGroupStatePartitions = initializeShareGroupStatePartitions;
  }
  assert.equal(shareUpdate.errorCode, 15);
});

test('share group state initialization reports callback, result, and recovery failures', async (t) => {
  let initializeState = async () => [];
  const { coordinator } = await createFixture(t, {
    initializeShareGroupState: (...args) => initializeState(...args),
  });
  const request = {
    groupId: 'share-state-initialization',
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  };

  initializeState = async () => { throw new Error('state initializer unavailable'); };
  assert.equal((await coordinator.shareGroupHeartbeat(1, request, 'client-a', '127.0.0.1')).errorCode, 15);
  const member = coordinator.shareGroups.get(request.groupId)?.members.get(request.memberId);
  assert.ok(member);

  initializeState = async (_groupId, partitions) => partitions.map(({ topicId, partition }) => ({
    topicId,
    partition,
    errorCode: 3,
  }));
  assert.equal((await coordinator.shareGroupHeartbeat(1, {
    ...request,
    memberEpoch: member.memberEpoch,
    rackId: 'rack-b',
  }, 'client-a', '127.0.0.1')).errorCode, 3);

  initializeState = async () => [];
  assert.equal((await coordinator.shareGroupHeartbeat(1, {
    ...request,
    memberEpoch: member.memberEpoch,
    rackId: 'rack-c',
  }, 'client-a', '127.0.0.1')).errorCode, 15);

  const shareGroup = coordinator.shareGroups.get(request.groupId);
  assert.ok(shareGroup);
  initializeState = async (_groupId, pending) => pending.map(() => ({ errorCode: 0 }));
  const appendShareGroupRecords = coordinator.appendShareGroupRecords;
  coordinator.appendShareGroupRecords = async (...args) => {
    const result = await appendShareGroupRecords.apply(coordinator, args);
    coordinator.shareGroups.delete(request.groupId);
    return result;
  };
  try {
    assert.equal((await coordinator.shareGroupHeartbeat(1, {
      ...request,
      memberEpoch: member.memberEpoch,
      rackId: 'rack-d',
    }, 'client-a', '127.0.0.1')).errorCode, 15);
  } finally {
    coordinator.appendShareGroupRecords = appendShareGroupRecords;
    coordinator.shareGroups.set(request.groupId, shareGroup);
  }
});

test('group record reducers restore each record shape and apply tombstones', async (t) => {
  const { coordinator } = await createFixture(t);
  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const topicPartitions = [{ topicId, partitions: [0] }];
  const tasks = [{ subtopologyId: 'source', partitions: [0] }];

  const consumerGroupId = 'replay-consumer';
  const consumerMemberId = 'consumer-member';
  const applyConsumer = (type, value, memberId = consumerMemberId) => coordinator.applyConsumerGroupRecord({
    type,
    groupId: consumerGroupId,
    ...(type === 'group-metadata' || type === 'target-assignment-metadata' ? {} : { memberId }),
  }, value === null ? null : encodeConsumerGroupRecordValue(value));
  applyConsumer('group-metadata', { type: 'group-metadata', groupEpoch: 3, metadataHash: 9n });
  applyConsumer('member-metadata', {
    type: 'member-metadata', groupId: consumerGroupId, memberId: consumerMemberId,
    instanceId: null, rackId: 'rack-a', clientId: 'client-a', clientHost: 'host-a',
    subscribedTopicNames: ['orders'], subscribedTopicRegex: null, rebalanceTimeoutMs: 1_000,
    serverAssignor: 'uniform', classicMemberMetadata: null,
  });
  applyConsumer('current-assignment', {
    type: 'current-assignment', memberEpoch: 4, previousMemberEpoch: 3, state: 1,
    assignedPartitions: topicPartitions, partitionsPendingRevocation: [],
  });
  applyConsumer('target-assignment', { type: 'target-assignment', partitions: topicPartitions });
  applyConsumer('target-assignment-metadata', {
    type: 'target-assignment-metadata', assignmentEpoch: 4, assignmentTimestamp: 10n,
  });
  const consumerGroup = coordinator.consumerGroups.get(consumerGroupId);
  assert.equal(consumerGroup.groupEpoch, 3);
  assert.equal(consumerGroup.members.get(consumerMemberId).currentAssignment.memberEpoch, 4);
  assert.deepEqual(consumerGroup.targetAssignments.get(consumerMemberId), topicPartitions);
  assert.equal(consumerGroup.assignmentTimestamp, 10n);
  consumerGroup.members.get(consumerMemberId).heartbeatTimer = setTimeout(() => {}, 60_000);
  applyConsumer('current-assignment', null);
  applyConsumer('target-assignment', null);
  applyConsumer('target-assignment-metadata', null);
  assert.equal(consumerGroup.members.get(consumerMemberId).currentAssignment.memberEpoch, 0);
  assert.equal(consumerGroup.targetAssignments.has(consumerMemberId), false);
  assert.equal(consumerGroup.assignmentEpoch, 0);
  applyConsumer('member-metadata', null);
  assert.equal(consumerGroup.members.has(consumerMemberId), false);
  applyConsumer('current-assignment', null, 'missing-consumer-member');
  assert.equal(consumerGroup.members.size, 0);
  applyConsumer('group-metadata', null);
  assert.equal(coordinator.consumerGroups.has(consumerGroupId), false);
  coordinator.applyConsumerGroupRecord({ type: 'group-metadata', groupId: 'missing-consumer-tombstone' }, null);

  const shareGroupId = 'replay-share';
  const shareMemberId = 'share-member';
  const applyShare = (type, value, memberId = shareMemberId) => coordinator.applyShareGroupRecord({
    type,
    groupId: shareGroupId,
    ...(type === 'share-group-metadata' || type === 'share-group-target-assignment-metadata' ||
      type === 'share-group-state-partition-metadata' ? {} : { memberId }),
  }, value === null ? null : encodeShareGroupRecordValue(value));
  applyShare('share-group-metadata', {
    type: 'share-group-metadata', groupEpoch: 3, metadataHash: 11n,
  });
  applyShare('share-group-member-metadata', {
    type: 'share-group-member-metadata', rackId: 'rack-b', clientId: 'client-b',
    clientHost: 'host-b', subscribedTopicNames: ['orders'],
  });
  applyShare('share-group-current-assignment', {
    type: 'share-group-current-assignment', memberEpoch: 4, previousMemberEpoch: 3, state: 1,
    assignedPartitions: topicPartitions,
  });
  applyShare('share-group-target-assignment', { type: 'share-group-target-assignment', partitions: topicPartitions });
  applyShare('share-group-target-assignment-metadata', {
    type: 'share-group-target-assignment-metadata', assignmentEpoch: 4, assignmentTimestamp: 12n,
  });
  applyShare('share-group-state-partition-metadata', {
    type: 'share-group-state-partition-metadata',
    initializingTopics: [{ topicId, topicName: 'orders', partitions: [0] }],
    initializedTopics: [{ topicId, topicName: 'orders', partitions: [1] }],
    deletingTopics: [{ topicId, topicName: 'orders' }],
  });
  const shareGroup = coordinator.shareGroups.get(shareGroupId);
  assert.equal(shareGroup.groupEpoch, 3);
  assert.equal(shareGroup.members.get(shareMemberId).memberEpoch, 4);
  assert.deepEqual(shareGroup.targetAssignments.get(shareMemberId), topicPartitions);
  assert.equal(shareGroup.initializedTopicPartitions.get(topicId).partitions.has(1), true);
  shareGroup.members.get(shareMemberId).heartbeatTimer = setTimeout(() => {}, 60_000);
  applyShare('share-group-current-assignment', null);
  applyShare('share-group-target-assignment', null);
  applyShare('share-group-target-assignment-metadata', null);
  applyShare('share-group-state-partition-metadata', null);
  assert.equal(shareGroup.members.get(shareMemberId).memberEpoch, 0);
  assert.equal(shareGroup.targetAssignments.has(shareMemberId), false);
  assert.equal(shareGroup.initializedTopicPartitions.size, 0);
  assert.equal(shareGroup.initializingTopicPartitions.size, 0);
  assert.equal(shareGroup.deletingTopics.size, 0);
  applyShare('share-group-member-metadata', null);
  assert.equal(shareGroup.members.has(shareMemberId), false);
  applyShare('share-group-metadata', null);
  assert.equal(coordinator.shareGroups.has(shareGroupId), false);
  coordinator.applyShareGroupRecord({ type: 'share-group-metadata', groupId: 'missing-share-tombstone' }, null);
  coordinator.applyShareGroupRecord({
    type: 'share-group-current-assignment', groupId: 'orphan-share-member', memberId: 'missing-member',
  }, null);
  assert.equal(coordinator.shareGroups.get('orphan-share-member')?.members.size, 0);

  const streamsGroupId = 'replay-streams';
  const streamsMemberId = 'streams-member';
  const topology = {
    epoch: 2,
    subtopologies: [{
      subtopologyId: 'source', sourceTopics: ['orders'], sourceTopicRegex: [], stateChangelogTopics: [],
      repartitionSinkTopics: [], repartitionSourceTopics: [], copartitionGroups: [],
    }],
  };
  const applyStreams = (type, value, memberId = streamsMemberId) => coordinator.applyStreamsGroupRecord({
    type,
    groupId: streamsGroupId,
    ...(type === 'streams-group-metadata' || type === 'streams-group-target-assignment-metadata' ||
      type === 'streams-group-topology' ? {} : { memberId }),
  }, value === null ? null : encodeStreamsGroupRecordValue(value));
  applyStreams('streams-group-metadata', {
    type: 'streams-group-metadata', groupEpoch: 3, metadataHash: 13n, validatedTopologyEpoch: 2,
    lastAssignmentConfigs: [{ key: 'assignor', value: 'round-robin' }],
    storedDescriptionTopologyEpoch: 1, failedDescriptionTopologyEpoch: -1,
  });
  applyStreams('streams-group-member-metadata', {
    type: 'streams-group-member-metadata', groupId: streamsGroupId, memberId: streamsMemberId,
    instanceId: null, rackId: null, clientId: 'client-c', clientHost: 'host-c',
    rebalanceTimeoutMs: 1_000, topologyEpoch: 2, processId: 'process-c', userEndpoint: null, clientTags: [],
  });
  applyStreams('streams-group-current-assignment', {
    type: 'streams-group-current-assignment', memberEpoch: 4, previousMemberEpoch: 3, state: 1,
    activeTasks: tasks, standbyTasks: [], warmupTasks: [], activeTasksPendingRevocation: [],
    standbyTasksPendingRevocation: [], warmupTasksPendingRevocation: [],
  });
  applyStreams('streams-group-target-assignment', {
    type: 'streams-group-target-assignment', activeTasks: tasks, standbyTasks: [], warmupTasks: [],
  });
  applyStreams('streams-group-target-assignment-metadata', {
    type: 'streams-group-target-assignment-metadata', assignmentEpoch: 4, assignmentTimestamp: 14n,
  });
  applyStreams('streams-group-topology', { type: 'streams-group-topology', topology });
  const streamsGroup = coordinator.streamsGroups.get(streamsGroupId);
  assert.equal(streamsGroup.groupEpoch, 3);
  assert.equal(streamsGroup.members.get(streamsMemberId).currentAssignment.memberEpoch, 4);
  assert.deepEqual(streamsGroup.targetAssignments.get(streamsMemberId).activeTasks, tasks);
  assert.equal(streamsGroup.assignmentTimestamp, 14n);
  assert.deepEqual(streamsGroup.topology, topology);
  coordinator.activateRecoveredStreamsGroupMembers();
  assert.ok(streamsGroup.members.get(streamsMemberId).heartbeatTimer);
  applyStreams('streams-group-current-assignment', null);
  applyStreams('streams-group-target-assignment', null);
  applyStreams('streams-group-target-assignment-metadata', null);
  applyStreams('streams-group-topology', null);
  assert.equal(streamsGroup.members.get(streamsMemberId).currentAssignment, null);
  assert.equal(streamsGroup.targetAssignments.has(streamsMemberId), false);
  assert.equal(streamsGroup.assignmentEpoch, 0);
  assert.equal(streamsGroup.topology, null);
  applyStreams('streams-group-member-metadata', null);
  assert.equal(streamsGroup.members.has(streamsMemberId), false);
  applyStreams('streams-group-metadata', null);
  assert.equal(coordinator.streamsGroups.has(streamsGroupId), false);
  coordinator.applyStreamsGroupRecord({ type: 'streams-group-metadata', groupId: 'missing-streams-tombstone' }, null);
  coordinator.applyStreamsGroupRecord({
    type: 'streams-group-current-assignment', groupId: 'orphan-streams-member', memberId: 'missing-member',
  }, null);
  assert.equal(coordinator.streamsGroups.get('orphan-streams-member')?.members.size, 0);
});

test('group metadata tombstones cancel remaining member timers during replay', async (t) => {
  const { coordinator } = await createFixture(t);
  const groups = [
    { map: coordinator.consumerGroups, create: newConsumerGroupState,
      member: () => newConsumerGroupMemberState('consumer', 'member'), type: 'group-metadata',
      apply: (key) => coordinator.applyConsumerGroupRecord(key, null), id: 'consumer' },
    { map: coordinator.shareGroups, create: newShareGroupState,
      member: () => newShareGroupMemberState('member'), type: 'share-group-metadata',
      apply: (key) => coordinator.applyShareGroupRecord(key, null), id: 'share' },
    { map: coordinator.streamsGroups, create: newStreamsGroupState,
      member: newStreamsGroupMemberState, type: 'streams-group-metadata',
      apply: (key) => coordinator.applyStreamsGroupRecord(key, null), id: 'streams' },
  ];
  const timers = [];
  const clear = t.mock.method(globalThis, 'clearTimeout');
  try {
    for (const { map, create, member, type, apply, id } of groups) {
      const group = create(id);
      const active = member();
      active.heartbeatTimer = setTimeout(() => {}, 60_000);
      timers.push(active.heartbeatTimer);
      group.members.set('member', active);
      group.members.set('untimed', member());
      map.set(id, group);
      apply({ type, groupId: id });
      assert.equal(map.has(id), false);
      assert.ok(clear.mock.calls.some(({ arguments: args }) => args[0] === active.heartbeatTimer));
      apply({ type, groupId: id });
      assert.equal(map.has(id), false);
    }
  } finally {
    clear.mock.restore();
    for (const timer of timers) {clearTimeout(timer);}
  }
});

test('group coordinator rechecks ownership after refreshing heartbeat state', async (t) => {
  const { coordinator } = await createFixture(t);
  const originalAvailability = coordinator.isCoordinatorAvailable;
  const originalRefresh = coordinator.refreshOffsetLogPartition;

  let availabilityChecks = 0;
  coordinator.isCoordinatorAvailable = () => {
    availabilityChecks += 1;
    return availabilityChecks === 1;
  };
  assert.equal((await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('lost-consumer'), 'client-a', '127.0.0.1')).errorCode, 15);

  availabilityChecks = 0;
  assert.equal((await coordinator.shareGroupHeartbeat(1, {
    groupId: 'lost-share', memberId: 'member', memberEpoch: 0,
    rackId: null, subscribedTopicNames: ['orders'],
  }, 'client-a', '127.0.0.1')).errorCode, 15);

  coordinator.isCoordinatorAvailable = originalAvailability;
  coordinator.refreshOffsetLogPartition = async () => { throw new Error('offset partition read failed'); };
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    groupId: 'unreadable-streams',
    memberId: 'member',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 1_000,
    topology: {
      epoch: 1,
      subtopologies: [{
        subtopologyId: 'source',
        sourceTopics: ['orders'],
        sourceTopicRegex: [],
        stateChangelogTopics: [],
        repartitionSinkTopics: [],
        repartitionSourceTopics: [],
        copartitionGroups: [],
      }],
    },
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  }, 'client-a', '127.0.0.1')).errorCode, 15);
  assert.equal(await coordinator.persistStreamsTopologyDescriptionState('unreadable-streams', 1, undefined), false);

  coordinator.refreshOffsetLogPartition = originalRefresh;
});

test('group coordinator assigns consumer group members and handles heartbeat state transitions', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  assert.deepEqual(coordinator.findCoordinator('group-a'), { errorCode: 0, broker });
  assert.deepEqual(coordinator.findCoordinator(''), { errorCode: 24, broker });
  assert.equal(coordinator.partitionForGroup('group-a'), coordinator.partitionForGroup('group-a'));

  assert.equal((await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat(''), 'client-a', '127.0.0.1')).errorCode, 24);
  assert.equal((await coordinator.consumerGroupHeartbeat(2,
    consumerHeartbeat('group-a'), 'client-a', '127.0.0.1')).errorCode, 42);
  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    consumerHeartbeat('group-a', { memberId: '' }), 'client-a', '127.0.0.1')).errorCode, 42);
  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    consumerHeartbeat('group-a', { memberId: 'bad-regex', subscribedTopicRegex: '[' }),
  'client-a', '127.0.0.1')).errorCode, 128);
  assert.equal((await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat('invalid-rebalance-delay', {
    memberId: 'invalid-delay-member',
    rebalanceTimeoutMs: -1,
  }), 'client-a', '127.0.0.1')).errorCode, 42);
  assert.equal((await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat('missing-subscription', {
    memberId: 'missing-subscription-member',
    subscribedTopicNames: null,
    subscribedTopicRegex: null,
  }), 'client-a', '127.0.0.1')).errorCode, 42);
  assert.equal((await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat('join-with-assignment', {
    memberId: 'assigned-before-join',
    topicPartitions: [{ topicId: 'AQEBAQEBAQEBAQEBAQEBAQ', partitions: [0] }],
  }), 'client-a', '127.0.0.1')).errorCode, 42);
  assert.equal((await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat('stale-invalid-regex', {
    memberId: 'stale-invalid-regex-member',
    memberEpoch: 1,
    subscribedTopicRegex: '[',
  }), 'client-a', '127.0.0.1')).errorCode, 128);

  const joined = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('group-a'), 'client-a', '127.0.0.1');
  assert.equal(joined.errorCode, 0);
  assert.equal(joined.memberId, 'consumer-1-0');
  assert.equal(joined.memberEpoch, 1);
  assert.deepEqual(joined.assignment?.topicPartitions.map(({ partitions }) => partitions), [[0, 1]]);

  const steady = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('group-a', { memberId: joined.memberId, memberEpoch: joined.memberEpoch }),
  'client-a', '127.0.0.1');
  assert.equal(steady.errorCode, 0);
  assert.equal(steady.assignment, null);

  const secondMember = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('group-a'), 'client-b', '127.0.0.2');
  assert.equal(secondMember.errorCode, 0);
  assert.notEqual(secondMember.memberId, joined.memberId);
  const firstMemberRebalanced = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('group-a', {
      memberId: joined.memberId,
      memberEpoch: joined.memberEpoch,
      topicPartitions: [{ topicId: logManager.getTopicId('orders'), partitions: [0] }],
    }),
    'client-a', '127.0.0.1');
  assert.equal(firstMemberRebalanced.errorCode, 0);
  const secondMemberRebalanced = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('group-a', { memberId: secondMember.memberId, memberEpoch: secondMember.memberEpoch }),
    'client-b', '127.0.0.2');
  assert.equal(secondMemberRebalanced.errorCode, 0);
  const assignedPartitions = [
    0,
    ...(secondMemberRebalanced.assignment?.topicPartitions.flatMap(({ partitions }) => partitions) ?? []),
  ].sort((left, right) => left - right);
  assert.deepEqual(assignedPartitions, [0, 1]);
  assert.deepEqual(firstMemberRebalanced.assignment?.topicPartitions.map(({ partitions }) => partitions), [[0]]);
  assert.deepEqual(secondMemberRebalanced.assignment?.topicPartitions.map(({ partitions }) => partitions), [[1]]);
  assert.equal(coordinator.describeConsumerGroups(['group-a'])[0]?.groupState, 'Stable');
  assert.deepEqual(coordinator.listGroups([], ['consumer']).map(({ groupId }) => groupId), ['group-a']);
  assert.deepEqual(coordinator.listGroups([' STABLE '], [' CONSUMER ']).map(({ groupId }) => groupId), ['group-a']);
  assert.deepEqual(coordinator.listGroups(['empty'], ['consumer']), []);
  assert.deepEqual(coordinator.listGroups(['stable'], ['share']), []);
  assert.deepEqual(coordinator.listGroups(['stable'], ['unknown']), []);

  const regexJoined = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat('regex-group', {
    memberId: 'regex-member',
    subscribedTopicNames: [],
    subscribedTopicRegex: '^order.*$',
    serverAssignor: 'uniform',
  }), 'client-b', '127.0.0.2');
  assert.equal(regexJoined.errorCode, 0);
  assert.deepEqual(regexJoined.assignment?.topicPartitions.map(({ partitions }) => partitions), [[0, 1]]);

  const uniformFirst = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('uniform-group', { serverAssignor: 'uniform' }), 'uniform-a', '127.0.0.5');
  const uniformSecond = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('uniform-group', { serverAssignor: 'uniform' }), 'uniform-b', '127.0.0.6');
  const uniformFirstRebalanced = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('uniform-group', {
      memberId: uniformFirst.memberId,
      memberEpoch: uniformFirst.memberEpoch,
      serverAssignor: 'uniform',
      topicPartitions: [{ topicId: logManager.getTopicId('orders'), partitions: [0] }],
    }), 'uniform-a', '127.0.0.5');
  const uniformSecondRebalanced = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('uniform-group', {
      memberId: uniformSecond.memberId,
      memberEpoch: uniformSecond.memberEpoch,
      serverAssignor: 'uniform',
    }), 'uniform-b', '127.0.0.6');
  assert.equal(uniformFirstRebalanced.errorCode, 0);
  assert.equal(uniformSecondRebalanced.errorCode, 0);
  assert.deepEqual(uniformSecondRebalanced.assignment?.topicPartitions.map(({ partitions }) => partitions), [[1]]);

  assert.equal((await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat('bad-assignor', {
    memberId: 'member',
    serverAssignor: 'missing',
  }), 'client-c', '127.0.0.3')).errorCode, 112);

  assert.equal((await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('static-group', {
    instanceId: null,
    memberEpoch: -2,
  }), 'client-d', '127.0.0.4')).errorCode, 42);
  const staticMember = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('static-group', {
    instanceId: 'instance-a',
  }), 'client-d', '127.0.0.4');
  assert.equal(staticMember.errorCode, 0);
  assert.equal((await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('missing-static-group', {
    memberId: staticMember.memberId,
    memberEpoch: -2,
    instanceId: 'instance-a',
    subscribedTopicNames: null,
  }), 'client-d', '127.0.0.4')).errorCode, 69);
  assert.equal((await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('static-group', {
    memberId: staticMember.memberId,
    memberEpoch: -2,
    instanceId: null,
    subscribedTopicNames: null,
  }), 'client-d', '127.0.0.4')).errorCode, 42);
  assert.equal((await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('static-group', {
    memberId: staticMember.memberId,
    memberEpoch: -2,
    instanceId: 'missing-instance',
    subscribedTopicNames: null,
  }), 'client-d', '127.0.0.4')).errorCode, 25);
  assert.equal((await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('static-group', {
    memberId: 'different-member',
    memberEpoch: -2,
    instanceId: 'instance-a',
    subscribedTopicNames: null,
  }), 'client-d', '127.0.0.4')).errorCode, 82);
  const originalAppendConsumerGroupRecords = coordinator.appendConsumerGroupRecords;
  coordinator.appendConsumerGroupRecords = async () => false;
  try {
    assert.equal((await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('static-group', {
      memberId: staticMember.memberId,
      memberEpoch: -2,
      instanceId: 'instance-a',
      subscribedTopicNames: null,
    }), 'client-d', '127.0.0.4')).errorCode, 15);
  } finally {
    coordinator.appendConsumerGroupRecords = originalAppendConsumerGroupRecords;
  }
  assert.equal((await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('static-group', {
    instanceId: 'wrong-instance',
    memberId: staticMember.memberId,
    memberEpoch: -1,
    subscribedTopicNames: null,
  }), 'client-d', '127.0.0.4')).errorCode, 25);
  assert.equal((await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('static-group', {
    instanceId: 'instance-a',
    memberId: staticMember.memberId,
    memberEpoch: -2,
    subscribedTopicNames: null,
  }), 'client-d', '127.0.0.4')).errorCode, 0);
  assert.equal(coordinator.describeConsumerGroups(['static-group'])[0]?.members[0]?.memberEpoch, -2);
  const staticRejoined = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('static-group', {
    instanceId: 'instance-a',
    memberId: staticMember.memberId,
  }), 'client-d', '127.0.0.4');
  assert.equal(staticRejoined.errorCode, 0);
  assert.equal(staticRejoined.memberEpoch, 1);
  assert.deepEqual(coordinator.describeConsumerGroups(['', 'missing']).map(({ errorCode }) => errorCode), [24, 69]);

  assert.equal((await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat('regex-group', {
    memberId: 'regex-member',
    memberEpoch: 50,
  }), 'client-b', '127.0.0.2')).errorCode, 110);
  await coordinator.close();
  assert.equal(coordinator.findCoordinator('group-a').errorCode, 15);
});

test('consumer group heartbeat generates a new v0 member ID after a collision', async (t) => {
  const { coordinator } = await createFixture(t);
  const first = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('generated-members', { memberId: '' }), 'client-a', '127.0.0.1');
  assert.equal(first.errorCode, 0);
  assert.equal(first.memberId, 'consumer-1-0');

  coordinator.nextMemberId = 0;
  const second = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('generated-members', { memberId: '' }), 'client-b', '127.0.0.2');
  assert.equal(second.errorCode, 0);
  assert.equal(second.memberId, 'consumer-1-1');
});

test('consumer group heartbeats reject invalid stored topic regular expressions', async (t) => {
  const { coordinator } = await createFixture(t);

  const joinGroupId = 'invalid-stored-regex-join';
  const originalJoin = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(joinGroupId, {
    memberId: 'original-member',
  }), 'client-a', '127.0.0.1');
  assert.equal(originalJoin.errorCode, 0);
  const joinGroup = coordinator.consumerGroups.get(joinGroupId);
  assert.ok(joinGroup);
  const joinMember = joinGroup.members.get(originalJoin.memberId);
  assert.ok(joinMember);
  joinMember.metadata.subscribedTopicRegex = '[';
  assert.equal((await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(joinGroupId, {
    memberId: 'joining-member',
  }), 'client-b', '127.0.0.2')).errorCode, 128);

  const updateGroupId = 'invalid-stored-regex-update';
  const first = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(updateGroupId),
    'client-a', '127.0.0.1');
  const second = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(updateGroupId),
    'client-b', '127.0.0.2');
  assert.equal(first.errorCode, 0);
  assert.equal(second.errorCode, 0);
  const updateGroup = coordinator.consumerGroups.get(updateGroupId);
  assert.ok(updateGroup);
  const secondMember = updateGroup.members.get(second.memberId);
  assert.ok(secondMember);
  secondMember.metadata.subscribedTopicRegex = '[';
  assert.equal((await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(updateGroupId, {
    memberId: first.memberId,
    memberEpoch: first.memberEpoch,
  }), 'client-a', '127.0.0.1')).errorCode, 128);
});

test('coordinator member expiry ignores stale callbacks and removes overdue members', async (t) => {
  const { coordinator } = await createFixture(t);

  const consumerGroupId = 'expired-consumer-member';
  const consumer = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(consumerGroupId, {
    memberId: 'expired-consumer',
  }), 'expiry-client', '127.0.0.1');
  const consumerMember = coordinator.consumerGroups.get(consumerGroupId)?.members.get(consumer.memberId);
  assert.ok(consumerMember);
  await coordinator.expireConsumerGroupMember(consumerGroupId, consumer.memberId, consumerMember.lastHeartbeatAt - 1);
  assert.equal(coordinator.consumerGroups.get(consumerGroupId)?.members.has(consumer.memberId), true);
  const consumerExpiredAt = Date.now() - 120_000;
  consumerMember.lastHeartbeatAt = consumerExpiredAt;
  await coordinator.expireConsumerGroupMember(consumerGroupId, consumer.memberId, consumerExpiredAt);
  assert.equal(coordinator.consumerGroups.get(consumerGroupId)?.members.has(consumer.memberId), false);

  const shareGroupId = 'expired-share-member';
  const share = await coordinator.shareGroupHeartbeat(1, {
    groupId: shareGroupId,
    memberId: 'expired-share',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  }, 'expiry-client', '127.0.0.1');
  const shareMember = coordinator.shareGroups.get(shareGroupId)?.members.get(share.memberId);
  assert.ok(shareMember);
  await coordinator.expireShareGroupMember(shareGroupId, share.memberId, shareMember.lastHeartbeatAt - 1);
  assert.equal(coordinator.shareGroups.get(shareGroupId)?.members.has(share.memberId), true);
  const shareExpiredAt = Date.now() - 120_000;
  shareMember.lastHeartbeatAt = shareExpiredAt;
  await coordinator.expireShareGroupMember(shareGroupId, share.memberId, shareExpiredAt);
  assert.equal(coordinator.shareGroups.get(shareGroupId)?.members.has(share.memberId), false);

  const streamsGroupId = 'expired-streams-stale-callback';
  const streams = await coordinator.streamsGroupHeartbeat(1, {
    groupId: streamsGroupId,
    memberId: 'expired-streams',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 1_000,
    topology: {
      epoch: 1,
      subtopologies: [{
        subtopologyId: 'source',
        sourceTopics: ['orders'],
        sourceTopicRegex: [],
        stateChangelogTopics: [],
        repartitionSinkTopics: [],
        repartitionSourceTopics: [],
        copartitionGroups: [],
      }],
    },
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  }, 'expiry-client', '127.0.0.1');
  const streamsMember = coordinator.streamsGroups.get(streamsGroupId)?.members.get(streams.memberId);
  assert.ok(streamsMember);
  await coordinator.expireStreamsGroupMember(streamsGroupId, streams.memberId, streamsMember.lastHeartbeatAt - 1);
  assert.equal(coordinator.streamsGroups.get(streamsGroupId)?.members.has(streams.memberId), true);

  const classicGroupId = 'closed-classic-waiters';
  const classicMemberTimer = setTimeout(() => {}, 60_000);
  const rebalanceTimer = setTimeout(() => {}, 60_000);
  const syncTimer = setTimeout(() => {}, 60_000);
  const joinAbort = new AbortController();
  const syncAbort = new AbortController();
  let abortCalls = 0;
  let joinResponse;
  let syncResponse;
  const onJoinAbort = () => { abortCalls += 1; };
  const onSyncAbort = () => { abortCalls += 1; };
  joinAbort.signal.addEventListener('abort', onJoinAbort);
  syncAbort.signal.addEventListener('abort', onSyncAbort);
  coordinator.groups.set(classicGroupId, {
    groupId: classicGroupId,
    members: new Map([['classic-member', { heartbeatTimer: classicMemberTimer }]]),
    joinWaiters: [{
      memberId: 'joining-member',
      resolve: (response) => { joinResponse = response; },
      signal: joinAbort.signal,
      onAbort: onJoinAbort,
    }],
    syncWaiters: [{
      memberId: 'syncing-member',
      resolve: (response) => { syncResponse = response; },
      timer: syncTimer,
      signal: syncAbort.signal,
      onAbort: onSyncAbort,
    }],
    rebalanceTimer,
  });

  await coordinator.close();
  assert.equal(joinResponse?.errorCode, 15);
  assert.equal(syncResponse?.errorCode, 15);
  joinAbort.abort();
  syncAbort.abort();
  assert.equal(abortCalls, 0);
  assert.equal(coordinator.groups.size, 0);
  await coordinator.expireConsumerGroupMember('closed', 'member', 0);
  await coordinator.expireShareGroupMember('closed', 'member', 0);
  await coordinator.expireStreamsGroupMember('closed', 'member', 0);
});

test('member expiration retries failures with backoff and drops stale work', async (t) => {
  const { coordinator } = await createFixture(t);
  const nativeTimeout = globalThis.setTimeout;
  const nativeWarning = process.emitWarning;
  const timers = [];
  const warnings = [];
  globalThis.setTimeout = (callback, delay) => {
    const timer = { callback, delay, unref() {} };
    timers.push(timer);
    return timer;
  };
  process.emitWarning = (warning) => {
    warnings.push(warning.message);
    if (warnings.length === 2) {throw new Error('warning handler failed');}
  };
  try {
    const member = { lastHeartbeatAt: 10, heartbeatTimer: undefined };
    let attempts = 0;
    const expire = () => {
      attempts += 1;
      if (attempts === 1) {throw new Error('sync failure');}
      if (attempts === 2) {return Promise.reject('async failure');}
      return Promise.resolve();
    };
    coordinator.runMemberExpiration(member, 10, () => true, expire, 7);
    assert.equal(member.heartbeatTimer, timers[0]);
    timers[0].callback();
    await Promise.resolve();
    assert.equal(member.heartbeatTimer, timers[1]);
    timers[1].callback();
    await Promise.resolve();
    assert.deepEqual(timers.map(({ delay }) => delay), [7, 14]);
    assert.deepEqual(warnings, ['sync failure', 'async failure']);
    assert.equal(attempts, 3);
    assert.equal(member.heartbeatTimer, undefined);

    member.lastHeartbeatAt = 11;
    coordinator.runMemberExpiration(member, 10, () => true, () => {throw new Error('stale');}, 7);
    coordinator.runMemberExpiration(member, 11, () => false, () => {throw new Error('removed');}, 7);
    assert.equal(timers.length, 2);
  } finally {
    globalThis.setTimeout = nativeTimeout;
    process.emitWarning = nativeWarning;
  }
});

test('consumer and share member timers expire members when their callbacks fire', async (t) => {
  const { coordinator } = await createFixture(t);
  const scheduledTimers = [];
  const nativeSetTimeout = globalThis.setTimeout;
  const runWithCapturedTimers = async (action) => {
    globalThis.setTimeout = (callback, delay, ...args) => {
      if (delay === 60_000) {
        const handle = nativeSetTimeout(() => {}, delay);
        scheduledTimers.push({ callback, handle });
        return handle;
      }
      return nativeSetTimeout(callback, delay, ...args);
    };
    try {
      return await action();
    } finally {
      globalThis.setTimeout = nativeSetTimeout;
    }
  };
  const runExpiryCallback = async (methodName, timer) => {
    const originalMethod = coordinator[methodName];
    const originalNow = Date.now;
    let expiry;
    coordinator[methodName] = (...args) => {
      expiry = originalMethod.apply(coordinator, args);
      return expiry;
    };
    Date.now = () => originalNow() + 120_000;
    try {
      timer.callback();
      assert.ok(expiry);
      await expiry;
    } finally {
      Date.now = originalNow;
      coordinator[methodName] = originalMethod;
    }
  };

  const consumerGroupId = 'scheduled-consumer-expiry';
  const consumer = await runWithCapturedTimers(() => coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat(consumerGroupId), 'expiry-client', '127.0.0.1'));
  const consumerMember = coordinator.consumerGroups.get(consumerGroupId)?.members.get(consumer.memberId);
  assert.ok(consumerMember);
  const consumerTimer = scheduledTimers.find(({ handle }) => handle === consumerMember.heartbeatTimer);
  assert.ok(consumerTimer);
  await runExpiryCallback('expireConsumerGroupMember', consumerTimer);
  assert.equal(coordinator.consumerGroups.get(consumerGroupId)?.members.has(consumer.memberId), false);

  const shareGroupId = 'scheduled-share-expiry';
  const share = await runWithCapturedTimers(() => coordinator.shareGroupHeartbeat(1, {
    groupId: shareGroupId,
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  }, 'expiry-client', '127.0.0.1'));
  const shareMember = coordinator.shareGroups.get(shareGroupId)?.members.get(share.memberId);
  assert.ok(shareMember);
  const shareTimer = scheduledTimers.find(({ handle }) => handle === shareMember.heartbeatTimer);
  assert.ok(shareTimer);
  await runExpiryCallback('expireShareGroupMember', shareTimer);
  assert.equal(coordinator.shareGroups.get(shareGroupId)?.members.has(share.memberId), false);

  for (const { handle } of scheduledTimers) {
    clearTimeout(handle);
  }
});

test('consumer group heartbeats enforce size limits and replace released static members', async (t) => {
  const { coordinator } = await createFixture(t, { consumerMaxGroupSize: 1 });
  const groupId = 'consumer-static-replacement';
  const joined = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'original-member',
    instanceId: 'static-instance',
  }), 'client-a', '127.0.0.1');
  assert.equal(joined.errorCode, 0);
  assert.equal((await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: joined.memberId,
    instanceId: 'static-instance',
  }), 'client-a', '127.0.0.1')).errorCode, 111);
  assert.equal((await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'extra-member',
  }), 'client-b', '127.0.0.2')).errorCode, 81);

  const released = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: joined.memberId,
    memberEpoch: -2,
    instanceId: 'static-instance',
    subscribedTopicNames: null,
  }), 'client-a', '127.0.0.1');
  assert.equal(released.errorCode, 0);
  const replacement = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'replacement-member',
    instanceId: 'static-instance',
  }), 'client-c', '127.0.0.3');
  assert.equal(replacement.errorCode, 0);
  const group = coordinator.consumerGroups.get(groupId);
  assert.equal(group?.members.size, 1);
  assert.equal(group?.members.has(joined.memberId), false);
  assert.equal(group?.members.has('replacement-member'), true);
  assert.equal(group?.targetAssignments.has(joined.memberId), false);
});

test('consumer group static replacement fences an existing member ID', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'consumer-static-id-fencing';
  const staticMember = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'static-member',
    instanceId: 'static-instance',
  }), 'client-a', '127.0.0.1');
  const dynamicMember = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'dynamic-member',
    instanceId: null,
  }), 'client-b', '127.0.0.2');
  assert.equal(staticMember.errorCode, 0);
  assert.equal(dynamicMember.errorCode, 0);
  assert.equal((await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: staticMember.memberId,
    memberEpoch: -2,
    instanceId: 'static-instance',
    subscribedTopicNames: null,
  }), 'client-a', '127.0.0.1')).errorCode, 0);
  assert.equal((await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: dynamicMember.memberId,
    instanceId: 'static-instance',
  }), 'client-b', '127.0.0.2')).errorCode, 82);
});

test('consumer heartbeat reports partitions after a subscription change revokes them', async (t) => {
  const { coordinator } = await createFixture(t);
  const joined = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('revocation-group'),
    'client-a', '127.0.0.1');
  assert.equal(joined.errorCode, 0);
  assert.deepEqual(joined.assignment?.topicPartitions.map(({ partitions }) => partitions), [[0, 1]]);
  const ownedPartitions = joined.assignment?.topicPartitions;
  assert.ok(ownedPartitions);

  const changedSubscription = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('revocation-group', {
    memberId: joined.memberId,
    memberEpoch: joined.memberEpoch,
    subscribedTopicNames: [],
    topicPartitions: ownedPartitions,
  }), 'client-a', '127.0.0.1');
  assert.equal(changedSubscription.errorCode, 0);
  assert.equal(coordinator.consumerGroups.get('revocation-group')?.members.get(joined.memberId)
    ?.currentAssignment.partitionsPendingRevocation.length, 1);

  const released = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('revocation-group', {
    memberId: joined.memberId,
    memberEpoch: changedSubscription.memberEpoch,
    subscribedTopicNames: [],
    topicPartitions: [],
  }), 'client-a', '127.0.0.1');
  assert.equal(released.errorCode, 0);
  assert.equal(coordinator.consumerGroups.get('revocation-group')?.members.get(joined.memberId)
    ?.currentAssignment.partitionsPendingRevocation.length, 0);
  assert.deepEqual(coordinator.consumerGroups.get('revocation-group')?.members.get(joined.memberId)
    ?.currentAssignment.assignedPartitions, []);
});

test('leaving consumer members reassign their partitions to the remaining group members', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'leave-consumer-member';
  const first = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId), 'client-a', '127.0.0.1');
  const second = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId), 'client-b', '127.0.0.2');
  assert.equal(first.errorCode, 0);
  assert.equal(second.errorCode, 0);
  assert.equal(coordinator.consumerGroups.get(groupId)?.members.size, 2);

  const left = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId, {
    memberId: first.memberId,
    memberEpoch: -1,
    subscribedTopicNames: null,
  }), 'client-a', '127.0.0.1');
  assert.equal(left.errorCode, 0);
  const group = coordinator.consumerGroups.get(groupId);
  assert.equal(group?.members.size, 1);
  assert.equal(group?.members.has(first.memberId), false);
  assert.deepEqual(group?.targetAssignments.get(second.memberId)?.flatMap(({ partitions }) => partitions), [0, 1]);

  const remaining = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId, {
    memberId: second.memberId,
    memberEpoch: second.memberEpoch,
    topicPartitions: null,
  }), 'client-b', '127.0.0.2');
  assert.equal(remaining.errorCode, 0);
  assert.deepEqual(remaining.assignment?.topicPartitions.flatMap(({ partitions }) => partitions), [0, 1]);
});

test('consumer leave requests preserve membership when persistence fails', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'leave-persistence';
  const joined = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'static-member', instanceId: 'instance',
  }), 'client', 'localhost');
  assert.equal(joined.errorCode, 0);
  const heartbeat = (changes) => coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: joined.memberId, instanceId: 'instance', memberEpoch: -1, subscribedTopicNames: null, ...changes,
  }), 'client', 'localhost');
  assert.equal((await heartbeat({ instanceId: 'missing' })).errorCode, 25);
  assert.equal((await heartbeat({ memberId: 'other' })).errorCode, 82);
  assert.equal((await heartbeat({ groupId: 'missing-group', instanceId: null })).errorCode, 69);
  assert.equal((await heartbeat({ memberId: 'missing', instanceId: null })).errorCode, 25);

  const failure = t.mock.method(coordinator, 'appendConsumerGroupRecords', async () => false);
  assert.equal((await heartbeat({})).errorCode, 15);
  assert.equal((await heartbeat({ memberEpoch: -2 })).errorCode, 15);
  const leaving = await coordinator.leaveGroup({ groupId, members: [{ memberId: joined.memberId }] });
  assert.equal(leaving.errorCode, 15);
  assert.equal(coordinator.consumerGroups.get(groupId)?.members.has(joined.memberId), true);
  failure.mock.restore();
  assert.equal((await heartbeat({})).errorCode, 0);
  assert.equal(coordinator.consumerGroups.get(groupId)?.members.has(joined.memberId), false);
});

test('modern group batch leaves report individual identities and preserve members on failure', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'batch-modern-leave';
  const dynamic = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'dynamic',
  }), 'dynamic', 'localhost');
  const fixed = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'fixed', instanceId: 'instance',
  }), 'fixed', 'localhost');
  assert.equal(dynamic.errorCode, 0);
  assert.equal(fixed.errorCode, 0);
  const request = { groupId, members: [
    { memberId: 'wrong', groupInstanceId: 'instance' },
    { memberId: 'missing' },
    { memberId: dynamic.memberId },
    { memberId: '', groupInstanceId: 'instance' },
  ] };
  const append = t.mock.method(coordinator, 'appendConsumerGroupRecords', async () => false);
  const failed = await coordinator.leaveGroup(request);
  assert.equal(failed.errorCode, 15);
  assert.deepEqual(failed.members.map(({ errorCode }) => errorCode), [82, 25, 0, 0]);
  assert.equal(coordinator.consumerGroups.get(groupId).members.size, 2);
  append.mock.restore();
  const left = await coordinator.leaveGroup(request);
  assert.equal(left.errorCode, 0);
  assert.deepEqual(left.members.map(({ errorCode }) => errorCode), [82, 25, 0, 0]);
  assert.equal(coordinator.consumerGroups.get(groupId).members.size, 0);
  assert.equal((await coordinator.consumerGroupCoordinator.leaveClassicGroup({
    groupId: 'absent', members: [{ memberId: 'missing' }],
  })).members[0].errorCode, 25);
});

test('pending consumer assignments retry when the coordinator is unavailable', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'pending-assignment-retry';
  const joined = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'member',
  }), 'client', 'localhost');
  assert.equal(joined.errorCode, 0);
  const group = coordinator.consumerGroups.get(groupId);
  group.assignmentEpoch = group.groupEpoch - 1;
  const runtime = coordinator.consumerGroupCoordinator;
  runtime.schedulePendingConsumerGroupAssignment(groupId);
  const pending = runtime.pendingAssignments.get(groupId);
  assert.ok(pending);
  const clearPendingTimer = () => {
    clearTimeout(pending.timer);
    pending.timer = undefined;
  };
  const available = t.mock.method(coordinator, 'isCoordinatorAvailable', () => false);
  for (const expectedDelay of [2000, 4000]) {
    clearPendingTimer();
    await runtime.completePendingConsumerGroupAssignment(groupId, pending);
    assert.equal(pending.retryDelayMs, expectedDelay);
    assert.equal(pending.running, false);
    assert.ok(pending.timer);
  }
  available.mock.restore();
  clearPendingTimer();
  await runtime.completePendingConsumerGroupAssignment(groupId, pending);
  assert.equal(runtime.pendingAssignments.has(groupId), false);
  const restored = coordinator.consumerGroups.get(groupId);
  assert.equal(restored.assignmentEpoch, restored.groupEpoch);
});

test('closing the coordinator cancels pending consumer assignments', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'pending-assignment-close';
  const joined = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'member',
  }), 'client', 'localhost');
  assert.equal(joined.errorCode, 0);
  const group = coordinator.consumerGroups.get(groupId);
  group.assignmentEpoch = group.groupEpoch - 1;
  const runtime = coordinator.consumerGroupCoordinator;
  runtime.schedulePendingConsumerGroupAssignment(groupId, 60_000);
  const pending = runtime.pendingAssignments.get(groupId);
  assert.ok(pending?.timer);

  await coordinator.close();
  assert.equal(pending.timer, undefined);
  assert.equal(runtime.pendingAssignments.size, 0);
});

test('classic members in modern groups retry expired join and sync deadlines', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const runtime = coordinator.consumerGroupCoordinator;
  for (const kind of ['Join', 'Sync']) {
    const groupId = `classic-${kind.toLowerCase()}-retry`;
    const classic = await coordinator.joinGroup({
      groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
      protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
    });
    assert.equal(classic.errorCode, 0);
    const synced = await coordinator.syncGroup({
      groupId, generationId: classic.generationId, memberId: classic.memberId,
      assignments: [{ memberId: classic.memberId, assignment: encodeConsumerAssignmentV0([]) }],
    });
    assert.equal(synced.errorCode, 0);
    const modern = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
      memberId: 'modern',
    }), 'modern', 'localhost');
    assert.equal(modern.errorCode, 0);
    assert.ok(coordinator.consumerGroups.get(groupId).members.get(classic.memberId).metadata.classicMemberMetadata);
    runtime[`cancelClassic${kind}Timeout`](groupId, classic.memberId);
    const schedule = kind === 'Join' ? 'scheduleClassicJoinTimeoutIfAbsent' : 'scheduleClassicSyncTimeout';
    runtime[schedule](groupId, classic.memberId, 60_000);
    const timeouts = runtime[`classic${kind}Timeouts`];
    const timeout = timeouts.get(groupId).get(classic.memberId);
    const clearTimer = () => {clearTimeout(timeout.timer); timeout.timer = undefined;};
    const expire = () => runtime[`expireClassic${kind}Timeout`](groupId, classic.memberId, timeout);
    clearTimer();
    const available = t.mock.method(coordinator, 'isCoordinatorAvailable', () => false);
    try {
      await expire();
      assert.equal(timeout.retryDelayMs, 2000);
      assert.ok(timeout.timer);
      assert.equal(coordinator.consumerGroups.get(groupId).members.has(classic.memberId), true);
    } finally {
      available.mock.restore();
    }
    clearTimer();
    await expire();
    assert.equal(timeouts.get(groupId)?.has(classic.memberId) ?? false, false);
    assert.equal(coordinator.consumerGroups.get(groupId).members.has(classic.memberId), false);
    assert.equal(coordinator.consumerGroups.get(groupId).members.has(modern.memberId), true);
  }
});

test('empty modern groups retain their records until classic conversion succeeds', async (t) => {
  let deleteFailure = true;
  const deleted = [];
  const plugin = {
    async setTopology() {},
    async getTopology() { return null; },
    async deleteTopology(groupId) {
      deleted.push(groupId);
      if (deleteFailure) { throw new Error('topology storage unavailable'); }
    },
  };
  const { coordinator } = await createFixture(t, {
    initialRebalanceDelayMs: 0,
    streamsGroupTopologyDescriptionPlugin: plugin,
  });
  for (const kind of ['consumer', 'streams']) {
    const groupId = `empty-${kind}-to-classic`;
    const partition = coordinator.partitionFor(groupId);
    const modernGroups = kind === 'consumer' ? coordinator.consumerGroups : coordinator.streamsGroups;
    if (kind === 'consumer') {
      assert.equal(await coordinator.appendConsumerGroupRecords(partition, [{
        key: { type: 'group-metadata', groupId },
        value: { type: 'group-metadata', groupEpoch: 1, metadataHash: 1n },
      }, {
        key: { type: 'target-assignment', groupId, memberId: 'departed' },
        value: { type: 'target-assignment', partitions: [] },
      }]), true);
    } else {
      const group = newStreamsGroupState(groupId);
      group.storedDescriptionTopologyEpoch = 1;
      assert.equal(await coordinator.appendStreamsGroupRecords(partition, [streamsGroupMetadataWrite(group), {
        key: { type: 'streams-group-target-assignment', groupId, memberId: 'departed' },
        value: { type: 'streams-group-target-assignment', activeTasks: [], standbyTasks: [], warmupTasks: [] },
      }]), true);
    }
    assert.ok(modernGroups.has(groupId));
    assert.equal(modernGroups.get(groupId).targetAssignments.has('departed'), true);
    const request = {
      groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
      protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
    };
    if (kind === 'streams') {
      assert.equal((await coordinator.joinGroup(request)).errorCode, 15);
      assert.equal(modernGroups.get(groupId).storedDescriptionTopologyEpoch, -2);
      deleteFailure = false;
    }
    const append = t.mock.method(coordinator, 'appendOffsetLogBatch', async () => {
      throw new Error('offset log unavailable');
    });
    try {
      assert.equal((await coordinator.joinGroup(request)).errorCode, 15);
      assert.ok(modernGroups.has(groupId));
      assert.equal(modernGroups.get(groupId).targetAssignments.has('departed'), true);
      assert.equal(coordinator.groups.has(groupId), false);
    } finally {
      append.mock.restore();
    }
    const joined = await coordinator.joinGroup(request);
    assert.equal(joined.errorCode, 0);
    assert.equal(modernGroups.has(groupId), false);
    assert.ok(coordinator.groups.get(groupId).members.has(joined.memberId));
  }
  assert.deepEqual(deleted, Array(3).fill('empty-streams-to-classic'));
});

test('a classic leave follows a group migrated while the request waits', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const groupId = 'classic-leave-during-migration';
  const joined = await coordinator.joinGroup({
    groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  });
  assert.equal(joined.errorCode, 0);
  assert.equal((await coordinator.syncGroup({
    groupId, generationId: joined.generationId, memberId: joined.memberId,
    assignments: [{ memberId: joined.memberId, assignment: encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0, 1] }]) }],
  })).errorCode, 0);

  let entered;
  let release;
  const ready = new Promise((resolve) => { entered = resolve; });
  const held = coordinator.withOffsetPartitionMutation(coordinator.partitionFor(groupId), () => new Promise((resolve) => {
    release = resolve;
    entered();
  }));
  await ready;
  const migrating = coordinator.consumerGroupHeartbeat(1,
    consumerHeartbeat(groupId, { memberId: 'modern' }), 'modern', 'host');
  const leaving = coordinator.leaveGroup({ groupId, members: [{ memberId: joined.memberId }] });
  release();
  await held;
  assert.equal((await migrating).errorCode, 0);
  const left = await leaving;
  assert.equal(left.errorCode, 0);
  assert.equal(left.members[0].errorCode, 0);
  assert.equal(coordinator.consumerGroups.get(groupId).members.has(joined.memberId), false);
  assert.equal(coordinator.consumerGroups.get(groupId).members.has('modern'), true);
});

test('classic member reservations start after the first group write succeeds', async (t) => {
  const { coordinator } = await createFixture(t);
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const request = {
    groupId: 'slow-first-join', apiVersion: 4, memberId: '', sessionTimeoutMs: 100,
    rebalanceTimeoutMs: 1_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const append = coordinator.appendClassicGroupMetadata.bind(coordinator);
  t.mock.method(coordinator, 'appendClassicGroupMetadata', async (group, assignments) => {
    const persisted = await append(group, assignments);
    now += 150;
    if (group.groupId === 'removed-during-join') {
      coordinator.removeGroup(group, false);
    }
    return persisted;
  });
  const first = await coordinator.joinGroup(request);
  assert.equal(first.errorCode, 79);
  const key = JSON.stringify([request.groupId, first.memberId]);
  assert.equal(coordinator.pendingClassicMemberIds.get(key), now + request.sessionTimeoutMs);
  const removed = await coordinator.joinGroup({ ...request, groupId: 'removed-during-join' });
  assert.equal(removed.errorCode, 15);
  assert.equal(removed.memberId, '');
  coordinator.classicGroupCoordinator.prunePendingClassicMemberIds();
  assert.equal(coordinator.pendingClassicMemberIds.size, 0);
});

test('closing the coordinator clears pending classic member reservations', async (t) => {
  const { coordinator } = await createFixture(t);
  const request = {
    groupId: 'pending-classic-members',
    apiVersion: 4,
    memberId: '',
    sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const first = await coordinator.joinGroup(request);
  const second = await coordinator.joinGroup(request);
  assert.equal(first.errorCode, 79);
  assert.equal(second.errorCode, 79);
  assert.notEqual(first.memberId, second.memberId);
  const classic = coordinator.classicGroupCoordinator;
  assert.equal(coordinator.pendingClassicMemberIds.size, 2);
  assert.equal(classic.pendingClassicMemberIdsExpiryTimer.hasRef(), false);

  await coordinator.close();
  assert.equal(coordinator.pendingClassicMemberIds.size, 0);
  assert.equal(classic.pendingClassicMemberIdsExpiryTimer, undefined);
  assert.equal(classic.pendingClassicMemberIdsExpiryAt, undefined);
});

test('group coordinator migrates classic groups and rejects incompatible share and Streams protocols', async (t) => {
  const { coordinator } = await createFixture(t);
  const classicRequest = {
    groupId: 'classic-protocol-group',
    apiVersion: 4,
    memberId: '',
    sessionTimeoutMs: 10_000,
    rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const reservation = await coordinator.joinGroup(classicRequest);
  assert.equal(reservation.errorCode, 79);
  const joined = await coordinator.joinGroup({ ...classicRequest, memberId: reservation.memberId });
  assert.equal(joined.errorCode, 0);

  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    consumerHeartbeat('classic-protocol-group', { memberId: 'modern-member' }), 'modern-client', '127.0.0.1'))
    .errorCode, 0);
  assert.equal(coordinator.consumerGroups.has('classic-protocol-group'), true);
  assert.equal(coordinator.groups.has('classic-protocol-group'), false);
  assert.equal((await coordinator.shareGroupHeartbeat(1, {
    groupId: 'classic-protocol-group',
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  }, 'share-client', '127.0.0.1')).errorCode, 69);

  const streamsHeartbeat = (groupId) => ({
    groupId,
    memberId: 'streams-member',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 10_000,
    topology: {
      epoch: 1,
      subtopologies: [{
        subtopologyId: 'source',
        sourceTopics: [],
        sourceTopicRegex: [],
        stateChangelogTopics: [],
        repartitionSinkTopics: [],
        repartitionSourceTopics: [],
        copartitionGroups: [],
      }],
    },
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  });
  assert.equal((await coordinator.streamsGroupHeartbeat(1,
    streamsHeartbeat('classic-protocol-group'), 'streams-client', '127.0.0.1')).errorCode, 69);

  const modernJoined = await coordinator.consumerGroupHeartbeat(1,
    consumerHeartbeat('consumer-protocol-group', { memberId: 'modern-member' }), 'modern-client', '127.0.0.1');
  assert.equal(modernJoined.errorCode, 0);
  assert.equal((await coordinator.shareGroupHeartbeat(1, {
    groupId: 'consumer-protocol-group',
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  }, 'share-client', '127.0.0.1')).errorCode, 69);
  assert.equal((await coordinator.streamsGroupHeartbeat(1,
    streamsHeartbeat('consumer-protocol-group'), 'streams-client', '127.0.0.1')).errorCode, 69);

  assert.equal((await coordinator.streamsGroupTopologyDescriptionUpdate({
    groupId: 'missing-plugin-group',
    memberId: 'member',
    topologyEpoch: 1,
    topologyDescription: { subtopologies: [], globalStores: [] },
  })).errorCode, 35);
});

test('consumer group heartbeat updates validate epochs and persist owned partitions', async (t) => {
  const { coordinator, logManager } = await createFixture(t, {}, [['payments', 1, 1]]);
  const groupId = 'modern-update-group';
  const heartbeat = (overrides = {}) => consumerHeartbeat(groupId, {
    memberId: 'modern-member',
    memberEpoch: 0,
    serverAssignor: 'range',
    ...overrides,
  });
  const topicId = logManager.getTopicId('orders');
  const paymentsTopicId = logManager.getTopicId('payments');
  assert.ok(topicId);
  assert.ok(paymentsTopicId);

  const joined = await coordinator.consumerGroupHeartbeat(1,
    heartbeat(), 'modern-client', '127.0.0.1');
  assert.equal(joined.errorCode, 0);
  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    heartbeat({ groupId: 'missing-modern-group', memberEpoch: 1 }), 'modern-client', '127.0.0.1')).errorCode, 69);
  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    heartbeat({ memberId: 'missing-member', memberEpoch: 1 }), 'modern-client', '127.0.0.1')).errorCode, 25);
  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    heartbeat({ memberEpoch: joined.memberEpoch + 1 }), 'modern-client', '127.0.0.1')).errorCode, 110);
  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    heartbeat({ serverAssignor: 'missing', memberEpoch: joined.memberEpoch }), 'modern-client', '127.0.0.1'))
    .errorCode, 112);
  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    heartbeat({ memberEpoch: joined.memberEpoch, topicPartitions: [{
      topicId: 'AgICAgICAgICAgICAgICAg', partitions: [0],
    }] }), 'modern-client', '127.0.0.1')).errorCode, 100);
  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    heartbeat({ memberEpoch: joined.memberEpoch, topicPartitions: [{ topicId, partitions: [99] }] }),
  'modern-client', '127.0.0.1')).errorCode, 3);
  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    heartbeat({ memberEpoch: joined.memberEpoch, topicPartitions: [{ topicId, partitions: [0, 0] }] }),
  'modern-client', '127.0.0.1')).errorCode, 42);
  assert.equal((await coordinator.consumerGroupHeartbeat(1,
    heartbeat({ memberEpoch: joined.memberEpoch, topicPartitions: [{ topicId: paymentsTopicId, partitions: [0] }] }),
  'modern-client', '127.0.0.1')).errorCode, 110);

  const changed = await coordinator.consumerGroupHeartbeat(1,
    heartbeat({
      memberEpoch: joined.memberEpoch,
      rackId: 'rack-b',
    }), 'modern-client', '127.0.0.1');
  assert.equal(changed.errorCode, 0);
  const described = coordinator.describeConsumerGroups([groupId])[0];
  const member = described?.members[0];
  assert.ok(member);
  assert.equal(member.rackId, 'rack-b');
  assert.deepEqual(member.subscribedTopicNames, ['orders']);

  const sameEpochWithoutAssignment = await coordinator.consumerGroupHeartbeat(1,
    heartbeat({ memberEpoch: joined.memberEpoch, topicPartitions: null }), 'modern-client', '127.0.0.1');
  assert.equal(sameEpochWithoutAssignment.errorCode, 0);
  const retry = await coordinator.consumerGroupHeartbeat(1,
    heartbeat({ memberEpoch: joined.memberEpoch, topicPartitions: [] }), 'modern-client', '127.0.0.1');
  assert.equal(retry.errorCode, 0);

  const offsetPartition = coordinator.partitionForGroup(groupId);
  const offsetLog = logManager.getTopic('__consumer_offsets')?.[offsetPartition];
  assert.ok(offsetLog);
  const originalAppend = offsetLog.append;
  offsetLog.append = async () => { throw new Error('heartbeat write unavailable'); };
  try {
    const failed = await coordinator.consumerGroupHeartbeat(1,
      heartbeat({ memberEpoch: changed.memberEpoch, rackId: 'rack-c' }), 'modern-client', '127.0.0.1');
    assert.equal(failed.errorCode, 15);
  } finally {
    offsetLog.append = originalAppend;
  }
});

test('consumer group heartbeat records replay member and assignment state after reopening', async (t) => {
  const options = {
    consumerHeartbeatIntervalMs: 25,
    consumerSessionTimeoutMs: 60_000,
    shareGroupHeartbeatIntervalMs: 25,
    shareGroupSessionTimeoutMs: 60_000,
    streamsGroupHeartbeatIntervalMs: 25,
    streamsGroupSessionTimeoutMs: 60_000,
    streamsGroupInternalTopicCreationTimeoutMs: 100,
  };
  const { coordinator, logManager } = await createFixture(t, options);
  const groupId = 'consumer-replay-group';
  const joined = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat(groupId), 'replay-client', '127.0.0.1');
  assert.equal(joined.errorCode, 0);
  assert.deepEqual(joined.assignment?.topicPartitions.map(({ partitions }) => partitions), [[0, 1]]);

  await coordinator.close();
  const reopened = await KafkaGroupCoordinator.open(logManager, broker, true, options);
  t.after(() => reopened.close());

  const described = reopened.describeConsumerGroups([groupId])[0];
  assert.equal(described?.errorCode, 0);
  assert.equal(described?.members[0]?.memberId, joined.memberId);
  assert.equal(described?.members[0]?.clientId, 'replay-client');
  assert.deepEqual(described?.members[0]?.assignment.topicPartitions.map(({ partitions }) => partitions), [[0, 1]]);
  assert.deepEqual(reopened.listGroups([], ['consumer']).map(({ groupId: listedGroupId }) => listedGroupId), [groupId]);

  const resumed = await reopened.consumerGroupHeartbeat(0,
    consumerHeartbeat(groupId, { memberId: joined.memberId, memberEpoch: joined.memberEpoch }),
    'replay-client', '127.0.0.1');
  assert.equal(resumed.errorCode, 0);
  assert.equal(resumed.assignment, null);
  const left = await reopened.consumerGroupHeartbeat(0,
    consumerHeartbeat(groupId, {
      memberId: joined.memberId,
      memberEpoch: -1,
      subscribedTopicNames: null,
    }), 'replay-client', '127.0.0.1');
  assert.equal(left.errorCode, 0);
  assert.equal((await reopened.deleteGroups([groupId]))[0]?.errorCode, 0);
  assert.equal(reopened.describeConsumerGroups([groupId])[0]?.errorCode, 69);
});

test('group coordinator expires stale consumer, share, and Streams member heartbeats', async (t) => {
  const { coordinator } = await createFixture(t);
  const consumerGroupId = 'expired-consumer-group';
  const consumer = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat(consumerGroupId), 'consumer-client', '127.0.0.3');
  assert.equal(consumer.errorCode, 0);
  const consumerMember = coordinator.consumerGroups.get(consumerGroupId)?.members.get(consumer.memberId);
  assert.ok(consumerMember);
  await coordinator.expireConsumerGroupMember(consumerGroupId, consumer.memberId, consumerMember.lastHeartbeatAt - 1);
  assert.equal(coordinator.consumerGroups.get(consumerGroupId)?.members.size, 1);
  consumerMember.lastHeartbeatAt = Date.now() - 61_000;
  await coordinator.expireConsumerGroupMember(consumerGroupId, consumer.memberId, consumerMember.lastHeartbeatAt);
  assert.equal(coordinator.consumerGroups.get(consumerGroupId)?.members.size ?? 0, 0);

  const shareGroupId = 'expired-share-group';
  const share = await coordinator.shareGroupHeartbeat(1, {
    groupId: shareGroupId,
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  }, 'share-client', '127.0.0.4');
  assert.equal(share.errorCode, 0);
  const shareMember = coordinator.shareGroups.get(shareGroupId)?.members.get(share.memberId);
  assert.ok(shareMember);
  await coordinator.expireShareGroupMember(shareGroupId, share.memberId, shareMember.lastHeartbeatAt - 1);
  assert.equal(coordinator.shareGroups.get(shareGroupId)?.members.size, 1);
  shareMember.lastHeartbeatAt = Date.now() - 61_000;
  await coordinator.expireShareGroupMember(shareGroupId, share.memberId, shareMember.lastHeartbeatAt);
  assert.equal(coordinator.shareGroups.get(shareGroupId)?.members.size ?? 0, 0);

  const streamsGroupId = 'expired-streams-group';
  const streams = await coordinator.streamsGroupHeartbeat(1, {
    groupId: streamsGroupId,
    memberId: 'streams-member',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 10_000,
    topology: { epoch: 0, subtopologies: [{
      subtopologyId: 'source',
      sourceTopics: ['orders'],
      sourceTopicRegex: [],
      stateChangelogTopics: [],
      repartitionSinkTopics: [],
      repartitionSourceTopics: [],
      copartitionGroups: [],
    }] },
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: 'streams-process',
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  }, 'streams-client', '127.0.0.5');
  assert.equal(streams.errorCode, 0);
  const streamsMember = coordinator.streamsGroups.get(streamsGroupId)?.members.get(streams.memberId);
  assert.ok(streamsMember);
  streamsMember.lastHeartbeatAt = Date.now() - 61_000;
  await coordinator.expireStreamsGroupMember(streamsGroupId, streams.memberId, streamsMember.lastHeartbeatAt);
  assert.equal(coordinator.streamsGroups.get(streamsGroupId)?.members.size ?? 0, 0);

  await coordinator.close();
  await coordinator.expireConsumerGroupMember(consumerGroupId, consumer.memberId, Date.now() - 61_000);
});

test('uniform consumer assignor distributes heterogeneous subscriptions across topics', async (t) => {
  const { coordinator, logManager } = await createFixture(t, {}, [['payments', 5, 100]]);
  const originalGetTopicId = logManager.getTopicId.bind(logManager);
  const originalGetTopicName = logManager.getTopicName.bind(logManager);
  const topicIds = {
    orders: '00000000000000000000AA',
    payments: '00000000000000000001AA',
  };
  logManager.getTopicId = (name) => topicIds[name] ?? originalGetTopicId(name);
  logManager.getTopicName = (topicId) => Object.entries(topicIds)
    .find(([, candidateId]) => candidateId === topicId)?.[0] ?? originalGetTopicName(topicId);

  try {
    const first = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('heterogeneous-uniform', {
      serverAssignor: 'uniform',
      subscribedTopicNames: ['orders'],
    }), 'member-a', '127.0.0.10');
    const second = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('heterogeneous-uniform', {
      serverAssignor: 'uniform',
      subscribedTopicNames: ['orders', 'payments'],
    }), 'member-b', '127.0.0.11');
    assert.equal(first.errorCode, 0, first.errorMessage ?? '');
    assert.equal(second.errorCode, 0, second.errorMessage ?? '');

    const firstUpdated = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('heterogeneous-uniform', {
      serverAssignor: 'uniform',
      memberId: first.memberId,
      memberEpoch: first.memberEpoch,
      subscribedTopicNames: ['orders'],
      topicPartitions: [{ topicId: topicIds.orders, partitions: [0] }],
    }), 'member-a', '127.0.0.10');
    const secondUpdated = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('heterogeneous-uniform', {
      serverAssignor: 'uniform',
      memberId: second.memberId,
      memberEpoch: second.memberEpoch,
      subscribedTopicNames: ['orders', 'payments'],
    }), 'member-b', '127.0.0.11');
    assert.equal(firstUpdated.errorCode, 0);
    assert.equal(secondUpdated.errorCode, 0);

    const third = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('heterogeneous-uniform', {
      serverAssignor: 'uniform',
      subscribedTopicNames: ['orders', 'payments'],
    }), 'member-c', '127.0.0.12');
    assert.equal(third.errorCode, 0, third.errorMessage ?? '');

    const targetAssignments = coordinator.consumerGroups.get('heterogeneous-uniform')?.targetAssignments;
    assert.ok(targetAssignments);
    const assignedPartitions = [...targetAssignments.values()].flatMap((topics) =>
      topics.flatMap(({ topicId, partitions }) => partitions.map((partition) => `${topicId}:${partition}`)));
    assert.ok(assignedPartitions.every((partition) =>
      Object.values(topicIds).some((topicId) => partition.startsWith(`${topicId}:`))));
    assert.equal(assignedPartitions.length, 7);
    assert.equal(new Set(assignedPartitions).size, assignedPartitions.length);
    assert.equal(coordinator.describeConsumerGroups(['heterogeneous-uniform'])[0]?.members.length, 3);

    const disjointFirst = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('uniform-disjoint', {
      memberId: 'orders-member',
      serverAssignor: 'uniform',
      subscribedTopicNames: ['orders'],
    }), 'orders-client', '127.0.0.13');
    const disjointSecond = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('uniform-disjoint', {
      memberId: 'payments-member',
      serverAssignor: 'uniform',
      subscribedTopicNames: ['payments'],
    }), 'payments-client', '127.0.0.14');
    assert.equal(disjointFirst.errorCode, 0);
    assert.equal(disjointSecond.errorCode, 0);
    const disjointAssignments = coordinator.consumerGroups.get('uniform-disjoint')?.targetAssignments;
    assert.ok(disjointAssignments);
    assert.deepEqual(disjointAssignments.get('orders-member')?.map(({ topicId, partitions }) => ({
      topicId,
      partitions,
    })), [{ topicId: topicIds.orders, partitions: [0, 1] }]);
    assert.deepEqual(disjointAssignments.get('payments-member')?.map(({ topicId, partitions }) => ({
      topicId,
      partitions,
    })), [{ topicId: topicIds.payments, partitions: [0, 1, 2, 3, 4] }]);
  } finally {
    logManager.getTopicId = originalGetTopicId;
    logManager.getTopicName = originalGetTopicName;
  }
});

test('uniform consumer assignor redistributes prior homogeneous assignments by member quota', async (t) => {
  const { coordinator, logManager } = await createFixture(t, {}, [['payments', 3, 100]]);
  const originalGetTopicId = logManager.getTopicId.bind(logManager);
  const originalGetTopicName = logManager.getTopicName.bind(logManager);
  const topicIds = {
    orders: '00000000000000000000AA',
    payments: '00000000000000000001AA',
  };
  logManager.getTopicId = (name) => topicIds[name] ?? originalGetTopicId(name);
  logManager.getTopicName = (topicId) => Object.entries(topicIds)
    .find(([, candidateId]) => candidateId === topicId)?.[0] ?? originalGetTopicName(topicId);
  const groupId = 'homogeneous-uniform';
  const join = (memberId = '') => coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId, {
    memberId,
    serverAssignor: 'uniform',
    subscribedTopicNames: ['orders', 'payments'],
  }), `client-${memberId || 'new'}`, '127.0.0.30');
  const joinedMembers = [];

  for (let index = 0; index < 3; index += 1) {
    const result = await join();
    assert.equal(result.errorCode, 0, result.errorMessage ?? '');
    joinedMembers.push(result.memberId);
    const assignments = coordinator.consumerGroups.get(groupId)?.targetAssignments;
    assert.ok(assignments);
    const flattened = [...assignments].flatMap(([, topics]) =>
      topics.flatMap(({ topicId, partitions }) => partitions.map((partition) => `${topicId}:${partition}`)));
    assert.equal(flattened.length, 5);
    assert.equal(new Set(flattened).size, 5);
    const memberLoads = joinedMembers.map((memberId) =>
      assignments.get(memberId)?.reduce((total, topic) => total + topic.partitions.length, 0) ?? 0);
    if (joinedMembers.length > 1) {
      assert.equal(Math.max(...memberLoads) - Math.min(...memberLoads), 1);
    }
  }
});

test('uniform consumer assignor reserves the remainder quota for later members', async (t) => {
  const { coordinator, logManager } = await createFixture(t, {}, [['payments', 1, 1]]);
  const originalGetTopicId = logManager.getTopicId.bind(logManager);
  const topicIds = {
    orders: '00000000000000000000AA',
    payments: '00000000000000000001AA',
  };
  logManager.getTopicId = (name) => topicIds[name] ?? originalGetTopicId(name);
  const groupId = 'uniform-remainder-quota';
  const join = (memberId) => coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId, {
    memberId,
    serverAssignor: 'uniform',
    subscribedTopicNames: ['orders', 'payments'],
  }), `client-${memberId}`, '127.0.0.20');

  try {
    assert.equal((await join('z-existing-member')).errorCode, 0);
    assert.equal((await join('a-new-member')).errorCode, 0);
    const assignments = coordinator.consumerGroups.get(groupId)?.targetAssignments;
    assert.ok(assignments);
    const memberLoads = [...assignments].map(([memberId, topics]) => [
      memberId,
      topics.reduce((total, topic) => total + topic.partitions.length, 0),
    ]).sort(([left], [right]) => left.localeCompare(right));
    assert.deepEqual(memberLoads, [['a-new-member', 1], ['z-existing-member', 2]]);
  } finally {
    logManager.getTopicId = originalGetTopicId;
  }
});

test('uniform consumer assignment recovery filters stale topics and invalid prior partitions', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  const groupId = 'uniform-stale-assignment-recovery';
  const join = (memberId) => coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId, {
    memberId,
    serverAssignor: 'uniform',
    subscribedTopicNames: ['orders'],
  }), `client-${memberId}`, '127.0.0.30');

  const first = await join('member-a');
  assert.equal(first.errorCode, 0);
  const group = coordinator.consumerGroups.get(groupId);
  assert.ok(group);
  group.targetAssignments.set(first.memberId, [
    { topicId: '00000000000000000000BB', partitions: [0] },
    { topicId, partitions: [-1, 0, 99, 0] },
  ]);

  const second = await join('member-b');
  assert.equal(second.errorCode, 0, second.errorMessage ?? '');
  const assignments = [...group.targetAssignments.values()].flatMap((topics) => topics);
  assert.ok(assignments.every(({ topicId: assignedTopicId }) => assignedTopicId === topicId));
  assert.deepEqual(assignments.flatMap(({ partitions }) => partitions).sort((left, right) => left - right), [0, 1]);
});

test('consumer group heartbeats select a supported server assignor across member requests', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'conflicting-consumer-assignors';
  const first = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId, {
    memberId: 'range-member',
    serverAssignor: 'range',
  }), 'range-client', '127.0.0.31');
  assert.equal(first.errorCode, 0);

  const conflicting = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId, {
    memberId: 'uniform-member',
    serverAssignor: 'uniform',
  }), 'uniform-client', '127.0.0.32');
  assert.equal(conflicting.errorCode, 0);
});

test('range consumer assignor balances each topic and orders static members before dynamic members', async (t) => {
  const { coordinator, logManager } = await createFixture(t, {}, [['payments', 3, 100]]);
  const originalGetTopicId = logManager.getTopicId.bind(logManager);
  const originalGetTopicName = logManager.getTopicName.bind(logManager);
  const topicIds = {
    orders: '00000000000000000000AA',
    payments: '00000000000000000001AA',
  };
  logManager.getTopicId = (name) => topicIds[name] ?? originalGetTopicId(name);
  logManager.getTopicName = (topicId) => Object.entries(topicIds)
    .find(([, candidateId]) => candidateId === topicId)?.[0] ?? originalGetTopicName(topicId);

  try {
    const ordersTopicId = logManager.getTopicId('orders');
    const paymentsTopicId = logManager.getTopicId('payments');
    assert.ok(ordersTopicId);
    assert.ok(paymentsTopicId);

    const first = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('range-static', {
      serverAssignor: 'range',
      instanceId: 'instance-z',
      subscribedTopicNames: ['orders', 'payments'],
    }), 'range-client-z', '127.0.0.20');
    const second = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('range-static', {
      serverAssignor: 'range',
      instanceId: 'instance-a',
      subscribedTopicNames: ['orders', 'payments'],
    }), 'range-client-a', '127.0.0.21');
    assert.equal(first.errorCode, 0);
    assert.equal(second.errorCode, 0);

    const staticAssignments = coordinator.consumerGroups.get('range-static')?.targetAssignments;
    assert.ok(staticAssignments);
    assert.deepEqual(staticAssignments.get(first.memberId), [
      { topicId: ordersTopicId, partitions: [1] },
      { topicId: paymentsTopicId, partitions: [2] },
    ]);
    assert.deepEqual(staticAssignments.get(second.memberId), [
      { topicId: ordersTopicId, partitions: [0] },
      { topicId: paymentsTopicId, partitions: [0, 1] },
    ]);

    const dynamicFirst = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('range-dynamic', {
      serverAssignor: 'range',
      instanceId: 'instance-a',
      subscribedTopicNames: ['orders'],
    }), 'range-dynamic-a', '127.0.0.22');
    const dynamicSecond = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('range-dynamic', {
      serverAssignor: 'range',
      instanceId: null,
      subscribedTopicNames: ['orders'],
    }), 'range-dynamic-b', '127.0.0.23');
    assert.equal(dynamicFirst.errorCode, 0);
    assert.equal(dynamicSecond.errorCode, 0);
    const dynamicAssignments = coordinator.consumerGroups.get('range-dynamic')?.targetAssignments;
    assert.ok(dynamicAssignments);
    assert.deepEqual(dynamicAssignments.get(dynamicFirst.memberId), [
      { topicId: ordersTopicId, partitions: [0] },
    ]);
    assert.deepEqual(dynamicAssignments.get(dynamicSecond.memberId), [
      { topicId: ordersTopicId, partitions: [1] },
    ]);
  } finally {
    logManager.getTopicId = originalGetTopicId;
    logManager.getTopicName = originalGetTopicName;
  }
});

test('group coordinator persists offsets and reports per-topic commit and deletion errors', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  const committed = await coordinator.commitOffsets({
    groupId: 'offsets-a',
    generationId: -1,
    memberId: '',
    apiVersion: 2,
    topics: [
      { name: 'orders', partitions: [
        { partitionIndex: 0, committedOffset: 5n, committedLeaderEpoch: 3, committedMetadata: 'saved' },
        { partitionIndex: 1, committedOffset: -1n, committedMetadata: null },
        { partitionIndex: 9, committedOffset: 1n, committedMetadata: null },
      ] },
      { name: '__consumer_offsets', partitions: [
        { partitionIndex: 0, committedOffset: 2n, committedMetadata: null },
      ] },
      { name: 'missing', partitions: [
        { partitionIndex: 0, committedOffset: 2n, committedMetadata: null },
      ] },
    ],
  });
  assert.deepEqual(committed.map(({ partitions }) => partitions.map(({ errorCode }) => errorCode)), [
    [0, 28, 3], [17], [3],
  ]);
  assert.equal((await coordinator.commitOffsets({
    groupId: '', generationId: -1, memberId: '', apiVersion: 2, topics: committed.map(({ name, partitions }) => ({
      name,
      partitions: partitions.map(({ partitionIndex }) => ({
        partitionIndex, committedOffset: 1n, committedMetadata: null,
      })),
    })),
  }))[0]?.partitions[0]?.errorCode, 24);
  assert.equal((await coordinator.commitOffsets({
    groupId: 'invalid-retention', generationId: -1, memberId: '', apiVersion: 2,
    retentionTimeMs: -2n,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0, committedOffset: 1n, committedMetadata: null,
    }] }],
  }))[0]?.partitions[0]?.errorCode, 42);

  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  const modernCommit = await coordinator.commitOffsets({
    groupId: 'offsets-modern',
    generationId: -1,
    memberId: '',
    apiVersion: 10,
    topics: [{ name: 'orders', topicId, partitions: [{
      partitionIndex: 1,
      committedOffset: 40n,
      committedLeaderEpoch: 7,
      committedMetadata: 'modern',
    }] }],
  });
  assert.equal(modernCommit[0]?.partitions[0]?.errorCode, 0);

  const commitSingle = (groupId, partition, options = {}) => coordinator.commitOffsets({
    groupId,
    generationId: -1,
    memberId: '',
    apiVersion: 2,
    ...options,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0,
      committedOffset: 1n,
      committedMetadata: null,
      ...partition,
    }] }],
  });
  assert.equal((await commitSingle('epoch-too-low', { committedLeaderEpoch: -2 }, { apiVersion: 6 }))[0]
    ?.partitions[0]?.errorCode, 42);
  assert.equal((await commitSingle('metadata-too-large', { committedMetadata: 'x'.repeat(4_097) }))[0]
    ?.partitions[0]?.errorCode, 12);
  assert.equal((await commitSingle('retention-overflow', {}, {
    retentionTimeMs: 0x7fff_ffff_ffff_ffffn,
  }))[0]?.partitions[0]?.errorCode, 42);
  assert.equal((await commitSingle('offset-overflow', {
    committedOffset: 0x7fff_ffff_ffff_ffffn + 1n,
  }))[0]?.partitions[0]?.errorCode, 28);
  assert.equal((await commitSingle('expires-immediately', {}, { retentionTimeMs: 0n }))[0]
    ?.partitions[0]?.errorCode, 0);
  const expiredOffset = await coordinator.fetchOffsetsResult('expires-immediately', [{
    name: 'orders', partitions: [0],
  }]);
  assert.equal(expiredOffset.topics[0]?.partitions[0]?.committedOffset, -1n);

  const expireDuringFetchGroup = 'expire-during-fetch';
  assert.equal((await commitSingle(expireDuringFetchGroup, {}))[0]?.partitions[0]?.errorCode, 0);
  const committedOffsets = coordinator.offsets.get(expireDuringFetchGroup)?.get('orders');
  const committedOffset = committedOffsets?.get(0);
  assert.ok(committedOffsets && committedOffset);
  committedOffsets.set(0, { ...committedOffset, expiresAt: BigInt(Date.now() - 1) });
  const expiredDuringFetch = await coordinator.fetchOffsetsResult(expireDuringFetchGroup, [{
    name: 'orders', partitions: [0],
  }]);
  assert.equal(expiredDuringFetch.topics[0]?.partitions[0]?.committedOffset, -1n);
  assert.equal(coordinator.offsets.has(expireDuringFetchGroup), false);

  const memberGroup = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('commit-member-group', {
    memberId: 'commit-member',
    instanceId: 'commit-instance',
  }), 'commit-client', '127.0.0.4');
  assert.equal(memberGroup.errorCode, 0);
  const memberCommit = (generationId, memberId, options = {}) => coordinator.commitOffsets({
    groupId: 'commit-member-group',
    generationId,
    memberId,
    apiVersion: 9,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0,
      committedOffset: 2n,
      committedMetadata: null,
    }] }],
    ...options,
  });
  assert.equal((await memberCommit(1, 'unknown-member'))[0]?.partitions[0]?.errorCode, 25);
  assert.equal((await memberCommit(1, memberGroup.memberId, { groupInstanceId: 'wrong-instance' }))[0]
    ?.partitions[0]?.errorCode, 0);
  assert.equal((await memberCommit(memberGroup.memberEpoch + 1, memberGroup.memberId))[0]
    ?.partitions[0]?.errorCode, 113);
  assert.equal((await memberCommit(0, memberGroup.memberId))[0]?.partitions[0]?.errorCode, 113);
  assert.equal((await coordinator.commitOffsets({
    groupId: 'commit-member-group',
    generationId: memberGroup.memberEpoch,
    memberId: memberGroup.memberId,
    apiVersion: 8,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 3n }] }],
  }))[0]?.partitions[0]?.errorCode, 35);

  Object.defineProperty(logManager, 'maxBatchBytes', { configurable: true, value: 1 });
  try {
    assert.equal((await commitSingle('oversized-offset-batch', {}))[0]?.partitions[0]?.errorCode, 42);
  } finally {
    delete logManager.maxBatchBytes;
  }
  const failedAppendGroup = 'failed-offset-append';
  const offsetPartition = coordinator.partitionForGroup(failedAppendGroup);
  const offsetLog = logManager.getTopic('__consumer_offsets')?.[offsetPartition];
  assert.ok(offsetLog);
  const originalOffsetAppend = offsetLog.append;
  offsetLog.append = async () => { throw new Error('offset commit storage unavailable'); };
  try {
    const failedAppend = await commitSingle(failedAppendGroup, {});
    assert.equal(failedAppend[0]?.partitions[0]?.errorCode, 15);
  } finally {
    offsetLog.append = originalOffsetAppend;
  }
  const subscribedDeleteGroup = {
    groupId: 'subscribed-delete-group',
    apiVersion: 4,
    memberId: '',
    sessionTimeoutMs: 10_000,
    rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const deleteMemberReservation = await coordinator.joinGroup(subscribedDeleteGroup);
  assert.equal(deleteMemberReservation.errorCode, 79);
  const deleteMember = await coordinator.joinGroup({ ...subscribedDeleteGroup, memberId: deleteMemberReservation.memberId });
  assert.equal(deleteMember.errorCode, 0);
  assert.equal((await coordinator.deleteOffsets({
    groupId: subscribedDeleteGroup.groupId,
    topics: [{ name: 'orders', partitions: [0] }],
  })).topics[0]?.partitions[0]?.errorCode, 86);
  const subscribedClassicGroup = coordinator.groups.get(subscribedDeleteGroup.groupId);
  const subscribedClassicMember = subscribedClassicGroup?.members.get(deleteMember.memberId);
  assert.ok(subscribedClassicMember);
  const subscriptionMetadata = subscribedClassicMember.protocols.get('range');
  assert.ok(subscriptionMetadata);
  subscribedClassicMember.protocols.set('range', Uint8Array.of(0xff));
  try {
    assert.equal((await coordinator.deleteOffsets({
      groupId: subscribedDeleteGroup.groupId,
      topics: [{ name: 'orders', partitions: [0] }],
    })).topics[0]?.partitions[0]?.errorCode, 86);
  } finally {
    subscribedClassicMember.protocols.set('range', subscriptionMetadata);
  }
  const protocolName = subscribedClassicGroup.protocolName;
  try {
    for (const unavailableProtocol of ['', 'unavailable']) {
      subscribedClassicGroup.protocolName = unavailableProtocol;
      assert.equal((await coordinator.deleteOffsets({
        groupId: subscribedDeleteGroup.groupId,
        topics: [{ name: 'orders', partitions: [0] }],
      })).topics[0]?.partitions[0]?.errorCode, 86);
    }
  } finally {
    subscribedClassicGroup.protocolName = protocolName;
  }
  const deleteFailureGroup = 'delete-offset-failures';
  await commitSingle(deleteFailureGroup, {});
  const deleteOffsetPartition = coordinator.partitionForGroup(deleteFailureGroup);
  const deleteOffsetLog = logManager.getTopic('__consumer_offsets')?.[deleteOffsetPartition];
  assert.ok(deleteOffsetLog);
  const originalDeleteOffsetAppend = deleteOffsetLog.append;
  try {
    deleteOffsetLog.append = async () => { throw new KafkaProduceError(56, 'offset tombstone rejected'); };
    assert.equal((await coordinator.deleteOffsets({
      groupId: deleteFailureGroup,
      topics: [{ name: 'orders', partitions: [0] }],
    })).errorCode, 56);
    deleteOffsetLog.append = async () => { throw new Error('offset tombstone storage unavailable'); };
    assert.equal((await coordinator.deleteOffsets({
      groupId: deleteFailureGroup,
      topics: [{ name: 'orders', partitions: [0] }],
    })).errorCode, 15);
  } finally {
    deleteOffsetLog.append = originalDeleteOffsetAppend;
  }
  Object.defineProperty(logManager, 'maxBatchBytes', { configurable: true, value: 1 });
  try {
    assert.equal((await coordinator.deleteOffsets({
      groupId: deleteFailureGroup,
      topics: [{ name: 'orders', partitions: [0] }],
    })).errorCode, 42);
  } finally {
    delete logManager.maxBatchBytes;
  }

  const allOffsets = await coordinator.fetchOffsetsResult('offsets-a', null);
  assert.deepEqual(allOffsets.topics.map(({ name }) => name), ['orders']);
  assert.deepEqual(allOffsets.topics[0]?.partitions[0], {
    partitionIndex: 0,
    committedOffset: 5n,
    committedLeaderEpoch: -1,
    metadata: 'saved',
    errorCode: 0,
  });
  const fetchedOffsets = await coordinator.fetchOffsets('offsets-a', [{ name: 'orders', partitions: [0] }]);
  const fetchedOffset = fetchedOffsets[0]?.partitions[0]?.committedOffset;
  assert.equal(fetchedOffset, 5n);
  assert.equal((await coordinator.fetchOffsetsResult('offsets-a', [{ name: 'orders', partitions: [0] }], {
    apiVersion: 9,
    memberId: null,
    memberEpoch: -1,
  })).errorCode, 0);
  assert.equal((await coordinator.fetchOffsetsResult('', null)).errorCode, 24);
  assert.equal((await coordinator.fetchOffsetsResult('offsets-a', [{ name: 'orders', partitions: [0] }], {
    apiVersion: 9, memberId: 'unknown', memberEpoch: 1,
  })).errorCode, 0);
  coordinator.consumerGroups.set('offsets-a', { members: new Map() });
  try {
    assert.equal((await coordinator.fetchOffsetsResult('offsets-a', [{ name: 'orders', partitions: [0] }], {
      apiVersion: 9, memberId: 'missing-consumer-member', memberEpoch: 1,
    })).errorCode, 25);
  } finally {
    coordinator.consumerGroups.delete('offsets-a');
  }
  assert.equal((await coordinator.fetchOffsetsResult('offsets-modern', [{
    name: 'orders', topicId: 'AgICAgICAgICAgICAgICAg', partitions: [1],
  }])).topics[0]?.partitions[0]?.committedOffset, -1n);

  const originalDeleteAvailability = coordinator.isCoordinatorAvailable;
  coordinator.isCoordinatorAvailable = () => false;
  assert.equal((await coordinator.deleteOffsets({ groupId: 'offsets-a', topics: [] })).errorCode, 15);
  coordinator.isCoordinatorAvailable = originalDeleteAvailability;
  const originalDeleteRefresh = coordinator.refreshOffsetLogPartition;
  coordinator.refreshOffsetLogPartition = async () => { throw new Error('offset log unavailable'); };
  try {
    assert.equal((await coordinator.deleteOffsets({ groupId: 'offsets-a', topics: [] })).errorCode, 15);
  } finally {
    coordinator.refreshOffsetLogPartition = originalDeleteRefresh;
  }
  coordinator.groups.set('producer-delete-group', {
    protocolType: 'producer',
    members: new Map([['producer-member', {}]]),
  });
  try {
    assert.equal((await coordinator.deleteOffsets({ groupId: 'producer-delete-group', topics: [] })).errorCode, 68);
  } finally {
    coordinator.groups.delete('producer-delete-group');
  }

  const offsetsAPartition = coordinator.partitionForGroup('offsets-a');
  coordinator.isCoordinatorAvailable = () => true;
  try {
    await withUnavailableOffsetsPartition(coordinator, offsetsAPartition, async () => {
      assert.equal((await coordinator.deleteOffsets({
        groupId: 'offsets-a',
        topics: [{ name: 'orders', partitions: [0] }],
      })).errorCode, 15);
    });
  } finally {
    coordinator.isCoordinatorAvailable = originalDeleteAvailability;
  }

  const deleteOffsets = await coordinator.deleteOffsets({
    groupId: 'offsets-a',
    topics: [{ name: 'orders', partitions: [0, 9] }],
  });
  assert.deepEqual(deleteOffsets.topics[0]?.partitions.map(({ errorCode }) => errorCode), [0, 3]);
  assert.equal((await coordinator.fetchOffsetsResult('offsets-a', [{ name: 'orders', partitions: [0] }]))
    .topics[0]?.partitions[0]?.committedOffset, -1n);
  assert.equal((await coordinator.deleteOffsets({ groupId: '', topics: [] })).errorCode, 24);
  assert.equal((await coordinator.deleteOffsets({ groupId: 'not-found', topics: [] })).errorCode, 69);

  await coordinator.commitOffsets({
    groupId: 'offsets-delete-group', generationId: -1, memberId: '', apiVersion: 2,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0, committedOffset: 55n, committedMetadata: null,
    }] }],
  });
  const deletes = await coordinator.deleteGroups(['offsets-delete-group', 'offsets-a', 'absent', '', 'offsets-delete-group']);
  assert.deepEqual(deletes.map(({ errorCode }) => errorCode), [0, 69, 69, 69]);
  assert.equal((await coordinator.leaveGroup({
    groupId: subscribedDeleteGroup.groupId,
    members: [{ memberId: deleteMember.memberId }],
  })).members[0]?.errorCode, 0);
  assert.deepEqual((await coordinator.deleteGroups([deleteFailureGroup])).map(({ errorCode }) => errorCode), [0]);
  assert.deepEqual(coordinator.listGroups([], ['classic']).map(({ groupId }) => groupId), [
    'offsets-modern',
    'subscribed-delete-group',
  ]);
  assert.equal(coordinator.groups.get(subscribedDeleteGroup.groupId)?.state, 'empty');
  assert.deepEqual((await coordinator.deleteGroups([subscribedDeleteGroup.groupId])).map(({ errorCode }) => errorCode), [0]);
  assert.equal(coordinator.groups.has(subscribedDeleteGroup.groupId), false);
});

test('offset operations skip sparse entries and report a missing offset partition', async (t) => {
  const { coordinator } = await createFixture(t);
  const sparseTopics = new Array(1);
  const sparsePartitions = new Array(1);
  const commitRequest = (groupId, topics) => ({
    groupId,
    generationId: -1,
    memberId: '',
    apiVersion: 2,
    topics,
  });

  const skippedTopic = await coordinator.commitOffsets(commitRequest('sparse-topic', sparseTopics));
  assert.equal(0 in skippedTopic, false);
  const skippedPartition = await coordinator.commitOffsets(commitRequest('sparse-partition', [{
    name: 'orders', partitions: sparsePartitions,
  }]));
  assert.equal(0 in skippedPartition[0].partitions, false);

  const transactionManager = { validateTransactionalOffsetCommit: async () => 0 };
  const transactionalRequest = (groupId, topics) => ({
    transactionalId: 'sparse-transaction',
    groupId,
    producerId: 1n,
    producerEpoch: 0,
    generationIdOrMemberEpoch: -1,
    memberId: '',
    apiVersion: 0,
    topics,
  });
  const skippedTransactionalTopic = await coordinator.commitTransactionalOffsets(
    transactionalRequest('sparse-transaction-topic', sparseTopics), transactionManager,
  );
  assert.equal(0 in skippedTransactionalTopic, false);
  const skippedTransactionalPartition = await coordinator.commitTransactionalOffsets(
    transactionalRequest('sparse-transaction-partition', [{ name: 'orders', partitions: sparsePartitions }]),
    transactionManager,
  );
  assert.equal(0 in skippedTransactionalPartition[0].partitions, false);

  await coordinator.commitOffsets(commitRequest('sparse-delete', [{
    name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 1n }],
  }]));
  const skippedDeleteTopic = await coordinator.deleteOffsets({ groupId: 'sparse-delete', topics: sparseTopics });
  assert.equal(0 in skippedDeleteTopic.topics, false);
  const skippedDeletePartition = await coordinator.deleteOffsets({
    groupId: 'sparse-delete',
    topics: [{ name: 'orders', partitions: sparsePartitions }],
  });
  assert.equal(0 in skippedDeletePartition.topics[0].partitions, false);

  const partition = coordinator.partitionForGroup('missing-offset-log');
  const originalAvailability = coordinator.isCoordinatorAvailable;
  coordinator.isCoordinatorAvailable = () => true;
  try {
    await withUnavailableOffsetsPartition(coordinator, partition, async () => {
      const unavailable = await coordinator.commitOffsets(commitRequest('missing-offset-log', [{
        name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 1n }],
      }]));
      assert.equal(unavailable[0].partitions[0].errorCode, 15);
      const unavailableTransactional = await coordinator.commitTransactionalOffsets(
        transactionalRequest('missing-offset-log', [{
          name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 1n }],
        }]),
        transactionManager,
      );
      assert.equal(unavailableTransactional[0].partitions[0].errorCode, 15);
    });
  } finally {
    coordinator.isCoordinatorAvailable = originalAvailability;
  }
});

test('modern offset commits validate assigned and pending partition epochs', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  const groupId = 'modern-offset-epochs';
  const joined = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId), 'client-a', '127.0.0.1');
  assert.equal(joined.errorCode, 0);
  const group = coordinator.consumerGroups.get(groupId);
  assert.ok(group);
  const member = group.members.get(joined.memberId);
  assert.ok(member);
  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  const commit = (generationId) => coordinator.commitOffsets({
    groupId,
    generationId,
    memberId: joined.memberId,
    apiVersion: 9,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 25n }] }],
  });

  member.currentAssignment = {
    ...member.currentAssignment,
    memberEpoch: 2,
    assignedPartitions: [{ topicId, partitions: [0], assignmentEpochs: [0] }],
    partitionsPendingRevocation: [],
  };
  assert.equal((await commit(1))[0]?.partitions[0]?.errorCode, 0);

  member.currentAssignment = {
    ...member.currentAssignment,
    assignedPartitions: [],
    partitionsPendingRevocation: [{ topicId, partitions: [0], assignmentEpochs: [1] }],
  };
  assert.equal((await commit(1))[0]?.partitions[0]?.errorCode, 0);

  member.currentAssignment = {
    ...member.currentAssignment,
    assignedPartitions: [],
    partitionsPendingRevocation: [],
  };
  assert.equal((await commit(1))[0]?.partitions[0]?.errorCode, 113);

  const originalGetTopicId = logManager.getTopicId;
  logManager.getTopicId = (name) => name === 'orders' ? undefined : originalGetTopicId.call(logManager, name);
  try {
    assert.equal((await commit(1))[0]?.partitions[0]?.errorCode, 0);
  } finally {
    logManager.getTopicId = originalGetTopicId;
  }
});

test('Streams offset commits respect task ownership and assignment epochs across subtopologies', async (t) => {
  const { coordinator } = await createFixture(t, {}, [['audit', 2, 1], ['other', 1, 1]]);
  const subtopology = (id, topic) => ({ subtopologyId: id, sourceTopics: [topic], sourceTopicRegex: [],
    stateChangelogTopics: [], repartitionSinkTopics: [], repartitionSourceTopics: [], copartitionGroups: [] });
  const groupId = 'streams-offset-epochs';
  const joined = await coordinator.streamsGroupHeartbeat(1, {
    groupId, memberId: 'member', memberEpoch: 0, endpointInformationEpoch: -1, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 10_000, topology: { epoch: 1, subtopologies: [subtopology('orders', 'orders'),
      subtopology('audit', 'audit')] }, activeTasks: null, standbyTasks: null, warmupTasks: null,
    processId: null, userEndpoint: null, clientTags: null, taskOffsets: null, taskEndOffsets: null,
    shutdownApplication: false,
  }, 'streams-client', '127.0.0.1');
  assert.equal(joined.errorCode, 0);
  const member = coordinator.streamsGroups.get(groupId).members.get('member');
  assert.ok(member.currentAssignment);
  member.currentAssignment = { ...member.currentAssignment, memberEpoch: 5,
    activeTasks: [
      { subtopologyId: 'audit', partitions: [0], assignmentEpochs: [1] },
      { subtopologyId: 'orders', partitions: [0], assignmentEpochs: [2] },
    ],
    activeTasksPendingRevocation: [{ subtopologyId: 'orders', partitions: [1], assignmentEpochs: [1] }],
  };
  const commit = (generationId) => coordinator.commitOffsets({ groupId, generationId, memberId: 'member', apiVersion: 9,
    topics: ['orders', 'audit', 'other'].map((name) => ({ name,
      partitions: (name === 'other' ? [0] : [0, 1]).map((partitionIndex) => ({ partitionIndex, committedOffset: 10n })) })) });
  const errors = (response) => response.map(({ partitions }) => partitions.map(({ errorCode }) => errorCode));
  assert.deepEqual(errors(await commit(1)), [[113, 0], [0, 113], [113]]);
  assert.deepEqual(errors(await commit(2)), [[0, 0], [0, 113], [113]]);
  assert.deepEqual(errors(await commit(6)), [[113, 113], [113, 113], [113]]);

  const topics = [{ name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 10n }] }];
  const commitError = async (request) => (await coordinator.commitOffsets(request))[0].partitions[0].errorCode;
  assert.equal(await commitError({ groupId, generationId: 5, memberId: 'member', apiVersion: 8, topics }), 35);
  assert.equal(await commitError({ groupId, generationId: 5, memberId: 'missing', apiVersion: 9, topics }), 25);

  const transactional = {
    transactionalId: 'txn', groupId, producerId: 10n, producerEpoch: 0,
    generationIdOrMemberEpoch: -1, memberId: '', groupInstanceId: null, apiVersion: 5,
    topics: [{ name: 'missing', partitions: [{ partitionIndex: 0, committedOffset: 10n }] }],
  };
  const transactionError = async (request) =>
    (await coordinator.commitTransactionalOffsets(request, undefined))[0].partitions[0].errorCode;
  assert.equal(await transactionError(transactional), 3);
  assert.equal(await transactionError({ ...transactional, memberId: 'member', generationIdOrMemberEpoch: 6 }), 22);
  assert.equal(await transactionError({ ...transactional, memberId: 'member', generationIdOrMemberEpoch: 6,
    apiVersion: 6 }), 113);
});

test('offset operations distinguish Share, classic, consumer, and Streams membership', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const consumerGroup = 'offset-consumer-membership';
  const classicGroup = 'offset-classic-membership';
  const shareGroup = 'offset-share-membership';
  const streamsGroup = 'offset-streams-membership';
  const consumer = await coordinator.consumerGroupHeartbeat(1,
    consumerHeartbeat(consumerGroup, { memberId: 'consumer' }), 'client', '127.0.0.1');
  const share = await coordinator.shareGroupHeartbeat(1, {
    groupId: shareGroup, memberId: 'share', memberEpoch: 0, rackId: null, subscribedTopicNames: ['orders'],
  }, 'client', '127.0.0.1');
  const classic = await coordinator.joinGroup({
    groupId: classicGroup, apiVersion: 1, memberId: '', sessionTimeoutMs: 10_000,
    rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  });
  const streams = await coordinator.streamsGroupHeartbeat(1, {
    groupId: streamsGroup, memberId: 'streams', memberEpoch: 0, endpointInformationEpoch: -1,
    instanceId: null, rackId: null, rebalanceTimeoutMs: 10_000,
    topology: { epoch: 1, subtopologies: [{ subtopologyId: 'source', sourceTopics: ['orders'], sourceTopicRegex: [],
      stateChangelogTopics: [], repartitionSinkTopics: [], repartitionSourceTopics: [], copartitionGroups: [] }] },
    activeTasks: null, standbyTasks: null, warmupTasks: null, processId: null, userEndpoint: null,
    clientTags: null, taskOffsets: null, taskEndOffsets: null, shutdownApplication: false,
  }, 'client', '127.0.0.1');
  assert.deepEqual([consumer.errorCode, share.errorCode, classic.errorCode, streams.errorCode], [0, 0, 0, 0]);
  assert.equal((await coordinator.syncGroup({ groupId: classicGroup, generationId: classic.generationId,
    memberId: classic.memberId, assignments: [] })).errorCode, 0);

  const topics = [{ name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 1n }] }];
  const commit = async (groupId, apiVersion, generationId = -1, memberId = '') =>
    (await coordinator.commitOffsets({ groupId, apiVersion, generationId, memberId, topics }))[0].partitions[0].errorCode;
  const transaction = async (groupId, apiVersion) =>
    (await coordinator.commitTransactionalOffsets({
      transactionalId: 'txn', groupId, producerId: 1n, producerEpoch: 0, apiVersion,
      generationIdOrMemberEpoch: -1, memberId: '', groupInstanceId: null,
      topics: [{ name: 'missing', partitions: [{ partitionIndex: 0, committedOffset: 1n }] }],
    }, undefined))[0].partitions[0].errorCode;
  assert.equal(await commit(shareGroup, 8, 0, share.memberId), 22);
  assert.equal(await commit(shareGroup, 9, 0, share.memberId), 69);
  assert.equal(await transaction(shareGroup, 5), 22);
  assert.equal(await transaction(shareGroup, 6), 69);
  assert.equal((await coordinator.deleteOffsets({ groupId: shareGroup, topics: [] })).errorCode, 69);
  assert.equal(await commit(classicGroup, 9), 25);
  assert.equal(await transaction(classicGroup, 5), 3);
  assert.equal(await transaction(consumerGroup, 5), 3);
  assert.equal(await transaction(streamsGroup, 5), 3);
  const fetch = (memberId, memberEpoch) => coordinator.fetchOffsetsResult(streamsGroup,
    [{ name: 'orders', partitions: [0] }], { apiVersion: 9, memberId, memberEpoch });
  assert.equal((await fetch('missing', streams.memberEpoch)).errorCode, 25);
  assert.equal((await fetch('streams', streams.memberEpoch + 1)).errorCode, 113);
  assert.equal((await fetch('streams', streams.memberEpoch)).errorCode, 0);
  const missingTopicId = await coordinator.commitTransactionalOffsets({
    transactionalId: 'txn', groupId: streamsGroup, producerId: 1n, producerEpoch: 0, apiVersion: 6,
    generationIdOrMemberEpoch: -1, memberId: '', groupInstanceId: null, topics,
  }, undefined);
  assert.equal(missingTopicId[0].partitions[0].errorCode, 100);
});

test('group coordinator replays committed offsets, tombstones, and expired entries after reopening', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  let recovered;
  t.after(async () => recovered?.close());
  const committed = await coordinator.commitOffsets({
    groupId: 'recovered-offsets',
    generationId: -1,
    memberId: '',
    apiVersion: 2,
    topics: [{ name: 'orders', partitions: [
      { partitionIndex: 0, committedOffset: 42n, committedMetadata: 'kept' },
      { partitionIndex: 1, committedOffset: 43n, committedMetadata: 'deleted' },
    ] }],
  });
  assert.deepEqual(committed[0]?.partitions.map(({ errorCode }) => errorCode), [0, 0]);
  assert.equal((await coordinator.commitOffsets({
    groupId: 'expired-offsets',
    generationId: -1,
    memberId: '',
    apiVersion: 2,
    retentionTimeMs: 0n,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0,
      committedOffset: 99n,
      committedMetadata: 'expired',
    }] }],
  }))[0]?.partitions[0]?.errorCode, 0);
  assert.equal((await coordinator.deleteOffsets({
    groupId: 'recovered-offsets',
    topics: [{ name: 'orders', partitions: [1] }],
  })).topics[0]?.partitions[0]?.errorCode, 0);

  const activeOffsetGroup = 'expired-offset-with-active-member';
  assert.equal((await coordinator.commitOffsets({
    groupId: activeOffsetGroup,
    generationId: -1,
    memberId: '',
    apiVersion: 2,
    retentionTimeMs: 0n,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0,
      committedOffset: 77n,
      committedMetadata: 'kept while active',
    }] }],
  }))[0]?.partitions[0]?.errorCode, 0);
  const activeOffsetMember = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(activeOffsetGroup, {
    memberId: 'recovered-offset-member',
  }), 'client', '127.0.0.1');
  assert.equal(activeOffsetMember.errorCode, 0);

  await coordinator.close();
  recovered = await KafkaGroupCoordinator.open(logManager, broker, true, {
    consumerHeartbeatIntervalMs: 25,
    consumerSessionTimeoutMs: 60_000,
    shareGroupHeartbeatIntervalMs: 25,
    shareGroupSessionTimeoutMs: 60_000,
    streamsGroupHeartbeatIntervalMs: 25,
    streamsGroupSessionTimeoutMs: 60_000,
  });

  const offsets = await recovered.fetchOffsetsResult('recovered-offsets', [{ name: 'orders', partitions: [0, 1] }]);
  assert.deepEqual(offsets.topics[0]?.partitions.map(({ committedOffset, metadata }) => [committedOffset, metadata]), [
    [42n, 'kept'],
    [-1n, ''],
  ]);
  const expired = await recovered.fetchOffsetsResult('expired-offsets', [{ name: 'orders', partitions: [0] }]);
  assert.equal(expired.topics[0]?.partitions[0]?.committedOffset, -1n);
  const activeExpired = await recovered.fetchOffsetsResult(activeOffsetGroup, [{ name: 'orders', partitions: [0] }]);
  assert.equal(activeExpired.topics[0]?.partitions[0]?.committedOffset, 77n);
});

test('group coordinator starts offset retention when the last consumer leaves', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'offset-retention-after-empty';
  const joined = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId, {
    memberId: 'retention-member',
  }), 'client', '127.0.0.1');
  assert.equal(joined.errorCode, 0);
  assert.equal((await coordinator.commitOffsets({
    groupId,
    generationId: joined.memberEpoch,
    memberId: joined.memberId,
    apiVersion: 9,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0,
      committedOffset: 12n,
      committedMetadata: 'active',
    }] }],
  }))[0]?.partitions[0]?.errorCode, 0);

  const stored = coordinator.offsets.get(groupId)?.get('orders')?.get(0);
  assert.ok(stored);
  const committedAt = BigInt(Date.now() - 120_000);
  const retentionMs = 60_000n;
  coordinator.offsets.get(groupId)?.get('orders')?.set(0, {
    ...stored,
    committedAt,
    retentionMs,
    expiresAt: committedAt + retentionMs,
  });
  const activeFetch = await coordinator.fetchOffsetsResult(groupId, [{ name: 'orders', partitions: [0] }]);
  assert.equal(activeFetch.topics[0]?.partitions[0]?.committedOffset, 12n);

  const left = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId, {
    memberId: joined.memberId,
    memberEpoch: -1,
  }), 'client', '127.0.0.1');
  assert.equal(left.errorCode, 0);
  const emptyFetch = await coordinator.fetchOffsetsResult(groupId, [{ name: 'orders', partitions: [0] }]);
  assert.equal(emptyFetch.topics[0]?.partitions[0]?.committedOffset, 12n);

  coordinator.offsetGroupEmptySince.set(groupId, committedAt);
  const expiredFetch = await coordinator.fetchOffsetsResult(groupId, [{ name: 'orders', partitions: [0] }]);
  assert.equal(expiredFetch.topics[0]?.partitions[0]?.committedOffset, -1n);
});

test('group coordinator retains only offsets covered by active consumer subscriptions', async (t) => {
  const { coordinator } = await createFixture(t, {}, [['audit', 1, 1], ['audit-events', 1, 1]]);
  const retentionMs = 60_000n;
  const commitOffsets = async (groupId, topicNames) => {
    const result = await coordinator.commitOffsets({
      groupId,
      generationId: -1,
      memberId: '',
      apiVersion: 2,
      topics: topicNames.map((name) => ({
        name,
        partitions: [{ partitionIndex: 0, committedOffset: 12n, committedMetadata: 'saved' }],
      })),
    });
    assert.deepEqual(result.flatMap(({ partitions }) => partitions.map(({ errorCode }) => errorCode)),
      topicNames.map(() => 0));
  };
  const ageOffsets = (groupId, topicNames) => {
    const committedAt = BigInt(Date.now() - 120_000);
    for (const name of topicNames) {
      const offsets = coordinator.offsets.get(groupId)?.get(name);
      const stored = offsets?.get(0);
      assert.ok(offsets && stored);
      offsets.set(0, {
        ...stored,
        committedAt,
        retentionMs,
        expiresAt: committedAt + retentionMs,
      });
    }
  };
  const fetchOffsets = async (groupId, topicNames) => {
    const result = await coordinator.fetchOffsetsResult(groupId, topicNames.map((name) => ({
      name,
      partitions: [0],
    })));
    return Object.fromEntries(result.topics.map(({ name, partitions }) => [
      name,
      partitions[0]?.committedOffset,
    ]));
  };
  const joinClassicGroup = async (groupId, metadata) => {
    const request = {
      groupId,
      apiVersion: 4,
      memberId: '',
      sessionTimeoutMs: 10_000,
      rebalanceTimeoutMs: 10_000,
      protocolType: 'consumer',
      protocols: [{ name: 'range', metadata }],
    };
    const reservation = await coordinator.joinGroup(request);
    assert.equal(reservation.errorCode, 79);
    const joined = await coordinator.joinGroup({ ...request, memberId: reservation.memberId });
    assert.equal(joined.errorCode, 0);
    const synced = await coordinator.syncGroup({
      groupId,
      generationId: joined.generationId,
      memberId: joined.memberId,
      assignments: [],
    });
    assert.equal(synced.errorCode, 0);
  };

  const explicitGroup = 'offset-retention-explicit-subscription';
  await commitOffsets(explicitGroup, ['orders', 'audit']);
  const explicitMember = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(explicitGroup, {
    memberId: 'orders-member',
    subscribedTopicNames: ['orders'],
  }), 'client', '127.0.0.1');
  assert.equal(explicitMember.errorCode, 0);
  ageOffsets(explicitGroup, ['orders', 'audit']);
  assert.deepEqual(await fetchOffsets(explicitGroup, ['orders', 'audit']), { orders: 12n, audit: -1n });

  const regexGroup = 'offset-retention-regex-subscription';
  await commitOffsets(regexGroup, ['orders', 'audit-events']);
  const regexMember = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(regexGroup, {
    memberId: 'audit-member',
    subscribedTopicNames: [],
    subscribedTopicRegex: 'audit-.*',
  }), 'client', '127.0.0.1');
  assert.equal(regexMember.errorCode, 0);
  ageOffsets(regexGroup, ['orders', 'audit-events']);
  assert.deepEqual(await fetchOffsets(regexGroup, ['orders', 'audit-events']), {
    orders: -1n,
    'audit-events': 12n,
  });

  const classicGroup = 'offset-retention-classic-subscription';
  await commitOffsets(classicGroup, ['orders', 'audit']);
  await joinClassicGroup(classicGroup, encodeConsumerSubscriptionV0(['orders']));
  ageOffsets(classicGroup, ['orders', 'audit']);
  assert.deepEqual(await fetchOffsets(classicGroup, ['orders', 'audit']), { orders: 12n, audit: -1n });

  const unknownSubscriptionGroup = 'offset-retention-unknown-classic-subscription';
  await commitOffsets(unknownSubscriptionGroup, ['orders', 'audit']);
  await joinClassicGroup(unknownSubscriptionGroup, new Uint8Array([0xff]));
  ageOffsets(unknownSubscriptionGroup, ['orders', 'audit']);
  assert.deepEqual(await fetchOffsets(unknownSubscriptionGroup, ['orders', 'audit']), {
    orders: 12n,
    audit: 12n,
  });
});

test('a departed static member no longer retains its subscribed offsets', async (t) => {
  const { coordinator } = await createFixture(t, {}, [['audit-events', 1, 1]]);
  const groupId = 'offset-retention-static-leave';
  const topics = ['orders', 'audit-events'];
  const committed = await coordinator.commitOffsets({ groupId, generationId: -1, memberId: '', apiVersion: 2,
    topics: topics.map((name) => ({name, partitions: [{partitionIndex: 0, committedOffset: 12n}]})) });
  assert.deepEqual(committed.map(({partitions}) => partitions[0].errorCode), [0, 0]);
  const heartbeat = (overrides) => coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, overrides),
    'client', '127.0.0.1');
  assert.equal((await heartbeat({memberId: 'orders-member'})).errorCode, 0);
  const staticMember = await heartbeat({memberId: 'audit-member', instanceId: 'audit-instance',
    subscribedTopicNames: [], subscribedTopicRegex: 'audit-.*'});
  assert.equal(staticMember.errorCode, 0);
  const committedAt = BigInt(Date.now() - 120_000);
  for (const name of topics) {
    const offsets = coordinator.offsets.get(groupId).get(name);
    offsets.set(0, {...offsets.get(0), committedAt, retentionMs: 60_000n, expiresAt: committedAt + 60_000n});
  }
  const fetch = async () => (await coordinator.fetchOffsetsResult(groupId,
    topics.map((name) => ({name, partitions: [0]})))).topics.map(({partitions}) => partitions[0].committedOffset);
  assert.deepEqual(await fetch(), [12n, 12n]);
  const left = await heartbeat({memberId: staticMember.memberId, instanceId: 'audit-instance', memberEpoch: -2,
    subscribedTopicNames: null, subscribedTopicRegex: null, topicPartitions: null});
  assert.equal(left.errorCode, 0);
  assert.deepEqual(await fetch(), [12n, -1n]);
});

test('group coordinator handles stable-offset boundaries and aborted batches during recovery', async (t) => {
  const { coordinator, logManager } = await createFixture(t);

  const emptyAtStableOffset = {
    logStartOffset: 5n,
    logEndOffset: 6n,
    fetch: async () => ({ records: null, lastStableOffset: 5n }),
  };
  coordinator.offsetLogCursors.set(0, 1n);
  await coordinator.offsetLogRecovery.readCommittedOffsetLog(0, emptyAtStableOffset);

  const emptyBeforeStableOffset = {
    logStartOffset: 0n,
    logEndOffset: 1n,
    fetch: async () => ({ records: null, lastStableOffset: 1n }),
  };
  await assert.rejects(coordinator.offsetLogRecovery.readCommittedOffsetLog(1, emptyBeforeStableOffset),
    /ended before its last stable offset/u);

  const offsetRecord = encodeRecordBatch([{
    key: encodeConsumerGroupRecordKey({ type: 'group-metadata', groupId: 'recovery-null-key' }),
    value: null,
  }], logManager.maxBatchBytes, { baseOffset: 0n });
  const invalidStableSequence = {
    logStartOffset: 0n,
    logEndOffset: 1n,
    fetch: async () => ({ records: offsetRecord, lastStableOffset: 0n }),
  };
  await assert.rejects(coordinator.offsetLogRecovery.readCommittedOffsetLog(2, invalidStableSequence),
    /invalid stable offset sequence/u);

  const nullKeyRecord = encodeRecordBatch([{
    key: null,
    value: Uint8Array.of(1),
  }], logManager.maxBatchBytes, { baseOffset: 0n });
  const nullKeyLog = {
    logStartOffset: 0n,
    logEndOffset: 1n,
    fetch: async () => ({ records: nullKeyRecord, lastStableOffset: 1n }),
  };
  await assert.rejects(coordinator.offsetLogRecovery.readCommittedOffsetLog(3, nullKeyLog),
    /record has a null key/u);

  const producerId = 79n;
  const abortedRecord = encodeRecordBatch([{
    key: encodeConsumerGroupRecordKey({ type: 'group-metadata', groupId: 'aborted-recovery' }),
    value: null,
  }], logManager.maxBatchBytes, {
    baseOffset: 10n,
    producerId,
    producerEpoch: 0,
    baseSequence: 0,
    isTransactional: true,
  });
  const abortMarker = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 0),
    value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], logManager.maxBatchBytes, {
    baseOffset: 11n,
    producerId,
    producerEpoch: 0,
    baseSequence: -1,
    isTransactional: true,
    isControlBatch: true,
  });
  const abortedLog = {
    logStartOffset: 10n,
    logEndOffset: 12n,
    fetch: async () => ({
      records: Buffer.concat([abortedRecord, abortMarker]),
      lastStableOffset: 12n,
      abortedTransactions: [
        { producerId, firstOffset: 10n },
        { producerId, firstOffset: 10n },
      ],
    }),
  };
  coordinator.offsetLogCursors.set(4, 0n);
  await coordinator.offsetLogRecovery.readCommittedOffsetLog(4, abortedLog);
  assert.equal(coordinator.offsetLogCursors.get(4), 12n);
  assert.equal(coordinator.abortedOffsetTransactions.get(4)?.has(producerId.toString()), false);
});

test('group coordinator resumes pending-offset scans from the log start and validates fetched sequences', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  const pendingRecord = encodeRecordBatch([{
    key: encodeConsumerGroupRecordKey({ type: 'group-metadata', groupId: 'pending-cursor' }),
    value: null,
  }], logManager.maxBatchBytes, { baseOffset: 1n });
  coordinator.pendingOffsetLogCursors.set(0, 0n);
  await coordinator.offsetLogRecovery.readPendingOffsetLogPartition(0, {
    logStartOffset: 1n,
    logEndOffset: 2n,
    fetch: async () => ({ records: pendingRecord }),
  });
  assert.equal(coordinator.pendingOffsetLogCursors.get(0), 2n);

  let logEndOffset = 1n;
  await coordinator.offsetLogRecovery.readPendingOffsetLogPartition(1, {
    logStartOffset: 0n,
    get logEndOffset() { return logEndOffset; },
    fetch: async () => {
      logEndOffset = 0n;
      return { records: null };
    },
  });
  await assert.rejects(coordinator.offsetLogRecovery.readPendingOffsetLogPartition(2, {
    logStartOffset: 0n,
    logEndOffset: 1n,
    fetch: async () => ({ records: null }),
  }), /ended before its log end offset/u);

  const invalidSequences = [
    { logEndOffset: 1n, records: Buffer.alloc(0), offset: 0n },
    {
      logEndOffset: 2n,
      records: encodeRecordBatch([{
        key: encodeConsumerGroupRecordKey({ type: 'group-metadata', groupId: 'pending-stale' }),
        value: null,
      }], logManager.maxBatchBytes, { baseOffset: 0n }),
      offset: 1n,
    },
    {
      logEndOffset: 1n,
      records: encodeRecordBatch([
        { key: Uint8Array.of(1), value: Uint8Array.of(1) },
        { key: Uint8Array.of(2), value: Uint8Array.of(2) },
      ], logManager.maxBatchBytes),
      offset: 0n,
    },
  ];
  for (const [index, sequence] of invalidSequences.entries()) {
    coordinator.pendingOffsetLogCursors.set(index + 3, sequence.offset);
    await assert.rejects(coordinator.offsetLogRecovery.readPendingOffsetLogPartition(index + 3, {
      logStartOffset: 0n,
      logEndOffset: sequence.logEndOffset,
      fetch: async () => ({ records: sequence.records }),
    }), /invalid pending offset sequence/u);
  }
});

test('group coordinator recovers pending transactional offsets before applying a commit marker', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  let recovered;
  t.after(async () => recovered?.close());
  const groupId = 'recovered-pending-offsets';
  const producerId = 51n;
  const transactionManager = {
    validateTransactionalOffsetCommit: async () => 0,
    appendCoordinatorGeneratedTransactionalBatch: async (
      _transactionalId,
      producerIdArg,
      producerEpoch,
      topicName,
      partition,
      records,
    ) => {
      const offsetLog = logManager.getTopic(topicName)?.[partition];
      assert.ok(offsetLog);
      const recordSet = encodeRecordBatch(records, logManager.maxBatchBytes, {
        producerId: producerIdArg,
        producerEpoch,
        baseSequence: -1,
        isTransactional: true,
        coordinatorGenerated: true,
      });
      return offsetLog.appendCoordinatorGeneratedTransactionalBatch(recordSet, producerIdArg, producerEpoch);
    },
  };

  const committed = await coordinator.commitTransactionalOffsets({
    transactionalId: 'recovery-transaction',
    groupId,
    producerId,
    producerEpoch: 0,
    generationIdOrMemberEpoch: -1,
    memberId: '',
    groupInstanceId: null,
    apiVersion: 0,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 1,
      committedOffset: 71n,
      committedLeaderEpoch: 2,
      committedMetadata: 'recovered',
    }] }],
  }, transactionManager);
  assert.equal(committed[0]?.partitions[0]?.errorCode, 0);

  const offsetPartition = coordinator.partitionForGroup(groupId);
  const offsetLog = logManager.getTopic('__consumer_offsets')?.[offsetPartition];
  assert.ok(offsetLog);
  await coordinator.close();
  recovered = await KafkaGroupCoordinator.open(logManager, broker, true);

  const pendingOffsets = recovered.pendingTransactionalOffsets.get(producerId.toString());
  assert.equal(pendingOffsets?.size, 1);
  assert.deepEqual([...pendingOffsets?.values() ?? []], [{
    groupId,
    topic: 'orders',
    partitionIndex: 1,
  }]);
  assert.equal((await recovered.fetchOffsetsResult(groupId, [{ name: 'orders', partitions: [1] }], {
    requireStable: true,
  })).topics[0]?.partitions[0]?.errorCode, 88);

  const commitMarker = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 1),
    value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], logManager.maxBatchBytes, {
    producerId,
    producerEpoch: 0,
    isTransactional: true,
    isControlBatch: true,
  });
  await offsetLog.appendTransactionMarker(commitMarker, producerId, 0, true);
  await recovered.refreshOffsetLogPartition(offsetPartition);

  assert.equal(recovered.pendingTransactionalOffsets.has(producerId.toString()), false);
  assert.deepEqual((await recovered.fetchOffsetsResult(groupId, [{ name: 'orders', partitions: [1] }], {
    requireStable: true,
  })).topics[0]?.partitions.map(({ committedOffset, metadata, errorCode }) => [
    committedOffset,
    metadata,
    errorCode,
  ]), [[71n, 'recovered', 0]]);
});

test('group coordinator rejects malformed committed offset log records during recovery', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  const groupId = 'malformed-offset-log';
  const partition = coordinator.partitionForGroup(groupId);
  const offsetLog = coordinator.offsetsPartitions[partition];
  assert.ok(offsetLog);
  const key = (targetGroupId = groupId) => new KafkaEncoder()
    .writeInt16(1)
    .writeString(targetGroupId)
    .writeString('orders')
    .writeInt32(0)
    .toUint8Array();

  await offsetLog.append(encodeRecordBatch([{
    key: key(''),
    value: new KafkaEncoder().writeInt16(0).toUint8Array(),
  }], logManager.maxBatchBytes));
  await assert.rejects(coordinator.refreshOffsetLogPartition(partition), /invalid OffsetCommitKey/u);

  coordinator.offsetLogCursors.set(partition, offsetLog.logEndOffset);
  await offsetLog.append(encodeRecordBatch([{
    key: key(),
    value: new KafkaEncoder().writeInt16(5).toUint8Array(),
  }], logManager.maxBatchBytes));
  await assert.rejects(coordinator.refreshOffsetLogPartition(partition), /unsupported value version 5/u);

  coordinator.offsetLogCursors.set(partition, offsetLog.logEndOffset);
  const malformedTopicId = new KafkaEncoder()
    .writeInt16(4)
    .writeInt64(10n)
    .writeInt32(0)
    .writeCompactString('metadata')
    .writeInt64(BigInt(Date.now()))
    .writeTaggedFields(new Map([[0, Uint8Array.of(1)]]))
    .toUint8Array();
  await offsetLog.append(encodeRecordBatch([{
    key: key(),
    value: malformedTopicId,
  }], logManager.maxBatchBytes));
  await assert.rejects(coordinator.refreshOffsetLogPartition(partition), /topic ID tag must contain 16 bytes/u);
});

test('group deletion rejects active groups and retains empty groups when tombstone writes fail', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  const groupId = 'delete-after-commit';
  const joined = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId, {
    memberId: 'delete-member',
  }), 'delete-client', '127.0.0.1');
  assert.equal(joined.errorCode, 0);
  assert.notEqual((await coordinator.deleteGroups([groupId]))[0]?.errorCode, 0);
  assert.equal((await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId, {
    memberId: joined.memberId,
    memberEpoch: -1,
    subscribedTopicNames: null,
  }), 'delete-client', '127.0.0.1')).errorCode, 0);
  assert.equal((await coordinator.commitOffsets({
    groupId,
    generationId: -1,
    memberId: '',
    apiVersion: 2,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0,
      committedOffset: 10n,
      committedMetadata: null,
    }] }],
  }))[0]?.partitions[0]?.errorCode, 0);

  const offsetPartition = coordinator.partitionForGroup(groupId);
  const offsetLog = logManager.getTopic('__consumer_offsets')?.[offsetPartition];
  assert.ok(offsetLog);
  Object.defineProperty(logManager, 'maxBatchBytes', { configurable: true, value: 1 });
  try {
    assert.equal((await coordinator.deleteGroups([groupId]))[0]?.errorCode, 42);
  } finally {
    delete logManager.maxBatchBytes;
  }

  const originalAppend = offsetLog.append;
  offsetLog.append = async () => { throw new KafkaProduceError(45, 'offset group deletion rejected'); };
  try {
    const failed = (await coordinator.deleteGroups([groupId]))[0];
    assert.equal(failed?.errorCode, 45);
    assert.equal(failed?.errorMessage, 'offset group deletion rejected');
  } finally {
    offsetLog.append = originalAppend;
  }

  offsetLog.append = async () => { throw new Error('offset log unavailable'); };
  try {
    const failed = (await coordinator.deleteGroups([groupId]))[0];
    assert.equal(failed?.errorCode, 15);
    assert.equal(failed?.errorMessage, 'offset log unavailable');
  } finally {
    offsetLog.append = originalAppend;
  }
  assert.equal((await coordinator.deleteGroups([groupId]))[0]?.errorCode, 0);
  assert.equal(coordinator.describeConsumerGroups([groupId])[0]?.errorCode, 69);
});

test('group deletion reports partition failures and fills missing results', async (t) => {
  const { coordinator } = await createFixture(t);
  const originalRefresh = coordinator.refreshOffsetLogPartition;
  try {
    coordinator.refreshOffsetLogPartition = async () => {
      throw new KafkaProduceError(56, 'offset partition refresh rejected');
    };
    assert.deepEqual(await coordinator.deleteGroups(['delete-refresh-produce-error']), [{
      groupId: 'delete-refresh-produce-error',
      errorCode: 56,
      errorMessage: 'offset partition refresh rejected',
    }]);

    coordinator.refreshOffsetLogPartition = async () => {
      throw 'offset partition refresh failed';
    };
    assert.deepEqual(await coordinator.deleteGroups(['delete-refresh-non-error']), [{
      groupId: 'delete-refresh-non-error',
      errorCode: 15,
      errorMessage: null,
    }]);
  } finally {
    coordinator.refreshOffsetLogPartition = originalRefresh;
  }

  const originalDelete = coordinator.groupDeletionCoordinator.deleteGroupsFromPartition;
  coordinator.groupDeletionCoordinator.deleteGroupsFromPartition = async () => [];
  try {
    assert.deepEqual(await coordinator.deleteGroups(['delete-missing-result']), [{
      groupId: 'delete-missing-result',
      errorCode: 15,
    }]);
  } finally {
    coordinator.groupDeletionCoordinator.deleteGroupsFromPartition = originalDelete;
  }
});

test('group deletion handles missing tombstone logs and removes empty classic groups', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'classic-group-deletion-log';
  assert.equal((await coordinator.commitOffsets({
    groupId,
    generationId: -1,
    memberId: '',
    apiVersion: 2,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 8n }] }],
  }))[0]?.partitions[0]?.errorCode, 0);
  coordinator.groups.set(groupId, {
    groupId,
    members: new Map(),
    joinWaiters: [],
    syncWaiters: [],
    assignments: new Map(),
    state: 'empty',
    generationId: 0,
    leaderId: '',
    protocolType: 'consumer',
    protocolName: '',
    rebalanceTimer: undefined,
    initialRebalanceDelay: false,
  });

  const partition = coordinator.partitionForGroup(groupId);
  const originalAvailability = coordinator.isCoordinatorAvailable;
  coordinator.isCoordinatorAvailable = () => true;
  try {
    await withUnavailableOffsetsPartition(coordinator, partition, async () => {
      assert.equal((await coordinator.deleteGroups([groupId]))[0]?.errorCode, 15);
    });
  } finally {
    coordinator.isCoordinatorAvailable = originalAvailability;
  }

  assert.equal((await coordinator.deleteGroups([groupId]))[0]?.errorCode, 0);
  assert.equal(coordinator.groups.has(groupId), false);
});

test('group deletion reports unavailable coordinators and active protocol group types', async (t) => {
  const { coordinator } = await createFixture(t);
  const activeMembers = new Map([['active-member', {}]]);
  coordinator.groups.set('active-classic', { members: activeMembers });
  coordinator.consumerGroups.set('active-consumer', { members: activeMembers });
  coordinator.shareGroups.set('active-share', { members: activeMembers });
  coordinator.streamsGroups.set('active-streams', { members: activeMembers });
  const originalAvailability = coordinator.isCoordinatorAvailable;
  coordinator.isCoordinatorAvailable = (groupId) => groupId !== 'unavailable-group' &&
    originalAvailability.call(coordinator, groupId);
  try {
    const results = await coordinator.deleteGroups([
      'unavailable-group',
      'active-classic',
      'active-consumer',
      'active-share',
      'active-streams',
      'missing-group',
    ]);
    assert.deepEqual(results.map(({ errorCode }) => errorCode), [15, 68, 68, 68, 68, 69]);
  } finally {
    coordinator.isCoordinatorAvailable = originalAvailability;
    coordinator.groups.delete('active-classic');
    coordinator.consumerGroups.delete('active-consumer');
    coordinator.shareGroups.delete('active-share');
    coordinator.streamsGroups.delete('active-streams');
  }
});

test('group deletion writes tombstones for empty consumer, share, and Streams records', async (t) => {
  const { coordinator } = await createFixture(t);
  const formerMemberId = 'departed-member';
  const consumerGroupId = 'delete-empty-consumer';
  coordinator.applyConsumerGroupRecord({ type: 'group-metadata', groupId: consumerGroupId },
    encodeConsumerGroupRecordValue({ type: 'group-metadata', groupEpoch: 1, metadataHash: 1n }));
  coordinator.applyConsumerGroupRecord({ type: 'target-assignment', groupId: consumerGroupId, memberId: formerMemberId },
    encodeConsumerGroupRecordValue({ type: 'target-assignment', partitions: [] }));

  const shareGroupId = 'delete-empty-share';
  coordinator.applyShareGroupRecord({ type: 'share-group-metadata', groupId: shareGroupId },
    encodeShareGroupRecordValue({ type: 'share-group-metadata', groupEpoch: 1, metadataHash: 2n }));
  coordinator.applyShareGroupRecord({ type: 'share-group-target-assignment', groupId: shareGroupId, memberId: formerMemberId },
    encodeShareGroupRecordValue({ type: 'share-group-target-assignment', partitions: [] }));

  const streamsGroupId = 'delete-empty-streams';
  coordinator.applyStreamsGroupRecord({ type: 'streams-group-metadata', groupId: streamsGroupId },
    encodeStreamsGroupRecordValue({
      type: 'streams-group-metadata',
      groupEpoch: 1,
      metadataHash: 3n,
      validatedTopologyEpoch: -1,
      lastAssignmentConfigs: null,
      storedDescriptionTopologyEpoch: -1,
      failedDescriptionTopologyEpoch: -1,
    }));
  coordinator.applyStreamsGroupRecord({ type: 'streams-group-target-assignment', groupId: streamsGroupId, memberId: formerMemberId },
    encodeStreamsGroupRecordValue({
      type: 'streams-group-target-assignment', activeTasks: [], standbyTasks: [], warmupTasks: [],
    }));

  const deleted = await coordinator.deleteGroups([consumerGroupId, shareGroupId, streamsGroupId]);
  assert.deepEqual(deleted.map(({ errorCode }) => errorCode), [0, 0, 0]);
  assert.equal(coordinator.consumerGroups.has(consumerGroupId), false);
  assert.equal(coordinator.shareGroups.has(shareGroupId), false);
  assert.equal(coordinator.streamsGroups.has(streamsGroupId), false);
});

test('group record tombstones clear member timers and reset assignment state', async (t) => {
  const { coordinator } = await createFixture(t);
  const consumerId = 'consumer-tombstones';
  coordinator.applyConsumerGroupRecord({ type: 'member-metadata', groupId: consumerId, memberId: 'consumer-member' }, null);
  const consumerGroup = coordinator.consumerGroups.get(consumerId);
  assert.ok(consumerGroup);
  const consumerTimer = setTimeout(() => {}, 60_000);
  const consumerMember = {
    heartbeatTimer: consumerTimer,
    currentAssignment: { assignedPartitions: [{ topic: 'orders', partitions: [0] }] },
  };
  consumerGroup.members.set('consumer-member', consumerMember);
  coordinator.applyConsumerGroupRecord({ type: 'current-assignment', groupId: consumerId, memberId: 'consumer-member' }, null);
  assert.deepEqual(consumerMember.currentAssignment, {
    type: 'current-assignment',
    memberEpoch: 0,
    previousMemberEpoch: -1,
    state: 0,
    assignedPartitions: [],
    partitionsPendingRevocation: [],
  });
  consumerGroup.targetAssignments.set('consumer-member', [{ topic: 'orders', partitions: [0] }]);
  consumerGroup.assignmentEpoch = 3;
  consumerGroup.assignmentTimestamp = 10n;
  coordinator.applyConsumerGroupRecord({ type: 'target-assignment', groupId: consumerId, memberId: 'consumer-member' }, null);
  coordinator.applyConsumerGroupRecord({ type: 'target-assignment-metadata', groupId: consumerId }, null);
  assert.equal(consumerGroup.assignmentEpoch, 0);
  assert.equal(consumerGroup.assignmentTimestamp, 0n);
  coordinator.applyConsumerGroupRecord({ type: 'member-metadata', groupId: consumerId, memberId: 'consumer-member' }, null);
  assert.equal(consumerGroup.members.has('consumer-member'), false);
  consumerGroup.members.set('other-member', { heartbeatTimer: setTimeout(() => {}, 60_000) });
  coordinator.applyConsumerGroupRecord({ type: 'group-metadata', groupId: consumerId }, null);
  assert.equal(coordinator.consumerGroups.has(consumerId), false);

  const shareId = 'share-tombstones';
  coordinator.applyShareGroupRecord({ type: 'share-group-member-metadata', groupId: shareId, memberId: 'share-member' }, null);
  const shareGroup = coordinator.shareGroups.get(shareId);
  assert.ok(shareGroup);
  const shareMember = {
    heartbeatTimer: setTimeout(() => {}, 60_000),
    memberEpoch: 3,
    previousMemberEpoch: 2,
    state: 1,
    assignedPartitions: [{ topicId: 'AQEBAQEBAQEBAQEBAQEBAQ', partitions: [0] }],
  };
  shareGroup.members.set('share-member', shareMember);
  coordinator.applyShareGroupRecord({ type: 'share-group-current-assignment', groupId: shareId, memberId: 'share-member' }, null);
  assert.deepEqual([shareMember.memberEpoch, shareMember.previousMemberEpoch, shareMember.state, shareMember.assignedPartitions],
    [0, -1, 0, []]);
  shareGroup.targetAssignments.set('share-member', []);
  shareGroup.assignmentEpoch = 3;
  shareGroup.assignmentTimestamp = 10n;
  shareGroup.initializedTopicPartitions.set('topic', { topicName: 'orders', partitions: new Set([0]) });
  shareGroup.initializingTopicPartitions.set('topic', { topicName: 'orders', partitions: new Set([0]) });
  shareGroup.deletingTopics.set('topic', 'orders');
  coordinator.applyShareGroupRecord({ type: 'share-group-target-assignment', groupId: shareId, memberId: 'share-member' }, null);
  coordinator.applyShareGroupRecord({ type: 'share-group-target-assignment-metadata', groupId: shareId }, null);
  coordinator.applyShareGroupRecord({ type: 'share-group-state-partition-metadata', groupId: shareId }, null);
  assert.equal(shareGroup.assignmentEpoch, 0);
  assert.equal(shareGroup.assignmentTimestamp, 0n);
  assert.equal(shareGroup.initializedTopicPartitions.size, 0);
  assert.equal(shareGroup.initializingTopicPartitions.size, 0);
  assert.equal(shareGroup.deletingTopics.size, 0);
  coordinator.applyShareGroupRecord({ type: 'share-group-member-metadata', groupId: shareId, memberId: 'share-member' }, null);
  assert.equal(shareGroup.members.has('share-member'), false);
  shareGroup.members.set('other-member', { heartbeatTimer: setTimeout(() => {}, 60_000) });
  coordinator.applyShareGroupRecord({ type: 'share-group-metadata', groupId: shareId }, null);
  assert.equal(coordinator.shareGroups.has(shareId), false);

  const streamsId = 'streams-tombstones';
  coordinator.applyStreamsGroupRecord({ type: 'streams-group-member-metadata', groupId: streamsId, memberId: 'streams-member' }, null);
  const streamsGroup = coordinator.streamsGroups.get(streamsId);
  assert.ok(streamsGroup);
  const streamsMember = {
    heartbeatTimer: setTimeout(() => {}, 60_000),
    currentAssignment: { activeTasks: [], standbyTasks: [], warmupTasks: [] },
  };
  streamsGroup.members.set('streams-member', streamsMember);
  coordinator.applyStreamsGroupRecord({ type: 'streams-group-current-assignment', groupId: streamsId, memberId: 'streams-member' }, null);
  assert.equal(streamsMember.currentAssignment, null);
  streamsGroup.targetAssignments.set('streams-member', { activeTasks: [], standbyTasks: [], warmupTasks: [] });
  streamsGroup.assignmentEpoch = 2;
  streamsGroup.assignmentTimestamp = 10n;
  streamsGroup.topology = { epoch: 1, subtopologies: [] };
  coordinator.applyStreamsGroupRecord({ type: 'streams-group-target-assignment', groupId: streamsId, memberId: 'streams-member' }, null);
  coordinator.applyStreamsGroupRecord({ type: 'streams-group-target-assignment-metadata', groupId: streamsId }, null);
  coordinator.applyStreamsGroupRecord({ type: 'streams-group-topology', groupId: streamsId }, null);
  assert.equal(streamsGroup.assignmentEpoch, 0);
  assert.equal(streamsGroup.assignmentTimestamp, 0n);
  assert.equal(streamsGroup.topology, null);
  assert.equal(streamsGroup.validatedTopologyEpoch, -1);
  assert.equal(streamsGroup.storedDescriptionTopologyEpoch, -1);
  coordinator.applyStreamsGroupRecord({ type: 'streams-group-member-metadata', groupId: streamsId, memberId: 'streams-member' }, null);
  assert.equal(streamsGroup.members.has('streams-member'), false);
  streamsGroup.members.set('other-member', { heartbeatTimer: setTimeout(() => {}, 60_000) });
  coordinator.applyStreamsGroupRecord({ type: 'streams-group-metadata', groupId: streamsId }, null);
  assert.equal(coordinator.streamsGroups.has(streamsId), false);
});

test('group coordinator tracks transactional pending offsets and stable fetch errors', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  const appended = [];
  let appendFailure;
  const transactionManager = {
    validateTransactionalOffsetCommit: async () => 0,
    appendCoordinatorGeneratedTransactionalBatch: async (...args) => {
      if (appendFailure) {
        throw appendFailure;
      }
      appended.push(args);
      const [, producerId, producerEpoch, topicName, partition, records] = args;
      const offsetLog = logManager.getTopic(topicName)?.[partition];
      assert.ok(offsetLog);
      const recordSet = encodeRecordBatch(records, logManager.maxBatchBytes, {
        producerId,
        producerEpoch,
        baseSequence: -1,
        isTransactional: true,
        coordinatorGenerated: true,
      });
      return offsetLog.appendCoordinatorGeneratedTransactionalBatch(recordSet, producerId, producerEpoch);
    },
  };
  const request = (overrides = {}) => ({
    transactionalId: 'txn-a',
    groupId: 'pending-offsets',
    producerId: 10n,
    producerEpoch: 0,
    generationIdOrMemberEpoch: -1,
    memberId: '',
    groupInstanceId: null,
    apiVersion: 0,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0,
      committedOffset: 20n,
      committedLeaderEpoch: 4,
      committedMetadata: null,
    }] }],
    ...overrides,
  });
  const originalAvailability = coordinator.isCoordinatorAvailable;
  coordinator.isCoordinatorAvailable = () => false;
  try {
    assert.equal((await coordinator.commitTransactionalOffsets(request(), transactionManager))[0]
      ?.partitions[0]?.errorCode, 15);
  } finally {
    coordinator.isCoordinatorAvailable = originalAvailability;
  }
  const response = await coordinator.commitTransactionalOffsets(request(), transactionManager);
  assert.equal(response[0]?.partitions[0]?.errorCode, 0);
  assert.equal(appended.length, 1);
  assert.equal(appended[0]?.[0], 'txn-a');
  assert.equal(appended[0]?.[3], '__consumer_offsets');

  const unstable = await coordinator.fetchOffsetsResult('pending-offsets', [{
    name: 'orders', partitions: [0],
  }], { requireStable: true });
  assert.equal(unstable.topics[0]?.partitions[0]?.errorCode, 88);
  assert.deepEqual(coordinator.listGroups([], ['classic']).map(({ groupId }) => groupId), ['pending-offsets']);
  const offsetPartition = coordinator.partitionForGroup('pending-offsets');
  const offsetLog = logManager.getTopic('__consumer_offsets')?.[offsetPartition];
  assert.ok(offsetLog);
  coordinator.isCoordinatorAvailable = () => true;
  try {
    await withUnavailableOffsetsPartition(coordinator, offsetPartition, async () => {
      assert.equal((await coordinator.commitTransactionalOffsets(request(), transactionManager))[0]
        ?.partitions[0]?.errorCode, 15);
    });
  } finally {
    coordinator.isCoordinatorAvailable = originalAvailability;
  }
  const abortMarker = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 0),
    value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], logManager.maxBatchBytes, {
    producerId: 10n,
    producerEpoch: 0,
    isTransactional: true,
    isControlBatch: true,
  });
  await offsetLog.appendTransactionMarker(abortMarker, 10n, 0, false);
  await coordinator.refreshOffsetLogPartition(offsetPartition);
  assert.equal(coordinator.pendingTransactionalOffsets.has('10'), false);
  const abortedOffsets = await coordinator.fetchOffsetsResult('pending-offsets', [{
    name: 'orders', partitions: [0],
  }], { requireStable: true });
  assert.equal(abortedOffsets.topics[0]?.partitions[0]?.errorCode, 0);
  assert.equal(abortedOffsets.topics[0]?.partitions[0]?.committedOffset, -1n);
  assert.deepEqual(coordinator.listGroups([], ['classic']).map(({ groupId }) => groupId), []);

  assert.equal((await coordinator.commitTransactionalOffsets(request({ groupId: '' }), transactionManager))[0]
    ?.partitions[0]?.errorCode, 24);
  assert.equal((await coordinator.commitTransactionalOffsets(request({
    topics: [{ name: '__consumer_offsets', partitions: [{ partitionIndex: 0, committedOffset: 1n }] }],
  }), transactionManager))[0]?.partitions[0]?.errorCode, 17);
  assert.equal((await coordinator.commitTransactionalOffsets(request({
    topics: [{ name: 'missing', partitions: [{ partitionIndex: 0, committedOffset: 1n }] }],
  }), transactionManager))[0]?.partitions[0]?.errorCode, 3);
  assert.equal((await coordinator.commitTransactionalOffsets(request({
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: -1n }] }],
  }), transactionManager))[0]?.partitions[0]?.errorCode, 28);
  assert.equal((await coordinator.commitTransactionalOffsets(request({
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0,
      committedOffset: 1n,
      committedMetadata: 'x'.repeat(4_097),
    }] }],
  }), transactionManager))[0]?.partitions[0]?.errorCode, 12);
  appendFailure = new KafkaProduceError(56, 'transactional offset append rejected');
  assert.equal((await coordinator.commitTransactionalOffsets(request(), transactionManager))[0]
    ?.partitions[0]?.errorCode, 56);
  appendFailure = new Error('transactional offset storage unavailable');
  assert.equal((await coordinator.commitTransactionalOffsets(request(), transactionManager))[0]
    ?.partitions[0]?.errorCode, 15);
  appendFailure = undefined;

  const pendingDeleteRequest = request({
    transactionalId: 'txn-pending-delete',
    groupId: 'pending-delete',
    producerId: 20n,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0,
      committedOffset: 30n,
      committedMetadata: null,
    }] }],
  });
  assert.equal((await coordinator.commitTransactionalOffsets(pendingDeleteRequest, transactionManager))[0]
    ?.partitions[0]?.errorCode, 0);
  coordinator.consumerGroups.set('pending-delete', {
    members: new Map(),
    targetAssignments: new Map([['stale-member', []]]),
  });
  assert.equal((await coordinator.deleteGroups(['pending-delete']))[0]?.errorCode, 0);
  assert.equal(coordinator.consumerGroups.has('pending-delete'), false);

  const modernMember = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat('txn-member-group', {
    memberId: 'txn-member',
  }), 'txn-client', '127.0.0.5');
  assert.equal(modernMember.errorCode, 0);
  assert.equal((await coordinator.commitTransactionalOffsets(request({
    groupId: 'txn-member-group',
    generationIdOrMemberEpoch: modernMember.memberEpoch + 1,
    memberId: modernMember.memberId,
  }), transactionManager))[0]?.partitions[0]?.errorCode, 22);
  assert.equal((await coordinator.commitTransactionalOffsets(request({
    groupId: 'txn-member-group',
    generationIdOrMemberEpoch: modernMember.memberEpoch - 1,
    memberId: modernMember.memberId,
  }), transactionManager))[0]?.partitions[0]?.errorCode, 22);

  const rejectedManager = {
    validateTransactionalOffsetCommit: async () => { throw new Error('must be checked by the transaction coordinator'); },
    appendCoordinatorGeneratedTransactionalBatch: async () => 0n,
  };
  const rejected = await coordinator.commitTransactionalOffsets({
    transactionalId: 'txn-a', groupId: 'rejected-offsets', producerId: 1n, producerEpoch: 0,
    generationIdOrMemberEpoch: -1, memberId: '', groupInstanceId: null, apiVersion: 0,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0, committedOffset: 3n, committedMetadata: null,
    }] }],
  }, rejectedManager);
  assert.equal(rejected[0]?.partitions[0]?.errorCode, 0);
});

test('group coordinator runs classic JoinGroup, SyncGroup, heartbeat, and leave flows', async (t) => {
  const { coordinator } = await createFixture(t);
  const protocol = { name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) };
  const joinRequest = {
    groupId: 'classic-group',
    apiVersion: 4,
    memberId: '',
    sessionTimeoutMs: 10_000,
    rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer',
    protocols: [protocol],
  };
  assert.equal((await coordinator.joinGroup({ ...joinRequest, groupId: '' })).errorCode, 24);
  assert.equal((await coordinator.joinGroup({ ...joinRequest, sessionTimeoutMs: 0 })).errorCode, 26);
  assert.equal((await coordinator.joinGroup({ ...joinRequest, protocolType: '' })).errorCode, 42);
  assert.equal((await coordinator.joinGroup({ ...joinRequest, protocols: [] })).errorCode, 42);
  const aborted = new AbortController();
  aborted.abort();
  assert.equal((await coordinator.joinGroup(joinRequest, aborted.signal)).errorCode, 15);

  const reservation = await coordinator.joinGroup(joinRequest);
  assert.equal(reservation.errorCode, 79);
  assert.ok(reservation.memberId);
  const joined = await coordinator.joinGroup({ ...joinRequest, memberId: reservation.memberId });
  assert.equal(joined.errorCode, 0);
  assert.equal(joined.generationId, 1);
  assert.equal(joined.leader, joined.memberId);
  assert.equal(joined.protocolName, 'range');
  assert.equal(joined.members.length, 1);
  assert.equal((await coordinator.joinGroup({
    ...joinRequest,
    groupId: 'unknown-classic-group',
    memberId: 'missing-member',
  })).errorCode, 25);
  assert.equal((await coordinator.joinGroup({
    ...joinRequest,
    apiVersion: 4,
    memberId: 'unknown-member',
  })).errorCode, 25);
  assert.equal((await coordinator.joinGroup({
    ...joinRequest,
    memberId: joined.memberId,
    protocolType: 'other',
  })).errorCode, 23);
  const classicGroup = coordinator.groups.get('classic-group');
  const joinedMember = classicGroup?.members.get(joined.memberId);
  assert.ok(classicGroup);
  assert.ok(joinedMember);
  classicGroup.members.set('second-protocol-member', {
    ...joinedMember,
    memberId: 'second-protocol-member',
    protocols: new Map([['range', protocol.metadata]]),
  });
  try {
    assert.equal((await coordinator.joinGroup({
      ...joinRequest,
      memberId: joined.memberId,
      protocols: [{ name: 'roundrobin', metadata: encodeConsumerSubscriptionV0(['orders']) }],
    })).errorCode, 23);
  } finally {
    classicGroup.members.delete('second-protocol-member');
  }
  assert.equal((await coordinator.joinGroup({
    ...joinRequest,
    memberId: joined.memberId,
    groupInstanceId: 'unexpected-static-id',
  })).errorCode, 82);
  assert.equal((await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('classic-modern-protocol-conflict'), 'client', '127.0.0.1')).errorCode, 0);
  const classicDowngradeReservation = await coordinator.joinGroup({
    ...joinRequest,
    groupId: 'classic-modern-protocol-conflict',
  });
  assert.equal(classicDowngradeReservation.errorCode, 79);
  assert.equal((await coordinator.joinGroup({
    ...joinRequest,
    groupId: 'classic-modern-protocol-conflict',
    memberId: classicDowngradeReservation.memberId,
  })).errorCode, 0);
  assert.equal(coordinator.groups.has('classic-modern-protocol-conflict'), false);
  assert.equal(coordinator.consumerGroups.has('classic-modern-protocol-conflict'), true);

  const assignment = encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0, 1] }]);
  assert.equal((await coordinator.syncGroup({
    groupId: 'classic-group',
    generationId: joined.generationId + 1,
    memberId: joined.memberId,
    assignments: [],
  })).errorCode, 22);
  assert.equal((await coordinator.syncGroup({
    groupId: 'classic-group',
    generationId: joined.generationId,
    memberId: joined.memberId,
    protocolType: 'other',
    protocolName: joined.protocolName,
    assignments: [],
  })).errorCode, 23);
  const synced = await coordinator.syncGroup({
    groupId: 'classic-group',
    generationId: joined.generationId,
    memberId: joined.memberId,
    protocolType: joined.protocolType,
    protocolName: joined.protocolName,
    assignments: [{ memberId: joined.memberId, assignment }],
  });
  assert.equal(synced.errorCode, 0);
  assert.deepEqual(decodeConsumerAssignment(synced.assignment), [{ topic: 'orders', partitions: [0, 1] }]);
  assert.equal(coordinator.heartbeat({ groupId: '', generationId: 1, memberId: joined.memberId }), 24);
  assert.equal(coordinator.heartbeat({ groupId: 'classic-group', generationId: 2, memberId: joined.memberId }), 22);
  assert.equal(coordinator.heartbeat({ groupId: 'classic-group', generationId: 1, memberId: 'missing-member' }), 25);
  assert.equal(coordinator.heartbeat({
    groupId: 'classic-group', generationId: 1, memberId: joined.memberId, groupInstanceId: 'wrong',
  }), 82);
  assert.equal(coordinator.heartbeat({ groupId: 'classic-group', generationId: 1, memberId: joined.memberId }), 0);
  const originalGroupAvailability = coordinator.isCoordinatorAvailable;
  coordinator.isCoordinatorAvailable = () => false;
  try {
    assert.equal(coordinator.heartbeat({ groupId: 'classic-group', generationId: 1, memberId: joined.memberId }), 15);
    assert.equal((await coordinator.leaveGroup({ groupId: 'classic-group', members: [] })).errorCode, 15);
  } finally {
    coordinator.isCoordinatorAvailable = originalGroupAvailability;
  }
  const previousGroupState = classicGroup.state;
  classicGroup.state = 'preparing';
  assert.equal(coordinator.heartbeat({ groupId: 'classic-group', generationId: 1, memberId: joined.memberId }), 27);
  classicGroup.state = previousGroupState;
  assert.equal(coordinator.describeGroups(['classic-group'], 6)[0]?.groupState, 'Stable');
  assert.deepEqual(coordinator.listGroups(['stable'], ['classic']).map(({ groupId }) => groupId), ['classic-group']);

  assert.equal((await coordinator.leaveGroup({ groupId: '', members: [] })).errorCode, 24);
  const unknownGroup = await coordinator.leaveGroup({ groupId: 'absent-classic', members: [{ memberId: 'missing' }] });
  assert.equal(unknownGroup.errorCode, 0);
  assert.equal(unknownGroup.members[0]?.errorCode, 25);
  const left = await coordinator.leaveGroup({
    groupId: 'classic-group',
    members: [{ memberId: 'missing' }, { memberId: joined.memberId }],
  });
  assert.deepEqual(left.members.map(({ errorCode }) => errorCode), [25, 0]);
  assert.deepEqual(coordinator.describeGroups(['classic-group'], 6)[0]?.members, []);

  const partialLeaveRequest = {
    ...joinRequest,
    groupId: 'classic-partial-leave',
    apiVersion: 1,
    sessionTimeoutMs: 100,
    rebalanceTimeoutMs: 20,
  };
  const partialLeader = await coordinator.joinGroup(partialLeaveRequest);
  const partialSecondJoin = coordinator.joinGroup(partialLeaveRequest);
  const partialLeaderRejoin = coordinator.joinGroup({ ...partialLeaveRequest, memberId: partialLeader.memberId });
  const [partialFollower, partialLeaderJoined] = await Promise.all([partialSecondJoin, partialLeaderRejoin]);
  assert.equal(partialLeaderJoined.errorCode, 0);
  assert.equal(partialFollower.errorCode, 0);
  const partialLeave = await coordinator.leaveGroup({
    groupId: partialLeaveRequest.groupId,
    members: [{ memberId: partialLeaderJoined.memberId }],
  });
  assert.equal(partialLeave.members[0]?.errorCode, 0);
  assert.equal(coordinator.groups.get(partialLeaveRequest.groupId)?.leaderId, partialFollower.memberId);
});

test('classic offset commits validate coordinator group membership before writing', async (t) => {
  const { coordinator } = await createFixture(t);
  const joinRequest = {
    groupId: 'classic-offset-commit',
    apiVersion: 4,
    memberId: '',
    sessionTimeoutMs: 10_000,
    rebalanceTimeoutMs: 1_000,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const reservation = await coordinator.joinGroup(joinRequest);
  const joined = await coordinator.joinGroup({ ...joinRequest, memberId: reservation.memberId });
  const commit = (overrides = {}) => coordinator.commitOffsets({
    groupId: joinRequest.groupId,
    generationId: joined.generationId,
    memberId: joined.memberId,
    apiVersion: 4,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 1n }] }],
    ...overrides,
  });

  assert.equal((await commit())[0].partitions[0].errorCode, 27);
  assert.equal((await commit({
    groupId: 'missing-classic-offset-group',
    generationId: 1,
    memberId: 'missing-member',
  }))[0].partitions[0].errorCode, 22);

  const sync = await coordinator.syncGroup({
    groupId: joinRequest.groupId,
    generationId: joined.generationId,
    memberId: joined.memberId,
    assignments: [],
  });
  assert.equal(sync.errorCode, 0);
  assert.equal((await commit({ generationId: joined.generationId + 1 }))[0].partitions[0].errorCode, 22);
  assert.equal((await commit({ memberId: 'missing-member' }))[0].partitions[0].errorCode, 25);
  assert.equal((await commit({ groupInstanceId: 'wrong-instance' }))[0].partitions[0].errorCode, 25);
});

test('classic SyncGroup validates coordinator, member identity, protocol, generation, and state', async (t) => {
  const { coordinator } = await createFixture(t);
  const syncRequest = (overrides = {}) => ({
    groupId: 'sync-validation-group',
    generationId: 1,
    memberId: 'member-a',
    assignments: [],
    ...overrides,
  });
  const syncError = async (overrides = {}) =>
    (await coordinator.syncGroup(syncRequest(overrides))).errorCode;

  assert.equal(await syncError({ groupId: '' }), 24);
  const originalAvailability = coordinator.isCoordinatorAvailable;
  coordinator.isCoordinatorAvailable = () => false;
  try {
    assert.equal(await syncError(), 15);
  } finally {
    coordinator.isCoordinatorAvailable = originalAvailability;
  }
  assert.equal(await syncError(), 25);

  const joinRequest = {
    groupId: 'sync-validation-group',
    apiVersion: 4,
    memberId: '',
    groupInstanceId: 'static-member-a',
    sessionTimeoutMs: 10_000,
    rebalanceTimeoutMs: 5,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const joined = await coordinator.joinGroup(joinRequest);
  assert.equal(joined.errorCode, 0);
  assert.equal(await syncError({ memberId: 'unknown-member' }), 25);
  assert.equal(await syncError({
    memberId: joined.memberId,
    groupInstanceId: 'wrong-instance',
  }), 82);
  assert.equal(await syncError({
    memberId: joined.memberId,
    protocolType: null,
    protocolName: joined.protocolName,
  }), 23);
  assert.equal(await syncError({
    memberId: joined.memberId,
    protocolType: joined.protocolType,
    protocolName: 'unknown-protocol',
  }), 23);
  assert.equal(await syncError({
    memberId: joined.memberId,
    generationId: joined.generationId + 1,
  }), 22);

  const group = coordinator.groups.get('sync-validation-group');
  assert.ok(group);
  coordinator.beginRebalance(group);
  assert.equal(await syncError({
    memberId: joined.memberId,
    generationId: joined.generationId,
  }), 27);
  const rejoined = await coordinator.joinGroup({ ...joinRequest, memberId: joined.memberId });
  assert.equal(rejoined.errorCode, 0);
  const currentGenerationId = rejoined.generationId;
  const assignment = encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0] }]);
  assert.equal(await syncError({
    memberId: joined.memberId,
    generationId: currentGenerationId,
    protocolType: joined.protocolType,
    protocolName: joined.protocolName,
    assignments: [{ memberId: joined.memberId, assignment }],
  }), 0);
  assert.equal(await syncError({
    memberId: joined.memberId,
    generationId: currentGenerationId,
    protocolType: joined.protocolType,
    protocolName: joined.protocolName,
  }), 0);
});

test('classic SyncGroup resolves waiting followers when the leader submits assignments', async (t) => {
  const { coordinator } = await createFixture(t);
  const joinRequest = {
    groupId: 'sync-waiting-followers',
    apiVersion: 1,
    memberId: '',
    sessionTimeoutMs: 10_000,
    rebalanceTimeoutMs: 2_000,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const leader = await coordinator.joinGroup(joinRequest);
  assert.equal(leader.errorCode, 0);
  const nextJoin = coordinator.joinGroup(joinRequest);
  const leaderRejoin = coordinator.joinGroup({ ...joinRequest, memberId: leader.memberId });
  const [follower, joinedLeader] = await Promise.all([nextJoin, leaderRejoin]);
  assert.equal(follower.errorCode, 0);
  assert.equal(joinedLeader.errorCode, 0);

  const group = coordinator.groups.get(joinRequest.groupId);
  assert.ok(group);
  const leaderId = group.leaderId;
  const followerId = follower.memberId;
  assert.notEqual(leaderId, followerId);
  const assignment = encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [1] }]);
  const followerSync = coordinator.syncGroup({
    groupId: joinRequest.groupId,
    generationId: joinedLeader.generationId,
    memberId: followerId,
    protocolType: 'consumer',
    protocolName: 'range',
    assignments: [],
  });
  const leaderSync = await coordinator.syncGroup({
    groupId: joinRequest.groupId,
    generationId: joinedLeader.generationId,
    memberId: leaderId,
    protocolType: 'consumer',
    protocolName: 'range',
    assignments: [
      { memberId: leaderId, assignment: new Uint8Array() },
      { memberId: followerId, assignment },
    ],
  });
  const followerResult = await followerSync;
  assert.equal(leaderSync.errorCode, 0);
  assert.equal(followerResult.errorCode, 0);
  assert.deepEqual(decodeConsumerAssignment(followerResult.assignment), [{ topic: 'orders', partitions: [1] }]);
});

test('classic heartbeat timeout retains the empty group after its final member leaves', async (t) => {
  const { coordinator } = await createFixture(t);
  const waitFor = async (condition) => {
    const deadline = Date.now() + 5_000;
    while (!condition()) {
      if (Date.now() >= deadline) {throw new Error('Group member did not expire');}
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  };
  const groupId = 'classic-timeout-group';
  const joined = await coordinator.joinGroup({
    groupId,
    apiVersion: 1,
    memberId: '',
    sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 60_000,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  });
  assert.equal(joined.errorCode, 0);
  const group = coordinator.groups.get(groupId);
  const member = group?.members.get(joined.memberId);
  assert.ok(group && member);
  member.sessionTimeoutMs = 5;
  coordinator.refreshMemberTimer(group, member);
  await waitFor(() => group.state === 'empty');
  assert.equal(group.members.size, 0);
  assert.equal(coordinator.groups.get(groupId)?.state, 'empty');

  const leaderTimeoutGroupId = 'classic-leader-timeout-group';
  const leaderTimeoutRequest = {
    groupId: leaderTimeoutGroupId,
    apiVersion: 1,
    memberId: '',
    sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 60_000,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const initialLeader = await coordinator.joinGroup(leaderTimeoutRequest);
  const followerJoin = coordinator.joinGroup(leaderTimeoutRequest);
  const leaderRejoin = coordinator.joinGroup({ ...leaderTimeoutRequest, memberId: initialLeader.memberId });
  const [follower, leader] = await Promise.all([followerJoin, leaderRejoin]);
  assert.equal(leader.errorCode, 0);
  assert.equal(follower.errorCode, 0);
  const leaderTimeoutGroup = coordinator.groups.get(leaderTimeoutGroupId);
  const expiredLeader = leaderTimeoutGroup?.members.get(leader.memberId);
  assert.ok(leaderTimeoutGroup && expiredLeader);
  expiredLeader.sessionTimeoutMs = 5;
  coordinator.refreshMemberTimer(leaderTimeoutGroup, expiredLeader);
  await waitFor(() => leaderTimeoutGroup.members.size === 1 && leaderTimeoutGroup.leaderId === follower.memberId);
  assert.equal(leaderTimeoutGroup.members.size, 1);
  assert.equal(leaderTimeoutGroup.leaderId, follower.memberId);
});

test('classic rebalance removes a group when members lose their shared protocol', async (t) => {
  const { coordinator } = await createFixture(t);
  const request = {
    groupId: 'classic-protocol-loss',
    apiVersion: 4,
    memberId: '',
    sessionTimeoutMs: 100,
    rebalanceTimeoutMs: 1_000,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const reservation = await coordinator.joinGroup(request);
  assert.equal(reservation.errorCode, 79);
  const group = coordinator.groups.get(request.groupId);
  assert.ok(group);
  const { promise: memberAdded, resolve: onMemberAdded } = Promise.withResolvers();
  const setMember = group.members.set.bind(group.members);
  t.mock.method(group.members, 'set', (id, member) => {
    const result = setMember(id, member);
    if (id === reservation.memberId) {onMemberAdded(member);}
    return result;
  });
  const pendingJoin = coordinator.joinGroup({ ...request, memberId: reservation.memberId });
  const timeout = setTimeout(() => onMemberAdded(undefined), 10_000);
  let member;
  try {
    member = await Promise.race([memberAdded, pendingJoin.then(() => undefined)]);
  } finally {
    clearTimeout(timeout);
  }
  assert.ok(member, 'Join did not register the member');
  member.protocols.clear();
  coordinator.completeRebalance(group);
  assert.equal((await pendingJoin).errorCode, 23);
  assert.equal(coordinator.groups.has(request.groupId), false);
});

test('classic coordinator supports legacy joins and releases aborted or timed-out waiters', async (t) => {
  const { coordinator } = await createFixture(t);
  const protocol = { name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) };
  const request = {
    groupId: 'legacy-classic-group',
    apiVersion: 1,
    memberId: '',
    sessionTimeoutMs: 100,
    rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer',
    protocols: [protocol],
  };
  let abortReads = 0;
  const abortDuringRegistration = {
    get aborted() { abortReads += 1; return abortReads === 2; },
    addEventListener() { assert.fail('an aborted join must not register a listener'); },
  };
  const racedJoin = await coordinator.joinGroup({ ...request, groupId: 'aborted-before-wait-classic-group' },
    abortDuringRegistration);
  assert.equal(racedJoin.errorCode, 15);
  assert.equal(coordinator.groups.get('aborted-before-wait-classic-group')?.state, 'empty');

  const joined = await coordinator.joinGroup(request);
  assert.equal(joined.errorCode, 0);
  assert.equal(joined.members.length, 1);

  const secondJoin = coordinator.joinGroup(request);
  const firstRejoin = coordinator.joinGroup({ ...request, memberId: joined.memberId });
  const [second, first] = await Promise.all([secondJoin, firstRejoin]);
  assert.equal(second.errorCode, 0);
  assert.equal(first.errorCode, 0);
  assert.notEqual(second.memberId, first.memberId);

  const syncRequest = (memberId) => ({
    groupId: request.groupId,
    generationId: first.generationId,
    memberId,
    assignments: [],
  });
  const abortSync = new AbortController();
  const abortedSync = coordinator.syncGroup(syncRequest(second.memberId), abortSync.signal);
  setImmediate(() => abortSync.abort());
  assert.equal((await abortedSync).errorCode, 15);
  const alreadyAbortedSync = new AbortController();
  alreadyAbortedSync.abort();
  assert.equal((await coordinator.syncGroup(syncRequest(second.memberId), alreadyAbortedSync.signal)).errorCode, 15);

  const assignment = encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0] }]);
  const leaderSync = await coordinator.syncGroup({
    ...syncRequest(first.memberId),
    assignments: [
      { memberId: first.memberId, assignment },
      { memberId: second.memberId, assignment },
    ],
  });
  assert.equal(leaderSync.errorCode, 0);
  assert.deepEqual(decodeConsumerAssignment(leaderSync.assignment), [{ topic: 'orders', partitions: [0] }]);
  const stableFollowerSync = await coordinator.syncGroup(syncRequest(second.memberId));
  assert.equal(stableFollowerSync.errorCode, 0);
  assert.deepEqual(decodeConsumerAssignment(stableFollowerSync.assignment), [{ topic: 'orders', partitions: [0] }]);

  const abortLeader = new AbortController();
  const abortedLeaderJoin = coordinator.joinGroup({ ...request, memberId: first.memberId }, abortLeader.signal);
  setImmediate(() => abortLeader.abort());
  assert.equal((await abortedLeaderJoin).errorCode, 15);
  assert.equal(coordinator.groups.get(request.groupId)?.leaderId, second.memberId);

  const abortJoin = new AbortController();
  const pendingJoin = coordinator.joinGroup({ ...request, groupId: 'aborted-legacy-group' }, abortJoin.signal);
  setImmediate(() => abortJoin.abort());
  assert.equal((await pendingJoin).errorCode, 15);
  assert.equal(coordinator.groups.get('aborted-legacy-group')?.state, 'empty');
});

test('classic group removal resolves pending waiters and ignores stale member timers', async (t) => {
  const { coordinator } = await createFixture(t);
  const request = {
    groupId: 'classic-removal-waiters',
    apiVersion: 1,
    memberId: '',
    sessionTimeoutMs: 100,
    rebalanceTimeoutMs: 20,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const joined = await coordinator.joinGroup(request);
  assert.equal(joined.errorCode, 0);
  const group = coordinator.groups.get(request.groupId);
  assert.ok(group);
  let joinResult;
  let syncResult;
  const syncTimer = setTimeout(() => {}, 60_000);
  group.joinWaiters.push({ memberId: 'pending-member', resolve: (result) => { joinResult = result; } });
  group.syncWaiters.push({ timer: syncTimer, resolve: (result) => { syncResult = result; } });
  coordinator.removeGroup(group);
  assert.equal(joinResult?.errorCode, 25);
  assert.equal(syncResult?.errorCode, 25);
  assert.equal(coordinator.groups.has(request.groupId), false);

  const staleGroupId = 'classic-stale-member-timer';
  const staleJoin = await coordinator.joinGroup({ ...request, groupId: staleGroupId });
  assert.equal(staleJoin.errorCode, 0);
  const staleGroup = coordinator.groups.get(staleGroupId);
  const member = staleGroup?.members.get(staleJoin.memberId);
  assert.ok(staleGroup && member);
  member.sessionTimeoutMs = 2;
  coordinator.refreshMemberTimer(staleGroup, member);
  coordinator.groups.set(staleGroupId, { ...staleGroup, members: new Map(staleGroup.members) });
  await new Promise((resolve) => setTimeout(resolve, 15));
  assert.equal(staleGroup.members.has(member.memberId), true);
  coordinator.removeMember(staleGroup, 'missing-member');
  coordinator.removeMemberAndRebalance(staleGroup, member.memberId);
  assert.equal(coordinator.groups.get(staleGroupId)?.members.has(member.memberId), true);

  const unjoinedGroupId = 'classic-unjoined-rebalance-member';
  const unjoinedJoin = await coordinator.joinGroup({ ...request, groupId: unjoinedGroupId });
  assert.equal(unjoinedJoin.errorCode, 0);
  const unjoinedGroup = coordinator.groups.get(unjoinedGroupId);
  const unjoinedMember = unjoinedGroup?.members.get(unjoinedJoin.memberId);
  assert.ok(unjoinedGroup && unjoinedMember);
  if (unjoinedGroup.rebalanceTimer) {
    clearTimeout(unjoinedGroup.rebalanceTimer);
  }
  unjoinedGroup.rebalanceTimer = undefined;
  unjoinedGroup.initialRebalanceDelay = false;
  unjoinedMember.joined = false;
  unjoinedMember.rebalanceTimeoutMs = 2;
  coordinator.scheduleRebalance(unjoinedGroup, 2);
  await new Promise((resolve) => setTimeout(resolve, 15));
  assert.equal(coordinator.groups.get(unjoinedGroupId)?.state, 'empty');
});

test('stable classic group metadata recovers and retains its empty state after the last member leaves', async (t) => {
  const options = {
    consumerHeartbeatIntervalMs: 25,
    consumerSessionTimeoutMs: 60_000,
    shareGroupHeartbeatIntervalMs: 25,
    shareGroupSessionTimeoutMs: 60_000,
    streamsGroupHeartbeatIntervalMs: 25,
    streamsGroupSessionTimeoutMs: 60_000,
    streamsGroupInternalTopicCreationTimeoutMs: 100,
  };
  const { coordinator, logManager } = await createFixture(t, options);
  const groupId = 'classic-group-replay';
  const request = {
    groupId,
    apiVersion: 5,
    memberId: '',
    groupInstanceId: 'classic-member-instance',
    sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 5,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const joined = await coordinator.joinGroup(request);
  assert.equal(joined.errorCode, 0);
  const assignment = encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [1] }]);
  const synced = await coordinator.syncGroup({
    groupId,
    generationId: joined.generationId,
    memberId: joined.memberId,
    assignments: [{ memberId: joined.memberId, assignment }],
  });
  assert.equal(synced.errorCode, 0);
  assert.equal(coordinator.groups.get(groupId)?.persisted, true);

  await coordinator.close();
  let reopened = await KafkaGroupCoordinator.open(logManager, broker, true, options);
  t.after(() => reopened.close());
  const recovered = reopened.groups.get(groupId);
  const member = recovered?.members.get(joined.memberId);
  assert.equal(recovered?.state, 'stable');
  assert.equal(recovered?.generationId, joined.generationId);
  assert.equal(recovered?.protocolName, 'range');
  assert.equal(member?.groupInstanceId, 'classic-member-instance');
  assert.deepEqual(Array.from(member?.protocols.get('range') ?? []), Array.from(request.protocols[0].metadata));
  assert.deepEqual(Array.from(member?.assignment ?? []), Array.from(assignment));
  assert.equal(reopened.heartbeat({ groupId, generationId: joined.generationId, memberId: joined.memberId }), 0);

  const left = await reopened.leaveGroup({ groupId, members: [{ memberId: joined.memberId }] });
  assert.equal(left.members[0]?.errorCode, 0);
  await reopened.close();
  reopened = await KafkaGroupCoordinator.open(logManager, broker, true, options);
  assert.equal(reopened.groups.get(groupId)?.state, 'empty');
  assert.equal(reopened.groups.get(groupId)?.members.size, 0);
});

test('classic JoinGroup waits for deletion, replaces static members, and rejects unavailable coordinators', async (t) => {
  const { coordinator } = await createFixture(t);
  const protocol = { name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) };
  const request = {
    groupId: 'join-after-delete',
    apiVersion: 1,
    memberId: '',
    sessionTimeoutMs: 100,
    rebalanceTimeoutMs: 20,
    protocolType: 'consumer',
    protocols: [protocol],
  };
  let finishDeletion;
  const deletion = new Promise((resolve) => { finishDeletion = resolve; });
  coordinator.pendingGroupDeletions.set(request.groupId, deletion);
  let joinedWhileDeleting = false;
  const waitingJoin = coordinator.joinGroup(request).then((result) => {
    joinedWhileDeleting = true;
    return result;
  });
  await Promise.resolve();
  assert.equal(joinedWhileDeleting, false);
  coordinator.pendingGroupDeletions.delete(request.groupId);
  finishDeletion();
  assert.equal((await waitingJoin).errorCode, 0);

  const staticRequest = { ...request, groupId: 'static-classic-group', groupInstanceId: 'instance-a' };
  const initialMember = await coordinator.joinGroup(staticRequest);
  assert.equal(initialMember.errorCode, 0);
  const replacement = await coordinator.joinGroup(staticRequest);
  assert.equal(replacement.errorCode, 0);
  assert.notEqual(replacement.memberId, initialMember.memberId);
  assert.equal(coordinator.groups.get(staticRequest.groupId)?.members.has(initialMember.memberId), false);

  const expiredMemberId = 'expired-member-reservation';
  const reservationKey = JSON.stringify(['expired-reservation-group', expiredMemberId]);
  coordinator.pendingClassicMemberIds.set(reservationKey, Date.now() - 1);
  const expiredReservation = await coordinator.joinGroup({
    ...request,
    apiVersion: 4,
    groupId: 'expired-reservation-group',
    memberId: expiredMemberId,
  });
  assert.equal(expiredReservation.errorCode, 25);
  assert.equal(coordinator.pendingClassicMemberIds.has(reservationKey), false);

  const originalAvailability = coordinator.isCoordinatorAvailable;
  coordinator.isCoordinatorAvailable = () => false;
  assert.equal((await coordinator.joinGroup({ ...request, groupId: 'unavailable-classic-group' })).errorCode, 15);
  coordinator.isCoordinatorAvailable = originalAvailability;
  await coordinator.close();
  assert.equal((await coordinator.joinGroup({ ...request, groupId: 'closed-classic-group' })).errorCode, 15);
});

test('classic static replacement preserves the previous member when persistence fails', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const request = {
    groupId: 'static-replacement-recovery', apiVersion: 9, memberId: '', groupInstanceId: 'instance-a',
    sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const joined = await coordinator.joinGroup(request);
  assert.equal(joined.errorCode, 0);
  const assignment = encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [1] }]);
  assert.equal((await coordinator.syncGroup({
    groupId: request.groupId, generationId: joined.generationId, memberId: joined.memberId,
    assignments: [{ memberId: joined.memberId, assignment }],
  })).errorCode, 0);
  const group = coordinator.groups.get(request.groupId);
  const previousMember = group.members.get(joined.memberId);
  const timestamp = group.currentStateTimestamp;
  const append = coordinator.appendClassicGroupMetadata;
  try {
    for (const failure of [async () => false, async () => { throw new Error('storage unavailable'); }]) {
      coordinator.appendClassicGroupMetadata = failure;
      const result = await coordinator.joinGroup(request);
      assert.equal(result.errorCode, 15);
      assert.equal(group.leaderId, joined.memberId);
      assert.deepEqual([...group.members.keys()], [joined.memberId]);
      assert.equal(group.members.get(joined.memberId), previousMember);
      assert.deepEqual(group.assignments.get(joined.memberId), assignment);
      assert.equal(group.currentStateTimestamp, timestamp);
      assert.equal(coordinator.heartbeat({ groupId: request.groupId, generationId: joined.generationId,
        memberId: joined.memberId, groupInstanceId: 'instance-a' }), 0);
    }
  } finally {
    coordinator.appendClassicGroupMetadata = append;
  }
  const replacement = await coordinator.joinGroup(request);
  assert.equal(replacement.errorCode, 0);
  assert.equal(replacement.skipAssignment, true);
  assert.notEqual(replacement.memberId, joined.memberId);
  assert.equal(group.leaderId, replacement.memberId);
  assert.deepEqual(group.assignments.get(replacement.memberId), assignment);
  const synced = await coordinator.syncGroup({
    groupId: request.groupId, generationId: replacement.generationId, memberId: replacement.memberId,
    groupInstanceId: request.groupInstanceId, assignments: [],
  });
  assert.equal(synced.errorCode, 0);
  assert.deepEqual(synced.assignment, assignment);
  assert.equal((await coordinator.joinGroup({ ...request, memberId: joined.memberId })).errorCode, 82);
  const left = await coordinator.leaveGroup({
    groupId: request.groupId, members: [{ memberId: replacement.memberId, groupInstanceId: request.groupInstanceId }],
  });
  assert.equal(left.members[0].errorCode, 0);
  assert.equal(group.state, 'empty');
});

test('share group record appends report missing partitions and storage failures', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'share-record-append-errors';
  const partition = coordinator.partitionForGroup(groupId);
  const offsetLog = coordinator.offsetsPartitions[partition];
  assert.ok(offsetLog);
  const writes = [{
    key: { type: 'share-group-metadata', groupId },
    value: { type: 'share-group-metadata', groupEpoch: 1, metadataHash: 1n },
  }];
  assert.equal(await coordinator.appendShareGroupRecords(partition, []), true);

  await withUnavailableOffsetsPartition(coordinator, partition, async () => {
    assert.equal(await coordinator.appendShareGroupRecords(partition, writes), false);
  });

  const originalAppend = offsetLog.append;
  offsetLog.append = async () => { throw new Error('share record storage unavailable'); };
  try {
    assert.equal(await coordinator.appendShareGroupRecords(partition, writes), false);
  } finally {
    offsetLog.append = originalAppend;
  }

  const originalAppendShareGroupRecords = coordinator.appendShareGroupRecords;
  coordinator.appendShareGroupRecords = async () => false;
  try {
    assert.equal((await coordinator.shareGroupHeartbeat(1, {
      groupId,
      memberId: 'member-a',
      memberEpoch: 0,
      rackId: null,
      subscribedTopicNames: ['orders'],
    }, 'client', '127.0.0.1')).errorCode, 15);
  } finally {
    coordinator.appendShareGroupRecords = originalAppendShareGroupRecords;
  }
});

test('consumer group record appends report missing partitions and storage failures', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'consumer-record-append-errors';
  const partition = coordinator.partitionForGroup(groupId);
  const offsetLog = coordinator.offsetsPartitions[partition];
  assert.ok(offsetLog);
  const writes = [{
    key: { type: 'group-metadata', groupId },
    value: { type: 'group-metadata', groupEpoch: 1, metadataHash: 1n },
  }];
  assert.equal(await coordinator.appendConsumerGroupRecords(partition, []), true);

  await withUnavailableOffsetsPartition(coordinator, partition, async () => {
    assert.equal(await coordinator.appendConsumerGroupRecords(partition, writes), false);
  });

  const originalAppend = offsetLog.append;
  offsetLog.append = async () => { throw new Error('consumer record storage unavailable'); };
  try {
    assert.equal(await coordinator.appendConsumerGroupRecords(partition, writes), false);
  } finally {
    offsetLog.append = originalAppend;
  }
});

test('Streams group record appends report missing partitions and storage failures', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'streams-record-append-errors';
  const partition = coordinator.partitionForGroup(groupId);
  const offsetLog = coordinator.offsetsPartitions[partition];
  assert.ok(offsetLog);
  const writes = [{
    key: { type: 'streams-group-metadata', groupId },
    value: {
      type: 'streams-group-metadata',
      groupEpoch: 1,
      metadataHash: 1n,
      validatedTopologyEpoch: -1,
      lastAssignmentConfigs: null,
      storedDescriptionTopologyEpoch: -1,
      failedDescriptionTopologyEpoch: -1,
    },
  }];
  assert.equal(await coordinator.appendStreamsGroupRecords(partition, []), true);

  await withUnavailableOffsetsPartition(coordinator, partition, async () => {
    assert.equal(await coordinator.appendStreamsGroupRecords(partition, writes), false);
  });

  const originalAppend = offsetLog.append;
  offsetLog.append = async () => { throw new Error('Streams record storage unavailable'); };
  try {
    assert.equal(await coordinator.appendStreamsGroupRecords(partition, writes), false);
  } finally {
    offsetLog.append = originalAppend;
  }
});

test('group coordinator assigns share members and manages share state offsets', async (t) => {
  const initialized = [];
  const altered = [];
  const deleted = [];
  let alterOutcome = 'success';
  let deleteOutcome = 'success';
  const { coordinator, logManager } = await createFixture(t, {
    initializeShareGroupState: async (_groupId, partitions) => {
      initialized.push(...partitions);
      return partitions.map(({ topicId, partition }) => ({ topicId, partition, errorCode: 0 }));
    },
    alterShareGroupOffsetsState: async (_groupId, partitions) => {
      altered.push(...partitions);
      if (alterOutcome === 'protocol-error') {
        throw new KafkaProduceError(56, 'share offset alteration failed');
      }
      if (alterOutcome === 'storage-error') {
        throw new Error('share offset storage unavailable');
      }
      if (alterOutcome === 'missing-results') {
        return [];
      }
      return partitions.map(({ topicId, partition }) => ({ topicId, partition, errorCode: 0 }));
    },
    deleteShareGroupOffsetsState: async (_groupId, partitions) => {
      deleted.push(...partitions);
      if (deleteOutcome === 'protocol-error') {
        throw new KafkaProduceError(56, 'share offset deletion failed');
      }
      if (deleteOutcome === 'storage-error') {
        throw new Error('share offset storage unavailable');
      }
      if (deleteOutcome === 'missing-results') {
        return [];
      }
      return partitions.map(({ topicId, partition }) => ({ topicId, partition, errorCode: 0 }));
    },
  }, [['uninitialized-topic', 1, 1]]);
  const heartbeat = {
    groupId: 'share-group',
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: 'rack-a',
    subscribedTopicNames: ['orders'],
  };
  assert.equal((await coordinator.shareGroupHeartbeat(0, heartbeat, 'share-client', '127.0.0.1')).errorCode, 35);
  assert.equal((await coordinator.shareGroupHeartbeat(1, { ...heartbeat, groupId: '' }, 'client', 'host')).errorCode, 42);
  assert.equal((await coordinator.shareGroupHeartbeat(1, { ...heartbeat, subscribedTopicNames: [] }, 'client', 'host'))
    .errorCode, 42);

  const joined = await coordinator.shareGroupHeartbeat(1, heartbeat, 'share-client', '127.0.0.1');
  assert.equal(joined.errorCode, 0);
  assert.equal(joined.memberId, 'share-member');
  assert.equal(joined.memberEpoch, 2);
  assert.equal(joined.assignment?.[0]?.partitions.length, 2);
  assert.equal(initialized.length, 2);
  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  assert.deepEqual(coordinator.shareGroupInitializedPartitions('share-group'), [{
    topicId,
    topicName: 'orders',
    partitions: [0, 1],
  }]);
  assert.equal((await coordinator.deleteShareGroupOffsets({ groupId: '', topics: [] })).errorCode, 24);
  assert.equal((await coordinator.deleteShareGroupOffsets({ groupId: 'missing-share-group', topics: [] })).errorCode, 69);
  assert.equal((await coordinator.deleteShareGroupOffsets({ groupId: 'share-group', topics: [] })).errorCode, 68);
  const originalIsCoordinatorAvailable = coordinator.isCoordinatorAvailable;
  coordinator.isCoordinatorAvailable = () => false;
  try {
    assert.equal((await coordinator.deleteShareGroupOffsets({ groupId: 'share-group', topics: [] })).errorCode, 15);
  } finally {
    coordinator.isCoordinatorAvailable = originalIsCoordinatorAvailable;
  }

  const steady = await coordinator.shareGroupHeartbeat(1, {
    ...heartbeat,
    memberEpoch: joined.memberEpoch,
    rackId: null,
    subscribedTopicNames: null,
  }, 'share-client', '127.0.0.1');
  assert.equal(steady.errorCode, 0);
  assert.equal(steady.assignment, null);
  assert.equal((await coordinator.shareGroupHeartbeat(1, {
    ...heartbeat,
    memberEpoch: joined.memberEpoch + 1,
  }, 'share-client', '127.0.0.1')).errorCode, 110);
  assert.equal((await coordinator.shareGroupHeartbeat(1, {
    ...heartbeat,
    memberId: 'unknown-member',
    memberEpoch: 2,
  }, 'share-client', '127.0.0.1')).errorCode, 25);
  assert.equal((await coordinator.alterShareGroupOffsets({
    groupId: 'share-group',
    topics: [{ topicName: 'orders', partitions: [{ partitionIndex: 0, startOffset: 12n }] }],
  })).errorCode, 68);

  const secondJoined = await coordinator.shareGroupHeartbeat(1, {
    ...heartbeat,
    memberId: 'share-member-b',
    memberEpoch: 0,
  }, 'share-client', '127.0.0.1');
  assert.equal(secondJoined.errorCode, 0);

  const described = coordinator.describeShareGroups(['share-group', 'missing-share-group'], true).groups;
  assert.equal(described[0]?.members[0]?.clientId, 'share-client');
  assert.equal(described[0]?.authorizedOperations, 0);
  assert.equal(described[1]?.errorCode, 69);
  assert.deepEqual(coordinator.listGroups([], ['share']).map(({ groupId }) => groupId), ['share-group']);

  const left = await coordinator.shareGroupHeartbeat(1, {
    ...heartbeat,
    memberEpoch: -1,
    subscribedTopicNames: null,
  }, 'share-client', '127.0.0.1');
  assert.equal(left.errorCode, 0);
  assert.equal((await coordinator.shareGroupHeartbeat(1, {
    ...heartbeat,
    memberId: secondJoined.memberId,
    memberEpoch: -1,
    subscribedTopicNames: null,
  }, 'share-client', '127.0.0.1')).errorCode, 0);
  assert.deepEqual((await coordinator.alterShareGroupOffsets({
    groupId: 'share-group',
    topics: [{ topicName: 'orders', partitions: [
      { partitionIndex: 0, startOffset: 12n },
      { partitionIndex: 9, startOffset: 13n },
    ] }, { topicName: 'missing', partitions: [{ partitionIndex: 0, startOffset: 4n }] }],
  })).responses.map(({ partitions }) => partitions.map(({ errorCode }) => errorCode)), [[0, 3], [3]]);
  const alterRequest = {
    groupId: 'share-group',
    topics: [{ topicName: 'orders', partitions: [{ partitionIndex: 0, startOffset: 14n }] }],
  };
  alterOutcome = 'protocol-error';
  const protocolAlter = await coordinator.alterShareGroupOffsets(alterRequest);
  assert.equal(protocolAlter.errorCode, 56);
  assert.equal(protocolAlter.responses[0]?.partitions[0]?.errorCode, 56);
  assert.equal(protocolAlter.errorMessage, 'share offset alteration failed');
  alterOutcome = 'storage-error';
  const storageAlter = await coordinator.alterShareGroupOffsets(alterRequest);
  assert.equal(storageAlter.errorCode, 15);
  assert.equal(storageAlter.responses[0]?.partitions[0]?.errorCode, 15);
  assert.equal(storageAlter.errorMessage, 'share offset storage unavailable');
  alterOutcome = 'missing-results';
  const incompleteAlter = await coordinator.alterShareGroupOffsets(alterRequest);
  assert.equal(incompleteAlter.errorCode, 0);
  assert.equal(incompleteAlter.responses[0]?.partitions[0]?.errorCode, 15);
  alterOutcome = 'success';
  assert.equal(altered.length, 4);

  const deleteRequest = {
    groupId: 'share-group',
    topics: [
      { topicName: 'orders' },
      { topicName: 'uninitialized-topic' },
      { topicName: 'missing' },
    ],
  };
  deleteOutcome = 'protocol-error';
  const protocolDelete = await coordinator.deleteShareGroupOffsets(deleteRequest);
  assert.equal(protocolDelete.errorCode, 56);
  assert.equal(protocolDelete.responses[0]?.errorCode, 56);
  assert.equal(protocolDelete.errorMessage, 'share offset deletion failed');
  deleteOutcome = 'storage-error';
  const storageDelete = await coordinator.deleteShareGroupOffsets(deleteRequest);
  assert.equal(storageDelete.errorCode, 15);
  assert.equal(storageDelete.responses[0]?.errorCode, 15);
  assert.equal(storageDelete.errorMessage, 'share offset storage unavailable');
  deleteOutcome = 'missing-results';
  const incompleteDelete = await coordinator.deleteShareGroupOffsets(deleteRequest);
  assert.equal(incompleteDelete.errorCode, 0);
  assert.equal(incompleteDelete.responses[0]?.errorCode, 15);
  deleteOutcome = 'success';
  assert.deepEqual(await coordinator.deleteShareGroupOffsets({ groupId: 'share-group', topics: [] }), {
    throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: [],
  });
  const originalPersistShareGroupStateMetadata = coordinator.persistShareGroupStateMetadata;
  coordinator.persistShareGroupStateMetadata = async () => false;
  try {
    assert.equal((await coordinator.deleteShareGroupOffsets(deleteRequest)).errorCode, 15);
  } finally {
    coordinator.persistShareGroupStateMetadata = originalPersistShareGroupStateMetadata;
  }
  let persistCalls = 0;
  coordinator.persistShareGroupStateMetadata = async () => ++persistCalls === 1;
  try {
    assert.equal((await coordinator.deleteShareGroupOffsets(deleteRequest)).errorCode, 15);
  } finally {
    coordinator.persistShareGroupStateMetadata = originalPersistShareGroupStateMetadata;
  }
  deleted.length = 0;
  const deletedOffsets = await coordinator.deleteShareGroupOffsets(deleteRequest);
  assert.equal(deletedOffsets.errorCode, 0);
  assert.deepEqual(deletedOffsets.responses.map(({ errorCode }) => errorCode), [0, 3, 3]);
  assert.equal(deleted.length, 2);
  assert.deepEqual(coordinator.shareGroupInitializedPartitions('share-group'), []);
  assert.equal((await coordinator.shareGroupHeartbeat(1, {
    ...heartbeat,
    memberEpoch: -1,
  }, 'share-client', '127.0.0.1')).errorCode, 25);
  assert.equal((await coordinator.deleteGroups(['share-group']))[0]?.errorCode, 0);
});

test('share state initialization handles missing topics, removed groups, and completed initialization', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  const groupId = 'share-initialization-edges';
  const offsetPartition = coordinator.partitionForGroup(groupId);
  assert.equal(await coordinator.initializeShareGroupStatePartitions('missing-share-group', offsetPartition), 0);

  const joined = await coordinator.shareGroupHeartbeat(1, {
    groupId,
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['missing-topic'],
  }, 'client', 'host');
  assert.equal(joined.errorCode, 0);
  const group = coordinator.shareGroups.get(groupId);
  const member = group?.members.get(joined.memberId);
  assert.ok(group);
  assert.ok(member);

  const originalGetTopicId = logManager.getTopicId;
  const originalGetTopicPartitionMetadata = logManager.getTopicPartitionMetadata;
  logManager.getTopicId = function (topicName) {
    return topicName === 'empty-topic' ? 'AgICAgICAgICAgICAgICAg' : originalGetTopicId.call(this, topicName);
  };
  logManager.getTopicPartitionMetadata = function (topicName) {
    return topicName === 'empty-topic' ? [] : originalGetTopicPartitionMetadata.call(this, topicName);
  };
  try {
    member.subscribedTopicNames.push('empty-topic');
    assert.equal(await coordinator.initializeShareGroupStatePartitions(groupId, offsetPartition), 0);
  } finally {
    logManager.getTopicId = originalGetTopicId;
    logManager.getTopicPartitionMetadata = originalGetTopicPartitionMetadata;
  }

  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  member.subscribedTopicNames = ['orders'];
  group.initializedTopicPartitions.clear();
  group.initializingTopicPartitions.set(topicId, { topicName: 'orders', partitions: new Set([0, 1]) });
  coordinator.options.initializeShareGroupState = async (_id, partitions) => partitions.map(({ topicId: id, partition }) => ({
    topicId: id,
    partition,
    errorCode: 0,
  }));
  assert.equal(await coordinator.initializeShareGroupStatePartitions(groupId, offsetPartition), 0);
  assert.deepEqual([...group.initializedTopicPartitions.get(topicId)?.partitions ?? []], [0, 1]);
  assert.equal(group.initializingTopicPartitions.has(topicId), false);

  group.initializedTopicPartitions.clear();
  coordinator.options.initializeShareGroupState = async (_id, partitions) => {
    coordinator.shareGroups.delete(groupId);
    return partitions.map(({ topicId: id, partition }) => ({ topicId: id, partition, errorCode: 0 }));
  };
  assert.equal(await coordinator.initializeShareGroupStatePartitions(groupId, offsetPartition), 15);
  coordinator.shareGroups.set(groupId, group);
});

test('share offset alteration handles coordinator, group, persistence, and empty target boundaries', async (t) => {
  const { coordinator } = await createFixture(t);
  const validRequest = {
    groupId: 'share-offset-boundary',
    topics: [{ topicName: 'orders', partitions: [{ partitionIndex: 0, startOffset: 5n }] }],
  };

  assert.equal((await coordinator.alterShareGroupOffsets({ ...validRequest, groupId: '' })).errorCode, 24);

  const originalAvailability = coordinator.isCoordinatorAvailable;
  coordinator.isCoordinatorAvailable = () => false;
  assert.equal((await coordinator.alterShareGroupOffsets(validRequest)).errorCode, 15);
  coordinator.isCoordinatorAvailable = () => ++availabilityChecks === 1;
  let availabilityChecks = 0;
  assert.equal((await coordinator.alterShareGroupOffsets(validRequest)).errorCode, 15);
  coordinator.isCoordinatorAvailable = originalAvailability;

  const originalRefresh = coordinator.refreshOffsetLogPartition;
  coordinator.refreshOffsetLogPartition = async () => { throw new Error('offset log unavailable'); };
  assert.equal((await coordinator.alterShareGroupOffsets(validRequest)).errorCode, 15);
  assert.equal((await coordinator.deleteShareGroupOffsets({ groupId: validRequest.groupId, topics: [] })).errorCode, 15);
  coordinator.refreshOffsetLogPartition = originalRefresh;

  let deleteAvailabilityChecks = 0;
  coordinator.isCoordinatorAvailable = () => ++deleteAvailabilityChecks === 1;
  assert.equal((await coordinator.deleteShareGroupOffsets({
    groupId: 'share-offset-boundary', topics: [],
  })).errorCode, 15);
  coordinator.isCoordinatorAvailable = originalAvailability;

  coordinator.groups.set('classic-offset-boundary', {});
  assert.equal((await coordinator.alterShareGroupOffsets({
    ...validRequest,
    groupId: 'classic-offset-boundary',
  })).errorCode, 69);
  coordinator.groups.delete('classic-offset-boundary');

  const missingTopic = await coordinator.alterShareGroupOffsets({
    ...validRequest,
    topics: [{ topicName: 'missing-topic', partitions: [{ partitionIndex: 0, startOffset: 5n }] }],
  });
  assert.equal(missingTopic.errorCode, 0);
  assert.equal(missingTopic.responses[0]?.partitions[0]?.errorCode, 3);

  const originalPersist = coordinator.persistShareGroupStateMetadata;
  let persistCalls = 0;
  try {
    coordinator.persistShareGroupStateMetadata = async () => false;
    assert.equal((await coordinator.alterShareGroupOffsets(validRequest)).errorCode, 15);
    persistCalls = 0;
    coordinator.persistShareGroupStateMetadata = async () => {
      persistCalls += 1;
      return persistCalls !== 2;
    };
    assert.equal((await coordinator.alterShareGroupOffsets(validRequest)).errorCode, 15);
    assert.equal(persistCalls, 2);
  } finally {
    coordinator.persistShareGroupStateMetadata = originalPersist;
  }
});

test('share groups replay member, assignment, and initialized-state records after reopening', async (t) => {
  const options = {
    consumerHeartbeatIntervalMs: 25,
    consumerSessionTimeoutMs: 60_000,
    shareGroupHeartbeatIntervalMs: 25,
    shareGroupSessionTimeoutMs: 60_000,
    streamsGroupHeartbeatIntervalMs: 25,
    streamsGroupSessionTimeoutMs: 60_000,
    streamsGroupInternalTopicCreationTimeoutMs: 100,
    initializeShareGroupState: async (_groupId, partitions) => partitions.map(({ topicId, partition }) => ({
      topicId,
      partition,
      errorCode: 0,
    })),
  };
  const { coordinator, logManager } = await createFixture(t, options);
  const heartbeat = {
    groupId: 'share-replay-group',
    memberId: 'share-replay-member',
    memberEpoch: 0,
    rackId: 'rack-a',
    subscribedTopicNames: ['orders'],
  };
  const joined = await coordinator.shareGroupHeartbeat(1, heartbeat, 'replay-client', '127.0.0.1');
  assert.equal(joined.errorCode, 0);
  assert.equal(coordinator.shareGroupInitializedPartitions('share-replay-group')[0]?.partitions.length, 2);

  const originalAppend = coordinator.appendShareGroupRecords;
  coordinator.appendShareGroupRecords = async () => false;
  try {
    assert.equal((await coordinator.shareGroupHeartbeat(1, {
      ...heartbeat,
      memberId: 'uncommitted-member',
    }, 'replay-client', '127.0.0.1')).errorCode, 15);
  } finally {
    coordinator.appendShareGroupRecords = originalAppend;
  }

  const expectedInitializedPartitions = coordinator.shareGroupInitializedPartitions('share-replay-group');
  await coordinator.close();
  const reopened = await KafkaGroupCoordinator.open(logManager, broker, true, options);
  t.after(() => reopened.close());
  const described = reopened.describeShareGroups(['share-replay-group']).groups[0];
  assert.equal(described?.errorCode, 0);
  assert.equal(described?.groupEpoch, joined.memberEpoch);
  assert.equal(described?.members[0]?.clientId, 'replay-client');
  assert.equal(described?.members[0]?.assignment.topicPartitions[0]?.partitions.length, 2);
  assert.deepEqual(reopened.shareGroupInitializedPartitions('share-replay-group'),
    expectedInitializedPartitions);

  const steady = await reopened.shareGroupHeartbeat(1, {
    ...heartbeat,
    memberEpoch: joined.memberEpoch,
    rackId: null,
    subscribedTopicNames: null,
  }, 'replay-client', '127.0.0.1');
  assert.equal(steady.errorCode, 0);
  assert.equal(steady.memberEpoch, joined.memberEpoch);
  assert.equal(steady.assignment, null);

  assert.equal((await reopened.shareGroupHeartbeat(1, {
    ...heartbeat,
    memberEpoch: -1,
    subscribedTopicNames: null,
  }, 'replay-client', '127.0.0.1')).errorCode, 0);
  assert.equal((await reopened.deleteGroups(['share-replay-group']))[0]?.errorCode, 0);
  await reopened.close();
  const afterDelete = await KafkaGroupCoordinator.open(logManager, broker, true, options);
  t.after(() => afterDelete.close());
  assert.equal(afterDelete.describeShareGroups(['share-replay-group']).groups[0]?.errorCode, 69);
});

test('share heartbeat enforces its member limit', async (t) => {
  const { coordinator } = await createFixture(t, { shareGroupMaxSize: 1 });
  const heartbeat = {
    groupId: 'share-size-limit',
    memberId: 'first-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  };
  assert.equal((await coordinator.shareGroupHeartbeat(1, heartbeat, 'client', 'host')).errorCode, 0);
  const rejected = await coordinator.shareGroupHeartbeat(1, {
    ...heartbeat,
    memberId: 'second-member',
  }, 'client', 'host');
  assert.equal(rejected.errorCode, 81);
});

test('share heartbeat maps state initialization failures and incomplete results', async (t) => {
  let outcome = 'throw';
  const { coordinator } = await createFixture(t, {
    initializeShareGroupState: async (_groupId, partitions) => {
      if (outcome === 'throw') {
        throw new Error('share state service unavailable');
      }
      if (outcome === 'partition-error') {
        return partitions.map(({ topicId, partition }, index) => ({
          topicId,
          partition,
          errorCode: index === 0 ? 56 : 0,
        }));
      }
      return [];
    },
  });
  const heartbeat = (groupId) => ({
    groupId,
    memberId: `member-${groupId}`,
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  });

  assert.equal((await coordinator.shareGroupHeartbeat(1, heartbeat('share-init-throw'), 'client', 'host'))
    .errorCode, 15);
  outcome = 'partition-error';
  assert.equal((await coordinator.shareGroupHeartbeat(1, heartbeat('share-init-partition-error'), 'client', 'host'))
    .errorCode, 56);
  outcome = 'incomplete';
  assert.equal((await coordinator.shareGroupHeartbeat(1, heartbeat('share-init-incomplete'), 'client', 'host'))
    .errorCode, 15);
});

test('group coordinator manages Streams topology, assignments, and topology descriptions', async (t) => {
  const pluginCalls = [];
  let deleteTopologyFailure;
  const topologyDescription = {
    subtopologies: [{ subtopologyId: 'source', nodes: [{
      name: 'source-node',
      nodeType: 0,
      sourceTopics: ['orders'],
      sinkTopic: null,
      stores: [],
      successors: [],
    }],
    stateChangelogTopics: [{
      name: 'orders-state',
      topicConfigs: [{ key: 'cleanup.policy', value: 'compact' }],
    }],
    repartitionSourceTopics: [{
      name: 'orders-repartition',
      topicConfigs: [{ key: 'retention.ms', value: '60000' }],
    }],
  }],
    globalStores: [],
  };
  const plugin = {
    async setTopology(groupId, topologyEpoch, description) {
      pluginCalls.push(['set', groupId, topologyEpoch, description]);
    },
    async getTopology(groupId, topologyEpoch) {
      pluginCalls.push(['get', groupId, topologyEpoch]);
      return topologyDescription;
    },
    async deleteTopology(groupId) {
      pluginCalls.push(['delete', groupId]);
      if (deleteTopologyFailure) {
        throw deleteTopologyFailure;
      }
    },
  };
  const { coordinator, logManager } = await createFixture(t, {
    streamsGroupTopologyDescriptionPlugin: plugin,
  });
  const topology = {
    epoch: 1,
    subtopologies: [{
      subtopologyId: 'source',
      sourceTopics: [],
      sourceTopicRegex: ['^order.*$'],
      stateChangelogTopics: [{
        name: 'orders-state',
        partitions: 0,
        replicationFactor: 1,
        topicConfigs: [{ key: 'cleanup.policy', value: 'compact' }],
      }],
      repartitionSinkTopics: ['orders-repartition'],
      repartitionSourceTopics: [{
        name: 'orders-repartition',
        partitions: 0,
        replicationFactor: 1,
        topicConfigs: [{ key: 'retention.ms', value: '60000' }],
      }],
      copartitionGroups: [],
    }],
  };
  const heartbeat = {
    groupId: 'streams-group',
    memberId: 'streams-member',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: 'streams-instance',
    rackId: 'rack-a',
    rebalanceTimeoutMs: 10_000,
    topology,
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: 'process-a',
    userEndpoint: { host: 'localhost', port: 9093 },
    clientTags: [{ key: 'zone', value: 'a' }],
    taskOffsets: [{ subtopologyId: 'source', partition: 0, offset: 20n }],
    taskEndOffsets: [{ subtopologyId: 'source', partition: 0, offset: 30n }],
    shutdownApplication: false,
  };
  assert.equal((await coordinator.streamsGroupHeartbeat(2, heartbeat, 'streams-client', '127.0.0.2')).errorCode, 35);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, { ...heartbeat, groupId: '' }, 'client', 'host'))
    .errorCode, 24);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    topology: { ...topology, subtopologies: [{ ...topology.subtopologies[0], subtopologyId: '' }] },
  }, 'client', 'host')).errorCode, 42);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    groupId: 'invalid-streams-regex',
    topology: {
      ...topology,
      subtopologies: [{ ...topology.subtopologies[0], sourceTopicRegex: ['('] }],
    },
  }, 'client', 'host')).errorCode, 42);
  assert.equal(await coordinator.configureStreamsInternalTopics({
    ...topology,
    subtopologies: [{ ...topology.subtopologies[0], sourceTopicRegex: ['('] }],
  }), false);
  assert.equal((await coordinator.updateStreamsGroupHeartbeat(1, {
    ...heartbeat,
    groupId: 'missing-streams-topology',
    memberId: 'missing-topology-member',
    memberEpoch: 0,
    topology: null,
  }, 'streams-client', '127.0.0.2', 0)).errorCode, 42);
  assert.equal((await coordinator.streamsGroupTopologyDescriptionUpdate({
    groupId: 'missing-streams-group',
    memberId: 'missing-member',
    topologyEpoch: 1,
    topologyDescription,
  })).errorCode, 69);

  const deniedOperations = [];
  const denied = await coordinator.streamsGroupHeartbeat(1, heartbeat, 'streams-client', '127.0.0.2',
    (topic, operation) => {deniedOperations.push([topic, operation]); return false;});
  assert.equal(denied.errorCode, 29);
  assert.equal(deniedOperations[0][1], 'create');
  assert.equal(logManager.getTopicPartitionMetadata('orders-state').length, 0);
  const joined = await coordinator.streamsGroupHeartbeat(1, heartbeat, 'streams-client', '127.0.0.2');
  assert.equal(joined.errorCode, 0);
  const existingStatePartitions = logManager.getTopicPartitionMetadata('orders-state').length;
  const expandedTopology = { ...topology, subtopologies: [{ ...topology.subtopologies[0],
    stateChangelogTopics: [{ ...topology.subtopologies[0].stateChangelogTopics[0], partitions: existingStatePartitions + 1 }],
  }] };
  assert.equal(await coordinator.streamsGroupCoordinator.configureStreamsInternalTopics(expandedTopology,
    (topic, operation) => {deniedOperations.push([topic, operation]); return false;}), 'unauthorized');
  assert.deepEqual(deniedOperations.at(-1), ['orders-state', 'alter']);
  assert.equal(logManager.getTopicPartitionMetadata('orders-state').length, existingStatePartitions);
  assert.equal(joined.memberEpoch, 1);
  assert.equal(joined.topologyDescriptionRequired, true);
  const cloneRaceGroupId = 'streams-leave-clone-race';
  const cloneRaceMembers = new Map();
  cloneRaceMembers.get = (memberId) => memberId === 'race-member'
    ? { metadata: { instanceId: null }, currentAssignment: {} }
    : undefined;
  coordinator.streamsGroups.set(cloneRaceGroupId, {
    ...coordinator.streamsGroups.get('streams-group'),
    groupId: cloneRaceGroupId,
    members: cloneRaceMembers,
    targetAssignments: new Map(),
  });
  try {
    assert.equal((await coordinator.leaveStreamsGroupHeartbeat(1, {
      ...heartbeat,
      groupId: cloneRaceGroupId,
      memberId: 'race-member',
      memberEpoch: -1,
      instanceId: null,
    }, coordinator.partitionFor(cloneRaceGroupId))).errorCode, 25);
  } finally {
    coordinator.streamsGroups.delete(cloneRaceGroupId);
  }
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberId: 'missing-streams-member',
    memberEpoch: -1,
    topology: null,
    rebalanceTimeoutMs: -1,
  }, 'streams-client', '127.0.0.2')).errorCode, 25);
  const coordinatorAvailability = coordinator.isCoordinatorAvailable.bind(coordinator);
  let availabilityChecks = 0;
  coordinator.isCoordinatorAvailable = (groupId) => {
    if (groupId === 'streams-group') {
      availabilityChecks += 1;
      return availabilityChecks === 1;
    }
    return coordinatorAvailability(groupId);
  };
  let coordinatorLostAfterRefresh;
  try {
    coordinatorLostAfterRefresh = await coordinator.streamsGroupHeartbeat(1, {
      ...heartbeat,
      memberEpoch: joined.memberEpoch,
      topology: null,
      rebalanceTimeoutMs: -1,
    }, 'streams-client', '127.0.0.2');
  } finally {
    coordinator.isCoordinatorAvailable = coordinatorAvailability;
  }
  assert.equal(availabilityChecks, 2);
  assert.equal(coordinatorLostAfterRefresh?.errorCode, 15);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberEpoch: 0,
  }, 'streams-client', '127.0.0.2')).errorCode, 111);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberId: 'missing-streams-member',
    memberEpoch: joined.memberEpoch,
    topology: null,
    rebalanceTimeoutMs: -1,
  }, 'streams-client', '127.0.0.2')).errorCode, 25);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberEpoch: joined.memberEpoch + 1,
    topology: null,
    rebalanceTimeoutMs: -1,
  }, 'streams-client', '127.0.0.2')).errorCode, 110);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    instanceId: 'different-instance',
    memberEpoch: -1,
    topology: null,
    rebalanceTimeoutMs: -1,
  }, 'streams-client', '127.0.0.2')).errorCode, 82);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    instanceId: null,
  }, 'streams-client', '127.0.0.2')).errorCode, 110);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberEpoch: joined.memberEpoch,
    topology: { ...topology, epoch: 0 },
  }, 'streams-client', '127.0.0.2')).errorCode, 110);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberEpoch: joined.memberEpoch,
    topology: {
      ...topology,
      subtopologies: [{ ...topology.subtopologies[0], sourceTopics: ['payments'] }],
    },
  }, 'streams-client', '127.0.0.2')).errorCode, 42);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberId: 'streams-static-replacement',
  }, 'streams-client', '127.0.0.2')).errorCode, 111);
  const secondMember = await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberId: 'streams-instance-conflict',
    instanceId: 'other-instance',
  }, 'streams-client', '127.0.0.2');
  assert.equal(secondMember.errorCode, 0);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberId: 'streams-instance-conflict',
    instanceId: 'streams-instance',
    memberEpoch: secondMember.memberEpoch,
  }, 'streams-client', '127.0.0.2')).errorCode, 82);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberId: 'streams-instance-conflict',
    instanceId: 'other-instance',
    memberEpoch: -1,
    topology: null,
    rebalanceTimeoutMs: -1,
  }, 'streams-client', '127.0.0.2')).errorCode, 0);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    groupId: 'streams-empty-topology',
    memberId: 'streams-empty-topology-member',
    instanceId: null,
    topology: null,
  }, 'streams-client', '127.0.0.2')).errorCode, 42);
  assert.equal(logManager.getTopicPartitionMetadata('orders-state').length, 2);
  const initialDescription = await coordinator.describeStreamsGroups(['streams-group', 'missing-streams-group'], true);
  assert.equal(initialDescription.groups[0]?.topology?.subtopologies?.[0]?.sourceTopics[0], 'orders');
  assert.equal(initialDescription.groups[0]?.topologyDescriptionStatus, 1);
  assert.equal(initialDescription.groups[1]?.errorCode, 69);

  assert.equal((await coordinator.streamsGroupTopologyDescriptionUpdate({
    groupId: 'streams-group',
    memberId: 'missing-member',
    topologyEpoch: 1,
    topologyDescription,
  })).errorCode, 25);
  assert.equal((await coordinator.streamsGroupTopologyDescriptionUpdate({
    groupId: 'streams-group',
    memberId: 'streams-member',
    topologyEpoch: 0,
    topologyDescription,
  })).errorCode, 42);
  assert.equal((await coordinator.streamsGroupTopologyDescriptionUpdate({
    groupId: 'streams-group',
    memberId: 'streams-member',
    topologyEpoch: 1,
    topologyDescription,
  })).errorCode, 0);
  const described = await coordinator.describeStreamsGroups(['streams-group'], true);
  assert.deepEqual(described.groups[0]?.topologyDescription, topologyDescription);
  assert.equal(described.groups[0]?.topologyDescriptionStatus, 3);
  assert.deepEqual(pluginCalls.map(([kind]) => kind), ['set', 'get']);
  const originalGetTopology = plugin.getTopology;
  plugin.getTopology = async () => { throw new Error('topology description unavailable'); };
  const descriptionFailure = await coordinator.describeStreamsGroups(['streams-group'], true);
  assert.equal(descriptionFailure.groups[0]?.topologyDescriptionStatus, 2);
  plugin.getTopology = originalGetTopology;
  const steady = await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberEpoch: joined.memberEpoch,
    endpointInformationEpoch: 0,
    topology: null,
    rebalanceTimeoutMs: -1,
    taskOffsets: null,
    taskEndOffsets: null,
  }, 'streams-client', '127.0.0.2');
  assert.equal(steady.errorCode, 0);
  assert.equal(steady.topologyDescriptionRequired, false);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberEpoch: -2,
  }, 'streams-client', '127.0.0.2')).errorCode, 0);
  const replacement = await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberId: 'streams-replacement-member',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    topology,
  }, 'streams-client', '127.0.0.2');
  assert.equal(replacement.errorCode, 0, replacement.errorMessage ?? '');
  assert.equal(coordinator.streamsGroups.get('streams-group')?.members.has('streams-member'), false);
  assert.equal(coordinator.streamsGroups.get('streams-group')?.members.has('streams-replacement-member'), true);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberId: 'streams-replacement-member',
    memberEpoch: -1,
    topology: null,
    rebalanceTimeoutMs: -1,
  }, 'streams-client', '127.0.0.2')).errorCode, 0);
  assert.equal((await coordinator.describeStreamsGroups(['streams-group'])).groups[0]?.members.length, 0);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    memberId: 'streams-replacement-member',
    memberEpoch: -1,
    topology: null,
    rebalanceTimeoutMs: -1,
  }, 'streams-client', '127.0.0.2')).errorCode, 25);
  const leaveFailureJoin = await coordinator.streamsGroupHeartbeat(1, {
    ...heartbeat,
    groupId: 'streams-leave-failure',
    memberId: 'streams-leave-member',
  }, 'streams-client', '127.0.0.2');
  assert.equal(leaveFailureJoin.errorCode, 0);
  const originalAppendForLeave = coordinator.appendStreamsGroupRecords;
  coordinator.appendStreamsGroupRecords = async () => false;
  let leaveFailure;
  try {
    leaveFailure = await coordinator.streamsGroupHeartbeat(1, {
      ...heartbeat,
      groupId: 'streams-leave-failure',
      memberId: 'streams-leave-member',
      memberEpoch: -1,
      topology: null,
      rebalanceTimeoutMs: -1,
    }, 'streams-client', '127.0.0.2');
  } finally {
    coordinator.appendStreamsGroupRecords = originalAppendForLeave;
  }
  assert.equal(leaveFailure?.errorCode, 15);
  const originalAppendStreamsGroupRecords = coordinator.appendStreamsGroupRecords;
  coordinator.appendStreamsGroupRecords = async () => false;
  try {
    assert.equal((await coordinator.deleteGroups(['streams-group']))[0]?.errorCode, 15);
  } finally {
    coordinator.appendStreamsGroupRecords = originalAppendStreamsGroupRecords;
  }
  deleteTopologyFailure = new Error('topology plugin refused deletion');
  const failedTopologyDelete = (await coordinator.deleteGroups(['streams-group']))[0];
  assert.equal(failedTopologyDelete?.errorCode, 134);
  assert.equal(failedTopologyDelete?.errorMessage, 'topology plugin refused deletion');
  deleteTopologyFailure = undefined;
  assert.equal((await coordinator.deleteGroups(['streams-group']))[0]?.errorCode, 0);
  assert.deepEqual(coordinator.listGroups([], ['streams']).map(({ groupId }) => groupId), ['streams-leave-failure']);
});

test('Streams topology description reports metadata persistence failures', async (t) => {
  const pluginCalls = [];
  const plugin = {
    async setTopology(groupId, topologyEpoch) { pluginCalls.push(['set', groupId, topologyEpoch]); },
    async getTopology() { return null; },
    async deleteTopology(groupId) { pluginCalls.push(['delete', groupId]); },
  };
  const { coordinator } = await createFixture(t, { streamsGroupTopologyDescriptionPlugin: plugin });
  const topology = {
    epoch: 1,
    subtopologies: [{
      subtopologyId: 'source',
      sourceTopics: ['orders'],
      sourceTopicRegex: [],
      stateChangelogTopics: [],
      repartitionSinkTopics: [],
      repartitionSourceTopics: [],
      copartitionGroups: [],
    }],
  };
  const joined = await coordinator.streamsGroupHeartbeat(1, {
    groupId: 'streams-persist-failure',
    memberId: 'member',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 10_000,
    topology,
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: [],
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  }, 'client', 'host');
  assert.equal(joined.errorCode, 0);

  const persistDescription = coordinator.persistStreamsTopologyDescriptionState.bind(coordinator);
  coordinator.persistStreamsTopologyDescriptionState = async () => false;
  let result;
  try {
    result = await coordinator.streamsGroupTopologyDescriptionUpdate({
      groupId: 'streams-persist-failure',
      memberId: 'member',
      topologyEpoch: 1,
      topologyDescription: { subtopologies: [], globalStores: [] },
    });
  } finally {
    coordinator.persistStreamsTopologyDescriptionState = persistDescription;
  }
  assert.equal(result?.errorCode, 15);
  assert.deepEqual(pluginCalls, [
    ['set', 'streams-persist-failure', 1],
    ['delete', 'streams-persist-failure'],
  ]);
});

test('Streams heartbeats reconcile task revocations and reject invalid current assignment states', async (t) => {
  const { coordinator } = await createFixture(t);
  const topology = {
    epoch: 1,
    subtopologies: [{
      subtopologyId: 'source',
      sourceTopics: ['orders'],
      sourceTopicRegex: [],
      stateChangelogTopics: [],
      repartitionSinkTopics: [],
      repartitionSourceTopics: [],
      copartitionGroups: [],
    }],
  };
  const heartbeat = {
    groupId: 'streams-reconcile',
    memberId: 'streams-member',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 10_000,
    topology,
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  };
  const joined = await coordinator.streamsGroupHeartbeat(1, heartbeat, 'streams-client', '127.0.0.3');
  assert.equal(joined.errorCode, 0);
  assert.deepEqual(joined.activeTasks, [{ subtopologyId: 'source', partitions: [0, 1] }]);

  const member = coordinator.streamsGroups.get(heartbeat.groupId)?.members.get(heartbeat.memberId);
  assert.ok(member?.currentAssignment);
  const assignment = member.currentAssignment;
  member.currentAssignment = {
    ...assignment,
    state: 2,
    activeTasks: [{ subtopologyId: 'source', partitions: [0], assignmentEpochs: [assignment.memberEpoch] }],
    activeTasksPendingRevocation: [{
      subtopologyId: 'source', partitions: [1], assignmentEpochs: [assignment.memberEpoch],
    }],
  };

  const request = {
    ...heartbeat,
    memberEpoch: assignment.memberEpoch,
    endpointInformationEpoch: 0,
    topology: null,
    rebalanceTimeoutMs: -1,
    activeTasks: [{ subtopologyId: 'source', partitions: [1] }],
    standbyTasks: [],
    warmupTasks: [],
  };
  const revocationPending = await coordinator.streamsGroupHeartbeat(1, request, 'streams-client', '127.0.0.3');
  assert.equal(revocationPending.errorCode, 0);
  assert.equal(member.currentAssignment.state, 2);
  assert.equal(revocationPending.activeTasks, null);

  const acknowledged = await coordinator.streamsGroupHeartbeat(1, {
    ...request,
    activeTasks: [{ subtopologyId: 'source', partitions: [0] }],
  }, 'streams-client', '127.0.0.3');
  assert.equal(acknowledged.errorCode, 0);
  assert.equal(member.currentAssignment.state, 3);
  assert.deepEqual(acknowledged.activeTasks, [{ subtopologyId: 'source', partitions: [0] }]);

  const reconciling = member.currentAssignment;
  const completed = await coordinator.streamsGroupHeartbeat(1, {
    ...request,
    memberEpoch: reconciling.memberEpoch,
    activeTasks: [{ subtopologyId: 'source', partitions: [0] }],
  }, 'streams-client', '127.0.0.3');
  assert.equal(completed.errorCode, 0);
  assert.equal(member.currentAssignment.state, 1);
  assert.deepEqual(completed.activeTasks, [{ subtopologyId: 'source', partitions: [0, 1] }]);

  const current = member.currentAssignment;
  member.currentAssignment = { ...current, state: 1, memberEpoch: coordinator.streamsGroups.get(heartbeat.groupId).assignmentEpoch };
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...request,
    memberEpoch: member.currentAssignment.memberEpoch,
    activeTasks: [{ subtopologyId: 'source', partitions: [0] }],
  }, 'streams-client', '127.0.0.3')).errorCode, 0);

  for (const state of [0, 127]) {
    member.currentAssignment = { ...current, state };
    assert.equal((await coordinator.streamsGroupHeartbeat(1, {
      ...request,
      memberEpoch: current.memberEpoch,
      activeTasks: [{ subtopologyId: 'source', partitions: [0] }],
    }, 'streams-client', '127.0.0.3')).errorCode, 110);
  }

  const previousEpoch = current.memberEpoch;
  member.currentAssignment = {
    ...current,
    memberEpoch: previousEpoch + 1,
    previousMemberEpoch: previousEpoch,
    state: 3,
  };
  const previousEpochRetry = await coordinator.streamsGroupHeartbeat(1, {
    ...request,
    memberEpoch: previousEpoch,
    activeTasks: [{ subtopologyId: 'source', partitions: [0, 1] }],
    standbyTasks: [],
    warmupTasks: [],
  }, 'streams-client', '127.0.0.3');
  assert.equal(previousEpochRetry.errorCode, 0);

  member.currentAssignment = {
    ...current,
    memberEpoch: previousEpoch + 2,
    previousMemberEpoch: previousEpoch + 1,
    state: 3,
  };
  assert.equal((await coordinator.streamsGroupHeartbeat(1, {
    ...request,
    memberEpoch: previousEpoch + 1,
    activeTasks: [{ subtopologyId: 'source', partitions: [99] }],
    standbyTasks: [],
    warmupTasks: [],
  }, 'streams-client', '127.0.0.3')).errorCode, 110);

  const group = coordinator.streamsGroups.get(heartbeat.groupId);
  assert.ok(group);
  const reconciliationEpoch = group.assignmentEpoch;
  member.currentAssignment = {
    ...current,
    memberEpoch: reconciliationEpoch,
    previousMemberEpoch: reconciliationEpoch - 1,
    state: 3,
    standbyTasks: [{ subtopologyId: 'source', partitions: [0], assignmentEpochs: [reconciliationEpoch] }],
    warmupTasks: [{ subtopologyId: 'source', partitions: [1], assignmentEpochs: [reconciliationEpoch] }],
    standbyTasksPendingRevocation: [],
    warmupTasksPendingRevocation: [],
  };
  const standbyWarmupRevoked = await coordinator.streamsGroupHeartbeat(1, {
    ...request,
    memberEpoch: reconciliationEpoch,
    activeTasks: [{ subtopologyId: 'source', partitions: [0, 1] }],
    standbyTasks: [],
    warmupTasks: [],
  }, 'streams-client', '127.0.0.3');
  assert.equal(standbyWarmupRevoked.errorCode, 0);
  assert.deepEqual(member.currentAssignment.standbyTasksPendingRevocation, [
    { subtopologyId: 'source', partitions: [0], assignmentEpochs: null },
  ]);
  assert.deepEqual(member.currentAssignment.warmupTasksPendingRevocation, [
    { subtopologyId: 'source', partitions: [1], assignmentEpochs: null },
  ]);
});

test('Streams topology description failures back off transient errors and persist permanent failures', async (t) => {
  let failure;
  const plugin = {
    async setTopology() {
      if (failure) {throw failure;}
    },
    async getTopology() { return null; },
    async deleteTopology() {},
  };
  const { coordinator } = await createFixture(t, { streamsGroupTopologyDescriptionPlugin: plugin });
  const topology = {
    epoch: 1,
    subtopologies: [{
      subtopologyId: 'source',
      sourceTopics: [],
      sourceTopicRegex: [],
      stateChangelogTopics: [],
      repartitionSinkTopics: [],
      repartitionSourceTopics: [],
      copartitionGroups: [],
    }],
  };
  const heartbeat = (groupId, memberId, memberEpoch = 0, requestTopology = topology) => ({
    groupId,
    memberId,
    memberEpoch,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 10_000,
    topology: requestTopology,
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  });
  const update = (groupId, memberId) => coordinator.streamsGroupTopologyDescriptionUpdate({
    groupId,
    memberId,
    topologyEpoch: topology.epoch,
    topologyDescription: { subtopologies: [], globalStores: [] },
  });

  assert.equal((await coordinator.streamsGroupTopologyDescriptionUpdate({
    groupId: '',
    memberId: 'member',
    topologyEpoch: topology.epoch,
    topologyDescription: { subtopologies: [], globalStores: [] },
  })).errorCode, 42);

  const transientJoined = await coordinator.streamsGroupHeartbeat(1,
    heartbeat('transient-streams-group', 'transient-member'), 'streams-client', '127.0.0.3');
  assert.equal(transientJoined.errorCode, 0);
  const originalRefresh = coordinator.refreshOffsetLogPartition;
  coordinator.refreshOffsetLogPartition = async () => { throw new Error('offset log unavailable'); };
  try {
    assert.equal((await update('transient-streams-group', 'transient-member')).errorCode, 15);
  } finally {
    coordinator.refreshOffsetLogPartition = originalRefresh;
  }
  failure = new Error('temporary plugin outage');
  assert.equal((await update('transient-streams-group', 'transient-member')).errorCode, 135);
  const transientSteady = await coordinator.streamsGroupHeartbeat(1,
    heartbeat('transient-streams-group', 'transient-member', transientJoined.memberEpoch, null),
    'streams-client', '127.0.0.3');
  assert.equal(transientSteady.errorCode, 0);
  assert.equal(transientSteady.topologyDescriptionRequired, false);

  failure = new KafkaStreamsTopologyDescriptionPermanentFailure('topology cannot be stored');
  const permanentJoined = await coordinator.streamsGroupHeartbeat(1,
    heartbeat('permanent-streams-group', 'permanent-member'), 'streams-client', '127.0.0.4');
  assert.equal(permanentJoined.errorCode, 0);
  assert.equal((await update('permanent-streams-group', 'permanent-member')).errorCode, 135);
  assert.equal(coordinator.isStreamsTopologyDescriptionRequired('permanent-streams-group'), false);

  const permanentFailureJoined = await coordinator.streamsGroupHeartbeat(1,
    heartbeat('permanent-persist-failure', 'permanent-persist-member'), 'streams-client', '127.0.0.5');
  assert.equal(permanentFailureJoined.errorCode, 0);
  const originalPersist = coordinator.persistStreamsTopologyDescriptionState;
  coordinator.persistStreamsTopologyDescriptionState = async () => false;
  try {
    assert.equal((await update('permanent-persist-failure', 'permanent-persist-member')).errorCode, 15);
  } finally {
    coordinator.persistStreamsTopologyDescriptionState = originalPersist;
  }

  failure = undefined;
  const cleanupFailureJoined = await coordinator.streamsGroupHeartbeat(1,
    heartbeat('cleanup-persist-failure', 'cleanup-persist-member'), 'streams-client', '127.0.0.6');
  assert.equal(cleanupFailureJoined.errorCode, 0);
  const cleanupGroup = coordinator.streamsGroups.get('cleanup-persist-failure');
  assert.ok(cleanupGroup);
  cleanupGroup.storedDescriptionTopologyEpoch = -2;
  const originalDeleteTopology = plugin.deleteTopology;
  plugin.deleteTopology = async () => { throw new Error('topology cleanup unavailable'); };
  coordinator.persistStreamsTopologyDescriptionState = async () => false;
  try {
    assert.equal((await update('cleanup-persist-failure', 'cleanup-persist-member')).errorCode, 15);
  } finally {
    plugin.deleteTopology = originalDeleteTopology;
    coordinator.persistStreamsTopologyDescriptionState = originalPersist;
  }
});

test('Streams groups keep assignments empty when internal topics cannot be derived', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  const heartbeat = (groupId, subtopology, overrides = {}) => coordinator.streamsGroupHeartbeat(1, {
    groupId,
    memberId: `member-${groupId}`,
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 10_000,
    topology: { epoch: 1, subtopologies: [subtopology] },
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
    ...overrides,
  }, 'streams-client', '127.0.0.1');
  const subtopology = {
    subtopologyId: 'unresolved',
    sourceTopics: [],
    sourceTopicRegex: [],
    stateChangelogTopics: [{
      name: 'unresolved-state',
      partitions: 0,
      replicationFactor: 1,
      topicConfigs: [],
    }],
    repartitionSinkTopics: [],
    repartitionSourceTopics: [],
    copartitionGroups: [],
  };

  const unresolved = await heartbeat('streams-unresolved', subtopology);
  assert.equal(unresolved.errorCode, 0);
  assert.deepEqual(unresolved.activeTasks, []);
  assert.equal(logManager.getTopic('unresolved-state'), undefined);
  assert.equal((await coordinator.describeStreamsGroups(['streams-unresolved'])).groups[0]?.groupEpoch, 1);

  const unmatchedSink = await heartbeat('streams-unmatched-sink', {
    ...subtopology,
    subtopologyId: 'sink',
    sourceTopics: ['orders'],
    repartitionSinkTopics: ['unmatched-repartition-topic'],
    stateChangelogTopics: [],
  });
  assert.equal(unmatchedSink.errorCode, 0);
  assert.deepEqual(unmatchedSink.activeTasks, []);
  assert.equal(logManager.getTopic('unmatched-repartition-topic'), undefined);

  await logManager.createTopicIfAbsent('small-repartition', 1, 100);
  const materializedTopology = {
    ...subtopology,
    subtopologyId: 'materialized',
    sourceTopicRegex: ['^orders$'],
    repartitionSinkTopics: ['small-repartition'],
    repartitionSourceTopics: [{
      name: 'small-repartition',
      partitions: 3,
      replicationFactor: 1,
      topicConfigs: [],
    }],
    copartitionGroups: [{
      sourceTopics: [],
      sourceTopicRegex: [0],
      repartitionSourceTopics: [0],
    }],
    stateChangelogTopics: [
      {
        name: 'materialized-state',
        partitions: 0,
        replicationFactor: 0,
        topicConfigs: [{ key: 'cleanup.policy', value: 'compact' }],
      },
      {
        name: 'materialized-state',
        partitions: 0,
        replicationFactor: 1,
        topicConfigs: [{ key: 'retention.ms', value: '60000' }],
      },
    ],
  };
  const materialized = await heartbeat('streams-materialized', materializedTopology);
  assert.equal(materialized.errorCode, 0, materialized.errorMessage ?? '');
  assert.equal(logManager.getTopicPartitionMetadata('small-repartition').length, 3);
  assert.equal(logManager.getTopicPartitionMetadata('materialized-state').length, 3);
  assert.deepEqual([...logManager.getTopicConfigs('materialized-state')].sort(), [
    ['cleanup.policy', 'compact'],
    ['retention.ms', '60000'],
  ]);

  const reused = await heartbeat('streams-materialized-reused', materializedTopology);
  assert.equal(reused.errorCode, 0, reused.errorMessage ?? '');

  const storedTopology = coordinator.streamsGroups.get('streams-materialized')?.topology;
  assert.ok(storedTopology);
  assert.notStrictEqual(storedTopology.subtopologies[0]?.copartitionGroups,
    materializedTopology.copartitionGroups);
  materializedTopology.copartitionGroups[0].sourceTopicRegex[0] = 7;
  const refreshed = await heartbeat('streams-materialized', materializedTopology, {
    memberEpoch: materialized.memberEpoch,
    topology: null,
    rebalanceTimeoutMs: -1,
  });
  assert.equal(refreshed.errorCode, 0, refreshed.errorMessage ?? '');
  assert.deepEqual(coordinator.streamsGroups.get('streams-materialized')?.topology
    ?.subtopologies[0]?.copartitionGroups[0]?.sourceTopicRegex, [0]);

  const invalidRegex = await heartbeat('streams-invalid-regex', {
    ...subtopology,
    subtopologyId: 'invalid-regex',
    sourceTopicRegex: ['['],
    stateChangelogTopics: [{
      name: 'invalid-regex-state',
      partitions: 0,
      replicationFactor: 1,
      topicConfigs: [],
    }],
  });
  assert.equal(invalidRegex.errorCode, 42);
  assert.equal(logManager.getTopic('invalid-regex-state'), undefined);

  const invalidChangelog = await heartbeat('streams-invalid-changelog', {
    ...subtopology,
    sourceTopics: ['orders'],
    stateChangelogTopics: [{
      name: 'invalid-changelog', partitions: 2, replicationFactor: 1, topicConfigs: [],
    }],
  });
  assert.equal(invalidChangelog.errorCode, 42);
  assert.equal(logManager.getTopic('invalid-changelog'), undefined);

  const originalCreateTopicIfAbsent = logManager.createTopicIfAbsent;
  logManager.createTopicIfAbsent = async () => { throw new Error('internal topic storage failed'); };
  try {
    const unavailable = await heartbeat('streams-topic-creation-failure', {
      ...subtopology,
      subtopologyId: 'creation-failure',
      sourceTopics: ['orders'],
      repartitionSinkTopics: ['failed-repartition'],
      repartitionSourceTopics: [{
        name: 'failed-repartition',
        partitions: 1,
        replicationFactor: 1,
        topicConfigs: [],
      }],
      stateChangelogTopics: [],
    });
    assert.equal(unavailable.errorCode, 0);
    assert.deepEqual(unavailable.activeTasks, []);
  } finally {
    logManager.createTopicIfAbsent = originalCreateTopicIfAbsent;
  }

  const originalNotifyRecordsAppended = logManager.notifyRecordsAppended;
  logManager.notifyRecordsAppended = () => { throw new Error('offset metadata notification failed'); };
  try {
    const failedWrite = await heartbeat('streams-offset-write-failure', {
      ...subtopology,
      subtopologyId: 'offset-write-failure',
      sourceTopics: ['orders'],
      stateChangelogTopics: [],
    });
    assert.equal(failedWrite.errorCode, 15);
  } finally {
    logManager.notifyRecordsAppended = originalNotifyRecordsAppended;
  }
});

test('Streams group topology rejects excessive internal topic partitions before creation', async (t) => {
  const { coordinator, logManager } = await createFixture(t);
  const heartbeat = (groupId, repartitionSourceTopics) => ({
    groupId,
    memberId: `member-${groupId}`,
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 10_000,
    topology: {
      epoch: 1,
      subtopologies: [{
        subtopologyId: 'oversized',
        sourceTopics: [],
        sourceTopicRegex: [],
        stateChangelogTopics: [],
        repartitionSinkTopics: [],
        repartitionSourceTopics,
        copartitionGroups: [],
      }],
    },
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  });
  const cases = [
    ['streams-oversized-topology', [
      { name: 'oversized-state', partitions: 0x7fff_ffff, replicationFactor: 1, topicConfigs: [] },
    ]],
    ['streams-over-budget-topology', [
      { name: 'over-budget-state-a', partitions: 6_000, replicationFactor: 1, topicConfigs: [] },
      { name: 'over-budget-state-b', partitions: 5_000, replicationFactor: 1, topicConfigs: [] },
    ]],
  ];

  for (const [groupId, topics] of cases) {
    const response = await coordinator.streamsGroupHeartbeat(
      1,
      heartbeat(groupId, topics),
      'streams-client',
      '127.0.0.1',
    );
    assert.equal(response.errorCode, policyViolation);
    for (const topic of topics) {
      assert.equal(logManager.getTopic(topic.name), undefined);
    }
    assert.equal(coordinator.streamsGroups.has(groupId), false);
  }
});

test('Streams groups reject new members after reaching their configured size', async (t) => {
  const { coordinator } = await createFixture(t, { streamsGroupMaxSize: 1 });
  const topology = {
    epoch: 1,
    subtopologies: [{
      subtopologyId: 'source',
      sourceTopics: ['orders'],
      sourceTopicRegex: [],
      stateChangelogTopics: [],
      repartitionSinkTopics: [],
      repartitionSourceTopics: [],
      copartitionGroups: [],
    }],
  };
  const heartbeat = (memberId) => ({
    groupId: 'streams-size-limit',
    memberId,
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 10_000,
    topology,
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  });

  assert.equal((await coordinator.streamsGroupHeartbeat(1, heartbeat('first-member'), 'client', 'host')).errorCode, 0);
  assert.equal((await coordinator.streamsGroupHeartbeat(1, heartbeat('second-member'), 'client', 'host')).errorCode, 81);
});

test('Streams group heartbeat timers remove members after the configured session timeout', async (t) => {
  const { coordinator } = await createFixture(t, { streamsGroupSessionTimeoutMs: 100 });
  const scheduledTimers = [];
  const nativeSetTimeout = globalThis.setTimeout;
  globalThis.setTimeout = (callback, delay, ...args) => {
    if (delay === 100) {
      const handle = nativeSetTimeout(() => {}, delay);
      scheduledTimers.push({ callback, handle });
      return handle;
    }
    return nativeSetTimeout(callback, delay, ...args);
  };
  const groupId = 'streams-timer-expiry';
  try {
    const response = await coordinator.streamsGroupHeartbeat(1, {
      groupId,
      memberId: 'member-a',
      memberEpoch: 0,
      endpointInformationEpoch: -1,
      instanceId: null,
      rackId: null,
      rebalanceTimeoutMs: 10_000,
      topology: {
        epoch: 1,
        subtopologies: [{
          subtopologyId: 'source',
          sourceTopics: ['orders'],
          sourceTopicRegex: [],
          stateChangelogTopics: [],
          repartitionSinkTopics: [],
          repartitionSourceTopics: [],
          copartitionGroups: [],
        }],
      },
      activeTasks: null,
      standbyTasks: null,
      warmupTasks: null,
      processId: null,
      userEndpoint: null,
      clientTags: null,
      taskOffsets: null,
      taskEndOffsets: null,
      shutdownApplication: false,
    }, 'timer-client', '127.0.0.1');
    assert.equal(response.errorCode, 0);
    const member = coordinator.streamsGroups.get(groupId)?.members.get('member-a');
    assert.ok(member);
    const timer = scheduledTimers.find(({ handle }) => handle === member.heartbeatTimer);
    assert.ok(timer);

    const streamsCoordinator = coordinator.streamsGroupCoordinator;
    const originalExpire = streamsCoordinator.expireStreamsGroupMember;
    const originalNow = Date.now;
    let expiry;
    streamsCoordinator.expireStreamsGroupMember = (...args) => {
      expiry = originalExpire.apply(streamsCoordinator, args);
      return expiry;
    };
    Date.now = () => originalNow() + 120_000;
    try {
      timer.callback();
      assert.ok(expiry);
      await expiry;
    } finally {
      Date.now = originalNow;
      streamsCoordinator.expireStreamsGroupMember = originalExpire;
    }
    assert.equal(coordinator.streamsGroups.get(groupId)?.members.has('member-a'), false);
  } finally {
    globalThis.setTimeout = nativeSetTimeout;
    for (const { handle } of scheduledTimers) {
      clearTimeout(handle);
    }
  }
});

test('group coordinator close clears active consumer, share, and Streams heartbeat timers', async (t) => {
  const { coordinator } = await createFixture(t);
  const consumer = await coordinator.consumerGroupHeartbeat(0,
    consumerHeartbeat('close-consumer-group'), 'client', 'host');
  assert.equal(consumer.errorCode, 0);
  const share = await coordinator.shareGroupHeartbeat(1, {
    groupId: 'close-share-group',
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  }, 'client', 'host');
  assert.equal(share.errorCode, 0);
  const streams = await coordinator.streamsGroupHeartbeat(1, {
    groupId: 'close-streams-group',
    memberId: 'streams-member',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 10_000,
    topology: { epoch: 1, subtopologies: [{
      subtopologyId: 'source',
      sourceTopics: ['orders'],
      sourceTopicRegex: [],
      stateChangelogTopics: [],
      repartitionSinkTopics: [],
      repartitionSourceTopics: [],
      copartitionGroups: [],
    }] },
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  }, 'client', 'host');
  assert.equal(streams.errorCode, 0);

  const consumerMember = [...coordinator.consumerGroups.get('close-consumer-group').members.values()][0];
  const shareMember = [...coordinator.shareGroups.get('close-share-group').members.values()][0];
  const streamsMember = [...coordinator.streamsGroups.get('close-streams-group').members.values()][0];
  assert.ok(consumerMember.heartbeatTimer);
  assert.ok(shareMember.heartbeatTimer);
  assert.ok(streamsMember.heartbeatTimer);

  await coordinator.close();
  assert.equal(consumerMember.heartbeatTimer, undefined);
  assert.equal(shareMember.heartbeatTimer, undefined);
  assert.equal(streamsMember.heartbeatTimer, undefined);
  assert.equal(coordinator.consumerGroups.size, 0);
  assert.equal(coordinator.shareGroups.size, 0);
  assert.equal(coordinator.streamsGroups.size, 0);
});

test('consumer group leave paths handle missing members, static identity, and failed writes', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'consumer-leave-boundaries';
  const partition = coordinator.partitionForGroup(groupId);

  assert.equal((await coordinator.leaveConsumerGroupHeartbeat(groupId, 'missing-member', partition)).errorCode, 69);
  assert.equal((await coordinator.leaveStaticConsumerGroupHeartbeat(groupId, 'member', null, partition)).errorCode, 42);
  assert.equal((await coordinator.leaveStaticConsumerGroupHeartbeat(groupId, 'member', 'instance', partition)).errorCode, 69);

  const joined = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(groupId, {
    memberId: 'dynamic-member',
  }), 'client', '127.0.0.1');
  assert.equal(joined.errorCode, 0);
  assert.equal((await coordinator.leaveConsumerGroupHeartbeat(groupId, 'missing-member', partition)).errorCode, 25);

  const originalAppendConsumerGroupRecords = coordinator.appendConsumerGroupRecords;
  coordinator.appendConsumerGroupRecords = async () => false;
  try {
    assert.equal((await coordinator.leaveConsumerGroupHeartbeat(groupId, joined.memberId, partition)).errorCode, 15);
  } finally {
    coordinator.appendConsumerGroupRecords = originalAppendConsumerGroupRecords;
  }
  assert.equal((await coordinator.leaveConsumerGroupHeartbeat(groupId, joined.memberId, partition)).errorCode, 0);

  const staticGroupId = 'static-leave-boundaries';
  const staticJoin = await coordinator.consumerGroupHeartbeat(0, consumerHeartbeat(staticGroupId, {
    memberId: 'static-member',
    instanceId: 'static-instance',
  }), 'client', '127.0.0.1');
  assert.equal(staticJoin.errorCode, 0);
  const staticPartition = coordinator.partitionForGroup(staticGroupId);
  assert.equal((await coordinator.leaveStaticConsumerGroupHeartbeat(
    staticGroupId, 'static-member', 'missing-instance', staticPartition,
  )).errorCode, 25);
  assert.equal((await coordinator.leaveStaticConsumerGroupHeartbeat(
    staticGroupId, 'other-member', 'static-instance', staticPartition,
  )).errorCode, 82);

  coordinator.appendConsumerGroupRecords = async () => false;
  try {
    assert.equal((await coordinator.leaveStaticConsumerGroupHeartbeat(
      staticGroupId, 'static-member', 'static-instance', staticPartition,
    )).errorCode, 15);
  } finally {
    coordinator.appendConsumerGroupRecords = originalAppendConsumerGroupRecords;
  }
  assert.equal((await coordinator.leaveStaticConsumerGroupHeartbeat(
    staticGroupId, 'static-member', 'static-instance', staticPartition,
  )).errorCode, 0);
});

test('group coordinator handles empty modern member IDs and stale topology-description state', async (t) => {
  const plugin = {
    async setTopology() {},
    async getTopology() { return null; },
    async deleteTopology() {},
  };
  const { coordinator } = await createFixture(t, { streamsGroupTopologyDescriptionPlugin: plugin });

  const emptyMember = await coordinator.consumerGroupHeartbeat(1,
    consumerHeartbeat('empty-modern-member', { memberId: '' }), 'client', '127.0.0.1');
  assert.equal(emptyMember.errorCode, 42);

  assert.equal(coordinator.isStreamsTopologyDescriptionRequired('missing-streams-group'), false);
  coordinator.streamsGroups.set('description-backoff-group', {
    topology: { epoch: 5, subtopologies: [] },
    storedDescriptionTopologyEpoch: -1,
    failedDescriptionTopologyEpoch: -1,
  });
  coordinator.streamsTopologyDescriptionBackoffs.set('description-backoff-group', {
    topologyEpoch: 4,
    retryAtMs: Date.now() + 60_000,
  });
  assert.equal(coordinator.isStreamsTopologyDescriptionRequired('description-backoff-group'), true);
  assert.equal(coordinator.streamsTopologyDescriptionBackoffs.has('description-backoff-group'), false);
  assert.equal(await coordinator.persistStreamsTopologyDescriptionState('missing-streams-group', 1, undefined), false);
  coordinator.streamsGroups.delete('description-backoff-group');
});

test('Streams group heartbeat reports a missing member when leaving an existing group', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'streams-missing-leaver';
  const request = {
    groupId,
    memberId: 'present-member',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 1_000,
    topology: {
      epoch: 1,
      subtopologies: [{
        subtopologyId: 'source',
        sourceTopics: ['orders'],
        sourceTopicRegex: [],
        stateChangelogTopics: [],
        repartitionSinkTopics: [],
        repartitionSourceTopics: [],
        copartitionGroups: [],
      }],
    },
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: null,
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  };
  const joined = await coordinator.streamsGroupHeartbeat(1, request, 'client', '127.0.0.1');
  assert.equal(joined.errorCode, 0);

  const missingMember = await coordinator.streamsGroupHeartbeat(1, {
    ...request,
    memberId: 'missing-member',
    memberEpoch: -1,
    topology: null,
  }, 'client', '127.0.0.1');
  assert.equal(missingMember.errorCode, 25);
});

test('classic leader sync restarts the group when assignments cannot be persisted', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const request = {
    groupId: 'classic-sync-write-failure', apiVersion: 1, memberId: '',
    sessionTimeoutMs: 10_000, rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const joined = await coordinator.joinGroup(request);
  assert.equal(joined.errorCode, 0);
  const append = coordinator.appendClassicGroupMetadata;
  coordinator.appendClassicGroupMetadata = async () => false;
  try {
    const result = await coordinator.syncGroup({
      groupId: request.groupId, generationId: joined.generationId, memberId: joined.memberId,
      assignments: [{ memberId: joined.memberId, assignment: encodeConsumerAssignmentV0([]) }],
    });
    assert.equal(result.errorCode, 15);
    assert.equal(coordinator.groups.get(request.groupId).state, 'preparing');
  } finally {
    coordinator.appendClassicGroupMetadata = append;
  }
});

test('classic leave resolves pending member reservations and reports empty-group persistence failures', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const request = {
    apiVersion: 4, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  for (const persist of [true, false]) {
    const groupId = `classic-reservation-leave-${persist}`;
    const staticJoin = await coordinator.joinGroup({ ...request, groupId, groupInstanceId: 'instance-a' });
    assert.equal(staticJoin.errorCode, 0);
    assert.equal((await coordinator.syncGroup({
      groupId, generationId: staticJoin.generationId, memberId: staticJoin.memberId,
      assignments: [{ memberId: staticJoin.memberId, assignment: encodeConsumerAssignmentV0([]) }],
    })).errorCode, 0);
    const reserved = await coordinator.joinGroup({ ...request, groupId });
    assert.equal(reserved.errorCode, 79);
    const rejected = await coordinator.leaveGroup({ groupId, members: [
      { memberId: 'wrong', groupInstanceId: 'instance-a' },
      { memberId: '', groupInstanceId: 'missing' },
      { memberId: 'missing' },
    ] });
    assert.deepEqual(rejected.members.map(({ errorCode }) => errorCode), [82, 25, 25]);
    const left = await coordinator.leaveGroup({ groupId, members: [{ memberId: '', groupInstanceId: 'instance-a' }] });
    assert.equal(left.members[0].errorCode, 0);
    const group = coordinator.groups.get(groupId);
    assert.equal(group.state, 'preparing');
    if (group.rebalanceTimer) {
      clearTimeout(group.rebalanceTimer);
      group.rebalanceTimer = undefined;
    }
    const append = coordinator.appendClassicGroupMetadata;
    if (!persist) {coordinator.appendClassicGroupMetadata = async () => false;}
    try {
      const released = await coordinator.leaveGroup({ groupId, members: [{ memberId: reserved.memberId }] });
      assert.equal(released.errorCode, persist ? 0 : 15);
      assert.equal(released.members[0].errorCode, 0);
      assert.equal(group.state, 'empty');
      assert.equal(group.pendingJoinMemberIds.size, 0);
    } finally {
      coordinator.appendClassicGroupMetadata = append;
    }
  }
  const reservation = await coordinator.joinGroup({ ...request, groupId: 'classic-orphan-reservation' });
  assert.equal(reservation.errorCode, 79);
  coordinator.removeGroup(coordinator.groups.get('classic-orphan-reservation'), false);
  const left = await coordinator.leaveGroup({ groupId: 'classic-orphan-reservation', members: [
    { memberId: reservation.memberId }, { memberId: 'missing' },
  ] });
  assert.deepEqual(left.members.map(({ errorCode }) => errorCode), [0, 25]);
});

test('consumer groups downgrade to classic when the last modern member leaves', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  for (const leaveApi of ['heartbeat', 'classic']) {
    const groupId = `downgrade-${leaveApi}`;
    const request = {
      groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
      protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
    };
    const classic = await coordinator.joinGroup(request);
    assert.equal(classic.errorCode, 0);
    assert.equal((await coordinator.syncGroup({ groupId, generationId: classic.generationId, memberId: classic.memberId,
      assignments: [{ memberId: classic.memberId, assignment: encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0, 1] }]) }],
    })).errorCode, 0);
    const modern = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, { memberId: 'modern' }), 'modern', 'host');
    assert.equal(modern.errorCode, 0);
    assert.equal(coordinator.consumerGroups.get(groupId).members.size, 2);
    const leave = () => leaveApi === 'heartbeat'
      ? coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
        memberId: modern.memberId, memberEpoch: -1, subscribedTopicNames: null,
      }), 'modern', 'host')
      : coordinator.leaveGroup({ groupId, members: [{ memberId: modern.memberId }] });
    const append = t.mock.method(coordinator, 'appendOffsetLogBatch', async () => {
      throw new Error('group metadata unavailable');
    });
    try {
      assert.equal((await leave()).errorCode, 15);
      assert.equal(append.mock.callCount(), 1);
      assert.equal(coordinator.consumerGroups.get(groupId).members.size, 2);
    } finally {
      append.mock.restore();
    }
    assert.equal((await leave()).errorCode, 0);
    assert.equal(coordinator.consumerGroups.has(groupId), false);
    assert.equal(coordinator.groups.get(groupId).members.has(classic.memberId), true);
  }
});

test('a classic static replacement downgrades only after the group change commits', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const groupId = 'static-replacement-downgrade';
  const modern = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'modern', instanceId: 'instance',
  }), 'modern', 'host');
  assert.equal(modern.errorCode, 0);
  const request = {
    groupId, apiVersion: 1, memberId: '', groupInstanceId: 'instance', sessionTimeoutMs: 60_000,
    rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const append = t.mock.method(coordinator, 'appendOffsetLogBatch', async () => {
    throw new Error('group metadata unavailable');
  });
  try {
    assert.equal((await coordinator.joinGroup(request)).errorCode, 15);
    assert.equal(append.mock.callCount(), 1);
    assert.equal(coordinator.consumerGroups.get(groupId).members.has(modern.memberId), true);
  } finally {
    append.mock.restore();
  }
  const classic = await coordinator.joinGroup(request);
  assert.equal(classic.errorCode, 0);
  assert.equal(coordinator.consumerGroups.has(groupId), false);
  assert.equal(coordinator.groups.get(groupId).members.has(classic.memberId), true);
});

test('mixed consumer groups validate classic sync and honor cancellation', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const groupId = 'mixed-classic-sync';
  const joinRequest = {
    groupId, apiVersion: 1, memberId: '', groupInstanceId: 'classic-instance',
    sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  };
  const join = await coordinator.joinGroup(joinRequest);
  assert.equal(join.errorCode, 0);
  assert.equal((await coordinator.syncGroup({
    groupId, generationId: join.generationId, memberId: join.memberId,
    assignments: [{ memberId: join.memberId, assignment: encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0, 1] }]) }],
  })).errorCode, 0);
  const modern = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, { memberId: 'modern' }), 'modern', 'host');
  assert.equal(modern.errorCode, 0);
  const group = coordinator.consumerGroups.get(groupId);
  const member = group.members.get(join.memberId);
  assert.ok(member);
  const request = {
    groupId, generationId: member.currentAssignment.memberEpoch, memberId: join.memberId,
    groupInstanceId: 'classic-instance', protocolType: 'consumer', protocolName: 'range', assignments: [],
  };
  const sync = async (changes = {}, signal) => (await coordinator.syncGroup({ ...request, ...changes }, signal)).errorCode;
  assert.equal(await sync({}, AbortSignal.abort()), 15);
  assert.equal(await sync({ memberId: 'missing' }), 25);
  assert.equal(await sync({ groupInstanceId: 'other' }), 82);
  assert.equal(await sync({ generationId: request.generationId + 1 }), 22);
  assert.equal(await sync({ protocolType: 'other' }), 23);
  assert.equal(await sync({ protocolName: 'other' }), 23);
  const heartbeat = (changes = {}) => coordinator.heartbeat({ ...request, ...changes });
  assert.equal(heartbeat({ memberId: 'missing', groupInstanceId: null }), 25);
  assert.equal(heartbeat({ memberId: 'wrong' }), 82);
  assert.equal(heartbeat({ generationId: request.generationId + 1 }), 22);
  assert.equal(await sync(), 27);
  assert.equal(heartbeat(), 27);

  const refresh = coordinator.refreshOffsetLogPartition;
  const abort = new AbortController();
  coordinator.refreshOffsetLogPartition = async function abortDuringRefresh(...args) {
    await refresh.apply(this, args);
    abort.abort();
  };
  try {
    assert.equal(await sync({}, abort.signal), 15);
  } finally {
    coordinator.refreshOffsetLogPartition = refresh;
  }

  const rejoined = await coordinator.joinGroup({ ...joinRequest, memberId: join.memberId });
  assert.equal(rejoined.errorCode, 0);
  const currentRequest = { ...request, generationId: rejoined.generationId };
  const response = await coordinator.syncGroup(currentRequest);
  assert.equal(response.errorCode, 0);
  assert.equal(response.protocolName, 'range');
  assert.ok(response.assignment instanceof Uint8Array);
  assert.equal(coordinator.heartbeat(currentRequest), 0);

  const current = coordinator.consumerGroups.get(groupId).members.get(join.memberId);
  const metadata = current.metadata.classicMemberMetadata;
  try {
    current.metadata.classicMemberMetadata = Uint8Array.of(255);
    assert.equal((await coordinator.syncGroup(currentRequest)).errorCode, 25);
    assert.equal(coordinator.heartbeat(currentRequest), 25);
    current.metadata.classicMemberMetadata = encodeConsumerGroupClassicMemberMetadata({
      sessionTimeoutMs: 60_000, supportedProtocols: [{ name: 'range', metadata: Uint8Array.of(255) }],
    });
    assert.equal((await coordinator.syncGroup(currentRequest)).errorCode, 23);
  } finally {
    current.metadata.classicMemberMetadata = metadata;
  }
});

test('classic requests retry when deletion or a tombstone starts inside the partition mutation', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const mutate = coordinator.withOffsetPartitionMutation;
  const runDuringDeletion = async (groupId, kind, operation) => {
    const pending = kind === 'tombstone' ? coordinator.pendingClassicGroupTombstones : coordinator.pendingGroupDeletions;
    let injected = false;
    coordinator.withOffsetPartitionMutation = function (partition, mutation) {
      return mutate.call(this, partition, async () => {
        if (!injected) {
          injected = true;
          let finish;
          pending.set(groupId, new Promise((resolve) => {finish = resolve;}));
          setImmediate(() => {pending.delete(groupId); finish(true);});
        }
        return mutation();
      });
    };
    try {
      const result = await operation();
      assert.equal(injected, true);
      return result;
    } finally {
      coordinator.withOffsetPartitionMutation = mutate;
      pending.delete(groupId);
    }
  };
  for (const kind of ['tombstone', 'deletion']) {
    const groupId = `classic-pending-${kind}`;
    const request = {groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 100,
      protocolType: 'consumer', protocols: [{name: 'range', metadata: encodeConsumerSubscriptionV0(['orders'])}]};
    const joined = await runDuringDeletion(groupId, kind, () => coordinator.joinGroup(request));
    assert.equal(joined.errorCode, 0);
    const sync = {groupId, generationId: joined.generationId, memberId: joined.memberId,
      assignments: [{memberId: joined.memberId, assignment: encodeConsumerAssignmentV0([])}]};
    assert.equal((await runDuringDeletion(groupId, kind, () => coordinator.syncGroup(sync))).errorCode, 0);
    const left = await runDuringDeletion(groupId, kind, () => coordinator.leaveGroup({groupId, members: [{memberId: 'missing'}]}));
    assert.equal(left.errorCode, 0);
    assert.equal(left.members[0].errorCode, 25);
  }
});

test('classic initial rebalance extends its delay when another member joins', async (t) => {
  const { coordinator } = await createFixture(t, {initialRebalanceDelayMs: 17});
  const originalTimeout = globalThis.setTimeout;
  const delays = [];
  globalThis.setTimeout = (callback, delay, ...args) => {
    if (delay !== 17) {return originalTimeout(callback, delay, ...args);}
    const timer = originalTimeout(callback, 60_000, ...args);
    delays.push({callback, timer});
    return timer;
  };
  const waitFor = async (condition) => {
    const deadline = Date.now() + 5000;
    while (!condition()) {
      assert.ok(Date.now() < deadline, 'timed out waiting for rebalance state');
      await new Promise(setImmediate);
    }
  };
  const groupId = 'initial-delay-extension';
  const request = {groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 80,
    protocolType: 'consumer', protocols: [{name: 'range', metadata: encodeConsumerSubscriptionV0(['orders'])}]};
  try {
    const first = coordinator.joinGroup(request);
    await waitFor(() => coordinator.groups.get(groupId)?.joinWaiters.length === 1);
    const second = coordinator.joinGroup(request);
    await waitFor(() => coordinator.groups.get(groupId)?.joinWaiters.length === 2);
    const group = coordinator.groups.get(groupId);
    assert.equal(group.newMemberAdded, true);
    assert.equal(delays.length, 1);
    clearTimeout(delays[0].timer);
    delays[0].callback();
    await waitFor(() => delays.length === 2);
    assert.equal(group.initialRebalanceDelay, true);
    assert.equal(group.newMemberAdded, false);
    clearTimeout(delays[1].timer);
    delays[1].callback();
    const joins = await Promise.all([first, second]);
    assert.deepEqual(joins.map(({errorCode}) => errorCode), [0, 0]);
    assert.equal(group.initialRebalanceDelay, false);
    assert.equal(group.state, 'completing');
    assert.equal(joins[0].leader, joins[0].memberId);
    const assignment = encodeConsumerAssignmentV0([]);
    const follower = coordinator.syncGroup({groupId, generationId: joins[1].generationId,
      memberId: joins[1].memberId, assignments: []});
    const leader = await coordinator.syncGroup({groupId, generationId: joins[0].generationId,
      memberId: joins[0].memberId, assignments: joins.map(({memberId}) => ({memberId, assignment}))});
    assert.equal(leader.errorCode, 0);
    assert.equal((await follower).errorCode, 0);
  } finally {
    globalThis.setTimeout = originalTimeout;
    for (const {timer} of delays) {clearTimeout(timer);}
  }
});

test('Streams assignment uses configured tags, standby counts and assignors', async (t) => {
  const sticky = new KafkaStreamsStickyTaskAssignor();
  const observed = [];
  const alternate = {
    name: 'alternate',
    assign(spec, topology) {
      observed.push(spec.configs());
      return sticky.assign(spec, topology);
    },
  };
  const { coordinator, logManager } = await createFixture(t, {
    streamsGroupAssignors: [sticky, alternate],
    streamsGroupNumStandbyReplicas: 1,
    streamsGroupRackAwareAssignmentTags: ['zone'],
  });
  const topology = { epoch: 1, subtopologies: [{ subtopologyId: 'source', sourceTopics: ['orders'],
    sourceTopicRegex: [], stateChangelogTopics: [], repartitionSinkTopics: [], repartitionSourceTopics: [],
    copartitionGroups: [] }] };
  const cases = [
    { id: 'default', values: [], tags: ['zone'], standby: 1, assignor: 'sticky' },
    { id: 'custom', values: [['streams.assignor.name', 'alternate'], ['streams.num.standby.replicas', '0'],
      ['streams.rack.aware.assignment.tags', ' zone, rack ']], tags: ['zone', 'rack'], standby: 0, assignor: 'alternate' },
    { id: 'empty', values: [['streams.rack.aware.assignment.tags', '']], tags: [], standby: 1, assignor: 'sticky' },
    { id: 'legacy', values: [['streams.assignor.name', 'removed'], ['streams.num.standby.replicas', '3'],
      ['streams.rack.aware.assignment.tags', 'zone,zone']], tags: ['zone'], standby: 1, assignor: 'sticky' },
    { id: 'legacy-empty-tag', values: [['streams.num.standby.replicas', 'invalid'],
      ['streams.rack.aware.assignment.tags', 'zone,']], tags: ['zone'], standby: 1, assignor: 'sticky' },
  ];
  for (const entry of cases) {
    await logManager.alterDynamicConfigs(32, entry.id, new Map(entry.values));
    const response = await coordinator.streamsGroupHeartbeat(1, {
      groupId: entry.id, memberId: 'member', memberEpoch: 0, endpointInformationEpoch: -1,
      instanceId: null, rackId: 'rack', rebalanceTimeoutMs: 10_000, topology, activeTasks: null,
      standbyTasks: null, warmupTasks: null, processId: 'process', userEndpoint: null, clientTags: null,
      taskOffsets: null, taskEndOffsets: null, shutdownApplication: false,
    }, 'client', 'localhost');
    assert.equal(response.errorCode, 0);
    assert.deepEqual(coordinator.streamsGroups.get(entry.id).lastAssignmentConfigs, [
      { key: 'streams.assignor.name', value: entry.assignor },
      { key: 'streams.num.standby.replicas', value: String(entry.standby) },
      { key: 'streams.rack.aware.assignment.tags', value: entry.tags.join(',') },
    ]);
  }
  assert.ok(observed.some(({ numStandbyReplicas, rackAwareAssignmentTags }) =>
    numStandbyReplicas === 0 && rackAwareAssignmentTags.join(',') === 'zone,rack'));
});

test('share group deletion resumes after state persistence and partition failures', async (t) => {
  let outcome = 'protocol-error';
  const attempts = [];
  const { coordinator, logManager } = await createFixture(t, {
    initializeShareGroupState: async (_groupId, partitions) =>
      partitions.map(({ topicId, partition }) => ({ topicId, partition, errorCode: 0 })),
    deleteShareGroupOffsetsState: async (_groupId, partitions) => {
      attempts.push(partitions);
      if (outcome === 'protocol-error') {throw new KafkaProduceError(56, 'partition unavailable');}
      if (outcome === 'storage-error') {throw new Error('storage unavailable');}
      if (outcome === 'missing') {return [];}
      return partitions.map(({ topicId, partition }) => ({ topicId, partition,
        errorCode: outcome === 'partition-error' ? 6 : 0 }));
    },
  });
  const groupId = 'delete-share-retry';
  const heartbeat = { groupId, memberId: 'member', memberEpoch: 0, rackId: null,
    subscribedTopicNames: ['orders'] };
  assert.equal((await coordinator.shareGroupHeartbeat(1, heartbeat, 'client', 'localhost')).errorCode, 0);
  assert.equal((await coordinator.shareGroupHeartbeat(1, { ...heartbeat, memberEpoch: -1 }, 'client', 'localhost')).errorCode, 0);
  const persist = t.mock.method(coordinator, 'persistShareGroupStateMetadata', async () => false);
  assert.equal((await coordinator.deleteGroups([groupId]))[0].errorCode, 15);
  assert.equal(attempts.length, 0);
  persist.mock.restore();
  for (const [mode, errorCode, message] of [
    ['protocol-error', 56, 'partition unavailable'], ['storage-error', 15, 'storage unavailable'],
    ['missing', 15], ['partition-error', 6],
  ]) {
    outcome = mode;
    const result = (await coordinator.deleteGroups([groupId]))[0];
    assert.equal(result.errorCode, errorCode);
    assert.equal(result.errorMessage, message);
    const group = coordinator.shareGroups.get(groupId);
    assert.equal(group.initializedTopicPartitions.size, 0);
    assert.equal(group.deletingTopics.get(logManager.getTopicId('orders')), 'orders');
  }
  outcome = 'success';
  assert.equal((await coordinator.deleteGroups([groupId]))[0].errorCode, 0);
  assert.equal(coordinator.shareGroups.has(groupId), false);
  assert.equal(attempts.length, 5);
  assert.ok(attempts.every((partitions) => partitions.length === 2));
});

test('pending consumer assignment retries a failed write and completes after recovery', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'assignment-write-recovery';
  const joined = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'member',
  }), 'client', 'localhost');
  assert.equal(joined.errorCode, 0);
  const group = coordinator.consumerGroups.get(groupId);
  group.assignmentEpoch = group.groupEpoch - 1;
  const runtime = coordinator.consumerGroupCoordinator;
  runtime.schedulePendingConsumerGroupAssignment(groupId);
  const pending = runtime.pendingAssignments.get(groupId);
  clearTimeout(pending.timer);
  pending.timer = undefined;
  const append = t.mock.method(coordinator, 'appendConsumerGroupRecords', async () => false);
  try {
    await runtime.completePendingConsumerGroupAssignment(groupId, pending);
    assert.equal(coordinator.consumerGroups.get(groupId).assignmentEpoch, group.groupEpoch - 1);
    assert.equal(pending.retryDelayMs, 2000);
    assert.ok(pending.timer);
  } finally {
    append.mock.restore();
  }
  clearTimeout(pending.timer);
  pending.timer = undefined;
  await runtime.completePendingConsumerGroupAssignment(groupId, pending);
  assert.equal(runtime.pendingAssignments.has(groupId), false);
  const recovered = coordinator.consumerGroups.get(groupId);
  assert.equal(recovered.assignmentEpoch, recovered.groupEpoch);
});

test('classic join rejects a member removed after its metadata was persisted', async (t) => {
  const { coordinator } = await createFixture(t);
  const groupId = 'join-removed-after-write';
  const modern = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, {
    memberId: 'modern',
  }), 'modern', 'host');
  assert.equal(modern.errorCode, 0);
  const persist = coordinator.appendConsumerGroupRecords.bind(coordinator);
  const append = t.mock.method(coordinator, 'appendConsumerGroupRecords', async (...args) => {
    const persisted = await persist(...args);
    assert.equal(persisted, true);
    const memberId = args[1].find(({ key, value }) => key.type === 'member-metadata' && value !== null)?.key.memberId;
    assert.ok(memberId);
    const group = coordinator.consumerGroups.get(groupId);
    const member = group.members.get(memberId);
    if (member?.heartbeatTimer) {clearTimeout(member.heartbeatTimer);}
    assert.equal(group.members.delete(memberId), true);
    group.targetAssignments.delete(memberId);
    return persisted;
  });
  try {
    const joined = await coordinator.joinGroup({
      groupId, apiVersion: 1, memberId: '', groupInstanceId: 'classic-instance',
      sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000, protocolType: 'consumer',
      protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
    });
    assert.equal(joined.errorCode, 15);
    assert.equal(append.mock.callCount(), 1);
    assert.equal(coordinator.consumerGroups.get(groupId).members.has(modern.memberId), true);
  } finally {
    append.mock.restore();
  }
});

test('replaying classic metadata cancels the previous rebalance and member timers', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const groupId = 'classic-metadata-replay';
  const joined = await coordinator.joinGroup({
    groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  });
  assert.equal(joined.errorCode, 0);
  const group = coordinator.groups.get(groupId);
  const memberTimer = group.members.get(joined.memberId).heartbeatTimer;
  assert.ok(memberTimer);
  const rebalanceTimer = setTimeout(() => {}, 60_000);
  rebalanceTimer.unref();
  group.rebalanceTimer = rebalanceTimer;
  const clear = t.mock.method(globalThis, 'clearTimeout');
  try {
    coordinator.applyClassicGroupMetadata(groupId, {
      protocolType: 'consumer', generationId: joined.generationId, protocolName: null, leaderId: null,
      currentStateTimestamp: BigInt(Date.now()), members: [],
    });
    assert.ok(clear.mock.calls.some(({ arguments: args }) => args[0] === rebalanceTimer));
    assert.ok(clear.mock.calls.some(({ arguments: args }) => args[0] === memberTimer));
    assert.equal(group.rebalanceTimer, undefined);
    assert.equal(group.members.size, 0);
    assert.equal(group.state, 'empty');
  } finally {
    clear.mock.restore();
    clearTimeout(rebalanceTimer);
  }
});

test('classic sync rejects a group removed after its assignment was persisted', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const groupId = 'sync-removed-after-write';
  const joined = await coordinator.joinGroup({
    groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
  });
  assert.equal(joined.errorCode, 0);
  const persist = coordinator.appendClassicGroupMetadata.bind(coordinator);
  const append = t.mock.method(coordinator, 'appendClassicGroupMetadata', async (...args) => {
    const persisted = await persist(...args);
    assert.equal(persisted, true);
    coordinator.removeGroup(coordinator.groups.get(groupId), false);
    return persisted;
  });
  try {
    const synced = await coordinator.syncGroup({
      groupId, generationId: joined.generationId, memberId: joined.memberId,
      assignments: [{ memberId: joined.memberId, assignment: encodeConsumerAssignmentV0([]) }],
    });
    assert.equal(synced.errorCode, 15);
    assert.equal(coordinator.groups.has(groupId), false);
  } finally {
    append.mock.restore();
  }
});

test('classic leave waits for a concurrent group tombstone', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  for (const persistTombstone of [true, false]) {
    const groupId = 'classic-leave-tombstone-' + persistTombstone;
    const joined = await coordinator.joinGroup({
      groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
      protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
    });
    assert.equal(joined.errorCode, 0);
    assert.equal((await coordinator.syncGroup({
      groupId, generationId: joined.generationId, memberId: joined.memberId,
      assignments: [{ memberId: joined.memberId, assignment: encodeConsumerAssignmentV0([]) }],
    })).errorCode, 0);

    const appendMetadata = coordinator.appendClassicGroupMetadata.bind(coordinator);
    const append = coordinator.appendOffsetLogBatch.bind(coordinator);
    const metadata = t.mock.method(coordinator, 'appendClassicGroupMetadata', async (group, assignments) => {
      const result = await appendMetadata(group, assignments);
      if (result && group.groupId === groupId && group.state === 'empty') {
        coordinator.removeGroup(group);
      }
      return result;
    });
    const tombstone = t.mock.method(coordinator, 'appendOffsetLogBatch', async (...args) => {
      if (!persistTombstone && !coordinator.groups.has(groupId)) {throw new Error('tombstone unavailable');}
      return append(...args);
    });
    try {
      const left = await coordinator.leaveGroup({ groupId, members: [{ memberId: joined.memberId }] });
      assert.equal(left.errorCode, persistTombstone ? 0 : 15);
      assert.equal(left.members[0].errorCode, 0);
      assert.equal(coordinator.groups.has(groupId), false);
    } finally {
      metadata.mock.restore();
      tombstone.mock.restore();
    }
  }
});

test('expired classic member reservations allow a waiting member to finish rebalancing', async (t) => {
  const {coordinator} = await createFixture(t, {initialRebalanceDelayMs: 0});
  const groupId = 'classic-expiring-reservation';
  const request = {groupId, apiVersion: 4, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 30_000,
    protocolType: 'consumer', protocols: [{name: 'range', metadata: encodeConsumerSubscriptionV0(['orders'])}]};
  const joined = await coordinator.joinGroup({...request, groupInstanceId: 'static'});
  assert.equal(joined.errorCode, 0);
  assert.equal((await coordinator.syncGroup({groupId, generationId: joined.generationId, memberId: joined.memberId,
    assignments: [{memberId: joined.memberId, assignment: encodeConsumerAssignmentV0([])}]})).errorCode, 0);
  const reserved = await coordinator.joinGroup({...request, sessionTimeoutMs: 1_200});
  assert.equal(reserved.errorCode, 79);
  const rejoining = coordinator.joinGroup({...request, memberId: joined.memberId, groupInstanceId: 'static'});
  const group = coordinator.groups.get(groupId);
  const deadline = setTimeout(() => {coordinator.close();}, 10_000);
  t.after(() => clearTimeout(deadline));
  const result = await rejoining;
  clearTimeout(deadline);
  assert.equal(result.errorCode, 0);
  assert.equal(group.state, 'completing');
  assert.equal(group.pendingJoinMemberIds.size, 0);
  assert.equal(coordinator.pendingClassicMemberIds.size, 0);
  assert.equal((await coordinator.joinGroup({...request, memberId: reserved.memberId})).errorCode, 25);
});

test('classic member deadlines ignore cancellations and missing members during recovery', async (t) => {
  const { coordinator } = await createFixture(t, { initialRebalanceDelayMs: 0 });
  const runtime = coordinator.consumerGroupCoordinator;
  for (const kind of ['Join', 'Sync']) {
    const groupId = `classic-${kind.toLowerCase()}-cancelled-deadline`;
    const classic = await coordinator.joinGroup({
      groupId, apiVersion: 1, memberId: '', sessionTimeoutMs: 60_000, rebalanceTimeoutMs: 10_000,
      protocolType: 'consumer', protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['orders']) }],
    });
    assert.equal(classic.errorCode, 0);
    assert.equal((await coordinator.syncGroup({
      groupId, generationId: classic.generationId, memberId: classic.memberId,
      assignments: [{ memberId: classic.memberId, assignment: encodeConsumerAssignmentV0([]) }],
    })).errorCode, 0);
    const modern = await coordinator.consumerGroupHeartbeat(1, consumerHeartbeat(groupId, { memberId: 'modern' }),
      'modern', 'localhost');
    assert.equal(modern.errorCode, 0);

    const cancel = (memberId) => runtime[`cancelClassic${kind}Timeout`](groupId, memberId);
    const schedule = (memberId) => {
      const method = kind === 'Join' ? 'scheduleClassicJoinTimeoutIfAbsent' : 'scheduleClassicSyncTimeout';
      runtime[method](groupId, memberId, 60_000);
      const timeout = runtime[`classic${kind}Timeouts`].get(groupId).get(memberId);
      clearTimeout(timeout.timer);
      timeout.timer = undefined;
      return timeout;
    };
    const expire = (memberId, timeout) => runtime[`expireClassic${kind}Timeout`](groupId, memberId, timeout);

    cancel(classic.memberId);
    const cancelled = schedule(classic.memberId);
    cancel(classic.memberId);
    await expire(classic.memberId, cancelled);

    const queued = schedule(classic.memberId);
    const mutate = coordinator.withOffsetPartitionMutation.bind(coordinator);
    const cancelBeforeMutation = t.mock.method(coordinator, 'withOffsetPartitionMutation', (partition, operation) =>
      mutate(partition, async () => {
        cancel(classic.memberId);
        return operation();
      }));
    try {
      await expire(classic.memberId, queued);
      assert.equal(cancelBeforeMutation.mock.callCount(), 1);
    } finally {
      cancelBeforeMutation.mock.restore();
    }

    const recovering = schedule(classic.memberId);
    const refresh = coordinator.refreshOffsetLogPartition.bind(coordinator);
    const refreshDuringCancellation = t.mock.method(coordinator, 'refreshOffsetLogPartition', async (partition) => {
      await refresh(partition);
      cancel(classic.memberId);
    });
    try {
      await expire(classic.memberId, recovering);
      assert.equal(refreshDuringCancellation.mock.callCount(), 1);
    } finally {
      refreshDuringCancellation.mock.restore();
    }
    assert.equal(coordinator.consumerGroups.get(groupId).members.has(classic.memberId), true);

    const missing = schedule('missing');
    await expire('missing', missing);
    const modernTimeout = schedule(modern.memberId);
    await expire(modern.memberId, modernTimeout);
    assert.equal(runtime[`classic${kind}Timeouts`].get(groupId)?.size ?? 0, 0);
    assert.equal(coordinator.consumerGroups.get(groupId).members.has(modern.memberId), true);
  }
});
