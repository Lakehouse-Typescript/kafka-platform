import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KafkaRaftController } from '../../dist/raft/controller.js';
import { kafka44FeatureCapabilities } from '../../dist/protocol/features.js';
import {
  decodeBrokerHeartbeatResponse,
  decodeBrokerRegistrationResponse,
  decodeUnregisterBrokerResponse,
  encodeBrokerHeartbeatRequest,
  encodeBrokerRegistrationRequest,
  encodeUnregisterBrokerRequest,
} from '../../dist/protocol/broker-lifecycle.js';
import {
  decodeControllerLifecycleResponse,
  encodeControllerRegistrationRequest,
  encodeUnregisterControllerRequest,
} from '../../dist/protocol/controller-lifecycle.js';
import {
  decodeAssignReplicasToDirsResponse,
  encodeAssignReplicasToDirsRequest,
} from '../../dist/protocol/assign-replicas-to-dirs.js';
import { decodeDescribeQuorumResponse, encodeDescribeQuorumRequest } from '../../dist/protocol/describe-quorum.js';
import { decodeElectLeadersResponse, encodeElectLeadersRequest } from '../../dist/protocol/elect-leaders.js';
import {
  decodeAlterPartitionReassignmentsResponse,
  decodeListPartitionReassignmentsResponse,
  encodeAlterPartitionReassignmentsRequest,
  encodeListPartitionReassignmentsRequest,
} from '../../dist/protocol/partition-reassignments.js';
import { decodeUpdateFeaturesResponse, encodeUpdateFeaturesRequest } from '../../dist/protocol/update-features.js';
import {
  decodeAddRaftVoterResponse,
  decodeRemoveRaftVoterResponse,
  decodeUpdateRaftVoterResponse,
  decodeUpdateRaftVoterRequest,
  encodeAddRaftVoterRequest,
  encodeRemoveRaftVoterRequest,
  encodeUpdateRaftVoterRequest,
} from '../../dist/protocol/raft-voters.js';
import { decodeAllocateProducerIdsResponse, encodeAllocateProducerIdsRequest } from '../../dist/protocol/producer-id.js';
import { decodeVoteResponse } from '../../dist/raft/protocol.js';
import { decodeBeginQuorumEpochResponse, decodeEndQuorumEpochResponse } from '../../dist/raft/epoch-protocol.js';
import { decodeRaftFetchResponseV12, metadataTopicId } from '../../dist/raft/fetch-protocol.js';
import { decodeFetchResponse } from '../../dist/protocol/fetch.js';
import {
  decodeFetchSnapshotResponse,
  encodeFetchSnapshotRequest,
} from '../../dist/raft/fetch-snapshot-protocol.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { formatKafkaStorage } from '../../dist/storage/storage-format.js';
import { KafkaRaftPeerClient } from '../../dist/raft/peer-client.js';
import { KafkaBrokerError, KafkaMetadataCommitTimeoutError } from '../../dist/errors.js';
import {
  decodeAlterPartitionRequestV3, decodeAlterPartitionResponseV2, encodeAlterPartitionRequestV3,
} from '../../dist/raft/alter-partition-protocol.js';

const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const incarnationId = 'AgICAgICAgICAgICAgICAg';

test('a follower verifies a replacement controller in the same epoch', async (t) => {
  const { identity, controller } = await createFixture(t);
  const local = identity.controllerVoters[0];
  const previous = { ...local, nodeId: 2, directoryId: incarnationId,
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }] };
  const replacement = { ...previous, nodeId: 3, directoryId: 'AwMDAwMDAwMDAwMDAwMDAw',
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19095 }] };
  const original = {
    state: controller.quorumState, voters: Object.getOwnPropertyDescriptor(controller, 'currentVoters'),
    request: controller.requestLeaderMetadata, apply: controller.applyLeaderMetadataFetch,
  };
  const epoch = controller.epoch;
  const response = (leaderId, leaderEpoch, errorCode) => ({ errorCode: 0, sessionId: 0,
    topics: [{ name: '__cluster_metadata', partitions: [{ currentLeaderId: leaderId,
      currentLeaderEpoch: leaderEpoch, errorCode }] }] });
  let confirmation = response(3, epoch, 6);
  let applied = 0;
  let race = false;
  Object.defineProperty(controller, 'currentVoters', { configurable: true, value: [local, previous, replacement] });
  controller.quorumState = { ...controller.quorumState, leaderId: 2, votedId: 1 };
  controller.requestLeaderMetadata = async (_log, id, endpoint) => {
    assert.deepEqual(endpoint, id === 2 ? previous.endpoints[0] : replacement.endpoints[0]);
    if (id === 2) {return response(3, epoch, 6);}
    if (race) {controller.quorumState = { ...controller.quorumState, leaderId: 1 };}
    return confirmation;
  };
  controller.applyLeaderMetadataFetch = async (_partition, _log, id) => {
    assert.equal(id, 3);
    applied += 1;
  };
  try {
    await controller.fetchMetadataFromLeader();
    assert.equal(controller.leaderId, 2);
    confirmation = response(3, epoch + 1, 0);
    await controller.fetchMetadataFromLeader();
    assert.equal(controller.leaderId, 2);
    confirmation = response(3, epoch, 0);
    race = true;
    await controller.fetchMetadataFromLeader();
    assert.equal(controller.leaderId, 1);
    assert.equal(applied, 0);
    race = false;
    controller.quorumState = { ...controller.quorumState, leaderId: 2 };
    await controller.fetchMetadataFromLeader();
    assert.equal(controller.leaderId, 3);
    assert.equal(controller.quorumState.votedId, 1);
    assert.equal(applied, 1);
  } finally {
    Object.assign(controller, { quorumState: original.state,
      requestLeaderMetadata: original.request, applyLeaderMetadataFetch: original.apply });
    if (original.voters) {Object.defineProperty(controller, 'currentVoters', original.voters);}
    else {delete controller.currentVoters;}
  }
});

test('a voter accepts the elected leader in its epoch without losing its earlier vote', async (t) => {
  const { identity, controller } = await createFixture(t);
  const local = identity.controllerVoters.find(({ nodeId }) => nodeId === identity.nodeId);
  const remote = {
    ...local,
    nodeId: 2,
    directoryId: 'AgICAgICAgICAgICAgICAg',
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }],
  };
  const originalVoters = Object.getOwnPropertyDescriptor(controller, 'currentVoters');
  const originalState = controller.quorumState;
  Object.defineProperty(controller, 'currentVoters', { configurable: true, value: [local, remote] });
  controller.quorumState = {
    ...originalState,
    leaderId: -1,
    votedId: identity.nodeId,
    votedDirectoryId: identity.directoryId,
  };
  const request = {
    clusterId,
    voterId: identity.nodeId,
    topics: [{
      name: '__cluster_metadata',
      partitions: [{
        partitionIndex: 0,
        voterDirectoryId: identity.directoryId,
        leaderId: remote.nodeId,
        leaderEpoch: controller.epoch,
      }],
    }],
    leaderEndpoints: remote.endpoints,
  };
  try {
    const response = decodeBeginQuorumEpochResponse(await controller.handleBeginQuorumEpochRequest(request));
    assert.equal(response.topics[0]?.partitions[0]?.errorCode, 0);
    assert.equal(controller.leaderId, remote.nodeId);
    assert.equal(controller.quorumState.votedId, identity.nodeId);
    assert.equal(controller.quorumState.votedDirectoryId, identity.directoryId);
    const persisted = await stat(controller.quorumStatePath, { bigint: true });
    assert.deepEqual(JSON.parse(await readFile(controller.quorumStatePath, 'utf8')), controller.quorumState);
    controller.lastLeaderContactAt = 0;
    const repeated = decodeBeginQuorumEpochResponse(await controller.handleBeginQuorumEpochRequest(request));
    assert.equal(repeated.topics[0]?.partitions[0]?.errorCode, 0);
    assert.ok(controller.lastLeaderContactAt > 0);
    assert.equal((await stat(controller.quorumStatePath, { bigint: true })).ino, persisted.ino);
    const conflict = decodeBeginQuorumEpochResponse(await controller.handleBeginQuorumEpochRequest({
      ...request,
      topics: [{
        ...request.topics[0],
        partitions: [{ ...request.topics[0].partitions[0], leaderId: identity.nodeId }],
      }],
      leaderEndpoints: local.endpoints,
    }));
    assert.equal(conflict.topics[0]?.partitions[0]?.errorCode, 74);
  } finally {
    controller.quorumState = originalState;
    if (originalVoters) {
      Object.defineProperty(controller, 'currentVoters', originalVoters);
    } else {
      delete controller.currentVoters;
    }
  }
});

test('an election cannot replace a leader announced while votes are in flight', async (t) => {
  const { identity, controller } = await createFixture(t);
  const local = identity.controllerVoters.find(({ nodeId }) => nodeId === identity.nodeId);
  const remote = {
    ...local,
    nodeId: 2,
    directoryId: 'AgICAgICAgICAgICAgICAg',
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }],
  };
  const third = { ...remote, nodeId: 3, directoryId: 'AwMDAwMDAwMDAwMDAwMDAw' };
  const originalVoters = Object.getOwnPropertyDescriptor(controller, 'currentVoters');
  const originalState = controller.quorumState;
  const originalRequestVotes = controller.requestVotes;
  Object.defineProperty(controller, 'currentVoters', { configurable: true, value: [local, remote, third] });
  controller.quorumState = { ...originalState, leaderId: -1, votedId: -1 };
  let votesRequested;
  let releaseVotes;
  const requested = new Promise((resolve) => { votesRequested = resolve; });
  const votes = new Promise((resolve) => { releaseVotes = resolve; });
  controller.requestVotes = async (_epoch, preVote) => {
    if (preVote) {
      return [local.nodeId, remote.nodeId];
    }
    votesRequested();
    return votes;
  };
  try {
    const election = controller.runElection();
    await requested;
    const response = decodeBeginQuorumEpochResponse(await controller.handleBeginQuorumEpochRequest({
      clusterId,
      voterId: identity.nodeId,
      topics: [{
        name: '__cluster_metadata',
        partitions: [{
          partitionIndex: 0,
          voterDirectoryId: identity.directoryId,
          leaderId: remote.nodeId,
          leaderEpoch: controller.epoch,
        }],
      }],
      leaderEndpoints: remote.endpoints,
    }));
    assert.equal(response.topics[0]?.partitions[0]?.errorCode, 0);
    releaseVotes([local.nodeId, third.nodeId]);
    await election;
    assert.equal(controller.leaderId, remote.nodeId);
    assert.equal(controller.isLeader, false);
    assert.equal(controller.quorumState.votedId, local.nodeId);
  } finally {
    releaseVotes([local.nodeId]);
    controller.requestVotes = originalRequestVotes;
    controller.quorumState = originalState;
    if (originalVoters) {
      Object.defineProperty(controller, 'currentVoters', originalVoters);
    } else {
      delete controller.currentVoters;
    }
  }
});

async function createFixture(t, logManagerOverrides = {}, storageOptions = {}, controllerOptions = {}) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-raft-controller-'));
  const logDirectory = join(root, 'store');
  const identity = await formatKafkaStorage({
    logDirectory,
    clusterId,
    nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: 19093 },
    ...storageOptions,
  });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
    ...(storageOptions.staticControllerVoters ? { staticControllerVoters: storageOptions.staticControllerVoters } : {}),
    ...logManagerOverrides,
  });
  await logManager.createTopicIfAbsent('orders', 2, 100);
  const controller = await KafkaRaftController.open({ logDirectory, identity, ...controllerOptions });
  await controller.start(logManager);
  t.after(async () => {
    await controller.close();
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });
  return { root, identity, logDirectory, logManager, controller };
}

test('legacy feature updates honor the downgrade flag', async (t) => {
  const { controller, logManager } = await createFixture(t);
  const update = async (version, allowDowngrade) => decodeUpdateFeaturesResponse(0,
    await controller.handleUpdateFeaturesRequest(0, encodeUpdateFeaturesRequest(0, {
      timeoutMs: 5_000, validateOnly: false,
      featureUpdates: [{ feature: 'transaction.version', maxVersionLevel: version, allowDowngrade }],
    }), true));
  assert.equal(logManager.getFinalizedFeatureLevels().get('transaction.version'), 2);
  assert.equal((await update(1, false)).errorCode, 95);
  assert.equal((await update(1, true)).errorCode, 0);
  assert.equal(logManager.getFinalizedFeatureLevels().get('transaction.version'), 1);
  assert.equal((await update(2, true)).errorCode, 95);
  assert.equal((await update(2, false)).errorCode, 0);
  assert.equal(logManager.getFinalizedFeatureLevels().get('transaction.version'), 2);
});

test('AlterPartition v3 requires an epoch for each ISR member in order', () => {
  const partition = { partitionIndex: 0, leaderEpoch: 1, partitionEpoch: 1, leaderRecoveryState: 0, newIsr: [1, 2] };
  for (const newIsrWithEpochs of [undefined, [{ brokerId: 1, brokerEpoch: 3n }],
    [{ brokerId: 2, brokerEpoch: 4n }, { brokerId: 1, brokerEpoch: 3n }]]) {
    assert.throws(() => encodeAlterPartitionRequestV3({ brokerId: 1, brokerEpoch: 3n,
      topics: [{ topicId: clusterId, partitions: [{ ...partition, newIsrWithEpochs }] }],
    }), /requires broker epochs for every ISR member in order/u);
  }
});

test('controller administration reports startup and follower states', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-controller-startup-'));
  const logDirectory = join(root, 'store');
  const identity = await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const controller = await KafkaRaftController.open({ logDirectory, identity });
  t.after(async () => {await controller.close(); await rm(root, { recursive: true, force: true });});
  const unregister = encodeUnregisterBrokerRequest(0, { brokerId: 2 });
  const update = encodeUpdateFeaturesRequest(2, { timeoutMs: 5_000, featureUpdates: [], validateOnly: true });
  assert.equal(decodeUnregisterBrokerResponse(await controller.handleUnregisterBrokerRequest(0, unregister, true))
    .errorCode, 8);
  assert.equal(decodeUpdateFeaturesResponse(2, await controller.handleUpdateFeaturesRequest(2, update, true))
    .errorCode, 8);

  const follower = await createFixture(t);
  follower.controller.quorumState = { ...follower.controller.quorumState, leaderId: -1 };
  assert.equal(decodeUnregisterBrokerResponse(await follower.controller.handleUnregisterBrokerRequest(0, unregister, true))
    .errorCode, 41);
  assert.equal(decodeUpdateFeaturesResponse(2, await follower.controller.handleUpdateFeaturesRequest(2, update, true))
    .errorCode, 41);
});

test('a heartbeat response received after leadership changes cannot refresh voter contact', async (t) => {
  const { identity, controller } = await createFixture(t);
  assert.equal(controller.isLeader, true);
  const local = controller.currentVoters.find(({ nodeId }) => nodeId === identity.nodeId);
  const remote = { ...local, nodeId: 2, directoryId: incarnationId,
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }] };
  const unavailable = { ...remote, nodeId: 3, endpoints: [] };
  const voters = Object.getOwnPropertyDescriptor(controller, 'currentVoters');
  const state = controller.quorumState;
  const createPeerClient = controller.createPeerClient;
  const contacts = new Map(controller.voterLastContactAt);
  let requested;
  let release;
  const started = new Promise((resolve) => {requested = resolve;});
  const response = new Promise((resolve) => {release = resolve;});
  let endRequests = 0;
  Object.defineProperty(controller, 'currentVoters', { configurable: true, value: [local, remote, unavailable] });
  controller.createPeerClient = () => ({
    async endQuorumEpoch() {endRequests += 1; throw new Error('voter unavailable');},
    async beginQuorumEpoch() {requested(); return response;},
  });
  try {
    await controller.sendEndQuorumEpochRequests();
    assert.equal(endRequests, 1);
    const heartbeat = controller.sendBeginQuorumEpochRequests();
    await started;
    controller.quorumState = { ...state, leaderId: remote.nodeId };
    release({ errorCode: 0, topics: [{ name: '__cluster_metadata', partitions: [{
      partitionIndex: 0, errorCode: 0, leaderId: identity.nodeId, leaderEpoch: state.leaderEpoch,
    }] }] });
    await heartbeat;
    assert.deepEqual(controller.voterLastContactAt, contacts);
    assert.equal(controller.leaderId, remote.nodeId);
  } finally {
    release({ errorCode: 42, topics: [] });
    controller.quorumState = state;
    controller.createPeerClient = createPeerClient;
    if (voters) {Object.defineProperty(controller, 'currentVoters', voters);}
    else {delete controller.currentVoters;}
  }
});

test('final fencing heartbeats share their commit budget with time in the controller queue', async (t) => {
  const { logManager, controller } = await createFixture(t);
  const registration = { brokerId: 1, brokerEpoch: 7n, fenced: false, inControlledShutdown: false };
  t.mock.method(logManager, 'getBrokerRegistration', () => registration);
  t.mock.method(logManager, 'getBrokerRegistrationRecordOffset', () => 0n);
  const append = t.mock.method(logManager, 'appendBrokerRegistrationChangeRecord', async () => {
    throw new Error('quorum unavailable');
  });
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const heartbeat = (wantShutDown) => controller.handleBrokerHeartbeatRequest(2,
    encodeBrokerHeartbeatRequest(2, {
      brokerId: 1, brokerEpoch: 7n, currentMetadataOffset: 0n, wantFence: true, wantShutDown,
      offlineLogDirs: [], cordonedLogDirs: null,
    }), true);
  const first = heartbeat(true);
  now += 750;
  const failure = decodeBrokerHeartbeatResponse(await first);
  assert.equal(failure.errorCode, 7);
  assert.equal(failure.shouldShutDown, false);
  assert.equal(append.mock.calls[0].arguments[1], 250);
  await heartbeat(false);
  assert.equal(append.mock.calls[1].arguments[1], 30_000);
});

test('controlled shutdown waits for active brokers to apply the metadata offset', async (t) => {
  const { logManager, controller } = await createFixture(t);
  const offset = logManager.metadataLogHighWatermark;
  assert.ok(offset > 0n);
  const shutdown = { brokerId: 1, brokerEpoch: 7n, fenced: false, inControlledShutdown: true };
  const active = { brokerId: 2, fenced: false, inControlledShutdown: false };
  const fenced = { brokerId: 3, fenced: true, inControlledShutdown: false };
  const stopping = { brokerId: 4, fenced: false, inControlledShutdown: true };
  const original = {
    registration: logManager.getBrokerRegistration, registrations: logManager.getBrokerRegistrations,
    registrationOffset: logManager.getBrokerRegistrationRecordOffset, partitions: logManager.getCommittedPartitionRecords,
  };
  logManager.getBrokerRegistration = () => shutdown;
  logManager.getBrokerRegistrations = () => [shutdown, active, fenced, stopping];
  logManager.getBrokerRegistrationRecordOffset = () => 0n;
  logManager.getCommittedPartitionRecords = () => [];
  const heartbeat = async () => decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(2,
    encodeBrokerHeartbeatRequest(2, { brokerId: 1, brokerEpoch: 7n, currentMetadataOffset: offset,
      wantFence: false, wantShutDown: true, offlineLogDirs: [], cordonedLogDirs: null }), true));
  try {
    controller.brokerMetadataOffsets.set(2, offset - 1n);
    assert.equal((await heartbeat()).shouldShutDown, false);
    controller.brokerMetadataOffsets.set(2, offset);
    assert.equal((await heartbeat()).shouldShutDown, true);
    assert.equal(controller.brokerLastContactAt.has(1), false);
    logManager.getBrokerRegistrations = () => [shutdown, active, { ...active, brokerId: 5 }, fenced, stopping];
    assert.equal((await heartbeat()).shouldShutDown, false);
    controller.brokerMetadataOffsets.set(5, offset);
    assert.equal((await heartbeat()).shouldShutDown, true);
  } finally {
    logManager.getBrokerRegistration = original.registration;
    logManager.getBrokerRegistrations = original.registrations;
    logManager.getBrokerRegistrationRecordOffset = original.registrationOffset;
    logManager.getCommittedPartitionRecords = original.partitions;
  }
});

test('controlled shutdown waits for leadership to clear and metadata to propagate', async (t) => {
  const { logManager, controller } = await createFixture(t);
  const offset = logManager.metadataLogHighWatermark;
  const shutdown = { brokerId: 1, brokerEpoch: 7n, fenced: false, inControlledShutdown: true };
  const active = { brokerId: 2, fenced: false, inControlledShutdown: false };
  const fenced = { brokerId: 3, fenced: true, inControlledShutdown: false };
  const stopping = { brokerId: 4, fenced: false, inControlledShutdown: true };
  const original = {
    registration: logManager.getBrokerRegistration, registrations: logManager.getBrokerRegistrations,
    registrationOffset: logManager.getBrokerRegistrationRecordOffset, partitions: logManager.getCommittedPartitionRecords,
  };
  const registrations = [shutdown, active, fenced, stopping];
  let partitions = [{ leader: 1, isr: [1, 2] }];
  logManager.getBrokerRegistration = (id) => registrations.find(({ brokerId }) => brokerId === id);
  logManager.getBrokerRegistrations = () => registrations;
  logManager.getBrokerRegistrationRecordOffset = () => 0n;
  logManager.getCommittedPartitionRecords = () => partitions;
  const heartbeat = async () => decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(2,
    encodeBrokerHeartbeatRequest(2, { brokerId: 1, brokerEpoch: 7n, currentMetadataOffset: offset,
      wantFence: false, wantShutDown: true, offlineLogDirs: [], cordonedLogDirs: null }), true));
  try {
    controller.brokerMetadataOffsets.set(2, offset);
    assert.equal((await heartbeat()).shouldShutDown, false);
    partitions = [{ leader: 1, isr: [1, 3, 4] }];
    assert.equal((await heartbeat()).shouldShutDown, false);
    partitions = [{ leader: -1, isr: [1, 3, 4] }];
    controller.brokerMetadataOffsets.set(2, offset - 1n);
    assert.equal((await heartbeat()).shouldShutDown, false);
    controller.brokerMetadataOffsets.set(2, offset);
    assert.equal((await heartbeat()).shouldShutDown, true);
    partitions = [{ leader: 2, isr: [1, 2] }];
    assert.equal((await heartbeat()).shouldShutDown, true);
  } finally {
    logManager.getBrokerRegistration = original.registration;
    logManager.getBrokerRegistrations = original.registrations;
    logManager.getBrokerRegistrationRecordOffset = original.registrationOffset;
    logManager.getCommittedPartitionRecords = original.partitions;
  }
});

test('Raft controller reports unavailable APIs before the metadata log is ready', async (t) => {
  const { identity, controller } = await createFixture(t);
  const registration = {
    brokerId: 1,
    clusterId,
    incarnationId,
    listeners: [{ name: 'PLAINTEXT', host: 'localhost', port: 9092, securityProtocol: 0 }],
    features: kafka44FeatureCapabilities.map(({ name, minSupportedVersion, maxSupportedVersion }) => ({
      name, minSupportedVersion, maxSupportedVersion,
    })),
    rack: null,
    isMigratingZkBroker: false,
    logDirs: [identity.directoryId],
    previousBrokerEpoch: -1n,
  };
  const controllerRegistration = encodeControllerRegistrationRequest(0, {
    controllerId: 2,
    incarnationId,
    zkMigrationReady: false,
    listeners: [{ name: 'CONTROLLER', host: 'localhost', port: 19094, securityProtocol: 0 }],
    features: [],
  });
  const controllerUnregistration = encodeUnregisterControllerRequest(0, { controllerId: 2 });
  const heartbeat = encodeBrokerHeartbeatRequest(2, {
    brokerId: 1,
    brokerEpoch: 1n,
    currentMetadataOffset: 0n,
    wantFence: false,
    wantShutDown: false,
    offlineLogDirs: [],
    cordonedLogDirs: null,
  });
  const quorum = encodeDescribeQuorumRequest(2, { topics: [] });
  const featureUpdate = encodeUpdateFeaturesRequest(2, {
    timeoutMs: 1_000,
    featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 33, upgradeType: 1 }],
    validateOnly: false,
  });
  const producerIds = encodeAllocateProducerIdsRequest({ brokerId: 1, brokerEpoch: 1n });
  const originalLogManager = controller.logManager;
  controller.logManager = undefined;
  try {
    assert.equal(decodeControllerLifecycleResponse(await controller.handleControllerRegistrationRequest(
      0, controllerRegistration, true)).errorCode, 8);
    assert.equal(decodeControllerLifecycleResponse(await controller.handleUnregisterControllerRequest(
      0, controllerUnregistration, true)).errorCode, 8);
    assert.equal(decodeBrokerRegistrationResponse(await controller.handleBrokerRegistrationRequest(
      4, encodeBrokerRegistrationRequest(4, registration), true)).errorCode, 8);
    assert.equal(decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(2, heartbeat, true))
      .errorCode, 8);
    assert.equal(decodeDescribeQuorumResponse(2, controller.handleDescribeQuorumRequest(2, quorum, true))
      .errorCode, 8);
    assert.equal(decodeUpdateFeaturesResponse(2, await controller.handleUpdateFeaturesRequest(2, featureUpdate, true))
      .errorCode, 8);
    assert.equal(decodeAllocateProducerIdsResponse(await controller.handleAllocateProducerIdsRequest(
      0, producerIds, true)).errorCode, 8);
  } finally {
    controller.logManager = originalLogManager;
  }
});

test('Raft controller keeps its quorum state when persistence fails', async (t) => {
  const { root, controller } = await createFixture(t);
  const originalPath = controller.quorumStatePath;
  const originalState = controller.quorumState;
  controller.quorumStatePath = join(root, 'missing-directory', 'quorum-state');
  try {
    await assert.rejects(controller.updateQuorumState((state) => ({ ...state, leaderEpoch: state.leaderEpoch + 1 })),
      /Kafka quorum state .* could not be written/u);
    assert.equal(controller.quorumState, originalState);
  } finally {
    controller.quorumStatePath = originalPath;
  }
});

test('Raft controller rejects unreadable and malformed persisted quorum state', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-raft-controller-state-validation-'));
  const logDirectory = join(root, 'store');
  const identity = await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const statePath = join(logDirectory, '__cluster_metadata-0', 'quorum-state');
  t.after(() => rm(root, { recursive: true, force: true }));

  await mkdir(`${statePath}.tmp`);
  await assert.rejects(KafkaRaftController.open({ logDirectory, identity }), { code: 'EISDIR' });
  await rm(`${statePath}.tmp`, { recursive: true });

  await mkdir(statePath);
  await assert.rejects(KafkaRaftController.open({ logDirectory, identity }), /could not be read/u);
  await rm(statePath, { recursive: true });

  for (const [contents, message] of [
    ['{', /contains invalid JSON/u],
    ['[]', /unsupported format/u],
    ['{}', /invalid election fields/u],
  ]) {
    await writeFile(statePath, contents);
    await assert.rejects(KafkaRaftController.open({ logDirectory, identity }), message);
  }
});

test('Raft controller validates election and rebalance settings before writing state', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-raft-controller-settings-'));
  const logDirectory = join(root, 'store');
  const identity = await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  t.after(() => rm(root, { recursive: true, force: true }));

  for (const [settings, message] of [
    [{ autoLeaderRebalanceEnabled: 'true' }, /preferred leader rebalance settings/u],
    [{ leaderImbalanceCheckIntervalMs: 0 }, /preferred leader rebalance settings/u],
    [{ electionTimeoutMs: 0 }, /controller.quorum.election.timeout.ms/u],
    [{ fetchTimeoutMs: -1 }, /controller.quorum.fetch.timeout.ms/u],
    [{ requestTimeoutMs: 1.5 }, /controller.quorum.request.timeout.ms/u],
  ]) {
    await assert.rejects(KafkaRaftController.open({ logDirectory, identity, ...settings }), message);
  }
  await assert.rejects(readFile(join(logDirectory, '__cluster_metadata-0', 'quorum-state')), { code: 'ENOENT' });
});

test('Raft controller clears its vote and schedules an election when resigning leadership', async (t) => {
  const { controller } = await createFixture(t);

  await controller.resignRemovedLeader();

  assert.equal(controller.quorumState.leaderId, -1);
  assert.equal(controller.quorumState.votedId, -1);
  assert.equal(controller.quorumState.votedDirectoryId, 'AAAAAAAAAAAAAAAAAAAAAA');
  clearTimeout(controller.electionTimer);
  controller.electionTimer = undefined;
});

test('quorum descriptions include only recently seen observers', async (t) => {
  const { controller } = await createFixture(t);
  const body = encodeDescribeQuorumRequest(2, { topics: [
    { name: '__cluster_metadata', partitions: [{ partitionIndex: 0 }] },
  ] });
  const describe = () => decodeDescribeQuorumResponse(2, controller.handleDescribeQuorumRequest(2, body, true))
    .topics[0].partitions[0];
  const state = controller.quorumState;
  const now = Date.now();
  for (const id of [5, 4, 3, 2]) {controller.replicaFetchOffsets.set(id, BigInt(id));}
  controller.replicaLastFetchAt.set(2, now);
  controller.replicaLastFetchAt.set(3, now);
  controller.replicaLastFetchAt.set(4, now - 86_400_000);
  try {
    assert.deepEqual(describe().observers.map(({ replicaId, logEndOffset }) => [replicaId, logEndOffset]),
      [[2, 2n], [3, 3n]]);
    assert.throws(() => controller.handleDescribeQuorumRequest(3, body, true), /not supported/u);
    controller.quorumState = { ...state, leaderId: -1 };
    assert.equal(describe().errorCode, 6);
  } finally {
    controller.quorumState = state;
    for (const id of [2, 3, 4, 5]) {
      controller.replicaFetchOffsets.delete(id);
      controller.replicaLastFetchAt.delete(id);
    }
  }
});

test('Raft controller serves quorum, feature, broker, producer ID, and directory requests', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  assert.equal(controller.isLeader, true);
  assert.equal(controller.hasCurrentMetadataLeader, true);
  assert.equal(controller.leaderEndpoint?.name, 'CONTROLLER');

  const quorumRequest = encodeDescribeQuorumRequest(2, { topics: [
    { name: '__cluster_metadata', partitions: [{ partitionIndex: 0 }] },
    { name: 'orders', partitions: [{ partitionIndex: 0 }] },
  ] });
  const quorum = decodeDescribeQuorumResponse(2,
    controller.handleDescribeQuorumRequest(2, quorumRequest, true));
  assert.equal(quorum.errorCode, 0);
  assert.equal(quorum.topics[0]?.partitions[0]?.leaderId, 1);
  assert.equal(quorum.topics[0]?.partitions[0]?.currentVoters.length, 1);
  assert.equal(quorum.topics[1]?.partitions[0]?.errorCode, 3);
  assert.equal(decodeDescribeQuorumResponse(2,
    controller.handleDescribeQuorumRequest(2, quorumRequest, false)).errorCode, 31);

  const featureUpdate = encodeUpdateFeaturesRequest(2, {
    timeoutMs: 5_000,
    featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 33, upgradeType: 1 }],
    validateOnly: false,
  });
  assert.equal(decodeUpdateFeaturesResponse(2,
    await controller.handleUpdateFeaturesRequest(2, featureUpdate, true)).errorCode, 0);
  const unsupportedFeature = encodeUpdateFeaturesRequest(2, {
    timeoutMs: 5_000,
    featureUpdates: [{ feature: 'unknown.feature', maxVersionLevel: 1, upgradeType: 1 }],
    validateOnly: true,
  });
  assert.equal(decodeUpdateFeaturesResponse(2,
    await controller.handleUpdateFeaturesRequest(2, unsupportedFeature, true)).errorCode, 95);
  const invalidUpgradeType = encodeUpdateFeaturesRequest(2, {
    timeoutMs: 5_000,
    featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 33, upgradeType: 0 }],
    validateOnly: true,
  });
  assert.equal(decodeUpdateFeaturesResponse(2,
    await controller.handleUpdateFeaturesRequest(2, invalidUpgradeType, true)).errorCode, 95);
  const metadataDowngrade = encodeUpdateFeaturesRequest(2, {
    timeoutMs: 5_000,
    featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 32, upgradeType: 2 }],
    validateOnly: true,
  });
  assert.equal(decodeUpdateFeaturesResponse(2,
    await controller.handleUpdateFeaturesRequest(2, metadataDowngrade, true)).errorCode, 95);
  assert.equal(decodeUpdateFeaturesResponse(2,
    await controller.handleUpdateFeaturesRequest(2, featureUpdate, false)).errorCode, 31);

  const controllerRegistration = encodeControllerRegistrationRequest(0, {
    controllerId: 2,
    incarnationId,
    zkMigrationReady: false,
    listeners: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094, securityProtocol: 0 }],
    features: [{ name: 'kraft.version', minSupportedVersion: 1, maxSupportedVersion: 1 }],
  });
  assert.equal(decodeControllerLifecycleResponse(
    await controller.handleControllerRegistrationRequest(0, controllerRegistration, true)).errorCode, 0);
  assert.equal(decodeControllerLifecycleResponse(
    await controller.handleUnregisterControllerRequest(0,
      encodeUnregisterControllerRequest(0, { controllerId: 2 }), true)).errorCode, 0);
  assert.equal(decodeControllerLifecycleResponse(
    await controller.handleUnregisterControllerRequest(0,
      encodeUnregisterControllerRequest(0, { controllerId: 1 }), true)).errorCode, 42);

  const brokerRegistration = {
    brokerId: 1,
    clusterId,
    incarnationId,
    listeners: [{ name: 'PLAINTEXT', host: '127.0.0.1', port: 19092, securityProtocol: 0 }],
    features: kafka44FeatureCapabilities.map(({ name, minSupportedVersion, maxSupportedVersion }) => ({
      name, minSupportedVersion, maxSupportedVersion,
    })),
    rack: null,
    isMigratingZkBroker: false,
    logDirs: [identity.directoryId],
    previousBrokerEpoch: -1n,
  };
  const registration = decodeBrokerRegistrationResponse(await controller.handleBrokerRegistrationRequest(
    4, encodeBrokerRegistrationRequest(4, brokerRegistration), true));
  assert.equal(registration.errorCode, 0);
  assert.ok(registration.brokerEpoch >= 0n);
  const runFeatureUpdate = async (body, authorized = true, apiVersion = 2) => decodeUpdateFeaturesResponse(apiVersion,
    await controller.handleUpdateFeaturesRequest(apiVersion, body, authorized));
  const repeatedFeatureUpdate = encodeUpdateFeaturesRequest(1, {
    timeoutMs: 5_000,
    featureUpdates: [
      { feature: 'metadata.version', maxVersionLevel: 33, upgradeType: 1 },
      { feature: 'metadata.version', maxVersionLevel: 33, upgradeType: 1 },
    ],
    validateOnly: true,
  });
  const repeatedFeatureResult = await runFeatureUpdate(repeatedFeatureUpdate, true, 1);
  assert.deepEqual(repeatedFeatureResult.results.map(({ errorCode }) => errorCode), [0, 0],
    JSON.stringify(repeatedFeatureResult));
  assert.equal((await runFeatureUpdate(encodeUpdateFeaturesRequest(1, {
    timeoutMs: 5_000,
    featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 10_000, upgradeType: 1 }],
    validateOnly: true,
  }), true, 1)).errorCode, 95);
  assert.equal((await runFeatureUpdate(encodeUpdateFeaturesRequest(1, {
    timeoutMs: 5_000,
    featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 33, upgradeType: 4 }],
    validateOnly: true,
  }), true, 1)).errorCode, 95);
  assert.equal((await runFeatureUpdate(encodeUpdateFeaturesRequest(1, {
    timeoutMs: 5_000,
    featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 32, upgradeType: 1 }],
    validateOnly: true,
  }), true, 1)).errorCode, 95);
  const originalGetFinalizedFeatureLevels = logManager.getFinalizedFeatureLevels;
  logManager.getFinalizedFeatureLevels = () => new Map([['metadata.version', 32], ['kraft.version', 1]]);
  try {
    assert.equal((await runFeatureUpdate(encodeUpdateFeaturesRequest(1, {
      timeoutMs: 5_000,
      featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 33, upgradeType: 2 }],
      validateOnly: true,
    }), true, 1)).errorCode, 95);
  } finally {
    logManager.getFinalizedFeatureLevels = originalGetFinalizedFeatureLevels;
  }
  assert.equal((await runFeatureUpdate(encodeUpdateFeaturesRequest(1, {
    timeoutMs: 5_000,
    featureUpdates: [{ feature: 'kraft.version', maxVersionLevel: 2, upgradeType: 1 }],
    validateOnly: true,
  }), true, 1)).errorCode, 95);
  const unchangedKraftVersion = await runFeatureUpdate(encodeUpdateFeaturesRequest(1, {
    timeoutMs: 5_000,
    featureUpdates: [{ feature: 'kraft.version', maxVersionLevel: 1, upgradeType: 1 }],
    validateOnly: true,
  }), true, 1);
  assert.equal(unchangedKraftVersion.errorCode, 0);
  logManager.getFinalizedFeatureLevels = () => new Map([['metadata.version', 32], ['kraft.version', 0]]);
  try {
    const changedKraftVersion = await runFeatureUpdate(encodeUpdateFeaturesRequest(1, {
      timeoutMs: 5_000,
      featureUpdates: [{ feature: 'kraft.version', maxVersionLevel: 1, upgradeType: 1 }],
      validateOnly: true,
    }), true, 1);
    assert.equal(changedKraftVersion.errorCode, 95);
    assert.match(changedKraftVersion.errorMessage ?? '', /kraft.version cannot be downgraded or changed/u);
  } finally {
    logManager.getFinalizedFeatureLevels = originalGetFinalizedFeatureLevels;
  }
  assert.equal((await runFeatureUpdate(new Uint8Array())).errorCode, 42);
  await assert.rejects(controller.handleUpdateFeaturesRequest(3, repeatedFeatureUpdate, true), /version/u);
  const originalGetBrokerRegistrations = logManager.getBrokerRegistrations.bind(logManager);
  logManager.getBrokerRegistrations = () => originalGetBrokerRegistrations().map((broker) => ({
    ...broker,
    features: broker.features.filter(({ name }) => name !== 'metadata.version'),
  }));
  try {
    const brokerUnsupported = await runFeatureUpdate(encodeUpdateFeaturesRequest(1, {
      timeoutMs: 5_000,
      featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 33, upgradeType: 1 }],
      validateOnly: true,
    }), true, 1);
    assert.equal(brokerUnsupported.errorCode, 95);
    assert.match(brokerUnsupported.errorMessage ?? '', /Broker 1 does not support/);
  } finally {
    logManager.getBrokerRegistrations = originalGetBrokerRegistrations;
  }
  const originalAppendFeatureLevelRecords = logManager.appendFeatureLevelRecords;
  try {
    logManager.appendFeatureLevelRecords = async () => { throw new KafkaMetadataCommitTimeoutError('metadata.version'); };
    const featureUpdateV1 = encodeUpdateFeaturesRequest(1, {
      timeoutMs: 5_000,
      featureUpdates: [{ feature: 'metadata.version', maxVersionLevel: 33, upgradeType: 1 }],
      validateOnly: false,
    });
    assert.equal((await runFeatureUpdate(featureUpdateV1, true, 1)).errorCode, 7);
    logManager.appendFeatureLevelRecords = async () => { throw new Error('feature storage unavailable'); };
    const featureStorageFailure = await runFeatureUpdate(featureUpdateV1, true, 1);
    assert.equal(featureStorageFailure.errorCode, 96);
    assert.equal(featureStorageFailure.errorMessage, 'feature storage unavailable');
  } finally {
    logManager.appendFeatureLevelRecords = originalAppendFeatureLevelRecords;
  }
  const heartbeat = decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(2,
    encodeBrokerHeartbeatRequest(2, {
      brokerId: 1,
      brokerEpoch: registration.brokerEpoch,
      currentMetadataOffset: logManager.metadataLogEndOffset,
      wantFence: false,
      wantShutDown: false,
      offlineLogDirs: [],
      cordonedLogDirs: null,
    }), true));
  assert.equal(heartbeat.errorCode, 0);
  assert.equal(heartbeat.isCaughtUp, true);
  assert.equal(heartbeat.isFenced, false);

  const allocation = decodeAllocateProducerIdsResponse(await controller.handleAllocateProducerIdsRequest(
    0, encodeAllocateProducerIdsRequest({ brokerId: 1, brokerEpoch: registration.brokerEpoch }), true));
  assert.equal(allocation.errorCode, 0);
  assert.ok(allocation.producerIdLen > 0);
  assert.equal(decodeAllocateProducerIdsResponse(await controller.handleAllocateProducerIdsRequest(
    0, encodeAllocateProducerIdsRequest({ brokerId: 1, brokerEpoch: registration.brokerEpoch }), false)).errorCode, 31);

  const allocationRequest = encodeAllocateProducerIdsRequest({ brokerId: 1, brokerEpoch: registration.brokerEpoch });
  await assert.rejects(controller.handleAllocateProducerIdsRequest(1, allocationRequest, true),
    /API version 1 is not supported/u);
  assert.equal(decodeAllocateProducerIdsResponse(await controller.handleAllocateProducerIdsRequest(
    0, encodeAllocateProducerIdsRequest({ brokerId: 99, brokerEpoch: 1n }), true)).errorCode, 102);
  assert.equal(decodeAllocateProducerIdsResponse(await controller.handleAllocateProducerIdsRequest(
    0, encodeAllocateProducerIdsRequest({ brokerId: 1, brokerEpoch: registration.brokerEpoch + 1n }), true)).errorCode, 77);

  const originalAllocateProducerIdBlock = logManager.allocateProducerIdBlock;
  try {
    logManager.allocateProducerIdBlock = async () => { throw new KafkaBrokerError(47, 'producer IDs unavailable'); };
    assert.equal(decodeAllocateProducerIdsResponse(await controller.handleAllocateProducerIdsRequest(
      0, allocationRequest, true)).errorCode, 47);
    logManager.allocateProducerIdBlock = async () => { throw new Error('producer ID storage failed'); };
    assert.equal(decodeAllocateProducerIdsResponse(await controller.handleAllocateProducerIdsRequest(
      0, allocationRequest, true)).errorCode, -1);
  } finally {
    logManager.allocateProducerIdBlock = originalAllocateProducerIdBlock;
  }

  const originalQuorumState = controller.quorumState;
  controller.quorumState = { ...controller.quorumState, leaderId: 2 };
  assert.equal(decodeAllocateProducerIdsResponse(await controller.handleAllocateProducerIdsRequest(
    0, allocationRequest, true)).errorCode, 41);
  controller.quorumState = originalQuorumState;
  controller.logManager = undefined;
  assert.equal(decodeAllocateProducerIdsResponse(await controller.handleAllocateProducerIdsRequest(
    0, allocationRequest, true)).errorCode, 8);
  controller.logManager = logManager;

  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  const assignment = decodeAssignReplicasToDirsResponse(0, await controller.handleAssignReplicasToDirsRequest(0,
    encodeAssignReplicasToDirsRequest(0, {
      brokerId: 1,
      brokerEpoch: registration.brokerEpoch,
      directories: [{
        id: identity.directoryId,
        topics: [{ topicId, partitions: [{ partitionIndex: 0 }] }],
      }],
    }), true));
  assert.equal(assignment.errorCode, 0);
  assert.equal(assignment.directories[0]?.topics[0]?.partitions[0]?.errorCode, 0);
  const commitPartitionChanges = logManager.commitPartitionChanges;
  let offlineChanges;
  logManager.commitPartitionChanges = async (changes) => {
    offlineChanges = changes;
    return changes.map(() => ({ status: 'updated' }));
  };
  let offlineAssignment;
  try {
    offlineAssignment = decodeAssignReplicasToDirsResponse(0, await controller.handleAssignReplicasToDirsRequest(0,
      encodeAssignReplicasToDirsRequest(0, {
        brokerId: 1,
        brokerEpoch: registration.brokerEpoch,
        directories: [{ id: incarnationId, topics: [{ topicId, partitions: [{ partitionIndex: 1 }] }] }],
      }), true));
  } finally {
    logManager.commitPartitionChanges = commitPartitionChanges;
  }
  assert.equal(offlineAssignment.directories[0]?.topics[0]?.partitions[0]?.errorCode, 0);
  assert.deepEqual(offlineChanges?.[0]?.isr, []);
  assert.equal(offlineChanges?.[0]?.leader, -1);

  const assignmentErrors = decodeAssignReplicasToDirsResponse(0, await controller.handleAssignReplicasToDirsRequest(
    0, encodeAssignReplicasToDirsRequest(0, {
      brokerId: 1,
      brokerEpoch: registration.brokerEpoch,
      directories: [
        { id: identity.directoryId, topics: [{ topicId, partitions: [{ partitionIndex: 0 }] }] },
        { id: identity.directoryId, topics: [{ topicId, partitions: [
          { partitionIndex: 0 }, { partitionIndex: 90 },
        ] }] },
        { id: identity.directoryId, topics: [{ topicId: incarnationId, partitions: [{ partitionIndex: 0 }] }] },
      ],
    }), true));
  assert.deepEqual(assignmentErrors.directories.map(({ topics }) =>
    topics[0]?.partitions.map(({ errorCode }) => errorCode)), [[42], [42, 3], [100]]);
  const originalGetPartitionRecordBound = logManager.getPartitionRecord.bind(logManager);
  try {
    const current = originalGetPartitionRecordBound(topicId, 0);
    assert.ok(current);
    const request = encodeAssignReplicasToDirsRequest(0, {
      brokerId: 1,
      brokerEpoch: registration.brokerEpoch,
      directories: [{ id: identity.directoryId, topics: [{ topicId, partitions: [{ partitionIndex: 0 }] }] }],
    });
    logManager.getPartitionRecord = (requestedTopicId, partitionIndex) =>
      requestedTopicId === topicId && partitionIndex === 0
        ? { ...current, replicas: [2], directories: [] }
        : originalGetPartitionRecordBound(requestedTopicId, partitionIndex);
    const notReplica = decodeAssignReplicasToDirsResponse(0,
      await controller.handleAssignReplicasToDirsRequest(0, request, true));
    assert.equal(notReplica.directories[0]?.topics[0]?.partitions[0]?.errorCode, 6);

    logManager.getPartitionRecord = (requestedTopicId, partitionIndex) =>
      requestedTopicId === topicId && partitionIndex === 0
        ? { ...current, replicas: [1], directories: [identity.directoryId, incarnationId] }
        : originalGetPartitionRecordBound(requestedTopicId, partitionIndex);
    const mismatchedDirectories = decodeAssignReplicasToDirsResponse(0,
      await controller.handleAssignReplicasToDirsRequest(0, request, true));
    assert.equal(mismatchedDirectories.directories[0]?.topics[0]?.partitions[0]?.errorCode, 42);
  } finally {
    logManager.getPartitionRecord = originalGetPartitionRecordBound;
  }
  assert.equal(decodeAssignReplicasToDirsResponse(0, await controller.handleAssignReplicasToDirsRequest(
    0, encodeAssignReplicasToDirsRequest(0, {
      brokerId: 1,
      brokerEpoch: registration.brokerEpoch,
      directories: [],
    }), false)).errorCode, 31);
  assert.equal(decodeAssignReplicasToDirsResponse(0, await controller.handleAssignReplicasToDirsRequest(
    0, encodeAssignReplicasToDirsRequest(0, {
      brokerId: 1,
      brokerEpoch: registration.brokerEpoch + 1n,
      directories: [],
    }), true)).errorCode, 77);
  assert.equal(decodeAssignReplicasToDirsResponse(0, await controller.handleAssignReplicasToDirsRequest(
    0, encodeAssignReplicasToDirsRequest(0, { brokerId: 99, brokerEpoch: -1n, directories: [] }), true))
    .errorCode, 102);
  const emptyAssignmentRequest = encodeAssignReplicasToDirsRequest(0, {
    brokerId: 1,
    brokerEpoch: registration.brokerEpoch,
    directories: [],
  });
  const originalControllerLogManager = controller.logManager;
  controller.logManager = undefined;
  assert.equal(decodeAssignReplicasToDirsResponse(0,
    await controller.handleAssignReplicasToDirsRequest(0, emptyAssignmentRequest, true)).errorCode, 8);
  controller.logManager = originalControllerLogManager;
  const assignmentQuorumState = controller.quorumState;
  controller.quorumState = { ...assignmentQuorumState, leaderId: 2 };
  assert.equal(decodeAssignReplicasToDirsResponse(0,
    await controller.handleAssignReplicasToDirsRequest(0, emptyAssignmentRequest, true)).errorCode, 41);
  controller.quorumState = assignmentQuorumState;
  const originalGetMetadataVersion = logManager.getFeatureLevel;
  logManager.getFeatureLevel = (feature) => feature === 'metadata.version' ? 0 : originalGetMetadataVersion.call(logManager, feature);
  try {
    assert.equal(decodeAssignReplicasToDirsResponse(0,
      await controller.handleAssignReplicasToDirsRequest(0, emptyAssignmentRequest, true)).errorCode, 35);
  } finally {
    logManager.getFeatureLevel = originalGetMetadataVersion;
  }
  await assert.rejects(controller.handleAssignReplicasToDirsRequest(1, new Uint8Array(), true), /version/u);

  const originalCommitPartitionChanges = logManager.commitPartitionChanges.bind(logManager);
  const assignmentRequest = encodeAssignReplicasToDirsRequest(0, {
    brokerId: 1,
    brokerEpoch: registration.brokerEpoch,
    directories: [{ id: identity.directoryId, topics: [{ topicId, partitions: [
      { partitionIndex: 0 }, { partitionIndex: 1 },
    ] }] }],
  });
  try {
    logManager.commitPartitionChanges = async () => [{ status: 'stale' }, { status: 'timeout' }];
    const staleAndTimedOut = decodeAssignReplicasToDirsResponse(0,
      await controller.handleAssignReplicasToDirsRequest(0, assignmentRequest, true));
    assert.deepEqual(staleAndTimedOut.directories[0]?.topics[0]?.partitions.map(({ errorCode }) => errorCode),
      [108, 7]);
    logManager.commitPartitionChanges = async () => [{ status: 'missing' }, { status: 'updated' }];
    const missingAndUpdated = decodeAssignReplicasToDirsResponse(0,
      await controller.handleAssignReplicasToDirsRequest(0, assignmentRequest, true));
    assert.deepEqual(missingAndUpdated.directories[0]?.topics[0]?.partitions.map(({ errorCode }) => errorCode),
      [3, 0]);
    logManager.commitPartitionChanges = async () => [];
    await assert.rejects(controller.handleAssignReplicasToDirsRequest(0, assignmentRequest, true),
      /result 0 is missing/u);
    logManager.commitPartitionChanges = async () => { throw new KafkaMetadataCommitTimeoutError('orders'); };
    const metadataTimeout = decodeAssignReplicasToDirsResponse(0,
      await controller.handleAssignReplicasToDirsRequest(0, assignmentRequest, true));
    assert.deepEqual(metadataTimeout.directories[0]?.topics[0]?.partitions.map(({ errorCode }) => errorCode),
      [7, 7]);
  } finally {
    logManager.commitPartitionChanges = originalCommitPartitionChanges;
  }

  await logManager.createTopicIfAbsent('offline-directory-orders', 1, 100);
  const offlineTopicId = logManager.getTopicId('offline-directory-orders');
  assert.ok(offlineTopicId);
  const offlineDirectory = decodeAssignReplicasToDirsResponse(0,
    await controller.handleAssignReplicasToDirsRequest(0, encodeAssignReplicasToDirsRequest(0, {
      brokerId: 1,
      brokerEpoch: registration.brokerEpoch,
      directories: [{ id: incarnationId, topics: [{ topicId: offlineTopicId, partitions: [{ partitionIndex: 0 }] }] }],
    }), true));
  assert.equal(offlineDirectory.directories[0]?.topics[0]?.partitions[0]?.errorCode, 0);
  const offlinePartition = logManager.getPartitionRecord(offlineTopicId, 0);
  assert.equal(offlinePartition?.leader, -1);
  assert.deepEqual(offlinePartition?.isr, []);

  const originalGetPartitionRecord = logManager.getPartitionRecord;
  const originalGetBrokerRegistration = logManager.getBrokerRegistration;
  const originalCommitPartitionChangesForOnlineReplica = logManager.commitPartitionChanges;
  const onlineReplicaPartition = {
    ...originalGetPartitionRecord.call(logManager, topicId, 0),
    replicas: [1, 2],
    isr: [1, 2],
    leader: 1,
    directories: [identity.directoryId, 'AAAAAAAAAAAAAAAAAAAAAA'],
  };
  logManager.getPartitionRecord = (requestedTopicId, partitionIndex) =>
    requestedTopicId === topicId && partitionIndex === 0
      ? onlineReplicaPartition
      : originalGetPartitionRecord.call(logManager, requestedTopicId, partitionIndex);
  logManager.getBrokerRegistration = (brokerId) => brokerId === 2
    ? { brokerId: 2, brokerEpoch: 1n, fenced: false, inControlledShutdown: false, logDirs: [incarnationId] }
    : originalGetBrokerRegistration.call(logManager, brokerId);
  logManager.commitPartitionChanges = async (changes) => {
    assert.equal(changes[0]?.leader, 2);
    assert.deepEqual(changes[0]?.isr, [2]);
    return [{ status: 'updated' }];
  };
  try {
    const onlineReplica = decodeAssignReplicasToDirsResponse(0,
      await controller.handleAssignReplicasToDirsRequest(0, encodeAssignReplicasToDirsRequest(0, {
        brokerId: 1,
        brokerEpoch: registration.brokerEpoch,
        directories: [{ id: incarnationId, topics: [{ topicId, partitions: [{ partitionIndex: 0 }] }] }],
      }), true));
    assert.equal(onlineReplica.directories[0]?.topics[0]?.partitions[0]?.errorCode, 0);
  } finally {
    logManager.getPartitionRecord = originalGetPartitionRecord;
    logManager.getBrokerRegistration = originalGetBrokerRegistration;
    logManager.commitPartitionChanges = originalCommitPartitionChangesForOnlineReplica;
  }

  const elections = decodeElectLeadersResponse(2, await controller.handleElectLeadersRequest(2,
    encodeElectLeadersRequest(2, {
      electionType: 0,
      timeoutMs: 1_000,
      topicPartitions: [
        { topic: 'orders', partitions: [0] },
        { topic: 'missing-topic', partitions: [0] },
      ],
    }), true));
  assert.equal(elections.results[0]?.partitions[0]?.errorCode, 84);
  assert.equal(elections.results[1]?.partitions[0]?.errorCode, 3);
  const allElections = decodeElectLeadersResponse(2, await controller.handleElectLeadersRequest(2,
    encodeElectLeadersRequest(2, { electionType: 0, topicPartitions: null, timeoutMs: 1_000 }), true));
  assert.equal(allElections.errorCode, 0);
  assert.deepEqual(allElections.results.find(({ name }) => name === 'orders')?.partitions, []);
  assert.equal(decodeElectLeadersResponse(2, await controller.handleElectLeadersRequest(2,
    encodeElectLeadersRequest(2, { electionType: 0, topicPartitions: [], timeoutMs: 1_000 }), false)).errorCode, 31);

  const reassignments = decodeAlterPartitionReassignmentsResponse(1,
    await controller.handleAlterPartitionReassignmentsRequest(1, encodeAlterPartitionReassignmentsRequest(1, {
      timeoutMs: 1_000,
      allowReplicationFactorChange: false,
      topics: [{ name: 'orders', partitions: [
        { partitionIndex: 0, replicas: [1] },
        { partitionIndex: 0, replicas: [1] },
        { partitionIndex: 1, replicas: null },
        { partitionIndex: 2, replicas: [1] },
      ] }],
    }), true));
  assert.deepEqual(reassignments.responses[0]?.partitions.map(({ errorCode }) => errorCode), [0, 42, 85, 3]);
  const reassignmentList = decodeListPartitionReassignmentsResponse(await controller.handleListPartitionReassignmentsRequest(
    encodeListPartitionReassignmentsRequest({ timeoutMs: 1_000, topics: null }), true));
  assert.deepEqual(reassignmentList.topics, []);

  const addVoter = decodeAddRaftVoterResponse(1, await controller.handleAddRaftVoterRequest(1,
    encodeAddRaftVoterRequest(1, {
      clusterId,
      timeoutMs: 1_000,
      voterId: 1,
      voterDirectoryId: identity.directoryId,
      listeners: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19093 }],
      ackWhenCommitted: true,
    }), true));
  assert.equal(addVoter.errorCode, 126);
  const removeVoterBody = encodeRemoveRaftVoterRequest({
    clusterId,
    voterId: 1,
    voterDirectoryId: identity.directoryId,
  });
  assert.equal(decodeRemoveRaftVoterResponse(await controller.handleRemoveRaftVoterRequest(removeVoterBody, true))
    .errorCode, 127);
  assert.equal(decodeRemoveRaftVoterResponse(await controller.handleRemoveRaftVoterRequest(
    encodeRemoveRaftVoterRequest({ clusterId, voterId: 2, voterDirectoryId: incarnationId }), true)).errorCode, 127);

  const updateVoter = async (overrides = {}) => decodeUpdateRaftVoterResponse(0,
    await controller.handleUpdateRaftVoterRequest(0, encodeUpdateRaftVoterRequest(0, {
      clusterId,
      currentLeaderEpoch: controller.epoch,
      voterId: 1,
      voterDirectoryId: identity.directoryId,
      listeners: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }],
      minSupportedKRaftVersion: 1,
      maxSupportedKRaftVersion: 1,
      ...overrides,
    })));
  assert.equal((await updateVoter({ currentLeaderEpoch: controller.epoch - 1 })).errorCode, 74);
  assert.equal((await updateVoter({ currentLeaderEpoch: controller.epoch + 1 })).errorCode, 75);
  const validUpdateRequest = decodeUpdateRaftVoterRequest(0, encodeUpdateRaftVoterRequest(0, {
    clusterId,
    currentLeaderEpoch: controller.epoch,
    voterId: 1,
    voterDirectoryId: identity.directoryId,
    listeners: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }],
    minSupportedKRaftVersion: 1,
    maxSupportedKRaftVersion: 1,
  }));
  assert.equal((await controller.updateRaftVoter({
    ...validUpdateRequest,
    listeners: [
      { name: 'CONTROLLER', host: '127.0.0.1', port: 19094 },
      { name: 'CONTROLLER', host: '127.0.0.1', port: 19095 },
    ],
  })).errorCode, 42);
  assert.equal((await updateVoter({ voterId: 2 })).errorCode, 127);
  assert.equal((await updateVoter({ clusterId: 'different-cluster' })).errorCode, 104);
  const originalIsLeader = Object.getOwnPropertyDescriptor(controller, 'isLeader');
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  try {
    assert.equal((await updateVoter()).errorCode, 6);
  } finally {
    if (originalIsLeader) {
      Object.defineProperty(controller, 'isLeader', originalIsLeader);
    } else {
      delete controller.isLeader;
    }
  }
  assert.equal((await controller.updateRaftVoter({ ...validUpdateRequest, voterId: -1 })).errorCode, 42);
  assert.equal((await controller.updateRaftVoter({
    ...validUpdateRequest,
    minSupportedKRaftVersion: -1,
  })).errorCode, 42);
  assert.equal((await controller.updateRaftVoter({
    ...validUpdateRequest,
    maxSupportedKRaftVersion: 0,
  })).errorCode, 42);
  assert.equal((await controller.updateRaftVoter({ ...validUpdateRequest, listeners: [] })).errorCode, 42);
  assert.equal((await controller.updateRaftVoter({
    ...validUpdateRequest,
    listeners: [{ name: 'PLAINTEXT', host: '127.0.0.1', port: 19094 }],
  })).errorCode, 42);

  const originalLogManager = controller.logManager;
  controller.logManager = undefined;
  try {
    assert.equal((await controller.updateRaftVoter(validUpdateRequest)).errorCode, 8);
  } finally {
    controller.logManager = originalLogManager;
  }

  const metadataHighWatermarkDescriptor = Object.getOwnPropertyDescriptor(logManager, 'metadataLogHighWatermark');
  Object.defineProperty(logManager, 'metadataLogHighWatermark', {
    configurable: true,
    value: controller.leaderEpochStartOffset,
  });
  try {
    assert.equal((await controller.updateRaftVoter(validUpdateRequest)).errorCode, 7);
  } finally {
    if (metadataHighWatermarkDescriptor) {
      Object.defineProperty(logManager, 'metadataLogHighWatermark', metadataHighWatermarkDescriptor);
    } else {
      delete logManager.metadataLogHighWatermark;
    }
  }

  const voterSetRecordOffsetDescriptor = Object.getOwnPropertyDescriptor(logManager, 'voterSetRecordOffset');
  Object.defineProperty(logManager, 'voterSetRecordOffset', {
    configurable: true,
    value: logManager.metadataLogHighWatermark,
  });
  try {
    assert.equal((await controller.updateRaftVoter(validUpdateRequest)).errorCode, 7);
  } finally {
    if (voterSetRecordOffsetDescriptor) {
      Object.defineProperty(logManager, 'voterSetRecordOffset', voterSetRecordOffsetDescriptor);
    } else {
      delete logManager.voterSetRecordOffset;
    }
  }
  assert.equal((await controller.updateRaftVoter({
    ...validUpdateRequest,
    minSupportedKRaftVersion: 2,
    maxSupportedKRaftVersion: 2,
  })).errorCode, 42);

  const originalFinalizedFeatures = logManager.getFinalizedFeatureLevels;
  const originalLegacyOverrides = new Map(controller.legacyVoterOverrides);
  logManager.getFinalizedFeatureLevels = () => new Map([['kraft.version', 0]]);
  try {
    assert.equal((await updateVoter({ minSupportedKRaftVersion: 0 })).errorCode, 0);
    assert.equal(controller.legacyVoterOverrides.get(1)?.endpoints[0]?.port, 19094);
  } finally {
    logManager.getFinalizedFeatureLevels = originalFinalizedFeatures;
    controller.legacyVoterOverrides = originalLegacyOverrides;
  }
  const previousEndOffset = logManager.metadataLogEndOffset;
  const updatedVoter = await updateVoter();
  assert.equal(updatedVoter.errorCode, 0);
  assert.equal(logManager.metadataLogEndOffset, previousEndOffset + 1n);
  assert.equal(logManager.metadataLogHighWatermark, logManager.metadataLogEndOffset);
  assert.equal(logManager.controllerVoters[0]?.endpoints[0]?.port, 19094);
});

test('Raft controller validates voter readiness and maps commit outcomes', async (t) => {
  const { logManager, controller } = await createFixture(t);
  const request = (overrides = {}) => ({
    timeoutMs: 100,
    voterId: 2,
    voterDirectoryId: 'AwMDAwMDAwMDAwMDAwMDAw',
    listeners: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }],
    ackWhenCommitted: true,
    ...overrides,
  });
  const add = (overrides = {}) => controller.addRaftVoter(request(overrides));
  assert.equal((await add({ timeoutMs: -1 })).errorCode, 42);
  assert.equal((await add({ timeoutMs: 0 })).errorCode, 7);
  assert.equal((await add({ voterId: 1 })).errorCode, 126);
  assert.equal((await add({ listeners: [{ name: 'PLAINTEXT', host: '127.0.0.1', port: 19094 }] })).errorCode, 42);

  const originalPeerVersionRange = KafkaRaftPeerClient.prototype.getSupportedKRaftVersionRange;
  const originalAppendControllerVoterSet = logManager.appendControllerVoterSet;
  const originalWaitForMetadataHighWatermark = logManager.waitForMetadataHighWatermark;
  let rangeOutcome = 'supported';
  let commitOutcome = true;
  let appendedVoters = [];
  KafkaRaftPeerClient.prototype.getSupportedKRaftVersionRange = async () => {
    if (rangeOutcome === 'failure') {
      throw new Error('peer is not ready');
    }
    if (rangeOutcome === 'unsupported') {
      return { minVersion: 2, maxVersion: 2 };
    }
    return { minVersion: 1, maxVersion: 1 };
  };
  logManager.appendControllerVoterSet = async (voters) => {
    appendedVoters = voters;
    return logManager.metadataLogEndOffset + 1n;
  };
  logManager.waitForMetadataHighWatermark = async () => commitOutcome;
  try {
    rangeOutcome = 'failure';
    assert.equal((await add()).errorCode, 7);
    rangeOutcome = 'unsupported';
    assert.equal((await add()).errorCode, 42);
    rangeOutcome = 'supported';
    assert.equal((await add()).errorCode, 7);

    controller.replicaFetchOffsets.set(2, logManager.metadataLogEndOffset - 1n);
    controller.replicaLastFetchAt.set(2, Date.now());
    controller.replicaLastCaughtUpAt.set(2, Date.now());
    assert.equal((await add()).errorCode, 7);
    controller.replicaFetchOffsets.set(2, logManager.metadataLogEndOffset);

    assert.equal((await add({ ackWhenCommitted: false })).errorCode, 0);
    assert.equal(appendedVoters[1]?.nodeId, 2);
    commitOutcome = true;
    assert.equal((await add()).errorCode, 0);
    commitOutcome = false;
    assert.equal((await add()).errorCode, 7);
  } finally {
    KafkaRaftPeerClient.prototype.getSupportedKRaftVersionRange = originalPeerVersionRange;
    logManager.appendControllerVoterSet = originalAppendControllerVoterSet;
    logManager.waitForMetadataHighWatermark = originalWaitForMetadataHighWatermark;
  }
});

test('voter changes wait for a committed metadata leader and an available log', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  const add = () => controller.addRaftVoter({
    timeoutMs: 100, voterId: 2, voterDirectoryId: 'AwMDAwMDAwMDAwMDAwMDAw',
    listeners: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }],
  });
  const remove = () => controller.removeRaftVoter({ voterId: 1, voterDirectoryId: identity.directoryId });
  const startOffset = controller.leaderEpochStartOffset;
  const recordOffset = Object.getOwnPropertyDescriptor(logManager, 'voterSetRecordOffset');
  try {
    controller.logManager = undefined;
    assert.equal((await add()).errorCode, 8);
    assert.equal((await remove()).errorCode, 8);
    controller.logManager = logManager;

    controller.leaderEpochStartOffset = logManager.metadataLogHighWatermark;
    assert.equal((await add()).errorCode, 7);
    assert.equal((await remove()).errorCode, 7);
    controller.leaderEpochStartOffset = startOffset;

    Object.defineProperty(logManager, 'voterSetRecordOffset', {
      configurable: true, value: logManager.metadataLogHighWatermark,
    });
    assert.match((await add()).errorMessage, /previous voter change is still pending/u);
    assert.match((await remove()).errorMessage, /previous voter change is still pending/u);
  } finally {
    controller.logManager = logManager;
    controller.leaderEpochStartOffset = startOffset;
    if (recordOffset) {Object.defineProperty(logManager, 'voterSetRecordOffset', recordOffset);}
    else {delete logManager.voterSetRecordOffset;}
  }
});

test('Raft voter changes persist and commit after the new voter catches up', async (t) => {
  const { logManager, controller } = await createFixture(t);
  const local = controller.currentVoters[0];
  const remote = {
    nodeId: 2,
    directoryId: 'AwMDAwMDAwMDAwMDAwMDAw',
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }],
    minSupportedKRaftVersion: 1,
    maxSupportedKRaftVersion: 1,
  };
  const originalVersionRange = KafkaRaftPeerClient.prototype.getSupportedKRaftVersionRange;
  KafkaRaftPeerClient.prototype.getSupportedKRaftVersionRange = async () => ({ minVersion: 1, maxVersion: 1 });
  try {
    const initialEnd = logManager.metadataLogEndOffset;
    const initialWatermark = logManager.metadataLogHighWatermark;
    controller.recordReplicaFetch(remote.nodeId, initialEnd, logManager);
    const added = await controller.addRaftVoter({
      timeoutMs: 1_000, voterId: remote.nodeId, voterDirectoryId: remote.directoryId,
      listeners: remote.endpoints, ackWhenCommitted: false,
    });
    assert.equal(added.errorCode, 0);
    assert.equal(logManager.metadataLogEndOffset, initialEnd + 1n);
    assert.equal(logManager.metadataLogHighWatermark, initialWatermark);
    assert.deepEqual(controller.currentVoters, [local, remote]);
    assert.equal((await controller.removeRaftVoter({ voterId: remote.nodeId, voterDirectoryId: remote.directoryId })).errorCode, 7);

    controller.recordReplicaFetch(remote.nodeId, logManager.metadataLogEndOffset, logManager, remote.directoryId);
    assert.equal(logManager.metadataLogHighWatermark, logManager.metadataLogEndOffset);
    const removed = await controller.removeRaftVoter({ voterId: remote.nodeId, voterDirectoryId: remote.directoryId });
    assert.equal(removed.errorCode, 0);
    assert.deepEqual(controller.currentVoters, [local]);
    assert.equal(logManager.metadataLogHighWatermark, logManager.metadataLogEndOffset);
    assert.equal(controller.replicaFetchOffsets.has(remote.nodeId), false);
  } finally {
    KafkaRaftPeerClient.prototype.getSupportedKRaftVersionRange = originalVersionRange;
  }
});

test('Raft controller removes voters only after the replacement set commits', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  const localVoter = controller.currentVoters[0];
  assert.ok(localVoter);
  const remoteVoter = {
    nodeId: 2,
    directoryId: 'AwMDAwMDAwMDAwMDAwMDAw',
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }],
    minSupportedKRaftVersion: 1,
    maxSupportedKRaftVersion: 1,
  };
  const currentVotersDescriptor = Object.getOwnPropertyDescriptor(controller, 'currentVoters');
  const currentMetadataLeaderDescriptor = Object.getOwnPropertyDescriptor(controller, 'hasCurrentMetadataLeader');
  const originalAppendControllerVoterSet = logManager.appendControllerVoterSet;
  const originalWaitForMetadataHighWatermark = logManager.waitForMetadataHighWatermark;
  const originalVoterSetRecordOffset = Object.getOwnPropertyDescriptor(logManager, 'voterSetRecordOffset');
  let commitOutcome = true;
  let appendedVoters = [];
  Object.defineProperty(controller, 'currentVoters', {
    configurable: true,
    value: [localVoter, remoteVoter],
  });
  Object.defineProperty(controller, 'hasCurrentMetadataLeader', {
    configurable: true,
    value: true,
  });
  logManager.appendControllerVoterSet = async (voters) => {
    appendedVoters = voters;
    return logManager.metadataLogEndOffset + 1n;
  };
  logManager.waitForMetadataHighWatermark = async () => commitOutcome;
  const eligibleVoterSetRecordOffset = logManager.metadataLogHighWatermark - 1n;
  Object.defineProperty(logManager, 'voterSetRecordOffset', {
    configurable: true,
    value: eligibleVoterSetRecordOffset,
  });
  try {
    assert.equal((await controller.removeRaftVoter({ voterId: 3, voterDirectoryId: remoteVoter.directoryId }))
      .errorCode, 127);

    Object.defineProperty(logManager, 'voterSetRecordOffset', {
      configurable: true,
      value: logManager.metadataLogHighWatermark,
    });
    assert.equal((await controller.removeRaftVoter({ voterId: 2, voterDirectoryId: remoteVoter.directoryId }))
      .errorCode, 7);
    Object.defineProperty(logManager, 'voterSetRecordOffset', {
      configurable: true,
      value: eligibleVoterSetRecordOffset,
    });

    commitOutcome = false;
    assert.equal((await controller.removeRaftVoter({ voterId: 2, voterDirectoryId: remoteVoter.directoryId }))
      .errorCode, 7);
    assert.equal(appendedVoters.length, 1);
    assert.equal(appendedVoters[0]?.nodeId, identity.nodeId);

    commitOutcome = true;
    let resigned = false;
    const originalResign = controller.resignRemovedLeader;
    controller.resignRemovedLeader = async () => {
      resigned = true;
    };
    try {
      assert.equal((await controller.removeRaftVoter({ voterId: 1, voterDirectoryId: identity.directoryId }))
        .errorCode, 0);
      assert.equal(resigned, true);
    } finally {
      controller.resignRemovedLeader = originalResign;
    }

    Object.defineProperty(controller, 'currentVoters', {
      configurable: true,
      value: [localVoter],
    });
    assert.equal((await controller.removeRaftVoter({ voterId: 1, voterDirectoryId: identity.directoryId }))
      .errorCode, 127);
  } finally {
    if (currentVotersDescriptor) {
      Object.defineProperty(controller, 'currentVoters', currentVotersDescriptor);
    } else {
      delete controller.currentVoters;
    }
    if (currentMetadataLeaderDescriptor) {
      Object.defineProperty(controller, 'hasCurrentMetadataLeader', currentMetadataLeaderDescriptor);
    } else {
      delete controller.hasCurrentMetadataLeader;
    }
    logManager.appendControllerVoterSet = originalAppendControllerVoterSet;
    logManager.waitForMetadataHighWatermark = originalWaitForMetadataHighWatermark;
    if (originalVoterSetRecordOffset) {
      Object.defineProperty(logManager, 'voterSetRecordOffset', originalVoterSetRecordOffset);
    } else {
      delete logManager.voterSetRecordOffset;
    }
  }
});

test('Raft controller background failure stops active timers and reports the cause', async (t) => {
  const { controller } = await createFixture(t);
  controller.electionTimer = setTimeout(() => {}, 60_000);
  controller.heartbeatTimer = setTimeout(() => {}, 60_000);
  controller.followerFetchTimer = setTimeout(() => {}, 60_000);
  controller.partitionLeadershipTimer = setTimeout(() => {}, 60_000);
  const originalEmitWarning = process.emitWarning;
  let warning;
  process.emitWarning = (value) => {
    warning = value;
  };
  const cause = new Error('replica fetch failed');
  try {
    controller.failBackgroundTask(cause);
  } finally {
    process.emitWarning = originalEmitWarning;
  }

  assert.equal(controller.stopped, true);
  assert.equal(controller.electionTimer, undefined);
  assert.equal(controller.heartbeatTimer, undefined);
  assert.equal(controller.followerFetchTimer, undefined);
  assert.equal(controller.partitionLeadershipTimer, undefined);
  assert.equal(warning?.message, 'Kafka Raft controller background task failed');
  assert.equal(warning?.cause, cause);
});

test('Raft controller election timeout refreshes leaders and discovers or elects as needed', async (t) => {
  const { controller } = await createFixture(t);
  const originalScheduleElectionTimeout = controller.scheduleElectionTimeout;
  const originalDiscoverLeader = controller.discoverLeader;
  const originalRunElection = controller.runElection;
  const scheduledDelays = [];
  let discoveries = 0;
  let elections = 0;
  controller.scheduleElectionTimeout = (delayMs) => scheduledDelays.push(delayMs);
  controller.discoverLeader = async () => {
    discoveries += 1;
    return false;
  };
  controller.runElection = async () => {
    elections += 1;
  };
  try {
    controller.quorumState = { ...controller.quorumState, leaderId: 2 };
    controller.lastLeaderContactAt = Date.now();
    await controller.onElectionTimeout();
    assert.equal(scheduledDelays.length, 1);

    controller.quorumState = { ...controller.quorumState, leaderId: -1 };
    Object.defineProperty(controller, 'localIsVoter', { value: false, configurable: true });
    await controller.onElectionTimeout();
    assert.equal(discoveries, 1);
    assert.equal(scheduledDelays.length, 2);
    delete controller.localIsVoter;

    controller.lastLeaderContactAt = 0;
    await controller.onElectionTimeout();
    assert.equal(elections, 1);
    assert.equal(scheduledDelays.length, 3);
  } finally {
    controller.scheduleElectionTimeout = originalScheduleElectionTimeout;
    controller.discoverLeader = originalDiscoverLeader;
    controller.runElection = originalRunElection;
  }
});

test('Raft controller election returns cleanly when preconditions or quorum votes fail', async (t) => {
  const { controller } = await createFixture(t);
  const originalRequestVotes = controller.requestVotes;
  const originalUpdateQuorumState = controller.updateQuorumState;
  const originalLogManager = controller.logManager;
  const initialEpoch = controller.epoch;

  controller.electionInProgress = true;
  await controller.runElection();
  assert.equal(controller.electionInProgress, true);
  controller.electionInProgress = false;

  controller.closing = true;
  await controller.runElection();
  controller.closing = false;

  controller.stopped = true;
  await controller.runElection();
  controller.stopped = false;

  controller.logManager = undefined;
  await controller.runElection();
  controller.logManager = originalLogManager;

  Object.defineProperty(controller, 'localIsVoter', { configurable: true, value: false });
  await controller.runElection();
  delete controller.localIsVoter;

  try {
    controller.requestVotes = async () => [];
    await controller.runElection();
    assert.equal(controller.electionInProgress, false);

    controller.lastLeaderContactAt = 0;
    let voteRound = 0;
    controller.requestVotes = async () => {
      voteRound += 1;
      return voteRound === 1 ? [{ nodeId: 1 }] : [];
    };
    controller.updateQuorumState = async (update) => {
      controller.quorumState = update(controller.quorumState);
    };
    await controller.runElection();
    assert.equal(controller.epoch, initialEpoch + 1);
    assert.equal(controller.isLeader, false);
    assert.equal(controller.electionInProgress, false);
  } finally {
    controller.requestVotes = originalRequestVotes;
    controller.updateQuorumState = originalUpdateQuorumState;
  }
});

test('queued partition changes cannot write under a later controller epoch', async (t) => {
  const { controller, logManager } = await createFixture(t);
  const topicId = logManager.getTopicId('orders');
  const current = logManager.getPartitionRecord(topicId, 0);
  const before = logManager.metadataLogEndOffset;
  const queue = Promise.withResolvers();
  logManager.topicCreationTail = queue.promise;
  const request = {
    topicId, partitionId: 0, expectedLeaderEpoch: current.leaderEpoch,
    expectedPartitionEpoch: current.partitionEpoch, leaderRecoveryState: 1,
  };
  const waiting = logManager.commitPartitionChange(request);
  try {
    await controller.updateQuorumState((state) => ({ ...state, leaderId: 2, leaderEpoch: state.leaderEpoch + 1 }));
  } finally {
    queue.resolve();
  }
  assert.equal((await waiting).status, 'stale');
  assert.equal((await logManager.commitPartitionChange(request)).status, 'stale');
  assert.equal(logManager.metadataLogEndOffset, before);
  assert.deepEqual(logManager.getPartitionRecord(topicId, 0), current);
});

test('a newly elected leader discards pending follower appends and truncation', async (t) => {
  const { identity, controller, logManager } = await createFixture(t);
  const before = logManager.metadataLogEndOffset;
  const { records } = await logManager.fetchMetadataLog(0n, 1_000_000);
  t.mock.method(logManager, 'isLocalSingleVoter', () => false);
  await controller.updateQuorumState((state) => ({ ...state, leaderId: 2, leaderEpoch: state.leaderEpoch + 1 }));
  const leader = { currentLeaderId: 2, currentLeaderEpoch: controller.epoch, highWatermark: before };
  const queue = Promise.withResolvers();
  logManager.topicCreationTail = queue.promise;
  const fetch = (fields) => controller.applyLeaderMetadataFetch(
    { ...leader, ...fields }, logManager, 2, identity.controllerEndpoint,
  );
  const pending = Promise.all([fetch({ records }), fetch({
    divergingEpoch: { epoch: logManager.metadataLogLastFetchedEpoch, endOffset: before },
  })]);
  try {
    await controller.updateQuorumState((state) => ({ ...state, leaderId: 1, leaderEpoch: state.leaderEpoch + 1 }));
    await logManager.appendLeaderChangeRecord({
      leaderId: 1, voters: [{ nodeId: 1 }], grantingVoters: [1], epoch: controller.epoch,
    });
  } finally {
    queue.resolve();
  }
  await pending;
  assert.equal(logManager.metadataLogEndOffset, before + 1n);
  assert.equal(logManager.metadataLogLastFetchedEpoch, controller.epoch);
  assert.equal(logManager.metadataLogHighWatermark, before);
});

test('a divergent metadata fetch truncates the local epoch before advancing the high watermark', async (t) => {
  const { identity, controller, logManager } = await createFixture(t);
  const committed = logManager.metadataLogHighWatermark;
  t.mock.method(logManager, 'isLocalSingleVoter', () => false);
  const append = (epoch) => logManager.appendLeaderChangeRecord({
    leaderId: 1, voters: [{ nodeId: 1 }], grantingVoters: [1], epoch,
  });
  const sharedEpoch = controller.epoch + 1;
  const sharedEnd = await append(sharedEpoch);
  const divergentEnd = await append(sharedEpoch + 1);
  assert.ok(committed < sharedEnd && sharedEnd < divergentEnd);
  const leader = { currentLeaderId: 2, currentLeaderEpoch: sharedEpoch + 2, highWatermark: divergentEnd };
  controller.quorumState = { ...controller.quorumState, leaderId: 2, leaderEpoch: leader.currentLeaderEpoch };
  await controller.applyLeaderMetadataFetch({
    ...leader, divergingEpoch: { epoch: sharedEpoch, endOffset: divergentEnd },
  }, logManager, 2, identity.controllerEndpoint);
  assert.equal(logManager.metadataLogEndOffset, sharedEnd);
  assert.equal(logManager.metadataLogLastFetchedEpoch, sharedEpoch);
  assert.equal(logManager.metadataLogHighWatermark, committed);
  await controller.applyLeaderMetadataFetch(leader, logManager, 2, identity.controllerEndpoint);
  assert.equal(logManager.metadataLogHighWatermark, sharedEnd);
});

test('Raft preserves committed metadata and bounds election epochs', async (t) => {
  const { identity, controller, logManager } = await createFixture(t);
  const highWatermark = logManager.metadataLogHighWatermark;
  assert.ok(highWatermark > 0n);
  const endOffset = logManager.metadataLogEndOffset;
  await assert.rejects(controller.applyLeaderMetadataFetch({
    divergingEpoch: { epoch: controller.epoch, endOffset: highWatermark - 1n },
  }, logManager, 2, identity.controllerEndpoint), /below the follower high watermark/u);
  assert.equal(logManager.metadataLogEndOffset, endOffset);

  await assert.rejects(controller.requestVotes(logManager.metadataLogLastFetchedEpoch, false),
    /candidate log epoch must be less/u);
  const state = controller.quorumState;
  const requestVotes = controller.requestVotes;
  try {
    controller.quorumState = { ...state, leaderEpoch: 0x7fff_ffff };
    controller.requestVotes = async () => [identity.nodeId];
    await assert.rejects(controller.runElection(), /leader epoch reached INT32_MAX/u);
    assert.equal(controller.electionInProgress, false);
  } finally {
    controller.quorumState = state;
    controller.requestVotes = requestVotes;
  }
});

test('Raft controller handles missing voter endpoints and unavailable discovery peers', async (t) => {
  const { identity, controller } = await createFixture(t);
  const localVoter = controller.currentVoters.find(({ nodeId }) => nodeId === identity.nodeId);
  assert.ok(localVoter);
  const remoteVoter = {
    nodeId: 2,
    directoryId: incarnationId,
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19902 }],
    minSupportedKRaftVersion: 0,
    maxSupportedKRaftVersion: 1,
  };
  const currentVotersDescriptor = Object.getOwnPropertyDescriptor(controller, 'currentVoters');
  const originalLogManager = controller.logManager;
  const originalDescribeQuorum = KafkaRaftPeerClient.prototype.describeMetadataQuorum;
  const originalRequestVote = KafkaRaftPeerClient.prototype.requestVote;
  KafkaRaftPeerClient.prototype.describeMetadataQuorum = async () => {
    throw new Error('voter unavailable');
  };
  KafkaRaftPeerClient.prototype.requestVote = async () => {
    throw new Error('vote request failed');
  };

  try {
    Object.defineProperty(controller, 'currentVoters', {
      configurable: true,
      value: [localVoter, remoteVoter],
    });
    assert.equal(await controller.discoverLeader(), false);
    assert.deepEqual(await controller.requestVotes(controller.epoch + 1, true), [identity.nodeId]);

    Object.defineProperty(controller, 'currentVoters', {
      configurable: true,
      value: [localVoter, { ...remoteVoter, endpoints: [] }],
    });
    assert.deepEqual(await controller.requestVotes(controller.epoch + 1, true), [identity.nodeId]);

    controller.logManager = undefined;
    assert.deepEqual(await controller.requestVotes(controller.epoch + 1, true), []);
    assert.equal(await controller.discoverLeader(), false);
    controller.logManager = originalLogManager;

    Object.defineProperty(controller, 'currentVoters', {
      configurable: true,
      value: [remoteVoter],
    });
    await controller.sendBeginQuorumEpochRequests();
    await controller.sendEndQuorumEpochRequests();

    Object.defineProperty(controller, 'currentVoters', {
      configurable: true,
      value: [localVoter],
    });
    await controller.onElectionTimeout();
    controller.beginPartitionLeadershipChecks();
    assert.equal(controller.isReplicaContactFresh(identity.nodeId), controller.hasCurrentMetadataLeader);
    assert.equal(controller.preferredCandidateDelay([]) > 0, true);
    assert.equal(controller.preferredCandidateDelay([{
      candidateId: identity.nodeId,
      candidateDirectoryId: identity.directoryId,
    }]), 0);
    assert.equal(controller.preferredCandidateDelay([
      { candidateId: remoteVoter.nodeId, candidateDirectoryId: remoteVoter.directoryId },
      { candidateId: identity.nodeId, candidateDirectoryId: identity.directoryId },
    ]) > 0, true);
  } finally {
    controller.logManager = originalLogManager;
    KafkaRaftPeerClient.prototype.describeMetadataQuorum = originalDescribeQuorum;
    KafkaRaftPeerClient.prototype.requestVote = originalRequestVote;
    if (currentVotersDescriptor) {
      Object.defineProperty(controller, 'currentVoters', currentVotersDescriptor);
    } else {
      delete controller.currentVoters;
    }
  }
});

test('ElectLeaders validates requests and maps partition commit outcomes', async (t) => {
  const { logManager, controller } = await createFixture(t);
  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);

  const request = (overrides = {}) => encodeElectLeadersRequest(1, {
    electionType: 0,
    timeoutMs: 1_000,
    topicPartitions: [{ topic: 'orders', partitions: [0] }],
    ...overrides,
  });
  const decode = async (body, authorized = true) => decodeElectLeadersResponse(1,
    await controller.handleElectLeadersRequest(1, body, authorized));

  assert.equal((await decode(request(), false)).errorCode, 31);
  assert.equal((await decode(request({ electionType: 2 }))).errorCode, 42);
  assert.equal((await decode(request({ timeoutMs: -1 }))).errorCode, 42);
  assert.deepEqual((await decode(request({ topicPartitions: [{ topic: 'orders', partitions: [0, 0] }] })))
    .results[0]?.partitions.map(({ errorCode }) => errorCode), [84, 42]);
  assert.equal((await decode(request({ topicPartitions: [{ topic: 'orders', partitions: [99] }] })))
    .results[0]?.partitions[0]?.errorCode, 3);

  const originalGetPartitionRecord = logManager.getPartitionRecord;
  const originalGetBrokerRegistration = logManager.getBrokerRegistration;
  const originalCommitPartitionChanges = logManager.commitPartitionChanges;
  let commitStatuses = [];
  let omitCommitResults = false;
  logManager.getPartitionRecord = (_id, partitionId) => ({
    type: 'partition',
    partitionId,
    topicId,
    replicas: [1, 2],
    isr: [1],
    removingReplicas: [],
    addingReplicas: [],
    leader: 2,
    leaderRecoveryState: 0,
    leaderEpoch: 1,
    partitionEpoch: 1,
    directories: [],
    eligibleLeaderReplicas: null,
    lastKnownElr: null,
  });
  logManager.getBrokerRegistration = (brokerId) => brokerId === 1
    ? { brokerId, fenced: false, inControlledShutdown: false }
    : originalGetBrokerRegistration.call(logManager, brokerId);
  logManager.commitPartitionChanges = async (changes, options) => {
    if (omitCommitResults) {
      return [];
    }
    assert.equal(options?.timeoutMs, 1_000);
    assert.equal(changes.length, commitStatuses.length);
    return commitStatuses.map((status) => ({ status }));
  };
  try {
    commitStatuses = ['updated', 'stale', 'timeout', 'missing'];
    const outcomes = await decode(request({ topicPartitions: [{ topic: 'orders', partitions: [0, 1, 2, 3] }] }));
    assert.deepEqual(outcomes.results[0]?.partitions.map(({ errorCode, errorMessage }) => [errorCode, errorMessage]), [
      [0, null],
      [108, 'A new leader was elected before this election completed.'],
      [7, 'The leader election timed out.'],
      [3, 'The topic partition no longer exists.'],
    ]);

    logManager.getPartitionRecord = (_id, partitionId) => ({
      type: 'partition',
      partitionId,
      topicId,
      replicas: [2, 1],
      isr: [1],
      removingReplicas: [],
      addingReplicas: [],
      leader: 1,
      leaderRecoveryState: 0,
      leaderEpoch: 1,
      partitionEpoch: 1,
      directories: [],
      eligibleLeaderReplicas: null,
      lastKnownElr: null,
    });
    commitStatuses = [];
    assert.equal((await decode(request())).results[0]?.partitions[0]?.errorCode, 80);

    logManager.getPartitionRecord = (_id, partitionId) => ({
      type: 'partition',
      partitionId,
      topicId,
      replicas: [1, 2],
      isr: [1],
      removingReplicas: [],
      addingReplicas: [],
      leader: 2,
      leaderRecoveryState: 0,
      leaderEpoch: 1,
      partitionEpoch: 1,
      directories: [],
      eligibleLeaderReplicas: null,
      lastKnownElr: null,
    });
    omitCommitResults = true;
    await assert.rejects(decode(request()), /did not return a commit result/u);
    omitCommitResults = false;

    logManager.getPartitionRecord = (_id, partitionId) => ({
      type: 'partition',
      partitionId,
      topicId,
      replicas: [1, 2],
      isr: [],
      removingReplicas: [],
      addingReplicas: [],
      leader: -1,
      leaderRecoveryState: 0,
      leaderEpoch: 1,
      partitionEpoch: 1,
      directories: [],
      eligibleLeaderReplicas: null,
      lastKnownElr: null,
    });
    commitStatuses = ['updated'];
    const unclean = await decode(request({ electionType: 1 }));
    assert.equal(unclean.results[0]?.partitions[0]?.errorCode, 0);
    assert.equal(unclean.results[0]?.partitions[0]?.errorMessage, null);

    logManager.getPartitionRecord = (_id, partitionId) => ({
      type: 'partition',
      partitionId,
      topicId,
      replicas: [1, 2],
      isr: [1],
      removingReplicas: [],
      addingReplicas: [],
      leader: 1,
      leaderRecoveryState: 0,
      leaderEpoch: 1,
      partitionEpoch: 1,
      directories: [],
      eligibleLeaderReplicas: null,
      lastKnownElr: null,
    });
    assert.equal((await decode(request({ electionType: 1 }))).results[0]?.partitions[0]?.errorCode, 84);

    logManager.getPartitionRecord = (_id, partitionId) => ({
      type: 'partition',
      partitionId,
      topicId,
      replicas: [1, 2],
      isr: [1],
      removingReplicas: [],
      addingReplicas: [],
      leader: -1,
      leaderRecoveryState: 0,
      leaderEpoch: 1,
      partitionEpoch: 1,
      directories: [],
      eligibleLeaderReplicas: null,
      lastKnownElr: null,
    });
    commitStatuses = ['updated'];
    assert.equal((await decode(request({ electionType: 1 }))).results[0]?.partitions[0]?.errorCode, 0);

    logManager.getPartitionRecord = (_id, partitionId) => ({
      type: 'partition',
      partitionId,
      topicId,
      replicas: [2],
      isr: [],
      removingReplicas: [],
      addingReplicas: [],
      leader: -1,
      leaderRecoveryState: 0,
      leaderEpoch: 1,
      partitionEpoch: 1,
      directories: [],
      eligibleLeaderReplicas: null,
      lastKnownElr: null,
    });
    const unavailable = await decode(request({ electionType: 1 }));
    assert.equal(unavailable.results[0]?.partitions[0]?.errorCode, 83);
  } finally {
    logManager.getPartitionRecord = originalGetPartitionRecord;
    logManager.getBrokerRegistration = originalGetBrokerRegistration;
    logManager.commitPartitionChanges = originalCommitPartitionChanges;
  }
});

test('Raft controller maps AlterPartition commit outcomes to partition responses', async (t) => {
  const { logManager, controller } = await createFixture(t);
  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  const originalGetBrokerRegistration = logManager.getBrokerRegistration;
  const originalGetPartitionRecord = logManager.getPartitionRecord;
  const originalCommitPartitionChange = logManager.commitPartitionChange;
  const originalIsReplicaMetadataActive = controller.isReplicaMetadataActive;
  const record = (partitionId) => ({
    type: 'partition',
    topicId,
    partitionId,
    replicas: [1, 2],
    isr: [1],
    addingReplicas: [],
    removingReplicas: [],
    leader: 1,
    leaderRecoveryState: 0,
    leaderEpoch: 1,
    partitionEpoch: 1,
    directories: [],
    eligibleLeaderReplicas: null,
    lastKnownElr: null,
  });
  const statuses = ['updated', 'stale', 'timeout', 'missing'];
  let commitIndex = 0;
  logManager.getBrokerRegistration = () => ({ brokerEpoch: 5n });
  logManager.getPartitionRecord = (_id, partitionId) => partitionId < statuses.length ? record(partitionId) : undefined;
  logManager.commitPartitionChange = async (change) => {
    const status = statuses[commitIndex++];
    return status === 'missing' ? { status } : { status, record: record(change.partitionId) };
  };
  controller.isReplicaMetadataActive = () => true;

  try {
    const response = decodeAlterPartitionResponseV2(await controller.handleAlterPartitionRequestV2({
      brokerId: 1,
      brokerEpoch: 5n,
      topics: [{
        topicId,
        partitions: statuses.map((_status, partitionIndex) => ({
          partitionIndex,
          leaderEpoch: 1,
          partitionEpoch: 1,
          leaderRecoveryState: 0,
          newIsr: [1, 2],
        })),
      }],
    }));
    assert.deepEqual(response.topics[0]?.partitions.map(({ errorCode, leaderId, leaderEpoch }) => [
      errorCode, leaderId, leaderEpoch,
    ]), [
      [0, 1, 1],
      [108, 1, 1],
      [7, 1, 1],
      [100, -1, -1],
    ]);
  } finally {
    logManager.getBrokerRegistration = originalGetBrokerRegistration;
    logManager.getPartitionRecord = originalGetPartitionRecord;
    logManager.commitPartitionChange = originalCommitPartitionChange;
    controller.isReplicaMetadataActive = originalIsReplicaMetadataActive;
  }
});

test('AlterPartition rejects a batch queued before the controller was re-elected', async (t) => {
  const { logManager, controller } = await createFixture(t);
  const topicId = logManager.getTopicId('orders');
  const current = logManager.getPartitionRecord(topicId, 0);
  t.mock.method(logManager, 'getBrokerRegistration', () => ({ brokerEpoch: 5n }));
  t.mock.method(logManager, 'getPartitionRecord', () => ({ ...current, replicas: [1, 2], isr: [1], leader: 1 }));
  const commit = t.mock.method(logManager, 'commitPartitionChange', async () => ({ status: 'updated', record: current }));
  const pending = controller.handleAlterPartitionRequestV2({
    brokerId: 1, brokerEpoch: 5n,
    topics: [{
      topicId, partitions: [{
        partitionIndex: 0, leaderEpoch: current.leaderEpoch, partitionEpoch: current.partitionEpoch,
        leaderRecoveryState: 0, newIsr: [1, 2],
      }],
    }],
  });
  assert.equal(controller.pendingAlterPartitionCommits.length, 1);
  controller.quorumState = { ...controller.quorumState, leaderEpoch: controller.epoch + 1 };
  assert.equal(decodeAlterPartitionResponseV2(await pending).errorCode, 41);
  assert.equal(commit.mock.callCount(), 0);
});

test('Raft controller batches concurrent AlterPartition commits', async (t) => {
  const { logManager, controller } = await createFixture(t);
  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  const originalGetBrokerRegistration = logManager.getBrokerRegistration;
  const originalGetPartitionRecord = logManager.getPartitionRecord;
  const originalCommitPartitionChange = logManager.commitPartitionChange;
  const originalCommitPartitionChanges = logManager.commitPartitionChanges;
  const originalIsReplicaMetadataActive = controller.isReplicaMetadataActive;
  const records = new Map([0, 1].map((partitionIndex) => {
    const current = originalGetPartitionRecord.call(logManager, topicId, partitionIndex);
    assert.ok(current);
    return [partitionIndex, { ...current, replicas: [1, 2], isr: [1], leader: 1 }];
  }));
  const batches = [];
  let singleCommitCount = 0;
  logManager.getBrokerRegistration = (brokerId) => brokerId === 1 || brokerId === 2 ? { brokerEpoch: 5n } : undefined;
  logManager.getPartitionRecord = (requestedTopicId, partitionIndex) =>
    requestedTopicId === topicId ? records.get(partitionIndex) : undefined;
  logManager.commitPartitionChange = async () => {
    singleCommitCount += 1;
    return { status: 'updated' };
  };
  logManager.commitPartitionChanges = async (requests) => {
    batches.push(requests);
    return requests.map((request) => ({
      status: 'updated',
      record: { ...records.get(request.partitionId), isr: request.isr },
    }));
  };
  controller.isReplicaMetadataActive = () => true;

  try {
    const responses = await Promise.all([0, 1].map((partitionIndex) => {
      const current = records.get(partitionIndex);
      assert.ok(current);
      return controller.handleAlterPartitionRequestV2({
        brokerId: 1,
        brokerEpoch: 5n,
        topics: [{
          topicId,
          partitions: [{
            partitionIndex,
            leaderEpoch: current.leaderEpoch,
            partitionEpoch: current.partitionEpoch,
            leaderRecoveryState: 0,
            newIsr: [1, 2],
          }],
        }],
      });
    }));
    assert.deepEqual(responses.map((response) => decodeAlterPartitionResponseV2(response).topics[0]?.partitions[0]?.errorCode), [0, 0]);
    assert.equal(batches.length, 1);
    assert.deepEqual(batches[0]?.map(({ partitionId }) => partitionId), [0, 1]);
    assert.equal(singleCommitCount, 0);
  } finally {
    logManager.getBrokerRegistration = originalGetBrokerRegistration;
    logManager.getPartitionRecord = originalGetPartitionRecord;
    logManager.commitPartitionChange = originalCommitPartitionChange;
    logManager.commitPartitionChanges = originalCommitPartitionChanges;
    controller.isReplicaMetadataActive = originalIsReplicaMetadataActive;
  }
});

test('Raft controller validates AlterPartition leaders, epochs, ISR, and reassignment completion', async (t) => {
  const { logManager, controller } = await createFixture(t);
  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  const originalGetBrokerRegistration = logManager.getBrokerRegistration;
  const originalGetPartitionRecord = logManager.getPartitionRecord;
  const originalCommitPartitionChange = logManager.commitPartitionChange;
  const originalIsReplicaMetadataActive = controller.isReplicaMetadataActive;
  const originalControllerLogManager = controller.logManager;
  const base = logManager.getPartitionRecord(topicId, 0);
  assert.ok(base);
  const records = new Map([
    [0, base],
    [1, { ...base, leader: 2, isr: [2] }],
    [2, base],
    [3, base],
    [4, base],
    [5, base],
    [6, { ...base, replicas: [1, 2], addingReplicas: [2], removingReplicas: [1] }],
    [7, { ...base, replicas: [1, 2], isr: [1, 2] }],
    [8, base],
    [9, { ...base, replicas: [1, 3] }],
    [10, base],
    [11, { ...base, replicas: [1, 2] }],
    [12, { ...base, replicas: [1, 2, 3], removingReplicas: [3] }],
    [13, { ...base, replicas: [1, 4] }],
    [14, { ...base, replicas: [1, 5] }],
    [15, { ...base, leaderRecoveryState: 1 }],
    [16, { ...base, leaderRecoveryState: 1, replicas: [1, 2] }],
    [17, base],
    [18, { ...base, replicas: [1, 2], isr: [1, 2] }],
  ]);
  const committedChanges = [];
  logManager.getBrokerRegistration = (brokerId) => brokerId === 5 ? undefined : ({
    brokerEpoch: 5n,
    fenced: brokerId === 3,
    inControlledShutdown: brokerId === 4,
  });
  logManager.getPartitionRecord = (_requestedTopicId, partitionIndex) => records.get(partitionIndex);
  logManager.commitPartitionChange = async (change) => {
    committedChanges.push(change);
    return { status: 'updated', record: records.get(change.partitionId) };
  };
  controller.isReplicaMetadataActive = () => false;
  const partition = (partitionIndex, overrides = {}) => ({
    partitionIndex,
    leaderEpoch: base.leaderEpoch,
    partitionEpoch: base.partitionEpoch,
    leaderRecoveryState: base.leaderRecoveryState,
    newIsr: [1],
    ...overrides,
  });

  try {
    const response = decodeAlterPartitionResponseV2(await controller.handleAlterPartitionRequestV2({
      brokerId: 1,
      brokerEpoch: 5n,
      topics: [{
        topicId,
        partitions: [
          partition(0),
          partition(99),
          partition(1),
          partition(2, { leaderEpoch: base.leaderEpoch - 1 }),
          partition(3, { partitionEpoch: base.partitionEpoch - 1 }),
          partition(4, { newIsr: [] }),
          partition(5, { newIsr: [1, 1] }),
          partition(6, { newIsr: [1, 2] }),
          partition(7, { newIsr: [1, 2] }),
          partition(8, { leaderRecoveryState: 1 }),
          partition(9, { newIsr: [1, 3] }),
          partition(10, { newIsr: [2] }),
          partition(11, { newIsr: [1, 2] }),
          partition(0),
          partition(13, { newIsr: [1, 4] }),
          partition(14, { newIsr: [1, 5] }),
        ],
      }],
    }));
    assert.deepEqual(response.topics[0]?.partitions.map(({ errorCode }) => errorCode), [
      0, 100, 6, 74, 108, 107, 107, 108, 0, 42, 107, 107, 0, 42, 107, 107,
    ]);
    assert.deepEqual(committedChanges.map(({ partitionId, replicas, isr, leader }) => ({
      partitionId,
      replicas,
      isr,
      leader,
    })), [
      { partitionId: 6, replicas: [2], isr: [2], leader: 2 },
      { partitionId: 11, replicas: undefined, isr: [1, 2], leader: undefined },
    ]);

    const incompleteCompletions = decodeAlterPartitionResponseV2(await controller.handleAlterPartitionRequestV2({
      brokerId: 1,
      brokerEpoch: 5n,
      topics: [{
        topicId,
        partitions: [
          partition(6, { newIsr: [1] }),
          partition(12, { newIsr: [1] }),
        ],
      }],
    }));
    assert.deepEqual(incompleteCompletions.topics[0]?.partitions.map(({ errorCode }) => errorCode), [0, 0]);

    const recovery = decodeAlterPartitionResponseV2(await controller.handleAlterPartitionRequestV2({
      brokerId: 1,
      brokerEpoch: 5n,
      topics: [{ topicId, partitions: [
        partition(15, { leaderRecoveryState: 0 }),
        partition(16, { leaderRecoveryState: 1, newIsr: [1, 2] }),
        partition(17, { leaderRecoveryState: 2 }),
      ] }],
    }));
    assert.deepEqual(recovery.topics[0]?.partitions.map(({ errorCode }) => errorCode), [0, 42, 42]);
    assert.equal(committedChanges.at(-1)?.partitionId, 15);
    assert.equal(committedChanges.at(-1)?.leaderRecoveryState, 0);
    const changeCount = committedChanges.length;
    const reordered = decodeAlterPartitionResponseV2(await controller.handleAlterPartitionRequestV2({
      brokerId: 1,
      brokerEpoch: 5n,
      topics: [{ topicId, partitions: [partition(18, { newIsr: [2, 1] })] }],
    }));
    assert.equal(reordered.topics[0]?.partitions[0]?.errorCode, 0);
    assert.equal(committedChanges.length, changeCount);

    controller.logManager = undefined;
    assert.equal(decodeAlterPartitionResponseV2(await controller.handleAlterPartitionRequestV2({
      brokerId: 1,
      brokerEpoch: 5n,
      topics: [],
    })).errorCode, 41);
    controller.logManager = logManager;
    logManager.getBrokerRegistration = () => undefined;
    assert.equal(decodeAlterPartitionResponseV2(await controller.handleAlterPartitionRequestV2({
      brokerId: 1,
      brokerEpoch: 5n,
      topics: [],
    })).errorCode, 77);
  } finally {
    controller.logManager = originalControllerLogManager;
    logManager.getBrokerRegistration = originalGetBrokerRegistration;
    logManager.getPartitionRecord = originalGetPartitionRecord;
    logManager.commitPartitionChange = originalCommitPartitionChange;
    controller.isReplicaMetadataActive = originalIsReplicaMetadataActive;
  }
});

test('AlterPartition v3 accepts current and unknown broker epochs and rejects stale epochs', async (t) => {
  const { logManager, controller } = await createFixture(t);
  const topicId = logManager.getTopicId('orders');
  const base = logManager.getPartitionRecord(topicId, 0);
  const registration = logManager.getBrokerRegistration;
  const getPartition = logManager.getPartitionRecord;
  const commit = logManager.commitPartitionChange;
  const changes = [];
  logManager.getBrokerRegistration = (id) => ({ brokerEpoch: id === 1 ? 5n : 7n });
  logManager.getPartitionRecord = (_topicId, partitionId) => ({ ...base, partitionId,
    replicas: [1, 2], isr: [1], leader: 1 });
  logManager.commitPartitionChange = async (change) => {
    changes.push(change);
    return { status: 'updated', record: logManager.getPartitionRecord(topicId, change.partitionId) };
  };
  try {
    const epochs = [[5n, 7n], [-1n, -1n], [5n, 6n], [5n, -2n]];
    const request = { brokerId: 1, brokerEpoch: 5n, topics: [{ topicId, partitions: epochs.map(([first, second], partitionIndex) => ({
      partitionIndex, leaderEpoch: base.leaderEpoch, partitionEpoch: base.partitionEpoch,
      leaderRecoveryState: base.leaderRecoveryState, newIsr: [1, 2],
      newIsrWithEpochs: [{ brokerId: 1, brokerEpoch: first }, { brokerId: 2, brokerEpoch: second }],
    })) }] };
    const decoded = decodeAlterPartitionRequestV3(encodeAlterPartitionRequestV3(request));
    const response = decodeAlterPartitionResponseV2(await controller.handleAlterPartitionRequestV3(decoded));
    assert.deepEqual(response.topics[0].partitions.map(({ errorCode }) => errorCode), [0, 0, 107, 107]);
    assert.deepEqual(changes.map(({ partitionId }) => partitionId), [0, 1]);
  } finally {
    logManager.getBrokerRegistration = registration;
    logManager.getPartitionRecord = getPartition;
    logManager.commitPartitionChange = commit;
  }
});

test('Raft controller checks live partition leaders, ISR membership, and commit timeouts', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  const localVoter = controller.currentVoters[0];
  assert.ok(localVoter);
  const remoteVoter = {
    nodeId: 2,
    directoryId: incarnationId,
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19404 }],
    minSupportedKRaftVersion: 0,
    maxSupportedKRaftVersion: 1,
  };
  const previousVoters = Object.getOwnPropertyDescriptor(controller, 'currentVoters');
  const previousContactFresh = controller.isReplicaContactFresh;
  const previousMetadataActive = controller.isReplicaMetadataActive;
  const previousGetRecords = logManager.getCommittedPartitionRecords;
  const previousCommit = logManager.commitPartitionChanges;
  const partitions = [
    { partitionId: 0, leader: 2, isr: [1, 2] },
    { partitionId: 1, leader: -1, isr: [2] },
    { partitionId: 2, leader: 1, isr: [1] },
    { partitionId: 3, leader: -1, isr: [1] },
    { partitionId: 4, leader: 1, isr: [] },
    { partitionId: 5, leader: 1, isr: [1] },
  ].map(({ partitionId, leader, isr }) => ({
    topicId: logManager.getTopicId('orders'),
    partitionId,
    leader,
    replicas: [1, 2],
    isr,
    leaderEpoch: 4,
    partitionEpoch: 8,
  }));
  const changes = [];
  Object.defineProperty(controller, 'currentVoters', { configurable: true, value: [localVoter, remoteVoter] });
  controller.isReplicaContactFresh = () => true;
  controller.isReplicaMetadataActive = (replicaId) => replicaId === identity.nodeId;
  logManager.getCommittedPartitionRecords = () => partitions;
  logManager.commitPartitionChanges = async (requests) => {
    changes.push(...requests);
    return requests.map((_request, index) => ({ status: index === 0 ? 'stale' : 'timeout' }));
  };
  try {
    controller.lastLeaderContactAt = Date.now();
    await controller.checkPartitionLeadership();
    assert.deepEqual(changes.map(({ partitionId, leader, isr }) => ({ partitionId, leader, isr })), [
      { partitionId: 3, leader: 1, isr: undefined },
      { partitionId: 4, leader: undefined, isr: [1] },
    ]);
    assert.equal(changes[0]?.expectedLeaderEpoch, 4);
    assert.equal(changes[0]?.expectedPartitionEpoch, 8);
  } finally {
    controller.isReplicaContactFresh = previousContactFresh;
    controller.isReplicaMetadataActive = previousMetadataActive;
    logManager.getCommittedPartitionRecords = previousGetRecords;
    logManager.commitPartitionChanges = previousCommit;
    if (previousVoters) {
      Object.defineProperty(controller, 'currentVoters', previousVoters);
    } else {
      delete controller.currentVoters;
    }
  }
});

test('a draining last replica becomes leaderless and recovers after restart', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  const base = logManager.getPartitionRecord(logManager.getTopicId('orders'), 0);
  assert.ok(base);
  let partition = { ...base, replicas: [identity.nodeId], isr: [identity.nodeId], leader: identity.nodeId };
  let draining = true;
  const changes = [];
  const original = { registration: logManager.getBrokerRegistration,
    partitions: logManager.getCommittedPartitionRecords, commit: logManager.commitPartitionChanges };
  logManager.getBrokerRegistration = (id) => id === identity.nodeId
    ? { fenced: false, inControlledShutdown: draining } : undefined;
  logManager.getCommittedPartitionRecords = () => [partition];
  logManager.commitPartitionChanges = async (requests) => {
    changes.push(...requests);
    return requests.map(() => ({ status: 'updated' }));
  };
  try {
    await controller.checkPartitionLeadership();
    assert.equal(changes.length, 1);
    assert.equal(changes[0].leader, -1);
    assert.equal(changes[0].isr, undefined);
    partition = { ...partition, leader: -1, leaderEpoch: partition.leaderEpoch + 1,
      partitionEpoch: partition.partitionEpoch + 1 };
    await controller.checkPartitionLeadership();
    assert.equal(changes.length, 1);
    draining = false;
    await controller.checkPartitionLeadership();
    assert.equal(changes.length, 2);
    assert.equal(changes[1].leader, identity.nodeId);
    assert.equal(changes[1].isr, undefined);
  } finally {
    logManager.getBrokerRegistration = original.registration;
    logManager.getCommittedPartitionRecords = original.partitions;
    logManager.commitPartitionChanges = original.commit;
  }
});

test('Raft controller reassigns partition leadership away from a broker in controlled shutdown', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  const base = logManager.getPartitionRecord(topicId, 0);
  assert.ok(base);
  const current = {
    ...base,
    replicas: [identity.nodeId, 2],
    isr: [identity.nodeId, 2],
    leader: identity.nodeId,
  };
  const registrations = new Map([
    [identity.nodeId, { brokerId: identity.nodeId, fenced: false, inControlledShutdown: true }],
    [2, { brokerId: 2, fenced: false, inControlledShutdown: false }],
  ]);
  const changes = [];
  const originalGetBrokerRegistration = logManager.getBrokerRegistration;
  const originalGetPartitions = logManager.getCommittedPartitionRecords;
  const originalCommitPartitionChanges = logManager.commitPartitionChanges;
  const originalContactFresh = controller.isReplicaContactFresh;
  const previousLocalBrokerContact = controller.brokerLastContactAt.get(identity.nodeId);
  const previousRemoteFetchOffset = controller.replicaFetchOffsets.get(2);
  logManager.getBrokerRegistration = (brokerId) => registrations.get(brokerId);
  logManager.getCommittedPartitionRecords = () => [current];
  logManager.commitPartitionChanges = async (requests) => {
    changes.push(...requests);
    return requests.map((change) => ({ status: 'updated', record: { ...current, ...change } }));
  };
  controller.isReplicaContactFresh = () => true;
  controller.replicaFetchOffsets.set(2, logManager.metadataLogHighWatermark);

  try {
    assert.equal(controller.isReplicaMetadataActive(identity.nodeId, logManager), false);
    assert.equal(controller.isReplicaMetadataActive(2, logManager), true);
    controller.brokerLastContactAt.set(identity.nodeId, Date.now());
    registrations.set(identity.nodeId, {
      brokerId: identity.nodeId,
      fenced: true,
      inControlledShutdown: false,
    });
    await controller.checkPartitionLeadership();
    assert.deepEqual(changes, []);

    registrations.set(identity.nodeId, {
      brokerId: identity.nodeId,
      fenced: true,
      inControlledShutdown: true,
    });
    controller.brokerLastContactAt.delete(identity.nodeId);
    await controller.checkPartitionLeadership();
    assert.deepEqual(changes.map(({ leader, isr }) => ({ leader, isr })), [
      { leader: 2, isr: [2] },
    ]);
  } finally {
    logManager.getBrokerRegistration = originalGetBrokerRegistration;
    logManager.getCommittedPartitionRecords = originalGetPartitions;
    logManager.commitPartitionChanges = originalCommitPartitionChanges;
    controller.isReplicaContactFresh = originalContactFresh;
    if (previousLocalBrokerContact === undefined) {
      controller.brokerLastContactAt.delete(identity.nodeId);
    } else {
      controller.brokerLastContactAt.set(identity.nodeId, previousLocalBrokerContact);
    }
    if (previousRemoteFetchOffset === undefined) {
      controller.replicaFetchOffsets.delete(2);
    } else {
      controller.replicaFetchOffsets.set(2, previousRemoteFetchOffset);
    }
  }
});

test('Raft controller validates reassignment requests, lists progress, and maps commit outcomes', async (t) => {
  const { logManager, controller } = await createFixture(t);
  await logManager.createTopicIfAbsent('payments', 2, 100);
  const topicId = logManager.getTopicId('orders');
  assert.ok(topicId);
  const originalBrokerIds = logManager.getConfiguredBrokerIds.bind(logManager);
  logManager.getConfiguredBrokerIds = () => [...originalBrokerIds(), 2];
  const alter = async (request, authorized = true) => decodeAlterPartitionReassignmentsResponse(1,
    await controller.handleAlterPartitionReassignmentsRequest(1,
      encodeAlterPartitionReassignmentsRequest(1, request), authorized));
  const list = async (request, authorized = true) => decodeListPartitionReassignmentsResponse(
    await controller.handleListPartitionReassignmentsRequest(
      encodeListPartitionReassignmentsRequest(request), authorized));

  const denied = await alter({ timeoutMs: 1_000, topics: [] }, false);
  assert.equal(denied.errorCode, 31);
  assert.match(denied.errorMessage, /authorization/i);
  const invalidTimeout = await alter({ timeoutMs: -1, topics: [] });
  assert.equal(invalidTimeout.errorCode, 42);
  assert.match(invalidTimeout.errorMessage, /timeout/i);
  const invalidListTimeout = await list({ timeoutMs: -1, topics: null });
  assert.equal(invalidListTimeout.errorCode, 42);
  assert.match(invalidListTimeout.errorMessage, /timeout/i);
  const deniedList = await list({ timeoutMs: 1_000, topics: null }, false);
  assert.equal(deniedList.errorCode, 31);
  assert.match(deniedList.errorMessage, /authorization/i);

  const invalidAssignments = await alter({
    timeoutMs: 1_000,
    allowReplicationFactorChange: true,
    topics: [
      { name: 'orders', partitions: [
        { partitionIndex: 0, replicas: [1, 1] },
        { partitionIndex: 1, replicas: [] },
        { partitionIndex: 0, replicas: [1] },
        { partitionIndex: 2, replicas: [1] },
      ] },
      { name: 'payments', partitions: [{ partitionIndex: 0, replicas: [9] }] },
    ],
  });
  assert.deepEqual(invalidAssignments.responses.map(({ partitions }) =>
    partitions.map(({ errorCode }) => errorCode)), [[39, 39, 42, 3], [39]]);
  assert.equal((await alter({
    timeoutMs: 1_000,
    allowReplicationFactorChange: false,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, replicas: [1, 2] }] }],
  })).responses[0]?.partitions[0]?.errorCode, 38);
  assert.equal((await alter({
    timeoutMs: 1_000,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, replicas: null }] }],
  })).responses[0]?.partitions[0]?.errorCode, 85);
  assert.equal((await alter({
    timeoutMs: 1_000,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, replicas: [1] }] }],
  })).responses[0]?.partitions[0]?.errorCode, 0);

  const originalPartition = logManager.getPartitionRecord(topicId, 0);
  assert.ok(originalPartition);
  assert.equal((await logManager.commitPartitionChange({
    topicId,
    partitionId: 0,
    expectedLeaderEpoch: originalPartition.leaderEpoch,
    expectedPartitionEpoch: originalPartition.partitionEpoch,
    replicas: [1, 2],
    directories: [],
    isr: [1],
    addingReplicas: [2],
    removingReplicas: [],
  })).status, 'updated');
  const ongoing = await list({ timeoutMs: 1_000, topics: null });
  assert.deepEqual(ongoing.topics.map(({ name, partitions }) =>
    [name, partitions.map(({ partitionIndex }) => partitionIndex)]), [['orders', [0]]]);
  const filteredOngoing = await list({ timeoutMs: 1_000, topics: [
    { name: 'missing', partitionIndexes: [] },
    { name: 'orders', partitionIndexes: [1, 0] },
    { name: 'orders', partitionIndexes: [0] },
  ] });
  assert.deepEqual(filteredOngoing.topics.map(({ name, partitions }) =>
    [name, partitions.map(({ partitionIndex }) => partitionIndex)]), [['orders', [0]]]);

  const currentWithNewReplicaInIsr = logManager.getPartitionRecord(topicId, 0);
  assert.ok(currentWithNewReplicaInIsr);
  assert.equal((await logManager.commitPartitionChange({
    topicId,
    partitionId: 0,
    expectedLeaderEpoch: currentWithNewReplicaInIsr.leaderEpoch,
    expectedPartitionEpoch: currentWithNewReplicaInIsr.partitionEpoch,
    leader: 2,
    replicas: [1, 2],
    directories: [],
    isr: [2],
    addingReplicas: [2],
    removingReplicas: [],
  })).status, 'updated');
  assert.equal((await alter({
    timeoutMs: 1_000,
    allowReplicationFactorChange: true,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, replicas: null }] }],
  })).responses[0]?.partitions[0]?.errorCode, 39);

  const currentWithOldReplicaInIsr = logManager.getPartitionRecord(topicId, 0);
  assert.ok(currentWithOldReplicaInIsr);
  assert.equal((await logManager.commitPartitionChange({
    topicId,
    partitionId: 0,
    expectedLeaderEpoch: currentWithOldReplicaInIsr.leaderEpoch,
    expectedPartitionEpoch: currentWithOldReplicaInIsr.partitionEpoch,
    leader: 1,
    replicas: [1, 2],
    directories: [],
    isr: [1],
    addingReplicas: [2],
    removingReplicas: [],
  })).status, 'updated');
  const cancelled = await alter({
    timeoutMs: 1_000,
    allowReplicationFactorChange: true,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, replicas: null }] }],
  });
  assert.equal(cancelled.responses[0]?.partitions[0]?.errorCode, 0);
  assert.deepEqual((await list({ timeoutMs: 1_000, topics: null })).topics, []);

  const originalCommitPartitionChanges = logManager.commitPartitionChanges.bind(logManager);
  const statuses = ['stale', 'timeout', 'missing', 'updated'];
  logManager.commitPartitionChanges = async (changes) => changes.map((_, index) => ({
    status: statuses[index],
  }));
  const mapped = await alter({
    timeoutMs: 1_000,
    allowReplicationFactorChange: true,
    topics: [
      { name: 'orders', partitions: [
        { partitionIndex: 0, replicas: [1, 2] },
        { partitionIndex: 1, replicas: [1, 2] },
      ] },
      { name: 'payments', partitions: [
        { partitionIndex: 0, replicas: [1, 2] },
        { partitionIndex: 1, replicas: [1, 2] },
      ] },
    ],
  });
  assert.deepEqual(mapped.responses.map(({ partitions }) =>
    partitions.map(({ errorCode }) => errorCode)), [[108, 7], [3, 0]]);
  assert.match(mapped.responses[0]?.partitions[0]?.errorMessage ?? '', /changed/i);
  assert.match(mapped.responses[0]?.partitions[1]?.errorMessage ?? '', /timed out/i);
  assert.match(mapped.responses[1]?.partitions[0]?.errorMessage ?? '', /no longer exists/i);
  logManager.commitPartitionChanges = async () => [];
  await assert.rejects(alter({
    timeoutMs: 1_000,
    allowReplicationFactorChange: true,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, replicas: [1, 2] }] }],
  }), { name: 'KafkaProtocolError' });
  logManager.commitPartitionChanges = originalCommitPartitionChanges;
});

test('Raft controller preserves a known vote when its local directory is not a voter', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-raft-controller-removed-voter-'));
  const logDirectory = join(root, 'store');
  const remoteDirectoryId = 'AwMDAwMDAwMDAwMDAwMDAw';
  const voters = [{
    nodeId: 2,
    directoryId: remoteDirectoryId,
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }],
    minSupportedKRaftVersion: 0,
    maxSupportedKRaftVersion: 1,
  }];
  const identity = await formatKafkaStorage({
    logDirectory,
    clusterId,
    nodeId: 1,
    controllerVoters: voters,
  });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  const quorumStatePath = join(logDirectory, '__cluster_metadata-0', 'quorum-state');
  await mkdir(join(logDirectory, '__cluster_metadata-0'), { recursive: true });
  const invalidStates = [
    ['{', /contains invalid JSON/u],
    [JSON.stringify([]), /unsupported format/u],
    [JSON.stringify({
      leaderId: 2,
      leaderEpoch: -1,
      votedId: 2,
      votedDirectoryId: remoteDirectoryId,
      data_version: 1,
    }), /invalid election fields/u],
    [JSON.stringify({
      leaderId: 2,
      leaderEpoch: 3,
      votedId: 2,
      votedDirectoryId: 'invalid',
      data_version: 1,
    }), /invalid election fields/u],
  ];
  for (const [contents, message] of invalidStates) {
    await writeFile(quorumStatePath, contents);
    await assert.rejects(KafkaRaftController.open({ logDirectory, identity }), message);
  }
  await writeFile(quorumStatePath, JSON.stringify({
    leaderId: 2,
    leaderEpoch: 3,
    votedId: 2,
    votedDirectoryId: remoteDirectoryId,
    data_version: 1,
  }));
  const controller = await KafkaRaftController.open({ logDirectory, identity });
  t.after(async () => {
    await controller.close();
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });

  await controller.start(logManager);
  assert.equal(controller.isLeader, false);
  assert.equal(controller.leaderId, -1);
  assert.equal(controller.quorumState.votedId, 2);
  assert.equal(controller.quorumState.votedDirectoryId, remoteDirectoryId);
  await controller.close();
  await assert.rejects(controller.start(logManager), /already started or stopped/u);
});

test('Raft controller refuses to campaign after the leader epoch is exhausted', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-raft-controller-epoch-overflow-'));
  const logDirectory = join(root, 'store');
  const identity = await formatKafkaStorage({
    logDirectory,
    clusterId,
    nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: 19093 },
  });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  const quorumStatePath = join(logDirectory, '__cluster_metadata-0', 'quorum-state');
  await writeFile(quorumStatePath, JSON.stringify({
    leaderId: 1,
    leaderEpoch: 0x7fff_ffff,
    votedId: -1,
    votedDirectoryId: 'AAAAAAAAAAAAAAAAAAAAAA',
    data_version: 1,
  }));
  const controller = await KafkaRaftController.open({ logDirectory, identity });
  t.after(async () => {
    await controller.close();
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });

  await assert.rejects(controller.start(logManager), /leader epoch reached INT32_MAX/u);
  assert.equal(controller.isLeader, false);
});

test('Raft controller campaigns, reaches quorum, sends heartbeats, and steps down after repeated failures', async () => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-raft-controller-election-'));
  const logDirectory = join(root, 'store');
  const voters = [
    {
      nodeId: 1, directoryId: clusterId,
      endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19101 }],
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
    },
    {
      nodeId: 2, directoryId: incarnationId,
      endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19102 }],
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
    },
    {
      nodeId: 3, directoryId: 'AwMDAwMDAwMDAwMDAwMDAw',
      endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19103 }],
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
    },
  ];
  const identity = await formatKafkaStorage({
    logDirectory,
    clusterId,
    nodeId: 1,
    controllerVoters: voters,
  });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  await logManager.createTopicIfAbsent('orders', 2, 1_000);
  const controller = await KafkaRaftController.open({ logDirectory, identity });
  let rejectHeartbeats = false;
  const previous = {
    requestVote: KafkaRaftPeerClient.prototype.requestVote,
    beginQuorumEpoch: KafkaRaftPeerClient.prototype.beginQuorumEpoch,
    endQuorumEpoch: KafkaRaftPeerClient.prototype.endQuorumEpoch,
  };
  KafkaRaftPeerClient.prototype.requestVote = async function requestVote(request) {
    const epoch = request.topics[0]?.partitions[0]?.replicaEpoch ?? 0;
    return {
      errorCode: 0,
      topics: [{ name: '__cluster_metadata', partitions: [{
        partitionIndex: 0, errorCode: 0, leaderId: request.voterId,
        leaderEpoch: epoch, voteGranted: true,
      }] }],
    };
  };
  KafkaRaftPeerClient.prototype.beginQuorumEpoch = async function beginQuorumEpoch(request) {
    if (rejectHeartbeats && request.voterId === 2) {
      throw new Error('voter unavailable');
    }
    return rejectHeartbeats
      ? { errorCode: 42, topics: [] }
      : { errorCode: 0, topics: [{ name: '__cluster_metadata', partitions: [{
        partitionIndex: 0, errorCode: 0, leaderId: 1, leaderEpoch: controller.epoch,
      }] }] };
  };
  KafkaRaftPeerClient.prototype.endQuorumEpoch = async function endQuorumEpoch() {};
  try {
    await controller.start(logManager);
    await controller.runElection();
    assert.equal(controller.isLeader, true);
    assert.equal(controller.epoch, 1);
    assert.equal(logManager.metadataLogEndOffset > 0n, true);
    assert.equal(logManager.metadataLogHighWatermark, 0n);

    await controller.sendBeginQuorumEpochRequests();
    assert.equal(controller.isLeader, true);
    await controller.checkPartitionLeadership();
    await controller.sendEndQuorumEpochRequests();
    rejectHeartbeats = true;
    await controller.sendBeginQuorumEpochRequests();
    await controller.sendBeginQuorumEpochRequests();
    controller.lastLeaderContactAt = Date.now() - controller.fetchTimeoutMs - 1;
    await controller.sendBeginQuorumEpochRequests();
    assert.equal(controller.isLeader, false);
    assert.equal(controller.leaderId, -1);
  } finally {
    await controller.close();
    KafkaRaftPeerClient.prototype.requestVote = previous.requestVote;
    KafkaRaftPeerClient.prototype.beginQuorumEpoch = previous.beginQuorumEpoch;
    KafkaRaftPeerClient.prototype.endQuorumEpoch = previous.endQuorumEpoch;
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('Raft controller records replica catch-up, resigns a removed leader, and closes a multi-voter leader', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  const localVoter = controller.currentVoters[0];
  assert.ok(localVoter);
  const remoteVoter = {
    nodeId: 2,
    directoryId: incarnationId,
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19402 }],
    minSupportedKRaftVersion: 0,
    maxSupportedKRaftVersion: 1,
  };
  const unfetchedVoter = { ...remoteVoter, nodeId: 3, directoryId: 'AwMDAwMDAwMDAwMDAwMDAw' };
  const previousVoters = Object.getOwnPropertyDescriptor(controller, 'currentVoters');
  const previousLocalIsVoter = Object.getOwnPropertyDescriptor(controller, 'localIsVoter');
  const previousVoterSetRecordOffset = Object.getOwnPropertyDescriptor(logManager, 'voterSetRecordOffset');
  const previousResign = controller.resignRemovedLeader;
  const previousEndQuorumEpoch = controller.sendEndQuorumEpochRequests;
  let resignations = 0;
  let endQuorumEpochRequests = 0;
  Object.defineProperty(controller, 'currentVoters', {
    configurable: true,
    value: [localVoter, remoteVoter, unfetchedVoter],
  });
  Object.defineProperty(controller, 'localIsVoter', { configurable: true, value: false });
  Object.defineProperty(logManager, 'voterSetRecordOffset', { configurable: true, value: 0n });
  controller.resignRemovedLeader = async () => {
    resignations += 1;
  };
  controller.sendEndQuorumEpochRequests = async () => {
    endQuorumEpochRequests += 1;
  };

  try {
    controller.leaderEpochStartOffset = 0n;
    logManager.resetMetadataLogHighWatermark(0n);
    controller.recordReplicaFetch(-1, 0n, logManager);
    controller.recordReplicaFetch(identity.nodeId, logManager.metadataLogEndOffset, logManager);

    const leaderEndOffset = logManager.metadataLogEndOffset;
    controller.recordReplicaFetch(2, leaderEndOffset, logManager, unfetchedVoter.directoryId);
    assert.equal(controller.replicaFetchOffsets.has(2), false);
    assert.equal(logManager.metadataLogHighWatermark, 0n);
    controller.recordReplicaFetch(2, leaderEndOffset + 10n, logManager, remoteVoter.directoryId);
    assert.equal(controller.replicaFetchOffsets.get(2), leaderEndOffset);
    assert.equal(controller.replicaFetchOffsets.has(3), false);
    assert.equal(logManager.metadataLogHighWatermark, leaderEndOffset);
    await Promise.resolve();
    assert.equal(resignations, 1);

    const previousFetchAt = Date.now() - 10;
    controller.replicaLastFetchAt.set(2, previousFetchAt);
    controller.replicaLastLeaderEndOffset.set(2, 1n);
    controller.replicaLastCaughtUpAt.set(2, -1);
    controller.recordReplicaFetch(2, 1n, logManager, remoteVoter.directoryId);
    assert.equal(controller.replicaLastCaughtUpAt.get(2), previousFetchAt);

    controller.quorumState = { ...controller.quorumState, leaderId: identity.nodeId };
    await controller.close();
    assert.equal(endQuorumEpochRequests, 1);
  } finally {
    controller.resignRemovedLeader = previousResign;
    controller.sendEndQuorumEpochRequests = previousEndQuorumEpoch;
    if (previousVoters) {
      Object.defineProperty(controller, 'currentVoters', previousVoters);
    } else {
      delete controller.currentVoters;
    }
    if (previousLocalIsVoter) {
      Object.defineProperty(controller, 'localIsVoter', previousLocalIsVoter);
    } else {
      delete controller.localIsVoter;
    }
    if (previousVoterSetRecordOffset) {
      Object.defineProperty(logManager, 'voterSetRecordOffset', previousVoterSetRecordOffset);
    } else {
      delete logManager.voterSetRecordOffset;
    }
  }
});

test('Raft controller schedules follower and partition checks and reports background failures', async (t) => {
  const { identity, controller } = await createFixture(t);
  const localVoter = controller.currentVoters[0];
  assert.ok(localVoter);
  const remoteVoter = {
    nodeId: 2,
    directoryId: incarnationId,
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19403 }],
    minSupportedKRaftVersion: 0,
    maxSupportedKRaftVersion: 1,
  };
  const previousVoters = Object.getOwnPropertyDescriptor(controller, 'currentVoters');
  const previousFetch = controller.fetchMetadataFromLeader;
  const previousPartitionCheck = controller.checkPartitionLeadership;
  const previousFail = controller.failBackgroundTask;
  Object.defineProperty(controller, 'currentVoters', {
    configurable: true,
    value: [localVoter, remoteVoter],
  });

  try {
    const fetchFailure = new Error('scheduled fetch failed');
    let reportedFailure;
    controller.quorumState = { ...controller.quorumState, leaderId: 2 };
    controller.fetchMetadataFromLeader = async () => { throw fetchFailure; };
    controller.failBackgroundTask = (cause) => { reportedFailure = cause; };
    controller.scheduleFollowerFetch(0);
    controller.scheduleFollowerFetch(0);
    await new Promise((resolve) => setTimeout(resolve, 10));
    assert.equal(reportedFailure, fetchFailure);
    clearTimeout(controller.followerFetchTimer);
    controller.followerFetchTimer = undefined;

    const partitionFailure = new Error('scheduled partition check failed');
    controller.quorumState = { ...controller.quorumState, leaderId: identity.nodeId };
    controller.lastLeaderContactAt = Date.now();
    controller.checkPartitionLeadership = async () => { throw partitionFailure; };
    reportedFailure = undefined;
    const originalSetTimeout = globalThis.setTimeout;
    const callbacks = [];
    const timers = [];
    globalThis.setTimeout = (callback, delay, ...args) => {
      if (delay === 1_000) {
        callbacks.push(() => callback(...args));
        const timer = originalSetTimeout(() => {}, 60_000);
        timers.push(timer);
        return timer;
      }
      return originalSetTimeout(callback, delay, ...args);
    };
    try {
      controller.beginPartitionLeadershipChecks();
      controller.beginPartitionLeadershipChecks();
    } finally {
      globalThis.setTimeout = originalSetTimeout;
    }
    for (const timer of timers) {clearTimeout(timer);}
    controller.partitionLeadershipTimer = undefined;
    await callbacks.at(-1)?.();
    await controller.partitionLeadershipTask;
    await Promise.resolve();
    assert.equal(reportedFailure, partitionFailure);
    clearTimeout(controller.partitionLeadershipTimer);
    controller.partitionLeadershipTimer = undefined;
  } finally {
    controller.fetchMetadataFromLeader = previousFetch;
    controller.checkPartitionLeadership = previousPartitionCheck;
    controller.failBackgroundTask = previousFail;
    if (previousVoters) {
      Object.defineProperty(controller, 'currentVoters', previousVoters);
    } else {
      delete controller.currentVoters;
    }
  }
});

test('partition checks resume after metadata quorum contact becomes stale', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  const localVoter = controller.currentVoters[0];
  assert.ok(localVoter);
  const remoteVoter = {
    ...localVoter,
    nodeId: 2,
    directoryId: incarnationId,
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19404 }],
  };
  const previousVoters = Object.getOwnPropertyDescriptor(controller, 'currentVoters');
  const previousState = controller.quorumState;
  const previousRecords = logManager.getCommittedPartitionRecords;
  const originalSetTimeout = globalThis.setTimeout;
  const callbacks = [];
  const timers = [];
  let reads = 0;
  clearTimeout(controller.partitionLeadershipTimer);
  controller.partitionLeadershipTimer = undefined;
  Object.defineProperty(controller, 'currentVoters', { configurable: true, value: [localVoter, remoteVoter] });
  controller.quorumState = { ...previousState, leaderId: identity.nodeId };
  controller.lastLeaderContactAt = 0;
  logManager.getCommittedPartitionRecords = function getCommittedPartitionRecords() {
    reads += 1;
    return previousRecords.call(this);
  };
  globalThis.setTimeout = (callback, delay, ...args) => {
    if (delay === 1_000) {
      callbacks.push(() => callback(...args));
      const timer = originalSetTimeout(() => {}, 60_000);
      timers.push(timer);
      return timer;
    }
    return originalSetTimeout(callback, delay, ...args);
  };

  try {
    controller.beginPartitionLeadershipChecks();
    assert.equal(callbacks.length, 1);
    callbacks.shift()();
    await controller.partitionLeadershipTask;
    await Promise.resolve();
    assert.equal(reads, 0);
    assert.equal(callbacks.length, 1);

    controller.lastLeaderContactAt = Date.now();
    callbacks.shift()();
    await controller.partitionLeadershipTask;
    await Promise.resolve();
    assert.equal(reads, 1);
    assert.equal(callbacks.length, 1);

    controller.quorumState = { ...previousState, leaderId: -1 };
    callbacks.shift()();
    await controller.partitionLeadershipTask;
    await Promise.resolve();
    assert.equal(reads, 1);
    assert.equal(callbacks.length, 0);
  } finally {
    globalThis.setTimeout = originalSetTimeout;
    for (const timer of timers) {clearTimeout(timer);}
    controller.partitionLeadershipTimer = undefined;
    controller.quorumState = previousState;
    logManager.getCommittedPartitionRecords = previousRecords;
    if (previousVoters) {
      Object.defineProperty(controller, 'currentVoters', previousVoters);
    } else {
      delete controller.currentVoters;
    }
  }
});

test('Raft controller replaces election timers and clears completed election tasks', async (t) => {
  const { controller } = await createFixture(t);
  const originalOnElectionTimeout = controller.onElectionTimeout;
  let electionCount = 0;
  controller.onElectionTimeout = async () => { electionCount += 1; };
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  try {
    controller.scheduleElectionTimeout(60_000);
    const replacedTimer = controller.electionTimer;
    controller.scheduleElectionTimeout(0);
    assert.notEqual(controller.electionTimer, replacedTimer);
    await new Promise((resolve) => setTimeout(resolve, 10));
    assert.equal(electionCount, 1);
    assert.equal(controller.electionTimer, undefined);
    assert.equal(controller.electionTask, undefined);
  } finally {
    if (controller.electionTimer !== undefined) {
      clearTimeout(controller.electionTimer);
      controller.electionTimer = undefined;
    }
    delete controller.isLeader;
    controller.onElectionTimeout = originalOnElectionTimeout;
  }
});

for (const phase of ['election', 'heartbeat']) {
  test(`a scheduled ${phase} failure stops the controller`, async (t) => {
    const { controller } = await createFixture(t);
    const cause = new Error(`${phase} failed`);
    let reportWarning;
    const warning = new Promise((resolve) => { reportWarning = resolve; });
    const originalEmitWarning = process.emitWarning;
    const originalElection = controller.onElectionTimeout;
    const originalHeartbeat = controller.sendBeginQuorumEpochRequests;
    process.emitWarning = reportWarning;
    try {
      if (phase === 'election') {
        Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
        controller.onElectionTimeout = async () => { throw cause; };
        controller.scheduleElectionTimeout(0);
      } else {
        controller.sendBeginQuorumEpochRequests = async () => { throw cause; };
        controller.beginLeaderHeartbeats();
      }
      const reported = await warning;
      await (phase === 'election' ? controller.electionTask : controller.heartbeatTask);
      assert.equal(reported.cause, cause);
      assert.equal(controller.stopped, true);
      assert.equal(controller.electionTimer, undefined);
      assert.equal(controller.heartbeatTimer, undefined);
    } finally {
      process.emitWarning = originalEmitWarning;
      controller.onElectionTimeout = originalElection;
      controller.sendBeginQuorumEpochRequests = originalHeartbeat;
      delete controller.isLeader;
    }
  });
}

test('Raft controller stays a follower when pre-votes fail and ignores an invalid leader hint', async () => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-raft-controller-pre-vote-failure-'));
  const logDirectory = join(root, 'store');
  const voters = [
    {
      nodeId: 1, directoryId: clusterId,
      endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19201 }],
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
    },
    {
      nodeId: 2, directoryId: incarnationId,
      endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19202 }],
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
    },
    {
      nodeId: 3, directoryId: 'AwMDAwMDAwMDAwMDAwMDAw',
      endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19203 }],
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
    },
  ];
  const identity = await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1, controllerVoters: voters });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  const controller = await KafkaRaftController.open({ logDirectory, identity });
  const originalRequestVote = KafkaRaftPeerClient.prototype.requestVote;
  let voteRequests = 0;
  KafkaRaftPeerClient.prototype.requestVote = async function requestVote(request) {
    const partition = request.topics[0]?.partitions[0];
    assert.equal(partition?.preVote, true);
    voteRequests += 1;
    if (request.voterId === 2) {
      return {
        errorCode: 0,
        topics: [{ name: '__cluster_metadata', partitions: [{
          partitionIndex: 0,
          errorCode: 0,
          leaderId: 99,
          leaderEpoch: request.topics[0]?.partitions[0]?.replicaEpoch + 1,
          voteGranted: false,
        }] }],
      };
    }
    throw new Error('voter unavailable');
  };
  try {
    await controller.start(logManager);
    await controller.runElection();
    assert.equal(voteRequests, 2);
    assert.equal(controller.epoch, 0);
    assert.equal(controller.isLeader, false);
    assert.equal(controller.leaderId, -1);
  } finally {
    await controller.close();
    KafkaRaftPeerClient.prototype.requestVote = originalRequestVote;
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('Raft controller discovers a leader from quorum metadata and falls back to a pre-vote', async () => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-raft-controller-discovery-'));
  const logDirectory = join(root, 'store');
  const voters = [
    {
      nodeId: 1, directoryId: clusterId,
      endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19301 }],
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
    },
    {
      nodeId: 2, directoryId: incarnationId,
      endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19302 }],
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
    },
  ];
  const identity = await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1, controllerVoters: voters });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  const controller = await KafkaRaftController.open({ logDirectory, identity });
  const originalDescribeMetadataQuorum = KafkaRaftPeerClient.prototype.describeMetadataQuorum;
  const originalRequestVote = KafkaRaftPeerClient.prototype.requestVote;
  let describeCalls = 0;
  let voteCalls = 0;
  KafkaRaftPeerClient.prototype.describeMetadataQuorum = async function describeMetadataQuorum() {
    describeCalls += 1;
    return describeCalls === 1
      ? { errorCode: 0, topics: [{ name: '__cluster_metadata', partitions: [{
        partitionIndex: 0, errorCode: 0, leaderId: 2, leaderEpoch: 2,
      }] }] }
      : { errorCode: 42, topics: [] };
  };
  KafkaRaftPeerClient.prototype.requestVote = async function requestVote(request) {
    voteCalls += 1;
    const partition = request.topics[0]?.partitions[0];
    assert.equal(partition?.preVote, true);
    return {
      errorCode: 0,
      topics: [{ name: '__cluster_metadata', partitions: [{
        partitionIndex: 0,
        errorCode: 0,
        leaderId: 2,
        leaderEpoch: (partition?.replicaEpoch ?? 0) + 1,
        voteGranted: false,
      }] }],
    };
  };
  try {
    await controller.start(logManager);
    assert.equal(await controller.discoverLeader(), true);
    assert.equal(controller.leaderId, 2);
    assert.equal(controller.epoch, 2);
    assert.equal(await controller.discoverLeader(), true);
    assert.equal(describeCalls, 2);
    assert.equal(voteCalls, 1);
    assert.equal(controller.leaderId, 2);
    assert.equal(controller.epoch, 3);
  } finally {
    await controller.close();
    KafkaRaftPeerClient.prototype.describeMetadataQuorum = originalDescribeMetadataQuorum;
    KafkaRaftPeerClient.prototype.requestVote = originalRequestVote;
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('Raft controller rejects stale, unauthorized, and unavailable lifecycle requests', async (t) => {
  const { identity, controller } = await createFixture(t);
  const registration = {
    brokerId: 1,
    clusterId,
    incarnationId,
    listeners: [{ name: 'PLAINTEXT', host: 'localhost', port: 9092, securityProtocol: 0 }],
    features: kafka44FeatureCapabilities.map(({ name, minSupportedVersion, maxSupportedVersion }) => ({
      name, minSupportedVersion, maxSupportedVersion,
    })),
    rack: null,
    isMigratingZkBroker: false,
    logDirs: [identity.directoryId],
    previousBrokerEpoch: -1n,
  };
  const encodedRegistration = encodeBrokerRegistrationRequest(4, registration);
  assert.equal(decodeBrokerRegistrationResponse(await controller.handleBrokerRegistrationRequest(
    4, encodedRegistration, false)).errorCode, 31);
  assert.equal(decodeBrokerRegistrationResponse(await controller.handleBrokerRegistrationRequest(
    4, encodeBrokerRegistrationRequest(4, { ...registration, clusterId: 'another-cluster' }), true)).errorCode, 104);

  const wrongClusterController = encodeControllerRegistrationRequest(0, {
    controllerId: 3,
    incarnationId,
    zkMigrationReady: false,
    listeners: [{ name: 'CONTROLLER', host: 'localhost', port: 9095, securityProtocol: 0 }],
    features: [],
  });
  assert.equal(decodeControllerLifecycleResponse(await controller.handleControllerRegistrationRequest(
    0, wrongClusterController, false)).errorCode, 31);
  assert.equal(decodeControllerLifecycleResponse(await controller.handleControllerRegistrationRequest(
    0, new Uint8Array(), true)).errorCode, 42);
});

test('broker registration retries after a controller change or a replaced metadata record', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  const request = encodeBrokerRegistrationRequest(4, {
    brokerId: 1, clusterId, incarnationId, previousBrokerEpoch: -1n,
    listeners: [{ name: 'PLAINTEXT', host: 'localhost', port: 9092, securityProtocol: 0 }],
    features: kafka44FeatureCapabilities, rack: null, isMigratingZkBroker: false, logDirs: [identity.directoryId],
  });
  const register = async () => decodeBrokerRegistrationResponse(
    await controller.handleBrokerRegistrationRequest(4, request, true));
  const state = controller.quorumState;
  const append = t.mock.method(logManager, 'appendBrokerRegistrationRecord', async () => {
    controller.quorumState = { ...state, leaderId: 2, leaderEpoch: state.leaderEpoch + 1 };
    return { brokerEpoch: 165n, endOffset: 166n };
  });
  const stale = await register();
  assert.equal(stale.errorCode, 41);
  assert.equal(stale.brokerEpoch, -1n);
  assert.equal(controller.brokerLastContactAt.has(1), false);
  controller.quorumState = state;
  append.mock.mockImplementation(async () => ({ brokerEpoch: 165n, endOffset: 166n }));
  assert.equal((await register()).errorCode, 7);
  assert.equal(controller.brokerLastContactAt.has(1), false);
  append.mock.restore();
  const accepted = await register();
  assert.equal(accepted.errorCode, 0);
  assert.equal(accepted.brokerEpoch, logManager.getBrokerRegistration(1).brokerEpoch);
});

test('Raft controller validates broker registration capabilities and heartbeat state transitions', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  const registration = {
    brokerId: 1,
    clusterId,
    incarnationId,
    listeners: [{ name: 'PLAINTEXT', host: '127.0.0.1', port: 19092, securityProtocol: 0 }],
    features: kafka44FeatureCapabilities.map(({ name, minSupportedVersion, maxSupportedVersion }) => ({
      name, minSupportedVersion, maxSupportedVersion,
    })),
    rack: 'rack-a',
    isMigratingZkBroker: false,
    logDirs: [identity.directoryId],
    previousBrokerEpoch: -1n,
  };
  const register = async (request, authorized = true, version = 4) => decodeBrokerRegistrationResponse(
    await controller.handleBrokerRegistrationRequest(version, encodeBrokerRegistrationRequest(version, request), authorized),
  );
  assert.equal((await register(registration, false)).errorCode, 31);
  assert.equal((await register({ ...registration, clusterId: 'different-cluster' })).errorCode, 104);
  assert.equal((await register({ ...registration, brokerId: 2 })).errorCode, 102);
  assert.equal((await register({ ...registration, isMigratingZkBroker: true })).errorCode, 119);
  assert.equal((await register({ ...registration, logDirs: [] }, true, 1)).errorCode, 119);
  assert.equal((await register({ ...registration, listeners: [{ ...registration.listeners[0], port: 0 }] })).errorCode, 119);
  assert.equal((await register({
    ...registration,
    features: registration.features.map((feature) => feature.name === 'metadata.version'
      ? { ...feature, maxSupportedVersion: 32 }
      : feature),
  })).errorCode, 35);

  const initial = await register(registration);
  assert.equal(initial.errorCode, 0);
  await assert.rejects(controller.handleBrokerRegistrationRequest(-1, new Uint8Array(), true), /version/u);
  await assert.rejects(controller.handleBrokerHeartbeatRequest(-1, new Uint8Array(), true), /version/u);
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  try {
    assert.equal((await register(registration)).errorCode, 41);
    assert.equal(decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(
      2,
      encodeBrokerHeartbeatRequest(2, {
        brokerId: 1,
        brokerEpoch: initial.brokerEpoch,
        currentMetadataOffset: logManager.metadataLogEndOffset,
        wantFence: false,
        wantShutDown: false,
        offlineLogDirs: [],
        cordonedLogDirs: null,
      }),
      true,
    )).errorCode, 41);
  } finally {
    delete controller.isLeader;
  }
  const initialHeartbeat = decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(
    2,
    encodeBrokerHeartbeatRequest(2, {
      brokerId: 1,
      brokerEpoch: initial.brokerEpoch,
      currentMetadataOffset: logManager.metadataLogEndOffset,
      wantFence: false,
      wantShutDown: false,
      offlineLogDirs: [],
      cordonedLogDirs: null,
    }),
    true,
  ));
  assert.equal(initialHeartbeat.errorCode, 0);
  const changedIncarnation = await register({ ...registration, incarnationId: clusterId });
  assert.equal(changedIncarnation.errorCode, 101);

  const originalAppendRegistration = logManager.appendBrokerRegistrationRecord;
  controller.brokerLastContactAt.delete(1);
  logManager.appendBrokerRegistrationRecord = async () => { throw new Error('broker registration quorum timeout'); };
  try {
    assert.equal((await register({ ...registration, incarnationId: 'AwMDAwMDAwMDAwMDAwMDAw' })).errorCode, 7);
  } finally {
    logManager.appendBrokerRegistrationRecord = originalAppendRegistration;
  }

  const heartbeat = (overrides = {}) => encodeBrokerHeartbeatRequest(2, {
    brokerId: 1,
    brokerEpoch: initial.brokerEpoch,
    currentMetadataOffset: logManager.metadataLogEndOffset,
    wantFence: false,
    wantShutDown: false,
    offlineLogDirs: [],
    cordonedLogDirs: null,
    ...overrides,
  });
  assert.equal(decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(
    2, heartbeat(), false)).errorCode, 31);
  assert.equal(decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(
    2, heartbeat({ brokerEpoch: initial.brokerEpoch + 1n }), true)).errorCode, 77);
  const caughtUp = decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(2,
    heartbeat({ wantShutDown: true }), true));
  assert.equal(caughtUp.errorCode, 0);
  assert.equal(caughtUp.isCaughtUp, true);
  assert.equal(caughtUp.shouldShutDown, false);

  const restarted = await register({ ...registration, incarnationId: clusterId });
  assert.equal(restarted.errorCode, 0);
  const resumed = decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(2,
    heartbeat({ brokerEpoch: restarted.brokerEpoch }), true));
  assert.equal(resumed.errorCode, 0);
  assert.equal(resumed.isCaughtUp, true);
  assert.equal(resumed.isFenced, false);

  const originalHeartbeatRegistrationChange = logManager.appendBrokerRegistrationChangeRecord;
  logManager.appendBrokerRegistrationChangeRecord = async () => { throw new Error('broker heartbeat commit timed out'); };
  try {
    assert.equal(decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(2,
      heartbeat({ brokerEpoch: restarted.brokerEpoch, wantFence: true }), true)).errorCode, 7);
  } finally {
    logManager.appendBrokerRegistrationChangeRecord = originalHeartbeatRegistrationChange;
  }
  const originalRegistrationOffset = logManager.getBrokerRegistrationRecordOffset;
  logManager.getBrokerRegistrationRecordOffset = () => undefined;
  try {
    assert.equal(decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(2,
      heartbeat(), true)).errorCode, 77);
  } finally {
    logManager.getBrokerRegistrationRecordOffset = originalRegistrationOffset;
  }

  const registrationChanges = [];
  const originalAppendRegistrationChange = logManager.appendBrokerRegistrationChangeRecord;
  logManager.appendBrokerRegistrationChangeRecord = async function recordFence(change, timeoutMs) {
    registrationChanges.push(change);
    if (registrationChanges.length === 1) {
      throw new Error('broker fence commit timed out');
    }
    return originalAppendRegistrationChange.call(this, change, timeoutMs);
  };
  try {
    controller.brokerLastContactAt.set(1, Date.now() - 60_000);
    await controller.fenceOneExpiredBroker();
    assert.equal(logManager.getBrokerRegistration(1)?.fenced, false);
    assert.equal(controller.brokerLastContactAt.has(1), true);

    await controller.fenceOneExpiredBroker();
    assert.equal(logManager.getBrokerRegistration(1)?.fenced, true);
    assert.equal(controller.brokerLastContactAt.has(1), false);

    controller.brokerLastContactAt.set(1, Date.now() - 60_000);
    await controller.fenceOneExpiredBroker();
    assert.equal(registrationChanges.length, 2);
  } finally {
    logManager.appendBrokerRegistrationChangeRecord = originalAppendRegistrationChange;
  }
  controller.brokerLastContactAt.set(1, Date.now());
  assert.equal((await register({ ...registration, incarnationId: 'AwMDAwMDAwMDAwMDAwMDAw' })).errorCode, 0);

  assert.equal(decodeUnregisterBrokerResponse(await controller.handleUnregisterBrokerRequest(
    0, encodeUnregisterBrokerRequest(0, { brokerId: 2 }), false)).errorCode, 31);
  assert.equal(decodeUnregisterBrokerResponse(await controller.handleUnregisterBrokerRequest(
    0, new Uint8Array(), true)).errorCode, 42);
  assert.equal(decodeUnregisterBrokerResponse(await controller.handleUnregisterBrokerRequest(
    0, encodeUnregisterBrokerRequest(0, { brokerId: 2 }), true)).errorCode, 102);
  assert.equal(decodeUnregisterBrokerResponse(await controller.handleUnregisterBrokerRequest(
    0, encodeUnregisterBrokerRequest(0, { brokerId: 1 }), true)).errorCode, 0);
  await assert.rejects(controller.handleUnregisterBrokerRequest(
    1, encodeUnregisterBrokerRequest(0, { brokerId: 1 }), true), /version/u);
  assert.equal(decodeUnregisterBrokerResponse(await controller.handleUnregisterBrokerRequest(
    0, encodeUnregisterBrokerRequest(0, { brokerId: -1 }), true)).errorCode, 102);

  const originalUnregisterBroker = logManager.unregisterBroker;
  try {
    logManager.unregisterBroker = async () => 'timeout';
    assert.equal(decodeUnregisterBrokerResponse(await controller.handleUnregisterBrokerRequest(
      0, encodeUnregisterBrokerRequest(0, { brokerId: 1 }), true)).errorCode, 7);
    logManager.unregisterBroker = async () => { throw new Error('broker unregister failed'); };
    assert.equal(decodeUnregisterBrokerResponse(await controller.handleUnregisterBrokerRequest(
      0, encodeUnregisterBrokerRequest(0, { brokerId: 1 }), true)).errorCode, 7);
  } finally {
    logManager.unregisterBroker = originalUnregisterBroker;
  }
});

test('Raft controller maps controller lifecycle validation, authorization, and commit failures', async (t) => {
  const { controller, logManager } = await createFixture(t);
  const registrationRequest = encodeControllerRegistrationRequest(0, {
    controllerId: 2,
    incarnationId,
    zkMigrationReady: false,
    listeners: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094, securityProtocol: 0 }],
    features: [{ name: 'kraft.version', minSupportedVersion: 1, maxSupportedVersion: 1 }],
  });
  const unregisterRequest = encodeUnregisterControllerRequest(0, { controllerId: 2 });
  const lifecycleError = async (operation, body, authorized = true, version = 0) =>
    decodeControllerLifecycleResponse(await operation(version, body, authorized)).errorCode;

  assert.equal(await lifecycleError(controller.handleControllerRegistrationRequest.bind(controller), new Uint8Array()), 42);
  assert.equal(await lifecycleError(controller.handleControllerRegistrationRequest.bind(controller), registrationRequest, false), 31);
  assert.equal(await lifecycleError(controller.handleUnregisterControllerRequest.bind(controller), new Uint8Array()), 42);
  assert.equal(await lifecycleError(controller.handleUnregisterControllerRequest.bind(controller), unregisterRequest, false), 31);

  const originalGetFeatureLevel = logManager.getFeatureLevel;
  logManager.getFeatureLevel = (name) => name === 'metadata.version' ? 14 : originalGetFeatureLevel.call(logManager, name);
  try {
    assert.equal(await lifecycleError(controller.handleControllerRegistrationRequest.bind(controller), registrationRequest), 35);
    assert.equal(await lifecycleError(controller.handleUnregisterControllerRequest.bind(controller), unregisterRequest), 35);
  } finally {
    logManager.getFeatureLevel = originalGetFeatureLevel;
  }

  assert.equal(await lifecycleError(controller.handleUnregisterControllerRequest.bind(controller),
    encodeUnregisterControllerRequest(0, { controllerId: 1 })), 42);

  const originalAppendRegistration = logManager.appendControllerRegistrationRecord;
  logManager.appendControllerRegistrationRecord = async () => { throw new Error('controller registration quorum timeout'); };
  try {
    assert.equal(await lifecycleError(controller.handleControllerRegistrationRequest.bind(controller), registrationRequest), 7);
  } finally {
    logManager.appendControllerRegistrationRecord = originalAppendRegistration;
  }

  const originalUnregister = logManager.unregisterController;
  logManager.unregisterController = async () => 'not-registered';
  try {
    assert.equal(await lifecycleError(controller.handleUnregisterControllerRequest.bind(controller), unregisterRequest), 136);
    logManager.unregisterController = async () => 'timeout';
    assert.equal(await lifecycleError(controller.handleUnregisterControllerRequest.bind(controller), unregisterRequest), 7);
    logManager.unregisterController = async () => { throw new Error('controller unregistration quorum timeout'); };
    assert.equal(await lifecycleError(controller.handleUnregisterControllerRequest.bind(controller), unregisterRequest), 7);
  } finally {
    logManager.unregisterController = originalUnregister;
  }

  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  try {
    assert.equal(await lifecycleError(controller.handleControllerRegistrationRequest.bind(controller), registrationRequest), 41);
    assert.equal(await lifecycleError(controller.handleUnregisterControllerRequest.bind(controller), unregisterRequest), 41);
  } finally {
    delete controller.isLeader;
  }

  await assert.rejects(controller.handleControllerRegistrationRequest(-1, registrationRequest, true), /version/u);
  await assert.rejects(controller.handleUnregisterControllerRequest(1, unregisterRequest, true), /version/u);
});

test('Raft controller handles votes, quorum epochs, and metadata fetch validation', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  const voteRequest = (partition = {}) => ({
    apiVersion: 2,
    clusterId,
    voterId: identity.nodeId,
    topics: [{
      name: '__cluster_metadata',
      partitions: [{
        partitionIndex: 0,
        replicaEpoch: controller.epoch + 1,
        replicaId: identity.nodeId,
        replicaDirectoryId: identity.directoryId,
        voterDirectoryId: identity.directoryId,
        lastOffsetEpoch: logManager.metadataLogLastFetchedEpoch,
        lastOffset: logManager.metadataLogEndOffset,
        preVote: false,
        ...partition,
      }],
    }],
  });
  const voteResult = async (request) => decodeVoteResponse(2, await controller.handleVoteRequest(request));

  const granted = await voteResult(voteRequest());
  assert.equal(granted.topics[0]?.partitions[0]?.voteGranted, true, JSON.stringify(granted));
  assert.equal((await voteResult(voteRequest({ preVote: true, replicaEpoch: controller.epoch + 1 })))
    .topics[0]?.partitions[0]?.voteGranted, true);
  assert.equal((await voteResult({ ...voteRequest(), clusterId: 'different-cluster' })).errorCode, 104);
  assert.equal((await voteResult({ ...voteRequest(), topics: [] })).errorCode, 42);
  assert.equal((await voteResult(voteRequest({ lastOffsetEpoch: controller.epoch + 1 })))
    .topics[0]?.partitions[0]?.errorCode, 42);
  assert.equal((await voteResult(voteRequest({ replicaId: 99 })))
    .topics[0]?.partitions[0]?.errorCode, 125);
  assert.equal((await voteResult(voteRequest({ voterDirectoryId: 'AgICAgICAgICAgICAgICAg' })))
    .topics[0]?.partitions[0]?.errorCode, 125);
  assert.equal((await voteResult(voteRequest({ replicaEpoch: controller.epoch - 1, lastOffsetEpoch: 0, lastOffset: 0n })))
    .topics[0]?.partitions[0]?.errorCode, 74);
  assert.equal((await voteResult(voteRequest({ lastOffset: 0n })))
    .topics[0]?.partitions[0]?.voteGranted, false);

  Object.defineProperty(controller, 'localIsVoter', { configurable: true, value: false });
  try {
    assert.equal((await voteResult(voteRequest({ replicaEpoch: controller.epoch })))
      .topics[0]?.partitions[0]?.errorCode, 125);
  } finally {
    delete controller.localIsVoter;
  }

  const originalQuorumState = controller.quorumState;
  controller.quorumState = {
    ...originalQuorumState,
    leaderId: 2,
    votedId: -1,
    votedDirectoryId: 'AwMDAwMDAwMDAwMDAwMDAw',
  };
  controller.lastLeaderContactAt = Date.now();
  try {
    assert.equal((await voteResult(voteRequest({ replicaEpoch: controller.epoch, preVote: true })))
      .topics[0]?.partitions[0]?.voteGranted, false);
    controller.lastLeaderContactAt = Date.now() - 2_000;
    assert.equal((await voteResult(voteRequest({ replicaEpoch: controller.epoch, preVote: true })))
      .topics[0]?.partitions[0]?.voteGranted, true);
  } finally {
    controller.quorumState = originalQuorumState;
  }

  controller.quorumState = {
    ...originalQuorumState,
    leaderId: -1,
    votedId: 2,
    votedDirectoryId: 'AwMDAwMDAwMDAwMDAwMDAw',
  };
  try {
    assert.equal((await voteResult(voteRequest({ replicaEpoch: controller.epoch })))
      .topics[0]?.partitions[0]?.voteGranted, false);
  } finally {
    controller.quorumState = originalQuorumState;
  }

  const originalUpdateQuorumState = controller.updateQuorumState;
  controller.updateQuorumState = async (update) => {
    update({ ...controller.quorumState, leaderEpoch: controller.epoch + 1 });
  };
  try {
    assert.equal((await voteResult(voteRequest({ replicaEpoch: controller.epoch })))
      .topics[0]?.partitions[0]?.errorCode, 74);
  } finally {
    controller.updateQuorumState = originalUpdateQuorumState;
  }

  const beginRequest = (overrides = {}) => ({
    clusterId,
    voterId: identity.nodeId,
    topics: [{
      name: '__cluster_metadata',
      partitions: [{
        partitionIndex: 0,
        voterDirectoryId: identity.directoryId,
        leaderId: identity.nodeId,
        leaderEpoch: controller.epoch,
      }],
    }],
    leaderEndpoints: [],
    ...overrides,
  });
  const begin = async (request) => decodeBeginQuorumEpochResponse(
    await controller.handleBeginQuorumEpochRequest(request),
  );
  assert.equal((await begin(beginRequest())).topics[0]?.partitions[0]?.errorCode, 0);
  assert.equal((await begin(beginRequest({ clusterId: 'different-cluster' }))).errorCode, 104);
  assert.equal((await begin(beginRequest({ voterId: 99 }))).errorCode, 42);
  assert.equal((await begin(beginRequest({ topics: [] }))).errorCode, 42);
  assert.equal((await begin(beginRequest({ topics: [{
    name: '__cluster_metadata',
    partitions: [{
      partitionIndex: 0,
      voterDirectoryId: 'AgICAgICAgICAgICAgICAg',
      leaderId: identity.nodeId,
      leaderEpoch: controller.epoch,
    }],
  }] }))).errorCode, 125);
  assert.equal((await begin(beginRequest({ topics: [{
    name: '__cluster_metadata',
    partitions: [{
      partitionIndex: 0,
      voterDirectoryId: identity.directoryId,
      leaderId: identity.nodeId,
      leaderEpoch: controller.epoch - 1,
    }],
  }] }))).topics[0]?.partitions[0]?.errorCode, 74);

  const endRequest = (overrides = {}) => ({
    clusterId,
    topics: [{
      name: '__cluster_metadata',
      partitions: [{
        partitionIndex: 0,
        leaderId: controller.leaderId,
        leaderEpoch: controller.epoch,
        preferredCandidates: [],
      }],
    }],
    leaderEndpoints: [],
    ...overrides,
  });
  const end = async (request) => decodeEndQuorumEpochResponse(await controller.handleEndQuorumEpochRequest(request));
  controller.followerFetchTimer = setTimeout(() => {}, 60_000);
  assert.equal((await end(endRequest())).topics[0]?.partitions[0]?.errorCode, 0);
  assert.equal(controller.followerFetchTimer, undefined);
  clearTimeout(controller.electionTimer);
  controller.electionTimer = undefined;
  assert.equal((await end(endRequest({ clusterId: 'different-cluster' }))).errorCode, 104);
  assert.equal((await end(endRequest({ topics: [] }))).errorCode, 42);
  assert.equal((await end(endRequest({ topics: [{
    name: '__cluster_metadata',
    partitions: [{ partitionIndex: 0, leaderId: identity.nodeId, leaderEpoch: controller.epoch - 1, preferredCandidates: [] }],
  }] }))).topics[0]?.partitions[0]?.errorCode, 74);

  const fetchRequest = (overrides = {}) => ({
    clusterId,
    replicaId: 2,
    maxWaitMs: 0,
    minBytes: 0,
    maxBytes: 1_000_000,
    isolationLevel: 0,
    sessionId: 0,
    sessionEpoch: -1,
    topics: [{
      name: '__cluster_metadata',
      partitions: [{
        partitionIndex: 0,
        currentLeaderEpoch: controller.epoch,
        fetchOffset: logManager.metadataLogEndOffset,
        lastFetchedEpoch: logManager.metadataLogLastFetchedEpoch,
        logStartOffset: 0n,
        maxBytes: 1_000_000,
      }],
    }],
    ...overrides,
  });
  const fetch = async (request, signal = new AbortController().signal, responseBudget) => {
    const bytes = await controller.handleFetchRequestV12(request, logManager, signal, responseBudget);
    return bytes === null ? null : decodeRaftFetchResponseV12(bytes);
  };
  assert.equal((await fetch(fetchRequest())).topics[0]?.partitions[0]?.errorCode, 0);
  assert.equal((await fetch(fetchRequest({ clusterId: 'different-cluster' })))?.errorCode, 104);
  assert.equal((await fetch(fetchRequest({ isolationLevel: 1 })))?.errorCode, 42);
  assert.equal((await fetch(fetchRequest({ topics: [{
    name: '__cluster_metadata',
    partitions: [{
      partitionIndex: 0,
      currentLeaderEpoch: controller.epoch,
      fetchOffset: -1n,
      lastFetchedEpoch: 0,
      logStartOffset: 0n,
      maxBytes: 1_000_000,
    }],
  }] }))).topics[0]?.partitions[0]?.errorCode, 42);
  assert.equal((await fetch(fetchRequest({ topics: [{
    name: '__cluster_metadata',
    partitions: [{
      partitionIndex: 0,
      currentLeaderEpoch: controller.epoch - 1,
      fetchOffset: logManager.metadataLogEndOffset,
      lastFetchedEpoch: logManager.metadataLogLastFetchedEpoch,
      logStartOffset: 0n,
      maxBytes: 1_000_000,
    }],
  }] }))).topics[0]?.partitions[0]?.errorCode, 74);
  const baseFetchPartition = fetchRequest().topics[0]?.partitions[0];
  assert.ok(baseFetchPartition);
  const fetchForPartition = (partition) => fetchRequest({ topics: [{
    name: '__cluster_metadata', partitions: [partition],
  }] });

  const originalFetchMetadataLogForBudget = logManager.fetchMetadataLog;
  const budgetFetchArguments = [];
  const budgetReservations = [];
  logManager.fetchMetadataLog = async (...args) => {
    budgetFetchArguments.push(args);
    return { records: null };
  };
  try {
    const budgetResponse = await fetch(fetchForPartition({
      ...baseFetchPartition,
      fetchOffset: logManager.metadataLogStartOffset,
      maxBytes: 0x7fff_ffff,
    }), undefined, {
      maxResponseBytes: 4_096,
      reserveBytes: async (bytes) => budgetReservations.push(bytes),
      releaseBytes: () => {},
    });
    assert.equal(budgetResponse?.topics[0]?.partitions[0]?.errorCode, 0);
    assert.deepEqual(budgetReservations, [8_192]);
    assert.equal(budgetFetchArguments[0]?.[1], 3_072);
    assert.equal(budgetFetchArguments[0]?.[2], 3_072);
  } finally {
    logManager.fetchMetadataLog = originalFetchMetadataLogForBudget;
  }

  assert.equal((await fetch(fetchForPartition({
    ...baseFetchPartition, currentLeaderEpoch: controller.epoch + 1,
  }))).topics[0]?.partitions[0]?.errorCode, 75);
  assert.equal((await fetch(fetchForPartition({
    ...baseFetchPartition, lastFetchedEpoch: controller.epoch + 1,
  }))).topics[0]?.partitions[0]?.errorCode, 42);

  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  try {
    assert.equal((await fetch(fetchRequest())).topics[0]?.partitions[0]?.errorCode, 6);
  } finally {
    delete controller.isLeader;
  }

  Object.defineProperty(logManager, 'metadataLogStartOffset', { configurable: true, value: 1n });
  Object.defineProperty(logManager, 'latestMetadataSnapshot', {
    configurable: true, value: { endOffset: 1n, epoch: controller.epoch },
  });
  try {
    const snapshotFetch = await fetch(fetchForPartition({ ...baseFetchPartition, fetchOffset: 0n }));
    assert.deepEqual(snapshotFetch.topics[0]?.partitions[0]?.snapshotId, {
      endOffset: 1n, epoch: controller.epoch,
    });
  } finally {
    delete logManager.metadataLogStartOffset;
    delete logManager.latestMetadataSnapshot;
  }

  const originalValidateFetchOffset = logManager.validateMetadataFetchOffsetAndEpoch;
  logManager.validateMetadataFetchOffsetAndEpoch = () => ({ epoch: 0, endOffset: 0n });
  try {
    const diverging = await fetch(fetchRequest());
    assert.deepEqual(diverging.topics[0]?.partitions[0]?.divergingEpoch, { epoch: 0, endOffset: 0n });
  } finally {
    logManager.validateMetadataFetchOffsetAndEpoch = originalValidateFetchOffset;
  }

  const originalFetchMetadataLog = logManager.fetchMetadataLog;
  const originalWaitForDataAfter = logManager.waitForDataAfter;
  let waitCount = 0;
  logManager.fetchMetadataLog = async () => ({ records: null });
  logManager.waitForDataAfter = async () => {
    waitCount += 1;
    await new Promise((resolve) => setTimeout(resolve, 15));
  };
  try {
    await fetch(fetchRequest({ maxWaitMs: 5, minBytes: 1 }));
    assert.ok(waitCount > 0);
  } finally {
    logManager.fetchMetadataLog = originalFetchMetadataLog;
    logManager.waitForDataAfter = originalWaitForDataAfter;
  }
  const aborted = new AbortController();
  aborted.abort();
  assert.equal(await fetch(fetchRequest(), aborted.signal), null);
});

test('Controller Fetch API handles metadata versions, errors, snapshots and long polling', async (t) => {
  const { controller, logManager } = await createFixture(t);
  Object.defineProperty(controller, 'epoch', { configurable: true, value: Math.max(2, controller.epoch) });
  t.after(() => {delete controller.epoch;});
  const partition = {
    partitionIndex: 0,
    currentLeaderEpoch: controller.epoch,
    fetchOffset: logManager.metadataLogEndOffset,
    lastFetchedEpoch: logManager.metadataLogLastFetchedEpoch,
    logStartOffset: 0n,
    maxBytes: 1_000_000,
  };
  const request = (version = 17, changes = {}, partitionChanges = {}) => ({
    clusterId,
    replicaId: -1,
    maxWaitMs: 0,
    minBytes: 0,
    maxBytes: 1_000_000,
    isolationLevel: 0,
    sessionId: 0,
    sessionEpoch: -1,
    topics: [{
      name: version >= 13 ? null : '__cluster_metadata',
      ...(version >= 13 ? { topicId: metadataTopicId } : {}),
      partitions: [{ ...partition, ...partitionChanges }],
    }],
    ...changes,
  });
  const fetch = async (version, input, signal = new AbortController().signal, budget) => {
    const body = await controller.handleFetchApiRequest(version, input, logManager, signal, budget);
    return body === null ? null : decodeFetchResponse(version, body);
  };
  for (const version of [12, 13, 17, 18]) {
    const response = await fetch(version, request(version));
    assert.equal(response.topics[0].partitions[0].errorCode, 0);
    assert.equal(version >= 13 ? response.topics[0].topicId : response.topics[0].name,
      version >= 13 ? metadataTopicId : '__cluster_metadata');
    if (version >= 17) {assert.equal(response.nodeEndpoints[0].nodeId, controller.leaderId);}
  }
  assert.equal((await fetch(17, request(17, { clusterId: 'other' }))).errorCode, 104);
  for (const changes of [{ maxWaitMs: -1 }, { minBytes: -1 }, { maxBytes: -1 }, { isolationLevel: 1 }]) {
    assert.equal((await fetch(17, request(17, changes))).errorCode, 42);
  }
  for (const changes of [{ maxWaitMs: -1 }, { minBytes: -1 }, { maxBytes: -1 }, { isolationLevel: 1 }]) {
    assert.equal((await fetch(17, request(17, changes))).errorCode, 42);
  }
  assert.equal((await fetch(17, request(17, { topics: [] }))).errorCode, 42);
  assert.equal((await fetch(12, request(12, { topics: [{ name: 'other', partitions: [partition] }] }))).errorCode, 42);
  for (const changes of [{ fetchOffset: -1n }, { lastFetchedEpoch: -1 }, { maxBytes: -1 }]) {
    const response = await fetch(17, request(17, {}, changes));
    assert.equal(response.topics[0].partitions[0].errorCode, 42);
    assert.equal(response.topics[0].partitions[0].highWatermark, -1n);
  }
  assert.equal((await fetch(17, request(17, {}, { currentLeaderEpoch: controller.epoch - 1 })))
    .topics[0].partitions[0].errorCode, 74);
  assert.equal((await fetch(17, request(17, {}, { currentLeaderEpoch: controller.epoch + 1 })))
    .topics[0].partitions[0].errorCode, 75);
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  try {
    assert.equal((await fetch(17, request())).topics[0].partitions[0].errorCode, 6);
  } finally {
    delete controller.isLeader;
  }

  Object.defineProperty(logManager, 'metadataLogStartOffset', { configurable: true, value: 1n });
  Object.defineProperty(logManager, 'latestMetadataSnapshot', {
    configurable: true, value: { endOffset: 1n, epoch: controller.epoch },
  });
  try {
    assert.deepEqual((await fetch(17, request(17, {}, { fetchOffset: 0n }))).topics[0].partitions[0].snapshotId,
      { endOffset: 1n, epoch: controller.epoch });
    Object.defineProperty(logManager, 'latestMetadataSnapshot', { configurable: true, value: undefined });
    await assert.rejects(fetch(17, request(17, {}, { fetchOffset: 0n })), /no matching snapshot/u);
  } finally {
    delete logManager.metadataLogStartOffset;
    delete logManager.latestMetadataSnapshot;
  }

  const validate = logManager.validateMetadataFetchOffsetAndEpoch;
  const fetchLog = logManager.fetchMetadataLog;
  const wait = logManager.waitForDataAfter;
  const reservations = [];
  const releases = [];
  const budget = {
    maxResponseBytes: 4096,
    reserveBytes: async (bytes) => {reservations.push(bytes);},
    releaseBytes: (bytes) => {releases.push(bytes);},
  };
  try {
    logManager.validateMetadataFetchOffsetAndEpoch = () => ({ epoch: 0, endOffset: 0n });
    assert.deepEqual((await fetch(17, request())).topics[0].partitions[0].divergingEpoch,
      { epoch: 0, endOffset: 0n });
    logManager.validateMetadataFetchOffsetAndEpoch = () => undefined;
    logManager.fetchMetadataLog = async () => ({ oversizedBatch: true });
    assert.equal((await fetch(17, request())).topics[0].partitions[0].errorCode, 10);
    const offset = logManager.metadataLogStartOffset;
    assert.ok(offset < logManager.metadataLogEndOffset);
    let reads = 0;
    let waits = 0;
    logManager.fetchMetadataLog = async (_offset, maxBytes, maxDataBytes) => {
      assert.equal(maxBytes, 3072);
      assert.equal(maxDataBytes, 3072);
      return { records: Uint8Array.from(++reads === 1 ? [1] : [1, 2]) };
    };
    logManager.waitForDataAfter = async () => {waits += 1;};
    const response = await fetch(17, request(17, { maxWaitMs: 5000, minBytes: 2 }, { fetchOffset: offset }),
      undefined, budget);
    assert.deepEqual([...response.topics[0].partitions[0].records], [1, 2]);
    assert.equal(waits, 1);
    assert.deepEqual(reservations, [8192, 8192]);
    assert.deepEqual(releases, [8192]);
    const aborted = new AbortController();
    aborted.abort();
    assert.equal(await fetch(17, request(), aborted.signal), null);
  } finally {
    logManager.validateMetadataFetchOffsetAndEpoch = validate;
    logManager.fetchMetadataLog = fetchLog;
    logManager.waitForDataAfter = wait;
  }
});

test('metadata long polls release reservations when leadership changes or the request is cancelled', async (t) => {
  const { controller, logManager } = await createFixture(t);
  const initialState = controller.quorumState;
  const offset = logManager.metadataLogStartOffset;
  assert.ok(offset < logManager.metadataLogEndOffset);
  const partition = {
    partitionIndex: 0,
    currentLeaderEpoch: controller.epoch,
    fetchOffset: offset,
    lastFetchedEpoch: 0,
    logStartOffset: 0n,
    maxBytes: 4096,
  };
  const request = (version) => ({
    clusterId, replicaId: -1, maxWaitMs: 5000, minBytes: 2, maxBytes: 4096,
    isolationLevel: 0, sessionId: 0, sessionEpoch: -1,
    topics: [{
      name: version === 12 ? '__cluster_metadata' : null,
      ...(version === 12 ? {} : { topicId: metadataTopicId }),
      partitions: [partition],
    }],
  });
  const fetch = async (version, signal, budget) => {
    const body = version === 12
      ? await controller.handleFetchRequestV12(request(version), logManager, signal, budget)
      : await controller.handleFetchApiRequest(version, request(version), logManager, signal, budget);
    if (body === null) {return null;}
    return version === 12 ? decodeRaftFetchResponseV12(body) : decodeFetchResponse(version, body);
  };
  const original = {
    validate: logManager.validateMetadataFetchOffsetAndEpoch,
    fetch: logManager.fetchMetadataLog,
    wait: logManager.waitForDataAfter,
  };
  logManager.validateMetadataFetchOffsetAndEpoch = () => undefined;
  logManager.fetchMetadataLog = async () => ({ records: Uint8Array.of(1) });
  try {
    for (const version of [12, 17]) {
      for (const transition of ['new-epoch', 'lost-leadership', 'cancelled']) {
        controller.quorumState = initialState;
        const abort = new AbortController();
        const reservations = [];
        const releases = [];
        logManager.waitForDataAfter = async () => {
          if (transition === 'cancelled') {
            abort.abort();
          } else {
            controller.quorumState = {
              ...initialState,
              leaderId: -1,
              leaderEpoch: initialState.leaderEpoch + Number(transition === 'new-epoch'),
            };
          }
        };
        const response = await fetch(version, abort.signal, {
          maxResponseBytes: 4096,
          reserveBytes: async (bytes) => {reservations.push(bytes);},
          releaseBytes: (bytes) => {releases.push(bytes);},
        });
        assert.deepEqual(reservations, [8192]);
        assert.deepEqual(releases, [8192]);
        if (transition === 'cancelled') {
          assert.equal(response, null);
        } else {
          assert.equal(response.topics[0].partitions[0].errorCode, transition === 'new-epoch' ? 74 : 6);
        }
      }
      controller.quorumState = initialState;
      logManager.fetchMetadataLog = async () => ({ oversizedBatch: true });
      const response = await fetch(version, new AbortController().signal);
      assert.equal(response.topics[0].partitions[0].errorCode, 10);
      logManager.fetchMetadataLog = async () => ({ records: Uint8Array.of(1) });
    }
  } finally {
    controller.quorumState = initialState;
    logManager.validateMetadataFetchOffsetAndEpoch = original.validate;
    logManager.fetchMetadataLog = original.fetch;
    logManager.waitForDataAfter = original.wait;
  }
});

test('Raft follower fetches metadata records, truncates divergence, and installs snapshot chunks', async () => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-raft-controller-follower-fetch-'));
  const logDirectory = join(root, 'store');
  const voters = [
    {
      nodeId: 1, directoryId: clusterId,
      endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19401 }],
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
    },
    {
      nodeId: 2, directoryId: incarnationId,
      endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19402 }],
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
    },
  ];
  const identity = await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1, controllerVoters: voters });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  await logManager.createTopicIfAbsent('orders', 1, 100);
  const controller = await KafkaRaftController.open({ logDirectory, identity });
  await controller.start(logManager);
  const originalFetchMetadataLog = KafkaRaftPeerClient.prototype.fetchMetadataLog;
  const originalFetchMetadataSnapshot = KafkaRaftPeerClient.prototype.fetchMetadataSnapshot;
  const originalAppendMetadataLogAsFollower = logManager.appendMetadataLogAsFollower;
  const originalTruncateMetadataLog = logManager.truncateMetadataLog;
  const originalInstallMetadataSnapshot = logManager.installMetadataSnapshot;
  let fetchResponse;
  let snapshotResponse;
  let beforeFetchMetadataLog;
  let appended = 0;
  let truncated;
  const fetchRequests = [];
  KafkaRaftPeerClient.prototype.fetchMetadataLog = async function fetchMetadataLog(request) {
    fetchRequests.push(request);
    if (fetchResponse instanceof Error) {throw fetchResponse;}
    await beforeFetchMetadataLog?.();
    return fetchResponse;
  };
  KafkaRaftPeerClient.prototype.fetchMetadataSnapshot = async function fetchMetadataSnapshot() {
    if (snapshotResponse instanceof Error) {throw snapshotResponse;}
    return snapshotResponse;
  };
  logManager.appendMetadataLogAsFollower = async () => {
    appended += 1;
    return logManager.metadataLogEndOffset;
  };
  logManager.truncateMetadataLog = async (offset) => {
    truncated = offset;
  };
  const fetchResult = (partition = {}, response = {}) => ({
    errorCode: 0,
    sessionId: 0,
    topics: [{ name: '__cluster_metadata', partitions: [{
      partitionIndex: 0,
      errorCode: 0,
      highWatermark: logManager.metadataLogHighWatermark,
      lastStableOffset: logManager.metadataLogHighWatermark,
      logStartOffset: logManager.metadataLogStartOffset,
      currentLeaderId: 2,
      currentLeaderEpoch: controller.epoch,
      preferredReadReplica: -1,
      records: null,
      ...partition,
    }] }],
    ...response,
  });
  const setLeader = async (leaderId = 2, leaderEpoch = 2) => {
    await controller.updateQuorumState((state) => ({
      ...state,
      leaderId,
      leaderEpoch,
      votedId: leaderId,
      votedDirectoryId: voters.find(({ nodeId }) => nodeId === leaderId)?.directoryId ?? clusterId,
    }));
  };
  const clearScheduledWork = () => {
    clearTimeout(controller.electionTimer);
    clearTimeout(controller.followerFetchTimer);
    controller.electionTimer = undefined;
    controller.followerFetchTimer = undefined;
  };

  try {
    clearScheduledWork();
    const activeLogManager = controller.logManager;
    controller.logManager = undefined;
    await controller.fetchMetadataFromLeader();
    controller.logManager = activeLogManager;
    await setLeader(1, 1);
    await controller.fetchMetadataFromLeader();
    await setLeader(-1, 1);
    await controller.fetchMetadataFromLeader();
    await setLeader();

    fetchResponse = fetchResult();
    beforeFetchMetadataLog = async () => {
      beforeFetchMetadataLog = undefined;
      await setLeader(1, controller.epoch);
    };
    await controller.fetchMetadataFromLeader();
    assert.equal(controller.leaderId, 1);
    await setLeader(2, controller.epoch);
    clearScheduledWork();

    fetchResponse = new Error('peer is unavailable');
    await controller.fetchMetadataFromLeader();
    fetchResponse = { errorCode: 0, sessionId: 0, topics: [] };
    await assert.rejects(controller.fetchMetadataFromLeader(), /omitted its partition/u);
    fetchResponse = fetchResult({}, { errorCode: 42 });
    await controller.fetchMetadataFromLeader();
    fetchResponse = fetchResult({ errorCode: 42 });
    await controller.fetchMetadataFromLeader();
    fetchResponse = fetchResult({ currentLeaderId: 1 });
    await controller.fetchMetadataFromLeader();
    fetchResponse = fetchResult({ currentLeaderEpoch: 1 });
    await controller.fetchMetadataFromLeader();

    fetchResponse = fetchResult({ currentLeaderEpoch: 3 });
    await controller.fetchMetadataFromLeader();
    assert.equal(controller.epoch, 3);
    clearScheduledWork();
    await setLeader(2, 3);

    fetchResponse = fetchResult({ currentLeaderId: 99, currentLeaderEpoch: 4 });
    await controller.fetchMetadataFromLeader();
    assert.equal(controller.epoch, 3);

    fetchResponse = fetchResult({ snapshotId: { endOffset: -1n, epoch: 1 } });
    await assert.rejects(controller.fetchMetadataFromLeader(), /invalid snapshot ID/u);
    fetchResponse = fetchResult({ snapshotId: { endOffset: 0n, epoch: -1 } });
    await assert.rejects(controller.fetchMetadataFromLeader(), /invalid snapshot ID/u);
    const localEndOffset = logManager.metadataLogEndOffset;
    fetchResponse = fetchResult({ divergingEpoch: { epoch: 1, endOffset: localEndOffset + 1n } });
    await controller.fetchMetadataFromLeader();
    assert.equal(truncated, localEndOffset);
    if (logManager.metadataLogHighWatermark > 0n) {
      fetchResponse = fetchResult({ divergingEpoch: { epoch: 1, endOffset: logManager.metadataLogHighWatermark - 1n } });
      await assert.rejects(controller.fetchMetadataFromLeader(), /below the follower high watermark/u);
    }
    fetchResponse = fetchResult({ divergingEpoch: { epoch: 1, endOffset: logManager.metadataLogEndOffset } });
    await controller.fetchMetadataFromLeader();
    assert.equal(truncated, logManager.metadataLogEndOffset);

    fetchResponse = fetchResult({ highWatermark: logManager.metadataLogEndOffset + 10n });
    await controller.fetchMetadataFromLeader();
    assert.equal(logManager.metadataLogHighWatermark, logManager.metadataLogEndOffset);
    if (logManager.metadataLogHighWatermark > 0n) {
      fetchResponse = fetchResult({ highWatermark: logManager.metadataLogHighWatermark - 1n });
      await controller.fetchMetadataFromLeader();
      assert.equal(logManager.metadataLogHighWatermark, logManager.metadataLogEndOffset);
    }

    fetchResponse = fetchResult({ records: Uint8Array.of(1), highWatermark: logManager.metadataLogEndOffset });
    await controller.fetchMetadataFromLeader();
    assert.equal(appended, 1);
    assert.equal(logManager.metadataLogHighWatermark, logManager.metadataLogEndOffset);
    fetchResponse = fetchResult({ records: new Uint8Array(), highWatermark: logManager.metadataLogEndOffset });
    await controller.fetchMetadataFromLeader();

    const snapshotId = { endOffset: logManager.metadataLogEndOffset + 1n, epoch: 1 };
    fetchResponse = fetchResult({ snapshotId });
    let installedSnapshot;
    logManager.installMetadataSnapshot = async (id, readChunk, canInstall) => {
      installedSnapshot = id;
      assert.equal(canInstall(), true);
      await readChunk(0n, 1_024);
    };
    snapshotResponse = {
      errorCode: 0,
      sessionId: 0,
      topics: [{ name: '__cluster_metadata', partitions: [{
        partitionIndex: 0,
        errorCode: 0,
        currentLeaderId: 2,
        currentLeaderEpoch: controller.epoch,
        snapshotId,
        size: 1n,
        position: 0n,
        records: Uint8Array.of(2),
      }] }],
    };
    await controller.fetchMetadataFromLeader();
    assert.deepEqual(installedSnapshot, snapshotId);

    const snapshotResult = (partition = {}, response = {}) => ({
      errorCode: 0,
      sessionId: 0,
      topics: [{ name: '__cluster_metadata', partitions: [{
        partitionIndex: 0,
        errorCode: 0,
        currentLeaderId: 2,
        currentLeaderEpoch: controller.epoch,
        snapshotId,
        size: 1n,
        position: 0n,
        records: Uint8Array.of(2),
        ...partition,
      }] }],
      ...response,
    });

    snapshotResponse = new Error('snapshot peer is unavailable');
    await controller.fetchMetadataFromLeader();
    snapshotResponse = { errorCode: 0, sessionId: 0, topics: [] };
    await assert.rejects(controller.fetchMetadataFromLeader(), /omitted its partition/u);

    for (const [partition, response] of [
      [{}, { errorCode: 42 }],
      [{ errorCode: 42 }, {}],
      [{ currentLeaderId: 1 }, {}],
      [{ currentLeaderEpoch: controller.epoch - 1 }, {}],
      [{ snapshotId: { endOffset: snapshotId.endOffset + 1n, epoch: snapshotId.epoch } }, {}],
      [{ snapshotId: { endOffset: snapshotId.endOffset, epoch: snapshotId.epoch + 1 } }, {}],
    ]) {
      snapshotResponse = snapshotResult(partition, response);
      await controller.fetchMetadataFromLeader();
    }

    snapshotResponse = snapshotResult({ currentLeaderEpoch: controller.epoch + 1 });
    await controller.fetchMetadataFromLeader();
    assert.equal(controller.epoch, 4);
    clearScheduledWork();
    await setLeader(2, controller.epoch);

    let cancelledSnapshotCanInstall;
    logManager.installMetadataSnapshot = async (_id, _readChunk, canInstall) => {
      await setLeader(1, controller.epoch);
      cancelledSnapshotCanInstall = canInstall();
    };
    fetchResponse = fetchResult({ snapshotId });
    snapshotResponse = snapshotResult();
    await controller.fetchMetadataFromLeader();
    assert.equal(cancelledSnapshotCanInstall, false);
    await setLeader(2, controller.epoch);

    let snapshotReadRejected = false;
    logManager.installMetadataSnapshot = async (_id, readChunk) => {
      await setLeader(1, controller.epoch);
      try {
        await readChunk(0n, 1_024);
      } catch {
        snapshotReadRejected = true;
      }
    };
    fetchResponse = fetchResult({ snapshotId });
    await controller.fetchMetadataFromLeader();
    assert.equal(snapshotReadRejected, true);
    await setLeader(2, controller.epoch);

    logManager.installMetadataSnapshot = async () => {
      throw new Error('snapshot installation failed');
    };
    fetchResponse = fetchResult({ snapshotId });
    snapshotResponse = snapshotResult();
    await assert.rejects(controller.fetchMetadataFromLeader(), /snapshot installation failed/u);
    assert.ok(fetchRequests.length > 0);
  } finally {
    clearScheduledWork();
    KafkaRaftPeerClient.prototype.fetchMetadataLog = originalFetchMetadataLog;
    KafkaRaftPeerClient.prototype.fetchMetadataSnapshot = originalFetchMetadataSnapshot;
    logManager.appendMetadataLogAsFollower = originalAppendMetadataLogAsFollower;
    logManager.truncateMetadataLog = originalTruncateMetadataLog;
    logManager.installMetadataSnapshot = originalInstallMetadataSnapshot;
    await controller.close();
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('Raft controller fetches metadata snapshot chunks and reports snapshot errors', async (t) => {
  const { identity, logManager, controller } = await createFixture(t, {
    metadataSnapshotMaxRecordBytesBetweenSnapshots: 1n,
  });
  if (!logManager.latestMetadataSnapshot) {
    assert.equal(await logManager.maybeCreateMetadataSnapshot(), true);
  }
  const snapshot = logManager.latestMetadataSnapshot;
  assert.ok(snapshot);

  const request = (overrides = {}) => encodeFetchSnapshotRequest(1, {
    clusterId,
    replicaId: 2,
    maxBytes: 1_000_000,
    topics: [{ name: '__cluster_metadata', partitions: [{
      partitionIndex: 0,
      currentLeaderEpoch: controller.epoch,
      snapshotId: { endOffset: snapshot.endOffset, epoch: snapshot.epoch },
      position: 0n,
    }] }],
    ...overrides,
  });
  const fetch = async (body) => decodeFetchSnapshotResponse(1,
    await controller.handleFetchSnapshotRequest(1, body, logManager, 1_000_000));

  await assert.rejects(controller.handleFetchSnapshotRequest(2, new Uint8Array(), logManager, 1_000_000),
    /FetchSnapshot API version 2/u);
  assert.equal((await fetch(request({ clusterId: 'another-cluster' }))).errorCode, 104);
  assert.equal((await fetch(request({ maxBytes: -1 }))).errorCode, 42);
  assert.equal((await fetch(request({ topics: [] }))).errorCode, 42);

  const wrongTopic = await fetch(request({ topics: [{
    name: 'orders',
    partitions: [{
      partitionIndex: 1,
      currentLeaderEpoch: controller.epoch,
      snapshotId: { endOffset: snapshot.endOffset, epoch: snapshot.epoch },
      position: 0n,
    }],
  }] }));
  assert.equal(wrongTopic.topics[0]?.partitions[0]?.errorCode, 3);

  const oldLeader = await fetch(request({ topics: [{
    name: '__cluster_metadata',
    partitions: [{
      partitionIndex: 0,
      currentLeaderEpoch: controller.epoch - 1,
      snapshotId: { endOffset: snapshot.endOffset, epoch: snapshot.epoch },
      position: 0n,
    }],
  }] }));
  assert.equal(oldLeader.topics[0]?.partitions[0]?.errorCode, 74);

  const futureLeader = await fetch(request({ topics: [{
    name: '__cluster_metadata',
    partitions: [{
      partitionIndex: 0,
      currentLeaderEpoch: controller.epoch + 1,
      snapshotId: { endOffset: snapshot.endOffset, epoch: snapshot.epoch },
      position: 0n,
    }],
  }] }));
  assert.equal(futureLeader.topics[0]?.partitions[0]?.errorCode, 42);

  const missingSnapshot = await fetch(request({ topics: [{
    name: '__cluster_metadata',
    partitions: [{
      partitionIndex: 0,
      currentLeaderEpoch: controller.epoch,
      snapshotId: { endOffset: snapshot.endOffset + 1n, epoch: snapshot.epoch },
      position: 0n,
    }],
  }] }));
  assert.equal(missingSnapshot.topics[0]?.partitions[0]?.errorCode, 98);

  const negativePosition = await fetch(request({ topics: [{
    name: '__cluster_metadata',
    partitions: [{
      partitionIndex: 0,
      currentLeaderEpoch: controller.epoch,
      snapshotId: { endOffset: snapshot.endOffset, epoch: snapshot.epoch },
      position: -1n,
    }],
  }] }));
  assert.equal(negativePosition.topics[0]?.partitions[0]?.errorCode, 99);

  const originalReadSnapshotChunk = logManager.readMetadataSnapshotChunk;
  logManager.readMetadataSnapshotChunk = async () => undefined;
  try {
    assert.equal((await fetch(request())).topics[0]?.partitions[0]?.errorCode, 98);
  } finally {
    logManager.readMetadataSnapshotChunk = originalReadSnapshotChunk;
  }

  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  try {
    assert.equal((await fetch(request())).topics[0]?.partitions[0]?.errorCode, 6);
  } finally {
    delete controller.isLeader;
  }

  const outOfRange = await fetch(request({ topics: [{
    name: '__cluster_metadata',
    partitions: [{
      partitionIndex: 0,
      currentLeaderEpoch: controller.epoch,
      snapshotId: { endOffset: snapshot.endOffset, epoch: snapshot.epoch },
      position: snapshot.sizeBytes,
    }],
  }] }));
  assert.equal(outOfRange.topics[0]?.partitions[0]?.errorCode, 99);
  assert.equal(outOfRange.topics[0]?.partitions[0]?.size, snapshot.sizeBytes);

  const valid = await fetch(request());
  assert.equal(valid.errorCode, 0);
  assert.equal(valid.topics[0]?.partitions[0]?.errorCode, 0);
  assert.ok(valid.topics[0]?.partitions[0]?.records?.byteLength);
  assert.equal(valid.nodeEndpoints?.[0]?.nodeId, identity.nodeId);
});

test('Raft controller reconciles local voter registration and joins through the leader', async (t) => {
  const { identity, controller } = await createFixture(t);
  const local = { ...identity.controllerVoters[0], minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1 };
  const remote = {
    ...local, nodeId: 2, directoryId: incarnationId,
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19094 }],
  };
  const endpoints = [{ name: 'CONTROLLER', host: '127.0.0.1', port: 19095 }];
  const saved = {
    logManager: controller.logManager, quorumState: controller.quorumState,
    localControllerEndpoints: controller.localControllerEndpoints, autoJoinEnabled: controller.autoJoinEnabled,
    createPeerClient: controller.createPeerClient, fetchMetadataFromLeader: controller.fetchMetadataFromLeader,
    voters: Object.getOwnPropertyDescriptor(controller, 'currentVoters'),
  };
  let voters = [local];
  let kraftVersion = 1;
  let responseCode = 0;
  let fail = false;
  const writes = [];
  const calls = [];
  let fetched = 0;
  const log = {
    voterSetRecordOffset: 1n, metadataLogHighWatermark: 2n,
    getFinalizedFeatureLevels: () => new Map([['kraft.version', kraftVersion]]),
    async appendControllerVoterSet(value) {writes.push(value);},
  };
  const peer = Object.fromEntries(['updateRaftVoter', 'addRaftVoter', 'removeRaftVoter'].map((method) => [
    method, async (request) => {
      calls.push([method, request]);
      if (fail) {throw new Error('leader unavailable');}
      return { errorCode: responseCode };
    },
  ]));
  Object.defineProperty(controller, 'currentVoters', { configurable: true, get: () => voters });
  controller.logManager = log;
  controller.localControllerEndpoints = endpoints;
  controller.autoJoinEnabled = true;
  controller.createPeerClient = () => peer;
  controller.fetchMetadataFromLeader = async () => {fetched += 1;};
  try {
    controller.quorumState = { ...saved.quorumState, leaderId: local.nodeId };
    await controller.tryAutoJoinController();
    assert.deepEqual(writes[0][0].endpoints, endpoints);
    log.voterSetRecordOffset = 2n;
    await controller.tryAutoJoinController();
    assert.equal(writes.length, 1);
    kraftVersion = 0;
    await controller.tryAutoJoinController();
    assert.deepEqual(controller.legacyVoterOverrides.get(local.nodeId).endpoints, endpoints);
    kraftVersion = 1;
    controller.quorumState = { ...saved.quorumState, leaderId: remote.nodeId };
    voters = [local, remote];
    await controller.tryAutoJoinController();
    assert.equal(calls.at(-1)[0], 'updateRaftVoter');
    assert.equal(fetched, 1);
    responseCode = 42;
    await controller.tryAutoJoinController();
    fail = true;
    await controller.tryAutoJoinController();
    assert.equal(fetched, 1);
    fail = false;
    responseCode = 0;
    voters = [remote];
    await controller.tryAutoJoinController();
    assert.equal(calls.at(-1)[0], 'addRaftVoter');
    assert.equal(calls.at(-1)[1].voterDirectoryId, identity.directoryId);
    assert.equal(fetched, 2);
    voters = [remote, { ...local, directoryId: 'AwMDAwMDAwMDAwMDAwMDAw' }];
    responseCode = 127;
    await controller.tryAutoJoinController();
    assert.equal(calls.at(-1)[0], 'removeRaftVoter');
    assert.equal(fetched, 3);
    responseCode = 42;
    await controller.tryAutoJoinController();
    assert.equal(fetched, 3);
    controller.autoJoinEnabled = false;
    const count = calls.length;
    await controller.tryAutoJoinController();
    assert.equal(calls.length, count);
    assert.equal(controller.controllerVoterUpdateInProgress, false);

    controller.autoJoinEnabled = true;
    kraftVersion = 2;
    await controller.tryAutoJoinController();
    kraftVersion = 1;
    voters = [];
    await controller.tryAutoJoinController();
    voters = [{ ...remote, endpoints: [] }];
    await controller.tryAutoJoinController();
    assert.equal(calls.length, count);

    fail = true;
    voters = [remote];
    await controller.tryAutoJoinController();
    assert.equal(calls.at(-1)[0], 'addRaftVoter');
    voters = [remote, { ...local, directoryId: 'AwMDAwMDAwMDAwMDAwMDAw' }];
    await controller.tryAutoJoinController();
    assert.equal(calls.at(-1)[0], 'removeRaftVoter');
    assert.equal(fetched, 3);
    assert.equal(controller.controllerVoterUpdateInProgress, false);
  } finally {
    Object.assign(controller, {
      logManager: saved.logManager, quorumState: saved.quorumState,
      localControllerEndpoints: saved.localControllerEndpoints, autoJoinEnabled: saved.autoJoinEnabled,
      createPeerClient: saved.createPeerClient, fetchMetadataFromLeader: saved.fetchMetadataFromLeader,
    });
    controller.legacyVoterOverrides.delete(local.nodeId);
    if (saved.voters) {Object.defineProperty(controller, 'currentVoters', saved.voters);}
    else {delete controller.currentVoters;}
  }
});

test('Raft controller learns voter endpoints from a bootstrap quorum', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  const saved = {
    bootstrapEndpoints: controller.bootstrapEndpoints, createPeerClient: controller.createPeerClient,
    scheduleFollowerFetch: controller.scheduleFollowerFetch,
    identity: controller.identity, voters: Object.getOwnPropertyDescriptor(logManager, 'controllerVoters'),
  };
  const bootstrap = { name: 'CONTROLLER', host: '127.0.0.1', port: 19094 };
  const remote = { name: 'CONTROLLER', host: '127.0.0.1', port: 19095 };
  const epoch = controller.epoch + 1;
  let response = { errorCode: 1, topics: [] };
  let scheduled = 0;
  controller.discoveredVoters = [];
  controller.identity = { ...identity, controllerVoters: [] };
  controller.bootstrapEndpoints = [bootstrap];
  Object.defineProperty(logManager, 'controllerVoters', { configurable: true, value: [] });
  controller.createPeerClient = (endpoint) => {
    assert.deepEqual(endpoint, bootstrap);
    return { describeMetadataQuorum: async () => response };
  };
  controller.scheduleFollowerFetch = () => {scheduled += 1;};
  try {
    assert.equal(await controller.discoverLeader(), false);
    response = {
      errorCode: 0,
      topics: [{ name: '__cluster_metadata', partitions: [{
        partitionIndex: 0, errorCode: 0, leaderId: 2, leaderEpoch: epoch,
        currentVoters: [
          { replicaId: identity.nodeId, replicaDirectoryId: identity.directoryId },
          { replicaId: 2, replicaDirectoryId: incarnationId },
          { replicaId: 3 },
          { replicaId: 4, replicaDirectoryId: 'AwMDAwMDAwMDAwMDAwMDAw' },
        ],
      }] }],
      nodes: [
        { nodeId: identity.nodeId, listeners: [identity.controllerEndpoint] },
        { nodeId: 2, listeners: [remote] },
        { nodeId: 3, listeners: [bootstrap] },
        { nodeId: 4, listeners: [{ name: 'OTHER', host: '127.0.0.1', port: 19096 }] },
      ],
    };
    assert.equal(await controller.discoverLeader(), true);
    assert.deepEqual(controller.discoveredVoters.map(({ nodeId }) => nodeId), [identity.nodeId, 2]);
    assert.deepEqual(controller.discoveredVoters[1].endpoints, [remote]);
    assert.deepEqual(controller.currentVoters, controller.discoveredVoters);
    Object.defineProperty(logManager, 'controllerVoters', { configurable: true, value: identity.controllerVoters });
    assert.deepEqual(controller.currentVoters, identity.controllerVoters);
    assert.equal(controller.leaderId, 2);
    assert.equal(controller.epoch, epoch);
    assert.equal(scheduled, 1);
  } finally {
    Object.assign(controller, {
      bootstrapEndpoints: saved.bootstrapEndpoints, createPeerClient: saved.createPeerClient,
      scheduleFollowerFetch: saved.scheduleFollowerFetch, identity: saved.identity,
    });
    controller.discoveredVoters = [];
    if (saved.voters) {Object.defineProperty(logManager, 'controllerVoters', saved.voters);}
    else {delete logManager.controllerVoters;}
  }
});

test('Raft controller resumes preferred leader elections after the per-check limit', async (t) => {
  const { identity, logManager, controller } = await createFixture(t);
  const topicId = logManager.getTopicId('orders');
  const base = logManager.getPartitionRecord(topicId, 0);
  const partitions = Array.from({ length: 1001 }, (_, partitionId) => ({
    ...base, partitionId, replicas: [identity.nodeId, 2], isr: [identity.nodeId, 2], leader: 2,
  }));
  const saved = {
    active: controller.isReplicaMetadataActive, fresh: controller.isReplicaContactFresh,
    records: logManager.getCommittedPartitionRecords, commit: logManager.commitPartitionChanges,
  };
  const changes = [];
  let remaining = partitions;
  controller.isReplicaMetadataActive = () => true;
  controller.isReplicaContactFresh = () => true;
  logManager.getCommittedPartitionRecords = () => remaining;
  logManager.commitPartitionChanges = async (requests) => {
    changes.push(...requests);
    return requests.map(() => ({ status: 'updated' }));
  };
  try {
    controller.preferredLeaderElectionCheckPending = true;
    await controller.checkPartitionLeadership();
    assert.equal(changes.length, 1000);
    assert.ok(changes.every(({ leader }) => leader === identity.nodeId));
    assert.equal(controller.preferredLeaderElectionCheckPending, true);
    remaining = partitions.slice(1000);
    await controller.checkPartitionLeadership();
    assert.equal(changes.at(-1).partitionId, 1000);
    assert.equal(controller.preferredLeaderElectionCheckPending, false);
  } finally {
    controller.isReplicaMetadataActive = saved.active;
    controller.isReplicaContactFresh = saved.fresh;
    logManager.getCommittedPartitionRecords = saved.records;
    logManager.commitPartitionChanges = saved.commit;
  }
});

test('controller tracks voter contact against the current directory identity', async (t) => {
  const { identity, controller } = await createFixture(t);
  const local = identity.controllerVoters[0];
  const remote = { ...local, nodeId: 2, directoryId: 'AgICAgICAgICAgICAgICAg' };
  const original = Object.getOwnPropertyDescriptor(controller, 'currentVoters');
  Object.defineProperty(controller, 'currentVoters', { configurable: true, value: [local, remote] });
  try {
    assert.equal(controller.isReplicaContactFresh(identity.nodeId), controller.hasCurrentMetadataLeader);
    controller.voterLastContactAt.set(remote.nodeId, Date.now());
    assert.equal(controller.isReplicaContactFresh(remote.nodeId), false);
    controller.replicaFetchDirectoryIds.set(remote.nodeId, remote.directoryId);
    assert.equal(controller.isReplicaContactFresh(remote.nodeId), true);
    controller.voterLastContactAt.set(remote.nodeId, 0);
    assert.equal(controller.isReplicaContactFresh(remote.nodeId), false);
    controller.voterLastContactAt.delete(remote.nodeId);
    assert.equal(controller.isReplicaContactFresh(remote.nodeId), false);
  } finally {
    if (original) {Object.defineProperty(controller, 'currentVoters', original);}
    else {delete controller.currentVoters;}
  }
});

test('expired broker sessions retry fencing and preserve newer registrations', async (t) => {
  const { controller, logManager } = await createFixture(t);
  const registrations = [
    { brokerId: 2, brokerEpoch: 1n, fenced: false },
    { brokerId: 3, brokerEpoch: 2n, fenced: false },
    { brokerId: 4, brokerEpoch: 3n, fenced: false },
    { brokerId: 5, brokerEpoch: 4n, fenced: true },
  ];
  const now = Date.now();
  const expired = now - 60_000;
  const writes = [];
  let fail = true;
  const list = t.mock.method(logManager, 'getBrokerRegistrations', () => registrations);
  const applied = t.mock.method(logManager, 'getAppliedBrokerRegistration', (id) =>
    id === 3 ? { ...registrations[1], brokerEpoch: 9n } : registrations.find((entry) => entry.brokerId === id));
  const append = t.mock.method(logManager, 'appendBrokerRegistrationChangeRecord', async (record) => {
    writes.push(record);
    if (fail) {throw new Error('metadata unavailable');}
  });
  try {
    for (const id of [2, 3, 5]) {
      controller.brokerLastContactAt.set(id, expired);
      controller.brokerMetadataOffsets.set(id, 1n);
      controller.brokerControlledShutdownOffsets.set(id, 1n);
    }
    controller.brokerLastContactAt.set(4, now);
    await controller.fenceOneExpiredBroker();
    assert.equal(controller.brokerLastContactAt.get(2), expired);
    fail = false;
    await controller.fenceOneExpiredBroker();
    assert.deepEqual(writes.map(({ brokerId, brokerEpoch, fenced }) => [brokerId, brokerEpoch, fenced]),
      [[2, 1n, 1], [2, 1n, 1]]);
    assert.equal(controller.brokerLastContactAt.has(2), false);
    assert.equal(controller.brokerMetadataOffsets.has(2), false);
    assert.equal(controller.brokerControlledShutdownOffsets.has(2), false);
    await controller.fenceOneExpiredBroker();
    assert.equal(controller.brokerLastContactAt.has(3), true);
    assert.equal(controller.brokerLastContactAt.has(4), true);
    assert.equal(controller.brokerLastContactAt.has(5), false);
    assert.equal(writes.length, 2);
  } finally {
    append.mock.restore();
    applied.mock.restore();
    list.mock.restore();
  }
});

test('controller schedules preferred and unclean elections at their configured intervals', async (t) => {
  const { logManager, controller } = await createFixture(t);
  const registration = { brokerId: 1, inControlledShutdown: true };
  const registrations = logManager.getBrokerRegistrations;
  logManager.getBrokerRegistrations = () => [registration];
  try {
    controller.resetBrokerHeartbeatSessions(logManager);
    assert.equal(controller.brokerMetadataOffsets.get(registration.brokerId), 0n);
    assert.equal(controller.brokerControlledShutdownOffsets.get(registration.brokerId),
      logManager.metadataLogHighWatermark);
  } finally {
    logManager.getBrokerRegistrations = registrations;
  }

  controller.nextPreferredLeaderElectionCheckAt = 0;
  controller.nextUncleanLeaderElectionCheckAt = 0;
  assert.equal(controller.shouldCheckPreferredLeaderElection(), false);
  assert.equal(controller.shouldCheckPreferredLeaderElection(), false);
  assert.equal(controller.shouldCheckUncleanLeaderElection(), false);
  assert.equal(controller.shouldCheckUncleanLeaderElection(), false);
  controller.nextPreferredLeaderElectionCheckAt = 1;
  controller.nextUncleanLeaderElectionCheckAt = 1;
  assert.equal(controller.shouldCheckPreferredLeaderElection(), true);
  assert.equal(controller.shouldCheckUncleanLeaderElection(), true);
  assert.equal(controller.shouldCheckPreferredLeaderElection(), false);
  assert.equal(controller.shouldCheckUncleanLeaderElection(), false);
});

test('static quorum uses legacy epoch messages and keeps preferred rebalancing disabled', async (t) => {
  const endpoint = { name: 'CONTROLLER', host: '127.0.0.1', port: 19093 };
  const { identity, controller } = await createFixture(t, {}, {
    kraftVersion: 0,
    staticControllerVoters: [{ nodeId: 1, endpoints: [endpoint] }],
  }, { autoLeaderRebalanceEnabled: false });
  assert.equal(identity.kraftVersion, 0);
  assert.equal(controller.isLeader, true);
  controller.nextPreferredLeaderElectionCheckAt = 1;
  assert.equal(controller.shouldCheckPreferredLeaderElection(), false);

  const local = controller.currentVoters[0];
  const remote = { ...local, nodeId: 2, endpoints: [{ ...endpoint, port: 19094 }] };
  const originalVoters = Object.getOwnPropertyDescriptor(controller, 'currentVoters');
  const createPeerClient = controller.createPeerClient;
  const calls = [];
  Object.defineProperty(controller, 'currentVoters', { configurable: true, value: [local, remote] });
  controller.createPeerClient = () => ({
    async beginQuorumEpoch(request) {
      calls.push(['begin', request]);
      return { errorCode: 0, topics: [{ partitions: [{
        errorCode: 0, leaderId: identity.nodeId, leaderEpoch: controller.epoch,
      }] }] };
    },
    async endQuorumEpoch(request) {calls.push(['end', request]);},
    async describeMetadataQuorum() {return { errorCode: 42, topics: [] };},
    async requestVote() {throw new Error('Static quorum must not use pre-votes');},
  });
  try {
    await controller.sendBeginQuorumEpochRequests();
    await controller.sendEndQuorumEpochRequests();
    assert.equal(calls[0][1].apiVersion, 0);
    assert.equal(calls[1][1].apiVersion, 0);
    assert.deepEqual(calls[1][1].topics[0].partitions[0].preferredSuccessors, [2]);
    assert.equal(await controller.discoverLeader(), false);
  } finally {
    controller.createPeerClient = createPeerClient;
    if (originalVoters) {Object.defineProperty(controller, 'currentVoters', originalVoters);}
    else {delete controller.currentVoters;}
  }
});
