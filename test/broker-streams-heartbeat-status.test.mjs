import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaGroupAdminCoordinator } from '../dist/broker/group-admin-coordinator.js';
import { newStreamsGroupMemberState, newStreamsGroupState } from '../dist/broker/streams-group-state.js';
import {
  copyStreamsGroupShutdownRequest, kafkaStreamsGroupHeartbeatStatus, recordStreamsGroupShutdownRequest,
} from '../dist/broker/streams-group-heartbeat-status.js';

test('Streams heartbeat reports shutdown and missing rack-aware tags by version', () => {
  const group = {};
  recordStreamsGroupShutdownRequest(group, { memberId: 'a', shutdownApplication: false });
  assert.equal(group.shutdownRequestMemberId, undefined);
  recordStreamsGroupShutdownRequest(group, { memberId: 'a', shutdownApplication: true });
  const copy = {};
  copyStreamsGroupShutdownRequest(copy, group);
  copyStreamsGroupShutdownRequest(undefined, group);
  assert.equal(copy.shutdownRequestMemberId, 'a');
  const member = { metadata: { clientTags: [{ key: 'zone' }, { key: 'client.tag.rack' }] } };
  const options = { apiVersion: 1, member, shutdownRequested: true,
    requiredRackAwareTags: () => ['zone', 'rack', 'region'] };
  assert.deepEqual(kafkaStreamsGroupHeartbeatStatus(options).map(({ statusCode }) => statusCode), [4, 6]);
  assert.match(kafkaStreamsGroupHeartbeatStatus(options)[1].statusDetail, /region/u);
  assert.deepEqual(kafkaStreamsGroupHeartbeatStatus({ ...options, apiVersion: 0 }), []);
  assert.deepEqual(kafkaStreamsGroupHeartbeatStatus({ ...options, member: undefined }).map(({ statusCode }) => statusCode), [4]);
  assert.deepEqual(kafkaStreamsGroupHeartbeatStatus({ ...options, shutdownRequested: false, requiredRackAwareTags: () => [] }), []);
  assert.deepEqual(kafkaStreamsGroupHeartbeatStatus({ ...options, shutdownRequested: false,
    requiredRackAwareTags: () => { throw new Error('configuration unavailable'); } }), []);
});

test('Streams group listings reflect topology and assignment progress', () => {
  const group = newStreamsGroupState('app');
  const member = newStreamsGroupMemberState();
  const admin = new KafkaGroupAdminCoordinator({
    groups: new Map(), consumerGroups: new Map(), shareGroups: new Map(),
    streamsGroups: new Map([['app', group]]), offsets: new Map(),
    hasCommittedOffsets: () => false, hasPendingTransactionalOffsets: () => false,
    pendingOffsetGroupIds: () => new Set(),
  });
  const state = () => admin.listGroups([], ['streams'])[0]?.state;
  group.members.set('member', member);
  assert.equal(state(), 'Empty');
  member.metadata = { memberId: 'member' };
  assert.equal(state(), 'NotReady');
  group.topology = { epoch: 2, subtopologies: [] };
  group.validatedTopologyEpoch = 1;
  assert.equal(state(), 'NotReady');
  assert.deepEqual(admin.listGroups([' NOT_READY '], [' STREAMS ']).map(({ groupId }) => groupId), ['app']);
  group.validatedTopologyEpoch = 2;
  group.groupEpoch = 3;
  group.assignmentEpoch = 2;
  assert.equal(state(), 'Assigning');
  group.assignmentEpoch = 3;
  assert.equal(state(), 'Reconciling');
  member.currentAssignment = { state: 1, memberEpoch: 2 };
  assert.equal(state(), 'Reconciling');
  member.currentAssignment.memberEpoch = 3;
  assert.equal(state(), 'Stable');
  assert.deepEqual(admin.listGroups(['assigning'], ['streams']), []);
});
