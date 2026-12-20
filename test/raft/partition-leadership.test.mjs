import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaRaftController } from '../../dist/raft/controller.js';

test('unclean elections require an enabled topic, a due check and an active replica', () => {
  const controller = Object.create(KafkaRaftController.prototype);
  let active = new Set([2]);
  controller.isReplicaContactFresh = (id) => active.has(id);
  controller.isReplicaMetadataActive = (id) => active.has(id);
  controller.isBrokerRegistrationUnavailable = () => false;
  const current = { topicId: 'topic', partitionId: 0, replicas: [1, 2], isr: [1], leader: 1,
    leaderEpoch: 4, partitionEpoch: 7, leaderRecoveryState: 0 };
  let topic = 'orders';
  let enabled = 'true';
  const logManager = { getTopicName: () => topic, getTopicConfigValues: () => new Map([
    ['unclean.leader.election.enable', enabled],
  ]) };
  const change = (due, partition = current) => controller.partitionLeadershipChange(partition, logManager, due, false);
  assert.equal(change(false), undefined);
  enabled = 'false';
  assert.equal(change(true), undefined);
  enabled = ' TRUE ';
  topic = undefined;
  assert.equal(change(true), undefined);
  topic = 'orders';
  assert.deepEqual(change(true), { topicId: 'topic', partitionId: 0, expectedLeaderEpoch: 4,
    expectedPartitionEpoch: 7, isr: [2], leader: 2, leaderRecoveryState: 1 });
  assert.deepEqual(change(true, { ...current, leaderRecoveryState: 1 }), { topicId: 'topic', partitionId: 0,
    expectedLeaderEpoch: 4, expectedPartitionEpoch: 7, isr: [2], leader: 2 });
  active = new Set();
  assert.equal(change(true), undefined);
  active = new Set([1, 2]);
  assert.equal(change(true), undefined);
});

test('unclean election checks wait for their next interval', (t) => {
  const controller = Object.create(KafkaRaftController.prototype);
  controller.nextUncleanLeaderElectionCheckAt = 0;
  let now = 1000;
  t.mock.method(Date, 'now', () => now);
  assert.equal(controller.shouldCheckUncleanLeaderElection(), false);
  const nextCheck = controller.nextUncleanLeaderElectionCheckAt;
  assert.ok(nextCheck > now);
  now = nextCheck - 1;
  assert.equal(controller.shouldCheckUncleanLeaderElection(), false);
  now = nextCheck;
  assert.equal(controller.shouldCheckUncleanLeaderElection(), true);
  assert.ok(controller.nextUncleanLeaderElectionCheckAt > nextCheck);
});
