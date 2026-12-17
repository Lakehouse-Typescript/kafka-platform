import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import test from 'node:test';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';
import { encodeStickyAssignorUserData } from '../dist/client/kafka-consumer-shared.js';
import {
  decodeConsumerSubscriptionDetails, decodeJoinGroupRequest, encodeConsumerAssignmentV0, encodeJoinGroupResponse,
} from '../dist/protocol/consumer.js';

const partition = (topic, partition) => ({ topic, partition });
const client = () => ({ registerBuiltinTelemetryMetric: () => () => {}, observeConsumerRebalanceLatency() {} });
const consumer = (options = {}) => new KafkaConsumer(client(), { groupId: 'orders-group', ...options });

test('classic rejoin reports prior ownership and sticky generation in subscriptions', async () => {
  const previous = [partition('orders', 2), partition('invoices', 1), partition('orders', 0)];
  for (const strategy of ['cooperative-sticky', 'sticky']) {
    const member = consumer({ partitionAssignmentStrategy: strategy, rackId: 'rack-a' });
    member.currentAssignment = previous;
    member.subscribedTopics = ['orders', 'invoices'];
    member.currentCoordinator = { nodeId: 1, host: 'localhost', port: 9092 };
    member.generationId = 7;
    member.cooperativeStickyGenerationId = 7;
    member.stickyAssignorUserData = encodeStickyAssignorUserData(previous, 7);
    member.startHeartbeats = () => {};
    member.loadPositions = async () => {};
    member.leaveGroup = async () => {};
    member.syncJoinedConsumerGroup = async () => encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0] }]);
    let subscription;
    member.requestBrokerWithVersion = async (_coordinator, apiKey, _versions, bodyForVersion) => {
      assert.equal(apiKey, 11);
      const request = decodeJoinGroupRequest(8, bodyForVersion(8));
      subscription = decodeConsumerSubscriptionDetails(request.protocols[0].metadata);
      return { apiVersion: 8, response: { body: encodeJoinGroupResponse(8, {
        errorCode: 0, generationId: 8, protocolType: 'consumer', protocolName: strategy,
        leader: 'member', memberId: 'member', members: [],
      }) } };
    };
    await member.joinAndSync();
    assert.equal(subscription.rackId, 'rack-a');
    assert.equal(subscription.generationId, 7);
    assert.deepEqual(subscription.ownedPartitions, strategy === 'cooperative-sticky'
      ? [{ topic: 'invoices', partitions: [1] }, { topic: 'orders', partitions: [0, 2] }] : []);
    assert.ok(subscription.userData);
    await member.close();
  }
});

test('poll expiry resumes heartbeats when activity arrives and resets static classic identity', async () => {
  for (const groupProtocol of ['classic', 'consumer']) {
    const member = consumer({ groupProtocol, groupInstanceId: 'instance' });
    const started = [];
    member.startHeartbeats = (interval) => started.push(interval);
    const previous = performance.now() - member.maxPollIntervalMs - 10;
    member.lastPollAt = previous;
    member.pollActivityCount = 1;
    await member.expirePollTimedOutMembershipAt(previous);
    assert.deepEqual(started, [groupProtocol === 'consumer' ? member.consumerHeartbeatIntervalMs : member.heartbeatIntervalMs]);
    member.pollActivityCount = 0;
    member.lastPollAt = performance.now();
    await member.expirePollTimedOutMembershipAt(previous);
    assert.equal(started.length, 2);
    member.lastPollAt = previous;
    member.memberId = 'member';
    member.generationId = 4;
    await member.expirePollTimedOutMembershipAt(previous);
    assert.equal(member.needsRejoin, true);
    assert.equal(member.memberId, groupProtocol === 'classic' ? '' : 'member');
    assert.equal(member.generationId, groupProtocol === 'classic' ? -1 : 4);
    await member.close();
    await member.expirePollTimedOutMembershipAt(previous);
    assert.equal(started.length, 2);
  }
});

test('consumer assignment preserves the first callback error while applying the new assignment', async () => {
  const revoked = new Error('revocation failed');
  const assigned = new Error('assignment failed');
  const events = [];
  const member = consumer({ groupProtocol: 'consumer', rebalanceListener: {
    onPartitionsRevoked(parts) { events.push(['revoked', parts]); throw revoked; },
    onPartitionsAssigned(parts) { events.push(['assigned', parts]); throw assigned; },
  } });
  member.currentAssignment = [partition('orders', 0)];
  member.fetchSubscriptionMetadata = async () => ({ topics: [{ name: 'orders', topicId: 'id' }] });
  await assert.rejects(member.setConsumerGroupAssignment([{ topicId: 'id', partitions: [1] },
    { topicId: 'missing', partitions: [2] }]), (error) => error === revoked);
  assert.deepEqual(member.assignment, [partition('orders', 1)]);
  assert.deepEqual(member.unresolvedConsumerGroupAssignment, [{ topicId: 'missing', partitions: [2] }]);
  assert.deepEqual(events, [['revoked', [partition('orders', 0)]], ['assigned', [partition('orders', 1)]]]);
  await assert.rejects(member.setConsumerGroupAssignment([]), (error) => error === revoked);
  assert.deepEqual(events.slice(-2), [['revoked', [partition('orders', 1)]], ['assigned', []]]);
  member.leaveGroup = async () => {};
  member.rebalanceListener = undefined;
  await member.close();
});

test('unsubscribe clears membership after callback and leave failures', async () => {
  const callbackFailure = new Error('revocation failed');
  const leaveFailure = new Error('leave failed');
  const events = [];
  const member = consumer({ rebalanceListener: {
    onPartitionsRevoked(parts) {
      events.push(['revoked', parts]);
      assert.throws(() => member.unsubscribe(), /rebalance callback is running/u);
      throw callbackFailure;
    },
  } });
  member.currentAssignment = [partition('orders', 0)];
  member.subscribedTopics = ['orders'];
  member.memberId = 'member';
  member.generationId = 4;
  member.leaveGroup = async () => {events.push(['leave']); throw leaveFailure;};
  const first = member.unsubscribe();
  assert.equal(member.unsubscribe(), first);
  await assert.rejects(first, (error) => error === callbackFailure);
  assert.deepEqual(events, [['revoked', [partition('orders', 0)]], ['leave']]);
  assert.deepEqual(member.assignment, []);
  assert.deepEqual(member.subscribedTopics, []);
  assert.equal(member.memberId, '');
  assert.equal(member.generationId, -1);
  assert.equal(member.needsRejoin, true);
  await assert.rejects(member.unsubscribe(), (error) => error === leaveFailure);
  member.leaveGroup = async () => {};
  await member.close();
});

test('classic assignment applies the new partitions after both callbacks fail', async () => {
  const revoked = new Error('revocation failed');
  const assigned = new Error('assignment failed');
  const events = [];
  const member = consumer({ partitionAssignmentStrategy: 'cooperative-sticky', rebalanceListener: {
    onPartitionsRevoked(parts) {events.push(['revoked', parts]); throw revoked;},
    onPartitionsAssigned(parts) {events.push(['assigned', parts]); throw assigned;},
  } });
  member.startHeartbeats = () => {};
  member.currentAssignment = [partition('orders', 0)];
  const result = await member.applyClassicGroupAssignment(encodeConsumerAssignmentV0([
    { topic: 'orders', partitions: [1] },
  ]), member.currentAssignment);
  assert.deepEqual(result, { failed: true, error: revoked });
  assert.deepEqual(events, [['revoked', [partition('orders', 0)]], ['assigned', [partition('orders', 1)]]]);
  assert.deepEqual(member.assignment, [partition('orders', 1)]);
  member.rebalanceListener = undefined;
  await member.close();
});
