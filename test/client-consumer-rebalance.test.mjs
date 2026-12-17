import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import test from 'node:test';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';
import { KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import {
  decodeConsumerAssignment, encodeConsumerAssignment, encodeConsumerSubscriptionV1, encodeConsumerSubscriptionV3,
} from '../dist/protocol/consumer.js';

const partition = (partition) => ({ topic: 'orders', partition });
const metadata = { brokers: [{ nodeId: 1, host: 'localhost', port: 9092 }], topics: [{ name: 'orders',
  errorCode: 0, topicId: 'AQEBAQEBAQEBAQEBAQEBAQ', partitions: Array.from({ length: 4 }, (_, partitionIndex) => ({
    partitionIndex, errorCode: 0, leaderId: 1, replicas: [1], inSyncReplicas: [1],
  })) }] };

function consumer(options = {}, onLog) {
  const client = { registerBuiltinTelemetryMetric: () => () => {}, fetchMetadata: async () => metadata,
    getMetadataRefreshIntervalMs: () => 0, observeConsumerRebalanceLatency: () => {} };
  return new KafkaConsumer(client, { groupId: 'orders-group', ...options }, onLog);
}

test('enforced rebalances apply only to subscribed classic groups', async () => {
  const classic = consumer({ enableAutoCommit: false });
  classic.needsRejoin = false;
  classic.enforceRebalance('ignored before subscription');
  assert.equal(classic.needsRejoin, false);
  await classic.subscribe(['orders']);
  classic.needsRejoin = false;
  assert.throws(() => classic.enforceRebalance(42), KafkaProtocolError);
  assert.equal(classic.needsRejoin, false);
  classic.enforceRebalance();
  assert.equal(classic.needsRejoin, true);
  assert.equal(classic.rejoinReason, 'rebalance enforced by user');
  classic.enforceRebalance('partition expansion');
  assert.equal(classic.rejoinReason, 'partition expansion');
  await classic.close();
  assert.throws(() => classic.enforceRebalance(), KafkaTransportError);

  const modern = consumer({ groupProtocol: 'consumer' });
  await modern.subscribe(['orders']);
  modern.needsRejoin = false;
  modern.enforceRebalance('ignored by broker-managed groups');
  assert.equal(modern.needsRejoin, false);
  await modern.close();

  const manual = consumer({ enableAutoCommit: false });
  await manual.assign([partition(0)]);
  manual.needsRejoin = false;
  manual.enforceRebalance('ignored for manual assignment');
  assert.equal(manual.needsRejoin, false);
  await manual.close();
});

test('cooperative sticky assignment waits for the old owner to revoke partitions', async () => {
  const member = consumer({ partitionAssignmentStrategy: 'cooperative-sticky' });
  const subscription = (owned, version = 3) => version === 3
    ? encodeConsumerSubscriptionV3(['orders'], null, [{ topic: 'orders', partitions: owned }], 4, 'rack-a')
    : encodeConsumerSubscriptionV1(['orders'], null, [{ topic: 'orders', partitions: owned }]);
  const join = (first, second, version = 3) => ({ leader: 'a', memberId: 'a', protocolName: 'cooperative-sticky',
    members: [{ memberId: 'a', metadata: subscription(first, version) }, { memberId: 'b', metadata: subscription(second, version) }] });
  const assignments = async (first, second, version) => (await member.assignClassicGroupPartitions(join(first, second, version)))
    .map(({ assignment }) => decodeConsumerAssignment(assignment).flatMap(({ partitions }) => partitions));
  const first = await assignments([0, 1, 2, 3], []);
  assert.equal(first[0].length, 2);
  assert.deepEqual(first[1], []);
  const second = await assignments(first[0], []);
  assert.deepEqual(second.flat().sort(), [0, 1, 2, 3]);
  assert.equal(second[1].length, 2);
  const oldVersion = await assignments([0, 1, 2, 3], [], 1);
  assert.deepEqual(oldVersion[1], []);
  assert.deepEqual(await member.assignClassicGroupPartitions({ ...join([], []), leader: 'b' }), []);
  await member.close();
});

test('cooperative rebalance reports only changes and preserves callback errors', async () => {
  const events = [];
  const failure = new Error('revocation failed');
  const member = consumer({ partitionAssignmentStrategy: 'cooperative-sticky', rebalanceListener: {
    onPartitionsRevoked(parts) {events.push(['revoked', parts]); throw failure;},
    onPartitionsAssigned(parts) {events.push(['assigned', parts]);},
    onPartitionsLost(parts) {events.push(['lost', parts]);},
  } });
  member.startHeartbeats = () => {};
  member.currentAssignment = [partition(0), partition(1)];
  const result = await member.applyClassicGroupAssignment(encodeConsumerAssignment(0,
    [{ topic: 'orders', partitions: [1, 2] }], Uint8Array.of(7)), member.currentAssignment);
  assert.equal(result.error, failure);
  assert.deepEqual(events, [['revoked', [partition(0)]], ['assigned', [partition(2)]]]);
  assert.deepEqual(member.assignment, [partition(1), partition(2)]);
  assert.equal(member.needsRejoin, true);
  assert.equal(member.rejoinReason, 'cooperative assignment revoked partitions');
  await member.loseCurrentAssignment(false);
  assert.deepEqual(member.assignment, []);
  await member.drainPendingRebalanceCallbacks();
  assert.deepEqual(events.at(-1), ['lost', [partition(1), partition(2)]]);
  await member.close();
});

test('poll expiry leaves dynamic groups and retains static membership', async () => {
  for (const groupProtocol of ['classic', 'consumer']) {
    for (const staticMember of [false, true]) {
      const logs = [];
      const member = consumer({ groupProtocol, ...(staticMember ? { groupInstanceId: 'instance' } : {}) },
        (entry) => logs.push(entry));
      let leaves = 0;
      member.leaveGroup = async () => {leaves += 1; throw new Error('coordinator unavailable');};
      member.currentAssignment = [partition(0)];
      member.memberId = 'member';
      member.generationId = 5;
      member.lastPollAt = performance.now() - member.maxPollIntervalMs - 1;
      member.startHeartbeats(60_000);
      member.expirePollTimedOutMembership();
      await member.waitForPollTimeout();
      assert.equal(leaves, staticMember ? 0 : 1);
      assert.equal(member.needsRejoin, true);
      assert.equal(member.rejoinReason, 'consumer poll interval expired');
      assert.deepEqual(member.assignment, staticMember ? [partition(0)] : []);
      if (!staticMember) {assert.ok(logs.some(({ message }) => message.includes('could not leave')));}
      member.leaveGroup = async () => {};
      await member.close();
    }
  }
});
