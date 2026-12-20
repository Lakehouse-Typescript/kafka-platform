import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import test from 'node:test';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';
import { encodeStickyAssignorUserData } from '../dist/client/kafka-consumer-shared.js';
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

test('cooperative sticky assignment resolves overlapping claims using legacy and current generations', async () => {
  const member = consumer({partitionAssignmentStrategy: 'cooperative-sticky'});
  const generation = (value) => {const bytes = Buffer.alloc(4); bytes.writeInt32BE(value); return bytes;};
  const owned = (partitions) => [{topic: 'orders', partitions}];
  try {
    for (const [version, first, second, expected] of [
      [1, 2, 9, [[1, 3], [0, 2]]],
      [1, 9, 2, [[0, 1], [2, 3]]],
      [1, -4, 2, [[1, 3], [0, 2]]],
      [3, 2, 9, [[1, 3], [0, 2]]],
    ]) {
      const subscription = (partitions, id) => version === 1
        ? encodeConsumerSubscriptionV1(['orders'], generation(id), owned(partitions))
        : encodeConsumerSubscriptionV3(['orders'], generation(100 - id), owned(partitions), id, null);
      const members = [{memberId: 'a', metadata: subscription([0, 1], first)},
        {memberId: 'b', metadata: subscription([0, 2], second)}];
      const assignments = await member.assignClassicGroupPartitions({leader: 'a', memberId: 'a',
        protocolName: 'cooperative-sticky', members});
      assert.deepEqual(assignments.map(({assignment}) => decodeConsumerAssignment(assignment)
        .flatMap(({partitions}) => partitions)), expected);
    }
  } finally {
    await member.close();
  }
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

test('polling from a rebalance callback fails without interrupting the assignment', async () => {
  let assignments = 0;
  const member = consumer({ rebalanceListener: {
    onPartitionsAssigned(parts) {
      assignments += 1;
      assert.deepEqual(parts, []);
      assert.throws(() => member.poll(), (error) =>
        error instanceof KafkaTransportError && /rebalance callback/u.test(error.message));
    },
  } });
  try {
    await member.setConsumerGroupAssignment([]);
    assert.equal(assignments, 1);
    assert.deepEqual(member.assignment, []);
  } finally {
    await member.close();
  }
});

test('an empty assignment propagates the assignment callback failure after revocation', async () => {
  for (const previouslyAssigned of [[], [partition(0)]]) {
    const failure = new Error('assignment failed');
    const events = [];
    const member = consumer({ rebalanceListener: {
      onPartitionsRevoked(parts) {events.push(['revoked', parts]);},
      onPartitionsAssigned(parts) {events.push(['assigned', parts]); throw failure;},
    } });
    member.currentAssignment = previouslyAssigned;
    try {
      await assert.rejects(member.setConsumerGroupAssignment([]), (error) => error === failure);
      assert.deepEqual(member.assignment, []);
      assert.deepEqual(events, [
        ...(previouslyAssigned.length ? [['revoked', previouslyAssigned]] : []),
        ['assigned', []],
      ]);
    } finally {
      await member.close();
    }
  }
});

test('the records iterator finishes when closing interrupts a pending connection', async () => {
  let connectionStarted;
  let rejectConnection;
  const started = new Promise((resolve) => {connectionStarted = resolve;});
  const client = {
    registerBuiltinTelemetryMetric: () => () => {},
    connectWithRole: () => new Promise((_resolve, reject) => {
      rejectConnection = reject;
      connectionStarted();
    }),
  };
  const member = new KafkaConsumer(client, { groupId: 'orders-group', enableAutoCommit: false });
  member.subscribe(['orders']);
  const iterator = member.records();
  const next = iterator.next();
  await started;
  const closing = member.close();
  rejectConnection(new KafkaTransportError('connection closed'));
  assert.deepEqual(await next, { value: undefined, done: true });
  await closing;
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

test('classic strategies assign every partition and retain sticky ownership', async () => {
  for (const strategy of ['roundrobin', 'sticky']) {
    const member = consumer({ partitionAssignmentStrategy: strategy });
    const previous = [[partition(0), partition(2)], [partition(1), partition(3)]];
    for (const hasHistory of [false, true]) {
      const members = ['a', 'b'].map((memberId, index) => ({
        memberId,
        metadata: encodeConsumerSubscriptionV1(['orders'], hasHistory ? encodeStickyAssignorUserData(previous[index], 4) : null, []),
      }));
      const assignments = await member.assignClassicGroupPartitions({
        leader: 'a', memberId: 'a', protocolName: strategy, members,
      });
      const ownership = assignments.map(({ assignment }) => decodeConsumerAssignment(assignment)
        .flatMap(({ partitions }) => partitions).sort((left, right) => left - right));
      assert.deepEqual(ownership.flat().sort((left, right) => left - right), [0, 1, 2, 3]);
      assert.deepEqual(ownership.map((partitions) => partitions.length), [2, 2]);
      if (strategy === 'sticky' && hasHistory) {
        assert.deepEqual(ownership, [[0, 2], [1, 3]]);
      }
    }
    await member.close();
  }
});

test('close validates options and releases a consumer when its deadline expires', async () => {
  const logs = [];
  const member = consumer({}, (entry) => logs.push(entry));
  for (const options of [null, [], 'invalid', { groupMembershipOperation: 'invalid' },
    { timeoutMs: -1 }, { timeoutMs: 0x8000_0000 }, { timeoutMs: 0.5 }]) {
    await assert.rejects(member.close(options), KafkaProtocolError);
  }
  const pending = Promise.withResolvers();
  member.pollQueue = pending.promise;
  await member.close({ timeoutMs: 0 });
  assert.ok(logs.some(({ message }) => message.includes('forcing close')));
  assert.throws(() => member.enforceRebalance(), KafkaTransportError);
  pending.resolve();
  await member.close();
});
