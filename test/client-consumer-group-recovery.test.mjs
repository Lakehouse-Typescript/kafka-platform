import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import test from 'node:test';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';
import { encodeStickyAssignorUserData } from '../dist/client/kafka-consumer-shared.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import {
  decodeConsumerAssignmentDetails, decodeConsumerSubscriptionDetails, decodeJoinGroupRequest,
  encodeConsumerAssignmentV0, encodeConsumerSubscriptionV3, encodeJoinGroupResponse,
} from '../dist/protocol/consumer.js';

const partition = (topic, partition) => ({ topic, partition });
const client = () => ({ registerBuiltinTelemetryMetric: () => () => {}, observeConsumerRebalanceLatency() {} });
const consumer = (options = {}) => new KafkaConsumer(client(), { groupId: 'orders-group', ...options });

test('classic joins rediscover the coordinator and retry a failed sync', { timeout: 10_000 }, async () => {
  const member = consumer({ sessionTimeoutMs: 5_000, heartbeatIntervalMs: 1_000 });
  const coordinator = { nodeId: 1, host: 'localhost', port: 9092 };
  const requests = [];
  let discoveries = 0;
  let syncs = 0;
  let loads = 0;
  let heartbeats = 0;
  member.currentCoordinator = coordinator;
  member.subscribedTopics = ['orders'];
  member.findCoordinator = async () => {discoveries += 1; return coordinator;};
  member.requestBrokerWithVersion = async (_coordinator, _apiKey, _versions, bodyForVersion) => {
    requests.push(decodeJoinGroupRequest(8, bodyForVersion(8)).memberId);
    const attempt = requests.length;
    if (attempt === 1) {throw new KafkaTransportError('connection closed');}
    let memberId = '';
    if (attempt >= 3) {memberId = 'reserved';}
    if (attempt >= 5) {memberId = 'replacement';}
    let errorCode = 0;
    if (attempt === 2) {errorCode = 16;}
    if (attempt === 3 || attempt === 5) {errorCode = 79;}
    return { apiVersion: 8, response: { body: encodeJoinGroupResponse(8, {
      errorCode,
      generationId: 8, protocolType: 'consumer', protocolName: 'range',
      leader: 'member', memberId, members: [],
    }) } };
  };
  member.syncJoinedConsumerGroup = async () => {
    syncs += 1;
    if (syncs === 1) {throw new KafkaTransportError('sync connection closed');}
    return encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0] }]);
  };
  member.loadPositions = async () => {loads += 1;};
  member.startHeartbeats = () => {heartbeats += 1;};
  member.leaveGroup = async () => {};
  try {
    await member.joinAndSync();
    assert.deepEqual(requests, ['', '', '', 'reserved', 'reserved', 'replacement']);
    assert.equal(discoveries, 3);
    assert.equal(syncs, 2);
    assert.equal(loads, 1);
    assert.equal(heartbeats, 1);
    assert.deepEqual(member.assignment, [partition('orders', 0)]);
  } finally {
    await member.close();
  }
});

test('classic joins rediscover a coordinator lost before sync', { timeout: 10_000 }, async () => {
  const member = consumer({ sessionTimeoutMs: 5_000 });
  const coordinator = { nodeId: 1, host: 'localhost', port: 9092 };
  let joins = 0;
  let discoveries = 0;
  let syncs = 0;
  member.currentCoordinator = coordinator;
  member.findCoordinator = async () => {discoveries += 1; return coordinator;};
  member.requestBrokerWithVersion = async () => {
    joins += 1;
    if (joins === 1) {member.currentCoordinator = undefined;}
    return { apiVersion: 8, response: { body: encodeJoinGroupResponse(8, {
      errorCode: 0, generationId: joins, protocolType: 'consumer', protocolName: 'range',
      leader: 'other', memberId: 'member', members: [],
    }) } };
  };
  member.requestClassicGroupSync = async (broker) => {
    assert.equal(broker, coordinator);
    syncs += 1;
    return { errorCode: 0, assignment: encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [0] }]) };
  };
  member.loadPositions = async () => {};
  member.leaveGroup = async () => {};
  try {
    await member.joinAndSync();
    assert.deepEqual([joins, discoveries, syncs], [2, 1, 1]);
    assert.deepEqual(member.assignment, [partition('orders', 0)]);
  } finally {
    await member.close();
  }
});

test('classic join retries can be cancelled and propagate protocol failures', { timeout: 10_000 }, async () => {
  for (const stage of ['backoff', 'join', 'sync']) {
    const member = consumer({ sessionTimeoutMs: 5_000, heartbeatIntervalMs: 1_000 });
    const controller = new AbortController();
    const failure = new KafkaProtocolError('invalid response');
    const cancelled = new Error('cancelled');
    member.currentCoordinator = { nodeId: 1, host: 'localhost', port: 9092 };
    member.requestBrokerWithVersion = async () => {
      if (stage === 'backoff') {
        setTimeout(() => controller.abort(cancelled), 5);
        throw new KafkaTransportError('connection closed');
      }
      if (stage === 'join') {throw failure;}
      return { apiVersion: 8, response: { body: encodeJoinGroupResponse(8, {
        errorCode: 0, generationId: 8, protocolType: 'consumer', protocolName: 'range',
        leader: 'member', memberId: 'member', members: [],
      }) } };
    };
    member.syncJoinedConsumerGroup = async () => {throw failure;};
    member.leaveGroup = async () => {};
    try {
      await assert.rejects(member.joinAndSync(controller.signal), (cause) => cause === (stage === 'backoff' ? cancelled : failure));
      assert.deepEqual(member.assignment, []);
    } finally {
      await member.close();
    }
  }
});

test('classic joins propagate terminal broker errors', async () => {
  const member = consumer();
  member.currentCoordinator = { nodeId: 1, host: 'localhost', port: 9092 };
  member.requestBrokerWithVersion = async () => ({ apiVersion: 8, response: { body: encodeJoinGroupResponse(8, {
    errorCode: 26, generationId: -1, protocolType: 'consumer', protocolName: 'range',
    leader: '', memberId: '', members: [],
  }) } });
  member.leaveGroup = async () => {};
  try {
    await assert.rejects(member.joinAndSync(), (error) => error instanceof KafkaBrokerError && error.errorCode === 26);
    assert.deepEqual(member.assignment, []);
  } finally {
    await member.close();
  }
});

test('classic joins load positions after an assignment callback fails', async () => {
  const failure = new Error('assignment failed');
  const events = [];
  const member = consumer({ rebalanceListener: {
    onPartitionsRevoked(parts) {events.push(['revoked', parts]);},
    onPartitionsAssigned(parts) {events.push(['assigned', parts]); throw failure;},
  } });
  member.currentCoordinator = { nodeId: 1, host: 'localhost', port: 9092 };
  member.currentAssignment = [partition('orders', 0)];
  member.requestBrokerWithVersion = async () => ({ apiVersion: 8, response: { body: encodeJoinGroupResponse(8, {
    errorCode: 0, generationId: 8, protocolType: 'consumer', protocolName: 'range',
    leader: 'member', memberId: 'member', members: [],
  }) } });
  member.syncJoinedConsumerGroup = async () => encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [1] }]);
  member.loadPositions = async () => {events.push(['positions']);};
  member.startHeartbeats = () => {};
  member.leaveGroup = async () => {};
  try {
    await assert.rejects(member.joinAndSync(), (error) => error === failure);
    assert.deepEqual(member.assignment, [partition('orders', 1)]);
    assert.deepEqual(events, [['revoked', [partition('orders', 0)]], ['assigned', [partition('orders', 1)]], ['positions']]);
  } finally {
    member.rebalanceListener = undefined;
    await member.close();
  }
});

test('classic joins preserve the last coordinator error after the retry deadline', { timeout: 10_000 }, async () => {
  for (const transport of [true, false]) {
    const member = consumer({ sessionTimeoutMs: 10, heartbeatIntervalMs: 1 });
    const failure = new KafkaTransportError('connection closed');
    member.currentCoordinator = { nodeId: 1, host: 'localhost', port: 9092 };
    member.requestBrokerWithVersion = async () => {
      await new Promise((resolve) => setTimeout(resolve, 25));
      if (transport) {throw failure;}
      return { apiVersion: 8, response: { body: encodeJoinGroupResponse(8, {
        errorCode: 16, generationId: -1, protocolType: 'consumer', protocolName: 'range',
        leader: '', memberId: '', members: [],
      }) } };
    };
    member.leaveGroup = async () => {};
    try {
      await assert.rejects(member.joinAndSync(), (cause) => transport ? cause === failure :
        cause instanceof KafkaBrokerError && cause.errorCode === 16);
    } finally {
      await member.close();
    }
  }
});

test('custom classic assignors receive subscriptions and return one assignment per member', async () => {
  const metadata = { brokers: [], topics: [] };
  const members = ['a', 'b'].map((memberId, index) => ({ memberId,
    metadata: encodeConsumerSubscriptionV3(['orders'], Uint8Array.of(index), [], 7, `rack-${index}`) }));
  const joined = { leader: 'a', memberId: 'a', protocolName: 'custom', members };
  const signal = new AbortController().signal;
  const assignments = [
    { memberId: 'b', topics: [{ topic: 'orders', partitions: [1] }], userData: Uint8Array.of(9) },
    { memberId: 'a', topics: [{ topic: 'orders', partitions: [0] }] },
  ];
  let result = assignments;
  const member = consumer({ classicGroupAssignor: {
    name: 'custom', subscriptionUserData: () => null,
    async assign(context) {
      assert.equal(context.metadata, metadata);
      assert.equal(context.signal, signal);
      assert.deepEqual(context.members.map(({ memberId, subscription }) =>
        [memberId, subscription.topics, subscription.rackId]), [
        ['a', ['orders'], 'rack-0'], ['b', ['orders'], 'rack-1'],
      ]);
      return result;
    },
  } });
  member.client.fetchMetadata = async (topics) => {
    assert.deepEqual(topics, ['orders']);
    return metadata;
  };
  try {
    const encoded = await member.assignClassicGroupPartitions(joined, signal);
    assert.deepEqual(encoded.map(({ memberId, assignment }) => [memberId, decodeConsumerAssignmentDetails(assignment)]), [
      ['a', { version: 0, topics: [{ topic: 'orders', partitions: [0] }], userData: null }],
      ['b', { version: 0, topics: [{ topic: 'orders', partitions: [1] }], userData: Uint8Array.of(9) }],
    ]);
    assert.deepEqual(await member.assignClassicGroupPartitions({ ...joined, leader: 'b' }, signal), []);
    for (const [invalid, message] of [
      [[assignments[0]], /omitted member a/u],
      [[assignments[0], assignments[0]], /unknown or duplicate/u],
      [[{ memberId: 'unknown', topics: [] }], /unknown or duplicate/u],
    ]) {
      result = invalid;
      await assert.rejects(member.assignClassicGroupPartitions(joined, signal), (error) =>
        error instanceof KafkaProtocolError && message.test(error.message));
    }
  } finally {
    await member.close();
  }
});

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

test('classic rejoin applies the assignment and loads positions after callback failures', async () => {
  const revoked = new Error('revocation failed');
  const assigned = new Error('assignment failed');
  const events = [];
  const member = consumer({ rebalanceListener: {
    onPartitionsRevoked(parts) {events.push(['revoked', parts]); throw revoked;},
    async onPartitionsAssigned(parts) {
      events.push(['assigned', parts]);
      await assert.rejects(member.close(), /rebalance callback is running/u);
      throw assigned;
    },
  } });
  member.currentAssignment = [partition('orders', 0)];
  member.subscribedTopics = ['orders'];
  member.currentCoordinator = { nodeId: 1, host: 'localhost', port: 9092 };
  member.startHeartbeats = () => {};
  member.leaveGroup = async () => {};
  member.loadPositions = async () => {events.push(['positions']);};
  member.syncJoinedConsumerGroup = async () => encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [1] }]);
  member.requestBrokerWithVersion = async () => ({ apiVersion: 8, response: { body: encodeJoinGroupResponse(8, {
    errorCode: 0, generationId: 8, protocolType: 'consumer', protocolName: 'range',
    leader: 'member', memberId: 'member', members: [],
  }) } });
  try {
    await assert.rejects(member.joinAndSync(), (cause) => cause === revoked);
    assert.deepEqual(events, [['revoked', [partition('orders', 0)]], ['assigned', [partition('orders', 1)]], ['positions']]);
    assert.deepEqual(member.assignment, [partition('orders', 1)]);
  } finally {
    member.rebalanceListener = undefined;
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

test('consumer close leaves the group and releases resources after an auto-commit failure', async () => {
  const failure = new Error('commit unavailable');
  const events = [];
  const logs = [];
  const member = new KafkaConsumer({
    registerBuiltinTelemetryMetric({ name }) { return () => events.push(['unregister', name]); },
    releaseConsumerConnections() { events.push('release'); },
  }, {
    groupId: 'orders-group',
    rebalanceListener: { onPartitionsRevoked(parts) { events.push(['revoked', parts]); } },
  }, (event) => logs.push(event));
  member.currentAssignment = [partition('orders', 0)];
  member.positions.set('orders\u00000', 12n);
  member.commitOffsets = async (_offsets, _signal, allowClosing) => {
    assert.equal(allowClosing, true);
    events.push('commit');
    throw failure;
  };
  member.leaveGroup = async () => {events.push('leave');};
  await assert.rejects(member.close(), (error) => error === failure);
  assert.deepEqual(events, [
    ['revoked', [partition('orders', 0)]], 'commit', 'leave',
    ['unregister', 'org.apache.kafka.consumer.coordinator.assigned.partitions'],
    ['unregister', 'org.apache.kafka.consumer.poll.idle.ratio.avg'], 'release',
  ]);
  assert.equal(logs.length, 1);
  assert.equal(logs[0].cause, failure);
  assert.match(logs[0].message, /auto-commit failed during close/u);
  assert.deepEqual(member.assignment, []);
  await member.close();
});

test('consumer close preserves a rebalance callback failure while completing cleanup', async () => {
  const callbackFailure = new Error('revocation failed');
  const leaveFailure = new Error('leave failed');
  const events = [];
  const member = new KafkaConsumer({
    registerBuiltinTelemetryMetric: () => () => {},
    releaseConsumerConnections() { events.push('release'); },
  }, {
    groupId: 'orders-group',
    rebalanceListener: {
      onPartitionsRevoked(parts) {
        events.push(['revoked', parts]);
        throw callbackFailure;
      },
    },
  });
  member.currentAssignment = [partition('orders', 0)];
  member.positions.set('orders\u00000', 12n);
  member.commitOffsets = async () => { events.push('commit'); };
  member.leaveGroup = async () => { events.push('leave'); throw leaveFailure; };

  await assert.rejects(member.close(), (error) => error === callbackFailure);
  assert.deepEqual(events, [['revoked', [partition('orders', 0)]], 'commit', 'leave', 'release']);
  assert.deepEqual(member.assignment, []);
  await member.close();
});

test('a close deadline stops later cleanup after an outstanding commit or leave', { timeout: 10_000 }, async () => {
  for (const stage of ['commit', 'leave']) {
    const started = Promise.withResolvers();
    const finish = Promise.withResolvers();
    const events = [];
    const member = new KafkaConsumer({
      registerBuiltinTelemetryMetric: () => () => {},
      releaseConsumerConnections() { events.push('release'); },
    }, { groupId: 'orders-group' });
    member.currentAssignment = [partition('orders', 0)];
    member.positions.set('orders\u00000', 12n);
    member.commitOffsets = async () => {
      events.push('commit');
      if (stage === 'commit') {started.resolve(); await finish.promise;}
    };
    member.leaveGroup = async () => {
      events.push('leave');
      if (stage === 'leave') {started.resolve(); await finish.promise;}
    };
    const closing = member.close({ timeoutMs: 200 });
    try {
      await started.promise;
      await closing;
      assert.deepEqual(events, stage === 'commit' ? ['commit', 'release'] : ['commit', 'leave', 'release']);
    } finally {
      finish.resolve();
    }
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(events, stage === 'commit' ? ['commit', 'release'] : ['commit', 'leave', 'release']);
    await member.close();
  }
});

test('coordinator errors reset the appropriate classic or consumer membership', async () => {
  const cases = [
    ['classic', 16, { coordinator: false, rejoin: true, id: 'member', lost: false }],
    ['classic', 22, { coordinator: true, rejoin: true, id: '', lost: true }],
    ['classic', 25, { coordinator: true, rejoin: true, id: '', lost: true }],
    ['classic', 82, { coordinator: true, rejoin: false, id: '', lost: true }],
    ['classic', 27, { coordinator: true, rejoin: true, id: 'member', lost: false }],
    ['consumer', 16, { coordinator: false, rejoin: true, id: 'member', lost: false }],
    ['consumer', 25, { coordinator: true, rejoin: true, id: 'member', lost: true }],
    ['consumer', 69, { coordinator: true, rejoin: true, id: 'member', lost: true }],
    ['consumer', 110, { coordinator: true, rejoin: true, id: 'member', lost: true }],
    ['consumer', 113, { coordinator: true, rejoin: true, id: 'member', lost: false }],
  ];
  for (const [groupProtocol, code, expected] of cases) {
    const events = [];
    const member = consumer({ groupProtocol, groupInstanceId: 'static', rebalanceListener: {
      onPartitionsLost(parts) {events.push(parts);},
    } });
    member.currentCoordinator = { nodeId: 1, host: 'localhost', port: 9092 };
    member.memberId = 'member';
    member.generationId = 4;
    member.memberEpoch = 5;
    member.needsRejoin = false;
    member.currentAssignment = [partition('orders', 0)];
    member.leaveGroup = async () => {};
    await member.handleCoordinatorError(code);
    assert.equal(Boolean(member.currentCoordinator), expected.coordinator, groupProtocol + ':' + code);
    assert.equal(member.needsRejoin, expected.rejoin);
    assert.equal(member.memberId, expected.id);
    assert.deepEqual(events, expected.lost ? [[partition('orders', 0)]] : []);
    assert.deepEqual(member.assignment, expected.lost ? [] : [partition('orders', 0)]);
    await member.close();
  }
});

test('membership reset queues lost callbacks when callbacks are deferred', async () => {
  for (const groupProtocol of ['classic', 'consumer']) {
    const events = [];
    const member = consumer({ groupProtocol, rebalanceListener: {
      onPartitionsLost(parts) {events.push(parts);},
    } });
    member.memberId = 'member';
    member.currentAssignment = [partition('orders', 2)];
    member.leaveGroup = async () => {};
    await member.handleCoordinatorError(25, false);
    assert.deepEqual(events, []);
    assert.deepEqual(member.pendingLostPartitions, [partition('orders', 2)]);
    await member.drainPendingRebalanceCallbacks();
    assert.deepEqual(events, [[partition('orders', 2)]]);
    assert.deepEqual(member.pendingLostPartitions, []);
    await member.close();
  }
});

test('lost callback failures still clear membership state', async () => {
  for (const groupProtocol of ['classic', 'consumer']) {
    const failure = new Error('lost callback failed');
    const member = consumer({ groupProtocol, rebalanceListener: { onPartitionsLost() {throw failure;} } });
    member.memberId = 'member';
    member.currentAssignment = [partition('orders', 1)];
    member.leaveGroup = async () => {};
    await assert.rejects(member.handleCoordinatorError(25), (error) => error === failure);
    assert.deepEqual(member.assignment, []);
    assert.equal(member.needsRejoin, true);
    member.rebalanceListener = undefined;
    await member.close();
  }
});
