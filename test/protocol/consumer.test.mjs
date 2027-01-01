import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaBrokerError, KafkaProtocolError } from '../../dist/errors.js';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  brokerError,
  decodeConsumerAssignment,
  decodeConsumerSubscription,
  decodeFindCoordinatorRequest,
  decodeFindCoordinatorRequestV1,
  decodeFindCoordinatorResponse,
  decodeFindCoordinatorResponseV0,
  decodeFindCoordinatorResponseV1,
  decodeHeartbeatRequest,
  decodeHeartbeatResponse,
  decodeHeartbeatResponseV0,
  decodeJoinGroupRequest,
  decodeJoinGroupResponse,
  decodeJoinGroupResponseV1,
  decodeLeaveGroupRequest,
  decodeLeaveGroupResponse,
  decodeLeaveGroupResponseV0,
  decodeOffsetCommitResponse,
  decodeOffsetCommitResponseV2,
  decodeOffsetFetchResponse,
  decodeOffsetFetchResponseV1,
  decodeSyncGroupRequest,
  decodeSyncGroupResponse,
  decodeSyncGroupResponseV0,
  encodeConsumerAssignmentV0,
  encodeConsumerSubscriptionV0,
  encodeFindCoordinatorRequest,
  encodeFindCoordinatorRequestV0,
  encodeFindCoordinatorRequestV1,
  encodeFindCoordinatorResponse,
  encodeFindCoordinatorResponseV1,
  encodeHeartbeatRequest,
  encodeHeartbeatRequestV0,
  encodeHeartbeatResponse,
  encodeJoinGroupRequest,
  encodeJoinGroupRequestV1,
  encodeJoinGroupResponse,
  encodeLeaveGroupRequest,
  encodeLeaveGroupRequestV0,
  encodeLeaveGroupResponse,
  encodeOffsetCommitRequest,
  encodeOffsetCommitRequestV2,
  encodeOffsetFetchRequest,
  encodeOffsetFetchRequestV1,
  encodeSyncGroupRequest,
  encodeSyncGroupRequestV0,
  encodeSyncGroupResponse,
  findCoordinatorApiKey,
  heartbeatApiKey,
  joinGroupApiKey,
  leaveGroupApiKey,
  offsetCommitApiKey,
  offsetFetchApiKey,
  syncGroupApiKey,
} from '../../dist/protocol/consumer.js';
import {
  decodeOffsetFetchRequest,
  encodeOffsetCommitResponse,
  encodeOffsetFetchResponse,
} from '../../dist/protocol/offset.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const bytes = Uint8Array.of(1, 2, 3);

test('consumer API keys and coordinator requests cover classic and flexible forms', () => {
  assert.deepEqual(
    [findCoordinatorApiKey, joinGroupApiKey, heartbeatApiKey, leaveGroupApiKey, syncGroupApiKey, offsetCommitApiKey, offsetFetchApiKey],
    [10, 11, 12, 13, 14, 8, 9],
  );

  for (const version of [0, 1, 2, 3, 4, 5, 6]) {
    const request = { keys: ['group-a', ...(version >= 4 ? ['group-b'] : [])], keyType: version === 6 ? 2 : Number(version > 0) };
    const decoded = decodeFindCoordinatorRequest(version, encodeFindCoordinatorRequest(version, request));
    assert.deepEqual(decoded, version === 0 ? { keys: ['group-a'], keyType: 0 } : request);
  }
  assert.deepEqual(decodeFindCoordinatorRequest(0, encodeFindCoordinatorRequestV0('group-a')), {
    keys: ['group-a'], keyType: 0,
  });
  assert.deepEqual(decodeFindCoordinatorRequestV1(encodeFindCoordinatorRequestV1('group-a', 1)), {
    key: 'group-a', keyType: 1,
  });

  for (const [version, request] of [
    [0, { keys: [''] , keyType: 0 }],
    [1, { keys: ['a', 'b'], keyType: 0 }],
    [3, { keys: ['a'], keyType: 2 }],
    [5, { keys: ['a'], keyType: 2 }],
  ]) {
    assert.throws(() => encodeFindCoordinatorRequest(version, request), /invalid keys or key type/);
  }
  assert.throws(() => encodeFindCoordinatorRequest(7, { keys: ['a'], keyType: 0 }), /not supported/);
  assert.throws(() => decodeFindCoordinatorRequestV1(new KafkaEncoder().writeString('a').writeInt8(2).toUint8Array()), /invalid key type/);
});

test('FindCoordinator response codecs cover versions 0 through 6 and address validation', () => {
  const broker = { nodeId: 1, host: 'localhost', port: 9092 };
  const response0 = { apiVersion: 0, errorCode: 0, coordinator: broker };
  assert.deepEqual(decodeFindCoordinatorResponse(0, encodeFindCoordinatorResponse(0, response0)), response0);
  assert.deepEqual(decodeFindCoordinatorResponseV0(encodeFindCoordinatorResponse(0, response0)), {
    errorCode: 0, coordinator: broker,
  });

  for (const version of [1, 2, 3]) {
    const response = {
      apiVersion: version,
      throttleTimeMs: 5,
      errorCode: version === 1 ? 0 : 15,
      errorMessage: version === 1 ? null : 'coordinator unavailable',
      coordinator: broker,
    };
    const encoded = encodeFindCoordinatorResponse(version, response);
    assert.deepEqual(decodeFindCoordinatorResponse(version, encoded), response);
    if (version === 1) {assert.equal(decodeFindCoordinatorResponseV1(encoded).errorCode, 0);}
  }

  for (const version of [4, 5, 6]) {
    const response = {
      apiVersion: version,
      throttleTimeMs: 7,
      coordinators: [
        { key: 'g1', ...broker, errorCode: 0, errorMessage: null },
        { key: 'g2', nodeId: -1, host: '', port: -1, errorCode: 15, errorMessage: 'not found' },
      ],
    };
    assert.deepEqual(decodeFindCoordinatorResponse(version, encodeFindCoordinatorResponse(version, response)), response);
  }

  assert.throws(() => encodeFindCoordinatorResponse(2, { ...response0, apiVersion: 0 }), /does not match/);
  assert.throws(() => encodeFindCoordinatorResponseV1(0, broker, null, -1), /throttle time/);
  const badThrottle = Buffer.from(encodeFindCoordinatorResponse(1, {
    apiVersion: 1, throttleTimeMs: 0, errorCode: 0, errorMessage: null, coordinator: broker,
  }));
  badThrottle.writeInt32BE(-1, 0);
  assert.throws(() => decodeFindCoordinatorResponse(1, badThrottle), /negative throttle/);
  assert.throws(() => decodeFindCoordinatorResponse(0, encodeFindCoordinatorResponse(0, {
    apiVersion: 0, errorCode: 0, coordinator: { nodeId: -1, host: '', port: 0 },
  })), /invalid broker address/);
  assert.throws(() => decodeFindCoordinatorResponseV0(new KafkaEncoder()
    .writeInt16(0).writeInt32(-1).writeString('').writeInt32(0).toUint8Array()), /invalid broker address/u);
  assert.throws(() => encodeFindCoordinatorResponse(4, {
    apiVersion: 4, throttleTimeMs: -1, coordinators: [],
  }), /invalid throttle time/u);
  const validV1 = encodeFindCoordinatorResponse(1, {
    apiVersion: 1, throttleTimeMs: 0, errorCode: 0, errorMessage: null, coordinator: broker,
  });
  assert.throws(() => decodeFindCoordinatorResponse(1, Uint8Array.from([...validV1, 0])), /unread bytes/);
});

test('consumer subscription and assignment metadata handles versions and malformed payloads', () => {
  assert.deepEqual(decodeConsumerSubscription(encodeConsumerSubscriptionV0(['z', 'a'])), { topics: ['a', 'z'] });
  assert.deepEqual(decodeConsumerAssignment(encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [1, 3] }])), [
    { topic: 'orders', partitions: [1, 3] },
  ]);
  for (const version of [1, 2, 3]) {
    const encoder = new KafkaEncoder().writeInt16(version).writeArray(['orders'], (topic, output) => output.writeString(topic))
      .writeNullableBytes(null);
    if (version >= 1) {
      encoder.writeArray([{ topic: 'orders', partitions: [0, 2] }], (subscription, output) => {
        output.writeString(subscription.topic).writeArray(subscription.partitions, (partition, nested) => {
          nested.writeInt32(partition);
        });
      });
    }
    if (version >= 2) {encoder.writeInt32(0);}
    if (version >= 3) {encoder.writeNullableString('consumer');}
    assert.deepEqual(decodeConsumerSubscription(encoder.toUint8Array()), { topics: ['orders'] });
  }
  assert.throws(() => encodeConsumerAssignmentV0([{ topic: 'orders', partitions: [-1] }]), /non-negative/);
  assert.throws(() => decodeConsumerSubscription(new KafkaEncoder().writeInt16(4).toUint8Array()), /Unsupported consumer subscription version/);
  assert.throws(() => decodeConsumerAssignment(new KafkaEncoder().writeInt16(-1).toUint8Array()), /Unsupported consumer assignment version/);
  const nullTopics = new KafkaEncoder().writeInt16(0).writeInt32(-1).writeNullableBytes(null).toUint8Array();
  assert.throws(() => decodeConsumerSubscription(nullTopics), /collection length/);
  assert.throws(() => decodeConsumerAssignment(nullTopics), /collection length/);
  const negativePartition = new KafkaEncoder().writeInt16(0).writeArray([
    { topic: 'orders', partitions: [-1] },
  ], (topic, output) => output.writeString(topic.topic).writeArray(topic.partitions, (partition, nested) => nested.writeInt32(partition)))
    .writeNullableBytes(null).toUint8Array();
  assert.throws(() => decodeConsumerAssignment(negativePartition), /negative partition/);
});

test('JoinGroup request and response codecs exercise classic, flexible, and newer fields', () => {
  const requestBase = {
    groupId: 'group-a', sessionTimeoutMs: 10_000, rebalanceTimeoutMs: 20_000, memberId: 'member-a',
    groupInstanceId: 'instance-a', protocolType: 'consumer', protocols: [{ name: 'range', metadata: bytes }],
    reason: 'rejoin',
  };
  for (const version of [0, 1, 2, 5, 6, 7, 8, 9]) {
    const decoded = decodeJoinGroupRequest(version, encodeJoinGroupRequest(version, { ...requestBase, groupInstanceId: version >= 5 ? requestBase.groupInstanceId : null }));
    assert.equal(decoded.groupId, 'group-a');
    assert.equal(decoded.rebalanceTimeoutMs, version === 0 ? 10_000 : 20_000);
    assert.equal(decoded.groupInstanceId, version >= 5 ? 'instance-a' : undefined);
    assert.equal(decoded.reason, version >= 8 ? 'rejoin' : undefined);
    assert.deepEqual(decoded.protocols, [{ name: 'range', metadata: bytes }]);
  }
  const version1 = encodeJoinGroupRequestV1({
    groupId: 'group-a', sessionTimeoutMs: 10_000, rebalanceTimeoutMs: 20_000,
    memberId: 'member-a', protocolName: 'range', metadata: bytes,
  });
  assert.equal(decodeJoinGroupRequest(1, version1).protocolType, 'consumer');

  for (const version of [0, 2, 5, 6, 7, 8, 9]) {
    const response = {
      throttleTimeMs: 3, errorCode: 0, generationId: 4,
      protocolType: version >= 7 ? 'consumer' : null,
      protocolName: 'range', leader: 'member-a', memberId: 'member-a',
      ...(version >= 9 ? { skipAssignment: true } : {}),
      members: [{ memberId: 'member-a', ...(version >= 5 ? { groupInstanceId: 'instance-a' } : {}), metadata: bytes }],
    };
    const decoded = decodeJoinGroupResponse(version, encodeJoinGroupResponse(version, response));
    assert.equal(decoded.throttleTimeMs, version >= 2 ? 3 : 0);
    assert.equal(decoded.generationId, 4);
    assert.equal(decoded.protocolType, version >= 7 ? 'consumer' : undefined);
    assert.equal(decoded.skipAssignment, version >= 9 ? true : undefined);
    assert.equal(decoded.members[0]?.groupInstanceId, version >= 5 ? 'instance-a' : undefined);
  }
  assert.equal(decodeJoinGroupResponseV1(encodeJoinGroupResponse(1, {
    errorCode: 0, generationId: 1, protocolName: 'range', leader: 'm', memberId: 'm', members: [],
  })).generationId, 1);
  assert.throws(() => encodeJoinGroupRequest(10, requestBase), /not supported/);
  assert.throws(() => encodeJoinGroupRequest(5, { ...requestBase, protocolType: '', protocols: [] }), /must include/);
  const noProtocols = new KafkaEncoder().writeString('g').writeInt32(1).writeInt32(1).writeString('m')
    .writeString('consumer').writeArray([], () => {}).toUint8Array();
  assert.throws(() => decodeJoinGroupRequest(1, noProtocols), /no supported protocols/);
});

test('SyncGroup and Heartbeat codecs cover versioned fields and wrappers', () => {
  for (const version of [0, 1, 2, 3, 4, 5]) {
    const request = {
      groupId: 'group-a', generationId: 2, memberId: 'member-a',
      ...(version >= 3 ? { groupInstanceId: 'instance-a' } : {}),
      ...(version >= 5 ? { protocolType: 'consumer', protocolName: 'range' } : {}),
      assignments: [{ memberId: 'member-a', assignment: bytes }],
    };
    const decoded = decodeSyncGroupRequest(version, encodeSyncGroupRequest(version, request));
    assert.equal(decoded.groupInstanceId, version >= 3 ? 'instance-a' : undefined);
    assert.equal(decoded.protocolName, version >= 5 ? 'range' : undefined);
    assert.deepEqual(decoded.assignments, request.assignments);

    const response = {
      throttleTimeMs: 4, errorCode: 0, protocolType: version >= 5 ? 'consumer' : null,
      protocolName: version >= 5 ? 'range' : null, assignment: bytes,
    };
    const decodedResponse = decodeSyncGroupResponse(version, encodeSyncGroupResponse(version, response));
    assert.equal(decodedResponse.throttleTimeMs, version === 0 ? 0 : 4);
    assert.equal(decodedResponse.protocolType, version >= 5 ? 'consumer' : null);
    assert.deepEqual(decodedResponse.assignment, bytes);
  }
  const syncV0 = encodeSyncGroupRequestV0({ groupId: 'g', generationId: 1, memberId: 'm', assignments: [] });
  assert.equal(decodeSyncGroupRequest(0, syncV0).memberId, 'm');
  assert.deepEqual(decodeSyncGroupResponseV0(encodeSyncGroupResponse(0, {
    throttleTimeMs: 0, errorCode: 9, protocolType: null, protocolName: null, assignment: bytes,
  })), { errorCode: 9, assignment: bytes });

  for (const version of [0, 1, 2, 3, 4]) {
    const request = {
      groupId: 'group-a', generationId: 2, memberId: 'member-a',
      ...(version >= 3 ? { groupInstanceId: 'instance-a' } : {}),
    };
    assert.deepEqual(decodeHeartbeatRequest(version, encodeHeartbeatRequest(version, request)), request);
    const response = { throttleTimeMs: 3, errorCode: 9 };
    assert.deepEqual(decodeHeartbeatResponse(version, encodeHeartbeatResponse(version, response)), {
      throttleTimeMs: version === 0 ? 0 : 3, errorCode: 9,
    });
  }
  assert.equal(decodeHeartbeatRequest(0, encodeHeartbeatRequestV0({ groupId: 'g', generationId: 0, memberId: 'm' })).groupId, 'g');
  assert.equal(decodeHeartbeatResponseV0(encodeHeartbeatResponse(0, { throttleTimeMs: 0, errorCode: 7 })), 7);
  assert.throws(() => encodeSyncGroupRequest(6, { groupId: 'g', generationId: 0, memberId: 'm', assignments: [] }), /not supported/);
  assert.throws(() => encodeHeartbeatRequest(5, { groupId: 'g', generationId: 0, memberId: 'm' }), /not supported/);
});

test('LeaveGroup codecs cover single and multiple member layouts', () => {
  for (const version of [0, 1, 2, 3, 4, 5]) {
    const options = version < 3
      ? { groupId: 'group-a', memberId: 'member-a' }
      : { groupId: 'group-a', members: [{ memberId: 'member-a', groupInstanceId: 'instance-a', reason: 'done' }] };
    const decodedRequest = decodeLeaveGroupRequest(version, encodeLeaveGroupRequest(version, options));
    assert.equal(decodedRequest.groupId, 'group-a');
    assert.equal(decodedRequest.members[0]?.memberId, 'member-a');
    assert.equal(decodedRequest.members[0]?.reason, version >= 5 ? 'done' : undefined);

    const response = {
      errorCode: 0, throttleTimeMs: 4,
      members: [{ memberId: 'member-a', groupInstanceId: 'instance-a', errorCode: 0 }],
    };
    const decodedResponse = decodeLeaveGroupResponse(version, encodeLeaveGroupResponse(version, response));
    assert.equal(decodedResponse.throttleTimeMs, version === 0 ? 0 : 4);
    assert.equal(decodedResponse.errorCode, 0);
    assert.equal(decodedResponse.members[0]?.memberId, version >= 3 ? 'member-a' : undefined);
  }
  assert.deepEqual(decodeLeaveGroupRequest(0, encodeLeaveGroupRequestV0({ groupId: 'g', memberId: 'm' })), {
    groupId: 'g', members: [{ memberId: 'm' }],
  });
  assert.equal(decodeLeaveGroupResponseV0(encodeLeaveGroupResponse(0, { errorCode: 8 })), 8);
  assert.throws(() => encodeLeaveGroupRequest(0, { groupId: 'g', members: [] }), /exactly one member/);
  assert.throws(() => encodeLeaveGroupRequest(3, { groupId: 'g' }), /requires a member list/);
  assert.throws(() => encodeLeaveGroupRequest(6, { groupId: 'g', memberId: 'm' }), /not supported/);
  assert.throws(() => decodeLeaveGroupRequest(6, new Uint8Array()), /not supported/);
  assert.throws(() => encodeLeaveGroupResponse(6, { errorCode: 0 }), /not supported/);
  assert.throws(() => decodeLeaveGroupResponse(6, new Uint8Array()), /not supported/);
  assert.throws(() => encodeLeaveGroupResponse(1, { errorCode: 0, throttleTimeMs: -1 }), /throttle time/);
  const negativeThrottle = Buffer.from(encodeLeaveGroupResponse(1, { errorCode: 0, throttleTimeMs: 0 }));
  negativeThrottle.writeInt32BE(-1, 0);
  assert.throws(() => decodeLeaveGroupResponse(1, negativeThrottle), /negative throttle/);
});

test('Offset wrapper codecs preserve topic, group, and committed offset structures', () => {
  const namedTopic = { topic: 'orders', partitions: [0, 1] };
  assert.deepEqual(decodeOffsetFetchRequest(1, encodeOffsetFetchRequestV1({ groupId: 'g', topics: [namedTopic] })), {
    groupId: 'g', topics: [{ name: 'orders', partitions: [0, 1] }], requireStable: false,
  });

  for (const version of [2, 7, 8, 9, 10]) {
    const options = version >= 8
      ? { groups: [{ groupId: 'g', memberId: version >= 9 ? 'm' : null, memberEpoch: version >= 9 ? 3 : undefined, topics: [version >= 10 ? { topic: '', topicId, partitions: [0] } : namedTopic] }], requireStable: true }
      : { groupId: 'g', topics: version === 2 ? null : [namedTopic], requireStable: true };
    const wire = encodeOffsetFetchRequest(version, options);
    const expectedTopic = (topic) => version >= 10
      ? { name: null, topicId: topic.topicId, partitions: topic.partitions }
      : { name: topic.topic, partitions: topic.partitions };
    const expected = version >= 8
      ? {
        groups: options.groups.map((group) => ({
          groupId: group.groupId,
          ...(version >= 9 ? { memberId: group.memberId, memberEpoch: group.memberEpoch } : {}),
          topics: group.topics === null ? null : group.topics.map(expectedTopic),
        })),
        requireStable: true,
      }
      : {
        groupId: options.groupId,
        topics: options.topics === null ? null : options.topics.map(expectedTopic),
        requireStable: version >= 7,
      };
    assert.deepEqual(decodeOffsetFetchRequest(version, wire), {
      ...expected,
    });
  }

  const responseTopic = { name: 'orders', partitions: [{
    partitionIndex: 1, committedOffset: 42n, metadata: 'm', errorCode: 0,
  }] };
  const responseV1 = encodeOffsetFetchResponse(1, [responseTopic], 0, 0);
  assert.deepEqual(decodeOffsetFetchResponseV1(responseV1), [responseTopic]);
  assert.deepEqual(decodeOffsetFetchResponse(1, responseV1), {
    errorCode: 0, throttleTimeMs: 0, topics: [responseTopic],
  });

  assert.ok(encodeOffsetCommitRequestV2({
    groupId: 'g', generationId: 1, memberId: 'm', retentionTimeMs: 10n,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 1, offset: 42n }] }],
  }).byteLength > 0);
  assert.ok(encodeOffsetCommitRequest(9, {
    groupId: 'g', generationId: 1, memberId: 'm', groupInstanceId: 'i',
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, offset: 1n, committedLeaderEpoch: 2, metadata: null }] }],
  }).byteLength > 0);
  const commitResponse = encodeOffsetCommitResponse(2, [{
    name: 'orders', partitions: [{ partitionIndex: 1, errorCode: 0 }],
  }], 0);
  assert.deepEqual(decodeOffsetCommitResponseV2(commitResponse), [{
    name: 'orders', partitions: [{ partitionIndex: 1, errorCode: 0 }],
  }]);
  assert.deepEqual(decodeOffsetCommitResponse(2, commitResponse), {
    throttleTimeMs: 0, topics: [{ name: 'orders', partitions: [{ partitionIndex: 1, errorCode: 0 }] }],
  });

  assert.throws(() => encodeOffsetFetchRequest(11, { groupId: 'g', topics: [namedTopic] }), /not supported/);
  assert.throws(() => decodeOffsetFetchResponse(11, new Uint8Array()), /not supported/);
  const broker = brokerError(7, 'fetch offset');
  assert.ok(broker instanceof KafkaBrokerError);
  assert.match(broker.message, /fetch offset/);
  assert.ok(bytes.byteLength > 0);
  assert.throws(() => encodeOffsetCommitRequest(11, {
    groupId: 'g', generationId: 1, memberId: 'm', topics: [],
  }), KafkaProtocolError);
});

test('older group requests reject identity changes', () => {
  const member = { groupId: 'g', memberId: 'm', groupInstanceId: 'i', generationId: 1 };
  assert.throws(() => encodeFindCoordinatorRequest(0, { keys: ['txn'], keyType: 1 }), /key type/);
  assert.throws(() => encodeJoinGroupRequest(4, member), /static membership/);
  assert.throws(() => encodeSyncGroupRequest(2, member), /static membership/);
  assert.throws(() => encodeHeartbeatRequest(2, member), /static membership/);
  assert.throws(() => encodeLeaveGroupRequest(2, { groupId: 'g', members: [member] }), /static membership/);
});
