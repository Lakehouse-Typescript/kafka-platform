import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  consumerGroupHeartbeatApiKey,
  decodeConsumerGroupHeartbeatRequest,
  decodeConsumerGroupHeartbeatResponse,
  encodeConsumerGroupHeartbeatRequest,
  encodeConsumerGroupHeartbeatResponse,
} from '../../dist/protocol/consumer-group.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';

test('ConsumerGroupHeartbeat request codecs preserve nullable subscriptions and topic assignments', () => {
  assert.equal(consumerGroupHeartbeatApiKey, 68);
  for (const version of [0, 1]) {
    const request = {
      groupId: 'group-a', memberId: 'member-a', memberEpoch: 3,
      instanceId: 'instance-a', rackId: 'rack-a', rebalanceTimeoutMs: 30_000,
      subscribedTopicNames: ['orders', 'payments'],
      subscribedTopicRegex: version >= 1 ? '.*-events' : null,
      serverAssignor: 'range',
      topicPartitions: [{ topicId, partitions: [0, 1] }],
    };
    assert.deepEqual(decodeConsumerGroupHeartbeatRequest(version, encodeConsumerGroupHeartbeatRequest(version, request)), request);
  }

  const nullable = {
    groupId: 'group-a', memberId: '', memberEpoch: -1, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 0, subscribedTopicNames: null, subscribedTopicRegex: null,
    serverAssignor: null, topicPartitions: null,
  };
  assert.deepEqual(decodeConsumerGroupHeartbeatRequest(0, encodeConsumerGroupHeartbeatRequest(0, nullable)), nullable);
});

test('ConsumerGroupHeartbeat response handles absent and present assignments', () => {
  for (const assignment of [null, { topicPartitions: [{ topicId, partitions: [2, 5] }] }]) {
    const response = {
      throttleTimeMs: 3, errorCode: 0, errorMessage: null, memberId: 'member-a',
      memberEpoch: 4, heartbeatIntervalMs: 5_000, assignment,
    };
    assert.deepEqual(
      decodeConsumerGroupHeartbeatResponse(1, encodeConsumerGroupHeartbeatResponse(1, response)),
      response,
    );
  }
  const rejected = {
    throttleTimeMs: 0, errorCode: 15, errorMessage: 'group unavailable', memberId: null,
    memberEpoch: -1, heartbeatIntervalMs: 0, assignment: null,
  };
  assert.deepEqual(
    decodeConsumerGroupHeartbeatResponse(0, encodeConsumerGroupHeartbeatResponse(0, rejected)),
    rejected,
  );
});

test('ConsumerGroupHeartbeat validates versions, UUIDs, assignment presence, and timers', () => {
  const request = {
    groupId: 'group-a', memberId: '', memberEpoch: -1, instanceId: null, rackId: null,
    rebalanceTimeoutMs: 0, subscribedTopicNames: null, subscribedTopicRegex: null,
    serverAssignor: null, topicPartitions: null,
  };
  assert.throws(() => encodeConsumerGroupHeartbeatRequest(-1, request), /not supported/);
  assert.throws(() => decodeConsumerGroupHeartbeatRequest(2, new Uint8Array()), /not supported/);
  assert.throws(() => encodeConsumerGroupHeartbeatRequest(0, {
    ...request, topicPartitions: [{ topicId: 'invalid', partitions: [] }],
  }), /16-byte base64url UUID/);
  assert.throws(() => encodeConsumerGroupHeartbeatResponse(2, {
    throttleTimeMs: 0, errorCode: 0, errorMessage: null, memberId: null,
    memberEpoch: -1, heartbeatIntervalMs: 0, assignment: null,
  }), /not supported/);
  assert.throws(() => decodeConsumerGroupHeartbeatResponse(0, new KafkaEncoder()
    .writeInt32(0).writeInt16(0).writeCompactNullableString(null).writeCompactNullableString(null)
    .writeInt32(0).writeInt32(0).writeInt8(0).writeTaggedFields().toUint8Array()), /invalid assignment presence/);
  for (const [throttleTimeMs, heartbeatIntervalMs] of [[-1, 0], [0, -1]]) {
    assert.throws(() => decodeConsumerGroupHeartbeatResponse(0, encodeConsumerGroupHeartbeatResponse(0, {
      throttleTimeMs, errorCode: 0, errorMessage: null, memberId: null,
      memberEpoch: -1, heartbeatIntervalMs, assignment: null,
    })), /negative throttle or heartbeat interval/);
  }
  assert.throws(() => decodeConsumerGroupHeartbeatRequest(0, Uint8Array.of(0)), KafkaProtocolError);
});

test('v0 rejects regex subscriptions', () => {
  assert.throws(() => encodeConsumerGroupHeartbeatRequest(0, { subscribedTopicRegex: 'events.*' }), /regex subscriptions/);
});
