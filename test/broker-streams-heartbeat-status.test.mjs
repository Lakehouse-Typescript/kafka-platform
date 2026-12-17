import assert from 'node:assert/strict';
import test from 'node:test';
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
