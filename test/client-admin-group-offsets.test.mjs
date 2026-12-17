import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaAdminApi } from '../dist/client/kafka-admin-api.js';
import { KafkaBrokerError, KafkaProtocolError } from '../dist/errors.js';
import {
  decodeFindCoordinatorRequestV1, decodeLeaveGroupRequest, encodeFindCoordinatorResponseV1, encodeLeaveGroupResponse,
} from '../dist/protocol/consumer.js';
import {
  decodeOffsetCommitRequest, decodeOffsetFetchRequest, encodeOffsetCommitResponse, encodeOffsetFetchResponse,
} from '../dist/protocol/offset.js';

const coordinator = { nodeId: 1, host: 'broker', port: 9092 };

function fixture() {
  const calls = [];
  const state = { lookupError: 0 };
  const admin = new KafkaAdminApi({
    brokerErrorNames: new Map([[15, 'COORDINATOR_NOT_AVAILABLE']]),
    async requestBootstrapBroker(apiKey, versions, body) {
      assert.equal(apiKey, 10);
      assert.deepEqual(versions, { minimum: 1, maximum: 1 });
      calls.push(['lookup', decodeFindCoordinatorRequestV1(body)]);
      return { body: encodeFindCoordinatorResponseV1(state.lookupError, coordinator, null, 3) };
    },
    async requestBrokerWithVersion(target, apiKey, versions, encode) {
      assert.deepEqual(target, coordinator);
      const version = versions.maximum;
      const body = encode(version);
      if (apiKey === 13) {
        const request = decodeLeaveGroupRequest(version, body);
        calls.push(['leave', request]);
        return { apiVersion: version, response: { body: encodeLeaveGroupResponse(version, {
          errorCode: 0, members: request.members.map((member) => ({ ...member, groupInstanceId: member.groupInstanceId ?? null, errorCode: 0 })),
        }) } };
      }
      if (apiKey === 9) {
        calls.push(['fetch', decodeOffsetFetchRequest(version, body)]);
        return { apiVersion: version, response: { body: encodeOffsetFetchResponse(version, [{
          name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 7n, committedLeaderEpoch: 2, metadata: null, errorCode: 0 }],
        }]) } };
      }
      assert.equal(apiKey, 8);
      const request = decodeOffsetCommitRequest(version, body);
      calls.push(['alter', request]);
      return { apiVersion: version, response: { body: encodeOffsetCommitResponse(version, request.topics.map((topic) => ({
        name: topic.name, partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: 0 })),
      }))) } };
    },
  });
  return { admin, calls, state };
}

test('group administration routes member removal and stable offset operations', async () => {
  const { admin, calls, state } = fixture();
  const members = [{ memberId: 'member', groupInstanceId: 'instance' }];
  const removed = await admin.removeMembersFromConsumerGroup({ groupId: 'group', members });
  assert.equal(removed.errorCode, 0);
  assert.deepEqual(removed.members, [{ ...members[0], errorCode: 0 }]);
  const fetched = await admin.fetchGroupOffsets({ groupId: 'group' });
  assert.equal(fetched.topics[0].partitions[0].committedOffset, 7n);
  assert.equal(calls.find(([kind]) => kind === 'fetch')[1].requireStable, true);
  const topics = [{ name: 'orders', partitions: [{ partitionIndex: 0, committedOffset: 8n, committedLeaderEpoch: 2, committedMetadata: 'updated' }] }];
  const altered = await admin.alterGroupOffsets({ groupId: 'group', topics });
  assert.equal(altered.topics[0].partitions[0].errorCode, 0);
  assert.deepEqual(calls.find(([kind]) => kind === 'alter')[1].topics, topics);
  assert.ok(calls.filter(([kind]) => kind === 'lookup').every(([, request]) => request.key === 'group'));
  state.lookupError = 15;
  for (const operation of [
    () => admin.removeMembersFromConsumerGroup({ groupId: 'group', members }),
    () => admin.fetchGroupOffsets({ groupId: 'group' }),
    () => admin.alterGroupOffsets({ groupId: 'group', topics }),
  ]) {await assert.rejects(operation(), (error) => error instanceof KafkaBrokerError && error.errorCode === 15);}
});

test('group administration validates members and offset changes before lookup', async () => {
  const { admin, calls } = fixture();
  for (const options of [
    { groupId: '', members: [{ memberId: 'a' }] }, { groupId: 'g', members: [] },
    { groupId: 'g', members: [{ memberId: '' }] }, { groupId: 'g', members: [{ memberId: 'a' }, { memberId: 'a' }] },
  ]) {await assert.rejects(admin.removeMembersFromConsumerGroup(options), KafkaProtocolError);}
  await assert.rejects(admin.fetchGroupOffsets({ groupId: '' }), KafkaProtocolError);
  await assert.rejects(admin.alterGroupOffsets({ groupId: '', topics: [] }), KafkaProtocolError);
  assert.deepEqual(await admin.alterGroupOffsets({ groupId: 'g', topics: [] }), { throttleTimeMs: 0, topics: [] });
  const partition = { partitionIndex: 0, committedOffset: 1n };
  const topic = { name: 'orders', partitions: [partition] };
  for (const topics of [
    [{ ...topic, name: '' }], [{ ...topic, topicId: 'id' }], [topic, topic], [{ ...topic, partitions: [] }],
    ...[{ partitionIndex: -1 }, { partitionIndex: 0x8000_0000 }, { committedOffset: -1n },
      { committedOffset: 1n << 63n }, { committedLeaderEpoch: -2 }, { committedLeaderEpoch: 0x8000_0000 },
      { committedMetadata: 42 }].map((change) => [{ ...topic, partitions: [{ ...partition, ...change }] }]),
    [{ ...topic, partitions: [partition, partition] }],
  ]) {await assert.rejects(admin.alterGroupOffsets({ groupId: 'g', topics }), KafkaProtocolError);}
  assert.deepEqual(calls, []);
});
