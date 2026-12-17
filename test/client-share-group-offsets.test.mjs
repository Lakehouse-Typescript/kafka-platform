import assert from 'node:assert/strict';
import test from 'node:test';
import { describeShareGroupOffsets } from '../dist/client/kafka-share-group-admin-api.js';
import { decodeFindCoordinatorRequestV1, encodeFindCoordinatorResponseV1 } from '../dist/protocol/consumer.js';
import {
  decodeDescribeShareGroupOffsetsRequest, encodeDescribeShareGroupOffsetsResponse,
} from '../dist/protocol/share-offsets.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const brokers = [
  {nodeId: 1, host: 'broker-a', port: 9092},
  {nodeId: 2, host: 'broker-b', port: 9092},
];

function transport() {
  const requests = [];
  let omit = false;
  return {
    requests,
    set omit(value) {omit = value;},
    async requestBootstrapBroker(key, versions, body) {
      assert.equal(key, 10);
      assert.deepEqual(versions, {minimum: 1, maximum: 1});
      const {key: groupId, keyType} = decodeFindCoordinatorRequestV1(body);
      assert.equal(keyType, 0);
      const error = groupId === 'unavailable' ? 15 : 0;
      const broker = groupId === 'third' ? brokers[1] : brokers[0];
      return {body: encodeFindCoordinatorResponseV1(error, broker, error ? 'not available' : null)};
    },
    async requestBrokerWithVersion(broker, key, versions, encode) {
      assert.equal(key, 90);
      assert.deepEqual(versions, {minimum: 0, maximum: 1});
      const apiVersion = broker.nodeId === 1 ? 1 : 0;
      const request = decodeDescribeShareGroupOffsetsRequest(apiVersion, encode(apiVersion));
      requests.push({broker: broker.nodeId, groups: request.groups.map(({groupId}) => groupId)});
      const groups = omit ? [] : request.groups.map(({groupId}) => ({
        groupId, errorCode: 0, errorMessage: null,
        topics: [{topicName: 'orders', topicId, partitions: [{partitionIndex: 0, startOffset: 12n,
          leaderEpoch: 2, lag: 3n, errorCode: 0, errorMessage: null}]}],
      }));
      return {apiVersion, response: {body: encodeDescribeShareGroupOffsetsResponse(apiVersion,
        {throttleTimeMs: broker.nodeId * 10, groups})}};
    },
  };
}

test('share offset descriptions group requests by coordinator and preserve input order', async () => {
  const api = transport();
  const groups = ['second', 'third', 'unavailable', 'first'].map((groupId) => ({groupId, topics: null}));
  const result = await describeShareGroupOffsets(api, {groups});
  assert.equal(result.throttleTimeMs, 20);
  assert.deepEqual(result.groups.map(({groupId, errorCode}) => [groupId, errorCode]), [
    ['second', 0], ['third', 0], ['unavailable', 15], ['first', 0],
  ]);
  assert.deepEqual(api.requests, [{broker: 1, groups: ['second', 'first']}, {broker: 2, groups: ['third']}]);
  assert.equal(result.groups[0].topics[0].partitions[0].lag, 3n);
  assert.equal(result.groups[1].topics[0].partitions[0].lag, undefined);
  assert.equal(result.groups[2].errorMessage, 'not available');
  api.omit = true;
  await assert.rejects(describeShareGroupOffsets(api, {groups: [groups[0]]}), /omitted group second/u);
});

test('share offset descriptions validate group selections before contacting a broker', async () => {
  const api = transport();
  assert.deepEqual(await describeShareGroupOffsets(api, {groups: []}), {throttleTimeMs: 0, groups: []});
  await assert.rejects(describeShareGroupOffsets(api, {groups: [{groupId: '', topics: null}]}), /must not be empty/u);
  await assert.rejects(describeShareGroupOffsets(api, {groups: [
    {groupId: 'same', topics: null}, {groupId: 'same', topics: []},
  ]}), /repeats a group ID/u);
  assert.deepEqual(api.requests, []);
});
