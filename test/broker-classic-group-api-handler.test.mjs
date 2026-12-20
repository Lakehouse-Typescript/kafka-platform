import assert from 'node:assert/strict';
import test from 'node:test';
import { dispatchClassicGroupApiRequest } from '../dist/broker/classic-group-api-handler.js';
import {
  decodeListGroupsResponse,
  encodeListGroupsRequest,
  listGroupsApiKey,
} from '../dist/protocol/group-admin.js';
import {
  decodeOffsetDeleteResponseV0,
  encodeOffsetDeleteRequestV0,
  offsetDeleteApiKey,
} from '../dist/protocol/offset-admin.js';
import {
  coordinatorNotAvailable,
  groupAuthorizationFailed,
  topicAuthorizationFailed,
  unknownTopicOrPartition,
} from '../dist/protocol/error-codes.js';

const errors = {
  clusterResourceName: 'kafka-cluster',
  coordinatorNotAvailable,
  groupAuthorizationFailed,
  topicAuthorizationFailed,
  unknownTopicOrPartition,
};

function dispatch(context, apiKey, apiVersion, body) {
  return dispatchClassicGroupApiRequest(context, { apiKey, apiVersion, body },
    new AbortController().signal, '127.0.0.1', { principal: 'User:client' });
}

test('OffsetDelete preserves per-partition results for a mixed request', async () => {
  let forwarded;
  const context = {
    errors,
    isAuthorized: (_principal, _host, _type, name) => name !== 'restricted',
    isTopicPartitionKnown: (name, partition) => name === 'orders' && partition < 2,
    requireGroupCoordinator: () => ({
      async deleteOffsets(request) {
        forwarded = request;
        return { errorCode: 0, throttleTimeMs: 0, topics: [{
          name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 0 }],
        }] };
      },
    }),
  };
  const body = encodeOffsetDeleteRequestV0({ groupId: 'group', topics: [
    { name: 'orders', partitions: [0, 1, 2] },
    { name: 'missing', partitions: [0] },
    { name: 'restricted', partitions: [0] },
  ] });
  const response = decodeOffsetDeleteResponseV0(await dispatch(context, offsetDeleteApiKey, 0, body));
  assert.deepEqual(forwarded, { groupId: 'group', topics: [{ name: 'orders', partitions: [0, 1] }] });
  assert.deepEqual(response.topics, [
    { name: 'orders', partitions: [
      { partitionIndex: 0, errorCode: 0 },
      { partitionIndex: 1, errorCode: coordinatorNotAvailable },
      { partitionIndex: 2, errorCode: unknownTopicOrPartition },
    ] },
    { name: 'missing', partitions: [{ partitionIndex: 0, errorCode: unknownTopicOrPartition }] },
    { name: 'restricted', partitions: [{ partitionIndex: 0, errorCode: topicAuthorizationFailed }] },
  ]);
});

test('ListGroups includes groups with group-level describe permission', async () => {
  let filters;
  const context = {
    errors,
    isAuthorized: (_principal, _host, _type, name) => name === 'visible',
    requireGroupCoordinator: () => ({
      listGroups(states, types) {
        filters = { states, types };
        return [
          { groupId: 'visible', protocolType: 'consumer', state: 'Stable', type: 'consumer' },
          { groupId: 'hidden', protocolType: 'consumer', state: 'Stable', type: 'consumer' },
        ];
      },
    }),
  };
  const body = encodeListGroupsRequest(5, { statesFilter: ['Stable'], typesFilter: ['consumer'] });
  const response = decodeListGroupsResponse(5, await dispatch(context, listGroupsApiKey, 5, body));
  assert.deepEqual(filters, { states: ['Stable'], types: ['consumer'] });
  assert.deepEqual(response.groups.map(({ groupId }) => groupId), ['visible']);
});
