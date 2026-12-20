import assert from 'node:assert/strict';
import test from 'node:test';
import { dispatchRecordAndOffsetApiRequest } from '../dist/broker/record-offset-api-handler.js';
import { offsetFetchApiKey } from '../dist/protocol/consumer.js';
import { decodeOffsetFetchResponse, encodeOffsetFetchRequest } from '../dist/protocol/offset.js';

test('offset fetch reports group errors in the response shape for each protocol version', async () => {
  const context = {
    requireLogManager: () => ({}),
    isAuthorized: () => false,
    errors: { groupAuthorizationFailed: 30 },
  };
  const topics = [{ name: 'orders', partitions: [0, 2] }];
  for (const version of [1, 2, 7, 8]) {
    const body = encodeOffsetFetchRequest(version, { groupId: 'orders-group', topics });
    const response = await dispatchRecordAndOffsetApiRequest(context,
      { apiKey: offsetFetchApiKey, apiVersion: version, body }, new AbortController().signal,
      'broker', 'localhost', { principal: 'client' }, {});
    const decoded = decodeOffsetFetchResponse(version, response);
    assert.equal(decoded.errorCode, version === 1 ? 0 : 30);
    if (version === 1) {
      assert.deepEqual(decoded.topics[0].partitions.map(({ partitionIndex, errorCode }) => [partitionIndex, errorCode]),
        [[0, 30], [2, 30]]);
    } else if (version < 8) {
      assert.deepEqual(decoded.topics, []);
    } else {
      assert.deepEqual(decoded.groups, [{ groupId: 'orders-group', topics: [], errorCode: 30 }]);
    }
  }
});
