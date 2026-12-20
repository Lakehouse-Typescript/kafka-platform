import assert from 'node:assert/strict';
import test from 'node:test';
import { dispatchShareGroupApiRequest } from '../dist/broker/share-group-api-handler.js';
import { KafkaProtocolError } from '../dist/errors.js';
import { invalidRequest } from '../dist/protocol/error-codes.js';
import {
  decodeShareAcknowledgeResponse, decodeShareFetchResponse, encodeShareAcknowledgeRequest,
  encodeShareFetchRequest, shareAcknowledgeApiKey, shareFetchApiKey,
} from '../dist/protocol/share.js';

const context = {
  errors: {},
  isAuthorized: () => true,
  requireLogManager() {throw new Error('Unexpected log access');},
  requireShareFetchManager() {throw new Error('Unexpected share fetch');},
};
const signal = new AbortController().signal;
const dispatch = (request) => dispatchShareGroupApiRequest(context, request, signal, 'localhost', 'connection',
  { principal: 'User:test' }, {});

test('share fetch and acknowledgement reject missing group or invalid member IDs', async () => {
  for (const [apiKey, encode, decode] of [
    [shareFetchApiKey, encodeShareFetchRequest, decodeShareFetchResponse],
    [shareAcknowledgeApiKey, encodeShareAcknowledgeRequest, decodeShareAcknowledgeResponse],
  ]) {
    for (const apiVersion of [1, 2]) {
      for (const [groupId, memberId] of [[null, 'member'], ['group', null], ['group', ''], ['group', 'x'.repeat(37)]]) {
        const body = encode(apiVersion, { groupId, memberId, shareSessionEpoch: 0, maxWaitMs: 0,
          minBytes: 0, maxBytes: 1024, maxRecords: 1, batchSize: 1, topics: [], forgottenTopicsData: [] });
        const response = decode(apiVersion, await dispatch({ apiKey, apiVersion, body }));
        assert.equal(response.errorCode, invalidRequest);
        assert.deepEqual(response.responses, []);
      }
    }
    await assert.rejects(dispatch({ apiKey, apiVersion: 0, body: new Uint8Array() }), KafkaProtocolError);
  }
  await assert.rejects(dispatch({ apiKey: -1, apiVersion: 1, body: new Uint8Array() }), KafkaProtocolError);
});
