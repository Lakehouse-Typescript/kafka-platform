import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeAlterClientQuotasRequest, decodeAlterClientQuotasResponse,
  decodeDescribeClientQuotasRequest, decodeDescribeClientQuotasResponse,
  encodeAlterClientQuotasRequest, encodeAlterClientQuotasResponse,
  encodeDescribeClientQuotasRequest, encodeDescribeClientQuotasResponse,
} from '../../dist/protocol/client-quotas.js';

test('client quota codecs round trip v0 and flexible v1 forms', () => {
  for (const version of [0, 1]) {
    const describeRequest = {
      components: [
        { entityType: 'user', matchType: 0, match: 'user03' },
        { entityType: 'client-id', matchType: 1, match: null },
      ],
      strict: true,
    };
    assert.deepEqual(decodeDescribeClientQuotasRequest(version, encodeDescribeClientQuotasRequest(version, describeRequest)), describeRequest);
    const describeResponse = {
      throttleTimeMs: 2, errorCode: 0, errorMessage: null,
      entries: [{
        entity: [{ entityType: 'user', entityName: 'user03' }, { entityType: 'client-id', entityName: null }],
        values: [{ key: 'producer_byte_rate', value: 1000.5 }],
      }],
    };
    assert.deepEqual(decodeDescribeClientQuotasResponse(version, encodeDescribeClientQuotasResponse(version, describeResponse)), describeResponse);
    const nullEntries = { ...describeResponse, entries: null };
    assert.deepEqual(decodeDescribeClientQuotasResponse(version, encodeDescribeClientQuotasResponse(version, nullEntries)), nullEntries);

    const alterRequest = {
      entries: [{
        entity: [{ entityType: 'user', entityName: 'user03' }],
        ops: [{ key: 'producer_byte_rate', value: 1000.5, remove: false }, { key: 'request_percentage', value: 0, remove: true }],
      }],
      validateOnly: true,
    };
    assert.deepEqual(decodeAlterClientQuotasRequest(version, encodeAlterClientQuotasRequest(version, alterRequest)), alterRequest);
    const alterResponse = {
      throttleTimeMs: 3,
      entries: [{ errorCode: 0, errorMessage: null, entity: [{ entityType: 'user', entityName: 'user03' }] }],
    };
    assert.deepEqual(decodeAlterClientQuotasResponse(version, encodeAlterClientQuotasResponse(version, alterResponse)), alterResponse);
  }
});

test('client quota codecs reject unsupported versions and negative throttles', () => {
  assert.throws(() => encodeDescribeClientQuotasRequest(2, { components: [], strict: false }), /not supported/);
  assert.throws(() => decodeAlterClientQuotasResponse(-1, new Uint8Array()), /not supported/);
  assert.throws(() => decodeDescribeClientQuotasResponse(0, encodeDescribeClientQuotasResponse(0, {
    throttleTimeMs: -1, errorCode: 0, errorMessage: null, entries: null,
  })), /negative throttle/);
});
