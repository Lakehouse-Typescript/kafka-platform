import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeAlterUserScramCredentialsRequest, decodeAlterUserScramCredentialsResponse,
  decodeDescribeUserScramCredentialsRequest, decodeDescribeUserScramCredentialsResponse,
  encodeAlterUserScramCredentialsRequest, encodeAlterUserScramCredentialsResponse,
  encodeDescribeUserScramCredentialsRequest, encodeDescribeUserScramCredentialsResponse,
} from '../../dist/protocol/scram-admin.js';

test('SCRAM credential describe and alter codecs round trip v0 payloads', () => {
  for (const users of [null, ['user03', 'user06']]) {
    const request = { users };
    assert.deepEqual(decodeDescribeUserScramCredentialsRequest(0, encodeDescribeUserScramCredentialsRequest(0, request)), request);
  }
  const describeResponse = {
    throttleTimeMs: 2, errorCode: 0, errorMessage: null,
    results: [{
      user: 'user03', errorCode: 0, errorMessage: null,
      credentialInfos: [{ mechanism: 1, iterations: 4096 }, { mechanism: 2, iterations: 8192 }],
    }],
  };
  assert.deepEqual(decodeDescribeUserScramCredentialsResponse(0, encodeDescribeUserScramCredentialsResponse(0, describeResponse)), describeResponse);

  const alterRequest = {
    deletions: [{ name: 'user06', mechanism: 2 }],
    upsertions: [{
      name: 'user03', mechanism: 1, iterations: 4096, salt: Uint8Array.of(1, 2), saltedPassword: Uint8Array.of(3, 4),
    }],
  };
  assert.deepEqual(decodeAlterUserScramCredentialsRequest(0, encodeAlterUserScramCredentialsRequest(0, alterRequest)), alterRequest);
  const alterResponse = {
    throttleTimeMs: 3, results: [{ user: 'user03', errorCode: 0, errorMessage: null }],
  };
  assert.deepEqual(decodeAlterUserScramCredentialsResponse(0, encodeAlterUserScramCredentialsResponse(0, alterResponse)), alterResponse);
});

test('SCRAM credential APIs reject unsupported versions and invalid mechanisms', () => {
  assert.throws(() => encodeDescribeUserScramCredentialsRequest(1, { users: null }), /not supported/);
  const invalidMechanism = new KafkaEncoder()
    .writeInt32(0).writeInt16(0).writeCompactNullableString(null)
    .writeCompactArray([3], (mechanism, output) => {
      output.writeCompactString('user03').writeInt16(0).writeCompactNullableString(null)
        .writeCompactArray([mechanism], (credential, nested) => {
          nested.writeInt8(credential).writeInt32(4096).writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
  assert.throws(() => decodeDescribeUserScramCredentialsResponse(0, invalidMechanism), /invalid mechanism/);
});

test('SCRAM credential response codecs reject negative throttle times', () => {
  const negativeDescribeThrottle = new KafkaEncoder()
    .writeInt32(-1)
    .writeInt16(0)
    .writeCompactNullableString(null)
    .writeCompactArray([], () => {})
    .writeTaggedFields()
    .toUint8Array();
  assert.throws(() => decodeDescribeUserScramCredentialsResponse(0, negativeDescribeThrottle), /invalid throttle/u);

  const negativeAlterThrottle = new KafkaEncoder()
    .writeInt32(-1)
    .writeCompactArray([], () => {})
    .writeTaggedFields()
    .toUint8Array();
  assert.throws(() => decodeAlterUserScramCredentialsResponse(0, negativeAlterThrottle), /invalid throttle/u);
});
