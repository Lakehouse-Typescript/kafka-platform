import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeBrokerHeartbeatRequest,
  decodeBrokerHeartbeatResponse,
  decodeBrokerRegistrationRequest,
  decodeBrokerRegistrationResponse,
  decodeUnregisterBrokerRequest,
  decodeUnregisterBrokerResponse,
  encodeBrokerHeartbeatRequest,
  encodeBrokerHeartbeatResponse,
  encodeBrokerRegistrationRequest,
  encodeBrokerRegistrationResponse,
  encodeUnregisterBrokerRequest,
  encodeUnregisterBrokerResponse,
} from '../../dist/protocol/broker-lifecycle.js';

const incarnationId = 'AAAAAAAAAAAAAAAAAAAAAA';
const logDir = 'AQEBAQEBAQEBAQEBAQEBAQ';
const registration = {
  brokerId: 3, clusterId: 'cluster-a', incarnationId,
  listeners: [{ name: 'PLAINTEXT', host: 'localhost', port: 9092, securityProtocol: 0 }],
  features: [{ name: 'metadata.version', minSupportedVersion: 1, maxSupportedVersion: 3 }],
  rack: 'rack-a', isMigratingZkBroker: true, logDirs: [logDir], previousBrokerEpoch: 8n,
};

test('broker registration codecs handle every supported request version', () => {
  for (const version of [0, 1, 2, 3, 4]) {
    const decoded = decodeBrokerRegistrationRequest(version, encodeBrokerRegistrationRequest(version, registration));
    assert.deepEqual(decoded, {
      ...registration,
      isMigratingZkBroker: version >= 1,
      logDirs: version >= 2 ? registration.logDirs : [],
      previousBrokerEpoch: version >= 3 ? registration.previousBrokerEpoch : -1n,
    });
  }
  const response = { throttleTimeMs: 1, errorCode: 0, brokerEpoch: 9n };
  assert.deepEqual(decodeBrokerRegistrationResponse(encodeBrokerRegistrationResponse(response)), response);
  assert.throws(() => encodeBrokerRegistrationRequest(5, registration), /not supported/);
  assert.throws(() => encodeBrokerRegistrationRequest(2, { ...registration, logDirs: [] }), /invalid broker identity/);
  assert.throws(() => encodeBrokerRegistrationRequest(3, { ...registration, previousBrokerEpoch: -2n }), /invalid broker identity/);
  assert.throws(() => encodeBrokerRegistrationRequest(0, {
    ...registration,
    incarnationId: 'not-a-uuid',
  }), /16-byte base64url UUID/u);
  assert.throws(() => encodeBrokerRegistrationRequest(0, {
    ...registration,
    listeners: [{ ...registration.listeners[0], port: 65_536 }],
  }), /invalid listener/u);
  assert.throws(() => encodeBrokerRegistrationRequest(0, {
    ...registration,
    features: [{ ...registration.features[0], maxSupportedVersion: 0 }],
  }), /invalid feature range/u);
  assert.throws(() => decodeBrokerRegistrationRequest(0, encodeBrokerRegistrationRequest(0, {
    ...registration,
    listeners: [...registration.listeners, ...registration.listeners],
  })), /repeats a listener/u);
  assert.throws(() => decodeBrokerRegistrationRequest(2, encodeBrokerRegistrationRequest(2, {
    ...registration,
    logDirs: [logDir, logDir],
  })), /repeats a listener, feature, or log directory/u);
  assert.throws(() => decodeBrokerRegistrationResponse(encodeBrokerRegistrationResponse({
    throttleTimeMs: -1, errorCode: 0, brokerEpoch: 9n,
  })), /invalid fields/u);
  assert.throws(() => decodeBrokerRegistrationResponse(encodeBrokerRegistrationResponse({
    throttleTimeMs: 0, errorCode: 0, brokerEpoch: -2n,
  })), /invalid fields/u);
});

test('broker heartbeat codecs handle optional directory tags by version', () => {
  for (const version of [0, 1, 2]) {
    const request = {
      brokerId: 3, brokerEpoch: 9n, currentMetadataOffset: -1n, wantFence: false, wantShutDown: true,
      offlineLogDirs: [logDir], cordonedLogDirs: [incarnationId],
    };
    const decoded = decodeBrokerHeartbeatRequest(version, encodeBrokerHeartbeatRequest(version, request));
    assert.deepEqual(decoded, {
      ...request,
      offlineLogDirs: version >= 1 ? request.offlineLogDirs : [],
      cordonedLogDirs: version >= 2 ? request.cordonedLogDirs : null,
    });
  }
  const request = {
    brokerId: 3, brokerEpoch: 9n, currentMetadataOffset: 2n, wantFence: true, wantShutDown: false,
    offlineLogDirs: [], cordonedLogDirs: null,
  };
  assert.deepEqual(decodeBrokerHeartbeatRequest(2, encodeBrokerHeartbeatRequest(2, request)), request);
  const response = {
    throttleTimeMs: 1, errorCode: 0, isCaughtUp: true, isFenced: false, shouldShutDown: false,
  };
  assert.deepEqual(decodeBrokerHeartbeatResponse(encodeBrokerHeartbeatResponse(response)), response);
  assert.throws(() => encodeBrokerHeartbeatRequest(3, request), /not supported/);
  assert.throws(() => encodeBrokerHeartbeatRequest(1, { ...request, currentMetadataOffset: -2n }), /invalid broker identity/);
  assert.throws(() => decodeBrokerHeartbeatRequest(0, new KafkaEncoder()
    .writeInt32(-1)
    .writeInt64(9n)
    .writeInt64(-1n)
    .writeBoolean(false)
    .writeBoolean(false)
    .writeTaggedFields()
    .toUint8Array()), /invalid broker identity/u);
  assert.throws(() => decodeBrokerHeartbeatResponse(encodeBrokerHeartbeatResponse({
    throttleTimeMs: -1, errorCode: 0, isCaughtUp: true, isFenced: false, shouldShutDown: false,
  })), /negative throttle time/u);
});

test('unregister broker codecs preserve request and nullable response fields', () => {
  const request = { brokerId: 3 };
  const response = { throttleTimeMs: 1, errorCode: 5, errorMessage: 'broker is unknown' };
  assert.deepEqual(decodeUnregisterBrokerRequest(0, encodeUnregisterBrokerRequest(0, request)), request);
  assert.deepEqual(decodeUnregisterBrokerResponse(encodeUnregisterBrokerResponse(response)), response);
  assert.throws(() => encodeUnregisterBrokerRequest(1, request), /not supported/);
  assert.throws(() => encodeUnregisterBrokerRequest(0, { brokerId: 0x8000_0000 }), /must be an INT32/);
  assert.throws(() => encodeUnregisterBrokerResponse({ ...response, throttleTimeMs: -1 }), /invalid fields/);
  assert.throws(() => decodeUnregisterBrokerResponse(new KafkaEncoder()
    .writeInt32(-1)
    .writeInt16(0)
    .writeCompactNullableString(null)
    .writeTaggedFields()
    .toUint8Array()), /invalid throttle time/u);
});

test('broker registration omits zero-minimum features before v4, including the last feature', () => {
  const features = [{ name: 'kraft.version', minSupportedVersion: 0, maxSupportedVersion: 1 }];
  for (const v of [0, 1, 2, 3, 4]) {
    const bytes = encodeBrokerRegistrationRequest(v, { ...registration, features });
    assert.deepEqual(decodeBrokerRegistrationRequest(v, bytes).features, v < 4 ? [] : features);
  }
});
