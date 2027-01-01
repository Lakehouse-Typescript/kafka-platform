import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeCreateDelegationTokenRequest, decodeCreateDelegationTokenResponse,
  decodeDescribeDelegationTokenRequest, decodeDescribeDelegationTokenResponse,
  decodeExpireDelegationTokenRequest, decodeExpireDelegationTokenResponse,
  decodeRenewDelegationTokenRequest, decodeRenewDelegationTokenResponse,
  encodeCreateDelegationTokenRequest, encodeCreateDelegationTokenResponse,
  encodeDescribeDelegationTokenRequest, encodeDescribeDelegationTokenResponse,
  encodeExpireDelegationTokenRequest, encodeExpireDelegationTokenResponse,
  encodeRenewDelegationTokenRequest, encodeRenewDelegationTokenResponse,
} from '../../dist/protocol/delegation-token.js';

const principal = { principalType: 'User', principalName: 'user03' };
const requester = { principalType: 'User', principalName: 'admin' };
const hmac = Uint8Array.of(1, 2, 3, 4);

test('delegation token create codecs cover versions 1 through 3', () => {
  for (const version of [1, 2, 3]) {
    const request = {
      ...(version >= 3 ? { ownerPrincipalType: 'User', ownerPrincipalName: 'user06' } : {}),
      renewers: [principal], maxLifetimeMs: 60_000n,
    };
    assert.deepEqual(decodeCreateDelegationTokenRequest(version, encodeCreateDelegationTokenRequest(version, request)), request);
    const response = {
      throttleTimeMs: 2, errorCode: 0, principalType: 'User', principalName: 'user03',
      ...(version >= 3 ? { requesterPrincipalType: 'User', requesterPrincipalName: 'admin' } : {}),
      issueTimestampMs: 10n, expiryTimestampMs: 20n, maxTimestampMs: 30n, tokenId: 'token-a', hmac,
    };
    assert.deepEqual(decodeCreateDelegationTokenResponse(version, encodeCreateDelegationTokenResponse(version, response)), response);
  }
});

test('delegation token renew and expire codecs round trip classic and flexible forms', () => {
  for (const version of [1, 2]) {
    const renewRequest = { hmac, renewPeriodMs: 5000n };
    const renewResponse = { throttleTimeMs: 1, errorCode: 0, expiryTimestampMs: 20n };
    assert.deepEqual(decodeRenewDelegationTokenRequest(version, encodeRenewDelegationTokenRequest(version, renewRequest)), renewRequest);
    assert.deepEqual(decodeRenewDelegationTokenResponse(version, encodeRenewDelegationTokenResponse(version, renewResponse)), renewResponse);
    const expireRequest = { hmac, expiryTimePeriodMs: -1n };
    const expireResponse = { throttleTimeMs: 1, errorCode: 0, expiryTimestampMs: -1n };
    assert.deepEqual(decodeExpireDelegationTokenRequest(version, encodeExpireDelegationTokenRequest(version, expireRequest)), expireRequest);
    assert.deepEqual(decodeExpireDelegationTokenResponse(version, encodeExpireDelegationTokenResponse(version, expireResponse)), expireResponse);
  }
});

test('delegation token describe codecs round trip nullable owners and token details', () => {
  for (const version of [1, 2, 3]) {
    const request = { owners: version === 1 ? null : [principal] };
    assert.deepEqual(decodeDescribeDelegationTokenRequest(version, encodeDescribeDelegationTokenRequest(version, request)), request);
    const token = {
      ...principal,
      ...(version >= 3 ? { requesterPrincipalType: 'User', requesterPrincipalName: 'admin' } : {}),
      issueTimestamp: 10n, expiryTimestamp: 20n, maxTimestamp: 30n, tokenId: 'token-a', hmac,
      renewers: [requester],
    };
    const response = { throttleTimeMs: 1, errorCode: 0, tokens: [token] };
    assert.deepEqual(decodeDescribeDelegationTokenResponse(version, encodeDescribeDelegationTokenResponse(version, response)), response);
  }
});

test('delegation token codecs reject unsupported versions and negative throttles', () => {
  assert.throws(() => encodeCreateDelegationTokenRequest(0, { renewers: [], maxLifetimeMs: 1n }), /not supported/);
  assert.throws(() => encodeRenewDelegationTokenResponse(2, {
    throttleTimeMs: -1, errorCode: 0, expiryTimestampMs: 0n,
  }), /throttle time/);
});

test('older token requests reject explicit owners', () => {
  for (const v of [1, 2]) {
    assert.throws(() => encodeCreateDelegationTokenRequest(v, { ownerPrincipalName: 'user' }), /owner requires/);
  }
});
