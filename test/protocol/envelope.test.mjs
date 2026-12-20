import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import { KafkaProtocolError } from '../../dist/errors.js';
import {
  decodeEnvelopeClientHostAddress,
  decodeEnvelopeEmbeddedResponse,
  decodeEnvelopePrincipal,
  decodeEnvelopeRequest,
  decodeEnvelopeResponse,
  encodeEnvelopeClientHostAddress,
  encodeEnvelopeEmbeddedRequest,
  encodeEnvelopeEmbeddedResponse,
  encodeEnvelopePrincipal,
  encodeEnvelopeRequest,
  encodeEnvelopeResponse,
} from '../../dist/protocol/envelope.js';

test('Envelope request and response round trip nullable data', () => {
  const request = {
    requestData: Uint8Array.of(1, 2, 3),
    requestPrincipal: null,
    clientHostAddress: Uint8Array.of(127, 0, 0, 1),
  };
  assert.deepEqual(decodeEnvelopeRequest(encodeEnvelopeRequest(request)), request);
  const response = { responseData: null, errorCode: 31 };
  assert.deepEqual(decodeEnvelopeResponse(encodeEnvelopeResponse(response)), response);
});

test('Envelope principal preserves the token-authenticated flag', () => {
  assert.deepEqual(decodeEnvelopePrincipal(encodeEnvelopePrincipal('User:service', true)), {
    principal: 'User:service',
    tokenAuthenticated: true,
  });
  assert.throws(() => encodeEnvelopePrincipal('missing-type', false), KafkaProtocolError);
  assert.throws(() => decodeEnvelopePrincipal(new KafkaEncoder().writeInt16(1).toUint8Array()),
    /version: 1/u);
  const emptyType = new KafkaEncoder()
    .writeInt16(0)
    .writeCompactString('')
    .writeCompactString('user03')
    .writeUInt8(0)
    .writeTaggedFields()
    .toUint8Array();
  assert.throws(() => decodeEnvelopePrincipal(emptyType), /type must not be empty/u);
  const invalidAuthenticationFlag = new KafkaEncoder()
    .writeInt16(0)
    .writeCompactString('User')
    .writeCompactString('user03')
    .writeUInt8(2)
    .writeTaggedFields()
    .toUint8Array();
  assert.throws(() => decodeEnvelopePrincipal(invalidAuthenticationFlag), /authentication flag must be 0 or 1/u);
});

test('Envelope IP address conversion handles IPv4, mapped IPv4, and IPv6 compression', () => {
  assert.equal(decodeEnvelopeClientHostAddress(encodeEnvelopeClientHostAddress('192.0.2.9')), '192.0.2.9');
  assert.equal(decodeEnvelopeClientHostAddress(encodeEnvelopeClientHostAddress('::ffff:192.0.2.9')), '192.0.2.9');
  assert.equal(decodeEnvelopeClientHostAddress(encodeEnvelopeClientHostAddress('2001:db8::1')), '2001:db8::1');
  assert.equal(decodeEnvelopeClientHostAddress(encodeEnvelopeClientHostAddress('2001:db8:0:1:2:3:4:5')),
    '2001:db8:0:1:2:3:4:5');
  assert.throws(() => encodeEnvelopeClientHostAddress('not-an-ip'), KafkaProtocolError);
  assert.throws(() => encodeEnvelopeClientHostAddress('192.0.2.9%eth0'), /Invalid Kafka client IPv4 address/u);
  assert.throws(() => decodeEnvelopeClientHostAddress(new Uint8Array(8)), KafkaProtocolError);
});

test('Envelope embedded response checks the forwarded correlation ID and flexible header', () => {
  const body = Uint8Array.of(0, 0, 0, 1, 0);
  const response = encodeEnvelopeEmbeddedResponse(30, 2, 42, body);
  assert.deepEqual(decodeEnvelopeEmbeddedResponse(30, 2, 42, response), body);
  assert.throws(() => decodeEnvelopeEmbeddedResponse(30, 2, 43, response), KafkaProtocolError);
  assert.throws(() => decodeEnvelopeEmbeddedResponse(30, 2, 42, new KafkaEncoder().writeInt32(42).toUint8Array()),
    KafkaProtocolError);
  assert.ok(encodeEnvelopeEmbeddedRequest(30, 2, 42, 'client', body).byteLength > body.byteLength);
});
