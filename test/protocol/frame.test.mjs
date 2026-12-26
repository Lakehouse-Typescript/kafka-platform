import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import { KafkaDecoder, KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  KafkaFrameDecoder,
  decodeResponseBody,
  encodeFrame,
  encodeRequestFrame,
  requestHeaderVersionForApi,
  responseHeaderVersionForApi,
} from '../../dist/protocol/frame.js';

test('frame encoding prefixes the message length as a big-endian int32', () => {
  assert.deepEqual(encodeFrame(Uint8Array.of(1, 2, 3)), Uint8Array.of(0, 0, 0, 3, 1, 2, 3));
});

test('frame decoder handles partial reads and multiple frames in one read', () => {
  const first = encodeFrame(Uint8Array.of(1, 2));
  const second = encodeFrame(Uint8Array.of(3, 4, 5));
  const decoder = new KafkaFrameDecoder();

  assert.deepEqual(decoder.push(first.subarray(0, 2)), []);
  assert.deepEqual(decoder.push(first.subarray(2)), [Uint8Array.of(1, 2)]);
  assert.deepEqual(decoder.push(second), [Uint8Array.of(3, 4, 5)]);
});

test('frame decoder retains a partial body after reading a complete header', () => {
  const frame = encodeFrame(Uint8Array.of(1, 2, 3));
  const decoder = new KafkaFrameDecoder();
  assert.deepEqual(decoder.push(frame.subarray(0, 5)), []);
  assert.deepEqual(decoder.push(frame.subarray(5)), [Uint8Array.of(1, 2, 3)]);
});

test('frame decoder compacts retained bytes across coalesced and fragmented reads', () => {
  const bodies = [16, 40, 8].map((length, index) => Uint8Array.from({ length }, (_, byte) => byte + index));
  const stream = Buffer.concat(bodies.map((body) => encodeFrame(body)));
  const decoder = new KafkaFrameDecoder(64);

  assert.deepEqual(decoder.push(stream.subarray(0, 50)), [bodies[0]]);
  assert.equal(decoder.incompleteFrameBytes, 30);
  assert.equal(decoder.hasIncompleteFrame, true);
  assert.deepEqual(decoder.push(stream.subarray(50, 70)), [bodies[1]]);
  assert.equal(decoder.incompleteFrameBytes, 6);
  assert.deepEqual(decoder.push(stream.subarray(70)), [bodies[2]]);
  assert.equal(decoder.hasIncompleteFrame, false);
});

test('every split of coalesced frames preserves owned output and partial input', () => {
  const expected = [Uint8Array.of(1, 2, 3), new Uint8Array(), Uint8Array.of(4, 5)];
  const wire = Buffer.concat(expected.map((value) => encodeFrame(value)));
  for (let split = 0; split <= wire.length; split += 1) {
    const decoder = new KafkaFrameDecoder(3);
    const input = Buffer.from(wire);
    const frames = decoder.push(input.subarray(0, split));
    input.fill(0xff, 0, split);
    frames.push(...decoder.push(input.subarray(split)));
    input.fill(0xff);
    assert.deepEqual(frames, expected);
    assert.equal(decoder.incompleteFrameBytes, 0);
  }
});

test('an invalid coalesced length leaves the previously buffered prefix intact', () => {
  const decoder = new KafkaFrameDecoder(2);
  decoder.push(Uint8Array.of(0, 0, 0, 2, 1));
  assert.throws(() => decoder.push(Uint8Array.of(2, 0, 0, 0, 3)), /Invalid Kafka frame length/u);
  assert.equal(decoder.incompleteFrameBytes, 5);
  assert.deepEqual(decoder.push(Uint8Array.of(2)), [Uint8Array.of(1, 2)]);
});

test('request size includes the header and excludes the four-byte length prefix', () => {
  const header = { apiKey: 3, apiVersion: 1, correlationId: 1, clientId: 'é', headerVersion: 2 };
  const body = new Uint8Array(1024).fill(42);
  const limit = 13 + body.length;
  const frame = encodeRequestFrame(header, body, limit);
  assert.equal(frame.length, limit + 4);
  assert.deepEqual(frame.subarray(17), body);
  assert.throws(() => encodeRequestFrame(header, body, limit - 1), /configured size limit/u);
});

test('frame decoder assembles large bodies across incremental reads', () => {
  const body = Uint8Array.from({ length: 1024 * 1024 }, (_, index) => index & 0xff);
  const frame = encodeFrame(body, body.byteLength);
  const decoder = new KafkaFrameDecoder(body.byteLength);
  const frames = [];

  for (let offset = 0; offset < frame.byteLength; offset += 4_096) {
    frames.push(...decoder.push(frame.subarray(offset, offset + 4_096)));
  }

  assert.deepEqual(frames, [body]);
});

test('frame decoder releases drained buffers above its idle retention limit', () => {
  const body = new Uint8Array(256 * 1024);
  const decoder = new KafkaFrameDecoder(body.byteLength);

  assert.deepEqual(decoder.push(encodeFrame(body, body.byteLength)), [body]);
  assert.equal(decoder.pending.byteLength, 0);
});

test('frame decoder validates declared lengths', () => {
  const decoder = new KafkaFrameDecoder(4);
  assert.throws(() => decoder.push(Uint8Array.of(0xff, 0xff, 0xff, 0xff)), KafkaProtocolError);
  assert.throws(() => decoder.push(Uint8Array.of(0, 0, 0, 5)), KafkaProtocolError);
});

test('frame decoder checks dynamic size limits before buffering declared frame bodies', () => {
  let maxFrameBytes = 4;
  const decoder = new KafkaFrameDecoder(() => maxFrameBytes);
  assert.throws(() => decoder.push(Uint8Array.of(0, 0, 0, 5)), /Invalid Kafka frame length: 5/u);

  assert.deepEqual(decoder.push(Uint8Array.of(0, 0, 0, 4)), []);
  maxFrameBytes = 3;
  assert.throws(() => decoder.push(Uint8Array.of(1)), /Invalid Kafka frame length: 4/u);
  assert.throws(() => new KafkaFrameDecoder(() => 0), /positive safe integer/u);
});

test('frame limits, reset, and API header version mappings are enforced', () => {
  assert.throws(() => encodeFrame(new Uint8Array(), -1), /non-negative safe integer/u);
  assert.throws(() => encodeFrame(Uint8Array.of(1), 0), /exceeds the configured size limit/u);
  assert.throws(() => new KafkaFrameDecoder(0), /positive safe integer/u);

  const decoder = new KafkaFrameDecoder(4);
  assert.deepEqual(decoder.push(new Uint8Array()), []);
  assert.deepEqual(decoder.push(Uint8Array.of(0, 0)), []);
  decoder.reset();
  assert.deepEqual(decoder.push(encodeFrame(Uint8Array.of(5), 4)), [Uint8Array.of(5)]);

  assert.equal(requestHeaderVersionForApi(0, 9), 2);
  assert.equal(requestHeaderVersionForApi(0, 8), 1);
  assert.equal(requestHeaderVersionForApi(999, 100), 1);
  assert.equal(responseHeaderVersionForApi(18, 9), 0);
  assert.equal(responseHeaderVersionForApi(0, 9), 1);
  assert.equal(responseHeaderVersionForApi(0, 8), 0);
});

test('request headers encode classic and flexible client IDs', () => {
  const classic = encodeRequestFrame({
    apiKey: 3,
    apiVersion: 1,
    correlationId: 9,
    clientId: 'client',
    headerVersion: 1,
  }, Uint8Array.of(0xaa));
  const classicDecoder = new KafkaDecoder(classic.subarray(4));
  assert.equal(classicDecoder.readInt16(), 3);
  assert.equal(classicDecoder.readInt16(), 1);
  assert.equal(classicDecoder.readInt32(), 9);
  assert.equal(classicDecoder.readNullableString(), 'client');
  assert.deepEqual(classicDecoder.readRawBytes(classicDecoder.remaining), Uint8Array.of(0xaa));

  const flexible = encodeRequestFrame({
    apiKey: 3,
    apiVersion: 9,
    correlationId: 10,
    clientId: 'client',
    headerVersion: 2,
  }, new Uint8Array(0));
  const flexibleDecoder = new KafkaDecoder(flexible.subarray(4));
  assert.equal(flexibleDecoder.readInt16(), 3);
  assert.equal(flexibleDecoder.readInt16(), 9);
  assert.equal(flexibleDecoder.readInt32(), 10);
  assert.deepEqual([...flexible.subarray(12, 14)], [0, 6]);
  assert.equal(flexibleDecoder.readNullableString(), 'client');
  assert.deepEqual([...flexibleDecoder.readTaggedFields()], []);
  flexibleDecoder.expectEnd();
});

test('response decoding validates correlation IDs and flexible headers', () => {
  const response = new KafkaEncoder()
    .writeInt32(42)
    .writeTaggedFields(new Map([[2, Uint8Array.of(7)]]))
    .writeInt16(5)
    .toUint8Array();

  assert.deepEqual(decodeResponseBody(response, 42, 1), Uint8Array.of(0, 5));
  assert.throws(() => decodeResponseBody(response, 43, 1), KafkaProtocolError);
  assert.deepEqual(decodeResponseBody(new KafkaEncoder().writeInt32(7).writeInt8(9).toUint8Array(), 7, 0),
    Uint8Array.of(9));
});

test('response bodies copy by default and can use a scoped view', () => {
  const frame = new KafkaEncoder().writeInt32(42).writeInt8(9).toUint8Array();
  const copied = decodeResponseBody(frame, 42, 0);
  const viewed = decodeResponseBody(frame, 42, 0, { borrowBody: true });
  assert.notEqual(copied.buffer, frame.buffer);
  assert.equal(viewed.buffer, frame.buffer);
  viewed[0] = 7;
  assert.deepEqual(copied, Uint8Array.of(9));
});

test('request header version zero omits the client ID field and rejects unknown versions', () => {
  const frame = encodeRequestFrame({
    apiKey: 3,
    apiVersion: 0,
    correlationId: 11,
    clientId: 'ignored',
    headerVersion: 0,
  }, Uint8Array.of(4));
  const decoder = new KafkaDecoder(frame.subarray(4));
  assert.equal(decoder.readInt16(), 3);
  assert.equal(decoder.readInt16(), 0);
  assert.equal(decoder.readInt32(), 11);
  assert.deepEqual(decoder.readRawBytes(decoder.remaining), Uint8Array.of(4));
  assert.throws(() => encodeRequestFrame({
    apiKey: 3,
    apiVersion: 0,
    correlationId: 11,
    clientId: null,
    headerVersion: 3,
  }, new Uint8Array()), /Unsupported Kafka request header version/u);
});
