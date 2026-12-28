import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import { KafkaDecoder, KafkaEncoder } from '../../dist/protocol/codec.js';

test('fixed-width values use Kafka network byte order and preserve signed values', () => {
  const bytes = new KafkaEncoder()
    .writeInt8(-2)
    .writeUInt8(250)
    .writeInt16(-1234)
    .writeUInt16(60000)
    .writeInt32(-12345678)
    .writeUInt32(4000000000)
    .writeInt64(-1234567890123456789n)
    .writeFloat64(Math.PI)
    .writeBoolean(true)
    .toUint8Array();
  const decoder = new KafkaDecoder(bytes);

  assert.equal(decoder.readInt8(), -2);
  assert.equal(decoder.readUInt8(), 250);
  assert.equal(decoder.readInt16(), -1234);
  assert.equal(decoder.readUInt16(), 60000);
  assert.equal(decoder.readInt32(), -12345678);
  assert.equal(decoder.readUInt32(), 4000000000);
  assert.equal(decoder.readInt64(), -1234567890123456789n);
  assert.equal(decoder.readFloat64(), Math.PI);
  assert.equal(decoder.readBoolean(), true);
  decoder.expectEnd();
});

test('variable-width integers round trip across the signed wire ranges', () => {
  const ints = [-2147483648, -100000, -1, 0, 1, 100000, 2147483647];
  const longs = [
    -(1n << 63n),
    -9007199254740993n,
    -1n,
    0n,
    1n,
    9007199254740993n,
    (1n << 63n) - 1n,
  ];
  const encoder = new KafkaEncoder();
  for (const value of ints) {encoder.writeVarInt(value);}
  for (const value of longs) {encoder.writeVarLong(value);}
  const decoder = new KafkaDecoder(encoder.toUint8Array());

  assert.deepEqual(ints.map(() => decoder.readVarInt()), ints);
  assert.deepEqual(longs.map(() => decoder.readVarLong()), longs);
  decoder.expectEnd();
});

test('variable-width integers match Kafka wire reference vectors', () => {
  const intVectors = [
    [0, [0x00]],
    [-1, [0x01]],
    [1, [0x02]],
    [-64, [0x7f]],
    [63, [0x7e]],
    [-65, [0x81, 0x01]],
    [64, [0x80, 0x01]],
    [-2147483648, [0xff, 0xff, 0xff, 0xff, 0x0f]],
    [2147483647, [0xfe, 0xff, 0xff, 0xff, 0x0f]],
  ];
  for (const [value, expected] of intVectors) {
    assert.deepEqual(new KafkaEncoder().writeVarInt(value).toUint8Array(), Uint8Array.from(expected));
    const decoder = new KafkaDecoder(Uint8Array.from(expected));
    assert.equal(decoder.readVarInt(), value);
    decoder.expectEnd();
  }

  const longVectors = [
    [0n, [0x00]],
    [-1n, [0x01]],
    [1n, [0x02]],
    [-64n, [0x7f]],
    [63n, [0x7e]],
    [-65n, [0x81, 0x01]],
    [64n, [0x80, 0x01]],
    [-(1n << 63n), [...Array(9).fill(0xff), 0x01]],
    [(1n << 63n) - 1n, [0xfe, ...Array(8).fill(0xff), 0x01]],
  ];
  for (const [value, expected] of longVectors) {
    assert.deepEqual(new KafkaEncoder().writeVarLong(value).toUint8Array(), Uint8Array.from(expected));
    const decoder = new KafkaDecoder(Uint8Array.from(expected));
    assert.equal(decoder.readVarLong(), value);
    decoder.expectEnd();
  }
});

test('strings, nullable fields, arrays, and tagged fields round trip', () => {
  const encoder = new KafkaEncoder()
    .writeString('München')
    .writeNullableString(null)
    .writeCompactString('kafka')
    .writeCompactNullableString(null)
    .writeBytes(Uint8Array.of(1, 2, 3))
    .writeNullableBytes(null)
    .writeNullableBytes(Uint8Array.of(4))
    .writeNullableString('nullable')
    .writeCompactNullableString('compact nullable')
    .writeCompactBytes(Uint8Array.of(5, 6))
    .writeCompactNullableBytes(null)
    .writeCompactNullableBytes(Uint8Array.of(7))
    .writeArray([7, 8], (value, output) => output.writeInt32(value))
    .writeNullableArray([9], (value, output) => output.writeInt32(value))
    .writeCompactNullableArray(['c'], (value, output) => output.writeCompactString(value))
    .writeCompactArray(['a', 'b'], (value, output) => output.writeCompactString(value))
    .writeNullableArray(null, (value, output) => output.writeInt32(value))
    .writeCompactNullableArray(null, (value, output) => output.writeCompactString(value))
    .writeTaggedFields(new Map([
      [3, Uint8Array.of(3)],
      [1, Uint8Array.of(1, 2)],
    ]));
  const decoder = new KafkaDecoder(encoder.toUint8Array());

  assert.equal(decoder.readString(), 'München');
  assert.equal(decoder.readNullableString(), null);
  assert.equal(decoder.readCompactString(), 'kafka');
  assert.equal(decoder.readCompactNullableString(), null);
  assert.deepEqual(decoder.readBytes(), Uint8Array.of(1, 2, 3));
  assert.equal(decoder.readNullableBytes(), null);
  assert.deepEqual(decoder.readNullableBytes(), Uint8Array.of(4));
  assert.equal(decoder.readNullableString(), 'nullable');
  assert.equal(decoder.readCompactNullableString(), 'compact nullable');
  assert.deepEqual(decoder.readCompactBytes(), Uint8Array.of(5, 6));
  assert.equal(decoder.readCompactNullableBytes(), null);
  assert.deepEqual(decoder.readCompactNullableBytes(), Uint8Array.of(7));
  assert.deepEqual(decoder.readArray((input) => input.readInt32()), [7, 8]);
  assert.deepEqual(decoder.readArray((input) => input.readInt32(), true), [9]);
  assert.deepEqual(decoder.readCompactArray((input) => input.readCompactString(), true), ['c']);
  assert.deepEqual(
    decoder.readCompactArray((input) => input.readCompactString()),
    ['a', 'b'],
  );
  assert.equal(decoder.readArray((input) => input.readInt32(), true), null);
  assert.equal(decoder.readCompactArray((input) => input.readCompactString(), true), null);
  assert.deepEqual([...decoder.readTaggedFields()], [
    [1, Uint8Array.of(1, 2)],
    [3, Uint8Array.of(3)],
  ]);
  decoder.expectEnd();
});

test('compact strings and tagged fields match Kafka wire reference bytes', () => {
  const expected = Uint8Array.from([
    0x06, 0x6b, 0x61, 0x66, 0x6b, 0x61,
    0x00,
    0x02, 0x01, 0x02, 0x01, 0x02, 0x03, 0x01, 0x03,
  ]);
  const encoded = new KafkaEncoder()
    .writeCompactString('kafka')
    .writeCompactNullableString(null)
    .writeTaggedFields(new Map([
      [3, Uint8Array.of(3)],
      [1, Uint8Array.of(1, 2)],
    ]))
    .toUint8Array();
  assert.deepEqual(encoded, expected);

  const decoder = new KafkaDecoder(expected);
  assert.equal(decoder.readCompactString(), 'kafka');
  assert.equal(decoder.readCompactNullableString(), null);
  assert.deepEqual([...decoder.readTaggedFields()], [
    [1, Uint8Array.of(1, 2)],
    [3, Uint8Array.of(3)],
  ]);
  decoder.expectEnd();
});

test('string writers preserve TextEncoder coercion for JavaScript callers', () => {
  for (const value of [undefined, null, 123, { toString: () => 'é' }]) {
    const bytes = new TextEncoder().encode(value);
    const expected = new KafkaEncoder()
      .writeInt16(bytes.length).writeRawBytes(bytes)
      .writeUnsignedVarInt(bytes.length + 1).writeRawBytes(bytes)
      .toUint8Array();
    assert.deepEqual(new KafkaEncoder().writeString(value).writeCompactString(value).toUint8Array(), expected);
  }
});

test('string prefixes count UTF-8 bytes across compact boundaries and encoder growth', () => {
  for (const value of ['', '😀\ud800', '漢'.repeat(42), '漢'.repeat(42) + 'a', 'é'.repeat(16_383) + 'a']) {
    const utf8 = new TextEncoder().encode(value);
    const expected = new KafkaEncoder()
      .writeInt16(utf8.length).writeRawBytes(utf8)
      .writeUnsignedVarInt(utf8.length + 1).writeRawBytes(utf8)
      .writeUInt8(0).writeUInt8(0)
      .toUint8Array();
    const encoded = new KafkaEncoder(expected.length)
      .writeString(value).writeCompactString(value)
      .writeTaggedFields().writeTaggedFields(new Map())
      .toUint8Array();
    assert.deepEqual(encoded, expected);
  }
  assert.throws(() => new KafkaEncoder().writeString('é'.repeat(16_384)), /INT16 byte length/u);
  assert.throws(() => new KafkaEncoder(4).writeCompactString('😀'), /configured size limit/u);
  assert.throws(() => new KafkaEncoder(5).writeString('😀'), /configured size limit/u);
});

test('raw byte reads preserve copies and expose an explicit input-backed view', () => {
  const bytes = Uint8Array.of(1, 2, 3, 4);
  const copied = new KafkaDecoder(bytes).readRawBytes(2);
  const viewed = new KafkaDecoder(bytes).readRawBytesView(2);
  const buffer = Buffer.from([5, 6, 7, 8]);
  const copiedBuffer = new KafkaDecoder(buffer).readRawBytes(2);

  bytes[0] = 9;
  buffer[0] = 10;
  assert.deepEqual(copied, Uint8Array.of(1, 2));
  assert.deepEqual(viewed, Uint8Array.of(9, 2));
  assert.deepEqual(copiedBuffer, Uint8Array.of(5, 6));
  assert.throws(() => new KafkaDecoder(bytes).readRawBytesView(-1), KafkaProtocolError);
  assert.throws(() => new KafkaDecoder(bytes).readRawBytesView(5), KafkaProtocolError);
});

test('decoder rejects truncated and invalid fields with protocol errors', () => {
  assert.throws(() => new KafkaDecoder(Uint8Array.of(0, 0)).readInt32(), KafkaProtocolError);
  assert.throws(() => new KafkaDecoder(Uint8Array.of(0xff, 0xff)).readString(), KafkaProtocolError);
  assert.throws(() => new KafkaDecoder(Uint8Array.of(0x80)).readUnsignedVarInt(), KafkaProtocolError);
  assert.throws(
    () => new KafkaDecoder(Uint8Array.of(2, 0xff, 0xff)).readTaggedFields(),
    KafkaProtocolError,
  );
  assert.throws(() => new KafkaEncoder(1).writeInt16(1), KafkaProtocolError);
});

test('encoder enforces value, size, and string limits', () => {
  for (const [write, value] of [
    ['writeInt8', 128], ['writeUInt8', -1], ['writeInt16', 1.5],
    ['writeUInt16', 0x1_0000], ['writeInt32', Number.NaN], ['writeUInt32', -1],
    ['writeInt64', 1n << 63n], ['writeVarInt', 0x8000_0000], ['writeVarLong', 1n << 63n],
  ]) {
    assert.throws(() => new KafkaEncoder()[write](value), KafkaProtocolError);
  }
  assert.throws(() => new KafkaEncoder(0), /size limit/u);
  assert.throws(() => new KafkaEncoder(Number.NaN), /size limit/u);
  assert.throws(() => new KafkaEncoder(2).writeRawBytes(Uint8Array.of(1, 2, 3)), /exceeds the configured size limit/u);
  assert.throws(() => new KafkaEncoder().writeString('a'.repeat(0x8000)), /INT16 byte length/u);
  assert.throws(() => new KafkaEncoder().writeTaggedFields(new Map([[-1, Uint8Array.of(1)]])), /TAG is outside/u);

  const growingEncoder = new KafkaEncoder().writeRawBytes(new Uint8Array(300));
  assert.equal(growingEncoder.length, 300);
  assert.equal(growingEncoder.toUint8Array().byteLength, 300);
});

test('decoder rejects malformed variable fields and respects collection limits', () => {
  assert.throws(() => new KafkaDecoder(Uint8Array.of(0x80, 0x00)).readUnsignedVarInt(), /canonically encoded/u);
  assert.throws(() => new KafkaDecoder(Uint8Array.of(0x80, 0x80, 0x80, 0x80, 0x10)).readUnsignedVarInt(), /exceeds 32 bits/u);
  assert.throws(() => new KafkaDecoder(Uint8Array.of(0x80, 0x00)).readVarLong(), /canonically encoded/u);
  assert.throws(() => new KafkaDecoder(Uint8Array.from([...Array(9).fill(0x80), 0x02])).readVarLong(), /exceeds 64 bits/u);
  assert.throws(() => new KafkaDecoder(Uint8Array.from(Array(10).fill(0x80))).readVarLong(), /exceeds 64 bits/u);

  assert.throws(() => new KafkaDecoder(new KafkaEncoder().writeInt32(-1).toUint8Array()).readBytes(), /negative length/u);
  assert.throws(() => new KafkaDecoder(new KafkaEncoder().writeInt32(-2).toUint8Array()).readNullableBytes(), /invalid negative length/u);
  assert.throws(() => new KafkaDecoder(new KafkaEncoder().writeInt16(-2).toUint8Array()).readNullableString(), /invalid negative length/u);
  assert.throws(() => new KafkaDecoder(Uint8Array.of(0, 1, 0xff)).readString(), /invalid UTF-8/u);
  assert.throws(() => new KafkaDecoder(Uint8Array.of(2, 0xff)).readCompactString(), /invalid UTF-8/u);
  assert.throws(() => new KafkaDecoder(Uint8Array.of(0)).readCompactString(), /cannot be null/u);
  assert.throws(() => new KafkaDecoder(Uint8Array.of(0)).readCompactBytes(), /cannot be null/u);
  assert.throws(() => new KafkaDecoder(Uint8Array.of(0)).readCompactArray(() => 0), /cannot be null/u);
  assert.throws(() => new KafkaDecoder(new Uint8Array()).readRawBytes(-1), /non-negative integer/u);
  assert.throws(() => new KafkaDecoder(new KafkaEncoder().writeInt32(-1).toUint8Array()).readArray(() => 0), /collection length/u);
  assert.throws(() => new KafkaDecoder(new KafkaEncoder().writeInt32(2).toUint8Array(), 1).readArray(() => 0), /collection length/u);

  const nullableCollections = new KafkaEncoder().writeInt32(-1).writeUnsignedVarInt(0).toUint8Array();
  const nullableDecoder = new KafkaDecoder(nullableCollections);
  assert.equal(nullableDecoder.readArray(() => 0, true), null);
  assert.equal(nullableDecoder.readCompactArray(() => 0, true), null);
  nullableDecoder.expectEnd();

  assert.throws(() => new KafkaDecoder(new KafkaEncoder().writeUnsignedVarInt(10_001).toUint8Array())
    .readTaggedFields(), /count or remaining-byte limit/u);
  assert.throws(() => new KafkaDecoder(new KafkaEncoder().writeUnsignedVarInt(1).toUint8Array())
    .readTaggedFields(), /count or remaining-byte limit/u);
  assert.throws(() => new KafkaDecoder(new KafkaEncoder().writeUnsignedVarInt(1)
    .writeUnsignedVarInt(0).writeUnsignedVarInt(2).writeUInt8(1).toUint8Array())
    .readTaggedFields(), /ended before a field was complete/u);
  const unsortedFields = new KafkaEncoder().writeUnsignedVarInt(2)
    .writeUnsignedVarInt(3).writeUnsignedVarInt(0)
    .writeUnsignedVarInt(2).writeUnsignedVarInt(0).toUint8Array();
  assert.throws(() => new KafkaDecoder(unsortedFields).readTaggedFields(), /strictly increasing tags/u);
  assert.throws(() => new KafkaDecoder(Uint8Array.of(1)).expectEnd(), /unread bytes/u);
});

test('keeps a leading U+FEFF in ordinary and compact strings', () => {
  const value = '\uFEFForders';
  const input = new KafkaDecoder(new KafkaEncoder()
    .writeString(value).writeCompactString(value).toUint8Array());
  assert.equal(input.readString(), value);
  assert.equal(input.readCompactString(), value);
  input.expectEnd();
});
