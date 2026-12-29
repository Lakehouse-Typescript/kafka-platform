import assert from 'node:assert/strict';
import test from 'node:test';
import { compress as compressSnappy } from 'snappyjs';
import { KafkaProtocolError } from '../../dist/errors.js';
import { decodeKafkaLz4, encodeKafkaLz4 } from '../../dist/protocol/lz4.js';

test('LZ4 higher compression levels find earlier, longer matches', () => {
  const input = Buffer.from('abcd12345678901234567890ZabcdXabcd12345678901234567890Yendmark');
  const frames = [1, 2, 9].map((level) => encodeKafkaLz4(input, level));
  for (const frame of frames) {
    assert.deepEqual(Buffer.from(decodeKafkaLz4(frame, input.length)), input);
  }
  assert.ok(frames[2].length < frames[0].length);
});
import { decodeKafkaSnappy, encodeKafkaSnappy } from '../../dist/protocol/snappy.js';

const asBytes = (value) => new Uint8Array(Buffer.from(value));
const toText = (value) => Buffer.from(value).toString('utf8');

function xxhash32(bytes, start = 0, end = bytes.byteLength) {
  const rotate = (value, count) => (value << count) | (value >>> (32 - count));
  const round = (accumulator, input) => Math.imul(rotate((accumulator + Math.imul(input, 0x85ebca77)) | 0, 13), 0x9e3779b1);
  const read32 = (offset) => (bytes[offset] ?? 0) | ((bytes[offset + 1] ?? 0) << 8) | ((bytes[offset + 2] ?? 0) << 16) | ((bytes[offset + 3] ?? 0) * 0x1000000);
  let offset = start;
  let hash;
  if (end - start >= 16) {
    let a = (0x9e3779b1 + 0x85ebca77) | 0;
    let b = 0x85ebca77;
    let c = 0;
    let d = -0x9e3779b1 | 0;
    const limit = end - 16;
    do {
      a = round(a, read32(offset));
      b = round(b, read32(offset + 4));
      c = round(c, read32(offset + 8));
      d = round(d, read32(offset + 12));
      offset += 16;
    } while (offset <= limit);
    hash = rotate(a, 1) + rotate(b, 7) + rotate(c, 12) + rotate(d, 18);
  } else {
    hash = 0x165667b1;
  }
  hash = (hash + (end - start)) | 0;
  while (offset + 4 <= end) {
    hash = Math.imul(rotate((hash + Math.imul(read32(offset), 0xc2b2ae3d)) | 0, 17), 0x27d4eb2f);
    offset += 4;
  }
  while (offset < end) {
    hash = Math.imul(rotate((hash + Math.imul(bytes[offset], 0x165667b1)) | 0, 11), 0x9e3779b1);
    offset += 1;
  }
  hash ^= hash >>> 15;
  hash = Math.imul(hash, 0x85ebca77);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0xc2b2ae3d);
  hash ^= hash >>> 16;
  return hash >>> 0;
}

function lz4Frame({
  flags = 0x60,
  blocks = [],
  content = new Uint8Array(),
  contentSize = null,
  blockChecksums = false,
  contentChecksum = false,
  omitBlockChecksum = false,
  omitEndMark = false,
  omitDescriptorChecksum = false,
}) {
  let descriptor = Buffer.from([flags, 0x40]);
  if ((flags & 0x08) !== 0) {
    const size = Buffer.alloc(8);
    size.writeBigUInt64LE(BigInt(contentSize ?? content.byteLength));
    descriptor = Buffer.concat([descriptor, size]);
  }
  const descriptorChecksum = Buffer.from([(xxhash32(descriptor) >>> 8) & 0xff]);
  const frame = [Buffer.from([0x04, 0x22, 0x4d, 0x18]), descriptor];
  if (!omitDescriptorChecksum) {frame.push(descriptorChecksum);}
  for (const { bytes, uncompressed = false } of blocks) {
    const blockHeader = Buffer.alloc(4);
    blockHeader.writeUInt32LE(uncompressed ? (bytes.byteLength | 0x8000_0000) >>> 0 : bytes.byteLength);
    frame.push(blockHeader, Buffer.from(bytes));
    if (blockChecksums && !omitBlockChecksum) {
      const checksum = Buffer.alloc(4);
      checksum.writeUInt32LE(xxhash32(bytes));
      frame.push(checksum);
    }
  }
  if (!omitEndMark) {frame.push(Buffer.alloc(4));}
  if (contentChecksum) {
    const checksum = Buffer.alloc(4);
    checksum.writeUInt32LE(xxhash32(content));
    frame.push(checksum);
  }
  return Buffer.concat(frame);
}

function checkLz4BlockEndRules(frame, inputLength) {
  const bytes = Buffer.from(frame);
  let frameOffset = 7;
  let decoded = 0;
  while (true) {
    const header = bytes.readUInt32LE(frameOffset);
    frameOffset += 4;
    if (header === 0) {
      break;
    }
    const size = header & 0x7fff_ffff;
    const block = bytes.subarray(frameOffset, frameOffset + size);
    frameOffset += size;
    const expected = Math.min(65_536, inputLength - decoded);
    if (header >>> 31) {
      assert.equal(size, expected);
      decoded += size;
      continue;
    }
    let cursor = 0;
    let output = 0;
    let lastMatchStart;
    let finalLiterals;
    function length(initial) {
      let result = initial;
      if (initial === 15) {
        let next;
        do { next = block[cursor++]; result += next; } while (next === 255);
      }
      return result;
    }
    while (cursor < block.length) {
      const token = block[cursor++];
      const literals = length(token >>> 4);
      cursor += literals;
      output += literals;
      if (cursor === block.length) { finalLiterals = literals; break; }
      const distance = block.readUInt16LE(cursor);
      cursor += 2;
      assert.ok(distance > 0 && distance <= output);
      lastMatchStart = output;
      output += 4 + length(token & 15);
    }
    assert.equal(output, expected);
    if (lastMatchStart !== undefined) {
      assert.ok(finalLiterals >= 5, 'last sequence must contain at least five literals');
      assert.ok(output - lastMatchStart >= 12, 'last match must start at least 12 bytes before block end');
    }
    decoded += output;
  }
  assert.equal(decoded, inputLength);
}

test('Kafka LZ4 leaves enough room for strict decoders at block ends', () => {
  const prefix = 'A'.repeat(50) + 'abcdefghijklmnop';
  for (let repeat = 4; repeat <= 12; repeat += 1) {
    for (const padding of [0, 65_500]) {
      const input = Buffer.from('Z'.repeat(padding) + prefix +
        'abcdefghijklmnop'.slice(0, repeat) + '12345');
      const frame = encodeKafkaLz4(input);
      checkLz4BlockEndRules(frame, input.length);
      assert.deepEqual(Buffer.from(decodeKafkaLz4(frame, input.length)), input);
    }
  }
});

test('Kafka LZ4 handles incompressible blocks across the 64 KiB boundary', () => {
  let seed = 47;
  const payload = Uint8Array.from({ length: 65537 }, () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed >>> 24;
  });
  for (const n of [254, 255, 256, 65535, 65536, 65537]) {
    const input = payload.subarray(0, n);
    assert.deepEqual(decodeKafkaLz4(encodeKafkaLz4(input), n), input);
  }
});

test('Kafka LZ4 frames round-trip empty, compressed, uncompressed, and multi-block input', () => {
  for (const input of [
    new Uint8Array(),
    asBytes('kafka payload '.repeat(80)),
    asBytes(Array.from({ length: 1024 }, (_, index) => index % 251)),
    asBytes('large repetitive payload '.repeat(4_000)),
  ]) {
    assert.deepEqual(decodeKafkaLz4(encodeKafkaLz4(input), input.byteLength), input);
  }

  assert.equal(toText(decodeKafkaLz4(encodeKafkaLz4(asBytes('repeated '.repeat(40))), 1_000)),
    'repeated '.repeat(40));

  const compressed = Buffer.from([0x10, 0x61, 0x01, 0x00]);
  const expected = asBytes('aaaaa');
  const checksummed = lz4Frame({
    flags: 0x7c,
    blocks: [{ bytes: compressed }],
    content: expected,
    contentSize: expected.byteLength,
    blockChecksums: true,
    contentChecksum: true,
  });
  assert.deepEqual(decodeKafkaLz4(checksummed, 10), expected);

  const largeChecksummedContent = asBytes('xxhash paths span several blocks '.repeat(12));
  const largeChecksummedFrame = lz4Frame({
    flags: 0x74,
    blocks: [{ bytes: largeChecksummedContent, uncompressed: true }],
    content: largeChecksummedContent,
    blockChecksums: true,
    contentChecksum: true,
  });
  assert.deepEqual(decodeKafkaLz4(largeChecksummedFrame, 1_000), largeChecksummedContent);

  const dependent = lz4Frame({
    flags: 0x40,
    blocks: [
      { bytes: asBytes('a'), uncompressed: true },
      { bytes: Buffer.from([0x00, 0x01, 0x00]) },
    ],
    content: asBytes('aaaaa'),
  });
  assert.deepEqual(decodeKafkaLz4(dependent, 10), asBytes('aaaaa'));
});

test('Kafka LZ4 validates frame descriptors, block framing, output bounds, and trailing data', () => {
  const valid = encodeKafkaLz4(asBytes('payload'));
  assert.throws(() => decodeKafkaLz4(new Uint8Array(6), 100), KafkaProtocolError);

  const badMagic = Uint8Array.from(valid);
  badMagic[0] ^= 1;
  assert.throws(() => decodeKafkaLz4(badMagic, 100), /invalid frame header/);

  const badFlags = Uint8Array.from(valid);
  badFlags[4] |= 0x02;
  assert.throws(() => decodeKafkaLz4(badFlags, 100), /invalid frame flags/);

  const badBlockDescriptor = Uint8Array.from(valid);
  badBlockDescriptor[5] = 0;
  assert.throws(() => decodeKafkaLz4(badBlockDescriptor, 100), /invalid block size/);

  const badDescriptorChecksum = Uint8Array.from(valid);
  badDescriptorChecksum[6] ^= 1;
  assert.throws(() => decodeKafkaLz4(badDescriptorChecksum, 100), /descriptor checksum/);

  const dictionary = Uint8Array.from(valid);
  dictionary[4] |= 0x01;
  assert.throws(() => decodeKafkaLz4(dictionary, 100), /unsupported dictionary/);
  assert.throws(() => decodeKafkaLz4(valid, 1), /decompressed size limit/);

  const incompleteBlockHeader = Uint8Array.from(valid).slice(0, 9);
  assert.throws(() => decodeKafkaLz4(incompleteBlockHeader, 100), /incomplete block header/);

  const incompleteBlock = Uint8Array.from(valid);
  incompleteBlock[7] = 0x7f;
  assert.throws(() => decodeKafkaLz4(incompleteBlock, 100), /incomplete block/);

  const missingEndMark = Uint8Array.from(valid).slice(0, -4);
  assert.throws(() => decodeKafkaLz4(missingEndMark, 100), /incomplete block header|missing its frame end mark/);

  const trailing = Buffer.concat([Buffer.from(valid), Buffer.from([0])]);
  assert.throws(() => decodeKafkaLz4(trailing, 100), /incomplete block header|trailing frame data/);
});

test('Kafka LZ4 validates optional checksums, content size, and compressed block lengths', () => {
  const compressed = Buffer.from([0x10, 0x61, 0x01, 0x00]);
  const content = asBytes('aaaaa');
  assert.equal(xxhash32(asBytes('123456789')), 0x937bad67);

  const incompleteContentSize = Buffer.from([0x04, 0x22, 0x4d, 0x18, 0x68, 0x40, 1]);
  assert.throws(() => decodeKafkaLz4(incompleteContentSize, 100), /incomplete content size/);

  const contentTooLarge = lz4Frame({ flags: 0x68, contentSize: 101 });
  assert.throws(() => decodeKafkaLz4(contentTooLarge, 100), /decompressed size limit/);

  const incompleteDescriptorChecksum = Buffer.from([
    0x04, 0x22, 0x4d, 0x18, 0x68, 0x40,
    5, 0, 0, 0, 0, 0, 0, 0,
  ]);
  assert.throws(() => decodeKafkaLz4(incompleteDescriptorChecksum, 100), /incomplete descriptor checksum/);

  const contentMismatch = lz4Frame({
    flags: 0x68,
    blocks: [{ bytes: asBytes('a'), uncompressed: true }],
    content: asBytes('a'),
    contentSize: 2,
  });
  assert.throws(() => decodeKafkaLz4(contentMismatch, 100), /invalid content size/);

  const blockChecksumShort = Buffer.concat([
    lz4Frame({
      flags: 0x70,
      blocks: [{ bytes: compressed }],
      omitBlockChecksum: true,
      omitEndMark: true,
    }),
    Buffer.from([0]),
  ]);
  assert.throws(() => decodeKafkaLz4(blockChecksumShort, 100), /incomplete block checksum/);

  const blockChecksumBad = Uint8Array.from(lz4Frame({
    flags: 0x70,
    blocks: [{ bytes: compressed }],
    blockChecksums: true,
  }));
  blockChecksumBad[11] ^= 1;
  assert.throws(() => decodeKafkaLz4(blockChecksumBad, 100), /block checksum/);

  const contentChecksumShort = lz4Frame({
    flags: 0x64,
    blocks: [{ bytes: asBytes('a'), uncompressed: true }],
    omitEndMark: true,
  });
  assert.throws(() => decodeKafkaLz4(contentChecksumShort, 100), /missing its frame end mark/);

  const missingContentChecksum = lz4Frame({
    flags: 0x64,
    blocks: [{ bytes: asBytes('a'), uncompressed: true }],
    content: asBytes('a'),
  });
  assert.throws(() => decodeKafkaLz4(missingContentChecksum, 100), /incomplete content checksum/);

  const contentChecksumBad = Uint8Array.from(lz4Frame({
    flags: 0x64,
    blocks: [{ bytes: content, uncompressed: true }],
    content,
    contentChecksum: true,
  }));
  contentChecksumBad[contentChecksumBad.length - 1] ^= 1;
  assert.throws(() => decodeKafkaLz4(contentChecksumBad, 100), /content checksum/);

  const incompleteLiteral = lz4Frame({ blocks: [{ bytes: Buffer.from([0x20, 0x61]) }] });
  assert.throws(() => decodeKafkaLz4(incompleteLiteral, 100), /invalid literal length/);

  const incompleteExtendedLength = lz4Frame({ blocks: [{ bytes: Buffer.from([0xf0]) }] });
  assert.throws(() => decodeKafkaLz4(incompleteExtendedLength, 100), /incomplete sequence length/);

  const extendedLiteral = Buffer.from([0xf0, 0x05, ...asBytes('abcdefghijklmnopqrst'), 0x14, 0x00]);
  const extendedLiteralOutput = asBytes('abcdefghijklmnopqrstabcd');
  assert.deepEqual(
    decodeKafkaLz4(lz4Frame({ blocks: [{ bytes: extendedLiteral }] }), 100),
    extendedLiteralOutput,
  );

  const extendedMatch = Buffer.from([0x1f, 0x61, 0x01, 0x00, 0x05]);
  assert.deepEqual(
    decodeKafkaLz4(lz4Frame({ blocks: [{ bytes: extendedMatch }] }), 100),
    asBytes('a'.repeat(25)),
  );

  const oversizedExtension = Buffer.from([0xf0, ...new Array(260).fill(0xff)]);
  assert.throws(
    () => decodeKafkaLz4(lz4Frame({ blocks: [{ bytes: oversizedExtension }] }), 100_000),
    /maximum block size/,
  );

  const incompleteMatchOffset = lz4Frame({ blocks: [{ bytes: Buffer.from([0x10, 0x61, 0x01]) }] });
  assert.throws(() => decodeKafkaLz4(incompleteMatchOffset, 100), /incomplete match offset/);

  for (const block of [
    Buffer.from([0x10, 0x61, 0x00, 0x00]),
    Buffer.from([0x10, 0x61, 0x02, 0x00]),
  ]) {
    assert.throws(() => decodeKafkaLz4(lz4Frame({ blocks: [{ bytes: block }] }), 100), /invalid match/);
  }

  const invalidBlockLength = Buffer.from([0x04, 0x22, 0x4d, 0x18, 0x60, 0x40, 0x82, 1, 0, 0x40, 0]);
  assert.throws(() => decodeKafkaLz4(invalidBlockLength, 100), /invalid block length/);

  const manyBlocks = 100_001;
  const blockLimitFrame = Buffer.alloc(7 + manyBlocks * 5 + 4);
  lz4Frame({ omitEndMark: true }).copy(blockLimitFrame);
  for (let index = 0; index < manyBlocks; index += 1) {
    const offset = 7 + index * 5;
    blockLimitFrame.writeUInt32LE(0x8000_0001, offset);
    blockLimitFrame[offset + 4] = 0;
  }
  assert.throws(() => decodeKafkaLz4(blockLimitFrame, manyBlocks), /too many blocks/);

  const changedFrameError = (replacement, expectedMessage) => {
    const frame = Buffer.from(lz4Frame({ blocks: [{ bytes: compressed }] }));
    const nativeSubarray = frame.subarray.bind(frame);
    let blockReads = 0;
    frame.subarray = (start, end) => {
      if (start === 11 && end === 15) {
        blockReads += 1;
        return blockReads === 1 ? nativeSubarray(start, end) : Buffer.from(replacement);
      }
      return nativeSubarray(start, end);
    };
    assert.throws(() => decodeKafkaLz4(frame, 100), expectedMessage);
  };
  changedFrameError([0x60, 0x61, 0x62, 0x63, 0x64, 0x65, 0x66], /invalid literal length/);
  changedFrameError([0x10, 0x61], /invalid decompressed length/);
  changedFrameError([0x10, 0x61, 0x00, 0x00], /invalid match/);
  changedFrameError([0x10, 0x61, 0x01], /incomplete match offset/);
});

test('Kafka Snappy Xerial frames round-trip empty input, repeated data, and multiple chunks', () => {
  for (const input of [
    new Uint8Array(),
    asBytes('kafka payload '.repeat(100)),
    asBytes('snappy chunk '.repeat(6_000)),
  ]) {
    assert.deepEqual(decodeKafkaSnappy(encodeKafkaSnappy(input), input.byteLength), input);
  }

  assert.equal(
    toText(decodeKafkaSnappy(encodeKafkaSnappy(asBytes('copy offset '.repeat(60))), 2_000)),
    'copy offset '.repeat(60),
  );
});

test('Kafka Snappy accepts bounded raw blocks from native producers', () => {
  for (const input of [new Uint8Array(), asBytes('a'), asBytes('native snappy '.repeat(10_000))]) {
    const compressed = compressSnappy(input);
    assert.deepEqual(decodeKafkaSnappy(compressed, input.byteLength), input);
    if (input.byteLength > 0) {
      assert.throws(() => decodeKafkaSnappy(compressed, input.byteLength - 1), /size limit/u);
    }
  }
  assert.throws(() => decodeKafkaSnappy(Uint8Array.of(4, 1), 100), /incomplete copy offset/u);
});

test('Kafka Snappy rejects malformed Xerial headers and chunk framing', () => {
  const valid = encodeKafkaSnappy(asBytes('payload'));
  assert.throws(() => decodeKafkaSnappy(valid.subarray(0, 15), 100), /incomplete Xerial header/);

  const badMagic = Uint8Array.from(valid);
  badMagic[0] ^= 1;
  assert.throws(() => decodeKafkaSnappy(badMagic, 100), KafkaProtocolError);

  const badVersion = Uint8Array.from(valid);
  badVersion[11] = 0;
  assert.throws(() => decodeKafkaSnappy(badVersion, 100), /unsupported Xerial version/);

  const badCompatibleVersion = Uint8Array.from(valid);
  badCompatibleVersion[15] = 2;
  assert.throws(() => decodeKafkaSnappy(badCompatibleVersion, 100), /unsupported Xerial version/);

  const incompleteChunkHeader = Buffer.concat([Buffer.from(valid), Buffer.from([0])]);
  assert.throws(() => decodeKafkaSnappy(incompleteChunkHeader, 100), /incomplete chunk header/);

  const zeroChunkLength = Uint8Array.from(valid);
  zeroChunkLength.fill(0, 16, 20);
  assert.throws(() => decodeKafkaSnappy(zeroChunkLength, 100), /invalid chunk length/);

  const incompleteChunk = Uint8Array.from(valid);
  incompleteChunk[16] = 0x7f;
  assert.throws(() => decodeKafkaSnappy(incompleteChunk, 100), /invalid chunk length/);
  assert.throws(() => decodeKafkaSnappy(valid, 1), /size limit/);
});

test('Kafka Snappy rejects malformed raw blocks and copy operations', () => {
  const header = Buffer.from([0x82, 0x53, 0x4e, 0x41, 0x50, 0x50, 0x59, 0, 0, 0, 0, 1, 0, 0, 0, 1]);
  const frameWithBlock = (block) => {
    const encodedBlock = Buffer.from(block);
    const chunkLength = Buffer.alloc(4);
    chunkLength.writeUInt32BE(encodedBlock.byteLength);
    return Buffer.concat([header, chunkLength, encodedBlock]);
  };

  assert.throws(() => decodeKafkaSnappy(frameWithBlock([]), 100), /invalid chunk length/);
  assert.throws(() => decodeKafkaSnappy(frameWithBlock([0x80]), 100), /incomplete length/);
  assert.throws(() => decodeKafkaSnappy(frameWithBlock([0x80, 0x80, 0x80, 0x80, 0x80]), 100), /invalid length/);
  assert.throws(() => decodeKafkaSnappy(frameWithBlock([0x80, 0x80, 0x80, 0x80, 0x10]), 100), /invalid length/);
  assert.throws(() => decodeKafkaSnappy(frameWithBlock([4, 0x01]), 100), /incomplete copy offset/);
  assert.throws(() => decodeKafkaSnappy(frameWithBlock([4, 0x01, 0x00]), 100), /invalid copy operation/);
  assert.throws(() => decodeKafkaSnappy(frameWithBlock([1, 0x02]), 100), /incomplete copy offset/);
  assert.throws(() => decodeKafkaSnappy(frameWithBlock([1, 0x03]), 100), /incomplete copy offset/);
  assert.throws(() => decodeKafkaSnappy(frameWithBlock([2, 0x00, 0x61]), 100), /invalid decompressed length/);
  assert.throws(() => decodeKafkaSnappy(frameWithBlock([4, 0x02, 0x00, 0x00]), 100), /invalid copy operation/);
  assert.throws(() => decodeKafkaSnappy(frameWithBlock([4, 0x03, 0x00, 0x00, 0x00, 0x00]), 100), /invalid copy operation/);
  assert.throws(() => decodeKafkaSnappy(frameWithBlock([1, 0x04]), 100), /invalid literal length/);
  assert.throws(() => decodeKafkaSnappy(frameWithBlock([0, 0xf0]), 100), /incomplete literal length/);

  const longLiteral = Buffer.concat([
    Buffer.from([100, 0xf0, 99]),
    Buffer.from('literal field with more than sixty bytes '.repeat(3).slice(0, 100)),
  ]);
  const longLiteralFrame = frameWithBlock(longLiteral);
  assert.deepEqual(
    decodeKafkaSnappy(longLiteralFrame, 100),
    asBytes('literal field with more than sixty bytes '.repeat(3).slice(0, 100)),
  );

  const changingFrame = frameWithBlock([1, 0x00, 0x61]);
  const nativeSubarray = changingFrame.subarray.bind(changingFrame);
  let blockReads = 0;
  changingFrame.subarray = (start, end) => {
    if (start === 20 && end === 23) {
      blockReads += 1;
      return blockReads === 1 ? Buffer.from([1, 0x00, 0x61]) : Buffer.from([0]);
    }
    return nativeSubarray(start, end);
  };
  assert.throws(() => decodeKafkaSnappy(changingFrame, 100), /changed while decoding/);
});
