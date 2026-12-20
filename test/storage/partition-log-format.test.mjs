import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import { crc32c } from '../../dist/protocol/crc32c.js';
import {
  decodeCleanShutdownMarker, decodeLogTruncationMarker, encodeCleanShutdownMarker,
  encodeLogTruncationMarker, segmentOwnerBaseOffset, segmentOwnerName,
} from '../../dist/storage/partition-log-format.js';

test('clean shutdown markers reject corrupt checksums and inconsistent segment metadata', () => {
  const first = { baseOffset: 0n, dataSize: 100, mtimeNs: 5n, ctimeNs: 6n, batchCount: 1, batchIndexChecksum: 7 };
  const second = { ...first, baseOffset: 1n };
  assert.deepEqual(decodeCleanShutdownMarker(encodeCleanShutdownMarker([first, second])), [first, second]);

  const corrupt = encodeCleanShutdownMarker([first]);
  corrupt[12] ^= 1;
  assert.throws(() => decodeCleanShutdownMarker(corrupt), /invalid checksum or length/u);
  assert.throws(() => decodeCleanShutdownMarker(encodeCleanShutdownMarker([first, first])),
    /invalid segment metadata/u);
  assert.throws(() => decodeCleanShutdownMarker(encodeCleanShutdownMarker([{ ...first, batchCount: 2 }])),
    /invalid segment metadata/u);
});

test('truncation markers reject invalid boundaries on write and during recovery', () => {
  const marker = { segmentBaseOffset: 10n, offset: 12n, truncatePosition: 100, legacySegment: false };
  assert.deepEqual(decodeLogTruncationMarker(encodeLogTruncationMarker(marker)), marker);
  for (const invalid of [
    { offset: -1n }, { segmentBaseOffset: -1n }, { segmentBaseOffset: 13n },
    { truncatePosition: -1 }, { truncatePosition: 1.5 },
  ]) {
    assert.throws(() => encodeLogTruncationMarker({ ...marker, ...invalid }), KafkaProtocolError);
  }
  for (const [position, value] of [[6, -1n], [14, 9n], [22, BigInt(Number.MAX_SAFE_INTEGER) + 1n]]) {
    const bytes = encodeLogTruncationMarker(marker);
    if (position === 22) {bytes.writeBigUInt64BE(value, position);}
    else {bytes.writeBigInt64BE(value, position);}
    bytes.writeUInt32BE(crc32c(bytes.subarray(0, 31)), 31);
    assert.throws(() => decodeLogTruncationMarker(bytes), /invalid boundary/u);
  }
});

test('segment ownership recognizes legacy files and rejects unrelated names', () => {
  const legacy = '/logs/orders-0';
  const segment = `${legacy}.segment.00000000000000000042`;
  assert.equal(segmentOwnerName(legacy, legacy), legacy);
  assert.equal(segmentOwnerName(`${legacy}.localstart.tmp.123`, legacy), legacy);
  assert.equal(segmentOwnerName(`${segment}.batch-index.tmp.123`, legacy), segment);
  assert.equal(segmentOwnerName(`${segment}.unknown`, legacy), undefined);
  assert.equal(segmentOwnerBaseOffset(legacy, legacy), 0n);
  assert.equal(segmentOwnerBaseOffset(segment, legacy), 42n);
  assert.equal(segmentOwnerBaseOffset(`${legacy}.other`, legacy), undefined);
  assert.equal(segmentOwnerBaseOffset(`${legacy}.segment.invalid`, legacy), undefined);
});
