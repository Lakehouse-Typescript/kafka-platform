import assert from 'node:assert/strict';
import test from 'node:test';
import { StoredBatchIndex } from '../../dist/storage/stored-batch-index.js';

function batch(offset, overrides = {}) {
  return {
    baseOffset: BigInt(offset),
    endOffset: BigInt(offset + 1),
    leaderEpoch: offset,
    maxTimestamp: BigInt(offset - 1),
    producerId: BigInt(offset),
    producerEpoch: offset % 100,
    baseSequence: offset,
    lastOffsetDelta: 0,
    isTransactional: offset % 2 === 0,
    isControlBatch: offset % 3 === 0,
    ...(offset % 4 === 0 ? { controlRecordType: offset % 8 } : {}),
    ...(offset % 5 === 0 ? { coordinatorEpoch: offset } : {}),
    segmentBaseOffset: BigInt(Math.floor(offset / 10) * 10),
    position: offset * 8,
    byteLength: offset + 32,
    ...overrides,
  };
}

test('stored batch index supports inline lookup, iteration, truncation, and prefix removal', () => {
  const index = new StoredBatchIndex();
  const batches = Array.from({ length: 8 }, (_, offset) => batch(offset));

  index.pushMany([]);
  assert.equal(index.length, 0);
  assert.equal(index.get(0), undefined);
  assert.equal(index.at(0), undefined);
  assert.equal(index.push(batches[0]), 1);
  index.pushMany(batches.slice(1));

  assert.equal(index.length, batches.length);
  assert.equal(index.get(0), batches[0]);
  assert.equal(index.at(-1), batches.at(-1));
  assert.equal(index.at(-batches.length - 1), undefined);
  assert.equal(index.get(-1), undefined);
  assert.equal(index.get(1.5), undefined);
  assert.equal(index.get(Number.NaN), undefined);
  assert.equal(index.get(batches.length), undefined);
  assert.equal(index.findIndex(({ baseOffset }) => baseOffset === 5n), 5);
  assert.equal(index.findIndex(({ baseOffset }) => baseOffset === 50n), -1);
  assert.deepEqual([...index], batches);

  index.truncate(6);
  assert.deepEqual([...index], batches.slice(0, 6));
  index.removePrefix(2);
  assert.deepEqual([...index], batches.slice(2, 6));
});

test('stored batch index promotes and grows packed columns while preserving batch metadata', () => {
  const index = new StoredBatchIndex();
  const expected = Array.from({ length: 80 }, (_, offset) => batch(offset));
  index.pushMany(expected.slice(0, 16));
  assert.equal(index.push(expected[16]), 17);
  for (const entry of expected.slice(17)) {
    index.push(entry);
  }

  assert.equal(index.length, expected.length);
  assert.deepEqual([...index], expected);
  assert.notEqual(index.get(0), expected[0]);
  assert.deepEqual(index.get(0), expected[0]);
  assert.deepEqual(index.get(4), expected[4]);
  assert.deepEqual(index.get(7), expected[7]);

  const bulk = new StoredBatchIndex();
  const bulkBatches = Array.from({ length: 48 }, (_, offset) => batch(100 + offset));
  bulk.pushMany(bulkBatches);
  assert.deepEqual([...bulk], bulkBatches);
});

test('stored batch index preserves positions and lengths at the unsigned 32-bit boundary', () => {
  const index = new StoredBatchIndex();
  const boundary = batch(0, { position: 0xffff_ffff, byteLength: 0xffff_ffff });
  const batches = Array.from({ length: 17 }, (_, offset) => offset === 0 ? boundary : batch(offset));

  index.pushMany(Array.from({ length: batches.length }, (_, offset) => batch(offset)));
  index.replaceRange(0, index.length, batches);

  assert.equal(index.get(0)?.position, 0xffff_ffff);
  assert.equal(index.get(0)?.byteLength, 0xffff_ffff);
  assert.deepEqual([...index], batches);
});

test('stored batch index replaces ranges in inline and packed storage', () => {
  const inline = new StoredBatchIndex();
  const initial = Array.from({ length: 6 }, (_, offset) => batch(offset));
  inline.pushMany(initial);
  const inlineReplacement = [batch(20), batch(21), batch(22)];
  inline.replaceRange(2, 2, inlineReplacement);
  assert.deepEqual([...inline], [
    ...initial.slice(0, 2),
    ...inlineReplacement,
    ...initial.slice(4),
  ]);
  inline.replaceRange(inline.length, 0, [batch(23)]);
  assert.equal(inline.at(-1)?.baseOffset, 23n);
  inline.replaceRange(0, inline.length, []);
  assert.equal(inline.length, 0);
  inline.replaceRange(0, 0, [batch(24)]);
  assert.deepEqual([...inline], [batch(24)]);

  const packed = new StoredBatchIndex();
  const original = Array.from({ length: 32 }, (_, offset) => batch(100 + offset));
  packed.pushMany(original);
  const firstReplacement = [batch(200)];
  packed.replaceRange(4, 3, firstReplacement);
  let expected = [...original.slice(0, 4), ...firstReplacement, ...original.slice(7)];
  assert.deepEqual([...packed], expected);

  const inserted = Array.from({ length: 10 }, (_, offset) => batch(300 + offset));
  packed.replaceRange(6, 0, inserted);
  expected = [...expected.slice(0, 6), ...inserted, ...expected.slice(6)];
  assert.deepEqual([...packed], expected);

  packed.replaceRange(0, 12, []);
  expected.splice(0, 12);
  assert.deepEqual([...packed], expected);
  assert.equal(packed.length, 28);
});

test('stored batch index inserts a packed range into an empty index', () => {
  const index = new StoredBatchIndex();
  const batches = Array.from({length: 24}, (_, offset) => batch(offset));
  index.replaceRange(0, 0, batches);
  assert.deepEqual([...index], batches);
  index.removePrefix(10);
  assert.deepEqual([...index], batches.slice(10));
  index.clear();
  index.replaceRange(0, 0, batches);
  assert.deepEqual([...index], batches);
});

test('stored batch index compacts capacity as prefixes and suffixes are removed', () => {
  const packed = new StoredBatchIndex();
  const original = Array.from({ length: 128 }, (_, offset) => batch(400 + offset));
  packed.pushMany(original);

  packed.removePrefix(0);
  assert.equal(packed.length, original.length);
  packed.removePrefix(100);
  assert.deepEqual([...packed], original.slice(100));
  packed.removePrefix(12);
  assert.deepEqual([...packed], original.slice(112));
  packed.truncate(10);
  assert.deepEqual([...packed], original.slice(112, 122));

  const clearedByTruncate = new StoredBatchIndex();
  clearedByTruncate.pushMany(original.slice(0, 24));
  clearedByTruncate.truncate(0);
  assert.equal(clearedByTruncate.length, 0);
  assert.deepEqual([...clearedByTruncate], []);

  const clearedByPrefix = new StoredBatchIndex();
  clearedByPrefix.pushMany(original.slice(0, 24));
  clearedByPrefix.removePrefix(24);
  assert.equal(clearedByPrefix.length, 0);
  assert.deepEqual([...clearedByPrefix], []);
});

test('stored batch index rejects invalid ranges and values before replacing data', () => {
  const index = new StoredBatchIndex();
  index.push(batch(0));
  const valid = batch(1);

  for (const [start, count] of [[-1, 0], [2, 0], [0, -1], [0, 2], [0.5, 0], [0, 0.5]]) {
    assert.throws(() => index.replaceRange(start, count, []), RangeError);
  }
  assert.throws(() => index.replaceRange(0, 0, [null]), RangeError);
  assert.throws(() => index.truncate(-1), RangeError);
  assert.throws(() => index.truncate(2), RangeError);
  assert.throws(() => index.truncate(0.5), RangeError);
  assert.throws(() => index.removePrefix(-1), RangeError);
  assert.throws(() => index.removePrefix(2), RangeError);
  assert.throws(() => index.removePrefix(0.5), RangeError);

  const invalidBatches = [
    { ...valid, baseOffset: -1n },
    { ...valid, baseOffset: 1n << 64n },
    { ...valid, endOffset: -1n },
    { ...valid, segmentBaseOffset: 1n << 64n },
    { ...valid, maxTimestamp: -(1n << 63n) - 1n },
    { ...valid, maxTimestamp: 1n << 63n },
    { ...valid, producerId: -(1n << 63n) - 1n },
    { ...valid, producerId: 1n << 63n },
    { ...valid, leaderEpoch: 0.5 },
    { ...valid, leaderEpoch: -0x8000_0001 },
    { ...valid, leaderEpoch: 0x8000_0000 },
    { ...valid, producerEpoch: -0x8001 },
    { ...valid, producerEpoch: 0x8000 },
    { ...valid, baseSequence: 0x8000_0000 },
    { ...valid, lastOffsetDelta: -0x8000_0001 },
    { ...valid, controlRecordType: -0x8001 },
    { ...valid, controlRecordType: 0x8000 },
    { ...valid, coordinatorEpoch: 0x8000_0000 },
    { ...valid, position: -1 },
    { ...valid, position: 0x1_0000_0000 },
    { ...valid, position: Number.MAX_SAFE_INTEGER + 1 },
    { ...valid, byteLength: 0x1_0000_0000 },
    { ...valid, byteLength: Number.NaN },
  ];
  for (const invalid of invalidBatches) {
    assert.throws(() => index.replaceRange(0, 0, [invalid]), RangeError);
  }
  assert.deepEqual([...index], [batch(0)]);
});

test('stored batch index rejects lengths outside its supported range', () => {
  const index = new StoredBatchIndex();
  assert.throws(() => index.pushMany({ length: Number.MAX_SAFE_INTEGER + 1 }), /supported range/u);
  assert.throws(() => index.pushMany({ length: 0x8000_0000 }), /supported range/u);
});

test('stored batch index matches an array across repeated representation changes', () => {
  const index = new StoredBatchIndex();
  const expected = Array.from({length: 12}, (_, offset) => batch(offset));
  index.pushMany(expected);
  const inserted = Array.from({length: 8}, (_, offset) => batch(20 + offset));
  index.replaceRange(3, 0, inserted);
  expected.splice(3, 0, ...inserted);
  assert.deepEqual([...index], expected);

  let seed = 7341;
  const next = (limit) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return (seed >>> 8) % limit;
  };
  for (let step = 0; step < 300; step += 1) {
    const start = next(expected.length + 1);
    const removed = next(expected.length - start + 1);
    const replacements = Array.from({length: next(12)}, (_, offset) => batch(100 + step * 12 + offset));
    index.replaceRange(start, removed, replacements);
    expected.splice(start, removed, ...replacements);
    if (step % 7 === 0) {
      const prefix = next(expected.length + 1);
      index.removePrefix(prefix);
      expected.splice(0, prefix);
    }
    if (step % 11 === 0) {
      const length = next(expected.length + 1);
      index.truncate(length);
      expected.length = length;
    }
    assert.equal(index.length, expected.length);
    assert.deepEqual([...index], expected, `step ${step}`);
  }
});
