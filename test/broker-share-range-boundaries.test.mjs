import assert from 'node:assert/strict';
import test from 'node:test';
import {
  archiveUnavailableOffsets, concatBytes, findLockedRanges, groupFetchResponses, nextShareRangeBoundary,
  nextShareSessionEpoch, replaceStateRange, splitRecordBatches,
} from '../dist/broker/share-fetch-utils.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';

const state = (firstOffset, lastOffset, deliveryState = 2, deliveryCount = 1) =>
  ({firstOffset, lastOffset, deliveryState, deliveryCount});
const lock = (firstOffset, lastOffset, memberId = 'reader') =>
  ({firstOffset, lastOffset, memberId, deliveryCount: 1, expiresAt: 1000});

test('share ranges stop at state and lock boundaries and archive only unlocked offsets', () => {
  const locks = [lock(6n, 7n), lock(2n, 4n), lock(3n, 3n)];
  assert.equal(nextShareRangeBoundary(0n, 9n, [state(5n, 5n)], locks), 2n);
  assert.equal(nextShareRangeBoundary(3n, 9n, [state(5n, 5n)], locks), 4n);
  assert.equal(nextShareRangeBoundary(8n, 9n, [], locks), 10n);
  assert.deepEqual(archiveUnavailableOffsets(5n, 4n, locks, 3), []);
  assert.deepEqual(archiveUnavailableOffsets(0n, 9n, locks, 3), [
    state(0n, 1n, 4, 3), state(5n, 5n, 4, 3), state(8n, 9n, 4, 3),
  ]);
  assert.deepEqual(archiveUnavailableOffsets(3n, 3n, locks, 3), []);
});

test('share lock lookup handles overlapping locks, gaps and different members', () => {
  const locks = [lock(3n, 4n), lock(0n, 5n), lock(6n, 8n)];
  assert.deepEqual(findLockedRanges(locks, 'reader', 1n, 7n), [lock(1n, 5n), lock(6n, 7n)]);
  assert.equal(findLockedRanges([lock(0n, 2n), lock(4n, 8n)], 'reader', 0n, 8n), undefined);
  assert.equal(findLockedRanges([lock(0n, 8n, 'other')], 'reader', 0n, 8n), undefined);
  assert.equal(findLockedRanges([], 'reader', 0n, 8n), undefined);
});

test('share state replacement preserves both sides of an updated range', () => {
  assert.deepEqual(replaceStateRange([state(0n, 3n), state(4n, 8n), state(10n, 12n)], 2n, 6n, 4, 3), [
    state(0n, 1n), state(2n, 6n, 4, 3), state(7n, 8n), state(10n, 12n),
  ]);
  assert.equal(nextShareSessionEpoch(-1), -1);
  assert.equal(nextShareSessionEpoch(0x7fff_ffff), 1);
  assert.equal(nextShareSessionEpoch(4), 5);
});

test('share responses preserve complete batches and handle empty byte ranges', () => {
  const first = encodeRecordBatch([{value: 'one', timestamp: 1}], 1_000_000);
  const second = encodeRecordBatch([{value: 'two', timestamp: 2}], 1_000_000);
  assert.deepEqual(splitRecordBatches(Buffer.concat([first, second])).map((batch) => Buffer.from(batch)),
    [Buffer.from(first), Buffer.from(second)]);
  assert.throws(() => splitRecordBatches(first.subarray(0, 8)), /incomplete record batch header/u);
  assert.throws(() => splitRecordBatches(first.subarray(0, first.length - 1)), /incomplete record batch/u);
  assert.equal(concatBytes(new Uint8Array(), first), first);
  assert.equal(concatBytes(first, new Uint8Array()), first);
  assert.deepEqual(concatBytes(first, second), new Uint8Array(Buffer.concat([first, second])));
  assert.deepEqual(groupFetchResponses(new Map(), new Map([['missing', {partitionIndex: 0}]])), []);
});
