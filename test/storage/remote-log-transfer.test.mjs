import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaRemoteLogSegmentTransferManager } from '../../dist/storage/remote-log-transfer.js';

const id = 'AQEBAQEBAQEBAQEBAQEBAQ';
const original = {
  clusterId: id, topicId: id, partition: 0, segmentId: id,
  startOffset: 0n, endOffset: 9n, maxTimestampMs: 10n,
  brokerId: 1, eventTimestampMs: 11n, segmentSizeBytes: 100,
  segmentLeaderEpochs: [{ epoch: 0, startOffset: 0n }],
  transactionIndexEmpty: true, state: 'COPY_SEGMENT_STARTED',
};

function createTransfer(failCopy) {
  let metadata = original;
  const updates = [];
  let deleted = 0;
  const manager = {
    async getRemoteLogSegmentMetadataById() { return metadata; },
    async addRemoteLogSegmentMetadata() {},
    async updateRemoteLogSegmentMetadata(update) {
      updates.push(update);
      metadata = { ...metadata, ...update };
    },
  };
  const storage = {
    async storeSegment() {
      if (failCopy) {throw new Error('storage unavailable');}
    },
    async deleteSegment() {deleted += 1;},
  };
  return {
    transfer: new KafkaRemoteLogSegmentTransferManager(storage, manager),
    updates,
    get deleted() {return deleted;},
  };
}

const descriptor = { clusterId: id, topicId: id, partition: 0, segmentId: id, baseOffset: 0n, endOffset: 9n };

test('a replacement leader completes a pending remote copy under its own broker ID', async () => {
  const fixture = createTransfer(false);
  const finished = await fixture.transfer.copySegment(descriptor, { ...original, brokerId: 2 }, {});
  assert.equal(finished.state, 'COPY_SEGMENT_FINISHED');
  assert.deepEqual(fixture.updates.map(({ brokerId, state }) => [brokerId, state]), [[2, 'COPY_SEGMENT_FINISHED']]);
  assert.equal(fixture.deleted, 0);
});

test('a replacement leader cleans up a failed copy under its own broker ID', async () => {
  const fixture = createTransfer(true);
  await assert.rejects(fixture.transfer.copySegment(descriptor, { ...original, brokerId: 2 }, {}), /storage unavailable/u);
  assert.deepEqual(fixture.updates.map(({ brokerId, state }) => [brokerId, state]), [
    [2, 'DELETE_SEGMENT_STARTED'], [2, 'DELETE_SEGMENT_FINISHED'],
  ]);
  assert.equal(fixture.deleted, 1);
});
