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
    manager,
    storage,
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

test('remote copy and deletion serialize and remain idempotent', async () => {
  const fixture = createTransfer(false);
  let finishCopy;
  let copyStarted;
  const started = new Promise((resolve) => {copyStarted = resolve;});
  fixture.storage.storeSegment = async () => {
    copyStarted();
    await new Promise((resolve) => {finishCopy = resolve;});
  };
  const copying = fixture.transfer.copySegment(descriptor, original, {});
  await started;
  const deleting = fixture.transfer.deleteSegment(descriptor, 2);
  assert.equal(fixture.deleted, 0);
  finishCopy();
  assert.equal((await copying).state, 'COPY_SEGMENT_FINISHED');
  await deleting;
  await fixture.transfer.deleteSegment(descriptor, 2);
  assert.deepEqual(fixture.updates.map(({state, brokerId}) => [state, brokerId]), [
    ['COPY_SEGMENT_FINISHED', 1], ['DELETE_SEGMENT_STARTED', 2], ['DELETE_SEGMENT_FINISHED', 2],
  ]);
  assert.equal(fixture.deleted, 2);
  await assert.rejects(fixture.transfer.copySegment(descriptor, original, {}), /delete lifecycle/u);
  await assert.rejects(fixture.transfer.deleteSegment({...descriptor, baseOffset: -1n}, 2), /identity or broker ID/u);
  await assert.rejects(fixture.transfer.deleteSegment(descriptor, -1), /identity or broker ID/u);
  await assert.rejects(fixture.transfer.copySegment({...descriptor, endOffset: 8n}, original, {}), /does not match/u);
});

test('failed remote cleanup reports both errors and resumes the delete lifecycle', async () => {
  const fixture = createTransfer(true);
  const remove = fixture.storage.deleteSegment;
  fixture.storage.deleteSegment = async () => {throw new Error('delete unavailable');};
  await assert.rejects(fixture.transfer.copySegment(descriptor, original, {}), (error) => {
    assert.ok(error instanceof AggregateError);
    assert.deepEqual(error.errors.map(({message}) => message), ['storage unavailable', 'delete unavailable']);
    return true;
  });
  assert.deepEqual(fixture.updates.map(({state}) => state), ['DELETE_SEGMENT_STARTED']);
  fixture.storage.deleteSegment = remove;
  await fixture.transfer.deleteSegment(descriptor, 2);
  assert.deepEqual(fixture.updates.map(({state}) => state), ['DELETE_SEGMENT_STARTED', 'DELETE_SEGMENT_FINISHED']);
});

test('remote transfer reports metadata that was not committed', async () => {
  const copying = createTransfer(false);
  copying.manager.getRemoteLogSegmentMetadataById = async () => undefined;
  await assert.rejects(copying.transfer.copySegment(descriptor, original, {}), /not ready for storage transfer/u);
  await copying.transfer.deleteSegment(descriptor, 1);
  assert.equal(copying.deleted, 1);

  const finishing = createTransfer(false);
  finishing.manager.updateRemoteLogSegmentMetadata = async () => {};
  await assert.rejects(finishing.transfer.copySegment(descriptor, original, {}), /not committed as finished/u);
  await assert.rejects(finishing.transfer.deleteSegment(descriptor, 1), /deletion state was not committed/u);

  const cleanup = createTransfer(true);
  cleanup.manager.updateRemoteLogSegmentMetadata = async () => {};
  await assert.rejects(cleanup.transfer.copySegment(descriptor, original, {}), (error) =>
    error instanceof AggregateError && /cleanup state was not committed/u.test(error.errors[1].message));
});

test('a failed copy preserves a segment whose lifecycle changed during transfer', async () => {
  for (const state of ['COPY_SEGMENT_FINISHED', 'DELETE_SEGMENT_FINISHED', 'DELETE_SEGMENT_STARTED']) {
    const fixture = createTransfer(false);
    const started = Promise.withResolvers();
    const release = Promise.withResolvers();
    fixture.storage.storeSegment = async () => {
      started.resolve();
      await release.promise;
      throw new Error('storage unavailable');
    };
    const copying = fixture.transfer.copySegment(descriptor, original, {});
    const rejected = assert.rejects(copying, /storage unavailable/u);
    await started.promise;
    await fixture.manager.updateRemoteLogSegmentMetadata({ state, brokerId: 2 });
    release.resolve();
    await rejected;
    assert.equal(fixture.deleted, Number(state === 'DELETE_SEGMENT_STARTED'));
    assert.deepEqual(fixture.updates.map(({ state }) => state), state === 'DELETE_SEGMENT_STARTED'
      ? [state, 'DELETE_SEGMENT_FINISHED'] : [state]);
  }
});

test('a failed retry of a completed copy leaves its committed segment intact', async () => {
  const fixture = createTransfer(false);
  await fixture.transfer.copySegment(descriptor, original, {});
  fixture.storage.storeSegment = async () => {throw new Error('retry unavailable');};
  await assert.rejects(fixture.transfer.copySegment(descriptor, original, {}), /retry unavailable/u);
  assert.equal(fixture.deleted, 0);
  assert.equal((await fixture.manager.getRemoteLogSegmentMetadataById()).state, 'COPY_SEGMENT_FINISHED');
});
