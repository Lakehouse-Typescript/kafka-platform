import assert from 'node:assert/strict';
import test from 'node:test';
import {
  cloneRemoteLogSegmentMetadata, remoteLogPartitionKey, remoteLogSegmentKey,
  remoteLogSegmentMetadataFromRecord, remoteLogSegmentMetadataRecord, remoteLogSegmentMetadataSnapshotRecords,
  remoteSegmentRangeKey, remoteSegmentRetentionDeleteCount, remoteSegmentUploadEligible,
  sameRemoteLogSegmentContents, sameRemoteSegmentVersion,
} from '../../dist/storage/log-manager-application-utils.js';

const segment = { clusterId: 'cluster', topicId: 'topic', partition: 0, segmentId: 'segment',
  startOffset: 0n, endOffset: 9n, maxTimestampMs: 100n, brokerId: 1, eventTimestampMs: 200n,
  segmentSizeBytes: 10, segmentLeaderEpochs: [{ epoch: 2, startOffset: 0n }],
  transactionIndexEmpty: true, customMetadata: Uint8Array.of(1, 2), state: 'COPY_SEGMENT_STARTED' };

test('remote upload eligibility respects time, size, and local retention fallbacks', () => {
  const snapshot = { maxTimestampMs: 100n, lastModifiedMs: 80n, newerLogSizeBytes: 20n };
  const config = { remoteCopyLagMs: 50n, remoteCopyLagBytes: 30n, localRetentionMs: 70n, localRetentionBytes: 25n };
  assert.equal(remoteSegmentUploadEligible(snapshot, config, 149n), false);
  assert.equal(remoteSegmentUploadEligible(snapshot, config, 150n), true);
  assert.equal(remoteSegmentUploadEligible(snapshot, { ...config, remoteCopyLagBytes: 20n }, 110n), true);
  assert.equal(remoteSegmentUploadEligible(snapshot, { ...config, remoteCopyLagMs: 0n }, 110n), true);
  assert.equal(remoteSegmentUploadEligible(snapshot, { ...config, remoteCopyLagBytes: 0n }, 110n), true);
  const fallback = { ...config, remoteCopyLagMs: -1n, remoteCopyLagBytes: -1n };
  assert.equal(remoteSegmentUploadEligible(snapshot, fallback, 169n), false);
  assert.equal(remoteSegmentUploadEligible({ ...snapshot, maxTimestampMs: -1n }, fallback, 150n), true);
  assert.equal(remoteSegmentUploadEligible(snapshot, config, 90n), true);
});

test('remote retention deletes whole oldest segments for either time or size', () => {
  const segments = [segment, { ...segment, startOffset: 10n, endOffset: 19n, maxTimestampMs: 150n, segmentSizeBytes: 20 }];
  const log = { localLogSizeBytesNotInRemoteSegments(ranges) {
    assert.deepEqual(ranges, [{ baseOffset: 0n, endOffset: 9n }, { baseOffset: 10n, endOffset: 19n }]);
    return 5n;
  } };
  assert.equal(remoteSegmentRetentionDeleteCount(segments, log, -1n, -1n, 200n), 0);
  assert.equal(remoteSegmentRetentionDeleteCount(segments, log, 100n, -1n, 200n), 1);
  assert.equal(remoteSegmentRetentionDeleteCount(segments, log, -1n, 25n, 200n), 1);
  assert.equal(remoteSegmentRetentionDeleteCount(segments, log, 50n, 25n, 200n), 2);
});

test('remote metadata snapshots preserve lifecycle and isolate mutable fields', () => {
  assert.equal(remoteLogPartitionKey(segment), ['cluster', 'topic', '0'].join('\0'));
  assert.equal(remoteLogSegmentKey(segment), ['cluster', 'topic', '0', 'segment'].join('\0'));
  assert.equal(remoteSegmentRangeKey(0n, 9n), '0:9');
  const cloned = cloneRemoteLogSegmentMetadata(segment);
  cloned.customMetadata[0] = 9;
  cloned.segmentLeaderEpochs[0].epoch = 3;
  assert.equal(segment.customMetadata[0], 1);
  assert.equal(segment.segmentLeaderEpochs[0].epoch, 2);
  const record = remoteLogSegmentMetadataRecord(segment);
  assert.deepEqual(remoteLogSegmentMetadataFromRecord(record), segment);
  assert.equal(sameRemoteLogSegmentContents(segment, { ...segment, brokerId: 2 }), true);
  assert.equal(sameRemoteLogSegmentContents(segment, cloned), false);
  const snapshot = { baseOffset: 0n, endOffset: 9n, segmentSizeBytes: 10, customMetadata: Uint8Array.of(1, 2) };
  assert.equal(sameRemoteSegmentVersion(segment, snapshot), true);
  assert.equal(sameRemoteSegmentVersion(segment, { ...snapshot, segmentSizeBytes: 11 }), false);
  for (const [state, updates] of [
    ['COPY_SEGMENT_STARTED', []], ['COPY_SEGMENT_FINISHED', ['COPY_SEGMENT_FINISHED']],
    ['DELETE_SEGMENT_STARTED', ['COPY_SEGMENT_FINISHED', 'DELETE_SEGMENT_STARTED']],
    ['DELETE_SEGMENT_FINISHED', ['COPY_SEGMENT_FINISHED', 'DELETE_SEGMENT_STARTED', 'DELETE_SEGMENT_FINISHED']],
  ]) {
    const records = [...remoteLogSegmentMetadataSnapshotRecords({ ...segment, state })];
    assert.equal(records[0].state, 'COPY_SEGMENT_STARTED');
    assert.deepEqual(records.slice(1).map(({ state: update }) => update), updates);
  }
});
