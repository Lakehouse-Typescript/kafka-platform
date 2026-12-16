import assert from 'node:assert/strict';
import test from 'node:test';
import { requestHeaderVersionForApi, responseHeaderVersionForApi } from '../../dist/protocol/frame.js';
import {
  decodeRemoteLogMetadataRequest,
  decodeRemoteLogMetadataResponse,
  encodeRemoteLogMetadataRequest,
  encodeRemoteLogMetadataResponse,
  remoteLogMetadataApiKey,
} from '../../dist/protocol/remote-log-metadata.js';

const id = 'AQEBAQEBAQEBAQEBAQEBAQ';

const record = {
  type: 'remote-log-segment',
  clusterId: id,
  topicId: id,
  partition: 2,
  segmentId: id,
  startOffset: 10n,
  endOffset: 19n,
  maxTimestampMs: 100n,
  brokerId: 3,
  eventTimestampMs: 101n,
  segmentSizeBytes: 1024,
  segmentLeaderEpochs: [{ epoch: 4, startOffset: 10n }],
  transactionIndexEmpty: true,
  customMetadata: Uint8Array.of(1, 2),
  state: 'COPY_SEGMENT_STARTED',
};

test('remote metadata requests and responses preserve lifecycle data', () => {
  const update = {
    type: 'remote-log-segment-update',
    clusterId: id, topicId: id, partition: 2, segmentId: id,
    brokerId: 3, eventTimestampMs: 102n, state: 'COPY_SEGMENT_FINISHED',
    customMetadata: null,
  };
  for (const entry of [record, update]) {
    const request = { brokerEpoch: 7n, leaderEpoch: 4, record: entry };
    assert.deepEqual(decodeRemoteLogMetadataRequest(encodeRemoteLogMetadataRequest(request)), request);
  }
  for (const response of [{ errorCode: 0, committedOffset: 500n }, { errorCode: 74, committedOffset: -1n }]) {
    assert.deepEqual(decodeRemoteLogMetadataResponse(encodeRemoteLogMetadataResponse(response)), response);
  }
  assert.equal(requestHeaderVersionForApi(remoteLogMetadataApiKey, 0), 2);
  assert.equal(responseHeaderVersionForApi(remoteLogMetadataApiKey, 0), 1);
});

test('remote metadata requests reject invalid epochs and incomplete frames', () => {
  for (const request of [
    { brokerEpoch: -1n, leaderEpoch: 4, record },
    { brokerEpoch: 7n, leaderEpoch: -1, record },
    { brokerEpoch: 7n, leaderEpoch: 4, record: { type: 'topic', name: 'orders', topicId: id } },
  ]) {
    assert.throws(() => decodeRemoteLogMetadataRequest(encodeRemoteLogMetadataRequest(request)));
  }
  const encoded = encodeRemoteLogMetadataRequest({ brokerEpoch: 7n, leaderEpoch: 4, record });
  assert.throws(() => decodeRemoteLogMetadataRequest(encoded.subarray(0, encoded.length - 1)));
  assert.throws(() => decodeRemoteLogMetadataResponse(Uint8Array.of(0)));
});
