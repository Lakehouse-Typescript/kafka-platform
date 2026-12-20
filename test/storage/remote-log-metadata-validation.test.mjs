import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import {
  isKafkaRemoteLogSegmentState,
  isValidKafkaRemoteLogSegmentStateTransition,
  kafkaRemoteLogSegmentContainsOffsetForEpoch,
  kafkaRemoteLogSegmentStates,
  validateKafkaRemoteLogSegmentIdentity,
  validateKafkaRemoteLogSegmentMetadata,
  validateKafkaRemoteLogSegmentMetadataUpdate,
  validateKafkaRemoteLogSegmentScope,
} from '../../dist/storage/remote-log-metadata.js';

const id = 'AQEBAQEBAQEBAQEBAQEBAQ';
const scope = { clusterId: id, topicId: id, partition: 0 };
const metadata = {
  ...scope, segmentId: id, startOffset: 10n, endOffset: 29n,
  maxTimestampMs: 100n, eventTimestampMs: 200n, brokerId: 1, segmentSizeBytes: 1024,
  segmentLeaderEpochs: [{ epoch: 3, startOffset: 10n }, { epoch: 4, startOffset: 20n }],
  transactionIndexEmpty: true, customMetadata: Uint8Array.of(1), state: 'COPY_SEGMENT_STARTED',
};
const update = {
  ...scope, segmentId: id, brokerId: 1, eventTimestampMs: 201n, state: 'COPY_SEGMENT_FINISHED',
};

test('remote segment lifecycle accepts only forward or repeated transitions', () => {
  const transitions = [
    ['COPY_SEGMENT_STARTED', 'COPY_SEGMENT_FINISHED', 'DELETE_SEGMENT_STARTED'],
    ['COPY_SEGMENT_FINISHED', 'DELETE_SEGMENT_STARTED'],
    ['DELETE_SEGMENT_STARTED', 'DELETE_SEGMENT_FINISHED'],
    ['DELETE_SEGMENT_FINISHED'],
  ];
  for (const [index, state] of kafkaRemoteLogSegmentStates.entries()) {
    assert.equal(isKafkaRemoteLogSegmentState(state), true);
    for (const next of kafkaRemoteLogSegmentStates) {
      assert.equal(isValidKafkaRemoteLogSegmentStateTransition(state, next), transitions[index].includes(next),
        `${state} to ${next}`);
    }
  }
  for (const state of [null, 0, '', 'COPY_SEGMENT_COMPLETE']) {
    assert.equal(isKafkaRemoteLogSegmentState(state), false);
    assert.equal(isValidKafkaRemoteLogSegmentStateTransition(state, state), false);
    assert.equal(isValidKafkaRemoteLogSegmentStateTransition(state, 'COPY_SEGMENT_STARTED'), false);
    assert.equal(isValidKafkaRemoteLogSegmentStateTransition('COPY_SEGMENT_STARTED', state), false);
  }
});

test('remote segment lookup respects inclusive offsets and each leader epoch', () => {
  const finished = { ...metadata, state: 'COPY_SEGMENT_FINISHED' };
  for (const [epoch, offset, expected] of [
    [3, 9n, false], [3, 10n, true], [3, 19n, true], [3, 20n, false],
    [4, 19n, false], [4, 20n, true], [4, 29n, true], [4, 30n, false], [5, 25n, false],
  ]) {
    assert.equal(kafkaRemoteLogSegmentContainsOffsetForEpoch(finished, epoch, offset), expected);
  }
  assert.equal(kafkaRemoteLogSegmentContainsOffsetForEpoch(metadata, 3, 10n), false);
});

test('remote segment metadata validates identity, bounds and storage fields', () => {
  assert.doesNotThrow(() => validateKafkaRemoteLogSegmentMetadata(metadata));
  assert.doesNotThrow(() => validateKafkaRemoteLogSegmentScope(scope));
  assert.doesNotThrow(() => validateKafkaRemoteLogSegmentIdentity(metadata));
  assert.doesNotThrow(() => validateKafkaRemoteLogSegmentMetadataUpdate(update));
  assert.doesNotThrow(() => validateKafkaRemoteLogSegmentMetadataUpdate({ ...update, customMetadata: null }));
  for (const change of [
    { clusterId: '' }, { topicId: 'invalid' }, { segmentId: '' }, { partition: -1 },
    { partition: 0x8000_0000 }, { state: 'unknown' }, { startOffset: -1n }, { startOffset: 10 },
    { endOffset: 9n }, { endOffset: 1n << 63n }, { maxTimestampMs: -2n },
    { eventTimestampMs: -1n }, { brokerId: -1 }, { segmentSizeBytes: 1.5 },
    { transactionIndexEmpty: null }, { customMetadata: 'invalid' },
    { segmentLeaderEpochs: null }, { segmentLeaderEpochs: [] },
    { segmentLeaderEpochs: [{ epoch: -1, startOffset: 10n }] },
    { segmentLeaderEpochs: [{ epoch: 3, startOffset: 11n }] },
    { segmentLeaderEpochs: [{ epoch: 3, startOffset: 10n }, { epoch: 3, startOffset: 20n }] },
    { segmentLeaderEpochs: [{ epoch: 3, startOffset: 10n }, { epoch: 4, startOffset: 30n }] },
  ]) {
    assert.throws(() => validateKafkaRemoteLogSegmentMetadata({ ...metadata, ...change }), KafkaProtocolError,
      JSON.stringify(Object.keys(change)));
  }
  assert.throws(() => validateKafkaRemoteLogSegmentMetadata(null), KafkaProtocolError);
});

test('remote segment updates and lookups reject invalid identities and lifecycle states', () => {
  for (const change of [
    { clusterId: 'invalid' }, { topicId: null }, { segmentId: 'invalid' }, { partition: -1 },
    { eventTimestampMs: -1n }, { brokerId: 0x8000_0000 },
    { state: 'COPY_SEGMENT_STARTED' }, { customMetadata: {} },
  ]) {
    assert.throws(() => validateKafkaRemoteLogSegmentMetadataUpdate({ ...update, ...change }), KafkaProtocolError);
  }
  assert.throws(() => validateKafkaRemoteLogSegmentMetadataUpdate(null), KafkaProtocolError);
  for (const invalid of [null, { ...scope, clusterId: 'invalid' }, { ...scope, partition: 0.5 }]) {
    assert.throws(() => validateKafkaRemoteLogSegmentScope(invalid), KafkaProtocolError);
  }
  assert.throws(() => validateKafkaRemoteLogSegmentIdentity({ ...scope, segmentId: 'invalid' }), KafkaProtocolError);
});
