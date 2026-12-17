import assert from 'node:assert/strict';
import test from 'node:test';
import * as errors from '../dist/protocol/error-codes.js';

test('Kafka error messages describe common outcomes and fall back to the protocol name', () => {
  const cases = [
    [errors.unknownServerError, /unexpected error/u],
    [errors.offsetOutOfRange, /offset is not within the range/u],
    [errors.unknownTopicOrPartition, /does not host this topic-partition/u],
    [errors.leaderNotAvailable, /no leader/u],
    [errors.notLeaderOrFollower, /not the current leader/u],
    [errors.requestTimedOut, /request timed out/u],
    [errors.brokerNotAvailable, /broker is not available/u],
    [errors.replicaNotAvailable, /replica is not available/u],
    [errors.networkException, /disconnected/u],
    [errors.coordinatorNotAvailable, /coordinator is not available/u],
    [errors.invalidGroupId, /group id is invalid/u],
    [errors.topicAuthorizationFailed, /Topic authorization failed/u],
    [errors.groupAuthorizationFailed, /Group authorization failed/u],
    [errors.invalidRequest, /request being malformed/u],
    [errors.clusterAuthorizationFailed, /Cluster authorization failed/u],
    [errors.unsupportedForMessageFormat, /message format version/u],
    [errors.kafkaStorageError, /Disk error/u],
    [errors.nonEmptyGroup, /group is not empty/u],
    [errors.groupIdNotFound, /group id does not exist/u],
    [errors.fencedLeaderEpoch, /older than the epoch/u],
    [errors.unknownLeaderEpoch, /newer than the epoch/u],
    [errors.offsetNotAvailable, /high watermark has not caught up/u],
    [errors.offsetMovedToTieredStorage, /moved to tiered storage/u],
  ];
  for (const [code, message] of cases) {
    assert.equal(typeof code, 'number');
    assert.match(errors.kafkaErrorMessage(code), message);
  }
  assert.equal(errors.kafkaErrorMessage(errors.fencedStateEpoch), 'Kafka returned FENCED_STATE_EPOCH.');
  assert.match(errors.kafkaErrorMessage(9999), /unexpected error/u);
});
