import assert from 'node:assert/strict';
import test from 'node:test';
import {
  addAcknowledgementResponses, collectFetchResponseUpdates, remainingFetchRecords,
} from '../dist/broker/share-fetch-round.js';
import { emptyPartition, sharePartitionKey } from '../dist/broker/share-fetch-utils.js';

const leader = { leaderId: 1, leaderEpoch: 2 };

test('incremental share fetch omits unchanged partitions and reports recovered ones', () => {
  const keys = [0, 1, 2, 3].map((partition) => sharePartitionKey('topic', partition));
  const session = new Map(keys.map((key, partitionIndex) => [key, {
    topicId: 'topic', partitionIndex, requiresUpdateInResponse: partitionIndex === 2,
  }]));
  const responses = new Map([
    [keys[0], emptyPartition(0, leader)],
    [keys[1], emptyPartition(1, leader, undefined, 6)],
    [keys[2], emptyPartition(2, leader)],
  ]);
  assert.equal(remainingFetchRecords(0x7fff_ffff, undefined), 0x7fff_ffff);
  const updates = collectFetchResponseUpdates(session, responses);
  assert.deepEqual([...updates.keys()], [keys[1], keys[2]]);
  assert.equal(session.get(keys[1]).requiresUpdateInResponse, true);
  assert.equal(session.get(keys[2]).requiresUpdateInResponse, false);
});

test('share fetch acknowledgements add missing partitions and preserve existing responses', () => {
  const key = (partition) => sharePartitionKey('topic', partition);
  const request = { topics: [{ topicId: 'topic', partitions: [0, 1, 2].map((partitionIndex) => ({
    partitionIndex, acknowledgementBatches: [{}],
  })) }] };
  const outcome = { partitionIndex: 0, errorCode: 6, errorMessage: 'moved', currentLeader: leader };
  const outcomes = new Map([[key(0), outcome], [key(1), { ...outcome, partitionIndex: 1 }]]);
  const previous = emptyPartition(0, leader);
  previous.records = Uint8Array.of(1, 2);
  const partitions = new Map([[key(0), { topicId: 'topic', partitionIndex: 0, requiresUpdateInResponse: false }]]);
  const updates = new Map();
  addAcknowledgementResponses(request, outcomes, new Map([[key(0), previous]]), partitions, updates);
  assert.deepEqual(updates.get(key(0)).records, Uint8Array.of(1, 2));
  assert.equal(updates.get(key(0)).acknowledgeErrorCode, 6);
  assert.equal(updates.get(key(1)).acknowledgeErrorMessage, 'moved');
  assert.equal(partitions.get(key(1)).requiresUpdateInResponse, true);
  assert.equal(updates.has(key(2)), false);
});
