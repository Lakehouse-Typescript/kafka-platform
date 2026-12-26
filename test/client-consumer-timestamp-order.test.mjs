import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';
import { partitionKey } from '../dist/client/kafka-consumer-shared.js';

function record(topic, offset, timestamp) {
  return { topic, partition: 0, offset: BigInt(offset), timestamp: BigInt(timestamp),
    leaderEpoch: 0, key: null, value: null, headers: [] };
}

function consumer(maxPollRecords) {
  return new KafkaConsumer({ registerBuiltinTelemetryMetric: () => () => {} }, { maxPollRecords });
}

function buffer(member, records, endOffsets) {
  member.currentAssignment = Object.keys(endOffsets).map((topic) => ({ topic, partition: 0 }));
  const recordsByPartition = new Map();
  const nextOffsets = new Map();
  const seekRevisionsAtFetch = new Map();
  for (const [topic, endOffset] of Object.entries(endOffsets)) {
    const key = partitionKey(topic, 0);
    member.endOffsetsByPartition.set(key, BigInt(endOffset));
    const partitionRecords = records.filter((record) => record.topic === topic);
    recordsByPartition.set(key, partitionRecords);
    nextOffsets.set(key, partitionRecords.at(-1).offset + 1n);
    seekRevisionsAtFetch.set(key, 0);
  }
  member.bufferFetchedPartitions({ recordsByPartition, nextOffsets, nextLeaderEpochs: new Map(),
    assignmentRevision: member.assignmentRevision, seekRevisionsAtFetch });
}

test('timestamp ordering compares partition heads and keeps offsets in order across polls', () => {
  const member = consumer(2);
  buffer(member, [record('a', 0, 10), record('a', 1, 3), record('b', 0, 5), record('b', 1, 20)],
    { a: 2, b: 2 });
  const ids = (records) => records.map(({ topic, offset }) => `${topic}-${offset}`);
  assert.deepEqual(ids(member.collectPolledRecords(true)), ['b-0', 'a-0']);
  assert.deepEqual(ids(member.collectPolledRecords(true)), ['a-1', 'b-1']);
});

test('timestamp ordering fetches a lagging partition again before draining other heads', () => {
  const member = consumer(10);
  buffer(member, [record('a', 0, 1), record('b', 0, 5)], { a: 2, b: 1 });
  assert.deepEqual(member.collectPolledRecords(true).map(({ topic }) => topic), ['a']);
  assert.deepEqual(member.collectPolledRecords(true), []);
  const key = partitionKey('a', 0);
  member.bufferFetchedPartitions({
    recordsByPartition: new Map([[key, [record('a', 1, 3)]]]), nextOffsets: new Map([[key, 2n]]), nextLeaderEpochs: new Map(),
    assignmentRevision: member.assignmentRevision, seekRevisionsAtFetch: new Map([[key, 0]]),
  });
  assert.deepEqual(member.collectPolledRecords(true).map(({ topic }) => topic), ['a', 'b']);
});

test('timestamp ordering waits for a lagging partition omitted by a fetch response', () => {
  const member = consumer(10);
  buffer(member, [record('a', 0, 10)], { a: 1 });
  const key = partitionKey('b', 0);
  member.currentAssignment.push({ topic: 'b', partition: 0 });
  member.positions.set(key, 0n);
  member.endOffsetsByPartition.set(key, 1n);
  assert.deepEqual(member.collectPolledRecords(true), []);
  member.bufferFetchedPartitions({
    recordsByPartition: new Map([[key, [record('b', 0, 5)]]]), nextOffsets: new Map([[key, 1n]]), nextLeaderEpochs: new Map(),
    assignmentRevision: member.assignmentRevision, seekRevisionsAtFetch: new Map([[key, 0]]),
  });
  assert.deepEqual(member.collectPolledRecords(true).map(({ topic }) => topic), ['b', 'a']);
});
