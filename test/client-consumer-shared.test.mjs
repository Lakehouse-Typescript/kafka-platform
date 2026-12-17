import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import {
  appendFetchedBatchRecords, assignRangePartitions, assignRoundRobinPartitions, assignStickyPartitions,
  compareKafkaConsumerRecords, consumerAssignmentsEqual, consumerGroupAssignmentsEqual, decodeStickyAssignorUserData,
  deduplicateConsumerAssignments, encodeStickyAssignorUserData, groupAssignment, groupAssignedFetchPartitions,
  isKafkaTransportFailure, kafkaAutoOffsetResetTimestamp, mergeConsumerGroupAssignments, partitionDifference,
  throwIfAborted, validateConsumerPartitionKey, validateKafkaAutoOffsetReset, validateKafkaConsumerOptions, waitForAbort,
} from '../dist/client/kafka-consumer-shared.js';

test('consumer reset durations preserve nanosecond rounding and reject invalid ranges', () => {
  assert.equal(kafkaAutoOffsetResetTimestamp('earliest', 10000n), -2n);
  assert.equal(kafkaAutoOffsetResetTimestamp('latest', 10000n), -1n);
  assert.throws(() => kafkaAutoOffsetResetTimestamp('none', 10000n), KafkaProtocolError);
  for (const [duration, expected] of [['PT1.000000001S', 8999n], ['P1DT2H3M4S', -93_774_000n],
    ['PT0S', 10000n], ['PT0,001S', 9999n]]) {
    const strategy = `by_duration:${duration}`;
    assert.equal(validateKafkaAutoOffsetReset(strategy), strategy);
    assert.equal(kafkaAutoOffsetResetTimestamp(strategy, 10000n), expected);
  }
  for (const value of ['unknown', 'by_duration:P', 'by_duration:PT', 'by_duration:PT-1S',
    'by_duration:P1Y', 'by_duration:PT999999999999999999999999S', `by_duration:${'1'.repeat(129)}`]) {
    assert.throws(() => validateKafkaAutoOffsetReset(value), KafkaProtocolError, value);
  }
});

test('consumer options enforce protocol, timing, assignment and listener constraints', () => {
  assert.equal(validateKafkaConsumerOptions({ groupId: 'g' }).autoCommitEnabled, true);
  assert.equal(validateKafkaConsumerOptions({ groupProtocol: 'consumer', groupId: 'g', groupRemoteAssignor: 'uniform' }).groupRemoteAssignor, 'uniform');
  const custom = { name: 'custom', subscriptionUserData() {}, assign() {} };
  assert.equal(validateKafkaConsumerOptions({ groupId: 'g', classicGroupAssignor: custom }).classicGroupAssignor, custom);
  for (const options of [
    { groupId: ' ' }, { enableAutoCommit: true }, { groupId: 'g', enableAutoCommit: 'true' },
    { groupProtocol: 'other' }, { groupProtocol: 'consumer', sessionTimeoutMs: 5000 },
    { groupRemoteAssignor: 'uniform' }, { groupId: 'g', rackId: '' },
    { heartbeatIntervalMs: 100, sessionTimeoutMs: 100 }, { maxPollIntervalMs: 0 },
    { fetchMaxWaitMs: -1 }, { maxPollRecords: 0 }, { isolationLevel: 'other' },
    { rebalanceListener: null }, { rebalanceListener: { onPartitionsAssigned: 1 } },
    { partitionAssignmentStrategy: 'range', partitionAssignmentStrategies: ['range'] },
    { partitionAssignmentStrategies: [] }, { partitionAssignmentStrategies: ['range', 'range'] },
    { partitionAssignmentStrategy: 'other' }, { groupProtocol: 'consumer', partitionAssignmentStrategy: 'cooperative-sticky' },
    { classicGroupAssignor: custom }, { groupId: 'g', classicGroupAssignor: {} },
    { groupId: 'g', classicGroupAssignor: custom, partitionAssignmentStrategy: 'range' },
  ]) {assert.throws(() => validateKafkaConsumerOptions(options), KafkaProtocolError, JSON.stringify(options));}
});

test('consumer assignment helpers normalize ordering and reject invalid partitions', () => {
  const input = [{ topic: 'b', partition: 2 }, { topic: 'a', partition: 1 }, { topic: 'a', partition: 0 }, { topic: 'a', partition: 1 }];
  assert.deepEqual(deduplicateConsumerAssignments(input), [{ topic: 'a', partition: 0 }, { topic: 'a', partition: 1 }, { topic: 'b', partition: 2 }]);
  assert.deepEqual(groupAssignment(input), [{ topic: 'b', partitions: [2] }, { topic: 'a', partitions: [0, 1, 1] }]);
  assert.equal(consumerAssignmentsEqual(input, [...input].reverse()), true);
  assert.equal(consumerAssignmentsEqual(input, []), false);
  assert.equal(consumerAssignmentsEqual(input, input.map((p) => ({ ...p, partition: 9 }))), false);
  assert.deepEqual(partitionDifference(input, [input[0]]), input.slice(1));
  assert.equal(validateConsumerPartitionKey(input[0]), 'b\0' + '2');
  for (const partition of [null, {}, { topic: '', partition: 0 }, { topic: 'a', partition: -1 }, { topic: 'a', partition: 0.5 }]) {
    assert.throws(() => validateConsumerPartitionKey(partition), KafkaProtocolError);
  }
  const ids = [{ topicId: 'b', partitions: [2] }, { topicId: 'a', partitions: [1, 0] }, { topicId: 'a', partitions: [1, 3] }];
  const merged = mergeConsumerGroupAssignments(ids);
  assert.deepEqual(merged, [{ topicId: 'a', partitions: [0, 1, 3] }, { topicId: 'b', partitions: [2] }]);
  assert.equal(consumerGroupAssignmentsEqual(merged, [...merged].reverse()), true);
  assert.equal(consumerGroupAssignmentsEqual(merged, ids), false);
  assert.equal(consumerGroupAssignmentsEqual(merged, [{ topicId: 'z', partitions: [] }, merged[1]]), false);
  assert.deepEqual(groupAssignedFetchPartitions(input).map(({ topic, partitions }) => [topic, partitions.map((p) => p.partition)]),
    [['b', [2]], ['a', [0, 1, 1]]]);
  assert.deepEqual([...input].sort(compareKafkaConsumerRecords).map(({ topic, partition }) => [topic, partition]),
    [['a', 0], ['a', 1], ['a', 1], ['b', 2]]);
});

function metadata() {
  return { brokers: [{ nodeId: 1, rack: 'a' }, { nodeId: 2, rack: 'b' }], topics: ['a', 'b'].map((name) => ({
    name, errorCode: 0, partitions: Array.from({ length: 4 }, (_, partitionIndex) => ({ partitionIndex, replicas: [partitionIndex % 2 + 1] })),
  })) };
}

test('classic assignment strategies preserve eligibility, locality and sticky generations', () => {
  const subscriptions = new Map([['one', ['a', 'b']], ['two', ['a']], ['three', ['b']]]);
  const racks = new Map([['one', 'a'], ['two', 'b'], ['three', 'b']]);
  const prior = [{ topic: 'a', partition: 0 }, { topic: 'a', partition: 1 }, { topic: 'a', partition: 1 }];
  const encoded = encodeStickyAssignorUserData(prior, 7);
  assert.deepEqual(decodeStickyAssignorUserData(encoded), { generationId: 7, partitions: prior.slice(0, 2) });
  assert.deepEqual(decodeStickyAssignorUserData(encoded.subarray(0, encoded.length - 4)),
    { generationId: -1, partitions: prior.slice(0, 2) });
  assert.deepEqual(decodeStickyAssignorUserData(Uint8Array.of(255)), { generationId: -1, partitions: [] });
  assert.throws(() => encodeStickyAssignorUserData([], -2), KafkaProtocolError);
  const previous = new Map([['one', { generationId: 7, partitions: prior }],
    ['two', { generationId: 6, partitions: [{ topic: 'a', partition: 0 }] }]]);
  for (const assignments of [assignRangePartitions(metadata(), subscriptions), assignRangePartitions(metadata(), subscriptions, racks),
    assignRoundRobinPartitions(metadata(), subscriptions), assignStickyPartitions(metadata(), subscriptions, previous, racks)]) {
    const seen = new Set();
    for (const [member, topics] of assignments) {
      for (const { topic, partitions } of topics) {
        assert.ok(subscriptions.get(member).includes(topic));
        for (const partition of partitions) {
          const key = `${topic}:${partition}`;
          assert.equal(seen.has(key), false);
          seen.add(key);
        }
      }
    }
    assert.equal(seen.size, 8);
  }
  assert.equal(assignStickyPartitions(metadata(), new Map(), previous).size, 0);
});

test('fetch filtering skips aborted transactions and control records until the abort marker', () => {
  const requested = { topic: 'orders', partition: 0, fetchOffset: 1n };
  const record = (offset) => ({ offset, timestamp: 1n, key: null, value: null, headers: [] });
  const records = [0n, 1n, 2n, 3n, 4n].map(record);
  const batches = [
    { baseOffset: 0n, lastOffsetDelta: 1, producerId: 7n, isTransactional: true },
    { baseOffset: 2n, lastOffsetDelta: 0, producerId: 7n, isControlBatch: true, controlRecordType: 0 },
    { baseOffset: 3n, lastOffsetDelta: 1, producerId: 7n, isTransactional: true, leaderEpoch: 2 },
  ];
  for (const [isolation, expected] of [['read_committed', [3n, 4n]], ['read_uncommitted', [1n, 3n, 4n]]]) {
    const result = [];
    const cursor = { nextAborted: 0, nextRecord: 0 };
    const aborted = new Map();
    for (const batch of batches) {
      appendFetchedBatchRecords(requested, batch, records, [{ producerId: 7n, firstOffset: 0n }], aborted, cursor, isolation, result);
    }
    assert.deepEqual(result.map(({ offset }) => offset), expected);
    assert.equal(aborted.size, 0);
  }
});

test('abort handling preserves cancellation reasons and recognizes nested transport errors', async () => {
  const controller = new AbortController();
  const failure = new Error('cancelled');
  const pending = waitForAbort(new Promise(() => {}), controller.signal);
  controller.abort(failure);
  await assert.rejects(pending, (error) => error === failure);
  await assert.rejects(waitForAbort(Promise.resolve(1), controller.signal), (error) => error === failure);
  assert.throws(() => throwIfAborted(controller.signal), (error) => error === failure);
  assert.equal(await waitForAbort(Promise.resolve(2), new AbortController().signal), 2);
  assert.equal(await waitForAbort(Promise.resolve(3)), 3);
  await assert.rejects(waitForAbort(Promise.reject(failure), new AbortController().signal), (error) => error === failure);
  assert.equal(isKafkaTransportFailure(new AggregateError([new KafkaTransportError('offline')])), true);
  assert.equal(isKafkaTransportFailure(new AggregateError([failure])), false);
});
