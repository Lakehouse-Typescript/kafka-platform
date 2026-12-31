import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import { KafkaEncoder } from '../dist/protocol/codec.js';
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
  for (const value of ['unknown', 'by_duration:P', 'by_duration:PT', 'by_duration:P1DT', 'by_duration:-PT1S',
    'by_duration:PT-1S', 'by_duration:PT-0.1S',
    'by_duration:P1Y', 'by_duration:PT999999999999999999999999S', `by_duration:${'1'.repeat(129)}`]) {
    assert.throws(() => validateKafkaAutoOffsetReset(value), KafkaProtocolError, value);
  }
});

test('sticky assignor ignores malformed topic partitions and generations', () => {
  const encode = (topic, partitions, generation) => new KafkaEncoder()
    .writeArray([{ topic, partitions }], (entry, output) => output.writeString(entry.topic)
      .writeArray(entry.partitions, (partition, nested) => nested.writeInt32(partition)))
    .writeInt32(generation).toUint8Array();
  const empty = { partitions: [], generationId: -1 };
  for (const data of [encode('', [0], 1), encode('orders', [-1], 1), encode('orders', [0], -2),
    new KafkaEncoder().writeInt32(-1).toUint8Array()]) {
    assert.deepEqual(decodeStickyAssignorUserData(data), empty);
  }
  assert.deepEqual(decodeStickyAssignorUserData(encode('orders', [0, 2], 3)),
    { partitions: [{ topic: 'orders', partition: 0 }, { topic: 'orders', partition: 2 }], generationId: 3 });
});

test('consumer options enforce protocol, timing, assignment and listener constraints', () => {
  assert.equal(validateKafkaConsumerOptions({ groupId: 'g' }).autoCommitEnabled, true);
  assert.equal(validateKafkaConsumerOptions({ groupId: 'g' }).fetchRetryTimeoutMs, 30_000);
  assert.equal(validateKafkaConsumerOptions({ groupProtocol: 'consumer', groupId: 'g', groupRemoteAssignor: 'uniform' }).groupRemoteAssignor, 'uniform');
  const custom = { name: 'custom', subscriptionUserData() {}, assign() {} };
  assert.equal(validateKafkaConsumerOptions({ groupId: 'g', classicGroupAssignor: custom }).classicGroupAssignor, custom);
  for (const options of [
    { groupId: ' ' }, { enableAutoCommit: true }, { groupId: 'g', enableAutoCommit: 'true' },
    { groupProtocol: 'other' }, { groupProtocol: 'consumer', sessionTimeoutMs: 5000 },
    { groupRemoteAssignor: 'uniform' }, { groupId: 'g', rackId: '' },
    { heartbeatIntervalMs: 100, sessionTimeoutMs: 100 }, { maxPollIntervalMs: 0 },
    { fetchMaxWaitMs: -1 }, { fetchRetryTimeoutMs: -1 }, { maxPollRecords: 0 }, { isolationLevel: 'other' },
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
    [['b', [2]], ['a', [1, 0, 1]]]);
  assert.deepEqual([...input].sort(compareKafkaConsumerRecords).map(({ topic, partition }) => [topic, partition]),
    [['a', 0], ['a', 1], ['a', 1], ['b', 2]]);
});

test('consumer records sort by topic, partition and offset', () => {
  const record = (topic, partition, offset) => ({ topic, partition, offset });
  const first = record('orders', 0, 2n);
  const later = record('orders', 0, 5n);
  assert.equal(compareKafkaConsumerRecords(first, later), -1);
  assert.equal(compareKafkaConsumerRecords(later, first), 1);
  assert.equal(compareKafkaConsumerRecords(first, { ...first }), 0);
  const records = [record('trades', 0, 0n), later, record('orders', 1, 0n), first];
  assert.deepEqual(records.sort(compareKafkaConsumerRecords), [
    first, later, record('orders', 1, 0n), record('trades', 0, 0n),
  ]);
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
  assert.deepEqual(assignRoundRobinPartitions(metadata(), new Map()), new Map());
  assert.deepEqual(assignRoundRobinPartitions(metadata(), new Map([['one', []]])), new Map([['one', []]]));
});

test('classic assignments retain partitions without rack metadata and skip unavailable topics', () => {
  const cluster = {
    brokers: [{nodeId: 1, rack: 'a'}, {nodeId: 2, rack: 'b'}],
    topics: [
      {name: 'orders', errorCode: 0, partitions: [
        {partitionIndex: 0, replicas: [1]}, {partitionIndex: 1, replicas: [2]},
        {partitionIndex: 2, replicas: []}, {partitionIndex: 3, replicas: [99]},
      ]},
      {name: 'unavailable', errorCode: 3, partitions: []},
    ],
  };
  const subscriptions = new Map([['a', ['orders', 'missing', 'unavailable']], ['b', ['orders']]]);
  const racks = new Map([['a', 'a'], ['b', 'b']]);
  for (const assignments of [assignRangePartitions(cluster, subscriptions, racks),
    assignRoundRobinPartitions(cluster, subscriptions), assignStickyPartitions(cluster, subscriptions, new Map(), racks)]) {
    const partitions = [...assignments.values()].flatMap((entries) => entries.flatMap(({topic, partitions}) =>
      partitions.map((partition) => [topic, partition])));
    assert.deepEqual(partitions.sort((left, right) => left[1] - right[1]), [
      ['orders', 0], ['orders', 1], ['orders', 2], ['orders', 3],
    ]);
  }
});

test('rack-aware range assignments remain complete and balanced as subscriptions change', () => {
  let seed = 0x4b41464b;
  const next = (limit) => {
    seed ^= seed << 13;
    seed ^= seed >>> 17;
    seed ^= seed << 5;
    return (seed >>> 0) % limit;
  };
  const brokers = [{ nodeId: 1, rack: 'a' }, { nodeId: 2, rack: 'b' }, { nodeId: 3, rack: 'c' }];
  for (let round = 0; round < 100; round += 1) {
    const topics = Array.from({ length: 4 }, (_, index) => ({ name: `topic-${index}`, errorCode: 0,
      partitions: Array.from({ length: 1 + next(8) }, (_, partitionIndex) => ({ partitionIndex,
        replicas: [...new Set(Array.from({ length: 1 + next(3) }, () => 1 + next(4)))] })) }));
    const subscriptions = new Map(Array.from({ length: 2 + next(6) }, (_, index) => [
      `member-${index}`, topics.filter(() => next(3) !== 0).map(({ name }) => name),
    ]));
    const racks = new Map([...subscriptions.keys()].map((member) => [member, ['a', 'b', 'c', null, 'other'][next(5)]]));
    const metadata = { brokers, topics };
    const assignments = assignRangePartitions(metadata, subscriptions, racks);
    assert.deepEqual(assignRangePartitions(metadata, subscriptions, racks), assignments);
    for (const topic of topics) {
      const eligible = [...subscriptions].filter(([, names]) => names.includes(topic.name)).map(([member]) => member);
      const owners = new Map();
      const counts = eligible.map((member) => {
        const partitions = assignments.get(member).find(({ topic: name }) => name === topic.name)?.partitions ?? [];
        for (const partition of partitions) {
          assert.equal(owners.has(partition), false, `${topic.name}:${partition}`);
          owners.set(partition, member);
        }
        return partitions.length;
      });
      assert.equal(owners.size, eligible.length === 0 ? 0 : topic.partitions.length);
      if (counts.length > 0) {assert.ok(Math.max(...counts) - Math.min(...counts) <= 1);}
    }
  }
});

test('sticky assignments swap remote partitions to improve rack locality without changing load', () => {
  const replicas = [[2, 1, 3, 1, 2], [1, 2, 2, 2, 3, 1, 1], [3, 3, 2, 1, 1, 2, 3]];
  const topics = replicas.map((brokers, index) => ({ name: `t${index}`, errorCode: 0,
    partitions: brokers.map((broker, partitionIndex) => ({ partitionIndex, replicas: [broker] })) }));
  const brokers = [{ nodeId: 1, rack: 'a' }, { nodeId: 2, rack: 'b' }, { nodeId: 3, rack: 'c' }];
  const subscriptions = new Map([['m0', ['t0', 't1', 't2']], ['m1', ['t0']],
    ['m2', ['t0', 't1']], ['m3', ['t0']], ['m4', ['t1']]]);
  const racks = new Map([['m0', 'b'], ['m1', 'b'], ['m2', 'c'], ['m3', 'c'], ['m4', null]]);
  const assignments = assignStickyPartitions({ brokers, topics }, subscriptions, new Map(), racks);
  const owner = (topic, partition) => [...assignments].find(([, entries]) =>
    entries.some((entry) => entry.topic === topic && entry.partitions.includes(partition)))?.[0];
  assert.equal(owner('t0', 2), 'm3');
  assert.equal(owner('t0', 4), 'm1');
  assert.deepEqual([...assignments.values()].map((entries) =>
    entries.reduce((count, { partitions }) => count + partitions.length, 0)), [7, 3, 4, 2, 3]);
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
