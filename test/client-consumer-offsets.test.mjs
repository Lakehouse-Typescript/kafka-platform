import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import { decodeListOffsetsRequest, encodeListOffsetsResponse } from '../dist/protocol/list-offsets.js';

const partition = (partition) => ({ topic: 'orders', partition });
const broker = { nodeId: 1, host: 'broker', port: 9092 };

function fixture(options = {}) {
  const requests = [];
  const state = { error: 0, omit: false, omitPartition: false };
  const client = {
    registerBuiltinTelemetryMetric: () => () => {},
    getMetadataRefreshIntervalMs: () => 0,
    fetchMetadata: async () => ({ brokers: [broker], topics: [{ name: 'orders', errorCode: 0,
      partitions: [0, 1].map((partitionIndex) => ({ partitionIndex, leaderId: 1, leaderEpoch: 4, errorCode: 0 })) }] }),
    requestBrokerWithVersion: async (target, apiKey, _versions, encode) => {
      assert.equal(target, broker);
      assert.equal(apiKey, 2);
      const apiVersion = 4;
      const request = decodeListOffsetsRequest(apiVersion, encode(apiVersion));
      requests.push(request);
      const topics = state.omit ? [] : request.topics.map(({ name, partitions }) => ({
        name, partitions: state.omitPartition ? [] : partitions.map(({ partitionIndex, timestamp }) => ({
          partitionIndex, errorCode: state.error, leaderEpoch: 4,
          timestamp: timestamp < 0n ? -1n : timestamp + 1n,
          offset: resolveOffset(timestamp),
        })),
      }));
      return { apiVersion, response: { body: encodeListOffsetsResponse(apiVersion, { throttleTimeMs: 0, topics }) } };
    },
  };
  return { consumer: new KafkaConsumer(client, { autoOffsetReset: 'earliest', ...options }), requests, state };
}

function resolveOffset(timestamp) {
  if (timestamp === -2n) {return 3n;}
  if (timestamp === -1n) {return 12n;}
  if (timestamp === 99n) {return -1n;}
  return 7n;
}

test('manual assignments track positions, lag and offset boundaries', async (t) => {
  const { consumer, requests } = fixture();
  t.after(() => consumer.close());
  await consumer.assign([partition(1), partition(0), partition(1)]);
  assert.equal(consumer.currentLag(partition(0)), null);
  assert.equal(await consumer.position(partition(0)), 3n);
  assert.deepEqual(await consumer.beginningOffsets([partition(0), partition(1)]), [
    { ...partition(0), offset: 3n }, { ...partition(1), offset: 3n },
  ]);
  assert.deepEqual(await consumer.endOffsets([partition(0)]), [{ ...partition(0), offset: 12n }]);
  assert.equal(consumer.currentLag(partition(0)), 9n);
  await consumer.seekToEnd([partition(0)]);
  assert.equal(await consumer.position(partition(0)), 12n);
  assert.equal(consumer.currentLag(partition(0)), 0n);
  await consumer.seekToBeginning();
  assert.equal(await consumer.position(partition(1)), 3n);
  assert.ok(requests.length >= 4);
  await assert.rejects(consumer.position(partition(2)), KafkaProtocolError);
  assert.throws(() => consumer.currentLag(partition(2)), KafkaProtocolError);
  await assert.rejects(consumer.seekToEnd([partition(2)]), KafkaProtocolError);
});

test('standalone position loading ignores reset results after reassignment', async (t) => {
  const { consumer } = fixture();
  t.after(() => consumer.close());
  consumer.currentAssignment = [partition(0)];
  consumer.assignmentRevision = 1;
  consumer.fetchResetPositions = async () => {
    consumer.assignmentRevision += 1;
    return new Map([['orders\u00000', 3n]]);
  };
  await consumer.loadPositions();
  assert.equal(consumer.positions.size, 0);
  assert.equal(consumer.positionLeaderEpochs.size, 0);
});

test('timestamp queries preserve missing offsets and validate responses', async (t) => {
  const { consumer, state } = fixture();
  t.after(() => consumer.close());
  const queries = [{ ...partition(0), timestamp: 10n }, { ...partition(1), timestamp: 99n }];
  assert.deepEqual(await consumer.offsetsForTimes(queries), [
    { ...partition(0), requestedTimestamp: 10n, timestamp: 11n, offset: 7n, leaderEpoch: 4 },
    { ...partition(1), requestedTimestamp: 99n, timestamp: null, offset: null, leaderEpoch: null },
  ]);
  for (const invalid of [[queries[0], queries[0]], [{ ...partition(0), timestamp: -1n }], null]) {
    await assert.rejects(consumer.offsetsForTimes(invalid), KafkaProtocolError);
  }
  state.omit = true;
  await assert.rejects(consumer.offsetsForTimes(queries), /omitted topic/u);
  state.omit = false;
  state.omitPartition = true;
  await assert.rejects(consumer.offsetsForTimes(queries), /omitted orders partition 0/u);
  state.omitPartition = false;
  state.error = 29;
  await assert.rejects(consumer.offsetsForTimes(queries), (error) => error instanceof KafkaBrokerError && error.errorCode === 29);
  const controller = new AbortController();
  controller.abort(new Error('cancel query'));
  await assert.rejects(consumer.offsetsForTimes(queries, { signal: controller.signal }), /cancel query/u);
  await assert.rejects(consumer.committed([partition(0)]), KafkaTransportError);
});

test('list-offset requests validate their shared query boundary', async (t) => {
  const { consumer, requests } = fixture();
  t.after(() => consumer.close());
  const query = { ...partition(0), timestamp: 0n };
  for (const [queries, message] of [
    [null, /queries must be an array/u],
    [[query, query], /duplicate partition orders-0/u],
    [[{ ...query, timestamp: -3n }], /valid INT64/u],
    [[{ ...query, timestamp: 1n << 63n }], /valid INT64/u],
    [[{ ...query, timestamp: 0 }], /valid INT64/u],
  ]) {
    await assert.rejects(consumer.fetchOffsetsForQueries(queries), message);
  }
  assert.deepEqual(requests, []);
  const offsets = await consumer.fetchOffsetsForQueries([
    { ...partition(0), timestamp: -2n }, { ...partition(1), timestamp: -1n },
  ]);
  assert.deepEqual([...offsets.values()].map(({ offset }) => offset), [3n, 12n]);
});

test('lag queries are shared while an end offset is being resolved', async (t) => {
  const { consumer, requests } = fixture();
  t.after(() => consumer.close());
  await consumer.assign([partition(0)]);
  await consumer.position(partition(0));
  const initial = requests.length;
  assert.equal(consumer.currentLag(partition(0)), null);
  assert.equal(consumer.currentLag(partition(0)), null);
  await nextTurn();
  assert.equal(requests.length, initial + 1);
  assert.equal(consumer.currentLag(partition(0)), 9n);
});

test('manual commits validate assignments, offsets and metadata before sending', async (t) => {
  const { consumer } = fixture({ groupId: 'orders-group', enableAutoCommit: false });
  t.after(() => consumer.close());
  await assert.rejects(consumer.assign(null), /partitions must be an array/u);
  await consumer.assign([partition(0), partition(1)]);
  const entry = { ...partition(0), offset: 4n };
  for (const [offsets, message] of [
    [null, /commit offsets must be an array/u],
    [[{ ...entry, ...partition(2) }], /unassigned partition/u],
    [[{ ...entry, offset: -1n }], /non-negative INT64/u],
    [[{ ...entry, offset: 1n << 63n }], /non-negative INT64/u],
    [[{ ...entry, offset: 4 }], /non-negative INT64/u],
    [[{ ...entry, leaderEpoch: -2 }], /leader epoch/u],
    [[{ ...entry, leaderEpoch: 0x8000_0000 }], /leader epoch/u],
    [[{ ...entry, metadata: 42 }], /metadata must be a string or null/u],
    [[entry, entry], /duplicate partition/u],
  ]) {
    await assert.rejects(consumer.commit(offsets), message);
  }
  await consumer.commit([]);
  await consumer.assign([]);
  await assert.rejects(consumer.position(partition(0)), /unassigned partition/u);
});

test('offset queries reject duplicate partitions and aborted operations', async (t) => {
  const { consumer } = fixture();
  t.after(() => consumer.close());
  const duplicate = [partition(0), partition(0)];
  await assert.rejects(consumer.beginningOffsets(duplicate), /duplicate partition/u);
  await assert.rejects(consumer.endOffsets(null), /offset queries must be an array/u);
  await assert.rejects(consumer.committed(duplicate), /duplicate partition/u);
  const controller = new AbortController();
  controller.abort(new Error('stop offset query'));
  await assert.rejects(consumer.beginningOffsets([partition(0)], { signal: controller.signal }), /stop offset query/u);
  await assert.rejects(consumer.committed([], { signal: controller.signal }), /stop offset query/u);
});

test('empty offset queries return without contacting a broker', async (t) => {
  const { consumer, requests } = fixture();
  t.after(() => consumer.close());
  assert.deepEqual(await consumer.beginningOffsets([]), []);
  assert.deepEqual(await consumer.endOffsets([]), []);
  assert.deepEqual(await consumer.offsetsForTimes([]), []);
  assert.deepEqual(requests, []);
});

test('timestamp queries enforce non-negative INT64 bounds before contacting a broker', async (t) => {
  const { consumer, requests } = fixture();
  t.after(() => consumer.close());
  for (const timestamp of [undefined, null, 10, '10', -2n, -1n, 1n << 63n]) {
    await assert.rejects(consumer.offsetsForTimes([{ ...partition(0), timestamp }]), /non-negative INT64/u);
  }
  assert.equal(requests.length, 0);
  await consumer.offsetsForTimes([{ ...partition(0), timestamp: 0n }, { ...partition(1), timestamp: 10n }]);
  assert.deepEqual(requests[0].topics[0].partitions.map(({ timestamp }) => timestamp), [0n, 10n]);
  await consumer.beginningOffsets([partition(0)]);
  await consumer.endOffsets([partition(0)]);
  assert.deepEqual(requests.slice(1).map(({ topics }) => topics[0].partitions[0].timestamp), [-2n, -1n]);
});

test('subscriptions and paused partitions enforce consumer membership', async () => {
  const standalone = fixture().consumer;
  const grouped = fixture({ groupId: 'orders-group', enableAutoCommit: false }).consumer;
  try {
    assert.throws(() => standalone.groupMetadata(), /requires groupId/u);
    assert.throws(() => standalone.subscribe(['orders']), /group ID is required/u);
    assert.throws(() => standalone.subscribePattern('orders.*'), /group ID is required/u);
    assert.throws(() => grouped.subscribe(null), /topics must be an array/u);
    assert.throws(() => grouped.pause(null), /partitions must be an array/u);
    assert.throws(() => grouped.resume(null), /partitions must be an array/u);
    await grouped.assign([partition(0)]);
    assert.throws(() => grouped.subscribe(['orders']), /Unsubscribe before switching/u);
    assert.throws(() => grouped.subscribePattern('orders.*'), /Unsubscribe before switching/u);
    assert.throws(() => grouped.pause([partition(1)]), /unassigned partition/u);
    grouped.rebalanceCallbackDepth = 1;
    await grouped.seek(partition(0), 5n, 4);
    grouped.rebalanceCallbackDepth = 0;
    assert.equal(await grouped.position(partition(0)), 5n);
    grouped.lostCallbackDepth = 1;
    await assert.rejects(grouped.seek(partition(0), 0n), /partitions that have been lost/u);
    await assert.rejects(grouped.commit(), /partitions that have been lost/u);
    grouped.lostCallbackDepth = 0;
    grouped.client.telemetry = { async clientInstanceId(timeout) {return `instance-${timeout}`;} };
    assert.equal(await grouped.clientInstanceId(123), 'instance-123');
  } finally {
    grouped.rebalanceCallbackDepth = 0;
    grouped.lostCallbackDepth = 0;
    await Promise.all([standalone.close(), grouped.close()]);
  }
});

test('subscribed consumers must unsubscribe before switching to manual assignment', async () => {
  const { consumer } = fixture({ groupId: 'orders-group', enableAutoCommit: false });
  try {
    await consumer.subscribe(['orders']);
    await assert.rejects(consumer.assign([partition(0)]), /Unsubscribe before switching to manual/u);
    await consumer.unsubscribe();
    await consumer.assign([partition(0)]);
    assert.deepEqual(consumer.assignment, [partition(0)]);
  } finally {
    await consumer.close();
  }
});

test('offset queries report missing and unavailable metadata before contacting brokers', async () => {
  const topic = {
    name: 'orders', errorCode: 0,
    partitions: [{ partitionIndex: 0, leaderId: 1, leaderEpoch: 4, errorCode: 0 }],
  };
  const cases = [
    [{ brokers: [broker], topics: [] }, 3],
    [{ brokers: [broker], topics: [{ ...topic, errorCode: 29 }] }, 29],
    [{ brokers: [broker], topics: [{ ...topic, partitions: [] }] }, 3],
    [{ brokers: [broker], topics: [{ ...topic, partitions: [{ ...topic.partitions[0], errorCode: 6 }] }] }, 6],
    [{ brokers: [broker], topics: [{ ...topic, partitions: [{ ...topic.partitions[0], leaderId: -1 }] }] }, 5],
    [{ brokers: [], topics: [topic] }, null],
  ];
  for (const [metadata, code] of cases) {
    const consumer = new KafkaConsumer({
      registerBuiltinTelemetryMetric: () => () => {},
      getMetadataRefreshIntervalMs: () => 0,
      fetchMetadata: async () => metadata,
      requestBrokerWithVersion: async () => assert.fail('unexpected broker request'),
    }, {});
    try {
      await assert.rejects(consumer.endOffsets([partition(0)]), (error) => code === null
        ? error instanceof KafkaProtocolError && /no address for leader/u.test(error.message)
        : error instanceof KafkaBrokerError && error.errorCode === code);
    } finally {
      await consumer.close();
    }
  }
});

test('offset queries refresh once after a leader or transport failure', async () => {
  const metadata = {
    brokers: [broker], topics: [{ name: 'orders', errorCode: 0,
      partitions: [{ partitionIndex: 0, leaderId: 1, leaderEpoch: 4, errorCode: 0 }] }],
  };
  for (const failure of ['leader', 'transport', 'persistent', 'authorization']) {
    let metadataRequests = 0;
    let brokerRequests = 0;
    const consumer = new KafkaConsumer({
      registerBuiltinTelemetryMetric: () => () => {},
      getMetadataRefreshIntervalMs: () => 0,
      fetchMetadata: async () => { metadataRequests += 1; return metadata; },
      requestBrokerWithVersion: async (_broker, _key, _versions, encode) => {
        brokerRequests += 1;
        const apiVersion = 4;
        const request = decodeListOffsetsRequest(apiVersion, encode(apiVersion));
        if (failure === 'transport' && brokerRequests === 1) {
          throw new KafkaTransportError('connection lost');
        }
        let errorCode = 0;
        if (failure === 'authorization') {errorCode = 29;}
        else if (failure === 'persistent' || (failure === 'leader' && brokerRequests === 1)) {errorCode = 6;}
        const topics = request.topics.map(({ name, partitions }) => ({
          name, partitions: partitions.map(({ partitionIndex }) => ({
            partitionIndex, errorCode, leaderEpoch: 4, timestamp: -1n, offset: 12n,
          })),
        }));
        return { apiVersion, response: { body: encodeListOffsetsResponse(apiVersion, { throttleTimeMs: 0, topics }) } };
      },
    }, {});
    try {
      const result = consumer.endOffsets([partition(0)]);
      if (failure === 'persistent' || failure === 'authorization') {
        await assert.rejects(result, (error) => error instanceof KafkaBrokerError &&
          error.errorCode === (failure === 'persistent' ? 6 : 29));
      } else {
        assert.deepEqual(await result, [{ ...partition(0), offset: 12n }]);
      }
      const attempts = failure === 'authorization' ? 1 : 2;
      assert.equal(brokerRequests, attempts);
      assert.equal(metadataRequests, attempts === 1 ? 1 : 3);
    } finally {
      await consumer.close();
    }
  }
});
