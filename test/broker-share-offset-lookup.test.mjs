import assert from 'node:assert/strict';
import test from 'node:test';
import { latestShareGroupPartitionOffsets, shareOffsetIdentityKey } from '../dist/broker/share-group-offsets-api-handler.js';
import { KafkaTransportError } from '../dist/errors.js';
import { decodeListOffsetsRequest, encodeListOffsetsResponse } from '../dist/protocol/list-offsets.js';

test('share offset timestamp lookups fall back to the latest offset for unmatched remote partitions', async () => {
  const requests = [];
  const broker = { nodeId: 2, host: 'localhost', port: 9093 };
  const localLog = {
    highWatermark: 10n,
    async findOffsetByTimestamp(timestamp, limit) {
      assert.equal(limit, 10n);
      return timestamp === 42n ? { offset: 4n } : null;
    },
  };
  const context = {
    zeroTopicId: 'zero',
    nodeId: 1,
    logManager: {
      getTopicId: () => 'orders-id',
      getTopicPartitionMetadata: () => [0, 1, 2, 3, 4].map((partition) => ({
        partition, leaderId: partition === 0 || partition === 4 ? 1 : 2,
      })),
      getTopic: () => [localLog, undefined, undefined, undefined, localLog],
    },
    brokerAddresses: () => [broker],
    async forwardBrokerRequest(apiKey, version, body, target) {
      assert.deepEqual([apiKey, version, target], [2, 6, broker]);
      const partitions = decodeListOffsetsRequest(version, body).topics[0].partitions;
      requests.push(partitions.map(({ partitionIndex, timestamp }) => [partitionIndex, timestamp]));
      const results = requests.length === 1
        ? [[1, 0, -1n], [2, 0, 8n], [3, 5, -1n]]
        : [[1, 0, 20n]];
      return encodeListOffsetsResponse(version, {
        throttleTimeMs: 0,
        topics: [{ name: 'orders', partitions: results.map(([partitionIndex, errorCode, offset]) => ({
          partitionIndex, errorCode, offset, timestamp: -1n,
        })) }],
      });
    },
  };
  const partitions = [0, 1, 2, 3].map((partitionIndex) => ({ topicName: 'orders', partitionIndex }));
  const offsets = await latestShareGroupPartitionOffsets(context, partitions, 42n);
  assert.deepEqual(requests, [
    [[1, 42n], [2, 42n], [3, 42n]],
    [[1, -1n]],
  ]);
  assert.deepEqual([0, 1, 2, 3].map((partition) => offsets.get(shareOffsetIdentityKey('orders-id', partition))), [
    { errorCode: 0, offset: 4n },
    { errorCode: 0, offset: 20n },
    { errorCode: 0, offset: 8n },
    { errorCode: 5, offset: -1n },
  ]);

  const unmatched = await latestShareGroupPartitionOffsets(context, [{ topicName: 'orders', partitionIndex: 4 }], 43n);
  assert.deepEqual(unmatched.get(shareOffsetIdentityKey('orders-id', 4)), { errorCode: 0, offset: 10n });
});

test('share offset lookups retry transport failures and preserve results for each requested partition', async (t) => {
  const delays = [];
  const setTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, delay, ...args) => {
    if ([1_000, 2_000, 4_000, 8_000, 16_000].includes(delay)) {
      delays.push(delay);
      queueMicrotask(() => callback(...args));
      return undefined;
    }
    return setTimeout(callback, delay, ...args);
  });
  const broker = { nodeId: 2, host: 'localhost', port: 9093 };
  let attempts = 0;
  let failure = () => new KafkaTransportError('broker unavailable');
  let failuresBeforeSuccess = 2;
  const context = {
    zeroTopicId: 'zero', nodeId: 1,
    logManager: {
      getTopicId: (name) => `${name}-id`,
      getTopicPartitionMetadata: () => [{ leaderId: 2 }, { leaderId: 2 }],
    },
    brokerAddresses: () => [broker],
    async forwardBrokerRequest(apiKey, version, body, target) {
      attempts += 1;
      assert.deepEqual([apiKey, version, target], [2, 6, broker]);
      const topics = decodeListOffsetsRequest(version, body).topics;
      assert.deepEqual(topics.map(({ name, partitions }) => [name, partitions.map(({ partitionIndex }) => partitionIndex)]),
        [['orders', [0, 1]], ['payments', [0]]]);
      if (attempts <= failuresBeforeSuccess) {throw failure();}
      return encodeListOffsetsResponse(version, { throttleTimeMs: 0, topics: [
        { name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 0, timestamp: -1n, offset: 7n }] },
        { name: 'payments', partitions: [{ partitionIndex: 0, errorCode: 0, timestamp: -1n, offset: 9n }] },
      ] });
    },
  };
  const requests = [{ topicName: 'orders', partitionIndex: 0 }, { topicName: 'orders', partitionIndex: 1 },
    { topicName: 'payments', partitionIndex: 0 }];
  const results = await latestShareGroupPartitionOffsets(context, requests);
  assert.equal(attempts, 3);
  assert.deepEqual(delays, [1_000, 2_000]);
  assert.deepEqual(requests.map(({ topicName, partitionIndex }) => results.get(shareOffsetIdentityKey(`${topicName}-id`, partitionIndex))),
    [{ errorCode: 0, offset: 7n }, { errorCode: 15, offset: -1n }, { errorCode: 0, offset: 9n }]);

  attempts = 0;
  delays.length = 0;
  failuresBeforeSuccess = Infinity;
  const exhausted = await latestShareGroupPartitionOffsets(context, requests);
  assert.equal(attempts, 6);
  assert.deepEqual(delays, [1_000, 2_000, 4_000, 8_000, 16_000]);
  assert.ok([...exhausted.values()].every(({ errorCode, offset }) => errorCode === 15 && offset === -1n));

  attempts = 0;
  delays.length = 0;
  failure = () => new Error('invalid response');
  await latestShareGroupPartitionOffsets(context, requests);
  assert.equal(attempts, 1);
  assert.deepEqual(delays, []);
});
