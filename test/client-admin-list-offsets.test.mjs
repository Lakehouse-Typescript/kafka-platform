import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaAdminApi } from '../dist/client/kafka-admin-api.js';
import { KafkaBrokerError, KafkaProtocolError } from '../dist/errors.js';
import { decodeListOffsetsRequest, encodeListOffsetsResponse } from '../dist/protocol/list-offsets.js';

const brokers = [1, 2].map((nodeId) => ({ nodeId, host: 'broker', port: 9091 + nodeId }));
const part = (partition, timestamp = -1n) => ({ topic: 'orders', partition, timestamp });

function fixture() {
  const state = { requests: [], mode: 'ok', metadata: { brokers, topics: [{ name: 'orders', errorCode: 0,
    partitions: [0, 1].map((partitionIndex) => ({ partitionIndex, leaderId: partitionIndex + 1, leaderEpoch: 3, errorCode: 0 })) }] } };
  const admin = new KafkaAdminApi({
    requestTimeoutMs: 1_000,
    fetchMetadata: async () => state.metadata,
    produceError: (code, topic, partition) => new KafkaBrokerError(code, 'metadata error', { topic, partition }),
    requestBrokerWithVersion: async (broker, apiKey, _versions, encode) => {
      assert.equal(apiKey, 2);
      const apiVersion = 4;
      const request = decodeListOffsetsRequest(apiVersion, encode(apiVersion));
      state.requests.push({ broker, request });
      let topics = request.topics.map(({ name, partitions }) => ({ name, partitions: partitions.map(({ partitionIndex }) => ({
        partitionIndex, errorCode: state.mode === 'error' ? 29 : 0, timestamp: 100n, offset: BigInt(partitionIndex + 10), leaderEpoch: 3,
      })) }));
      if (state.mode === 'no-topic') {topics = [];}
      if (state.mode === 'no-partition') {topics[0].partitions = [];}
      if (state.mode === 'duplicate') {topics[0].partitions.push(topics[0].partitions[0]);}
      if (state.mode === 'cross-broker-duplicate' && broker.nodeId === 2) {
        topics[0].partitions = [{ ...topics[0].partitions[0], partitionIndex: 0 }];
      }
      return { apiVersion, response: { body: encodeListOffsetsResponse(apiVersion, { throttleTimeMs: broker.nodeId, topics }) } };
    },
  });
  return { admin, state };
}

test('list offsets routes partitions to their leaders and merges responses', async () => {
  const { admin, state } = fixture();
  assert.deepEqual(await admin.listOffsets({ partitions: [] }), { throttleTimeMs: 0, topics: [] });
  const result = await admin.listOffsets({ isolationLevel: 'read_committed', partitions: [part(1), part(0, -2n)] });
  assert.equal(result.throttleTimeMs, 2);
  assert.deepEqual(result.topics[0].partitions.map(({ partitionIndex, offset }) => [partitionIndex, offset]), [[0, 10n], [1, 11n]]);
  assert.deepEqual(state.requests.map(({ broker }) => broker.nodeId), [2, 1]);
  assert.ok(state.requests.every(({ request }) => request.isolationLevel === 1));
  assert.deepEqual(await admin.fetchOffsetsAtTimestamp('orders', 50n), [{ partition: 0, offset: 10n }, { partition: 1, offset: 11n }]);
});

test('list offsets rejects a partition repeated by different brokers', async () => {
  const { admin, state } = fixture();
  state.mode = 'cross-broker-duplicate';
  await assert.rejects(admin.listOffsets({ partitions: [part(0), part(1)] }),
    /ListOffsets response repeats orders partition 0/u);
  assert.deepEqual(state.requests.map(({ broker }) => broker.nodeId), [1, 2]);
});

test('list offsets validates requests, metadata and incomplete responses', async () => {
  const { admin, state } = fixture();
  for (const request of [
    { isolationLevel: 'bad', partitions: [part(0)] }, { partitions: [part(-1)] },
    { partitions: [part(0, -7n)] }, { partitions: [part(0), part(0)] },
  ]) {await assert.rejects(admin.listOffsets(request), KafkaProtocolError);}
  await assert.rejects(admin.fetchOffsetsAtTimestamp('', 0n), KafkaProtocolError);
  await assert.rejects(admin.fetchOffsetsAtTimestamp('orders', -1n), KafkaProtocolError);
  for (const mode of ['no-topic', 'no-partition', 'duplicate']) {
    state.mode = mode;
    await assert.rejects(admin.listOffsets({ partitions: [part(0)] }), KafkaProtocolError);
    if (mode !== 'duplicate') {await assert.rejects(admin.fetchOffsetsAtTimestamp('orders', 0n), KafkaProtocolError);}
  }
  state.mode = 'error';
  await assert.rejects(admin.fetchOffsetsAtTimestamp('orders', 0n), (error) => error instanceof KafkaBrokerError && error.errorCode === 29);
  state.metadata = { brokers: [], topics: [{ name: 'orders', errorCode: 0, partitions: [{ partitionIndex: 0, errorCode: 0, leaderId: 1 }] }] };
  await assert.rejects(admin.listOffsets({ partitions: [part(0)] }), KafkaProtocolError);
  await assert.rejects(admin.fetchOffsetsAtTimestamp('orders', 0n), KafkaProtocolError);
  state.metadata = { brokers, topics: [] };
  await assert.rejects(admin.listOffsets({ partitions: [part(0)] }), KafkaBrokerError);
});

test('offset lookups preserve topic and partition metadata errors', async () => {
  const { admin, state } = fixture();
  const expectCode = (code) => (error) => error instanceof KafkaBrokerError && error.errorCode === code;
  for (const [topic, code] of [
    [undefined, 3],
    [{ name: 'orders', errorCode: 29, partitions: [] }, 29],
    [{ name: 'orders', errorCode: 0, partitions: [{ partitionIndex: 0, errorCode: 6, leaderId: 1 }] }, 6],
    [{ name: 'orders', errorCode: 0, partitions: [{ partitionIndex: 0, errorCode: 0, leaderId: -1 }] }, 5],
  ]) {
    state.metadata = { brokers, topics: topic ? [topic] : [] };
    await assert.rejects(admin.listOffsets({ partitions: [part(0)] }), expectCode(code));
    await assert.rejects(admin.fetchOffsetsAtTimestamp('orders', 0n), expectCode(code));
  }
  state.metadata = { brokers, topics: [{ name: 'orders', errorCode: 0, partitions: [] }] };
  await assert.rejects(admin.listOffsets({ partitions: [part(0)] }), expectCode(3));
  assert.deepEqual(await admin.fetchOffsetsAtTimestamp('orders', 0n), []);
  assert.deepEqual(state.requests, []);
});
