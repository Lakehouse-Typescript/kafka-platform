import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaAdminApi } from '../dist/client/kafka-admin-api.js';
import {
  decodeListOffsetsRequest,
  encodeListOffsetsResponse,
  listOffsetsEarliestTimestamp,
  listOffsetsLatestTimestamp,
} from '../dist/protocol/list-offsets.js';

test('admin fetches low and high offsets for every topic partition', async () => {
  const timestamps = [];
  const metadata = {
    brokers: [{ nodeId: 1, host: 'broker-a', port: 9092 }],
    topics: [{
      name: 'orders',
      errorCode: 0,
      partitions: [0, 1].map((partitionIndex) => ({
        partitionIndex,
        errorCode: 0,
        leaderId: 1,
        leaderEpoch: 4,
      })),
    }],
  };
  const admin = new KafkaAdminApi({
    requestTimeoutMs: 1_000,
    async fetchMetadata(topics) {
      assert.deepEqual(topics, ['orders']);
      return metadata;
    },
    produceError(code, topic, partition) {
      return new Error(`Kafka error ${code} for ${topic}/${partition ?? ''}`);
    },
    async requestBrokerWithVersion(_broker, apiKey, _versions, bodyForVersion) {
      assert.equal(apiKey, 2);
      const apiVersion = 1;
      const request = decodeListOffsetsRequest(apiVersion, bodyForVersion(apiVersion));
      const partitions = request.topics[0].partitions;
      const timestamp = partitions[0].timestamp;
      assert.ok(partitions.every((partition) => partition.timestamp === timestamp));
      timestamps.push(timestamp);
      const offsets = timestamp === listOffsetsEarliestTimestamp
        ? new Map([[0, 5n], [1, 8n]])
        : new Map([[0, 20n], [1, 31n]]);
      return {
        apiVersion,
        response: {
          body: encodeListOffsetsResponse(apiVersion, {
            throttleTimeMs: 0,
            topics: [{
              name: 'orders',
              partitions: partitions.map(({ partitionIndex }) => ({
                partitionIndex,
                errorCode: 0,
                timestamp: 0n,
                offset: offsets.get(partitionIndex),
              })),
            }],
          }),
        },
      };
    },
  });

  assert.deepEqual(await admin.fetchOffsetBounds('orders'), [
    { partition: 0, low: 5n, high: 20n },
    { partition: 1, low: 8n, high: 31n },
  ]);
  assert.deepEqual(timestamps.sort((left, right) => left < right ? -1 : 1), [
    listOffsetsEarliestTimestamp,
    listOffsetsLatestTimestamp,
  ]);
});

test('offset bounds combine leaders and report incomplete metadata or responses', async () => {
  const metadata = {
    brokers: [{ nodeId: 1, host: 'a', port: 9092 }, { nodeId: 2, host: 'b', port: 9092 }],
    topics: [{ name: 'orders', errorCode: 0, partitions: [
      { partitionIndex: 2, leaderId: 2, leaderEpoch: 5, errorCode: 0 },
      { partitionIndex: 0, leaderId: 1, leaderEpoch: 4, errorCode: 0 },
      { partitionIndex: 1, leaderId: 2, leaderEpoch: 5, errorCode: 0 },
    ] }],
  };
  let fault;
  const requests = [];
  const admin = new KafkaAdminApi({
    requestTimeoutMs: 1_000,
    async fetchMetadata() {return metadata;},
    produceError(code, topic, partition) {return new Error(`Kafka error ${code} for ${topic}/${partition ?? ''}`);},
    async requestBrokerWithVersion(broker, _apiKey, _versions, encode) {
      const apiVersion = 1;
      const request = decodeListOffsetsRequest(apiVersion, encode(apiVersion)).topics[0];
      requests.push([broker.nodeId, request.partitions.map(({ partitionIndex }) => partitionIndex)]);
      const partitions = request.partitions.map(({ partitionIndex, timestamp }) => ({
        partitionIndex, errorCode: fault === 'error' ? 6 : 0, timestamp: 0n,
        offset: partitionIndex === 1 ? -1n : BigInt(partitionIndex * 10) +
          (timestamp === listOffsetsEarliestTimestamp ? 2n : 8n),
      }));
      const topics = fault === 'topic' ? [] : [{ name: 'orders', partitions: fault === 'partition' ? [] : partitions }];
      return { apiVersion, response: { body: encodeListOffsetsResponse(apiVersion, { throttleTimeMs: 0, topics }) } };
    },
  });
  assert.deepEqual(await admin.fetchOffsetBounds('orders'), [
    { partition: 0, low: 2n, high: 8n }, { partition: 1, low: 0n, high: 0n },
    { partition: 2, low: 22n, high: 28n },
  ]);
  assert.deepEqual(requests.sort(([a], [b]) => a - b), [[1, [0]], [1, [0]], [2, [2, 1]], [2, [2, 1]]]);
  for (const [value, message] of [['topic', /omitted topic orders/u], ['partition', /omitted orders partition/u],
    ['error', /Kafka error 6 for orders/u]]) {
    fault = value;
    await assert.rejects(admin.fetchOffsetBounds('orders'), message);
  }
  fault = undefined;
  const topic = metadata.topics[0];
  metadata.topics = [];
  await assert.rejects(admin.fetchOffsetBounds('orders'), /Kafka error 3/u);
  metadata.topics = [topic];
  topic.errorCode = 5;
  await assert.rejects(admin.fetchOffsetBounds('orders'), /Kafka error 5/u);
  topic.errorCode = 0;
  topic.partitions[0].errorCode = 6;
  await assert.rejects(admin.fetchOffsetBounds('orders'), /Kafka error 6/u);
  topic.partitions[0].errorCode = 0;
  topic.partitions[0].leaderId = -1;
  await assert.rejects(admin.fetchOffsetBounds('orders'), /Kafka error 5/u);
  topic.partitions[0].leaderId = 3;
  await assert.rejects(admin.fetchOffsetBounds('orders'), /no address for leader 3/u);
});
