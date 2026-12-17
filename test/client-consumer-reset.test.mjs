import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import { unsupportedForMessageFormat } from '../dist/protocol/error-codes.js';
import { decodeListOffsetsRequest, encodeListOffsetsResponse } from '../dist/protocol/list-offsets.js';

const partition = { topic: 'orders', partition: 0 };
const broker = { nodeId: 1, host: 'localhost', port: 9092 };
const metadata = { brokers: [broker], topics: [{ name: 'orders', errorCode: 0,
  partitions: [{ partitionIndex: 0, leaderId: 1, leaderEpoch: 4, errorCode: 0 }] }] };

function fixture(options, responses = []) {
  const requests = [];
  const client = {
    registerBuiltinTelemetryMetric: () => () => {},
    getMetadataRefreshIntervalMs: () => 0,
    fetchMetadata: async () => metadata,
    async requestBrokerWithVersion(target, apiKey, _versions, encode) {
      assert.equal(target, broker);
      assert.equal(apiKey, 2);
      const apiVersion = 4;
      const request = decodeListOffsetsRequest(apiVersion, encode(apiVersion));
      requests.push(request.topics[0].partitions[0].timestamp);
      const { offset = 12n, errorCode = 0 } = responses.shift() ?? {};
      return { apiVersion, response: { body: encodeListOffsetsResponse(apiVersion, {
        throttleTimeMs: 0, topics: [{ name: 'orders', partitions: [
          { partitionIndex: 0, errorCode, leaderEpoch: 4, timestamp: -1n, offset },
        ] }],
      }) } };
    },
  };
  return { consumer: new KafkaConsumer(client, options), requests };
}

test('duration resets fall back to the latest offset when timestamps are unavailable', async (t) => {
  t.mock.method(Date, 'now', () => 1_700_000_000_000);
  for (const first of [{ offset: -1n }, { offset: -1n, errorCode: unsupportedForMessageFormat }]) {
    const { consumer, requests } = fixture({ autoOffsetReset: 'by_duration:PT1M' }, [first, { offset: 42n }]);
    try {
      await consumer.assign([partition]);
      assert.equal(await consumer.position(partition), 42n);
      assert.deepEqual(requests, [1_699_999_940_000n, -1n]);
    } finally {
      await consumer.close();
    }
  }
  const direct = fixture({ autoOffsetReset: 'by_duration:PT1M' }, [{ offset: 7n }]);
  try {
    await direct.consumer.assign([partition]);
    assert.equal(await direct.consumer.position(partition), 7n);
    assert.deepEqual(direct.requests, [1_699_999_940_000n]);
  } finally {
    await direct.consumer.close();
  }
});

test('reset policies handle missing offsets and broker errors', async () => {
  const none = fixture({ autoOffsetReset: 'none' });
  try {
    await none.consumer.assign([partition]);
    await assert.rejects(none.consumer.position(partition), /no usable offset/u);
    assert.deepEqual(none.requests, []);
  } finally {
    await none.consumer.close();
  }
  const failed = fixture({ autoOffsetReset: 'earliest' }, [{ errorCode: unsupportedForMessageFormat }]);
  try {
    await failed.consumer.assign([partition]);
    await assert.rejects(failed.consumer.position(partition), (error) =>
      error instanceof KafkaBrokerError && error.errorCode === unsupportedForMessageFormat);
    assert.deepEqual(failed.requests, [-2n]);
  } finally {
    await failed.consumer.close();
  }
  const missing = fixture({ autoOffsetReset: 'latest' }, [{ offset: -1n }]);
  try {
    await missing.consumer.assign([partition]);
    assert.equal(await missing.consumer.position(partition), 0n);
  } finally {
    await missing.consumer.close();
  }
});

test('assignment and offset operations respect consumer state', async () => {
  const { consumer } = fixture({ groupId: 'orders', enableAutoCommit: true });
  try {
    assert.deepEqual(await consumer.committed([]), []);
    await assert.rejects(consumer.seekToEnd(), /assignment before seeking/u);
    await consumer.subscribe(['orders']);
    await assert.rejects(consumer.assign([partition]), /Unsubscribe before switching/u);
    await consumer.unsubscribe();
    await consumer.assign([partition]);
    const commits = [];
    consumer.commitOffsets = async () => {commits.push([...consumer.assignment]);};
    await consumer.assign([{ topic: 'orders', partition: 1 }]);
    assert.deepEqual(commits, [[partition]]);
    consumer.rebalanceCallbackDepth = 1;
    await assert.rejects(consumer.assign([partition]), /rebalance callback/u);
    consumer.rebalanceCallbackDepth = 0;
    consumer.lostCallbackDepth = 1;
    await assert.rejects(consumer.commit(), KafkaTransportError);
    consumer.lostCallbackDepth = 0;
    consumer.loadPositions = async () => {};
    await assert.rejects(consumer.position({ topic: 'orders', partition: 1 }), /could not load position/u);
    consumer.fetchOffsetsAtTimestamp = async () => new Map();
    await assert.rejects(consumer.seekToBeginning(), /ListOffsets response omitted/u);
    await assert.rejects(consumer.seekToEnd([partition]), KafkaProtocolError);
  } finally {
    consumer.rebalanceCallbackDepth = 0;
    consumer.lostCallbackDepth = 0;
    await consumer.close();
  }
  const standalone = fixture({});
  try {
    await standalone.consumer.assign([partition]);
    await assert.rejects(standalone.consumer.commit([]), /require groupId/u);
  } finally {
    await standalone.consumer.close();
  }
});
