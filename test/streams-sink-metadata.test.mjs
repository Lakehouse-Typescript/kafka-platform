import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsSinkPartitionCounts } from '../dist/streams/streams-sink-metadata.js';

function metadata(count, topicError = 0, partitionError = 0) {
  return { topics: [{
    name: 'orders', errorCode: topicError,
    partitions: Array.from({ length: count }, (_, partitionIndex) => ({ partitionIndex, errorCode: partitionError })),
  }] };
}

function sinkRuntime(client, partitionsFor) {
  return new KafkaStreamsSinkPartitionCounts(() => client.metadataSnapshot, partitionsFor);
}

test('Streams sink partition counts follow refreshed metadata and recover from missing topics', async () => {
  const client = { metadataSnapshot: undefined };
  let lookups = 0;
  let response = metadata(1);
  let failure;
  const streams = sinkRuntime(client, async () => {
    lookups += 1;
    if (failure !== undefined) {
      throw failure;
    }
    client.metadataSnapshot = response;
    return response.topics[0]?.partitions ?? [];
  });
  assert.equal(await streams.forTopic('orders'), 1);
  assert.equal(await streams.forTopic('orders'), 1);
  assert.equal(lookups, 1);

  client.metadataSnapshot = metadata(3);
  assert.equal(await streams.forTopic('orders'), 3);
  assert.equal(lookups, 1);

  client.metadataSnapshot = metadata(3, 0, 5);
  failure = new Error('metadata unavailable');
  await assert.rejects(streams.forTopic('orders'), failure);
  failure = undefined;
  response = metadata(4);
  assert.equal(await streams.forTopic('orders'), 4);

  client.metadataSnapshot = { topics: [] };
  response = { topics: [] };
  await assert.rejects(streams.forTopic('orders'), /has no partitions/u);
  assert.equal(lookups, 4);
});

test('Streams uses newer metadata when a partition lookup finishes after a refresh', async () => {
  const client = { metadataSnapshot: undefined };
  const finishes = [];
  const streams = sinkRuntime(client, () => new Promise((resolve) => { finishes.push(resolve); }));
  const pending = streams.forTopic('orders');
  client.metadataSnapshot = metadata(2);
  const newer = streams.forTopic('orders');
  assert.equal(finishes.length, 1);
  finishes[0]([{ partitionIndex: 0, errorCode: 0 }]);
  assert.equal(await newer, 2);
  assert.equal(await pending, 2);
  assert.equal(await streams.forTopic('orders'), 2);
});
