import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaProtocolError } from '../dist/errors.js';
import { encodeProduceResponse } from '../dist/protocol/produce.js';

function partition(partitionIndex, leaderId = 1) {
  return { partitionIndex, leaderId, errorCode: 0, replicas: [leaderId], inSyncReplicas: [leaderId] };
}

test('buffered sends check only the partitions they update', async (t) => {
  const partitions = Array.from({ length: 512 }, (_, index) => partition(index));
  const topic = { name: 'events', errorCode: 0, partitions };
  const client = new KafkaClient({ brokers: ['localhost:9092'], lingerMs: 60_000, batchSizeBytes: 1_000 });
  t.after(() => client.disconnect());
  client.metadataValue = { brokers: [{ nodeId: 1, host: 'localhost', port: 9092 }], topics: [topic] };
  client.topicMetadata = async () => topic;
  client.connectForDeliveryDeadline = async () => {};
  const batches = [];
  client.sendImmediately = async ({ messages }) => {
    batches.push(messages);
    return [...new Set(messages.map(({ partition: index }) => index))].map((index) => ({
      topic: 'events', partition: index, baseOffset: 10n,
    }));
  };

  const sends = [client.send({ topic: 'events', messages: [{ partition: 0, value: 'a' }] })];
  await new Promise((resolve) => setImmediate(resolve));
  const queued = client.pendingBufferedProduceBatch.estimatedBytesByPartition;
  const values = queued.values.bind(queued);
  let scans = 0;
  queued.values = () => { scans += 1; return values(); };
  for (let index = 1; index < partitions.length; index += 1) {
    sends.push(client.send({ topic: 'events', messages: [{ partition: index, value: 'a' }] }));
  }
  sends.push(client.send({ topic: 'events', messages: [{ partition: 0, value: Buffer.alloc(1_000) }] }));
  const results = Promise.allSettled(sends);
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(scans, 0);
  assert.equal(batches.length, 1);
  assert.equal(batches[0].length, partitions.length + 1);
  const settled = await results;
  assert.ok(settled.every(({ status }) => status === 'fulfilled'));
  assert.equal(settled.at(-1).value[0].baseOffset, 11n);
});

test('produce planning indexes unordered metadata and refreshes for replacement snapshots', (t) => {
  const client = new KafkaClient({ brokers: ['localhost:9092'] });
  t.after(() => client.disconnect());
  let reads = 0;
  const partitions = Array.from({ length: 512 }, (_, index) => {
    const entry = partition(index);
    Object.defineProperty(entry, 'partitionIndex', { get() { reads += 1; return index; } });
    return entry;
  }).reverse();
  const topic = { name: 'events', errorCode: 0, partitions };
  const metadata = { brokers: [{ nodeId: 1, host: 'localhost', port: 9092 }], topics: [topic] };
  const pending = new Map(Array.from({ length: partitions.length }, (_, index) => [index, [{ value: 'a' }]]));
  const plan = client.planProduceRequests({ topic: 'events' }, topic, metadata, pending);
  assert.equal(plan.requestsByBroker.get(1).partitions.length, partitions.length);
  assert.ok(reads < partitions.length * 5, `expected linear metadata reads, got ${reads}`);

  const updated = [partition(0, 2)];
  assert.equal(client.partitionMetadata(updated, 0).leaderId, 2);
  assert.equal(client.partitionMetadata(updated, 1), undefined);
});

test('produce responses retain requested partition order and report missing partitions', (t) => {
  const client = new KafkaClient({ brokers: ['localhost:9092'] });
  t.after(() => client.disconnect());
  const topic = { name: 'events', errorCode: 0, partitions: [partition(0), partition(1)] };
  const response = (partitionIndex, baseOffset) => ({
    partitionIndex, baseOffset, errorCode: 0, logAppendTimeMs: -1n, logStartOffset: 0n,
    recordErrors: [], errorMessage: null,
  });
  const body = encodeProduceResponse(9, {
    throttleTimeMs: 0,
    topics: [{ name: 'events', partitions: [response(1, 20n), response(0, 10n)] }],
  });
  assert.deepEqual(client.decodeProducePartitionResults('events', topic, [{ partition: 0 }, { partition: 1 }], 9, body), [
    { partition: 0, errorCode: 0, baseOffset: 10n },
    { partition: 1, errorCode: 0, baseOffset: 20n },
  ]);
  assert.throws(() => client.decodeProducePartitionResults('events', topic, [{ partition: 0 }, { partition: 2 }], 9, body),
    KafkaProtocolError);
  const duplicate = encodeProduceResponse(9, {
    throttleTimeMs: 0,
    topics: [{ name: 'events', partitions: [response(0, 10n), response(0, 99n)] }],
  });
  assert.throws(() => client.decodeProducePartitionResults('events', topic, [{ partition: 0 }], 9, duplicate),
    KafkaProtocolError);
});

test('a missing buffered produce result preserves earlier acknowledgements and allows recovery', async (t) => {
  const client = new KafkaClient({ brokers: ['localhost:9092'], lingerMs: 60_000, idempotent: false });
  t.after(() => client.disconnect());
  const topic = { name: 'events', errorCode: 0, partitions: [partition(0), partition(1)] };
  client.topicMetadata = async () => topic;
  client.connectForDeliveryDeadline = async () => {};
  const produced = t.mock.method(client, 'sendImmediately', async () => [
    { topic: 'events', partition: 0, baseOffset: 10n },
  ]);

  const first = client.send({ topic: 'events', messages: [{ partition: 0, value: 'a' }] });
  const second = client.send({ topic: 'events', messages: [{ partition: 1, value: 'b' }] });
  const pending = Promise.allSettled([first, second]);
  await new Promise((resolve) => setImmediate(resolve));
  const flushed = client.flush();
  const results = await Promise.allSettled([flushed, pending]);
  assert.equal(results[0].status, 'rejected');
  assert.match(results[0].reason.message, /omitted events partition 1/u);
  assert.equal(results[1].value[0].status, 'fulfilled');
  assert.equal(results[1].value[0].value[0].baseOffset, 10n);
  assert.equal(results[1].value[1].status, 'rejected');
  assert.match(results[1].value[1].reason.message, /omitted events partition 1/u);

  produced.mock.mockImplementation(async () => [{ topic: 'events', partition: 1, baseOffset: 20n }]);
  const next = client.send({ topic: 'events', messages: [{ partition: 1, value: 'c' }] });
  await new Promise((resolve) => setImmediate(resolve));
  await client.flush();
  assert.equal((await next)[0].baseOffset, 20n);
});
