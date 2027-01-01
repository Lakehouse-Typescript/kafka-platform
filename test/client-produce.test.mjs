import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaBrokerConnectionError } from '../dist/client/kafka-client-shared.js';
import { KafkaBrokerError, KafkaDeliveryTimeoutError, KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import { decodeProduceRequest, encodeProduceResponse } from '../dist/protocol/produce.js';
import { decodeRecordSetWithPosition } from '../dist/protocol/record-batch.js';
import { negotiateApiVersion } from '../dist/protocol/api-versions.js';
import { encodeFindCoordinatorResponseV1 } from '../dist/protocol/consumer.js';
import {
  decodeAddPartitionsToTxnRequest,
  decodeAddOffsetsToTxnRequest,
  decodeEndTxnRequest,
  decodeTxnOffsetCommitRequest,
  encodeAddPartitionsToTxnResponse,
  encodeAddOffsetsToTxnResponse,
  encodeEndTxnResponse,
  encodeTxnOffsetCommitResult,
} from '../dist/protocol/transaction.js';
import { decodeInitProducerIdRequest, encodeInitProducerIdResponse } from '../dist/protocol/producer-id.js';
import { brokerNotAvailable, notController, requestTimedOut } from '../dist/protocol/error-codes.js';

const brokers = [
  { nodeId: 1, host: 'broker-a', port: 9092 },
  { nodeId: 2, host: 'broker-b', port: 9093 },
];

const partition = (partitionIndex, leaderId = 1, errorCode = 0) => ({
  errorCode,
  partitionIndex,
  leaderId,
  replicas: [leaderId],
  inSyncReplicas: [leaderId],
});

function routeVersionedBrokerRequestsToMock(client) {
  client.requestBrokerWithVersion = async (broker, apiKey, versions, bodyForVersion, options) => {
    const apiVersion = negotiateApiVersion(client.apiVersionList, apiKey, versions);
    const body = await bodyForVersion(apiVersion);
    const response = await client.requestBroker(
      broker,
      apiKey,
      { minimum: apiVersion, maximum: apiVersion },
      body,
      options,
    );
    return { response, apiVersion };
  };
}

function connectedClient(partitions = [partition(0), partition(1), partition(2)], options = {}) {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], ...options });
  client.connection = { connected: true, close() { this.connected = false; } };
  client.state = 'connected';
  client.apiVersionList = [
    { apiKey: 0, minVersion: 3, maxVersion: 13 },
    { apiKey: 22, minVersion: 0, maxVersion: 6 },
  ];
  client.metadataValue = {
    brokers,
    topics: [{ errorCode: 0, name: 'events', partitions }],
  };
  client.topicMetadata = async () => client.metadataValue.topics[0];
  const requests = [];
  client.requestBootstrapBroker = async (apiKey, versions) => {
    assert.equal(apiKey, 22);
    assert.deepEqual(versions, { minimum: 6, maximum: 6 });
    return { body: encodeInitProducerIdResponse(6, {
      throttleTimeMs: 0,
      errorCode: 0,
      producerId: 7n,
      producerEpoch: 0,
      ongoingTxnProducerId: -1n,
      ongoingTxnProducerEpoch: -1,
    }) };
  };
  client.requestToBrokerWithVersion = async (broker, apiKey, versions, bodyForVersion, expectResponse = true) => {
    assert.equal(apiKey, 0);
    assert.deepEqual(versions, { minimum: 3, maximum: 13 });
    const apiVersion = 9;
    const request = decodeProduceRequest(apiVersion, bodyForVersion(apiVersion));
    requests.push({ broker, request, expectResponse });
    if (!expectResponse) {return { apiVersion, response: undefined };}
    return {
      apiVersion,
      response: {
        body: encodeProduceResponse(apiVersion, {
          throttleTimeMs: 0,
          topics: request.topics.map((topic) => ({
            name: topic.name,
            partitions: topic.partitions.map(({ partitionIndex }) => ({
              partitionIndex,
              errorCode: 0,
              baseOffset: BigInt(100 + partitionIndex),
              logAppendTimeMs: -1n,
              logStartOffset: 0n,
              recordErrors: [],
              errorMessage: null,
            })),
          })),
        }),
      },
    };
  };
  return { client, requests };
}

function distributedClient(count) {
  const partitions = Array.from({ length: count }, (_, index) => partition(index, index + 1));
  const result = connectedClient(partitions, { lingerMs: 0 });
  result.client.metadataValue.brokers = partitions.map(({ leaderId }) => ({
    nodeId: leaderId, host: `broker-${leaderId}`, port: 9092,
  }));
  return { ...result, partitions };
}

function transactionalOffsetClient({
  addOffsetsError = 0,
  coordinatorError = 0,
  commitError = 0,
  metadataError = 0,
  metadataTopicId = 'AQEBAQEBAQEBAQEBAQEBAQ',
  transactionV2 = false,
  enable2Pc = false,
  deliveryTimeoutMs = 80,
} = {}) {
  const client = new KafkaClient({
    brokers: ['broker-a:9092'], transactionalId: 'transaction-a', deliveryTimeoutMs, enable2Pc,
  });
  client.connection = { connected: true, close() { this.connected = false; } };
  client.state = 'connected';
  client.apiVersionList = [
    { apiKey: 25, minVersion: 0, maxVersion: 4 },
    { apiKey: 28, minVersion: 0, maxVersion: 6 },
  ];
  client.producerId = 7n;
  client.producerEpoch = 2;
  if (transactionV2) {
    client.finalizedFeatures = [{ name: 'transaction.version', maxVersionLevel: 2 }];
    client.transactionV2Enabled = true;
    client.transactionV2ForCurrentTransaction = true;
  }
  client.ensureProducerIdentity = async () => {};
  client.transactionCoordinator = brokers[0];
  client.fetchMetadata = async (names) => ({
    brokers,
    topics: names.map((name) => ({
      name,
      errorCode: metadataError,
      topicId: metadataTopicId,
      partitions: [],
    })),
  });
  const requests = [];
  client.requestBroker = async (target, apiKey, versions, body) => {
    const apiVersion = versions.maximum;
    requests.push({ target, apiKey, apiVersion, body });
    if (apiKey === 25) {
      const request = decodeAddOffsetsToTxnRequest(apiVersion, body);
      assert.equal(request.transactionalId, 'transaction-a');
      assert.equal(request.producerId, 7n);
      assert.equal(request.producerEpoch, 2);
      return { body: encodeAddOffsetsToTxnResponse(apiVersion, addOffsetsError) };
    }
    assert.equal(apiKey, 28);
    const request = decodeTxnOffsetCommitRequest(apiVersion, body);
    assert.equal(request.transactionalId, 'transaction-a');
    assert.equal(request.producerId, 7n);
    assert.equal(request.producerEpoch, 2);
    const topics = request.topics.map((topic) => ({
      ...('topicId' in topic ? { topicId: topic.topicId } : { name: topic.name }),
      partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: commitError })),
    }));
    return { body: encodeTxnOffsetCommitResult(apiVersion, topics) };
  };
  client.requestBootstrapBroker = async (apiKey) => {
    assert.equal(apiKey, 10);
    return { body: encodeFindCoordinatorResponseV1(coordinatorError, brokers[0]) };
  };
  routeVersionedBrokerRequestsToMock(client);
  client.beginTransaction();
  return { client, requests };
}

test('preparing a transaction drains offsets already submitted', async (t) => {
  const { client, requests } = transactionalOffsetClient({ enable2Pc: true, deliveryTimeoutMs: 5_000 });
  t.after(() => client.disconnect());
  let release;
  client.idempotentSendTail = new Promise((resolve) => { release = resolve; });
  const offsets = client.sendOffsetsToTransaction('group-a', [{ topic: 'events', partition: 0, offset: 1n }]);
  const prepared = client.prepareTransaction();
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'late' }] }), /being prepared/u);
  const settled = Promise.allSettled([offsets, prepared]);
  release();
  const results = await settled;
  assert.deepEqual(results.map((result) => result.status), ['fulfilled', 'fulfilled']);
  assert.deepEqual(requests.map(({ apiKey }) => apiKey), [25, 28]);
  assert.equal(client.transactionPrepared, true);
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'late' }] }), /prepared Kafka transaction/u);
});

test('client send chooses explicit, keyed, and round-robin partitions and routes leaders', async (t) => {
  const topicPartitions = [partition(0, 1), partition(1, 2), partition(2, 1), partition(3, 2)];
  const { client, requests } = connectedClient(topicPartitions);
  t.after(() => client.disconnect());

  const explicit = await client.send({ topic: 'events', messages: [{ partition: 3, value: 'explicit' }] });
  const keyed = await client.send({ topic: 'events', messages: [{ key: 'customer-1', value: 'keyed' }] });
  const roundRobinA = await client.send({ topic: 'events', messages: [{ value: 'round-robin-a' }] });
  const roundRobinB = await client.send({ topic: 'events', messages: [{ value: 'round-robin-b' }] });

  const sentPartitions = requests.map(({ broker, request }) => ({
    broker: broker.nodeId,
    partition: request.topics[0].partitions[0].partitionIndex,
  }));
  assert.deepEqual(sentPartitions.map(({ partition: index }) => index), [3, sentPartitions[1].partition, 0, 1]);
  assert.equal(sentPartitions[0].broker, 2);
  assert.equal(sentPartitions[1].broker,
    topicPartitions.find(({ partitionIndex }) => partitionIndex === sentPartitions[1].partition)?.leaderId);
  assert.deepEqual(sentPartitions.slice(2), [{ broker: 1, partition: 0 }, { broker: 2, partition: 1 }]);
  assert.ok(sentPartitions[1].partition >= 0 && sentPartitions[1].partition <= 3);
  assert.deepEqual(explicit.map(({ partition: index, baseOffset }) => [index, baseOffset]), [[3, 103n]]);
  assert.equal(keyed[0]?.partition, sentPartitions[1].partition);
  assert.deepEqual(roundRobinA.map(({ partition: index }) => index), [0]);
  assert.deepEqual(roundRobinB.map(({ partition: index }) => index), [1]);
});

test('producers refresh stale metadata before routing an explicit new partition', async (t) => {
  for (const idempotent of [false, true]) {
    for (const lingerMs of [0, 5]) {
      const { client, requests } = connectedClient([partition(0)], { idempotent, lingerMs });
      t.after(() => client.disconnect());
      delete client.topicMetadata;
      let refreshes = 0;
      client.fetchMetadata = async (topics, timeoutMs) => {
        assert.deepEqual(topics, ['events']);
        assert.ok(timeoutMs > 0);
        refreshes += 1;
        client.metadataValue = {
          brokers,
          topics: [{ errorCode: 0, name: 'events', partitions: [partition(0), partition(1)] }],
        };
        return client.metadataValue;
      };

      const result = await client.send({ topic: 'events', messages: [
        { partition: 0, value: 'existing' },
        { partition: 1, value: 'new' },
      ] });
      assert.deepEqual(result.map(({ partition: index }) => index), [0, 1]);
      assert.equal(refreshes, 1);
      assert.ok(requests.length > 0);
      await client.send({ topic: 'events', messages: [{ partition: 1, value: 'cached' }] });
      assert.equal(refreshes, 1);
    }
  }
});

test('producers reject an explicit partition still absent after refreshing metadata', async (t) => {
  const { client, requests } = connectedClient([partition(0)], { idempotent: false, lingerMs: 0 });
  t.after(() => client.disconnect());
  delete client.topicMetadata;
  let refreshes = 0;
  client.fetchMetadata = async () => {
    refreshes += 1;
    return client.metadataValue;
  };

  await assert.rejects(client.send({ topic: 'events', messages: [{ partition: 4, value: 'missing' }] }),
    (error) => error instanceof KafkaProtocolError && /has no partition 4/u.test(error.message));
  assert.equal(refreshes, 1);
  assert.equal(requests.length, 0);
  await assert.rejects(client.send({ topic: 'events', messages: [{ partition: -1, value: 'invalid' }] }),
    (error) => error instanceof KafkaProtocolError && /non-negative safe integer/u.test(error.message));
  assert.equal(refreshes, 1);
});

test('batch partition selection skips unavailable leaders and preserves routing across batches', (t) => {
  const partitions = [partition(0), partition(1, -1, 5), partition(2), partition(3, -1)];
  const { client } = connectedClient(partitions);
  t.after(() => client.disconnect());
  const messages = ['a', 'b', 'c', 'd', 'e'].map((value) => ({ value }));
  const groups = client.groupProduceMessagesByPartition({ topic: 'events', messages }, partitions);
  assert.deepEqual([...groups].map(([index, records]) => [index, records.map(({ value }) => value)]), [
    [0, ['a', 'c', 'e']],
    [2, ['b', 'd']],
  ]);
  const next = client.groupProduceMessagesByPartition({ topic: 'events', messages: [{ value: 'f' }] }, partitions);
  assert.deepEqual([...next.keys()], [2]);

  const select = client.createPartitionSelector(partitions, 'events');
  assert.throws(() => select({ partition: -1, value: 'bad' }), KafkaProtocolError);
  assert.throws(() => select({ partition: 4, value: 'bad' }), KafkaProtocolError);
  assert.throws(() => select({ partition: 1, value: 'bad' }), (error) =>
    error instanceof KafkaBrokerError && error.errorCode === 5);
  const unavailable = client.createPartitionSelector([partition(0, -1)], 'events');
  assert.throws(() => unavailable({ value: 'bad' }), KafkaBrokerError);

  const healthy = [partition(0), partition(1), partition(2)];
  const keyed = client.createPartitionSelector(healthy, 'events');
  assert.equal(keyed({ key: 'customer-1', value: 'a' }).partitionIndex,
    keyed({ key: Buffer.from('customer-1'), value: 'b' }).partitionIndex);

  const originalSelect = client.selectPartition.bind(client);
  let selections = 0;
  client.selectPartition = (...args) => {
    selections += 1;
    return originalSelect(...args);
  };
  const custom = client.groupProduceMessagesByPartition({ topic: 'events', messages }, healthy);
  assert.equal(selections, messages.length);
  assert.equal(custom.size, healthy.length);
});

test('produce waits for a requested leader to recover without delaying healthy partitions', async (t) => {
  const { client, requests } = connectedClient([partition(0), partition(1, -1, 5)], {
    idempotent: false, lingerMs: 0, requestTimeoutMs: 1_000, deliveryTimeoutMs: 2_000,
  });
  t.after(() => client.disconnect());
  let refreshes = 0;
  client.fetchMetadata = async () => {
    refreshes += 1;
    client.metadataValue.topics[0].partitions = [partition(0), partition(1)];
    return client.metadataValue;
  };
  await client.send({ topic: 'events', messages: [{ partition: 0, value: 'healthy' }] });
  assert.equal(refreshes, 0);
  await client.send({ topic: 'events', messages: [{ partition: 1, value: 'recovered' }] });
  assert.equal(refreshes, 1);
  assert.deepEqual(requests.map(({ request }) => request.topics[0].partitions[0].partitionIndex), [0, 1]);
});

test('produce retries leaderless keyed and unkeyed metadata until the deadline', async (t) => {
  for (const key of ['customer', undefined]) {
    const { client, requests } = connectedClient([partition(0, -1)], {
      idempotent: false, lingerMs: 0, requestTimeoutMs: 1_000, deliveryTimeoutMs: 2_000,
    });
    t.after(() => client.disconnect());
    let refreshes = 0;
    client.fetchMetadata = async () => {
      refreshes += 1;
      client.metadataValue.topics[0].partitions = [partition(0)];
      return client.metadataValue;
    };
    await client.send({ topic: 'events', messages: [{ key, value: 'recovered' }] });
    assert.equal(refreshes, 1);
    assert.equal(requests.length, 1);
  }
  const { client } = connectedClient([partition(0, -1, 5)], {
    idempotent: false, lingerMs: 0, requestTimeoutMs: 5, deliveryTimeoutMs: 100,
  });
  t.after(() => client.disconnect());
  client.fetchMetadata = async () => client.metadataValue;
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'unavailable' }] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 5);
});

test('producer routing reuses partition indexes until metadata changes', async (t) => {
  let reads = 0;
  const partitions = Array.from({ length: 256 }, (_, index) => {
    const entry = partition(index);
    Object.defineProperty(entry, 'partitionIndex', { get() { reads += 1; return index; } });
    Object.defineProperty(entry, 'leaderId', { get() { reads += 1; return 1; } });
    return entry;
  });
  const { client } = connectedClient(partitions, { idempotent: false, lingerMs: 0 });
  t.after(() => client.disconnect());
  const deadline = Date.now() + 10_000;
  const explicit = { topic: 'events', messages: [{ partition: 255, value: 'v' }] };
  const unkeyed = { topic: 'events', messages: [{ value: 'v' }] };
  await client.preparePartitionedProduce(explicit, deadline);
  await client.preparePartitionedProduce(unkeyed, deadline);
  reads = 0;
  assert.deepEqual([...(await client.preparePartitionedProduce(explicit, deadline)).recordsByPartition.keys()], [255]);
  await client.preparePartitionedProduce(unkeyed, deadline);
  assert.ok(reads < 20, `expected cached routing, got ${reads} metadata reads`);

  const replacement = [partition(1, 2), partition(0, -1, 5)];
  client.metadataValue = { brokers, topics: [{ name: 'events', errorCode: 0, partitions: replacement }] };
  const ordered = client.orderedPartitions(replacement);
  assert.deepEqual(replacement.map(({ partitionIndex }) => partitionIndex), [1, 0]);
  assert.deepEqual(ordered.map(({ partitionIndex }) => partitionIndex), [0, 1]);
  assert.equal(client.createPartitionSelector(ordered, 'events')({ value: 'v' }).leaderId, 2);
  assert.throws(() => client.createPartitionSelector(ordered, 'events')({ partition: 0, value: 'v' }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 5);
});

test('idempotent sends deliver to independent brokers concurrently within the limit', async (t) => {
  const { client, requests, partitions } = distributedClient(7);
  t.after(() => client.disconnect());
  client.producerId = 7n;
  client.producerEpoch = 0;
  const request = client.requestToBrokerWithVersion;
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  client.requestToBrokerWithVersion = async (...args) => {
    const response = await request(...args);
    await gate;
    return response;
  };
  const messages = partitions.map(({ partitionIndex }) => ({ partition: partitionIndex, value: 'v' }));
  const sending = client.send({ topic: 'events', messages });
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(requests.length, 5);
    assert.equal(client.pendingIdempotentBatches.size, 5);
  } finally {
    release();
  }
  assert.deepEqual((await sending).map(({ partition: index }) => index), [0, 1, 2, 3, 4, 5, 6]);
  await client.send({ topic: 'events', messages });
  for (const { request: produced } of requests.slice(7)) {
    const entry = produced.topics[0].partitions[0];
    assert.equal(decodeRecordSetWithPosition(entry.recordSet).batches[0].baseSequence, 1);
  }
  assert.equal(client.pendingIdempotentBatches.size, 0);
});

test('idempotent sends keep one partition in flight per broker and preserve result order', async (t) => {
  const partitions = [partition(0, 1), partition(1, 1), partition(2, 2), partition(3, 2)];
  const { client, requests } = connectedClient(partitions, { lingerMs: 0 });
  t.after(() => client.disconnect());
  client.producerId = 7n;
  client.producerEpoch = 0;
  const request = client.requestToBrokerWithVersion;
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  client.requestToBrokerWithVersion = async (...args) => {
    const response = await request(...args);
    await gate;
    return response;
  };
  const sending = client.send({
    topic: 'events',
    messages: partitions.map(({ partitionIndex }) => ({ partition: partitionIndex, value: 'v' })),
  });
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(requests.map(({ broker }) => broker.nodeId), [1, 2]);
    assert.equal(client.pendingIdempotentBatches.size, 2);
  } finally {
    release();
  }
  assert.deepEqual((await sending).map(({ partition: index }) => index), [0, 1, 2, 3]);
  assert.deepEqual(requests.map(({ broker }) => broker.nodeId), [1, 2, 1, 2]);
});

test('idempotent delivery waits for in-flight partitions before resetting on failure', async (t) => {
  const { client, requests, partitions } = distributedClient(6);
  t.after(() => client.disconnect());
  client.producerId = 7n;
  client.producerEpoch = 0;
  const request = client.requestToBrokerWithVersion;
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  client.requestToBrokerWithVersion = async (...args) => {
    const partitionIndex = decodeProduceRequest(9, args[3](9)).topics[0].partitions[0].partitionIndex;
    const result = await request(...args);
    if (partitionIndex === 0) {
      return {
        ...result,
        response: { body: encodeProduceResponse(9, {
          throttleTimeMs: 0,
          topics: [{ name: 'events', partitions: [{
            partitionIndex, errorCode: 90, baseOffset: -1n, logAppendTimeMs: -1n,
            logStartOffset: 0n, recordErrors: [], errorMessage: null,
          }] }],
        }) },
      };
    }
    if (partitionIndex === 1) {
      await gate;
    }
    return result;
  };
  const sending = client.send({
    topic: 'events',
    messages: partitions.map(({ partitionIndex }) => ({ partition: partitionIndex, value: 'v' })),
  });
  const outcome = sending.then(() => undefined, (error) => error);
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(requests.length, 5);
    assert.equal(client.producerId, 7n);
    assert.equal(client.pendingIdempotentBatches.has('["events",1]'), true);
  } finally {
    release();
  }
  const error = await outcome;
  assert.ok(error instanceof KafkaBrokerError && error.errorCode === 90);
  assert.equal(requests.length, 5);
  assert.equal(client.producerId, undefined);
  assert.equal(client.producerSequences.size, 0);
  assert.equal(client.pendingIdempotentBatches.size, 0);
});

test('idempotent delivery retries only the failed partition with the same sequence', async (t) => {
  const partitions = [partition(0, 1), partition(1, 2)];
  const { client } = connectedClient(partitions, { lingerMs: 0 });
  t.after(() => client.disconnect());
  client.producerId = 7n;
  client.producerEpoch = 0;
  client.fetchMetadata = async () => client.metadataValue;
  const request = client.requestToBrokerWithVersion;
  const attempts = new Map();
  const batches = new Map();
  client.requestToBrokerWithVersion = async (...args) => {
    const entry = decodeProduceRequest(9, args[3](9)).topics[0].partitions[0];
    const count = (attempts.get(entry.partitionIndex) ?? 0) + 1;
    attempts.set(entry.partitionIndex, count);
    const previous = batches.get(entry.partitionIndex);
    if (previous) {
      assert.deepEqual(entry.recordSet, previous);
    } else {
      batches.set(entry.partitionIndex, entry.recordSet);
    }
    if (entry.partitionIndex === 0 && count === 1) {
      throw new KafkaTransportError('Temporary connection failure');
    }
    return request(...args);
  };
  const result = await client.send({
    topic: 'events',
    messages: partitions.map(({ partitionIndex }) => ({ partition: partitionIndex, value: 'v' })),
  });
  assert.deepEqual(result.map(({ partition: index }) => index), [0, 1]);
  assert.deepEqual([...attempts], [[0, 2], [1, 1]]);
  assert.equal(client.producerSequences.get('["events",0]'), 1);
  assert.equal(client.producerSequences.get('["events",1]'), 1);
});

test('transactional sends keep partition delivery sequential', async (t) => {
  const partitions = [partition(0), partition(1)];
  const { client, requests } = connectedClient(partitions, { lingerMs: 0 });
  t.after(() => client.disconnect());
  client.transactionalId = 'transaction-a';
  client.transactionActive = true;
  client.transactionV2ForCurrentTransaction = true;
  client.finalizedFeatures = [{ name: 'transaction.version', maxVersionLevel: 2 }];
  client.producerId = 7n;
  client.producerEpoch = 0;
  client.addTransactionalPartition = async () => undefined;
  const request = client.requestToBrokerWithVersion;
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  client.requestToBrokerWithVersion = async (...args) => {
    const response = await request(...args);
    await gate;
    return response;
  };
  const sending = client.send({
    topic: 'events',
    messages: partitions.map(({ partitionIndex }) => ({ partition: partitionIndex, value: 'v' })),
  });
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(requests.length, 1);
  } finally {
    release();
  }
  assert.deepEqual((await sending).map(({ partition: index }) => index), [0, 1]);
});

test('client refreshes metadata until a newly created topic is visible', async (t) => {
  const { client, requests } = connectedClient([partition(0)], { requestTimeoutMs: 500 });
  delete client.topicMetadata;
  client.metadataValue = { brokers, topics: [] };
  let refreshes = 0;
  client.fetchMetadata = async (topics) => {
    assert.deepEqual(topics, ['events']);
    refreshes += 1;
    const errorCode = refreshes < 3 ? 3 : 0;
    client.metadataValue = {
      brokers,
      topics: [{ errorCode, name: 'events', partitions: errorCode === 0 ? [partition(0)] : [] }],
    };
    return client.metadataValue;
  };
  t.after(() => client.disconnect());

  const result = await client.send({ topic: 'events', messages: [{ value: 'visible' }] });

  assert.equal(refreshes, 3);
  assert.deepEqual(result.map(({ partition: index, baseOffset }) => [index, baseOffset]), [[0, 100n]]);
  assert.equal(requests.length, 1);
});

test('client retries NETWORK_EXCEPTION responses for Produce', async (t) => {
  const { client } = connectedClient([partition(0)], { requestTimeoutMs: 1_000 });
  t.after(() => client.disconnect());
  client.fetchMetadata = async () => client.metadataValue;
  let attempts = 0;
  client.requestToBrokerWithVersion = async (broker, apiKey, versions, bodyForVersion) => {
    assert.equal(broker.nodeId, 1);
    assert.equal(apiKey, 0);
    assert.deepEqual(versions, { minimum: 3, maximum: 13 });
    const request = decodeProduceRequest(9, bodyForVersion(9));
    attempts += 1;
    return {
      apiVersion: 9,
      response: {
        body: encodeProduceResponse(9, {
          throttleTimeMs: 0,
          topics: request.topics.map((topic) => ({
            name: topic.name,
            partitions: topic.partitions.map(({ partitionIndex }) => ({
              partitionIndex,
              errorCode: attempts === 1 ? 13 : 0,
              baseOffset: attempts === 1 ? -1n : 42n,
              logAppendTimeMs: -1n,
              logStartOffset: 0n,
              recordErrors: [],
              errorMessage: null,
            })),
          })),
        }),
      },
    };
  };

  const result = await client.send({ topic: 'events', messages: [{ value: 'retry' }] });

  assert.equal(attempts, 2);
  assert.deepEqual(result.map(({ partition: index, baseOffset }) => [index, baseOffset]), [[0, 42n]]);
});

test('non-idempotent Produce retries CONCURRENT_TRANSACTIONS', async (t) => {
  const { client } = connectedClient([partition(0)], { deliveryTimeoutMs: 1_000, idempotent: false });
  t.after(() => client.disconnect());
  client.fetchMetadata = async () => client.metadataValue;
  let attempts = 0;
  client.requestToBrokerWithVersion = async (_broker, _apiKey, _versions, bodyForVersion) => {
    const request = decodeProduceRequest(9, bodyForVersion(9));
    attempts += 1;
    return {
      apiVersion: 9,
      response: {
        body: encodeProduceResponse(9, {
          throttleTimeMs: 0,
          topics: request.topics.map((topic) => ({
            name: topic.name,
            partitions: topic.partitions.map(({ partitionIndex }) => ({
              partitionIndex,
              errorCode: attempts === 1 ? 51 : 0,
              baseOffset: attempts === 1 ? -1n : 42n,
              logAppendTimeMs: -1n,
              logStartOffset: 0n,
              recordErrors: [],
              errorMessage: null,
            })),
          })),
        }),
      },
    };
  };

  const result = await client.send({ topic: 'events', messages: [{ value: 'retry-concurrent-transaction' }] });

  assert.equal(attempts, 2);
  assert.deepEqual(result, [{ topic: 'events', partition: 0, baseOffset: 42n }]);
});

test('non-idempotent Produce retries until deliveryTimeoutMs, bounded by request timeouts', async (t) => {
  const { client } = connectedClient([partition(0)], {
    requestTimeoutMs: 50,
    deliveryTimeoutMs: 1_000,
    idempotent: false,
  });
  t.after(() => client.disconnect());
  client.fetchMetadata = async (_topics, requestTimeoutMs) => {
    assert.ok(requestTimeoutMs > 0 && requestTimeoutMs <= 50);
    return client.metadataValue;
  };
  let attempts = 0;
  client.requestToBrokerWithVersion = async (_broker, _apiKey, _versions, bodyForVersion,
    _expectResponse, requestOptions) => {
    assert.ok(requestOptions.timeoutMs > 0 && requestOptions.timeoutMs <= 50);
    assert.ok(requestOptions.connectionTimeoutMs > 0 && requestOptions.connectionTimeoutMs <= 1_000);
    const request = decodeProduceRequest(9, bodyForVersion(9));
    attempts += 1;
    return {
      apiVersion: 9,
      response: {
        body: encodeProduceResponse(9, {
          throttleTimeMs: 0,
          topics: request.topics.map((topic) => ({
            name: topic.name,
            partitions: topic.partitions.map(({ partitionIndex }) => ({
              partitionIndex,
              errorCode: 13,
              baseOffset: -1n,
              logAppendTimeMs: -1n,
              logStartOffset: 0n,
              recordErrors: [],
              errorMessage: null,
            })),
          })),
        }),
      },
    };
  };

  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'retry-until-deadline' }] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 13 ||
      error instanceof KafkaTransportError && error.message === 'Kafka Produce delivery deadline expired');

  assert.ok(attempts >= 3, `expected retries through deliveryTimeoutMs, got ${attempts} attempts`);
});

test('Produce retries bootstrap transport failures within deliveryTimeoutMs', async (t) => {
  const { client } = connectedClient([partition(0)], { deliveryTimeoutMs: 1_000, lingerMs: 0 });
  t.after(() => client.disconnect());
  let connectionAttempts = 0;
  client.connectInternal = async () => {
    connectionAttempts += 1;
    if (connectionAttempts < 3) {
      throw new AggregateError([new KafkaTransportError('Kafka broker is temporarily unavailable')],
        'Unable to connect to any Kafka bootstrap broker');
    }
    return undefined;
  };

  const result = await client.send({ topic: 'events', messages: [{ value: 'recovered-bootstrap' }] });

  assert.equal(connectionAttempts, 3);
  assert.deepEqual(result, [{ topic: 'events', partition: 0, baseOffset: 100n }]);
});

test('Produce stops retrying bootstrap transport failures at deliveryTimeoutMs', async (t) => {
  const { client } = connectedClient([partition(0)], { deliveryTimeoutMs: 200, lingerMs: 0 });
  t.after(() => client.disconnect());
  let connectionAttempts = 0;
  client.connectInternal = async () => {
    connectionAttempts += 1;
    throw new AggregateError([new KafkaTransportError('Kafka broker is temporarily unavailable')],
      'Unable to connect to any Kafka bootstrap broker');
  };

  await assert.rejects(
    client.send({ topic: 'events', messages: [{ value: 'deadline-bootstrap' }] }),
    AggregateError,
  );

  assert.ok(connectionAttempts > 1);
});

test('Produce bounds a stalled bootstrap connection by deliveryTimeoutMs', async (t) => {
  const sockets = new Set();
  const broker = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
    socket.on('error', () => undefined);
  });
  await new Promise((resolve, reject) => {
    broker.once('error', reject);
    broker.listen(0, '127.0.0.1', resolve);
  });
  const address = broker.address();
  assert.ok(address && typeof address !== 'string');
  const client = new KafkaClient({
    brokers: [`127.0.0.1:${address.port}`],
    connectionTimeoutMs: 5_000,
    requestTimeoutMs: 5_000,
    deliveryTimeoutMs: 200,
    lingerMs: 0,
  });
  t.after(async () => {
    client.disconnect();
    for (const socket of sockets) {
      socket.destroy();
    }
    await new Promise((resolve, reject) => broker.close((cause) => cause ? reject(cause) : resolve()));
  });
  const startedAt = Date.now();

  await assert.rejects(
    client.send({ topic: 'events', messages: [{ value: 'stalled-bootstrap' }] }),
    (cause) => cause instanceof KafkaTransportError &&
      cause.message === 'Kafka Produce delivery deadline expired' ||
      cause instanceof AggregateError && cause.errors.length > 0 &&
        cause.errors.every((error) => error instanceof KafkaTransportError),
  );

  assert.ok(Date.now() - startedAt < 1_000);
});

test('client coalesces lingered sends and preserves per-call offsets', async (t) => {
  const { client, requests } = connectedClient([partition(0)], { lingerMs: 1_000 });
  t.after(() => client.disconnect());

  const firstValue = Buffer.from('first');
  const first = client.send({ topic: 'events', messages: [{ value: firstValue }, { value: 'second' }] });
  const second = client.send({ topic: 'events', messages: [{ value: 'third' }] });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(requests.length, 0);
  firstValue.fill(0x78);

  await client.flush();
  const [firstMetadata, secondMetadata] = await Promise.all([first, second]);
  assert.equal(requests.length, 1);
  const recordSet = requests[0]?.request.topics[0]?.partitions[0]?.recordSet;
  assert.ok(recordSet);
  const values = decodeRecordSetWithPosition(recordSet).records.map(({ value }) =>
    Buffer.from(value ?? []).toString());
  assert.deepEqual(values, ['first', 'second', 'third']);
  assert.deepEqual(firstMetadata, [{ topic: 'events', partition: 0, baseOffset: 100n }]);
  assert.deepEqual(secondMetadata, [{ topic: 'events', partition: 0, baseOffset: 102n }]);
});

test('buffered sends with different acknowledgement settings use separate batches', async (t) => {
  const { client, requests } = connectedClient([partition(0)], { idempotent: false, lingerMs: 60_000 });
  t.after(() => client.disconnect());
  const sends = [
    client.send({ topic: 'events', acks: 1, timeoutMs: 100, messages: [{ value: 'first' }] }),
    client.send({ topic: 'events', acks: 0, timeoutMs: 100, messages: [{ value: 'second' }] }),
    client.send({ topic: 'events', acks: 1, timeoutMs: 200, messages: [{ value: 'third' }] }),
  ];
  await client.flush();
  const results = await Promise.all(sends);
  assert.deepEqual(requests.map(({ request, expectResponse }) => [request.acks, request.timeoutMs, expectResponse]),
    [[1, 100, true], [0, 100, false], [1, 200, true]]);
  assert.deepEqual(results.map(([metadata]) => metadata.baseOffset), [100n, null, 100n]);
});

test('buffered sends preserve per-call offsets when topics and partitions change', async (t) => {
  const { client, requests } = connectedClient([partition(0), partition(1)], { idempotent: false, lingerMs: 60_000 });
  t.after(() => client.disconnect());
  client.metadataValue.topics.push({ ...client.metadataValue.topics[0], name: 'audit' });
  client.topicMetadata = async (name) => client.metadataValue.topics.find((topic) => topic.name === name);
  const sends = [
    client.send({ topic: 'events', messages: [
      { partition: 1, value: 'a' }, { partition: 0, value: 'b' }, { partition: 1, value: 'c' },
    ] }),
    client.send({ topic: 'events', messages: [{ partition: 0, value: 'd' }, { partition: 1, value: 'e' }] }),
    client.send({ topic: 'audit', messages: [{ partition: 0, value: 'f' }] }),
    client.send({ topic: 'events', messages: [{ partition: 1, value: 'g' }] }),
  ];
  await client.flush();
  const results = await Promise.all(sends);
  assert.deepEqual(requests.map(({ request }) => request.topics[0].name), ['events', 'audit']);
  assert.deepEqual(results.map((entries) => entries.map(({ partition, baseOffset }) => [partition, baseOffset])), [
    [[1, 101n], [0, 100n]], [[0, 101n], [1, 103n]], [[0, 100n]], [[1, 104n]],
  ]);
});

test('sends keep topic order while an earlier connection is delayed', async (t) => {
  for (const lingerMs of [0, 60_000]) {
    const { client, requests } = connectedClient([partition(0)], { idempotent: false, lingerMs });
    t.after(() => client.disconnect());
    let release;
    const firstConnection = new Promise((resolve) => {release = resolve;});
    let connections = 0;
    client.connectForDeliveryDeadline = async () => {
      if (++connections === 1) {await firstConnection;}
    };
    const first = client.send({ topic: 'events', messages: [{ key: 'key', value: 'first' }] });
    const second = client.send({ topic: 'events', messages: [{ key: 'key', value: 'second' }] });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(connections, 1);
    release();
    if (lingerMs > 0) {await client.flush();}
    await Promise.all([first, second]);
    const values = requests.flatMap(({ request }) => request.topics[0].partitions.flatMap(({ recordSet }) =>
      decodeRecordSetWithPosition(recordSet).records.map(({ value }) => Buffer.from(value).toString())));
    assert.deepEqual(values, ['first', 'second']);
  }
});

test('client flushes a full per-partition producer batch before the linger timer', async (t) => {
  const { client, requests } = connectedClient([partition(0)], {
    batchSizeBytes: 890,
    lingerMs: 1_000,
  });
  t.after(() => client.disconnect());

  const value = Buffer.alloc(400, 0x61);
  const first = client.send({ topic: 'events', messages: [{ value }] });
  const second = client.send({ topic: 'events', messages: [{ value }] });
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(requests.length, 1);
  const records = decodeRecordSetWithPosition(requests[0]?.request.topics[0]?.partitions[0]?.recordSet ??
    new Uint8Array()).records;
  assert.equal(records.length, 2);
  const [firstMetadata, secondMetadata] = await Promise.all([first, second]);
  assert.equal(firstMetadata[0]?.baseOffset, 100n);
  assert.equal(secondMetadata[0]?.baseOffset, 101n);
});

test('client tracks producer batch thresholds separately for each partition', async (t) => {
  const { client, requests } = connectedClient([partition(0), partition(1)], {
    batchSizeBytes: 890,
    lingerMs: 1_000,
    idempotent: false,
  });
  t.after(() => client.disconnect());

  const value = Buffer.alloc(400, 0x61);
  const first = client.send({ topic: 'events', messages: [{ value, partition: 0 }] });
  const second = client.send({ topic: 'events', messages: [{ value, partition: 1 }] });
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(requests.length, 0);
  await client.flush();
  await Promise.all([first, second]);
  assert.equal(requests.length, 1);
  assert.equal(requests[0]?.request.topics[0]?.partitions.length, 2);
});

test('client defaults to Kafka 4 producer linger and allows immediate sends', async (t) => {
  const { client, requests } = connectedClient([partition(0)]);
  const immediateClient = new KafkaClient({ brokers: ['broker-a:9092'], lingerMs: 0 });
  t.after(() => client.disconnect());
  t.after(() => immediateClient.disconnect());

  assert.equal(client.lingerMs, 5);
  assert.equal(client.batchSizeBytes, 16_384);
  assert.equal(immediateClient.lingerMs, 0);
  const first = client.send({ topic: 'events', messages: [{ value: 'first' }] });
  const second = client.send({ topic: 'events', messages: [{ value: 'second' }] });
  await client.flush();
  const [firstMetadata, secondMetadata] = await Promise.all([first, second]);
  assert.equal(requests.length, 1);
  assert.equal(firstMetadata[0]?.baseOffset, 100n);
  assert.equal(secondMetadata[0]?.baseOffset, 101n);
});

test('client flush includes sends still resolving metadata', async (t) => {
  const { client, requests } = connectedClient([partition(0)], { lingerMs: 1_000 });
  t.after(() => client.disconnect());

  const pending = client.send({ topic: 'events', messages: [{ value: 'immediate-flush' }] });
  await client.flush();

  assert.equal(requests.length, 1);
  assert.equal((await pending)[0]?.baseOffset, 100n);
});

test('disconnect rejects buffered sends without producing them', async (t) => {
  const { client, requests } = connectedClient([partition(0)], { lingerMs: 60_000 });
  t.after(() => client.disconnect());

  const pending = [
    client.send({ topic: 'events', messages: [{ value: 'first' }] }),
    client.send({ topic: 'events', messages: [{ value: 'second' }] }),
  ];
  const rejected = Promise.all(pending.map((send) => assert.rejects(send, (error) =>
    error instanceof KafkaTransportError && /disconnected before buffered Produce/u.test(error.message))));
  await new Promise((resolve) => setImmediate(resolve));
  assert.ok(client.pendingBufferedProduceBatches.get('events'));

  client.disconnect();
  await rejected;
  await client.flush();
  assert.equal(requests.length, 0);
});

test('flush waits for an immediate non-idempotent send to be acknowledged', async (t) => {
  const { client } = connectedClient([partition(0)], { lingerMs: 0, idempotent: false });
  t.after(() => client.disconnect());
  let entered;
  const requestStarted = new Promise((resolve) => { entered = resolve; });
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const request = client.requestToBrokerWithVersion.bind(client);
  client.requestToBrokerWithVersion = async (...args) => {
    entered();
    await gate;
    return request(...args);
  };
  const sent = client.send({ topic: 'events', acks: 1, messages: [{ value: 'pending' }] });
  await requestStarted;
  let flushed = false;
  const flush = client.flush().then(() => { flushed = true; });
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(flushed, false);
  } finally {
    release();
    await Promise.allSettled([sent, flush]);
  }
  assert.equal((await sent)[0]?.baseOffset, 100n);
  await flush;
});

test('send captures record bytes and options before connecting', async (t) => {
  for (const lingerMs of [0, 1_000]) {
    const { client, requests } = connectedClient([partition(0)], { lingerMs, idempotent: false, deliveryTimeoutMs: 200 });
    t.after(() => client.disconnect());
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    client.connectForDeliveryDeadline = async () => gate;
    const key = Buffer.from('key');
    const value = Buffer.from('value');
    const header = Buffer.from('header');
    const options = { topic: 'events', messages: [{ key, value, headers: [{ key: 'name', value: header }] }] };
    const sent = client.send(options);
    key.fill(0);
    value.fill(0);
    header.fill(0);
    options.topic = 'changed';
    options.messages[0].headers[0].key = 'changed';
    options.messages.push({ value: 'extra' });
    release();
    const flush = client.flush();
    await Promise.all([sent, flush]);
    const topic = requests[0]?.request.topics[0];
    assert.equal(topic?.name, 'events');
    const records = decodeRecordSetWithPosition(topic?.partitions[0]?.recordSet ?? new Uint8Array()).records;
    assert.equal(records.length, 1);
    assert.equal(Buffer.from(records[0].key ?? []).toString(), 'key');
    assert.equal(Buffer.from(records[0].value ?? []).toString(), 'value');
    assert.equal(records[0].headers[0].key, 'name');
    assert.equal(Buffer.from(records[0].headers[0].value ?? []).toString(), 'header');
  }
});

test('flush does not wait for sends submitted after it starts', async (t) => {
  const { client } = connectedClient([partition(0)], { lingerMs: 0 });
  t.after(() => client.disconnect());
  let releaseFirst;
  let releaseSecond;
  let firstStarted;
  let secondStarted;
  const firstGate = new Promise((resolve) => { releaseFirst = resolve; });
  const secondGate = new Promise((resolve) => { releaseSecond = resolve; });
  const firstEntered = new Promise((resolve) => { firstStarted = resolve; });
  const secondEntered = new Promise((resolve) => { secondStarted = resolve; });
  const request = client.requestToBrokerWithVersion.bind(client);
  client.requestToBrokerWithVersion = async (...args) => {
    firstStarted();
    await firstGate;
    return request(...args);
  };
  client.sendIdempotently = async () => {
    secondStarted();
    await secondGate;
    return [];
  };
  const first = client.send({ topic: 'events', acks: 1, messages: [{ value: 'first' }] });
  await firstEntered;
  let flushed = false;
  const flush = client.flush().then(() => { flushed = true; });
  const second = client.send({ topic: 'events', messages: [{ value: 'second' }] });
  try {
    await secondEntered;
    releaseFirst();
    await first;
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(flushed, true);
  } finally {
    releaseFirst();
    releaseSecond();
    await Promise.allSettled([first, second, flush]);
  }
});

test('transaction completion waits for submitted sends to connect', async (t) => {
  for (const lingerMs of [0, 1_000]) {
    const { client } = connectedClient([partition(0)], { lingerMs, transactionalId: 'transaction-a' });
    t.after(() => client.disconnect());
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    client.connectForDeliveryDeadline = async () => gate;
    client.producerId = 7n;
    client.producerEpoch = 2;
    const events = [];
    client.sendIdempotently = async () => {
      assert.equal(client.transactionActive, true);
      events.push('produce');
      client.transactionHasOperations = true;
      return [{ topic: 'events', partition: 0, baseOffset: 100n }];
    };
    client.sendEndTransaction = async () => {
      events.push('commit');
      return { apiVersion: 5, result: { producerId: 7n, producerEpoch: 2 } };
    };
    client.beginTransaction();
    const sent = client.send({ topic: 'events', messages: [{ value: 'pending' }] });
    const committed = client.commitTransaction();
    const settled = Promise.allSettled([sent, committed]);
    try {
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(client.transactionActive, true);
      assert.deepEqual(events, []);
    } finally {
      release();
      await settled;
    }
    assert.deepEqual(events, ['produce', 'commit']);
    await Promise.all([sent, committed]);
  }
});

test('transaction completion rejects new work while draining submitted sends', async (t) => {
  const { client } = connectedClient([partition(0)], { lingerMs: 0, transactionalId: 'transaction-a' });
  t.after(() => client.disconnect());
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  client.connectForDeliveryDeadline = async () => gate;
  client.producerId = 7n;
  client.producerEpoch = 2;
  client.sendIdempotently = async () => {
    client.transactionHasOperations = true;
    return [{ topic: 'events', partition: 0, baseOffset: 100n }];
  };
  client.sendEndTransaction = async () => ({ apiVersion: 5, result: { producerId: 7n, producerEpoch: 2 } });
  client.beginTransaction();
  const sent = client.send({ topic: 'events', messages: [{ value: 'pending' }] });
  const committed = client.commitTransaction();
  try {
    await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'late' }] }), /being completed/);
    await assert.rejects(client.commitTransaction(), /finish/);
    assert.throws(() => client.sendOffsetsToTransaction('group', [{ topic: 'events', partition: 0, offset: 1n }]), /being completed/);
    assert.throws(() => client.beginTransaction(), /already active/);
  } finally {
    release();
    await Promise.allSettled([sent, committed]);
  }
  await Promise.all([sent, committed]);
});

test('a submitted send failure prevents commit and allows abort', async (t) => {
  const { client } = connectedClient([partition(0)], { lingerMs: 0, transactionalId: 'transaction-a' });
  t.after(() => client.disconnect());
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  client.connectForDeliveryDeadline = async () => {
    await gate;
    throw new Error('connection failed');
  };
  client.beginTransaction();
  const sent = client.send({ topic: 'events', messages: [{ value: 'pending' }] });
  const committed = client.commitTransaction();
  const settled = Promise.allSettled([sent, committed]);
  release();
  const results = await settled;
  assert.deepEqual(results.map((result) => result.status), ['rejected', 'rejected']);
  assert.match(results[1].reason.message, /connection failed/);
  await client.abortTransaction();
  assert.equal(client.transactionActive, false);
});

test('client automatically flushes a lingered send after its timer', async (t) => {
  const { client, requests } = connectedClient([partition(0)], { lingerMs: 5 });
  t.after(() => client.disconnect());

  const metadata = await client.send({ topic: 'events', messages: [{ value: 'timed' }] });

  assert.equal(requests.length, 1);
  assert.equal(metadata[0]?.baseOffset, 100n);
});

test('client refreshes a moved leader and retries only the affected partition', async (t) => {
  const initialPartitions = [partition(0, 1), partition(1, 2)];
  const { client } = connectedClient(initialPartitions, { idempotent: false });
  t.after(() => client.disconnect());
  const attempts = [];
  client.requestToBrokerWithVersion = async (target, apiKey, versions, bodyForVersion) => {
    assert.equal(apiKey, 0);
    assert.deepEqual(versions, { minimum: 3, maximum: 13 });
    const request = decodeProduceRequest(9, bodyForVersion(9));
    const partitionIndex = request.topics[0]?.partitions[0]?.partitionIndex;
    assert.notEqual(partitionIndex, undefined);
    attempts.push({ brokerId: target.nodeId, partition: partitionIndex });
    const errorCode = target.nodeId === 1 && partitionIndex === 0 ? 6 : 0;
    return {
      apiVersion: 9,
      response: {
        body: encodeProduceResponse(9, {
          throttleTimeMs: 0,
          topics: request.topics.map((topic) => ({
            name: topic.name,
            partitions: topic.partitions.map(({ partitionIndex: responsePartition }) => ({
              partitionIndex: responsePartition,
              errorCode,
              baseOffset: errorCode === 0 ? BigInt(100 + responsePartition) : -1n,
              logAppendTimeMs: -1n,
              logStartOffset: 0n,
              recordErrors: [],
              errorMessage: null,
            })),
          })),
        }),
      },
    };
  };
  let metadataRefreshes = 0;
  client.fetchMetadata = async () => {
    metadataRefreshes += 1;
    client.metadataValue = {
      brokers,
      topics: [{ errorCode: 0, name: 'events', partitions: [partition(0, 2), partition(1, 2)] }],
    };
    return client.metadataValue;
  };

  const result = await client.send({
    topic: 'events',
    messages: [
      { partition: 0, value: 'moved' },
      { partition: 1, value: 'accepted' },
    ],
  });

  assert.deepEqual(attempts, [
    { brokerId: 1, partition: 0 },
    { brokerId: 2, partition: 1 },
    { brokerId: 2, partition: 0 },
  ]);
  assert.equal(metadataRefreshes, 1);
  assert.deepEqual(result.map(({ partition: partitionIndex, baseOffset }) => [partitionIndex, baseOffset]), [
    [0, 100n],
    [1, 101n],
  ]);
});

test('client refreshes metadata and retries when it cannot connect to a stale leader', async (t) => {
  const { client } = connectedClient([partition(0, 1)], { requestTimeoutMs: 500 });
  t.after(() => client.disconnect());
  const originalRequest = Object.getPrototypeOf(client).requestToBrokerWithVersion;
  const originalConnectionForBroker = client.connectionForBroker;
  const attempts = [];
  client.requestToBrokerWithVersion = async (target, ...args) => {
    attempts.push(target.nodeId);
    if (attempts.length === 1) {
      client.connectionForBroker = async () => {
        throw new KafkaTransportError('connection refused');
      };
      try {
        return await originalRequest.call(client, target, ...args);
      } finally {
        client.connectionForBroker = originalConnectionForBroker;
      }
    }
    const request = decodeProduceRequest(9, args[2](9));
    return {
      apiVersion: 9,
      response: {
        body: encodeProduceResponse(9, {
          throttleTimeMs: 0,
          topics: request.topics.map((topic) => ({
            name: topic.name,
            partitions: topic.partitions.map(({ partitionIndex }) => ({
              partitionIndex,
              errorCode: 0,
              baseOffset: 51n,
              logAppendTimeMs: -1n,
              logStartOffset: 0n,
              recordErrors: [],
              errorMessage: null,
            })),
          })),
        }),
      },
    };
  };
  let metadataRefreshes = 0;
  client.fetchMetadata = async () => {
    metadataRefreshes += 1;
    client.metadataValue = {
      brokers,
      topics: [{ errorCode: 0, name: 'events', partitions: [partition(0, 2)] }],
    };
    return client.metadataValue;
  };

  const result = await client.send({ topic: 'events', messages: [{ value: 'after-failover' }] });

  assert.deepEqual(attempts, [1, 2]);
  assert.equal(metadataRefreshes, 1);
  assert.deepEqual(result, [{ topic: 'events', partition: 0, baseOffset: 51n }]);
});

test('client send with acks zero sends without waiting for a response', async (t) => {
  const { client, requests } = connectedClient([partition(0)]);
  t.after(() => client.disconnect());

  const metadata = await client.send({ topic: 'events', acks: 0, messages: [{ value: 'fire-and-forget' }] });

  assert.equal(requests.length, 1);
  assert.equal(requests[0]?.expectResponse, false);
  assert.equal(metadata[0]?.baseOffset, null);
});

test('client send validates topic, messages, timeout, partitions, and metadata leaders', async (t) => {
  const { client, requests } = connectedClient([partition(0)], {
    requestTimeoutMs: 10,
    deliveryTimeoutMs: 100,
    idempotent: false,
  });
  client.fetchMetadata = async () => client.metadataValue;
  t.after(() => client.disconnect());
  const leaderUnavailableOrDeadlineExpired = (error) =>
    (error instanceof KafkaBrokerError && error.errorCode === 5) ||
    (error instanceof KafkaTransportError && error.message === 'Kafka Produce delivery deadline expired');

  await assert.rejects(client.send({ topic: '', messages: [{ value: 'v' }] }), KafkaProtocolError);
  await assert.rejects(client.send({ topic: 'events', messages: [] }), KafkaProtocolError);
  await assert.rejects(client.send({ topic: 'events', acks: 2, messages: [{ value: 'v' }] }), /acknowledgements/u);
  await assert.rejects(client.send({ topic: 'events', timeoutMs: -1, messages: [{ value: 'v' }] }), KafkaProtocolError);
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v', partition: -1 }] }), KafkaProtocolError);
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v', partition: 1 }] }), KafkaProtocolError);
  assert.equal(requests.length, 0);

  client.metadataValue.topics[0].partitions = [];
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v' }] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 3);

  client.metadataValue.topics[0].partitions = [partition(0, -1)];
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v', partition: 0 }] }),
    leaderUnavailableOrDeadlineExpired);

  client.metadataValue.topics[0].partitions = [partition(0, 9)];
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v', partition: 0 }] }), KafkaProtocolError);

  client.metadataValue.topics[0].partitions = [partition(0, 1, 3)];
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v', partition: 0 }] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 3);

  client.metadataValue.topics[0].partitions = [partition(0, -1)];
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'no leader' }] }),
    leaderUnavailableOrDeadlineExpired);
});

test('client send reports missing topic metadata and preserves transactional failures', async (t) => {
  const missingTopicClient = new KafkaClient({
    brokers: ['broker-a:9092'], requestTimeoutMs: 10, deliveryTimeoutMs: 10,
  });
  missingTopicClient.connection = { connected: true, close() { this.connected = false; } };
  missingTopicClient.state = 'connected';
  missingTopicClient.metadataValue = { brokers, topics: [] };
  missingTopicClient.fetchMetadata = async () => missingTopicClient.metadataValue;
  t.after(() => missingTopicClient.disconnect());
  await assert.rejects(missingTopicClient.send({ topic: 'missing', messages: [{ value: 'v' }] }),
    (error) => error instanceof KafkaDeliveryTimeoutError &&
      error.cause instanceof KafkaBrokerError && error.cause.errorCode === 3);

  const transactionalClient = new KafkaClient({
    brokers: ['broker-a:9092'],
    lingerMs: 0,
    transactionalId: 'transaction-a',
  });
  transactionalClient.connection = { connected: true, close() { this.connected = false; } };
  transactionalClient.state = 'connected';
  transactionalClient.beginTransaction();
  t.after(() => transactionalClient.disconnect());
  const failure = new Error('produce transport failed');
  transactionalClient.sendIdempotently = async () => { throw failure; };
  await assert.rejects(transactionalClient.send({ topic: 'events', messages: [{ value: 'v' }] }), failure);
  assert.equal(transactionalClient.transactionFailure, failure);
  await assert.rejects(transactionalClient.send({ topic: 'events', messages: [{ value: 'next' }] }), failure);
});

test('a send waiting for a connection observes an earlier transaction failure', async (t) => {
  const { client } = connectedClient([partition(0)], { lingerMs: 0, transactionalId: 'transaction-a' });
  t.after(() => client.disconnect());
  const gate = Promise.withResolvers();
  const failure = new Error('first produce failed');
  let connections = 0;
  let produces = 0;
  client.connectForDeliveryDeadline = async () => {
    connections += 1;
    if (connections === 2) {await gate.promise;}
  };
  client.sendIdempotently = async () => {produces += 1; throw failure;};
  client.beginTransaction();
  const first = client.send({ topic: 'events', messages: [{ value: 'first' }] });
  const second = client.send({ topic: 'events', messages: [{ value: 'second' }] });
  const settled = Promise.allSettled([first, second]);
  try {
    await assert.rejects(first, (cause) => cause === failure);
  } finally {
    gate.resolve();
  }
  const results = await settled;
  assert.ok(results.every((result) => result.status === 'rejected' && result.reason === failure));
  assert.equal(produces, 1);
});

test('client validates idempotent and transactional send preconditions', async (t) => {
  assert.throws(() => new KafkaClient({ brokers: ['broker-a:9092'], compression: 'invalid' }),
    /compression codec must be none, gzip, snappy, lz4, or zstd/u);

  const idempotent = new KafkaClient({ brokers: ['broker-a:9092'], idempotent: true });
  idempotent.connection = { connected: true, close() { this.connected = false; } };
  idempotent.state = 'connected';
  t.after(() => idempotent.disconnect());
  await assert.rejects(idempotent.send({ topic: 'events', acks: 0, messages: [{ value: 'v' }] }),
    /requires acks=-1/u);

  const transactional = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'transaction-a' });
  transactional.connection = { connected: true, close() { this.connected = false; } };
  transactional.state = 'connected';
  t.after(() => transactional.disconnect());
  await assert.rejects(transactional.send({ topic: 'events', messages: [{ value: 'v' }] }),
    /Begin a Kafka transaction/u);
  await assert.rejects(transactional.commitTransaction(), /No Kafka transaction is active/u);
  transactional.beginTransaction();
  transactional.transactionFailure = new Error('transaction already failed');
  await assert.rejects(transactional.sendOffsetsToTransaction('group-a', [{
    topic: 'events', partition: 0, offset: 1n,
  }]), /transaction already failed/u);
  transactional.transactionFailure = undefined;
  transactional.ensureProducerIdentity = async () => {};
  await assert.rejects(transactional.sendOffsetsToTransaction('group-a', [{
    topic: 'events', partition: 0, offset: 1n,
  }]), /identity is not initialized/u);

  const unconfigured = new KafkaClient({ brokers: ['broker-a:9092'] });
  t.after(() => unconfigured.disconnect());
  await assert.rejects(unconfigured.commitTransaction(), /Configure transactionalId/u);
});

test('transactional sends recheck state after connecting', async (t) => {
  for (const [change, expected] of [
    [(client) => {client.transactionActive = false;}, /Begin a Kafka transaction/u],
    [(client) => {client.transactionPrepared = true;}, /prepared Kafka transaction/u],
    [(client) => {client.transactionFailure = new Error('transaction failed');}, /transaction failed/u],
  ]) {
    const { client, requests } = connectedClient([partition(0)], { transactionalId: 'transaction-a' });
    t.after(() => client.disconnect());
    client.beginTransaction();
    let connected;
    let started;
    const connecting = new Promise((resolve) => {started = resolve;});
    client.connectForDeliveryDeadline = () => new Promise((resolve) => {connected = resolve; started();});
    const sending = client.send({ topic: 'events', messages: [{ value: 'v' }] });
    await connecting;
    change(client);
    connected();
    await assert.rejects(sending, expected);
    assert.equal(requests.length, 0);
    client.transactionPreparing = false;
    client.transactionPrepared = false;
  }
});

test('non-idempotent sends reject a topic without partitions before sending a request', async (t) => {
  for (const lingerMs of [0, 5]) {
    const { client, requests } = connectedClient([], { idempotent: false, lingerMs });
    t.after(() => client.disconnect());
    await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v' }] }),
      (error) => error instanceof KafkaBrokerError && error.errorCode === 3);
    assert.equal(requests.length, 0);
  }
});

test('idempotent sends reject empty topics and queued transactional offsets recheck active state', async (t) => {
  const { client } = connectedClient([], { idempotent: true, lingerMs: 0 });
  client.idempotent = true;
  client.ensureProducerIdentity = async () => {};
  t.after(() => client.disconnect());
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v' }] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 3);

  const transactional = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'transaction-a' });
  transactional.connection = { connected: true, close() { this.connected = false; } };
  transactional.state = 'connected';
  transactional.beginTransaction();
  t.after(() => transactional.disconnect());
  let releasePendingSend;
  transactional.idempotentSendTail = new Promise((resolve) => { releasePendingSend = resolve; });
  const pendingOffsets = transactional.sendOffsetsToTransaction('group-a', [{
    topic: 'events', partition: 0, offset: 1n,
  }]);
  transactional.transactionActive = false;
  releasePendingSend();
  await assert.rejects(pendingOffsets, /No Kafka transaction is active/u);
});

test('client send surfaces missing and failed Produce responses', async (t) => {
  const { client } = connectedClient([partition(0)]);
  t.after(() => client.disconnect());

  client.requestToBrokerWithVersion = async () => ({ apiVersion: 9, response: undefined });
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v' }] }), /no Produce response/u);

  client.requestToBrokerWithVersion = async () => ({
    apiVersion: 9,
    response: { body: encodeProduceResponse(9, { throttleTimeMs: 0, topics: [] }) },
  });
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v' }] }), /omitted events partition 0/u);

  client.requestToBrokerWithVersion = async () => ({
    apiVersion: 9,
    response: {
      body: encodeProduceResponse(9, {
        throttleTimeMs: 0,
        topics: [{ name: 'events', partitions: [{
          partitionIndex: 0,
          errorCode: 10,
          baseOffset: -1n,
          logAppendTimeMs: -1n,
          logStartOffset: 0n,
          recordErrors: [],
          errorMessage: null,
        }] }],
      }),
    },
  });
  await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v' }] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 10);
});

test('client routes metadata errors and rejects incomplete idempotent Produce exchanges', async (t) => {
  for (const [partitions, expectedError] of [
    [[], /has no partitions/u],
    [[partition(0, 1, 10)], (error) => error instanceof KafkaBrokerError && error.errorCode === 10],
    [[partition(0, 99)], (error) => error instanceof KafkaDeliveryTimeoutError &&
      error.cause instanceof KafkaBrokerError && error.cause.errorCode === 5],
  ]) {
    const { client } = connectedClient(partitions, { deliveryTimeoutMs: 5_000 });
    t.after(() => client.disconnect());
    client.fetchMetadata = async () => client.metadataValue;
    if (partitions[0]?.errorCode !== 0) {
      client.selectPartition = () => partitions[0];
    }
    await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v' }] }), expectedError);
  }

  const omittedPartition = connectedClient([partition(0)], { idempotent: false }).client;
  t.after(() => omittedPartition.disconnect());
  omittedPartition.selectPartition = () => partition(7);
  await assert.rejects(omittedPartition.send({ topic: 'events', messages: [{ value: 'v' }] }),
    /metadata omitted partition 7/u);

  for (const response of [
    undefined,
    { body: encodeProduceResponse(9, { throttleTimeMs: 0, topics: [] }) },
  ]) {
    const { client } = connectedClient([partition(0)]);
    t.after(() => client.disconnect());
    client.idempotent = true;
    client.producerId = 7n;
    client.producerEpoch = 0;
    client.requestToBrokerWithVersion = async () => ({ apiVersion: 9, response });
    await assert.rejects(client.send({ topic: 'events', messages: [{ value: 'v' }] }),
      response ? /omitted events partition 0/u : /no Produce response/u);
    assert.equal(client.producerId, undefined);
  }
});

test('non-idempotent sends require a response only when acknowledgements are requested', async (t) => {
  const { client } = connectedClient([partition(0)], { idempotent: false, lingerMs: 0 });
  t.after(() => client.disconnect());
  const expected = [];
  client.requestToBrokerWithVersion = async (_broker, _key, _versions, _encode, expectResponse) => {
    expected.push(expectResponse);
    return { apiVersion: 9, response: undefined };
  };
  assert.deepEqual(await client.send({ topic: 'events', acks: 0, messages: [{ value: 'first' }] }), [
    { topic: 'events', partition: 0, baseOffset: null },
  ]);
  await assert.rejects(client.send({ topic: 'events', acks: 1, messages: [{ value: 'second' }] }),
    /no Produce response/u);
  assert.deepEqual(expected, [false, true]);
});

test('non-idempotent sends report terminal partition errors without retrying', async (t) => {
  const { client } = connectedClient([partition(0)], { idempotent: false, lingerMs: 0 });
  t.after(() => client.disconnect());
  let attempts = 0;
  client.requestToBrokerWithVersion = async (_broker, _apiKey, _versions, bodyForVersion) => {
    const request = decodeProduceRequest(9, bodyForVersion(9));
    attempts += 1;
    return { apiVersion: 9, response: { body: encodeProduceResponse(9, {
      throttleTimeMs: 0, topics: request.topics.map(({ name, partitions }) => ({
        name, partitions: partitions.map(({ partitionIndex }) => ({
          partitionIndex, errorCode: 10, baseOffset: -1n, logAppendTimeMs: -1n,
          logStartOffset: 0n, recordErrors: [], errorMessage: null,
        })),
      })),
    }) } };
  };
  await assert.rejects(client.send({ topic: 'events', acks: 1, messages: [{ value: 'order' }] }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 10);
  assert.equal(attempts, 1);
});

test('idempotent Produce flush retries broker errors and resets terminal failures', async (t) => {
  const { client } = connectedClient([partition(0)], { deliveryTimeoutMs: 120 });
  t.after(() => client.disconnect());
  client.producerId = 7n;
  client.producerEpoch = 2;
  const outcomes = [6, 0];
  let attempts = 0;
  client.requestToBrokerWithVersion = async (broker, apiKey, versions, bodyForVersion) => {
    assert.equal(broker.nodeId, 1);
    assert.equal(apiKey, 0);
    assert.deepEqual(versions, { minimum: 3, maximum: 13 });
    const request = decodeProduceRequest(9, bodyForVersion(9));
    assert.equal(request.acks, -1);
    assert.equal(request.topics[0]?.name, 'events');
    attempts += 1;
    const errorCode = outcomes.shift() ?? 0;
    return {
      apiVersion: 9,
      response: {
        body: encodeProduceResponse(9, {
          throttleTimeMs: 0,
          topics: request.topics.map((topic) => ({
            name: topic.name,
            partitions: topic.partitions.map(({ partitionIndex }) => ({
              partitionIndex,
              errorCode,
              baseOffset: errorCode === 0 ? 25n : -1n,
              logAppendTimeMs: -1n,
              logStartOffset: 0n,
              recordErrors: [],
              errorMessage: null,
            })),
          })),
        }),
      },
    };
  };
  client.fetchMetadata = async () => client.metadataValue;
  const firstPending = {
    key: JSON.stringify(['events', 0]),
    topic: 'events',
    partition: 0,
    recordSet: Uint8Array.of(1),
    baseSequence: 0,
    recordCount: 2,
    timeoutMs: 1_000,
    transactionalId: null,
  };
  client.pendingIdempotentBatches.set(firstPending.key, firstPending);
  assert.deepEqual(await client.flushIdempotentBatch(firstPending), {
    topic: 'events', partition: 0, baseOffset: 25n,
  });
  assert.equal(attempts, 2);
  assert.equal(client.producerSequences.get(firstPending.key), 2);
  assert.equal(client.pendingIdempotentBatches.has(firstPending.key), false);

  outcomes.push(90);
  client.producerId = 8n;
  client.producerEpoch = 3;
  client.producerSequences.set(firstPending.key, 2);
  const terminalPending = { ...firstPending, baseSequence: 2 };
  client.pendingIdempotentBatches.set(terminalPending.key, terminalPending);
  await assert.rejects(client.flushIdempotentBatch(terminalPending),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 90);
  assert.equal(client.producerId, undefined);
  assert.equal(client.producerEpoch, -1);
  assert.equal(client.producerSequences.size, 0);
  assert.equal(client.pendingIdempotentBatches.size, 0);

  client.metadataValue.brokers = [];
  await assert.rejects(client.flushIdempotentBatch(firstPending),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 5);
  client.metadataValue.brokers = brokers;
  client.topicMetadata = async () => ({ errorCode: 0, name: 'events', partitions: [] });
  await assert.rejects(client.flushIdempotentBatch(firstPending),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 3);

  client.topicMetadata = async () => ({
    errorCode: 0,
    name: 'events',
    partitions: [{ ...partition(0), errorCode: 10 }],
  });
  await assert.rejects(client.flushIdempotentBatch(firstPending),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 10);
  assert.equal(client.producerId, undefined);
});

test('idempotent Produce continues retrying when metadata refresh fails', async (t) => {
  const { client } = connectedClient([partition(0)], { deliveryTimeoutMs: 200 });
  t.after(() => client.disconnect());
  client.producerId = 7n;
  client.producerEpoch = 0;
  client.topicMetadata = async () => ({ errorCode: 0, name: 'events', partitions: [partition(0)] });
  client.requestToBrokerWithVersion = async () => {
    throw new KafkaBrokerError(6, 'leader changed');
  };
  let refreshes = 0;
  client.fetchMetadata = async () => {
    refreshes += 1;
    if (refreshes === 1) {
      throw 'metadata refresh failed';
    }
    throw new Error('metadata refresh still unavailable');
  };
  const pending = {
    key: JSON.stringify(['events', 0]),
    topic: 'events',
    partition: 0,
    recordSet: Uint8Array.of(1),
    baseSequence: 0,
    recordCount: 1,
    timeoutMs: 1_000,
    transactionalId: null,
  };
  await assert.rejects(client.flushIdempotentBatch(pending),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 6);
  assert.ok(refreshes >= 2, 'retry loop should refresh metadata more than once');
});

test('non-idempotent Produce recovers through unavailable metadata and retries only pending partitions', async (t) => {
  const { client } = connectedClient([partition(0), partition(1)], { idempotent: false, deliveryTimeoutMs: 5_000 });
  t.after(() => client.disconnect());
  const sent = [];
  let refreshes = 0;
  client.requestToBrokerWithVersion = async (_broker, _key, _versions, bodyForVersion) => {
    const request = decodeProduceRequest(9, bodyForVersion(9));
    const partitions = request.topics[0].partitions.map(({ partitionIndex }) => partitionIndex);
    sent.push(partitions);
    return { apiVersion: 9, response: { body: encodeProduceResponse(9, {
      throttleTimeMs: 0,
      topics: [{ name: 'events', partitions: partitions.map((partitionIndex) => ({
        partitionIndex, errorCode: refreshes < 4 && partitionIndex === 0 ? 6 : 0,
        baseOffset: BigInt(100 + partitionIndex), logAppendTimeMs: -1n, logStartOffset: 0n,
        recordErrors: [], errorMessage: null,
      })) }],
    }) } };
  };
  client.fetchMetadata = async () => {
    refreshes += 1;
    if (refreshes === 1) { throw 'metadata unavailable'; }
    if (refreshes === 2) { return { brokers, topics: [] }; }
    if (refreshes === 3) { return { brokers, topics: [{ name: 'events', errorCode: 3, partitions: [] }] }; }
    return client.metadataValue;
  };
  const result = await client.send({ topic: 'events', messages: [
    { partition: 0, value: 'retry' }, { partition: 1, value: 'accepted' },
  ] });
  assert.deepEqual(sent, [[0, 1], [0], [0]]);
  assert.equal(refreshes, 4);
  assert.deepEqual(result.map(({ partition: index, baseOffset }) => [index, baseOffset]), [[0, 100n], [1, 101n]]);
});

test('non-idempotent Produce stops on a terminal metadata error after a retry', async (t) => {
  for (const failureAt of ['topic', 'partition']) {
    const { client } = connectedClient([partition(0)], { idempotent: false, deliveryTimeoutMs: 5_000 });
    t.after(() => client.disconnect());
    client.requestToBrokerWithVersion = async () => ({ apiVersion: 9, response: { body: encodeProduceResponse(9, {
      throttleTimeMs: 0, topics: [{ name: 'events', partitions: [{
        partitionIndex: 0, errorCode: 6, baseOffset: -1n, logAppendTimeMs: -1n,
        logStartOffset: 0n, recordErrors: [], errorMessage: null,
      }] }],
    }) } });
    client.fetchMetadata = async () => ({ brokers, topics: [{
      name: 'events', errorCode: failureAt === 'topic' ? 10 : 0,
      partitions: [partition(0, 1, failureAt === 'partition' ? 10 : 0)],
    }] });
    await assert.rejects(client.send({ topic: 'events', messages: [{ partition: 0, value: 'retry' }] }),
      (error) => error instanceof KafkaBrokerError && error.errorCode === 10);
  }
});

test('non-idempotent Produce retries only the broker whose connection failed', async (t) => {
  const { client } = connectedClient([partition(0, 1), partition(1, 2)], { idempotent: false, deliveryTimeoutMs: 5_000 });
  t.after(() => client.disconnect());
  const attempts = [];
  client.fetchMetadata = async () => client.metadataValue;
  client.requestToBrokerWithVersion = async (broker, _key, _versions, bodyForVersion) => {
    const request = decodeProduceRequest(9, bodyForVersion(9));
    const partitions = request.topics[0].partitions.map(({ partitionIndex }) => partitionIndex);
    attempts.push([broker.nodeId, partitions]);
    if (broker.nodeId === 1 && attempts.length === 1) {
      throw new KafkaBrokerConnectionError(1, new Error('connection closed'));
    }
    return { apiVersion: 9, response: { body: encodeProduceResponse(9, {
      throttleTimeMs: 0, topics: [{ name: 'events', partitions: partitions.map((partitionIndex) => ({
        partitionIndex, errorCode: 0, baseOffset: BigInt(100 + partitionIndex), logAppendTimeMs: -1n,
        logStartOffset: 0n, recordErrors: [], errorMessage: null,
      })) }],
    }) } };
  };
  const result = await client.send({ topic: 'events', messages: [
    { partition: 0, value: 'retry' }, { partition: 1, value: 'accepted' },
  ] });
  assert.deepEqual(attempts, [[1, [0]], [2, [1]], [1, [0]]]);
  assert.deepEqual(result.map(({ partition: index, baseOffset }) => [index, baseOffset]), [[0, 100n], [1, 101n]]);

  const failure = new KafkaProtocolError('invalid response');
  client.requestToBrokerWithVersion = async () => {throw failure;};
  await assert.rejects(client.send({ topic: 'events', messages: [{ partition: 0, value: 'next' }] }), (error) => error === failure);
});

test('non-idempotent Produce waits for a partition leader without resending accepted records', async (t) => {
  const { client } = connectedClient([partition(0), partition(1)], { idempotent: false, deliveryTimeoutMs: 5_000 });
  t.after(() => client.disconnect());
  const sent = [];
  let refreshes = 0;
  client.requestToBrokerWithVersion = async (_broker, _key, _versions, bodyForVersion) => {
    const request = decodeProduceRequest(9, bodyForVersion(9));
    const partitions = request.topics[0].partitions.map(({ partitionIndex }) => partitionIndex);
    sent.push(partitions);
    return { apiVersion: 9, response: { body: encodeProduceResponse(9, {
      throttleTimeMs: 0, topics: [{ name: 'events', partitions: partitions.map((partitionIndex) => ({
        partitionIndex, errorCode: sent.length === 1 && partitionIndex === 0 ? 6 : 0,
        baseOffset: BigInt(100 + partitionIndex), logAppendTimeMs: -1n, logStartOffset: 0n,
        recordErrors: [], errorMessage: null,
      })) }],
    }) } };
  };
  client.fetchMetadata = async () => {
    refreshes += 1;
    let first = partition(0);
    if (refreshes === 1) {first = partition(0, 1, 6);}
    if (refreshes === 2) {first = partition(0, -1);}
    return { brokers, topics: [{ name: 'events', errorCode: 0, partitions: [first, partition(1)] }] };
  };
  const result = await client.send({ topic: 'events', messages: [
    { partition: 0, value: 'retry' }, { partition: 1, value: 'accepted' },
  ] });
  assert.deepEqual(sent, [[0, 1], [0]]);
  assert.equal(refreshes, 3);
  assert.deepEqual(result.map(({ partition: index, baseOffset }) => [index, baseOffset]), [[0, 100n], [1, 101n]]);
});

test('non-idempotent Produce reports incomplete metadata after a retry', async (t) => {
  for (const [partitions, expected] of [
    [[], /metadata omitted partition 0/u],
    [[partition(0, 99)], /no address for leader 99/u],
  ]) {
    const { client } = connectedClient([partition(0)], { idempotent: false, deliveryTimeoutMs: 5_000 });
    t.after(() => client.disconnect());
    client.requestToBrokerWithVersion = async () => ({ apiVersion: 9, response: { body: encodeProduceResponse(9, {
      throttleTimeMs: 0, topics: [{ name: 'events', partitions: [{
        partitionIndex: 0, errorCode: 6, baseOffset: -1n, logAppendTimeMs: -1n,
        logStartOffset: 0n, recordErrors: [], errorMessage: null,
      }] }],
    }) } });
    client.fetchMetadata = async () => ({ brokers, topics: [{ name: 'events', errorCode: 0, partitions }] });
    await assert.rejects(client.send({ topic: 'events', messages: [{ partition: 0, value: 'retry' }] }), expected);
  }
});

test('idempotent Produce retries CONCURRENT_TRANSACTIONS until its delivery deadline', async (t) => {
  const { client } = connectedClient([partition(0)], { deliveryTimeoutMs: 900 });
  t.after(() => client.disconnect());
  client.producerId = 7n;
  client.producerEpoch = 0;
  client.fetchMetadata = async () => client.metadataValue;
  let attempts = 0;
  client.requestToBrokerWithVersion = async (_broker, _apiKey, _versions, bodyForVersion,
    _expectResponse, requestOptions) => {
    assert.ok(requestOptions.timeoutMs > 0 && requestOptions.timeoutMs <= 900);
    assert.ok(requestOptions.connectionTimeoutMs > 0 && requestOptions.connectionTimeoutMs <= 900);
    const request = decodeProduceRequest(9, bodyForVersion(9));
    attempts += 1;
    return {
      apiVersion: 9,
      response: {
        body: encodeProduceResponse(9, {
          throttleTimeMs: 0,
          topics: request.topics.map((topic) => ({
            name: topic.name,
            partitions: topic.partitions.map(({ partitionIndex }) => ({
              partitionIndex,
              errorCode: 51,
              baseOffset: -1n,
              logAppendTimeMs: -1n,
              logStartOffset: 0n,
              recordErrors: [],
              errorMessage: null,
            })),
          })),
        }),
      },
    };
  };
  const pending = {
    key: JSON.stringify(['events', 0]),
    topic: 'events',
    partition: 0,
    recordSet: Uint8Array.of(1),
    baseSequence: 0,
    recordCount: 1,
    timeoutMs: 1_000,
    deliveryDeadlineMs: Date.now() + 900,
    transactionalId: null,
  };

  await assert.rejects(client.flushIdempotentBatch(pending),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 51);
  assert.ok(attempts > 5);
});

test('idempotent send flushes a queued batch before producing new records', async (t) => {
  const { client, requests } = connectedClient([partition(0)]);
  client.idempotent = true;
  client.producerId = 9n;
  client.producerEpoch = 2;
  t.after(() => client.disconnect());

  const key = JSON.stringify(['events', 0]);
  client.pendingIdempotentBatches.set(key, {
    key,
    topic: 'events',
    partition: 0,
    recordSet: Uint8Array.of(1, 2, 3),
    baseSequence: 0,
    recordCount: 1,
    timeoutMs: 1_000,
    transactionalId: null,
  });

  const metadata = await client.send({
    topic: 'events',
    messages: [{ partition: 0, value: 'new-record' }],
  });

  assert.equal(requests.length, 2);
  assert.equal(requests[0]?.request.topics[0]?.partitions[0]?.recordSet?.byteLength, 3);
  const newRecordSet = requests[1]?.request.topics[0]?.partitions[0]?.recordSet;
  assert.ok(newRecordSet);
  assert.equal(Buffer.from(decodeRecordSetWithPosition(newRecordSet).records[0]?.value ?? []).toString(), 'new-record');
  assert.deepEqual(metadata.map(({ partition: index, baseOffset }) => [index, baseOffset]), [[0, 100n]]);
  assert.equal(client.pendingIdempotentBatches.size, 0);
  assert.equal(client.producerSequences.get(key), 2);
});

test('transactional offset validation rejects invalid state, metadata, and duplicate partitions', (t) => {
  const unconfigured = new KafkaClient({ brokers: ['broker-a:9092'] });
  t.after(() => unconfigured.disconnect());
  assert.throws(() => unconfigured.sendOffsetsToTransaction('group-a', [{
    topic: 'events', partition: 0, offset: 1n,
  }]), KafkaProtocolError);

  const client = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'transaction-a' });
  t.after(() => client.disconnect());
  assert.throws(() => client.sendOffsetsToTransaction('group-a', [{
    topic: 'events', partition: 0, offset: 1n,
  }]), KafkaProtocolError);
  client.beginTransaction();
  assert.throws(() => client.beginTransaction(), KafkaProtocolError);
  assert.throws(() => client.sendOffsetsToTransaction('', [{
    topic: 'events', partition: 0, offset: 1n,
  }]), KafkaProtocolError);
  assert.throws(() => client.sendOffsetsToTransaction('group-a', []), KafkaProtocolError);
  assert.throws(() => client.sendOffsetsToTransaction('group-a', [{
    topic: 'events', partition: 0, offset: 1n,
  }], { generationIdOrMemberEpoch: -1, memberId: '' }), KafkaProtocolError);
  assert.throws(() => client.sendOffsetsToTransaction('group-a', [{
    topic: 'events', partition: 0, offset: 1n,
  }], { generationIdOrMemberEpoch: 0, memberId: 'member-a', groupInstanceId: '' }), KafkaProtocolError);

  const invalidOffsets = [
    [{ topic: '', partition: 0, offset: 1n }],
    [{ topic: 'x'.repeat(250), partition: 0, offset: 1n }],
    [{ topic: 'events', partition: -1, offset: 1n }],
    [{ topic: 'events', partition: 0.5, offset: 1n }],
    [{ topic: 'events', partition: 0, offset: -1n }],
    [{ topic: 'events', partition: 0, offset: 0x7fff_ffff_ffff_ffffn + 1n }],
    [{ topic: 'events', partition: 0, offset: 1n, leaderEpoch: -2 }],
    [{ topic: 'events', partition: 0, offset: 1n, leaderEpoch: 0x8000_0000 }],
    [{ topic: 'events', partition: 0, offset: 1n, leaderEpoch: 1.5 }],
    [{ topic: 'events', partition: 0, offset: 1n, metadata: 7 }],
    [
      { topic: 'events', partition: 0, offset: 1n },
      { topic: 'events', partition: 0, offset: 2n },
    ],
  ];
  for (const offsets of invalidOffsets) {
    assert.throws(() => client.sendOffsetsToTransaction('group-a', offsets), KafkaProtocolError);
  }
});

test('client sends transactional offsets after fencing the transaction coordinator', async (t) => {
  const { client, requests } = transactionalOffsetClient({ deliveryTimeoutMs: 5_000 });
  t.after(() => client.disconnect());
  const offsets = [
    { topic: 'events', partition: 0, offset: 8n, leaderEpoch: 3, metadata: 'checkpoint-a' },
    { topic: 'events', partition: 1, offset: 9n },
  ];
  await client.sendOffsetsToTransaction('group-a', offsets, {
    generationIdOrMemberEpoch: 4,
    memberId: 'member-a',
    groupInstanceId: 'instance-a',
  });

  assert.deepEqual(requests.map(({ apiKey }) => apiKey), [25, 28]);
  const commit = requests[1];
  assert.ok(commit);
  const decoded = decodeTxnOffsetCommitRequest(commit.apiVersion, commit.body);
  assert.equal(decoded.groupId, 'group-a');
  assert.equal(decoded.generationIdOrMemberEpoch, 4);
  assert.equal(decoded.memberId, 'member-a');
  assert.equal(decoded.groupInstanceId, 'instance-a');
  assert.deepEqual(decoded.topics, [{
    name: 'events',
    partitions: [
      { partitionIndex: 0, committedOffset: 8n, committedLeaderEpoch: 3, committedMetadata: 'checkpoint-a' },
      { partitionIndex: 1, committedOffset: 9n, committedLeaderEpoch: -1, committedMetadata: null },
    ],
  }]);

  for (const [options, errorType] of [
    [{ addOffsetsError: 49 }, KafkaBrokerError],
    [{ coordinatorError: 15 }, KafkaBrokerError],
    [{ commitError: 3 }, KafkaBrokerError],
    [{ metadataError: 3, transactionV2: true }, KafkaBrokerError],
  ]) {
    const failed = transactionalOffsetClient(options);
    t.after(() => failed.client.disconnect());
    await assert.rejects(
      failed.client.sendOffsetsToTransaction('group-a', offsets),
      errorType,
    );
    assert.ok(failed.client.transactionFailure instanceof errorType);
  }
  const legacyTopicId = transactionalOffsetClient({
    metadataTopicId: 'AAAAAAAAAAAAAAAAAAAAAA', transactionV2: true, deliveryTimeoutMs: 5_000,
  });
  t.after(() => legacyTopicId.client.disconnect());
  await legacyTopicId.client.sendOffsetsToTransaction('group-a', offsets);
  assert.deepEqual(legacyTopicId.requests.map(({ apiKey, apiVersion }) => [apiKey, apiVersion]), [[28, 5]]);
});

test('incomplete transactional offset acknowledgements prevent commit', async (t) => {
  const offsets = [
    { topic: 'events', partition: 0, offset: 8n },
    { topic: 'events', partition: 1, offset: 9n },
  ];
  for (const transactionV2 of [false, true]) {
    for (const [partitionGroups, expected] of [
      [[], /TxnOffsetCommit response omitted events partition 0/u],
      [[[0]], /TxnOffsetCommit response omitted events partition 1/u],
      [[[0, 0]], /unexpected or duplicate events partition 0/u],
      [[[0], [1]], /unexpected or duplicate topic events/u],
      [[[0, 1, 2]], /unexpected or duplicate events partition 2/u],
    ]) {
      const { client } = transactionalOffsetClient({ transactionV2, deliveryTimeoutMs: 5_000 });
      t.after(() => client.disconnect());
      const requestBroker = client.requestBroker.bind(client);
      client.requestBroker = async (...args) => {
        const response = await requestBroker(...args);
        const [, apiKey, versions] = args;
        if (apiKey !== 28) {
          return response;
        }
        const apiVersion = versions.maximum;
        const topics = partitionGroups.map((partitions) => ({
          ...(apiVersion >= 6 ? { topicId: 'AQEBAQEBAQEBAQEBAQEBAQ' } : { name: 'events' }),
          partitions: partitions.map((partitionIndex) => ({ partitionIndex, errorCode: 0 })),
        }));
        return { body: encodeTxnOffsetCommitResult(apiVersion, topics) };
      };
      await assert.rejects(client.sendOffsetsToTransaction('group-a', offsets), expected);
      assert.ok(client.transactionFailure instanceof KafkaProtocolError);
      await assert.rejects(client.commitTransaction(), (error) => error === client.transactionFailure);
    }
  }
});

test('transaction producer identity initializes once and reports unsupported or failed initialization', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'transaction-a' });
  t.after(() => client.disconnect());
  client.apiVersionList = [{ apiKey: 22, minVersion: 0, maxVersion: 6 }];
  client.transactionCoordinator = brokers[1];
  const requests = [];
  client.requestBroker = async (target, apiKey, versions, body) => {
    assert.deepEqual(target, brokers[1]);
    assert.equal(apiKey, 22);
    assert.deepEqual(versions, { minimum: 6, maximum: 6 });
    requests.push(body);
    return { body: encodeInitProducerIdResponse(6, {
      throttleTimeMs: 0,
      errorCode: 0,
      producerId: 19n,
      producerEpoch: 4,
      ongoingTxnProducerId: -1n,
      ongoingTxnProducerEpoch: -1,
    }) };
  };
  routeVersionedBrokerRequestsToMock(client);

  await client.ensureProducerIdentity();
  await client.ensureProducerIdentity();
  assert.equal(requests.length, 1);
  assert.equal(client.producerId, 19n);
  assert.equal(client.producerEpoch, 4);

  const unsupported = new KafkaClient({
    brokers: ['broker-a:9092'], transactionalId: 'transaction-2pc', enable2Pc: true,
  });
  t.after(() => unsupported.disconnect());
  unsupported.apiVersionList = [{ apiKey: 22, minVersion: 0, maxVersion: 5 }];
  unsupported.transactionCoordinator = brokers[0];
  routeVersionedBrokerRequestsToMock(unsupported);
  await assert.rejects(unsupported.ensureProducerIdentity(), /no mutually supported version/u);

  const failed = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'transaction-failed' });
  t.after(() => failed.disconnect());
  failed.apiVersionList = [{ apiKey: 22, minVersion: 0, maxVersion: 1 }];
  failed.transactionCoordinator = brokers[0];
  failed.requestBroker = async () => ({ body: encodeInitProducerIdResponse(1, {
    throttleTimeMs: 0, errorCode: 53, producerId: -1n, producerEpoch: -1,
  }) });
  routeVersionedBrokerRequestsToMock(failed);
  await assert.rejects(failed.ensureProducerIdentity(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 53);
  assert.equal(failed.producerId, undefined);
});

test('idempotent producer identity retries coordinator startup errors', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], deliveryTimeoutMs: 5_000 });
  t.after(() => client.disconnect());
  client.apiVersionList = [{ apiKey: 22, minVersion: 0, maxVersion: 6 }];
  let attempts = 0;
  client.requestBootstrapBroker = async (apiKey, versions, _body, options) => {
    assert.equal(apiKey, 22);
    assert.deepEqual(versions, { minimum: 6, maximum: 6 });
    assert.equal(options.connectionRole, 'producer');
    assert.ok(options.timeoutMs <= 5_000);
    const errorCode = [14, 15, 16, 0][attempts];
    attempts += 1;
    assert.notEqual(errorCode, undefined);
    return { body: encodeInitProducerIdResponse(6, {
      throttleTimeMs: 0,
      errorCode,
      producerId: errorCode === 0 ? 29n : -1n,
      producerEpoch: errorCode === 0 ? 2 : -1,
      ongoingTxnProducerId: -1n,
      ongoingTxnProducerEpoch: -1,
    }) };
  };

  await client.ensureProducerIdentity();

  assert.equal(attempts, 4);
  assert.equal(client.producerId, 29n);
  assert.equal(client.producerEpoch, 2);

  const permanentlyFailed = new KafkaClient({ brokers: ['broker-a:9092'], deliveryTimeoutMs: 5_000 });
  t.after(() => permanentlyFailed.disconnect());
  permanentlyFailed.apiVersionList = [{ apiKey: 22, minVersion: 0, maxVersion: 6 }];
  let permanentErrorAttempts = 0;
  permanentlyFailed.requestBootstrapBroker = async () => {
    permanentErrorAttempts += 1;
    return { body: encodeInitProducerIdResponse(6, {
      throttleTimeMs: 0,
      errorCode: 53,
      producerId: -1n,
      producerEpoch: -1,
      ongoingTxnProducerId: -1n,
      ongoingTxnProducerEpoch: -1,
    }) };
  };
  await assert.rejects(permanentlyFailed.ensureProducerIdentity(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 53);
  assert.equal(permanentErrorAttempts, 1);
});

test('idempotent producer identity retries transient controller allocation errors', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], deliveryTimeoutMs: 5_000 });
  t.after(() => client.disconnect());
  client.apiVersionList = [{ apiKey: 22, minVersion: 0, maxVersion: 6 }];
  const errors = [notController, brokerNotAvailable, requestTimedOut, 0];
  let attempts = 0;
  client.requestBootstrapBroker = async () => {
    const errorCode = errors[attempts++];
    assert.notEqual(errorCode, undefined);
    return { body: encodeInitProducerIdResponse(6, {
      throttleTimeMs: 0, errorCode,
      producerId: errorCode === 0 ? 29n : -1n,
      producerEpoch: errorCode === 0 ? 0 : -1,
      ongoingTxnProducerId: -1n, ongoingTxnProducerEpoch: -1,
    }) };
  };
  await client.ensureProducerIdentity();
  assert.equal(attempts, errors.length);
  assert.equal(client.producerId, 29n);
});

test('transaction producer identity retries coordinator startup errors through the delivery deadline', async (t) => {
  const client = new KafkaClient({
    brokers: ['broker-a:9092'],
    transactionalId: 'transaction-retry',
    deliveryTimeoutMs: 5_000,
  });
  t.after(() => client.disconnect());
  client.apiVersionList = [{ apiKey: 22, minVersion: 0, maxVersion: 6 }];
  client.transactionCoordinator = brokers[1];
  let lookupAttempts = 0;
  let initProducerIdAttempts = 0;
  client.requestBootstrapBroker = async (apiKey, versions) => {
    assert.equal(apiKey, 10);
    assert.deepEqual(versions, { minimum: 1, maximum: 1 });
    lookupAttempts += 1;
    return { body: encodeFindCoordinatorResponseV1(0, brokers[1]) };
  };
  client.requestBroker = async (target, apiKey, versions) => {
    assert.deepEqual(target, brokers[1]);
    assert.equal(apiKey, 22);
    assert.deepEqual(versions, { minimum: 6, maximum: 6 });
    initProducerIdAttempts += 1;
    const errorCode = [14, 15, 16, 14, 15, 16, 0][initProducerIdAttempts - 1];
    assert.notEqual(errorCode, undefined);
    return { body: encodeInitProducerIdResponse(6, {
      throttleTimeMs: 0,
      errorCode,
      producerId: errorCode === 0 ? 19n : -1n,
      producerEpoch: errorCode === 0 ? 4 : -1,
      ongoingTxnProducerId: -1n,
      ongoingTxnProducerEpoch: -1,
    }) };
  };
  routeVersionedBrokerRequestsToMock(client);

  await client.ensureProducerIdentity();

  assert.equal(initProducerIdAttempts, 7);
  assert.equal(lookupAttempts, 6);
  assert.equal(client.producerId, 19n);
  assert.equal(client.producerEpoch, 4);
});

test('transaction coordinator lookup caches successful routes and reports lookup failures', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'transaction-a' });
  t.after(() => client.disconnect());
  const calls = [];
  client.requestBootstrapBroker = async (apiKey, versions, body) => {
    calls.push({ apiKey, versions, body });
    return { body: encodeFindCoordinatorResponseV1(0, brokers[1]) };
  };

  assert.deepEqual(await client.findTransactionCoordinator(), brokers[1]);
  assert.deepEqual(await client.findTransactionCoordinator(), brokers[1]);
  assert.equal(calls.length, 1);
  assert.equal(calls[0]?.apiKey, 10);
  assert.deepEqual(calls[0]?.versions, { minimum: 1, maximum: 1 });

  const failed = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'transaction-failed' });
  t.after(() => failed.disconnect());
  failed.requestBootstrapBroker = async () => ({ body: encodeFindCoordinatorResponseV1(15, brokers[0]) });
  await assert.rejects(failed.findTransactionCoordinator(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 15);

  const unconfigured = new KafkaClient({ brokers: ['broker-a:9092'] });
  t.after(() => unconfigured.disconnect());
  await assert.rejects(unconfigured.findTransactionCoordinator(), /Configure transactionalId/u);
});

test('transaction partition registration caches successes and reports incomplete or failed results', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'transaction-a' });
  t.after(() => client.disconnect());
  client.apiVersionList = [{ apiKey: 24, minVersion: 0, maxVersion: 3 }];
  client.producerId = 7n;
  client.producerEpoch = 2;
  client.transactionCoordinator = brokers[0];
  const requests = [];
  client.requestBroker = async (target, apiKey, versions, body) => {
    assert.deepEqual(target, brokers[0]);
    assert.equal(apiKey, 24);
    assert.deepEqual(versions, { minimum: 3, maximum: 3 });
    requests.push(decodeAddPartitionsToTxnRequest(3, body));
    return { body: encodeAddPartitionsToTxnResponse(3, [{
      name: 'events', partitions: [{ partitionIndex: 2, errorCode: 0 }],
    }]) };
  };
  routeVersionedBrokerRequestsToMock(client);

  await client.addTransactionalPartition('events', 2);
  await client.addTransactionalPartition('events', 2);
  assert.equal(requests.length, 1);
  assert.deepEqual(requests[0], {
    transactionalId: 'transaction-a',
    producerId: 7n,
    producerEpoch: 2,
    topics: [{ name: 'events', partitions: [2] }],
  });

  client.transactionPartitions.clear();
  client.requestBroker = async () => ({ body: encodeAddPartitionsToTxnResponse(3, []) });
  await assert.rejects(client.addTransactionalPartition('events', 2), /omitted events partition 2/u);
  client.requestBroker = async () => ({ body: encodeAddPartitionsToTxnResponse(3, [{
    name: 'events', partitions: [{ partitionIndex: 2, errorCode: 3 }],
  }]) });
  await assert.rejects(client.addTransactionalPartition('events', 2),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 3);

  const invalidIdentity = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'transaction-a' });
  t.after(() => invalidIdentity.disconnect());
  await assert.rejects(invalidIdentity.addTransactionalPartition('events', 2), /identity is not initialized/u);
});

test('transaction partition registration retries CONCURRENT_TRANSACTIONS', async (t) => {
  const client = new KafkaClient({
    brokers: ['broker-a:9092'],
    transactionalId: 'transaction-retry',
    deliveryTimeoutMs: 2_000,
  });
  t.after(() => client.disconnect());
  client.apiVersionList = [{ apiKey: 24, minVersion: 0, maxVersion: 3 }];
  client.producerId = 7n;
  client.producerEpoch = 2;
  client.transactionCoordinator = brokers[0];
  let attempts = 0;
  client.requestBroker = async () => {
    attempts += 1;
    return { body: encodeAddPartitionsToTxnResponse(3, [{
      name: 'events', partitions: [{ partitionIndex: 2, errorCode: attempts < 4 ? 51 : 0 }],
    }]) };
  };
  routeVersionedBrokerRequestsToMock(client);

  await client.addTransactionalPartition('events', 2);

  assert.equal(attempts, 4);
  assert.equal(client.transactionPartitions.has('["events",2]'), true);
});

test('transactional partition registration refreshes a stale coordinator route', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'transaction-a' });
  t.after(() => client.disconnect());
  client.apiVersionList = [{ apiKey: 24, minVersion: 0, maxVersion: 3 }];
  client.producerId = 7n;
  client.producerEpoch = 2;
  client.transactionCoordinator = brokers[0];
  let lookups = 0;
  client.requestBootstrapBroker = async (apiKey) => {
    assert.equal(apiKey, 10);
    lookups += 1;
    return { body: encodeFindCoordinatorResponseV1(0, brokers[1]) };
  };
  const targets = [];
  client.requestBroker = async (target, apiKey, versions, body) => {
    assert.equal(apiKey, 24);
    targets.push(target.nodeId);
    const request = decodeAddPartitionsToTxnRequest(versions.maximum, body);
    assert.equal(request.transactionalId, 'transaction-a');
    const errorCode = targets.length === 1 ? 16 : 0;
    return { body: encodeAddPartitionsToTxnResponse(versions.maximum, [{
      name: 'events', partitions: [{ partitionIndex: 2, errorCode }],
    }]) };
  };
  routeVersionedBrokerRequestsToMock(client);

  await client.addTransactionalPartition('events', 2);
  assert.deepEqual(targets, [1, 2]);
  assert.equal(lookups, 1);
  assert.equal(client.transactionPartitions.has('["events",2]'), true);
});

test('transaction completion retries temporary marker delivery failures', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'transaction-retry' });
  t.after(() => client.disconnect());
  client.apiVersionList = [{ apiKey: 26, minVersion: 0, maxVersion: 5 }];
  client.finalizedFeatures = [{ name: 'transaction.version', maxVersionLevel: 2 }];
  client.transactionV2Enabled = true;
  client.producerId = 7n;
  client.producerEpoch = 2;
  client.transactionCoordinator = brokers[0];
  const errors = [8, 7, 51, 0];
  const requests = [];
  client.requestBroker = async (_target, _apiKey, versions, body) => {
    requests.push(decodeEndTxnRequest(versions.maximum, body));
    return { body: encodeEndTxnResponse(versions.maximum, errors.shift(), 0, 8n, 3) };
  };
  routeVersionedBrokerRequestsToMock(client);
  client.beginTransaction();
  client.transactionHasOperations = true;
  await client.commitTransaction();
  assert.equal(requests.length, 4);
  assert.ok(requests.every((request) => request.committed && request.producerId === 7n && request.producerEpoch === 2));
  assert.equal(client.transactionActive, false);
});

test('transaction commit updates producer state and abort clears a failed transaction', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'transaction-a' });
  t.after(() => client.disconnect());
  client.apiVersionList = [{ apiKey: 26, minVersion: 0, maxVersion: 5 }];
  client.finalizedFeatures = [{ name: 'transaction.version', maxVersionLevel: 2 }];
  client.transactionV2Enabled = true;
  client.producerId = 7n;
  client.producerEpoch = 2;
  client.transactionCoordinator = brokers[0];
  const requests = [];
  client.requestBroker = async (target, apiKey, versions, body) => {
    assert.deepEqual(target, brokers[0]);
    assert.equal(apiKey, 26);
    const version = versions.maximum;
    requests.push(decodeEndTxnRequest(version, body));
    return { body: encodeEndTxnResponse(version, 0, 0, 8n, 3) };
  };
  routeVersionedBrokerRequestsToMock(client);

  client.beginTransaction();
  client.transactionPartitions.add('["events",2]');
  client.transactionHasOperations = true;
  client.producerSequences.set('["events",2]', 5);
  await client.commitTransaction();
  assert.deepEqual(requests[0], {
    transactionalId: 'transaction-a', producerId: 7n, producerEpoch: 2, committed: true,
  });
  assert.equal(client.producerId, 8n);
  assert.equal(client.producerEpoch, 3);
  assert.equal(client.producerSequences.size, 0);
  assert.equal(client.transactionActive, false);
  assert.equal(client.transactionPartitions.size, 0);

  client.beginTransaction();
  client.transactionFailure = new Error('produce failed');
  client.transactionHasOperations = true;
  await assert.rejects(client.commitTransaction(), /produce failed/u);
  await client.abortTransaction();
  assert.equal(requests[1]?.committed, false);
  assert.equal(client.transactionActive, false);
  assert.equal(client.transactionFailure, undefined);

  client.beginTransaction();
  client.transactionHasOperations = true;
  client.requestBroker = async () => ({ body: encodeEndTxnResponse(5, 47, 0, 8n, 3) });
  await assert.rejects(client.commitTransaction(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 47);
  assert.equal(client.transactionActive, true);
});

test('a transaction upgrades its producer epoch before its first operation', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'upgrade' });
  t.after(() => client.disconnect());
  client.apiVersionList = [{ apiKey: 22, minVersion: 0, maxVersion: 6 }];
  client.producerId = 7n;
  client.producerEpoch = 2;
  client.transactionCoordinator = brokers[0];
  client.beginTransaction();
  client.finalizedFeatures = [{ name: 'transaction.version', maxVersionLevel: 2 }];
  client.producerSequences.set('["events",0]', 9);
  const requests = [];
  client.requestBroker = async (_target, apiKey, versions, body) => {
    assert.equal(apiKey, 22);
    requests.push(decodeInitProducerIdRequest(versions.maximum, body));
    return { body: encodeInitProducerIdResponse(versions.maximum, {
      throttleTimeMs: 0, errorCode: 0, producerId: 8n, producerEpoch: 3,
    }) };
  };
  routeVersionedBrokerRequestsToMock(client);
  await client.ensureProducerIdentity();
  assert.equal(requests.length, 1);
  assert.equal(requests[0].transactionalId, 'upgrade');
  assert.equal(requests[0].producerId, 7n);
  assert.equal(requests[0].producerEpoch, 2);
  assert.equal(client.producerId, 8n);
  assert.equal(client.producerEpoch, 3);
  assert.deepEqual(client.transactionProducerIdentity, { producerId: 8n, producerEpoch: 3 });
  assert.equal(client.producerSequences.size, 0);
  assert.equal(client.transactionV2ForCurrentTransaction, true);
  await client.ensureProducerIdentity();
  assert.equal(requests.length, 1);
  client.finalizedFeatures = [];
  await assert.rejects(client.ensureProducerIdentity(), /downgraded during an active transaction/u);
  assert.match(client.transactionFailure.message, /downgraded/u);
});

test('a failed transaction epoch bump clears the old producer identity', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'failed-upgrade' });
  t.after(() => client.disconnect());
  client.apiVersionList = [{ apiKey: 22, minVersion: 0, maxVersion: 6 }];
  client.producerId = 7n;
  client.producerEpoch = 2;
  client.transactionCoordinator = brokers[0];
  client.beginTransaction();
  client.finalizedFeatures = [{ name: 'transaction.version', maxVersionLevel: 2 }];
  client.producerSequences.set('["events",0]', 9);
  client.requestBroker = async () => ({ body: encodeInitProducerIdResponse(6, {
    throttleTimeMs: 0, errorCode: 47, producerId: -1n, producerEpoch: -1,
  }) });
  routeVersionedBrokerRequestsToMock(client);
  await assert.rejects(client.ensureProducerIdentity(), (error) => error instanceof KafkaBrokerError && error.errorCode === 47);
  assert.equal(client.producerId, undefined);
  assert.equal(client.producerEpoch, -1);
  assert.equal(client.producerSequences.size, 0);
  await assert.rejects(client.ensureProducerIdentity(), (error) => error === client.transactionFailure);
});

test('an existing transaction keeps its protocol after it has performed operations', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], transactionalId: 'legacy' });
  t.after(() => client.disconnect());
  client.producerId = 7n;
  client.producerEpoch = 2;
  client.beginTransaction();
  client.transactionHasOperations = true;
  client.finalizedFeatures = [{ name: 'transaction.version', maxVersionLevel: 2 }];
  await client.ensureProducerIdentity();
  assert.equal(client.transactionV2ForCurrentTransaction, false);
  assert.equal(client.producerEpoch, 2);
});

test('producer identity retries transport failures and preserves terminal errors', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'], deliveryTimeoutMs: 5_000 });
  t.after(() => client.disconnect());
  let attempts = 0;
  const body = Uint8Array.of(1);
  const response = { body: encodeInitProducerIdResponse(6, { throttleTimeMs: 0, errorCode: 0,
    producerId: 7n, producerEpoch: 0, ongoingTxnProducerId: -1n, ongoingTxnProducerEpoch: -1 }) };
  client.requestBootstrapBroker = async (_apiKey, _versions, request) => {
    assert.equal(request, body);
    if (++attempts === 1) {throw new KafkaTransportError('connection closed');}
    return response;
  };
  assert.equal(await client.requestIdempotentProducerIdentity(6, body, Date.now() + 5_000), response);
  assert.equal(attempts, 2);

  const failure = new Error('invalid response');
  client.requestBootstrapBroker = async () => {throw failure;};
  await assert.rejects(client.requestIdempotentProducerIdentity(6, body, Date.now() + 5_000),
    (error) => error === failure);
  await assert.rejects(client.requestIdempotentProducerIdentity(6, body, Date.now() - 1),
    /identity delivery deadline expired/u);
  await assert.rejects(client.sendIdempotently({ topic: 'events', messages: [] }, 1, Date.now() - 1),
    /produce delivery deadline expired/u);
  await assert.rejects(client.bumpTransactionalProducerEpoch(), /identity is not initialized/u);
});

test('producer reports metadata lost between lookup and request construction', async (t) => {
  const { client } = connectedClient([partition(0)], { idempotent: false, lingerMs: 0 });
  t.after(() => client.disconnect());
  client.topicMetadata = async () => {
    const metadata = client.metadataValue.topics[0];
    client.metadataValue = undefined;
    return metadata;
  };
  await assert.rejects(client.preparePartitionedProduce({ topic: 'events', messages: [{ value: 'v' }] },
    Date.now() + 1_000), /metadata is unavailable for Produce/u);
  assert.throws(() => client.createProduceMetadataInPartitionOrder('events', [1], new Map()),
    /omitted events partition 1/u);
});

test('an expired Produce batch returns its partitions without contacting the broker', async (t) => {
  const { client, requests } = connectedClient([partition(0)], { idempotent: false });
  t.after(() => client.disconnect());
  const partitions = [{ partition: 0, messages: [{ value: 'order' }] }];
  const result = await client.sendProduceBrokerBatch({ topic: 'events', messages: [] },
    { name: 'events' }, { broker: brokers[0], partitions }, 1_000, 1, Date.now() - 1);
  assert.equal(result.partitions, partitions);
  assert.deepEqual(result.results, []);
  assert.ok(result.retry instanceof KafkaTransportError);
  assert.match(result.retry.message, /delivery deadline expired/u);
  assert.deepEqual(requests, []);
});

test('idempotent sends stop before new partitions when the delivery deadline expires', async (t) => {
  let now = 1_700_000_000_000;
  t.mock.method(Date, 'now', () => now);
  const single = connectedClient([partition(0)], {idempotent: true, lingerMs: 0, deliveryTimeoutMs: 1_000});
  t.after(() => single.client.disconnect());
  single.client.producerId = 7n;
  single.client.producerEpoch = 2;
  const metadata = single.client.topicMetadata;
  single.client.topicMetadata = async (...args) => {
    const result = await metadata(...args);
    now += 1_001;
    return result;
  };
  await assert.rejects(single.client.send({topic: 'events', messages: [{value: 'first', partition: 0}]}),
    (error) => error instanceof KafkaTransportError && /delivery deadline expired/u.test(error.message));
  assert.deepEqual(single.requests, []);

  const distributed = distributedClient(6);
  const {client, requests} = distributed;
  t.after(() => client.disconnect());
  client.idempotent = true;
  client.deliveryTimeoutMs = 1_000;
  client.producerId = 7n;
  client.producerEpoch = 2;
  const produce = client.requestToBrokerWithVersion;
  client.requestToBrokerWithVersion = async (...args) => {
    const result = await produce(...args);
    now += 1_001;
    return result;
  };
  await assert.rejects(client.send({topic: 'events', messages: Array.from({length: 6}, (_, partition) =>
    ({value: 'record', partition}))}),
  (error) => error instanceof KafkaTransportError && /delivery deadline expired/u.test(error.message));
  assert.deepEqual(requests.map(({broker}) => broker.nodeId).sort(), [1, 2, 3, 4, 5]);
});

test('idempotent sends stop when metadata lookup consumes the delivery deadline', async (t) => {
  let now = 1_700_000_000_000;
  t.mock.method(Date, 'now', () => now);
  const {client, requests} = connectedClient([partition(0)], {idempotent: true, lingerMs: 0, deliveryTimeoutMs: 1_000});
  t.after(() => client.disconnect());
  client.producerId = 7n;
  client.producerEpoch = 2;
  const metadata = client.topicMetadata;
  let lookups = 0;
  client.topicMetadata = async (...args) => {
    const result = await metadata(...args);
    if (++lookups === 2) {now += 1_001;}
    return result;
  };

  await assert.rejects(client.send({topic: 'events', messages: [{value: 'first', partition: 0}]}),
    (error) => error instanceof KafkaTransportError && /delivery deadline expired/u.test(error.message));
  assert.equal(lookups, 2);
  assert.deepEqual(requests, []);
  assert.equal(client.producerId, undefined);
  assert.equal(client.pendingIdempotentBatches.size, 0);
});
