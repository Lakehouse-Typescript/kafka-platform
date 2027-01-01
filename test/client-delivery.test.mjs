import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaBrokerConnectionError } from '../dist/client/kafka-client-shared.js';
import { KafkaBrokerError, KafkaDeliveryTimeoutError, KafkaTransportError } from '../dist/errors.js';

const record = { topic: 'orders', messages: [{ value: 'order' }] };
const broker = { nodeId: 1, host: 'broker', port: 9092 };

function producer(t, options = {}) {
  const client = new KafkaClient({ brokers: ['broker:9092'], lingerMs: 0, ...options });
  t.after(() => client.disconnect());
  client.state = 'connected';
  client.connection = { connected: true, close() { this.connected = false; } };
  client.metadataValue = {
    brokers: [broker],
    topics: [{ name: record.topic, errorCode: 0, partitions: [{ partitionIndex: 0, leaderId: 1, errorCode: 0 }] }],
  };
  client.producerId = 7n;
  client.producerEpoch = 0;
  return client;
}

function observe(operation) {
  const result = {};
  operation.then((value) => { result.value = value; }, (error) => { result.error = error; });
  return result;
}

for (const idempotent of [true, false]) {
  test(`linger uses the remaining delivery budget with idempotent=${idempotent}`, async (t) => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1_000 });
    const client = producer(t, { lingerMs: 60_000, deliveryTimeoutMs: 100, idempotent });
    const requests = t.mock.method(client, 'requestToBrokerWithVersion', async () => assert.fail('late Produce'));
    const metadata = client.topicMetadata.bind(client);
    client.topicMetadata = async (...args) => {
      t.mock.timers.tick(60);
      return metadata(...args);
    };
    const result = observe(client.send(record));
    await nextTurn();
    t.mock.timers.tick(39);
    await nextTurn();
    assert.deepEqual(result, {});
    t.mock.timers.tick(1);
    await nextTurn();
    assert.ok(result.error instanceof KafkaTransportError);
    assert.match(result.error.message, /delivery deadline expired/u);
    assert.equal(requests.mock.callCount(), 0);
    assert.equal(client.pendingBufferedProduceBatches.size, 0);
    assert.equal(client.producerBufferedBytes, 0);
    await client.flush();
  });

  test(`disconnect interrupts Produce backoff with idempotent=${idempotent}`, async (t) => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
    const client = producer(t, { idempotent });
    client.fetchMetadata = async () => client.metadataValue;
    const requests = t.mock.method(client, 'requestToBrokerWithVersion', async () => {
      throw new KafkaBrokerConnectionError(1, new Error('offline'));
    });
    const result = observe(client.send(record));
    await nextTurn();
    assert.equal(requests.mock.callCount(), 1);
    assert.deepEqual(result, {});
    client.disconnect();
    await nextTurn();
    assert.ok(result.error instanceof KafkaTransportError);
    assert.equal(client.pendingIdempotentBatches.size, 0);
    assert.equal(client.producerBufferedBytes, 0);
    await client.flush();
    t.mock.timers.tick(120_000);
    await nextTurn();
    assert.equal(requests.mock.callCount(), 1);
  });
}

test('disconnect during metadata lookup keeps a send out of the linger queue', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
  const client = producer(t, { lingerMs: 60_000 });
  const { promise, resolve } = Promise.withResolvers();
  client.topicMetadata = () => promise;
  const result = observe(client.send(record));
  await nextTurn();
  client.disconnect();
  resolve(client.metadataValue.topics[0]);
  await nextTurn();
  assert.equal(client.pendingBufferedProduceBatches.size, 0);
  assert.ok(result.error instanceof KafkaTransportError);
  await client.flush();
});

for (const stage of ['bootstrap', 'metadata', 'leader']) {
  test(`disconnect releases a send waiting for a stalled ${stage} request`, async (t) => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
    const client = producer(t, { idempotent: false });
    const stalled = new Promise(() => {});
    if (stage === 'bootstrap') {
      client.state = 'connecting';
      client.connectionTask = stalled;
    } else if (stage === 'metadata') {
      client.metadataValue.topics = [];
      client.apiVersionList = [{ apiKey: 3, minVersion: 0, maxVersion: 9 }];
      client.connection.request = () => stalled;
    } else {
      client.connectionForBroker = () => stalled;
    }
    const result = observe(client.send(record));
    await nextTurn();
    assert.deepEqual(result, {});
    client.disconnect();
    await nextTurn();
    assert.ok(result.error instanceof KafkaTransportError);
    assert.match(result.error.message, /closed/u);
    await client.flush();
    assert.equal(client.producerBufferedBytes, 0);
  });
}

for (const idempotent of [true, false]) {
  test(`delivery exhaustion preserves the last connection failure with idempotent=${idempotent}`, async (t) => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 });
    const client = producer(t, { deliveryTimeoutMs: 100, idempotent });
    const failure = new KafkaBrokerConnectionError(1, new Error('lost acknowledgement'));
    client.fetchMetadata = async () => client.metadataValue;
    client.requestToBrokerWithVersion = async () => { throw failure; };
    const result = observe(client.send(record));
    await nextTurn();
    assert.deepEqual(result, {});
    t.mock.timers.tick(100);
    await nextTurn();
    assert.ok(result.error instanceof KafkaDeliveryTimeoutError);
    assert.ok(result.error instanceof KafkaTransportError);
    assert.equal(result.error.deliveryTimeoutMs, 100);
    assert.equal(result.error.outcome, 'unknown');
    assert.equal(result.error.cause, failure);
    assert.equal(client.producerBufferedBytes, 0);
  });
}

test('coalesced calls share the earliest batch deadline and its cause', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 });
  const client = producer(t, { lingerMs: 20, deliveryTimeoutMs: 100 });
  const failure = new KafkaBrokerConnectionError(1, new Error('lost acknowledgement'));
  client.fetchMetadata = async () => client.metadataValue;
  client.requestToBrokerWithVersion = async () => { throw failure; };
  const first = observe(client.send(record));
  await nextTurn();
  t.mock.timers.tick(10);
  const second = observe(client.send(record));
  await nextTurn();
  t.mock.timers.tick(10);
  await nextTurn();
  t.mock.timers.tick(80);
  await nextTurn();
  for (const result of [first, second]) {
    assert.ok(result.error instanceof KafkaDeliveryTimeoutError);
    assert.equal(result.error.cause, failure);
  }
});

for (const acks of [-1, 1, 0]) {
  test(`a stalled leader connection cannot send after the deadline with acks=${acks}`, async (t) => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
    const client = producer(t, { deliveryTimeoutMs: 100 });
    const opening = Promise.withResolvers();
    const connect = t.mock.method(client, 'connectionForBroker', () => opening.promise);
    const write = t.mock.fn(async () => assert.fail('late Produce'));
    const result = observe(client.send({ ...record, acks }));
    await nextTurn();
    assert.equal(connect.mock.callCount(), 1);
    t.mock.timers.tick(100);
    await nextTurn();
    assert.ok(result.error instanceof KafkaTransportError);
    assert.match(result.error.message, /delivery deadline expired/u);
    assert.equal(client.producerBufferedBytes, 0);
    opening.resolve({
      apiVersions: [{ apiKey: 0, minVersion: 3, maxVersion: 9 }],
      connection: { connected: true, request: write, send: write },
    });
    await nextTurn();
    assert.equal(write.mock.callCount(), 0);
    await client.flush();
  });
}

test('a transaction coordinator lookup and the following request share one deadline', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
  const client = producer(t, { transactionalId: 'orders-txn', deliveryTimeoutMs: 100 });
  client.lookupTransactionCoordinator = async () => {
    t.mock.timers.tick(70);
    return broker;
  };
  const opening = t.mock.method(client, 'connectionForBroker', () => new Promise(() => {}));
  const result = observe(client.initTransactions());
  await nextTurn();
  assert.equal(opening.mock.calls[0].arguments[2], 30);
  t.mock.timers.tick(30);
  await nextTurn();
  assert.ok(result.error instanceof KafkaTransportError);
  assert.match(result.error.message, /delivery deadline expired/u);
});

test('a later send can reuse a connection after the first waiter times out', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
  const client = producer(t, { idempotent: false, deliveryTimeoutMs: 100 });
  const opening = Promise.withResolvers();
  const connect = t.mock.method(client, 'connectionForBroker', () => opening.promise);
  const first = observe(client.send({ ...record, acks: 0 }));
  await nextTurn();
  t.mock.timers.tick(60);
  const second = client.send({ ...record, acks: 0 });
  await nextTurn();
  assert.equal(connect.mock.callCount(), 2);
  t.mock.timers.tick(50);
  await nextTurn();
  assert.ok(first.error instanceof KafkaTransportError);
  const send = t.mock.fn(async () => {});
  opening.resolve({
    apiVersions: [{ apiKey: 0, minVersion: 3, maxVersion: 9 }],
    connection: { connected: true, send },
  });
  assert.deepEqual(await second, [{ topic: 'orders', partition: 0, baseOffset: null }]);
  assert.equal(send.mock.callCount(), 1);
  assert.equal(send.mock.calls[0].arguments[0].timeoutMs, 50);
  assert.equal(send.mock.calls[0].arguments[0].deliveryDeadlineMs, 160);
});

test('the deadline is checked before writing even while the event loop is busy', async (t) => {
  let now = 1_000;
  t.mock.method(Date, 'now', () => now);
  const client = producer(t, { deliveryTimeoutMs: 100 });
  const send = t.mock.fn(async () => {});
  client.connectionForBroker = async () => {
    now += 100;
    return {
      apiVersions: [{ apiKey: 0, minVersion: 3, maxVersion: 9 }],
      connection: { connected: true, send },
    };
  };
  await assert.rejects(client.send({ ...record, acks: 0 }), /delivery deadline expired/u);
  assert.equal(send.mock.callCount(), 0);
});

for (const stage of ['bootstrap', 'metadata', 'producer ID', 'transaction coordinator', 'group coordinator']) {
  test(`disconnect interrupts retries during ${stage} lookup`, async (t) => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
    const client = producer(t, stage.endsWith('coordinator') ? { transactionalId: 'orders-txn' } : {});
    const offline = async () => { throw new KafkaTransportError('offline'); };
    let run = () => client.send(record);
    let failedRequest;
    if (stage === 'bootstrap') {
      failedRequest = t.mock.method(client, 'connectInternal', offline);
    } else if (stage === 'metadata') {
      client.metadataValue.topics = [];
      failedRequest = t.mock.method(client, 'fetchMetadata', offline);
    } else if (stage === 'producer ID') {
      client.producerId = undefined;
      client.apiVersionList = [{ apiKey: 22, minVersion: 0, maxVersion: 6 }];
      failedRequest = t.mock.method(client, 'requestBootstrapBroker', offline);
    } else if (stage === 'transaction coordinator') {
      failedRequest = t.mock.method(client, 'lookupTransactionCoordinator', offline);
      run = () => client.initTransactions();
    } else {
      client.beginTransaction();
      client.addOffsetsToTransaction = async () => {};
      failedRequest = t.mock.method(client, 'findBootstrapGroupCoordinator', offline);
      run = () => client.sendOffsetsToTransaction('orders-group', [{ topic: 'orders', partition: 0, offset: 1n }]);
    }
    const result = observe(run());
    await nextTurn();
    assert.equal(failedRequest.mock.callCount(), 1);
    assert.deepEqual(result, {});
    await client.disconnectAsync();
    await nextTurn();
    assert.ok(result.error instanceof KafkaTransportError);
    assert.match(result.error.message, /closed/u);
    await client.flush();
  });
}

test('an expired group coordinator retry keeps the last broker error', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1_000 });
  const client = producer(t, { transactionalId: 'orders-txn', deliveryTimeoutMs: 100 });
  client.beginTransaction();
  client.addOffsetsToTransaction = async () => {};
  const unavailable = new KafkaBrokerError(15, 'Coordinator unavailable');
  const lookup = client.findBootstrapGroupCoordinator.bind(client);
  let attempts = 0;
  client.findBootstrapGroupCoordinator = async (...args) => {
    if (++attempts === 1) { throw unavailable; }
    // The loop admitted a retry, but the deadline passed before the lookup started.
    t.mock.timers.tick(75);
    return lookup(...args);
  };
  const request = t.mock.method(client, 'requestBootstrapBroker', async () => assert.fail('late lookup'));
  const result = observe(client.sendOffsetsToTransaction('orders-group', [{ topic: 'orders', partition: 0, offset: 1n }]));
  await nextTurn();
  t.mock.timers.tick(25);
  await nextTurn();
  assert.equal(attempts, 2);
  assert.equal(request.mock.callCount(), 0);
  assert.equal(result.error, unavailable);
  assert.equal(client.transactionFailure, unavailable);
});
