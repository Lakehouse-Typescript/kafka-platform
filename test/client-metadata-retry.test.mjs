import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';

function createClient(t) {
  const client = new KafkaClient({ brokers: ['127.0.0.1:9092'], metadataRefreshIntervalMs: 0 });
  t.after(() => client.disconnect());
  return client;
}

test('delivery connection retries transient failures and stops on protocol errors', async (t) => {
  const client = createClient(t);
  let attempts = 0;
  client.connectInternal = async (_deadline, role) => {
    assert.equal(role, 'producer');
    if (++attempts === 1) {throw new KafkaTransportError('temporarily unavailable');}
    if (attempts === 2) {throw new AggregateError([new KafkaTransportError('unavailable')]);}
  };
  await client.connectForDeliveryDeadline(Date.now() + 5_000);
  assert.equal(attempts, 3);

  const failure = new KafkaProtocolError('invalid response');
  client.connectInternal = async () => {attempts += 1; throw failure;};
  await assert.rejects(client.connectForDeliveryDeadline(Date.now() + 5_000), (error) => error === failure);
  assert.equal(attempts, 4);
  await assert.rejects(client.connectForDeliveryDeadline(Date.now() - 1), /delivery deadline expired/u);
  assert.equal(attempts, 4);
});

test('delivery connection preserves the last failure when its deadline expires or the client closes', async (t) => {
  const client = createClient(t);
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const failure = new KafkaTransportError('connection lost');
  client.connectInternal = async () => {now += 101; throw failure;};
  await assert.rejects(client.connectForDeliveryDeadline(now + 100), (error) => error === failure);
  client.connectInternal = async () => {client.disconnect(); throw failure;};
  await assert.rejects(client.connectForDeliveryDeadline(now + 100), (error) => error === failure);
});

test('metadata fallback preserves broker failures and respects the shared deadline', async (t) => {
  const client = createClient(t);
  const brokers = [1, 2].map((nodeId) => ({ nodeId, host: `broker-${nodeId}`, port: 9092 }));
  client.metadataValue = { brokers, topics: [] };
  await assert.rejects(client.fetchMetadata(undefined, undefined, 'false'), KafkaProtocolError);
  await assert.rejects(client.fetchMetadata(undefined, 0), KafkaProtocolError);
  const failures = ['bootstrap', 'broker-1', 'broker-2'].map((name) => new KafkaTransportError(name));
  client.connect = async () => {throw failures[0];};
  client.requestToBrokerWithVersion = async (broker) => {throw failures[broker.nodeId];};
  await assert.rejects(client.fetchMetadata(), (error) => {
    assert.ok(error instanceof AggregateError);
    assert.deepEqual(error.errors, failures);
    return true;
  });
  assert.equal(client.metadataRequestsInFlight, 0);

  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  client.connectInternal = async () => {now += 101; throw failures[0];};
  await assert.rejects(client.fetchMetadata(undefined, 100), (error) => error instanceof KafkaTransportError &&
    /Metadata request timed out/u.test(error.message) && error.cause instanceof AggregateError);
  assert.equal(client.metadataRequestsInFlight, 0);
});

test('metadata fallback rejects incomplete broker responses without trying another broker', async (t) => {
  const client = createClient(t);
  client.metadataValue = { brokers: [1, 2].map((nodeId) => ({ nodeId, host: 'localhost', port: 9092 })), topics: [] };
  client.connect = async () => {throw new KafkaTransportError('bootstrap unavailable');};
  const attempts = [];
  client.requestToBrokerWithVersion = async (broker) => {attempts.push(broker.nodeId); return {apiVersion: 0};};
  await assert.rejects(client.fetchMetadata(), /no Metadata response/u);
  assert.deepEqual(attempts, [1]);
});

test('produce metadata retries transient failures and preserves protocol errors', async (t) => {
  const client = createClient(t);
  const topic = { name: 'events', errorCode: 0, partitions: [{ partitionIndex: 0, leaderId: 1 }] };
  let attempts = 0;
  client.fetchMetadata = async (topics, timeoutMs) => {
    assert.deepEqual(topics, ['events']);
    assert.ok(timeoutMs > 0 && timeoutMs <= 5_000);
    if (++attempts === 1) {
      throw new AggregateError([new AggregateError([new KafkaTransportError('connection lost')])]);
    }
    client.metadataValue = { brokers: [], topics: [topic] };
    return client.metadataValue;
  };
  assert.equal(await client.topicMetadata('events', Date.now() + 5_000), topic);
  assert.equal(attempts, 2);

  const failure = new AggregateError([new KafkaTransportError('connection lost'), new KafkaProtocolError('invalid')]);
  client.fetchMetadata = async () => {throw failure;};
  await assert.rejects(client.refreshTopicMetadata('other', Date.now() + 5_000), (error) => error === failure);
});

test('produce metadata stops retrying at its deadline', async (t) => {
  const client = createClient(t);
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const failure = new KafkaTransportError('connection lost');
  client.fetchMetadata = async () => {now += 101; throw failure;};
  await assert.rejects(client.refreshTopicMetadata('events', now + 100), (error) => error === failure);
});
