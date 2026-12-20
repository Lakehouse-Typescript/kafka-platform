import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsThreadFailureRuntime, replaceKafkaStreamsThread } from '../dist/streams/streams-thread-failure-runtime.js';

function fixture(groupProtocol, patterns, guarantee, failCleanup = false) {
  const events = [];
  const warnings = [];
  const failure = new Error('cleanup failed');
  const worker = { async disconnectAsync() {events.push('disconnect worker'); if (failCleanup) {throw failure;}} };
  const producer = { async disconnectAsync() {events.push('disconnect producer');} };
  const consumer = { async close(options) {events.push(['close', options]); if (failCleanup) {throw failure;}} };
  const replacement = {
    async assign(partitions) {events.push(['assign', partitions]);},
    subscribePattern(pattern) {events.push(['pattern', pattern]);},
    async subscribe(topics) {events.push(['subscribe', topics]);},
  };
  const options = {
    threadIndex: 0, applicationId: 'app', clientOptions: { brokers: ['localhost:9092'] },
    groupProtocol, processingGuarantee: guarantee, streamThreadCount: 2,
    sourceTopicPatterns: patterns, sourceTopics: ['orders'], physicalTopicName: (name) => `physical-${name}`,
    consumers: [consumer], workerClients: [worker], producerClients: [producer],
    transactionClients: new Map([[0, { client: producer, id: 'previous', active: true }]]),
    processingControl: { replaceConsumer(index, value) {assert.equal(value, replacement); events.push(['replace', index]);} },
    createConsumer() {return replacement;},
    consumerAssignments: () => [{ topic: 'orders', partition: 0 }, { topic: 'orders', partition: 1 }],
    async abortTransaction(index) {events.push(['abort', index]); if (failCleanup) {throw failure;}},
    async createTransactionClient(index) {events.push(['transaction', index]); return producer;},
    onWarning(message, cause) {warnings.push([message, cause]);},
  };
  return { options, events, warnings, failure, replacement };
}

test('thread replacement restores classic, pattern and Streams subscriptions', async () => {
  for (const [protocol, patterns, guarantee] of [
    ['classic', [], 'at_least_once'], ['classic', ['orders-.*'], 'exactly_once_v2'], ['streams', [], 'exactly_once_v2'],
  ]) {
    const { options, events, warnings, replacement } = fixture(protocol, patterns, guarantee);
    assert.equal(await replaceKafkaStreamsThread(options), replacement);
    try {
      assert.equal(options.transactionClients.has(0), false);
      assert.deepEqual(events.slice(0, 4), [
        ['abort', 0], ['close', { groupMembershipOperation: 'DEFAULT' }], 'disconnect worker', 'disconnect producer',
      ]);
      assert.deepEqual(warnings, []);
      if (protocol === 'streams') {
        assert.deepEqual(events.at(-1), ['assign', [{ topic: 'orders', partition: 0 }]]);
      } else if (patterns.length) {
        assert.equal(events.at(-1)[0], 'pattern');
      } else {
        assert.deepEqual(events.at(-1), ['subscribe', ['physical-orders']]);
        assert.ok(options.producerClients[0] !== undefined);
      }
    } finally {
      await options.workerClients[0].disconnectAsync();
      if (guarantee === 'at_least_once') {await options.producerClients[0].disconnectAsync();}
    }
  }
});

test('thread replacement reports cleanup failures and continues replacing the worker', async () => {
  const { options, warnings, failure, replacement } = fixture('classic', [], 'exactly_once_v2', true);
  assert.equal(await replaceKafkaStreamsThread(options), replacement);
  try {
    assert.equal(warnings.length, 3);
    assert.ok(warnings.every(([, cause]) => cause === failure));
    assert.match(warnings[0][0], /transaction abort/u);
    assert.match(warnings[1][0], /consumer close/u);
    assert.match(warnings[2][0], /client disconnect/u);
  } finally {
    await options.workerClients[0].disconnectAsync();
  }
});

test('thread replacement sends cleanup warnings to the configured log handler', async () => {
  const { options, failure, replacement } = fixture('classic', [], 'exactly_once_v2', true);
  const logs = [];
  const runtime = new KafkaStreamsThreadFailureRuntime({ ...options, getStreamThreadCount: () => 2,
    clientOptions: { ...options.clientOptions, onLog: (event) => logs.push(event) } });
  assert.equal(await runtime.replace(0), replacement);
  try {
    assert.equal(logs.length, 3);
    assert.ok(logs.every(({ level, component, loggerName, cause }) =>
      level === 'warn' && component === 'client' && loggerName === 'KafkaStreams' && cause === failure));
    assert.match(logs[0].message, /transaction abort/u);
  } finally {
    await options.workerClients[0].disconnectAsync();
  }
});
