import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaShareDeadLetterQueue } from '../dist/broker/share-dead-letter-queue.js';
import { KafkaBrokerError } from '../dist/errors.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';

function queueFixture() {
  const state = {
    feature: 2, topic: 'dlq.orders', prefix: 'dlq.', copy: 'true', autoCreate: 'false',
    exists: true, enabled: 'true', described: [], created: [], sent: [], logs: [], metrics: [],
  };
  const batch = encodeRecordBatch([
    { key: 'a', value: 'one', headers: [{ key: 'source', value: 'original' }, { key: '__dlq.errors.group', value: 'old' }] },
    { key: 'b', value: 'two' },
  ], 1_000_000, { baseOffset: 10n });
  const sourceLog = {
    topic: 'orders', partition: 3, localLogStartOffset: 10n, highWatermark: 12n,
    fetch: async (offset) => { state.localOffset = offset; return { records: batch }; },
  };
  const logManager = {
    getFinalizedFeatureLevels: () => new Map([['share.version', state.feature]]),
    getDynamicConfigs: (type) => new Map(type === 32 ? [
      ['errors.deadletterqueue.topic.name', state.topic], ['errors.deadletterqueue.copy.record.enable', state.copy],
    ] : [['errors.deadletterqueue.topic.name.prefix', state.prefix], ['errors.deadletterqueue.auto.create.topics.enable', state.autoCreate]]),
    getTopicPartitionMetadata: () => state.exists ? [{ partition: 0 }, { partition: 1 }] : [],
    getTopicConfigValues: () => new Map(state.enabled === undefined ? [] : [['errors.deadletterqueue.group.enable', state.enabled]]),
    fetchRemotePartition: async (_, __, options) => { state.remoteOffset = options.offset; return { records: batch }; },
  };
  const queue = new KafkaShareDeadLetterQueue({
    logManager, brokers: [{ host: '::1', port: 9092 }], clientId: 'dlq', defaultPartitions: 2, defaultReplicationFactor: 1,
    onLog: (event) => state.logs.push(event), onMetric: (event) => state.metrics.push(event),
  });
  queue.client = {
    admin: {
      topics: {
        describeTopicPartitions: async ({ topics }) => {
          state.described.push(topics);
          return { topics: [{ name: topics[0], errorCode: 0, partitions: [{}, {}] }] };
        },
        createTopics: async ({ topics }) => {
          state.created.push(topics);
          return { topics: [{ name: topics[0].name, errorCode: 0 }] };
        },
      },
      configs: { describeConfigs: async () => ({ results: [{ resourceType: 2, resourceName: state.topic,
        errorCode: 0, configs: [{ name: 'errors.deadletterqueue.group.enable', value: 'true' }] }] }) },
    },
    send: async (request) => { state.sent.push(request); await state.sendGate; if (state.failSend) {throw new Error('send failed');} },
    disconnect: () => { state.disconnected = true; },
  };
  const entry = { groupId: 'workers', sourceTopic: 'orders', sourcePartition: 3, firstOffset: 10n,
    lastOffset: 11n, deliveryCount: 5, message: 'failed', sourceLog };
  return { queue, state, entry };
}

test('dead letters copy records, replace reserved headers and report metrics', async () => {
  const { queue, state, entry } = queueFixture();
  assert.equal(queue.isEnabledForGroup('workers'), true);
  await queue.enqueue(entry);
  assert.equal(state.localOffset, 10n);
  assert.equal(state.sent[0].topic, 'dlq.orders');
  const [first, second] = state.sent[0].messages;
  assert.equal(first.partition, 1);
  assert.equal(Buffer.from(first.key).toString(), 'a');
  assert.equal(Buffer.from(second.value).toString(), 'two');
  assert.deepEqual(first.headers.filter(({ key }) => key === '__dlq.errors.group').map(({ value }) => value), ['workers']);
  assert.equal(first.headers.find(({ key }) => key === '__dlq.errors.offset').value, '10');
  assert.ok(first.headers.some(({ key }) => key === 'source'));
  assert.deepEqual(state.metrics.map(({ name, value }) => [name, value]), [
    ['DeadLetterQueueTotalProduceRequestsPerSec', 1], ['DeadLetterQueueRecordCount', 2],
  ]);
  await queue.close();
  assert.equal(state.disconnected, true);
  await assert.rejects(queue.enqueue(entry), /closed/u);
});

test('dead letters read remote records and can omit record payloads', async () => {
  const { queue, state, entry } = queueFixture();
  entry.sourceLog.localLogStartOffset = 11n;
  state.enabled = undefined;
  await queue.enqueue(entry);
  assert.equal(state.remoteOffset, 10n);
  state.copy = 'false';
  await queue.enqueue({ ...entry, message: undefined });
  const message = state.sent[1].messages[0];
  assert.equal(message.key, null);
  assert.equal(message.value, null);
  assert.equal(message.headers.some(({ key }) => key === '__dlq.errors.message'), false);
  await queue.close();
});

test('dead-letter configuration failures and produce errors are surfaced', async () => {
  for (const [change, message] of [
    [(s) => { s.feature = 1; }, /share.version=2/u],
    [(s) => { s.topic = ''; }, /no dead-letter queue/u],
    [(s) => { s.topic = '__internal'; }, /invalid/u],
    [(s) => { s.prefix = 'other.'; }, /prefix/u],
    [(s) => { s.exists = false; }, /automatic creation is disabled/u],
    [(s) => { s.enabled = 'false'; }, /not enabled/u],
    [(s) => { s.failSend = true; }, /send failed/u],
  ]) {
    const { queue, state, entry } = queueFixture();
    change(state);
    await assert.rejects(queue.enqueue(entry), message);
    assert.equal(state.logs.length, 1);
    if (state.failSend) {
      assert.ok(state.metrics.some(({ name }) => name === 'DeadLetterQueueFailedProduceRequestsPerSec'));
    }
    await queue.close();
  }
});

test('topic creation is shared across writes and close waits for active writes', async () => {
  const { queue, state, entry } = queueFixture();
  state.exists = false;
  state.autoCreate = 'TRUE';
  let releaseCreate;
  const gate = new Promise((resolve) => { releaseCreate = resolve; });
  queue.client.admin.topics.createTopics = async ({ topics }) => {
    state.created.push(topics);
    await gate;
    return { topics: [{ name: topics[0].name, errorCode: 0 }] };
  };
  const writes = Array.from({ length: 6 }, () => queue.enqueue(entry));
  assert.equal(state.created.length, 1);
  const closing = queue.close();
  assert.equal(state.disconnected, undefined);
  releaseCreate();
  await Promise.all(writes);
  await closing;
  assert.equal(state.disconnected, true);
  assert.equal(state.sent.length, 6);
  assert.deepEqual(state.created[0][0].configs, [{ name: 'errors.deadletterqueue.group.enable', value: 'true' }]);
});

test('topic discovery retries a temporary broker error', async () => {
  const { queue, state, entry } = queueFixture();
  let attempts = 0;
  queue.client.admin.topics.describeTopicPartitions = async ({ topics }) => {
    attempts += 1;
    if (attempts === 1) {throw new KafkaBrokerError(5, 'Leader unavailable');}
    return { topics: [{ name: topics[0], errorCode: 0, partitions: [{}, {}] }] };
  };
  await queue.enqueue(entry);
  assert.equal(attempts, 2);
  assert.equal(state.sent.length, 1);
  await queue.close();
});

test('topic discovery handles incomplete and unsuccessful broker responses', async () => {
  for (const [topics, expected] of [
    [[], /omitted dead-letter queue topic/u],
    [[{ name: 'dlq.orders', errorCode: 42, partitions: [] }], /no available partitions/u],
  ]) {
    const { queue, state, entry } = queueFixture();
    queue.client.admin.topics.describeTopicPartitions = async () => ({ topics });
    await assert.rejects(queue.enqueue(entry), expected);
    assert.equal(state.sent.length, 0);
    await queue.close();
  }

  const { queue, state, entry } = queueFixture();
  let attempts = 0;
  queue.client.admin.topics.describeTopicPartitions = async () => ({ topics: [{
    name: 'dlq.orders', errorCode: attempts++ === 1 ? 5 : 0,
    partitions: attempts > 2 ? [{}, {}] : [],
  }] });
  await queue.enqueue(entry);
  assert.equal(attempts, 3);
  assert.equal(state.sent.length, 1);
  await queue.close();
});

test('topic creation retries broker responses and accepts an existing topic', async () => {
  for (const existing of [false, true]) {
    const { queue, state, entry } = queueFixture();
    state.exists = false;
    state.autoCreate = 'true';
    let attempts = 0;
    queue.client.admin.topics.createTopics = async ({ topics }) => {
      attempts += 1;
      let errorCode = existing ? 36 : 0;
      if (attempts === 1) {errorCode = 5;}
      return { topics: [{ name: topics[0].name, errorCode }] };
    };
    await queue.enqueue(entry);
    assert.equal(attempts, 2);
    assert.equal(state.sent.length, 1);
    await queue.close();
  }
});

test('topic creation reports missing responses and permanent errors without retrying', async () => {
  for (const response of [
    { topics: [] },
    { topics: [{ name: 'dlq.orders', errorCode: 42, errorMessage: 'Invalid request' }] },
  ]) {
    const { queue, state, entry } = queueFixture();
    state.exists = false;
    state.autoCreate = 'true';
    let attempts = 0;
    queue.client.admin.topics.createTopics = async () => {attempts += 1; return response;};
    await assert.rejects(queue.enqueue(entry), response.topics.length === 0 ? /omitted/u : /Invalid request/u);
    assert.equal(attempts, 1);
    assert.equal(state.sent.length, 0);
    await queue.close();
  }
});

test('the queue bounds concurrent writes and drains accepted entries on close', async () => {
  const { queue, state, entry } = queueFixture();
  const gate = Promise.withResolvers();
  const failure = new Error('write failed');
  let active = 0;
  let peak = 0;
  let completed = 0;
  queue.writeEntry = async ({ firstOffset }) => {
    active += 1;
    peak = Math.max(peak, active);
    try {
      await gate.promise;
      if (firstOffset === 6n) {throw failure;}
    } finally {
      active -= 1;
      completed += 1;
    }
  };

  const writes = Array.from({ length: 10_000 }, (_, index) =>
    queue.enqueue({ ...entry, firstOffset: BigInt(index) }));
  const settled = Promise.allSettled(writes);
  assert.equal(active, 4);
  await assert.rejects(queue.enqueue(entry), /at capacity/u);
  const closing = queue.close();
  await assert.rejects(queue.enqueue(entry), /closed/u);
  assert.equal(state.disconnected, undefined);
  gate.resolve();
  const results = await settled;
  await closing;
  assert.equal(completed, writes.length);
  assert.equal(peak, 4);
  assert.deepEqual(results.filter(({ status }) => status === 'rejected'), [{ status: 'rejected', reason: failure }]);
  assert.equal(state.logs.length, 1);
  assert.equal(state.logs[0].cause, failure);
  assert.equal(state.disconnected, true);
});

test('dead letters split batches at record and byte limits', async () => {
  const { queue, state, entry } = queueFixture();
  state.copy = 'false';
  await queue.enqueue({ ...entry, lastOffset: 1010n });
  assert.deepEqual(state.sent.map(({ messages }) => messages.length), [1000, 1]);
  assert.deepEqual(state.sent.flatMap(({ messages }) => messages.map(({ headers }) =>
    headers.find(({ key }) => key === '__dlq.errors.offset').value)),
  Array.from({ length: 1001 }, (_, index) => String(index + 10)));

  state.sent.length = 0;
  await queue.enqueue({ ...entry, message: 'x'.repeat(600_000) });
  assert.deepEqual(state.sent.map(({ messages }) => messages.length), [1, 1]);
  await queue.close();
});

test('unavailable source records still produce offset metadata', async () => {
  const { queue, state, entry } = queueFixture();
  entry.sourceLog.fetch = async () => {throw new Error('source unavailable');};
  await queue.enqueue(entry);
  assert.deepEqual(state.sent[0].messages.map(({ key, value, headers }) => [
    key, value, headers.find(({ key: name }) => name === '__dlq.errors.offset').value,
  ]), [[null, null, '10'], [null, null, '11']]);
  assert.deepEqual(state.logs, []);
  await queue.close();
});

test('dead letters copy successive batches across the remote and local log boundary', async () => {
  const { queue, state, entry } = queueFixture();
  const batch = (baseOffset, value) => encodeRecordBatch([{ key: value, value }], 1_000_000, { baseOffset });
  const reads = [];
  entry.sourceLog.localLogStartOffset = 11n;
  entry.sourceLog.highWatermark = 13n;
  entry.lastOffset = 12n;
  queue.options.logManager.fetchRemotePartition = async (_, __, { offset }) => {
    reads.push(['remote', offset]);
    return { records: batch(offset, 'remote') };
  };
  entry.sourceLog.fetch = async (offset) => {
    reads.push(['local', offset]);
    return { records: batch(offset, `local-${offset}`) };
  };

  await queue.enqueue(entry);
  assert.deepEqual(reads, [['remote', 10n], ['local', 11n], ['local', 12n]]);
  assert.deepEqual(state.sent[0].messages.map(({ value }) => Buffer.from(value).toString()),
    ['remote', 'local-11', 'local-12']);
  await queue.close();
});

test('dead letters retain offsets when a later source batch is unavailable', async () => {
  for (const unavailable of [null, { records: null }, { records: new Uint8Array() }, { oversizedBatch: true }]) {
    const { queue, state, entry } = queueFixture();
    const first = encodeRecordBatch([{ value: 'first' }], 1_000_000, { baseOffset: 10n });
    entry.sourceLog.fetch = async (offset) => offset === 10n ? { records: first } : unavailable;
    await queue.enqueue(entry);
    assert.deepEqual(state.sent[0].messages.map(({ value, headers }) => [
      value === null ? null : Buffer.from(value).toString(),
      headers.find(({ key }) => key === '__dlq.errors.offset').value,
    ]), [['first', '10'], [null, '11']]);
    await queue.close();
  }
});

test('dead letters stop reading when the source fails or returns an earlier batch', async () => {
  const earlierBatch = encodeRecordBatch([{ value: 'earlier' }], 1_000_000, { baseOffset: 9n });
  for (const fetch of [
    async () => {throw new Error('source unavailable');},
    async () => ({ records: earlierBatch }),
  ]) {
    const { queue, state, entry } = queueFixture();
    let reads = 0;
    entry.sourceLog.fetch = async () => {reads += 1; return fetch();};
    await queue.enqueue(entry);
    assert.equal(reads, 1);
    assert.deepEqual(state.sent[0].messages.map(({ value, headers }) => [value,
      headers.find(({ key }) => key === '__dlq.errors.offset').value]), [[null, '10'], [null, '11']]);
    await queue.close();
  }
});
