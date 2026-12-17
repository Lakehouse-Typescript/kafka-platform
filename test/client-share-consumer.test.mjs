import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaShareConsumer } from '../dist/client/kafka-share-consumer.js';

test('concurrent share consumer closes wait for one group leave', async () => {
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const failure = new Error('leave failed');
  let leaves = 0;
  const consumer = new KafkaShareConsumer({
    async shareGroupHeartbeat() {
      leaves += 1;
      await gate;
      throw failure;
    },
  }, { groupId: 'share-close-race' });
  consumer.joined = true;
  const first = consumer.close();
  let secondSettled = false;
  const second = consumer.close().finally(() => { secondSettled = true; });
  const results = Promise.allSettled([first, second]);
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(secondSettled, false);
  } finally {
    release();
  }
  const outcomes = await results;
  assert.deepEqual(outcomes.map(({ status }) => status), ['rejected', 'rejected']);
  assert.equal(outcomes[0].reason, failure);
  assert.equal(outcomes[1].reason, failure);
  assert.equal(leaves, 1);
  await consumer.close();
});

test('share consumer retains large fetched and renewed batches', async () => {
  const record = { topic: 'orders', partition: 0, offset: 0n };
  const previous = { topic: 'orders', partition: 0, offset: 1n };
  const records = Array(150_000).fill(record);
  const failure = new Error('fetch failed');

  function makeConsumer() {
    const consumer = new KafkaShareConsumer({
      async connectWithRole() {},
      async fetchMetadata() { return {}; },
    }, { groupId: 'large-batch', shareAcquireMode: 'record_limit', maxRecords: 2 });
    consumer.subscribedTopics = ['orders'];
    consumer.ensureHeartbeat = async () => {};
    consumer.resolveAssignment = () => new Map([[0, {}], [1, {}]]);
    consumer.commitPreviousPoll = async () => [];
    consumer.closeInactiveSessions = async () => {};
    consumer.assignmentsForFetch = () => [0, 1];
    return consumer;
  }

  for (const mode of ['success', 'fetch failure', 'partition failure']) {
    const consumer = makeConsumer();
    consumer.fetchFromBroker = async (index) => {
      if (index === 1 && mode === 'fetch failure') {throw failure;}
      return { records: index === 0 ? records : [], errors: index === 1 && mode === 'partition failure' ? [failure] : [] };
    };
    if (mode === 'success') {
      assert.equal((await consumer.pollOnce({ maxWaitMs: 0 })).length, 2);
      assert.equal(consumer.bufferedRecords.length, records.length - 2);
    } else {
      await assert.rejects(consumer.pollOnce({ maxWaitMs: 0 }), (error) => error === failure);
      assert.equal(consumer.bufferedRecords.length, records.length);
    }
  }

  const consumer = makeConsumer();
  consumer.bufferedRecords = [previous];
  consumer.commitPreviousPoll = async () => records;
  assert.deepEqual(await consumer.pollOnce({ maxWaitMs: 0 }), [record, record]);
  assert.equal(consumer.bufferedRecords.at(-1), previous);
});
