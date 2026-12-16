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
