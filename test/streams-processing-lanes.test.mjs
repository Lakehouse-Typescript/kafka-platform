import assert from 'node:assert/strict';
import test from 'node:test';
import { mergeKafkaStreamsOutputBatches } from '../dist/streams/streams-processing-lanes.js';
import { appendArray } from '../dist/utils/array.js';

test('Streams merges large output batches in order', () => {
  const first = { value: 'first' };
  const repeated = { value: 'repeated' };
  const last = { value: 'last' };
  const target = new Map([['orders', { topic: 'orders', messages: [first] }]]);
  const sources = [
    new Map([['orders', { topic: 'orders', messages: Array(150_000).fill(repeated) }]]),
    new Map([['orders', { topic: 'orders', messages: [last] }]]),
  ];
  mergeKafkaStreamsOutputBatches(target, sources);
  const messages = target.get('orders').messages;
  assert.equal(messages.length, 150_002);
  assert.equal(messages[0], first);
  assert.equal(messages[1], repeated);
  assert.equal(messages[150_001], last);
});

test('appending an array to itself uses its original contents', () => {
  const values = [1, 2, 3];
  appendArray(values, values);
  assert.deepEqual(values, [1, 2, 3, 1, 2, 3]);
});
