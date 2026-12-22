import assert from 'node:assert/strict';
import test from 'node:test';
import { sendKafkaStreamsOutputBatch, splitKafkaStreamsOutputBatch } from '../dist/streams/streams-output-batches.js';

test('Streams output is split into bounded batches in record order', () => {
  const messages = Array.from({ length: 20 }, (_, i) => ({
    key: Buffer.from(String(i)), value: Buffer.alloc(100), headers: [], timestamp: BigInt(i),
  }));
  const batches = [...splitKafkaStreamsOutputBatch(messages, 4096, 400)];
  assert.ok(batches.length > 1);
  assert.deepEqual(batches.flat(), messages);
  assert.ok(batches.every((batch) => batch.length <= 2));
  assert.deepEqual([...splitKafkaStreamsOutputBatch([])], []);
  const oversized = { key: null, value: Buffer.alloc(5000), headers: [], timestamp: 0n };
  assert.deepEqual([...splitKafkaStreamsOutputBatch([oversized], 4096)], [[oversized]]);
});

test('Streams respects the producer buffer and tracks each changelog batch offset', async () => {
  const messages = [0, 1, 0, 0].map((partition) => ({
    partition, key: null, value: Buffer.alloc(100), headers: [], timestamp: 0n,
  }));
  const nextOffsets = new Map([[0, 10n], [1, 20n]]);
  const sends = [];
  const producer = {
    async send({ messages: records }) {
      sends.push(records);
      const counts = new Map();
      for (const { partition } of records) {
        counts.set(partition, (counts.get(partition) ?? 0n) + 1n);
      }
      return [...counts].map(([partition, count]) => {
        const baseOffset = nextOffsets.get(partition);
        nextOffsets.set(partition, baseOffset + count);
        return { partition, baseOffset };
      });
    },
  };
  const offsets = new Map();
  await sendKafkaStreamsOutputBatch(producer, { topic: 'changelog', messages }, 'store', offsets, 4096, 1000, 500);
  assert.deepEqual(sends.map((batch) => batch.length), [2, 2]);
  assert.deepEqual(offsets.get('store'), new Map([[0, 13n], [1, 21n]]));
});
