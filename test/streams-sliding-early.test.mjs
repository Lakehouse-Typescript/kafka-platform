import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { KafkaStreamsBuilder, KafkaStreamsSlidingWindows, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import { KafkaStreamsWindowedAggregateProcessor } from '../dist/streams/streams-windowed-aggregate-runtime.js';

function fixture() {
  const builder = new KafkaStreamsBuilder();
  builder.stream('input', { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde })
    .groupByKey().windowedBy(KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 10))
    .count({ storeName: 'sliding' }).toStream().to('output');
  const operation = builder.build().branches[0].operations.find(({ kind }) => kind === 'windowed-aggregate');
  const processor = new KafkaStreamsWindowedAggregateProcessor();
  const state = new Map();
  const batches = new Map();
  const process = (timestamp, key = 'k', value = 'v', topic = 'input') => processor.process(operation,
    [{ key, value, timestamp, headers: [] }], { topic, partition: 0, offset: 0n }, null, batches, state, 'app', (name) => name);
  return { operation, process, state, batches };
}

test('sliding windows include early and out-of-order records in each matching range', async () => {
  const { operation, process, state, batches } = fixture();
  const timestamps = [2n, 4n, 1n, 3n, 0n, 6n, 5n];
  for (const timestamp of timestamps) {await process(timestamp);}
  const values = state.get(operation.stateStore.name).get(0);
  const windows = [...values].map(([key, stored]) => {
    const decoded = operation.stateStore.keySerde.deserialize(Buffer.from(key, 'hex'));
    return [decoded.window.start, decoded.window.end, stored.value];
  }).sort(([left], [right]) => Number(left - right));
  assert.deepEqual(windows, Array.from({ length: 7 }, (_, index) => {
    const start = BigInt(index);
    const end = start + 5n;
    return [start, end, BigInt(timestamps.filter((time) => time >= start && time <= end).length)];
  }));
  assert.ok(batches.size > 0);
  assert.deepEqual(await process(7n, null), []);
  assert.deepEqual(await process(7n, 'k', null), []);
  await assert.rejects(process(-1n), KafkaProtocolError);
  await assert.rejects(process(1n, 'k', 'v', 'other'), KafkaProtocolError);
  await assert.rejects(process(0x7fff_ffff_ffff_ffffn), KafkaProtocolError);
});
