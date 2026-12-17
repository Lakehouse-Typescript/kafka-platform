import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { kafkaStreamsStringSerde } from '../dist/streams/serde.js';
import {
  KafkaStreamsJoinWindows, KafkaStreamsSessionWindows, KafkaStreamsSlidingWindows, KafkaStreamsTimeWindows,
  kafkaStreamsWindowedKeySerde, kafkaStreamsWindowJoinEntriesSerde,
} from '../dist/streams/streams-windows.js';

test('time, session, sliding and join windows validate and retain their bounds', () => {
  const time = KafkaStreamsTimeWindows.ofSizeAndGrace(10, 2).advanceBy(4);
  assert.deepEqual(time.windowsFor(9n), [0n, 4n, 8n].map((start) => ({ type: 'time', start, end: start + 10n })));
  assert.deepEqual(time.windowsFor(-1n), []);
  assert.deepEqual(KafkaStreamsTimeWindows.ofSizeWithNoGrace(5).windowsFor(5n), [{ type: 'time', start: 5n, end: 10n }]);
  assert.throws(() => time.windowsFor((1n << 63n) - 1n), KafkaProtocolError);
  assert.throws(() => time.advanceBy(11), KafkaProtocolError);
  assert.throws(() => KafkaStreamsTimeWindows.ofSizeWithNoGrace(0), KafkaProtocolError);
  assert.equal(KafkaStreamsSessionWindows.ofInactivityGapAndGrace(20, 3).graceMs, 3);
  assert.equal(KafkaStreamsSessionWindows.ofInactivityGapWithNoGrace(0).inactivityGapMs, 0);
  assert.throws(() => KafkaStreamsSessionWindows.ofInactivityGapAndGrace(-1, 0), KafkaProtocolError);
  assert.equal(KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5, 2).timeDifferenceMs, 5);
  assert.equal(KafkaStreamsSlidingWindows.ofTimeDifferenceWithNoGrace(0).graceMs, 0);
  assert.throws(() => KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(2, -1), KafkaProtocolError);
  const join = KafkaStreamsJoinWindows.ofTimeDifferenceAndGrace(10, 3).before(4).after(6);
  assert.deepEqual([join.beforeMs, join.afterMs, join.graceMs], [4, 6, 3]);
  assert.equal(KafkaStreamsJoinWindows.ofTimeDifferenceWithNoGrace(5).graceMs, 0);
  assert.throws(() => join.before(-10), KafkaProtocolError);
  assert.throws(() => join.after(0.5), KafkaProtocolError);
  assert.throws(() => KafkaStreamsJoinWindows.ofTimeDifferenceAndGrace(-1, 0), KafkaProtocolError);
});

test('windowed key serde round trips all window types and rejects malformed bytes', () => {
  const serde = kafkaStreamsWindowedKeySerde(kafkaStreamsStringSerde);
  assert.equal(serde.serialize(null), null);
  assert.equal(serde.deserialize(null), null);
  for (const type of ['time', 'session', 'sliding']) {
    const key = { key: 'order', window: { type, start: -2n, end: 15n } };
    const bytes = serde.serialize(key);
    const padded = new Uint8Array(bytes.length + 4);
    padded.set(bytes, 2);
    assert.deepEqual(serde.deserialize(padded.subarray(2, -2)), key);
    const invalid = bytes.slice();
    invalid[invalid.length - 1] = 9;
    assert.throws(() => serde.deserialize(invalid), KafkaProtocolError);
  }
  assert.throws(() => serde.serialize({ key: 'a', window: { type: 'time', start: 2n, end: 1n } }), KafkaProtocolError);
  assert.throws(() => serde.deserialize(new Uint8Array(3)), KafkaProtocolError);
  const inverted = serde.serialize({ key: 'x', window: { type: 'time', start: 5n, end: 6n } });
  new DataView(inverted.buffer).setBigInt64(inverted.length - 9, 4n);
  assert.throws(() => serde.deserialize(inverted), /inverted/u);
});

test('window join state preserves binary and string headers through serialization', () => {
  const serde = kafkaStreamsWindowJoinEntriesSerde(kafkaStreamsStringSerde);
  const entries = [{ id: '1', timestamp: 12n, value: 'order', matched: true, outerEmitted: false,
    headers: [{ key: 'none', value: null }, { key: 'text', value: 'hello' }, { key: 'bytes', value: Uint8Array.of(0, 255) }] },
  { id: '2', timestamp: -1n, value: 'other', matched: false, outerEmitted: true }];
  assert.deepEqual(serde.deserialize(serde.serialize(entries)), entries);
  assert.equal(serde.deserialize(null), null);
  assert.throws(() => serde.serialize({}), KafkaProtocolError);
  const bytes = (value) => new TextEncoder().encode(JSON.stringify(value));
  for (const invalid of [{}, [null], [{ id: '', timestamp: '1' }],
    [{ id: '1', timestamp: '1', value: 'zz', matched: true, outerEmitted: false }],
    [{ id: '1', timestamp: '1', value: '61', matched: true, outerEmitted: false, headers: [{ key: 'x', valueEncoding: 'bad' }] }]]) {
    assert.throws(() => serde.deserialize(bytes(invalid)), KafkaProtocolError);
  }
  assert.throws(() => serde.deserialize(Uint8Array.of(255)), KafkaProtocolError);
});
