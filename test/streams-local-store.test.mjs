import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { kafkaStreamsStringSerde as serde } from '../dist/streams/index.js';
import { createKafkaStreamsLocalReadOnlyStore } from '../dist/streams/streams-local-store-runtime.js';
import { stateKeyId } from '../dist/streams/streams-runtime-utils.js';

test('Local Streams stores query sorted keys across partitions and clone values', () => {
  const key = (value) => stateKeyId(serde.serialize(value));
  const headers = [{ key: 'source', value: Uint8Array.of(1, 2) }];
  const partitions = new Map([
    [0, new Map([[key('beta'), { value: 'B', timestamp: 2n, headers }],
      [key('alpine'), { value: 'P', timestamp: 3n }]])],
    [1, new Map([[key('alpha'), { value: 'A', timestamp: 1n }]])],
  ]);
  const levels = [];
  const store = createKafkaStreamsLocalReadOnlyStore({ name: 'catalog', keySerde: serde, valueSerde: serde },
    () => partitions, () => {}, (level) => { levels.push(level); return store; });
  const keys = (entries) => entries.map(({ key: value }) => value);
  assert.deepEqual(keys(store.all()), ['alpha', 'alpine', 'beta']);
  assert.deepEqual(keys(store.reverseAll()), ['beta', 'alpine', 'alpha']);
  assert.deepEqual(keys(store.range('alpha', 'beta')), ['alpha', 'alpine', 'beta']);
  assert.deepEqual(keys(store.reverseRange('alpha', 'alpine')), ['alpine', 'alpha']);
  assert.deepEqual(keys(store.range(null, 'alpha')), ['alpha']);
  assert.deepEqual(keys(store.reverseRange('beta', null)), ['beta']);
  assert.deepEqual(store.range('z', 'a'), []);
  assert.deepEqual(store.reverseRange('z', 'a'), []);
  assert.deepEqual(keys(store.prefixScan('al', serde)), ['alpha', 'alpine']);
  assert.equal(store.approximateNumEntries(), 3n);
  assert.equal(store.get('missing'), null);
  const result = store.get('beta');
  result.headers[0].value[0] = 9;
  assert.deepEqual([...headers[0].value], [1, 2]);
  assert.equal(store.readOnly('READ_COMMITTED'), store);
  assert.deepEqual(levels, ['READ_COMMITTED']);
  assert.throws(() => store.readOnly('other'), KafkaProtocolError);
  assert.throws(() => store.get(null), /lookup key/u);
  assert.throws(() => store.prefixScan(null, serde), /prefix/u);
  assert.throws(() => store.prefixScan('a', { serialize: () => null }), /returned null/u);
});

test('Local Streams stores reject invalid state and unavailable queries', () => {
  const partition = new Map([['61', { value: null, timestamp: 0n }]]);
  const store = createKafkaStreamsLocalReadOnlyStore({ name: 'catalog', keySerde: serde, valueSerde: serde },
    () => new Map([[0, partition]]), () => {});
  assert.throws(() => store.all(), /invalid state/u);
  const invalidKey = createKafkaStreamsLocalReadOnlyStore({ name: 'catalog',
    keySerde: { ...serde, serialize: () => null }, valueSerde: serde }, () => undefined, () => {});
  assert.throws(() => invalidKey.get('a'), /serialized a non-null lookup key to null/u);
  const unavailable = createKafkaStreamsLocalReadOnlyStore({ name: 'catalog', keySerde: serde, valueSerde: serde },
    () => undefined, () => { throw new Error('not ready'); });
  assert.throws(() => unavailable.reverseAll(), /not ready/u);
});
