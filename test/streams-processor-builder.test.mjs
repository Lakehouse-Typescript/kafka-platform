import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde as serde } from '../dist/streams/index.js';
import { createKafkaStreamsProcessorOperation } from '../dist/streams/streams-processor-builder.js';

const serdes = { keySerde: serde, valueSerde: serde };
const supplier = () => ({ process() {} });
const store = { name: 'store', ...serdes };

test('processor builder validates stores, serdes, and logging configuration', () => {
  const stream = new KafkaStreamsBuilder().stream('events', serdes);
  for (const [factory, options, message] of [
    [null, {}, /supplier/u], [supplier, null, /options/u], [supplier, { stateStores: {} }, /array/u],
    [supplier, { stateStores: [null] }, /name and serdes/u],
    [supplier, { stateStores: [{ ...store, name: '' }] }, /state store/u],
    [supplier, { stateStores: [store, store] }, /repeated/u],
    [supplier, { stateStores: [{ ...store, keySerde: null }] }, /key serde/u],
    [supplier, { stateStores: [{ ...store, valueSerde: {} }] }, /value serde/u],
    [supplier, { stateStores: [{ ...store, loggingEnabled: 'yes' }] }, /loggingEnabled/u],
    [supplier, { stateStores: [{ ...store, storeFormat: 'unknown' }] }, /storeFormat/u],
    ...[null, [], { '': 'value' }, { key: 1 }].map((logConfig) =>
      [supplier, { stateStores: [{ ...store, logConfig }] }, /logConfig/u]),
    [supplier, { stateStores: [{ ...store, loggingEnabled: false, logConfig: {} }] }, /logConfig/u],
  ]) {
    assert.throws(() => stream.process(factory, options), message);
    assert.throws(() => stream.processValues(factory, options), message);
  }
  assert.throws(() => createKafkaStreamsProcessorOperation(new KafkaStreamsBuilder(), [], supplier, false, {}, serde, serde), /source topics/u);
});

test('processors repartition patterns and register stores across multiple sources', () => {
  const builder = new KafkaStreamsBuilder();
  builder.stream(['a', 'b'], serdes).process(supplier, { ...serdes,
    stateStores: [{ ...store, storeFormat: 'HEADERS', loggingEnabled: true, logConfig: { 'retention.ms': '100' } }],
  }).to('multi-out');
  builder.stream(/^events-/, serdes).processValues(supplier, { stateStores: [{ ...store, name: 'pattern', loggingEnabled: false }] })
    .to('pattern-out');
  const topology = builder.build();
  assert.deepEqual(topology.coPartitionGroups, [['a', 'b']]);
  assert.equal(topology.repartitionTopics.length, 1);
  const multi = topology.branches.find(({ sinkTopic }) => sinkTopic === 'multi-out').operations.at(-1);
  assert.equal(multi.fixedKey, false);
  assert.equal(multi.stateStores[0].headersAware, true);
  assert.deepEqual(multi.stateStores[0].logConfig, { 'retention.ms': '100' });
  assert.equal(multi.streamTimeStores.length, 2);
  const pattern = topology.branches.find(({ sinkTopic }) => sinkTopic === 'pattern-out').operations.at(-1);
  assert.equal(pattern.fixedKey, true);
  assert.equal(pattern.stateStores[0].loggingEnabled, false);
  assert.equal(pattern.stateStores[0].sourceTopic, topology.repartitionTopics[0].name);
});
