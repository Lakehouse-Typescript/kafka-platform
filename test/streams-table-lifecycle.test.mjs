import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde as serde } from '../dist/streams/index.js';
import { KafkaStreamsSuppressed, KafkaStreamsSuppressionBufferConfig as BufferConfig } from '../dist/streams/streams-suppression.js';

const serdes = { keySerde: serde, valueSerde: serde };

test('table transforms initialize, forward records with metadata, and close their transformer', async () => {
  const builder = new KafkaStreamsBuilder();
  const source = builder.table('orders', { ...serdes, storeName: 'orders-store' });
  const events = [];
  const transformed = source.transformValues(() => ({
    init(context) {events.push(['init', context.recordMetadata()]);},
    async transform(key, value, context) {events.push(['transform', key, context]); return value?.toUpperCase() ?? null;},
    close() {events.push(['close']);},
  }), { storeName: 'uppercase' });
  assert.equal(source.queryableStoreName(), 'orders-store');
  assert.equal(transformed.queryableStoreName(), 'uppercase');
  transformed.suppress(KafkaStreamsSuppressed.untilTimeLimit(10, BufferConfig.unbounded()).withName('delay'))
    .toStream().to('out');
  const branch = builder.build().branches.find(({ sinkTopic }) => sinkTopic === 'out');
  const processors = branch.operations.filter(({ kind }) => kind === 'processor');
  assert.equal(processors.length, 2);
  assert.equal(processors[1].stateStores[0].name, 'delay-store');
  const processor = processors[0].create();
  const record = { key: 'a', value: 'order', timestamp: 10n, headers: [{ key: 'source', value: 'test' }] };
  await assert.rejects(processor.process(record), /not initialized/u);
  const metadata = { topic: 'orders', partition: 0, offset: 2n, leaderEpoch: 1 };
  const forwarded = [];
  await processor.init({ recordMetadata: () => metadata, forward: (entry) => forwarded.push(entry) });
  await processor.process({ ...record, key: null });
  await processor.process(record);
  await processor.process({ ...record, value: null });
  await processor.close();
  assert.deepEqual(forwarded, [{ ...record, value: 'ORDER' }, { ...record, value: null }]);
  assert.deepEqual(events, [['init', metadata], ['transform', 'a', metadata], ['transform', 'a', metadata], ['close']]);
});

test('table APIs validate transform and suppression settings and construct foreign-key joins', () => {
  const builder = new KafkaStreamsBuilder();
  const orders = builder.table('orders', { ...serdes, storeName: 'orders-store' });
  const customers = builder.table('customers', { ...serdes, storeName: 'customers-store' });
  const other = new KafkaStreamsBuilder().table('other', serdes);
  assert.equal(orders.toStream(), orders.toStream());
  for (const action of [
    () => orders.toStream(null), () => orders.toStream(() => 'a', null), () => orders.groupBy(null),
    () => orders.mapValues(null), () => orders.mapValuesWithKey(null),
    () => orders.transformValues(null), () => orders.transformValues(() => ({}), null),
    () => orders.suppress({}), () => orders.suppress(KafkaStreamsSuppressed.untilWindowCloses(BufferConfig.unbounded())),
    () => orders.join(customers, null), () => orders.leftJoin(customers, () => '', null),
    () => orders.outerJoin(customers, () => '', null), () => orders.join(other, () => ''),
    () => orders.join(other, () => 'customer', () => 'joined'),
  ]) {assert.throws(action);}
  orders.join(customers, (_key, order) => order, (_key, order, customer) => order + customer,
    { storeName: 'inner' }).toStream().to('inner-out');
  orders.leftJoin(customers, (_key, order) => order, (_key, order, customer) => order + (customer ?? ''),
    { storeName: 'left' }).toStream().to('left-out');
  const topology = builder.build();
  assert.ok(topology.branches.some(({ sinkTopic }) => sinkTopic === 'inner-out'));
  assert.ok(topology.branches.some(({ sinkTopic }) => sinkTopic === 'left-out'));

  const invalid = new KafkaStreamsBuilder();
  invalid.table('input', serdes).transformValues(() => ({})).toStream().to('out');
  const operation = invalid.build().branches.find(({ sinkTopic }) => sinkTopic === 'out')
    .operations.find(({ kind }) => kind === 'processor');
  assert.throws(() => operation.create(), /must return a transformer/u);
});
