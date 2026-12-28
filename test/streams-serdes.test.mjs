import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { kafkaStreamsJsonSerde } from 'kafka-platform/streams';
import { KafkaStreamsGlobalStoreRuntime } from '../dist/streams/streams-global-store-runtime.js';
import { serializeKafkaStreamsBranchSink } from '../dist/streams/streams-sink-runtime.js';
import { KafkaStreamsTopologyExecutor } from '../dist/streams/streams-topology-executor.js';

test('bigint JSON serde preserves integer tokens and numeric types on the wire', () => {
  const json = kafkaStreamsJsonSerde({ integers: 'bigint' });
  const bytes = Buffer.from('!{"id":9223372036854775807,"items":[-9223372036854775808,1,"1",2.5,3e2,-0.0]}!');
  const row = json.deserialize(bytes.subarray(1, -1));
  assert.deepEqual(row, { id: 9223372036854775807n, items: [-9223372036854775808n, 1n, '1', 2.5, 300, -0] });
  const encoded = json.serialize(row);
  assert.equal(Buffer.from(encoded).toString(),
    '{"id":9223372036854775807,"items":[-9223372036854775808,1,"1",2.5,300.0,-0.0]}');
  assert.deepEqual(json.deserialize(encoded), row);
  for (const value of [null, 0n, 123n, 10n ** 330n, 1, 1.25, Number.MIN_VALUE, '12', '𐍈']) {
    assert.equal(json.deserialize(json.serialize(value)), value);
  }
  assert.equal(json.serialize(null), null);
  assert.equal(json.deserialize(null), null);
});

test('bigint JSON serde fails before unsafe numbers can be written or read as IDs', () => {
  const json = kafkaStreamsJsonSerde({ integers: 'bigint' });
  for (const value of [NaN, Infinity, -Infinity, Number.MAX_SAFE_INTEGER + 1, Number.MIN_SAFE_INTEGER - 1]) {
    assert.throws(() => json.serialize({ nested: [value] }), KafkaProtocolError);
  }
  for (const token of ['1e400', '-1e-400', '9.007199254740993e15', '9007199254740993.0']) {
    assert.throws(() => json.deserialize(Buffer.from(`{"id":${token}}`)), KafkaProtocolError);
  }
  assert.throws(() => json.deserialize(Buffer.from('{"id":}')), SyntaxError);
  assert.throws(() => json.deserialize(Uint8Array.of(255)), TypeError);
  assert.throws(() => json.serialize(undefined), KafkaProtocolError);
  assert.throws(() => kafkaStreamsJsonSerde({ integers: 'unexpected' }), KafkaProtocolError);
});

test('default and explicit number JSON serdes retain standard JSON behavior', () => {
  for (const json of [kafkaStreamsJsonSerde(), kafkaStreamsJsonSerde({ integers: 'number' })]) {
    assert.equal(json.deserialize(Buffer.from('42')), 42);
    assert.equal(Buffer.from(json.serialize([1, 2.5])).toString(), '[1,2.5]');
    assert.throws(() => json.serialize(42n), TypeError);
  }
});

function runtime(overrides = {}) {
  return {
    repartitionTopics: [],
    repartitionPartitionCounts: new Map(),
    physicalTopicName: (topic) => `app-${topic}`,
    partitionCountForTopic: async () => 3,
    isInternalTopic: (topic) => topic === 'internal',
    ...overrides,
  };
}

function trackingSerde(calls, kind) {
  return {
    serialize(value, headers) {
      calls.push({ kind, operation: 'serialize', value, headers });
      return value === null ? null : Buffer.from(value);
    },
    deserialize(value, headers) {
      calls.push({ kind, operation: 'deserialize', headers });
      return value === null ? null : Buffer.from(value).toString();
    },
  };
}

test('fixed Streams sinks reuse the partition count and pass record headers to serdes', async () => {
  const calls = [];
  const records = [
    { key: 'a', value: 'one', timestamp: 1n, headers: [{ key: 'format', value: 'v1' }] },
    { key: 'b', value: 'two', timestamp: 2n, headers: [{ key: 'format', value: 'v2' }] },
    { key: 'c', value: 'drop', timestamp: 3n, headers: [] },
  ];
  const counts = [];
  const branch = {
    sinkTopic: 'orders',
    sinkKeySerde: trackingSerde(calls, 'key'),
    sinkValueSerde: trackingSerde(calls, 'value'),
    sinkPartitioner: (_topic, _key, value, _headers, count) => {
      assert.equal(count, 3);
      if (value === 'drop') {
        return [];
      }
      return value === 'one' ? [2, 2, 0] : null;
    },
  };
  const batches = await serializeKafkaStreamsBranchSink(branch, records, null, runtime({
    partitionCountForTopic: async (topic) => { counts.push(topic); return 3; },
  }));
  assert.deepEqual(counts, ['orders']);
  assert.equal(batches.length, 1);
  assert.equal(batches[0].topic, 'orders');
  assert.deepEqual(batches[0].messages.map(({ value, partition }) => [Buffer.from(value).toString(), partition]),
    [['one', 2], ['one', 0], ['two', undefined]]);
  assert.deepEqual(calls.map(({ kind, value, headers }) => [kind, value, headers]), [
    ['key', 'a', records[0].headers], ['value', 'one', records[0].headers],
    ['key', 'a', records[0].headers], ['value', 'one', records[0].headers],
    ['key', 'b', records[1].headers], ['value', 'two', records[1].headers],
  ]);
  assert.deepEqual(await serializeKafkaStreamsBranchSink(branch, [], null, runtime({
    partitionCountForTopic: async () => { assert.fail('empty batches need no partition count'); },
  })), []);
});

test('dynamic Streams sinks preserve routing order and pass headers to serdes', async () => {
  const calls = [];
  const lookups = [];
  const routed = [];
  const records = ['one', 'two', 'three'].map((value, index) => ({
    key: value, value, timestamp: BigInt(index), headers: [{ key: 'route', value }],
  }));
  const context = { topic: 'source', partition: 0, offset: 1n, leaderEpoch: 2 };
  const branch = {
    sinkTopic: null,
    sinkTopicExtractor: async (record, receivedContext) => {
      assert.equal(receivedContext, context);
      return record.value === 'two' ? 'other' : 'orders';
    },
    sinkKeySerde: trackingSerde(calls, 'key'),
    sinkValueSerde: trackingSerde(calls, 'value'),
    sinkPartitioner: (topic, _key, value, _headers, count) => {
      routed.push([topic, value, count]);
      return null;
    },
  };
  const batches = await serializeKafkaStreamsBranchSink(branch, records, context, runtime({
    partitionCountForTopic: async (topic) => { lookups.push(topic); return 3; },
  }));
  assert.deepEqual(lookups, ['orders', 'other']);
  assert.deepEqual(routed, [['orders', 'one', 3], ['other', 'two', 3], ['orders', 'three', 3]]);
  assert.deepEqual(batches.map(({ topic, messages }) => [topic, messages.map(({ value }) => Buffer.from(value).toString())]),
    [['orders', ['one', 'three']], ['other', ['two']]]);
  assert.deepEqual(calls.map(({ headers }) => headers), records.flatMap(({ headers }) => [headers, headers]));
  await assert.rejects(serializeKafkaStreamsBranchSink({ ...branch, sinkTopicExtractor: () => 'internal' },
    records, context, runtime()), /dynamic sink cannot write to internal topic/u);
});

test('synchronous dynamic sinks reuse counts and omit dropped destinations', async () => {
  const calls = [];
  const lookups = [];
  const records = ['drop', 'first', 'second'].map((value) => ({ key: value, value, timestamp: 1n, headers: [] }));
  const branch = {
    sinkTopic: null,
    sinkTopicExtractor: ({ value }) => value === 'drop' ? 'dropped' : 'orders',
    sinkPartitioner: (_topic, _key, value) => value === 'drop' ? [] : [0],
    sinkKeySerde: trackingSerde(calls, 'key'),
    sinkValueSerde: trackingSerde(calls, 'value'),
  };
  const batches = await serializeKafkaStreamsBranchSink(branch, records, null, runtime({
    partitionCountForTopic: async (topic) => { lookups.push(topic); return 1; },
  }));
  assert.deepEqual(lookups, ['dropped', 'orders']);
  assert.deepEqual(batches.map(({ topic, messages }) => [topic, messages.length]), [['orders', 2]]);
});

test('Streams sources and global tables pass record headers to deserializers', async () => {
  const calls = [];
  const keySerde = trackingSerde(calls, 'key');
  const valueSerde = trackingSerde(calls, 'value');
  const headers = [{ key: 'format', value: 'v1' }];
  const source = {
    topic: 'input', partition: 0, offset: 1n, leaderEpoch: 0, timestamp: 5n,
    key: Buffer.from('key'), value: Buffer.from('value'), headers,
  };
  const executor = new KafkaStreamsTopologyExecutor({
    applicationId: 'app', topology: { branches: [] }, stateValues: new Map(), globalStoreRuntime: {},
    ...runtime(), sinkPartitionCount: async () => 3,
  });
  const branch = {
    sourceKeySerde: keySerde, sourceValueSerde: valueSerde, operations: [], sinkTopic: 'output',
    sinkKeySerde: keySerde, sinkValueSerde: valueSerde,
  };
  const batches = await executor.processBranch(branch, source, null, new Map(), new Map(), new Map(), 0);
  assert.equal(batches[0].messages[0].headers, headers);
  assert.deepEqual(calls.map(({ kind, operation, headers: received }) => [kind, operation, received]), [
    ['key', 'deserialize', headers], ['value', 'deserialize', headers],
    ['key', 'serialize', headers], ['value', 'serialize', headers],
  ]);

  calls.length = 0;
  const store = { name: 'global', sourceTopic: 'input', keySerde, valueSerde };
  const global = new KafkaStreamsGlobalStoreRuntime(new Map(), [store], {}, 'read_uncommitted', {});
  global.apply([store], [source]);
  assert.deepEqual(calls.filter(({ operation }) => operation === 'deserialize')
    .map(({ kind, headers: received }) => [kind, received]), [['key', headers], ['value', headers]]);
});

test('Streams sinks validate extracted topics and partitioner results', async () => {
  const records = [{ key: 'k', value: 'v', timestamp: 1n, headers: [] }];
  const calls = [];
  const branch = { sinkTopic: 'orders', sinkKeySerde: trackingSerde(calls, 'key'),
    sinkValueSerde: trackingSerde(calls, 'value') };
  for (const topic of ['', '  ', null, 42]) {
    await assert.rejects(serializeKafkaStreamsBranchSink({ ...branch, sinkTopicExtractor: async () => topic },
      records, null, runtime()), /topic extractor must return a non-empty topic/u);
  }
  await assert.rejects(serializeKafkaStreamsBranchSink({ ...branch, sinkTopic: ' ' }, records, null, runtime()),
    /topic extractor must return a non-empty topic/u);
  for (const [partitions, message] of [
    [1, /partitioner must return an array or null/u], [[-1], /invalid partition -1/u],
    [[3], /invalid partition 3/u], [[0.5], /invalid partition 0.5/u],
  ]) {
    await assert.rejects(serializeKafkaStreamsBranchSink({ ...branch, sinkPartitioner: () => partitions },
      records, null, runtime()), message);
  }
  const internal = { ...branch, internalSink: true, sinkTopic: 'repartition' };
  const batches = await serializeKafkaStreamsBranchSink(internal, records, null, runtime({
    repartitionTopics: [{ name: 'repartition', partitioner: (_topic, _key, _value, _headers, count) => [count - 1] }],
    repartitionPartitionCounts: new Map([['repartition', 2]]),
    partitionCountForTopic: async () => {assert.fail('repartition count is already known');},
  }));
  assert.deepEqual(batches.map(({ topic, messages }) => [topic, messages[0].partition]), [['app-repartition', 1]]);
});
