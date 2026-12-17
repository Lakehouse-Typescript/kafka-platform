import assert from 'node:assert/strict';
import test from 'node:test';
import { positiveMurmur2 } from '../dist/client/kafka-client-shared.js';
import { kafkaStreamsStringSerde } from '../dist/streams/serde.js';
import {
  createKafkaStreamsMetadata, kafkaStreamsMetadataForStore, kafkaStreamsQueryMetadataForKey,
  parseKafkaStreamsApplicationServer,
} from '../dist/streams/streams-metadata.js';

test('application server accepts host names and bracketed IPv6 with decimal ports', () => {
  for (const value of [undefined, null, '']) {assert.equal(parseKafkaStreamsApplicationServer(value), null);}
  assert.deepEqual(parseKafkaStreamsApplicationServer('streams.example:8080'), { host: 'streams.example', port: 8080 });
  assert.deepEqual(parseKafkaStreamsApplicationServer('[::1]:65535'), { host: '::1', port: 65535 });
  assert.deepEqual(parseKafkaStreamsApplicationServer('127.0.0.1:00080'), { host: '127.0.0.1', port: 80 });
  assert.equal(Object.isFrozen(parseKafkaStreamsApplicationServer('localhost:1')), true);
  for (const value of [42, {}, ' localhost:80', 'localhost:80 ', 'localhost', ':80', '::1:80',
    '[not-ipv6]:80', '[::1]:', 'host/path:80', 'user@host:80', 'host name:80',
    'host:', 'host:0', 'host:65536', 'host:1e2', 'host:0x50', 'host:+80', 'host: 80']) {
    assert.throws(() => parseKafkaStreamsApplicationServer(value), /application.server/u, String(value));
  }
});

test('metadata associates stores with active and standby physical partitions', () => {
  const stores = [
    { name: 'counts', sourceTopic: 'orders' }, { name: 'totals', sourceTopic: 'payments' },
    { name: 'other', sourceTopic: 'missing' }, { name: 'counts', sourceTopic: 'orders' },
  ];
  const endpoints = [
    { userEndpoint: { host: 'a', port: 1 }, activePartitions: [
      { topic: 'app-payments', partitions: [2] }, { topic: 'app-orders', partitions: [1, 0] },
    ], standbyPartitions: [{ topic: 'app-payments', partitions: [0] }] },
    { userEndpoint: { host: 'b', port: 2 }, activePartitions: [{ topic: 'app-payments', partitions: [0] }],
      standbyPartitions: [{ topic: 'app-orders', partitions: [1] }] },
  ];
  const metadata = createKafkaStreamsMetadata(endpoints, stores, ['global', 'global'], (topic) => `app-${topic}`);
  assert.deepEqual(metadata[0].stateStoreNames, ['counts', 'global', 'totals']);
  assert.deepEqual(metadata[0].standbyStateStoreNames, ['totals']);
  assert.deepEqual(metadata[0].topicPartitions, [
    { topic: 'app-orders', partition: 0 }, { topic: 'app-orders', partition: 1 }, { topic: 'app-payments', partition: 2 },
  ]);
  assert.deepEqual(metadata[1].standbyStateStoreNames, ['counts']);
  assert.deepEqual(kafkaStreamsMetadataForStore(metadata, 'counts'), metadata);
  assert.deepEqual(kafkaStreamsMetadataForStore(metadata, 'global'), metadata);
  assert.deepEqual(kafkaStreamsMetadataForStore(metadata, 'other'), []);
  assert.equal(Object.isFrozen(metadata[0].hostInfo), true);
  assert.equal(Object.isFrozen(metadata[0].topicPartitions), true);
});

test('key metadata handles custom partitioning, serde fallback, and unavailable stores', () => {
  const hostA = { host: 'a', port: 1 };
  const hostB = { host: 'b', port: 2 };
  const metadata = [
    { hostInfo: hostA, stateStoreNames: ['counts'], standbyStateStoreNames: [],
      topicPartitions: [{ topic: 'orders', partition: 1 }], standbyTopicPartitions: [] },
    { hostInfo: hostB, stateStoreNames: [], standbyStateStoreNames: ['counts'], topicPartitions: [],
      standbyTopicPartitions: [{ topic: 'orders', partition: 1 }] },
  ];
  const store = { name: 'counts', keySerde: kafkaStreamsStringSerde };
  const headers = [{ key: 'trace', value: Buffer.from('x') }];
  const custom = (...args) => {
    assert.deepEqual(args, ['orders', 'key', 'value', headers, 3]);
    return [1];
  };
  assert.deepEqual(kafkaStreamsQueryMetadataForKey(metadata, store, 'key', 3, 'orders', custom, null, false, 'value', headers),
    { partition: 1, activeHost: hostA, standbyHosts: [hostB] });
  const hashed = positiveMurmur2(Buffer.from('key')) % 3;
  const fallback = kafkaStreamsQueryMetadataForKey(metadata, store, 'key', 3, 'orders', () => null);
  assert.equal(fallback.partition, hashed);
  assert.equal(fallback.activeHost, hashed === 1 ? hostA : null);
  const unavailable = { partition: null, activeHost: null, standbyHosts: [] };
  for (const args of [
    [metadata, store, null, 3, 'orders'], [metadata, undefined, 'key', 3, 'orders'],
    [metadata, store, 'key', 0, 'orders'], [metadata, store, 'key', undefined, 'orders'],
    [metadata, { ...store, keySerde: { serialize: () => null } }, 'key', 3, 'orders'],
    [metadata, store, 'key', 3, 'orders', () => []], [metadata, store, 'key', 3, 'orders', () => [0, 1]],
  ]) {assert.deepEqual(kafkaStreamsQueryMetadataForKey(...args), unavailable);}
  for (const selected of [-1, 3, 1.5, NaN]) {
    assert.throws(() => kafkaStreamsQueryMetadataForKey(metadata, store, 'key', 3, 'orders', () => [selected]), /partition/u);
  }
  assert.deepEqual(kafkaStreamsQueryMetadataForKey(metadata, undefined, 'key', undefined, 'orders', undefined, hostB, true),
    { partition: null, activeHost: hostB, standbyHosts: [] });
  assert.equal(kafkaStreamsQueryMetadataForKey(metadata, undefined, 'key', undefined, 'orders', undefined, null, true).activeHost, hostA);
  assert.deepEqual(kafkaStreamsQueryMetadataForKey([], undefined, 'key', undefined, 'orders', undefined, null, true), unavailable);
});
