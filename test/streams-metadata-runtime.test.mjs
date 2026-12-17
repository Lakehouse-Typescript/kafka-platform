import assert from 'node:assert/strict';
import test from 'node:test';
import { kafkaStreamsStringSerde } from '../dist/streams/serde.js';
import { KafkaStreamsMetadataRuntime } from '../dist/streams/streams-metadata-runtime.js';

test('metadata runtime tracks readiness, physical topics, global stores, and key routing', () => {
  let ready = false;
  let endpointCalls = 0;
  const local = { host: 'local', port: 1 };
  const standby = { host: 'standby', port: 2 };
  const headers = [{ key: 'trace', value: Buffer.from('id') }];
  const runtime = new KafkaStreamsMetadataRuntime({
    isReady: () => ready,
    endpointPartitions: () => {
      endpointCalls += 1;
      return [
        { userEndpoint: local, activePartitions: [{ topic: 'app-orders', partitions: [1] }], standbyPartitions: [] },
        { userEndpoint: standby, activePartitions: [], standbyPartitions: [{ topic: 'app-orders', partitions: [1] }] },
      ];
    },
    stateStores: [{ name: 'counts', sourceTopic: 'orders', keySerde: kafkaStreamsStringSerde }],
    globalStores: [{ name: 'catalog', sourceTopic: 'catalog-source' }],
    stateStorePartitionCounts: new Map([['counts', 2]]),
    applicationServer: local,
    physicalTopicName: (topic) => `app-${topic}`,
  });
  for (const call of [() => runtime.metadataForAllStreamsClients(), () => runtime.streamsMetadataForStore('counts'),
    () => runtime.queryMetadataForKey('counts', 'key')]) {
    assert.throws(call, /runtime is ready/u);
  }
  assert.equal(endpointCalls, 0);
  ready = true;
  const metadata = runtime.metadataForAllStreamsClients();
  assert.deepEqual(metadata.map(({ stateStoreNames, standbyStateStoreNames }) => [stateStoreNames, standbyStateStoreNames]),
    [[['catalog', 'counts'], []], [['catalog'], ['counts']]]);
  assert.deepEqual(runtime.streamsMetadataForStore('counts'), metadata);
  assert.deepEqual(runtime.streamsMetadataForStore('missing'), []);
  const partitioner = (...args) => {
    assert.deepEqual(args, ['app-orders', 'key', 'value', headers, 2]);
    return [1];
  };
  assert.deepEqual(runtime.queryMetadataForKey('counts', 'key', { partitioner, value: 'value', headers }),
    { partition: 1, activeHost: local, standbyHosts: [standby] });
  assert.deepEqual(runtime.queryMetadataForKey('counts', 'key', () => [1]),
    { partition: 1, activeHost: local, standbyHosts: [standby] });
  assert.deepEqual(runtime.queryMetadataForKey('catalog', 'key', { partitioner: () => { throw new Error('unused'); } }),
    { partition: null, activeHost: local, standbyHosts: [] });
  for (const [name, key] of [['missing', 'key'], ['counts', null], ['catalog', null]]) {
    assert.deepEqual(runtime.queryMetadataForKey(name, key), { partition: null, activeHost: null, standbyHosts: [] });
  }
});
