import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/index.js';
import { startBroker } from './helpers/cli-broker.mjs';

test('broker storage defaults are inherited by new topics', { timeout: 60_000 }, async (t) => {
  const address = await startBroker(t, {
    compressionType: 'gzip', compressionGzipLevel: 1, compressionLz4Level: 4, compressionZstdLevel: 5,
    maxDecompressedMessageBytes: 123456,
    logMessageTimestampType: 'LogAppendTime',
    logMessageTimestampBeforeMaxMs: 10_000n, logMessageTimestampAfterMaxMs: 5_000n,
  });
  const client = new KafkaClient({ brokers: [address], enableMetricsPush: false });
  t.after(() => client.disconnect());
  await client.connect();
  await client.createTopics({ topics: [{ name: 'storage-defaults', numPartitions: 1, replicationFactor: 1 }] });
  const keys = [
    'compression.type', 'compression.gzip.level', 'compression.lz4.level', 'compression.zstd.level',
    'max.decompressed.message.bytes',
    'message.timestamp.type', 'message.timestamp.before.max.ms', 'message.timestamp.after.max.ms',
  ];
  const { results } = await client.describeConfigs({ resources: [
    { resourceType: 2, resourceName: 'storage-defaults', configurationKeys: keys },
  ] });
  assert.equal(results[0]?.errorCode, 0);
  assert.deepEqual(results[0]?.configs.map(({ name, value }) => [name, value]), keys.map((key, index) => [
    key, ['gzip', '1', '4', '5', '123456', 'LogAppendTime', '10000', '5000'][index],
  ]));
  const broker = await client.describeConfigs({ resources: [
    { resourceType: 4, resourceName: '1', configurationKeys: ['max.decompressed.message.bytes'] },
  ] });
  assert.equal(broker.results[0]?.configs[0]?.value, '123456');
  await client.send({ topic: 'storage-defaults', messages: [{ value: 'stored' }] });
});
