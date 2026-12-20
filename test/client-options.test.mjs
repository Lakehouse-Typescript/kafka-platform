import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaProtocolError } from '../dist/errors.js';

test('client validates producer and runtime options at their boundaries', async (t) => {
  const brokers = ['broker:9092'];
  const invalid = [
    [{ bootstrapResolveTimeoutMs: -1 }, /bootstrapResolveTimeoutMs/u],
    [{ bootstrapResolveTimeoutMs: 1.5 }, /bootstrapResolveTimeoutMs/u],
    [{ enableMetricsPush: 'true' }, /enableMetricsPush/u],
    [{ batchSizeBytes: 0 }, /batchSizeBytes/u],
    [{ compression: 'unknown' }, /compression codec/u],
    [{ compressionGzipLevel: 0 }, /compressionGzipLevel/u],
    [{ compressionGzipLevel: 10 }, /compressionGzipLevel/u],
    [{ compressionLz4Level: 18 }, /compressionLz4Level/u],
    [{ compressionZstdLevel: -131_073 }, /compressionZstdLevel/u],
    [{ compressionZstdLevel: 23 }, /compressionZstdLevel/u],
    [{ lingerMs: -1 }, /linger time/u],
    [{ lingerMs: 0x8000_0000 }, /linger time/u],
    [{ idempotent: 'true' }, /idempotence setting/u],
    [{ transactionTimeoutMs: 0 }, /transactionTimeoutMs/u],
    [{ transactionTimeoutMs: 0x8000_0000 }, /transactionTimeoutMs/u],
    [{ transactionalId: 'orders', idempotent: false }, /require producer idempotence/u],
  ];
  for (const [options, message] of invalid) {
    assert.throws(() => new KafkaClient({ brokers, ...options }), (error) =>
      error instanceof KafkaProtocolError && message.test(error.message));
  }
  for (const [compression, levels] of [
    ['none', { compressionGzipLevel: -1, compressionLz4Level: 1, compressionZstdLevel: -131_072 }],
    ['gzip', { compressionGzipLevel: 9, compressionLz4Level: 17, compressionZstdLevel: 22 }],
    ['snappy', {}], ['lz4', {}], ['zstd', {}],
  ]) {
    const client = new KafkaClient({ controllers: ['controller:9093'], compression, ...levels,
      transactionalId: 'orders', enable2Pc: true, idempotent: true, lingerMs: 0,
      metadataRefreshIntervalMs: 0, bootstrapResolveTimeoutMs: 0, enableMetricsPush: false });
    t.after(() => client.disconnect());
    assert.equal(client.compression, compression);
    assert.equal(client.idempotent, true);
    assert.equal(client.enable2Pc, true);
    for (const [name, value] of Object.entries(levels)) {assert.equal(client[name], value);}
  }
});
