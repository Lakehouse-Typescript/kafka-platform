import assert from 'node:assert/strict';
import test from 'node:test';
import {
  bigintOption, brokerCompressionOptions, brokerMaxDecompressedMessageBytesOption, brokerOption,
  compressionTypeOption, integerOption, kafkaControlledShutdownServerOptions,
  kafkaLeaderRebalanceServerOptions, kafkaLogFlushServerOptions, kafkaReplicaFetchOptionDefinitions,
  kafkaReplicaFetchServerOptions, kafkaReplicaHighWatermarkCheckpointOptionDefinitions,
  kafkaReplicaHighWatermarkCheckpointServerOptions, logMessageTimestampTypeOption,
} from '../dist/bin/kafka-server-value-parsers.js';

test('server numeric options preserve integer and INT64 boundaries', () => {
  assert.equal(integerOption('count', '-2'), -2);
  assert.equal(integerOption('count', '0'), 0);
  for (const value of ['', '1.5', '+1', '9007199254740992']) {
    assert.throws(() => integerOption('count', value), /must be an integer/u);
  }
  assert.equal(bigintOption('size', '-1'), -1n);
  assert.equal(bigintOption('size', '9223372036854775807'), 9223372036854775807n);
  assert.throws(() => bigintOption('size', '1.5'), /must be an integer/u);
  assert.throws(() => bigintOption('size', '9223372036854775808'), /INT64/u);
  assert.throws(() => bigintOption('size', '-2'), /INT64/u);
  assert.throws(() => bigintOption('size', '0', 1n), /INT64/u);
  assert.deepEqual(brokerOption('2,host,9092'), {nodeId: 2, host: 'host', port: 9092});
  assert.deepEqual(brokerOption('2,host,9092,rack-a'), {nodeId: 2, host: 'host', port: 9092, rack: 'rack-a'});
  for (const value of ['2,host', '2,,9092', '2,host,9092,rack,extra', 'x,host,9092']) {
    assert.throws(() => brokerOption(value));
  }
});

test('server options translate CLI names to broker settings', () => {
  assert.deepEqual(kafkaLogFlushServerOptions({'log-flush-scheduler-interval-ms': '0'}),
    {logFlushSchedulerIntervalMs: 0n});
  assert.deepEqual(kafkaLogFlushServerOptions({'log-flush-scheduler-interval-ms': '123',
    'log-flush-interval-messages': '9223372036854775807', 'log-flush-interval-ms': '45'}),
  {logFlushSchedulerIntervalMs: 123n, logFlushIntervalMessages: 9223372036854775807n, logFlushIntervalMs: 45n});
  assert.throws(() => kafkaLogFlushServerOptions({'log-flush-scheduler-interval-ms': '0',
    'log-flush-interval-messages': '0'}), /INT64/u);
  assert.deepEqual(kafkaLeaderRebalanceServerOptions({'auto-leader-rebalance-enable': false,
    'leader-imbalance-check-interval-seconds': '42'}, integerOption),
  {autoLeaderRebalanceEnable: false, leaderImbalanceCheckIntervalSeconds: 42});
  assert.deepEqual(kafkaControlledShutdownServerOptions({'controlled-shutdown-enable': false}), {controlledShutdownEnable: false});

  const definitions = kafkaReplicaFetchOptionDefinitions();
  const values = Object.fromEntries(Object.keys(definitions).map((key, index) => [key, String(index + 1)]));
  assert.deepEqual(kafkaReplicaFetchServerOptions(values, integerOption), {
    numReplicaFetchers: 1, replicaFetchMaxBytes: 2, replicaFetchResponseMaxBytes: 3,
    replicaFetchMinBytes: 4, replicaFetchWaitMaxMs: 5, replicaFetchBackoffMs: 6, replicaSocketTimeoutMs: 7,
  });
  const checkpoint = 'replica-high-watermark-checkpoint-interval-ms';
  assert.equal(kafkaReplicaHighWatermarkCheckpointOptionDefinitions()[checkpoint].type, 'string');
  assert.deepEqual(kafkaReplicaHighWatermarkCheckpointServerOptions({[checkpoint]: '500'}, integerOption),
    {replicaHighWatermarkCheckpointIntervalMs: 500});
});

test('server compression and timestamp options validate supported values', () => {
  for (const value of ['producer', 'uncompressed', 'gzip', 'snappy', 'lz4', 'zstd']) {
    assert.equal(compressionTypeOption(value), value);
  }
  assert.throws(() => compressionTypeOption('other'), /compression.type/u);
  assert.deepEqual(brokerCompressionOptions({}), {});
  assert.deepEqual(brokerCompressionOptions({'compression-type': 'gzip', 'compression-gzip-level': '5',
    'compression-lz4-level': '2', 'compression-zstd-level': '-1'}),
  {compressionType: 'gzip', compressionGzipLevel: 5, compressionLz4Level: 2, compressionZstdLevel: -1});
  assert.deepEqual(brokerMaxDecompressedMessageBytesOption(undefined), {});
  assert.deepEqual(brokerMaxDecompressedMessageBytesOption('1024'), {maxDecompressedMessageBytes: 1024});
  assert.equal(logMessageTimestampTypeOption('CreateTime'), 'CreateTime');
  assert.equal(logMessageTimestampTypeOption('LogAppendTime'), 'LogAppendTime');
  assert.throws(() => logMessageTimestampTypeOption('other'), /CreateTime or LogAppendTime/u);
});
