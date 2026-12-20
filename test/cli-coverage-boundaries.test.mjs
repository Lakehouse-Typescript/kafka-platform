import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/index.js';
import { run, startBroker } from './helpers/cli-broker.mjs';

test('share and replica commands report option errors before connecting', { timeout: 60_000 }, async () => {
  const cases = [
    ['kafka-share-consumer-perf-test', ['--help'], 0, /Usage: kafka-share-consumer-perf-test/u],
    ['kafka-share-consumer-perf-test', [], 1, /--topic is required/u],
    ['kafka-share-consumer-perf-test', ['--topic', 'orders'], 1, /Choose exactly one/u],
    ['kafka-share-consumer-perf-test', ['--topic', 'orders', '--messages', '0'], 1, /--num-records/u],
    ['kafka-share-consumer-perf-test', ['--topic', 'orders', '--num-records', '1', '--threads', '0'], 1, /--threads/u],
    ['kafka-share-consumer-perf-test', ['--topic', 'orders', '--num-records', '1', '--group', ' '], 1, /--group/u],
    ['kafka-share-consumer-perf-test', ['--topic', 'orders', '--num-records', '1', '--command-config', 'a',
      '--consumer.config', 'b'], 1, /Choose either/u],
    ['kafka-share-consumer-perf-test', ['--bootstrap-server', 'localhost:9092', '--topic', 'orders', '--num-records', '1',
      '--command-property', 'share.acquire.mode=invalid'], 1, /share.acquire.mode must/u],
    ['kafka-replica-verification', ['--help'], 0, /Usage: kafka-replica-verification/u],
    ['kafka-replica-verification', ['--version'], 0, /Kafka Platform/u],
    ['kafka-replica-verification', ['--broker-list', 'localhost:9092', '--topics-include', '['], 1, /regular expression/u],
    ['kafka-replica-verification', ['--broker-list', 'localhost:9092', '--time', 'invalid'], 1, /signed 64-bit integer/u],
    ['kafka-replica-verification', ['--broker-list', 'localhost:9092', '--time=9223372036854775808'], 1, /signed 64-bit integer/u],
    ['kafka-replica-verification', ['--broker-list', 'localhost:9092', '--time=-9223372036854775809'], 1, /signed 64-bit integer/u],
    ['kafka-replica-verification', ['--broker-list', ','], 1, /one or more broker addresses/u],
    ['kafka-replica-verification', ['--broker-list', 'localhost:9092', '--fetch-size', 'invalid'], 1, /must be an integer/u],
    ['kafka-replica-verification', ['--broker-list', 'localhost:9092', '--max-wait-ms', '2147483648'], 1, /--max-wait-ms must be between/u],
    ['kafka-replica-verification', ['--broker-list', 'localhost:9092', '--fetch-size', '0'], 1, /--fetch-size/u],
    ['kafka-replica-verification', ['--broker-list', 'localhost:9092', '--bootstrap-server', 'localhost:9092'], 1, /Choose either/u],
    ['kafka-delegation-tokens', ['--help'], 0, /Usage: kafka-delegation-tokens/u],
    ['kafka-delegation-tokens', [], 1, /Choose exactly one/u],
    ['kafka-delegation-tokens', ['--describe'], 1, /requires --command-config/u],
    ['kafka-delegation-tokens', ['--create', '--command-config', 'unused.properties'], 1, /requires --max-life-time-period/u],
    ['kafka-delegation-tokens', ['--create', '--command-config', 'unused.properties', '--max-life-time-period', 'bad'],
      1, /integer number of milliseconds/u],
    ['kafka-delegation-tokens', ['--describe', '--command-config', 'unused.properties', '--owner-principal', 'invalid'],
      1, /PrincipalType:name/u],
    ['kafka-delegation-tokens', ['--renew', '--command-config', 'unused.properties'], 1, /requires --hmac/u],
    ['kafka-delegation-tokens', ['--expire', '--command-config', 'unused.properties'], 1, /requires --hmac/u],
  ];
  for (let index = 0; index < cases.length; index += 3) {
    await Promise.all(cases.slice(index, index + 3).map(async ([command, args, code, expected]) => {
      const result = await run(command, args);
      assert.equal(result.code, code, `${command}: ${result.stderr}`);
      assert.match(result.stdout + result.stderr, expected);
    }));
  }
});

test('share performance command consumes records from a local broker', { timeout: 90_000 }, async (t) => {
  const address = await startBroker(t, { autoCreateTopics: false, groupShareHeartbeatIntervalMs: 1_000 });
  const client = new KafkaClient({ brokers: [address], enableMetricsPush: false });
  try {
    await client.createTopics({ topics: [
      { name: 'share-perf-input', numPartitions: 1, replicationFactor: 1 },
      { name: 'share-perf-empty', numPartitions: 1, replicationFactor: 1 },
    ] });
    const reset = await client.incrementalAlterConfigs({ resources: ['share-perf-group', 'share-perf-delayed'].map((resourceName) => ({
      resourceType: 32, resourceName,
      configs: [{ name: 'share.auto.offset.reset', operation: 0, value: 'earliest' }],
    })) });
    assert.deepEqual(reset.responses.map(({ errorCode }) => errorCode), [0, 0]);
    await client.send({ topic: 'share-perf-input', messages: ['one', 'two', 'three'].map((value) => ({ value })) });
    const result = await run('kafka-share-consumer-perf-test', [
      '--bootstrap-server', address, '--topic', 'share-perf-input', '--group', 'share-perf-group',
      '--messages', '3', '--timeout', '5000', '--show-detailed-stats', '--show-consumer-stats', '--date-format', 'yyyy-MM-dd',
      '--command-property', 'fetch.max.wait.ms=0', 'share.acquire.mode=record_limit', '--print-metrics',
    ]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /Use --num-records/u);
    assert.match(result.stdout, /request-metric/u);
    assert.match(result.stdout, /Share consumer 1 having client id/u);
    assert.doesNotMatch(result.stdout, /WARNING/u);
    const empty = await run('kafka-share-consumer-perf-test', [
      '--bootstrap-server', address, '--topic', 'share-perf-empty', '--num-records', '1', '--timeout', '300',
      '--hide-header', '--command-property', 'fetch.max.wait.ms=50',
    ]);
    assert.equal(empty.code, 0, empty.stderr);
    assert.match(empty.stdout, /WARNING: Exiting before consuming/u);
    const consuming = run('kafka-share-consumer-perf-test', [
      '--bootstrap-server', address, '--topic', 'share-perf-empty', '--group', 'share-perf-delayed',
      '--num-records', '2', '--timeout', '5000', '--show-detailed-stats', '--reporting-interval', '1',
      '--date-format', 'yyyy-MM-dd HH:mm:ss:SSS', '--command-property', 'fetch.max.wait.ms=50',
    ]);
    await new Promise((resolve) => setTimeout(resolve, 500));
    await client.send({ topic: 'share-perf-empty', messages: [{ value: 'first' }, { value: 'second' }] });
    const delayed = await consuming;
    assert.equal(delayed.code, 0, delayed.stderr);
    assert.match(delayed.stdout, /\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}:\d{3}, .* for share consumer 1/u);
    assert.doesNotMatch(delayed.stdout, /WARNING/u);
  } finally {
    await client.disconnectAsync();
  }
});

test('replica verification reports when no topics match', { timeout: 60_000 }, async (t) => {
  const address = await startBroker(t, { autoCreateTopics: false });
  const client = new KafkaClient({ brokers: [address], enableMetricsPush: false });
  try {
    await client.createTopics({ topics: [{ name: 'verify-input', numPartitions: 1, replicationFactor: 1 }] });
    const result = await run('kafka-replica-verification', [
      '--broker-list', address, '--topics-include', 'other-input', '--time', 'earliest',
    ]);
    assert.equal(result.code, 1, result.stderr);
    assert.match(result.stderr, /No topics matched --topics-include/u);
  } finally {
    await client.disconnectAsync();
  }
});
