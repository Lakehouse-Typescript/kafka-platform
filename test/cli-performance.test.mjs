import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaClient } from '../dist/client/index.js';
import { run, startBroker } from './helpers/cli-broker.mjs';

test('consumer performance accepts a timeout without a value and rejects an empty expression', async () => {
  const help = await run('kafka-consumer-perf-test', ['--timeout', '--help']);
  assert.equal(help.code, 0, help.stderr);
  assert.match(help.stdout, /Usage: kafka-consumer-perf-test/u);
  const empty = await run('kafka-consumer-perf-test', [
    '--bootstrap-server', 'localhost:9092', '--topic', 'orders', '--include=', '--num-records', '1',
  ]);
  assert.equal(empty.code, 1);
  assert.match(empty.stderr, /--include must contain a regular expression/u);
});

test('performance commands produce, consume and measure records through a broker', { timeout: 180_000 }, async (t) => {
  const address = await startBroker(t, { autoCreateTopics: false });
  const root = await mkdtemp(join(tmpdir(), 'kafka-perf-cli-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const client = new KafkaClient({ brokers: [address], enableMetricsPush: false });
  try {
    await client.createTopics({ topics: [{ name: 'perf-input', numPartitions: 1, replicationFactor: 1 }] });
  } finally {
    await client.disconnectAsync();
  }
  const invoke = async (command, args) => {
    const result = await run(command, ['--bootstrap-server', address, ...args]);
    assert.equal(result.code, 0, `${command}: ${result.stderr}`);
    return result.stdout;
  };
  const payloadFile = join(root, 'payloads.txt');
  await writeFile(payloadFile, 'first|second|third');
  const produced = await invoke('kafka-producer-perf-test', [
    '--topic', 'perf-input', '--num-records', '3', '--throughput=-1', '--payload-file', payloadFile,
    '--payload-delimiter', '\\|', '--key-distribution', 'range', '--record-key-range', '2',
    '--warmup-records', '1', '--command-property', 'compression.type=gzip', '--print-metrics',
  ]);
  assert.match(produced, /Loaded 3 payloads/u);
  assert.match(produced, /3 records sent/u);
  assert.match(produced, /2 steady state records sent/u);
  assert.match(produced, /request-metric/u);

  const random = await invoke('kafka-producer-perf-test', [
    '--topic', 'perf-input', '--num-records', '2', '--throughput=-1', '--record-size', '8',
    '--key-distribution', 'random', '--record-key-range', '4', '--random-seed', '12',
  ]);
  assert.match(random, /2 records sent/u);

  const consumed = await invoke('kafka-consumer-perf-test', [
    '--topic', 'perf-input', '--group', 'perf-topic-group', '--num-records', '5', '--timeout', '5000',
    '--command-property', 'fetch.max.wait.ms=0', 'auto.offset.reset=earliest', 'enable.auto.commit=false', '--print-metrics',
  ]);
  assert.match(consumed, /data.consumed.in.nMsg/u);
  assert.doesNotMatch(consumed, /WARNING/u);
  assert.match(consumed, /request-metric/u);
  const included = await invoke('kafka-consumer-perf-test', [
    '--include', 'perf-.*', '--group', 'perf-include-group', '--messages', '5', '--timeout', '5000',
    '--hide-header', '--date-format', 'yyyy-MM-dd', '--command-property', 'fetch.max.wait.ms=0',
    'auto.offset.reset=earliest',
  ]);
  assert.match(included, /Use --num-records/u);
  assert.doesNotMatch(included, /WARNING/u);

  const latency = await invoke('kafka-e2e-latency', [
    '--topic', 'latency-new', '--num-records', '2', '--producer-acks', 'all', '--record-size', '16',
    '--record-key-size', '4', '--num-headers', '2', '--record-header-key-size', '3', '--record-header-size=-1',
  ]);
  assert.match(latency, /Creating topic "latency-new"/u);
  assert.match(latency, /Avg latency: .* ms/u);
  assert.match(latency, /Percentiles: 50th = /u);
});

test('performance commands validate options and client properties', { timeout: 180_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-perf-options-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const payload = join(root, 'payload');
  const emptyPayload = join(root, 'empty-payload');
  const config = join(root, 'client.properties');
  await writeFile(payload, '\n');
  await writeFile(emptyPayload, '');
  await writeFile(config, 'transactional.id=perf-transaction\nenable.idempotence=false\n');
  const producer = ['--topic', 'orders', '--num-records', '2', '--throughput=-1', '--record-size', '4'];
  const fileProducer = ['--bootstrap-server', 'localhost:1', '--topic', 'orders', '--num-records', '2',
    '--throughput=-1', '--payload-file', payload];
  const consumer = ['--topic', 'orders', '--num-records', '2'];
  const latency = ['--bootstrap-server', 'localhost:9092', '--topic', 'orders', '--num-records', '2',
    '--producer-acks', 'all', '--record-size', '4'];
  const cases = [
    ['kafka-producer-perf-test', ['--help'], 0, /Usage: kafka-producer-perf-test/u],
    ['kafka-producer-perf-test', [], 1, /--topic is required/u],
    ['kafka-producer-perf-test', ['--topic', 'orders', '--throughput=-1', '--record-size', '4'], 1, /--num-records is required/u],
    ['kafka-producer-perf-test', ['--topic', 'orders', '--num-records', '2', '--record-size', '4'], 1, /--throughput is required/u],
    ['kafka-producer-perf-test', ['--topic', 'orders', '--num-records', '2', '--throughput=0', '--record-size', '4'], 1, /--throughput must/u],
    ['kafka-producer-perf-test', [...producer, '--payload-monotonic'], 1, /exactly one/u],
    ['kafka-producer-perf-test', [...producer, '--warmup-records', '2'], 1, /warmup-records must/u],
    ['kafka-producer-perf-test', [...producer, '--key-distribution', 'random'], 1, /record-key-range is required/u],
    ['kafka-producer-perf-test', [...producer, '--record-key-range', '2'], 1, /requires a range or random/u],
    ['kafka-producer-perf-test', [...producer, '--key-distribution', 'bad'], 1, /key-distribution must/u],
    ['kafka-producer-perf-test', [...producer, '--command-property', 'invalid'], 1, /key=value format/u],
    ['kafka-producer-perf-test', [...producer, '--command-property', 'acks=all', '--producer-props', 'acks=all'],
      1, /Choose either --command-property or --producer-props/u],
    ['kafka-producer-perf-test', [...producer, '--command-config', config, '--producer.config', config], 1, /Choose either/u],
    ['kafka-producer-perf-test', [...fileProducer.slice(0, -1), emptyPayload], 1, /at least one payload/u],
    ['kafka-producer-perf-test', ['--bootstrap-server', 'localhost:9092', '--topic', 'orders', '--num-records', '2',
      '--throughput=-1', '--payload-file', payload], 1, /at least one payload/u],
    ['kafka-producer-perf-test', [...fileProducer, '--payload-delimiter', '['], 1, /valid regular expression/u],
    ['kafka-producer-perf-test', [...fileProducer, '--payload-delimiter', 'a*'], 1, /must not match an empty string/u],
    ['kafka-producer-perf-test', ['--bootstrap-server', 'localhost:1', ...producer, '--command-property', 'acks=1'], 1, /requires acks=all/u],
    ['kafka-producer-perf-test', ['--bootstrap-server', 'localhost:1', ...producer, '--command-property', 'acks=2'],
      1, /acks must be -1, 0, 1, or all/u],
    ['kafka-consumer-perf-test', ['--help'], 0, /Usage: kafka-consumer-perf-test/u],
    ['kafka-consumer-perf-test', ['--topic', ' ', '--num-records', '1'], 1, /--topic must not be blank/u],
    ['kafka-consumer-perf-test', ['--topic', 'orders'], 1, /Choose exactly one of --num-records/u],
    ['kafka-consumer-perf-test', [...consumer, '--group', ' '], 1, /--group must not be blank/u],
    ['kafka-consumer-perf-test', ['--include', '[', '--num-records', '1'], 1, /valid JavaScript-compatible/u],
    ['kafka-consumer-perf-test', [...consumer, '--include', 'orders'], 1, /exactly one/u],
    ['kafka-consumer-perf-test', [...consumer, '--command-config', config, '--consumer.config', config], 1, /Choose either/u],
    ['kafka-consumer-perf-test', ['--bootstrap-server', 'localhost:1', ...consumer,
      '--command-property', 'group.protocol=invalid'], 1, /group.protocol must/u],
    ['kafka-consumer-perf-test', ['--bootstrap-server', 'localhost:1', ...consumer,
      '--command-property', 'isolation.level=invalid'], 1, /isolation.level must/u],
    ['kafka-consumer-perf-test', ['--bootstrap-server', 'localhost:1', ...consumer,
      '--command-property', 'group.protocol=consumer', 'session.timeout.ms=1000'], 1, /broker-controlled/u],
    ['kafka-e2e-latency', ['--help'], 0, /Usage: kafka-e2e-latency/u],
    ['kafka-e2e-latency', ['--version'], 0, /Kafka Platform/u],
    ['kafka-e2e-latency', [...latency, '--command-config', config], 1, /require enable.idempotence=true/u],
    ['kafka-e2e-latency', [...latency, '--producer-acks', 'invalid'], 1, /producer-acks must/u],
  ];
  for (let index = 0; index < cases.length; index += 4) {
    await Promise.all(cases.slice(index, index + 4).map(async ([command, args, code, expected]) => {
      const result = await run(command, args);
      assert.equal(result.code, code, `${command} ${args.join(' ')}: ${result.stderr}`);
      assert.match(result.stdout + result.stderr, expected);
    }));
  }
});

test('transactional performance runs report intervals and commit all records', { timeout: 90_000 }, async (t) => {
  const address = await startBroker(t, { autoCreateTopics: false, transactionStateTopicPartitions: 1 });
  const client = new KafkaClient({ brokers: [address], enableMetricsPush: false });
  try {
    await client.createTopics({ topics: [{ name: 'transaction-perf', numPartitions: 1, replicationFactor: 1 }] });
    const produced = await run('kafka-producer-perf-test', [
      '--bootstrap-server', address, '--topic', 'transaction-perf', '--num-records', '3', '--throughput', '20',
      '--payload-monotonic', '--transactional-id', 'performance-transaction', '--transaction-duration-ms', '1',
      '--reporting-interval', '1', '--warmup-records', '1', '--producer-props', 'acks=all',
    ]);
    assert.equal(produced.code, 0, produced.stderr);
    assert.match(produced.stdout, /Use --command-property/u);
    assert.match(produced.stdout, /3 records sent/u);
    assert.match(produced.stdout, /2 steady state records sent/u);
    assert.match(produced.stdout, /records\/sec/u);
    const consumed = await run('kafka-consumer-perf-test', [
      '--bootstrap-server', address, '--topic', 'transaction-perf', '--group', 'transaction-perf-group',
      '--num-records', '3', '--timeout', '5000', '--command-property', 'isolation.level=read_committed',
      'auto.offset.reset=earliest', 'fetch.max.wait.ms=0',
    ]);
    assert.equal(consumed.code, 0, consumed.stderr);
    assert.doesNotMatch(consumed.stdout, /WARNING/u);
  } finally {
    await client.disconnectAsync();
  }
});

test('consumer performance reports detailed intervals while records arrive', { timeout: 60_000 }, async (t) => {
  const address = await startBroker(t, { autoCreateTopics: false, offsetsTopicPartitions: 1 });
  const client = new KafkaClient({ brokers: [address], enableMetricsPush: false });
  try {
    await client.createTopics({ topics: [{ name: 'detailed-perf', numPartitions: 1, replicationFactor: 1 }] });
    const consuming = run('kafka-consumer-perf-test', [
      '--bootstrap-server', address, '--topic', 'detailed-perf', '--group', 'detailed-perf-group',
      '--num-records', '2', '--timeout', '5000', '--show-detailed-stats', '--reporting-interval', '1',
      '--date-format', 'yyyy-MM-dd HH:mm:ss:SSS', '--command-property', 'auto.offset.reset=earliest', 'fetch.max.wait.ms=50',
    ]);
    await new Promise((resolve) => setTimeout(resolve, 500));
    await client.send({ topic: 'detailed-perf', messages: [{ value: 'first' }, { value: 'second' }] });
    const result = await consuming;
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /time, threadId, data.consumed.in.MB/u);
    assert.match(result.stdout, /\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}:\d{3}, 0, /u);
    assert.doesNotMatch(result.stdout, /WARNING/u);
  } finally {
    await client.disconnectAsync();
  }
});

test('consumer performance reports a timeout when no topics match', { timeout: 60_000 }, async (t) => {
  const address = await startBroker(t, { autoCreateTopics: false, offsetsTopicPartitions: 1 });
  const root = await mkdtemp(join(tmpdir(), 'kafka-perf-timeout-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'consumer.properties');
  await writeFile(config, 'auto.offset.reset=earliest\n');
  const result = await run('kafka-consumer-perf-test', [
    '--bootstrap-server', address, '--include', 'missing-.*', '--group', 'empty-perf-group',
    '--num-records', '1', '--timeout', '20', '--consumer.config', config, '--hide-header',
  ]);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /Use --command-config/u);
  assert.match(result.stdout, /WARNING: Exiting before consuming the expected number of records: timeout \(20 ms\)/u);
});
