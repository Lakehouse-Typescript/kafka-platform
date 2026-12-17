import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/index.js';
import { stringifyVerifiableJson, verifiableErrorFields } from '../dist/bin/verifiable-output.js';
import { run, startBroker } from './helpers/cli-broker.mjs';

function events(output) {
  return output.trim().split('\n').filter(Boolean).map(JSON.parse);
}

test('verifiable commands report records, assignments and committed offsets', { timeout: 180_000 }, async (t) => {
  const address = await startBroker(t);
  const client = new KafkaClient({ brokers: [address], enableMetricsPush: false });
  try {
    await client.createTopics({ topics: [{ name: 'verified', numPartitions: 1, replicationFactor: 1 }] });
  } finally {
    await client.disconnectAsync();
  }
  const invoke = async (command, args) => {
    const result = await run(command, ['--bootstrap-server', address, '--topic', 'verified', ...args]);
    assert.equal(result.code, 0, `${command}: ${result.stderr}`);
    return events(result.stdout);
  };
  const produced = await invoke('kafka-verifiable-producer', [
    '--max-messages', '3', '--value-prefix', '7', '--repeating-keys', '2',
    '--message-create-time', String(Date.now()),
  ]);
  assert.equal(produced[0].name, 'startup_complete');
  assert.deepEqual(produced.filter(({ name }) => name === 'producer_send_success')
    .map(({ key, value, partition, offset }) => [key, value, partition, offset]),
  [['0', '7.0', 0, 0], ['1', '7.1', 0, 1], ['0', '7.2', 0, 2]]);
  assert.deepEqual(produced.slice(-2).map(({ name }) => name), ['shutdown_complete', 'tool_data']);
  assert.equal(produced.at(-1).acked, 3);

  const consumed = await invoke('kafka-verifiable-consumer', [
    '--group-id', 'verified-classic', '--max-messages', '3', '--verbose',
    '--assignment-strategies', 'RangeAssignor,RoundRobinAssignor',
  ]);
  assert.ok(consumed.some(({ name }) => name === 'partitions_assigned'));
  assert.deepEqual(consumed.filter(({ name }) => name === 'record_data')
    .map(({ key, value, offset }) => [key, value, offset]), [['0', '7.0', 0], ['1', '7.1', 1], ['0', '7.2', 2]]);
  assert.ok(consumed.some(({ name, success }) => name === 'offsets_committed' && success));
  assert.equal(consumed.at(-1).name, 'shutdown_complete');

  const summarized = await invoke('kafka-verifiable-consumer', [
    '--group-id', 'verified-modern', '--group-protocol', 'consumer', '--max-messages', '3',
  ]);
  assert.equal(summarized.filter(({ name }) => name === 'record_data').length, 0);
  assert.equal(summarized.find(({ name }) => name === 'records_consumed').count, 3);
});

test('verifiable commands validate options and encode event fields', { timeout: 180_000 }, async () => {
  assert.equal(stringifyVerifiableJson({ offset: 9_007_199_254_740_993n, omitted: undefined, list: [null, true] }),
    '{"offset":9007199254740993,"list":[null,true]}');
  assert.deepEqual(verifiableErrorFields(new TypeError('failed')), { exception: 'class TypeError', message: 'failed' });
  assert.deepEqual(verifiableErrorFields('failed'), { exception: 'class Error', message: 'failed' });
  const base = ['--bootstrap-server', 'localhost:9092', '--topic', 'verified'];
  const consumer = [...base, '--group-id', 'group'];
  const cases = [
    ['kafka-verifiable-producer', ['--help'], 0, /Usage: kafka-verifiable-producer/u],
    ['kafka-verifiable-producer', ['--version'], 0, /Kafka Platform/u],
    ['kafka-verifiable-producer', ['--topic', 'verified'], 1, /bootstrap-server and --topic/u],
    ['kafka-verifiable-producer', [...base, '--acks', 'bad'], 1, /--acks must/u],
    ['kafka-verifiable-producer', [...base, '--repeating-keys', '0'], 1, /--repeating-keys must/u],
    ['kafka-verifiable-consumer', ['--help'], 0, /Usage: kafka-verifiable-consumer/u],
    ['kafka-verifiable-consumer', [...consumer, '--group-protocol', 'other'], 1, /group-protocol must/u],
    ['kafka-verifiable-consumer', [...consumer, '--group-protocol', 'consumer', '--session-timeout', '1'], 1, /broker controlled/u],
    ['kafka-verifiable-consumer', [...consumer, '--assignment-strategy', 'other'], 1, /Assignment strategy must/u],
    ['kafka-verifiable-consumer', [...consumer, '--assignment-strategies', 'range,'], 1, /comma-separated/u],
    ['kafka-verifiable-consumer', [...consumer, '--assignment-strategy', 'range', '--assignment-strategies', 'range'], 1, /Choose either/u],
  ];
  for (let index = 0; index < cases.length; index += 4) {
    await Promise.all(cases.slice(index, index + 4).map(async ([command, args, code, expected]) => {
      const result = await run(command, args);
      assert.equal(result.code, code, `${command} ${args.join(' ')}: ${result.stderr}`);
      assert.match(result.stdout + result.stderr, expected);
    }));
  }
});
