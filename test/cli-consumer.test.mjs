import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/index.js';
import { run, startBroker } from './helpers/cli-broker.mjs';

test('console consumer seeks, formats and skips invalid records', {timeout: 180_000}, async (t) => {
  const address = await startBroker(t);
  const client = new KafkaClient({brokers: [address], enableMetricsPush: false});
  t.after(() => client.disconnect());
  await client.connect();
  await client.createTopics({topics: [
    {name: 'console-seek', numPartitions: 1, replicationFactor: 1},
    {name: 'console-binary', numPartitions: 1, replicationFactor: 1},
  ]});
  await client.send({topic: 'console-seek', messages: [
    {partition: 0, key: 'key', value: 'first'}, {partition: 0, key: null, value: null},
  ]});
  const integer = Buffer.alloc(4);
  integer.writeInt32BE(42);
  await client.send({topic: 'console-binary', messages: [
    {partition: 0, value: Buffer.from([1])}, {partition: 0, value: integer},
  ]});
  const consume = (...args) => run('kafka-console-consumer', ['--bootstrap-server', address, ...args]);

  const logged = await consume('--topic', 'console-seek', '--partition', '0', '--offset', '1',
    '--max-messages', '1', '--formatter', 'LoggingMessageFormatter', '--formatter-property', 'print.key=true');
  assert.equal(logged.code, 0, logged.stderr);
  assert.equal(logged.stdout, 'null\tnull\n');
  assert.match(logged.stderr, /CreateTime:\d+, key:null, value:null/u);

  const noop = await consume('--topic', 'console-seek', '--partition', '0', '--offset', 'earliest',
    '--max-messages', '1', '--formatter', 'NoOpMessageFormatter');
  assert.equal(noop.code, 0, noop.stderr);
  assert.equal(noop.stdout, '');

  const latest = await consume('--topic', 'console-seek', '--partition', '0', '--offset', 'latest', '--timeout-ms', '100');
  assert.equal(latest.code, 0, latest.stderr);
  assert.equal(latest.stdout, '');
  const absent = await consume('--include', 'no-matching-topic', '--timeout-ms', '50');
  assert.equal(absent.code, 0, absent.stderr);
  assert.equal(absent.stdout, '');

  const binary = ['--topic', 'console-binary', '--partition', '0', '--from-beginning', '--max-messages', '2',
    '--value-deserializer', 'IntegerDeserializer'];
  const rejected = await consume(...binary);
  assert.equal(rejected.code, 1);
  assert.match(rejected.stderr, /IntegerDeserializer requires a 4-byte/u);
  const skipped = await consume(...binary, '--skip-message-on-error');
  assert.equal(skipped.code, 0, skipped.stderr);
  assert.equal(skipped.stdout, '42\n');
  assert.match(skipped.stderr, /Skipping Kafka record console-binary-0@0/u);

  await client.send({topic: 'console-binary', messages: [
    {partition: 0, key: integer, value: 'keyed'},
  ]});
  const keyed = await consume('--topic', 'console-binary', '--partition', '0', '--offset', '2',
    '--max-messages', '1', '--key-deserializer', 'IntegerDeserializer',
    '--formatter-property', 'print.key=true');
  assert.equal(keyed.code, 0, keyed.stderr);
  assert.equal(keyed.stdout, '42\tkeyed\n');
});

test('console consumer validates offsets, group settings and formatter options', {timeout: 180_000}, async () => {
  const base = ['--bootstrap-server', 'localhost:1', '--topic', 'orders'];
  const cases = [
    [['--command-config', 'a', '--consumer.config', 'b'], /Choose either --command-config/u],
    [['--command-property', 'a=b', '--consumer-property', 'a=b'], /Choose either --command-property/u],
    [['--formatter-property', 'a=b', '--property', 'a=b'], /Choose either --formatter-property/u],
    [['--group', ''], /group must not be empty/u],
    [['--command-property', 'group.id='], /group.id must not be empty/u],
    [['--group', 'a', '--command-property', 'group.id=b'], /must use the same/u],
    [['--partition', '0', '--group', 'a'], /cannot be used together/u],
    [['--partition', '0', '--offset', 'bad'], /offset must be a non-negative integer/u],
    [['--partition', '0', '--offset', '9223372036854775808'], /offset must not exceed/u],
    [['--max-messages', 'bad'], /max-messages must be a non-negative integer/u],
    [['--max-messages', '2147483648'], /max-messages must be between 0 and 2147483647/u],
    [['--timeout-ms', '2147483648'], /timeout-ms must be between 0 and 2147483647/u],
    [['--partition', '2147483648'], /partition must be between 0 and 2147483647/u],
    [['--consumer-property', 'max.poll.records=0'], /max.poll.records must be between 1 and 2147483647/u],
    [['--from-beginning', '--consumer-property', 'auto.offset.reset=latest'], /from-beginning conflicts/u],
    [['--isolation-level', 'other'], /isolation-level must/u],
    [['--consumer-property', 'group.protocol=other'], /group.protocol must/u],
    [['--consumer-property', 'group.protocol=consumer', '--consumer-property', 'session.timeout.ms=1000'],
      /broker-controlled/u],
    [['--formatter', 'custom'], /Custom Java message formatters/u],
  ];
  for (let index = 0; index < cases.length; index += 5) {
    await Promise.all(cases.slice(index, index + 5).map(async ([args, message]) => {
      const result = await run('kafka-console-consumer', [...base, ...args]);
      assert.equal(result.code, 1, args.join(' ') + ': ' + result.stderr);
      assert.match(result.stderr, message);
    }));
  }
});
