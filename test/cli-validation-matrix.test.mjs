import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const execute = promisify(execFile);

async function rejected(command, args) {
  const path = fileURLToPath(new URL(`../dist/bin/${command}.js`, import.meta.url));
  try {
    await execute(process.execPath, [path, ...args], { timeout: 30_000 });
    assert.fail(`${command} unexpectedly succeeded`);
  } catch (error) {
    assert.equal(error.code, 1, `${command} ${args.join(' ')}: ${error.message}`);
    return error.stderr;
  }
}

test('console consumers and administration tools validate options before connecting', { timeout: 180_000 }, async () => {
  const broker = ['--bootstrap-server', 'localhost:1'];
  const election = ['--election-type', 'preferred'];
  const cases = [
    ['kafka-console-consumer', [], /--bootstrap-server is required/u],
    ['kafka-console-consumer', [...broker, '--topic', ' '], /--topic must not be blank/u],
    ['kafka-console-consumer', [...broker, '--topic', 'orders', '--include', 'orders'], /Choose exactly one/u],
    ['kafka-console-consumer', [...broker, '--include', '['], /valid JavaScript-compatible regular expression/u],
    ['kafka-console-consumer', [...broker, '--include', 'orders', '--partition', '0'], /--partition requires --topic/u],
    ['kafka-console-consumer', [...broker, '--topic', 'orders', '--offset', '1'], /--offset requires --partition/u],
    ['kafka-console-consumer', [...broker, '--topic', 'orders', '--partition', '0', '--offset', '1', '--from-beginning'],
      /Choose either --from-beginning or --offset/u],
    ['kafka-console-consumer', ['--bootstrap-server', ',', '--topic', 'orders'], /one or more broker addresses/u],
    ['kafka-console-share-consumer', [...broker, '--topic', ' '], /--topic is required and must not be blank/u],
    ['kafka-console-share-consumer', [...broker, '--topic', 'orders', '--command-property', 'a=b', '--consumer-property', 'a=b'],
      /Choose either --command-property or --consumer-property/u],
    ['kafka-console-share-consumer', [...broker, '--topic', 'orders', '--formatter-property', 'a=b', '--property', 'a=b'],
      /Choose either --formatter-property or --property/u],
    ['kafka-console-share-consumer', [...broker, '--topic', 'orders', '--reject', '--release'], /Choose either --reject or --release/u],
    ['kafka-console-share-consumer', [...broker, '--topic', 'orders', '--group='], /--group must not be empty/u],
    ['kafka-console-share-consumer', [...broker, '--topic', 'orders', '--max-messages', 'bad'], /non-negative integer/u],
    ['kafka-console-share-consumer', [...broker, '--topic', 'orders', '--timeout-ms', '2147483648'], /must be between/u],
    ['kafka-console-share-consumer', ['--bootstrap-server', ',', '--topic', 'orders'], /one or more broker addresses/u],
    ['kafka-delete-records', ['unexpected'], /does not accept positional arguments/u],
    ['kafka-delete-records', [], /requires --bootstrap-server/u],
    ['kafka-delete-records', ['--bootstrap-server', ','], /contains an empty address/u],
    ['kafka-delete-records', broker, /requires --offset-json-file/u],
    ['kafka-leader-election', ['unexpected'], /does not accept positional arguments/u],
    ['kafka-leader-election', [...election, '--all-topic-partitions'], /requires --bootstrap-server/u],
    ['kafka-leader-election', [...election, ...broker, '--topic', 'orders'], /--topic requires a non-empty topic name and --partition/u],
    ['kafka-leader-election', [...election, ...broker, '--topic', 'orders', '--partition', '2147483648'], /--partition must be a non-negative INT32/u],
    ['kafka-leader-election', [...election, ...broker, '--all-topic-partitions', '--partition', '1'], /--partition is only allowed with --topic/u],
    ['kafka-leader-election', [...election, '--bootstrap-server', ',', '--all-topic-partitions'], /contains an empty address/u],
    ['kafka-log-dirs', ['unexpected'], /does not accept positional arguments/u],
    ['kafka-log-dirs', [], /requires --describe/u],
    ['kafka-log-dirs', ['--describe'], /requires at least one --bootstrap-server/u],
    ['kafka-log-dirs', [...broker, '--describe', '--broker-list', 'invalid'], /Invalid broker ID/u],
    ['kafka-log-dirs', [...broker, '--describe', '--broker-list', '2147483648'], /Invalid broker ID/u],
  ];
  for (let index = 0; index < cases.length; index += 3) {
    await Promise.all(cases.slice(index, index + 3).map(async ([command, args, message]) => {
      assert.match(await rejected(command, args), message, `${command} ${args.join(' ')}`);
    }));
  }
});

test('producer, performance and Streams tools validate their input ranges and scopes', { timeout: 180_000 }, async () => {
  const broker = ['--bootstrap-server', 'localhost:1'];
  const producer = [...broker, '--topic', 'orders'];
  const latency = [...producer, '--num-records', '1', '--producer-acks', 'all', '--record-size', '10'];
  const app = ['--application-id', 'orders-app'];
  const cases = [
    ['kafka-console-producer', [], /--bootstrap-server is required/u],
    ['kafka-console-producer', [...broker, '--topic', ' '], /--topic is required and must not be blank/u],
    ['kafka-console-producer', [...producer, '--request-required-acks', 'invalid'], /--request-required-acks must be/u],
    ['kafka-console-producer', [...producer, '--compression-codec', 'invalid'], /--compression-codec must be/u],
    ['kafka-console-producer', [...producer, '--request-timeout-ms', 'bad'], /--request-timeout-ms must be a non-negative integer/u],
    ['kafka-console-producer', [...producer, '--max-memory-bytes', 'bad'], /--max-memory-bytes must be a positive integer/u],
    ['kafka-console-producer', [...producer, '--command-property', 'a=b', '--producer-property', 'a=b'], /Choose either/u],
    ['kafka-consumer-perf-test', ['--include', '['], /valid JavaScript-compatible regular expression/u],
    ['kafka-consumer-perf-test', ['--topic', 'orders', '--num-records', '0'], /--num-records/u],
    ['kafka-consumer-perf-test', ['--topic', 'orders', '--num-records', '1', '--group', ' '], /--group must not be blank/u],
    ['kafka-e2e-latency', [...latency, '--topic', ' '], /--topic must not be blank/u],
    ['kafka-e2e-latency', [...producer, '--num-records', '1', '--producer-acks', 'bad', '--record-size', '10'],
      /--producer-acks must be 1 or all/u],
    ['kafka-e2e-latency', [...producer, '--num-records', '0', '--producer-acks', 'all', '--record-size', '10'], /--num-records/u],
    ['kafka-streams-application-reset', ['unexpected'], /accept positional arguments/u],
    ['kafka-streams-application-reset', [], /--application-id is required/u],
    ['kafka-streams-application-reset', [...app, '--input-topics', 'orders,orders'], /non-empty and unique/u],
    ['kafka-streams-application-reset', [...app, '--input-topics', 'orders', '--intermediate-topics', 'orders'],
      /cannot be both an input topic and an intermediate topic/u],
    ['kafka-streams-application-reset', [...app, '--to-earliest', '--to-latest'], /Choose one input offset target/u],
    ['kafka-streams-application-reset', [...app, '--shift-by', 'bad'], /--shift-by must be an integer/u],
    ['kafka-streams-application-reset', [...app, '--by-duration', 'P9999999D'], /resolves to an invalid timestamp/u],
    ['kafka-streams-application-reset', [...app, '--timeout', '0'], /--timeout must be between/u],
  ];
  for (let index = 0; index < cases.length; index += 3) {
    await Promise.all(cases.slice(index, index + 3).map(async ([command, args, message]) => {
      assert.match(await rejected(command, args), message, `${command} ${args.join(' ')}`);
    }));
  }
});

test('group, transaction and quorum commands validate their operation scopes', { timeout: 180_000 }, async () => {
  const broker = ['--bootstrap-server', 'localhost:9092'];
  const group = [...broker, '--group', 'orders-group'];
  const partition = ['--topic', 'orders', '--partition', '0'];
  const cases = [
    ['kafka-share-groups', [...broker, '--delete'], /--delete requires one or more --group/u],
    ['kafka-share-groups', [...group, '--describe', '--state', '--members'], /mutually exclusive/u],
    ['kafka-share-groups', [...group, '--delete-offsets', '--topic', 'orders:0'], /whole --topic/u],
    ['kafka-share-groups', [...group, '--reset-offsets'], /Choose exactly one offset target/u],
    ['kafka-share-groups', [...group, '--reset-offsets', '--to-current', '--to-latest'], /Choose exactly one offset target/u],
    ['kafka-share-groups', [...group, '--reset-offsets', '--to-datetime', 'invalid'], /valid date and time/u],
    ['kafka-share-groups', [...group, '--reset-offsets', '--from-file='], /requires a file path/u],
    ['kafka-share-groups', [...group, '--reset-offsets', '--to-current'], /requires exactly one of --all-topics/u],
    ['kafka-share-groups', [...group, '--reset-offsets', '--to-current', '--all-topics'], /--dry-run or --execute/u],
    ['kafka-share-groups', [...broker, '--list', '--state-filter', 'invalid'], /accepts Empty, Stable, or Dead/u],
    ['kafka-transactions', [], /Choose one transaction command/u],
    ['kafka-transactions', ['list'], /requires --bootstrap-server/u],
    ['kafka-transactions', [...broker, 'list', '--state-filter='], /must not be empty/u],
    ['kafka-transactions', [...broker, 'list', '--duration-filter', 'bad'], /must be an integer/u],
    ['kafka-transactions', [...broker, 'list', '--producer-id-filter=-1'], /supported INT64 range/u],
    ['kafka-transactions', [...broker, 'describe'], /requires --transactional-id/u],
    ['kafka-transactions', [...broker, 'describe-producers', '--topic', 'orders'], /both --topic and --partition/u],
    ['kafka-transactions', [...broker, 'find-hanging'], /requires either --topic or --broker-id/u],
    ['kafka-transactions', [...broker, 'find-hanging', '--broker-id', '1', '--partition', '0'], /--partition requires --topic/u],
    ['kafka-transactions', [...broker, 'abort', ...partition], /abort requires --start-offset/u],
    ['kafka-transactions', [...broker, 'abort', ...partition, '--start-offset', '0', '--producer-id', '1'], /cannot be combined/u],
    ['kafka-metadata-quorum', ['describe'], /exactly one of --bootstrap-server or --bootstrap-controller/u],
    ['kafka-metadata-quorum', [...broker, '--bootstrap-controller', 'localhost:9093', 'describe'], /exactly one of/u],
    ['kafka-metadata-quorum', ['--bootstrap-server', ',', 'describe'], /contains an empty address/u],
    ['kafka-metadata-quorum', [...broker, 'remove-controller', '--controller-id', '2147483648'], /non-negative INT32/u],
    ['kafka-metadata-quorum', [...broker, 'remove-controller', '--controller-id', '1'], /requires --controller-directory-id/u],
  ];
  for (let index = 0; index < cases.length; index += 3) {
    await Promise.all(cases.slice(index, index + 3).map(async ([command, args, message]) => {
      assert.match(await rejected(command, args), message, `${command} ${args.join(' ')}`);
    }));
  }
});

test('client tools validate endpoint, group and producer configuration choices', { timeout: 120_000 }, async () => {
  const broker = ['--bootstrap-server', 'localhost:1'];
  const consumer = [...broker, '--topic', 'orders', '--group-id', 'workers'];
  const producer = [...broker, '--topic', 'orders', '--num-records', '1', '--throughput=-1', '--record-size', '10'];
  const cases = [
    ['kafka-cluster', ['cluster-id'], /exactly one of --bootstrap-server or --bootstrap-controller/u],
    ['kafka-cluster', ['cluster-id', ...broker, '--bootstrap-controller', 'localhost:2'], /exactly one of/u],
    ['kafka-cluster', ['cluster-id', ...broker, '--config', 'a', '--command-config', 'b'], /cannot be specified together/u],
    ['kafka-verifiable-consumer', ['--topic', 'orders'], /--bootstrap-server, --topic, and --group-id are required/u],
    ['kafka-verifiable-consumer', ['--bootstrap-server', ',', '--topic', 'orders', '--group-id', 'workers'],
      /one or more broker addresses/u],
    ['kafka-verifiable-consumer', [...consumer, '--group-protocol', 'other'], /must be classic or consumer/u],
    ['kafka-verifiable-consumer', [...consumer, '--group-protocol', 'consumer', '--session-timeout', '1000'],
      /session-timeout is broker controlled/u],
    ['kafka-verifiable-consumer', [...consumer, '--assignment-strategy', 'range', '--assignment-strategies', 'range'],
      /Choose either --assignment-strategy or --assignment-strategies/u],
    ['kafka-verifiable-consumer', [...consumer, '--command-config', 'a', '--consumer.config', 'b'],
      /Choose either --command-config or --consumer.config/u],
    ['kafka-verifiable-share-consumer', ['--topic', 'orders'], /--bootstrap-server, --topic, and --group-id are required/u],
    ['kafka-verifiable-share-consumer', ['--bootstrap-server', ',', '--topic', 'orders', '--group-id', 'workers'],
      /one or more broker addresses/u],
    ['kafka-producer-perf-test', [...producer, '--command-config', 'a', '--producer.config', 'b'],
      /Choose either --command-config or --producer.config/u],
    ['kafka-producer-perf-test', [...producer, '--key-distribution', 'range'], /--record-key-range is required/u],
    ['kafka-producer-perf-test', [...producer, '--record-key-range', '10'], /requires a range or random key distribution/u],
    ['kafka-streams-groups', [...broker, '--reset-offsets', '--group', 'app', '--all-input-topics', '--to-current',
      '--dry-run', '--verbose'], /accepts one Streams group and an input-topic scope/u],
  ];
  for (let index = 0; index < cases.length; index += 3) {
    await Promise.all(cases.slice(index, index + 3).map(async ([command, args, message]) => {
      assert.match(await rejected(command, args), message, `${command} ${args.join(' ')}`);
    }));
  }
  for (const command of ['kafka-verifiable-consumer', 'kafka-verifiable-share-consumer']) {
    const path = fileURLToPath(new URL(`../dist/bin/${command}.js`, import.meta.url));
    const { stdout, stderr } = await execute(process.execPath, [path, '--version']);
    assert.match(stdout, /^Kafka Platform \d+\.\d+\.\d+/u);
    assert.equal(stderr, '');
  }
});

test('helpful argument errors and versions work before connecting or starting a worker', async () => {
  for (const command of ['kafka-topics', 'connect-distributed']) {
    const path = fileURLToPath(new URL(`../dist/bin/${command}.js`, import.meta.url));
    const { stdout, stderr } = await execute(process.execPath, [path, '--version']);
    assert.match(stdout, /^Kafka Platform \d+\.\d+\.\d+/u);
    assert.equal(stderr, '');
    const message = await rejected(command, ['--unknown-option']);
    assert.ok(message.includes(`${command} --help`));
    assert.match(message, /--unknown-option/u);
    assert.doesNotMatch(message, /node:internal|\n\s+at /u);
  }
});
