import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaClient } from '../dist/client/index.js';

import { run, startBroker } from './helpers/cli-broker.mjs';

test('topic and console commands manage and read records through a broker', { timeout: 180_000 }, async (t) => {
  const address = await startBroker(t);
  const connection = ['--bootstrap-server', address];
  const command = async (name, args, input) => {
    const result = await run(name, [...connection, ...args], input);
    assert.equal(result.code, 0, `${name}: ${result.stderr}`);
    return result.stdout;
  };
  const topics = (args) => command('kafka-topics', args);
  assert.match(await topics(['--create', '--topic', 'orders-cli', '--partitions', '1', '--replication-factor', '1',
    '--config', 'retention.ms=60000', '--validate-only']), /Validated topic orders-cli/u);
  assert.match(await topics(['--create', '--topic', 'orders-cli', '--partitions', '1', '--replication-factor', '1',
    '--config', 'retention.ms=60000']), /Created topic orders-cli/u);
  assert.match(await topics(['--list', '--exclude-internal']), /orders-cli/u);
  assert.match(await topics(['--describe', '--topic', 'orders-cli']), /PartitionCount: 1/u);

  await command('kafka-console-producer', ['--topic', 'orders-cli', '--sync',
    '--reader-property', 'parse.key=true', '--reader-property', 'parse.headers=true'],
  'source:web\tfirst\tone\nsource:mobile\tsecond\ttwo\n');
  const records = await command('kafka-console-consumer', ['--topic', 'orders-cli', '--partition', '0',
    '--from-beginning', '--max-messages', '2', '--timeout-ms', '30000',
    '--formatter-property', 'print.key=true', '--formatter-property', 'print.headers=true',
    '--formatter-property', 'print.offset=true']);
  assert.match(records, /source:web.*first.*one/u);
  assert.match(records, /source:mobile.*second.*two/u);
  const configs = (args) => command('kafka-configs', args);
  const entity = ['--entity-type', 'topics', '--entity-name', 'orders-cli'];
  assert.match(await configs(['--list', '--entity-type', 'topics']), /orders-cli/u);
  assert.match(await configs(['--describe', ...entity, '--config', 'retention.ms']), /retention.ms=60000/u);
  assert.match(await configs(['--alter', ...entity, '--add-config', 'retention.ms=120000', '--validate-only']), /Validated config/u);
  assert.match(await configs(['--alter', ...entity, '--add-config', 'retention.ms=120000']), /Updated config/u);
  assert.match(await configs(['--describe', ...entity, '--config', 'retention.ms']), /retention.ms=120000/u);
  assert.match(await command('kafka-get-offsets', ['--topic', 'orders-cli', '--time', 'earliest']), /orders-cli:0:0/u);
  assert.match(await command('kafka-get-offsets', ['--topic-partitions', 'orders-cli:0', '--time', 'latest']), /orders-cli:0:2/u);

  const groupRecords = await command('kafka-console-consumer', ['--include', 'orders-cli', '--group', 'cli-group',
    '--from-beginning', '--max-messages', '1', '--timeout-ms', '30000']);
  assert.match(groupRecords, /one/u);
  const groups = (args) => command('kafka-consumer-groups', args);
  assert.match(await groups(['--list']), /cli-group/u);
  assert.match(await groups(['--describe', '--group', 'cli-group', '--state']), /cli-group/u);
  assert.match(await groups(['--describe', '--group', 'cli-group', '--offsets']), /orders-cli/u);
  assert.match(await groups(['--reset-offsets', '--group', 'cli-group', '--topic', 'orders-cli',
    '--to-earliest', '--dry-run']), /orders-cli/u);
  assert.match(await groups(['--reset-offsets', '--group', 'cli-group', '--topic', 'orders-cli',
    '--to-latest', '--execute']), /orders-cli/u);
  assert.match(await groups(['--delete-offsets', '--group', 'cli-group', '--topic', 'orders-cli']), /orders-cli/u);
  assert.match(await groups(['--delete', '--group', 'cli-group']), /cli-group/u);
  assert.match(await command('kafka-transactions', ['describe-producers', '--topic', 'orders-cli', '--partition', '0']),
    /ProducerId/u);
  assert.match(await topics(['--alter', '--topic', 'orders-cli', '--partitions', '2']), /Updated partition count/u);
  assert.match(await topics(['--describe', '--topic', 'orders-cli']), /PartitionCount: 2/u);
  assert.match(await topics(['--delete', '--topic', 'orders-cli']), /Deleted topic orders-cli/u);
});

test('topic and console commands validate their arguments', { timeout: 180_000 }, async () => {
  const cases = [
    ['kafka-topics', ['--help'], 0, /Usage: kafka-topics/u],
    ['kafka-topics', ['--list', '--describe'], 1, /Choose exactly one/u],
    ['kafka-topics', ['--create', '--topic', 'a', '--config', 'invalid'], 1, /Expected name=value/u],
    ['kafka-topics', ['--create', '--topic', 'a', '--topic', 'a'], 1, /must be unique/u],
    ['kafka-topics', ['--create', '--topic', 'a', '--partitions', '0'], 1, /must be between/u],
    ['kafka-topics', ['--create', '--topic', 'a', '--replica-assignment', '1:1'], 1, /invalid partition/u],
    ['kafka-topics', ['--create', '--topic', 'a', '--replica-assignment', '1,2:3'], 1, /same replication factor/u],
    ['kafka-topics', ['--alter', '--topic', 'a'], 1, /requires --partitions/u],
    ['kafka-topics', ['--list', '--topic', 'a'], 1, /does not accept --topic/u],
    ['kafka-console-producer', ['--help'], 0, /Usage: kafka-console-producer/u],
    ['kafka-console-producer', [], 1, /bootstrap-server is required/u],
    ['kafka-console-producer', ['--bootstrap-server', 'localhost:9092', '--topic', 'a', '--line-reader', 'other'], 1, /Custom Java line readers/u],
    ['kafka-console-consumer', ['--help'], 0, /Usage: kafka-console-consumer/u],
    ['kafka-console-consumer', ['--bootstrap-server', 'localhost:9092', '--include', '['], 1, /regular expression/u],
    ['kafka-console-consumer', ['--bootstrap-server', 'localhost:9092', '--topic', 'a', '--offset', '1'], 1, /offset requires --partition/u],
    ['kafka-console-consumer', ['--bootstrap-server', 'localhost:9092', '--topic', 'a', '--partition', '0', '--offset', '1',
      '--from-beginning'], 1, /Choose either --from-beginning or --offset/u],
    ['kafka-configs', ['--describe', '--entity-name', 'a'], 1, /require --entity-type/u],
    ['kafka-configs', ['--list', '--entity-type', 'a', '--entity-type', 'a'], 1, /unique/u],
    ['kafka-get-offsets', ['--topic', '['], 1, /regular expression/u],
    ['kafka-get-offsets', ['--time', 'wrong'], 1, /--time must/u],
    ['kafka-consumer-groups', ['--reset-offsets', '--group', 'g'], 1, /offset target/u],
    ['kafka-consumer-groups', ['--list', '--type', 'other'], 1, /--type must/u],
    ['kafka-transactions', ['describe', '--bootstrap-server', 'localhost:9092'], 1, /transactional-id/u],
    ['kafka-transactions', ['abort', '--bootstrap-server', 'localhost:9092', '--topic', 'a', '--partition', '0'], 1, /abort requires/u],
  ];
  for (let index = 0; index < cases.length; index += 4) {
    await Promise.all(cases.slice(index, index + 4).map(async ([name, args, code, expected]) => {
      const result = await run(name, args);
      assert.equal(result.code, code, `${name} ${args.join(' ')}: ${result.stderr}`);
      assert.match(result.stdout + result.stderr, expected);
    }));
  }
});

test('topic commands reject incompatible and malformed options before connecting', { timeout: 180_000 }, async () => {
  const cases = [
    [['unexpected', '--list'], /does not accept positional arguments/u],
    [['--create'], /--create requires at least one --topic/u],
    [['--delete'], /--delete requires at least one --topic/u],
    [['--describe', '--topic='], /--topic cannot be empty/u],
    [['--create', '--topic', 'a', '--config', 'x=1', '--config', 'x=2'], /empty or duplicate name/u],
    [['--create', '--topic', 'a', '--config', ' =value'], /empty or duplicate name/u],
    [['--create', '--topic', 'a', '--replica-assignment='], /must list one broker assignment/u],
    [['--create', '--topic', 'a', '--replica-assignment', 'x'], /must be an integer/u],
    [['--create', '--topic', 'a', '--partitions', '2', '--replica-assignment', '1'], /cannot be combined/u],
    [['--create', '--topic', 'a', '--replication-factor', '1', '--replica-assignment', '1'], /cannot be combined/u],
    [['--list', '--config', 'x=1'], /--config is available with --create/u],
    [['--list', '--replica-assignment', '1'], /--replica-assignment is available with --create/u],
    [['--list', '--replication-factor', '1'], /--replication-factor is available with --create/u],
    [['--describe', '--partitions', '2'], /--partitions is available with --create or --alter/u],
    [['--alter', '--topic', 'a', '--partitions', 'invalid'], /--partitions must be an integer/u],
    [['--list', '--timeout-ms', '1'], /--timeout-ms is available/u],
    [['--list', '--validate-only'], /--validate-only is available/u],
    [['--delete', '--topic', 'a', '--exclude-internal'], /--exclude-internal is available/u],
    [['--list'], /requires at least one --bootstrap-server/u],
    [['--list', '--bootstrap-server=localhost:9092,'], /requires at least one --bootstrap-server/u],
  ];
  for (let index = 0; index < cases.length; index += 4) {
    await Promise.all(cases.slice(index, index + 4).map(async ([args, expected]) => {
      const result = await run('kafka-topics', args);
      assert.equal(result.code, 1, args.join(' '));
      assert.match(result.stderr, expected, args.join(' '));
    }));
  }
});

test('topic commands report broker errors and preserve successful results', { timeout: 180_000 }, async (t) => {
  const address = await startBroker(t);
  const invoke = (args) => run('kafka-topics', ['--bootstrap-server', address, ...args]);
  const created = await invoke(['--create', '--topic', 'existing', '--replica-assignment', '1']);
  assert.equal(created.code, 0, created.stderr);
  const duplicate = await invoke(['--create', '--topic', 'existing', '--topic', 'new-topic']);
  assert.equal(duplicate.code, 1);
  assert.match(duplicate.stdout, /Created topic new-topic/u);
  assert.match(duplicate.stderr, /Unable to create topic existing: TOPIC_ALREADY_EXISTS/u);
  const missing = await invoke(['--describe', '--topic', 'missing-topic']);
  assert.equal(missing.code, 1);
  assert.match(missing.stderr, /Unable to describe topic missing-topic/u);
  const altered = await invoke(['--alter', '--topic', 'missing-topic', '--partitions', '2']);
  assert.equal(altered.code, 1);
  assert.match(altered.stderr, /Unable to increase partitions for missing-topic/u);
  const deleted = await invoke(['--delete', '--topic', 'missing-topic']);
  assert.equal(deleted.code, 1);
  assert.match(deleted.stderr, /Unable to delete topic missing-topic/u);
});

test('config, group and transaction commands cover administrative workflows', { timeout: 240_000 }, async (t) => {
  const address = await startBroker(t);
  const root = await mkdtemp(join(tmpdir(), 'kafka-cli-admin-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  const command = async (name, args) => {
    const result = await run(name, ['--bootstrap-server', address, ...args]);
    assert.equal(result.code, 0, `${name} ${args.join(' ')}: ${result.stderr}`);
    return result.stdout;
  };
  const configs = (...args) => command('kafka-configs', args);
  const client = new KafkaClient({brokers: [address], enableMetricsPush: false});
  t.after(() => client.disconnect());
  await client.connect();
  await client.createTopics({topics: [{name: 'admin-cli', numPartitions: 2, replicationFactor: 1}]});
  await client.send({topic: 'admin-cli', messages: [
    {partition: 0, value: 'one'}, {partition: 0, value: 'two'}, {partition: 1, value: 'three'},
  ]});

  assert.match(await configs('--describe', '--entity-type', 'topics', '--include-synonyms', '--include-documentation'), /admin-cli/u);
  assert.match(await configs('--describe', '--entity-type', 'brokers', '--entity-name', '1', '--config', 'log.retention.ms'),
    /log.retention.ms/u);
  assert.match(await configs('--describe', '--broker-logger', '1', '--config', 'kafka.server'), /broker logger/u);
  assert.match(await configs('--alter', '--broker-logger', '1', '--add-config', 'kafka.server=DEBUG', '--validate-only'), /Validated/u);
  const properties = join(root, 'configs.properties');
  await writeFile(properties, 'retention.ms=45000\n');
  assert.match(await configs('--alter', '--entity-type', 'topics', '--entity-name', 'admin-cli', '--add-config-file', properties), /Updated/u);
  assert.match(await configs('--describe', '--entity-type', 'topics', '--entity-name', 'admin-cli', '--config', 'retention.ms'), /45000/u);
  assert.match(await configs('--alter', '--entity-type', 'topics', '--entity-name', 'admin-cli', '--delete-config', 'retention.ms'), /Updated/u);
  assert.match(await configs('--alter', '--entity-type', 'groups', '--entity-name', 'workers',
    '--add-config', 'streams.num.standby.replicas=1'), /Updated/u);
  assert.match(await configs('--describe', '--entity-type', 'groups', '--entity-name', 'workers'), /streams.num.standby.replicas=1/u);

  const quota = ['--entity-type', 'clients', '--entity-name', 'cli-client'];
  assert.match(await configs('--alter', ...quota, '--add-config', 'request_percentage=25', '--validate-only'), /Validated quota/u);
  assert.match(await configs('--alter', ...quota, '--add-config', 'request_percentage=25'), /Updated quota/u);
  assert.match(await configs('--describe', ...quota), /client-id 'cli-client'.*request_percentage=25/u);
  assert.match(await configs('--describe', '--entity-type', 'clients'), /cli-client/u);
  assert.match(await configs('--alter', ...quota, '--delete-config', 'request_percentage'), /Updated quota/u);
  assert.match(await configs('--alter', '--entity-type', 'ips', '--entity-default',
    '--add-config', 'connection_creation_rate=5', '--validate-only'), /default ip/u);

  const passwordFile = join(root, 'password');
  await writeFile(passwordFile, 'temporary-test-password\n');
  const user = ['--entity-type', 'users', '--entity-name', 'cli-user'];
  assert.match(await configs('--alter', ...user, '--password-file', passwordFile,
    '--add-config', 'SCRAM-SHA-256=[iterations=4096]'), /Updated SCRAM/u);
  assert.match(await configs('--describe', '--scram', ...user), /cli-user\s+SCRAM-SHA-256\s+4096/u);
  assert.match(await configs('--describe', '--scram', '--entity-type', 'users'), /cli-user/u);
  assert.match(await configs('--alter', ...user, '--delete-config', 'SCRAM-SHA-256'), /Updated SCRAM/u);

  const group = await command('kafka-console-consumer', ['--topic', 'admin-cli', '--group', 'admin-cli-group',
    '--from-beginning', '--max-messages', '1', '--timeout-ms', '30000']);
  assert.match(group, /one|three/u);
  const groups = (...args) => command('kafka-consumer-groups', args);
  assert.match(await groups('--describe', '--group', 'admin-cli-group', '--members'), /GROUP\s+CONSUMER-ID/u);
  for (const target of [['--to-current'], ['--shift-by=100'], ['--shift-by=-100'], ['--to-offset', '999'],
    ['--to-datetime', '1970-01-02T00:00:00Z'], ['--by-duration', 'PT1S']]) {
    assert.match(await groups('--reset-offsets', '--group', 'admin-cli-group', '--topic', 'admin-cli:0',
      ...target, '--dry-run'), /admin-cli\s+0/u);
  }
  const offsetFile = join(root, 'offsets.csv');
  await writeFile(offsetFile, 'topic,partition,offset\nadmin-cli,0,1\nadmin-cli,1,1\n');
  assert.equal(await groups('--reset-offsets', '--group', 'admin-cli-group', '--from-file', offsetFile, '--export'),
    'admin-cli,0,1\nadmin-cli,1,1\n');
  assert.match(await groups('--reset-offsets', '--group', 'admin-cli-group', '--from-file', offsetFile, '--execute'), /Reset 2 offsets/u);
  assert.match(await groups('--reset-offsets', '--group', 'admin-cli-group', '--all-topics', '--to-current', '--export'), /admin-cli/u);

  const producer = new KafkaClient({brokers: [address], transactionalId: 'cli-transaction', enableMetricsPush: false});
  t.after(() => producer.disconnect());
  await producer.connect();
  producer.beginTransaction();
  await producer.send({topic: 'admin-cli', messages: [{partition: 0, value: 'transactional'}]});
  const transactions = (...args) => command('kafka-transactions', args);
  assert.match(await transactions('list', '--transactional-id-pattern', 'cli-.*', '--state-filter', 'Ongoing'), /cli-transaction/u);
  assert.match(await transactions('describe', '--transactional-id', 'cli-transaction'), /cli-transaction.*Ongoing/u);
  assert.match(await transactions('describe-producers', '--topic', 'admin-cli', '--partition', '0', '--broker-id', '1'), /ProducerId/u);
  const hanging = await transactions('find-hanging', '--topic', 'admin-cli', '--partition', '0', '--max-transaction-timeout', '0');
  assert.equal(hanging.trim().split('\n').length, 2);
  assert.match(await transactions('abort', '--topic', 'admin-cli', '--partition', '0', '--start-offset', '2'), /Aborted transaction/u);
  assert.match(await transactions('find-hanging', '--broker-id', '1', '--max-transaction-timeout', '0'), /StartOffset/u);

  const explicit = new KafkaClient({brokers: [address], transactionalId: 'cli-explicit', enableMetricsPush: false});
  t.after(() => explicit.disconnect());
  await explicit.connect();
  explicit.beginTransaction();
  await explicit.send({topic: 'admin-cli', messages: [{partition: 1, value: 'explicit'}]});
  const producers = await client.admin.topics.describeProducers({topics: [{name: 'admin-cli', partitionIndexes: [1]}]});
  const active = producers.topics[0].partitions[0].activeProducers.find(({currentTxnStartOffset}) => currentTxnStartOffset >= 0n);
  assert.ok(active);
  assert.match(await transactions('list', '--producer-id-filter', String(active.producerId), '--duration-filter', '0'), /cli-explicit/u);
  assert.match(await transactions('find-hanging', '--topic', 'admin-cli', '--partition', '1',
    '--broker-id', '1', '--max-transaction-timeout', '0'), /StartOffset/u);
  const unknownState = await run('kafka-transactions', ['--bootstrap-server', address, 'list', '--state-filter', 'Unknown']);
  assert.equal(unknownState.code, 1);
  assert.match(unknownState.stderr, /does not recognize transaction states: Unknown/u);
  const missingTransaction = await run('kafka-transactions', ['--bootstrap-server', address, 'describe', '--transactional-id', 'missing']);
  assert.equal(missingTransaction.code, 1);
  assert.match(missingTransaction.stderr, /DescribeTransactions failed/u);
  const missingOffset = await run('kafka-transactions', ['--bootstrap-server', address, 'abort', '--topic', 'admin-cli',
    '--partition', '1', '--start-offset', '999']);
  assert.equal(missingOffset.code, 1);
  assert.match(missingOffset.stderr, /No open transaction starts at offset 999/u);
  const missingTopic = await run('kafka-transactions', ['--bootstrap-server', address, 'find-hanging', '--topic', 'missing']);
  assert.equal(missingTopic.code, 1);
  assert.match(missingTopic.stderr, /could not describe topic missing/u);
  assert.match(await transactions('abort', '--topic', 'admin-cli', '--partition', '1', '--producer-id',
    String(active.producerId), '--producer-epoch', String(active.producerEpoch),
    `--coordinator-epoch=${active.coordinatorEpoch}`), /Aborted transaction/u);

  const forced = new KafkaClient({brokers: [address], transactionalId: 'cli-forced', enableMetricsPush: false});
  t.after(() => forced.disconnect());
  await forced.connect();
  forced.beginTransaction();
  await forced.send({topic: 'admin-cli', messages: [{partition: 0, value: 'forced'}]});
  assert.match(await transactions('force-terminate', '--transactional-id', 'cli-forced'), /Terminated transaction cli-forced/u);
});

test('administrative commands validate conflicting and malformed options', { timeout: 240_000 }, async () => {
  const cases = [
    ['kafka-configs', ['--help'], 0, /Usage: kafka-configs/u],
    ['kafka-configs', ['--list', '--describe'], 1, /Choose exactly one/u],
    ['kafka-configs', ['--list', '--entity-type', 'unknown'], 1, /Unsupported configuration entity/u],
    ['kafka-configs', ['--list', '--entity-type', 'topics', '--entity-name', 'x'], 1, /--list accepts/u],
    ['kafka-configs', ['--list', '--entity-type', 'clients'], 1, /use --describe/u],
    ['kafka-configs', ['--describe', '--entity-type', 'topics', '--entity-default'], 1, /supported for broker/u],
    ['kafka-configs', ['--describe', '--entity-type', 'topics', '--entity-name', 'x', '--validate-only'], 1, /Alter options/u],
    ['kafka-configs', ['--alter', '--entity-type', 'topics'], 1, /requires --entity-name/u],
    ['kafka-configs', ['--alter', '--entity-type', 'topics', '--entity-name', 'x', '--add-config', 'broken'], 1, /expected name=value/u],
    ['kafka-configs', ['--alter', '--entity-type', 'topics', '--entity-name', 'x', '--add-config', 'x=[a'], 1, /Invalid config assignment/u],
    ['kafka-configs', ['--alter', '--entity-type', 'topics', '--entity-name', 'x', '--add-config', 'x=1,x=2'], 1, /only once/u],
    ['kafka-configs', ['--alter', '--entity-type', 'topics', '--entity-name', 'x', '--config-operation', 'bad', '--add-config', 'x=1'], 1, /config-operation must/u],
    ['kafka-configs', ['--alter', '--entity-type', 'clients', '--add-config', 'request_percentage=1'], 1, /requires --entity-name/u],
    ['kafka-configs', ['--alter', '--entity-type', 'clients', '--entity-name', 'x', '--add-config', 'request_percentage=NaN'], 1, /finite numeric/u],
    ['kafka-configs', ['--describe', '--scram', '--entity-type', 'topics'], 1, /--scram requires/u],
    ['kafka-configs', ['--alter', '--scram', '--entity-type', 'users'], 1, /requires --entity-name/u],
    ['kafka-configs', ['--alter', '--entity-type', 'users', '--entity-name', 'x', '--add-config', 'SCRAM-SHA-256=plain'], 1, /bracketed/u],
    ['kafka-configs', ['--alter', '--entity-type', 'users', '--entity-name', 'x', '--add-config', 'SCRAM-SHA-256=[password=x,iterations=2]'], 1, /iterations must be between/u],
    ['kafka-consumer-groups', ['--help'], 0, /Usage: kafka-consumer-groups/u],
    ['kafka-consumer-groups', ['--describe'], 1, /requires one or more --group/u],
    ['kafka-consumer-groups', ['--describe', '--group', 'x', '--state', '--members'], 1, /mutually exclusive/u],
    ['kafka-consumer-groups', ['--delete', '--group', 'x', '--topic', 't'], 1, /accepts only --group/u],
    ['kafka-consumer-groups', ['--delete-offsets', '--group', 'x'], 1, /requires --group and/u],
    ['kafka-consumer-groups', ['--reset-offsets', '--group', 'x', '--topic', 't', '--to-earliest', '--to-latest'], 1, /Choose exactly one offset target/u],
    ['kafka-consumer-groups', ['--reset-offsets', '--group', 'x', '--topic', 't', '--shift-by=abc'], 1, /shift-by must/u],
    ['kafka-consumer-groups', ['--reset-offsets', '--group', 'x', '--topic', 't', '--to-offset=-1'], 1, /to-offset must be between/u],
    ['kafka-consumer-groups', ['--reset-offsets', '--group', 'x', '--topic', 't', '--to-datetime', 'bad'], 1, /valid date/u],
    ['kafka-consumer-groups', ['--reset-offsets', '--group', 'x', '--topic', 't', '--by-duration', 'P'], 1, /ISO-8601/u],
    ['kafka-consumer-groups', ['--reset-offsets', '--group', 'x', '--topic', 't', '--to-current', '--dry-run', '--execute'], 1, /cannot be combined/u],
    ['kafka-consumer-groups', ['--reset-offsets', '--group', 'x', '--topic', 't', '--from-file', 'file'], 1, /supplies its own/u],
    ['kafka-transactions', ['--help'], 0, /Usage: kafka-transactions/u],
    ['kafka-transactions', ['--version'], 0, /\d+\.\d+/u],
    ['kafka-transactions', ['unknown'], 1, /Unknown kafka-transactions command/u],
    ['kafka-transactions', ['list', '--topic', 't'], 1, /not valid with list/u],
    ['kafka-transactions', ['list', '--producer-id-filter=-1'], 1, /outside its supported INT64/u],
    ['kafka-transactions', ['list', '--duration-filter', 'bad'], 1, /must be an integer/u],
    ['kafka-transactions', ['describe-producers', '--topic', 't'], 1, /requires both/u],
    ['kafka-transactions', ['find-hanging'], 1, /requires either/u],
    ['kafka-transactions', ['find-hanging', '--broker-id', '1', '--partition', '0'], 1, /requires --topic/u],
    ['kafka-transactions', ['abort', '--topic', 't', '--partition', '0', '--start-offset', '1', '--producer-id', '1'], 1, /cannot be combined/u],
    ['kafka-transactions', ['abort', '--topic', 't', '--partition', '0', '--producer-id', '1', '--producer-epoch', '40000', '--coordinator-epoch', '0'], 1, /outside its supported range/u],
  ];
  for (let index = 0; index < cases.length; index += 6) {
    await Promise.all(cases.slice(index, index + 6).map(async ([name, args, code, message]) => {
      const result = await run(name, ['--bootstrap-server', 'localhost:1', ...args]);
      assert.equal(result.code, code, `${name} ${args.join(' ')}: ${result.stderr}`);
      assert.match(result.stdout + result.stderr, message, `${name} ${args.join(' ')}`);
    }));
  }
});

test('config commands validate resource selection and change syntax', { timeout: 180_000 }, async () => {
  const topic = ['--entity-type', 'topics', '--entity-name', 'orders'];
  const client = ['--entity-type', 'clients', '--entity-name', 'reader'];
  const user = ['--scram', '--entity-type', 'users', '--entity-name', 'reader'];
  const cases = [
    [['extra', '--list'], /does not accept positional/u],
    [['--describe', '--broker-logger', '1', ...topic], /--broker-logger cannot be combined/u],
    [['--list', '--entity-type='], /non-empty and unique/u],
    [['--describe', '--entity-type', 'topics', '--entity-name', 'a', '--entity-name', 'b'], /must be non-empty and correspond/u],
    [['--describe', ...topic, '--entity-default'], /requires the final --entity-type/u],
    [['--describe', '--entity-type', 'topics', '--entity-type', 'brokers'], /exactly one resource/u],
    [['--list', '--config', 'retention.ms'], /cannot be combined with --list/u],
    [['--describe', ...topic, '--add-config', 'x=1'], /Alter options cannot be combined/u],
    [['--alter', ...topic, '--include-synonyms'], /Describe options cannot be combined/u],
    [['--alter', ...topic], /--alter requires --add-config/u],
    [['--alter', ...topic, '--add-config', '=value'], /Config names must not be empty/u],
    [['--alter', ...topic, '--add-config', ' =value'], /Config names must not be empty/u],
    [['--alter', ...topic, '--add-config', 'x=1,'], /empty entry/u],
    [['--alter', ...topic, '--add-config', 'x=]'], /Invalid config assignment/u],
    [['--alter', ...topic, '--delete-config', 'x,'], /values must be non-empty/u],
    [['--alter', ...topic, '--add-config', 'x=1', '--delete-config', 'x'], /only once/u],
    [['--describe', ...client, '--include-documentation'], /Alter options cannot be combined/u],
    [['--alter', ...client, '--config-operation', 'SET'], /do not apply to quota changes/u],
    [['--alter', ...client], /--alter quotas requires/u],
    [['--alter', ...client, '--add-config', 'request_percentage='], /finite numeric/u],
    [['--describe', ...client, '--config', 'request_percentage'], /Alter options cannot/u],
    [['--list', ...user], /--list is available for config resources/u],
    [['--describe', '--scram', '--entity-type', 'users', '--entity-default'], /--scram requires/u],
    [['--describe', ...user, '--add-config', 'SCRAM-SHA-256=[password=x]'], /Alter options cannot/u],
    [['--alter', ...user, '--validate-only'], /do not apply to SCRAM/u],
    [['--alter', ...user], /requires SCRAM mechanism assignments/u],
    [['--alter', ...user, '--add-config', 'SCRAM-SHA-123=[password=x]'], /Unsupported SCRAM mechanism/u],
    [['--alter', ...user, '--add-config', 'SCRAM-SHA-256=[iterations=4096]'], /requires password/u],
    [['--alter', ...user, '--add-config', 'SCRAM-SHA-256=[password=x,iterations=abc]'], /iterations must be an integer/u],
    [['--alter', ...user, '--add-config', 'SCRAM-SHA-256=[password=x,other=y]'], /supports password and iterations/u],
    [['--alter', ...user, '--add-config', 'SCRAM-SHA-256=[password=x]', '--delete-config', 'SCRAM-SHA-256'], /updated only once/u],
    [['--alter', ...user, '--delete-config', 'other'], /Unsupported SCRAM mechanism/u],
  ];
  for (let index = 0; index < cases.length; index += 4) {
    await Promise.all(cases.slice(index, index + 4).map(async ([args, expected]) => {
      const result = await run('kafka-configs', ['--bootstrap-server', 'localhost:1', ...args]);
      assert.equal(result.code, 1, args.join(' '));
      assert.match(result.stderr, expected, args.join(' '));
    }));
  }
});

test('SCRAM password files report missing and empty passwords', { timeout: 180_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-cli-password-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  const empty = join(root, 'empty');
  await writeFile(empty, '\r\n');
  const user = ['--bootstrap-server', 'localhost:1', '--alter', '--scram', '--entity-type', 'users', '--entity-name', 'reader'];
  const cases = [
    [join(root, 'missing'), ['--add-config', 'SCRAM-SHA-256=[iterations=4096]'], /could not be read/u],
    [empty, ['--add-config', 'SCRAM-SHA-256=[iterations=4096]'], /must contain a password/u],
  ];
  for (const [file, changes, expected] of cases) {
    const result = await run('kafka-configs', [...user, '--password-file', file, ...changes]);
    assert.equal(result.code, 1);
    assert.match(result.stderr, expected);
  }
  const password = join(root, 'password');
  await writeFile(password, 'temporary-test-password\n');
  const deletion = await run('kafka-configs', [...user, '--password-file', password, '--delete-config', 'SCRAM-SHA-256']);
  assert.equal(deletion.code, 1);
  assert.match(deletion.stderr, /requires at least one SCRAM mechanism assignment/u);
});
