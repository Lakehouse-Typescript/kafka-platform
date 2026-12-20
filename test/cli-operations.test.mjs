import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaClient } from '../dist/client/index.js';

import { run, startBroker } from './helpers/cli-broker.mjs';

test('cluster, feature, log directory and election commands inspect a broker', { timeout: 180_000 }, async (t) => {
  const address = await startBroker(t);
  const client = new KafkaClient({brokers: [address], enableMetricsPush: false});
  t.after(() => client.disconnect());
  await client.connect();
  await client.createTopics({topics: [{name: 'operations-cli', numPartitions: 2, replicationFactor: 1}]});
  await client.send({topic: 'operations-cli', messages: [
    {partition: 0, value: 'first'}, {partition: 0, value: 'second'}, {partition: 1, value: 'third'},
  ]});

  const command = async (name, args) => {
    const result = await run(name, ['--bootstrap-server', address, ...args]);
    assert.equal(result.code, 0, name + ' ' + args.join(' ') + ': ' + result.stderr);
    return result.stdout;
  };
  assert.match(await command('kafka-broker-api-versions', []), /ApiVersions\(18\).*usable:/u);
  assert.match(await command('kafka-cluster', ['api-versions']), /ApiVersions\(18\).*usable:/u);
  assert.match(await command('kafka-cluster', ['cluster-id']), /Cluster ID: AQEBAQEBAQEBAQEBAQEBAQ/u);
  assert.match(await command('kafka-cluster', ['list-endpoints', '--include-fenced-brokers']),
    /ID\s+HOST\s+PORT\s+RACK\s+STATE\s+ENDPOINT_TYPE[\s\S]*127\.0\.0\.1[\s\S]*unfenced\s+broker/u);

  const features = (...args) => command('kafka-features', args);
  assert.match(await features('describe'), /Feature: metadata\.version.*FinalizedVersionLevel/u);
  assert.match(await features('describe', '--node-id', '1'), /Feature: metadata\.version/u);
  assert.match(await features('upgrade', '--feature', 'metadata.version=33', '--dry-run'), /metadata\.version can be upgraded/u);
  assert.match(await features('disable', '--feature', 'share.version', '--dry-run'), /share\.version can be disabled/u);
  assert.match(await features('downgrade', '--feature', 'share.version=1', '--unsafe', '--dry-run'),
    /share\.version can be downgraded/u);

  const local = async (args) => {
    const result = await run('kafka-features', args);
    assert.equal(result.code, 0, result.stderr);
    return result.stdout;
  };
  assert.match(await local(['version-mapping', '--release-version', '4.4']), /metadata\.version=33/u);
  assert.match(await local(['feature-dependencies', '--feature', 'eligible.leader.replicas.version=1',
    '--feature', 'metadata.version=33']), /requires:[\s\S]*metadata\.version=23[\s\S]*has no dependencies/u);

  const dirs = JSON.parse(await command('kafka-log-dirs', ['--describe', '--broker-list', '1,1',
    '--topic-list', 'operations-cli']));
  assert.equal(dirs.version, 1);
  assert.equal(dirs.brokers[0].broker, 1);
  assert.deepEqual(dirs.brokers[0].logDirs[0].partitions.map(({partition}) => partition),
    ['operations-cli-0', 'operations-cli-1']);

  const election = (...args) => command('kafka-leader-election', ['--election-type', 'preferred', ...args]);
  assert.match(await election('--topic', 'operations-cli', '--partition', '0'), /Valid replica already elected.*operations-cli-0/u);
  const root = await mkdtemp(join(tmpdir(), 'kafka-cli-operations-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  const clientConfig = join(root, 'client.properties');
  await writeFile(clientConfig, 'request.timeout.ms=30000\n');
  assert.match(await command('kafka-cluster', ['cluster-id', '--config', clientConfig]),
    /Option --config is deprecated[\s\S]*Cluster ID: AQEBAQEBAQEBAQEBAQEBAQ/u);
  const electionFile = join(root, 'election.json');
  await writeFile(electionFile, JSON.stringify({partitions: [
    {topic: 'operations-cli', partition: 1}, {topic: 'operations-cli', partition: 0}, {topic: 'operations-cli', partition: 1},
  ]}));
  assert.match(await election('--path-to-json-file', electionFile), /operations-cli-0, operations-cli-1/u);
  assert.equal(await election('--all-topic-partitions'), '');

  const offsets = join(root, 'offsets.json');
  await writeFile(offsets, '{"version":1,"partitions":[{"topic":"operations-cli","partition":0,"offset":1e0},' +
    '{"topic":"operations-cli","partition":1,"offset":"-1"}]}');
  const deleted = await command('kafka-delete-records', ['--offset-json-file', offsets]);
  assert.match(deleted, /partition: operations-cli-0\s+low_watermark: 1/u);
  assert.match(deleted, /partition: operations-cli-1\s+low_watermark: 1/u);
  assert.match(await command('kafka-get-offsets', ['--topic', 'operations-cli', '--time', 'earliest']),
    /operations-cli:0:1/u);
});

test('operations commands reject invalid selections and documents', { timeout: 180_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-cli-invalid-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  const file = join(root, 'input.json');
  const missing = join(root, 'missing.json');
  const connection = ['--bootstrap-server', 'localhost:1'];
  const cases = [
    ['kafka-broker-api-versions', ['--help'], 0, /Usage: kafka-broker-api-versions/u],
    ['kafka-broker-api-versions', ['--version'], 0, /Kafka Platform/u],
    ['kafka-broker-api-versions', ['--bootstrap-server', ''], 1, /one or more broker addresses/u],
    ['kafka-cluster', ['unknown'], 1, /Unknown kafka-cluster command/u],
    ['kafka-cluster', ['cluster-id', 'extra'], 1, /accepts one command/u],
    ['kafka-cluster', ['api-versions'], 1, /exactly one/u],
    ['kafka-cluster', ['cluster-id', '--bootstrap-server', 'localhost:1,'], 1, /empty address/u],
    ['kafka-cluster', ['unregister', '--id=-1'], 1, /non-negative --id/u],
    ['kafka-cluster', ['unregister-controller', '--id', '2147483648'], 1, /INT32/u],
    ['kafka-cluster', ['list-endpoints', '--bootstrap-controller', 'localhost:1', '--include-fenced-brokers'], 1, /only supported/u],
    ['kafka-cluster', ['cluster-id', ...connection, '--config', 'a', '--command-config', 'b'], 1, /cannot be specified together/u],
    ['kafka-features', ['describe', '--feature', 'a=1'], 1, /not supported by describe/u],
    ['kafka-features', ['upgrade'], 1, /at least one feature/u],
    ['kafka-features', ['upgrade', '--feature', 'invalid'], 1, /feature=level/u],
    ['kafka-features', ['upgrade', '--feature', 'a=32768'], 1, /invalid INT16/u],
    ['kafka-features', ['upgrade', '--feature', 'a=1', '--feature', 'a=2'], 1, /more than once/u],
    ['kafka-features', ['disable', '--feature', 'bad name'], 1, /Invalid Kafka feature name/u],
    ['kafka-features', ['upgrade', '--release-version', '4.4', '--feature', 'a=1'], 1, /cannot be combined/u],
    ['kafka-features', ['feature-dependencies'], 1, /at least one --feature/u],
    ['kafka-features', ['describe', ...connection, '--node-id=-1'], 1, /node-id must/u],
    ['kafka-log-dirs', ['--help'], 0, /Usage: kafka-log-dirs/u],
    ['kafka-log-dirs', [], 1, /requires --describe/u],
    ['kafka-log-dirs', ['--describe', ...connection, '--broker-list', 'abc'], 1, /Invalid broker ID/u],
    ['kafka-delete-records', connection, 1, /requires --offset-json-file/u],
    ['kafka-delete-records', [...connection, '--offset-json-file', missing], 1, /could not be read/u],
    ['kafka-leader-election', ['--election-type', 'other'], 1, /election-type must/u],
    ['kafka-leader-election', ['--election-type', 'preferred'], 1, /Choose exactly one/u],
    ['kafka-leader-election', ['--election-type', 'preferred', '--topic', 'a', '--partition=-1'], 1, /non-negative integer/u],
    ['kafka-leader-election', ['--election-type', 'preferred', '--all-topic-partitions', '--partition', '0'], 1, /only allowed with --topic/u],
    ['kafka-leader-election', ['--election-type', 'preferred', '--path-to-json-file', missing], 1, /could not be read/u],
  ];
  for (let index = 0; index < cases.length; index += 5) {
    await Promise.all(cases.slice(index, index + 5).map(async ([name, args, code, message]) => {
      const result = await run(name, args);
      assert.equal(result.code, code, name + ' ' + args.join(' ') + ': ' + result.stderr);
      assert.match(result.stdout + result.stderr, message);
    }));
  }

  const documents = [
    ['{', /not valid JSON/u],
    ['{}', /partitions array/u],
    ['{"version":2,"partitions":[]}', /version 2/u],
    ['{"partitions":[]}', /at least one/u],
    ['{"partitions":[{}]}', /requires topic, partition, and offset/u],
    ['{"partitions":[{"topic":"","partition":0,"offset":0}]}', /non-empty/u],
    ['{"partitions":[{"topic":"a","partition":-1,"offset":0}]}', /partition indexes/u],
    ['{"partitions":[{"topic":"a","partition":0,"offset":-2}]}', /valid INT64/u],
    ['{"partitions":[{"topic":"a","partition":0,"offset":1.5}]}', /exact 64-bit integers/u],
    ['{"partitions":[{"topic":"a","partition":0,"offset":"1.5"}]}', /valid INT64/u],
    ['{"partitions":[{"topic":"a","partition":0,"offset":9223372036854775808}]}', /valid INT64/u],
    ['{"partitions":[{"topic":"a","partition":0,"offset":0},{"topic":"a","partition":0,"offset":1}]}', /duplicate topic partition/u],
  ];
  for (const [contents, message] of documents) {
    await writeFile(file, contents);
    const result = await run('kafka-delete-records', [...connection, '--offset-json-file', file]);
    assert.equal(result.code, 1, contents);
    assert.match(result.stderr, message);
  }
  for (const [contents, message] of [
    ['{', /not valid JSON/u],
    ['{}', /partitions array/u],
    ['{"partitions":[{"topic":"a","partition":-1}]}', /non-negative INT32/u],
  ]) {
    await writeFile(file, contents);
    const result = await run('kafka-leader-election', ['--election-type', 'preferred', '--path-to-json-file', file]);
    assert.equal(result.code, 1);
    assert.match(result.stderr, message);
  }
});

test('group descriptions include active assignments for both protocols', { timeout: 180_000 }, async (t) => {
  const address = await startBroker(t);
  const client = new KafkaClient({brokers: [address], enableMetricsPush: false});
  t.after(() => client.disconnect());
  await client.connect();
  await client.createTopics({topics: [{name: 'group-assignments', numPartitions: 1, replicationFactor: 1}]});
  await client.send({topic: 'group-assignments', messages: [{value: 'message', partition: 0}]});
  const groups = async (...args) => run('kafka-consumer-groups', ['--bootstrap-server', address, ...args]);

  for (const protocol of ['classic', 'consumer']) {
    const groupId = 'active-' + protocol;
    const consumer = client.consumer({groupId, groupProtocol: protocol, autoOffsetReset: 'earliest', enableAutoCommit: false});
    try {
      consumer.subscribe(['group-assignments']);
      assert.equal((await consumer.poll()).length, 1);
      await consumer.commit();
      const members = await groups('--describe', '--group', groupId, '--members');
      assert.equal(members.code, 0, members.stderr);
      assert.match(members.stdout, new RegExp(groupId + '\\s+[\\s\\S]*group-assignments:0', 'u'));
      const offsets = await groups('--describe', '--group', groupId, '--offsets');
      assert.equal(offsets.code, 0, offsets.stderr);
      assert.match(offsets.stdout, /group-assignments\s+0/u);
      const reset = await groups('--reset-offsets', '--group', groupId, '--topic', 'group-assignments', '--to-earliest', '--execute');
      assert.equal(reset.code, 1);
      assert.match(reset.stderr, /must be inactive/u);
    } finally {
      await consumer.close();
    }
  }
  const all = await groups('--describe', '--all-groups', '--state');
  assert.equal(all.code, 0, all.stderr);
  assert.match(all.stdout, /active-classic/u);
  assert.match(all.stdout, /active-consumer/u);
});

test('ACL commands add, filter and remove explicit and role-based permissions', { timeout: 180_000 }, async (t) => {
  const address = await startBroker(t);
  const command = async (...args) => {
    const result = await run('kafka-acls', ['--bootstrap-server', address, ...args]);
    assert.equal(result.code, 0, args.join(' ') + ': ' + result.stderr);
    return result.stdout;
  };
  assert.match(await command('--list'), /No matching ACLs/u);
  assert.match(await command('--add', '--topic', 'acl-orders', '--resource-pattern-type', 'prefixed',
    '--allow-principal', 'User:writer', '--allow-host', '127.0.0.1', '--deny-principal', 'blocked',
    '--operation', 'Read', '--operation', 'Describe'), /Added 4 ACLs/u);
  const listed = await command('--list', '--topic', 'acl-orders', '--resource-pattern-type', 'match');
  assert.match(listed, /PatternType=PREFIXED.*Principal=User:writer.*Host=127\.0\.0\.1.*PermissionType=ALLOW/u);
  assert.match(listed, /Principal=User:blocked.*PermissionType=DENY/u);
  const filtered = await command('--list', '--resource-pattern-type', 'any', '--principal', 'writer', '--operation', 'Describe');
  assert.equal(filtered.trim().split('\n').length, 1);
  assert.match(filtered, /Operation=DESCRIBE/u);
  assert.match(await command('--remove', '--topic', 'acl-orders', '--resource-pattern-type', 'prefixed',
    '--allow-principal', 'writer', '--allow-host', '127.0.0.1', '--deny-principal', 'blocked',
    '--operation', 'Read', '--operation', 'Describe', '--force'), /Removed 4 ACLs/u);

  assert.match(await command('--add', '--producer', '--idempotent', '--topic', 'produced',
    '--allow-principal', 'producer'), /Added 4 ACLs/u);
  assert.match(await command('--list', '--cluster', '--principal', 'producer'), /Operation=IDEMPOTENTWRITE/u);
  assert.match(await command('--remove', '--producer', '--idempotent', '--topic', 'produced',
    '--allow-principal', 'producer', '--force'), /Removed 4 ACLs/u);
  assert.match(await command('--add', '--consumer', '--topic', 'consumed', '--group', 'readers',
    '--allow-principal', 'consumer'), /Added 3 ACLs/u);
  assert.match(await command('--list', '--group', 'readers'), /ResourceType=GROUP.*Operation=READ/u);
  assert.match(await command('--remove', '--consumer', '--topic', 'consumed', '--group', 'readers',
    '--allow-principal', 'consumer', '--force'), /Removed 3 ACLs/u);
  assert.match(await command('--list'), /No matching ACLs/u);
});

test('ACL commands validate resource and permission combinations', { timeout: 180_000 }, async () => {
  const connection = ['--bootstrap-server', 'localhost:1'];
  const cases = [
    [[], /Choose exactly one/u],
    [['--list', '--add'], /Choose exactly one/u],
    [['--list', '--allow-principal', 'user'], /list uses/u],
    [['--list', '--principal', ':bad'], /PrincipalType:name/u],
    [['--list', '--resource-pattern-type', 'other'], /literal, prefixed, any, or match/u],
    [['--add'], /requires at least one ACL resource/u],
    [['--add', '--topic', ''], /values must not be empty/u],
    [['--add', '--topic', 'a', '--topic', 'a'], /selections must be unique/u],
    [['--add', '--topic', 'a', '--resource-pattern-type', 'any'], /literal or prefixed/u],
    [['--add', '--topic', 'a'], /requires --allow-principal/u],
    [['--add', '--topic', 'a', '--allow-principal', ':bad'], /PrincipalType:name/u],
    [['--add', '--topic', 'a', '--deny-principal', 'user', '--allow-host', 'host'], /allow-host requires/u],
    [['--add', '--topic', 'a', '--allow-principal', 'user', '--deny-host', 'host'], /deny-host requires/u],
    [['--add', '--topic', 'a', '--allow-principal', 'user', '--operation', 'other'], /Unsupported ACL operation/u],
    [['--add', '--producer', '--consumer', '--topic', 'a', '--allow-principal', 'user'], /cannot be combined/u],
    [['--add', '--producer', '--topic', 'a', '--allow-principal', 'user', '--operation', 'Read'], /Role shortcuts/u],
    [['--add', '--producer', '--topic', 'a'], /require --allow-principal/u],
    [['--add', '--consumer', '--topic', 'a', '--allow-principal', 'user', '--idempotent'], /requires --producer/u],
    [['--add', '--consumer', '--topic', 'a', '--allow-principal', 'user'], /requires at least one --topic and one --group/u],
    [['--add', '--producer', '--group', 'g', '--allow-principal', 'user'], /accepts --topic/u],
    [['--add', '--consumer', '--cluster', '--allow-principal', 'user'], /accepts --topic and --group/u],
    [['--remove', '--topic', 'a', '--principal', 'user'], /principal is a list filter/u],
    [['--add', '--topic', 'a', '--allow-principal', 'user', '--force'], /force applies/u],
    [['--remove', '--topic', 'a', '--idempotent'], /requires --producer/u],
    [['--add', '--topic', 'a', '--allow-principal', 'user', '--allow-host', ''], /must not be empty/u],
  ];
  for (let index = 0; index < cases.length; index += 5) {
    await Promise.all(cases.slice(index, index + 5).map(async ([args, expected]) => {
      const result = await run('kafka-acls', [...connection, ...args]);
      assert.equal(result.code, 1, args.join(' ') + ': ' + result.stderr);
      assert.match(result.stderr, expected);
    }));
  }
});

test('console producer batches parsed records and skips malformed input', { timeout: 180_000 }, async (t) => {
  const address = await startBroker(t);
  const client = new KafkaClient({brokers: [address], enableMetricsPush: false});
  t.after(() => client.disconnect());
  await client.connect();
  await client.createTopics({topics: [{name: 'parsed-records', numPartitions: 1, replicationFactor: 1}]});

  const result = await run('kafka-console-producer', ['--bootstrap-server', address, '--topic', 'parsed-records',
    '--compression-codec', 'gzip', '--batch-size', '16', '--max-memory-bytes', '32', '--timeout', '10',
    '--throughput', '200', '--reader-property', 'parse.key=true', '--reader-property', 'parse.headers=true',
    '--reader-property', 'key.separator=\\u007c', '--reader-property', 'headers.separator=\\u002c',
    '--reader-property', 'headers.key.separator=\\u003a', '--reader-property', 'null.marker=NULL',
    '--reader-property', 'ignore.error=true'],
  'source:web,empty:NULL\tfirst|one\n' +
    'invalid header\tignored|value\n' +
    'NULL:value\tignored|value\n' +
    'source:web\tmissing-separator\n' +
    '\tNULL|NULL\n' +
    'source:mobile\tthird|three\n');
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stderr, /Skipping malformed input line 2/u);
  assert.match(result.stderr, /Skipping malformed input line 3/u);
  assert.match(result.stderr, /Skipping malformed input line 4/u);

  const consumer = client.consumer({groupId: 'parsed-reader', autoOffsetReset: 'earliest', enableAutoCommit: false});
  try {
    consumer.subscribe(['parsed-records']);
    const records = [];
    const deadline = Date.now() + 15_000;
    while (records.length < 3 && Date.now() < deadline) {
      records.push(...await consumer.poll());
    }
    const string = (value) => value === null ? null : Buffer.from(value).toString();
    assert.deepEqual(records.map(({key, value, headers}) => ({
      key: string(key), value: string(value), headers: headers.map(({key, value}) => [key, string(value)]),
    })), [
      {key: 'first', value: 'one', headers: [['source', 'web'], ['empty', null]]},
      {key: null, value: null, headers: []},
      {key: 'third', value: 'three', headers: [['source', 'mobile']]},
    ]);
  } finally {
    await consumer.close();
  }
});

test('console producer validates settings and reader properties', { timeout: 180_000 }, async () => {
  const base = ['--bootstrap-server', 'localhost:1', '--topic', 'orders'];
  const cases = [
    [['--topic', ''], /topic is required/u],
    [['--command-config', 'a', '--producer.config', 'b'], /Choose either --command-config/u],
    [['--command-property', 'a=b', '--producer-property', 'a=b'], /Choose either --command-property/u],
    [['--reader-property', 'parse.key=true', '--property', 'parse.key=true'], /Choose either --reader-property/u],
    [['--throughput', 'bad'], /throughput must/u],
    [['--request-timeout-ms', '0'], /request-timeout-ms must be between/u],
    [['--batch-size', 'bad'], /batch-size must be a positive integer/u],
    [['--compression-codec', 'other'], /compression-codec must/u],
    [['--compression-gzip-level', '100'], /compression-gzip-level is outside/u],
    [['--request-required-acks', 'other'], /request-required-acks must/u],
    [['--request-required-acks', '0', '--command-property', 'enable.idempotence=true'], /Idempotent production requires/u],
    [['--reader-property', 'parse.key=maybe'], /parse.key must be true or false/u],
    [['--reader-property', 'key.separator='], /separators must not be empty/u],
  ];
  for (let index = 0; index < cases.length; index += 5) {
    await Promise.all(cases.slice(index, index + 5).map(async ([args, expected]) => {
      const result = await run('kafka-console-producer', [...base, ...args]);
      assert.equal(result.code, 1, args.join(' ') + ': ' + result.stderr);
      assert.match(result.stderr, expected);
    }));
  }
});

test('offset commands select topic ranges and validate timestamp modes', { timeout: 180_000 }, async (t) => {
  const address = await startBroker(t);
  const client = new KafkaClient({brokers: [address], enableMetricsPush: false});
  t.after(() => client.disconnect());
  await client.connect();
  await client.createTopics({topics: [
    {name: 'offset-alpha', numPartitions: 3, replicationFactor: 1},
    {name: 'offset-beta', numPartitions: 2, replicationFactor: 1},
  ]});
  const timestamp = Date.now();
  await client.send({topic: 'offset-alpha', messages: [
    {partition: 0, value: 'a', timestamp}, {partition: 0, value: 'b', timestamp: timestamp + 1},
    {partition: 1, value: 'c', timestamp},
  ]});
  await client.send({topic: 'offset-beta', messages: [{partition: 0, value: 'd'}, {partition: 1, value: 'e'}]});
  const offsets = (...args) => run('kafka-get-offsets', ['--bootstrap-server', address, ...args]);
  const success = async (...args) => {
    const result = await offsets(...args);
    assert.equal(result.code, 0, result.stderr);
    return result.stdout;
  };
  assert.equal(await success('--topic-partitions', 'offset-alpha:0-2,offset-beta:1'),
    'offset-alpha:0:2\noffset-alpha:1:1\noffset-beta:1:1\n');
  assert.equal(await success('--topic-partitions', 'offset-alpha'),
    'offset-alpha:0:2\noffset-alpha:1:1\noffset-alpha:2:0\n');
  assert.equal(await success('--topic-partitions', 'offset-alpha:1-,offset-beta:-1', '--time', 'earliest'),
    'offset-alpha:1:0\noffset-alpha:2:0\noffset-beta:0:0\n');
  assert.equal(await success('--topic', 'offset-(alpha|beta)', '--partitions', '0,2', '--time=-1'),
    'offset-alpha:0:2\noffset-alpha:2:0\noffset-beta:0:1\n');
  assert.equal(await success('--topic', 'offset-alpha', '--partitions', '0', '--time', '0'), 'offset-alpha:0:0\n');
  assert.equal(await success('--topic', 'offset-alpha', '--partitions', '0', '--time', 'max-timestamp'),
    'offset-alpha:0:1\n');
  const unmatched = await offsets('--topic', 'does-not-exist');
  assert.equal(unmatched.code, 1);
  assert.match(unmatched.stderr, /Could not match any topic-partitions/u);
});

test('offset commands reject malformed filters and times', { timeout: 180_000 }, async () => {
  const cases = [
    [['--topic-partitions', 'a:0', '--topic', 'a'], /cannot be used with/u],
    [['--topic-partitions', ''], /cannot be empty/u],
    [['--topic-partitions', 'a:2-1'], /Invalid partition range/u],
    [['--topic-partitions', 'a:one'], /Invalid --topic-partitions rule/u],
    [['--topic', '['], /valid regular expression/u],
    [['--partitions', ''], /cannot be empty/u],
    [['--partitions', '1,a'], /non-negative partition IDs/u],
    [['--partitions', '2147483648'], /outside the Kafka INT32/u],
    [['--time=-7'], /supported negative Kafka offset mode/u],
    [['--time', '9223372036854775808'], /INT64 range/u],
    [['--time', 'bad'], /time must be a timestamp/u],
  ];
  for (let index = 0; index < cases.length; index += 4) {
    await Promise.all(cases.slice(index, index + 4).map(async ([args, expected]) => {
      const result = await run('kafka-get-offsets', ['--bootstrap-server', 'localhost:1', ...args]);
      assert.equal(result.code, 1, args.join(' ') + ': ' + result.stderr);
      assert.match(result.stderr, expected);
    }));
  }
});
