import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { kafkaConfigResourceTypes } from '../dist/protocol/config-resources.js';

const fixture = new URL('./helpers/admin-tools-cli-fixture.mjs', import.meta.url).href;

function run(command, args, { scenario = '', calls = '' } = {}) {
  const path = fileURLToPath(new URL(`../dist/bin/${command}.js`, import.meta.url));
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, path, ...args], {
      env: { ...process.env, KAFKA_ADMIN_TOOLS_SCENARIO: scenario, KAFKA_ADMIN_TOOLS_CALLS: calls },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    const timeout = setTimeout(() => child.kill('SIGKILL'), 30_000);
    child.once('error', (error) => {clearTimeout(timeout); reject(error);});
    child.once('close', (code, signal) => {
      clearTimeout(timeout);
      if (signal) {reject(new Error(`${command} stopped with ${signal}: ${stderr}`));}
      else {resolve({ code, stdout, stderr });}
    });
  });
}

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'admin-tools-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

async function checkCases(cases) {
  let next = 0;
  async function worker() {
    while (next < cases.length) {
      const [command, args, scenario, code, output] = cases[next++];
      const result = await run(command, args, { scenario });
      assert.equal(result.code, code, `${command} ${args.join(' ')}: ${result.stderr}`);
      assert.match(result.stdout + result.stderr, output, args.join(' '));
    }
  }
  await Promise.all(Array.from({ length: 4 }, worker));
}

test('config assignments preserve escaped values and bracketed commas', async (t) => {
  const root = await workspace(t);
  const calls = join(root, 'calls');
  const base = ['--bootstrap-server', 'localhost:9092', '--alter', '--entity-type', 'topics', '--entity-name', 'orders'];
  const result = await run('kafka-configs', [...base, '--add-config',
    'first=one\\,two,second=[a,b],third=keep\\q,fourth=back\\\\slash,fifth=one,two'], { calls });
  assert.equal(result.code, 0, result.stderr);
  const request = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse)
    .find(({ method }) => method === 'alter').request;
  assert.deepEqual(request.resources[0].configs.map(({ name, value }) => [name, value]), [
    ['first', 'one,two'], ['second', '[a,b]'], ['third', 'keep\\q'], ['fourth', 'back\\slash'], ['fifth', 'one,two'],
  ]);
  await checkCases([
    ['kafka-configs', [...base, '--add-config', 'x=]'], '', 1, /Invalid config assignment/u],
    ['kafka-configs', [...base, '--add-config', 'x=trailing\\'], '', 1, /Invalid config assignment/u],
    ['kafka-configs', [...base, '--add-config', 'x=1,,y=2'], '', 1, /empty entry/u],
    ['kafka-configs', [...base, '--add-config', '=value'], '', 1, /Config names must not be empty/u],
  ]);
});

test('config changes require one result for each requested resource or quota', async () => {
  const base = ['--bootstrap-server', 'localhost:9092', '--alter'];
  for (const [selection, scenarios, message] of [
    [['--entity-type', 'topics', '--entity-name', 'orders', '--add-config', 'retention.ms=1000'],
      ['alter-missing', 'alter-duplicate'], /did not return an alter result for the requested resource/u],
    [['--entity-type', 'clients', '--entity-name', 'reader', '--add-config', 'request_percentage=1'],
      ['quota-missing', 'quota-duplicate'], /did not return an alter result for the requested quota/u],
  ]) {
    for (const scenario of scenarios) {
      const result = await run('kafka-configs', [...base, ...selection], { scenario });
      assert.equal(result.code, 1, result.stderr);
      assert.match(result.stderr, message);
    }
  }
});

test('config commands validate resource and quota selections before connecting', { timeout: 180_000 }, async () => {
  const command = 'kafka-configs';
  const base = ['--bootstrap-server', 'localhost:9092'];
  const topic = [...base, '--entity-type', 'topics', '--entity-name', 'orders'];
  const user = [...base, '--entity-type', 'users', '--entity-name', 'user03'];
  await checkCases([
    [command, ['unexpected'], '', 1, /does not accept positional arguments/u],
    [command, ['--list'], '', 1, /requires at least one --bootstrap-server/u],
    [command, [...base, '--list', '--entity-name', 'orders'], '', 1, /require --entity-type/u],
    [command, [...base, '--describe', '--scram'], '', 1, /--scram requires --entity-type users/u],
    [command, [...base, '--list', '--entity-type', 'topics', '--entity-type', 'topics'], '', 1, /non-empty and unique/u],
    [command, [...base, '--describe', '--entity-type', 'topics', '--entity-name', ''], '', 1, /must be non-empty/u],
    [command, [...base, '--describe', '--entity-type', 'topics', '--entity-name', 'orders', '--entity-default'],
      '', 1, /final --entity-type to omit/u],
    [command, [...base, '--list', '--broker-logger', '1', '--entity-type', 'brokers'],
      '', 1, /--broker-logger cannot be combined/u],
    [command, [...base, '--list', '--broker-logger', 'invalid'], '', 1, /--broker-logger must be an integer/u],
    [command, [...base, '--list', '--broker-logger', '2147483648'], '', 1, /--broker-logger must be between/u],
    [command, [...base, '--list', '--entity-type', 'unknown'], '', 1, /Unsupported configuration entity type/u],
    [command, [...base, '--list', '--entity-type', 'topics', '--entity-default'],
      '', 1, /--entity-default is supported for broker configs and quota entities/u],
    [command, [...topic, '--list'], '', 1, /--list accepts --entity-type filters/u],
    [command, [...base, '--list', '--add-config', 'x=1'], '', 1, /cannot be combined with --list/u],
    [command, [...base, '--describe', '--entity-type', 'topics', '--entity-type', 'brokers'],
      '', 1, /require exactly one resource/u],
    [command, [...base, '--alter', '--entity-type', 'topics'], '', 1, /--alter requires --entity-name/u],
    [command, [...topic, '--describe', '--add-config', 'x=1'], '', 1, /Alter options cannot be combined/u],
    [command, [...topic, '--alter', '--include-synonyms'], '', 1, /Describe options cannot be combined/u],
    [command, [...topic, '--alter'], '', 1, /--alter requires --add-config/u],
    [command, [...topic, '--alter', '--add-config', 'x=1', '--config-operation', 'invalid'],
      '', 1, /--config-operation must be/u],
    [command, [...topic, '--alter', '--add-config', 'x=1', '--delete-config', 'x'],
      '', 1, /config name can appear only once/u],
    [command, [...user, '--list'], '', 1, /use --describe for quota entities/u],
    [command, [...user, '--describe', '--add-config', 'x=1'], '', 1, /Alter options cannot be combined/u],
    [command, [...base, '--alter', '--entity-type', 'users', '--add-config', 'rate=1'],
      '', 1, /requires --entity-name or --entity-default/u],
    [command, [...user, '--alter', '--add-config', 'rate=invalid'], '', 1, /must have a finite numeric value/u],
  ]);
});

test('ACL commands report incomplete and failed broker responses', { timeout: 120_000 }, async () => {
  const base = ['--bootstrap-server', 'localhost:9092', '--topic', 'orders', '--allow-principal', 'reader'];
  await checkCases([
    ['kafka-acls', [...base, '--add'], 'acl-create-missing', 1, /incomplete ACL creation response/u],
    ['kafka-acls', [...base, '--add', '--consumer', '--group', 'readers'], 'acl-create-missing',
      1, /incomplete ACL creation response/u],
    ['kafka-acls', [...base, '--add'], 'acl-create-error', 1, /could not create ACL 1: resource unavailable/u],
    ['kafka-acls', [...base, '--add', '--producer'], 'acl-create-error', 1, /could not create ACL 1: resource unavailable/u],
    ['kafka-acls', [...base, '--remove', '--force'], 'acl-delete-error', 1, /could not remove ACLs/u],
    ['kafka-acls', [...base, '--remove', '--force'], 'acl-match-error', 1, /could not remove an ACL: Kafka error 9999/u],
  ]);
});

test('client metrics lists, describes and updates individual resources', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const command = 'kafka-client-metrics';
  const base = ['--bootstrap-server', 'localhost:9092'];
  const list = await run(command, [...base, '--list']);
  assert.equal(list.code, 0, list.stderr);
  assert.equal(list.stdout, 'first\nsecond\n');
  const described = await run(command, [...base, '--describe']);
  assert.equal(described.code, 0, described.stderr);
  assert.match(described.stdout, /first are:\n  interval.ms=1000\n  match=null[\s\S]*second are:/u);
  const calls = join(root, 'calls');
  const altered = await run(command, [...base, '--alter', '--name', 'first', '--interval', '2000',
    '--metrics', 'producer.,consumer.', '--match', 'client_id=app', '--match', 'host=local'], { calls });
  assert.equal(altered.code, 0, altered.stderr);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(requests.find(({ method }) => method === 'alter').request.resources, [{
    resourceType: kafkaConfigResourceTypes.clientMetrics, resourceName: 'first', configs: [
      { name: 'interval.ms', operation: 0, value: '2000' },
      { name: 'metrics', operation: 0, value: 'producer.,consumer.' },
      { name: 'match', operation: 0, value: 'client_id=app,host=local' },
    ],
  }]);
  const resetCalls = join(root, 'reset');
  const generated = await run(command, [...base, '--alter', '--generate-name', '--interval='], { calls: resetCalls });
  assert.equal(generated.code, 0, generated.stderr);
  assert.match(generated.stdout, /Altered client metrics config for [0-9a-f-]{36}/u);
  const reset = JSON.parse((await readFile(resetCalls, 'utf8')).split('\n')[0]);
  assert.deepEqual(reset.request.resources[0].configs, [{ name: 'interval.ms', operation: 1, value: null }]);
  const deletionCalls = join(root, 'delete');
  const deleted = await run(command, [...base, '--delete', '--name', 'first'], { calls: deletionCalls });
  assert.equal(deleted.code, 0, deleted.stderr);
  const deletion = (await readFile(deletionCalls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(deletion.map(({ method }) => method), ['describe', 'alter', 'disconnect']);
  assert.ok(deletion[1].request.resources[0].configs.every(({ operation, value }) => operation === 1 && value === null));
  await checkCases([
    [command, [...base, '--describe', '--name', 'missing'], '', 0, /doesn't exist/u],
    [command, [...base, '--delete', '--name', 'first'], 'empty-config', 0, /Deleted client metrics/u],
    [command, [...base, '--list'], 'list-error', 1, /could not list/u],
    [command, [...base, '--describe'], 'describe-missing', 1, /did not return client metrics config/u],
    [command, [...base, '--describe'], 'describe-error', 1, /could not describe/u],
    [command, [...base, '--alter', '--name', 'first'], 'alter-missing', 1, /did not return one alter result/u],
    [command, [...base, '--alter', '--name', 'first'], 'alter-duplicate', 1, /did not return one alter result/u],
    [command, [...base, '--delete', '--name', 'first'], 'alter-error', 1, /could not delete/u],
  ]);
});

test('client metrics validates actions, addresses and alteration options', { timeout: 120_000 }, async () => {
  const command = 'kafka-client-metrics';
  const base = ['--bootstrap-server', 'localhost:9092'];
  await checkCases([
    [command, [], '', 0, /Usage: kafka-client-metrics/u],
    [command, ['--version'], '', 0, /Kafka Platform/u],
    [command, base, '', 1, /Choose exactly one of --alter/u],
    [command, [...base, '--list', '--describe'], '', 1, /Choose exactly one of --alter/u],
    [command, ['--list'], '', 1, /--bootstrap-server must be specified/u],
    [command, ['--list', '--bootstrap-server', ', ,'], '', 1, /one or more broker addresses/u],
    [command, [...base, '--alter'], '', 1, /Choose exactly one of --name or --generate-name/u],
    [command, [...base, '--alter', '--name', 'first', '--generate-name'], '', 1, /Choose exactly one of --name or --generate-name/u],
    [command, [...base, '--alter', '--name', 'first', '--interval', 'soon'], '', 1, /--interval must be an integer/u],
    [command, [...base, '--alter', '--name', 'first', '--interval=2147483648'], '', 1, /signed 32-bit integer/u],
    [command, [...base, '--list', '--name', 'first'], '', 1, /--name cannot be combined with --list/u],
    [command, [...base, '--delete'], '', 1, /--name must be specified with --delete/u],
    [command, [...base, '--describe', '--metrics', 'producer.'], '', 1, /only valid with --alter/u],
    [command, [...base, '--list', '--match', 'client_id=app'], '', 1, /only valid with --alter/u],
    [command, [...base, '--describe', '--interval='], '', 1, /only valid with --alter/u],
  ]);
});

test('Connect internal topics use compact policies and worker settings', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const config = join(root, 'worker.properties');
  await writeFile(config, [
    'bootstrap.servers=localhost:9092,localhost:9092', 'offset.storage.topic=offsets',
    'config.storage.topic=configs', 'status.storage.topic=status', 'offset.storage.partitions=-1',
    'config.storage.partitions=7', 'status.storage.replication.factor=2',
    'offset.storage.cleanup.policy=delete', 'status.storage.retention.ms=60000',
    'socket.connection.setup.timeout.ms=1000', 'request.timeout.ms=2000',
  ].join('\n'));
  const calls = join(root, 'calls');
  const command = 'kafka-connect-internal-topics';
  const args = ['create', '--worker-config', config];
  const result = await run(command, args, { calls });
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /Using one partition for the Connect config topic/u);
  assert.match(result.stdout, /Using cleanup.policy=compact for Connect internal topic offsets/u);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  const topics = requests.find(({ method }) => method === 'create-topics').request.topics;
  assert.deepEqual(topics.map(({ name, numPartitions, replicationFactor }) => [name, numPartitions, replicationFactor]),
    [['offsets', -1, 3], ['configs', 1, 3], ['status', 5, 2]]);
  assert.ok(topics.every(({ configs }) => configs.some(({ name, value }) => name === 'cleanup.policy' && value === 'compact')));
  assert.ok(topics[2].configs.some(({ name, value }) => name === 'retention.ms' && value === '60000'));
  const partial = await run(command, args, { scenario: 'topic-results' });
  assert.equal(partial.code, 1);
  assert.match(partial.stdout, /Created internal topic: offsets[\s\S]*Internal topic already exists: configs/u);
  assert.match(partial.stderr, /Unable to create internal topic status: creation failed/u);

  const bad = join(root, 'bad.properties');
  const base = 'bootstrap.servers=localhost:9092\noffset.storage.topic=offsets\nconfig.storage.topic=configs\nstatus.storage.topic=status\n';
  const cases = [];
  for (const [index, [extra, message]] of [
    ['offset.storage.partitions=0', /must be -1 or between/u], ['status.storage.partitions=abc', /must be an integer/u],
    ['config.storage.replication.factor=40000', /must be -1 or between/u], ['request.timeout.ms=0', /must be between/u],
    ['socket.connection.setup.timeout.ms=abc', /must be a positive integer/u], ['bootstrap.servers=localhost:9092,', /empty address/u],
    ['status.storage.topic=offsets', /configured more than once/u],
  ].entries()) {
    const path = `${bad}-${index}`;
    await writeFile(path, base + extra);
    cases.push([command, ['create', '--worker-config', path], '', 1, message]);
  }
  const required = ['bootstrap.servers', 'offset.storage.topic', 'config.storage.topic', 'status.storage.topic'];
  for (const name of required) {
    const path = `${bad}-${name}`;
    await writeFile(path, base.split('\n').filter((line) => !line.startsWith(`${name}=`)).join('\n'));
    cases.push([command, ['create', '--worker-config', path], '', 1, new RegExp('must define ' + name.replaceAll('.', '[.]'), 'u')]);
  }
  await checkCases([[command, ['--help'], '', 0, /Usage: kafka-connect-internal-topics/u],
    [command, [], '', 1, /Choose the create command/u],
    [command, ['create'], '', 1, /requires --worker-config/u], ...cases]);
});
