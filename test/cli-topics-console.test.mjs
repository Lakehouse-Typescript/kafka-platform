import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { KafkaBrokerServer } from '../dist/broker/server.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';

async function run(command, args, input = '') {
  const path = fileURLToPath(new URL(`../dist/bin/${command}.js`, import.meta.url));
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path, ...args], { stdio: ['pipe', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    child.stdin.on('error', (error) => {if (error.code !== 'EPIPE') {reject(error);}});
    child.stdin.end(input);
    const timeout = setTimeout(() => child.kill('SIGKILL'), 60_000);
    child.once('error', (error) => {clearTimeout(timeout); reject(error);});
    child.once('close', (code, signal) => {
      clearTimeout(timeout);
      if (signal) {reject(new Error(`${command} stopped with ${signal}: ${stderr}`));}
      else {resolve({ code, stdout, stderr });}
    });
  });
}

async function reservePort() {
  const server = createServer();
  await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return port;
}

async function startBroker(t) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-cli-integration-'));
  const logDirectory = join(root, 'store');
  let broker;
  t.after(async () => {
    try {await broker?.close();}
    finally {await rm(root, { recursive: true, force: true });}
  });
  await formatKafkaStorage({
    logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: await reservePort() },
  });
  broker = new KafkaBrokerServer({
    host: '127.0.0.1', controllerBindHost: '127.0.0.1', port: 0, logDirectory,
    controlledShutdownEnable: false, groupInitialRebalanceDelayMs: 0,
  });
  const address = await broker.start();
  return `${address.host}:${address.port}`;
}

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
