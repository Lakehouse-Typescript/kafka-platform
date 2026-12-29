import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { formatKafkaStorage, generateKafkaUuid } from '../dist/storage/storage-format.js';

const cli = fileURLToPath(new URL('../dist/bin/kafka-server.js', import.meta.url));
const execute = promisify(execFile);

async function run(args) {
  try {
    return { code: 0, ...await execute(process.execPath, [cli, ...args]) };
  } catch (error) {
    if (typeof error.code !== 'number') {throw error;}
    return { code: error.code, stdout: error.stdout, stderr: error.stderr };
  }
}

async function reservePort() {
  const server = createServer();
  await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

test('server help runs before native broker dependencies load', async () => {
  const { stdout, stderr } = await execute(process.execPath, ['--no-addons', cli, '--help']);
  assert.equal(stderr, '');
  assert.match(stdout, /kafka-server --config .+server\.properties/u);
});

test('server CLI closes after a storage startup failure', { timeout: 60_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-server-cli-storage-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const logPath = join(root, 'file');
  await writeFile(logPath, 'not a directory');
  const result = await run(['--log-dir', logPath, '--port', '0']);
  assert.equal(result.code, 1);
  assert.match(result.stderr, /EEXIST|ENOTDIR/u);
  assert.equal(result.stdout, '');
});

test('server CLI reports invalid configuration before opening storage', { timeout: 180_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-server-cli-errors-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const cases = [
    ['process.roles=broker,broker\n', [], /requires process.roles/u],
    ['process.roles=broker\n', [], /broker-only process requires controller.quorum/u],
    ['process.roles=broker\ncontroller.quorum.auto.join.enable=true\n', [], /only supported.*controller role/u],
    ['process.roles=broker,controller\ncontroller.quorum.voters=1@localhost:9093\n' +
      'controller.quorum.bootstrap.servers=localhost:9093\n', [], /Use either controller.quorum/u],
    ['process.roles=broker,controller\nlog.retention.hours=bad\n', [], /log.retention.hours must be an integer/u],
    ['process.roles=broker,controller\nauto.create.topics.enable=maybe\n', [], /must be true or false/u],
    ['process.roles=broker,controller\n', ['--group-consumer-assignors', 'unknown'], /accepts uniform and range/u],
    ['process.roles=broker,controller\n', ['--group-streams-assignors', 'unknown'], /accepts the built-in sticky/u],
    ['process.roles=broker,controller\n', ['--group-consumer-migration-policy', 'unknown'], /migration-policy accepts/u],
    ['process.roles=broker,controller\n', ['--tls-cert-file', 'missing'], /tls-cert-file and --tls-key-file/u],
    ['process.roles=broker,controller\n', ['--advertised-port', '0'], /advertised-port must be between/u],
    ['process.roles=broker,controller\n', ['--replica-selector', 'unknown'], /replica-selector must be/u],
    ['process.roles=broker,controller\n', ['--group-streams-rack-aware-assignment-tags', 'zone,zone'], /requires unique/u],
    ['process.roles=broker,controller\n', ['--super-users', 'admin'], /principal type and name/u],
    ['process.roles=broker,controller\n', ['--super-users', 'User:admin'], /require --acl-authorizer/u],
    ['process.roles=broker,controller\n', ['--acl-authorizer', '--authorizer-module', 'unused'], /either --authorizer-module or --acl-authorizer/u],
    ['process.roles=broker,controller\nauthorizer.class.name=Unknown\n', [], /authorizer.class.name=Unknown/u],
    ['process.roles=broker,controller\nauthorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer\n',
      ['--authorizer-module', 'unused'], /Configure either authorizer.class.name/u],
    ['process.roles=broker,controller\n', ['--log-message-timestamp-type', 'unknown'], /must be CreateTime or LogAppendTime/u],
    ['process.roles=broker,controller\nlog.retention.minutes=9223372036854775807\n', [], /outside the supported INT64 range/u],
  ];
  for (const [index, [properties, args, message]] of cases.entries()) {
    const config = join(root, `${index}.properties`);
    await writeFile(config, properties + 'controller.listener.names=CONTROLLER\n' +
      'listeners=PLAINTEXT://127.0.0.1:0,CONTROLLER://127.0.0.1:9093\n' +
      'listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT\n');
    const result = await run(['--config', config, ...args]);
    assert.equal(result.code, 1, `${index} ${result.stderr}`);
    assert.match(result.stderr, message, `${index}`);
  }
  const duplicate = await run(['--config', 'first', 'second']);
  assert.match(duplicate.stderr, /Specify one server properties file/u);
  assert.match((await run(['--help'])).stdout, /Usage: kafka-server/u);
});

async function startServerFromProperties(t, attempt = 0) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-server-cli-start-'));
  const controllerPort = await reservePort();
  const logDirectory = join(root, 'data');
  await formatKafkaStorage({
    logDirectory, clusterId: generateKafkaUuid(), nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: controllerPort },
  });
  const config = join(root, 'server.properties');
  await writeFile(config, [
    'process.roles=broker,controller', 'node.id=99', `log.dirs=${logDirectory}`,
    'controller.listener.names=CONTROLLER',
    `listeners=PLAINTEXT://127.0.0.1:0,CONTROLLER://127.0.0.1:${controllerPort}`,
    'listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT',
    'log.retention.hours=24', 'log.roll.hours=12', 'group.consumer.assignors=uniform,range',
    'group.streams.assignors=sticky', 'controlled.shutdown.enable=false', '',
    'log.index.interval.bytes=4096', 'log.index.size.max.bytes=10485760',
    'compression.type=gzip', 'compression.gzip.level=1', 'compression.lz4.level=4',
    'compression.zstd.level=5', 'max.decompressed.message.bytes=123456',
    'group.consumer.migration.policy=bidirectional',
    'group.consumer.heartbeat.interval.ms=4000', 'group.consumer.session.timeout.ms=45000',
    'group.consumer.max.size=100', 'group.max.size=200',
    'group.share.heartbeat.interval.ms=4000', 'group.share.session.timeout.ms=45000',
    'group.share.max.size=100', 'group.share.delivery.count.limit=7',
    'group.share.record.lock.duration.ms=40000', 'group.share.partition.max.record.locks=3000',
    'group.share.max.share.sessions=3000', 'group.streams.heartbeat.interval.ms=4000',
    'group.streams.session.timeout.ms=45000', 'group.streams.max.size=100',
    'group.streams.internal.topic.creation.timeout.ms=30000',
    'group.streams.num.standby.replicas=0', 'group.streams.max.standby.replicas=1',
    'group.streams.rack.aware.assignment.tags=zone,rack', '',
  ].join('\n'));
  const child = spawn(process.execPath, [cli, config, '--node-id', '1'], {
    env: { ...process.env,
      KAFKA_TRANSACTION_TWO_PHASE_COMMIT_ENABLED: 'true',
      KAFKA_TRANSACTION_PARTITION_VERIFICATION_ENABLED: 'false',
      KAFKA_LOG_ROLL_JITTER_MS: '0', KAFKA_LOG_LOCAL_RETENTION_MS: '-2',
      KAFKA_LOG_LOCAL_RETENTION_BYTES: '-2', KAFKA_LOG_REMOTE_COPY_LAG_MS: '0',
      KAFKA_LOG_REMOTE_COPY_LAG_BYTES: '0', KAFKA_LOG_MESSAGE_TIMESTAMP_TYPE: 'CreateTime',
      KAFKA_LOG_MESSAGE_TIMESTAMP_BEFORE_MAX_MS: '9223372036854775807',
      KAFKA_LOG_MESSAGE_TIMESTAMP_AFTER_MAX_MS: '9223372036854775807',
      KAFKA_GROUP_CONSUMER_RACK_AWARE_ASSIGNMENT_ENABLED: 'true',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stdout = '';
  let stderr = '';
  child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
  child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
  const exited = new Promise((resolve) => child.once('close', (code, signal) => resolve({ code, signal })));
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) {child.kill('SIGKILL');}
    await exited;
    await rm(root, { recursive: true, force: true });
  });
  const port = await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error(`Server startup timed out\n${stderr}`)), 30_000);
    const check = () => {
      const match = stdout.match(/Kafka broker listening on 127\.0\.0\.1:(\d+)/u);
      if (match && /Kafka controller listening on/u.test(stdout)) {
        clearTimeout(timeout);
        resolve(Number(match[1]));
      }
    };
    child.stdout.on('data', check);
    child.once('error', (error) => {clearTimeout(timeout); reject(error);});
    child.once('close', () => {
      clearTimeout(timeout);
      // The CLI binds the stored controller port after the reservation is released.
      if (attempt < 4 && stderr.includes(`listen EADDRINUSE: address already in use 127.0.0.1:${controllerPort}`)) {
        resolve(undefined);
      } else {
        reject(new Error(`Server exited early\n${stderr}`));
      }
    });
    check();
  });
  if (port === undefined) {
    return startServerFromProperties(t, attempt + 1);
  }
  assert.match(stdout, /Kafka controller listening on 127\.0\.0\.1:/u);
  return { child, exited, port };
}

test('server CLI starts from properties and honors an explicit node ID', { timeout: 60_000 }, async (t) => {
  const { child, exited, port } = await startServerFromProperties(t);
  const client = new KafkaClient({ brokers: [`127.0.0.1:${port}`], connectionTimeoutMs: 5_000 });
  t.after(() => client.disconnect());
  await client.connect();
  const configs = await client.describeConfigs({ resources: [{ resourceType: 4, resourceName: '1' }] });
  assert.equal(configs.results[0].errorCode, 0);
  const values = new Map(configs.results[0].configs.map(({ name, value }) => [name, value]));
  assert.deepEqual([...values].filter(([, value]) => value === 'undefined' || value === 'NaN'), []);
  assert.equal(values.get('group.share.delivery.count.limit'), '7');
  assert.equal(values.get('group.share.record.lock.duration.ms'), '40000');
  assert.equal(values.get('group.share.partition.max.record.locks'), '3000');
  assert.equal(values.get('group.share.max.share.sessions'), '3000');
  for (const [name, value] of Object.entries({
    'compression.type': 'gzip', 'compression.gzip.level': '1', 'compression.lz4.level': '4',
    'compression.zstd.level': '5', 'max.decompressed.message.bytes': '123456',
    'transaction.two.phase.commit.enable': 'true', 'transaction.partition.verification.enable': 'false',
    'log.roll.jitter.ms': '0', 'log.local.retention.ms': '-2', 'log.local.retention.bytes': '-2',
    'log.remote.copy.lag.ms': '0', 'log.remote.copy.lag.bytes': '0', 'log.message.timestamp.type': 'CreateTime',
    'log.message.timestamp.before.max.ms': '9223372036854775807',
    'log.message.timestamp.after.max.ms': '9223372036854775807',
    'group.consumer.rack.aware.assignment.enable': 'true',
  })) {assert.equal(values.get(name), value, name);}
  client.disconnect();
  child.kill('SIGTERM');
  assert.deepEqual(await exited, { code: 0, signal: null });
});
