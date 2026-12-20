import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const fixture = new URL('./helpers/server-cli-lifecycle-fixture.mjs', import.meta.url).href;
const command = fileURLToPath(new URL('../dist/bin/kafka-server.js', import.meta.url));

async function startFixture(t, root, name, properties, args = []) {
  const config = join(root, `${name}.properties`);
  const options = join(root, `${name}.json`);
  if (properties !== undefined) {await writeFile(config, `${properties}\n`);}
  const environment = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('KAFKA_')));
  const child = spawn(process.execPath, ['--import', fixture, command,
    ...(properties === undefined ? [] : ['--config', config]), ...args], {
    env: { ...environment, SERVER_CLI_OPTIONS_FILE: options }, stdio: ['ignore', 'pipe', 'pipe'],
  });
  const closed = once(child, 'close');
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) {child.kill('SIGKILL');}
    await closed;
  });
  let stdout = '';
  let stderr = '';
  child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
  child.stdout.setEncoding('utf8').on('data', (chunk) => {
    stdout += chunk;
    if (stdout.includes('server fixture ready')) {child.kill('SIGTERM');}
  });
  assert.deepEqual(await closed, [0, null], stderr);
  return JSON.parse(await readFile(options, 'utf8'));
}

test('server CLI resolves standard authorizer and delegation settings', { timeout: 60_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-cli-security-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const options = await startFixture(t, root, 'authorizer', [
    'process.roles=broker,controller',
    'listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093',
    'controller.listener.names=CONTROLLER',
    'listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT',
    'authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer',
  ].join('\n'), ['--super-users', 'User:operator;User:service', '--allow-everyone-if-no-acl-found',
    '--delegation-token-max-lifetime-ms', '10000', '--delegation-token-expiry-time-ms', '5000',
    '--delegation-token-expiry-check-interval-ms', '1000', '--sasl-kerberos-service-name', 'kafka',
    '--sasl-kerberos-service-host', 'broker.example', '--sasl-kerberos-keytab-path', '/keys/service.keytab']);
  assert.deepEqual(options.aclAuthorizer, { superUsers: ['User:operator', 'User:service'], allowEveryoneIfNoAclFound: true });
  assert.deepEqual(options.saslGssapi, { serviceName: 'kafka', serviceHost: 'broker.example', keytabPath: '/keys/service.keytab' });
  assert.equal(options.delegationTokenMaxLifetimeMs, 10000);
  assert.equal(options.delegationTokenExpiryTimeMs, 5000);
  assert.equal(options.delegationTokenExpiryCheckIntervalMs, 1000);
  assert.ok(options.logDirectory);
});

test('server CLI resolves listener-specific SASL credentials', { timeout: 60_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-cli-sasl-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const options = await startFixture(t, root, 'sasl', [
    'process.roles=broker,controller', 'node.id=1', `log.dirs=${root}`,
    'listeners=INTERNAL://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093',
    'controller.listener.names=CONTROLLER', 'inter.broker.listener.name=INTERNAL',
    'listener.security.protocol.map=INTERNAL:SASL_PLAINTEXT,CONTROLLER:SASL_PLAINTEXT',
    'sasl.enabled.mechanisms=SCRAM-SHA-256',
    'sasl.mechanism.inter.broker.protocol=SCRAM-SHA-256', 'sasl.mechanism.controller.protocol=SCRAM-SHA-256',
    'listener.name.internal.scram-sha-256.sasl.jaas.config=module required username=broker password=example;',
    'listener.name.controller.scram-sha-256.sasl.jaas.config=module required username=controller password=example;',
  ].join('\n'));
  assert.equal(options.interBrokerMechanism, 'scram-sha-256');
  assert.equal(options.controllerMechanism, 'scram-sha-256');
});


test('server CLI uses its default directory without configuration', { timeout: 60_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-cli-defaults-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const options = await startFixture(t, root, 'defaults');
  assert.equal(options.logDirectory, './data/kafka');
});

test('server CLI prefers millisecond durations over legacy units', { timeout: 60_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-cli-durations-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const options = await startFixture(t, root, 'durations', [
    'process.roles=broker,controller',
    'controller.listener.names=CONTROLLER',
    'listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093',
    'listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT',
    'log.retention.ms=1234', 'log.retention.minutes=invalid', 'log.retention.hours=invalid',
    'log.roll.ms=5678', 'log.roll.hours=invalid',
  ].join('\n'));
  assert.equal(options.logRetentionMs, '1234');
  assert.equal(options.logSegmentMs, '5678');
});

test('server CLI passes configuration to custom authorizers and closes failed ones', { timeout: 60_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-cli-authorizer-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const module = join(root, 'authorizer.mjs');
  const marker = join(root, 'state.json');
  const write = `import { writeFileSync } from 'node:fs';\n`;
  await writeFile(module, write + `export function createKafkaAuthorizer(options) {
    writeFileSync(${JSON.stringify(marker)}, JSON.stringify({ nodeId: options.nodeId, superUsers: options.superUsers,
      allowEveryoneIfNoAclFound: options.allowEveryoneIfNoAclFound }));
    return { authorize() {}, authorizeByResourceType() {} };
  }`);
  const options = await startFixture(t, root, 'custom', undefined, ['--authorizer-module', module,
    '--node-id', '7', '--super-users', 'User:operator', '--allow-everyone-if-no-acl-found']);
  assert.equal(options.hasAuthorizer, true);
  assert.deepEqual(JSON.parse(await readFile(marker, 'utf8')), {
    nodeId: 7, superUsers: ['User:operator'], allowEveryoneIfNoAclFound: true,
  });

  const execute = promisify(execFile);
  const args = ['--import', fixture, command, '--authorizer-module', module];
  await writeFile(module, 'export function createKafkaAuthorizer() {}');
  await assert.rejects(execute(process.execPath, args, { timeout: 10_000 }),
    (error) => error.code === 1 && /factory must return a Kafka authorizer/u.test(error.stderr));
  await writeFile(module, write + `export function createKafkaAuthorizer() {
    return { close() { writeFileSync(${JSON.stringify(marker)}, 'closed'); } };
  }`);
  await assert.rejects(execute(process.execPath, args, { timeout: 10_000 }),
    (error) => error.code === 1 && /must provide authorize/u.test(error.stderr));
  assert.equal(await readFile(marker, 'utf8'), 'closed');
});
