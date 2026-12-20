import assert from 'node:assert/strict';
import { fork, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const command = fileURLToPath(new URL('../dist/schema-registry/bin/schema-registry.js', import.meta.url));
const fixture = new URL('./helpers/registry-cli-fixture.mjs', import.meta.url).href;
const cleanEnv = Object.fromEntries(Object.entries(process.env)
  .filter(([name]) => !name.startsWith('SCHEMA_REGISTRY_')));

async function startRegistry(t, env) {
  const child = fork(command, [], {
    execArgv: ['--import', fixture],
    env: { ...cleanEnv, SCHEMA_REGISTRY_HOST: '127.0.0.1', SCHEMA_REGISTRY_PORT: '0', ...env },
    stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
  });
  const output = { stdout: '', stderr: '' };
  child.stdout.setEncoding('utf8').on('data', (chunk) => {output.stdout += chunk;});
  child.stderr.setEncoding('utf8').on('data', (chunk) => {output.stderr += chunk;});
  const closed = once(child, 'close');
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) {child.kill('SIGKILL');}
    await closed;
  });
  const ready = await Promise.race([
    once(child, 'message').then(([message]) => message),
    closed.then(() => {throw new Error(`Registry stopped before listening: ${output.stderr}`);}),
  ]);
  assert.ok(ready.port > 0);
  return { child, closed, output, base: `http://127.0.0.1:${ready.port}` };
}

test('the registry command serves its configured in-memory store and shuts down', { timeout: 30_000 }, async (t) => {
  const { child, closed, output, base } = await startRegistry(t, {
    SCHEMA_REGISTRY_STORAGE: 'memory', SCHEMA_REGISTRY_MODE_MUTABILITY: 'true',
  });
  const schema = { schemaType: 'JSON', schema: JSON.stringify({ type: 'string' }) };
  const registered = await fetch(`${base}/subjects/orders/versions`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(schema),
  });
  assert.equal(registered.status, 200);
  assert.equal((await registered.json()).version, 1);
  assert.deepEqual(await (await fetch(`${base}/subjects`)).json(), ['orders']);
  const mode = await fetch(`${base}/mode`, { method: 'PUT',
    headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ mode: 'READONLY' }) });
  assert.equal(mode.status, 200);
  assert.equal((await (await fetch(`${base}/mode`)).json()).mode, 'READONLY');
  child.kill('SIGTERM');
  assert.deepEqual(await closed, [0, null], output.stderr);
  assert.match(output.stdout, /Schema Registry listening on http:\/\/127\.0\.0\.1:0/u);
});

test('the registry command forwards Kafka settings from properties and environment', { timeout: 30_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'registry-cli-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'client.properties');
  const options = join(root, 'options.json');
  await writeFile(config, 'bootstrap.servers=first:9092, second:9093\nclient.id=registry-client\n');
  const { child, closed, base } = await startRegistry(t, {
    SCHEMA_REGISTRY_KAFKA_CONFIG: config, SCHEMA_REGISTRY_KAFKA_TOPIC: 'schemas-v2',
    SCHEMA_REGISTRY_KAFKA_LEGACY_TOPIC: 'legacy', SCHEMA_REGISTRY_KAFKA_TRANSACTIONAL_ID: 'registry-writer',
    SCHEMA_REGISTRY_KAFKA_REPLICATION_FACTOR: '3', SCHEMA_REGISTRY_KAFKA_READ_CONSISTENCY: 'local',
    REGISTRY_CLI_OPTIONS_FILE: options,
  });
  assert.deepEqual(JSON.parse(await readFile(options, 'utf8')), {
    brokers: ['first:9092', 'second:9093'], readConsistency: 'local', clientId: 'registry-client',
    topic: 'schemas-v2', legacyTopic: 'legacy', transactionalId: 'registry-writer', replicationFactor: 3,
  });
  assert.deepEqual(await (await fetch(`${base}/subjects`)).json(), []);
  child.kill('SIGINT');
  assert.deepEqual(await closed, [0, null]);
});

test('the registry command rejects an unsupported storage consistency setting', { timeout: 30_000 }, async () => {
  const child = spawn(process.execPath, [command], {
    env: { ...cleanEnv, SCHEMA_REGISTRY_STORAGE: 'memory', SCHEMA_REGISTRY_KAFKA_READ_CONSISTENCY: 'unknown' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let errors = '';
  child.stderr.setEncoding('utf8').on('data', (chunk) => {errors += chunk;});
  const [code, signal] = await once(child, 'close');
  assert.equal(signal, null);
  assert.notEqual(code, 0);
  assert.match(errors, /SCHEMA_REGISTRY_KAFKA_READ_CONSISTENCY must be committed or local/u);
});

test('the registry command validates HTTPS settings before starting', { timeout: 30_000 }, async () => {
  for (const [settings, expected] of [
    [{ SCHEMA_REGISTRY_HTTPS_CLIENT_AUTH: 'invalid' }, /must be none, requested, or required/u],
    [{ SCHEMA_REGISTRY_HTTPS_CERT: 'certificate.pem' }, /CERT and SCHEMA_REGISTRY_HTTPS_KEY together/u],
    [{ SCHEMA_REGISTRY_HTTPS_CERT: 'certificate.pem', SCHEMA_REGISTRY_HTTPS_KEY: 'key.pem',
      SCHEMA_REGISTRY_HTTPS_CLIENT_AUTH: 'required' }, /SCHEMA_REGISTRY_HTTPS_CA/u],
  ]) {
    const child = spawn(process.execPath, [command], {
      env: { ...cleanEnv, SCHEMA_REGISTRY_STORAGE: 'memory', ...settings }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    let errors = '';
    child.stderr.setEncoding('utf8').on('data', (chunk) => {errors += chunk;});
    const [code, signal] = await once(child, 'close');
    assert.equal(signal, null);
    assert.notEqual(code, 0);
    assert.match(errors, expected);
  }
});

test('the registry command applies Kafka TLS overrides to properties', { timeout: 30_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'registry-cli-tls-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'client.properties');
  await writeFile(config, 'bootstrap.servers=broker:9092\nsecurity.protocol=SSL\n');
  for (const [override, expected] of [['true', { rejectUnauthorized: true }], ['false', false]]) {
    const options = join(root, `${override}.json`);
    const { child, closed } = await startRegistry(t, {
      SCHEMA_REGISTRY_KAFKA_CONFIG: config, SCHEMA_REGISTRY_KAFKA_TLS: override, REGISTRY_CLI_OPTIONS_FILE: options,
    });
    assert.deepEqual(JSON.parse(await readFile(options, 'utf8')).kafkaClientOptions.tls, expected);
    child.kill('SIGTERM');
    assert.deepEqual(await closed, [0, null]);
  }
});

test('the registry command reports missing config exports and preserves other import errors', { timeout: 30_000 }, async () => {
  const hook = 'data:text/javascript,' + encodeURIComponent(`
    import { registerHooks } from 'node:module';
    registerHooks({ resolve(specifier, context, nextResolve) {
      if (specifier === 'kafka-platform/command-config') {
        throw Object.assign(new Error(process.env.CONFIG_IMPORT_MESSAGE), { code: process.env.CONFIG_IMPORT_CODE });
      }
      return nextResolve(specifier, context);
    } });
  `);
  for (const [code, message, expected] of [
    ['ERR_PACKAGE_PATH_NOT_EXPORTED', 'missing export', /requires kafka-platform 0\.3\.0 or later/u],
    ['ERR_MODULE_NOT_FOUND', 'missing kafka-platform/command-config', /requires kafka-platform 0\.3\.0 or later/u],
    ['ERR_MODULE_NOT_FOUND', 'missing dependency', /missing dependency/u],
    ['OTHER_ERROR', 'unexpected failure', /unexpected failure/u],
  ]) {
    const child = spawn(process.execPath, ['--import', hook, command], {
      env: { ...cleanEnv, SCHEMA_REGISTRY_STORAGE: 'memory', SCHEMA_REGISTRY_KAFKA_CONFIG: 'client.properties',
        CONFIG_IMPORT_CODE: code, CONFIG_IMPORT_MESSAGE: message }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    let errors = '';
    child.stderr.setEncoding('utf8').on('data', (chunk) => {errors += chunk;});
    const [exitCode, signal] = await once(child, 'close');
    assert.equal(signal, null);
    assert.notEqual(exitCode, 0);
    assert.match(errors, expected);
  }
});
