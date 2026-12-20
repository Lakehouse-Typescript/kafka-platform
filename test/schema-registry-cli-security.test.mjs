import assert from 'node:assert/strict';
import { fork, spawn } from 'node:child_process';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { request as httpsRequest } from 'node:https';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';

const command = fileURLToPath(new URL('../dist/schema-registry/bin/schema-registry.js', import.meta.url));
const fixture = new URL('./helpers/registry-cli-fixture.mjs', import.meta.url).href;
const certPath = fileURLToPath(new URL('./fixtures/controller-ca.crt', import.meta.url));
const keyPath = fileURLToPath(new URL('./fixtures/controller-client.key', import.meta.url));
const cert = readFileSync(certPath);
const key = readFileSync(keyPath);
const cleanEnv = Object.fromEntries(Object.entries(process.env)
  .filter(([name]) => !name.startsWith('SCHEMA_REGISTRY_')));

async function startRegistry(t, env) {
  const child = fork(command, [], {
    execArgv: ['--import', fixture],
    env: { ...cleanEnv, SCHEMA_REGISTRY_STORAGE: 'memory',
      SCHEMA_REGISTRY_HOST: '127.0.0.1', SCHEMA_REGISTRY_PORT: '0', ...env },
    stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
  });
  let stderr = '';
  child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
  child.stdout.resume();
  const closed = once(child, 'close');
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) {child.kill('SIGKILL');}
    await closed;
  });
  const ready = await Promise.race([
    once(child, 'message').then(([message]) => message),
    closed.then(() => {throw new Error(`Registry stopped before listening: ${stderr}`);}),
  ]);
  return { child, closed, port: ready.port };
}

function requestSubjects(port, options = {}) {
  return new Promise((resolve, reject) => {
    const request = httpsRequest({
      hostname: '127.0.0.1', port, path: '/subjects', ca: cert, agent: false, ...options,
    }, (response) => {
      let body = '';
      response.setEncoding('utf8').on('data', (chunk) => {body += chunk;});
      response.once('end', () => resolve({ status: response.statusCode, headers: response.headers, body }));
      response.once('error', reject);
    });
    request.once('error', reject);
    request.end();
  });
}

test('the registry command serves HTTPS with the configured client authentication mode',
  { timeout: 90_000 }, async (t) => {
    for (const mode of ['none', 'requested', 'required']) {
      const { child, closed, port } = await startRegistry(t, {
        SCHEMA_REGISTRY_HTTPS_CERT: certPath, SCHEMA_REGISTRY_HTTPS_KEY: keyPath,
        SCHEMA_REGISTRY_HTTPS_CA: certPath, SCHEMA_REGISTRY_HTTPS_CLIENT_AUTH: mode,
      });
      if (mode === 'required') {
        await assert.rejects(requestSubjects(port));
      } else {
        const response = await requestSubjects(port);
        assert.equal(response.status, 200);
        assert.deepEqual(JSON.parse(response.body), []);
      }
      const response = await requestSubjects(port, { cert, key });
      assert.equal(response.status, 200);
      assert.deepEqual(JSON.parse(response.body), []);
      child.kill('SIGTERM');
      assert.deepEqual(await closed, [0, null]);
    }
  });

test('the registry command loads Basic and custom authenticators', { timeout: 90_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'registry-auth-cli-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const modulePath = join(root, 'authenticator.mjs');
  await writeFile(modulePath, "export const authenticator = { authenticate: async (request) => request.headers['x-registry-client'] === 'orders' };\n");
  const basic = await startRegistry(t, {
    SCHEMA_REGISTRY_HTTPS_CERT: certPath, SCHEMA_REGISTRY_HTTPS_KEY: keyPath,
    SCHEMA_REGISTRY_AUTH_USERNAME: 'test-user', SCHEMA_REGISTRY_AUTH_PASSWORD: 'test-password',
    SCHEMA_REGISTRY_AUTH_REALM: 'Orders',
  });
  const challenge = await requestSubjects(basic.port);
  assert.equal(challenge.status, 401);
  assert.equal(challenge.headers['www-authenticate'], 'Basic realm="Orders", charset="UTF-8"');
  const authorized = await requestSubjects(basic.port, {
    headers: { authorization: `Basic ${Buffer.from('test-user:test-password').toString('base64')}` },
  });
  assert.equal(authorized.status, 200);
  basic.child.kill('SIGTERM');
  assert.deepEqual(await basic.closed, [0, null]);

  for (const specifier of [modulePath, pathToFileURL(modulePath).href]) {
    const registry = await startRegistry(t, { SCHEMA_REGISTRY_AUTHENTICATOR_MODULE: specifier });
    const response = await fetch(`http://127.0.0.1:${registry.port}/subjects`, {
      headers: { 'x-registry-client': 'orders' },
    });
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), []);
    registry.child.kill('SIGTERM');
    assert.deepEqual(await registry.closed, [0, null]);
  }
});

test('the registry command validates authenticator configuration', { timeout: 90_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'registry-auth-config-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const modulePath = join(root, 'invalid.mjs');
  await writeFile(modulePath, 'export default {};\n');
  for (const [settings, expected] of [
    [{ SCHEMA_REGISTRY_AUTH_USERNAME: 'test-user' }, /AUTH_USERNAME and SCHEMA_REGISTRY_AUTH_PASSWORD together/u],
    [{ SCHEMA_REGISTRY_AUTHENTICATOR_MODULE: modulePath }, /must export a default authenticator or named authenticator/u],
    [{ SCHEMA_REGISTRY_AUTHENTICATOR_MODULE: modulePath, SCHEMA_REGISTRY_AUTH_USERNAME: 'test-user' },
      /Configure either SCHEMA_REGISTRY_AUTHENTICATOR_MODULE or Schema Registry Basic credentials/u],
  ]) {
    const child = spawn(process.execPath, [command], {
      env: { ...cleanEnv, SCHEMA_REGISTRY_STORAGE: 'memory', ...settings }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stderr = '';
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    const [code, signal] = await once(child, 'close');
    assert.equal(signal, null);
    assert.notEqual(code, 0);
    assert.match(stderr, expected);
  }
});

test('the registry command applies Kafka SASL overrides to configured transports', { timeout: 90_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'registry-kafka-auth-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'client.properties');
  await writeFile(config, 'bootstrap.servers=broker:9092\nsecurity.protocol=SASL_SSL\nsasl.mechanism=PLAIN\n' +
    'sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="configured" password="configured";\n');
  for (const [tls, mechanism] of [['false', undefined], ['true', 'SCRAM_SHA_512']]) {
    const options = join(root, `${tls}.json`);
    const { child, closed } = await startRegistry(t, {
      SCHEMA_REGISTRY_STORAGE: 'kafka', SCHEMA_REGISTRY_KAFKA_CONFIG: config,
      SCHEMA_REGISTRY_KAFKA_TLS: tls, REGISTRY_CLI_OPTIONS_FILE: options,
      ...(mechanism === undefined ? {} : {
        SCHEMA_REGISTRY_KAFKA_SASL_MECHANISM: mechanism,
        SCHEMA_REGISTRY_KAFKA_SASL_USERNAME: 'test-user', SCHEMA_REGISTRY_KAFKA_SASL_PASSWORD: 'test-password',
      }),
    });
    const parsed = JSON.parse(await readFile(options, 'utf8')).kafkaClientOptions;
    if (mechanism === undefined) {
      assert.equal(parsed.tls, false);
      assert.deepEqual(parsed.sasl, { mechanism: 'plain', username: 'configured', password: 'configured' });
    } else {
      assert.deepEqual(parsed.tls, { rejectUnauthorized: true });
      assert.deepEqual(parsed.sasl, { mechanism: 'scram-sha-512', username: 'test-user', password: 'test-password' });
    }
    child.kill('SIGTERM');
    assert.deepEqual(await closed, [0, null]);
  }
});
