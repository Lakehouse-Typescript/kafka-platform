import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { access, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';

const repositoryRoot = resolve(fileURLToPath(new URL('..', import.meta.url)));
const packageManifest = JSON.parse(await readFile(join(repositoryRoot, 'package.json'), 'utf8'));
const temporaryDirectory = await mkdtemp(join(tmpdir(), 'kafka-platform-package-'));
const packDirectory = join(temporaryDirectory, 'pack');
const consumerDirectory = join(temporaryDirectory, 'consumer');

function runNpm(arguments_, cwd) {
  try {
    return execFileSync('npm', arguments_, {
      cwd,
      encoding: 'utf8',
      maxBuffer: 10 * 1024 * 1024,
    });
  } catch (cause) {
    if (cause.stdout) {process.stderr.write(cause.stdout);}
    if (cause.stderr) {process.stderr.write(cause.stderr);}
    throw cause;
  }
}

try {
  await Promise.all([
    mkdir(packDirectory),
    mkdir(consumerDirectory),
  ]);
  runNpm(['pack', '--silent', '--pack-destination', packDirectory], repositoryRoot);

  const tarball = (await readdir(packDirectory)).find((entry) => entry.endsWith('.tgz'));
  assert.ok(tarball, 'npm pack should create a package tarball');
  const tarballPath = join(packDirectory, tarball);

  runNpm([
    'install',
    '--silent',
    '--ignore-scripts',
    '--no-audit',
    '--no-fund',
    '--prefix',
    consumerDirectory,
    tarballPath,
  ], consumerDirectory);

  const smokeModule = `
import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import * as api from ${JSON.stringify(packageManifest.name)};
import * as client from ${JSON.stringify(`${packageManifest.name}/client`)};
import * as registry from ${JSON.stringify(`${packageManifest.name}/schema-registry`)};
import * as registryServer from ${JSON.stringify(`${packageManifest.name}/schema-registry/server`)};
import * as storage from ${JSON.stringify(`${packageManifest.name}/storage`)};
import * as protocol from ${JSON.stringify(`${packageManifest.name}/protocol`)};
import * as codec from ${JSON.stringify(`${packageManifest.name}/protocol/codec`)};

assert.equal(typeof api.KafkaBrokerServer, 'function');
assert.equal(typeof api.KafkaClient, 'function');
assert.equal(typeof client.KafkaConsumer, 'function');
assert.equal(typeof storage.KafkaLogManager, 'function');
assert.equal(typeof protocol.KafkaDecoder, 'function');
assert.equal(typeof codec.KafkaEncoder, 'function');
assert.equal(typeof registry.SchemaRegistryClient, 'function');
assert.equal(typeof registryServer.SchemaRegistryHttpServer, 'function');

async function availablePort() {
  const listener = createServer();
  await new Promise((resolve, reject) => {
    listener.once('error', reject);
    listener.listen(0, '127.0.0.1', resolve);
  });
  const address = listener.address();
  assert.ok(address && typeof address === 'object');
  await new Promise((resolve, reject) => listener.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

async function waitForRegistry(baseUrl, child) {
  let stdout = '';
  let stderr = '';
  let lastResponse = '';
  let lastError = '';
  child.stdout.on('data', (chunk) => { stdout += chunk.toString(); });
  child.stderr.on('data', (chunk) => { stderr += chunk.toString(); });
  child.on('error', (error) => { stderr += error.message; });
  for (let attempt = 0; attempt < 200; attempt += 1) {
    if (child.exitCode !== null) throw new Error('Schema Registry exited early: ' + stderr);
    try {
      const response = await fetch(baseUrl + '/subjects');
      if (response.ok) return;
      lastResponse = response.status + ' ' + await response.text();
    } catch (error) {
      lastError = error.message;
    }
    await delay(25);
  }
  throw new Error('Schema Registry did not start: ' + stdout + ' ' + stderr + ' ' + lastResponse + ' ' + lastError);
}

const port = await availablePort();
const registryProcess = spawn(
  ${JSON.stringify(join(consumerDirectory, 'node_modules', '.bin', 'schema-registry'))},
  [],
  {
    env: {
      ...process.env,
      SCHEMA_REGISTRY_STORAGE: 'memory',
      SCHEMA_REGISTRY_HOST: '127.0.0.1',
      SCHEMA_REGISTRY_PORT: String(port),
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  },
);
try {
  const baseUrl = 'http://127.0.0.1:' + port;
  await waitForRegistry(baseUrl, registryProcess);
  const schemaRegistry = new registry.SchemaRegistryClient({ baseUrl });
  const subject = 'package-smoke-value';
  const initialSchema = {
    schemaType: 'JSON',
    schema: JSON.stringify({
      type: 'object',
      properties: { id: { type: 'integer' } },
      required: ['id'],
    }),
  };
  const compatibleSchema = {
    schemaType: 'JSON',
    schema: JSON.stringify({
      type: 'object',
      properties: { id: { type: 'integer' }, note: { type: 'string' } },
      required: ['id'],
    }),
  };
  const incompatibleSchema = {
    schemaType: 'JSON',
    schema: JSON.stringify({
      type: 'object',
      properties: { id: { type: 'integer' }, status: { type: 'string' } },
      required: ['id', 'status'],
    }),
  };
  assert.equal((await schemaRegistry.registerSchema(subject, initialSchema)).version, 1);
  assert.equal((await schemaRegistry.checkCompatibility(subject, compatibleSchema)).isCompatible, true);
  assert.equal((await schemaRegistry.registerSchema(subject, compatibleSchema)).version, 2);
  assert.equal((await schemaRegistry.checkCompatibility(subject, incompatibleSchema)).isCompatible, false);
  await assert.rejects(schemaRegistry.registerSchema(subject, incompatibleSchema));
} finally {
  if (registryProcess.exitCode === null) {
    const exited = once(registryProcess, 'exit');
    registryProcess.kill('SIGTERM');
    await Promise.race([exited, delay(5_000)]);
    if (registryProcess.exitCode === null) registryProcess.kill('SIGKILL');
  }
}
`;
  const smokePath = join(consumerDirectory, 'package-smoke.mjs');
  await writeFile(smokePath, smokeModule);
  execFileSync(process.execPath, [smokePath], { cwd: consumerDirectory, stdio: 'inherit' });

  for (const executable of ['kafka-server', 'kafka-storage']) {
    const executablePath = join(consumerDirectory, 'node_modules', '.bin', executable);
    await access(executablePath);
    const output = execFileSync(executablePath, ['--help'], {
      cwd: consumerDirectory,
      encoding: 'utf8',
    });
    assert.match(output, new RegExp(`Usage: ${executable}`, 'u'));
  }
  process.stdout.write(`Installed package ${packageManifest.name}@${packageManifest.version} and verified its public entry points.\n`);
} finally {
  await rm(temporaryDirectory, { recursive: true, force: true });
}
