import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { connect as connectTls } from 'node:tls';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { KafkaClient } from '../dist/client/index.js';

const repository = fileURLToPath(new URL('..', import.meta.url));
const openssl = spawnSync('openssl', ['version'], { encoding: 'utf8' });
const supported = process.platform !== 'win32' && (openssl.stdout ?? '').startsWith('OpenSSL 3.');

async function availablePorts() {
  const servers = [createServer(), createServer()];
  try {
    await Promise.all(servers.map((server) => new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen(0, '127.0.0.1', resolve);
    })));
    return servers.map((server) => server.address().port);
  } finally {
    await Promise.all(servers.map((server) => new Promise((resolve) => server.close(resolve))));
  }
}

async function stopStack(child, requireGraceful = false) {
  if (!child || child.exitCode !== null || child.signalCode !== null) {
    return;
  }
  const exited = once(child, 'exit');
  child.kill('SIGTERM');
  const timeout = setTimeout(() => child.kill('SIGKILL'), 10_000);
  try {
    const [code, signal] = await exited;
    if (requireGraceful) {
      assert.deepEqual({ code, signal }, { code: 0, signal: null });
    }
  } finally {
    clearTimeout(timeout);
  }
}

async function waitForStack(child, output) {
  const deadline = Date.now() + 45_000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null || child.signalCode !== null) {
      throw new Error(`Local stack exited before startup. ${output()}`);
    }
    if (output().includes('Kafka broker listening') && output().includes('Kafka controller listening')) {
      return;
    }
    await delay(50);
  }
  throw new Error(`Local stack did not start. ${output()}`);
}

test('local stack authenticates clients and reuses its credentials and data on restart', {
  skip: supported ? false : 'requires a POSIX shell and OpenSSL 3',
  timeout: 120_000,
}, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-local-stack-'));
  const [brokerPort, controllerPort] = await availablePorts();
  const data = join(root, 'data');
  const environment = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('KAFKA_')));
  let child;
  t.after(async () => {
    await stopStack(child);
    await rm(root, { recursive: true, force: true });
  });
  const bin = join(root, 'bin');
  await mkdir(bin);
  await writeFile(join(bin, 'node'), `#!/bin/sh
case "$1:$2" in
  */kafka-storage.js:random-uuid) printf '%s\\n' '-AAAAAAAAAAAAAAAAAAAAA'; exit 0 ;;
esac
exec "$NODE_EXECUTABLE" "$@"
`, { mode: 0o700 });

  async function start() {
    let logs = '';
    child = spawn('sh', ['scripts/docker/local-stack-entrypoint.sh'], {
      cwd: repository,
      env: {
        ...environment,
        PATH: `${bin}${delimiter}${environment.PATH ?? ''}`,
        NODE_EXECUTABLE: process.execPath,
        KAFKA_APP_DIR: repository,
        KAFKA_DATA_DIR: data,
        KAFKA_PORT: String(brokerPort),
        KAFKA_CONTROLLER_PORT: String(controllerPort),
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const record = (chunk) => { logs = (logs + chunk.toString()).slice(-16_384); };
    child.stdout.on('data', record);
    child.stderr.on('data', record);
    await waitForStack(child, () => logs);
  }

  await start();
  assert.match(await readFile(join(data, 'meta.properties'), 'utf8'), /^cluster\.id=-AAAAAAAAAAAAAAAAAAAAA$/mu);
  const tlsDirectory = join(data, 'tls');
  const ca = await readFile(join(tlsDirectory, 'ca.crt'));
  const cert = await readFile(join(tlsDirectory, 'client.crt'));
  const key = await readFile(join(tlsDirectory, 'client.key'));
  assert.equal((await stat(join(tlsDirectory, 'client.key'))).mode & 0o077, 0);

  const anonymous = connectTls({
    host: '127.0.0.1', port: brokerPort, servername: 'localhost', ca,
    minVersion: 'TLSv1.2', maxVersion: 'TLSv1.2',
  });
  anonymous.setTimeout(5_000, () => anonymous.destroy(new Error('TLS handshake timed out')));
  try {
    await assert.rejects(once(anonymous, 'secureConnect'), (error) => error.code?.startsWith('ERR_SSL_'));
  } finally {
    anonymous.destroy();
  }

  const producer = new KafkaClient({ brokers: [`localhost:${brokerPort}`], tls: { ca, cert, key } });
  try {
    await producer.send({ topic: 'orders', messages: [{ key: 'order-42', value: 'Order created' }] });
  } finally {
    await producer.disconnect();
  }

  await stopStack(child, true);
  await start();
  assert.deepEqual(await readFile(join(tlsDirectory, 'ca.crt')), ca);
  assert.deepEqual(await readFile(join(tlsDirectory, 'client.key')), key);

  const client = new KafkaClient({ brokers: [`localhost:${brokerPort}`], tls: { ca, cert, key } });
  const consumer = client.consumer({ groupId: 'quickstart', autoOffsetReset: 'earliest' });
  try {
    await consumer.subscribe(['orders']);
    const deadline = Date.now() + 15_000;
    let records = [];
    while (records.length === 0 && Date.now() < deadline) {
      records = await consumer.poll({ timeoutMs: 1_000 });
    }
    assert.deepEqual(records.map((record) => Buffer.from(record.value ?? []).toString()), ['Order created']);
    await consumer.commit();
  } finally {
    await consumer.close().finally(() => client.disconnect());
  }
  await stopStack(child, true);
});
