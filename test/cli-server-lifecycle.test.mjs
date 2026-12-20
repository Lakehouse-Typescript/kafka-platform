import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const fixture = new URL('./helpers/server-cli-lifecycle-fixture.mjs', import.meta.url).href;
const command = fileURLToPath(new URL('../dist/bin/kafka-server.js', import.meta.url));
const certificate = fileURLToPath(new URL('./fixtures/controller-ca.crt', import.meta.url));
const key = fileURLToPath(new URL('./fixtures/controller-client.key', import.meta.url));

test('controller-only CLI reports listeners and handles startup and shutdown failures', { timeout: 180_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-server-lifecycle-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'server.properties');
  await writeFile(config, [
    'process.roles=controller', 'node.id=1', `log.dirs=${join(root, 'data')}`,
    'controller.listener.names=CONTROLLER', 'listeners=CONTROLLER://127.0.0.1:9093',
    'listener.security.protocol.map=CONTROLLER:SSL', 'controller.quorum.voters=1@127.0.0.1:9093', '',
  ].join('\n'));
  for (const outcome of ['success', 'start-failed', 'cleanup-failed', 'close-failed']) {
    const child = spawn(process.execPath, ['--import', fixture, command, '--config', config,
      '--controller-tls-cert-file', certificate, '--controller-tls-key-file', key, '--controller-tls-ca-file', certificate], {
      env: { ...process.env, SERVER_CLI_OUTCOME: outcome }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    let signaled = false;
    const closed = once(child, 'close');
    t.after(async () => {
      if (child.exitCode === null && child.signalCode === null) {child.kill('SIGKILL');}
      await closed;
    });
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    child.stdout.setEncoding('utf8').on('data', (chunk) => {
      stdout += chunk;
      if (!signaled && stdout.includes('server fixture ready')) {
        signaled = true;
        child.kill('SIGTERM');
      }
    });
    const [code, signal] = await closed;
    assert.equal(signal, null, `${outcome}: ${stderr}`);
    assert.equal(code, outcome === 'success' ? 0 : 1, `${outcome}: ${stderr}`);
    if (outcome === 'success' || outcome === 'close-failed') {
      assert.match(stdout, /Kafka controller listening on 127\.0\.0\.1:9093/u);
      assert.match(stdout, /Kafka controller listener SECOND listening on 127\.0\.0\.1:9094/u);
      assert.doesNotMatch(stdout, /Kafka broker listening/u);
    } else {
      assert.equal(stdout, '');
      assert.match(stderr, /start failed/u);
    }
    if (outcome === 'cleanup-failed') {assert.match(stderr, /start failed; cleanup also failed: close failed/u);}
    if (outcome === 'close-failed') {assert.match(stderr, /close failed/u);}
  }
});

test('broker CLI resolves environment defaults and explicit directory and selector options', { timeout: 180_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-server-cli-options-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const explicit of [false, true]) {
    const optionsFile = join(root, `${explicit}.json`);
    const args = explicit
      ? ['--log-dir', join(root, 'first'), '--log-dir', join(root, 'second'), '--replica-selector', 'leader']
      : ['--replica-selector', 'rack-aware'];
    const child = spawn(process.execPath, ['--import', fixture, command, ...args,
      '--advertised-port', '9094', '--min-in-sync-replicas', '2',
      '--group-streams-rack-aware-assignment-tags', explicit ? 'rack,zone' : ''], {
      env: { ...process.env, SERVER_CLI_OUTCOME: 'success', SERVER_CLI_OPTIONS_FILE: optionsFile,
        KAFKA_LOG_DIR: join(root, 'environment'), KAFKA_BROKERS: '1,127.0.0.1,9092,a;2,127.0.0.1,9093,b',
        KAFKA_MAX_BUFFERED_REQUEST_BYTES_PER_IP: '65536', KAFKA_MAX_BUFFERED_RESPONSE_BYTES_PER_IP: '131072' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    let signaled = false;
    const closed = once(child, 'close');
    t.after(async () => {
      if (child.exitCode === null && child.signalCode === null) {child.kill('SIGKILL');}
      await closed;
    });
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    child.stdout.setEncoding('utf8').on('data', (chunk) => {
      stdout += chunk;
      if (!signaled && stdout.includes('server fixture ready')) {signaled = true; child.kill('SIGTERM');}
    });
    assert.deepEqual(await closed, [0, null], stderr);
    assert.match(stdout, /Kafka broker listening/u);
    const options = JSON.parse(await readFile(optionsFile, 'utf8'));
    assert.equal(options.logDirectory, join(root, explicit ? 'first' : 'environment'));
    assert.deepEqual(options.logDirectories, explicit ? [join(root, 'second')] : []);
    assert.deepEqual(options.brokers, [
      { nodeId: 1, host: '127.0.0.1', port: 9092, rack: 'a' },
      { nodeId: 2, host: '127.0.0.1', port: 9093, rack: 'b' },
    ]);
    assert.equal(options.replicaSelector, explicit ? 'leader' : 'rack-aware');
    assert.equal(options.minInSyncReplicas, 2);
    assert.equal(options.advertisedPort, 9094);
    assert.equal(options.maxBufferedRequestBytesPerIp, 65536);
    assert.equal(options.maxBufferedResponseBytesPerIp, 131072);
    assert.deepEqual(options.groupStreamsRackAwareAssignmentTags, explicit ? ['rack', 'zone'] : []);
  }
});
