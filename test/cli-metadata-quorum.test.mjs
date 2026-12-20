import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';

const cli = fileURLToPath(new URL('../dist/bin/kafka-metadata-quorum.js', import.meta.url));
const fixture = new URL('./helpers/quorum-cli-fixture.mjs', import.meta.url).href;
const connection = ['--bootstrap-server', 'localhost:9092'];

function run(args, { scenario = '', calls = '' } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, cli, ...args], {
      env: { ...process.env, KAFKA_QUORUM_CLI_SCENARIO: scenario, KAFKA_QUORUM_CLI_CALLS: calls },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    child.once('error', reject);
    child.once('close', (code, signal) => signal
      ? reject(new Error(`Command stopped with ${signal}: ${stderr}`)) : resolve({ code, stdout, stderr }));
  });
}

test('metadata quorum CLI formats status and replication and reports incomplete responses', { timeout: 180_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'quorum-cli-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const calls = join(root, 'calls');
  const invoke = (args, scenario = '') => run([...connection, 'describe', ...args], { calls, scenario });
  assert.match((await run(['--help'])).stdout, /Usage: kafka-metadata-quorum/u);
  const status = await invoke(['--status']);
  assert.equal(status.code, 0, status.stderr);
  assert.match(status.stdout, /ClusterId:\s+cluster-a/u);
  assert.match(status.stdout, /MaxFollowerLag:\s+5/u);
  assert.match(status.stdout, /CONTROLLER:\/\/\[::1\]:9093/u);
  const single = await invoke(['--status'], 'single');
  assert.match(single.stdout, /MaxFollowerLagTimeMs:\s+0/u);
  const replication = await invoke(['--replication', '--human-readable']);
  assert.equal(replication.code, 0, replication.stderr);
  assert.match(replication.stdout, /Leader[\s\S]*Follower[\s\S]*Observer/u);
  assert.match(replication.stdout, /ms ago/u);
  const controller = await run(['--bootstrap-controller', '[::1]:9093', 'describe', '--replication'], { calls });
  assert.equal(controller.code, 0, controller.stderr);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(requests.at(-1), { method: 'describeCluster', request: { endpointType: 2 } });

  for (const [scenario, args, message] of [
    ['missing', ['--status'], /no metadata quorum partition/u],
    ['error', ['--status'], /Quorum unavailable/u],
    ['no-leader', ['--status'], /current leader/u],
    ['no-leader', ['--replication'], /current leader/u],
    ['future', ['--replication', '--human-readable'], /future last fetch/u],
  ]) {
    const result = await invoke(args, scenario);
    assert.equal(result.code, 1);
    assert.match(result.stderr, message);
  }
});

test('metadata quorum CLI validates connection and controller options', { timeout: 180_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'quorum-cli-config-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'controller.properties');
  const calls = join(root, 'calls');
  const identity = await formatKafkaStorage({
    logDirectory: join(root, 'metadata'), clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 2,
    controllerEndpoint: { name: 'CONTROLLER', host: 'localhost', port: 9093 },
  });
  const properties = [
    'node.id=2', 'process.roles=controller', `metadata.log.dir=${root}/metadata`,
    'controller.listener.names=CONTROLLER', 'listeners=CONTROLLER://[::1]:9093', '',
  ];
  await writeFile(config, properties.join('\n'));
  const invoke = (args, scenario = '') => run([...connection, ...args], { calls, scenario });
  const dryAdd = await invoke(['add-controller', '--command-config', config, '--dry-run']);
  assert.equal(dryAdd.code, 0, dryAdd.stderr);
  assert.match(dryAdd.stdout, /DRY RUN of adding controller 2.*CONTROLLER:\/\/\[::1\]:9093/u);
  await assert.rejects(readFile(calls), { code: 'ENOENT' });
  const added = await invoke(['add-controller', '--command-config', config]);
  assert.equal(added.code, 0, added.stderr);
  const removal = ['remove-controller', '--controller-id', '2', '--controller-directory-id', identity.directoryId, '--unregister'];
  assert.match((await invoke([...removal, '--dry-run'])).stdout, /DRY RUN of unregistering/u);
  const removed = await invoke(removal);
  assert.equal(removed.code, 0, removed.stderr);
  assert.match(removed.stdout, /Removed KRaft controller 2[\s\S]*Unregistered KRaft controller 2/u);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(requests.map(({ method }) => method), ['addRaftVoter', 'removeRaftVoter', 'unregisterController']);
  assert.deepEqual(requests[0].request.listeners, [{ name: 'CONTROLLER', host: '::1', port: 9093 }]);
  assert.equal(requests[0].request.voterDirectoryId, identity.directoryId);

  for (const scenario of ['unsupported', 'not-found']) {
    const result = await invoke(removal, scenario);
    assert.equal(result.code, 1);
    assert.match(result.stderr, /unregister-controller --id 2/u);
  }
  for (const [args, message] of [
    [[], /Usage:/u],
    [['describe'], /exactly one of --status or --replication/u],
    [['describe', '--status', '--human-readable'], /only supported/u],
    [['add-controller'], /requires --command-config/u],
    [['remove-controller'], /non-negative --controller-id/u],
    [['remove-controller', '--controller-id', '2'], /requires --controller-directory-id/u],
    [['remove-controller', '--controller-id', '2', '--controller-directory-id', 'invalid'], /directory ID/u],
  ]) {
    const result = await invoke(args);
    assert.equal(result.code, 1);
    assert.match(result.stderr, message);
  }
  for (const [lines, message] of [
    [properties.map((line) => line === 'node.id=2' ? '' : line), /node.id is missing or invalid/u],
    [properties.map((line) => line === 'node.id=2' ? 'node.id=invalid' : line), /node.id is missing or invalid/u],
    [properties.map((line) => line === 'node.id=2' ? 'node.id=2147483648' : line), /node.id must be a non-negative INT32/u],
    [properties.map((line) => line.startsWith('metadata.log.dir=') ? '' : line), /Neither metadata.log.dir nor log.dirs/u],
    [properties.map((line) => line === 'node.id=2' ? 'node.id=3' : line), /does not match meta.properties/u],
    [properties.map((line) => line === 'process.roles=controller' ? 'process.roles=broker' : line), /must include 'controller'/u],
    [properties.map((line) => line.startsWith('controller.listener.names') ? '' : line), /missing or empty/u],
    [properties.map((line) => line.startsWith('listeners=') ? 'listeners=OTHER://localhost:9093' : line), /Cannot find information/u],
    [properties.map((line) => line.startsWith('listeners=') ? 'listeners=invalid' : line), /NAME:\/\/host:port/u],
  ]) {
    await writeFile(config, lines.join('\n'));
    const result = await invoke(['add-controller', '--command-config', config, '--dry-run']);
    assert.equal(result.code, 1);
    assert.match(result.stderr, message);
  }
  await writeFile(config, properties.map((line) => line.startsWith('metadata.log.dir=')
    ? `log.dirs=${root}/metadata,${root}/other` : line).join('\n'));
  const logDirectory = await invoke(['add-controller', '--command-config', config, '--dry-run']);
  assert.equal(logDirectory.code, 0, logDirectory.stderr);
  assert.match(logDirectory.stdout, /DRY RUN of adding controller 2/u);
});

test('metadata quorum CLI accepts a directory ID that starts with a dash', async () => {
  const directoryId = Buffer.alloc(16, 0xf8).toString('base64url');
  assert.ok(directoryId.startsWith('-'));
  for (const option of [
    ['--controller-directory-id', directoryId], ['-d', directoryId], [`--controller-directory-id=${directoryId}`],
  ]) {
    const result = await run([...connection, 'remove-controller', '--controller-id', '2', ...option, '--unregister', '--dry-run']);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /DRY RUN of unregistering KRaft controller 2/u);
    assert.ok(result.stdout.includes(directoryId));
  }
});
