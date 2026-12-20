import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const cli = fileURLToPath(new URL('../dist/bin/kafka-verifiable-consumer.js', import.meta.url));
const fixture = new URL('./helpers/verifiable-consumer-fixture.mjs', import.meta.url).href;
const base = ['--bootstrap-server', 'localhost:9092', '--topic', 'orders', '--group-id', 'workers'];

function run(args, scenario, calls) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, cli, ...base, ...args], {
      env: { ...process.env, KAFKA_VERIFIABLE_CONSUMER_SCENARIO: scenario, KAFKA_VERIFIABLE_CONSUMER_CALLS: calls },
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
      if (signal) {reject(new Error(`Consumer stopped with ${signal}: ${stderr}`));}
      else {resolve({ code, stderr, events: stdout.trim().split('\n').filter(Boolean).map(JSON.parse) });}
    });
  });
}

test('verifiable consumer sorts offsets, applies configuration and reports commit failures', { timeout: 90_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-verifiable-consumer-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'consumer.properties');
  await writeFile(config, [
    'group.instance.id=instance', 'client.rack=zone-a', 'partition.assignment.strategy=StickyAssignor,CooperativeStickyAssignor',
    'isolation.level=read_committed', 'max.poll.records=10', 'heartbeat.interval.ms=1000',
  ].join('\n'));
  const calls = join(root, 'calls');
  const result = await run(['--max-messages', '3', '--verbose', '--consumer.config', config], 'commit-failure', calls);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stderr, /--consumer.config is deprecated/u);
  assert.deepEqual(result.events.filter(({ name }) => name === 'record_data').map(({ value, offset }) => [value, offset]),
    [['a', 1], ['b', 2], ['d', 4]]);
  assert.deepEqual(result.events.find(({ name }) => name === 'offsets_committed').success, false);
  assert.equal(result.events.find(({ name }) => name === 'offsets_committed').error, 'commit failed');
  assert.deepEqual(result.events.slice(-2).map(({ name }) => name), ['partitions_revoked', 'shutdown_complete']);
  const operations = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(operations.map(({ method }) => method), ['consumer', 'subscribe', 'poll', 'commit', 'close', 'disconnect']);
  assert.deepEqual(operations[0].value.partitionAssignmentStrategies, ['sticky', 'cooperative-sticky']);
  assert.equal(operations[0].value.isolationLevel, 'read_committed');
  assert.equal(operations[0].value.groupInstanceId, 'instance');
  assert.equal(operations[0].value.rackId, 'zone-a');
  assert.deepEqual(operations[3].value.map(({ partition, offset }) => [partition, offset]), [[0, '3'], [1, '5']]);
});

test('verifiable consumer preserves the first failure and closes after interruption', { timeout: 90_000 }, async () => {
  for (const [scenario, args, code, message] of [
    ['poll-failure', [], 1, /poll failed/u],
    ['close-failure', ['--max-messages', '1'], 1, /close failed/u],
    ['disconnect-failure', ['--max-messages', '0'], 1, /disconnect failed/u],
    ['close-timeout', ['--max-messages', '0', '--close-timeout', '5'], 1, /close exceeded/u],
    ['signal', [], 0, /^$/u],
  ]) {
    const result = await run(args, scenario);
    assert.equal(result.code, code, `${scenario}: ${result.stderr}`);
    assert.match(result.stderr, message);
    assert.equal(result.events.at(-1).name, 'shutdown_complete', scenario);
    assert.equal(result.events.some(({ name }) => name === 'shutdown_requested'), scenario === 'signal');
  }
});

test('verifiable consumer validates isolation and broker-controlled timeouts', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'verifiable-consumer-config-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'consumer.properties');
  for (const [properties, options, expected] of [
    ['isolation.level=invalid\n', [], /isolation.level must be read_uncommitted or read_committed/u],
    ['session.timeout.ms=1000\n', ['--group-protocol', 'consumer'], /broker-controlled/u],
    ['heartbeat.interval.ms=1000\n', ['--group-protocol', 'consumer'], /broker-controlled/u],
  ]) {
    await writeFile(config, properties);
    const result = await run(['--command-config', config, ...options], '');
    assert.equal(result.code, 1);
    assert.match(result.stderr, expected);
  }
});
