import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const fixture = new URL('./helpers/group-admin-cli-fixture.mjs', import.meta.url).href;
const connection = ['--bootstrap-server', 'localhost:9092'];

function run(command, args, { scenario = '', calls = '' } = {}) {
  const path = fileURLToPath(new URL(`../dist/bin/kafka-${command}-groups.js`, import.meta.url));
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, path, ...args], {
      env: { ...process.env, KAFKA_GROUP_ADMIN_SCENARIO: scenario, KAFKA_GROUP_ADMIN_CALLS: calls },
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

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'group-admin-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

async function success(command, args, options) {
  const result = await run(command, [...connection, ...args], options);
  assert.equal(result.code, 0, `${command} ${args.join(' ')}: ${result.stderr}`);
  return result.stdout;
}

test('share group commands display, reset and delete group data', { timeout: 180_000 }, async (t) => {
  const root = await workspace(t);
  const calls = join(root, 'calls');
  const options = { calls };
  const command = (args) => success('share', args, options);
  assert.match(await command(['--list', '--state', 'Stable']), /share-active\s+Stable/u);
  assert.match(await command(['--describe', '--all-groups', '--state', '--verbose']), /share-empty\s+Empty\s+0/u);
  assert.match(await command(['--describe', '--group', 'share-active', '--members', '--verbose']), /orders:0,orders:1/u);
  assert.match(await command(['--describe', '--group', 'share-active', '--offsets', '--verbose']), /orders\s+0\s+5\s+5\s+2\s+10/u);
  const reset = ['--reset-offsets', '--group', 'share-empty'];
  assert.match(await command([...reset, '--all-topics', '--to-earliest', '--dry-run']), /orders\s+0\s+2/u);
  assert.match(await command([...reset, '--topic', 'orders:0,1', '--to-current', '--dry-run']), /orders\s+0\s+5/u);
  assert.match(await command([...reset, '--topic', 'orders', '--to-latest', '--dry-run', '--export']), /orders,0,10/u);
  assert.match(await command([...reset, '--topic', 'orders', '--to-offset', '99', '--execute']), /orders\s+0\s+10/u);
  assert.match(await command([...reset, '--topic', 'orders', '--to-datetime', '2025-01-01T00:00:00Z', '--dry-run', '--export']), /orders,0,7[\s\S]*orders,1,6/u);
  const file = join(root, 'offsets.csv');
  await writeFile(file, 'group,topic,partition,offset\nother,orders,0,4\nshare-empty,"orders",1,3\n');
  assert.match(await command([...reset, '--from-file', file, '--dry-run', '--export']), /orders,1,3/u);
  assert.match(await command(['--delete-offsets', '--group', 'share-empty', '--topic', 'orders']), /orders\s+Successful/u);
  assert.match(await command(['--delete', '--group', 'share-empty']), /Deleted share group share-empty/u);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(requests.map(({ method }) => method), ['alterShareGroupOffsets', 'deleteShareGroupOffsets', 'deleteShareGroups']);
  assert.deepEqual(requests[0].request.topics[0].partitions.map(({ startOffset }) => startOffset), ['10', '6']);

  const active = await run('share', [...connection, ...reset, '--topic', 'orders', '--to-latest', '--execute'], { scenario: 'active' });
  assert.equal(active.code, 1);
  assert.match(active.stderr, /must be EMPTY/u);
  const failed = await run('share', [...connection, '--describe', '--group', 'share-active'], { scenario: 'describe-error' });
  assert.equal(failed.code, 1);
  assert.match(failed.stderr, /Unable to describe share group/u);
});

test('Streams group commands display topology and manage input offsets', { timeout: 180_000 }, async (t) => {
  const root = await workspace(t);
  const calls = join(root, 'calls');
  const command = (args) => success('streams', args, { calls });
  assert.match(await command(['--list', '--state-filter', 'Stable', '--state']), /streams-active\s+Stable/u);
  assert.match(await command(['--describe', '--all-groups', '--state', '--verbose']), /streams-empty\s+Empty/u);
  assert.match(await command(['--describe', '--group', 'streams-active', '--members', '--verbose']), /0\[0,1\]/u);
  assert.match(await command(['--describe', '--group', 'streams-active', '--offsets']), /streams-active\s+0\s+0\s+5\s+10\s+5/u);
  assert.match(await command(['--describe', '--group', 'streams-active', '--topology']), /Source: source[\s\S]*Processor: processor[\s\S]*Sink: sink[\s\S]*Global store/u);
  const reset = ['--reset-offsets', '--group', 'streams-empty'];
  assert.match(await command([...reset, '--all-input-topics', '--to-current', '--dry-run', '--export']), /orders,0,5[\s\S]*orders,1,0/u);
  assert.match(await command([...reset, '--input-topic', 'orders', '--shift-by=-10', '--dry-run']), /orders\s+0\s+5\s+2/u);
  assert.match(await command([...reset, '--input-topic', 'orders', '--to-latest', '--execute']), /Updated orders:0/u);
  assert.match(await command([...reset, '--input-topic', 'orders', '--to-datetime', '2025-01-01T00:00:00Z', '--dry-run', '--export']), /orders,0,7[\s\S]*orders,1,6/u);
  const file = join(root, 'offsets.csv');
  await writeFile(file, '# offsets\ntopic,partition,offset\n"orders",1,3\n');
  assert.match(await command([...reset, '--from-file', file, '--dry-run', '--export']), /orders,1,3/u);
  assert.match(await command(['--delete-offsets', '--group', 'streams-empty', '--all-input-topics']), /Deleted offsets for orders:0/u);
  assert.match(await command(['--delete', '--group', 'streams-empty', '--delete-all-internal-topics']), /Deleted internal topic app-store-changelog/u);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(requests.map(({ method }) => method), ['alterGroupOffsets', 'deleteOffsets', 'deleteGroups', 'deleteTopics']);
  assert.deepEqual(requests.at(-1).request.topics, ['app-repartition', 'app-store-changelog']);

  const active = await run('streams', [...connection, ...reset, '--input-topic', 'orders', '--to-earliest', '--dry-run'], { scenario: 'active' });
  assert.equal(active.code, 1);
  assert.match(active.stderr, /must be EMPTY/u);
  const unknown = await run('streams', [...connection, ...reset, '--input-topic', 'other', '--to-earliest', '--dry-run']);
  assert.equal(unknown.code, 1);
  assert.match(unknown.stderr, /not a source topic/u);
});

test('group commands validate conflicting scopes and offset targets', { timeout: 180_000 }, async () => {
  for (const command of ['share', 'streams']) {
    const result = await run(command, ['--help']);
    assert.match(result.stdout, new RegExp(`Usage: kafka-${command}-groups`, 'u'));
    for (const [args, message] of [
      [['--list', '--group', 'one'], /--list accepts/u],
      [['--describe', '--group', 'one', '--all-groups'], /--describe requires/u],
      [['--describe', '--group', 'one', '--state', '--members'], /mutually exclusive/u],
      [['--reset-offsets', '--group', 'one', '--to-earliest'], /requires/u],
      [['--reset-offsets', '--group', 'one', '--to-offset', 'bad', '--dry-run'], /integer/u],
      [['--delete', '--group', 'one', '--group', 'one'], /unique/u],
      [['--list', '--state-filter', 'unknown'], /state-filter/u],
    ]) {
      const result = await run(command, [...connection, ...args]);
      assert.equal(result.code, 1, `${command} ${args.join(' ')}`);
      assert.match(result.stderr, message);
    }
  }
});
