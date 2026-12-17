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

async function checkFailures(cases) {
  let next = 0;
  async function worker() {
    while (next < cases.length) {
      const [command, args, message, scenario = ''] = cases[next++];
      const result = await run(command, [...connection, ...args], { scenario });
      assert.equal(result.code, 1, `${command} ${args.join(' ')}: ${result.stderr}`);
      assert.match(result.stderr, message, `${command} ${args.join(' ')}`);
    }
  }
  await Promise.all(Array.from({ length: 3 }, worker));
}

test('group commands report incomplete and failed broker responses', { timeout: 180_000 }, async () => {
  const streamsReset = ['--reset-offsets', '--group', 'streams-empty', '--all-input-topics', '--to-earliest', '--dry-run'];
  const shareReset = ['--reset-offsets', '--group', 'share-empty', '--all-topics', '--to-current', '--dry-run'];
  await checkFailures([
    ['streams', ['--describe', '--group', 'unknown'], /not a Streams group/u],
    ['share', ['--describe', '--group', 'unknown'], /not a share group/u],
    ['streams', ['--describe', '--group', 'streams-active'], /Unable to describe/u, 'describe-error'],
    ['share', ['--describe', '--group', 'share-active'], /Unable to describe/u, 'describe-error'],
    ['streams', ['--describe', '--group', 'streams-active', '--topology'], /No topology description/u, 'topology-missing'],
    ['streams', streamsReset, /no recorded source-topic topology/u, 'topology-missing'],
    ['streams', streamsReset, /Could not load partitions/u, 'metadata-error'],
    ['streams', streamsReset, /Could not load orders partition 0/u, 'metadata-partition-error'],
    ['streams', streamsReset, /Could not fetch Streams group offsets/u, 'group-offsets-error'],
    ['streams', streamsReset, /Could not load offset for/u, 'list-offsets-error'],
    ['streams', streamsReset, /Could not load offset bounds/u, 'list-offsets-omitted'],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--input-topic', 'orders', '--to-latest', '--execute'],
      /without a topic name[\s\S]*unexpected offset result[\s\S]*Unable to update[\s\S]*duplicate offset results[\s\S]*no offset result/u, 'streams-alter-partial'],
    ['streams', ['--delete', '--group', 'streams-empty'], /Unable to delete Streams group/u, 'delete-group-error'],
    ['streams', ['--delete', '--group', 'streams-empty', '--delete-all-internal-topics'], /Unable to delete internal topic/u, 'delete-topic-error'],
    ['streams', ['--delete-offsets', '--group', 'streams-empty', '--all-input-topics'], /Unable to delete offsets/u, 'streams-delete-offsets-error'],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--topic', 'orders', '--to-latest', '--execute'],
      /Unable to reset offsets/u, 'share-alter-error'],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--topic', 'orders', '--to-latest', '--execute'],
      /Unable to reset orders partition 0[\s\S]*omitted orders partition 1/u, 'share-alter-partial'],
    ['share', shareReset, /omitted group share-empty/u, 'share-offsets-omitted'],
    ['share', shareReset, /Unable to read offsets/u, 'share-offsets-error'],
    ['share', shareReset, /Unable to read orders partition 0/u, 'share-partition-error'],
    ['share', ['--describe', '--group', 'share-active'], /omitted group share-active/u, 'share-offsets-omitted'],
    ['share', ['--describe', '--group', 'share-active'], /Unable to describe offsets/u, 'share-offsets-error'],
    ['share', ['--describe', '--group', 'share-active'], /Unable to describe orders partition/u, 'share-partition-error'],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--topic', 'orders:7', '--to-earliest', '--dry-run'],
      /has no partition 7/u],
    ['share', ['--delete-offsets', '--group', 'share-empty', '--topic', 'orders', '--topic', 'missing'],
      /omitted topic missing[\s\S]*Unable to delete offsets/u, 'share-delete-partial'],
    ['share', shareReset, /must be EMPTY/u, 'active'],
    ['share', shareReset, /response omitted group/u, 'describe-omitted'],
  ]);
});

test('group commands validate offset files and conflicting options', { timeout: 180_000 }, async (t) => {
  const root = await workspace(t);
  const cases = [];
  const files = [
    ['', /no data rows/u, /no rows/u],
    ['orders,0,2\norders,0,3\n', /repeats a topic partition/u, /repeats orders partition 0/u],
    ['"orders,0,2\n', /unclosed quoted field/u, /unterminated quoted/u],
    ['"orders"x,0,bad\n', /expected a comma/u, /non-negative integer/u],
    ['orders,2147483648,2\n', /Invalid partition/u, /must be between/u],
    ['orders,0,9223372036854775808\n', /outside the supported INT64/u, /must not exceed/u],
  ];
  for (const [index, [contents, streamsError, shareError]] of files.entries()) {
    const file = join(root, `offsets-${index}.csv`);
    await writeFile(file, contents);
    for (const [command, error] of [['streams', streamsError], ['share', shareError]]) {
      cases.push([command, ['--reset-offsets', '--group', `${command}-empty`, '--from-file', file, '--dry-run'], error]);
    }
  }
  cases.push(
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--all-input-topics', '--to-datetime', 'invalid', '--dry-run'], /valid date/u],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--all-input-topics', '--by-duration', 'PT0S', '--dry-run'], /positive safe duration/u],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--all-input-topics', '--by-duration', 'bad', '--dry-run'], /ISO-8601/u],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--all-input-topics', '--shift-by=bad', '--dry-run'], /integer/u],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--all-input-topics', '--to-offset=-1', '--dry-run'], /must not be negative/u],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--all-input-topics', '--to-latest', '--execute', '--export'], /only with --dry-run/u],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--all-input-topics', '--to-latest', '--dry-run', '--delete-all-internal-topics'], /only with --execute/u],
    ['streams', ['--list', '--timeout=0'], /--timeout/u],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--topic', 'orders:0', '--topic', 'orders', '--to-latest', '--dry-run'], /selects all partitions/u],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--topic', 'orders:0,0', '--to-latest', '--dry-run'], /repeats orders:0/u],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--topic', 'orders:', '--to-latest', '--dry-run'], /Invalid --topic/u],
    ['share', ['--delete-offsets', '--group', 'share-empty', '--topic', 'orders:0'], /whole --topic/u],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--all-topics', '--to-datetime', 'invalid', '--dry-run'], /valid date/u],
    ['share', ['--list', '--timeout=0'], /--timeout/u],
  );
  await checkFailures(cases);
});
