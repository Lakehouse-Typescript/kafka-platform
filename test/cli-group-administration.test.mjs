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
  assert.equal(await command([...reset, '--topic', 'orders', '--to-offset', '0', '--dry-run', '--export']),
    'orders,0,2\norders,1,0\n');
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
  for (const scenario of ['empty-list', 'describe-not-found']) {
    const planned = await run('share', [...connection, ...reset, '--topic', 'orders', '--to-latest', '--dry-run'], { scenario });
    assert.equal(planned.code, 0, planned.stderr);
    assert.match(planned.stdout, /orders\s+0\s+10/u);
  }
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

test('group commands reject incompatible scopes and protect active groups', { timeout: 180_000 }, async () => {
  await checkFailures([
    ['streams', ['--list', '--input-topic', 'orders', '--input-topic', 'orders'], /non-empty and unique/u],
    ['streams', ['--list', '--to-latest'], /only with --reset-offsets/u],
    ['streams', ['--delete'], /--delete requires/u],
    ['streams', ['--delete', '--group', 'streams-empty', '--all-groups'], /--delete requires/u],
    ['streams', ['--delete-offsets', '--group', 'streams-empty'], /Choose --all-input-topics/u],
    ['streams', ['--delete-offsets', '--group', 'streams-empty', '--all-input-topics', '--input-topic', 'orders'],
      /Choose either --all-input-topics/u],
    ['streams', ['--delete-offsets', '--group', 'streams-empty', '--all-input-topics', '--verbose'], /--delete-offsets accepts/u],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--input-topic', 'orders', '--all-input-topics',
      '--to-latest', '--dry-run'], /--reset-offsets requires --all-input-topics/u],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--all-input-topics', '--to-latest', '--dry-run', '--execute'],
      /exactly one of --dry-run or --execute/u],
    ['streams', ['--delete', '--group', 'streams-active'], /must be EMPTY/u],
    ['share', ['--describe', '--group', 'share-empty', '--topic', 'orders'], /does not accept reset-offset options/u],
    ['share', ['--describe', '--group', 'share-empty', '--state-filter', 'Empty'], /available with --list/u],
    ['share', ['--delete', '--group', 'share-empty', '--verbose'], /--delete accepts/u],
    ['share', ['--delete', '--group', 'share-active'], /must be EMPTY/u],
    ['share', ['--delete-offsets', '--group', 'share-empty', '--topic', 'orders:0'], /whole --topic/u],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--topic', 'orders', '--all-topics', '--to-current', '--dry-run'],
      /exactly one of --all-topics/u],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--all-topics', '--to-current', '--dry-run', '--execute'],
      /exactly one of --dry-run or --execute/u],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--all-topics', '--to-current', '--dry-run', '--state'],
      /--reset-offsets accepts one share group and an offset target/u],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--all-topics', '--to-offset=9223372036854775808', '--dry-run'],
      /must not exceed/u],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--topic', 'orders:2147483648', '--to-current', '--dry-run'],
      /must be between/u],
  ]);
  for (const command of ['streams', 'share']) {
    const result = await run(command, ['--list']);
    assert.equal(result.code, 1);
    assert.match(result.stderr, /requires --bootstrap-server/u);
  }
});

test('group commands validate command selection and topic partitions', { timeout: 180_000 }, async () => {
  await checkFailures([
    ['share', ['--list', '--describe'], /Choose exactly one/u],
    ['streams', ['--list', '--describe'], /Choose exactly one/u],
    ['share', ['--list', 'extra'], /does not accept positional arguments/u],
    ['streams', ['--list', 'extra'], /does not accept positional arguments/u],
    ['share', ['--list', '--topic', ''], /must include a topic name/u],
    ['share', ['--list', '--topic', 'orders:'], /Invalid --topic value/u],
    ['share', ['--list', '--topic', 'orders:no'], /--topic partition must be an integer/u],
    ['share', ['--list', '--topic', 'orders:0,0'], /--topic repeats/u],
    ['share', ['--list', '--topic', 'orders', '--topic', 'orders:0'], /selects all partitions/u],
    ['share', ['--list', '--timeout', '0'], /--timeout must be between/u],
    ['share', ['--reset-offsets', '--group', 'g', '--all-topics', '--to-datetime', 'invalid', '--dry-run'],
      /--to-datetime must be a valid/u],
    ['streams', ['--reset-offsets', '--group', 'g', '--all-input-topics', '--to-latest', '--execute', '--export'],
      /--export is available only with --dry-run/u],
  ]);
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

test('Streams mutations report partial failures and leave internal topics intact', { timeout: 90_000 }, async (t) => {
  const root = await workspace(t);
  const calls = join(root, 'calls');
  const invoke = (args, scenario) => run('streams', [...connection, ...args], { scenario, calls });
  const inspect = await invoke(['--delete', '--group', 'streams-empty'], 'describe-error');
  assert.equal(inspect.code, 1);
  assert.match(inspect.stderr, /Unable to describe Streams group streams-empty[\s\S]*Unable to inspect/u);
  const deletion = await invoke(['--delete-offsets', '--group', 'streams-empty', '--all-input-topics'], 'streams-delete-partial');
  assert.equal(deletion.code, 1);
  assert.match(deletion.stdout, /Deleted offsets for orders:0/u);
  assert.match(deletion.stderr, /Unable to delete orders:1/u);
  const reset = await invoke(['--reset-offsets', '--group', 'streams-empty', '--all-input-topics',
    '--to-earliest', '--execute', '--delete-all-internal-topics'], 'streams-alter-partial');
  assert.equal(reset.code, 1);
  assert.match(reset.stderr, /no offset result/u);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(requests.map(({ method }) => method), ['deleteOffsets', 'alterGroupOffsets']);
});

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
    ['share', shareReset, /Unable to describe share group share-empty/u, 'describe-error'],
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
  for (const [index, [contents, message]] of [
    [',0,7\n', /empty topic/u], ['other,orders,0,7\n', /no rows for share group share-empty/u],
  ].entries()) {
    const file = join(root, `share-offsets-${index}.csv`);
    await writeFile(file, contents);
    cases.push(['share', ['--reset-offsets', '--group', 'share-empty', '--from-file', file, '--dry-run'], message]);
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

test('group commands handle empty listings and alternate display formats', { timeout: 180_000 }, async () => {
  const version = await run('streams', ['--version']);
  assert.equal(version.code, 0);
  assert.match(version.stdout, /^\d+\.\d+\.\d+[^\n]*\n$/u);

  for (const [command, label] of [['streams', 'Streams'], ['share', 'share']]) {
    assert.equal(await success(command, ['--list']), `${command}-active\n${command}-empty\n`);
    assert.equal(await success(command, ['--list'], { scenario: 'empty-list' }), '');
    assert.equal(await success(command, ['--describe', '--all-groups'], { scenario: 'empty-list' }), `No ${label} groups found\n`);
    assert.equal(await success(command, ['--delete', '--all-groups'], { scenario: 'empty-list' }), `No ${label} groups found\n`);
  }

  assert.match(await success('share', ['--list', '--state=stable,EMPTY', '--state-filter', 'Stable']),
    /GROUP\tSTATE\nshare-active\tStable\nshare-empty\tEmpty\n/u);
  assert.match(await success('share', ['--describe', '--group', 'share-active', '--state']), /share-active\tStable\t1/u);
  assert.match(await success('share', ['--describe', '--group', 'share-active', '--members']), /orders:0,orders:1/u);
  assert.match(await success('share', ['--describe', '--group', 'share-active', '--offsets'], { scenario: 'share-known-lag' }),
    /orders\t0\t5\t4/u);
  assert.match(await success('streams', ['--describe', '--group', 'streams-active']), /streams-active\tStable\t4\t3\t1/u);
  assert.match(await success('streams', ['--describe', '--group', 'streams-active', '--members']), /streams-active\tmember\tclient\thost\t2\t0\t0/u);
  assert.match(await success('streams', ['--reset-offsets', '--group', 'streams-empty', '--all-input-topics',
    '--by-duration', 'P1DT2H3M4.5S', '--dry-run', '--export']), /orders,0,7[\s\S]*orders,1,6/u);
  assert.match(await success('streams', ['--reset-offsets', '--group', 'streams-empty', '--input-topic', 'orders',
    '--to-earliest', '--execute', '--delete-internal-topic', 'app-store-changelog']), /Deleted internal topic app-store-changelog/u);
});

test('Streams commands order multiple members, offsets and input topics', { timeout: 180_000 }, async (t) => {
  const root = await workspace(t);
  const calls = join(root, 'calls');
  const options = { scenario: 'multi-streams', calls };
  const members = await success('streams', ['--describe', '--group', 'streams-active', '--members', '--verbose'], options);
  assert.ok(members.indexOf('\tanother\t') < members.indexOf('\tmember\t'));
  const offsets = await success('streams', ['--describe', '--group', 'streams-active', '--offsets'], options);
  assert.match(offsets, /\t0\t0\t5\t10\t5\n[\s\S]*\t1\t0\t4\t3\t0\n[\s\S]*\t1\t1\t8\t-\t-\n/u);
  const plan = await success('streams', ['--reset-offsets', '--group', 'streams-empty', '--all-input-topics',
    '--to-earliest', '--dry-run', '--export'], options);
  assert.equal(plan, 'topic,partition,offset\na-orders,0,2\na-orders,1,0\nz-orders,0,2\nz-orders,1,0\n');
  await success('streams', ['--delete-offsets', '--group', 'streams-empty', '--all-input-topics'], options);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(requests.at(-1), { method: 'deleteOffsets', request: { groupId: 'streams-empty', topics: [
    { name: 'a-orders', partitions: [0, 1] }, { name: 'z-orders', partitions: [0, 1] },
  ] } });
});

test('group commands report invalid and incomplete operations', { timeout: 180_000 }, async (t) => {
  const root = await workspace(t);
  const missing = join(root, 'missing.csv');
  const escaped = join(root, 'escaped.csv');
  const malformed = join(root, 'malformed.csv');
  const incomplete = join(root, 'incomplete.csv');
  await writeFile(escaped, 'topic,partition,offset\n"ord""ers",0,2\n');
  await writeFile(malformed, 'ord"ers,0,2\n');
  await writeFile(incomplete, 'orders,0\n');
  await checkFailures([
    ['streams', ['--delete', '--group', 'unknown'], /not a Streams group/u],
    ['streams', ['--delete', '--group', 'streams-active'], /must be EMPTY/u],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--from-file', missing, '--dry-run'], /ENOENT|no such file/iu],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--from-file', escaped, '--dry-run'], /ord"ers is not a source topic/u],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--from-file', malformed, '--dry-run'], /quote fields that contain quotes/u],
    ['streams', ['--reset-offsets', '--group', 'streams-empty', '--all-input-topics', '--shift-by=9223372036854775808', '--dry-run'], /INT64 range/u],
    ['streams', ['--delete-offsets', '--group', 'streams-empty', '--all-input-topics', '--input-topic', 'orders'], /Choose either/u],
    ['share', ['--delete', '--group', 'share-active'], /must be EMPTY/u],
    ['share', ['--delete', '--group', 'unknown'], /not a share group/u],
    ['share', ['--delete', '--group', 'share-empty'], /Unable to delete share group/u, 'delete-share-group-error'],
    ['share', ['--delete-offsets', '--group', 'unknown', '--topic', 'orders'], /not a share group/u],
    ['share', ['--delete-offsets', '--group', 'share-active', '--topic', 'orders'], /must be EMPTY/u],
    ['share', ['--delete-offsets', '--group', 'share-empty', '--group', 'other', '--topic', 'orders'],
      /--delete-offsets requires exactly one --group/u],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--group', 'other', '--topic', 'orders', '--to-latest', '--dry-run'],
      /--reset-offsets requires exactly one --group/u],
    ['share', ['--delete-offsets', '--group', 'share-empty', '--topic', 'orders'],
      /Unable to delete offsets for share group share-empty/u, 'share-delete-error'],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--from-file', missing, '--dry-run'], /could not be read/u],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--from-file', incomplete, '--dry-run'], /CSV columns/u],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--topic', 'orders:0', '--to-earliest', '--dry-run'], /no partition 0/u, 'empty-bounds'],
    ['share', ['--reset-offsets', '--group', 'share-empty', '--all-topics', '--to-current', '--dry-run'], /No share-group topic partitions/u, 'share-offsets-not-found'],
  ]);
});
