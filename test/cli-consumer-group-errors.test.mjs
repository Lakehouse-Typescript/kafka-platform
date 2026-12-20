import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const cli = fileURLToPath(new URL('../dist/bin/kafka-consumer-groups.js', import.meta.url));
const fixture = new URL('./helpers/consumer-groups-cli-fixture.mjs', import.meta.url).href;

function run(scenario, ...args) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, cli, '--bootstrap-server', 'localhost:9092', ...args], {
      env: { ...process.env, KAFKA_GROUP_CLI_SCENARIO: scenario },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => { stdout += chunk; });
    child.stderr.setEncoding('utf8').on('data', (chunk) => { stderr += chunk; });
    child.once('error', reject);
    child.once('close', (code, signal) => {
      if (signal) { reject(new Error(`Command stopped with ${signal}: ${stderr}`)); }
      else { resolve({ code, stdout, stderr }); }
    });
  });
}

test('group commands validate incompatible options before contacting a broker', { timeout: 90_000 }, async () => {
  const reset = ['--reset-offsets', '--group', 'group'];
  const cases = [
    [['--list', '--describe'], /Choose exactly one/u],
    [['--describe', '--group', 'group', '--group', 'group'], /non-empty and unique/u],
    [['--list', '--group', 'group'], /--list accepts only/u],
    [['--list', '--type', 'other'], /--type must be/u],
    [['--describe'], /requires one or more/u],
    [['--describe', '--group', 'group', '--topic', 'orders'], /does not accept offset-reset/u],
    [['--describe', '--group', 'group', '--state', '--members'], /mutually exclusive/u],
    [['--delete'], /requires at least one/u],
    [['--delete', '--group', 'group', '--topic', 'orders'], /--delete accepts only/u],
    [['--delete', '--group', 'group', '--type', 'classic'], /available with --list/u],
    [['--delete-offsets', '--group', 'a', '--group', 'b'], /requires exactly one/u],
    [['--delete-offsets', '--group', 'group'], /one or more --topic/u],
    [[...reset, '--to-current'], /requires exactly one of/u],
    [[...reset, '--topic', 'orders', '--all-topics', '--to-current'], /requires exactly one of/u],
    [[...reset, '--topic', 'orders', '--from-file', 'offsets.csv'], /supplies its own/u],
    [[...reset, '--all-topics', '--to-current', '--dry-run', '--execute'], /cannot be combined/u],
    [[...reset, '--all-topics', '--to-current', '--export', '--execute'], /preview mode/u],
    [[...reset, '--all-topics', '--to-current', '--all-groups'], /accepts one consumer group/u],
    [[...reset, '--topic', 'orders:bad', '--to-current'], /Invalid --topic value/u],
    [[...reset, '--all-topics', '--shift-by', 'bad'], /--shift-by must be an integer/u],
    [[...reset, '--all-topics', '--shift-by', '9223372036854775808'], /--shift-by must be between/u],
    [[...reset, '--all-topics', '--to-datetime', 'invalid'], /valid date and time/u],
    [[...reset, '--all-topics', '--by-duration', 'invalid'], /ISO-8601 duration/u],
    [[...reset, '--all-topics', '--by-duration', 'PT0S'], /positive, safe ISO-8601/u],
  ];
  for (let index = 0; index < cases.length; index += 4) {
    await Promise.all(cases.slice(index, index + 4).map(async ([args, message]) => {
      const result = await run('empty', ...args);
      assert.equal(result.code, 1, args.join(' '));
      assert.match(result.stderr, message, args.join(' '));
    }));
  }
});

test('group commands validate topic selections and offset ranges before connecting', { timeout: 90_000 }, async () => {
  const reset = ['--reset-offsets', '--group', 'group'];
  const cases = [
    [[...reset, '--topic', '', '--to-current'], /topic values must include a topic name/u],
    [[...reset, '--topic', 'orders', '--topic', 'orders', '--to-current'], /--topic repeats orders/u],
    [[...reset, '--topic', 'orders:0', '--topic', 'orders:0', '--to-current'], /--topic repeats orders:0/u],
    [[...reset, '--topic', 'orders:2147483648', '--to-current'], /--topic partition must be between/u],
    [[...reset, '--all-topics', '--to-offset', 'invalid'], /--to-offset must be an integer/u],
    [[...reset, '--all-topics', '--to-offset=-1'], /--to-offset must be between/u],
    [[...reset, '--all-topics', '--to-offset', '9223372036854775808'], /--to-offset must be between/u],
    [[...reset, '--all-topics', '--by-duration', 'P9999999D'], /invalid timestamp/u],
    [[...reset, '--all-topics', '--to-datetime', '1969-12-31T00:00:00Z'], /valid date and time/u],
    [['--list', '--bootstrap-server', ''], /requires --bootstrap-server/u],
    [['--list', 'unexpected'], /does not accept positional arguments/u],
  ];
  for (let index = 0; index < cases.length; index += 4) {
    await Promise.all(cases.slice(index, index + 4).map(async ([args, message]) => {
      const result = await run('empty', ...args);
      assert.equal(result.code, 1, args.join(' '));
      assert.match(result.stderr, message, args.join(' '));
    }));
  }
});

test('group descriptions report individual failures and tolerate malformed assignments', async () => {
  const empty = await run('empty', '--describe', '--all-groups');
  assert.equal(empty.code, 0, empty.stderr);
  assert.match(empty.stdout, /No consumer groups found/u);

  const result = await run('describe-errors', '--describe', '--members', '--group', 'broker',
    '--group', 'offline', '--group', 'unknown', '--group', 'missing', '--group', 'corrupt');
  assert.equal(result.code, 1);
  assert.match(result.stderr, /Unable to describe group broker: GROUP_AUTHORIZATION_FAILED: Access denied/u);
  assert.match(result.stderr, /Unable to describe group offline: Connection closed/u);
  assert.match(result.stderr, /Unable to describe group unknown: KAFKA_ERROR_9999: Unknown error/u);
  assert.match(result.stdout, /corrupt\s+member\s+host\s+client\s+0\s+-/u);
});

test('offset descriptions show lag and continue after individual broker errors', async () => {
  const result = await run('describe-offsets', '--describe', '--group', 'group', '--offsets');
  assert.equal(result.code, 1);
  assert.match(result.stderr, /Unable to fetch log end offsets for unavailable: TOPIC_AUTHORIZATION_FAILED/u);
  assert.match(result.stderr, /Unable to fetch orders partition 2: UNKNOWN_TOPIC_OR_PARTITION/u);
  assert.match(result.stdout, /group\s+orders\s+0\s+8\s+5\s+0\s+member\s+host\s+client/u);
  assert.match(result.stdout, /group\s+orders\s+1\s+-\s+5\s+-/u);
  assert.match(result.stdout, /group\s+unavailable\s+0\s+1\s+-\s+-/u);
  const failed = await run('fetch-throw', '--describe', '--group', 'group');
  assert.equal(failed.code, 1);
  assert.match(failed.stderr, /Unable to fetch offsets for group group: GROUP_AUTHORIZATION_FAILED/u);
  const unavailable = await run('fetch-error', '--describe', '--group', 'group', '--offsets');
  assert.equal(unavailable.code, 1);
  assert.match(unavailable.stderr, /Unable to fetch offsets for group group: COORDINATOR_NOT_AVAILABLE/u);
});

test('group and offset deletion report partial failures', async () => {
  const groups = await run('delete-groups', '--delete', '--group', 'good', '--group', 'bad');
  assert.equal(groups.code, 1);
  assert.match(groups.stdout, /Deleted group good/u);
  assert.match(groups.stderr, /Unable to delete group bad: COORDINATOR_NOT_AVAILABLE: Unavailable/u);

  const offsets = await run('delete-offsets', '--delete-offsets', '--group', 'group',
    '--topic', 'orders', '--topic', 'orders:9', '--topic', 'missing');
  assert.equal(offsets.code, 1);
  assert.match(offsets.stderr, /no committed offset for orders:9/u);
  assert.match(offsets.stderr, /no committed offsets for missing/u);
  assert.match(offsets.stderr, /Unable to delete offsets for group group: COORDINATOR_NOT_AVAILABLE/u);
  assert.match(offsets.stderr, /Unable to delete orders partition 1: UNKNOWN_TOPIC_OR_PARTITION/u);
  assert.match(offsets.stdout, /Deleted offsets for group orders:0/u);
  const absent = await run('delete-offsets', '--delete-offsets', '--group', 'group', '--topic', 'missing');
  assert.equal(absent.code, 1);
  assert.match(absent.stderr, /no committed offsets in the selected topics/u);
});

test('offset reset skips missing offsets, clamps bounds and reports failed writes', async () => {
  const skipped = await run('reset', '--reset-offsets', '--group', 'group', '--topic', 'orders:1',
    '--topic', 'orders:9', '--shift-by', '1');
  assert.equal(skipped.code, 1);
  assert.match(skipped.stderr, /Skipped orders:1; the group has no current offset/u);
  assert.match(skipped.stderr, /Unable to find orders partition 9/u);

  const low = await run('reset', '--reset-offsets', '--group', 'group', '--topic', 'orders:0', '--to-offset', '0', '--export');
  assert.equal(low.code, 0, low.stderr);
  assert.equal(low.stdout, 'orders,0,1\n');
  const high = await run('reset', '--reset-offsets', '--group', 'group', '--topic', 'orders:0', '--to-offset', '100', '--execute');
  assert.equal(high.code, 1);
  assert.match(high.stdout, /orders\s+0\s+2\s+5\s+5/u);
  assert.match(high.stderr, /Unable to reset orders partition 0: UNKNOWN_TOPIC_OR_PARTITION/u);
  for (const command of ['--reset-offsets', '--delete-offsets']) {
    const args = [command, '--group', 'group', '--topic', 'orders'];
    if (command === '--reset-offsets') { args.push('--to-earliest'); }
    const failed = await run('fetch-error', ...args);
    assert.equal(failed.code, 1);
    assert.match(failed.stderr, /Unable to fetch offsets for group group: COORDINATOR_NOT_AVAILABLE/u);
  }
});
