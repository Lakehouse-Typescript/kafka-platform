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
