import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const cli = fileURLToPath(new URL('../dist/bin/kafka-groups.js', import.meta.url));
const fixture = new URL('./helpers/groups-cli-fixture.mjs', import.meta.url).href;

function run(args, failure = '') {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, cli, ...args], {
      env: { ...process.env, KAFKA_GROUPS_CLI_FAILURE: failure }, stdio: ['ignore', 'pipe', 'pipe'],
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

test('groups CLI validates actions and filters', async () => {
  assert.match((await run([])).stdout, /Usage: kafka-groups/u);
  assert.match((await run(['--version'])).stdout, /Kafka Platform/u);
  for (const [args, message] of [
    [['extra'], /accepts the --list action/u],
    [['--consumer'], /requires exactly one action/u],
    [['--list', '--group-type', 'invalid'], /group-type must be/u],
    [['--list', '--consumer', '--share'], /Choose one/u],
    [['--list', '--streams', '--protocol', 'streams'], /used on their own/u],
    [['--list'], /requires at least one/u],
    [['--list', '--bootstrap-server', 'host:9092,'], /requires at least one/u],
  ]) {
    const result = await run(args);
    assert.equal(result.code, 1);
    assert.match(result.stderr, message);
  }
});

test('groups CLI lists and filters group types and reports request failures', async () => {
  const base = ['--bootstrap-server', 'localhost:9092,localhost:9092', '--list'];
  const cases = [
    [[], ['classic-group', 'consumer-group', 'share-group', 'streams-group', 'unknown-group']],
    [['--consumer'], ['classic-group', 'consumer-group']],
    [['--share'], ['share-group']],
    [['--streams'], ['streams-group']],
    [['--group-type', 'CLASSIC', '--protocol', 'consumer'], ['classic-group']],
    [['--protocol', 'custom'], ['unknown-group']],
  ];
  for (const [args, expected] of cases) {
    const result = await run([...base, ...args]);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /GROUP\s+TYPE\s+PROTOCOL/u);
    assert.deepEqual(result.stdout.match(/\S+-group/gu) ?? [], expected);
  }
  for (const [failure, message] of [['broker', /COORDINATOR_NOT_AVAILABLE/u], ['connection', /Connection closed/u]]) {
    const result = await run(base, failure);
    assert.equal(result.code, 1);
    assert.match(result.stderr, message);
  }
});
