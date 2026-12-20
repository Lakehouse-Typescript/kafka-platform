import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const cli = fileURLToPath(new URL('../dist/bin/kafka-verifiable-producer.js', import.meta.url));
const fixture = new URL('./helpers/verifiable-producer-fixture.mjs', import.meta.url).href;
const base = ['--bootstrap-server', 'localhost:9092', '--topic', 'orders', '--max-messages', '2'];

function run(args, scenario, calls) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, cli, ...base, ...args], {
      env: { ...process.env, KAFKA_VERIFIABLE_SCENARIO: scenario, KAFKA_VERIFIABLE_CALLS: calls },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    child.once('error', reject);
    child.once('close', (code, signal) => signal
      ? reject(new Error(`Producer stopped with ${signal}: ${stderr}`)) : resolve({ code, stdout, stderr }));
  });
}

test('verifiable producer commits or aborts each transaction after delivery', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-verifiable-transactions-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const [scenario, duration, expected] of [
    ['slow', '1', ['connect', 'init', 'begin', 'send', 'commit', 'begin', 'send', 'commit', 'disconnect']],
    ['send-failure', '3000', ['connect', 'init', 'begin', 'send', 'abort', 'begin', 'send', 'abort', 'disconnect']],
  ]) {
    const calls = join(root, scenario);
    const result = await run(['--transactional-id', 'orders-txn', '--transaction-duration-ms', duration], scenario, calls);
    assert.equal(result.code, 0, result.stderr);
    const events = result.stdout.trim().split('\n').map(JSON.parse);
    const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
    assert.deepEqual(requests.map(({ method }) => method), expected);
    assert.equal(events.filter(({ name }) => name === 'producer_send_error').length, scenario === 'send-failure' ? 2 : 0);
    assert.equal(events.at(-1).acked, scenario === 'send-failure' ? 0 : 2);
  }
  const calls = join(root, 'commit-failure');
  const failed = await run(['--transactional-id', 'orders-txn', '--transaction-duration-ms', '59000'], 'commit-failure', calls);
  assert.equal(failed.code, 1);
  assert.match(failed.stderr, /commit failed/u);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(requests.map(({ method }) => method),
    ['connect', 'init', 'begin', 'send', 'send', 'commit', 'abort', 'disconnect']);
});

test('verifiable producer supports paced sends with reduced acknowledgements', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-verifiable-acks-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const acks of ['0', '1']) {
    const calls = join(root, acks);
    const result = await run(['--acks', acks, '--throughput', '40'], '', calls);
    assert.equal(result.code, 0, result.stderr);
    const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
    assert.deepEqual(requests.map(({ method }) => method), ['send', 'send', 'disconnect']);
    assert.deepEqual(requests.slice(0, 2).map(({ value }) => value.acks), [Number(acks), Number(acks)]);
    const events = result.stdout.trim().split('\n').map(JSON.parse);
    assert.equal(events.at(-1).target_throughput, 40);
    assert.equal(events.at(-1).acked, 2);
  }
});

test('verifiable producer validates transaction and acknowledgement settings', async () => {
  for (const [args, message] of [
    [['--transactional-id', ' '], /transactional-id must not be empty/u],
    [['--transactional-id', 'orders-txn', '--acks', '1'], /Transactional production requires/u],
    [['--transaction-duration-ms', '60000'], /less than transaction.timeout.ms/u],
    [['--bootstrap-server', ', ,'], /one or more broker addresses/u],
  ]) {
    const result = await run(args, '', '');
    assert.equal(result.code, 1);
    assert.match(result.stderr, message);
  }
});

test('verifiable producer validates acknowledgements from the command config', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'verifiable-acks-config-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'producer.properties');
  await writeFile(config, 'acks=invalid\n');
  const result = await run(['--command-config', config], '', '');
  assert.equal(result.code, 1);
  assert.match(result.stderr, /acks must be 0, 1, or all/u);
  for (const [properties, message] of [
    ['transactional.id=\n', /transactional.id must not be empty/u],
    ['enable.idempotence=true\nacks=1\n', /requires enable.idempotence=false/u],
  ]) {
    await writeFile(config, properties);
    const invalid = await run(['--command-config', config], '', '');
    assert.equal(invalid.code, 1, invalid.stderr);
    assert.match(invalid.stderr, message);
  }
});

test('verifiable producer reports the legacy configuration alias', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'verifiable-legacy-config-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'producer.properties');
  await writeFile(config, 'acks=all\n');
  const result = await run(['--producer.config', config], '', '');
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stderr, /--producer.config is deprecated/u);
  assert.equal(result.stdout.trim().split('\n').map(JSON.parse).at(-1).acked, 2);
});
