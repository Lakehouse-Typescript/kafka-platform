import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const fixture = new URL('./helpers/latency-cli-fixture.mjs', import.meta.url).href;
const executable = fileURLToPath(new URL('../dist/bin/kafka-e2e-latency.js', import.meta.url));
const base = ['--bootstrap-server', 'localhost:9092', '--topic', 'orders', '--num-records', '1',
  '--producer-acks', 'all', '--record-size', '4', '--record-key-size', '2', '--num-headers', '2',
  '--record-header-key-size', '3', '--record-header-size=-1'];

function run(args, { scenario = '', calls = '' } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, executable, ...args], {
      env: { ...process.env, KAFKA_LATENCY_SCENARIO: scenario, KAFKA_LATENCY_CALLS: calls },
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
      if (signal) {reject(new Error(`Latency command stopped with ${signal}: ${stderr}`));}
      else {resolve({ code, stdout, stderr });}
    });
  });
}

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'latency-cli-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

test('latency command requires a complete workload', async () => {
  for (const args of [['--topic', 'orders'], ['--bootstrap-server', 'localhost:9092', '--topic', 'orders']]) {
    const result = await run(args);
    assert.equal(result.code, 1);
    assert.match(result.stderr, /--bootstrap-server, --topic, --num-records, --producer-acks, and --record-size are required/u);
  }
});

test('latency command measures existing, newly created and transactional topics', { timeout: 90_000 }, async (t) => {
  const root = await workspace(t);
  const config = join(root, 'transaction.properties');
  await writeFile(config, 'transactional.id=latency-tx\nenable.idempotence=true\n');
  const calls = join(root, 'calls');
  const transaction = await run([...base, '--command-config', config], { calls });
  assert.equal(transaction.code, 0, transaction.stderr);
  assert.match(transaction.stdout, /Avg latency: [\d.]+ ms[\s\S]*Percentiles: 50th = \d+, 99th = \d+, 99.9th = \d+/u);
  assert.deepEqual((await readFile(calls, 'utf8')).trim().split('\n'),
    ['assign', 'seek', 'connect', 'init', 'begin', 'send', 'transaction-commit', 'poll', 'consumer-commit', 'close', 'disconnect']);

  for (const scenario of ['create-delayed', 'create-exists']) {
    const result = await run(base, { scenario });
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /Creating topic "orders"/u);
    assert.match(result.stdout, /Avg latency:/u);
  }
  const legacy = await run(['localhost:9092', 'orders', '1', '1', '4']);
  assert.equal(legacy.code, 0, legacy.stderr);
  assert.match(legacy.stdout, /Positional arguments are accepted[\s\S]*Avg latency:/u);
  const configuredLegacy = await run(['localhost:9092', 'orders', '1', 'all', '4', config]);
  assert.equal(configuredLegacy.code, 0, configuredLegacy.stderr);
  assert.match(configuredLegacy.stdout, /Positional arguments are accepted[\s\S]*Avg latency:/u);
  const optional = await run([...base.slice(0, 10), '--record-key-size', '--num-headers']);
  assert.equal(optional.code, 0, optional.stderr);
});

test('latency command reports mismatched records and cleans up after failures', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const config = join(root, 'transaction.properties');
  await writeFile(config, 'transactional.id=latency-tx\nenable.idempotence=true\n');
  const cases = [
    ['wrong-value', /value does not match/u],
    ['wrong-value-length', /value does not match/u],
    ['wrong-key', /key does not match/u],
    ['wrong-key-bytes', /key does not match/u],
    ['wrong-header-count', /different number of headers/u],
    ['wrong-header', /header 0 does not match/u],
    ['wrong-header-value', /header 0 does not match/u],
    ['extra-record', /Only one result was expected/u],
    ['poll-timeout', /poll\(\) timed out/u],
    ['create-error', /topic creation failed/u],
    ['create-timeout', /has no partitions/u],
    ['send-error', /send failed/u],
    ['close-error', /close failed/u],
    ['send-and-close-error', /send failed/u],
    ['transaction-commit-error', /commit failed/u, true],
    ['abort-error', /active transaction could not be aborted/u, true],
  ];
  let index = 0;
  async function worker() {
    while (index < cases.length) {
      const [scenario, message, transactional] = cases[index++];
      const calls = join(root, scenario);
      const result = await run(transactional ? [...base, '--command-config', config] : base, { scenario, calls });
      assert.equal(result.code, 1, `${scenario}: ${result.stderr}`);
      assert.match(result.stderr, message, scenario);
      const methods = (await readFile(calls, 'utf8')).trim().split('\n');
      assert.deepEqual(methods.slice(-2), ['close', 'disconnect'], scenario);
      if (transactional) {assert.ok(methods.includes('abort'), scenario);}
    }
  }
  await Promise.all(Array.from({ length: 3 }, worker));
});

test('latency command validates transaction and isolation settings', { timeout: 90_000 }, async (t) => {
  const root = await workspace(t);
  const configs = [
    ['transactional.id=\n', [], /transactional.id must not be blank/u],
    ['transactional.id=tx\n', ['--producer-acks', '1'], /require --producer-acks all/u],
    ['transactional.id=tx\nenable.idempotence=false\n', [], /require enable.idempotence=true/u],
    ['transactional.id=tx\nisolation.level=read_uncommitted\n', [], /require isolation.level=read_committed/u],
    ['isolation.level=invalid\n', [], /isolation.level must be/u],
    ['enable.idempotence=true\n', ['--producer-acks', '1'], /requires enable.idempotence=false/u],
    ['enable.idempotence=maybe\n', [], /must be true or false/u],
  ];
  for (const [index, [contents, args, message]] of configs.entries()) {
    const config = join(root, `config-${index}.properties`);
    await writeFile(config, contents);
    const result = await run([...base, '--command-config', config, ...args]);
    assert.equal(result.code, 1, result.stderr);
    assert.match(result.stderr, message);
  }
});
