import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const cli = fileURLToPath(new URL('../dist/bin/kafka-transactions.js', import.meta.url));
const fixture = new URL('./helpers/transactions-cli-fixture.mjs', import.meta.url).href;

function run(args, scenario = '', calls = '') {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, cli, '--bootstrap-server', 'localhost:9092', ...args], {
      env: { ...process.env, KAFKA_TRANSACTIONS_CLI_SCENARIO: scenario, KAFKA_TRANSACTIONS_CLI_CALLS: calls },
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
      if (signal) {reject(new Error(`Transactions stopped with ${signal}: ${stderr}`));}
      else {resolve({ code, stdout, stderr });}
    });
  });
}

test('transaction commands reject empty bootstrap addresses before connecting', async () => {
  for (const address of ['', ',', 'localhost:9092,', ',localhost:9092']) {
    const result = await run(['list', '--bootstrap-server', address]);
    assert.equal(result.code, 1, result.stderr);
    assert.match(result.stderr, /--bootstrap-server must include at least one broker address/u);
  }
});

test('hanging transaction search pages topics and checks current coordinator state', { timeout: 90_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-hanging-cli-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const calls = join(root, 'calls');
  const result = await run(['find-hanging', '--broker-id', '2'], '', calls);
  assert.equal(result.code, 0, result.stderr);
  const rows = result.stdout.trim().split('\n').slice(2).map((line) => line.trim().split(/\s+/u));
  assert.deepEqual(rows.map(([topic, partition, producerId]) => [topic, partition, producerId]), [
    ['shipments', '0', '4'], ['shipments', '0', '5'], ['shipments', '1', '6'], ['shipments', '1', '7'],
  ]);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(requests.map(({ method }) => method), ['topics', 'topics', 'producers', 'list', 'describe']);
  assert.deepEqual(requests[1].request.cursor, { topicName: 'shipments', partitionIndex: 0 });
  assert.deepEqual(requests[2].request, { brokerId: 2, topics: [
    { name: 'orders', partitionIndexes: [0] }, { name: 'shipments', partitionIndexes: [0, 1] },
  ] });
  assert.deepEqual(requests[3].request.producerIdFilters, ['1', '4', '5', '6', '7']);
});

test('transaction commands report incomplete and failed admin responses', { timeout: 90_000 }, async () => {
  for (const [scenario, args, expected] of [
    ['repeat-cursor', ['find-hanging', '--broker-id', '2'], /pagination repeated a cursor/u],
    ['topic-error', ['find-hanging', '--broker-id', '2'], /could not describe topic orders/u],
    ['partition-error', ['find-hanging', '--broker-id', '2'], /could not describe orders partition 0/u],
    ['producer-error', ['find-hanging', '--broker-id', '2'], /could not inspect orders partition 0/u],
    ['describe-error', ['find-hanging', '--broker-id', '2'], /DescribeTransactions failed/u],
    ['producer-missing', ['describe-producers', '--topic', 'orders', '--partition', '0'], /DescribeProducers response omitted/u],
    ['describe-missing', ['describe', '--transactional-id', 'missing'], /DescribeTransactions response omitted/u],
  ]) {
    const result = await run(args, scenario);
    assert.equal(result.code, 1, `${scenario}: ${result.stderr}`);
    assert.match(result.stderr, expected);
  }
});
