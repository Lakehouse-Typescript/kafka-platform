import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const fixture = new URL('./helpers/share-tools-cli-fixture.mjs', import.meta.url).href;
const connection = ['--bootstrap-server', 'localhost:9092', '--topic', 'orders'];
const verified = [...connection, '--group-id', 'workers'];

function run(command, args, { scenario = '', calls = '', interrupt = false, signal = 'SIGTERM' } = {}) {
  const path = fileURLToPath(new URL(`../dist/bin/${command}.js`, import.meta.url));
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, path, ...args], {
      env: { ...process.env, KAFKA_SHARE_TOOLS_SCENARIO: scenario, KAFKA_SHARE_TOOLS_CALLS: calls },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    let signalled = false;
    child.stdout.setEncoding('utf8').on('data', (chunk) => {
      stdout += chunk;
      if (interrupt && !signalled && stdout.includes('startup_complete')) {
        signalled = true;
        child.kill(signal);
      }
    });
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    const timeout = setTimeout(() => child.kill('SIGKILL'), 30_000);
    child.once('error', (error) => {clearTimeout(timeout); reject(error);});
    child.once('close', (code, signal) => {
      clearTimeout(timeout);
      if (signal) {reject(new Error(`${command} stopped with ${signal}: ${stderr}`));}
      else {resolve({ code, stdout, stderr });}
    });
  });
}

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'share-tools-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

function events(output) {
  return output.trim().split('\n').filter(Boolean).map(JSON.parse);
}

async function checkCases(cases) {
  let next = 0;
  async function worker() {
    while (next < cases.length) {
      const [command, args, scenario, code, output] = cases[next++];
      const result = await run(command, args, { scenario });
      assert.equal(result.code, code, `${command} ${args.join(' ')}: ${result.stderr}`);
      assert.match(result.stdout + result.stderr, output, args.join(' '));
    }
  }
  await Promise.all(Array.from({ length: 4 }, worker));
}

test('console share consumer formats, acknowledges and rejects records', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const calls = join(root, 'calls');
  const result = await run('kafka-console-share-consumer', [...connection, '--group', 'workers', '--max-messages', '2',
    '--release', '--formatter', 'LoggingMessageFormatter', '--formatter-property', 'print.key=true',
    '--consumer-property', 'share.acquire.mode=record_limit'], { calls });
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /a\tone/u);
  assert.match(result.stderr, /Processed a total of 2 messages/u);
  const requests = events(await readFile(calls, 'utf8'));
  assert.equal(requests[0].request.shareAcquireMode, 'record_limit');
  assert.deepEqual(requests.filter(({ method }) => method === 'acknowledge').map(({ request }) => request.type),
    ['release', 'release']);
  assert.deepEqual(requests.slice(-3).map(({ method }) => method), ['commit-sync', 'close', 'disconnect']);

  const errors = join(root, 'errors');
  const rejected = await run('kafka-console-share-consumer', [...connection, '--max-messages', '3',
    '--value-deserializer', 'IntegerDeserializer', '--reject-message-on-error'], { calls: errors });
  assert.equal(rejected.code, 0, rejected.stderr);
  assert.match(rejected.stderr, /Rejecting Kafka share record orders-1@2/u);
  assert.deepEqual(events(await readFile(errors, 'utf8')).filter(({ method }) => method === 'acknowledge')
    .map(({ request }) => request.type), ['reject', 'reject', 'accept']);
  await checkCases([
    ['kafka-console-share-consumer', ['--help'], '', 0, /Usage: kafka-console-share-consumer/u],
    ['kafka-console-share-consumer', [...connection, '--timeout-ms', '0'], '', 0, /Processed a total of 0/u],
    ['kafka-console-share-consumer', [...connection, '--max-messages', '1', '--value-deserializer', 'IntegerDeserializer'], '', 1,
      /IntegerDeserializer requires/u],
    ['kafka-console-share-consumer', [...connection, '--max-messages', '1'], 'close-error', 1, /close failed/u],
  ]);
});

test('console share consumer supports silent rejection and validates configured group IDs', async (t) => {
  const root = await workspace(t);
  const calls = join(root, 'calls');
  const result = await run('kafka-console-share-consumer', [...connection, '--max-messages', '1',
    '--reject', '--formatter', 'NoOpMessageFormatter', '--key-deserializer', 'StringDeserializer'], { calls });
  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stdout, '');
  assert.match(result.stderr, /Processed a total of 1 messages/u);
  assert.deepEqual(events(await readFile(calls, 'utf8')).filter(({ method }) => method === 'acknowledge')
    .map(({ request }) => request.type), ['reject']);
  const empty = await run('kafka-console-share-consumer', [...connection, '--consumer-property', 'group.id=']);
  assert.equal(empty.code, 1);
  assert.match(empty.stderr, /group.id must not be empty/u);
});

test('share performance reports legacy configuration and stops after a poll failure', async (t) => {
  const root = await workspace(t);
  const config = join(root, 'consumer.properties');
  const calls = join(root, 'calls');
  await writeFile(config, 'fetch.max.wait.ms=50\n');
  const result = await run('kafka-share-consumer-perf-test', [
    '--bootstrap-server', 'localhost:9092', '--topic', 'orders', '--num-records', '5',
    '--consumer.config', config, '--hide-header',
  ], { scenario: 'poll-error', calls });
  assert.equal(result.code, 1);
  assert.match(result.stdout, /Use --command-config/u);
  assert.match(result.stderr, /poll failed/u);
  assert.deepEqual(events(await readFile(calls, 'utf8')).slice(-2).map(({ method }) => method), ['close', 'disconnect']);
});

test('console share consumer closes its client after an interrupt', { skip: process.platform === 'win32' }, async (t) => {
  const root = await workspace(t);
  const calls = join(root, 'calls');
  const result = await run('kafka-console-share-consumer', connection, {
    scenario: 'interrupt-console', calls, interrupt: true, signal: 'SIGINT',
  });
  assert.equal(result.code, 130, result.stderr);
  assert.match(result.stderr, /Processed a total of 0 messages/u);
  assert.deepEqual(events(await readFile(calls, 'utf8')).slice(-2).map(({ method }) => method), ['close', 'disconnect']);
});

test('verifiable share consumer reports acknowledgements, renewals and shutdown', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const calls = join(root, 'calls');
  const result = await run('kafka-verifiable-share-consumer', [...verified, '--max-messages', '3', '--verbose',
    '--acknowledgement-mode', 'async', '--ack-pattern', 'accept,release,reject', '--offset-reset-strategy', 'earliest'], { calls });
  assert.equal(result.code, 0, result.stderr);
  const output = events(result.stdout);
  assert.deepEqual(output.filter(({ name }) => name === 'records_consumed')[0].partitions, [
    { topic: 'orders', partition: 0, count: 1, offsets: [0] },
    { topic: 'orders', partition: 1, count: 2, offsets: [1, 2] },
  ]);
  assert.equal(output.filter(({ name }) => name === 'record_data').length, 3);
  assert.ok(output.some(({ name }) => name === 'offset_reset_strategy_set'));
  assert.equal(output.find(({ name }) => name === 'offsets_acknowledged').success, true);
  assert.deepEqual(output.slice(-2).map(({ name }) => name), ['shutdown_requested', 'shutdown_complete']);
  const requests = events(await readFile(calls, 'utf8'));
  assert.equal(requests[0].request.acknowledgementMode, 'explicit');
  assert.ok(requests.some(({ method }) => method === 'commit-async'));

  const renewedCalls = join(root, 'renewed');
  const renewed = await run('kafka-verifiable-share-consumer', [...verified, '--max-messages', '2',
    '--acknowledgement-mode', 'sync', '--ack-pattern', 'renew,accept'], { scenario: 'renew', calls: renewedCalls });
  assert.equal(renewed.code, 0, renewed.stderr);
  assert.deepEqual(events(await readFile(renewedCalls, 'utf8')).filter(({ method }) => method === 'acknowledge')
    .map(({ request }) => request.type), ['renew', 'accept']);

  const auto = await run('kafka-verifiable-share-consumer', [...verified, '--max-messages', '3']);
  assert.equal(auto.code, 0, auto.stderr);
  assert.ok(events(auto.stdout).some(({ name, success }) => name === 'offsets_acknowledged' && success));
  const ascending = await run('kafka-verifiable-share-consumer', [...verified, '--max-messages', '3'],
    { scenario: 'ascending' });
  assert.equal(ascending.code, 0, ascending.stderr);
  assert.deepEqual(events(ascending.stdout).find(({ name }) => name === 'records_consumed').partitions,
    output.find(({ name }) => name === 'records_consumed').partitions);
  const interrupted = await run('kafka-verifiable-share-consumer', verified, { scenario: 'wait', interrupt: true });
  assert.equal(interrupted.code, 143, interrupted.stderr);
  assert.deepEqual(events(interrupted.stdout).slice(-2).map(({ name }) => name), ['shutdown_requested', 'shutdown_complete']);
});

test('share tools validate options and report commit, configuration and shutdown failures', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const config = join(root, 'client.properties');
  await writeFile(config, 'share.acknowledgement.mode=invalid\n');
  const badAcquire = join(root, 'acquire.properties');
  await writeFile(badAcquire, 'share.acquire.mode=invalid\n');
  const consoleTool = 'kafka-console-share-consumer';
  const verifyTool = 'kafka-verifiable-share-consumer';
  await checkCases([
    [consoleTool, [], '', 1, /bootstrap-server is required/u],
    [consoleTool, [...connection, '--reject', '--release'], '', 1, /Choose either --reject or --release/u],
    [consoleTool, [...connection, '--group', 'a', '--command-property', 'group.id=b'], '', 1, /must use the same/u],
    [consoleTool, [...connection, '--command-property', 'share.acquire.mode=invalid'], '', 1, /share.acquire.mode must/u],
    [consoleTool, [...connection, '--command-config', config, '--consumer-config', config], '', 1, /Choose either --command-config/u],
    [verifyTool, ['--help'], '', 0, /Usage: kafka-verifiable-share-consumer/u],
    [verifyTool, ['--version'], '', 0, /Kafka Platform/u],
    [verifyTool, connection, '', 1, /are required/u],
    [verifyTool, [...verified, '--acknowledgement-mode', 'other'], '', 1, /must be auto, async, or sync/u],
    [verifyTool, [...verified, '--ack-pattern', 'accept'], '', 1, /requires --acknowledgement-mode/u],
    [verifyTool, [...verified, '--acknowledgement-mode', 'sync', '--ack-pattern', 'renew'], '', 1, /non-renew acknowledgement/u],
    [verifyTool, [...verified, '--ack-pattern', 'bad'], '', 1, /entries must be/u],
    [verifyTool, [...verified, '--offset-reset-strategy', 'bad'], '', 1, /must be earliest or latest/u],
    [verifyTool, [...verified, '--command-config', config], '', 1, /share.acknowledgement.mode must/u],
    [verifyTool, [...verified, '--command-config', badAcquire], '', 1, /share.acquire.mode must/u],
    [verifyTool, [...verified, '--offset-reset-strategy', 'latest'], 'config-missing', 1, /did not return a share group/u],
    [verifyTool, [...verified, '--offset-reset-strategy', 'latest'], 'config-error', 1, /share group offset reset strategy/u],
    [verifyTool, [...verified, '--max-messages', '3'], 'poll-error', 1, /poll failed/u],
    [verifyTool, [...verified, '--max-messages', '0'], 'close-error', 1, /close failed/u],
    [verifyTool, [...verified, '--max-messages', '0'], 'disconnect-error', 1, /disconnect failed/u],
  ]);
  const retry = await run(verifyTool, [...verified, '--max-messages', '3', '--acknowledgement-mode', 'sync'],
    { scenario: 'commit-error' });
  assert.equal(retry.code, 0, retry.stderr);
  assert.ok(events(retry.stdout).some(({ name, success, error }) => name === 'offsets_acknowledged' && !success && error === 'commit failed'));
  assert.ok(events(retry.stdout).some(({ name, success }) => name === 'offsets_acknowledged' && success));
});
