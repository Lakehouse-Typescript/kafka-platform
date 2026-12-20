import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const cli = fileURLToPath(new URL('../dist/bin/kafka-delegation-tokens.js', import.meta.url));
const fixture = new URL('./helpers/delegation-token-cli-fixture.mjs', import.meta.url).href;

function run(config, calls, args) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, cli, '--command-config', config,
      '--bootstrap-server', 'localhost:9092', ...args], {
      env: { ...process.env, KAFKA_TOKEN_CLI_CALLS: calls }, stdio: ['ignore', 'pipe', 'pipe'],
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

test('delegation token commands format results and pass options to the client', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'token-cli-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'client.properties');
  const calls = join(root, 'calls');
  await writeFile(config, 'security.protocol=SSL\n');
  const invoke = async (args) => {
    const result = await run(config, calls, args);
    assert.equal(result.code, 0, result.stderr);
    return result.stdout;
  };
  const created = await invoke(['--create', '--max-life-time-period=-1', '--owner-principal', 'User:owner',
    '--renewer-principal', 'User:renewer']);
  assert.match(created, /Created delegation token sample-token/u);
  assert.match(created, /sample-token\tAQID\tUser:owner\tUser:requester\tUser:renewer\t1970-01-01T00:00:01.000Z/u);
  assert.match(created, /9223372036854775807/u);
  assert.match(await invoke(['--renew', '--hmac', 'AQID', '--renew-time-period', '1000']), /New expiry date: 1970-01-01T00:00:03.000Z/u);
  assert.match(await invoke(['--expire', '--hmac', 'AQID', '--expiry-time-period=-1']), /expiry updated: 1970-01-01T00:00:04.000Z/u);
  const described = await invoke(['--describe', '--owner-principal', 'User:owner']);
  assert.match(described, /Total number of tokens: 2/u);
  assert.match(described, /other-token\tAQID\tUser:owner\t\t\t/u);
  await invoke(['--describe']);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(requests, [
    { action: 'create', request: { ownerPrincipalType: 'User', ownerPrincipalName: 'owner',
      renewers: [{ principalType: 'User', principalName: 'renewer' }], maxLifetimeMs: '-1' } },
    { action: 'renew', request: { hmac: [1, 2, 3], renewPeriodMs: '1000' } },
    { action: 'expire', request: { hmac: [1, 2, 3], expiryTimePeriodMs: '-1' } },
    { action: 'describe', request: { owners: [{ principalType: 'User', principalName: 'owner' }] } },
    { action: 'describe', request: { owners: null } },
  ]);
});

test('delegation token options reject invalid combinations before reaching the client', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'token-cli-options-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'client.properties');
  const calls = join(root, 'calls');
  await writeFile(config, 'security.protocol=SSL\n');
  for (const [args, error] of [
    [['--create', '--max-life-time-period=1', '--owner-principal', 'User:a', '--owner-principal', 'User:b'], /at most one/u],
    [['--create', '--max-life-time-period=1', '--renewer-principal', 'invalid'], /PrincipalType:name/u],
    [['--create', '--max-life-time-period=-2'], /non-negative signed INT64/u],
    [['--renew', '--hmac', '!', '--renew-time-period=1'], /valid Base64/u],
    [['--expire', '--hmac', 'AQID', '--expiry-time-period=bad'], /integer number/u],
    [['--describe', '--renewal-time-period=1'], /Unknown option/u],
    [['--describe', '--renewer-principal', 'User:a'], /accepts --owner-principal only/u],
  ]) {
    const result = await run(config, calls, args);
    assert.equal(result.code, 1, args.join(' '));
    assert.match(result.stderr, error, args.join(' '));
  }
  await assert.rejects(readFile(calls), { code: 'ENOENT' });
});
