import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const cli = fileURLToPath(new URL('../dist/bin/kafka-features.js', import.meta.url));
const fixture = new URL('./helpers/features-cli-fixture.mjs', import.meta.url).href;

function run(scenario, ...args) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, cli, ...args], {
      env: { ...process.env, KAFKA_FEATURES_SCENARIO: scenario }, stdio: ['ignore', 'pipe', 'pipe'],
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

test('Feature CLI describes controllers and selected nodes', async () => {
  const help = await run('', '--help');
  assert.equal(help.code, 0);
  assert.match(help.stdout, /Usage: kafka-features/u);
  const described = await run('controller', 'describe', '--bootstrap-controller', 'localhost:9092', '--node-id', '2');
  assert.equal(described.code, 0, described.stderr);
  assert.match(described.stdout, /metadata\.version[\s\S]*UNKNOWN 32767/u);
  assert.match(described.stdout, /share\.version[\s\S]*FinalizedVersionLevel: 1/u);
  const missing = await run('controller', 'describe', '--bootstrap-controller', 'localhost:9092', '--node-id', '9');
  assert.equal(missing.code, 1);
  assert.match(missing.stderr, /no controller with node ID 9/u);
});

test('Feature CLI reports release updates and partial failures', async () => {
  const connection = ['--bootstrap-server', 'localhost:9092'];
  const release = await run('release', 'upgrade', ...connection, '--release-version', '4.4', '--dry-run');
  assert.equal(release.code, 0, release.stderr);
  assert.match(release.stdout, /metadata\.version can be upgraded to 33/u);
  const unsafe = await run('unsafe', 'downgrade', ...connection, '--feature', 'share.version=1', '--unsafe');
  assert.equal(unsafe.code, 0, unsafe.stderr);
  assert.match(unsafe.stdout, /share\.version was downgraded to 1/u);
  const partial = await run('partial', 'disable', ...connection, '--feature', 'good', '--feature', 'bad');
  assert.equal(partial.code, 1);
  assert.match(partial.stdout, /good was disabled/u);
  assert.match(partial.stderr, /Could not disable bad\. Kafka error 9999/u);
  const metadata = await run('', 'upgrade', ...connection, '--metadata', '4.4', '--dry-run');
  assert.equal(metadata.code, 0, metadata.stderr);
  assert.match(metadata.stdout, /deprecated[\s\S]*metadata\.version can be upgraded/u);
});

test('Feature CLI rejects conflicting connection and update options', async () => {
  for (const [args, message] of [
    [[], /Usage: kafka-features/u],
    [['disable', '--release-version', '4.4'], /not supported by disable|without release version/u],
    [['upgrade', '--release-version', '4.4', '--metadata', '4.4'], /cannot be combined/u],
    [['upgrade', '--feature', 'a=01'], /invalid INT16/u],
    [['describe', '--bootstrap-server', 'localhost:9092', '--bootstrap-controller', 'localhost:9093'], /exactly one/u],
    [['describe', '--bootstrap-server', 'localhost:9092,'], /empty address/u],
    [['describe', '--bootstrap-server', 'localhost:9092', '--node-id', '2147483648'], /INT32/u],
  ]) {
    const result = await run('', ...args);
    assert.equal(result.code, 1, args.join(' '));
    assert.match(result.stderr, message);
  }
});
