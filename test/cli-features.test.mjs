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

test('Feature CLI maps releases and explains feature dependencies', async () => {
  const mapping = await run('', 'version-mapping', '--release-version', '3.8');
  assert.equal(mapping.code, 0, mapping.stderr);
  assert.match(mapping.stdout, /metadata\.version=20 \(3\.8-IV0\)/u);
  assert.match(mapping.stdout, /transaction\.version=0/u);
  const latest = await run('', 'version-mapping');
  assert.equal(latest.code, 0, latest.stderr);
  assert.match(latest.stdout, /metadata\.version=33 \(4\.4-IV2\)/u);
  const dependencies = await run('', 'feature-dependencies', '--feature', 'eligible.leader.replicas.version=1',
    '--feature', 'metadata.version=33', '--feature', 'streams.version=1');
  assert.equal(dependencies.code, 0, dependencies.stderr);
  assert.match(dependencies.stdout, /eligible\.leader\.replicas\.version=1 requires:\n\s+metadata\.version=23/u);
  assert.match(dependencies.stdout, /metadata\.version=33 \(4\.4-IV2\) has no dependencies/u);
  assert.match(dependencies.stdout, /streams\.version=1 has no dependencies/u);
});

test('Release upgrades omit features that were not enabled in that release', async () => {
  const connection = ['--bootstrap-server', 'localhost:9092', '--release-version', '3.8', '--dry-run'];
  const upgrade = await run('release', 'upgrade', ...connection);
  assert.equal(upgrade.code, 0, upgrade.stderr);
  assert.match(upgrade.stdout, /metadata\.version can be upgraded to 20/u);
  assert.doesNotMatch(upgrade.stdout, /transaction\.version|share\.version/u);
  const downgrade = await run('release', 'downgrade', ...connection);
  assert.equal(downgrade.code, 0, downgrade.stderr);
  assert.match(downgrade.stdout, /transaction\.version/u);
  assert.match(downgrade.stdout, /share\.version/u);
});

test('Feature CLI rejects conflicting connection and update options', async () => {
  for (const [args, message] of [
    [[], /Usage: kafka-features/u],
    [['disable', '--release-version', '4.4'], /not supported by disable|without release version/u],
    [['disable', '--metadata', '4.4'], /--metadata is not supported by disable/u],
    [['disable', '--feature', 'share.version', '--feature', 'share.version'], /specified more than once/u],
    [['upgrade', '--release-version', '4.4', '--metadata', '4.4'], /cannot be combined/u],
    [['upgrade', '--feature', 'a=01'], /invalid INT16/u],
    [['feature-dependencies'], /requires at least one --feature/u],
    [['feature-dependencies', '--feature', 'missing'], /must use feature=level/u],
    [['feature-dependencies', '--feature', 'share.version=32768'], /invalid INT16/u],
    [['feature-dependencies', '--feature', 'unknown=1'], /Unknown feature/u],
    [['version-mapping', '--release-version', 'unknown'], /Unsupported Kafka 4\.4 release/u],
    [['upgrade', '--feature', 'invalid name=1'], /Invalid Kafka feature name/u],
    [['upgrade', '--feature', 'share.version=1', '--feature', 'share.version=2'], /specified more than once/u],
    [['describe', '--bootstrap-server', 'localhost:9092', '--bootstrap-controller', 'localhost:9093'], /exactly one/u],
    [['describe', '--bootstrap-server', 'localhost:9092,'], /empty address/u],
    [['describe', '--bootstrap-server', 'localhost:9092', '--node-id', '2147483648'], /INT32/u],
  ]) {
    const result = await run('', ...args);
    assert.equal(result.code, 1, args.join(' '));
    assert.match(result.stderr, message);
  }
});
