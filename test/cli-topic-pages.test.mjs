import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const fixture = new URL('./helpers/topic-pages-fixture.mjs', import.meta.url).href;
const command = fileURLToPath(new URL('../dist/bin/kafka-topics.js', import.meta.url));

function run(scenario, args) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, command, '--bootstrap-server', 'localhost:9092',
      ...args], { env: { ...process.env, KAFKA_TOPIC_PAGE_SCENARIO: scenario } });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    child.once('error', reject);
    child.once('close', (code, signal) => signal
      ? reject(new Error(`Topic command stopped with ${signal}: ${stderr}`)) : resolve({ code, stdout, stderr }));
  });
}

const describe = (scenario) => run(scenario, ['--describe', '--topic', 'orders']);

test('topic descriptions merge consistent pages and report conflicting cursors or metadata', { timeout: 120_000 }, async () => {
  const results = await Promise.all(['merge', 'repeat', 'identity', 'conflict'].map(describe));
  const [merged, repeated, identity, conflict] = results;
  assert.equal(merged.code, 0, merged.stderr);
  assert.match(merged.stdout, /PartitionCount: 2.*retention\.ms=60000/u);
  assert.equal((merged.stdout.match(/Partition: 0/gu) ?? []).length, 1);
  assert.match(merged.stdout, /Partition: 1/u);
  for (const [result, message] of [[repeated, /repeated topic cursor/u],
    [identity, /inconsistent metadata for orders/u], [conflict, /conflicting metadata for orders partition 0/u]]) {
    assert.equal(result.code, 1);
    assert.match(result.stderr, message);
  }
});

test('topic commands report missing metadata and filter internal topics', { timeout: 120_000 }, async () => {
  const [listed, missing, partitions, config, internal] = await Promise.all([
    run('list-errors', ['--list', '--exclude-internal']),
    describe('missing-topic'),
    describe('partition-errors'),
    describe('missing-config'),
    run('internal', ['--describe', '--exclude-internal']),
  ]);
  assert.equal(listed.code, 1);
  assert.equal(listed.stdout, 'orders\n');
  assert.match(listed.stderr, /Unable to list topic <unknown>/u);
  assert.equal(missing.code, 1);
  assert.match(missing.stderr, /Topic orders was not returned by the broker/u);
  assert.equal(partitions.code, 1);
  assert.match(partitions.stdout, /Partition: 0.*Leader: none/u);
  assert.doesNotMatch(partitions.stdout, /Partition: 1/u);
  assert.match(partitions.stderr, /Unable to describe orders partition 1/u);
  assert.equal(config.code, 1);
  assert.match(config.stderr, /Unable to describe configs for topic orders/u);
  assert.equal(internal.code, 0, internal.stderr);
  assert.match(internal.stdout, /Topic: orders/u);
  assert.doesNotMatch(internal.stdout, /__internal/u);
});
