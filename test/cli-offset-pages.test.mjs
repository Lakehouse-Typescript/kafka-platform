import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const fixture = new URL('./helpers/offsets-cli-fixture.mjs', import.meta.url).href;
const command = fileURLToPath(new URL('../dist/bin/kafka-get-offsets.js', import.meta.url));

function run(scenario) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, command, '--bootstrap-server', 'localhost:9092',
      '--exclude-internal-topics'], { env: { ...process.env, KAFKA_OFFSETS_SCENARIO: scenario } });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    child.once('error', reject);
    child.once('close', (code, signal) => signal ? reject(new Error(`Offset command stopped with ${signal}`))
      : resolve({ code, stdout, stderr }));
  });
}

test('offsets use paged or legacy metadata and report partition errors', { timeout: 120_000 }, async () => {
  const [pages, legacy, repeat, topicError, partitionError, offsetError] = await Promise.all(
    ['pages', 'legacy', 'repeat', 'topic-error', 'partition-error', 'offset-error'].map(run),
  );
  for (const result of [pages, legacy]) {
    assert.equal(result.code, 0, result.stderr);
    assert.equal(result.stdout, 'orders:0:10\norders:1:11\n');
  }
  for (const [result, message] of [[repeat, /repeated topic cursor/u], [topicError, /Could not describe topic orders/u],
    [partitionError, /Could not describe orders partition 0/u]]) {
    assert.equal(result.code, 1);
    assert.match(result.stderr, message);
  }
  assert.equal(offsetError.code, 0, offsetError.stderr);
  assert.equal(offsetError.stdout, '');
  assert.match(offsetError.stderr, /Skip getting offsets for topic-partition orders-0/u);
});
