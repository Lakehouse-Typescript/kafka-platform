import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const fixture = new URL('./helpers/cluster-cli-fixture.mjs', import.meta.url).href;
const command = fileURLToPath(new URL('../dist/bin/kafka-cluster.js', import.meta.url));

async function run(operation, outcome) {
  const child = spawn(process.execPath, ['--import', fixture, command, operation,
    '--bootstrap-server', 'localhost:9092', '--id', '3'], {
    env: { ...process.env, KAFKA_CLUSTER_RESULT: outcome }, stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stdout = '';
  let stderr = '';
  child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
  child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
  const [code, signal] = await once(child, 'close');
  assert.equal(signal, null);
  return { code, stdout, stderr };
}

test('cluster unregistration reports success, unsupported versions and failures', async () => {
  for (const [operation, label] of [['unregister', 'Broker'], ['unregister-controller', 'Controller']]) {
    const success = await run(operation, 'success');
    assert.equal(success.code, 0);
    assert.equal(success.stdout, `${label} 3 is no longer registered.\n`);
    const unsupported = await run(operation, 'unsupported');
    assert.equal(unsupported.code, 0);
    assert.match(unsupported.stdout, /does not support .* unregistration API/u);
    const failed = await run(operation, 'failed');
    assert.equal(failed.code, 1);
    assert.match(failed.stderr, /Node is still active/u);
  }
});
