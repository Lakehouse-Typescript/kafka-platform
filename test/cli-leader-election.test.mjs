import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const command = fileURLToPath(new URL('../dist/bin/kafka-leader-election.js', import.meta.url));
const fixture = new URL('./helpers/leader-election-cli-fixture.mjs', import.meta.url).href;

test('leader election reports mixed results and closes the client after every request', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'leader-election-cli-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const scenario of ['', 'results', 'request']) {
    const calls = join(root, scenario || 'success');
    const child = spawn(process.execPath, ['--import', fixture, command, '--bootstrap-server', 'localhost:9092',
      '--election-type', 'preferred', '--all-topic-partitions'], {
      env: { ...process.env, ELECTION_CALLS: calls, ELECTION_FAILURE: scenario }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    const [code, signal] = await once(child, 'close');
    assert.equal(signal, null);
    assert.equal(code, scenario ? 1 : 0, stderr);
    const recorded = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
    assert.deepEqual(recorded, [
      { electionType: 'preferred', topicPartitions: null, timeoutMs: 30000 }, 'disconnect',
    ]);
    if (scenario === 'request') {
      assert.match(stderr, /controller unavailable/u);
    } else {
      assert.match(stdout, /Successfully completed leader election \(preferred\).*alerts-1, orders-2/u);
      assert.match(stdout, /Valid replica already elected.*orders-0/u);
      if (scenario === 'results') {
        assert.match(stderr, /orders-3: missing partition/u);
        assert.match(stderr, /orders-4: NOT_LEADER_OR_FOLLOWER/u);
        assert.match(stderr, /orders-5: Kafka error 999/u);
      } else {assert.equal(stderr, '');}
    }
  }
});

test('leader election handles the legacy configuration option consistently', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'leader-election-config-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const config = join(root, 'client.properties');
  await writeFile(config, 'client.id=leader-election-test\n');
  const base = ['--bootstrap-server', 'localhost:9092', '--election-type', 'preferred', '--all-topic-partitions'];
  for (const [options, code, output] of [
    [['--admin.config', config], 0, /Option --admin.config is deprecated/u],
    [['--admin.config', config, '--command-config', config], 1, /cannot be specified together/u],
  ]) {
    const child = spawn(process.execPath, ['--import', fixture, command, ...base, ...options], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let text = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {text += chunk;});
    child.stderr.setEncoding('utf8').on('data', (chunk) => {text += chunk;});
    const [exitCode, signal] = await once(child, 'close');
    assert.equal(signal, null);
    assert.equal(exitCode, code, text);
    assert.match(text, output);
  }
});
