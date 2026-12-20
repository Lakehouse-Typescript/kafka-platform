import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const execute = promisify(execFile);
const cli = fileURLToPath(new URL('../dist/bin/kafka-producer-perf-test.js', import.meta.url));
const fixture = new URL('./helpers/producer-perf-cli-fixture.mjs', import.meta.url).href;

test('producer performance failures abort open transactions and disconnect', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-producer-perf-failure-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const [failure, expected] of [
    ['send', ['begin', 'send', 'send', 'abort', 'disconnect']],
    ['final-commit', ['begin', 'send', 'send', 'send', 'commit', 'abort', 'disconnect']],
    ['interval-commit', ['begin', 'send', 'commit', 'abort', 'disconnect']],
  ]) {
    const events = join(root, failure);
    const args = ['--import', fixture, cli, '--bootstrap-server', 'localhost:1', '--topic', 'orders',
      '--num-records', '3', '--throughput=-1', '--record-size', '4', '--transactional-id', 'perf'];
    if (failure === 'interval-commit') {args.push('--transaction-duration-ms', '1');}
    await assert.rejects(execute(process.execPath, args, { timeout: 15_000,
      env: { ...process.env, KAFKA_PERF_EVENTS: events, KAFKA_PERF_FAILURE: failure } }), (error) => {
      assert.equal(error.code, 1);
      assert.match(error.stderr, failure === 'send' ? /send failed/u : /commit failed/u);
      return true;
    });
    assert.deepEqual((await readFile(events, 'utf8')).trim().split('\n'), expected);
  }
});
