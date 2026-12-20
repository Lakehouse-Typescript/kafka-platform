import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { runWithCoverageRetry } from '../scripts/coverage-retry.mjs';

const warning = 'ℹ Warning: Could not report code coverage. SyntaxError: Unexpected end of JSON input\n';
const passed = 'ℹ fail 0\nℹ cancelled 0\n';

async function logPathFor(t) {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-coverage-retry-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  return join(directory, 'shard.log');
}

test('coverage reporter failures retry passing tests with lower concurrency', async (t) => {
  const path = await logPathFor(t);
  const attempts = [];
  let retries = 0;
  await runWithCoverageRetry(async (concurrency) => {
    attempts.push(concurrency);
    await writeFile(path, attempts.length === 1 ? warning + passed : passed);
    if (attempts.length === 1) {throw new Error('report failed');}
  }, path, () => {retries += 1;});
  assert.deepEqual(attempts, [2, 1]);
  assert.equal(retries, 1);
  assert.equal(await readFile(`${path}.attempt-1`, 'utf8'), warning + passed);
});

test('coverage retries never hide test failures and stop after three attempts', async (t) => {
  const path = await logPathFor(t);
  const failure = new Error('shard failed');
  let attempts = 0;
  await assert.rejects(runWithCoverageRetry(async () => {
    attempts += 1;
    await writeFile(path, warning + 'ℹ fail 1\nℹ cancelled 0\n');
    throw failure;
  }, path), (error) => error === failure);
  assert.equal(attempts, 1);

  attempts = 0;
  await assert.rejects(runWithCoverageRetry(async () => {
    attempts += 1;
    await writeFile(path, warning + passed);
  }, path), /Coverage reporting failed/u);
  assert.equal(attempts, 3);
});
