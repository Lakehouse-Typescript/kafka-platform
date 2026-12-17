import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { kafkaStreamsApplicationStateDirectory } from '../dist/streams/streams-runtime-utils.js';
import {
  claimKafkaStreamsStateDirectory, cleanUpKafkaStreamsStateDirectory, initializeKafkaStreamsProcessId,
  releaseKafkaStreamsStateDirectory,
} from '../dist/streams/streams-state-directory-runtime.js';

test('Streams process identity is shared by concurrent initializers and validated on reload', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-identity-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const app = 'orders.v1';
  const directory = kafkaStreamsApplicationStateDirectory(root, app);
  const ids = await Promise.all(Array.from({ length: 8 }, () => initializeKafkaStreamsProcessId(root, app)));
  assert.equal(new Set(ids).size, 1);
  assert.match(ids[0], /^[0-9a-f-]{36}$/u);
  const path = join(directory, 'process-id');
  assert.equal((await readFile(path, 'utf8')).trim(), ids[0]);
  assert.deepEqual(await readdir(directory), ['process-id']);
  if (process.platform !== 'win32') { assert.equal((await stat(path)).mode & 0o777, 0o600); }
  assert.equal(await initializeKafkaStreamsProcessId(root, app), ids[0]);
  await writeFile(path, 'invalid');
  await assert.rejects(initializeKafkaStreamsProcessId(root, app), /identity file.*invalid/u);
});

test('Streams state cleanup respects ownership and shares pending cleanup', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-cleanup-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const token = Symbol('owner');
  const app = 'app';
  await initializeKafkaStreamsProcessId(root, app);
  claimKafkaStreamsStateDirectory(root, app, token);
  assert.throws(() => claimKafkaStreamsStateDirectory(root, app, Symbol()), /already active/u);
  assert.throws(() => cleanUpKafkaStreamsStateDirectory(root, app, 'running'), KafkaProtocolError);
  assert.throws(() => cleanUpKafkaStreamsStateDirectory(root, app, 'stopped'), /in use/u);
  releaseKafkaStreamsStateDirectory(root, app, Symbol());
  assert.throws(() => cleanUpKafkaStreamsStateDirectory(root, app, 'stopped'), /in use/u);
  releaseKafkaStreamsStateDirectory(root, app, token);
  let finish;
  const closing = new Promise((resolve) => { finish = resolve; });
  const cleanup = cleanUpKafkaStreamsStateDirectory(root, app, 'stopped', closing);
  assert.equal(cleanUpKafkaStreamsStateDirectory(root, app, 'stopped'), cleanup);
  assert.throws(() => claimKafkaStreamsStateDirectory(root, app, token), /being cleaned/u);
  finish();
  await cleanup;
  const failed = cleanUpKafkaStreamsStateDirectory(root, app, 'failed', Promise.reject(new Error('close failed')));
  await assert.rejects(failed, /close failed/u);
  claimKafkaStreamsStateDirectory(root, app, token);
  releaseKafkaStreamsStateDirectory(root, app, token);
  await cleanUpKafkaStreamsStateDirectory(root, app, 'created');
});
