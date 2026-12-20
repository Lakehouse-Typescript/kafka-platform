import assert from 'node:assert/strict';
import { access, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  delayedDeletionDeadline, moveToDelayedDeletion, scheduleDelayedDeletion,
} from '../../dist/storage/delayed-file-deletion.js';

test('delayed deletion preserves deadlines and handles missing files', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-delayed-deletion-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'segment');
  await assert.rejects(moveToDelayedDeletion(path, -1n), /delay must be non-negative/u);
  assert.equal(await moveToDelayedDeletion(path, 0n), undefined);
  assert.equal(delayedDeletionDeadline(path), undefined);
  assert.equal(delayedDeletionDeadline(`${path}.deleted.0123456789abcdef`), 0n);

  await writeFile(path, 'records');
  const deletion = await moveToDelayedDeletion(path, 60_000n);
  assert.ok(deletion);
  assert.equal(delayedDeletionDeadline(deletion.path), deletion.deleteAfterMs);
  assert.equal(await readFile(deletion.path, 'utf8'), 'records');
  await assert.rejects(access(path), { code: 'ENOENT' });
});

test('rescheduling a deletion uses the latest deadline', { timeout: 5_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-rescheduled-deletion-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const paths = ['a', 'b', 'c', 'd'].map((name) => join(root, name));
  await Promise.all(paths.map((path) => writeFile(path, 'records')));
  const now = BigInt(Date.now());
  for (const [index, path] of paths.entries()) {
    scheduleDelayedDeletion(path, now + BigInt((4 - index) * 60_000));
  }
  for (const path of paths) {scheduleDelayedDeletion(path, now);}
  const deadline = Date.now() + 3_000;
  for (const path of paths) {
    for (;;) {
      try {await access(path);} catch (error) {
        if (error.code === 'ENOENT') {break;}
        throw error;
      }
      assert.ok(Date.now() < deadline, 'scheduled deletion did not finish');
      await delay(10);
    }
  }
});
