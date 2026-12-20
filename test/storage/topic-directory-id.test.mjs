import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { generateKafkaUuid } from '../../dist/storage/storage-format.js';
import { ensureTopicDirectoryId, inspectTopicDirectory } from '../../dist/storage/topic-directory-id.js';

test('topic directory IDs are published once and preserve the winning owner', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-topic-directory-id-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const directory = join(root, 'topics', 'orders');
  const ids = [generateKafkaUuid(), generateKafkaUuid()];
  assert.deepEqual(await inspectTopicDirectory(directory), { exists: false, topicId: undefined });
  const results = await Promise.allSettled(ids.map((id) => ensureTopicDirectoryId(directory, id)));
  assert.equal(results.filter(({ status }) => status === 'fulfilled').length, 1);
  assert.equal(results.filter(({ status }) => status === 'rejected').length, 1);
  const owner = (await inspectTopicDirectory(directory)).topicId;
  assert.ok(ids.includes(owner));
  await ensureTopicDirectoryId(directory, owner);
  assert.deepEqual(await readdir(directory), ['.topic-id']);
  assert.equal(await readFile(join(directory, '.topic-id'), 'utf8'), owner);
  await writeFile(join(directory, '.topic-id'), 'invalid');
  await assert.rejects(inspectTopicDirectory(directory), /base64url UUID/u);
  await assert.rejects(ensureTopicDirectoryId(directory, owner), /base64url UUID/u);
  assert.equal(await readFile(join(directory, '.topic-id'), 'utf8'), 'invalid');
});
