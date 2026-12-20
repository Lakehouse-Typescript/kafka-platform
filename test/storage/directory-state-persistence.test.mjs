import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { loadKafkaDirectoryState, saveKafkaDirectoryState } from '../../dist/storage/directory-state.js';

test('directory state retains the previous assignment when a save fails', async (t) => {
  const root = await fs.mkdtemp(join(tmpdir(), 'kafka-directory-state-save-'));
  t.after(() => fs.rm(root, { recursive: true, force: true }));
  await assert.rejects(loadKafkaDirectoryState(root, new Set()), /could not be read/u);
  const path = join(root, 'state.json');
  const original = [{ topicId: 'topic', partition: 0, directoryId: 'first', pathSuffix: '' }];
  const replacement = [{ ...original[0], directoryId: 'second', pathSuffix: '.dir-second' }];
  await saveKafkaDirectoryState(path, original, []);
  const previous = await fs.readFile(path);
  const open = fs.open;
  const rename = fs.rename;

  for (const step of ['write', 'sync', 'rename']) {
    const failure = new Error(`${step} failed`);
    fs.open = async (file, ...args) => {
      const handle = await open(file, ...args);
      if (String(file).startsWith(path + '.') && String(file).endsWith('.tmp')) {
        if (step === 'write') {handle.writeFile = async () => {throw failure;};}
        if (step === 'sync') {handle.sync = async () => {throw failure;};}
      }
      return handle;
    };
    fs.rename = async (...args) => {
      if (step === 'rename') {throw failure;}
      return rename(...args);
    };
    syncBuiltinESMExports();
    try {
      await assert.rejects(saveKafkaDirectoryState(path, replacement, []), (error) => {
        assert.match(error.message, step === 'rename' ? /could not be committed/u : /could not be written/u);
        return error.cause === failure;
      });
    } finally {
      fs.open = open;
      fs.rename = rename;
      syncBuiltinESMExports();
    }
    assert.deepEqual(await fs.readFile(path), previous);
    assert.deepEqual(await fs.readdir(root), ['state.json']);
  }

  await saveKafkaDirectoryState(path, replacement, []);
  assert.deepEqual(await loadKafkaDirectoryState(path, new Set(['first', 'second'])),
    { assignments: replacement, moves: [] });
});
