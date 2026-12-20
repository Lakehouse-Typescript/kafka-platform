import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import { formatKafkaStorage } from '../../dist/storage/storage-format.js';
import {
  formatKafkaStorageInfo, inspectKafkaStorage, loadKafkaPropertiesFile,
} from '../../dist/storage/storage-tool.js';

test('storage properties accept whitespace, escaped separators and a final continuation', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-property-boundaries-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  const path = join(root, 'server.properties');
  await writeFile(path, [
    'first  =  value',
    'second\t:  other',
    'escaped\\=key: a\\:b',
    'repeated=old',
    'repeated=new',
    'final=continued' + '\\',
  ].join('\n'));
  assert.deepEqual([...await loadKafkaPropertiesFile(path)], [
    ['first', 'value'], ['second', 'other'], ['escaped=key', 'a:b'],
    ['repeated', 'new'], ['final', 'continued'],
  ]);
  await writeFile(path, '  =value\n');
  await assert.rejects(loadKafkaPropertiesFile(path), (error) =>
    error instanceof KafkaProtocolError && /empty property name/u.test(error.message));
});

test('storage inspection distinguishes node mismatches within the same cluster', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-storage-node-ids-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  const directories = [join(root, 'first'), join(root, 'second')];
  for (const [index, logDirectory] of directories.entries()) {
    await formatKafkaStorage({logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: index + 1});
  }
  const info = await inspectKafkaStorage({directories, processRoles: ['broker']});
  assert.deepEqual(info.problems, ['Mismatched node IDs between storage directories.']);
  assert.match(formatKafkaStorageInfo(info), /Found problem:[\s\S]*Mismatched node IDs/u);
});

test('storage inspection reports invalid directory paths alongside missing directories', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-storage-paths-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  const info = await inspectKafkaStorage({directories: ['invalid\0path', join(root, 'missing')], processRoles: ['broker']});
  assert.deepEqual(info.directories, []);
  assert.match(info.problems[0], /Could not inspect invalid\0path:/u);
  assert.match(info.problems[1], /does not exist/u);
});
