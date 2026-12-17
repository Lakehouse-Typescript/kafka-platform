import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import { formatKafkaStorage } from '../../dist/storage/storage-format.js';
import {
  formatKafkaStorageInfo, inspectKafkaStorage, kafkaStorageDirectoriesFromProperties,
  loadKafkaPropertiesFile, loadKafkaStorageToolConfig,
} from '../../dist/storage/storage-tool.js';

test('Kafka property files support continuations, escapes and directory precedence', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-properties-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'server.properties');
  await writeFile(path, '# comment\n! another comment\nprocess.roles=broker, controller\n' +
    'log.dirs=/one,\\\n  /two\nmetadata.log.dir=/meta\nescaped\\ key=hello\\tworld\nunicode=\\u0041\nempty\n');
  const properties = await loadKafkaPropertiesFile(path);
  assert.equal(properties.get('escaped key'), 'hello\tworld');
  assert.equal(properties.get('unicode'), 'A');
  assert.equal(properties.get('empty'), '');
  assert.deepEqual(await loadKafkaStorageToolConfig(path), {
    directories: ['/meta', '/one', '/two'], processRoles: ['broker', 'controller'],
  });
  assert.deepEqual(kafkaStorageDirectoriesFromProperties(new Map(), ['/default']), ['/default']);
  assert.throws(() => kafkaStorageDirectoriesFromProperties(new Map([['log.dirs', '/one,,/two']])), KafkaProtocolError);
  await writeFile(path, 'bad=\\uXXZZ\n');
  await assert.rejects(loadKafkaPropertiesFile(path), KafkaProtocolError);
  await assert.rejects(loadKafkaPropertiesFile(join(root, 'missing')), KafkaProtocolError);
});

test('storage inspection reports missing, unformatted and mismatched directories', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-inspect-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const first = join(root, 'first');
  const second = join(root, 'second');
  const unformatted = join(root, 'empty');
  const file = join(root, 'file');
  await formatKafkaStorage({ logDirectory: first, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1 });
  await formatKafkaStorage({ logDirectory: second, clusterId: 'AgICAgICAgICAgICAgICAg', nodeId: 2 });
  await mkdir(unformatted);
  await writeFile(file, 'text');
  const info = await inspectKafkaStorage({ directories: [first, second, unformatted, file, join(root, 'missing')], processRoles: [] });
  assert.equal(info.metadata.nodeId, 1);
  assert.equal(info.directories.length, 3);
  assert.ok(info.problems.some((p) => p.includes('Mismatched cluster IDs')));
  assert.ok(info.problems.some((p) => p.includes('not formatted')));
  assert.ok(info.problems.some((p) => p.includes('not a directory')));
  assert.ok(info.problems.some((p) => p.includes('does not exist')));
  assert.ok(info.problems.some((p) => p.includes('legacy cluster')));
  assert.match(formatKafkaStorageInfo(info), /Found log directories:[\s\S]*Found metadata:[\s\S]*Found problems:/u);
  assert.equal(formatKafkaStorageInfo({ directories: [], problems: [] }), 'No directories specified.\n');
  assert.match(formatKafkaStorageInfo({ directories: [first], problems: ['missing'] }), /Found log directory:[\s\S]*Found problem:/u);
});
