import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { mappedSourceLines } from '../scripts/coverage-source-lines.mjs';

test('source mappings collect unique lines across files and ignore generated-only segments', () => {
  const lines = mappedSourceLines('AAAA;AACA,ACDA;A,AAAA');
  assert.deepEqual([...lines].map(([source, values]) => [source, [...values]]), [[0, [1, 2]], [1, [1]]]);
  for (const mapping of ['!', 'g', 'AA']) {
    assert.throws(() => mappedSourceLines(mapping), /Invalid source map mapping/u);
  }
});

test('coverage command validates targets before starting the suite', () => {
  const script = fileURLToPath(new URL('../scripts/coverage-lines.mjs', import.meta.url));
  for (const [args, message] of [
    [['--unknown'], /Unknown coverage option/u],
    [['--target='], /single coverage target/u],
    [['--target=1', '--target=2'], /single coverage target/u],
    [['--target=101'], /between 0 and 100/u],
    [['--target=not-a-number'], /between 0 and 100/u],
  ]) {
    const result = spawnSync(process.execPath, [script, ...args], { encoding: 'utf8' });
    assert.notEqual(result.status, 0);
    assert.match(result.stderr, message);
  }
});

test('interoperability coverage checks its Java library directory setting', () => {
  const script = fileURLToPath(new URL('../scripts/coverage-lines.mjs', import.meta.url));
  const result = spawnSync(process.execPath, [script, '--interop'], {
    encoding: 'utf8', env: { ...process.env, KAFKA_JAVA_CLIENT_LIB_DIR: '' },
  });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /Set KAFKA_JAVA_CLIENT_LIB_DIR/u);
});

test('librdkafka coverage checks its Python dependency before starting', () => {
  const script = fileURLToPath(new URL('../scripts/coverage-lines.mjs', import.meta.url));
  const result = spawnSync(process.execPath, [script, '--librdkafka'], {
    encoding: 'utf8', env: { ...process.env, PATH: '' },
  });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /Install Python confluent-kafka/u);
});
