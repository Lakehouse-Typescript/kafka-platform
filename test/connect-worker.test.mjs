import assert from 'node:assert/strict';
import childProcess from 'node:child_process';
import { chmod, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { launchKafkaConnectWorker } from '../dist/connect/worker.js';

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'connect-worker-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(join(root, 'bin'), { recursive: true });
  const config = join(root, 'worker config.properties');
  await writeFile(config, 'group.id=example\n');
  return { root, config };
}

test('Connect validates worker launch options and distribution files', async (t) => {
  const { root, config } = await workspace(t);
  assert.throws(() => launchKafkaConnectWorker({ mode: 'other', config, home: root }), /Unsupported/u);
  assert.throws(() => launchKafkaConnectWorker({ mode: 'distributed', config: ' ', home: root }), /configuration path/u);
  assert.throws(() => launchKafkaConnectWorker({ mode: 'distributed', config, home: '' }), /KAFKA_CONNECT_HOME/u);
  assert.throws(() => launchKafkaConnectWorker({ mode: 'distributed', config, home: root }), /launcher was not found/u);
  if (process.platform === 'win32') { return; }
  const launcher = join(root, 'bin', 'connect-distributed.sh');
  await writeFile(launcher, '#!/bin/sh\nexit 0\n');
  await chmod(launcher, 0o644);
  assert.throws(() => launchKafkaConnectWorker({ mode: 'distributed', config, home: root }), /launcher was not found/u);
  await chmod(launcher, 0o755);
  for (const invalid of [root, join(root, 'missing.properties')]) {
    assert.throws(() => launchKafkaConnectWorker({ mode: 'distributed', config: invalid, home: root }), /readable file/u);
  }
  assert.throws(() => launchKafkaConnectWorker({ mode: 'distributed', config, home: root, args: ['bad\0arg'] }), /null character/u);
});

test('Connect launches each worker with separate arguments and the requested environment', {
  skip: process.platform === 'win32',
}, async (t) => {
  const { root, config } = await workspace(t);
  const modes = { distributed: 'connect-distributed', standalone: 'connect-standalone', 'mirror-maker': 'connect-mirror-maker' };
  for (const [mode, name] of Object.entries(modes)) {
    const launcher = join(root, 'bin', `${name}.sh`);
    await writeFile(launcher, '#!/bin/sh\nprintf "%s\\n" "$PWD" "$WORKER_LABEL" "$@"\n', { mode: 0o755 });
    const child = launchKafkaConnectWorker({ mode, config, home: root, cwd: root,
      env: { WORKER_LABEL: mode }, args: ['with spaces', '$(literal)'], stdio: ['ignore', 'pipe', 'pipe'] });
    let output = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => { output += chunk; });
    const code = await new Promise((resolve, reject) => {
      child.once('error', reject);
      child.once('close', resolve);
    });
    assert.equal(code, 0);
    assert.deepEqual(output.trimEnd().split('\n'), [root, mode, config, 'with spaces', '$(literal)']);
  }
});

test('Connect quotes Windows launch arguments and rejects unsupported characters', async (t) => {
  const { root, config } = await workspace(t);
  const windowsBin = join(root, 'bin', 'windows');
  await mkdir(windowsBin);
  const launcher = join(windowsBin, 'connect-distributed.bat');
  const fallback = join(root, 'bin', 'connect-distributed.bat');
  await writeFile(launcher, '');
  await writeFile(fallback, '');
  let invocation;
  const spawn = t.mock.method(childProcess, 'spawn', (...args) => { invocation = args; return {}; });
  const platform = Object.getOwnPropertyDescriptor(process, 'platform');
  try {
    syncBuiltinESMExports();
    Object.defineProperty(process, 'platform', { ...platform, value: 'win32' });
    launchKafkaConnectWorker({ mode: 'distributed', config, home: root, args: ['with spaces'] });
    assert.equal(invocation[0], `"${launcher}" "${config}" "with spaces"`);
    assert.equal(invocation[1].shell, true);
    for (const argument of ['quote"', 'percent%', 'ampersand&', 'line\nbreak']) {
      assert.throws(() => launchKafkaConnectWorker({ mode: 'distributed', config, home: root, args: [argument] }),
        /cannot contain quotes, control characters, or cmd.exe metacharacters/u);
    }
    await rm(launcher);
    launchKafkaConnectWorker({ mode: 'distributed', config, home: root });
    assert.equal(invocation[0], `"${fallback}" "${config}"`);
  } finally {
    Object.defineProperty(process, 'platform', platform);
    spawn.mock.restore();
    syncBuiltinESMExports();
  }
});
